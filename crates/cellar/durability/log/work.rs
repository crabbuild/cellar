// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Node-wide append reservations survive replacement of the active lanes.
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};

use super::{committed_entry_bytes, AppendReq};
use anyhow::ensure;

const BUFFER_LIMIT: usize = 256 << 20;
const JOB_LIMIT: usize = 32;

#[derive(Default)]
pub(super) struct Transport {
    requests: Vec<(Weak<AppendReq>, usize)>,
    peak: usize,
}

impl Transport {
    fn collect(&mut self) -> usize {
        self.requests
            .retain(|(request, _)| request.strong_count() != 0);
        self.requests.iter().map(|(_, bytes)| *bytes).sum()
    }

    /// One shared payload and up to two wire buffers (primary and hedge)
    /// per lane. Stream replay and detached hedges both retain the request.
    pub(super) fn reserve(&mut self, request: &Arc<AppendReq>, width: usize) -> bool {
        let used = self.collect();
        let Some(frame) = frame_size(request) else {
            return false;
        };
        if !(1..=2).contains(&width) {
            return false;
        }
        let Some(charge) = frame.checked_mul(1 + 2 * width) else {
            return false;
        };
        if charge > BUFFER_LIMIT - used || self.requests.len() >= JOB_LIMIT {
            return false;
        }
        self.peak = self.peak.max(used + charge);
        self.requests.push((Arc::downgrade(request), charge));
        true
    }

    pub(super) fn usage(&mut self) -> (usize, usize, usize) {
        (self.collect(), self.peak, self.requests.len())
    }
}

pub(super) fn frame_size(request: &AppendReq) -> Option<usize> {
    let entries = committed_entry_bytes(&request.entries)?;
    entries
        .checked_add(4 + 2 + 8 + 8 + 4)?
        .checked_add(request.leader.len())
}

/// Committed CLB1 files remain charged until actual deletion. Failed writes
/// can leave a file behind and therefore keep the conservative reservation.
#[derive(Default)]
pub(super) struct Spool {
    files: BTreeMap<PathBuf, u64>,
    used: u64,
    peak: u64,
}

impl Spool {
    pub(super) fn reserve(&mut self, path: &Path, bytes: u64) -> bool {
        let previous = self.files.get(path).copied().unwrap_or(0);
        let growth = bytes.saturating_sub(previous);
        if growth > (1 << 30) - self.used || (previous == 0 && self.files.len() >= 65536) {
            return false;
        }
        self.files.insert(path.to_owned(), previous + growth);
        self.used += growth;
        self.peak = self.peak.max(self.used);
        true
    }

    pub(super) fn sample(&self) -> serde_json::Value {
        serde_json::json!({"bytes":self.used, "peak":self.peak, "limit":1_u64 << 30,
            "files":self.files.len(), "file_limit":65536})
    }

    pub(super) fn removed(&mut self, path: &Path) {
        if let Some(bytes) = self.files.remove(path) {
            self.used -= bytes;
        }
    }

    pub(super) fn recover(fs: &dyn cellar_ltx::FileSystem, root: &Path) -> anyhow::Result<Self> {
        let mut spool = Self::default();
        let mut dirs = vec![(root.to_owned(), 0)];
        let mut visited = 0usize;
        while let Some((path, depth)) = dirs.pop() {
            let iter = match fs.read_dir_iter(&path) {
                Err(e) if depth == 0 && e.kind() == std::io::ErrorKind::NotFound => continue,
                other => other?,
            };
            for entry in iter {
                visited += 1;
                ensure!(
                    visited <= 262144,
                    "protected follower namespace exceeds scan limit"
                );
                let entry = entry?;
                if entry.is_dir {
                    ensure!(depth < 3, "unexpected directory in follower session");
                    dirs.push((entry.path, depth + 1));
                } else if entry.path.extension().is_some_and(|ext| ext == "batch") {
                    let bytes = fs.metadata(&entry.path)?.len;
                    ensure!(
                        bytes > 0 && spool.reserve(&entry.path, bytes),
                        "protected follower spool exceeds budget"
                    );
                }
            }
        }
        Ok(spool)
    }
}
