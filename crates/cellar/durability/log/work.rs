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
                } else if entry
                    .path
                    .extension()
                    .is_some_and(|ext| ext == "batch" || ext == "wal")
                {
                    let bytes = fs.metadata(&entry.path)?.len;
                    ensure!(
                        bytes > 0 && spool.reserve(&entry.path, bytes),
                        "protected follower spool exceeds budget"
                    );
                } else if entry.path.ends_with(super::STAGED_BATCH) {
                    // Nobody acknowledged this append, which a crash interrupted.
                    fs.remove_file(&entry.path)?;
                }
            }
        }
        Ok(spool)
    }
}

/// Time-bounded window. A stale high latency must not permanently exclude
/// an idle disk. Limit retained samples even when append traffic is high.
#[derive(Default)]
pub(super) struct Receiver {
    recent: std::sync::Mutex<std::collections::VecDeque<(u64, u64, u64)>>,
    active: std::sync::atomic::AtomicUsize,
    declines: std::sync::atomic::AtomicU64,
}

pub(super) struct Slot<'a>(&'a Receiver);

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        self.0
            .active
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

impl Receiver {
    pub(super) fn enter(&self) -> Option<Slot<'_>> {
        use std::sync::atomic::Ordering;
        if self
            .active
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                (n < 32).then_some(n + 1)
            })
            .is_err()
        {
            self.decline();
            return None;
        }
        Some(Slot(self))
    }

    pub(super) fn decline(&self) {
        self.declines
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    pub(super) fn declined(&self) -> u64 {
        self.declines.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(super) fn completed(&self, now: u64, bytes: u64, fsync_us: u64) {
        let mut recent = self.recent.lock().unwrap();
        if recent.len() == 1024 {
            recent.pop_front();
        }
        recent.push_back((now, bytes, fsync_us));
    }

    pub(super) fn sample(
        &self,
        now: u64,
        spool: &Spool,
    ) -> cellar_logic::fleet_placement::Pressure {
        let recent = self.recent.lock().unwrap();
        let mut bytes = 0_u64;
        let mut latencies = Vec::new();
        for &(_, size, latency) in recent
            .iter()
            .filter(|(ts, _, _)| now.saturating_sub(*ts) < 5000)
        {
            bytes = bytes.saturating_add(size);
            latencies.push(latency);
        }
        drop(recent);
        latencies.sort_unstable();
        let p99 = latencies
            .get((latencies.len() * 99).div_ceil(100).saturating_sub(1))
            .copied()
            .unwrap_or(0);
        [
            (spool.used * 10000 / (1 << 30)).max(spool.files.len() as u64 * 10000 / 65536),
            bytes / 5,
            p99,
            self.active.load(std::sync::atomic::Ordering::Acquire) as u64,
        ]
    }
}
