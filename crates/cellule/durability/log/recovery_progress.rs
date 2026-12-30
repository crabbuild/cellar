// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Durable hints for the cell epochs a recovery has already folded. The
//! per-cell layout remains the data, and the session's witness and seal remain
//! the authority. Checkpoints only avoid repeating cold coverage listings when
//! the recovering process dies and loses its in-memory watermarks.

use crate::asyncrt;
use crate::bucket::Bucket;
use anyhow::{anyhow, Context};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use sha2::Digest;
use std::collections::BTreeMap;

// One completed upload window per checkpoint amortizes the extra PUT without
// coupling different sessions or changing the existing upload concurrency.
const BATCH: usize = super::RECOVERY_UPLOAD_CONCURRENCY;

// Hints may be omitted. Never page through an unbounded checkpoint
// inventory or trust listing sizes to limit a subsequent GET.
const MAX_HINTS: usize = 256;
const MAX_HINT_BYTES: usize = 64 << 10;
const IO_TIMEOUT: std::time::Duration = super::RECOVERY_HEARTBEAT;

#[derive(Serialize, Deserialize)]
pub(super) struct CoveredCell {
    pub cell: String,
    pub epoch: u64,
    pub through: u64,
}

#[derive(Serialize, Deserialize)]
struct Checkpoint {
    version: u32,
    cells: Vec<CoveredCell>,
}

/// Validate content addressing and format before treating a checkpoint as
/// a hint. Deletion still requires independent coverage of every listed cell.
pub(super) fn decode_checkpoint(key: &str, bytes: &[u8]) -> anyhow::Result<Vec<CoveredCell>> {
    anyhow::ensure!(
        bytes.len() <= MAX_HINT_BYTES,
        "checkpoint exceeds read budget"
    );
    let digest = format!("{:x}.json", sha2::Sha256::digest(bytes));
    anyhow::ensure!(
        key.rsplit('/').next() == Some(digest.as_str()),
        "checkpoint digest mismatch"
    );
    let checkpoint: Checkpoint = serde_json::from_slice(bytes)?;
    anyhow::ensure!(checkpoint.version == 1, "unknown checkpoint version");
    anyhow::ensure!(
        checkpoint.cells.len() <= BATCH,
        "checkpoint has too many cells"
    );
    Ok(checkpoint.cells)
}

pub(super) struct Progress {
    prefix: String,
    covered: BTreeMap<(String, u64), u64>,
    pending: Vec<CoveredCell>,
    writable: bool,
}

impl Progress {
    pub async fn load(
        manager: &super::NodeLogManager,
        session: &str,
        beat: &mut super::ClaimBeat,
    ) -> anyhow::Result<Self> {
        let bucket = &manager.bucket;
        let mut progress = Self {
            prefix: format!("log/{session}/recovered/"),
            covered: BTreeMap::new(),
            pending: Vec::new(),
            writable: true,
        };
        let listed = match asyncrt::timeout(
            IO_TIMEOUT,
            bucket.list_page(&progress.prefix, None, MAX_HINTS, None),
        )
        .await
        {
            Ok(Ok(listed)) => listed,
            result => {
                tracing::warn!(
                    session,
                    timeout = result.is_err(),
                    "recovery checkpoints unavailable; checking cell coverage"
                );
                return Ok(progress);
            }
        };
        let reads = listed
            .objects
            .into_iter()
            .filter(|m| m.size <= MAX_HINT_BYTES as u64)
            .map(|meta| async move {
                let key = &meta.key;
                let read = async {
                    let (bytes, _) = bucket
                        .get_bounded(key, MAX_HINT_BYTES)
                        .await?
                        .ok_or_else(|| anyhow!("checkpoint disappeared"))?;
                    // Content-addressing keeps interrupted or corrupt metadata
                    // from over-reporting coverage. Unknown versions are hints
                    // we cannot use, not a reason to refuse a recoverable log.
                    decode_checkpoint(key, &bytes)
                };
                let result = asyncrt::timeout(IO_TIMEOUT, read)
                    .await
                    .context("checkpoint read timed out")
                    .and_then(|result| result);
                (meta, result)
            });
        let mut reads = futures_util::stream::iter(reads).buffer_unordered(BATCH);
        while let Some((meta, result)) = reads.next().await {
            manager.beat_claim(session, beat).await?;
            match result {
                Ok(cells) => {
                    for cell in cells {
                        let through = progress.covered.entry((cell.cell, cell.epoch)).or_default();
                        *through = (*through).max(cell.through);
                    }
                }
                Err(error) => {
                    // Stop at the first unavailable hint. Waiting through
                    // every failed read window could make this optional
                    // optimization slower than checking the cell layout.
                    tracing::warn!(key = %meta.key, %error,
                        "recovery checkpoint unavailable; checking remaining cell coverage");
                    break;
                }
            }
        }
        tracing::info!(
            session,
            covered = progress.covered.len(),
            truncated = listed.truncated,
            "loaded recovery hints"
        );
        Ok(progress)
    }

    pub fn through(&self, cell: &str, epoch: u64) -> Option<u64> {
        self.covered.get(&(cell.to_string(), epoch)).copied()
    }

    /// Called only after all uploads for this cell epoch complete, or a
    /// coverage lookup proves they were already durable. An interrupted cell
    /// never contributes a hint, even if some of its PUTs reached the bucket.
    /// The in-memory watermark serves this process's next gather window;
    /// the checkpoint serves a successor process.
    pub async fn completed(&mut self, bucket: &Bucket, cell: CoveredCell) {
        let through = self
            .covered
            .entry((cell.cell.clone(), cell.epoch))
            .or_default();
        if *through >= cell.through {
            return;
        }
        *through = cell.through;
        if !self.writable {
            return;
        }
        self.pending.push(cell);
        if self.pending.len() < BATCH {
            return;
        }
        self.flush(bucket).await;
    }

    pub async fn finish_window(&mut self, bucket: &Bucket, window_count: usize) {
        // For a single cell epoch in a single window, a hint would save
        // only one coverage lookup on a restart before the seal. Leave
        // the durable LTX as the proof and avoid a PUT on the seal path.
        if window_count == 1 && self.covered.len() == 1 {
            self.pending.clear();
            return;
        }
        self.flush(bucket).await;
    }

    pub async fn flush(&mut self, bucket: &Bucket) {
        if !self.writable || self.pending.is_empty() {
            return;
        }
        let checkpoint = Checkpoint {
            version: 1,
            cells: std::mem::take(&mut self.pending),
        };
        let write = async {
            let bytes = serde_json::to_vec(&checkpoint)?;
            anyhow::ensure!(
                bytes.len() <= MAX_HINT_BYTES,
                "checkpoint exceeds write budget"
            );
            let key = format!("{}{:x}.json", self.prefix, sha2::Sha256::digest(&bytes));
            bucket.put(&key, bytes).await
        };
        if let Err(error) = asyncrt::timeout(IO_TIMEOUT, write)
            .await
            .context("checkpoint write timed out")
            .and_then(|result| result)
        {
            // Checkpoint storage must not become a second serving dependency.
            // The uploaded cells are still durable; a later process simply
            // repeats their coverage checks. An ambiguous PUT is safe to read
            // on that retry because every hint followed its data's completion.
            self.writable = false;
            tracing::warn!(%error, "recovery checkpoint failed; continuing without new checkpoints");
        }
    }
}
