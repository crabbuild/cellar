// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// Modified for Cellule from Celld.
//! A restore view over the epochs of one cell.
//!
//! A paged activation continues the chain it paged in: its first object
//! follows the cut's last txid instead of opening the epoch with a
//! whole-database snapshot (see [`crate::db::Db::seed_continuation`]). The
//! objects a restore needs can therefore span epochs. The chain walks down
//! from the newest epoch until one that opens with a snapshot, lists every
//! level of each visited epoch once, clips an epoch to the txids before the
//! next epoch's first (a fold that landed after the cut was never part of
//! it), and routes every read to the epoch that holds the file. The planner
//! and the page map then run over it unchanged.
//!
//! An epoch can later merge the end of the epochs before into a file of its
//! own. Such a file is only a shortcut:
//!
//! ```text
//! epoch 4   ▪▪▪▪▪▪▪▪▪▪▪▪▪▪▪▪▪▪
//! epoch 5                     ◆▪▪▪▪▪▪     ◆ its first object, the marker
//!                    ██████████████       a merged file, level 2 or above
//! ```
//!
//! The epoch still begins at its marker, which its owner keeps for that. If the
//! merged file moved the beginning, a file that lands late could make a restore
//! look for objects that an owner has deleted, because no chain needed them.
use crate::client::LtxLevels;
use crate::client::ReplicaClient;
use crate::error::Error;
use crate::error::Result;
use crate::ltx::FileInfo;
use crate::TXID;
use async_trait::async_trait;
use tokio::sync::Semaphore;

/// Listings per epoch in flight while a chain builds.
const LIST_CONCURRENCY: usize = 4;

/// The levels that hold only what an epoch wrote itself: its commits, and their
/// first merge.
const OWN_LEVELS: usize = 2;

struct Span<C> {
    epoch: u64,
    client: C,
    /// The first txid this epoch wrote; the span before it ends just short.
    lo: TXID,
    /// Files by level, clipped to the txids before the next span.
    levels: LtxLevels,
}

impl<C> Span<C> {
    /// Merged files that begin before the epoch does. There are a few at most.
    fn shortcuts(&self) -> impl Iterator<Item = &FileInfo> {
        let merged = self.levels.iter().skip(OWN_LEVELS).flatten();
        merged.filter(|file| file.min_txid < self.lo)
    }

    fn holds(&self, level: i32, min_txid: TXID, max_txid: TXID) -> bool {
        let name = (level, min_txid, max_txid);
        self.lo <= min_txid
            || self
                .shortcuts()
                .any(|file| (file.level, file.min_txid, file.max_txid) == name)
    }
}

pub struct EpochChain<C> {
    spans: Vec<Span<C>>,
}

impl<C: ReplicaClient> EpochChain<C> {
    /// Walks `epochs` (ascending) down from the newest until an epoch that
    /// opens with a snapshot, listing every level of each visited epoch. The
    /// link below a continued epoch is the epoch whose objects, clipped to
    /// the txids before the continuation's first, end exactly at the cut; an
    /// epoch below that ends elsewhere is skipped. A fenced owner's late
    /// snapshot can land in an intermediate epoch, whole but older than the
    /// cut, and taking it as the base loses the writes between it and the
    /// cut (CellulePersistencePaged.tla, `BreakLinkByOrder`). An epoch without
    /// objects contributes nothing; no chain at all is `TxNotAvailable`.
    pub async fn build(mut epochs: Vec<(u64, C)>) -> Result<Self> {
        let mut spans: Vec<Span<C>> = Vec::new();
        let slots = Semaphore::new(LIST_CONCURRENCY);
        while let Some((epoch, client)) = epochs.pop() {
            let mut levels = client.ltx_levels(&slots).await?;
            let first = |levels: &[Vec<FileInfo>]| {
                let files = levels.iter().flatten();
                files.map(|file| file.min_txid).min()
            };
            let opener = first(&levels[..OWN_LEVELS]);
            let above = spans.last().map(|above| above.lo);
            if let Some(above) = above {
                // Clip to the txids before the continuation's first, then
                // the link must end at the cut.
                for files in &mut levels {
                    files.retain(|f| f.max_txid < above);
                }
                let ends = levels.iter().flatten().map(|f| f.max_txid).max();
                if ends != Some(TXID(above.0 - 1)) {
                    continue;
                }
            }
            let Some(mut lo) = first(&levels) else {
                continue;
            };
            if lo != TXID(1) {
                lo = opener.unwrap_or(lo);
                if above.is_some_and(|above| above <= lo) {
                    // Nothing that this epoch wrote itself is before the cut.
                    continue;
                }
            }
            // The next epoch can have merged the same range. Every read has to
            // go to the file that was listed, so only that one stays.
            for shortcut in spans.iter().flat_map(Span::shortcuts) {
                levels[shortcut.level as usize].retain(|file| {
                    (file.min_txid, file.max_txid) != (shortcut.min_txid, shortcut.max_txid)
                });
            }
            spans.push(Span {
                epoch,
                client,
                lo,
                levels,
            });
            if lo == TXID(1) {
                break;
            }
        }
        if spans.is_empty() {
            return Err(Error::TxNotAvailable);
        }
        spans.reverse();
        Ok(Self { spans })
    }

    /// The epochs in the chain, oldest first, each with the first txid it
    /// wrote.
    pub fn spans(&self) -> Vec<(u64, TXID)> {
        self.spans.iter().map(|s| (s.epoch, s.lo)).collect()
    }

    /// The last txid of the chain: the cut a continuation starts after.
    pub fn max_txid(&self) -> TXID {
        self.spans
            .iter()
            .flat_map(|s| s.levels.iter().flatten())
            .map(|f| f.max_txid)
            .max()
            .unwrap_or(TXID(0))
    }

    /// The epoch that holds a file of this chain.
    pub fn epoch_of(&self, file: &FileInfo) -> u64 {
        self.span(file.level, file.min_txid, file.max_txid).epoch
    }

    fn span(&self, level: i32, min_txid: TXID, max_txid: TXID) -> &Span<C> {
        self.spans
            .iter()
            .rev()
            .find(|s| s.holds(level, min_txid, max_txid))
            .unwrap_or(&self.spans[0])
    }
}

#[async_trait]
impl<C: ReplicaClient> ReplicaClient for EpochChain<C> {
    async fn ltx_files(&self, level: i32, seek: TXID) -> Result<Vec<FileInfo>> {
        let mut files: Vec<_> = self
            .spans
            .iter()
            .flat_map(|s| s.levels.get(level as usize).into_iter().flatten())
            .filter(|f| f.min_txid >= seek)
            .cloned()
            .collect();
        // A shortcut can begin before the last files of the older epochs.
        files.sort_by_key(|f| (f.min_txid, f.max_txid));
        Ok(files)
    }

    async fn open_ltx_file(&self, level: i32, min_txid: TXID, max_txid: TXID) -> Result<Vec<u8>> {
        self.span(level, min_txid, max_txid)
            .client
            .open_ltx_file(level, min_txid, max_txid)
            .await
    }

    async fn read_range(
        &self,
        level: i32,
        min_txid: TXID,
        max_txid: TXID,
        offset: u64,
        len: u64,
    ) -> Result<Vec<u8>> {
        self.span(level, min_txid, max_txid)
            .client
            .read_range(level, min_txid, max_txid, offset, len)
            .await
    }

    async fn write_ltx_file(
        &self,
        level: i32,
        min_txid: TXID,
        max_txid: TXID,
        data: &[u8],
    ) -> Result<FileInfo> {
        self.span(level, min_txid, max_txid)
            .client
            .write_ltx_file(level, min_txid, max_txid, data)
            .await
    }

    async fn delete_ltx_files(&self, files: &[FileInfo]) -> Result<()> {
        for file in files {
            self.span(file.level, file.min_txid, file.max_txid)
                .client
                .delete_ltx_files(std::slice::from_ref(file))
                .await?;
        }
        Ok(())
    }

    async fn delete_all(&self) -> Result<()> {
        Err(Error::Other("an epoch chain is a restore view".into()))
    }
}

#[cfg(test)]
#[path = "epochs_tests.rs"]
mod tests;
