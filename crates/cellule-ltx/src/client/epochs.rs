// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// Modified for Cellule from Celld.
//! A restore view over the epochs of one cell.
//!
//! A paged activation continues the chain it paged in: its first object, the
//! marker, follows the cut's last txid instead of opening the epoch with a
//! whole-database snapshot (see [`crate::db::Db::seed_epoch`]). The objects a
//! restore needs can therefore span epochs. The chain walks down from the
//! newest epoch until one that opens with a snapshot, lists every level of each
//! visited epoch once, clips an epoch to the txids before the next epoch's
//! first (a fold that landed after the cut was never part of it), and routes
//! every read to the epoch that holds the file. The planner and the page map
//! then run over it unchanged.
//!
//! The marker names the epoch that its own one continues, and the chain follows
//! that name. The objects alone do not tell, because one of an owner that lost
//! the cell can land at any time later:
//!
//! ```text
//! epoch 4   ▪▪▪▪▪▪▪▪▪▪▪           ends one write after epoch 5 looked
//! epoch 5             ◆           never served: its marker landed too late
//! epoch 6              ◆▪▪▪▪▪▪    found only epoch 4, so its marker says 4
//! ```
//!
//! Epochs 4 and 5 both end where epoch 6 begins, but only epoch 4 has the pages
//! of its last write, which epoch 6 has served since.
//!
//! An epoch can later merge the end of the epochs before into a file of its
//! own. Such a file is only a shortcut:
//!
//! ```text
//! epoch 4   ▪▪▪▪▪▪▪▪▪▪▪▪▪▪▪▪▪▪
//! epoch 6                     ◆▪▪▪▪▪▪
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
use crate::ltx::{decode_file, FileInfo};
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

    fn max_txid(&self) -> Option<TXID> {
        self.levels.iter().flatten().map(|f| f.max_txid).max()
    }
}

impl<C: ReplicaClient> Span<C> {
    /// Lists the objects of an epoch, without those that end at or after `cut`.
    /// `None` if there are none.
    async fn list(
        epoch: u64,
        client: C,
        cut: Option<TXID>,
        slots: &Semaphore,
    ) -> Result<Option<Self>> {
        let mut levels = client.ltx_levels(slots).await?;
        if let Some(cut) = cut {
            for files in &mut levels {
                files.retain(|f| f.max_txid < cut);
            }
        }
        let first = |levels: &[Vec<FileInfo>]| {
            let files = levels.iter().flatten();
            files.map(|file| file.min_txid).min()
        };
        let Some(mut lo) = first(&levels) else {
            return Ok(None);
        };
        if lo != TXID(1) {
            // A shortcut is no beginning. No epoch merges before its marker is
            // stored, so one without it has lost more than that.
            lo = first(&levels[..OWN_LEVELS]).ok_or_else(|| {
                refused(format!(
                    "epoch {epoch} has merged files, but not the marker where it begins"
                ))
            })?;
        }
        Ok(Some(Self {
            epoch,
            client,
            lo,
            levels,
        }))
    }

    /// The epoch that this one continues, or `None` if it opens with a snapshot.
    async fn continued(&self) -> Result<Option<u64>> {
        if self.lo == TXID(1) {
            return Ok(None);
        }
        let marker = self.client.open_ltx_file(0, self.lo, self.lo).await?;
        match decode_file(&marker)?.header.node_id {
            0 => Err(refused(format!(
                "epoch {} begins at txid {} and does not name the epoch that it \
                 continues: an older version wrote it, or its first files are gone",
                self.epoch, self.lo.0
            ))),
            epoch => Ok(Some(epoch)),
        }
    }
}

/// A chain that a restore must not guess at.
fn refused(cause: String) -> Error {
    Error::Other(cause.into())
}

pub struct EpochChain<C> {
    spans: Vec<Span<C>>,
}

impl<C: ReplicaClient> EpochChain<C> {
    /// Walks `epochs` (ascending) down from the newest that holds objects until
    /// one that opens with a snapshot, listing every level of each visited epoch.
    /// Each marker names the epoch to visit next, whose objects, clipped to the
    /// txids before the marker, have to end exactly there.
    ///
    /// The name is what counts, not what the epochs hold today. A fenced owner's
    /// late object can land in any epoch and end at the cut, or be a snapshot
    /// that is whole but older than the cut. To build on it loses the writes
    /// that the continuation was built on (CellulePersistencePaged.tla,
    /// `BreakLinkByOrder`). A chain that cannot follow its names is an error; no
    /// objects at all is `TxNotAvailable`.
    pub async fn build(epochs: Vec<(u64, C)>) -> Result<Self> {
        let slots = Semaphore::new(LIST_CONCURRENCY);
        let mut epochs = epochs.into_iter().rev();
        let mut span = loop {
            let Some((epoch, client)) = epochs.next() else {
                return Err(Error::TxNotAvailable);
            };
            if let Some(newest) = Span::list(epoch, client, None, &slots).await? {
                break newest;
            }
        };
        let mut spans: Vec<Span<C>> = Vec::new();
        loop {
            let continued = span.continued().await?;
            let (above, cut) = (span.epoch, span.lo);
            spans.push(span);
            let Some(continued) = continued else {
                break;
            };
            let listed = match epochs.find(|(epoch, _)| *epoch == continued) {
                Some((epoch, client)) => Span::list(epoch, client, Some(cut), &slots).await?,
                None => None,
            };
            let end = TXID(cut.0 - 1);
            let Some(below) = listed.filter(|span| span.max_txid() == Some(end)) else {
                return Err(refused(format!(
                    "epoch {above} continues epoch {continued} after txid {}, \
                     but that epoch does not end there",
                    end.0
                )));
            };
            span = below;
            // The next epoch can have merged the same range. Every read has to
            // go to the file that was listed, so only that one stays.
            for shortcut in spans.iter().flat_map(Span::shortcuts) {
                span.levels[shortcut.level as usize].retain(|file| {
                    (file.min_txid, file.max_txid) != (shortcut.min_txid, shortcut.max_txid)
                });
            }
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
        let ends = self.spans.iter().filter_map(Span::max_txid);
        ends.max().unwrap_or(TXID(0))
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
