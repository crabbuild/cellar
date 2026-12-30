// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Merges consecutive files of a replica into one, in bounded memory.
//!
//! [`crate::replica_compactor`] merges level 0, whose files are small. A file
//! of a higher level can hold a whole database, so this merge holds neither its
//! sources nor its output: it reads ranges and uploads parts while it runs.
//!
//! ```text
//! source ── ranges ─┐
//! source ── ranges ─┼─▶ merge of pages ── parts ──▶ one new file
//! source ── ranges ─┘
//! ```
//!
//! The merge of pages runs on a blocking thread, in short jobs that use only
//! what has arrived. A host can have one such thread, and its store can need it
//! for the next range, so no job may wait for the network.
//!
//! The caller chooses the files, and says what may be deleted afterwards.

use crate::client::{FileParts, FilePartsWriter, ReplicaClient};
use crate::compactor::Compactor;
use crate::error::{Error, Result};
use crate::ltx::{FileInfo, HEADER_FLAG_NO_CHECKSUM};
use crate::{LtxHost, TXID};
use futures_util::future::{join3, select, try_join_all, Either};
use std::future::Future;
use std::io::Read;
use std::pin::pin;
use tokio::sync::{mpsc, watch, Semaphore};

/// All sources of one merge together hold about this much in memory, and up to
/// twice as much if there are about 32 small ones. Of each file that is merged
/// or written, its list of pages comes on top, with some ten bytes a page.
const READ_BYTES: u64 = 16 << 20;

/// A source holds up to three ranges, and the rest of a page: one range that the
/// merge reads, one that waits for it, and one that arrives.
const RANGES: u64 = 3;

const MIN_RANGE_BYTES: u64 = LARGEST_PAGE as u64;
const MAX_RANGE_BYTES: u64 = 4 << 20;

/// A merge of many files must not take the node's connections from its writes.
const CONCURRENT_READS: usize = 16;

/// No page takes more room in a file. The largest has 64 KiB, and one that does
/// not compress grows by little.
const LARGEST_PAGE: usize = 128 << 10;

/// About how much one job on a blocking thread writes.
const JOB_BYTES: usize = 1 << 20;

/// Consecutive files that become one.
pub struct FileMerge<'a, C> {
    /// The files, oldest first, each with a client that reads it.
    pub sources: Vec<(&'a C, FileInfo)>,
    /// The level of the new file.
    pub level: i32,
    /// The first transaction of the new file. The oldest source can begin
    /// before it, when an even older file holds the rest.
    pub min_txid: TXID,
}

impl<C: ReplicaClient> FileMerge<'_, C> {
    /// Publishes the merged file in `destination`, or nothing on an error. The
    /// sources stay as they are.
    ///
    /// Once `stopped` ends, the merge ends early with an error, unless the store
    /// completes the upload already. It first aborts an upload that began, which
    /// dropping this future cannot do.
    pub async fn run(
        self,
        destination: &impl ReplicaClient,
        host: &LtxHost,
        stopped: impl Future<Output = ()>,
    ) -> Result<FileInfo> {
        let Some((_, newest)) = self.sources.last() else {
            return Err(Error::Other("a merge needs a source".into()));
        };
        let (min_txid, max_txid) = (self.min_txid, newest.max_txid);
        let mut total = 0_u64;
        for (_, file) in &self.sources {
            let size = u64::try_from(file.size).map_err(|error| Error::Other(error.into()))?;
            total = total.saturating_add(size);
        }

        let (stop, stopping) = watch::channel(false);
        let slots = Semaphore::new(CONCURRENT_READS);
        let mut keys = Vec::with_capacity(self.sources.len());
        let mut arrivals = Vec::with_capacity(self.sources.len());
        let mut reads = Vec::with_capacity(self.sources.len());
        for &(client, ref file) in &self.sources {
            let size = file.size as u64;
            let (send, ranges) = mpsc::channel(1);
            keys.push((file.min_txid, file.max_txid));
            arrivals.push(Arrivals {
                ranges,
                bytes: Vec::new(),
                position: 0,
                missing: size,
            });
            let source = Source {
                client,
                file,
                range_bytes: range_bytes(size, total),
            };
            reads.push(source.read(send, &slots, stopping.clone()));
        }
        let mut compactor = Compactor::new(Vec::new(), arrivals);
        compactor.header_flags = HEADER_FLAG_NO_CHECKSUM;
        let merge = PageMerge {
            compactor,
            min_txid,
            keys,
            step: Step::Begin,
        };
        let (writer, parts) = FileParts::new(total);
        let merge = merge.run(writer, host, stopping);
        let upload = destination.write_ltx_file_from_parts(self.level, min_txid, max_txid, parts);

        // Each of the three ends when another one fails: it is the other end of
        // a channel. So all of them are awaited, and the first cause is kept.
        let work = pin!(join3(try_join_all(reads), merge, upload));
        let (reads, merge, upload) = match select(work, pin!(stopped)).await {
            Either::Left((done, _)) => done,
            Either::Right(((), work)) => {
                stop.send_replace(true);
                work.await
            }
        };
        reads?;
        merge?;
        upload
    }
}

/// How much one request reads of a file. A small merge reads each file at once.
/// Of a larger one, large files get the larger share, since most time goes there.
fn range_bytes(size: u64, total: u64) -> u64 {
    if total <= READ_BYTES {
        return size;
    }
    let share = u128::from(READ_BYTES / RANGES) * u128::from(size) / u128::from(total);
    (share as u64).clamp(MIN_RANGE_BYTES, MAX_RANGE_BYTES)
}

fn stopped_early() -> Error {
    Error::Other("the merge was stopped".into())
}

struct Source<'a, C> {
    client: &'a C,
    file: &'a FileInfo,
    range_bytes: u64,
}

impl<C: ReplicaClient> Source<'_, C> {
    /// Reads the file for the merge, a range ahead of it.
    async fn read(
        self,
        ranges: mpsc::Sender<Vec<u8>>,
        slots: &Semaphore,
        mut stopping: watch::Receiver<bool>,
    ) -> Result<()> {
        let size = self.file.size as u64;
        let mut offset = 0;
        while offset < size {
            let len = self.range_bytes.min(size - offset);
            let range = pin!(self.range(offset, len, slots));
            let stopped = pin!(stopping.wait_for(|stopped| *stopped));
            let range = match select(range, stopped).await {
                Either::Left((range, _)) => range?,
                Either::Right(_) => return Err(stopped_early()),
            };
            offset += len;
            if ranges.send(range).await.is_err() {
                // The merge ended, and knows why.
                return Ok(());
            }
        }
        Ok(())
    }

    async fn range(&self, offset: u64, len: u64, slots: &Semaphore) -> Result<Vec<u8>> {
        let FileInfo {
            level,
            min_txid,
            max_txid,
            ..
        } = *self.file;
        let _slot = slots
            .acquire()
            .await
            .map_err(|error| Error::Other(error.into()))?;
        let range = self
            .client
            .read_range(level, min_txid, max_txid, offset, len)
            .await?;
        if range.len() as u64 != len {
            return Err(Error::Other(
                "a source of a merge is shorter than listed".into(),
            ));
        }
        Ok(range)
    }
}

/// The merge of pages, which goes on whenever enough of every source arrived.
struct PageMerge {
    compactor: Compactor<Vec<u8>, Arrivals>,
    min_txid: TXID,
    /// The transactions that each source has to hold.
    keys: Vec<(TXID, TXID)>,
    step: Step,
}

#[derive(Clone, Copy)]
enum Step {
    Begin,
    Pages,
    Finish,
}

impl Step {
    /// How much it needs of every source that has so much left.
    fn needs(self) -> usize {
        match self {
            Self::Begin | Self::Pages => LARGEST_PAGE,
            Self::Finish => usize::MAX,
        }
    }
}

impl PageMerge {
    async fn run(
        mut self,
        output: FilePartsWriter,
        host: &LtxHost,
        stopping: watch::Receiver<bool>,
    ) -> Result<()> {
        loop {
            let needs = self.step.needs();
            for source in self.compactor.readers_mut() {
                source.wait_for(needs).await?;
            }
            let job = host.run_blocking(move || {
                let complete = self.advance();
                (self, complete)
            });
            let (merge, complete) = job.await.map_err(|error| Error::Other(error.into()))?;
            self = merge;
            let written = std::mem::take(self.compactor.writer_mut());
            if *stopping.borrow() {
                // Every source may have been read by now. Without its end, the
                // upload aborts.
                return Err(stopped_early());
            }
            if complete? {
                output.write_last(written).await;
                return Ok(());
            }
            if !output.write(written).await {
                // The upload ended, and knows why.
                return Ok(());
            }
        }
    }

    /// Merges what has arrived. True says that the merged file is complete.
    fn advance(&mut self) -> Result<bool> {
        while self.compactor.writer().len() < JOB_BYTES {
            let needs = self.step.needs();
            if !self.compactor.readers().all(|source| source.holds(needs)) {
                break;
            }
            match self.step {
                Step::Begin => {
                    self.compactor.begin(Some((self.min_txid, &self.keys)))?;
                    self.step = Step::Pages;
                }
                Step::Pages => {
                    if !self.compactor.merge_page()? {
                        self.step = Step::Finish;
                    }
                }
                Step::Finish => {
                    self.compactor.finish()?;
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
}

/// One source as the merge of pages reads it: what has arrived of it.
struct Arrivals {
    ranges: mpsc::Receiver<Vec<u8>>,
    bytes: Vec<u8>,
    /// Up to here the merge has read `bytes`.
    position: usize,
    /// How much of the file `ranges` still has to deliver.
    missing: u64,
}

impl Arrivals {
    /// Whether so much can be read now, or all that is left.
    fn holds(&self, bytes: usize) -> bool {
        self.missing == 0 || self.bytes.len() - self.position >= bytes
    }

    async fn wait_for(&mut self, bytes: usize) -> Result<()> {
        while !self.holds(bytes) {
            let Some(mut range) = self.ranges.recv().await else {
                return Err(Error::Other("a source of a merge ended early".into()));
            };
            self.missing = self.missing.saturating_sub(range.len() as u64);
            self.bytes.drain(..self.position);
            self.position = 0;
            self.bytes.append(&mut range);
        }
        Ok(())
    }
}

impl Read for Arrivals {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        let len = (&self.bytes[self.position..]).read(bytes)?;
        if len == 0 && !bytes.is_empty() && self.missing > 0 {
            // This is not the end of the file.
            return Err(std::io::Error::other("a page of a merge is too large"));
        }
        self.position += len;
        Ok(len)
    }
}

#[cfg(test)]
#[path = "merge_tests.rs"]
mod tests;
