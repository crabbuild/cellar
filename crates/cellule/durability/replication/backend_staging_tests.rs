// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A capture stages each cut in a local file. Uploads read those files without
//! holding up the next capture, and a merge removes the ones that it covers.

// The tests look at the staged files, and lose some, from outside the node.
#![allow(clippy::disallowed_methods)]

use super::eviction_tests::Bucket;
use super::hydration_tests::{activation, in_domain, within_limit};
use super::*;

const CELL: &str = "Account:a";
const NO_MERGE: u64 = u64::MAX;

/// A cell that the test writes and captures itself.
struct Fixture {
    _directory: tempfile::TempDir,
    bucket: Arc<Bucket>,
    node: LtxRepl,
    handle: CellHandle,
    writer: rusqlite::Connection,
}

impl Fixture {
    async fn start(min_txids: u64) -> anyhow::Result<Self> {
        let directory = tempfile::tempdir()?;
        let bucket = Arc::new(Bucket::default());
        let node = LtxRepl::start(
            directory.path(),
            ReplicaStorage::new(bucket.clone(), ReplicaStorageOptions::default())?,
            ReplicationOptions {
                flush_interval: Duration::ZERO,
                compaction: Some(CompactionConfig {
                    min_txids,
                    min_bytes: COMPACTION_MAX_INPUT_BYTES,
                    concurrency: 1,
                }),
                ..Default::default()
            },
        )?;
        let (handle, writer) = open(&node).await?;
        Ok(Self {
            _directory: directory,
            bucket,
            node,
            handle,
            writer,
        })
    }

    async fn upload(&self) {
        let limit = Duration::from_secs(60);
        let synced = self.node.sync_wait(CELL, 1, limit).await;
        assert!(matches!(synced, SyncWait::Durable));
    }

    async fn uploads(&self) -> anyhow::Result<Vec<(u64, u64)>> {
        let files = self.node.client_for(CELL, 1).ltx_files(0, TXID(0)).await?;
        let mut ranges: Vec<_> = files
            .iter()
            .map(|file| (file.min_txid.0, file.max_txid.0))
            .collect();
        ranges.sort_unstable();
        Ok(ranges)
    }

    /// Merge staged cuts into one object, as the compactor does with the rows
    /// that bundles hold.
    async fn merge(&self, first: u64, last: u64) -> anyhow::Result<()> {
        let mut cuts = Vec::new();
        for txid in first..=last {
            let cut = self.handle.staged.read_if(TXID(txid), |_| true)?;
            cuts.push(std::io::Cursor::new(cut.unwrap()));
        }
        let mut merge = cellule_ltx::compactor::Compactor::new(Vec::new(), cuts);
        merge.header_flags = cellule_ltx::ltx::HEADER_FLAG_NO_CHECKSUM;
        merge.compact()?;
        self.node
            .client_for(CELL, 1)
            .write_ltx_file(1, TXID(first), TXID(last), &merge.into_writer())
            .await?;
        credit_merge(&self.handle, self.handle.compaction.as_ref().unwrap(), last);
        prune_staged(&self.handle, last).await;
        Ok(())
    }

    /// The next owner finds every value from 1 to `last`, each of them once.
    async fn hand_over(self, last: u64) -> anyhow::Result<()> {
        self.node.release(CELL, 1).await?;
        let snapshot = self.node.restore_snapshot(CELL).await?.unwrap();
        let values = rusqlite::Connection::open(snapshot.path())?
            .prepare("SELECT value FROM data ORDER BY value")?
            .query_map([], |row| row.get(0))?
            .collect::<Result<Vec<u64>, _>>()?;
        assert_eq!(values, (1..=last).collect::<Vec<_>>());
        Ok(())
    }
}

async fn open(node: &LtxRepl) -> anyhow::Result<(CellHandle, rusqlite::Connection)> {
    let path = node.activate(activation(CELL, 1)).await?.path;
    let handle = node.cells.lock().unwrap()[&(CELL.to_owned(), 1)].clone();
    let writer = rusqlite::Connection::open(path)?;
    writer.execute_batch("CREATE TABLE data(value)")?;
    Ok((handle, writer))
}

fn write(writer: &rusqlite::Connection, value: u64) {
    writer
        .execute("INSERT INTO data VALUES (?1)", [value])
        .unwrap();
}

/// Stage one cut for each value. The first one also holds the table.
fn stage(handle: &Cell, writer: &rusqlite::Connection, values: impl IntoIterator<Item = u64>) {
    for value in values {
        write(writer, value);
        let mut replica = handle.replica.lock().unwrap();
        managed_db_mut(&mut replica).unwrap().capture().unwrap();
    }
}

fn position(handle: &Cell) -> u64 {
    let mut replica = handle.replica.lock().unwrap();
    managed_db_mut(&mut replica).unwrap().pos().unwrap().txid.0
}

/// The positions whose cuts are still in the cell's folder.
fn staged(handle: &Cell) -> Vec<u64> {
    let folder = &handle.compaction.as_ref().unwrap().local_path;
    let folder = cellule_ltx::ltx_level_dir(folder.to_str().unwrap(), 0);
    let mut cuts: Vec<_> = std::fs::read_dir(folder)
        .unwrap()
        .filter_map(|entry| {
            let name = entry.unwrap().file_name();
            let (first, last) = cellule_ltx::ltx::parse_filename(name.to_str()?).ok()?;
            assert_eq!(first, last);
            Some(last.0)
        })
        .collect();
    cuts.sort_unstable();
    cuts
}

/// Without this, a cell that never rests would fill the disk.
#[tokio::test]
async fn a_busy_cell_keeps_only_the_cuts_that_no_merge_covers() -> anyhow::Result<()> {
    in_domain(async {
        let cell = Fixture::start(4).await?;
        for value in 1..=40 {
            write(&cell.writer, value);
            cell.upload().await;
        }
        within_limit("the merges", async {
            // Three that wait for the next merge, and the newest one.
            while staged(&cell.handle).len() > 4 {
                asyncrt::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        assert_eq!(staged(&cell.handle).last(), Some(&position(&cell.handle)));
        write(&cell.writer, 41);
        cell.upload().await;
        cell.hand_over(41).await
    })
    .await
}

#[tokio::test]
async fn an_upload_sends_nothing_that_a_merge_covers() -> anyhow::Result<()> {
    in_domain(async {
        let cell = Fixture::start(NO_MERGE).await?;
        stage(&cell.handle, &cell.writer, 1..=10);
        cell.merge(1, 10).await?;
        assert_eq!(staged(&cell.handle), [10]);
        stage(&cell.handle, &cell.writer, 11..=80);
        // An upload takes 32 cuts at a time. A merge ends while the first group
        // is on its way, and removes cuts of the next one.
        let upload = async {
            cell.upload().await;
            Ok(())
        };
        cell.bucket
            .during_upload(upload, cell.merge(11, 70))
            .await?;
        assert_eq!(cell.uploads().await?, [(11, 42), (71, 80)]);
        assert_eq!(staged(&cell.handle), (71..=80).collect::<Vec<_>>());
        cell.hand_over(80).await
    })
    .await
}

#[tokio::test]
async fn a_bundle_captures_only_what_no_follower_proved() -> anyhow::Result<()> {
    in_domain(async {
        let cell = Fixture::start(NO_MERGE).await?;
        let handle = &cell.handle;
        let part = |mut budget| {
            bundle_part(handle, &mut budget).map(|part| {
                let rows: Vec<_> = part.rows.iter().map(|(txid, _)| *txid).collect();
                (rows, part.through, part.tickets)
            })
        };
        let whole = CaptureBudget::default;
        let proved = |tickets, position| {
            handle.shipped_txid.store(position, Ordering::SeqCst);
            handle.shipped_seq.store(tickets, Ordering::SeqCst);
        };
        stage(handle, &cell.writer, 1..=3);
        write(&cell.writer, 4);
        handle.req_seq.store(1, Ordering::SeqCst);
        proved(1, 3);
        assert_eq!(part(whole()), Some((vec![1, 2, 3], 3, 1)));
        assert_eq!(position(handle), 3, "the followers proved a captured cut");
        handle.req_seq.store(2, Ordering::SeqCst);
        assert_eq!(part(whole()), Some((vec![1, 2, 3, 4], 4, 2)));

        // A prefix of the cut proves no ticket.
        let two_rows = CaptureBudget {
            rows: 4094,
            ..Default::default()
        };
        assert_eq!(part(two_rows), Some((vec![1, 2], 2, 0)));
        cell.merge(1, 2).await?;
        assert_eq!(part(whole()), Some((vec![3, 4], 4, 2)));

        // A lost cut leaves its tickets to a direct upload.
        proved(2, 4);
        let folder = &handle.compaction.as_ref().unwrap().local_path;
        let lost = cellule_ltx::ltx_file_path(folder.to_str().unwrap(), 0, TXID(4), TXID(4));
        std::fs::remove_file(lost)?;
        assert_eq!(handle.bucket_through.load(Ordering::SeqCst), 0);
        assert_eq!(part(whole()), Some((vec![3], 3, 0)));
        assert_eq!(handle.bucket_through.load(Ordering::SeqCst), 2);
        Ok(())
    })
    .await
}

/// The merge that covers a cut credits it before it removes the file.
#[tokio::test]
async fn a_bundle_goes_on_behind_a_merge_that_overtakes_it() -> anyhow::Result<()> {
    in_domain(async {
        let cell = Fixture::start(NO_MERGE).await?;
        stage(&cell.handle, &cell.writer, 1..=9);
        let folder = &cell.handle.compaction.as_ref().unwrap().local_path;
        let path =
            |txid| cellule_ltx::ltx_file_path(folder.to_str().unwrap(), 0, TXID(txid), TXID(txid));
        let kept = [1, 2].map(|txid| (path(txid), std::fs::read(path(txid)).unwrap()));
        cell.merge(1, 5).await?;
        // The reader passed these two before the merge removed them.
        for (path, bytes) in kept {
            std::fs::write(path, bytes)?;
        }
        let answers = Mutex::new(vec![5, 5, 0]);
        let covered = || answers.lock().unwrap().pop().unwrap();
        let read = staged_rows(&cell.handle.staged, 9, covered, |_| true);
        assert!(read.failed.is_none());
        assert_eq!(read.through, 9);
        let rows: Vec<_> = read.rows.iter().map(|(txid, _)| *txid).collect();
        assert_eq!(rows, [6, 7, 8, 9]);
        Ok(())
    })
    .await
}

/// A stream can start again at the same epoch, and its new cuts then take the
/// names of the old ones.
#[tokio::test]
async fn work_that_outlives_a_cell_leaves_its_successor_alone() -> anyhow::Result<()> {
    in_domain(async {
        let cell = Fixture::start(NO_MERGE).await?;
        stage(&cell.handle, &cell.writer, 1..=5);
        cell.handle.req_seq.store(1, Ordering::SeqCst);
        cell.handle.shipped_txid.store(5, Ordering::SeqCst);
        cell.handle.shipped_seq.store(1, Ordering::SeqCst);
        cell.node.delete_local(CELL, 1);
        let (next, writer) = open(&cell.node).await?;
        stage(&next, &writer, 1..=5);
        prune_staged(&cell.handle, 5).await;
        assert_eq!(staged(&next), [1, 2, 3, 4, 5]);
        cell.handle.durable_txid.store(0, Ordering::SeqCst);
        assert!(bundle_part(&cell.handle, &mut CaptureBudget::default()).is_none());
        Ok(())
    })
    .await
}

/// No log has to keep the rows of a deleted stream, but the next stream of the
/// same name and epoch has rows of its own.
#[tokio::test]
async fn a_deleted_stream_counts_as_covered_until_it_opens_again() -> anyhow::Result<()> {
    in_domain(async {
        let cell = Fixture::start(NO_MERGE).await?;
        stage(&cell.handle, &cell.writer, 1..=5);
        assert_eq!(cell.node.covered_txid(CELL, 1, 5).await, 0);
        cell.node.delete_local(CELL, 1);
        assert_eq!(cell.node.covered_txid(CELL, 1, 5).await, u64::MAX);
        let _next = open(&cell.node).await?;
        assert_eq!(cell.node.covered_txid(CELL, 1, 5).await, 0);
        cell.node.discard(CELL, 1);
        assert_eq!(cell.node.covered_txid(CELL, 1, 5).await, 0);
        Ok(())
    })
    .await
}

/// A facet that nobody opened in this epoch has only a tail, and its deletion
/// takes the objects that told how far the bucket covers it.
#[tokio::test]
async fn a_closed_stream_counts_as_covered_once_it_is_deleted() -> anyhow::Result<()> {
    in_domain(async {
        for acknowledged in [0, 5] {
            let cell = Fixture::start(NO_MERGE).await?;
            stage(&cell.handle, &cell.writer, 1..=5);
            cell.handle
                .shipped_txid
                .store(acknowledged, Ordering::SeqCst);
            cell.node.discard(CELL, 1);
            assert_eq!(cell.node.covered_txid(CELL, 1, 5).await, 0);
            cell.node.delete_streams(CELL, 1).await?;
            assert_eq!(cell.node.covered_txid(CELL, 1, 5).await, u64::MAX);
            assert!(cell.node.all_tails_tiered());
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_cell_restarts_its_wal_long_before_it_truncates_it() -> anyhow::Result<()> {
    in_domain(async {
        let cell = Fixture::start(NO_MERGE).await?;
        let queue = format!("{}:jobs", crate::deploy::QUEUE_CLASS);
        cell.node.activate(activation(&queue, 1)).await?;
        // A Queue's image can hold every message that waits.
        for (name, truncate) in [(CELL, 2048), (queue.as_str(), 0)] {
            let handle = cell.node.cells.lock().unwrap()[&(name.to_owned(), 1)].clone();
            let mut replica = handle.replica.lock().unwrap();
            let db = managed_db_mut(&mut replica).unwrap();
            let limits = (db.min_checkpoint_page_n, db.truncate_page_n);
            assert_eq!(limits, (512, truncate), "{name}");
        }
        Ok(())
    })
    .await
}
