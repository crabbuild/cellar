// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The history of a cell that one node keeps busy: how short it stays, and what
//! the next owner finds if this one stops, or loses the cell, at any request.
//!
//! Most level 0 files here repeat a few real transactions under new numbers. A
//! merge cannot tell, and ten thousand of them take seconds.

use super::hydration_tests::{activation, in_domain, within_limit};
use super::*;
use anyhow::Context as _;
use cellule_logic::history::{IMAGE_LEVEL, KEEP_REPLACED_MS, MAX_FILES, MERGED_LEVEL};
use cellule_ltx::ltx::{decode_file_pages, encode_file_v0_5_2, Header};
use cellule_ltx::{merge::FileMerge, paged_vfs, FileInfo};
use futures_util::future::{join, select, try_join, Either};
use futures_util::stream::{once, BoxStream, StreamExt, TryStreamExt};
use object_store::{memory::InMemory, path::Path as ObjectPath};
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

const CELL: &str = "Account:busy";
const LIMIT: Duration = Duration::from_secs(30);
/// How long a test lets others go first, if it cannot see that they wait.
const A_MOMENT: Duration = Duration::from_millis(50);

/// What becomes of an upload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fate {
    /// It waits until the test resumes it.
    Held,
    /// It arrives, but its answer gets lost.
    Unanswered,
    /// It arrives, and nothing after it.
    Last,
    /// The node's client panics.
    Panics,
}

/// The requests of one node.
#[derive(Debug, Default)]
struct Traffic {
    requests: AtomicUsize,
    /// Pages of listings. One has 1,000 names, as in S3.
    lists: AtomicUsize,
    /// The number of the request that waits until the test resumes it.
    hold: AtomicUsize,
    held: Notify,
    resume: Notify,
    /// No request reaches the bucket any more.
    cut: AtomicBool,
    /// The fate of the next upload whose path has such a part.
    fate: Mutex<Option<(&'static str, Fate)>>,
}

impl Traffic {
    async fn request(&self) -> object_store::Result<()> {
        let request = self.requests.fetch_add(1, SeqCst) + 1;
        if request == self.hold.load(SeqCst) {
            self.wait().await;
        }
        match self.cut.load(SeqCst) {
            true => Err(failure("the node lost the bucket")),
            false => Ok(()),
        }
    }

    async fn wait(&self) {
        self.held.notify_one();
        self.resume.notified().await;
    }

    fn decide(&self, part: &'static str, fate: Fate) {
        *self.fate.lock().unwrap() = Some((part, fate));
    }

    fn fate_of(&self, path: &ObjectPath) -> Option<Fate> {
        let mut next = self.fate.lock().unwrap();
        let next = next.take_if(|(part, _)| path.as_ref().contains(*part));
        next.map(|(_, fate)| fate)
    }

    /// Holds the request that comes after `requests` others.
    fn hold_after(&self, requests: usize) {
        self.hold
            .store(self.requests.load(SeqCst) + requests + 1, SeqCst);
    }
}

fn failure(cause: &'static str) -> object_store::Error {
    object_store::Error::Generic {
        store: "test",
        source: cause.into(),
    }
}

/// One node's way to the bucket.
#[derive(Debug)]
struct Link {
    bucket: Arc<InMemory>,
    traffic: Arc<Traffic>,
}

impl Link {
    fn listing(
        &self,
        prefix: Option<&ObjectPath>,
        offset: Option<&ObjectPath>,
    ) -> BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        let (bucket, traffic) = (self.bucket.clone(), self.traffic.clone());
        let (prefix, offset) = (prefix.cloned(), offset.cloned());
        once(async move {
            traffic.request().await?;
            let files = match offset {
                Some(offset) => bucket.list_with_offset(prefix.as_ref(), &offset),
                None => bucket.list(prefix.as_ref()),
            };
            traffic.lists.fetch_add(1, SeqCst);
            let files = files.enumerate().map(move |(number, file)| {
                if number > 0 && number % 1_000 == 0 {
                    traffic.lists.fetch_add(1, SeqCst);
                }
                file
            });
            Ok::<_, object_store::Error>(files)
        })
        .try_flatten()
        .boxed()
    }
}

impl std::fmt::Display for Link {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("one node's way to the bucket")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Link {
    async fn put_opts(
        &self,
        path: &ObjectPath,
        payload: object_store::PutPayload,
        options: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        let fate = self.traffic.fate_of(path);
        assert_ne!(fate, Some(Fate::Panics), "a test breaks this client");
        if fate == Some(Fate::Held) {
            self.traffic.wait().await;
        }
        self.traffic.request().await?;
        let result = self.bucket.put_opts(path, payload, options).await?;
        if fate == Some(Fate::Unanswered) {
            return Err(failure("the answer got lost"));
        }
        self.traffic.cut.fetch_or(fate == Some(Fate::Last), SeqCst);
        Ok(result)
    }

    async fn put_multipart_opts(
        &self,
        path: &ObjectPath,
        options: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.traffic.request().await?;
        self.bucket.put_multipart_opts(path, options).await
    }

    async fn get_opts(
        &self,
        path: &ObjectPath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.traffic.request().await?;
        self.bucket.get_opts(path, options).await
    }

    async fn delete(&self, path: &ObjectPath) -> object_store::Result<()> {
        self.traffic.request().await?;
        self.bucket.delete(path).await
    }

    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.listing(prefix, None)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&ObjectPath>,
        offset: &ObjectPath,
    ) -> BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.listing(prefix, Some(offset))
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.traffic.request().await?;
        self.traffic.lists.fetch_add(1, SeqCst);
        self.bucket.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &ObjectPath, to: &ObjectPath) -> object_store::Result<()> {
        self.traffic.request().await?;
        self.bucket.copy(from, to).await
    }

    async fn copy_if_not_exists(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
    ) -> object_store::Result<()> {
        self.traffic.request().await?;
        self.bucket.copy_if_not_exists(from, to).await
    }
}

/// A node that merges level 0 only when a test does it, and what it sends.
fn node(
    bucket: &Arc<InMemory>,
    adapt: impl FnOnce(&mut ReplicationOptions),
) -> anyhow::Result<(LtxRepl, Arc<Traffic>, tempfile::TempDir)> {
    let directory = tempfile::tempdir()?;
    let traffic = Arc::new(Traffic::default());
    let link = Link {
        bucket: bucket.clone(),
        traffic: traffic.clone(),
    };
    let mut options = ReplicationOptions {
        flush_interval: Duration::ZERO,
        compaction: Some(CompactionConfig {
            min_txids: u64::MAX,
            min_bytes: COMPACTION_MAX_INPUT_BYTES,
            concurrency: 1,
        }),
        paged_min_bytes: 0,
        hydrate_bytes_per_second: 0,
        ..Default::default()
    };
    adapt(&mut options);
    let storage = ReplicaStorage::new(Arc::new(link), ReplicaStorageOptions::default())?;
    let node = LtxRepl::start(directory.path(), storage, options)?;
    Ok((node, traffic, directory))
}

/// A paged cell reads all its pages at once, and then no earlier epoch.
fn fill(options: &mut ReplicationOptions) {
    options.hydrate_bytes_per_second = 1 << 40;
}

/// A node that claimed the cell.
struct Owner {
    node: LtxRepl,
    traffic: Arc<Traffic>,
    epoch: u64,
    path: PathBuf,
    vfs: Option<String>,
    _directory: tempfile::TempDir,
}

impl Owner {
    /// Opens the cell on a new node, page by page if `paged`.
    async fn claim(bucket: &Arc<InMemory>, epoch: u64, paged: bool) -> anyhow::Result<Self> {
        Self::claim_with(bucket, epoch, paged, |_| ()).await
    }

    async fn claim_with(
        bucket: &Arc<InMemory>,
        epoch: u64,
        paged: bool,
        adapt: impl FnOnce(&mut ReplicationOptions),
    ) -> anyhow::Result<Self> {
        Self::claim_on(node(bucket, adapt)?, epoch, paged).await
    }

    async fn claim_on(
        node: (LtxRepl, Arc<Traffic>, tempfile::TempDir),
        epoch: u64,
        paged: bool,
    ) -> anyhow::Result<Self> {
        let (node, traffic, directory) = node;
        node.set_paged_fleet(paged);
        let active = node.activate(activation(CELL, epoch)).await?;
        assert_eq!(active.vfs.is_some(), paged && epoch > 1);
        Ok(Self {
            node,
            traffic,
            epoch,
            path: active.path,
            vfs: active.vfs,
            _directory: directory,
        })
    }

    async fn sql<T: Send + 'static>(
        &self,
        work: impl FnOnce(&rusqlite::Connection) -> rusqlite::Result<T> + Send + 'static,
    ) -> anyhow::Result<T> {
        let (path, vfs) = (self.path.clone(), self.vfs.clone());
        let result = asyncrt::blocking(move || {
            let database = match vfs {
                Some(vfs) => paged_vfs::open_connection(path, Default::default(), &vfs)?,
                None => rusqlite::Connection::open(path)?,
            };
            work(&database)
        });
        Ok(within_limit("the database answers", result).await??)
    }

    async fn write(&self, n: i64) -> anyhow::Result<()> {
        self.sql(move |database| database.execute("UPDATE data SET n = ?1", [n]))
            .await?;
        let synced = self.node.sync_wait(CELL, self.epoch, LIMIT).await;
        anyhow::ensure!(matches!(synced, SyncWait::Durable));
        Ok(())
    }

    /// The last write. This also reads every page of the database.
    async fn read(&self) -> anyhow::Result<i64> {
        self.sql(|database| {
            let check: String =
                database.query_row("PRAGMA integrity_check", [], |row| row.get(0))?;
            assert_eq!(check, "ok");
            database.query_row("SELECT sum(length(payload)) FROM padding", [], |_| Ok(()))?;
            database.query_row("SELECT n FROM data", [], |row| row.get(0))
        })
        .await
    }

    fn handle(&self) -> CellHandle {
        self.node.cells.lock().unwrap()[&(CELL.to_owned(), self.epoch)].clone()
    }

    /// Merges level 0 into level 1.
    async fn compact(&self) -> CompactionOutcome {
        compact_cell(self.handle(), asyncrt::mono_ms(), "test", true, None).await
    }

    fn merges(&self) -> bool {
        let merges = self.node.history_merges.as_ref().unwrap();
        merges.runs(|_, _| true)
    }

    /// Waits until no merge of the history runs, or waits for its next attempt.
    async fn settle(&self) {
        self.settle_unless(&AtomicBool::new(false)).await;
    }

    /// The same, but only while this node owns the cell.
    async fn settle_unless(&self, claimed: &AtomicBool) {
        within_limit("the history is short", async {
            while self.merges() && !claimed.load(SeqCst) {
                asyncrt::sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
    }

    /// Whether the ownership record names this node. To read it is a request.
    async fn owns(&self, claimed: &AtomicBool) -> anyhow::Result<bool> {
        self.traffic.request().await?;
        Ok(!claimed.load(SeqCst))
    }

    /// Deletes what merges replaced, as the node does a minute later.
    async fn delete_replaced(&self, claimed: &AtomicBool) {
        self.delete_replaced_at(asyncrt::mono_ms() + KEEP_REPLACED_MS, claimed)
            .await;
    }

    async fn delete_replaced_at(&self, now_ms: u64, claimed: &AtomicBool) {
        for history in self.node.replaced_history_due(now_ms) {
            let is_owner = |cell: &str, epoch| {
                assert_eq!((cell, epoch), (CELL, self.epoch));
                self.owns(claimed)
            };
            history.delete_replaced(now_ms, is_owner).await;
        }
    }

    /// Deletes the epochs that no restore needs. None if there may be some, but
    /// this owner cannot tell yet.
    async fn delete_epochs(&self, claimed: &AtomicBool) -> anyhow::Result<Option<Vec<u64>>> {
        let owns = || self.owns(claimed);
        let outcome = self.node.gc_superseded_epochs(CELL, self.epoch, 0, owns);
        Ok(outcome.await?.map(|outcome| outcome.deleted))
    }

    /// Opens the same epoch again, after a clean or an unclean end.
    async fn reopen(&mut self, clean: bool) -> anyhow::Result<()> {
        match clean {
            true => self.node.close_for_reload(CELL, self.epoch).await?,
            false => self.node.close_in_place(CELL, self.epoch).await?,
        }
        let options = ActivationOptions {
            fresh: !clean,
            took_over: false,
            resume_local: clean,
            ..activation(CELL, self.epoch)
        };
        self.path = self.node.activate(options).await?.path;
        Ok(())
    }
}

/// A transaction that a test repeats under new numbers.
#[derive(Clone)]
struct Change {
    header: Header,
    pages: Vec<(u32, Vec<u8>)>,
    n: i64,
}

/// A cell with a history that grows by one merge at a time.
struct Busy {
    bucket: Arc<InMemory>,
    owner: Owner,
    changes: Vec<Change>,
    /// The last transaction, and what the cell holds since then.
    tail: u64,
    n: i64,
}

impl Busy {
    /// A cell with an image of about `payload` bytes. If `paged`, its owner took
    /// it over from an earlier one, and continues that one's history.
    async fn start(paged: bool, payload: usize) -> anyhow::Result<Self> {
        let bucket = Arc::new(InMemory::new());
        let mut owner = Owner::claim(&bucket, 1, paged).await?;
        owner
            .sql(move |database| {
                database.execute_batch(&format!(
                    "CREATE TABLE padding(payload);
                     INSERT INTO padding VALUES (randomblob({payload}));
                     CREATE TABLE data(n); INSERT INTO data VALUES (0)"
                ))
            })
            .await?;
        // The first file holds the whole database, and each later one a write.
        owner.write(0).await?;
        let mut changes = Vec::new();
        for n in 1..=3 {
            owner.write(n).await?;
            let client = direct(&bucket, 1);
            let files = client.ltx_files(0, TXID(0)).await?;
            let file = files.last().unwrap();
            let bytes = client
                .open_ltx_file(0, file.min_txid, file.max_txid)
                .await?;
            changes.push(Change {
                header: Header::parse(&bytes)?,
                pages: decode_file_pages(&bytes)?,
                n,
            });
        }
        if paged {
            owner.node.close_in_place(CELL, 1).await?;
            owner = Owner::claim(&bucket, 2, true).await?;
        }
        Self::of(bucket, owner, changes, 3).await
    }

    /// The cell of an owner that has just begun, and that holds `n`.
    async fn of(
        bucket: Arc<InMemory>,
        owner: Owner,
        changes: Vec<Change>,
        n: i64,
    ) -> anyhow::Result<Self> {
        let files = direct(&bucket, owner.epoch).ltx_files(0, TXID(0)).await?;
        Ok(Self {
            tail: files.last().unwrap().max_txid.0,
            bucket,
            owner,
            changes,
            n,
        })
    }

    /// The transaction that follows.
    fn next(&self) -> &Change {
        &self.changes[self.tail as usize % self.changes.len()]
    }

    /// Uploads one more transaction, as a file of this level.
    async fn upload(&mut self, level: i32) -> anyhow::Result<u64> {
        let Change { header, pages, n } = self.next();
        let txid = TXID(self.tail + 1);
        let header = Header {
            min_txid: txid,
            max_txid: txid,
            ..*header
        };
        let (bytes, n) = (encode_file_v0_5_2(&header, pages, 0)?, *n);
        let client = direct(&self.bucket, self.owner.epoch);
        client.write_ltx_file(level, txid, txid, &bytes).await?;
        (self.tail, self.n) = (txid.0, n);
        Ok(bytes.len() as u64)
    }

    async fn append(&mut self) -> anyhow::Result<()> {
        let uploaded = self.upload(0).await?;
        let handle = self.owner.handle();
        let compaction = handle.compaction.as_ref().unwrap();
        compaction.pending_bytes.fetch_add(uploaded, SeqCst);
        Ok(())
    }

    /// One more transaction, its merge into level 1, and what follows from it.
    async fn merge(&mut self) -> anyhow::Result<()> {
        self.append().await?;
        assert_eq!(self.owner.compact().await, CompactionOutcome::Advanced);
        self.owner.settle().await;
        Ok(())
    }

    /// Merges until one more starts a merge of the history.
    async fn merge_until_long(&mut self) -> anyhow::Result<()> {
        while self.restore_plan().await?.len() + 1 < MAX_FILES {
            self.merge().await?;
        }
        Ok(())
    }

    /// The files that a restore needs now.
    async fn restore_plan(&self) -> anyhow::Result<Vec<FileInfo>> {
        let plan = restore_plan(&self.bucket, self.owner.epoch).await?;
        assert_eq!(plan.last().unwrap().max_txid, TXID(self.tail));
        Ok(plan)
    }

    /// The files of the owner's epoch, by level.
    async fn files(&self) -> anyhow::Result<cellule_ltx::client::LtxLevels> {
        let client = direct(&self.bucket, self.owner.epoch);
        Ok(client.ltx_levels(&Semaphore::new(1)).await?)
    }
}

/// What a restore sees of the epochs up to this one.
async fn chain(
    bucket: &Arc<InMemory>,
    epoch: u64,
) -> anyhow::Result<EpochChain<ObjectStoreClient>> {
    let clients = (1..=epoch).map(|epoch| (epoch, direct(bucket, epoch)));
    Ok(EpochChain::build(clients.collect()).await?)
}

/// The files that a restore of an epoch needs.
async fn restore_plan(bucket: &Arc<InMemory>, epoch: u64) -> anyhow::Result<Vec<FileInfo>> {
    let chain = chain(bucket, epoch).await?;
    Ok(replica::calc_restore_plan(&chain, TXID(0)).await?)
}

/// What the cell holds for a reader that owns nothing.
async fn restored(reader: &LtxRepl) -> anyhow::Result<i64> {
    let snapshot = reader.restore_snapshot(CELL).await?.unwrap();
    let n = asyncrt::blocking(move || -> rusqlite::Result<i64> {
        let database = rusqlite::Connection::open(snapshot.path())?;
        let check: String = database.query_row("PRAGMA integrity_check", [], |row| row.get(0))?;
        assert_eq!(check, "ok");
        database.query_row("SELECT n FROM data", [], |row| row.get(0))
    });
    Ok(n.await??)
}

/// The size of the row that makes the image large. The image of a paged cell
/// stays in its earlier epoch. The other one is small enough to be merged, too.
fn image_payload(paged: bool) -> usize {
    match paged {
        true => 64 << 10,
        false => 1,
    }
}

/// The bucket past every node's link.
fn direct(bucket: &Arc<InMemory>, epoch: u64) -> ObjectStoreClient {
    let storage = ReplicaStorage::new(bucket.clone(), ReplicaStorageOptions::default());
    storage.unwrap().client_for(CELL, epoch)
}

/// About how often a cell merges in a minute, at a hundred writes a second.
const MERGES_A_MINUTE: usize = 24;

async fn ten_thousand_merges(paged: bool) -> anyhow::Result<()> {
    in_domain(async move {
        let mut cell = Busy::start(paged, image_payload(paged)).await?;
        let nobody = AtomicBool::new(false);
        let (mut most_needed, mut most_files, mut most_lists) = (0, 0, 0);
        for merge in 1..=10_000 {
            let lists = cell.owner.traffic.lists.load(SeqCst);
            cell.merge().await?;
            if merge % MERGES_A_MINUTE == 0 {
                cell.owner.delete_replaced(&nobody).await;
            }
            most_lists = most_lists.max(cell.owner.traffic.lists.load(SeqCst) - lists);
            most_needed = most_needed.max(cell.restore_plan().await?.len());
            most_files = most_files.max(cell.files().await?.iter().flatten().count());
        }
        // The sixteenth file starts a merge.
        assert!(most_needed < MAX_FILES, "a restore needs {most_needed}");
        // A merge of level 0 lists twice before it and once after it.
        assert!(most_lists <= 4, "one merge took {most_lists} listings");
        // Each merge leaves a file of level 0 and one of level 1 to delete.
        let replaced = 2 * MERGES_A_MINUTE + MERGES_A_MINUTE / 2;
        assert!(most_files < MAX_FILES + replaced, "{most_files} files");

        let next = Owner::claim(&cell.bucket, cell.owner.epoch + 1, paged).await?;
        assert_eq!(next.read().await?, cell.n);
        assert!(next.traffic.lists.load(SeqCst) <= 4);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn ten_thousand_merges_leave_a_short_history() -> anyhow::Result<()> {
    ten_thousand_merges(false).await
}

#[tokio::test]
async fn ten_thousand_merges_of_a_paged_cell_leave_a_short_history() -> anyhow::Result<()> {
    ten_thousand_merges(true).await
}

/// Another node takes the cell over while the owner waits at one request of a
/// round: a merge of level 0, one of the history, and a deletion. From then on
/// the owner is `gone`, or it goes on as if nothing had happened.
///
/// Returns false if the round needs fewer requests.
async fn a_takeover_at(request: usize, paged: bool, gone: bool) -> anyhow::Result<bool> {
    let mut cell = Busy::start(paged, image_payload(paged)).await?;
    cell.merge_until_long().await?;
    let (bucket, epoch) = (cell.bucket.clone(), cell.owner.epoch);
    let traffic = cell.owner.traffic.clone();
    let claimed = AtomicBool::new(false);
    traffic.hold_after(request);
    let next = {
        let round = pin!(async {
            cell.merge().await?;
            cell.owner.delete_replaced(&claimed).await;
            anyhow::Ok(())
        });
        let takeover = pin!(async {
            traffic.held.notified().await;
            claimed.store(true, SeqCst);
            let next = Owner::claim(&bucket, epoch + 1, true).await;
            traffic.cut.store(gone, SeqCst);
            traffic.resume.notify_one();
            next
        });
        match select(round, takeover).await {
            Either::Left((ended, _)) => {
                ended?;
                None
            }
            Either::Right((next, _)) if gone => Some(next?),
            Either::Right((next, round)) => {
                round.await?;
                Some(next?)
            }
        }
    };
    let Some(next) = next else {
        // The whole round leaves one file. An epoch that continues earlier ones
        // also keeps the file that it began with.
        let files = cell.files().await?;
        let left = files.iter().flatten();
        let left: Vec<_> = left.map(|file| (file.level, file.max_txid.0)).collect();
        match paged {
            true => assert_eq!(
                left,
                [(0, files[0][0].min_txid.0), (MERGED_LEVEL, cell.tail)]
            ),
            false => assert_eq!(left, [(IMAGE_LEVEL, cell.tail)]),
        }
        return Ok(false);
    };
    // The new owner planned its reads before the old one went on.
    assert_eq!(next.read().await?, cell.n, "at request {request}");
    next.write(-1).await?;
    // It also ends what a crash interrupted.
    next.settle().await;
    let plan = restore_plan(&bucket, epoch + 1).await?;
    assert!(plan.len() < MAX_FILES, "at request {request}");
    let last = Owner::claim(&bucket, epoch + 2, false).await?;
    assert_eq!(last.read().await?, -1, "at request {request}");
    Ok(true)
}

async fn a_takeover_at_every_request(paged: bool, gone: bool) -> anyhow::Result<()> {
    in_domain(async move {
        let mut requests = 0;
        while a_takeover_at(requests, paged, gone).await? {
            requests += 1;
        }
        // At least a read and a deletion of every file.
        assert!(requests > 2 * MAX_FILES, "a round has {requests} requests");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_crash_at_any_request_loses_nothing() -> anyhow::Result<()> {
    a_takeover_at_every_request(false, true).await
}

#[tokio::test]
async fn a_crash_of_a_paged_cell_at_any_request_loses_nothing() -> anyhow::Result<()> {
    a_takeover_at_every_request(true, true).await
}

#[tokio::test]
async fn an_owner_that_lost_the_cell_takes_nothing_from_the_next_one() -> anyhow::Result<()> {
    a_takeover_at_every_request(false, false).await
}

#[tokio::test]
async fn an_owner_that_lost_a_paged_cell_takes_nothing_from_the_next_one() -> anyhow::Result<()> {
    a_takeover_at_every_request(true, false).await
}

#[tokio::test]
async fn a_reopened_epoch_and_a_handoff_keep_the_history() -> anyhow::Result<()> {
    in_domain(async {
        let mut cell = Busy::start(false, 64 << 10).await?;
        let nobody = AtomicBool::new(false);
        let writes = 6 * MAX_FILES as i64;
        for n in 1..=writes {
            cell.owner.write(n).await?;
            cell.tail += 1;
            assert_eq!(cell.owner.compact().await, CompactionOutcome::Advanced);
            cell.owner.settle().await;
            assert!(cell.restore_plan().await?.len() < MAX_FILES);
            if n % 5 == 0 {
                cell.owner.delete_replaced(&nobody).await;
            }
            // Often enough to come before and after merges and deletions.
            if n % 7 == 0 {
                cell.owner.reopen(n % 2 == 0).await?;
                assert_eq!(cell.owner.read().await?, n);
            }
        }
        cell.owner.delete_replaced(&nobody).await;
        let files = cell.files().await?;
        assert!(files.iter().flatten().count() < MAX_FILES);

        cell.owner.node.evict(CELL, 1, false, None).await?;
        let next = Owner::claim(&cell.bucket, 2, false).await?;
        assert_eq!(next.read().await?, writes);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_merge_whose_answer_got_lost_still_counts() -> anyhow::Result<()> {
    in_domain(async {
        let mut cell = Busy::start(false, 64 << 10).await?;
        let traffic = cell.owner.traffic.clone();
        traffic.decide("/0002/", Fate::Unanswered);
        cell.merge_until_long().await?;
        // The merge is not repeated, since its file is there. Later merges and
        // the deletion count on it.
        for _ in 0..3 {
            cell.merge().await?;
        }
        assert!(traffic.fate.lock().unwrap().is_none());
        cell.owner.delete_replaced(&AtomicBool::new(false)).await;
        let files = cell.files().await?;
        assert_eq!(files[MERGED_LEVEL as usize].len(), 1);
        assert_eq!(files[1].len(), cell.restore_plan().await?.len() - 1);
        let next = Owner::claim(&cell.bucket, 2, false).await?;
        assert_eq!(next.read().await?, cell.n);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_late_upload_fails_only_one_merge() -> anyhow::Result<()> {
    in_domain(async {
        let mut cell = Busy::start(false, 64 << 10).await?;
        cell.merge().await?;
        // The merge of two transactions failed for its owner. The next one
        // held three, and only then the first file arrives.
        cell.append().await?;
        let min = TXID(cell.tail);
        let Change { header, pages, .. } = cell.next().clone();
        cell.append().await?;
        let header = Header {
            min_txid: min,
            max_txid: TXID(cell.tail),
            ..header
        };
        let late = encode_file_v0_5_2(&header, &pages, 0)?;
        cell.merge().await?;
        let client = direct(&cell.bucket, 1);
        client
            .write_ltx_file(1, min, header.max_txid, &late)
            .await?;

        cell.append().await?;
        assert_eq!(cell.owner.compact().await, CompactionOutcome::Failed);
        assert_eq!(cell.owner.compact().await, CompactionOutcome::Advanced);
        // The late file goes with the others that a restore does not need.
        let merged = cell.files().await?[1].len();
        cell.owner.delete_replaced(&AtomicBool::new(false)).await;
        assert_eq!(cell.files().await?[1].len(), merged - 1);
        cell.merge().await?;
        let next = Owner::claim(&cell.bucket, 2, false).await?;
        assert_eq!(next.read().await?, cell.n);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn an_operator_can_keep_replaced_files() -> anyhow::Result<()> {
    in_domain(async {
        let mut cell = Busy::start(true, 1).await?;
        let keep = |options: &mut ReplicationOptions| options.delete_replaced = false;
        cell.owner = Owner::claim_with(&cell.bucket, 3, true, keep).await?;
        cell.tail += 1;
        let merges = 2 * MAX_FILES;
        for _ in 0..merges {
            cell.merge().await?;
            cell.owner.delete_replaced(&AtomicBool::new(false)).await;
        }
        let files = cell.files().await?;
        assert_eq!(files[0].len(), merges + 1);
        assert_eq!(files[1].len(), merges);
        assert!(cell.restore_plan().await?.len() < MAX_FILES);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_node_that_stops_abandons_its_merges() -> anyhow::Result<()> {
    in_domain(async {
        let mut cell = Busy::start(false, 64 << 10).await?;
        let traffic = cell.owner.traffic.clone();
        cell.merge_until_long().await?;
        cell.append().await?;
        assert_eq!(cell.owner.compact().await, CompactionOutcome::Advanced);
        // The merge of the history reads sixteen files next.
        traffic.hold_after(2);
        within_limit("the merge reads", traffic.held.notified()).await;
        let tasks = cell.owner.node.take_task_owner();
        tasks.request_stop();
        within_limit("the merge ends", tasks.join()).await;
        assert!(cell.files().await?[MERGED_LEVEL as usize].is_empty());
        Ok(())
    })
    .await
}

/// Starts a merge of the history, and holds the upload of its file.
async fn hold_a_merged_file(cell: &mut Busy) -> anyhow::Result<()> {
    let traffic = cell.owner.traffic.clone();
    cell.merge_until_long().await?;
    traffic.decide("/0002/", Fate::Held);
    cell.append().await?;
    assert_eq!(cell.owner.compact().await, CompactionOutcome::Advanced);
    within_limit("the merge uploads its file", traffic.held.notified()).await;
    Ok(())
}

#[tokio::test]
async fn nothing_arrives_after_a_deletion() -> anyhow::Result<()> {
    in_domain(async {
        let mut cell = Busy::start(false, 64 << 10).await?;
        hold_a_merged_file(&mut cell).await?;
        // The store takes long to complete the upload. A handoff cannot wait
        // for all of that, but a deletion does.
        let node = &cell.owner.node;
        node.evict(CELL, 1, false, None).await?;
        assert!(!node.is_resident(CELL, 1));
        assert!(cell.owner.merges());
        assert!(node.ensure_erasure_idle(CELL).is_err());
        let arrival = async {
            asyncrt::sleep(A_MOMENT).await;
            cell.owner.traffic.resume.notify_one();
        };
        let (deleted, ()) = join(node.delete_streams(CELL, 1), arrival).await;
        deleted?;
        node.ensure_erasure_idle(CELL)?;
        assert_eq!(cell.files().await?.iter().flatten().count(), 0);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn nothing_arrives_after_a_handoff() -> anyhow::Result<()> {
    in_domain(async {
        let mut cell = Busy::start(false, 64 << 10).await?;
        hold_a_merged_file(&mut cell).await?;
        let node = &cell.owner.node;
        let arrival = async {
            within_limit("the cell closes", async {
                while node.is_resident(CELL, 1) {
                    asyncrt::sleep(Duration::from_millis(1)).await;
                }
            })
            .await;
            asyncrt::sleep(A_MOMENT).await;
            cell.owner.traffic.resume.notify_one();
        };
        let (evicted, ()) = join(node.evict(CELL, 1, false, None), arrival).await;
        evicted?;
        assert!(!cell.owner.merges());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_handoff_that_failed_does_not_stop_merges() -> anyhow::Result<()> {
    in_domain(async {
        let mut cell = Busy::start(false, 64 << 10).await?;
        let nobody = AtomicBool::new(false);
        let traffic = cell.owner.traffic.clone();
        for n in 1..=3 * MAX_FILES as i64 {
            cell.owner.write(n).await?;
            cell.tail += 1;
            if n % 10 == 0 {
                // The image of the handoff arrives, and nothing after it. It
                // ends inside the next file of level 1.
                traffic.decide("/0009/", Fate::Last);
                let evicted = cell.owner.node.evict(CELL, 1, false, None).await;
                assert_eq!(evicted.is_err(), n == 10, "only the first one has an image");
                if evicted.is_ok() {
                    break;
                }
                traffic.cut.store(false, SeqCst);
                assert_eq!(cell.files().await?[IMAGE_LEVEL as usize].len(), 1);
                continue;
            }
            assert_eq!(cell.owner.compact().await, CompactionOutcome::Advanced);
            cell.owner.settle().await;
            cell.owner.delete_replaced(&nobody).await;
            assert!(cell.restore_plan().await?.len() < MAX_FILES);
        }
        let next = Owner::claim(&cell.bucket, 2, false).await?;
        assert_eq!(next.read().await?, 20);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_merge_that_panics_does_not_stop_later_ones() -> anyhow::Result<()> {
    in_domain(async {
        let mut cell = Busy::start(false, 64 << 10).await?;
        cell.owner.traffic.decide("/0002/", Fate::Panics);
        cell.merge_until_long().await?;
        cell.merge().await?;
        assert_eq!(cell.restore_plan().await?.len(), MAX_FILES);
        cell.merge().await?;
        assert!(cell.restore_plan().await?.len() < MAX_FILES);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_long_history_of_an_earlier_owner_becomes_short() -> anyhow::Result<()> {
    in_domain(async {
        // As it is without merges of level 1.
        let mut cell = Busy::start(false, 1).await?;
        for _ in 0..500 {
            cell.upload(1).await?;
        }
        let next = Owner::claim(&cell.bucket, 2, true).await?;
        next.settle().await;
        assert!(restore_plan(&cell.bucket, 2).await?.len() < MAX_FILES);
        // It deletes only files of its own, and still reads the others.
        next.delete_replaced(&AtomicBool::new(false)).await;
        assert_eq!(cell.files().await?[1].len(), 500);
        assert_eq!(next.read().await?, cell.n);
        let last = Owner::claim(&cell.bucket, 3, false).await?;
        assert_eq!(last.read().await?, cell.n);
        Ok(())
    })
    .await
}

/// Continues the cell on a node whose first merge of the history fails.
async fn claim_without_a_merge(bucket: &Arc<InMemory>, epoch: u64) -> anyhow::Result<Owner> {
    let node = node(bucket, |_| ())?;
    node.1.decide("/0002/", Fate::Panics);
    let owner = Owner::claim_on(node, epoch, true).await?;
    owner.settle().await;
    Ok(owner)
}

#[tokio::test]
async fn an_owner_that_lost_the_cell_hides_no_earlier_epoch() -> anyhow::Result<()> {
    in_domain(async {
        let mut cell = Busy::start(false, 64 << 10).await?;
        let (bucket, changes) = (cell.bucket.clone(), cell.changes.clone());
        // Each file of the first epoch also holds a page of the padding. A merge
        // prefers small files, so the first one of the next owner takes its own
        // file, and the second one would not take the merged one.
        let client = direct(&bucket, 1);
        let mut database = std::collections::BTreeMap::new();
        for file in client.ltx_files(0, TXID(0)).await? {
            let bytes = client.open_ltx_file(0, file.min_txid, file.max_txid);
            database.extend(decode_file_pages(&bytes.await?)?);
        }
        let change = changes[0].clone();
        for (number, _) in &change.pages {
            database.remove(number);
        }
        cell.changes = database
            .into_iter()
            .map(|page| {
                let mut change = change.clone();
                change.pages.push(page);
                change.pages.sort_unstable_by_key(|(number, _)| *number);
                change
            })
            .collect();
        // One merge reads 32 files. These and one more would need two.
        while cell.restore_plan().await?.len() < 63 {
            cell.upload(1).await?;
        }

        let former = claim_without_a_merge(&bucket, 2).await?;
        let mut former = Busy::of(bucket.clone(), former, changes, cell.n).await?;
        let next = claim_without_a_merge(&bucket, 3).await?;
        next.write(-1).await?;
        // The former owner does not know yet. Its first merge holds what it
        // wrote since, so a restore ignores that file.
        former.merge().await?;
        let files = former.files().await?;
        assert_eq!(files[MERGED_LEVEL as usize].len(), 2);
        assert!(files[IMAGE_LEVEL as usize].is_empty());
        let last = Owner::claim(&bucket, 4, false).await?;
        assert_eq!(last.read().await?, -1);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn an_epoch_that_never_served_hides_no_write() -> anyhow::Result<()> {
    in_domain(async {
        let cell = Busy::start(true, 64 << 10).await?;
        let (bucket, former) = (cell.bucket, cell.owner);
        // The next owner has listed the history, but its first upload hangs.
        let (node, traffic, _directory) = node(&bucket, |_| ())?;
        node.set_paged_fleet(true);
        traffic.decide("/0000/", Fate::Held);
        let others = async {
            within_limit("the owner begins", traffic.held.notified()).await;
            // The former owner does not know yet. The owner after both finds and
            // serves this write, and changes other pages.
            former.write(-1).await?;
            let next = Owner::claim(&bucket, 4, true).await?;
            assert_eq!(next.read().await?, -1);
            next.sql(|database| {
                database.execute_batch("CREATE TABLE more(n); INSERT INTO more VALUES (4)")
            })
            .await?;
            let synced = next.node.sync_wait(CELL, 4, LIMIT).await;
            anyhow::ensure!(matches!(synced, SyncWait::Durable));
            traffic.resume.notify_one();
            anyhow::Ok(())
        };
        let (late, served) = join(node.activate(activation(CELL, 3)), others).await;
        served?;
        late?;
        // Now two epochs end where the last one begins, and one lacks the write.
        let [two, three, four] = [2, 3, 4].map(|epoch| direct(&bucket, epoch));
        let end = two.ltx_files(0, TXID(0)).await?.last().unwrap().max_txid;
        let late = three.ltx_files(0, TXID(0)).await?;
        assert_eq!((late.len(), late[0].max_txid), (1, end));
        assert_eq!(four.ltx_files(0, TXID(0)).await?[0].min_txid.0, end.0 + 1);

        let last = Owner::claim(&bucket, 5, false).await?;
        assert_eq!(last.read().await?, -1);
        let more = |database: &rusqlite::Connection| {
            database.query_row("SELECT n FROM more", [], |row| row.get::<_, i64>(0))
        };
        assert_eq!(last.sql(more).await?, 4);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_merge_can_outlive_the_epoch_that_it_read() -> anyhow::Result<()> {
    in_domain(async {
        let mut cell = Busy::start(true, 64 << 10).await?;
        let (bucket, changes) = (cell.bucket.clone(), cell.changes.clone());
        for _ in 0..3 {
            cell.merge().await?;
        }
        // An image that the owner of epoch 2 uploads, but that arrives late.
        let upload = Arc::new(InMemory::new());
        let history = chain(&bucket, 2).await?;
        let sources = restore_plan(&bucket, 2).await?;
        let image = FileMerge {
            sources: sources.into_iter().map(|file| (&history, file)).collect(),
            level: IMAGE_LEVEL,
            min_txid: TXID(1),
        };
        let never = std::future::pending();
        let (level, min, max) = image
            .run(&direct(&upload, 2), &LtxHost::default(), never)
            .await
            .map(|file| (file.level, file.min_txid, file.max_txid))?;
        let late = direct(&upload, 2).open_ltx_file(level, min, max).await?;

        // The next owner merges files of the first one. Meanwhile the image
        // arrives, so that epoch goes. The merged file arrives last.
        let next = Owner::claim_with(&bucket, 3, true, fill).await?;
        let mut next = Busy::of(bucket.clone(), next, changes, cell.n).await?;
        hold_a_merged_file(&mut next).await?;
        direct(&bucket, 2)
            .write_ltx_file(level, min, max, &late)
            .await?;
        let deleted = within_limit("the first epoch goes", async {
            loop {
                match next.owner.delete_epochs(&AtomicBool::new(false)).await? {
                    Some(deleted) => break anyhow::Ok(deleted),
                    None => asyncrt::sleep(Duration::from_millis(1)).await,
                }
            }
        })
        .await?;
        assert_eq!(deleted, [1]);
        next.owner.traffic.resume.notify_one();
        next.owner.settle().await;
        let merged = |file: &FileInfo| file.level == MERGED_LEVEL && file.min_txid < max;
        assert!(next.restore_plan().await?.iter().any(merged));
        let last = Owner::claim(&bucket, 4, false).await?;
        assert_eq!(last.read().await?, next.n);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_deletion_asks_last_whether_the_cell_was_claimed() -> anyhow::Result<()> {
    in_domain(async {
        let mut cell = Busy::start(true, 64 << 10).await?;
        let (bucket, traffic) = (cell.bucket.clone(), cell.owner.traffic.clone());
        cell.merge_until_long().await?;
        let n = cell.n;
        let (asked, claimed) = (AtomicBool::new(false), AtomicBool::new(false));
        // The deletion has listed the files, and now asks who owns the cell. A
        // slow clock tells it that every file has been there for a minute.
        let now_ms = asyncrt::mono_ms() + 10 * KEEP_REPLACED_MS;
        let histories = cell.owner.node.replaced_history_due(now_ms);
        assert_eq!(histories.len(), 1);
        traffic.hold_after(1);
        let deletion = async {
            let is_owner = |_: &str, _| async {
                asked.store(true, SeqCst);
                traffic.request().await?;
                Ok(!claimed.load(SeqCst))
            };
            histories[0].delete_replaced(now_ms, is_owner).await;
            anyhow::Ok(())
        };
        let takeover = async {
            within_limit("the deletion waits", traffic.held.notified()).await;
            assert!(asked.load(SeqCst));
            claimed.store(true, SeqCst);
            let next = Owner::claim(&bucket, 3, true).await?;
            // The former owner merges what the new one plans to read.
            cell.merge().await?;
            assert_eq!(cell.files().await?[MERGED_LEVEL as usize].len(), 1);
            traffic.resume.notify_one();
            anyhow::Ok(next)
        };
        let ((), next) = try_join(deletion, takeover).await?;
        assert_eq!(next.read().await?, n);
        Ok(())
    })
    .await
}

/// A reader waits at one request, and meanwhile the owner merges the history and
/// deletes what that replaced. Returns false if a restore needs fewer requests.
async fn a_deletion_at(cell: &mut Busy, request: usize) -> anyhow::Result<bool> {
    cell.merge_until_long().await?;
    let (reader, traffic, _directory) = node(&cell.bucket, |_| ())?;
    traffic.hold_after(request);
    let reading = pin!(restored(&reader));
    let deletion = pin!(async {
        traffic.held.notified().await;
        cell.merge().await?;
        cell.owner.delete_replaced(&AtomicBool::new(false)).await;
        traffic.resume.notify_one();
        anyhow::Ok(())
    });
    match select(reading, deletion).await {
        Either::Left((read, _)) => read.map(|_| false),
        Either::Right((deleted, reading)) => {
            deleted?;
            reading.await.map(|_| true)
        }
    }
}

#[tokio::test]
async fn a_reader_that_owns_nothing_survives_a_deletion() -> anyhow::Result<()> {
    in_domain(async {
        let mut cell = Busy::start(false, 64 << 10).await?;
        let mut requests = 0;
        while a_deletion_at(&mut cell, requests).await? {
            requests += 1;
        }
        assert!(requests >= MAX_FILES, "a restore has {requests} requests");
        Ok(())
    })
    .await
}

/// Numbers that only have to look uneven.
struct Uneven(u64);

impl Uneven {
    fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 16) as usize % bound
    }
}

impl Busy {
    /// What an owner does with a transaction, and sometimes with old files.
    async fn tend(&mut self, random: &mut Uneven, claimed: &AtomicBool) -> anyhow::Result<()> {
        let merged = self.owner.compact().await;
        self.owner.settle_unless(claimed).await;
        if random.below(4) == 0 {
            self.owner.delete_replaced(claimed).await;
        }
        if random.below(4) == 0 {
            self.owner.delete_epochs(claimed).await?;
        }
        anyhow::ensure!(merged == CompactionOutcome::Advanced);
        Ok(())
    }
}

/// A cell that moves from node to node. Each owner loses it at some request. Then
/// it is gone, or it goes on for a while until it notices.
async fn a_life(seed: u64) -> anyhow::Result<()> {
    let mut random = Uneven(seed);
    let mut cell = Busy::start(true, [1, 64 << 10][random.below(2)]).await?;
    let (bucket, changes) = (cell.bucket.clone(), cell.changes.clone());
    let (reader, _, _directory) = node(&bucket, |_| ())?;
    let nobody = AtomicBool::new(false);
    for epoch in 3..8 {
        for _ in 0..random.below(2 * MAX_FILES) {
            cell.append().await?;
            cell.tend(&mut random, &nobody).await?;
            cell.restore_plan().await?;
        }
        cell.append().await?;
        let (n, traffic) = (cell.n, cell.owner.traffic.clone());
        let (claimed, resumed) = (AtomicBool::new(false), Notify::new());
        let gone = random.below(2) == 0;
        let mut of_former = Uneven(random.0.rotate_left(32));
        traffic.hold_after(random.below(3 * MAX_FILES));
        let former = async {
            // What it still achieves does not matter, only what it breaks.
            let _ = cell.tend(&mut of_former, &claimed).await;
            traffic.held.notify_one();
            resumed.notified().await;
            for _ in 0..of_former.below(4) {
                let _ = cell.append().await;
                let _ = cell.tend(&mut of_former, &claimed).await;
            }
            let _ = asyncrt::timeout(A_MOMENT, cell.owner.settle()).await;
            anyhow::Ok(())
        };
        let successor = async {
            traffic.held.notified().await;
            claimed.store(true, SeqCst);
            let owner = match random.below(2) {
                0 => Owner::claim(&bucket, epoch, true).await?,
                _ => Owner::claim_with(&bucket, epoch, true, fill).await?,
            };
            let mut next = Busy::of(bucket.clone(), owner, changes.clone(), n).await?;
            for _ in 0..random.below(MAX_FILES) {
                next.append().await?;
                next.tend(&mut random, &nobody).await?;
            }
            traffic.cut.store(gone, SeqCst);
            traffic.resume.notify_one();
            resumed.notify_one();
            anyhow::Ok(next)
        };
        let ((), next) = try_join(former, successor).await?;
        // What the new owner opened from is still there, and so is what it added.
        assert_eq!(next.owner.read().await?, n);
        assert_eq!(restored(&reader).await?, next.n);
        cell = next;
    }
    Ok(())
}

#[tokio::test]
async fn a_cell_with_a_busy_life_loses_nothing() -> anyhow::Result<()> {
    in_domain(async {
        for life in 1..=16_u64 {
            let life = life.wrapping_mul(0x9E37_79B9_7F4A_7C15);
            a_life(life)
                .await
                .with_context(|| format!("life {life:#x}"))?;
        }
        Ok(())
    })
    .await
}
