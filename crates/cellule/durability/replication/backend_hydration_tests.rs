// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The background fill of paged cells: the real driver, over a bucket whose
//! page reads a test can hold back.

use super::*;
use crate::replica_storage::{with_range_readers, ReplicaRangeReaderFactory};
use cellule_ltx::{client::object_store::StoreRangeReader, paged::RangeReader, paged_vfs};
use std::sync::Condvar;

const A: &str = "Account:a";
const B: &str = "Account:b";

/// No pause between steps that a test would notice.
const FAST: u64 = 1 << 40;
/// A pause after the first step that outlasts any test.
const SLOW: u64 = 1;

/// Far more than any wait here needs, because a loaded machine can be slow.
const LIMIT: Duration = Duration::from_secs(30);

/// Records the cell of every page read, and holds the reads while it is shut.
#[derive(Default)]
struct Gate {
    state: Mutex<GateState>,
    changed: Condvar,
}

#[derive(Default)]
struct GateState {
    shut: bool,
    passes: usize,
    reads: Vec<String>,
}

impl Gate {
    /// Forgets the reads so far, and holds every later one.
    fn shut(&self) {
        *self.state.lock().unwrap() = GateState {
            shut: true,
            ..Default::default()
        };
    }

    /// Lets one held read through.
    fn pass_one(&self) {
        self.state.lock().unwrap().passes += 1;
        self.changed.notify_all();
    }

    fn open(&self) {
        self.state.lock().unwrap().shut = false;
        self.changed.notify_all();
    }

    fn reads(&self) -> Vec<String> {
        self.state.lock().unwrap().reads.clone()
    }

    fn enter(&self, cell: &str) -> cellule_ltx::Result<()> {
        let mut state = self.state.lock().unwrap();
        state.reads.push(cell.to_owned());
        // A test that failed lets nothing more through. Its held read must
        // still end, because the runtime waits for the thread that made it.
        let (mut state, held) = self
            .changed
            .wait_timeout_while(state, 2 * LIMIT, |state| state.shut && state.passes == 0)
            .unwrap();
        if held.timed_out() {
            return Err(cellule_ltx::Error::Other("the gate stayed shut".into()));
        }
        state.passes = state.passes.saturating_sub(1);
        Ok(())
    }
}

struct Readers {
    store: Arc<dyn ObjectStore>,
    gate: Arc<Gate>,
}

struct GatedReader {
    bucket: StoreRangeReader,
    gate: Arc<Gate>,
    cell: String,
}

#[async_trait::async_trait]
impl ReplicaRangeReaderFactory for Readers {
    async fn create(&self, prefix: &str) -> anyhow::Result<Box<dyn RangeReader>> {
        Ok(Box::new(GatedReader {
            bucket: StoreRangeReader::new(self.store.clone(), prefix.into()),
            gate: self.gate.clone(),
            cell: prefix.split('/').nth(1).unwrap_or_default().into(),
        }))
    }
}

impl RangeReader for GatedReader {
    fn read_range(
        &self,
        info: &cellule_ltx::FileInfo,
        offset: u64,
        len: u64,
    ) -> cellule_ltx::Result<Vec<u8>> {
        self.gate.enter(&self.cell)?;
        self.bucket.read_range(info, offset, len)
    }
}

/// A node that pages in cells an earlier owner left in the bucket. Each is
/// several reads long, and only one fills at a time.
struct Node {
    backend: LtxRepl,
    gate: Arc<Gate>,
    _directory: tempfile::TempDir,
}

impl Node {
    async fn start(cells: &[&str], rate: u64) -> anyhow::Result<Self> {
        let directory = tempfile::tempdir()?;
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let storage = ReplicaStorage::new(store.clone(), ReplicaStorageOptions::default())?;
        let options = |rate| ReplicationOptions {
            flush_interval: Duration::ZERO,
            compaction: None,
            paged_min_bytes: 0,
            hydrate_bytes_per_second: rate,
            hydration_concurrency: 1,
            ..Default::default()
        };
        let earlier = LtxRepl::start(&directory.path().join("a"), storage.clone(), options(0))?;
        for cell in cells {
            let active = earlier.activate(activation(cell, 1)).await?;
            rusqlite::Connection::open(&active.path)?.execute_batch(
                "CREATE TABLE data(payload); INSERT INTO data VALUES (randomblob(4 << 20))",
            )?;
            let synced = earlier.sync_wait(cell, 1, LIMIT).await;
            anyhow::ensure!(matches!(synced, SyncWait::Durable));
            earlier.close_in_place(cell, 1).await?;
        }
        let gate = Arc::new(Gate::default());
        let readers = Arc::new(Readers {
            store,
            gate: gate.clone(),
        });
        let backend = LtxRepl::start(
            &directory.path().join("b"),
            with_range_readers(storage, readers),
            options(rate),
        )?;
        backend.set_paged_fleet(true);
        Ok(Self {
            backend,
            gate,
            _directory: directory,
        })
    }

    /// Takes the cells over, then lets their fills start on a shut gate. Returns
    /// each cell's VFS once the first cell's fill holds the only permit, with its
    /// first read waiting at the gate.
    async fn take_over<const N: usize>(&self, cells: [&str; N]) -> anyhow::Result<[String; N]> {
        let hold = self.backend.hydrations.clone().acquire_owned().await?;
        let mut names = Vec::new();
        for cell in cells {
            let active = self.backend.activate(activation(cell, 2)).await?;
            names.push(active.vfs.expect("a takeover must page its cell in"));
        }
        self.gate.shut();
        drop(hold);
        eventually("the first fill reads", || self.gate.reads() == [cells[0]]).await;
        assert_eq!(self.vfses(), N);
        Ok(names.try_into().unwrap())
    }

    /// Fills that are running or queued.
    fn fills(&self) -> usize {
        let tasks = self.backend.tasks.inner.tasks.lock().unwrap();
        tasks
            .iter()
            .filter(|task| task.role == "ltx-hydration")
            .count()
    }

    /// VFSes that are not freed yet. Each owns one reader, which holds the gate
    /// beside the node and the factory.
    fn vfses(&self) -> usize {
        Arc::strong_count(&self.gate) - 2
    }
}

pub(super) fn activation(cell: &str, epoch: u64) -> ActivationOptions<'_> {
    ActivationOptions {
        cell,
        epoch,
        fresh: epoch == 1,
        took_over: epoch != 1,
        resume_local: false,
        prior: None,
    }
}

/// Nothing awaits a background fill, so a test polls for what it leaves behind.
async fn eventually(what: &str, mut ready: impl FnMut() -> bool) {
    within_limit(what, async {
        while !ready() {
            asyncrt::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
}

pub(super) async fn within_limit<T>(what: &str, work: impl std::future::Future<Output = T>) -> T {
    asyncrt::timeout(LIMIT, work)
        .await
        .unwrap_or_else(|_| panic!("timed out: {what}"))
}

pub(super) async fn in_domain(
    test: impl std::future::Future<Output = anyhow::Result<()>>,
) -> anyhow::Result<()> {
    let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain.run(test).await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn a_paged_cell_fills_until_it_holds_its_cut() -> anyhow::Result<()> {
    in_domain(async {
        let node = Node::start(&[A], FAST).await?;
        let [vfs] = node.take_over([A]).await?;
        assert!(!paged_vfs::hydration(&vfs).unwrap().complete());
        node.gate.open();
        eventually("the fill ends", || node.fills() == 0).await;
        assert!(paged_vfs::hydration(&vfs).unwrap().complete());

        // From here the cell needs nothing but its local file.
        node.gate.shut();
        let path = node.backend.db_path(A, 2);
        let payload = asyncrt::blocking(move || {
            paged_vfs::open_connection(path, Default::default(), &vfs)?.query_row(
                "SELECT hex(payload) FROM data",
                [],
                |row| row.get::<_, String>(0),
            )
        });
        assert_eq!(payload.await??.len(), 8 << 20);
        assert!(node.gate.reads().is_empty());
        Ok(())
    })
    .await
}

async fn a_close_ends_the_running_fill(fenced: bool) -> anyhow::Result<()> {
    in_domain(async {
        let node = Node::start(&[A, B], FAST).await?;
        let [a, b] = node.take_over([A, B]).await?;
        within_limit("a close must not wait for the bucket", async {
            match fenced {
                true => node.backend.close_in_place(A, 2).await,
                false => node.backend.release(A, 2).await,
            }
        })
        .await?;
        assert_eq!(paged_vfs::hydration(&a), None);

        // The held read returns. The next one has to be the second cell's, which
        // was waiting for the permit.
        node.gate.pass_one();
        eventually("another read", || node.gate.reads().len() > 1).await;
        assert_eq!(node.gate.reads(), [A, B]);
        node.gate.open();
        eventually("the second fill ends", || node.fills() == 0).await;
        assert!(paged_vfs::hydration(&b).unwrap().complete());
        assert_eq!(node.vfses(), 1, "the close must free the first cell's VFS");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_release_ends_the_running_fill() -> anyhow::Result<()> {
    a_close_ends_the_running_fill(false).await
}

#[tokio::test]
async fn a_fence_ends_the_running_fill() -> anyhow::Result<()> {
    a_close_ends_the_running_fill(true).await
}

#[tokio::test]
async fn a_close_ends_a_paused_or_queued_fill() -> anyhow::Result<()> {
    in_domain(async {
        let node = Node::start(&[A, B], SLOW).await?;
        let [a, _] = node.take_over([A, B]).await?;
        let held = paged_vfs::hydration(&a).unwrap().hydrated;
        node.gate.open();
        eventually("the first step ends", || {
            paged_vfs::hydration(&a).unwrap().hydrated >= held + HYDRATE_STEP_PAGES
        })
        .await;
        assert_eq!(node.fills(), 2);

        node.backend.close_in_place(B, 2).await?;
        eventually("the queued fill ends", || node.fills() == 1).await;
        node.backend.close_in_place(A, 2).await?;
        eventually("the paused fill ends", || node.fills() == 0).await;
        assert_eq!(node.vfses(), 0);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn local_shutdown_waits_for_one_read_and_frees_every_vfs() -> anyhow::Result<()> {
    in_domain(async {
        let node = Node::start(&[A, B], FAST).await?;
        node.take_over([A, B]).await?;

        // The durability owner stops the node in this order.
        let owner = node.backend.take_task_owner();
        owner.request_stop();
        node.backend.shutdown_local_fallback();
        node.gate.pass_one();
        within_limit("the tasks join", owner.join()).await;
        assert_eq!(node.gate.reads(), [A]);
        if let Some(close) = node.backend.start_close_local_replicas() {
            close.await?;
        }
        assert_eq!(node.vfses(), 0);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_dropped_replicator_frees_every_vfs() -> anyhow::Result<()> {
    in_domain(async {
        let node = Node::start(&[A], FAST).await?;
        node.take_over([A]).await?;
        let gate = node.gate.clone();
        drop(node);
        gate.open();
        eventually("the VFS is freed", || Arc::strong_count(&gate) == 1).await;
        Ok(())
    })
    .await
}
