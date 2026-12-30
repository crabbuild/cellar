// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! An eviction or a release uploads a cell's last rows, closes its file and keeps
//! it for the next epoch. A fence or a shutdown can close the cell during that
//! upload, and the next epoch still has to find every row.
//!
//! A later process may open a kept file. No sync covers it while the cell runs,
//! so the node keeps it only if the sync at its close succeeds.

use super::hydration_tests::{activation, in_domain, within_limit};
use super::*;
use cellule_ltx::{DirectFileSystem, FileSystem as _};
use object_store::{memory::InMemory, path::Path as ObjectPath};

const CELL: &str = "Account:a";

/// A bucket that can hold one write back.
#[derive(Debug, Default)]
pub(super) struct Bucket {
    objects: InMemory,
    hold_next: AtomicBool,
    held: Notify,
    resume: Notify,
}

impl Bucket {
    fn start_node(self: &Arc<Self>, directory: &Path) -> anyhow::Result<LtxRepl> {
        LtxRepl::start(
            directory,
            ReplicaStorage::new(self.clone(), ReplicaStorageOptions::default())?,
            ReplicationOptions {
                flush_interval: Duration::ZERO,
                compaction: None,
                paged_min_bytes: 0,
                hydrate_bytes_per_second: 0,
                ..Default::default()
            },
        )
    }

    /// Runs `work`, and runs `meanwhile` while the first write of `work` is held.
    pub(super) async fn during_upload<T>(
        &self,
        work: impl std::future::Future<Output = anyhow::Result<T>>,
        meanwhile: impl std::future::Future<Output = anyhow::Result<()>>,
    ) -> anyhow::Result<()> {
        self.hold_next.store(true, Ordering::SeqCst);
        let meanwhile = async {
            self.held.notified().await;
            meanwhile.await?;
            self.resume.notify_one();
            anyhow::Ok(())
        };
        within_limit("the upload", async { tokio::try_join!(work, meanwhile) })
            .await
            .map(drop)
    }
}

impl std::fmt::Display for Bucket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("bucket with a held write")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Bucket {
    async fn put_opts(
        &self,
        path: &ObjectPath,
        payload: object_store::PutPayload,
        options: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if self.hold_next.swap(false, Ordering::SeqCst) {
            self.held.notify_one();
            self.resume.notified().await;
        }
        self.objects.put_opts(path, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        path: &ObjectPath,
        options: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.objects.put_multipart_opts(path, options).await
    }

    async fn get_opts(
        &self,
        path: &ObjectPath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.objects.get_opts(path, options).await
    }

    async fn delete(&self, path: &ObjectPath) -> object_store::Result<()> {
        self.objects.delete(path).await
    }

    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.objects.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.objects.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &ObjectPath, to: &ObjectPath) -> object_store::Result<()> {
        self.objects.copy(from, to).await
    }

    async fn copy_if_not_exists(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
    ) -> object_store::Result<()> {
        self.objects.copy_if_not_exists(from, to).await
    }
}

/// The same node claims the cell for the next epoch, so it may reuse a local file.
async fn claim_again(node: &LtxRepl, epoch: u64) -> anyhow::Result<()> {
    node.set_paged_fleet(false);
    let options = ActivationOptions {
        took_over: false,
        ..activation(CELL, epoch)
    };
    let active = node.activate(options).await?;
    let database = rusqlite::Connection::open(&active.path)?;
    let check = database.query_row("PRAGMA integrity_check(1)", [], |row| {
        row.get::<_, String>(0)
    })?;
    assert_eq!(check, "ok");
    let last = database.query_row(
        "SELECT payload FROM data ORDER BY rowid DESC LIMIT 1",
        [],
        |row| row.get::<_, String>(0),
    )?;
    assert_eq!(last, "acknowledged");
    Ok(())
}

/// The cell is paged in, so its local file has holes.
async fn a_fence_during_the_last_upload(evicting: bool) -> anyhow::Result<()> {
    in_domain(async move {
        let directory = tempfile::tempdir()?;
        let bucket = Arc::new(Bucket::default());
        let earlier = bucket.start_node(&directory.path().join("a"))?;
        let active = earlier.activate(activation(CELL, 1)).await?;
        rusqlite::Connection::open(&active.path)?.execute_batch(
            "CREATE TABLE data(payload); INSERT INTO data VALUES (randomblob(4 << 20))",
        )?;
        earlier.release(CELL, 1).await?;

        let node = bucket.start_node(&directory.path().join("b"))?;
        node.set_paged_fleet(true);
        let active = node.activate(activation(CELL, 2)).await?;
        let vfs = active.vfs.expect("a takeover must page its cell in");
        asyncrt::blocking(move || {
            cellule_ltx::paged_vfs::open_connection(&active.path, Default::default(), &vfs)?
                .execute_batch("INSERT INTO data VALUES ('acknowledged')")
        })
        .await??;

        let last_upload = async {
            match evicting {
                true => node.evict(CELL, 2, true, None).await.map(drop),
                false => node.release(CELL, 2).await,
            }
        };
        bucket
            .during_upload(last_upload, node.close_in_place(CELL, 2))
            .await?;
        claim_again(&node, 3).await
    })
    .await
}

#[tokio::test]
async fn a_fence_during_an_eviction_loses_no_row() -> anyhow::Result<()> {
    a_fence_during_the_last_upload(true).await
}

#[tokio::test]
async fn a_fence_during_a_release_loses_no_row() -> anyhow::Result<()> {
    a_fence_during_the_last_upload(false).await
}

/// The cell is whole, but its rows are still in the WAL.
#[tokio::test]
async fn a_shutdown_during_an_eviction_loses_no_row() -> anyhow::Result<()> {
    in_domain(async {
        let directory = tempfile::tempdir()?;
        let bucket = Arc::new(Bucket::default());
        let node = bucket.start_node(directory.path())?;
        let active = node.activate(activation(CELL, 1)).await?;
        rusqlite::Connection::open(&active.path)?.execute_batch(
            "CREATE TABLE data(payload); INSERT INTO data VALUES ('acknowledged')",
        )?;

        let shutdown = async {
            node.shutdown_local_fallback();
            Ok(())
        };
        bucket
            .during_upload(node.evict(CELL, 1, true, None), shutdown)
            .await?;
        if let Some(close) = node.start_close_local_replicas() {
            close.await?;
        }
        drop(node);
        claim_again(&bucket.start_node(directory.path())?, 2).await
    })
    .await
}

/// A disk that syncs everything except a cell's database.
struct RefusedDatabaseSync;

impl cellule_ltx::FileSystem for RefusedDatabaseSync {
    fn read(&self, path: &Path) -> std::io::Result<Vec<u8>> {
        DirectFileSystem.read(path)
    }

    fn read_dir(&self, path: &Path) -> std::io::Result<Vec<cellule_ltx::HostDirEntry>> {
        DirectFileSystem.read_dir(path)
    }

    fn metadata(&self, path: &Path) -> std::io::Result<cellule_ltx::HostMetadata> {
        DirectFileSystem.metadata(path)
    }

    fn create(&self, path: &Path) -> std::io::Result<cellule_ltx::HostFile> {
        DirectFileSystem.create(path)
    }

    fn open(&self, path: &Path) -> std::io::Result<cellule_ltx::HostFile> {
        DirectFileSystem.open(path)
    }

    fn write(&self, path: &Path, bytes: &[u8]) -> std::io::Result<()> {
        DirectFileSystem.write(path, bytes)
    }

    fn sync_all(&self, path: &Path) -> std::io::Result<()> {
        if path.ends_with("db.sqlite") {
            return Err(std::io::Error::other("injected database sync failure"));
        }
        DirectFileSystem.sync_all(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()> {
        DirectFileSystem.rename(from, to)
    }

    fn remove_file(&self, path: &Path) -> std::io::Result<()> {
        DirectFileSystem.remove_file(path)
    }

    fn remove_dir_all(&self, path: &Path) -> std::io::Result<()> {
        DirectFileSystem.remove_dir_all(path)
    }

    fn create_dir_all(&self, path: &Path) -> std::io::Result<()> {
        DirectFileSystem.create_dir_all(path)
    }
}

/// Runs `test` with a cell that has one acknowledged row, on a node with `files`.
async fn with_a_cell(
    files: impl cellule_ltx::FileSystem + 'static,
    test: impl AsyncFnOnce(&LtxRepl) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let handle = tokio::runtime::Handle::current();
    let domain = asyncrt::ExecutionDomain::with_filesystem(handle, Arc::new(files), None);
    let result = domain
        .run(async {
            let directory = tempfile::tempdir()?;
            let node = Arc::new(Bucket::default()).start_node(directory.path())?;
            let active = node.activate(activation(CELL, 1)).await?;
            rusqlite::Connection::open(&active.path)?.execute_batch(
                "CREATE TABLE data(payload); INSERT INTO data VALUES ('acknowledged')",
            )?;
            test(&node).await
        })
        .await?;
    domain.shutdown().await;
    result
}

async fn release_and_claim_again(node: &LtxRepl, kept: bool) -> anyhow::Result<()> {
    node.release(CELL, 1).await?;
    let copy = node.db_path(CELL, 1).with_extension("evicted");
    assert_eq!(DirectFileSystem.metadata(&copy).is_ok(), kept);
    claim_again(node, 2).await
}

#[tokio::test]
async fn a_release_keeps_the_database_for_the_next_epoch() -> anyhow::Result<()> {
    with_a_cell(DirectFileSystem, async |node| {
        release_and_claim_again(node, true).await
    })
    .await
}

#[tokio::test]
async fn a_release_keeps_no_database_that_the_disk_may_lose() -> anyhow::Result<()> {
    with_a_cell(RefusedDatabaseSync, async |node| {
        release_and_claim_again(node, false).await
    })
    .await
}

/// The first sync after a checkpoint fails off the commit path. A later commit
/// must not be proved on top of a page that the disk may have lost.
#[tokio::test]
async fn a_failed_sync_behind_a_checkpoint_fails_the_next_proof() -> anyhow::Result<()> {
    with_a_cell(RefusedDatabaseSync, async |node| {
        let writer = rusqlite::Connection::open(node.db_path(CELL, 1))?;
        let limit = Duration::from_secs(60);
        // Nothing has synced the database before the first checkpoint.
        assert!(matches!(
            node.sync_wait(CELL, 1, limit).await,
            SyncWait::Durable
        ));
        // More pages than a capture leaves to the WAL.
        writer.execute("INSERT INTO data VALUES (randomblob(5 << 20))", [])?;
        within_limit("the sync behind the checkpoint fails", async {
            loop {
                match node.sync_wait(CELL, 1, limit).await {
                    SyncWait::Durable => asyncrt::sleep(Duration::from_millis(1)).await,
                    SyncWait::Failed => return anyhow::Ok(()),
                    SyncWait::Unsupported => anyhow::bail!("the cell left"),
                }
                writer.execute("INSERT INTO data VALUES ('later')", [])?;
            }
        })
        .await
    })
    .await
}

#[tokio::test]
async fn a_reload_cannot_be_certified_without_its_database_on_disk() -> anyhow::Result<()> {
    with_a_cell(RefusedDatabaseSync, async |node| {
        let error = node.close_for_reload(CELL, 1).await.unwrap_err();
        assert!(
            error.to_string().contains("injected database sync failure"),
            "{error:#}"
        );
        Ok(())
    })
    .await
}
