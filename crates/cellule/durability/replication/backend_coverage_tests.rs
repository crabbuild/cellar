// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Historical coverage is a cache, not a process-lifetime epoch inventory.
use super::*;

#[tokio::test]
async fn fixed_population_epoch_churn_keeps_coverage_memory_bounded() -> anyhow::Result<()> {
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let directory = tempfile::tempdir()?;
            let storage = ReplicaStorage::new(
                Arc::new(object_store::memory::InMemory::new()),
                ReplicaStorageOptions::default(),
            )?;
            let backend = LtxRepl::start(
                directory.path(),
                storage,
                ReplicationOptions {
                    flush_interval: Duration::ZERO,
                    compaction: None,
                    ..Default::default()
                },
            )?;
            for epoch in 1..=128 {
                for cell in 0..128 {
                    backend.note_covered(&format!("Counter:churn-{cell}"), epoch, epoch);
                }
                assert!(
                    backend.covered_by_cell.lock().unwrap().len() <= 4096,
                    "historical epochs grew beyond the coverage cache budget"
                );
            }
            Ok::<_, anyhow::Error>(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn evicted_coverage_reloads_durable_state_and_retries_failed_reads() -> anyhow::Result<()> {
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let directory = tempfile::tempdir()?;
            let objects = tempfile::tempdir_in(directory.path())?;
            let database = objects.path().join("objects.sqlite");
            let backup = directory.path().join("unavailable-objects");
            let store = Arc::new(crate::local_store::LocalStore::open(&database)?);
            let backend = LtxRepl::start(
                &directory.path().join("node"),
                ReplicaStorage::new(store, ReplicaStorageOptions::default())?,
                ReplicationOptions {
                    coverage_cache_entries: 1,
                    flush_interval: Duration::ZERO,
                    compaction: None,
                    ..Default::default()
                },
            )?;
            let cell = "Counter:coverage";
            let key = (cell.to_owned(), 1);
            let active = backend
                .activate(ActivationOptions {
                    cell,
                    epoch: 1,
                    fresh: true,
                    took_over: false,
                    resume_local: false,
                    prior: None,
                })
                .await?;
            let host = backend.ltx_host.clone();
            host.run_blocking(move || -> anyhow::Result<()> {
                let writer = rusqlite::Connection::open(active.path)?;
                writer.execute_batch("CREATE TABLE value(n); INSERT INTO value VALUES (41)")?;
                Ok(())
            })
            .await??;
            assert!(matches!(
                backend.sync_wait(cell, 1, Duration::from_secs(5)).await,
                SyncWait::Durable
            ));
            backend.release(cell, 1).await?;
            assert!(!backend.cells.lock().unwrap().contains_key(&key));
            let through = backend.covered_txid(cell, 1, 1).await;
            assert!(through > 0 && through < u64::MAX);
            backend.note_covered("Counter:other", 1, 0);
            assert!(backend.covered_by_cell.lock().unwrap().get(&key).is_none());
            // Hide the whole disposable store, including its committed WAL.
            // Reads must fail without recreating the store or caching zero
            // coverage. Moving only the main file loses uncheckpointed writes.
            let filesystem = host.filesystem();
            let original = objects.path().to_path_buf();
            let held = backup.clone();
            host.run_blocking(move || filesystem.rename(&original, &held))
                .await??;
            assert!(backend
                .client_for(cell, 1)
                .max_txid_all_levels()
                .await
                .is_err());
            assert_eq!(backend.covered_txid(cell, 1, through).await, 0);
            assert!(backend.covered_by_cell.lock().unwrap().get(&key).is_none());
            let filesystem = host.filesystem();
            let original = objects.path().to_path_buf();
            host.run_blocking(move || filesystem.rename(&backup, &original))
                .await??;
            assert_eq!(backend.covered_txid(cell, 1, through).await, through);
            assert_eq!(
                backend.covered_by_cell.lock().unwrap().get(&key),
                Some(&through)
            );
            let snapshot = backend
                .restore_snapshot(cell)
                .await?
                .expect("durable snapshot after cache eviction");
            let restored = host
                .run_blocking(move || -> anyhow::Result<i64> {
                    let connection = rusqlite::Connection::open(snapshot.path())?;
                    Ok(connection.query_row("SELECT n FROM value", [], |row| row.get(0))?)
                })
                .await??;
            assert_eq!(restored, 41);
            // A successful empty listing is cacheable, unlike the failed listing.
            assert_eq!(backend.covered_txid("Counter:empty", 1, 1).await, 0);
            assert_eq!(
                backend
                    .covered_by_cell
                    .lock()
                    .unwrap()
                    .get(&("Counter:empty".into(), 1)),
                Some(&0)
            );
            Ok::<_, anyhow::Error>(())
        })
        .await?;
    domain.shutdown().await;
    result
}

/// Count GETs of permanent retirement records, which a settled idle node
/// used to issue on every coverage question, nearly all answered 404.
#[derive(Debug)]
struct RetirementReads {
    store: Arc<dyn ObjectStore>,
    reads: std::sync::atomic::AtomicUsize,
}

impl RetirementReads {
    fn count(&self) -> usize {
        self.reads.load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl std::fmt::Display for RetirementReads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("retirement read counter")
    }
}

#[async_trait::async_trait]
impl ObjectStore for RetirementReads {
    async fn put_opts(
        &self,
        path: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.store.put_opts(path, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        path: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.store.put_multipart_opts(path, opts).await
    }

    async fn get_opts(
        &self,
        path: &object_store::path::Path,
        opts: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if path.as_ref().starts_with("cell-retirement/records/") {
            self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        self.store.get_opts(path, opts).await
    }

    async fn delete(&self, path: &object_store::path::Path) -> object_store::Result<()> {
        self.store.delete(path).await
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.store.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.store.list_with_delimiter(prefix).await
    }

    async fn copy(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
    ) -> object_store::Result<()> {
        self.store.copy(from, to).await
    }

    async fn copy_if_not_exists(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
    ) -> object_store::Result<()> {
        self.store.copy_if_not_exists(from, to).await
    }
}

#[tokio::test]
async fn idle_coverage_questions_do_not_poll_missing_retirement_records() -> anyhow::Result<()> {
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let directory = tempfile::tempdir()?;
            let objects: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
            let counted = Arc::new(RetirementReads {
                store: objects.clone(),
                reads: Default::default(),
            });
            let backend = LtxRepl::start(
                directory.path(),
                ReplicaStorage::new(counted.clone(), ReplicaStorageOptions::default())?,
                ReplicationOptions {
                    flush_interval: Duration::ZERO,
                    compaction: None,
                    ..Default::default()
                },
            )?;
            // A held cell answers from its watermark, even for rows above it.
            backend
                .activate(ActivationOptions {
                    cell: "Counter:held",
                    epoch: 1,
                    fresh: true,
                    took_over: false,
                    resume_local: false,
                    prior: None,
                })
                .await?;
            let activation_reads = counted.count();
            for _ in 0..100 {
                backend.covered_txid("Counter:held", 1, u64::MAX).await;
            }
            assert_eq!(counted.count(), activation_reads);

            // A covered row on a stream this node does not hold asks nothing.
            backend.note_covered("Counter:idle", 1, 10);
            for _ in 0..100 {
                assert_eq!(backend.covered_txid("Counter:idle", 1, 10).await, 10);
            }
            assert_eq!(counted.count(), activation_reads);

            // Uncovered rows and historical GC share one cached absence per
            // root, including the root's facets.
            for _ in 0..100 {
                assert_eq!(backend.covered_txid("Counter:idle", 1, 11).await, 10);
                assert_eq!(
                    backend
                        .observed_covered_txid("Counter:idle/facets/one", 1)
                        .await,
                    0
                );
            }
            assert_eq!(counted.count(), activation_reads + 1);

            // Once the absence expires, the next question observes a new
            // record, which then answers every later question without a GET.
            let retirements = crate::cell_runtime::retirement::Store::new(
                Some((objects.clone(), String::new())),
                directory.path(),
            );
            retirements
                .begin(&crate::cell_runtime::retirement::Record::new(
                    crate::cell_runtime::retirement::Evidence::Child {
                        scope: "Counter:idle".into(),
                        identity_digest: "b".repeat(64),
                    },
                )?)
                .await?;
            backend
                .retirement_reads
                .lock()
                .unwrap()
                .remove("Counter:idle");
            let before = counted.count();
            for _ in 0..100 {
                assert_eq!(backend.covered_txid("Counter:idle", 1, 11).await, u64::MAX);
                assert_eq!(
                    backend
                        .observed_covered_txid("Counter:idle/facets/one", 1)
                        .await,
                    u64::MAX
                );
            }
            assert_eq!(counted.count(), before + 1);
            // Admission barriers still read the record every time.
            assert!(backend.restore_snapshot("Counter:idle").await.is_err());
            assert!(backend.restore_snapshot("Counter:idle").await.is_err());
            assert_eq!(counted.count(), before + 3);
            Ok::<_, anyhow::Error>(())
        })
        .await?;
    domain.shutdown().await;
    result
}
