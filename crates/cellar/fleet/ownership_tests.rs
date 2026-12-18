// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Ownership claim races and node-lease runtime isolation.
// The fixture owns its runtimes and drives the store double directly.
#![allow(clippy::disallowed_methods)]

use super::*;
use crate::bucket::StorageBackend;
use crate::lease_runtime::{LeaseRuntime, THREAD_NAME};
use futures_util::stream::BoxStream;
use object_store::list::{PaginatedListOptions, PaginatedListResult, PaginatedListStore};
use object_store::path::Path;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use std::future::Future;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

const NODE: &str = "node-a";
const PROBE_KEY: &str = "probe-key";
/// Long enough that only a request stalled behind the saturated host misses it.
const RENEWAL_BOUND: Duration = Duration::from_millis(1_000);
const SATURATION: Duration = Duration::from_millis(2_500);

/// Serves every request on the runtime that issued its first one, the way a
/// pooled HTTP connection is driven by the runtime that opened it.
#[derive(Debug, Default)]
struct PinnedStore {
    inner: Arc<object_store::memory::InMemory>,
    driver: OnceLock<tokio::runtime::Handle>,
    served_on: Arc<Mutex<Vec<Option<String>>>>,
    miss_next_read: AtomicBool,
    refuse_listing: AtomicBool,
    stall: Mutex<Option<(&'static str, tokio::sync::oneshot::Sender<String>)>>,
}

impl PinnedStore {
    async fn stall_at(&self, operation: &str) {
        let signal = {
            let mut stall = self.stall.lock().unwrap();
            stall.take_if(|(target, _)| *target == operation)
        };
        if let Some((_, signal)) = signal {
            let _ = signal.send(std::thread::current().name().unwrap_or_default().to_owned());
            std::future::pending::<()>().await;
        }
    }

    async fn drive<T: Send + 'static>(
        &self,
        request: impl Future<Output = T> + Send + 'static,
    ) -> T {
        let driver = self
            .driver
            .get_or_init(tokio::runtime::Handle::current)
            .clone();
        let served_on = self.served_on.clone();
        driver
            .spawn(async move {
                served_on
                    .lock()
                    .unwrap()
                    .push(std::thread::current().name().map(str::to_owned));
                request.await
            })
            .await
            .expect("pinned store request")
    }

    fn served_on(&self) -> Vec<Option<String>> {
        self.served_on.lock().unwrap().clone()
    }
}

impl std::fmt::Display for PinnedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("pinned connection fixture")
    }
}

#[async_trait::async_trait]
impl ObjectStore for PinnedStore {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.stall_at("write").await;
        let (inner, path) = (self.inner.clone(), path.clone());
        self.drive(async move { inner.put_opts(&path, payload, options).await })
            .await
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        self.stall_at(if path.as_ref().starts_with("fleet/incoming/") {
            "registry"
        } else {
            "root"
        })
        .await;
        if self.miss_next_read.swap(false, Ordering::SeqCst) {
            return Err(object_store::Error::NotFound {
                path: path.to_string(),
                source: "read preceded concurrent creation".into(),
            });
        }
        let (inner, path) = (self.inner.clone(), path.clone());
        self.drive(async move { inner.get_opts(&path, options).await })
            .await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, options).await
    }

    async fn delete(&self, path: &Path) -> object_store::Result<()> {
        self.inner.delete(path).await
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        if self.refuse_listing.load(Ordering::SeqCst) {
            return stream::once(async {
                Err(object_store::Error::NotSupported {
                    source: "history listing unavailable".into(),
                })
            })
            .boxed();
        }
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.inner.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

#[derive(Debug)]
struct NoListing;

#[async_trait::async_trait]
impl PaginatedListStore for NoListing {
    async fn list_paginated(
        &self,
        _: Option<&str>,
        _: PaginatedListOptions,
    ) -> object_store::Result<PaginatedListResult> {
        Err(object_store::Error::NotSupported {
            source: "no lease listing".into(),
        })
    }
}

#[tokio::test]
async fn fresh_claim_checks_history_at_lookup_and_again_before_creation() -> anyhow::Result<()> {
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let store = Arc::new(PinnedStore::default());
            let bucket = Bucket::from_clients(
                store.clone(),
                store.clone(),
                Arc::new(NoListing),
                StorageBackend::S3,
                "data".into(),
                "fleet/".into(),
            )?;
            let owner = BucketOwnership::new(
                bucket.clone(),
                bucket.clone(),
                NODE.into(),
                PROBE_KEY.into(),
            );
            owner.prepare_lineage().await?;
            let cell = "Account:abc";
            let key = "cells/Account:abc/own.json";
            bucket
                .put("cells/Account:abcd/ltx/e2/entry", vec![1])
                .await?;
            assert!(owner.read_owner_for_claim(cell).await?.is_none());

            store.refuse_listing.store(true, Ordering::SeqCst);
            assert!(owner.read_owner_for_claim(cell).await.is_err());
            assert!(matches!(
                owner.cas_owner_classified(cell, CasGuard::Absent, 1).await,
                Err(LeaseCasError::NotCommitted(_))
            ));
            assert!(bucket.get(key).await?.is_none());
            store.refuse_listing.store(false, Ordering::SeqCst);

            for suffix in ["e17/0000/entry.ltx", "retired.json"] {
                let history = format!("cells/{cell}/ltx/{suffix}");
                assert!(owner.read_owner_for_claim(cell).await?.is_none());
                bucket.put(&history, vec![1]).await?;
                assert_eq!(
                    owner.cas_owner(cell, CasGuard::Absent, 1).await?,
                    CasOutcome::Rejected
                );
                assert!(owner.read_owner_for_claim(cell).await.is_err());
                assert!(bucket.get(key).await?.is_none());
                bucket.delete(&history).await?;
            }

            // The initial GET missed a concurrent winner. Its LTX and ownership
            // record are both visible by the time the listing returns.
            assert_eq!(
                owner.cas_owner(cell, CasGuard::Absent, 1).await?,
                CasOutcome::Applied
            );
            bucket
                .put("cells/Account:abc/ltx/e1/0000/entry.ltx", vec![1])
                .await?;
            let record = owner.read_owner(cell).await?.unwrap();
            store.miss_next_read.store(true, Ordering::SeqCst);
            assert_eq!(
                owner.read_owner_for_claim(cell).await?,
                Some(record.clone())
            );
            store.refuse_listing.store(true, Ordering::SeqCst);
            assert_eq!(
                owner.read_owner_for_claim(cell).await?,
                Some(record.clone())
            );
            assert_eq!(
                owner
                    .cas_owner(cell, CasGuard::Match(record.etag), 2)
                    .await?,
                CasOutcome::Applied
            );
            Ok::<_, anyhow::Error>(())
        })
        .await;
    domain.shutdown().await;
    result?
}

/// A host runtime with one worker, as on a 1-vCPU node, a core runtime that
/// polls lease effects, and the ownership adapter under test.
struct Fixture {
    host: tokio::runtime::Runtime,
    core: tokio::runtime::Runtime,
    domain: crate::asyncrt::ExecutionDomain,
    store: Arc<PinnedStore>,
    ownership: Arc<BucketOwnership>,
}

fn runtime(name: &str) -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_name(name)
        .enable_all()
        .build()
        .expect("test runtime")
}

impl Fixture {
    fn new(lease: Option<&LeaseRuntime>) -> anyhow::Result<Self> {
        let host = runtime("test-host");
        let core = runtime("test-core");
        let domain = crate::asyncrt::ExecutionDomain::new(host.handle().clone());
        // Two client pools addressing the same backing objects.
        let store = Arc::new(PinnedStore::default());
        let data = store.inner.clone();
        let bucket = Bucket::from_clients(
            data.clone(),
            data,
            Arc::new(NoListing),
            StorageBackend::S3,
            "data".into(),
            String::new(),
        )?;
        let lease_bucket = Bucket::from_clients(
            store.clone(),
            store.clone(),
            Arc::new(NoListing),
            StorageBackend::S3,
            "lease".into(),
            String::new(),
        )?;
        let mut ownership =
            BucketOwnership::new(bucket, lease_bucket, NODE.into(), PROBE_KEY.into())
                .with_lease_ttl_ms(5_000);
        if let Some(lease) = lease {
            ownership = ownership.with_lease_executor(lease.handle().clone());
        }
        Ok(Self {
            host,
            core,
            domain,
            store,
            ownership: Arc::new(ownership),
        })
    }

    /// Node startup captures its lineage on the host runtime, which opens the
    /// lease pool's first connection.
    fn prepare_lineage(&self) -> anyhow::Result<()> {
        let ownership = self.ownership.clone();
        self.host.block_on(
            self.domain
                .run(async move { ownership.prepare_lineage().await.map(str::to_owned) }),
        )??;
        Ok(())
    }

    /// Occupy the host runtime's only worker without yielding, as CPU-bound
    /// application work does.
    fn saturate_host(&self) {
        self.host.spawn(async { std::thread::sleep(SATURATION) });
    }

    /// One renewal polled on the core, as an actor lease effect is, within the
    /// bound the actor would give it. The test thread waits on the host
    /// runtime's `block_on`, which needs no host worker.
    fn renew(
        &self,
    ) -> anyhow::Result<Result<Result<LeaseCasOutcome, LeaseCasError>, tokio::time::error::Elapsed>>
    {
        let ownership = self.ownership.clone();
        let task = self.domain.spawn_on(self.core.handle(), async move {
            let record = NodeLeaseRecord {
                lineage: ownership.lineage().map(str::to_owned),
                node: NODE.into(),
                addr: "127.0.0.1:9".into(),
                expires_ms: 5_000,
                peer_protocol: 1,
                generation: PROBE_KEY.into(),
                log_state: None,
                etag: String::new(),
            };
            let mut stamped = None;
            tokio::time::timeout(
                RENEWAL_BOUND,
                ownership.cas_node_lease(CasGuard::Absent, &record, &mut stamped),
            )
            .await
        })?;
        self.host
            .block_on(task)
            .map_err(|panic| anyhow::anyhow!(panic.message))
    }

    fn read_back(&self) -> anyhow::Result<Option<NodeLeaseRecord>> {
        let ownership = self.ownership.clone();
        let task = self.domain.spawn_on(self.core.handle(), async move {
            ownership.read_self_node_lease(NODE).await
        })?;
        self.host
            .block_on(task)
            .map_err(|panic| anyhow::anyhow!(panic.message))?
    }

    fn close(self) {
        self.host.block_on(self.domain.shutdown());
        self.core.shutdown_background();
        self.host.shutdown_background();
    }
}

#[test]
fn every_lease_request_runs_on_the_lease_thread() -> anyhow::Result<()> {
    let lease = LeaseRuntime::start()?;
    let fixture = Fixture::new(Some(&lease))?;
    fixture.prepare_lineage()?;
    let renewed = fixture.renew()?.expect("renewal returned within its bound");
    assert!(
        matches!(renewed, Ok(LeaseCasOutcome::Applied { .. })),
        "{renewed:?}"
    );
    let record = fixture.read_back()?.expect("renewed record");
    assert_eq!(record.node, NODE);
    let served_on = fixture.store.served_on();
    // At least the lineage read, the renewal and the read-back.
    assert!(served_on.len() >= 3, "{served_on:?}");
    assert!(
        served_on
            .iter()
            .all(|name| name.as_deref() == Some(THREAD_NAME)),
        "{served_on:?}"
    );
    fixture.close();
    Ok(())
}

#[test]
fn protected_renewal_isolates_reads_and_preserves_write_ambiguity() -> anyhow::Result<()> {
    use crate::node_log::{FleetDisk, FleetDurabilityPolicy};
    use cellar_logic::Failure;

    let lease = LeaseRuntime::start()?;
    let fixture = Fixture::new(Some(&lease))?;
    let dir = tempfile::tempdir()?;
    let owner = &fixture.ownership;
    let policy = FleetDurabilityPolicy {
        revision: 1,
        minimum_followers: 1,
        target_followers: 1,
        distinct_zones: true,
        observation_ms: 30_000,
        max_rows: 100,
        max_bytes: 1 << 20,
        max_age_ms: 30_000,
        nodes: [NODE, "node-b"]
            .into_iter()
            .enumerate()
            .map(|(i, name)| {
                (
                    name.into(),
                    FleetDisk {
                        disk: format!("{:032x}", i + 1),
                        host: name.into(),
                        region: "test".into(),
                        zone: name.into(),
                    },
                )
            })
            .collect(),
    };
    std::fs::write(dir.path().join("fleet-disk"), &policy.nodes[NODE].disk)?;
    fixture.host.block_on(fixture.domain.run(async {
        policy.provision(&owner.bucket).await?;
        owner.bind_profile(dir.path(), Some(policy), false).await
    }))??;
    fixture.prepare_lineage()?;
    assert!(matches!(
        fixture.renew()?,
        Ok(Ok(LeaseCasOutcome::Applied { .. }))
    ));
    let record = fixture.read_back()?.expect("installed protected lease");
    for (operation, expected, failure) in [
        ("registry", LeaseWritePhase::Registry, Failure::Definite),
        ("write", LeaseWritePhase::Submitted, Failure::Ambiguous),
        ("root", LeaseWritePhase::Predecessor, Failure::Definite),
    ] {
        if operation == "root" {
            // A pending marker requires a fresh predecessor read.
            let log = serde_json::from_value(serde_json::json!({
                "state": "open", "epoch": 1, "ensemble": ["node-b"],
                "tiered": 0, "may_have_fleet_acks": true,
                "binding": {"guard": "prior", "intent": "pending", "targets": {}}
            }))?;
            *owner.own_log.lock().unwrap() = (1, Some(log));
        }
        let (tx, rx) = tokio::sync::oneshot::channel();
        *fixture.store.stall.lock().unwrap() = Some((operation, tx));
        let mut phase = LeaseWritePhase::Preparing;
        let mut stamp = None;
        let guard = CasGuard::Match(record.etag.clone());
        fixture.host.block_on(fixture.domain.run(async {
            tokio::select! {
                thread = rx => assert_eq!(thread.unwrap(), THREAD_NAME),
                result = owner.cas_node_lease_tracked(guard, &record, &mut stamp, &mut phase) =>
                    panic!("missed {operation} stall: {result:?}"),
                _ = tokio::time::sleep(SATURATION) => panic!("no {operation} request"),
            }
        }))?;
        assert_eq!(phase, expected);
        assert_eq!(phase.timeout_failure(), failure);
        assert_eq!(fixture.read_back()?.unwrap().etag, record.etag);
    }
    fixture.close();
    Ok(())
}

#[test]
fn a_saturated_host_runtime_cannot_delay_a_renewal() -> anyhow::Result<()> {
    let lease = LeaseRuntime::start()?;
    let fixture = Fixture::new(Some(&lease))?;
    fixture.prepare_lineage()?;
    fixture.saturate_host();
    let started = Instant::now();
    let renewed = fixture.renew()?.expect("renewal returned within its bound");
    assert!(
        matches!(renewed, Ok(LeaseCasOutcome::Applied { .. })),
        "{renewed:?}"
    );
    assert!(started.elapsed() < RENEWAL_BOUND, "{:?}", started.elapsed());
    fixture.close();
    Ok(())
}

/// The failure the lease runtime removes: without it, the lineage read opens
/// the pool's connection on the host runtime, and a renewal polled on the core
/// still waits for the saturated host to drive that connection.
#[test]
fn without_a_lease_runtime_a_saturated_host_delays_the_renewal() -> anyhow::Result<()> {
    let fixture = Fixture::new(None)?;
    fixture.prepare_lineage()?;
    fixture.saturate_host();
    assert!(
        fixture.renew()?.is_err(),
        "renewal returned despite the saturated host"
    );
    assert_eq!(
        fixture
            .store
            .served_on()
            .first()
            .cloned()
            .flatten()
            .as_deref(),
        Some("test-host")
    );
    fixture.close();
    Ok(())
}
