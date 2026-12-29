// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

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
    publish_after_read: Mutex<std::collections::VecDeque<Vec<u8>>>,
    refuse_listing: AtomicBool,
    listings: AtomicUsize,
    stall: Mutex<Option<(&'static str, tokio::sync::oneshot::Sender<String>)>>,
    reads: AtomicUsize,
    writes: AtomicUsize,
    omit_next_token: AtomicBool,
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

    fn take_requests(&self) -> (usize, usize) {
        (
            self.reads.swap(0, Ordering::SeqCst),
            self.writes.swap(0, Ordering::SeqCst),
        )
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
        self.writes.fetch_add(1, Ordering::SeqCst);
        self.stall_at("write").await;
        let (inner, path) = (self.inner.clone(), path.clone());
        let mut result = self
            .drive(async move { inner.put_opts(&path, payload, options).await })
            .await?;
        if self.omit_next_token.swap(false, Ordering::SeqCst) {
            result.e_tag = None;
            result.version = None;
        }
        Ok(result)
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        self.stall_at(if path.as_ref().starts_with("fleet/incoming/") {
            "registry"
        } else {
            "root"
        })
        .await;
        self.reads.fetch_add(1, Ordering::SeqCst);
        if self.miss_next_read.swap(false, Ordering::SeqCst) {
            return Err(object_store::Error::NotFound {
                path: path.to_string(),
                source: "read preceded concurrent creation".into(),
            });
        }
        let (inner, path) = (self.inner.clone(), path.clone());
        let publish = self.publish_after_read.lock().unwrap().pop_front();
        self.drive(async move {
            let result = inner.get_opts(&path, options).await?;
            // Return the claim this reader saw even if its owner finishes
            // publishing before the response arrives.
            if let Some(bytes) = publish {
                inner.put(&path, bytes.into()).await?;
            }
            Ok(result)
        })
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
        self.listings.fetch_add(1, Ordering::SeqCst);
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

async fn with_owner<F: Future<Output = anyhow::Result<()>>>(
    check: impl FnOnce(Arc<PinnedStore>, Bucket, BucketOwnership) -> F,
) -> anyhow::Result<()> {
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
            store.take_requests();
            check(store, bucket, owner).await
        })
        .await;
    domain.shutdown().await;
    result?
}

fn capacity_lease(node: &str, expires_ms: u64) -> anyhow::Result<NodeLeaseWire> {
    Ok(serde_json::from_value(serde_json::json!({
        "lineage": "a".repeat(32), "node": node, "expires_ms": expires_ms,
        "addr": "peer", "probe_public_key": PROBE_KEY, "peer_protocol": 1,
        "paced_handoff": false, "generation": "first"
    }))?)
}

fn ready_sample(started_ms: u64) -> anyhow::Result<Vec<u8>> {
    let lease = capacity_lease(NODE, started_ms + 15_000)?;
    let ready = CapacitySampleWire::Ready(CapacitySample {
        started_ms,
        leases: vec![serde_json::value::to_raw_value(&lease)?],
    });
    Ok(serde_json::to_vec(&ready)?)
}

#[test]
fn a_listing_tells_which_leases_cannot_have_run_out() {
    let recent = |modified_ms| written_within_a_lease(modified_ms, 1_000_000, 10_000);
    assert!(recent(1_000_000));
    assert!(recent(990_001));
    assert!(!recent(990_000));
    // A store clock ahead of this node's, and a time before the epoch.
    assert!(!recent(1_000_001));
    assert!(!recent(-1));
    // A node that was never told a lease time reads every record.
    assert!(!written_within_a_lease(1_000_000, 1_000_000, 0));
}

#[tokio::test]
async fn observing_capacity_never_claims_a_refresh_or_scans_leases() -> anyhow::Result<()> {
    with_owner(|store, bucket, owner| async move {
        store.refuse_listing.store(true, Ordering::SeqCst);
        assert!(owner.published_capacity_sample().await?.is_none());
        assert_eq!(store.take_requests(), (1, 0));

        let at = now_ms() - 20_000;
        let sample = CapacitySample {
            started_ms: at,
            leases: vec![serde_json::value::to_raw_value(&capacity_lease(
                NODE,
                at + 15_000,
            )?)?],
        };
        for wire in [
            CapacitySampleWire::Ready(sample.clone()),
            CapacitySampleWire::Refreshing {
                expires_ms: now_ms() + 5_000,
                previous: Some(sample),
            },
        ] {
            bucket
                .put(CAPACITY_SAMPLE_KEY, serde_json::to_vec(&wire)?)
                .await?;
            store.take_requests();
            let (observed, peers) = owner.published_capacity_sample().await?.unwrap();
            assert_eq!(
                (observed, peers.len(), peers[0].node.as_str()),
                (at, 1, NODE)
            );
            assert_eq!(store.take_requests(), (1, 0));
        }
        bucket.put(CAPACITY_SAMPLE_KEY, b"invalid".to_vec()).await?;
        assert!(owner.published_capacity_sample().await.is_err());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn split_placement_uses_only_the_live_peer_lease_when_publication_is_late(
) -> anyhow::Result<()> {
    with_owner(|store, bucket, owner| async move {
        let now = now_ms();
        let mut remote = capacity_lease("runner", now + 30_000)?;
        remote.load.native_container_slots = Some([("Sandbox".into(), 3)].into());
        let mut sample = CapacitySample {
            started_ms: now - 20_000,
            leases: vec![
                serde_json::value::to_raw_value(&remote)?,
                serde_json::value::to_raw_value(&capacity_lease(NODE, now + 30_000)?)?,
            ],
        };
        let pending = |sample| CapacitySampleWire::Refreshing {
            expires_ms: now + 15_000,
            previous: Some(sample),
        };
        store.refuse_listing.store(true, Ordering::SeqCst);
        remote.addr = "replacement".into();
        remote.load.native_container_slots = Some([("Sandbox".into(), 0)].into());
        let key = "nodes/runner.json";
        bucket.put(key, serde_json::to_vec(&remote)?).await?;
        for wire in [
            CapacitySampleWire::Ready(sample.clone()),
            pending(sample.clone()),
        ] {
            bucket
                .put(CAPACITY_SAMPLE_KEY, serde_json::to_vec(&wire)?)
                .await?;
            store.take_requests();
            let (at, peers) = owner.read_shared_capacity_view().await?;
            assert!(at >= now);
            assert_eq!(peers.len(), 1);
            assert_eq!(peers[0].addr, "replacement");
            assert_eq!(
                peers[0].native_container_slots,
                remote.load.native_container_slots
            );
            assert_eq!(store.take_requests(), (2, 0));
        }

        // No point lookup may provide format approval or omit a second peer.
        assert!(owner.read_balance_view(5_000).await.is_err());
        assert_eq!(store.take_requests(), (2, 0));
        for invalid in [
            capacity_lease("other", now + 15_000)?,
            capacity_lease("runner", now - 1)?,
        ] {
            bucket.put(key, serde_json::to_vec(&invalid)?).await?;
            store.take_requests();
            assert!(owner.read_shared_capacity_view().await.is_err());
            assert_eq!(store.take_requests(), (2, 0));
        }
        sample
            .leases
            .push(serde_json::value::to_raw_value(&capacity_lease(
                "other",
                now + 30_000,
            )?)?);
        bucket
            .put(CAPACITY_SAMPLE_KEY, serde_json::to_vec(&pending(sample))?)
            .await?;
        bucket.put(key, serde_json::to_vec(&remote)?).await?;
        store.take_requests();
        assert!(owner.read_shared_capacity_view().await.is_err());
        assert_eq!(store.take_requests(), (2, 0));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn placement_reads_a_competing_refresh_once_more_without_scanning() -> anyhow::Result<()> {
    with_owner(|store, bucket, owner| async move {
        let now = now_ms();
        let claim = CapacitySampleWire::Refreshing {
            expires_ms: now + 15_000,
            previous: None,
        };
        bucket
            .put(CAPACITY_SAMPLE_KEY, serde_json::to_vec(&claim)?)
            .await?;
        store.take_requests();
        store.refuse_listing.store(true, Ordering::SeqCst);
        store
            .publish_after_read
            .lock()
            .unwrap()
            .push_back(ready_sample(now)?);
        let (sampled, peers) = owner.read_shared_capacity_view().await?;
        assert_eq!(
            (sampled, peers.len(), peers[0].node.as_str()),
            (now, 1, NODE)
        );
        assert_eq!(store.take_requests(), (2, 0));
        owner.read_shared_capacity_view().await?;
        assert_eq!(store.take_requests(), (1, 0));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn placement_observes_a_successor_refresh_without_another_claim() -> anyhow::Result<()> {
    with_owner(|store, bucket, owner| async move {
        let now = now_ms();
        let claim = |expires_ms| {
            serde_json::to_vec(&CapacitySampleWire::Refreshing {
                expires_ms,
                previous: None,
            })
        };
        store.refuse_listing.store(true, Ordering::SeqCst);
        let stale = ready_sample(now - 15_000)?;
        // Responses can race with a new claim, or even the conditional
        // write against a stale sample. Only a fresh final GET may succeed.
        for (second, last, succeeds, writes) in [
            (claim(now + 15_000)?, ready_sample(now)?, true, 0),
            (claim(now + 15_000)?, stale.clone(), false, 0),
            (stale, ready_sample(now)?, true, 1),
        ] {
            bucket
                .put(CAPACITY_SAMPLE_KEY, claim(now + 10_000)?)
                .await?;
            store.take_requests();
            store
                .publish_after_read
                .lock()
                .unwrap()
                .extend([second, last]);
            let result = owner.read_shared_capacity_view().await;
            if succeeds {
                let (sampled, peers) = result?;
                assert_eq!((sampled, peers[0].node.as_str()), (now, NODE));
            } else {
                assert!(result.is_err());
            }
            assert_eq!(store.take_requests(), (3, writes));
        }
        // A balancing tick already has a later observation scheduled.
        bucket
            .put(CAPACITY_SAMPLE_KEY, claim(now + 10_000)?)
            .await?;
        store.take_requests();
        store
            .publish_after_read
            .lock()
            .unwrap()
            .extend([claim(now + 15_000)?, ready_sample(now)?]);
        assert!(owner.read_balance_view(5000).await.is_err());
        assert_eq!(store.take_requests(), (2, 0));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn stalled_refresh_cannot_authorize_placement_from_an_expired_view() -> anyhow::Result<()> {
    with_owner(|store, bucket, owner| async move {
        let now = now_ms();
        let claim = CapacitySampleWire::Refreshing {
            expires_ms: now + 15_000,
            previous: Some(CapacitySample {
                started_ms: now - 15_000,
                leases: vec![],
            }),
        };
        bucket
            .put(CAPACITY_SAMPLE_KEY, serde_json::to_vec(&claim)?)
            .await?;
        store.take_requests();
        assert!(owner.read_shared_capacity_view().await.is_err());
        assert_eq!(store.take_requests(), (2, 0));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_first_claim_checks_history_once_and_follows_only_a_creator() -> anyhow::Result<()> {
    with_owner(|store, bucket, owner| async move {
        let cell = "Account:abc";
        let key = "cells/Account:abc/own.json";
        let claim = || owner.claim_owner(cell, CasGuard::Absent, 1, std::future::ready(Ok(())));
        let not_committed = |result: Result<CasOutcome, LeaseCasError>| {
            matches!(result, Err(LeaseCasError::NotCommitted(_)))
        };
        bucket
            .put("cells/Account:abcd/ltx/e2/entry", vec![1])
            .await?;

        // A lookup leaves the listing to the claim, and a history that nobody
        // can list is not an absent one.
        store.refuse_listing.store(true, Ordering::SeqCst);
        assert!(owner.read_owner(cell).await?.is_none());
        assert!(not_committed(claim().await));
        assert!(bucket.get(key).await?.is_none());
        store.refuse_listing.store(false, Ordering::SeqCst);

        for suffix in ["e17/0000/entry.ltx", "retired.json"] {
            let history = format!("cells/{cell}/ltx/{suffix}");
            bucket.put(&history, vec![1]).await?;
            // The record was lost. An error ends the attempt here, while a
            // rejection would make the actor look and claim for ever.
            assert!(not_committed(claim().await));
            assert!(bucket.get(key).await?.is_none());
            bucket.delete(&history).await?;
        }

        store.listings.store(0, Ordering::SeqCst);
        assert!(owner.read_owner(cell).await?.is_none());
        assert!(matches!(claim().await, Ok(CasOutcome::Applied)));
        assert_eq!(store.listings.load(Ordering::SeqCst), 1);

        // The initial GET missed a concurrent winner. Its LTX and ownership
        // record are both visible by the time the listing returns.
        bucket
            .put("cells/Account:abc/ltx/e1/0000/entry.ltx", vec![1])
            .await?;
        store.miss_next_read.store(true, Ordering::SeqCst);
        assert!(owner.read_owner(cell).await?.is_none());
        assert!(matches!(claim().await, Ok(CasOutcome::Rejected)));
        let record = owner.read_owner(cell).await?.unwrap();
        store.refuse_listing.store(true, Ordering::SeqCst);
        assert_eq!(
            owner
                .cas_owner(cell, CasGuard::Match(record.etag), 2)
                .await?,
            CasOutcome::Applied
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_claim_that_is_not_admitted_leaves_the_owner_record_alone() -> anyhow::Result<()> {
    with_owner(|store, bucket, owner| async move {
        let cell = "Account:erased";
        let key = "cells/Account:erased/own.json";
        let refused = || std::future::ready(Err(anyhow::anyhow!("permanently retired")));
        assert!(matches!(
            owner
                .claim_owner(cell, CasGuard::Absent, 1, refused())
                .await,
            Err(LeaseCasError::NotCommitted(_))
        ));
        assert!(bucket.get(key).await?.is_none());

        assert_eq!(
            owner.cas_owner(cell, CasGuard::Absent, 1).await?,
            CasOutcome::Applied
        );
        let record = owner.read_owner(cell).await?.unwrap();
        let guard = || CasGuard::Match(record.etag.clone());
        store.take_requests();
        assert!(matches!(
            owner.claim_owner(cell, guard(), 2, refused()).await,
            Err(LeaseCasError::NotCommitted(_))
        ));
        assert_eq!(store.take_requests(), (0, 0));
        assert_eq!(owner.read_owner(cell).await?, Some(record.clone()));

        // The write waits for the answer, however long that takes.
        let (admit, admitted) = tokio::sync::oneshot::channel::<()>();
        let claim = owner.claim_owner(cell, guard(), 2, async move {
            admitted.await.map_err(Into::into)
        });
        tokio::pin!(claim);
        store.take_requests();
        assert!(futures_util::poll!(claim.as_mut()).is_pending());
        assert_eq!(store.take_requests(), (0, 0));
        admit.send(()).unwrap();
        assert!(matches!(claim.await, Ok(CasOutcome::Applied)));
        assert_eq!(store.take_requests(), (0, 1));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_first_claim_asks_for_admission_and_history_at_once() -> anyhow::Result<()> {
    with_owner(|store, bucket, owner| async move {
        let cell = "Account:new";
        // Admission that ends only after the listing has begun would hang a
        // claim that asked for one and then for the other.
        let listed = async {
            while store.listings.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
            Ok(())
        };
        let claimed = tokio::time::timeout(
            Duration::from_secs(5),
            owner.claim_owner(cell, CasGuard::Absent, 1, listed),
        )
        .await?;
        assert!(matches!(claimed, Ok(CasOutcome::Applied)));
        assert!(bucket.get("cells/Account:new/own.json").await?.is_some());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn release_uses_one_conditional_write_for_each_exact_claim() -> anyhow::Result<()> {
    with_owner(|store, _, owner| async move {
        let cell = "Account:hot";
        let mut guard = CasGuard::Absent;
        for epoch in 1..=8 {
            assert_eq!(
                owner.cas_owner(cell, guard, epoch).await?,
                CasOutcome::Applied
            );
            store.take_requests();
            if epoch == 2 {
                // A delayed release must not spend the current epoch's token.
                assert_eq!(owner.release_owner(cell, 1).await?, CasOutcome::Rejected);
                assert_eq!(store.take_requests(), (1, 0));
            }
            assert_eq!(owner.release_owner(cell, epoch).await?, CasOutcome::Applied);
            assert_eq!(store.take_requests(), (0, 1));
            let released = owner.read_owner(cell).await?.unwrap();
            assert_eq!(released.epoch, epoch);
            assert_eq!(released.node, None);
            assert_eq!(released.lineage, None);
            guard = CasGuard::Match(released.etag);
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn stale_release_checks_the_current_node_lineage_and_epoch() -> anyhow::Result<()> {
    with_owner(|store, bucket, owner| async move {
        let lineage = owner.lineage().unwrap();
        let foreign = if lineage.starts_with('f') {
            "0".repeat(32)
        } else {
            "f".repeat(32)
        };
        for (cell, node, root, epoch) in [
            ("Account:node", "other", lineage, 1),
            ("Account:lineage", NODE, foreign.as_str(), 1),
            ("Account:epoch", NODE, lineage, 2),
            ("Account:rewrite", NODE, lineage, 1),
        ] {
            assert_eq!(
                owner.cas_owner(cell, CasGuard::Absent, 1).await?,
                CasOutcome::Applied
            );
            let key = format!("cells/{cell}/own.json");
            let replacement = serde_json::to_vec(&OwnerWire {
                node,
                lineage: Some(root),
                epoch,
            })?;
            bucket.put(&key, replacement.clone()).await?;
            store.take_requests();
            let outcome = owner.release_owner(cell, 1).await?;
            if cell == "Account:rewrite" {
                // A rewrite changed the token, but the complete identity still matches.
                assert_eq!(outcome, CasOutcome::Applied);
                assert_eq!(store.take_requests(), (1, 2));
                assert_eq!(owner.read_owner(cell).await?.unwrap().node, None);
            } else {
                assert_eq!(outcome, CasOutcome::Rejected);
                assert_eq!(store.take_requests(), (1, 1));
                assert_eq!(
                    bucket.get(&key).await?.unwrap().0.as_ref(),
                    replacement.as_slice()
                );
            }
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn release_cannot_recreate_a_missing_owner_with_retained_history() -> anyhow::Result<()> {
    with_owner(|_, bucket, owner| async move {
        let cell = "Account:lost";
        assert_eq!(
            owner.cas_owner(cell, CasGuard::Absent, 1).await?,
            CasOutcome::Applied
        );
        bucket
            .put("cells/Account:lost/ltx/retired.json", vec![1])
            .await?;
        bucket.delete("cells/Account:lost/own.json").await?;
        assert_eq!(owner.release_owner(cell, 1).await?, CasOutcome::Rejected);
        assert!(owner.cas_owner(cell, CasGuard::Absent, 1).await.is_err());
        assert!(owner.read_owner(cell).await?.is_none());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn ambiguous_claim_or_release_forces_the_next_release_to_read() -> anyhow::Result<()> {
    with_owner(|store, _, owner| async move {
        let cell = "Account:ambiguous";
        // The write landed, but the provider omitted the version token.
        store.omit_next_token.store(true, Ordering::SeqCst);
        assert!(matches!(
            owner
                .claim_owner(cell, CasGuard::Absent, 1, std::future::ready(Ok(())))
                .await,
            Err(LeaseCasError::Ambiguous(_))
        ));
        assert_eq!(store.take_requests(), (0, 1));
        assert_eq!(owner.release_owner(cell, 1).await?, CasOutcome::Applied);
        assert_eq!(store.take_requests(), (1, 1));
        let released = owner.read_owner(cell).await?.unwrap();
        assert_eq!(
            owner
                .cas_owner(cell, CasGuard::Match(released.etag), 2)
                .await?,
            CasOutcome::Applied
        );
        store.take_requests();
        store.omit_next_token.store(true, Ordering::SeqCst);
        assert!(owner.release_owner(cell, 2).await.is_err());
        assert_eq!(store.take_requests(), (0, 1));
        assert_eq!(owner.release_owner(cell, 2).await?, CasOutcome::Rejected);
        assert_eq!(store.take_requests(), (1, 0));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn cancelled_release_spends_its_token_before_the_write_completes() -> anyhow::Result<()> {
    use futures_util::FutureExt;

    with_owner(|store, _, owner| async move {
        let cell = "Account:cancelled";
        assert_eq!(
            owner.cas_owner(cell, CasGuard::Absent, 1).await?,
            CasOutcome::Applied
        );
        store.take_requests();
        let (tx, mut entered) = tokio::sync::oneshot::channel();
        *store.stall.lock().unwrap() = Some(("write", tx));
        assert!(owner.release_owner(cell, 1).now_or_never().is_none());
        entered.try_recv()?;
        assert_eq!(store.take_requests(), (0, 1));
        assert_eq!(owner.release_owner(cell, 1).await?, CasOutcome::Applied);
        assert_eq!(store.take_requests(), (1, 1));
        Ok(())
    })
    .await
}

#[test]
fn release_tokens_bound_churn_and_ignore_late_claim_responses() {
    let mut tokens = ReleaseTokens::default();
    for i in 0..=ReleaseTokens::CAPACITY {
        tokens.remember(&i.to_string(), 1, "token".into());
    }
    assert_eq!(tokens.claims.len(), ReleaseTokens::CAPACITY);
    assert_eq!(tokens.take("0", 1), None);
    tokens.remember("hot", 8, "new".into());
    tokens.remember("hot", 7, "old".into());
    assert_eq!(tokens.take("hot", 7), None);
    assert_eq!(tokens.take("hot", 8).as_deref(), Some("new"));
    assert_eq!(tokens.take("hot", 8), None);
    tokens.remember("huge", 1, "x".repeat(ReleaseTokens::MAX_ENTRY_BYTES));
    assert_eq!(tokens.take("huge", 1), None);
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
fn a_refused_renewal_ends_the_lease_that_peers_hear_of() -> anyhow::Result<()> {
    let lease = LeaseRuntime::start()?;
    let fixture = Fixture::new(Some(&lease))?;
    fixture.prepare_lineage()?;
    let told = || fixture.ownership.live.lease.lock().unwrap().is_some();
    let renewed = fixture.renew()?;
    assert!(matches!(renewed, Ok(Ok(LeaseCasOutcome::Applied { .. }))));
    assert!(told());
    // The guard expects no record, but there is one: another writer has won.
    let refused = fixture.renew()?;
    assert!(matches!(refused, Ok(Ok(LeaseCasOutcome::Rejected))));
    assert!(!told());
    fixture.close();
    Ok(())
}

#[test]
fn protected_renewal_isolates_reads_and_preserves_write_ambiguity() -> anyhow::Result<()> {
    use crate::node_log::{FleetDisk, FleetDurabilityPolicy};
    use cellule_logic::Failure;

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
            crate::asyncrt::select! {
                thread = rx => assert_eq!(thread.unwrap(), THREAD_NAME),
                result = owner.cas_node_lease_tracked(guard, &record, &mut stamp, &mut phase) =>
                    panic!("missed {operation} stall: {result:?}"),
                _ = crate::asyncrt::sleep(SATURATION) => panic!("no {operation} request"),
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
