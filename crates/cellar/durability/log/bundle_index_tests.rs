// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Historical row-cache hints must not outgrow the retained bundle inventory.
use super::*;

fn insert(index: &mut BundleIndex, key: String, rows: Vec<cellar_ltx::bundle::BundleRow>) {
    index.insert(key, rows, WorkPool::new(1).reserve(1).unwrap());
}

fn row(epoch: u64) -> cellar_ltx::bundle::BundleRow {
    cellar_ltx::bundle::BundleRow {
        cell: "Counter:fixed".into(),
        cell_epoch: epoch,
        txid: 1,
        offset: 0,
        len: 1,
    }
}

#[test]
fn epoch_churn_keeps_eviction_markers_bounded() {
    let mut index = BundleIndex::default();
    for epoch in 1..=20_000 {
        insert(&mut index, format!("bundle-{epoch}"), vec![row(epoch)]);
        if epoch > BUNDLE_ROW_INDEX_CAPACITY as u64 {
            index.remove(&[format!(
                "bundle-{}",
                epoch - BUNDLE_ROW_INDEX_CAPACITY as u64
            )]);
        }
        assert!(index.bundles.len() <= BUNDLE_ROW_INDEX_CAPACITY);
        assert!(index.by_cell.len() <= 1);
        assert!(index.recent.len() <= BUNDLE_ROW_INDEX_CAPACITY);
    }
    assert!(
        index.evicted.len() <= BUNDLE_ROW_INDEX_CAPACITY,
        "fixed live inventory retained {} historical epoch markers",
        index.evicted.len()
    );
}

#[test]
fn complete_bundle_gc_releases_eviction_markers() {
    let mut index = BundleIndex::default();
    for epoch in 1..=BUNDLE_ROW_INDEX_CAPACITY as u64 + 1 {
        insert(&mut index, format!("bundle-{epoch}"), vec![row(epoch)]);
    }
    assert_eq!(index.evicted.len(), 1);
    let keys = index.bundles.keys().cloned().collect::<Vec<_>>();
    index.remove(&keys);
    assert!(index.bundles.is_empty());
    assert!(index.by_cell.is_empty());
    assert!(index.recent.is_empty());
    assert_eq!(index.evicted.len(), 0);
}

#[test]
fn later_lower_row_cannot_understate_a_retained_eviction_cut() {
    let mut index = BundleIndex::default();
    let mut high = row(1);
    high.cell = "Counter:slow".into();
    high.txid = 100;
    insert(&mut index, "slow-high".into(), vec![high.clone()]);
    for epoch in 1..=8192 {
        insert(&mut index, format!("busy-{epoch}"), vec![row(epoch)]);
    }
    let mut low = high;
    low.txid = 50;
    insert(&mut index, "slow-low".into(), vec![low]);
    for number in 0..BUNDLE_ROW_INDEX_CAPACITY {
        insert(&mut index, format!("flush-{number}"), vec![row(u64::MAX)]);
    }
    let view = index.cell_rows("Counter:slow", 1);
    assert!(view.located.is_empty());
    assert!(view.evicted.contains(&"slow-high".into()));
    assert!(view.evicted.contains(&"slow-low".into()));
    assert!(
        view.evicted_through.is_some_and(|through| through >= 100),
        "retained txid 100 was hidden by an understated cut {:?}",
        view.evicted_through
    );
}

#[test]
fn gc_releases_distinct_epoch_membership_once_per_evicted_bundle() {
    let mut index = BundleIndex::default();
    let mut second = row(1);
    second.txid = 2;
    insert(&mut index, "mixed".into(), vec![row(1), second, row(2)]);
    insert(&mut index, "shared".into(), vec![row(1)]);
    for number in 0..BUNDLE_ROW_INDEX_CAPACITY {
        insert(&mut index, format!("flush-{number}"), vec![row(u64::MAX)]);
    }
    let first_epoch = ("Counter:fixed".into(), 1);
    let second_epoch = ("Counter:fixed".into(), 2);
    assert_eq!(index.evicted[&first_epoch].bundles, 2);
    assert_eq!(index.evicted[&second_epoch].bundles, 1);

    // A bundle whose rows are still cached owns no eviction-cut reference.
    insert(&mut index, "recent".into(), vec![row(1)]);
    index.remove(&["recent".into()]);
    assert_eq!(index.evicted[&first_epoch].bundles, 2);
    index.remove(&["mixed".into()]);
    assert_eq!(index.evicted[&first_epoch].bundles, 1);
    assert!(!index.evicted.contains_key(&second_epoch));
    assert!(index.evicted[&first_epoch].through >= 1);
    index.remove(&["shared".into()]);
    assert!(!index.evicted.contains_key(&first_epoch));
    assert!(index.by_cell.contains_key("Counter:fixed"));
}

struct NoPeers;

impl LogTransport for NoPeers {
    fn post<'a>(
        &'a self,
        _: &'a str,
        _: &'a str,
        _: &'a str,
        _: Vec<u8>,
        _: Option<std::time::Duration>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = anyhow::Result<bytes::Bytes>> + Send + 'a>,
    > {
        Box::pin(async { anyhow::bail!("row-cache fallback must not require a peer witness") })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn evicted_row_metadata_reloads_persisted_rows_and_rejects_corruption() -> anyhow::Result<()>
{
    use crate::ltx_replication::Replication;
    use crate::sdk::{ExecutionDomain, ReplicaStorage, ReplicaStorageOptions, ReplicationOptions};
    use cellar_ltx::{bundle, ltx, TXID};

    let directory = tempfile::tempdir()?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let checked = domain
        .run(async {
            let bucket = Arc::new(crate::bucket::Bucket::open_dev(
                &directory.path().join("objects.sqlite"),
            )?);
            let ownership = Arc::new(crate::ownership_store::BucketOwnership::new(
                (*bucket).clone(),
                (*bucket).clone(),
                "bundle-index".into(),
                "bundle-index-generation".into(),
            ));
            ownership.prepare_lineage().await?;
            let replica = Replication::start(
                &directory.path().join("replicas"),
                ReplicaStorage::new(
                    bucket.store.clone(),
                    ReplicaStorageOptions {
                        prefix: bucket.prefix.clone(),
                        ..Default::default()
                    },
                )?,
                ReplicationOptions {
                    compaction: None,
                    ..Default::default()
                },
            )?;
            let manager = Arc::new(NodeLogManager::new(
                &ownership.log_session()?,
                bucket.clone(),
                Arc::new(OwnLog {
                    ownership,
                    nudge: Box::new(|| {}),
                    write_lock: tokio::sync::Mutex::new(()),
                }),
                replica.ltx(),
                Arc::new(NoPeers),
                LogOptions::default(),
            )?);
            let mut owner = DurabilityOwner::new(manager.clone(), false);
            let result = async {
                let header = ltx::Header {
                    version: ltx::VERSION,
                    flags: ltx::HEADER_FLAG_NO_CHECKSUM,
                    page_size: 4096,
                    commit: 1,
                    min_txid: TXID(1),
                    max_txid: TXID(1),
                    ..Default::default()
                };
                let body = bundle::encode(&[bundle::BundleEntry {
                    cell: "Counter:slow".into(),
                    cell_epoch: 1,
                    txid: 1,
                    bytes: ltx::encode_file(&header, &[(1, vec![0; 4096])], 0)?,
                }])?;
                let key = "bundle-index/slow";
                bucket.put(key, body.clone()).await?;
                {
                    let mut index = manager.bundle_index.lock().unwrap();
                    insert(&mut index, key.into(), bundle::decode_rows(&body)?);
                    for epoch in 2..=BUNDLE_ROW_INDEX_CAPACITY as u64 + 1 {
                        insert(&mut index, format!("filler-{epoch}"), vec![row(epoch)]);
                    }
                    // Row metadata left the cache, but its retained bundle
                    // still owns the cutoff needed to find the persisted row.
                    let view = index.cell_rows("Counter:slow", 1);
                    anyhow::ensure!(view.located.is_empty());
                    anyhow::ensure!(view.evicted == vec![key.to_string()]);
                    anyhow::ensure!(view.evicted_through == Some(1));
                }
                let rows = manager.rows_for("Counter:slow", 1).await?;
                anyhow::ensure!(rows.len() == 1, "row-cache eviction hid a retained row");
                anyhow::ensure!(rows[0].source == key);
                anyhow::ensure!(rows[0].row.cell == "Counter:slow");
                anyhow::ensure!(rows[0].row.cell_epoch == 1 && rows[0].row.txid == 1);
                bucket.put(key, b"corrupt bundle".to_vec()).await?;
                anyhow::ensure!(
                    manager.rows_for("Counter:slow", 1).await.is_err(),
                    "a failed authoritative read must not become an empty overlay"
                );
                bucket.put(key, body).await?;
                anyhow::ensure!(manager.rows_for("Counter:slow", 1).await?.len() == 1);
                anyhow::Ok(())
            }
            .await;
            owner.shutdown_local().await;
            result
        })
        .await;
    domain.shutdown().await;
    checked??;
    Ok(())
}

#[test]
fn historical_scan_skips_immediate_tick_without_shortening_backoff() {
    let mut sweep = IdleSweep::default();
    sweep.defer_history_scan(250);
    assert!(!sweep.due(250));
    assert!(!sweep.due(249 + LOG_MAINTENANCE_TICK_MS));
    assert!(sweep.due(250 + LOG_MAINTENANCE_TICK_MS));
    sweep.cycle_ended(1000, 120_000, 600_000);
    sweep.defer_history_scan(2000);
    assert!(!sweep.due(120_999));
    assert!(sweep.due(121_000));
}

#[test]
fn idle_sweep_widens_only_after_cycles_without_work() {
    let mut sweep = IdleSweep::default();
    assert!(sweep.due(0));
    let mut now = 0;
    let mut waits = Vec::new();
    for _ in 0..6 {
        sweep.cycle_ended(now, 30_000, 600_000);
        waits.push(sweep.resume_at_ms - now);
        assert!(!sweep.due(sweep.resume_at_ms - 1));
        now = sweep.resume_at_ms;
        assert!(sweep.due(now));
    }
    assert_eq!(waits, [30_000, 60_000, 120_000, 240_000, 480_000, 600_000]);
    // A cycle that saw work returns to the caller's own tick at once.
    sweep.found = true;
    sweep.cycle_ended(now, 30_000, 600_000);
    assert!(sweep.due(now));
    sweep.cycle_ended(now, 30_000, 600_000);
    assert_eq!(sweep.resume_at_ms - now, 30_000);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bundle_gc_skips_its_listing_only_while_an_empty_prefix_is_provably_unchanged(
) -> anyhow::Result<()> {
    use crate::ltx_replication::Replication;
    use crate::sdk::{ExecutionDomain, ReplicaStorage, ReplicaStorageOptions, ReplicationOptions};

    let directory = tempfile::tempdir()?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let checked = domain
        .run(async {
            let bucket = Arc::new(crate::bucket::Bucket::open_dev(
                &directory.path().join("objects.sqlite"),
            )?);
            let ownership = Arc::new(crate::ownership_store::BucketOwnership::new(
                (*bucket).clone(),
                (*bucket).clone(),
                "bundle-gc".into(),
                "bundle-gc-generation".into(),
            ));
            ownership.prepare_lineage().await?;
            let replica = Replication::start(
                &directory.path().join("replicas"),
                ReplicaStorage::new(
                    bucket.store.clone(),
                    ReplicaStorageOptions {
                        prefix: bucket.prefix.clone(),
                        ..Default::default()
                    },
                )?,
                ReplicationOptions {
                    compaction: None,
                    ..Default::default()
                },
            )?;
            let manager = Arc::new(NodeLogManager::new(
                &ownership.log_session()?,
                bucket.clone(),
                Arc::new(OwnLog {
                    ownership,
                    nudge: Box::new(|| {}),
                    write_lock: tokio::sync::Mutex::new(()),
                }),
                replica.ltx(),
                Arc::new(NoPeers),
                LogOptions::default(),
            )?);
            let mut owner = DurabilityOwner::new(manager.clone(), false);
            let result = async {
                let clean = || *manager.bundle_gc_clean.lock().unwrap();
                // An empty prefix with no flush is remembered as clean.
                manager.gc_bundles().await?;
                anyhow::ensure!(clean().is_some_and(|(seq, _)| seq == 0));
                // An object no flush accounts for stays unseen while clean:
                // the pass skips its LIST, so the listing never clears it.
                let key = format!("log/{}/bundle/e0-unreadable.ltxb", manager.session);
                bucket.put(&key, b"not a bundle".to_vec()).await?;
                manager.gc_bundles().await?;
                anyhow::ensure!(clean().is_some(), "the idle pass listed anyway");
                // A running flush forces a listing.
                manager.flush_in_flight.store(true, Ordering::SeqCst);
                manager.gc_bundles().await?;
                anyhow::ensure!(clean().is_none(), "a running flush did not force a listing");
                manager.flush_in_flight.store(false, Ordering::SeqCst);
                // So does a flush that started since the clean listing.
                bucket.delete_many(std::slice::from_ref(&key)).await;
                manager.gc_bundles().await?;
                anyhow::ensure!(clean().is_some_and(|(seq, _)| seq == 0));
                manager.bundle_seq.fetch_add(1, Ordering::SeqCst);
                bucket.put(&key, b"not a bundle".to_vec()).await?;
                manager.gc_bundles().await?;
                anyhow::ensure!(clean().is_none(), "a new flush did not force a listing");
                anyhow::Ok(())
            }
            .await;
            owner.shutdown_local().await;
            result
        })
        .await;
    domain.shutdown().await;
    checked??;
    Ok(())
}

async fn with_throttled_log(
    check: impl AsyncFnOnce(
        &NodeLogManager,
        &object_store::throttle::ThrottledStore<object_store::memory::InMemory>,
    ) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    with_leased_log(0, check).await
}

/// The same, on a node that knows how long a lease lives.
async fn with_leased_log(
    lease_ttl_ms: u64,
    check: impl AsyncFnOnce(
        &NodeLogManager,
        &object_store::throttle::ThrottledStore<object_store::memory::InMemory>,
    ) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    use crate::ltx_replication::Replication;
    use crate::sdk::{ExecutionDomain, ReplicaStorage, ReplicaStorageOptions, ReplicationOptions};

    let directory = tempfile::tempdir()?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let checked = domain
        .run(async {
            let bucket = Arc::new(crate::bucket::Bucket::open_dev(
                &directory.path().join("objects.sqlite"),
            )?);
            let ownership = Arc::new(
                crate::ownership_store::BucketOwnership::new(
                    (*bucket).clone(),
                    (*bucket).clone(),
                    "bundle-index".into(),
                    "bundle-index-generation".into(),
                )
                .with_lease_ttl_ms(lease_ttl_ms),
            );
            ownership.prepare_lineage().await?;
            let replica = Replication::start(
                &directory.path().join("replicas"),
                ReplicaStorage::new(
                    bucket.store.clone(),
                    ReplicaStorageOptions {
                        prefix: bucket.prefix.clone(),
                        ..Default::default()
                    },
                )?,
                ReplicationOptions {
                    compaction: None,
                    ..Default::default()
                },
            )?;
            let mut slow = (*bucket).clone();
            let throttle = Arc::new(object_store::throttle::ThrottledStore::new(
                object_store::memory::InMemory::new(),
                object_store::throttle::ThrottleConfig::default(),
            ));
            slow.store = throttle.clone();
            slow.cas_store = throttle.clone();
            let manager = Arc::new(NodeLogManager::new(
                &ownership.log_session()?,
                Arc::new(slow),
                Arc::new(OwnLog {
                    ownership,
                    nudge: Box::new(|| {}),
                    write_lock: tokio::sync::Mutex::new(()),
                }),
                replica.ltx(),
                Arc::new(NoPeers),
                LogOptions::default(),
            )?);
            let mut owner = DurabilityOwner::new(manager.clone(), false);
            let result = check(&manager, &throttle).await;
            owner.shutdown_local().await;
            result
        })
        .await;
    domain.shutdown().await;
    checked??;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn historical_gc_drains_proven_rows_and_backs_off_until_coverage_arrives(
) -> anyhow::Result<()> {
    use cellar_ltx::{bundle, ltx, TXID};
    with_throttled_log(async |manager, throttle| {
        let header = ltx::Header {
            version: ltx::VERSION,
            flags: ltx::HEADER_FLAG_NO_CHECKSUM,
            page_size: 4096,
            commit: 1,
            min_txid: TXID(1),
            max_txid: TXID(1),
            ..Default::default()
        };
        let body = bundle::encode(&[bundle::BundleEntry {
            cell: "Counter:slow".into(),
            cell_epoch: 1,
            txid: 1,
            bytes: ltx::encode_file(&header, &[(1, vec![0; 4096])], 0)?,
        }])?;

        let segment = ltx::encode_file(&header, &[(1, vec![0; 4096])], 0)?;
        manager
            .ltx
            .upload_raw_l0("Counter:slow", 1, 1, 1, &segment)
            .await?;
        let history = format!("log/{}/{}/old/bundle", manager.node, manager.lineage);
        let current = format!("log/{}/bundle/live", manager.session);
        let missing = format!("{history}/uncovered");
        manager.bucket.put(&current, body.clone()).await?;
        manager
            .bucket
            .put(
                &missing,
                bundle::encode(&[bundle::BundleEntry {
                    cell: "Counter:slow".into(),
                    cell_epoch: 2,
                    txid: 1,
                    bytes: segment.clone(),
                }])?,
            )
            .await?;
        for i in 0..20 {
            manager
                .bucket
                .put(&format!("{history}/{i:02}"), body.clone())
                .await?;
        }
        throttle.config_mut(|cfg| cfg.wait_get_per_call = std::time::Duration::from_millis(150));
        manager.gc_other_generations().await?;
        let remaining = manager.bucket.list(&history).await?.len();
        anyhow::ensure!(
            remaining > 1 && remaining < 21,
            "expected a partial batch, got {remaining} objects"
        );
        throttle.config_mut(|cfg| cfg.wait_get_per_call = std::time::Duration::ZERO);
        for _ in 0..2 {
            manager.gc_other_generations().await?;
        }
        anyhow::ensure!(manager.bucket.list(&history).await?.len() == 1);
        anyhow::ensure!(manager.bucket.get(&missing).await?.is_some());
        anyhow::ensure!(manager.bucket.get(&current).await?.is_some());

        // Advance two whole cycles with only uncovered history left.
        for _ in 0..2 {
            manager.gc_other_generations().await?;
        }
        let idle = manager.other_generation_gc_idle.lock().unwrap().idle_ms;
        anyhow::ensure!(idle >= 2 * LOG_MAINTENANCE_TICK_MS);
        manager
            .ltx
            .upload_raw_l0("Counter:slow", 2, 1, 1, &segment)
            .await?;
        throttle.config_mut(|cfg| cfg.wait_list_per_call = std::time::Duration::from_secs(30));
        manager.gc_other_generations_if_due().await?;
        throttle.config_mut(|cfg| cfg.wait_list_per_call = std::time::Duration::ZERO);
        anyhow::ensure!(manager.bucket.get(&missing).await?.is_some());
        manager.gc_other_generations().await?;
        anyhow::ensure!(manager.bucket.get(&missing).await?.is_none());
        anyhow::ensure!(manager.bucket.get(&current).await?.is_some());
        anyhow::ensure!(manager.other_generation_gc_idle.lock().unwrap().idle_ms == 0);
        Ok(())
    })
    .await
}

/// The record of a retired node, without a log.
fn tombstone(node: &str, lineage: &str) -> crate::ownership_store::NodeLeaseWire {
    crate::ownership_store::NodeLeaseWire {
        profile: None,
        lineage: lineage.into(),
        node: node.into(),
        expires_ms: 0,
        addr: String::new(),
        probe_public_key: String::new(),
        peer_protocol: 1,
        paced_handoff: true,
        generation: "peer-generation".into(),
        log: None,
        load: Default::default(),
    }
}

fn sealed_log() -> crate::ownership_store::NodeLogWire {
    crate::ownership_store::NodeLogWire {
        binding: None,
        state: "sealed".into(),
        epoch: 1,
        ensemble: Vec::new(),
        tiered: 0,
        may_have_fleet_acks: false,
        claimant: None,
        claimed_ms: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dead_leader_sweep_reuses_only_unchanged_settled_tombstones() -> anyhow::Result<()> {
    with_throttled_log(async |manager, throttle| {
        let node = "peer-test";
        let key = lease_key(node);
        let mut lease = tombstone(node, &manager.lineage);
        manager
            .bucket
            .put(&key, serde_json::to_vec(&lease)?)
            .await?;
        manager.sweep_dead_leaders().await?;
        // A single GET would exceed the entire test window.
        throttle.config_mut(|cfg| cfg.wait_get_per_call = std::time::Duration::from_secs(30));
        crate::asyncrt::timeout(
            std::time::Duration::from_secs(2),
            manager.sweep_dead_leaders(),
        )
        .await??;
        throttle.config_mut(|cfg| cfg.wait_get_per_call = std::time::Duration::ZERO);
        // Reuse the key with a sealed record. A fresh read must drive
        // the sealed-session collector even though expiry is still zero.
        lease.log = Some(sealed_log());
        let bundle = format!("log/{node}/{}/{}/bundle/1", lease.lineage, lease.generation);
        manager.bucket.put(&bundle, vec![0]).await?;
        manager
            .bucket
            .put(&key, serde_json::to_vec(&lease)?)
            .await?;
        manager.sweep_dead_leaders().await?;
        anyhow::ensure!(manager.bucket.get(&bundle).await?.is_none());
        anyhow::ensure!(manager.bucket.get(&key).await?.is_some());
        // Nothing is left of that session, so its record is settled as well.
        throttle.config_mut(|cfg| cfg.wait_get_per_call = std::time::Duration::from_secs(30));
        crate::asyncrt::timeout(
            std::time::Duration::from_secs(2),
            manager.sweep_dead_leaders(),
        )
        .await??;
        Ok(())
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dead_leader_sweep_passes_over_a_renewed_record_only_once() -> anyhow::Result<()> {
    with_leased_log(60_000, async |manager, throttle| {
        let node = "peer-test";
        let key = lease_key(node);
        let mut lease = tombstone(node, &manager.lineage);
        manager
            .bucket
            .put(&key, serde_json::to_vec(&lease)?)
            .await?;
        // A record seen for the first time is read, however new it is.
        manager.sweep_dead_leaders().await?;
        lease.log = Some(sealed_log());
        let bundle = format!("log/{node}/{}/{}/bundle/1", lease.lineage, lease.generation);
        manager.bucket.put(&bundle, vec![0]).await?;
        manager
            .bucket
            .put(&key, serde_json::to_vec(&lease)?)
            .await?;
        // A single GET would exceed the entire test window.
        throttle.config_mut(|cfg| cfg.wait_get_per_call = std::time::Duration::from_secs(30));
        crate::asyncrt::timeout(
            std::time::Duration::from_secs(2),
            manager.sweep_dead_leaders(),
        )
        .await??;
        throttle.config_mut(|cfg| cfg.wait_get_per_call = std::time::Duration::ZERO);
        anyhow::ensure!(manager.bucket.get(&bundle).await?.is_some());
        // The record still looks new, but nobody has renewed it since.
        manager.sweep_dead_leaders().await?;
        anyhow::ensure!(manager.bucket.get(&bundle).await?.is_none());
        Ok(())
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dead_leader_sweep_retries_its_own_failed_recovery_at_once() -> anyhow::Result<()> {
    with_leased_log(60_000, async |manager, _| {
        let node = "peer-test";
        let key = lease_key(node);
        let mut lease = tombstone(node, &manager.lineage);
        lease.log = Some(crate::ownership_store::NodeLogWire {
            state: "open".into(),
            ..sealed_log()
        });
        let damaged = format!(
            "log/{node}/{}/{}/bundle/e1-1.ltxb",
            lease.lineage, lease.generation
        );
        manager.bucket.put(&damaged, vec![0]).await?;
        manager
            .bucket
            .put(&key, serde_json::to_vec(&lease)?)
            .await?;
        let state = async || {
            let read = read_node_record(&manager.bucket, node).await?;
            let log = read.and_then(|(wire, _)| wire.log).context("no log")?;
            anyhow::Ok(log.state)
        };
        manager.sweep_dead_leaders().await?;
        anyhow::ensure!(state().await? == "recovering");
        // The claim that this node just wrote must not pass for the renewal
        // of a live one.
        manager.bucket.delete(&damaged).await?;
        manager.sweep_dead_leaders().await?;
        anyhow::ensure!(state().await? == "sealed");
        Ok(())
    })
    .await
}

/// The seal lists the bundles only after it began to close the log. An upload
/// that ends later can be missing from the list, so it proves nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upload_that_outlives_the_start_of_a_close_is_not_credited() -> anyhow::Result<()> {
    use cellar_ltx::{bundle, ltx, TXID};
    let flushed = |txid| {
        let header = ltx::Header {
            version: ltx::VERSION,
            flags: ltx::HEADER_FLAG_NO_CHECKSUM,
            page_size: 4096,
            commit: 1,
            min_txid: TXID(txid),
            max_txid: TXID(txid),
            ..Default::default()
        };
        anyhow::Ok(vec![bundle::BundleEntry {
            cell: "Counter:late".into(),
            cell_epoch: 1,
            txid,
            bytes: ltx::encode_file(&header, &[(1, vec![0; 4096])], 0)?,
        }])
    };
    with_throttled_log(async |manager, throttle| {
        let (node, lineage, generation) = session_parts(&manager.session)?;
        let mut lease = tombstone(node, lineage);
        lease.generation = generation.into();
        let open = crate::ownership_store::NodeLogWire {
            state: "open".into(),
            ..sealed_log()
        };
        install_shipper(manager, log_from_wire(&open)?);
        lease.log = Some(open);
        manager
            .bucket
            .put(&lease_key(node), serde_json::to_vec(&lease)?)
            .await?;
        let outcome = manager.put_bundle(flushed(1)?).await;
        anyhow::ensure!(matches!(outcome, BundleOutcome::Credited));

        throttle.config_mut(|cfg| cfg.wait_put_per_call = std::time::Duration::from_millis(300));
        let close = async {
            crate::asyncrt::sleep(std::time::Duration::from_millis(50)).await;
            manager.closing.store(true, Ordering::SeqCst);
        };
        // The close comes first in every poll, also after a pause of this task.
        let ((), outcome) =
            futures_util::future::join(close, manager.put_bundle(flushed(2)?)).await;
        anyhow::ensure!(
            matches!(outcome, BundleOutcome::Retry),
            "a closing log took credit for a late bundle"
        );
        Ok(())
    })
    .await
}

/// A flush needs an ensemble only for its epoch, so this one has no members.
fn install_shipper(manager: &NodeLogManager, record: log_tier::LogRecord) {
    *manager.inner.lock().unwrap() = Some(Arc::new(FleetShipper {
        transport_budget: manager.transport_budget.clone(),
        eligible_until: Arc::new(std::sync::atomic::AtomicU64::new(u64::MAX)),
        followers: manager.followers,
        node: manager.session.clone(),
        transport: manager.transport.clone(),
        live_log: manager.live_log.clone(),
        activated: Default::default(),
        epoch: record.epoch,
        record,
        members: Vec::new(),
        lanes: Vec::new(),
        pipeline: 1,
        seq: Default::default(),
        degraded: Default::default(),
        outstanding: Default::default(),
        policy: manager.policy.clone(),
        stream: None,
    }));
}

#[test]
fn saturation_retains_index_charges_until_gc() {
    let budget = WorkPool::new(512);
    let mut index = BundleIndex::default();
    index.insert("key".into(), vec![row(1)], budget.reserve(512).unwrap());
    assert!(budget.reserve(1).is_none());
    index.remove(&["missing".into()]);
    assert!(budget.reserve(1).is_none());
    index.remove(&["key".into()]);
    assert_eq!(budget.sample()["bytes"], 0);
    assert!(budget.reserve(512).is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_a_single_cell_epoch_in_one_window_skips_the_final_hint() -> anyhow::Result<()> {
    use recovery_progress::{CoveredCell, Progress};
    with_throttled_log(async |manager, _| {
        let mut beat = ClaimBeat::new();
        for (session, windows, epochs, checkpoint) in [
            ("single", 1, 1, false),
            ("windows", 2, 1, true),
            ("epochs", 1, 2, true),
        ] {
            let mut progress = Progress::load(manager, session, &mut beat).await?;
            for epoch in 1..=epochs {
                progress
                    .completed(
                        &manager.bucket,
                        CoveredCell {
                            cell: "a".into(),
                            epoch,
                            through: 7,
                        },
                    )
                    .await;
            }
            progress.finish_window(&manager.bucket, windows).await;
            let keys = manager
                .bucket
                .list(&format!("log/{session}/recovered/"))
                .await?;
            assert_eq!(keys.len(), usize::from(checkpoint));
            let cold = Progress::load(manager, session, &mut beat).await?;
            for epoch in 1..=epochs {
                assert_eq!(progress.through("a", epoch), Some(7));
                assert_eq!(cold.through("a", epoch), checkpoint.then_some(7));
            }
        }
        Ok(())
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cold_recovery_reuses_partial_windows_and_rejects_corrupt_hints() -> anyhow::Result<()> {
    use recovery_progress::{CoveredCell, Progress};
    with_throttled_log(async |manager, _| {
        let mut beat = ClaimBeat::new();
        let session = "s";
        let mut first = Progress::load(manager, session, &mut beat).await?;
        first
            .completed(
                &manager.bucket,
                CoveredCell {
                    cell: "a".into(),
                    epoch: 1,
                    through: 7,
                },
            )
            .await;
        first.flush(&manager.bucket).await;
        drop(first);
        let mut cold = Progress::load(manager, session, &mut beat).await?;
        assert_eq!(cold.through("a", 1), Some(7));
        assert_eq!(cold.through("a", 2), None);
        cold.completed(
            &manager.bucket,
            CoveredCell {
                cell: "a".into(),
                epoch: 1,
                through: 6,
            },
        )
        .await;
        cold.flush(&manager.bucket).await;
        let keys = manager.bucket.list("log/s/recovered/").await?;
        assert_eq!(keys.len(), 1);
        manager
            .bucket
            .put(keys[0].location.as_ref(), b"corrupt".to_vec())
            .await?;
        let retry = Progress::load(manager, session, &mut beat).await?;
        assert_eq!(retry.through("a", 1), None);
        Ok(())
    })
    .await
}

/// The lane uses the production framing and follower disk journal. Lose the
/// owner before the first bucket publication, then reopen the peer from disk.
#[cfg(all(feature = "pglite", unix))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_peer_proof_survives_an_owner_loss_and_a_follower_restart() -> anyhow::Result<()> {
    recover_peer_row(None).await
}

#[cfg(all(feature = "pglite", unix))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the native cellar-pglite helper"]
async fn postgres_peer_proof_replays_a_real_transaction_on_takeover() -> anyhow::Result<()> {
    let helper =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/debug/cellar-pglite");
    recover_peer_row(Some(&helper)).await
}

#[cfg(all(feature = "pglite", unix))]
async fn recover_peer_row(helper: Option<&std::path::Path>) -> anyhow::Result<()> {
    with_throttled_log(async |manager, _| {
        let cell = "Sql:peer-test";
        let peer = "follower";
        let root = tempfile::tempdir()?;
        let (node, lineage, generation) = session_parts(&manager.session)?;
        let mut lease = tombstone(node, lineage);
        lease.generation = generation.into();
        let open = crate::ownership_store::NodeLogWire {
            state: "open".into(),
            ensemble: vec![peer.into()],
            may_have_fleet_acks: true,
            ..sealed_log()
        };
        install_shipper(manager, log_from_wire(&open)?);
        lease.log = Some(open);
        manager
            .bucket
            .put(&lease_key(node), serde_json::to_vec(&lease)?)
            .await?;
        let (sender, mut lane) = tokio::sync::mpsc::unbounded_channel();
        {
            let mut inner = manager.inner.lock().unwrap();
            let shipper = Arc::get_mut(inner.as_mut().unwrap()).unwrap();
            shipper.members.push(Member {
                node: peer.into(),
                addr: String::new(),
            });
            shipper.lanes.push(sender);
            shipper.activated.store(true, Ordering::Release);
        }
        let durable = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let entry = crate::postgres::unarchived_transaction(&manager.ltx, cell, 7, helper).await?;
        let ticket = entry.txid;
        let round = manager
            .ship_postgres(entry, durable.clone())
            .context("inactive PostgreSQL lane")?;
        let job = lane.try_recv()?;
        assert_eq!(job.req.truncate_to, 0);
        let follower = || FollowerStore::new(root.path(), Some(manager.bucket.clone()), peer);
        let ack = follower()
            .append(decode_append(&encode_append(&job.req))?)
            .await;
        anyhow::ensure!(append_confirms(round.epoch, 1, &ack));
        job.resp.send(Some((peer.into(), ack.end))).unwrap();
        assert_eq!(round.confirmation.await.last_seq(), Some(1));
        assert!(manager.postgres_eligible(round.epoch, round.grant));
        assert!(!manager.postgres_covered(Some(cell)));
        assert!(!manager.postgres_tiered());

        let disk = follower();
        let leader = manager.session.clone();
        let sealed = disk
            .seal(&SealReq {
                leader: leader.clone(),
                epoch: round.epoch,
            })
            .await?;
        assert_eq!(sealed.end, 1);
        let tail = disk.tail(&TailReq { leader }).await?;
        assert!(tail.range.complete);
        assert_eq!(tail.entries.len(), 1);
        let mut gathered = manager.recovery_rows();
        for entry in tail.entries {
            gathered.insert(
                (entry.cell, entry.cell_epoch, entry.txid),
                entry.bytes,
                recovery_rows::Priority::Preferred,
                recovery_rows::Duplicates::First,
            )?;
        }
        assert_eq!(manager.upload_spilled(gathered, None).await?, 1);
        crate::postgres::verify_takeover(&manager.ltx, cell, 8, helper).await?;
        durable.store(ticket, Ordering::Release);
        assert!(manager.postgres_tiered());
        Ok(())
    })
    .await
}
