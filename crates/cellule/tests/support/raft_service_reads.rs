// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Paired generated RPC measurements. Only the explicitly ignored tests
//! contact a private, externally supplied loopback object store.
use super::*;
use cellule::raft::hosting::FleetServiceReadMode;
use futures_util::future::join_all;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_hints_preserve_verification_and_direct_override() -> Result<()> {
    managed(Fixture::new().await?).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires explicit owned RustFS endpoint, bucket and isolated prefix"]
async fn rustfs_managed_assignment_reads() -> Result<()> {
    let source = crate::fault::Store::around(crate::rustfs::outage_store("managed-reads", false)?);
    managed(Fixture::with_store(source).await?).await
}

async fn managed(f: Fixture) -> Result<()> {
    let hosts = Platform::new()?;
    let target = hosts.handler("one");
    let provider = Box::pin(
        hosts
            .builder(&f, 2, "inventory")
            .await?
            .start(InventoryRegistration::service(target.clone())?),
    )
    .await?;
    // Keep verification configured for both arms. Direct also disables
    // pre-existing catalog sharing and would confound the comparison.
    let baseline = Box::pin(
        hosts
            .builder(&f, 1, "orders")
            .await?
            .requires::<InventoryService>("inventory")
            .start(InventoryRegistration::service(hosts.handler("orders"))?),
    )
    .await?;
    let orders = Box::pin(
        hosts
            .builder(&f, 3, "orders")
            .await?
            .routing(ServiceRouting::default().reuse_candidates(true))
            .requires::<InventoryService>("inventory")
            .start(InventoryRegistration::service(hosts.handler("orders"))?),
    )
    .await?;
    let direct = baseline.service::<InventoryService>("inventory")?;
    let client = orders.service::<InventoryService>("inventory")?;
    let mut verified = Vec::new();
    for (reuse, client) in [(false, &direct), (true, &client)] {
        ensure!(client.reserve(order("warm")).await?.instance == "one");
        let before = f.catalog.object_traffic().activity;
        for i in 0..24 {
            let id = format!("managed-{i}");
            let reply = client.reserve(order(&id)).await?;
            ensure!(reply.instance == "one" && reply.request_id == id);
        }
        let after = f.catalog.object_traffic().activity;
        let reads = |t: cellule::bucket::ObjectTraffic| t.gets + t.heads;
        let selection = reads(after.named_selection) - reads(before.named_selection);
        let proof = |t: cellule::bucket::CatalogActivity| {
            [
                reads(t.client_resolve),
                reads(t.client_confirm),
                reads(t.server_admit),
            ]
        };
        let phases: [u64; 3] = std::array::from_fn(|i| proof(after)[i] - proof(before)[i]);
        let bytes = after.named_selection.read_bytes - before.named_selection.read_bytes;
        eprintln!("managed reuse={reuse} calls=24 selection={selection} selection_bytes={bytes} verification={phases:?}");
        ensure!(phases.iter().all(|n| *n >= 24));
        if !reuse {
            ensure!(selection >= 24);
        } else {
            ensure!(selection < 24);
        }
        verified.push(phases);
    }
    ensure!(verified[0] == verified[1]);
    provider.set_ready(false)?;
    ensure!(
        client
            .reserve(order("drained"))
            .await
            .unwrap_err()
            .outcome()
            == rpc::EffectOutcome::NotCommitted
    );
    ensure!(target.calls.load(Ordering::SeqCst) == 50);
    provider.set_ready(true)?;
    ensure!(client.reserve(order("recovered")).await?.instance == "one");
    f.catalog.set_service_read_mode(
        f.catalog.service_read_status().generation,
        FleetServiceReadMode::Direct,
    )?;
    let before = f.catalog.object_traffic().activity.named_selection;
    ensure!(client.reserve(order("bypass")).await?.instance == "one");
    let after = f.catalog.object_traffic().activity.named_selection;
    ensure!(after.gets + after.heads > before.gets + before.heads);
    baseline.shutdown().await?;
    orders.shutdown().await?;
    provider.shutdown().await?;
    f.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_assignments_recheck_withdrawal_and_replacement() -> Result<()> {
    let root = tempfile::tempdir()?;
    fleet(Bucket::open_dev(&root.path().join("ordinary.sqlite"))?).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires explicit owned RustFS endpoint, bucket and isolated prefix"]
async fn rustfs_fleet_assignment_reads() -> Result<()> {
    // A full Fleet node needs paginated startup reads, unlike a catalog.
    let config = crate::rustfs::StoreConfig::load("fleet-reads", false)?;
    let store = Arc::new(config.client(Some(object_store::RetryConfig {
        max_retries: 0,
        ..Default::default()
    }))?);
    fleet(Bucket::from_clients(
        store.clone(),
        store.clone(),
        store,
        cellule::bucket::StorageBackend::S3,
        config.bucket,
        format!("{}/", config.prefix),
    )?)
    .await
}

async fn fleet(mut bucket: Bucket) -> Result<()> {
    let faults = Arc::new(crate::fault::Store::around(bucket.store.clone()));
    bucket.store = faults.clone();
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(Box::pin(async {
            let hosts = Platform::new()?;
            let core = node_fixture::Executor::new("assignment-reads")?;
            let start = |name| leased_node(name, hosts.root.path(), &core, bucket.clone());
            let mut orders = start("orders").await?;
            let mut inventory = start("inventory").await?;
            for (reuse, coalesce) in [(false, false), (true, false), (true, true)] {
                let policy = ServiceRouting::default()
                    .reuse_candidates(reuse)
                    .coalesce_fleet_reads(coalesce);
                let credentials = super::super::application::credentials(&hosts.application)?;
                let pin = credentials.fingerprint();
                let target = hosts.handler("one");
                let provider = FleetServiceBindings::new(credentials)
                    .routing(policy.clone())
                    .listen("127.0.0.1:0".parse()?, "localhost")?
                    .export_rpc(
                        "commerce",
                        "inventory",
                        "one",
                        InventoryRegistration::service(target.clone())?,
                        [hosts.fingerprint],
                    )?;
                inventory.set_fleet_services(Some(provider)).await?;
                let imports = FleetServiceBindings::new(hosts.caller.clone())
                    .routing(policy.clone())
                    .import_rpc::<InventoryService>("commerce", "inventory", [pin])?;
                orders.set_fleet_services(Some(imports)).await?;
                let client = orders.fleet_service::<InventoryService>("inventory")?;
                let started = asyncrt::mono_ms();
                let mut latency = Vec::new();
                for burst in 0..4 {
                    let responses = join_all((0..16).map(|i| {
                        let call = client.reserve(order(&format!("{burst}-{i}")));
                        async move {
                            let start = asyncrt::mono_us();
                            let response = call.await;
                            (response, asyncrt::mono_us() - start)
                        }
                    })).await;
                    for (i, (reply, elapsed)) in responses.into_iter().enumerate() {
                        latency.push(elapsed);
                        let reply = reply?;
                        ensure!(
                            reply.instance == "one" && reply.request_id == format!("{burst}-{i}")
                        );
                    }
                }
                latency.sort_unstable();
                let stats = policy.fleet_assignment_traffic();
                // Every logical read is either issued, shared or an advisory
                // hit. One eligible root of eight gives 288 probes in 64 turns.
                ensure!(stats.selection_gets + stats.publication_gets + stats.lease_gets
                    + stats.shared_waiters + stats.candidate_hits == 928);
                let report = format!(
                    "fleet reuse={reuse} coalesce={coalesce} elapsed_ms={} p50_us={} p95_us={} p99_us={} {stats:?}",
                    asyncrt::mono_ms() - started, latency[31], latency[60], latency[63]
                );
                eprintln!("{report}");
                ensure!(
                    stats.verified_assignments == 64
                        && stats.failed_gets == 0
                        && stats.cancelled_gets == 0
                );
                if !coalesce {
                    ensure!(
                        stats.publication_gets == 192
                            && stats.lease_gets == 448
                            && stats.shared_waiters == 0
                    );
                } else {
                    ensure!(
                        stats.shared_waiters > 0 && stats.publication_gets + stats.lease_gets < 640
                    );
                }
                if !reuse {
                    ensure!(stats.selection_gets == 288 && stats.candidate_hits == 0);
                } else {
                    ensure!(stats.candidate_hits > 0 && stats.selection_gets < 288);
                }
                inventory.set_service_ready("one", false).await?;
                ensure!(
                    client
                        .reserve(order("removed"))
                        .await
                        .unwrap_err()
                        .outcome()
                        == rpc::EffectOutcome::NotCommitted
                );
                ensure!(target.calls.load(Ordering::SeqCst) == 64);
                inventory.set_service_ready("one", true).await?;
                ensure!(client.reserve(order("new")).await?.instance == "one");
                ensure!(target.calls.load(Ordering::SeqCst) == 65);
                if coalesce {
                    let path = format!("{}fleet/services-v1", bucket.prefix);
                    *faults.denied_prefix.lock().unwrap() =
                        Some(object_store::path::Path::from(path));
                    let denied = client.reserve(order("no-authority")).await;
                    faults.denied_prefix.lock().unwrap().take();
                    ensure!(denied.unwrap_err().outcome() == rpc::EffectOutcome::NotCommitted);
                    ensure!(faults.denied_prefix_reads.load(Ordering::SeqCst) > 0);
                    ensure!(target.calls.load(Ordering::SeqCst) == 65);
                    ensure!(client.reserve(order("restored")).await?.instance == "one");
                }
                orders.set_fleet_services(None).await?;
                inventory.set_fleet_services(None).await?;
            }
            orders.shutdown(ShutdownMode::Handoff).await?;
            inventory.shutdown(ShutdownMode::Handoff).await?;
            Ok::<_, anyhow::Error>(())
        }))
        .await;
    domain.shutdown().await;
    result?
}
