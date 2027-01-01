// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Count only foreground client reads. Listener polls and the server's
//! independent admission checks run on separate tasks.
use super::*;
use cellule::raft::hosting::FleetServiceReadMode as Mode;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn named_calls_share_pages_without_sharing_authority_or_blocking_other_dials() -> Result<()> {
    Box::pin(verified_calls(Fixture::new().await?)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires explicit owned RustFS endpoint, bucket and isolated prefix"]
async fn rustfs_named_calls_verify_each_route_under_concurrent_selection() -> Result<()> {
    let store = fault::Store::around(rustfs::outage_store("named-authority", false)?);
    Box::pin(verified_calls(Fixture::with_store(store).await?)).await
}

async fn check_reads(client: &InventoryService, request: &str, expected: usize) -> Result<()> {
    let (result, objects) = fault::count_reads(client.reserve(order(request))).await;
    let reply = result?;
    ensure!(reply.request_id == request && reply.instance == "inventory");
    for key in ["pin", "head"] {
        let observed = objects.get(&Fixture::key(key)).copied().unwrap_or(0);
        ensure!(
            observed == expected,
            "{request}: {key} reads {observed}, expected {expected}"
        );
    }
    Ok(())
}

async fn verified_calls(f: Fixture) -> Result<()> {
    let hosts = Platform::new()?;
    let orders = Box::pin(
        hosts
            .builder(&f, 1, "orders")
            .await?
            .concurrency(NonZeroU16::new(2).unwrap())
            .dependency::<InventoryService>("inventory", hosts.caller.clone())
            .start(InventoryRegistration::service(hosts.handler("orders"))?),
    )
    .await?;
    let target = hosts.handler("inventory");
    let provider = Box::pin(
        hosts
            .builder(&f, 2, "inventory")
            .await?
            .start(InventoryRegistration::service(target.clone())?),
    )
    .await?;
    let client = orders.service::<InventoryService>("inventory")?;
    // Reserve both slots. One cold lookup cannot occupy another caller's
    // catalog turn. Neither call can join an observation already in flight.
    let gate = Arc::new(fault::RegistryGate::default());
    gate.armed.store(true, Ordering::Release);
    let waiter = gate.clone();
    let first = client.reserve_with_timeout(order("stalled"), TIMEOUT);
    let pending = f
        .domain
        .spawn(async move { fault::gate_read(Fixture::key("pin"), waiter, first).await })?;
    application::enter(&f, &gate).await?;
    let second = check_reads(&client, "independent", 3).await;
    gate.resume.notify_one();
    ensure!(pending.await??.request_id == "stalled");
    second?;
    check_reads(&client, "warm", 2).await?;
    let refused = fault::missing_read(Fixture::key("pin"), client.reserve(order("missing"))).await;
    ensure!(refused.unwrap_err().outcome() == EffectOutcome::NotCommitted);
    ensure!(target.calls.load(Ordering::Acquire) == 3);
    let mode = |mode| {
        f.catalog
            .set_service_read_mode(f.catalog.service_read_status().generation, mode)
    };
    mode(Mode::Direct)?;
    check_reads(&client, "direct", 3).await?;
    check_reads(&client, "still-direct", 3).await?;
    mode(Mode::Configured)?;
    check_reads(&client, "generation", 3).await?;
    check_reads(&client, "new-page", 2).await?;
    ensure!(target.calls.load(Ordering::Acquire) == 7);

    // Change every boot after the warm cursor suggests a destination but
    // before its pre-dial cut. Only the replacement may receive this RPC.
    let replacement = hosts.handler("replacement");
    let builder = hosts.builder(&f, 3, "inventory").await?;
    gate.armed.store(true, Ordering::Release);
    let waiter = gate.clone();
    let changing = client.reserve_with_timeout(order("changing"), TIMEOUT);
    let pending = f
        .domain
        .spawn(async move { fault::gate_read(Fixture::key("pin"), waiter, changing).await })?;
    application::enter(&f, &gate).await?;
    let next =
        Box::pin(builder.start(InventoryRegistration::service(replacement.clone())?)).await?;
    provider.shutdown().await?;
    gate.resume.notify_one();
    let response = pending.await??;
    ensure!(response.request_id == "changing" && response.instance == "replacement");
    ensure!(target.calls.load(Ordering::Acquire) == 7);
    ensure!(replacement.calls.load(Ordering::Acquire) == 1);
    next.shutdown().await?;
    ensure!(
        client
            .reserve(order("withdrawn"))
            .await
            .unwrap_err()
            .outcome()
            == EffectOutcome::NotCommitted
    );
    ensure!(target.calls.load(Ordering::Acquire) == 7);
    ensure!(replacement.calls.load(Ordering::Acquire) == 1);
    orders.shutdown().await?;
    f.close().await;
    Ok(())
}
