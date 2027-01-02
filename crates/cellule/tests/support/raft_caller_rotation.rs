// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Local issuer changes and fleet-wide denials are independent. Keep a copy
//! of the first caller key to test server admission after the issuer rotates.
use super::*;
use cellule::raft::hosting::FleetServiceReadMode as Mode;
use cellule::sdk::{
    FleetNamedService, FleetServiceCredentialSource as Source, FleetServiceDialError as DialError,
};

#[derive(Default)]
struct Recorder {
    seen: std::sync::Mutex<Vec<[u8; 32]>>,
    release: tokio::sync::Notify,
}

impl InventoryServiceHandler for Recorder {
    fn reserve(
        self: Arc<Self>,
        caller: ServiceCaller,
        input: ReserveRequest,
    ) -> HandlerFuture<ReserveResponse> {
        Box::pin(async move {
            self.seen.lock().unwrap().push(caller.certificate);
            if input.request_id == "hold" {
                self.release.notified().await;
            }
            Ok(ReserveResponse {
                request_id: input.request_id,
                instance: "inventory".into(),
            })
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn caller_source_rejects_foreign_scopes_and_late_issuance() -> Result<()> {
    let f = Fixture::new().await?;
    let hosts = Platform::new()?;
    let name = Service::<InventoryService>::name("commerce", "inventory")?;
    let other = Service::<InventoryService>::name("commerce", "payments")?;
    let foreign = FleetCatalog::new(
        &f.domain,
        f.bucket.clone(),
        ClusterId::new([9; 16])?,
        IncarnationId::new([8; 16])?,
        "coordination/",
    )?;
    let source = Source::new(&f.catalog, name, hosts.caller.clone())?;
    for (catalog, label) in [(&foreign, name), (&f.catalog, other)] {
        ensure!(matches!(
            FleetNamedService::rotating(catalog, label, &source, NonZeroU16::MIN),
            Err(DialError::Unauthorized)
        ));
    }
    let inventory = FleetNamedService::rotating(&f.catalog, name, &source, NonZeroU16::MIN)?;
    let mut watch = inventory.watch();
    let original = source.generation();
    let suspended = source.publish(original, None)?;
    ensure!(matches!(
        source.publish(original, Some(hosts.caller.clone())),
        Err(DialError::Superseded)
    ));
    ensure!(matches!(
        inventory.connect(TIMEOUT).await,
        Err(DialError::Unauthorized)
    ));
    ensure!(matches!(
        watch.refresh(TIMEOUT).await,
        Err(DialError::Unauthorized)
    ));
    ensure!(Box::pin(
        hosts
            .builder(&f, 1, "orders")
            .await?
            .rotating_dependency::<InventoryService>("inventory", &source)
            .start(InventoryRegistration::service(hosts.handler("orders"))?)
    )
    .await
    .is_err());
    ensure!(f.catalog.read(TIMEOUT).await?.node_reservation_count() == 0);
    source.publish(suspended, Some(hosts.caller.clone()))?;
    ensure!(watch.refresh(TIMEOUT).await?.unwrap().instances.is_empty());
    drop(source);
    ensure!(matches!(
        watch.refresh(TIMEOUT).await,
        Err(DialError::Unauthorized)
    ));
    ensure!(matches!(
        inventory.connect(TIMEOUT).await,
        Err(DialError::Unauthorized)
    ));
    f.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn named_queue_bounds_waits_and_checks_credentials_after_admission() -> Result<()> {
    let f = Fixture::new().await?;
    let hosts = Platform::new()?;
    let name = Service::<InventoryService>::name("commerce", "inventory")?;
    let source = Source::new(&f.catalog, name, hosts.caller.clone())?;
    let service = FleetNamedService::rotating(&f.catalog, name, &source, NonZeroU16::MIN)?;
    let gate = Arc::new(fault::RegistryGate::default());
    gate.armed.store(true, Ordering::Release);
    let waiter = gate.clone();
    let first = service.clone();
    let active = f.domain.spawn(async move {
        fault::gate_read(Fixture::key("head"), waiter, first.connect(TIMEOUT)).await
    })?;
    application::enter(&f, &gate).await?;
    let other = service.clone();
    ensure!(matches!(
        other.connect(TIMEOUT).await,
        Err(DialError::Overloaded)
    ));
    ensure!(matches!(
        service.connect_queued(Duration::ZERO).await,
        Err(DialError::Invalid)
    ));
    ensure!(other.queued_dials() == 0);
    {
        let mut cancelled = Box::pin(other.connect_queued(TIMEOUT));
        ensure!(futures_util::poll!(&mut cancelled).is_pending());
        ensure!(matches!(
            service.connect_queued(TIMEOUT).await,
            Err(DialError::Overloaded)
        ));
        ensure!(service.queued_dials() == 1);
    }
    ensure!(matches!(
        service.connect_queued(Duration::from_millis(20)).await,
        Err(DialError::Deadline)
    ));
    let mut queued = Box::pin(other.connect_queued(TIMEOUT));
    ensure!(futures_util::poll!(&mut queued).is_pending());
    ensure!(service.queued_dials() == 3);
    let suspended = source.publish(source.generation(), None)?;
    gate.resume.notify_one();
    ensure!(matches!(active.await?, Err(DialError::Superseded)));
    ensure!(matches!(queued.await, Err(DialError::Unauthorized)));
    source.publish(suspended, Some(hosts.caller.clone()))?;
    ensure!(matches!(
        service.connect_queued(TIMEOUT).await,
        Err(DialError::NotFound)
    ));
    ensure!(other.queued_dials() == 3);
    f.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn caller_rotation_and_revocation_preserve_admitted_work() -> Result<()> {
    Box::pin(caller_lifecycle(Fixture::new().await?, false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires explicit owned versioned RustFS endpoint, bucket and isolated prefix"]
async fn rustfs_caller_rotation_and_revocation_preserve_admitted_work() -> Result<()> {
    let store = fault::Store::around(rustfs::outage_store("service-caller-rotation", false)?);
    Box::pin(caller_lifecycle(Fixture::with_store(store).await?, true)).await
}

async fn pause_before_start<T: Send + 'static>(
    f: &Fixture,
    batched: bool,
    call: impl std::future::Future<Output = T> + Send + 'static,
) -> Result<(Arc<fault::RegistryGate>, asyncrt::TaskHandle<T>)> {
    let gate = Arc::new(fault::RegistryGate::default());
    gate.armed.store(true, Ordering::Release);
    let waiter = gate.clone();
    let task = f
        .domain
        .spawn(async move { fault::gate_read(Fixture::key("head"), waiter, call).await })?;
    // In direct mode the name lookup and exact resolve precede TLS. A batch
    // resolve checks the head on both sides of its shard read. Pause the
    // next read, which confirms the selected boot after the TLS proof.
    application::enter(f, &gate).await?;
    for _ in 0..(2 + usize::from(batched)) {
        gate.armed.store(true, Ordering::Release);
        gate.resume.notify_one();
        application::enter(f, &gate).await?;
    }
    Ok((gate, task))
}

async fn rotate_while_connecting(
    f: &Fixture,
    client: &InventoryService,
    source: &Source,
    next: FleetServiceCredentials,
    batched: bool,
) -> Result<()> {
    let call = client.reserve_with_timeout(order("blocked"), TIMEOUT);
    let (_gate, task) = pause_before_start(f, batched, call).await?;
    source.publish(source.generation(), Some(next))?;
    let cancelled = f
        .domain
        .run(asyncrt::timeout(Duration::from_secs(1), task))
        .await???;
    ensure!(cancelled.unwrap_err().outcome() == EffectOutcome::NotCommitted);
    Ok(())
}

async fn revoke(admin: &FleetCatalog, id: u8, pin: [u8; 32]) -> Result<()> {
    let cut = admin.read(TIMEOUT).await?;
    admin
        .revoke_discovery_certificate(&cut, &request(id, cut.revision()), pin, TIMEOUT)
        .await?;
    Ok(())
}

// A lookup checks both the gossip leaf and application leaf. Count physical
// reads on an independent reader so no listener can warm its cache for it.
async fn denial_reads(reader: &FleetCatalog, node: NodeId) -> Result<Vec<String>> {
    let (endpoint, reads) = fault::count_reads(reader.resolve_service(node, TIMEOUT)).await;
    ensure!(endpoint?.is_some());
    ensure!(reads.get(&Fixture::key("head")) == Some(&1));
    let mut paths = Vec::new();
    for (path, count) in reads {
        if path.contains("/discovery-denials/") {
            ensure!(count == 1, "repeated denial read for one authority cut");
            paths.push(path);
        }
    }
    Ok(paths)
}

async fn caller_lifecycle(mut f: Fixture, batched: bool) -> Result<()> {
    let hosts = Platform::new()?;
    if batched {
        f.catalog = application::batch_writer(&f).await?;
    }
    let admin = Fixture::catalog(&f.domain, f.bucket.clone())?;
    let name = Service::<InventoryService>::name("commerce", "inventory")?;
    let source = Source::new(&f.catalog, name, hosts.caller.clone())?;
    let orders = Box::pin(
        hosts
            .builder(&f, 1, "orders")
            .await?
            .concurrency(NonZeroU16::MIN)
            .rotating_dependency::<InventoryService>("inventory", &source)
            .start(InventoryRegistration::service(hosts.handler("orders"))?),
    )
    .await?;
    let client = orders.service::<InventoryService>("inventory")?;
    let mut watch = orders
        .discovery()
        .service::<InventoryService>("inventory")?
        .watch();
    let recorder = Arc::new(Recorder::default());
    let target = Box::pin(
        hosts
            .builder(&f, 2, "inventory")
            .await?
            .start(InventoryRegistration::service(recorder.clone())?),
    )
    .await?;
    ensure!(watch.refresh(TIMEOUT).await?.unwrap().instances.len() == 1);
    // A retained partition (even an empty one) must not bypass caller
    // suspension or lose its last complete delta across a key change.
    let partition = |index| {
        orders
            .discovery()
            .watch_instances::<InventoryService>("inventory")?
            .partition(index, 2)
            .map_err(anyhow::Error::from)
    };
    let mut partitions = [partition(0)?, partition(1)?];
    let mut published = 0;
    for part in &mut partitions {
        let delta = part.refresh_delta(TIMEOUT).await?.unwrap();
        ensure!(delta.removed.is_empty());
        published += delta.upserted.len();
    }
    ensure!(published == 1);
    let old = FleetNamedService::new(&f.catalog, name, hosts.caller.clone(), NonZeroU16::MIN);
    let (next, pin) = Platform::issue_caller(&hosts.application)?;
    let mode = |mode| {
        f.catalog
            .set_service_read_mode(f.catalog.service_read_status().generation, mode)
    };
    mode(Mode::Direct)?;
    client.reserve(order("first")).await?;
    rotate_while_connecting(&f, &client, &source, next.clone(), batched).await?;
    ensure!(*recorder.seen.lock().unwrap() == [hosts.fingerprint]);
    let suspend = async {
        wait(&f, || Ok(recorder.seen.lock().unwrap().len() == 2)).await?;
        source.publish(source.generation(), None)?;
        recorder.release.notify_one();
        Ok::<_, anyhow::Error>(())
    };
    let (held, paused) = tokio::join!(client.reserve_with_timeout(order("hold"), TIMEOUT), suspend);
    paused?;
    ensure!(held?.request_id == "hold");
    ensure!(
        client.reserve(order("paused")).await.unwrap_err().outcome() == EffectOutcome::NotCommitted
    );
    ensure!(matches!(
        watch.refresh(TIMEOUT).await,
        Err(DialError::Unauthorized)
    ));
    for part in &mut partitions {
        ensure!(matches!(
            part.refresh_delta(TIMEOUT).await,
            Err(DialError::Unauthorized)
        ));
    }
    let foreign = application::credentials(&*issuer()?)?;
    let generation = source.publish(source.generation(), Some(foreign))?;
    ensure!(
        client
            .reserve(order("untrusted"))
            .await
            .unwrap_err()
            .outcome()
            == EffectOutcome::NotCommitted
    );
    source.publish(generation, Some(next))?;
    ensure!(watch.refresh(TIMEOUT).await?.is_none());
    for part in &mut partitions {
        ensure!(part.refresh_delta(TIMEOUT).await?.is_none());
    }
    // A local key change cannot fence other holders. Only the independent
    // catalog writer can revoke the old leaf for every listener.
    drop(old.connect(TIMEOUT).await?);
    let leaked = old.clone();
    let (gate, dial) =
        pause_before_start(&f, batched, async move { leaked.connect(TIMEOUT).await }).await?;
    revoke(&admin, 51, hosts.fingerprint).await?;
    gate.resume.notify_one();
    ensure!(matches!(dial.await?, Err(DialError::Superseded)));
    let reader = Fixture::catalog(&f.domain, f.bucket.clone())?;
    let node = NodeId::new([2; 16])?;
    let first = denial_reads(&reader, node).await?;
    ensure!(first.len() == 1 && denial_reads(&reader, node).await?.is_empty());
    for policy in [Mode::Direct, Mode::Configured, Mode::Shadow, Mode::Granted] {
        if policy == Mode::Granted && batched {
            let cut = admin.read(TIMEOUT).await?;
            admin
                .open_service_read_grants(&cut, &request(52, cut.revision()), TIMEOUT)
                .await?;
        }
        mode(policy)?;
        ensure!(matches!(
            old.connect(TIMEOUT).await,
            Err(DialError::Superseded)
        ));
        let before = f.catalog.object_traffic().activity.server_admit;
        ensure!(client.reserve(order("current")).await?.instance == "inventory");
        if policy == Mode::Granted && batched {
            // Changing callers must recheck the pin, but the same grant and
            // immutable denial set need no second object read.
            let after = f.catalog.object_traffic().activity.server_admit;
            ensure!(before.gets == after.gets && before.heads == after.heads);
            // The same generated client's dependency has now warmed its page.
            // Name selection must not add a pin or head GET to a proven grant.
            let service = orders
                .discovery()
                .service::<InventoryService>("inventory")?;
            let (connection, reads) = fault::count_reads(Box::pin(service.connect(TIMEOUT))).await;
            ensure!(connection?.endpoint.node == node);
            ensure!(reads.is_empty(), "warm granted assignment read storage");
        }
        ensure!(f.catalog.service_read_status().mode == policy);
    }
    // Revoke after warming both the immutable denial cache and a bounded
    // read grant. The successor digest must supersede both cached inputs.
    revoke(&admin, 53, pin).await?;
    let second = denial_reads(&admin, node).await?;
    ensure!(second.len() == 1 && second != first);
    ensure!(matches!(
        fault::missing_read(second[0].clone(), reader.resolve_service(node, TIMEOUT)).await,
        Err(FleetCatalogError::MissingRoot)
    ));
    ensure!(denial_reads(&reader, node).await? == second);
    ensure!(
        client
            .reserve(order("revoked"))
            .await
            .unwrap_err()
            .outcome()
            == EffectOutcome::NotCommitted
    );
    ensure!(*recorder.seen.lock().unwrap() == [hosts.fingerprint, pin, pin, pin, pin, pin]);
    orders.shutdown().await?;
    target.shutdown().await?;
    f.close().await;
    Ok(())
}
