// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Real read-only TLS sessions. The reader, the application and the
//! provisioner each open their own catalog, even on the in-memory path.
use super::*;
use cellule::sdk::{FleetNamedService, FleetServiceConnection, FleetServiceName, ServiceRouting};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn service_relay_scopes_pages_and_preserves_direct_rollback() -> Result<()> {
    Box::pin(exercise(Fixture::new().await?, false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a private versioned RustFS bucket"]
async fn rustfs_service_relay_confirms_signed_boot_and_rejects_revoked_reader() -> Result<()> {
    let store = fault::Store::around(rustfs::outage_store("service-reader", false)?);
    Box::pin(exercise(Fixture::with_store(store).await?, true)).await
}

async fn invoke(
    service: &FleetNamedService,
    expected: &FleetServiceEndpoint,
) -> Result<FleetServiceConnection> {
    let mut session = service.connect_queued(TIMEOUT).await?;
    ensure!(
        session.endpoint.node == expected.node
            && session.endpoint.boot == expected.boot
            && session.endpoint.process == expected.process
            && session.endpoint.address == expected.address
    );
    ensure!(session.stream.read_u8().await? == 17);
    session.stream.write_u8(91).await?;
    session.stream.flush().await?;
    ensure!(session.stream.read_u8().await? == 91);
    Ok(session)
}

async fn exercise(f: Fixture, batch: bool) -> Result<()> {
    let name = FleetServiceName::new("commerce", "inventory", NonZeroU16::MIN, [3; 32])?;
    let (publish, registration) = reserve_with_capability(&f, name.capability_digest()).await?;
    let node = registration.reservation.spec.node;
    let writer = if batch {
        batch_writer(&f).await?
    } else {
        f.catalog.clone()
    };
    let live = serve_registration(&f, &writer, publish, registration, TIMEOUT, true).await?;
    live.ready.send_replace(true);
    let target = f
        .catalog
        .resolve_service(node, TIMEOUT)
        .await?
        .context("missing boot")?;
    let admin = Fixture::catalog(&f.domain, f.bucket.clone())?;
    let initial = admin.read(TIMEOUT).await?;
    let cut = admin
        .open_service_read_grants(&initial, &request(3, initial.revision()), TIMEOUT)
        .await?
        .snapshot;
    let mut authority = CertificateParams::new(Vec::<String>::new())?;
    authority.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = CertifiedIssuer::self_signed(authority, KeyPair::generate()?)?;
    let server = credentials(&ca)?;
    let reader = credentials(&ca)?;
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let address = socket.local_addr()?;
    let relay = Fixture::catalog(&f.domain, f.bucket.clone())?;
    relay.set_service_read_mode(0, ReadMode::Granted)?;
    let pin = server.fingerprint();
    let allow = [(reader.fingerprint(), name.capability_digest())]
        .into_iter()
        .collect();
    let run = relay.clone();
    let (stop, rx) = watch::channel(false);
    let task = f.domain.spawn(async move {
        run.serve_service_reads(socket, &server, allow, NonZeroU16::new(8).unwrap(), rx)
            .await
    })?;
    let limit = NonZeroU16::new(2).unwrap();
    let shared = Fixture::catalog(&f.domain, f.bucket.clone())?;
    ensure!(shared
        .clone()
        .with_service_read_relay(address, "localhost", pin, &reader, limit)
        .is_err());
    let connect = |pin, leaf: &FleetServiceCredentials| -> Result<FleetCatalog> {
        let client = Fixture::catalog(&f.domain, f.bucket.clone())?;
        client.set_service_read_mode(0, ReadMode::Granted)?;
        Ok(client.with_service_read_relay(address, "localhost", pin, leaf, limit)?)
    };
    let resolver = |catalog: &FleetCatalog, scope| {
        FleetNamedService::new(catalog, scope, live.client.clone(), NonZeroU16::MIN)
    };
    let catalog = connect(pin, &reader)?;
    let good = resolver(&catalog, name)
        .with_routing(ServiceRouting::default().per_endpoint(NonZeroU16::MIN));
    ensure!(connect(reader.fingerprint(), &reader).is_err());
    ensure!(resolver(&connect([8; 32], &reader)?, name)
        .connect(TIMEOUT)
        .await
        .is_err());
    ensure!(resolver(&connect(pin, &credentials(&ca)?)?, name)
        .connect(TIMEOUT)
        .await
        .is_err());
    let other = FleetServiceName::new("commerce", "orders", NonZeroU16::MIN, [3; 32])?;
    ensure!(matches!(
        resolver(&catalog, other).connect(TIMEOUT).await,
        Err(DialError::Unauthorized)
    ));
    ensure!(live.calls.load(Ordering::Acquire) == 0);
    let before = catalog.object_traffic().authority.gets;
    let held = invoke(&good, &target).await?;
    let calls = catalog.service_read_relay_traffic().unwrap();
    ensure!(calls.pages == 2 && calls.resolves == 1 && calls.confirms == 1 && calls.rejected == 1);
    if batch {
        ensure!(calls.direct == 0 && catalog.object_traffic().authority.gets == before);
    } else {
        ensure!(calls.direct == 2 && catalog.object_traffic().authority.gets > before);
    }
    // The dial slot has been returned, but the connection still owns the
    // assignment. Neither a clone nor the FIFO path can bypass its limit.
    ensure!(matches!(
        good.clone().connect_queued(TIMEOUT).await,
        Err(DialError::Overloaded)
    ));
    ensure!(live.calls.load(Ordering::Acquire) == 1);
    drop(held);
    // Changing authority invalidates the relay's old grant. Rearming a
    // different gate cannot revive this reader, even with a retained page.
    let denied = admin
        .revoke_discovery_certificate(
            &cut,
            &request(4, cut.revision()),
            reader.fingerprint(),
            TIMEOUT,
        )
        .await?
        .snapshot;
    admin
        .open_service_read_grants(&denied, &request(5, denied.revision()), TIMEOUT)
        .await?;
    ensure!(matches!(
        good.connect(TIMEOUT).await,
        Err(DialError::Unauthorized)
    ));
    ensure!(live.calls.load(Ordering::Acquire) == 1);
    stop.send_replace(true);
    task.await??;
    ensure!(good.connect(TIMEOUT).await.is_err());
    ensure!(live.calls.load(Ordering::Acquire) == 1);
    let attempts = catalog.service_read_relay_traffic().unwrap();
    catalog.set_service_read_mode(catalog.service_read_status().generation, ReadMode::Direct)?;
    invoke(&good, &target).await?;
    ensure!(live.calls.load(Ordering::Acquire) == 2);
    let after = catalog.service_read_relay_traffic().unwrap();
    ensure!(
        after.resolves == attempts.resolves
            && after.pages == attempts.pages
            && after.confirms == attempts.confirms
    );
    live.stop.send_replace(true);
    live.task.await??;
    f.close().await;
    Ok(())
}
