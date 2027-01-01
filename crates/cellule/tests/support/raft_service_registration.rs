// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Exercise the public listener against a shared real CAS store. The gate
//! pauses one conditional head update without blocking an independent writer.
#[path = "raft_service_application.rs"]
mod application;
#[path = "raft_service_sdk.rs"]
mod sdk;

use super::*;
use cellule::asyncrt;
use cellule::raft::hosting::{
    FleetDiscoveryListener, FleetNodeSpec, FleetRequestIdentity, FleetServiceJournal,
    FleetServiceRegistration, RaftFocaOptions,
};
use cellule_logic::consensus::{DiskLineage, NodeId, ProcessGeneration, ProposalId};
use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair};
use rustls::pki_types::PrivatePkcs8KeyDer;
use tokio::{net::TcpListener, sync::watch};

fn request(id: u8, expected_revision: u64) -> FleetRequestIdentity {
    FleetRequestIdentity {
        id: [id; 16],
        principal: "service-provisioner".into(),
        operation: [71; 16],
        expected_revision,
    }
}

async fn reserve(f: &Fixture) -> Result<(FleetRequestIdentity, FleetServiceRegistration)> {
    reserve_with_capability(f, [4; 32]).await
}

async fn reserve_with_capability(
    f: &Fixture,
    capability_digest: [u8; 32],
) -> Result<(FleetRequestIdentity, FleetServiceRegistration)> {
    let spec = FleetNodeSpec {
        node: NodeId::new([1; 16])?,
        disk: DiskLineage::new([2; 16])?,
        physical_host: IncarnationId::new([3; 16])?,
        label: "service".into(),
        server_name: "localhost".into(),
        capability_digest,
        storage_instance: None,
    };
    let cut = f.catalog.read(TIMEOUT).await?;
    let reserved = f
        .catalog
        .reserve_node(&cut, &request(1, cut.revision()), &spec, TIMEOUT)
        .await?
        .snapshot;
    let registration = FleetServiceRegistration {
        reservation: f
            .catalog
            .node_reservation(&reserved, spec.node, TIMEOUT)
            .await?
            .unwrap(),
        address: ([127, 0, 0, 1], 2600).into(),
        process: ProcessGeneration::new([5; 16])?,
        replaces: None,
    };
    Ok((request(2, reserved.revision()), registration))
}

fn options(socket: &TcpListener, name: &str) -> Result<RaftFocaOptions> {
    let mut ca = CertificateParams::new(Vec::<String>::new())?;
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = CertifiedIssuer::self_signed(ca, KeyPair::generate()?)?;
    let key = KeyPair::generate()?;
    let leaf = CertificateParams::new(vec![name.to_owned()])?.signed_by(&key, &ca)?;
    let bind = socket.local_addr()?;
    RaftFocaOptions::new(
        bind,
        bind,
        vec![ca.der().clone()],
        vec![leaf.der().clone()],
        PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
    )
}

async fn wait(f: &Fixture, ready: impl Fn() -> Result<bool>) -> Result<()> {
    f.domain
        .run(async {
            let start = asyncrt::mono_ms();
            while !ready()? {
                ensure!(
                    asyncrt::mono_ms() - start < 10_000,
                    "service lifecycle deadline"
                );
                asyncrt::sleep(Duration::from_millis(10)).await;
            }
            Ok(())
        })
        .await?
}

fn block_next_commit(f: &Fixture) {
    f.store.fleet_cas_hang.store(true, Ordering::Release);
    f.store.hold_next_fleet_cas.store(true, Ordering::Release);
}

fn release(f: &Fixture) {
    f.store.fleet_cas_hang.store(false, Ordering::Release);
    f.store.fleet_cas_resume.notify_waiters();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_publication_and_withdrawal_replies_preserve_one_boot() -> Result<()> {
    let f = Fixture::new().await?;
    let (publish, service) = reserve(&f).await?;
    let id = service.reservation.spec.node;
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let addr = socket.local_addr()?;
    let tls = options(&socket, "localhost")?;
    let listener = Arc::new(FleetDiscoveryListener::for_registration(
        &f.catalog,
        publish.clone(),
        service.clone(),
        tls.clone(),
    )?);
    let (end, stop) = watch::channel(false);
    f.store
        .fail_fleet_confirmation
        .store(true, Ordering::Release);
    let owner = listener.clone();
    let task = f
        .domain
        .spawn(async move { owner.run_bound(socket, stop).await })?;
    wait(&f, || {
        Ok(listener
            .page(None, 1)?
            .is_some_and(|p| p.fresh && p.generation == 1))
    })
    .await?;
    ensure!(!f.store.fail_fleet_read.load(Ordering::Acquire));
    ensure!(!f.store.fail_fleet_confirmation.load(Ordering::Acquire));
    let live = f.catalog.resolve_service(id, TIMEOUT).await?.unwrap();
    ensure!(live.boot.bytes() == publish.id && live.revision == publish.expected_revision + 1);
    ensure!(live.address == service.address && live.process == service.process);
    let cut = f.catalog.read(TIMEOUT).await?;
    ensure!(cut.discovery_service_count() == 1);
    ensure!(matches!(
        f.catalog.authorize_host(&cut, id, TIMEOUT).await,
        Err(FleetCatalogError::Conflict)
    ));
    // An unrelated writer takes our revision. Withdrawal must condition its
    // next attempt on the new head and reconcile that attempt's lost reply.
    block_next_commit(&f);
    drop(end);
    wait(&f, || Ok(f.store.fleet_cas_waiting.load(Ordering::Acquire))).await?;
    let other = mutation(3, cut.revision(), "other-writer", b"ok");
    let advanced = f.catalog.commit(&cut, &other, TIMEOUT).await?;
    ensure!(advanced.applied_revision == live.revision + 1);
    f.store
        .fail_fleet_confirmation
        .store(true, Ordering::Release);
    release(&f);
    task.await??;
    ensure!(!f.store.fail_fleet_confirmation.load(Ordering::Acquire));
    ensure!(!f.store.fail_fleet_read.load(Ordering::Acquire));
    let cut = f.catalog.read(TIMEOUT).await?;
    ensure!(cut.revision() == advanced.applied_revision + 1 && cut.discovery_service_count() == 0);
    ensure!(
        f.catalog
            .node_reservation(&cut, id, TIMEOUT)
            .await?
            .unwrap()
            .id
            == service.reservation.id
    );
    // Replaying a journaled success cannot reopen the withdrawn boot.
    let replay = FleetDiscoveryListener::for_registration(&f.catalog, publish, service, tls)?;
    let (_hold, stop) = watch::channel(false);
    ensure!(replay.run(stop).await.is_err());
    ensure!(replay.page(None, 1)?.is_none());
    ensure!(f.catalog.resolve_service(id, TIMEOUT).await?.is_none());
    ensure!(f.catalog.read(TIMEOUT).await?.revision() == cut.revision());
    drop(TcpListener::bind(addr).await?);
    f.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_during_publication_reconciles_before_releasing() -> Result<()> {
    let f = Fixture::new().await?;
    let (publish, service) = reserve(&f).await?;
    let id = service.reservation.spec.node;
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let tls = options(&socket, "localhost")?;
    let owner = Arc::new(FleetDiscoveryListener::for_registration(
        &f.catalog,
        publish.clone(),
        service,
        tls,
    )?);
    let (end, stop) = watch::channel(false);
    block_next_commit(&f);
    f.store
        .fail_fleet_confirmation
        .store(true, Ordering::Release);
    let listener = owner.clone();
    let task = f
        .domain
        .spawn(async move { listener.run_bound(socket, stop).await })?;
    wait(&f, || Ok(f.store.fleet_cas_waiting.load(Ordering::Acquire))).await?;
    end.send_replace(true);
    ensure!(f.catalog.resolve_service(id, TIMEOUT).await?.is_none());
    release(&f);
    task.await??;
    ensure!(owner.page(None, 1)?.is_none());
    ensure!(f.catalog.resolve_service(id, TIMEOUT).await?.is_none());
    ensure!(f.catalog.read(TIMEOUT).await?.revision() == publish.expected_revision + 2);
    f.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_replacement_survives_late_withdrawal() -> Result<()> {
    let f = Fixture::new().await?;
    let (publish, mut service) = reserve(&f).await?;
    let id = service.reservation.spec.node;
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let tls = options(&socket, "localhost")?;
    let owner = Arc::new(FleetDiscoveryListener::for_registration(
        &f.catalog,
        publish.clone(),
        service.clone(),
        tls,
    )?);
    let (end, stop) = watch::channel(false);
    let listener = owner.clone();
    let task = f
        .domain
        .spawn(async move { listener.run_bound(socket, stop).await })?;
    wait(&f, || Ok(owner.page(None, 1)?.is_some_and(|p| p.fresh))).await?;
    block_next_commit(&f);
    end.send_replace(true);
    wait(&f, || Ok(f.store.fleet_cas_waiting.load(Ordering::Acquire))).await?;
    let cut = f.catalog.read(TIMEOUT).await?;
    let replace = request(3, cut.revision());
    let successor = TcpListener::bind("127.0.0.1:0").await?;
    service.replaces = Some(ProposalId::new(publish.id)?);
    service.process = ProcessGeneration::new([8; 16])?;
    let next = f
        .catalog
        .publish_discovery_service(
            &cut,
            &replace,
            &service,
            &options(&successor, "localhost")?,
            TIMEOUT,
        )
        .await?;
    release(&f);
    task.await??;
    let live = f.catalog.resolve_service(id, TIMEOUT).await?.unwrap();
    ensure!(live.boot.bytes() == replace.id && live.process == service.process);
    ensure!(live.address == service.address && live.revision == next.applied_revision);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn a_fresh_listener_cannot_take_over_a_journaled_boot() -> Result<()> {
    let f = Fixture::new().await?;
    let (request, service) = reserve(&f).await?;
    let id = service.reservation.spec.node;
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let tls = options(&socket, "localhost")?;
    let cut = f.catalog.read(TIMEOUT).await?;
    let published = f
        .catalog
        .publish_discovery_service(&cut, &request, &service, &tls, TIMEOUT)
        .await?;
    let boot = ProposalId::new(request.id)?;
    let duplicate = FleetDiscoveryListener::for_registration(&f.catalog, request, service, tls)?;
    let (_hold, stop) = watch::channel(false);
    let err = f
        .domain
        .run(asyncrt::timeout(TIMEOUT, duplicate.run_bound(socket, stop)))
        .await?
        .map_err(|_| anyhow::anyhow!("listener adopted a prior publication"))?
        .unwrap_err();
    ensure!(matches!(
        err.downcast_ref::<FleetCatalogError>(),
        Some(FleetCatalogError::Conflict)
    ));
    ensure!(duplicate.page(None, 1)?.is_none());
    let current = f.catalog.resolve_service(id, TIMEOUT).await?.unwrap();
    ensure!(current.boot == boot && current.revision == published.applied_revision);
    f.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn revocation_stops_the_owner_and_retires_its_binding() -> Result<()> {
    let f = Fixture::new().await?;
    let (publish, service) = reserve(&f).await?;
    let id = service.reservation.spec.node;
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let owner = Arc::new(FleetDiscoveryListener::for_registration(
        &f.catalog,
        publish,
        service,
        options(&socket, "localhost")?,
    )?);
    let (_hold, stop) = watch::channel(false);
    let listener = owner.clone();
    let task = f
        .domain
        .spawn(async move { listener.run_bound(socket, stop).await })?;
    wait(&f, || Ok(owner.page(None, 1)?.is_some_and(|p| p.fresh))).await?;
    let live = f.catalog.resolve_service(id, TIMEOUT).await?.unwrap();
    let cut = f.catalog.read(TIMEOUT).await?;
    let revoke = f
        .catalog
        .revoke_discovery_certificate(
            &cut,
            &request(3, cut.revision()),
            live.discovery_certificate,
            TIMEOUT,
        )
        .await?;
    let error = f
        .domain
        .run(asyncrt::timeout(TIMEOUT, task))
        .await?
        .map_err(|_| anyhow::anyhow!("revoked listener failed to stop"))??
        .unwrap_err();
    ensure!(error
        .to_string()
        .contains("superseded or revoked discovery service"));
    let cut = f.catalog.read(TIMEOUT).await?;
    ensure!(cut.revision() == revoke.applied_revision + 1 && cut.discovery_service_count() == 0);
    ensure!(f
        .catalog
        .node_reservation(&cut, id, TIMEOUT)
        .await?
        .is_some());
    ensure!(f.catalog.resolve_service(id, TIMEOUT).await?.is_none());
    f.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unavailable_catalog_reports_unconfirmed_withdrawal() -> Result<()> {
    let f = Fixture::new().await?;
    let (publish, service) = reserve(&f).await?;
    let id = service.reservation.spec.node;
    let boot = ProposalId::new(publish.id)?;
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let addr = socket.local_addr()?;
    let owner = Arc::new(FleetDiscoveryListener::for_registration(
        &f.catalog,
        publish,
        service,
        options(&socket, "localhost")?,
    )?);
    let (end, stop) = watch::channel(false);
    let listener = owner.clone();
    let task = f
        .domain
        .spawn(async move { listener.run_bound(socket, stop).await })?;
    wait(&f, || Ok(owner.page(None, 1)?.is_some_and(|p| p.fresh))).await?;
    f.store.fleet_read_hang.store(true, Ordering::Release);
    f.store.hold_fleet_reads.store(true, Ordering::Release);
    end.send_replace(true);
    let err = f
        .domain
        .run(asyncrt::timeout(Duration::from_secs(15), task))
        .await?
        .map_err(|_| anyhow::anyhow!("withdrawal exceeded shutdown deadline"))??
        .unwrap_err();
    ensure!(err.to_string().contains("service withdrawal unconfirmed"));
    ensure!(matches!(
        err.downcast_ref::<FleetCatalogError>(),
        Some(FleetCatalogError::Unconfirmed)
    ));
    ensure!(f.store.active_fleet_reads.load(Ordering::Acquire) == 0);
    drop(TcpListener::bind(addr).await?);
    f.store.hold_fleet_reads.store(false, Ordering::Release);
    f.store.fleet_read_hang.store(false, Ordering::Release);
    f.store.fleet_read_resume.notify_waiters();
    let live = f.catalog.resolve_service(id, TIMEOUT).await?.unwrap();
    ensure!(live.boot == boot);
    let cut = f.catalog.read(TIMEOUT).await?;
    f.catalog
        .withdraw_discovery_service(&cut, &request(3, cut.revision()), id, boot, TIMEOUT)
        .await?;
    ensure!(f.catalog.resolve_service(id, TIMEOUT).await?.is_none());
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn reissue_requires_an_uncommitted_request_and_unchanged_reservation() -> Result<()> {
    let f = Fixture::new().await?;
    let (original, service) = reserve(&f).await?;
    let id = service.reservation.spec.node;
    let reissue = |reg: FleetServiceRegistration, key| {
        let catalog = &f.catalog;
        let prior = original.clone();
        async move {
            catalog
                .reissue_service_registration(&prior, &reg, [key; 16], TIMEOUT)
                .await
        }
    };
    ensure!(matches!(
        reissue(service.clone(), 4).await,
        Err(FleetCatalogError::Conflict)
    ));
    let cut = f.catalog.read(TIMEOUT).await?;
    let competing = mutation(3, cut.revision(), "other-writer", b"ok");
    let advanced = f.catalog.commit(&cut, &competing, TIMEOUT).await?;
    ensure!(matches!(
        reissue(service.clone(), 2).await,
        Err(FleetCatalogError::Invalid(_))
    ));
    ensure!(matches!(
        reissue(service.clone(), 3).await,
        Err(FleetCatalogError::Conflict)
    ));
    let mut wrong = service.clone();
    wrong.reservation.id = [8; 16];
    ensure!(matches!(
        reissue(wrong, 4).await,
        Err(FleetCatalogError::Conflict)
    ));
    let mut replacing = service.clone();
    replacing.replaces = Some(ProposalId::new([9; 16])?);
    ensure!(matches!(
        reissue(replacing, 4).await,
        Err(FleetCatalogError::Invalid(_))
    ));
    let next = reissue(service.clone(), 4).await?;
    ensure!(next.expected_revision == advanced.applied_revision && next.id == [4; 16]);
    ensure!(next.operation == original.operation && next.principal == original.principal);
    ensure!(f.catalog.read(TIMEOUT).await?.revision() == advanced.applied_revision);
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let owner = Arc::new(FleetDiscoveryListener::for_registration(
        &f.catalog,
        next.clone(),
        service.clone(),
        options(&socket, "localhost")?,
    )?);
    let listener = owner.clone();
    let (end, stop) = watch::channel(false);
    let task = f
        .domain
        .spawn(async move { listener.run_bound(socket, stop).await })?;
    wait(&f, || Ok(owner.page(None, 1)?.is_some_and(|p| p.fresh))).await?;
    ensure!(
        f.catalog
            .resolve_service(id, TIMEOUT)
            .await?
            .unwrap()
            .boot
            .bytes()
            == next.id
    );
    ensure!(matches!(
        reissue(service.clone(), 5).await,
        Err(FleetCatalogError::Conflict)
    ));
    end.send_replace(true);
    task.await??;
    ensure!(f.catalog.resolve_service(id, TIMEOUT).await?.is_none());
    ensure!(matches!(
        f.catalog
            .reissue_service_registration(&next, &service, [5; 16], TIMEOUT)
            .await,
        Err(FleetCatalogError::Conflict)
    ));
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn invalid_startup_never_publishes_a_binding() -> Result<()> {
    let f = Fixture::new().await?;
    let (publish, service) = reserve(&f).await?;
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let listener = |name| {
        FleetDiscoveryListener::for_registration(
            &f.catalog,
            publish.clone(),
            service.clone(),
            options(&socket, name)?,
        )
    };
    let (end, stop) = watch::channel(false);
    let wrong = TcpListener::bind("127.0.0.1:0").await?;
    ensure!(listener("localhost")?
        .run_bound(wrong, stop.clone())
        .await
        .is_err());
    ensure!(listener("localhost")?.run(stop.clone()).await.is_err());
    let invalid = listener("invalid.test")?;
    let stopped = listener("localhost")?;
    ensure!(invalid.run_bound(socket, stop.clone()).await.is_err());
    end.send_replace(true);
    stopped.run(stop).await?;
    ensure!(f.catalog.read(TIMEOUT).await?.revision() == publish.expected_revision);
    ensure!(f
        .catalog
        .resolve_service(service.reservation.spec.node, TIMEOUT)
        .await?
        .is_none());
    f.close().await;
    Ok(())
}

// Cancel while the first conditional write is blocked, optionally allowing
// the backend to commit and then blocking its confirmation read.
async fn abandon(
    f: &Fixture,
    root: &tempfile::TempDir,
    publish: &FleetRequestIdentity,
    service: &FleetServiceRegistration,
    commit: bool,
) -> Result<RaftFocaOptions> {
    let node = service.reservation.spec.node;
    let journal = FleetServiceJournal::open(&f.catalog, node, root.path().into()).await?;
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let tls = options(&socket, "localhost")?;
    let owner = Arc::new(FleetDiscoveryListener::for_durable_registration(
        journal,
        publish.clone(),
        service.clone(),
        tls.clone(),
    )?);
    let (_hold, stop) = watch::channel(false);
    block_next_commit(f);
    let listener = owner.clone();
    let task = f
        .domain
        .spawn(async move { listener.run_bound(socket, stop).await })?;
    wait(f, || Ok(f.store.fleet_cas_waiting.load(Ordering::Acquire))).await?;
    ensure!(
        FleetServiceJournal::open(&f.catalog, node, root.path().into())
            .await
            .is_err()
    );
    if commit {
        f.store.fleet_read_hang.store(true, Ordering::Release);
        f.store.hold_next_fleet_read.store(true, Ordering::Release);
        release(f);
        wait(f, || {
            Ok(f.store.active_fleet_reads.load(Ordering::Acquire) == 1)
        })
        .await?;
    }
    task.abort();
    ensure!(task.await.unwrap_err().message.contains("cancel"));
    ensure!(owner.page(None, 1)?.is_none());
    release(f);
    f.store.fleet_read_hang.store(false, Ordering::Release);
    f.store.fleet_read_resume.notify_waiters();
    let cut = f.catalog.read(TIMEOUT).await?;
    ensure!(cut.revision() == publish.expected_revision + u64::from(commit));
    Ok(tls)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_retires_unconfirmed_boot_and_resumes_interrupted_cleanup() -> Result<()> {
    let f = Fixture::new().await?;
    let root = tempfile::tempdir()?;
    let (publish, service) = reserve(&f).await?;
    let node = service.reservation.spec.node;
    drop(abandon(&f, &root, &publish, &service, true).await?);
    let live = f.catalog.resolve_service(node, TIMEOUT).await?.unwrap();
    ensure!(live.boot.bytes() == publish.id);
    let cold = Fixture::catalog(&f.domain, f.bucket.clone())?;
    let directory = root.path().to_owned();
    block_next_commit(&f);
    let interrupted = f
        .domain
        .spawn(async move { FleetServiceJournal::open(&cold, node, directory).await })?;
    wait(&f, || Ok(f.store.fleet_cas_waiting.load(Ordering::Acquire))).await?;
    interrupted.abort();
    ensure!(interrupted.await.is_err());
    release(&f);
    f.store
        .fail_fleet_confirmation
        .store(true, Ordering::Release);
    let cold = Fixture::catalog(&f.domain, f.bucket.clone())?;
    let journal = FleetServiceJournal::open(&cold, node, root.path().into()).await?;
    ensure!(!f.store.fail_fleet_confirmation.load(Ordering::Acquire));
    let cut = cold.read(TIMEOUT).await?;
    ensure!(cut.revision() == live.revision + 1 && cut.discovery_service_count() == 0);
    ensure!(cold.resolve_service(node, TIMEOUT).await?.is_none());
    ensure!(cold.node_reservation(&cut, node, TIMEOUT).await? == Some(service.reservation));
    ensure!(matches!(
        cold.authorize_host(&cut, node, TIMEOUT).await,
        Err(FleetCatalogError::Conflict)
    ));
    drop(journal);
    drop(FleetServiceJournal::open(&cold, node, root.path().into()).await?);
    ensure!(cold.read(TIMEOUT).await?.revision() == cut.revision());
    f.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_fences_a_late_replacement_without_removing_the_predecessor() -> Result<()> {
    let f = Fixture::new().await?;
    let root = tempfile::tempdir()?;
    let (first, mut service) = reserve(&f).await?;
    let node = service.reservation.spec.node;
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let cut = f.catalog.read(TIMEOUT).await?;
    let before = f
        .catalog
        .publish_discovery_service(
            &cut,
            &first,
            &service,
            &options(&socket, "localhost")?,
            TIMEOUT,
        )
        .await?
        .snapshot;
    let publish = request(3, before.revision());
    service.replaces = Some(ProposalId::new(first.id)?);
    service.process = ProcessGeneration::new([8; 16])?;
    let tls = abandon(&f, &root, &publish, &service, false).await?;
    let mut forged = mutation(
        4,
        before.revision(),
        &format!("discovery-service/fence/{}", hex::encode(publish.id)),
        &[],
    );
    forged.changes[0].value = None;
    ensure!(matches!(
        f.catalog.commit(&before, &forged, TIMEOUT).await,
        Err(FleetCatalogError::Invalid(_))
    ));
    // Reproduce the original in-flight CAS using the identical request. It
    // must lose even if the recovery fence itself loses its reply.
    block_next_commit(&f);
    let writer = f.catalog.clone();
    let late = f.domain.spawn(async move {
        writer
            .publish_discovery_service(&before, &publish, &service, &tls, TIMEOUT)
            .await
    })?;
    wait(&f, || Ok(f.store.fleet_cas_waiting.load(Ordering::Acquire))).await?;
    f.store
        .fail_fleet_confirmation
        .store(true, Ordering::Release);
    let cold = Fixture::catalog(&f.domain, f.bucket.clone())?;
    drop(FleetServiceJournal::open(&cold, node, root.path().into()).await?);
    ensure!(!f.store.fail_fleet_confirmation.load(Ordering::Acquire));
    release(&f);
    ensure!(matches!(late.await?, Err(FleetCatalogError::Conflict)));
    let current = cold.resolve_service(node, TIMEOUT).await?.unwrap();
    ensure!(current.boot.bytes() == first.id && current.revision == first.expected_revision + 2);
    ensure!(cold.read(TIMEOUT).await?.discovery_service_count() == 1);
    f.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_rechecks_the_receipt_when_publication_beats_the_fence() -> Result<()> {
    let f = Fixture::new().await?;
    let root = tempfile::tempdir()?;
    let (publish, service) = reserve(&f).await?;
    let node = service.reservation.spec.node;
    let tls = abandon(&f, &root, &publish, &service, false).await?;
    let cold = Fixture::catalog(&f.domain, f.bucket.clone())?;
    let directory = root.path().to_owned();
    block_next_commit(&f);
    let restart = f
        .domain
        .spawn(async move { FleetServiceJournal::open(&cold, node, directory).await })?;
    wait(&f, || Ok(f.store.fleet_cas_waiting.load(Ordering::Acquire))).await?;
    let before = f.catalog.read(TIMEOUT).await?;
    let late = f
        .catalog
        .publish_discovery_service(&before, &publish, &service, &tls, TIMEOUT)
        .await?;
    release(&f);
    drop(restart.await??);
    ensure!(f.catalog.resolve_service(node, TIMEOUT).await?.is_none());
    ensure!(f.catalog.read(TIMEOUT).await?.revision() == late.applied_revision + 1);
    f.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_preserves_a_newer_boot_and_rejects_damaged_state() -> Result<()> {
    let f = Fixture::new().await?;
    let root = tempfile::tempdir()?;
    let (publish, mut service) = reserve(&f).await?;
    let node = service.reservation.spec.node;
    drop(abandon(&f, &root, &publish, &service, true).await?);
    let cold = Fixture::catalog(&f.domain, f.bucket.clone())?;
    ensure!(
        FleetServiceJournal::open(&cold, NodeId::new([9; 16])?, root.path().into())
            .await
            .is_err()
    );
    let other = FleetCatalog::new(
        &f.domain,
        f.bucket.clone(),
        ClusterId::new([1; 16])?,
        IncarnationId::new([7; 16])?,
        "coordination/",
    )?;
    ensure!(FleetServiceJournal::open(&other, node, root.path().into())
        .await
        .is_err());
    let cut = f.catalog.read(TIMEOUT).await?;
    let next = request(3, cut.revision());
    service.replaces = Some(ProposalId::new(publish.id)?);
    service.process = ProcessGeneration::new([8; 16])?;
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let replacement = f
        .catalog
        .publish_discovery_service(
            &cut,
            &next,
            &service,
            &options(&socket, "localhost")?,
            TIMEOUT,
        )
        .await?;
    drop(FleetServiceJournal::open(&cold, node, root.path().into()).await?);
    let state = root.path().join("state");
    let fs = f.domain.run(async { asyncrt::fs() }).await?;
    f.domain
        .blocking(move || fs.write(&state, b"truncated"))?
        .await??;
    ensure!(FleetServiceJournal::open(&cold, node, root.path().into())
        .await
        .is_err());
    let current = cold.resolve_service(node, TIMEOUT).await?.unwrap();
    ensure!(current.boot.bytes() == next.id && current.revision == replacement.applied_revision);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn journal_write_failure_prevents_publication() -> Result<()> {
    let f = Fixture::new().await?;
    let root = tempfile::tempdir()?;
    let (publish, service) = reserve(&f).await?;
    let node = service.reservation.spec.node;
    let journal = FleetServiceJournal::open(&f.catalog, node, root.path().into()).await?;
    let next = root.path().join("next");
    let fs = f.domain.run(async { asyncrt::fs() }).await?;
    f.domain
        .blocking(move || fs.create_dir_all(&next))?
        .await??;
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let owner = FleetDiscoveryListener::for_durable_registration(
        journal,
        publish.clone(),
        service,
        options(&socket, "localhost")?,
    )?;
    let (_hold, stop) = watch::channel(false);
    let err = owner.run_bound(socket, stop).await.unwrap_err();
    ensure!(err.downcast_ref::<std::io::Error>().is_some());
    drop(FleetServiceJournal::open(&f.catalog, node, root.path().into()).await?);
    ensure!(f.catalog.read(TIMEOUT).await?.revision() == publish.expected_revision);
    ensure!(f.catalog.resolve_service(node, TIMEOUT).await?.is_none());
    f.close().await;
    Ok(())
}
