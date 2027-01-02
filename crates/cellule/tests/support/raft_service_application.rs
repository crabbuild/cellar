// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Exact-ID application assignments over a real, separately issued mTLS
//! channel. Only the caller's catalog read is delayed in the race tests.
use super::*;
use anyhow::Context;
use cellule::raft::hosting::{
    FleetHeartbeatChange, FleetHeartbeatCredentials, FleetHeartbeatHandoff, FleetHeartbeatRoute,
    FleetServiceApplication, FleetServiceAvailability as Availability, FleetServiceConnection,
    FleetServiceCredentials, FleetServiceDialError as DialError, FleetServiceEndpoint,
    FleetServiceEnrollment, FleetServiceMaterial, FleetServiceReadMode as ReadMode,
    FleetServiceResolver, RaftDiscoveryMode,
};
use std::{
    num::{NonZeroU16, NonZeroU64},
    sync::atomic::AtomicUsize,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[path = "raft_service_relay.rs"]
mod relay;

pub(super) fn credentials(ca: &CertifiedIssuer<'_, KeyPair>) -> Result<FleetServiceCredentials> {
    let key = KeyPair::generate()?;
    let leaf = CertificateParams::new(vec!["localhost".into()])?.signed_by(&key, ca)?;
    FleetServiceCredentials::new(
        vec![ca.der().clone()],
        vec![leaf.der().clone()],
        PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
    )
}

struct Live {
    _root: tempfile::TempDir,
    listener: Arc<FleetDiscoveryListener>,
    reg: FleetServiceRegistration,
    client: FleetServiceCredentials,
    resolver: FleetServiceResolver,
    ready: watch::Sender<bool>,
    stop: watch::Sender<bool>,
    task: asyncrt::TaskHandle<Result<()>>,
    calls: Arc<AtomicUsize>,
}

async fn serve(f: &Fixture, drain: Duration) -> Result<Live> {
    serve_capability(f, drain, [4; 32]).await
}

async fn serve_capability(f: &Fixture, drain: Duration, capability: [u8; 32]) -> Result<Live> {
    serve_checks(f, drain, capability, false).await
}

async fn serve_checks(
    f: &Fixture,
    drain: Duration,
    capability: [u8; 32],
    shared: bool,
) -> Result<Live> {
    let (request, reg) = reserve_with_capability(f, capability).await?;
    serve_registration(f, &f.catalog, request, reg, drain, shared).await
}

async fn serve_registration(
    f: &Fixture,
    publisher: &FleetCatalog,
    request: FleetRequestIdentity,
    mut reg: FleetServiceRegistration,
    drain: Duration,
    shared: bool,
) -> Result<Live> {
    let id = reg.reservation.spec.node;
    let root = tempfile::tempdir()?;
    let journal = FleetServiceJournal::open(publisher, id, root.path().into()).await?;
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = TcpListener::bind("127.0.0.1:0").await?;
    reg.address = endpoint.local_addr()?;
    let mut ca = CertificateParams::new(Vec::<String>::new())?;
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = CertifiedIssuer::self_signed(ca, KeyPair::generate()?)?;
    let client = credentials(&ca)?;
    let (ready, rx) = watch::channel(false);
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let application = FleetServiceApplication::new(
        endpoint,
        credentials(&ca)?,
        NonZeroU16::MIN,
        rx,
        NonZeroU16::MIN,
        drain,
        move |mut stream| {
            seen.fetch_add(1, Ordering::AcqRel);
            async move {
                if stream.write_u8(17).await.is_ok() && stream.flush().await.is_ok() {
                    if let Ok(n) = stream.read_u8().await {
                        let _ = stream.write_u8(n).await;
                        let _ = stream.shutdown().await;
                    }
                }
            }
        },
    )?;
    let application = if shared {
        application.with_shared_reads()
    } else {
        application
    };
    let listener = Arc::new(
        FleetDiscoveryListener::for_durable_registration(
            journal,
            request,
            reg.clone(),
            options(&socket, "localhost")?,
        )?
        .with_application(application)?,
    );
    let owner = listener.clone();
    let (stop, stopped) = watch::channel(false);
    let mut task = f
        .domain
        .spawn(async move { owner.run_bound(socket, stopped).await })?;
    // Preserve an explicit startup refusal instead of waiting for the page
    // deadline after the owner has already shut down.
    f.domain
        .run(async {
            asyncrt::select! {
                joined = &mut task => {
                    joined??;
                    anyhow::bail!("service stopped during startup")
                },
                ready = wait(f, || Ok(listener.page(None, 1)?.is_some_and(|p| p.fresh))) => ready,
            }
        })
        .await??;
    let resolver = FleetServiceResolver::new(
        &f.catalog,
        id,
        NonZeroU16::MIN,
        reg.reservation.spec.capability_digest,
        client.clone(),
        NonZeroU16::MIN,
    )?;
    let resolver = if shared {
        resolver.with_shared_reads()
    } else {
        resolver
    };
    Ok(Live {
        _root: root,
        listener,
        reg,
        client,
        resolver,
        ready,
        stop,
        task,
        calls,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn untrusted_heartbeat_timestamp_stops_listener_and_withdraws_boot() -> Result<()> {
    let mut f = Fixture::new().await?;
    f.domain.shutdown().await;
    f.domain =
        ExecutionDomain::with_wall_clock(tokio::runtime::Handle::current(), Arc::new(|| 30_000));
    f.catalog = Fixture::catalog(&f.domain, f.bucket.clone())?;
    let Err(error) = serve(&f, TIMEOUT).await else {
        anyhow::bail!("listener accepted an unrelated store clock")
    };
    ensure!(
        matches!(
            error.downcast_ref::<FleetCatalogError>(),
            Some(FleetCatalogError::Refused("expired service heartbeat"))
        ),
        "{error:#}"
    );
    let cut = f.catalog.read(TIMEOUT).await?;
    let node = NodeId::new([1; 16])?;
    ensure!(cut.discovery_service_count() == 0);
    ensure!(f
        .catalog
        .node_reservation(&cut, node, TIMEOUT)
        .await?
        .is_some());
    f.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn admission_checks_readiness_identity_and_drains_before_withdrawal() -> Result<()> {
    let f = Fixture::new().await?;
    let live = serve(&f, TIMEOUT).await?;
    let node = live.reg.reservation.spec.node;
    let first = f.catalog.resolve_service(node, TIMEOUT).await?.unwrap();
    ensure!(first
        .application_certificate
        .is_some_and(|pin| pin != first.discovery_certificate));
    ensure!(matches!(
        live.resolver.connect(TIMEOUT).await,
        Err(DialError::NotReady)
    ));
    live.ready.send_replace(true);
    let resolver = |protocol, capability| {
        FleetServiceResolver::new(
            &f.catalog,
            node,
            protocol,
            capability,
            live.client.clone(),
            NonZeroU16::MIN,
        )
    };
    let wrong = resolver(NonZeroU16::MIN, [7; 32])?;
    ensure!(matches!(
        wrong.connect(TIMEOUT).await,
        Err(DialError::Unauthorized)
    ));
    let wrong = resolver(NonZeroU16::new(7).unwrap(), first.capability_digest)?;
    ensure!(matches!(
        wrong.connect(TIMEOUT).await,
        Err(DialError::IncompatibleProtocol)
    ));
    ensure!(live.calls.load(Ordering::Acquire) == 0);
    let mut session = live.resolver.connect(TIMEOUT).await?;
    ensure!(session.endpoint == first);
    ensure!(session.stream.read_u8().await? == 17);
    ensure!(matches!(
        live.resolver.connect(TIMEOUT).await,
        Err(DialError::Overloaded)
    ));
    ensure!(live.calls.load(Ordering::Acquire) == 1);
    live.stop.send_replace(true);
    // Wait for the accept socket to close while the admitted work remains.
    f.domain
        .run(asyncrt::timeout(TIMEOUT, async {
            while tokio::net::TcpStream::connect(first.address).await.is_ok() {
                asyncrt::sleep(Duration::from_millis(10)).await;
            }
        }))
        .await??;
    ensure!(f.catalog.resolve_service(node, TIMEOUT).await? == Some(first));
    session.stream.write_u8(44).await?;
    session.stream.flush().await?;
    ensure!(session.stream.read_u8().await? == 44);
    live.task.await??;
    ensure!(matches!(
        live.resolver.connect(TIMEOUT).await,
        Err(DialError::NotFound)
    ));
    ensure!(f.catalog.read(TIMEOUT).await?.discovery_service_count() == 0);
    f.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drain_timeout_cancels_work_and_retires_only_the_service() -> Result<()> {
    let f = Fixture::new().await?;
    let live = serve(&f, Duration::from_millis(50)).await?;
    live.ready.send_replace(true);
    let mut session = live.resolver.connect(TIMEOUT).await?;
    ensure!(session.stream.read_u8().await? == 17);
    live.stop.send_replace(true);
    let err = f
        .domain
        .run(asyncrt::timeout(TIMEOUT, live.task))
        .await???
        .unwrap_err();
    ensure!(err.to_string().contains("application drain timed out"));
    ensure!(session.stream.read_u8().await.is_err());
    let cut = f.catalog.read(TIMEOUT).await?;
    ensure!(cut.discovery_service_count() == 0);
    ensure!(
        f.catalog
            .node_reservation(&cut, session.endpoint.node, TIMEOUT)
            .await?
            == Some(live.reg.reservation)
    );
    f.close().await;
    Ok(())
}

pub(super) async fn enter(f: &Fixture, gate: &fault::RegistryGate) -> Result<()> {
    f.domain
        .run(asyncrt::timeout(TIMEOUT, gate.entered.notified()))
        .await??;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_heartbeat_reply_recovers_without_a_catalog_revision() -> Result<()> {
    lost_reply(Fixture::new().await?).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires explicit owned RustFS endpoint, bucket and isolated prefix"]
async fn rustfs_lost_heartbeat_reply_recovers_without_a_catalog_revision() -> Result<()> {
    let store = fault::Store::around(rustfs::outage_store("service-heartbeat-lost-reply", false)?);
    lost_reply(Fixture::with_store(store).await?).await
}

async fn lost_reply(f: Fixture) -> Result<()> {
    let live = serve(&f, TIMEOUT).await?;
    let node = live.reg.reservation.spec.node;
    let initial = f.catalog.service_status(node, TIMEOUT).await?.unwrap();
    ensure!(matches!(
        initial.availability,
        Availability::Live { sequence: 1, .. }
    ));
    // First fail before applying sequence two. On the retry, lose both the
    // successful PUT response and the first confirmation read.
    let before = f.catalog.object_traffic().individual;
    ensure!(f.store.availability.lock().unwrap().writes == 1);
    f.store.fail_before.store(true, Ordering::Release);
    f.store.fail_after.store(true, Ordering::Release);
    f.store.fail_confirmation.store(true, Ordering::Release);
    wait(&f, || {
        Ok(!f.store.fail_before.load(Ordering::Acquire)
            && !f.store.fail_after.load(Ordering::Acquire)
            && !f.store.fail_confirmation.load(Ordering::Acquire)
            && !f.store.fail_read.load(Ordering::Acquire))
    })
    .await?;
    let renewed = f.catalog.service_status(node, TIMEOUT).await?.unwrap();
    ensure!(renewed.endpoint == initial.endpoint);
    ensure!(matches!(
        renewed.availability,
        Availability::Live { sequence: 2, .. }
    ));
    // A third sequence proves the publisher obtained the second receipt.
    f.domain
        .run(asyncrt::timeout(Duration::from_secs(10), async {
            loop {
                let next = f.catalog.service_status(node, TIMEOUT).await?.unwrap();
                ensure!(next.endpoint == initial.endpoint);
                if matches!(next.availability, Availability::Live { sequence: 3, .. }) {
                    // Three committed sequences plus the rejected attempt.
                    // A redundant CAS after the lost read would make five.
                    ensure!(f.store.availability.lock().unwrap().writes == 4);
                    break Ok::<_, anyhow::Error>(());
                }
                asyncrt::sleep(Duration::from_millis(50)).await;
            }
        }))
        .await???;
    let after = f.catalog.object_traffic().individual;
    // Count the failed attempt before sequence two and both committed renewals.
    ensure!(after.conditional_puts == before.conditional_puts + 3);
    ensure!(after.conflicts == before.conflicts);
    live.ready.send_replace(true);
    let mut session = live.resolver.connect(TIMEOUT).await?;
    ensure!(session.stream.read_u8().await? == 17);
    drop(session);
    live.stop.send_replace(true);
    live.task.await??;
    ensure!(f.catalog.service_status(node, TIMEOUT).await?.is_none());
    f.close().await;
    Ok(())
}

async fn crash_during_heartbeat(f: &Fixture, live: &mut Live) -> Result<u64> {
    let node = live.reg.reservation.spec.node;
    let status = f.catalog.service_status(node, TIMEOUT).await?.unwrap();
    let Availability::Live {
        sequence: 1,
        expires_at_ms,
    } = status.availability
    else {
        anyhow::bail!("unconfirmed first heartbeat")
    };
    let before = f.catalog.object_traffic().batches;
    f.store.capture_heartbeat.store(true, Ordering::Release);
    wait(f, || {
        Ok(f.store.pending_heartbeat.lock().unwrap().is_some())
    })
    .await?;
    if status.endpoint.heartbeat_batch().is_some() {
        // No additional read to prepare the first renewal. The previous
        // exact readback supplies If-Match, never a success for this turn.
        let after = f.catalog.object_traffic().batches;
        ensure!(after.conditional_puts == before.conditional_puts + 1);
        ensure!((after.gets, after.heads) == (before.gets, before.heads));
    }
    live.task.abort();
    ensure!((&mut live.task)
        .await
        .unwrap_err()
        .message
        .contains("cancel"));
    ensure!(
        f.catalog
            .service_status(node, TIMEOUT)
            .await?
            .unwrap()
            .availability
            == status.availability
    );
    Ok(expires_at_ms)
}

async fn deliver(f: &Fixture) -> object_store::Result<object_store::PutResult> {
    let (path, payload, options) = f.store.pending_heartbeat.lock().unwrap().take().unwrap();
    f.store.put_opts(&path, payload, options).await
}

pub(super) async fn batch_writer(f: &Fixture) -> Result<FleetCatalog> {
    Ok(f.domain
        .run(async {
            f.catalog
                .with_service_heartbeat_batches(NonZeroU64::MIN, NonZeroU64::MIN)
        })
        .await??)
}

fn writer_credentials(ca: &CertifiedIssuer<'_, KeyPair>) -> Result<FleetHeartbeatCredentials> {
    let key = KeyPair::generate()?;
    let leaf = CertificateParams::new(vec!["localhost".into()])?.signed_by(&key, ca)?;
    FleetHeartbeatCredentials::new(
        vec![ca.der().clone()],
        vec![leaf.der().clone()],
        PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
    )
}

fn shard_suffix(node: NodeId) -> String {
    format!(
        "/availability-batches/{}/1/{}",
        hex::encode([2; 16]),
        FleetCatalog::heartbeat_shard_for(node)
    )
}

async fn confirm_handoff(
    f: &Fixture,
    node: NodeId,
    previous: Option<ProposalId>,
    resolver: &FleetServiceResolver,
) -> Result<FleetServiceEndpoint> {
    let start = asyncrt::mono_ms();
    let endpoint = loop {
        if let Some(live) = f.catalog.service_status(node, TIMEOUT).await?.filter(|s| {
            Some(s.endpoint.boot) != previous && matches!(s.availability, Availability::Live { .. })
        }) {
            break live.endpoint;
        }
        ensure!(asyncrt::mono_ms() - start < 12_000, "handoff deadline");
        asyncrt::sleep(Duration::from_millis(30)).await;
    };
    let mut connection = resolver.connect(TIMEOUT).await?;
    ensure!(connection.endpoint.boot == endpoint.boot);
    let mut served = [0; 16];
    connection.stream.read_exact(&mut served).await?;
    ensure!(served == endpoint.boot.bytes());
    Ok(endpoint)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires explicit owned versioned RustFS endpoint, bucket and isolated prefix"]
async fn rustfs_heartbeat_renews_through_two_unavailable_writers() -> Result<()> {
    let store = fault::Store::around(rustfs::outage_store("service-heartbeat-chain", false)?);
    let f = Fixture::with_store(store).await?;
    let (request, registration) = reserve(&f).await?;
    let node = registration.reservation.spec.node;
    let shard = FleetCatalog::heartbeat_shard_for(node);
    let mut roots = CertificateParams::new(Vec::<String>::new())?;
    roots.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = CertifiedIssuer::self_signed(roots, KeyPair::generate()?)?;
    let client = writer_credentials(&ca)?;
    let primary = TcpListener::bind("127.0.0.1:0").await?;
    let first = writer_credentials(&ca)?;
    // Reserve an address without listening, even while other tests run.
    let unavailable = tokio::net::TcpSocket::new_v4()?;
    unavailable.bind(([127, 0, 0, 1], 0).into())?;
    let last = TcpListener::bind("127.0.0.1:0").await?;
    let third = writer_credentials(&ca)?;
    let route = |addr, tls: &FleetHeartbeatCredentials, epoch| {
        FleetHeartbeatRoute::new(addr, "localhost".into(), tls.fingerprint(), client.clone())?
            .at_epoch(epoch)
    };
    let epoch = NonZeroU64::new(3).unwrap();
    let chain = route(primary.local_addr()?, &first, NonZeroU64::MIN)?
        .with_standby(route(
            unavailable.local_addr()?,
            &writer_credentials(&ca)?,
            NonZeroU64::new(2).unwrap(),
        )?)?
        .with_standby(route(last.local_addr()?, &third, epoch)?)?;
    let writer = batch_writer(&f).await?;
    let (publisher, successor) = f
        .domain
        .run(async {
            Ok::<_, anyhow::Error>((
                f.catalog
                    .with_remote_heartbeat_batches(NonZeroU64::MIN, chain)?,
                f.catalog
                    .with_service_heartbeat_batches(NonZeroU64::MIN, epoch)?,
            ))
        })
        .await??;
    let (stop, stopped) = watch::channel(false);
    let server = f.domain.spawn(async move {
        writer
            .serve_heartbeat_batches(primary, first, stopped)
            .await
    })?;
    let (finish, finished) = watch::channel(false);
    let gate = Arc::new(fault::RegistryGate::default());
    gate.armed.store(true, Ordering::Release);
    let blocked = gate.clone();
    let store = f.store.clone();
    let fallback = f.domain.spawn(async move {
        fault::gate_store_read(
            &store,
            shard_suffix(node),
            blocked,
            successor.serve_heartbeat_batches(last, third, finished),
        )
        .await
    })?;
    let live = serve_registration(&f, &publisher, request, registration, TIMEOUT, true).await?;
    let boot = f
        .catalog
        .resolve_service(node, TIMEOUT)
        .await?
        .context("first boot")?
        .boot;
    verify_assignment(&live, boot, 1).await?;
    stop.send_replace(true);
    server.await??;
    // The third writer has received the signed renewal but cannot have
    // written it. Failed RPCs alone must not advance the shared route.
    // A shard's first scheduled renewal alone can take up to 7.5 seconds.
    f.domain
        .run(asyncrt::timeout(
            Duration::from_secs(12),
            gate.entered.notified(),
        ))
        .await??;
    ensure!(publisher.heartbeat_routing(shard)?.writer_epoch == Some(NonZeroU64::MIN));
    gate.resume.notify_one();
    wait(&f, || {
        Ok(publisher.heartbeat_routing(shard)?.writer_epoch == Some(epoch))
    })
    .await?;
    let status = f
        .catalog
        .service_status(node, TIMEOUT)
        .await?
        .context("renewed boot")?;
    ensure!(status.endpoint.boot == boot);
    ensure!(matches!(status.availability, Availability::Live { sequence, .. } if sequence > 1));
    ensure!(
        f.catalog
            .heartbeat_shard(node, TIMEOUT)
            .await?
            .context("renewed shard")?
            .writer_epoch
            == epoch
    );
    verify_assignment(&live, boot, 2).await?;
    live.stop.send_replace(true);
    live.task.await??;
    finish.send_replace(true);
    fallback.await??;
    ensure!(f.catalog.service_status(node, TIMEOUT).await?.is_none());
    f.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires explicit owned versioned RustFS endpoint, bucket and isolated prefix"]
async fn rustfs_foreground_heartbeat_handoff_checks_remote_epoch_and_offline_rollback() -> Result<()>
{
    let store = fault::Store::around(rustfs::outage_store("service-heartbeat-handoff", false)?);
    let f = Fixture::with_store(store).await?;
    let (_, service) = reserve(&f).await?;
    let node = service.reservation.spec.node;
    let mut roots = CertificateParams::new(Vec::<String>::new())?;
    roots.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = CertifiedIssuer::self_signed(roots, KeyPair::generate()?)?;
    let writer = batch_writer(&f).await?;
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let tls = writer_credentials(&ca)?;
    let route = FleetHeartbeatRoute::new(
        socket.local_addr()?,
        "localhost".into(),
        tls.fingerprint(),
        writer_credentials(&ca)?,
    )?;
    let remote = |route| {
        f.catalog
            .with_remote_heartbeat_batches(NonZeroU64::MIN, route)
    };
    let (unbound, wrong, publisher) = f
        .domain
        .run(async {
            Ok::<_, anyhow::Error>((
                remote(route.clone())?,
                remote(route.clone().at_epoch(NonZeroU64::new(2).unwrap())?)?,
                remote(route.at_epoch(NonZeroU64::MIN)?)?,
            ))
        })
        .await??;
    let resolver = FleetServiceResolver::new(
        &f.catalog,
        node,
        NonZeroU16::MIN,
        service.reservation.spec.capability_digest,
        credentials(&ca)?,
        NonZeroU16::MIN,
    )?
    .with_shared_reads();
    let enrollment = FleetServiceEnrollment {
        spec: service.reservation.spec.clone(),
        reservation: request(1, 1),
        replaces: None,
        campaign: None,
    };
    let directory = tempfile::tempdir()?;
    let path = directory.path().to_owned();
    let catalog = f.catalog.clone();
    let (end, shutdown) = watch::channel(false);
    let gate = Arc::new(fault::RegistryGate::default());
    let blocked = gate.clone();
    let store = f.store.clone();
    let server = f.domain.spawn(async move {
        fault::gate_store_read(
            &store,
            shard_suffix(node),
            blocked,
            writer.serve_heartbeat_batches(socket, tls, shutdown),
        )
        .await
    })?;
    let (stop, stopped) = watch::channel(false);
    let (changes, commands) = watch::channel(None);
    let (report, current) = watch::channel(None);
    // Each issued application's readiness handle closes when the candidate
    // is discarded. This lets us observe a failed preflight without a sleep.
    let (issued, mut candidates) = tokio::sync::mpsc::channel(4);
    let owner = f.domain.spawn(async move {
        enrollment
            .run_supervised(
                &catalog,
                path,
                |identity| {
                    let leaf = credentials(&ca);
                    let issued = issued.clone();
                    async move {
                        let socket = TcpListener::bind("127.0.0.1:0").await?;
                        let endpoint = TcpListener::bind("127.0.0.1:0").await?;
                        let address = endpoint.local_addr()?;
                        let (ready, rx) = watch::channel(true);
                        issued.try_send(ready)?;
                        let application = FleetServiceApplication::new(
                            endpoint,
                            leaf?,
                            NonZeroU16::MIN,
                            rx,
                            NonZeroU16::MIN,
                            TIMEOUT,
                            move |mut stream| async move {
                                if stream.write_all(&identity.boot.bytes()).await.is_ok() {
                                    let _ = stream.shutdown().await;
                                }
                            },
                        )?;
                        Ok(FleetServiceMaterial {
                            discovery: options(&socket, "localhost")?,
                            socket,
                            address,
                            application: Some(application),
                        })
                    }
                },
                commands,
                report,
                stopped,
            )
            .await
    })?;
    let checks = f
        .domain
        .run(async {
            let first = confirm_handoff(&f, node, None, &resolver).await?;
            let retired = current.borrow().clone().context("initial boot")?;
            ensure!(
                retired.boot == first.boot
                    && retired.process == first.process
                    && retired.node == node
            );
            retired
                .set_discovery_mode(RaftDiscoveryMode::TargetedOnly)
                .await?;
            let original = candidates.try_recv()?;
            let mut next = service;
            next.replaces = Some(first.boot);
            next.process = ProcessGeneration::new([15; 16])?;
            let change = request(20, first.revision);
            ensure!(matches!(
                unbound
                    .preview_heartbeat_change(&change, &next, TIMEOUT)
                    .await,
                Err(FleetCatalogError::Invalid(_))
            ));
            ensure!(matches!(
                wrong
                    .preview_heartbeat_change(&change, &next, TIMEOUT)
                    .await,
                Err(FleetCatalogError::Conflict)
            ));
            changes.send_replace(Some(FleetHeartbeatHandoff {
                current: first.clone(),
                publishers: wrong,
            }));
            let bad = asyncrt::timeout(TIMEOUT, candidates.recv())
                .await
                .map_err(|_| anyhow::anyhow!("missing candidate"))?
                .context("owner closed")?;
            asyncrt::timeout(TIMEOUT, bad.closed())
                .await
                .map_err(|_| anyhow::anyhow!("stale candidate retained"))?;
            ensure!(!original.is_closed() && f.catalog.object_traffic().batches.puts == 0);
            ensure!(confirm_handoff(&f, node, None, &resolver).await? == first);
            // Supersede a valid command while the remote writer is sizing
            // its proposal. Nothing has entered the journal at this point.
            gate.armed.store(true, Ordering::Release);
            changes.send_replace(Some(FleetHeartbeatHandoff {
                current: first.clone(),
                publishers: publisher.clone(),
            }));
            asyncrt::timeout(TIMEOUT, gate.entered.notified())
                .await
                .map_err(|_| anyhow::anyhow!("writer did not inspect the shard"))?;
            let cancelled = candidates.try_recv()?;
            changes.send_replace(None);
            gate.resume.notify_one();
            asyncrt::timeout(TIMEOUT, cancelled.closed())
                .await
                .map_err(|_| anyhow::anyhow!("cancelled candidate retained"))?;
            ensure!(f.catalog.object_traffic().batches.puts == 0);
            ensure!(confirm_handoff(&f, node, None, &resolver).await? == first);
            changes.send_replace(Some(FleetHeartbeatHandoff {
                current: first.clone(),
                publishers: publisher,
            }));
            let active = confirm_handoff(&f, node, Some(first.boot), &resolver).await?;
            let current_batch = current.borrow().clone().context("batched boot")?;
            ensure!(current_batch.boot == active.boot);
            ensure!(retired
                .set_discovery_mode(RaftDiscoveryMode::Active)
                .await
                .is_err());
            let page = current_batch.page(None, 1)?.context("batch listener")?;
            ensure!(
                page.fresh
                    && page.phase == "suspended"
                    && page.mode == RaftDiscoveryMode::TargetedOnly
            );
            ensure!(
                active.heartbeat_batch()
                    == Some((NonZeroU64::MIN, FleetCatalog::heartbeat_shard_for(node)))
            );
            ensure!(
                active.process != first.process
                    && active.discovery_certificate != first.discovery_certificate
            );
            let batched = candidates.try_recv()?;
            ensure!(original.is_closed() && !batched.is_closed());
            end.send_replace(true);
            asyncrt::timeout(TIMEOUT, end.closed())
                .await
                .map_err(|_| anyhow::anyhow!("writer did not stop"))?;
            let puts = f.catalog.object_traffic().batches.puts;
            ensure!(puts > 0);
            changes.send_replace(Some(FleetHeartbeatHandoff {
                current: active.clone(),
                publishers: f.catalog.clone(),
            }));
            let direct = confirm_handoff(&f, node, Some(active.boot), &resolver).await?;
            ensure!(direct.heartbeat_batch().is_none() && direct.boot != first.boot);
            ensure!(direct.process != active.process && batched.is_closed());
            ensure!(f.catalog.object_traffic().batches.puts == puts);
            let rollback = current.borrow().clone().context("rolled back boot")?;
            ensure!(rollback.boot == direct.boot);
            ensure!(current_batch
                .set_discovery_mode(RaftDiscoveryMode::Active)
                .await
                .is_err());
            ensure!(rollback.page(None, 1)?.context("direct listener")?.phase == "suspended");
            rollback
                .set_discovery_mode(RaftDiscoveryMode::Active)
                .await?;
            let resumed = rollback.page(None, 1)?.context("resumed listener")?;
            ensure!(resumed.mode == RaftDiscoveryMode::Active && resumed.generation == 2);
            ensure!(confirm_handoff(&f, node, None, &resolver).await?.boot == direct.boot);
            Ok::<_, anyhow::Error>(())
        })
        .await;
    stop.send_replace(true);
    end.send_replace(true);
    let served = owner.await?;
    server.await??;
    served?;
    checks??;
    ensure!(current.borrow().is_none());
    let cut = f.catalog.read(TIMEOUT).await?;
    ensure!(cut.discovery_service_count() == 0 && cut.node_reservation_count() == 1);
    f.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shadow_batch_rechecks_authority_and_never_admits_a_reused_process() -> Result<()> {
    let f = Fixture::new().await?;
    let live = serve(&f, TIMEOUT).await?;
    let node = live.reg.reservation.spec.node;
    let current = f.catalog.resolve_service(node, TIMEOUT).await?.unwrap();
    let writer = batch_writer(&f).await?;
    let next = request(3, current.revision);
    let mut service = live.reg.clone();
    service.replaces = Some(current.boot);
    ensure!(matches!(
        writer
            .preview_heartbeat_change(&next, &service, TIMEOUT)
            .await,
        Err(FleetCatalogError::Conflict)
    ));
    // Bypassing the preview cannot bypass the publication fence.
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let candidate = FleetDiscoveryListener::for_registration(
        &writer,
        next.clone(),
        service.clone(),
        options(&socket, "localhost")?,
    )?;
    let (_keep, stop) = watch::channel(false);
    let error = f
        .domain
        .run(candidate.run_bound(socket, stop))
        .await?
        .unwrap_err();
    ensure!(matches!(
        error.downcast_ref::<FleetCatalogError>(),
        Some(FleetCatalogError::Conflict)
    ));
    ensure!(f.catalog.resolve_service(node, TIMEOUT).await? == Some(current.clone()));

    service.process = ProcessGeneration::new([6; 16])?;
    ensure!(matches!(
        writer
            .preview_heartbeat_change(&request(1, current.revision), &service, TIMEOUT)
            .await,
        Err(FleetCatalogError::Conflict)
    ));
    let gate = Arc::new(fault::RegistryGate::default());
    gate.armed.store(true, Ordering::Release);
    let blocked = gate.clone();
    let store = f.store.clone();
    let suffix = shard_suffix(node);
    let preview = f.domain.spawn(async move {
        fault::gate_store_read(
            &store,
            suffix,
            blocked,
            writer.preview_heartbeat_change(&next, &service, TIMEOUT),
        )
        .await
    })?;
    enter(&f, &gate).await?;
    live.stop.send_replace(true);
    live.task.await??;
    gate.resume.notify_one();
    ensure!(matches!(preview.await?, Err(FleetCatalogError::Conflict)));
    ensure!(f.catalog.object_traffic().batches.puts == 0);
    ensure!(f.catalog.service_status(node, TIMEOUT).await?.is_none());
    f.close().await;
    Ok(())
}

async fn verify_assignment(live: &Live, boot: ProposalId, expected_calls: usize) -> Result<()> {
    live.ready.send_replace(true);
    let mut connection = live.resolver.connect(TIMEOUT).await?;
    ensure!(connection.endpoint.boot == boot && connection.endpoint.process == live.reg.process);
    ensure!(connection.stream.read_u8().await? == 17);
    connection.stream.write_u8(89).await?;
    connection.stream.flush().await?;
    ensure!(connection.stream.read_u8().await? == 89);
    ensure!(live.calls.load(Ordering::Acquire) == expected_calls);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires explicit owned versioned RustFS endpoint, bucket and isolated prefix"]
async fn rustfs_heartbeat_cutover_and_rollback_fence_delayed_writers() -> Result<()> {
    let store = fault::Store::around(rustfs::outage_store("service-heartbeat-cutover", false)?);
    let f = Fixture::with_store(store).await?;
    let mut first = serve(&f, TIMEOUT).await?;
    let node = first.reg.reservation.spec.node;
    let old = f.catalog.resolve_service(node, TIMEOUT).await?.unwrap();
    verify_assignment(&first, old.boot, 1).await?;
    let writer = batch_writer(&f).await?;
    let mut service = first.reg.clone();
    service.replaces = Some(old.boot);
    service.process = ProcessGeneration::new([6; 16])?;
    let change = request(3, old.revision);
    let before = f.catalog.object_traffic();
    let preview = writer
        .preview_heartbeat_change(&change, &service, TIMEOUT)
        .await?;
    let FleetHeartbeatChange::Batched {
        policy,
        shard,
        writer_epoch,
        rows,
        initial_reserved_bytes,
        renewal_reserved_bytes,
        renewal_delay_ms,
    } = preview
    else {
        anyhow::bail!("missing batch preview")
    };
    ensure!(rows == 1 && writer_epoch == NonZeroU64::MIN && policy == NonZeroU64::MIN);
    ensure!(shard == FleetCatalog::heartbeat_shard_for(node));
    ensure!(initial_reserved_bytes < renewal_reserved_bytes && renewal_reserved_bytes <= 65536);
    ensure!((2500..7500).contains(&renewal_delay_ms));
    let after = f.catalog.object_traffic();
    ensure!(after.batches.puts == 0 && after.batches.gets > before.batches.gets);
    ensure!(
        after.individual.puts == before.individual.puts
            && after.authority.puts == before.authority.puts
    );

    // A separately provisioned successor has its own exclusive journal.
    // Deliver the predecessor's conditional write only after cutover.
    crash_during_heartbeat(&f, &mut first).await?;
    let mut second = serve_registration(&f, &writer, change, service, TIMEOUT, true).await?;
    let active = f.catalog.resolve_service(node, TIMEOUT).await?.unwrap();
    ensure!(
        active.boot == ProposalId::new([3; 16])?
            && active.heartbeat_batch() == Some((policy, shard))
    );
    second
        .listener
        .set_discovery_mode(RaftDiscoveryMode::TargetedOnly)
        .await?;
    deliver(&f).await?;
    drop(FleetServiceJournal::open(&f.catalog, node, first._root.path().into()).await?);
    verify_assignment(&second, active.boot, 1).await?;
    ensure!(first.resolver.connect(TIMEOUT).await.is_err());
    let observed = f.catalog.heartbeat_shard(node, TIMEOUT).await?.unwrap();
    ensure!(observed.rows == rows && observed.writer_epoch == writer_epoch);
    ensure!(observed.encoded_bytes <= initial_reserved_bytes);

    crash_during_heartbeat(&f, &mut second).await?;
    let individual = writer.with_individual_heartbeats()?;
    let mut rollback = second.reg.clone();
    rollback.replaces = Some(active.boot);
    rollback.process = ProcessGeneration::new([7; 16])?;
    let restore = request(4, active.revision);
    let before = f.catalog.object_traffic().batches;
    ensure!(
        individual
            .preview_heartbeat_change(&restore, &rollback, TIMEOUT)
            .await?
            == FleetHeartbeatChange::Individual {
                previous_policy: policy,
                shard
            }
    );
    let third = serve_registration(&f, &individual, restore, rollback, TIMEOUT, false).await?;
    let after = f.catalog.object_traffic().batches;
    ensure!((before.gets, before.heads, before.puts) == (after.gets, after.heads, after.puts));
    third
        .listener
        .set_discovery_mode(RaftDiscoveryMode::TargetedOnly)
        .await?;
    deliver(&f).await?;
    drop(FleetServiceJournal::open(&writer, node, second._root.path().into()).await?);
    let current = writer.service_status(node, TIMEOUT).await?.unwrap();
    ensure!(
        current.endpoint.boot == ProposalId::new([4; 16])?
            && current.endpoint.heartbeat_batch().is_none()
    );
    ensure!(matches!(
        current.availability,
        Availability::Live { sequence: 1, .. }
    ));
    verify_assignment(&third, current.endpoint.boot, 1).await?;
    ensure!(second.resolver.connect(TIMEOUT).await.is_err());

    // A stale writer cannot use a dry run to reclaim another writer's epoch.
    let mut replacement = third.reg.clone();
    replacement.replaces = Some(current.endpoint.boot);
    replacement.process = ProcessGeneration::new([8; 16])?;
    let next = request(5, current.endpoint.revision);
    ensure!(matches!(
        batch_writer(&f)
            .await?
            .preview_heartbeat_change(&next, &replacement, TIMEOUT)
            .await,
        Err(FleetCatalogError::Conflict)
    ));
    ensure!(matches!(
        writer
            .preview_heartbeat_change(&next, &replacement, TIMEOUT)
            .await?,
        FleetHeartbeatChange::Batched { rows: 1, .. }
    ));
    third.stop.send_replace(true);
    third.task.await??;
    ensure!(writer.service_status(node, TIMEOUT).await?.is_none());
    f.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn crashed_service_expires_and_a_late_commit_cannot_revive_it() -> Result<()> {
    late_commit(Fixture::new().await?).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires explicit owned RustFS endpoint, bucket and isolated prefix"]
async fn rustfs_crashed_service_expires_and_a_late_commit_cannot_revive_it() -> Result<()> {
    let store = fault::Store::around(rustfs::outage_store(
        "service-heartbeat-late-commit",
        false,
    )?);
    late_commit(Fixture::with_store(store).await?).await
}

async fn late_commit(f: Fixture) -> Result<()> {
    let mut live = serve(&f, TIMEOUT).await?;
    let node = live.reg.reservation.spec.node;
    let expiry = crash_during_heartbeat(&f, &mut live).await?;
    let first = f.catalog.resolve_service(node, TIMEOUT).await?.unwrap();
    f.domain
        .run(async {
            let wait = (expiry + 100).saturating_sub(asyncrt::wall_ms() as u64);
            asyncrt::sleep(Duration::from_millis(wait)).await;
        })
        .await?;
    for late in [false, true] {
        if late {
            // The captured CAS actually commits, while its proposed new
            // expiry is still in the future. Last-Modified fences it.
            deliver(&f).await?;
        }
        let status = f.catalog.service_status(node, TIMEOUT).await?.unwrap();
        ensure!(status.endpoint == first && status.availability == Availability::Expired);
        ensure!(matches!(
            live.resolver.connect(TIMEOUT).await,
            Err(DialError::Expired)
        ));
    }
    let journal = FleetServiceJournal::open(&f.catalog, node, live._root.path().to_owned()).await?;
    ensure!(f.catalog.service_status(node, TIMEOUT).await?.is_none());
    let cut = f.catalog.read(TIMEOUT).await?;
    ensure!(f.catalog.node_reservation(&cut, node, TIMEOUT).await? == Some(live.reg.reservation));
    drop(journal);
    f.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replacement_rejects_the_interrupted_process_heartbeat() -> Result<()> {
    late_predecessor(Fixture::new().await?).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires explicit owned RustFS endpoint, bucket and isolated prefix"]
async fn rustfs_replacement_rejects_the_interrupted_process_heartbeat() -> Result<()> {
    let store = fault::Store::around(rustfs::outage_store(
        "service-heartbeat-replacement",
        false,
    )?);
    late_predecessor(Fixture::with_store(store).await?).await
}

async fn late_predecessor(f: Fixture) -> Result<()> {
    let mut live = serve(&f, TIMEOUT).await?;
    let node = live.reg.reservation.spec.node;
    crash_during_heartbeat(&f, &mut live).await?;
    let old = f.catalog.resolve_service(node, TIMEOUT).await?.unwrap();
    live.reg.replaces = Some(old.boot);
    live.reg.process = ProcessGeneration::new([11; 16])?;
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let next = Arc::new(FleetDiscoveryListener::for_registration(
        &f.catalog,
        request(3, old.revision),
        live.reg.clone(),
        options(&socket, "localhost")?,
    )?);
    let owner = next.clone();
    let (end, stop) = watch::channel(false);
    let task = f
        .domain
        .spawn(async move { owner.run_bound(socket, stop).await })?;
    wait(&f, || {
        Ok(next.page(None, 1)?.is_some_and(|page| page.fresh))
    })
    .await?;
    ensure!(matches!(
        deliver(&f).await,
        Err(object_store::Error::Precondition { .. })
    ));
    drop(FleetServiceJournal::open(&f.catalog, node, live._root.path().to_owned()).await?);
    let replacement = f.catalog.service_status(node, TIMEOUT).await?.unwrap();
    ensure!(
        replacement.endpoint.process == live.reg.process && replacement.endpoint.boot != old.boot
    );
    ensure!(matches!(
        replacement.availability,
        Availability::Live { sequence: 1, .. }
    ));
    end.send_replace(true);
    task.await??;
    ensure!(f.catalog.service_status(node, TIMEOUT).await?.is_none());
    f.close().await;
    Ok(())
}

async fn paused_dial(
    f: &Fixture,
    live: &Live,
) -> Result<(
    Arc<fault::RegistryGate>,
    asyncrt::TaskHandle<Result<FleetServiceConnection, DialError>>,
)> {
    pause_at_read(f, live, 2).await
}

async fn pause_at_read(
    f: &Fixture,
    live: &Live,
    turn: usize,
) -> Result<(
    Arc<fault::RegistryGate>,
    asyncrt::TaskHandle<Result<FleetServiceConnection, DialError>>,
)> {
    let gate = Arc::new(fault::RegistryGate::default());
    gate.armed.store(true, Ordering::Release);
    let waiter = gate.clone();
    let resolver = live.resolver.clone();
    let task = f.domain.spawn(async move {
        fault::gate_read(Fixture::key("head"), waiter, resolver.connect(TIMEOUT)).await
    })?;
    enter(f, &gate).await?;
    ensure!(matches!(
        live.resolver.connect(TIMEOUT).await,
        Err(DialError::Overloaded)
    ));
    // Each phase uses one read normally and two during shadow comparison.
    // A paused final read follows TLS but still precedes START.
    for _ in 1..turn {
        gate.armed.store(true, Ordering::Release);
        gate.resume.notify_one();
        enter(f, &gate).await?;
    }
    Ok((gate, task))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shadow_verifies_each_phase_and_rollback_rejects_inflight_reads() -> Result<()> {
    let f = Fixture::new().await?;
    let live = serve_checks(&f, TIMEOUT, [4; 32], true).await?;
    live.ready.send_replace(true);
    let before = f.catalog.read(TIMEOUT).await?;
    let shadow = f.catalog.set_service_read_mode(0, ReadMode::Shadow)?;
    let mut session = live.resolver.connect(TIMEOUT).await?;
    ensure!(session.stream.read_u8().await? == 17);
    session.stream.write_u8(44).await?;
    session.stream.flush().await?;
    ensure!(session.stream.read_u8().await? == 44);
    drop(session);
    let checked = f.catalog.service_read_status();
    ensure!(checked.generation == shadow.generation && checked.matches == 3);
    ensure!(checked.disagreements == 0 && checked.failures == 0);
    let active = f
        .catalog
        .set_service_read_mode(shadow.generation, ReadMode::Configured)?;
    let (gate, pending) = paused_dial(&f, &live).await?;
    let direct = f
        .catalog
        .set_service_read_mode(active.generation, ReadMode::Direct)?;
    // Returning to the same setting cannot revive the old proof.
    let again = f
        .catalog
        .set_service_read_mode(direct.generation, ReadMode::Configured)?;
    gate.resume.notify_one();
    ensure!(matches!(pending.await?, Err(DialError::Superseded)));
    ensure!(live.calls.load(Ordering::Acquire) == 1);
    let direct = f
        .catalog
        .set_service_read_mode(again.generation, ReadMode::Direct)?;
    let mut session = live.resolver.connect(TIMEOUT).await?;
    ensure!(session.stream.read_u8().await? == 17);
    drop(session);
    ensure!(f.catalog.service_read_status() == direct);
    ensure!(f.catalog.read(TIMEOUT).await?.revision() == before.revision());
    live.stop.send_replace(true);
    live.task.await??;
    f.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_shadow_read_falls_back_only_in_its_own_catalog() -> Result<()> {
    let f = Fixture::new().await?;
    let other = Fixture::new().await?;
    let live = serve_checks(&f, TIMEOUT, [4; 32], true).await?;
    live.ready.send_replace(true);
    let shadow = f.catalog.set_service_read_mode(0, ReadMode::Shadow)?;
    let unaffected = other.catalog.set_service_read_mode(0, ReadMode::Shadow)?;
    ensure!(
        fault::missing_read(Fixture::key("head"), live.resolver.connect(TIMEOUT))
            .await
            .is_err()
    );
    let fallback = f.catalog.service_read_status();
    ensure!(fallback.generation > shadow.generation && fallback.mode == ReadMode::Direct);
    ensure!(fallback.failures == 1 && fallback.disagreements == 0);
    ensure!(other.catalog.service_read_status() == unaffected);
    ensure!(live.calls.load(Ordering::Acquire) == 0);
    let mut session = live.resolver.connect(TIMEOUT).await?;
    ensure!(session.stream.read_u8().await? == 17);
    drop(session);
    ensure!(live.calls.load(Ordering::Acquire) == 1 && f.catalog.service_read_status() == fallback);
    live.stop.send_replace(true);
    live.task.await??;
    f.close().await;
    other.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_verification_spares_capacity_and_rechecks_readiness() -> Result<()> {
    let f = Fixture::new().await?;
    let live = serve(&f, TIMEOUT).await?;
    live.ready.send_replace(true);
    let (gate, slow) = paused_dial(&f, &live).await?;
    let spec = &live.reg.reservation.spec;
    let fast = FleetServiceResolver::new(
        &f.catalog,
        spec.node,
        NonZeroU16::MIN,
        spec.capability_digest,
        live.client.clone(),
        NonZeroU16::MIN,
    )?;
    let mut session = fast.connect(TIMEOUT).await?;
    ensure!(session.stream.read_u8().await? == 17);
    session.stream.write_u8(19).await?;
    session.stream.flush().await?;
    ensure!(session.stream.read_u8().await? == 19);
    ensure!(session.stream.read_u8().await.is_err());
    live.ready.send_replace(false);
    gate.resume.notify_one();
    ensure!(matches!(slow.await?, Err(DialError::NotReady)));
    ensure!(live.calls.load(Ordering::Acquire) == 1);
    live.stop.send_replace(true);
    live.task.await??;
    f.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replacement_during_final_read_fences_an_authenticated_dial() -> Result<()> {
    replace_during_final_read(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shadow_replacement_disables_sharing_without_dispatch() -> Result<()> {
    replace_during_final_read(true).await
}

async fn replace_during_final_read(shadow: bool) -> Result<()> {
    let f = Fixture::new().await?;
    let mut live = serve_checks(&f, TIMEOUT, [4; 32], shadow).await?;
    let node = live.reg.reservation.spec.node;
    live.ready.send_replace(true);
    let observed = if shadow {
        f.catalog.set_service_read_mode(0, ReadMode::Shadow)?
    } else {
        f.catalog.service_read_status()
    };
    let (gate, task) = pause_at_read(&f, &live, if shadow { 4 } else { 2 }).await?;
    let before = f.catalog.read(TIMEOUT).await?;
    let first = f.catalog.resolve_service(node, TIMEOUT).await?.unwrap();
    live.reg.replaces = Some(first.boot);
    live.reg.process = ProcessGeneration::new([9; 16])?;
    let next = request(3, before.revision());
    let gossip = TcpListener::bind("127.0.0.1:0").await?;
    f.catalog
        .publish_discovery_service(
            &before,
            &next,
            &live.reg,
            &options(&gossip, "localhost")?,
            TIMEOUT,
        )
        .await?;
    gate.resume.notify_one();
    ensure!(matches!(task.await?, Err(DialError::Superseded)));
    ensure!(live.calls.load(Ordering::Acquire) == 0);
    if shadow {
        let fallback = f.catalog.service_read_status();
        ensure!(fallback.mode == ReadMode::Direct && fallback.matches == 1);
        ensure!(fallback.disagreements == 1 && fallback.failures == 0);
        ensure!(f
            .catalog
            .set_service_read_mode(observed.generation, ReadMode::Configured)
            .is_err());
        ensure!(fallback == f.catalog.service_read_status());
    }
    let err = live.task.await?.unwrap_err();
    ensure!(err.to_string().contains("superseded or revoked"));
    let successor = f.catalog.resolve_service(node, TIMEOUT).await?.unwrap();
    ensure!(successor.address == first.address && successor.boot.bytes() == next.id);
    ensure!(matches!(
        live.resolver.connect(TIMEOUT).await,
        Err(DialError::IncompatibleProtocol)
    ));
    f.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn revocation_during_shared_confirmation_never_dispatches() -> Result<()> {
    let f = Fixture::new().await?;
    let mut live = serve(&f, TIMEOUT).await?;
    live.resolver = live.resolver.with_shared_reads();
    live.ready.send_replace(true);
    let node = live.reg.reservation.spec.node;
    let current = f.catalog.resolve_service(node, TIMEOUT).await?.unwrap();
    let before = f.catalog.object_traffic().activity;
    let (gate, task) = paused_dial(&f, &live).await?;
    let waiting = f.catalog.object_traffic().activity;
    ensure!(waiting.client_resolve.gets > before.client_resolve.gets);
    ensure!(waiting.client_confirm.gets > before.client_confirm.gets);
    ensure!(waiting.server_admit.gets == before.server_admit.gets);
    let cut = f.catalog.read(TIMEOUT).await?;
    let denied = f
        .catalog
        .revoke_discovery_certificate(
            &cut,
            &request(3, cut.revision()),
            current.application_certificate.unwrap(),
            TIMEOUT,
        )
        .await;
    gate.resume.notify_one();
    denied?;
    ensure!(matches!(
        task.await?,
        Err(DialError::Unauthorized | DialError::Superseded)
    ));
    ensure!(live
        .task
        .await?
        .unwrap_err()
        .to_string()
        .contains("superseded or revoked"));
    ensure!(live.calls.load(Ordering::Acquire) == 0);
    ensure!(f.catalog.object_traffic().activity.server_admit.gets == before.server_admit.gets);
    f.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn denial_and_dial_timeout_do_not_admit_work() -> Result<()> {
    let f = Fixture::new().await?;
    let live = serve(&f, TIMEOUT).await?;
    live.ready.send_replace(true);
    let node = live.reg.reservation.spec.node;
    let gate = Arc::new(fault::RegistryGate::default());
    gate.armed.store(true, Ordering::Release);
    let timeout = fault::gate_read(
        Fixture::key("head"),
        gate.clone(),
        live.resolver.connect(Duration::from_millis(100)),
    )
    .await;
    ensure!(matches!(timeout, Err(DialError::Deadline)) && !gate.armed.load(Ordering::Acquire));
    let current = f.catalog.resolve_service(node, TIMEOUT).await?.unwrap();
    let cut = f.catalog.read(TIMEOUT).await?;
    f.catalog
        .revoke_discovery_certificate(
            &cut,
            &request(3, cut.revision()),
            current.application_certificate.unwrap(),
            TIMEOUT,
        )
        .await?;
    ensure!(matches!(
        live.resolver.connect(TIMEOUT).await,
        Err(DialError::Unauthorized | DialError::NotFound)
    ));
    ensure!(live
        .task
        .await?
        .unwrap_err()
        .to_string()
        .contains("superseded or revoked"));
    ensure!(live.calls.load(Ordering::Acquire) == 0);
    ensure!(f.catalog.resolve_service(node, TIMEOUT).await?.is_none());
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn invalid_application_identity_is_refused_before_publication() -> Result<()> {
    let f = Fixture::new().await?;
    let root = tempfile::tempdir()?;
    let (publish, mut reg) = reserve(&f).await?;
    let node = reg.reservation.spec.node;
    let mut ca = CertificateParams::new(Vec::<String>::new())?;
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = CertifiedIssuer::self_signed(ca, KeyPair::generate()?)?;
    let key = KeyPair::generate()?;
    let gossip = TcpListener::bind("127.0.0.1:0").await?;
    let leaf = CertificateParams::new(vec!["localhost".into()])?.signed_by(&key, &ca)?;
    let tls = RaftFocaOptions::new(
        gossip.local_addr()?,
        gossip.local_addr()?,
        vec![ca.der().clone()],
        vec![leaf.der().clone()],
        PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
    )?;
    let other = CertificateParams::new(vec!["wrong.test".into()])?.signed_by(&key, &ca)?;
    for cert in [leaf, other] {
        let credentials = FleetServiceCredentials::new(
            vec![ca.der().clone()],
            vec![cert.der().clone()],
            PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
        )?;
        let socket = TcpListener::bind("127.0.0.1:0").await?;
        reg.address = socket.local_addr()?;
        let application = FleetServiceApplication::new(
            socket,
            credentials,
            NonZeroU16::MIN,
            watch::channel(false).1,
            NonZeroU16::MIN,
            TIMEOUT,
            |_| async {},
        )?;
        let journal = FleetServiceJournal::open(&f.catalog, node, root.path().into()).await?;
        let owner = FleetDiscoveryListener::for_durable_registration(
            journal,
            publish.clone(),
            reg.clone(),
            tls.clone(),
        )?;
        ensure!(owner.with_application(application).is_err());
    }
    ensure!(f.catalog.read(TIMEOUT).await?.revision() == publish.expected_revision);
    ensure!(f.catalog.resolve_service(node, TIMEOUT).await?.is_none());
    f.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn named_watch_tracks_publication_and_withdrawal_but_does_not_authorize() -> Result<()> {
    use anyhow::Context;
    use cellule::sdk::{FleetNamedService, FleetServiceName};
    let f = Fixture::new().await?;
    let name = |scope| FleetServiceName::new(scope, "inventory", NonZeroU16::MIN, [4; 32]);
    ensure!(name("bad/scope").is_err());
    let inventory = name("blue")?;
    let live = serve_capability(&f, TIMEOUT, inventory.capability_digest()).await?;
    let resolver =
        |service| FleetNamedService::new(&f.catalog, service, live.client.clone(), NonZeroU16::MIN);
    let correct = resolver(inventory);
    let mut watch = correct.watch();
    let view = watch.refresh(TIMEOUT).await?.context("initial snapshot")?;
    let id = live.reg.reservation.spec.node;
    ensure!(view.instances.len() == 1 && view.instances.contains_key(&id));
    ensure!(watch.refresh(TIMEOUT).await?.is_none());
    ensure!(matches!(
        resolver(name("green")?).connect(TIMEOUT).await,
        Err(DialError::NotFound)
    ));
    ensure!(matches!(
        correct.connect(TIMEOUT).await,
        Err(DialError::NotReady)
    ));
    ensure!(live.calls.load(Ordering::Acquire) == 0);
    live.ready.send_replace(true);
    let mut session = correct.connect(TIMEOUT).await?;
    ensure!(session.endpoint.boot == view.instances[&id]);
    ensure!(session.stream.read_u8().await? == 17);
    drop(session);
    live.stop.send_replace(true);
    live.task.await??;
    let after = watch.refresh(TIMEOUT).await?.context("withdrawal update")?;
    ensure!(after.instances.is_empty() && after.revision > view.revision);
    ensure!(matches!(
        correct.connect(TIMEOUT).await,
        Err(DialError::NotFound)
    ));
    ensure!(live.calls.load(Ordering::Acquire) == 1);
    f.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires explicit owned versioned RustFS endpoint, bucket and isolated prefix"]
async fn rustfs_bounded_grants_reject_a_dial_across_independent_revocation() -> Result<()> {
    let store = fault::Store::around(rustfs::outage_store("service-grants", false)?);
    let f = Fixture::with_store(store).await?;
    let (publish, registration) = reserve(&f).await?;
    let node = registration.reservation.spec.node;
    let writer = batch_writer(&f).await?;
    let live = serve_registration(&f, &writer, publish, registration, TIMEOUT, true).await?;
    let admin = Fixture::catalog(&f.domain, f.bucket.clone())?;
    let initial = admin.read(TIMEOUT).await?;
    let cut = admin
        .open_service_read_grants(&initial, &request(3, initial.revision()), TIMEOUT)
        .await?
        .snapshot;
    let endpoint = admin
        .resolve_service(node, TIMEOUT)
        .await?
        .context("missing publication")?;
    let granted = f.catalog.set_service_read_mode(0, ReadMode::Granted)?;
    verify_assignment(&live, endpoint.boot, 1).await?;
    let before = f.catalog.object_traffic().activity;
    verify_assignment(&live, endpoint.boot, 2).await?;
    let after = f.catalog.object_traffic().activity;
    for (old, new) in [
        (before.client_resolve, after.client_resolve),
        (before.client_confirm, after.client_confirm),
        (before.server_admit, after.server_admit),
    ] {
        ensure!(new.gets == old.gets && new.heads == old.heads && new.lists == old.lists);
    }
    // Force a new grant read. A second catalog has no access to the reader's
    // local state and must close the shared gate before denying the leaf.
    let direct = f
        .catalog
        .set_service_read_mode(granted.generation, ReadMode::Direct)?;
    f.catalog
        .set_service_read_mode(direct.generation, ReadMode::Granted)?;
    let (gate, dial) = pause_at_read(&f, &live, 1).await?;
    let denied = admin
        .revoke_discovery_certificate(
            &cut,
            &request(4, cut.revision()),
            endpoint
                .application_certificate
                .context("missing application pin")?,
            TIMEOUT,
        )
        .await;
    gate.resume.notify_one();
    denied?;
    ensure!(dial.await?.is_err());
    ensure!(live.resolver.connect(TIMEOUT).await.is_err());
    ensure!(live.calls.load(Ordering::Acquire) == 2);
    let error = live.task.await?.unwrap_err();
    ensure!(
        error.to_string().contains("superseded or revoked"),
        "unexpected listener exit after revocation: {error:#}"
    );
    ensure!(admin.resolve_service(node, TIMEOUT).await?.is_none());
    f.close().await;
    Ok(())
}
