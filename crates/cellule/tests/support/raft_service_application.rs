// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Exact-ID application assignments over a real, separately issued mTLS
//! channel. Only the caller's catalog read is delayed in the race tests.
use super::*;
use cellule::raft::hosting::{
    FleetServiceApplication, FleetServiceConnection, FleetServiceCredentials,
    FleetServiceDialError as DialError, FleetServiceResolver,
};
use std::{num::NonZeroU16, sync::atomic::AtomicUsize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn credentials(ca: &CertifiedIssuer<'_, KeyPair>) -> Result<FleetServiceCredentials> {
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
    reg: FleetServiceRegistration,
    client: FleetServiceCredentials,
    resolver: FleetServiceResolver,
    ready: watch::Sender<bool>,
    stop: watch::Sender<bool>,
    task: asyncrt::TaskHandle<Result<()>>,
    calls: Arc<AtomicUsize>,
}

async fn serve(f: &Fixture, drain: Duration) -> Result<Live> {
    let (request, mut reg) = reserve(f).await?;
    let id = reg.reservation.spec.node;
    let root = tempfile::tempdir()?;
    let journal = FleetServiceJournal::open(&f.catalog, id, root.path().into()).await?;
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
    let task = f
        .domain
        .spawn(async move { owner.run_bound(socket, stopped).await })?;
    wait(f, || Ok(listener.page(None, 1)?.is_some_and(|p| p.fresh))).await?;
    let resolver = FleetServiceResolver::new(
        &f.catalog,
        id,
        NonZeroU16::MIN,
        reg.reservation.spec.capability_digest,
        client.clone(),
        NonZeroU16::MIN,
    )?;
    Ok(Live {
        _root: root,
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

async fn enter(f: &Fixture, gate: &fault::RegistryGate) -> Result<()> {
    f.domain
        .run(asyncrt::timeout(TIMEOUT, gate.entered.notified()))
        .await??;
    Ok(())
}

async fn paused_dial(
    f: &Fixture,
    live: &Live,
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
    gate.armed.store(true, Ordering::Release);
    gate.resume.notify_one();
    // The second read follows a successful TLS exchange. The server waits
    // for START and must not dispatch the interrupted assignment.
    enter(f, &gate).await?;
    Ok((gate, task))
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
    let f = Fixture::new().await?;
    let mut live = serve(&f, TIMEOUT).await?;
    let node = live.reg.reservation.spec.node;
    live.ready.send_replace(true);
    let (gate, task) = paused_dial(&f, &live).await?;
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
