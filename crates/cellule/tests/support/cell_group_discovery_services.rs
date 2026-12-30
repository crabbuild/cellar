// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Run both prepublished and listener-owned services against the managed
//! test cluster. Only the provisioner serializes changes to the catalog head.
use super::{
    super::{
        service_owner_tests, FleetDiscoveryListener, FleetServiceApplication,
        FleetServiceCredentials, FleetServiceResolver, Monitor, Peer, RaftFocaOptions,
    },
    Fixture, Issuer, TIMEOUT,
};
use crate::{
    asyncrt::{self, mono_ms, sleep, ExecutionDomain, TaskHandle},
    raft::fleet_catalog::{
        FleetCatalog, FleetCatalogError, FleetRequestIdentity, FleetServiceAvailability,
        FleetServiceJournal, FleetServiceRegistration,
    },
};
use anyhow::{ensure, Context, Result};
use cellule_logic::consensus::{NodeId, ProcessGeneration, ProposalId};
use std::{
    future::Future,
    net::SocketAddr,
    num::{NonZeroU16, NonZeroU64},
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    runtime::Handle,
    sync::watch,
};

pub(super) enum Services {
    None,
    // The authenticated challenge target joins live in both profiles.
    Mixed(u128),
    Registered(u128),
    Hybrid(u128),
    Individual(u128),
}

pub(super) struct Prepared {
    catalog: FleetCatalog,
    metered: Option<Arc<super::fixture::fault::Store>>,
    batch: bool,
    domain: Arc<ExecutionDomain>,
    remote: Handle,
    pending: Vec<Registration>,
    published: Vec<(Peer, FleetDiscoveryListener, TcpListener)>,
}

impl Services {
    pub(super) async fn prepare(
        self,
        first: &Fixture,
        remote: Handle,
        ca: &Issuer,
        owners: &[super::Service],
    ) -> Result<Prepared> {
        let mut cohort = Prepared {
            catalog: if matches!(self, Self::Hybrid(_)) {
                first
                    .catalog
                    .with_service_heartbeat_batches(NonZeroU64::MIN, NonZeroU64::MIN)?
            } else {
                first.catalog.clone()
            },
            batch: matches!(self, Self::Hybrid(_)),
            metered: owners.is_empty().then(|| first.store.clone()),
            domain: first.domain.clone(),
            remote,
            pending: Vec::new(),
            published: Vec::new(),
        };
        let count = match self {
            Self::None => return Ok(cohort),
            Self::Mixed(count)
            | Self::Registered(count)
            | Self::Hybrid(count)
            | Self::Individual(count) => count,
        };
        let catalog = &first.catalog;
        let mut cut = catalog.read(TIMEOUT).await?;
        let partition =
            cut.discovery_partition(owners.first().map_or(first.spec.node, |o| o.local));
        let mut target = None;
        for n in 20_001..=20_000 + count {
            let socket = first
                .domain
                .spawn_on(&cohort.remote, async {
                    TcpListener::bind("127.0.0.1:0").await
                })?
                .await??;
            let tls = service_owner_tests::options(ca, socket.local_addr()?)?;
            let id = NodeId::new(n.to_be_bytes())?;
            let challenge = target.is_none() && cut.discovery_partition(id) == partition;
            if challenge {
                target = Some(cohort.pending.len());
            }
            if challenge || !matches!(self, Self::Mixed(_)) {
                let reg = service_owner_tests::reserve(catalog, &mut cut, n).await?;
                // Issue one request before managed startup advances the head.
                // The challenged owner must reconcile this real stale request.
                let staged = challenge.then(|| service_owner_tests::request(&cut, (1 << 64) + n));
                let restart = if challenge {
                    let next = first
                        .domain
                        .spawn_on(&cohort.remote, async {
                            TcpListener::bind("127.0.0.1:0").await
                        })?
                        .await??;
                    Some((service_owner_tests::options(ca, next.local_addr()?)?, next))
                } else {
                    None
                };
                cohort.pending.push(Registration {
                    restart,
                    n,
                    reg,
                    tls,
                    socket,
                    staged,
                });
            } else {
                let (reg, boot) = service_owner_tests::publish(catalog, &mut cut, n, &tls).await?;
                let peer = service_peer(&reg, boot, cut.revision());
                let listener = FleetDiscoveryListener::new(catalog, id, boot, reg.process, tls)?;
                cohort.published.push((peer, listener, socket));
            }
        }
        // rejoin_service targets the first peer in the sender's partition.
        cohort
            .pending
            .swap(0, target.context("no service in challenge partition")?);
        Ok(cohort)
    }
}

fn service_peer(reg: &FleetServiceRegistration, boot: ProposalId, epoch: u64) -> Peer {
    Peer {
        service_only: true,
        node: reg.reservation.spec.node,
        boot,
        process: reg.process,
        epoch,
        generation: NonZeroU64::MIN,
    }
}

async fn wait_for_owners(monitors: &[Monitor]) -> Result<()> {
    let waiting = mono_ms();
    while !monitors.iter().all(|m| m.loopback_trust().is_some()) {
        if mono_ms() - waiting >= 15_000 {
            let mut phases = std::collections::BTreeMap::new();
            let mut oldest = 0;
            for monitor in monitors {
                let phase = match monitor.page(None, 1)? {
                    Some(page) if page.fresh => continue,
                    Some(page) => {
                        oldest = oldest.max(page.trust_age_ms);
                        page.phase
                    }
                    None => "unattached".to_owned(),
                };
                *phases.entry(phase).or_insert(0usize) += 1;
            }
            anyhow::bail!(
                "owner startup deadline, stale phases {phases:?}, oldest trust {oldest} ms"
            );
        }
        sleep(Duration::from_millis(50)).await;
    }
    Ok(())
}

struct Registration {
    n: u128,
    reg: FleetServiceRegistration,
    tls: RaftFocaOptions,
    socket: TcpListener,
    staged: Option<FleetRequestIdentity>,
    restart: Option<(RaftFocaOptions, TcpListener)>,
}

struct Running {
    peer: Peer,
    monitor: Monitor,
    shutdown: watch::Sender<bool>,
    task: TaskHandle<Result<()>>,
}

impl Registration {
    async fn start(
        mut self,
        catalog: &FleetCatalog,
        domain: &ExecutionDomain,
        remote: &Handle,
        root: &std::path::Path,
        application: &mut ApplicationProbe,
    ) -> Result<Running> {
        let directory = root.join(self.n.to_string());
        let node = self.reg.reservation.spec.node;
        let mut journal = FleetServiceJournal::open(catalog, node, directory.clone()).await?;
        let mut socket = Some(self.socket);
        let staged = self.staged.is_some();
        let mut request = match self.staged {
            Some(early) => early,
            None => service_owner_tests::request(&catalog.read(TIMEOUT).await?, (1 << 64) + self.n),
        };
        let start = mono_ms();
        'publish: for attempt in 1u128..=4 {
            let app = if staged {
                Some(application.bind(&mut self.reg).await?)
            } else {
                None
            };
            let mut listener = FleetDiscoveryListener::for_durable_registration(
                journal,
                request.clone(),
                self.reg.clone(),
                self.tls.clone(),
            )?;
            if let Some(app) = app {
                listener = listener.with_application(app)?;
            }
            let monitor = listener.monitor();
            let (shutdown, stop) = watch::channel(false);
            let bound = socket.take();
            let mut task = domain.spawn_on(remote, async move {
                match bound {
                    Some(socket) => listener.run_bound(socket, stop).await,
                    None => listener.run(stop).await,
                }
            })?;
            while monitor.loopback_trust().is_none() {
                if mono_ms() - start >= 15_000 {
                    shutdown.send_replace(true);
                    task.await??;
                    anyhow::bail!("registration startup deadline");
                }
                let result = asyncrt::select! {
                    joined = &mut task => joined?,
                    _ = sleep(Duration::from_millis(5)) => continue,
                };
                let error = result
                    .err()
                    .context("service stopped before registration")?;
                if !matches!(
                    error.downcast_ref::<FleetCatalogError>(),
                    Some(FleetCatalogError::Conflict)
                ) || attempt == 4
                {
                    return Err(error);
                }
                // The provisioner owns operation identity and retry policy.
                // Never rebase an ambiguous or previously committed write.
                sleep(Duration::from_millis(25 * attempt as u64)).await;
                journal = FleetServiceJournal::open(catalog, node, directory.clone()).await?;
                let next_id = (((attempt + 1) << 64) + self.n).to_be_bytes();
                request = catalog
                    .reissue_service_registration(&request, &self.reg, next_id, TIMEOUT)
                    .await?;
                continue 'publish;
            }
            let peer = service_peer(
                &self.reg,
                ProposalId::new(request.id)?,
                request.expected_revision + 1,
            );
            if staged && attempt == 1 {
                shutdown.send_replace(true);
                task.await??;
                anyhow::bail!("provisioner accepted the stale request");
            }
            if let Some((tls, next)) = self.restart.take() {
                eprintln!("verified registration reissue on attempt {attempt}");
                // Cancel a live listener without a stop signal. The new
                // process has its own socket, identity and leaf. Recover
                // before taking a fresh revision for its publication.
                let initial = application.check(peer).await;
                task.abort();
                ensure!((&mut task).await.is_err() && task.was_cancelled());
                initial.context("application before restart")?;
                let old = catalog
                    .resolve_service(node, TIMEOUT)
                    .await?
                    .context("interrupted boot")?;
                ensure!(old.boot == peer.boot && old.process == peer.process);
                journal = FleetServiceJournal::open(catalog, node, directory.clone()).await?;
                ensure!(catalog.resolve_service(node, TIMEOUT).await?.is_none());
                let cut = catalog.read(TIMEOUT).await?;
                ensure!(
                    catalog
                        .node_reservation(&cut, node, TIMEOUT)
                        .await?
                        .as_ref()
                        == Some(&self.reg.reservation)
                );
                self.reg.process = ProcessGeneration::new(((1u128 << 96) + self.n).to_be_bytes())?;
                self.tls = tls;
                socket = Some(next);
                request = service_owner_tests::request(&cut, ((attempt + 1) << 64) + self.n);
                eprintln!("verified recovery of an interrupted service boot before replacement");
                continue 'publish;
            }
            return Ok(Running {
                peer,
                monitor,
                shutdown,
                task,
            });
        }
        anyhow::bail!("registration retry budget exhausted")
    }
}

impl Prepared {
    pub(super) async fn with_services<F, Fut>(
        mut self,
        monitors: Vec<Monitor>,
        exercise: F,
    ) -> Result<()>
    where
        F: FnOnce(Vec<Monitor>, Vec<Peer>) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        if !self.batch {
            return self.exercise_owners(monitors, exercise).await;
        }
        use super::super::{FleetHeartbeatCredentials, FleetHeartbeatRoute};
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new())?;
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca = Issuer::self_signed(params, rcgen::KeyPair::generate()?)?;
        let credentials = || {
            let key = rcgen::KeyPair::generate()?;
            let leaf =
                rcgen::CertificateParams::new(vec!["localhost".into()])?.signed_by(&key, &ca)?;
            FleetHeartbeatCredentials::new(
                vec![ca.der().clone()],
                vec![leaf.der().clone()],
                rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
            )
        };
        let server = credentials()?;
        let socket = self
            .domain
            .spawn_on(&self.remote, async {
                TcpListener::bind("127.0.0.1:0").await
            })?
            .await??;
        let route = FleetHeartbeatRoute::new(
            socket.local_addr()?,
            "localhost".into(),
            server.fingerprint(),
            credentials()?,
        )?;
        let writer = self.catalog.clone();
        self.catalog = writer.with_remote_heartbeat_batches(NonZeroU64::MIN, route)?;
        let (close, stop) = watch::channel(false);
        let task = self.domain.spawn_on(&self.remote, async move {
            writer.serve_heartbeat_batches(socket, server, stop).await
        })?;
        let result = Box::pin(self.exercise_owners(monitors, exercise)).await;
        drop(close);
        task.await??;
        result
    }

    async fn exercise_owners<F, Fut>(self, mut monitors: Vec<Monitor>, exercise: F) -> Result<()>
    where
        F: FnOnce(Vec<Monitor>, Vec<Peer>) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        let Self {
            catalog,
            metered,
            batch,
            domain,
            remote,
            pending,
            published,
        } = self;
        if pending.is_empty() {
            ensure!(published.is_empty());
            wait_for_owners(&monitors).await?;
            return exercise(monitors, Vec::new()).await;
        }
        let reservations: Vec<_> = pending
            .iter()
            .map(|r| (r.reg.reservation.spec.node, r.reg.reservation.id))
            .collect();
        let manual = published.len();
        let total = manual + reservations.len();
        let mut application = ApplicationProbe::new(&catalog, &pending[0].reg)?;
        let journals = tempfile::tempdir()?;
        let mut tasks = Vec::with_capacity(total);
        let start = mono_ms();
        let outcome = async {
            let mut expected = Vec::with_capacity(total);
            let mut pending = pending.into_iter();
            let mut published = published.into_iter();
            for index in 0..total {
                let turn = mono_ms();
                let Running {
                    peer,
                    monitor,
                    shutdown,
                    task,
                } = if let Some(reg) = pending.next() {
                    reg.start(
                        &catalog,
                        &domain,
                        &remote,
                        journals.path(),
                        &mut application,
                    )
                    .await
                    .with_context(|| format!("service registration {index}"))?
                } else {
                    let (peer, listener, socket) =
                        published.next().context("missing prepublished boot")?;
                    let monitor = listener.monitor();
                    let (shutdown, stop) = watch::channel(false);
                    let task = domain.spawn_on(&remote, async move {
                        listener.run_bound(socket, stop).await
                    })?;
                    Running {
                        peer,
                        monitor,
                        shutdown,
                        task,
                    }
                };
                tasks.push((shutdown, task));
                if index < reservations.len() {
                    let live = catalog
                        .service_status(peer.node, TIMEOUT)
                        .await?
                        .context("live registration")?;
                    ensure!(
                        live.endpoint.boot == peer.boot && live.endpoint.process == peer.process
                    );
                    ensure!(matches!(
                        live.availability,
                        FleetServiceAvailability::Live { .. }
                    ));
                }
                monitors.push(monitor);
                expected.push(peer);
                if total > 64 {
                    sleep(Duration::from_millis(
                        25u64.saturating_sub(mono_ms() - turn),
                    ))
                    .await;
                }
            }
            wait_for_owners(&monitors).await?;
            let cut = catalog.read(TIMEOUT).await?;
            ensure!(cut.discovery_service_count() as usize == total);
            ensure!(matches!(
                catalog
                    .authorize_host(&cut, expected[0].node, TIMEOUT)
                    .await,
                Err(FleetCatalogError::Conflict)
            ));
            eprintln!("verified {total} service-only publications outside the managed roster");
            eprintln!(
                "registered {} live services, {manual} prepublished, launch {} ms",
                reservations.len(),
                mono_ms() - start
            );
            let registered = expected[..reservations.len()].to_vec();
            if let Some(store) = metered {
                application
                    .measure(expected[0], &store, batch, registered.len())
                    .await?;
            }
            application
                .during(expected[0], exercise(monitors, expected))
                .await?;
            let mut minimum = u64::MAX;
            for peer in &registered {
                let status = catalog
                    .service_status(peer.node, TIMEOUT)
                    .await?
                    .context("missing service after repair")?;
                ensure!(
                    status.endpoint.boot == peer.boot && status.endpoint.process == peer.process
                );
                let FleetServiceAvailability::Live { sequence, .. } = status.availability else {
                    anyhow::bail!("unavailable listener after repair")
                };
                minimum = minimum.min(sequence);
            }
            ensure!(minimum > 1, "no confirmed renewal during repair");
            eprintln!(
                "verified {} current service heartbeats after repair, minimum sequence {minimum}",
                registered.len()
            );
            Ok::<_, anyhow::Error>(())
        }
        .await;
        // Shut down externally managed listeners together. Serialize actual
        // withdrawals on the shared head and join every task even on error.
        let drain = mono_ms();
        for (shutdown, _) in tasks.iter().skip(reservations.len()) {
            shutdown.send_replace(true);
        }
        let mut results = Vec::with_capacity(tasks.len());
        for (shutdown, task) in tasks {
            drop(shutdown);
            results.push(task.await);
        }
        for result in results {
            result??;
        }
        outcome?;
        let elapsed = mono_ms() - drain;
        let cut = catalog.read(TIMEOUT).await?;
        ensure!(cut.discovery_service_count() as usize == manual);
        for &(node, id) in &reservations {
            ensure!(catalog.resolve_service(node, TIMEOUT).await?.is_none());
            ensure!(catalog
                .node_reservation(&cut, node, TIMEOUT)
                .await?
                .is_some_and(|r| r.id == id));
        }
        eprintln!("verified listener withdrew its renewed boot and retained its reservation");
        eprintln!(
            "verified {} withdrawals in {elapsed} ms, {manual} services retained",
            reservations.len()
        );
        Ok(())
    }
}

// Sample counters and time together. Do not stop writers or omit traffic
// while waiting for the individual profile to finish its pending read-backs.
async fn heartbeat_cut(store: &super::fixture::fault::Store) -> Result<(u64, usize, usize, usize)> {
    let start = mono_ms();
    loop {
        {
            let traffic = store.availability.lock().unwrap();
            let now = mono_ms();
            ensure!(
                now - start < 1_000,
                "heartbeat sample boundary timed out with {} outstanding writes",
                traffic.outstanding
            );
            if traffic.outstanding == 0 {
                return Ok((now, traffic.writes, traffic.reads, traffic.history));
            }
        }
        sleep(Duration::from_millis(1)).await;
    }
}

#[test]
fn heartbeat_sample_requires_the_current_version_of_each_written_key() {
    use super::fixture::fault::AvailabilityTraffic;
    use object_store::path::Path;
    let mut traffic = AvailabilityTraffic::default();
    let a = Path::from("a");
    let b = Path::from("b");
    traffic.begin_write(true);
    traffic.written(&a, Some("one"));
    traffic.begin_write(true);
    traffic.written(&b, Some("two"));
    traffic.fetched(&a, Some("two"));
    traffic.fetched(&b, None);
    assert_eq!(traffic.outstanding, 2);
    traffic.fetched(&a, Some("one"));
    traffic.fetched(&a, Some("one"));
    assert_eq!(traffic.outstanding, 1);
    traffic.fetched(&b, Some("two"));
    assert_eq!(traffic.outstanding, 0);
    traffic.begin_write(true);
    traffic.written(&a, Some("null"));
    traffic.fetched(&a, Some("null"));
    assert_eq!(traffic.outstanding, 1);
}

// Exercise exactly one application in both profiles. The lookup has no
// gossip dependency and keeps the same client and address across restart.
struct ApplicationProbe {
    ca: Issuer,
    ready: watch::Sender<bool>,
    resolver: FleetServiceResolver,
    address: Option<SocketAddr>,
}

fn credentials(ca: &Issuer) -> Result<FleetServiceCredentials> {
    let key = rcgen::KeyPair::generate()?;
    let leaf = rcgen::CertificateParams::new(vec!["localhost".into()])?.signed_by(&key, ca)?;
    FleetServiceCredentials::new(
        vec![ca.der().clone()],
        vec![leaf.der().clone()],
        rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
    )
}

impl ApplicationProbe {
    fn new(catalog: &FleetCatalog, service: &FleetServiceRegistration) -> Result<Self> {
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new())?;
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca = Issuer::self_signed(params, rcgen::KeyPair::generate()?)?;
        let spec = &service.reservation.spec;
        let resolver = FleetServiceResolver::new(
            catalog,
            spec.node,
            NonZeroU16::MIN,
            spec.capability_digest,
            credentials(&ca)?,
            NonZeroU16::new(32).unwrap(),
        )?;
        Ok(Self {
            ca,
            ready: watch::channel(false).0,
            resolver,
            address: None,
        })
    }

    async fn bind(
        &mut self,
        reg: &mut FleetServiceRegistration,
    ) -> Result<FleetServiceApplication> {
        let socket =
            TcpListener::bind(self.address.unwrap_or_else(|| ([127, 0, 0, 1], 0).into())).await?;
        reg.address = socket.local_addr()?;
        self.address = Some(reg.address);
        let process = reg.process.bytes();
        self.ready.send_replace(true);
        let application = FleetServiceApplication::new(
            socket,
            credentials(&self.ca)?,
            NonZeroU16::MIN,
            self.ready.subscribe(),
            NonZeroU16::new(32).unwrap(),
            Duration::from_secs(2),
            move |mut stream| async move {
                if stream.read_u8().await.ok() == Some(9) {
                    let _ = stream.write_all(&process).await;
                    let _ = stream.shutdown().await;
                }
            },
        )?;
        Ok(application.with_shared_reads())
    }

    async fn measure(
        &mut self,
        peer: Peer,
        store: &super::fixture::fault::Store,
        batch: bool,
        owners: usize,
    ) -> Result<()> {
        use std::sync::atomic::Ordering::Acquire;
        ensure!(!store.lose_batch_reply.load(Acquire));
        let mut reads = [0usize; 2];
        for (index, count) in reads.iter_mut().enumerate() {
            if index == 1 {
                self.resolver = self.resolver.clone().with_shared_reads();
            }
            let (result, objects) = super::fixture::fault::count_reads(
                futures_util::future::try_join_all((0..20).map(|_| self.check(peer))),
            )
            .await;
            ensure!(result?.len() == 20);
            *count = objects.values().sum();
        }
        ensure!(
            reads[1] > 0 && reads[1] * 2 <= reads[0],
            "client reads {reads:?}"
        );
        eprintln!("verified 20 concurrent fresh mTLS assignments, direct and shared client reads {reads:?}");
        // Observe two full slots after every initial publication. Compare
        // like-for-like with the individual profile in the same backend.
        let (start, puts, gets, history) = heartbeat_cut(store).await?;
        sleep(Duration::from_secs(10)).await;
        let (end, writes, reads, originals) = heartbeat_cut(store).await?;
        let elapsed = end - start;
        let (writes, reads, originals) = (writes - puts, reads - gets, originals - history);
        ensure!(writes > 0 && reads >= writes);
        if batch && owners == 996 {
            ensure!(
                writes as u64 * 50_000 <= owners as u64 * elapsed,
                "heartbeat write budget"
            );
        }
        eprintln!("verified heartbeat sample owners={owners} batch={batch} elapsed_ms={elapsed} puts={writes} gets={reads} historical_gets={originals}");
        Ok(())
    }

    async fn check(&self, peer: Peer) -> Result<()> {
        asyncrt::timeout(Duration::from_secs(6), async {
            let mut session = self.resolver.connect(Duration::from_secs(5)).await?;
            ensure!(session.endpoint.boot == peer.boot && session.endpoint.process == peer.process);
            ensure!(Some(session.endpoint.address) == self.address);
            session.stream.write_u8(9).await?;
            session.stream.flush().await?;
            let mut process = [0; 16];
            session.stream.read_exact(&mut process).await?;
            ensure!(process == peer.process.bytes());
            Ok(())
        })
        .await?
    }

    async fn during(&self, peer: Peer, exercise: impl Future<Output = Result<()>>) -> Result<()> {
        self.check(peer).await?;
        let mut exercise = Box::pin(exercise);
        let mut count = 0u32;
        let verify = async {
            loop {
                sleep(Duration::from_secs(1)).await;
                if let Err(error) = self.check(peer).await {
                    break error;
                }
                count += 1;
            }
        };
        asyncrt::select! {
            result = &mut exercise => result?,
            failure = verify => {
                exercise.await?;
                return Err(failure);
            },
        }
        self.check(peer).await?;
        ensure!(count > 0);
        eprintln!("verified {count} application calls during discovery renewal and RF3 repair");
        Ok(())
    }
}
