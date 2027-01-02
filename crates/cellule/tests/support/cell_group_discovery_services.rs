// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Run both prepublished and listener-owned services against the managed
//! test cluster. Only the provisioner serializes changes to the catalog head.
use super::{
    super::{
        service_owner_tests, FleetDiscoveryListener, FleetServiceApplication,
        FleetServiceCredentials, FleetServiceName, FleetServiceResolver, Monitor, Peer,
        RaftFocaOptions,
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

#[path = "cell_group_discovery_churn.rs"]
pub(super) mod churn;

#[path = "cell_group_discovery_rustfs.rs"]
pub(super) mod benchmark;

#[path = "cell_group_discovery_overload.rs"]
mod overload;

#[path = "cell_group_discovery_named.rs"]
mod named;

#[path = "cell_group_discovery_readers.rs"]
mod readers;

pub(super) enum Workload {
    Named(Arc<std::sync::atomic::AtomicUsize>),
    Full(AssignmentLoad, benchmark::Meter),
    Load(AssignmentLoad),
    Churn(churn::Churn),
}

pub(super) enum Services {
    Full(benchmark::Meter),
    None,
    // The authenticated challenge target joins live in both profiles.
    Mixed(u128),
    Registered(u128),
    Hybrid(u128),
    Individual(u128),
    Churn,
    Load { batch: bool, shared: bool },
}

pub(super) struct Prepared {
    catalog: FleetCatalog,
    name: Option<FleetServiceName>,
    metered: Option<Arc<super::fixture::fault::Store>>,
    batch: bool,
    load: Option<bool>,
    churn: Option<churn::Churn>,
    full: Option<benchmark::Meter>,
    reader_count: usize,
    load_hosts: Vec<Monitor>,
    domain: Arc<ExecutionDomain>,
    remote: Handle,
    pending: Vec<Registration>,
    published: Vec<(Peer, FleetDiscoveryListener, TcpListener)>,
}

impl Services {
    pub(super) fn versioned(&self) -> Option<(u128, bool)> {
        match self {
            Self::Hybrid(n) => Some((*n, true)),
            Self::Individual(n) => Some((*n, false)),
            Self::Churn => Some((996, true)),
            Self::Load { batch, .. } => Some((996, *batch)),
            _ => None,
        }
    }

    pub(super) fn profile(&self) -> &'static str {
        match self {
            Self::Churn => "churn",
            Self::Load { shared: true, .. } => "shared",
            Self::Load { shared: false, .. } => "direct",
            _ => "default",
        }
    }

    pub(super) async fn prepare(
        self,
        first: &Fixture,
        remote: Handle,
        ca: &Arc<Issuer>,
        owners: &[super::Service],
        observe_only: bool,
    ) -> Result<Prepared> {
        // Match managed owners from the first packet, including replacement
        // boots. Changing policy during automatic renewal is correctly refused.
        let options = |address| -> Result<RaftFocaOptions> {
            let tls = service_owner_tests::options(ca, address)?;
            Ok(if observe_only {
                tls.observe_only()
            } else {
                tls
            })
        };
        let batch = matches!(
            self,
            Self::Hybrid(_) | Self::Churn | Self::Full(_) | Self::Load { batch: true, .. }
        );
        let reader_count = if matches!(self, Self::Full(_)) {
            readers::configured_count()?
        } else {
            0
        };
        let mut cohort = Prepared {
            reader_count,
            name: (matches!(self, Self::Registered(_)) || reader_count > 0)
                .then(|| FleetServiceName::new("commerce", "inventory", NonZeroU16::MIN, [3; 32]))
                .transpose()?,
            catalog: if batch {
                first
                    .catalog
                    .with_service_heartbeat_batches(NonZeroU64::MIN, NonZeroU64::MIN)?
            } else {
                first.catalog.clone()
            },
            batch,
            churn: matches!(self, Self::Churn).then(|| churn::Churn::new(ca.clone(), observe_only)),
            full: match &self {
                Self::Full(meter) => Some(meter.clone()),
                _ => None,
            },
            load: match self {
                Self::Load { shared, .. } => Some(shared),
                Self::Full(_) => Some(true),
                _ => None,
            },
            load_hosts: Vec::new(),
            metered: owners.is_empty().then(|| first.store.clone()),
            domain: first.domain.clone(),
            remote,
            pending: Vec::new(),
            published: Vec::new(),
        };
        let count = match self {
            Self::None => return Ok(cohort),
            Self::Load { .. } | Self::Churn | Self::Full(_) => 996,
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
            // Gossip closes the advertised socket during suspension. Use the
            // fixture's non-ephemeral ports for service boots too, so outgoing
            // application connections cannot take a published rejoin address.
            let socket = first
                .domain
                .spawn_on(&cohort.remote, first.discovery_listener())?
                .await??;
            let tls = options(socket.local_addr()?)?;
            let id = NodeId::new(n.to_be_bytes())?;
            let challenge = target.is_none() && cut.discovery_partition(id) == partition;
            if challenge {
                target = Some(cohort.pending.len());
            }
            if challenge || !matches!(self, Self::Mixed(_)) {
                let reg = if let Some(name) = cohort.name {
                    service_owner_tests::reserve_capability(
                        catalog,
                        &mut cut,
                        n,
                        name.capability_digest(),
                    )
                    .await?
                } else {
                    service_owner_tests::reserve(catalog, &mut cut, n).await?
                };
                // Issue one request before managed startup advances the head.
                // The challenged owner must reconcile this real stale request.
                let staged = challenge.then(|| service_owner_tests::request(&cut, (1 << 64) + n));
                let restart = if challenge {
                    let next = first
                        .domain
                        .spawn_on(&cohort.remote, first.discovery_listener())?
                        .await??;
                    Some((options(next.local_addr()?)?, next))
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
        if let Some(churn) = &mut cohort.churn {
            churn.select(&cut, &cohort.pending)?;
        }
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
            let app = if staged || application.load.is_some() {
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
    pub(super) fn observe_load_hosts(mut self, hosts: impl Iterator<Item = Monitor>) -> Self {
        if self.load.is_some() {
            self.load_hosts.extend(hosts);
        }
        self
    }

    pub(super) async fn with_services<F, Fut>(
        mut self,
        monitors: Vec<Monitor>,
        exercise: F,
    ) -> Result<()>
    where
        F: FnOnce(Vec<Monitor>, Vec<Peer>, Option<Workload>) -> Fut,
        Fut: Future<Output = Result<Vec<Peer>>>,
    {
        if !self.batch {
            // Like the batched path, keep the registration and repair future
            // out of the caller's frame while the RF3 scenario is polled.
            return Box::pin(self.exercise_owners(monitors, exercise, None)).await;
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
        let replacement = credentials()?;
        let client = credentials()?;
        let spare = self
            .domain
            .spawn_on(&self.remote, async {
                TcpListener::bind("127.0.0.1:0").await
            })?
            .await??;
        let route = FleetHeartbeatRoute::new(
            socket.local_addr()?,
            "localhost".into(),
            server.fingerprint(),
            client.clone(),
        )?
        .at_epoch(NonZeroU64::MIN)?
        .with_standby(
            FleetHeartbeatRoute::new(
                spare.local_addr()?,
                "localhost".into(),
                replacement.fingerprint(),
                client.clone(),
            )?
            .at_epoch(NonZeroU64::new(2).unwrap())?,
        )?;
        let third = credentials()?;
        let last = self
            .domain
            .spawn_on(&self.remote, async {
                TcpListener::bind("127.0.0.1:0").await
            })?
            .await??;
        let third_epoch = NonZeroU64::new(3).unwrap();
        let replenishment = FleetHeartbeatRoute::new(
            last.local_addr()?,
            "localhost".into(),
            third.fingerprint(),
            client,
        )?
        .at_epoch(third_epoch)?;
        let writer = self.catalog.clone();
        let reserve = writer.with_service_heartbeat_batches(NonZeroU64::MIN, third_epoch)?;
        let standby =
            writer.with_service_heartbeat_batches(NonZeroU64::MIN, NonZeroU64::new(2).unwrap())?;
        self.catalog = writer.with_remote_heartbeat_batches(NonZeroU64::MIN, route)?;
        let (close, stop) = watch::channel(false);
        let task = self.domain.spawn_on(&self.remote, async move {
            writer.serve_heartbeat_batches(socket, server, stop).await
        })?;
        let (exit, stopped) = watch::channel(false);
        let (finish, done) = watch::channel(false);
        let secondary = self.domain.spawn_on(&self.remote, async move {
            let (second, third) = futures_util::join!(
                standby.serve_heartbeat_batches(spare, replacement, stopped),
                reserve.serve_heartbeat_batches(last, third, done),
            );
            second.and(third)
        });
        let secondary = match secondary {
            Ok(task) => task,
            Err(error) => {
                drop(close);
                task.await??;
                return Err(error.into());
            }
        };
        let result =
            Box::pin(self.exercise_owners(monitors, exercise, Some((close, exit, replenishment))))
                .await;
        drop(finish);
        let (primary, secondary) = futures_util::join!(task, secondary);
        primary??;
        secondary??;
        result
    }

    async fn exercise_owners<F, Fut>(
        self,
        mut monitors: Vec<Monitor>,
        exercise: F,
        primary: Option<(
            watch::Sender<bool>,
            watch::Sender<bool>,
            super::super::FleetHeartbeatRoute,
        )>,
    ) -> Result<()>
    where
        F: FnOnce(Vec<Monitor>, Vec<Peer>, Option<Workload>) -> Fut,
        Fut: Future<Output = Result<Vec<Peer>>>,
    {
        let Self {
            catalog,
            name,
            metered,
            batch,
            load,
            mut churn,
            mut load_hosts,
            full,
            reader_count,
            domain,
            remote,
            pending,
            published,
        } = self;
        if pending.is_empty() {
            ensure!(published.is_empty());
            wait_for_owners(&monitors).await?;
            return exercise(monitors, Vec::new(), None).await.map(drop);
        }
        let reservations: Vec<_> = pending
            .iter()
            .map(|r| (r.reg.reservation.spec.node, r.reg.reservation.id))
            .collect();
        let manual = published.len();
        let total = manual + reservations.len();
        let mut applications = Vec::new();
        let mut named = name
            .map(|name| named::Probe::new(&catalog, name))
            .transpose()?;
        let targets = if load.is_some() || named.is_some() {
            pending.len()
        } else {
            1
        };
        for registration in pending.iter().take(targets) {
            applications.push(match &named {
                Some(probe) => probe.provider(&catalog, &registration.reg)?,
                None => ApplicationProbe::new(&catalog, &registration.reg, load)?,
            });
        }
        let journals = tempfile::tempdir()?;
        let reader_domains: Vec<_> = (0..reader_count)
            .map(|_| ExecutionDomain::new(remote.clone()))
            .collect();
        let mut relay = None;
        let mut tasks = Vec::with_capacity(total);
        let start = mono_ms();
        let outcome = Box::pin(async {
            let mut expected = Vec::with_capacity(total);
            let mut join_ms = Vec::new();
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
                    if let Some(c) = churn.as_mut().filter(|c| c.selected(index)) {
                        Box::pin(c.start(index, reg, &catalog, &domain, &remote, journals.path()))
                            .await
                            .with_context(|| format!("supervised service {index}"))?
                    } else {
                        reg.start(
                            &catalog,
                            &domain,
                            &remote,
                            journals.path(),
                            &mut applications[if targets == 1 { 0 } else { index }],
                        )
                        .await
                        .with_context(|| format!("service registration {index}"))?
                    }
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
                if full.is_some() && (index + 1).is_multiple_of(100) {
                    eprintln!(
                        "all-paths published {} in {} ms",
                        index + 1,
                        mono_ms() - start
                    );
                }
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
                    if full.is_some() {
                        // Measure the entire serial admission turn, including
                        // publication retries and the exact-process mTLS echo.
                        // This probe is outside every steady-state window.
                        Box::pin(applications[index].check(peer))
                            .await
                            .with_context(|| format!("service {index} first assignment"))?;
                        join_ms.push(mono_ms() - turn);
                    }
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
            let cut = if full.is_some() {
                let opened = catalog
                    .open_service_read_grants(
                        &cut,
                        &service_owner_tests::request(&cut, 8_000_000_000),
                        TIMEOUT,
                    )
                    .await?;
                catalog.set_service_read_mode(
                    catalog.service_read_status().generation,
                    crate::raft::fleet_catalog::FleetServiceReadMode::Granted,
                )?;
                opened.snapshot
            } else {
                cut
            };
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
            if full.is_some() {
                ensure!(manual == 0 && join_ms.len() == 996);
                eprintln!(
                    "verified fleet join-to-echo ms {}",
                    serde_json::to_string(&join_ms)?
                );
            }
            let registered = expected[..reservations.len()].to_vec();
            let workload = if let Some(shared) = load {
                ensure!(metered.is_some() && applications.len() == registered.len());
                // A fresh local view may still predate the last registration.
                // Prove the whole fleet has converged before either steady-state
                // sample. Keep all background traffic in both measurements.
                ensure!(load_hosts.len() == 4 && monitors.len() == 996);
                load_hosts.extend(monitors.iter().cloned());
                let rx = monitors[0].loopback_updates().context("service watch")?;
                Box::pin(super::converge(
                    &rx,
                    &load_hosts,
                    1000,
                    cut.revision(),
                    &registered,
                ))
                .await
                .context("pre-load fleet convergence")?;
                let mut load = AssignmentLoad {
                    readers: None,
                    domain: domain.clone(),
                    remote: remote.clone(),
                    catalog: catalog.clone(),
                    batch,
                    shared,
                    targets: Arc::new(
                        applications
                            .iter()
                            .zip(&registered)
                            .map(|(app, &peer)| (app.resolver.clone(), app.address, peer))
                            .collect(),
                    ),
                };
                if !reader_domains.is_empty() {
                    load.readers = Some(Arc::new(
                        readers::Readers::open(
                            &reader_domains,
                            metered.as_ref().context("independent reader store")?,
                            &applications[0].ca,
                            name.context("independent reader service name")?,
                            &load,
                            &mut relay,
                        )
                        .await?,
                    ));
                }
                Some(match full.as_ref() {
                    Some(meter) => Workload::Full(load, meter.clone()),
                    None => Workload::Load(load),
                })
            } else if let Some(c) = churn {
                Some(Workload::Churn(c))
            } else if let Some(probe) = &named {
                Some(Workload::Named(probe.completed.clone()))
            } else {
                if let Some(store) = metered.as_ref() {
                    applications[0]
                        .measure(expected[0], store, batch, registered.len())
                        .await?;
                }
                None
            };
            if let Some((stop, exit, replenishment)) = primary {
                let mut representatives = std::collections::BTreeMap::new();
                for (i, peer) in registered.iter().enumerate() {
                    if matches!(&workload, Some(Workload::Churn(c)) if c.selected(i)) {
                        continue;
                    }
                    representatives.insert(FleetCatalog::heartbeat_shard_for(peer.node), peer.node);
                }
                if total == 996 {
                    ensure!(representatives.len() == 32);
                }
                for &node in representatives.values() {
                    let shard = catalog
                        .heartbeat_shard(node, TIMEOUT)
                        .await?
                        .context("missing primary shard")?;
                    ensure!(
                        shard.writer_epoch.get() == 1,
                        "premature writer replacement"
                    );
                }
                for (epoch, failed) in [(2, stop), (3, exit)] {
                    if epoch == 3 {
                        let tail = catalog.heartbeat_routing(0)?;
                        ensure!(tail.remaining_standbys == 0 || total < 996);
                        catalog.append_heartbeat_standby(
                            tail.policy,
                            tail.tail_pin,
                            replenishment.clone(),
                        )?;
                        ensure!(catalog
                            .append_heartbeat_standby(
                                tail.policy,
                                tail.tail_pin,
                                replenishment.clone()
                            )
                            .is_err());
                    }
                    failed.send_replace(true);
                    let end = mono_ms() + 12_000;
                    let mut pending = representatives.clone();
                    while let Some((&index, &node)) = pending.first_key_value() {
                        ensure!(
                            mono_ms() < end,
                            "epoch {epoch} missed {} shards",
                            pending.len()
                        );
                        let shard = catalog
                            .heartbeat_shard(node, TIMEOUT)
                            .await?
                            .context("missing standby shard")?;
                        ensure!(
                            shard.shard == index
                                && shard.rows <= 64
                                && shard.encoded_bytes <= 65536
                        );
                        let route = catalog.heartbeat_routing(index)?;
                        if shard.writer_epoch.get() == epoch
                            && route.writer_epoch == Some(shard.writer_epoch)
                        {
                            pending.remove(&index);
                        } else {
                            sleep(Duration::from_millis(100)).await;
                        }
                    }
                    eprintln!(
                        "verified automatic heartbeat takeover shards={} epoch={epoch}",
                        representatives.len()
                    );
                }
            }
            let replacing: Vec<_> = (0..registered.len())
                .map(|i| matches!(&workload, Some(Workload::Churn(c)) if c.selected(i)))
                .collect();
            // The all-path benchmark verifies application calls inside the
            // load windows only. Keep its idle window free of probe traffic.
            let after = if full.is_some() {
                exercise(monitors, expected, workload).await?
            } else {
                let repair = Box::pin(
                    applications[0].during(expected[0], exercise(monitors, expected, workload)),
                );
                match &mut named {
                    Some(probe) => {
                        Box::pin(probe.during(&registered, &applications, repair)).await?
                    }
                    None => repair.await?,
                }
            };
            ensure!(after.len() == total);
            let current = &after[..registered.len()];
            let mut minimum = u64::MAX;
            for ((initial, peer), replaced) in registered.iter().zip(current).zip(replacing) {
                ensure!(peer.node == initial.node && peer.service_only);
                if replaced {
                    ensure!(peer.boot != initial.boot && peer.process != initial.process);
                } else {
                    ensure!(peer == initial);
                }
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
        })
        .await;
        // Shut down externally managed listeners together. Serialize actual
        // withdrawals on the shared head and join every task even on error.
        for reader in reader_domains {
            reader.shutdown().await;
        }
        let relay_result = match relay {
            Some(r) => r.shutdown().await,
            None => Ok(()),
        };
        let drain = mono_ms();
        for (shutdown, _) in tasks.iter().skip(reservations.len()) {
            shutdown.send_replace(true);
        }
        let mut results = Vec::with_capacity(tasks.len());
        for (shutdown, task) in tasks {
            drop(shutdown);
            results.push(task.await);
            if full.is_some() && results.len().is_multiple_of(100) {
                eprintln!(
                    "all-paths drained {} in {} ms",
                    results.len(),
                    mono_ms() - drain
                );
            }
        }
        if let Err(error) = &outcome {
            eprintln!("service exercise failed before teardown: {error:#}");
        }
        if metered.is_some() {
            eprintln!(
                "individual write pressure {}",
                serde_json::to_string(&catalog.individual_heartbeat_pressure()?)?
            );
            eprintln!(
                "service traffic through shutdown {}",
                serde_json::to_string(&catalog.object_traffic())?
            );
        }
        for (index, result) in results.into_iter().enumerate() {
            result?.with_context(|| format!("service listener {index} during drain"))?;
        }
        outcome?;
        relay_result?;
        let elapsed = mono_ms() - drain;
        let cut = catalog.read(TIMEOUT).await?;
        ensure!(cut.discovery_service_count() as usize == manual);
        if let Some(probe) = &mut named {
            Box::pin(probe.withdrawn()).await?;
        }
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
async fn heartbeat_cut(
    store: &super::fixture::fault::Store,
) -> Result<(u64, super::fixture::fault::AvailabilityCut)> {
    let start = {
        let mut traffic = store.availability.lock().unwrap();
        traffic.begin_cut();
        mono_ms()
    };
    loop {
        let (cut, pending) = {
            let traffic = store.availability.lock().unwrap();
            (traffic.cut, traffic.pending_through(traffic.cut.writes))
        };
        ensure!(
            mono_ms() - start < 1_000,
            "heartbeat sample boundary timed out with {pending} outstanding writes"
        );
        if pending == 0 {
            return Ok((start, cut));
        }
        sleep(Duration::from_millis(1)).await;
    }
}

fn current_get(
    traffic: &mut super::fixture::fault::AvailabilityTraffic,
    path: &object_store::path::Path,
    version: Option<&str>,
) {
    let read = traffic.begin_read(false);
    traffic.fetched(read, path, version);
}

#[test]
fn heartbeat_sample_requires_the_current_version_of_each_written_key() {
    use super::fixture::fault::AvailabilityTraffic;
    use object_store::path::Path;
    let mut traffic = AvailabilityTraffic::default();
    let a = Path::from("a");
    let b = Path::from("b");
    let first = traffic.begin_write(true);
    traffic.written(first, &a, Some("one"));
    let second = traffic.begin_write(true);
    traffic.written(second, &b, Some("two"));
    current_get(&mut traffic, &a, Some("two"));
    current_get(&mut traffic, &b, None);
    assert_eq!(traffic.pending_through(second), 2);
    current_get(&mut traffic, &a, Some("one"));
    current_get(&mut traffic, &a, Some("one"));
    assert_eq!(traffic.pending_through(second), 1);
    current_get(&mut traffic, &b, Some("two"));
    assert_eq!(traffic.pending_through(second), 0);
    let missing = traffic.begin_write(true);
    traffic.written(missing, &a, Some("null"));
    current_get(&mut traffic, &a, Some("null"));
    assert_eq!(traffic.pending_through(missing), 1);
}

#[test]
fn heartbeat_cut_waits_for_prior_puts_while_new_ones_continue() {
    use super::fixture::fault::AvailabilityTraffic;
    use object_store::path::Path;
    let mut traffic = AvailabilityTraffic::default();
    let a = Path::from("a");
    let b = Path::from("b");
    let cut = traffic.begin_write(true);
    let early = traffic.begin_read(false);
    traffic.begin_cut();
    let later = traffic.begin_write(true);
    traffic.written(later, &b, Some("two"));
    current_get(&mut traffic, &b, Some("two"));
    assert_eq!(traffic.pending_through(cut), 1);
    let next = traffic.begin_write(true);
    traffic.written(cut, &a, Some("one"));
    traffic.fetched(early, &a, Some("one"));
    assert_eq!(traffic.pending_through(cut), 1);
    assert_eq!(traffic.cut.late_receipts, 0);
    current_get(&mut traffic, &a, Some("one"));
    current_get(&mut traffic, &a, Some("one"));
    assert_eq!(traffic.pending_through(cut), 0);
    assert_eq!(traffic.pending_through(next), 1);
    assert_eq!(traffic.cut.late_receipts, 1);
    assert_eq!(traffic.cut.reads, 1);
    assert_eq!(traffic.reads, 4);

    // A cancelled PUT cannot disappear when a later write to that key succeeds.
    let last = traffic.begin_write(true);
    traffic.written(last, &b, Some("three"));
    current_get(&mut traffic, &b, Some("three"));
    assert_eq!(traffic.pending_through(last), 1);
}

#[test]
fn heartbeat_window_counts_crossing_receipts_once() {
    use super::fixture::fault::AvailabilityTraffic;
    use object_store::path::Path;
    let mut traffic = AvailabilityTraffic::default();
    let path = Path::from("a");
    let first = traffic.begin_write(true);
    traffic.written(first, &path, Some("one"));
    traffic.begin_cut();
    current_get(&mut traffic, &path, Some("one"));
    let before = traffic.cut;
    let second = traffic.begin_write(true);
    traffic.written(second, &path, Some("two"));
    let read = traffic.begin_read(false);
    let third = traffic.begin_write(true);
    let other = Path::from("b");
    traffic.written(third, &other, Some("three"));
    traffic.begin_cut();
    traffic.fetched(read, &path, Some("two"));
    assert_eq!(traffic.cut.late_receipts, 0);
    current_get(&mut traffic, &other, Some("three"));
    let after = traffic.cut;
    assert_eq!(after.reads - before.reads, 2);
    assert_eq!(after.late_receipts, 1);
    assert_eq!(after.paired_reads_since(before), 2);
    traffic.begin_cut();
    assert_eq!(traffic.cut.paired_reads_since(after), 0);
}

// The exact probe keeps the same client and address across restart. Named
// listeners have distinct leaves under their own shared application issuer.
struct ApplicationProbe {
    ca: Arc<Issuer>,
    load: Option<bool>,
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
    fn new(
        catalog: &FleetCatalog,
        service: &FleetServiceRegistration,
        load: Option<bool>,
    ) -> Result<Self> {
        Self::with_issuer(
            catalog,
            service,
            load,
            Arc::new(service_owner_tests::issuer()?),
        )
    }

    fn with_issuer(
        catalog: &FleetCatalog,
        service: &FleetServiceRegistration,
        load: Option<bool>,
        ca: Arc<Issuer>,
    ) -> Result<Self> {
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
            load,
            ready: watch::channel(false).0,
            resolver: if load == Some(true) {
                resolver.with_shared_reads()
            } else {
                resolver
            },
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
        Ok(if self.load == Some(false) {
            application
        } else {
            application.with_shared_reads()
        })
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
        let (start, before) = heartbeat_cut(store).await?;
        sleep(Duration::from_secs(10)).await;
        let (end, after) = heartbeat_cut(store).await?;
        let elapsed = end - start;
        let writes = after.writes - before.writes;
        let reads = after.paired_reads_since(before);
        let originals = after.history - before.history;
        eprintln!(
            "heartbeat read dispatches batch={batch} raw={} previous_receipts={} following_receipts={}",
            after.reads - before.reads, before.late_receipts, after.late_receipts
        );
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
        Self::assign(&self.resolver, self.address, peer).await?;
        Ok(())
    }

    // A successful challenge also reports when the verified connection opened.
    async fn assign(
        resolver: &FleetServiceResolver,
        address: Option<SocketAddr>,
        peer: Peer,
    ) -> Result<u64> {
        asyncrt::timeout(Duration::from_secs(6), async {
            let mut session = resolver.connect(Duration::from_secs(5)).await?;
            Self::echo(&mut session, address, peer).await
        })
        .await?
    }

    async fn echo(
        session: &mut crate::raft::discovery::FleetServiceConnection,
        address: Option<SocketAddr>,
        peer: Peer,
    ) -> Result<u64> {
        ensure!(session.endpoint.node == peer.node);
        ensure!(session.endpoint.boot == peer.boot && session.endpoint.process == peer.process);
        ensure!(Some(session.endpoint.address) == address);
        let connected = mono_ms();
        session.stream.write_u8(9).await?;
        session.stream.flush().await?;
        let mut process = [0; 16];
        session.stream.read_exact(&mut process).await?;
        ensure!(process == peer.process.bytes());
        Ok(connected)
    }

    async fn during<T>(&self, peer: Peer, exercise: impl Future<Output = Result<T>>) -> Result<T> {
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
        let result = asyncrt::select! {
            result = &mut exercise => result?,
            failure = verify => {
                exercise.await?;
                return Err(failure);
            },
        };
        self.check(peer).await?;
        ensure!(count > 0);
        eprintln!("verified {count} application calls during discovery renewal and RF3 repair");
        Ok(result)
    }
}

type AssignmentTarget = (FleetServiceResolver, Option<SocketAddr>, Peer);

struct AssignmentLatency {
    total: u64,
    queue: u64,
    connect: u64,
    challenge: u64,
}

pub(super) struct AssignmentLoad {
    readers: Option<Arc<readers::Readers>>,
    domain: Arc<ExecutionDomain>,
    remote: Handle,
    catalog: FleetCatalog,
    batch: bool,
    shared: bool,
    targets: Arc<Vec<AssignmentTarget>>,
}

impl AssignmentLoad {
    pub(super) async fn run(
        self,
        monitors: &[Monitor],
        revision: u64,
        fallback: bool,
    ) -> Result<()> {
        ensure!(self.targets.len() == 996 && monitors.len() == 1000);
        let mode = if fallback { "targeted" } else { "active" };
        let barrier = || -> Result<()> {
            for (index, monitor) in monitors.iter().enumerate() {
                if fallback {
                    super::suspended(monitor, revision)?;
                } else {
                    let page = monitor
                        .page(None, 1)?
                        .context("missing live assignment owner")?;
                    ensure!(
                        page.mode == super::RaftDiscoveryMode::Active
                            && page.phase == "active"
                            && page.observed_revision >= revision
                            && page.trust_age_ms < 5000,
                        "assignment owner {index} without fresh active Foca, phase={} revision={}/{} trust_age_ms={} renewals={:?}",
                        page.phase, page.observed_revision, revision, page.trust_age_ms, monitor.loopback_renewals()
                    );
                }
            }
            Ok(())
        };
        barrier()?;
        let mut previous: Vec<_> = monitors
            .iter()
            .map(|monitor| monitor.loopback_renewals().0)
            .collect();
        let initial = previous.iter().sum::<u64>();
        eprintln!("verified pre-load convergence with {initial} automatic renewals");
        if self.batch && self.shared && overload::enabled()? {
            let check = || {
                for (index, monitor) in monitors.iter().enumerate() {
                    ensure!(
                        monitor.loopback_load_ready(revision, fallback),
                        "assignment owner {index} lost {mode} readiness at revision {revision}, renewals={:?}",
                        monitor.loopback_renewals()
                    );
                }
                Ok(())
            };
            let evidence = Box::pin(self.sustain_overload(mode, check)).await?;
            barrier()?;
            ensure!(
                monitors
                    .iter()
                    .zip(&previous)
                    .all(|(m, n)| m.loopback_renewals().0 == *n),
                "automatic renewal during overload"
            );
            eprintln!("verified assignment overload {evidence}");
        }
        for hot in [true, false] {
            let mut sample = self.measure(hot, mode).await?;
            let mut renewals = 0;
            for (index, (monitor, before)) in monitors.iter().zip(&mut previous).enumerate() {
                let (current, last) = monitor.loopback_renewals();
                let delta = current
                    .checked_sub(*before)
                    .context("reset renewal counters")?;
                if delta > 0 {
                    // Only the latest cause is available, even after multiple renewals.
                    eprintln!("load renewal mode={mode} hot={hot} monitor={index} automatic={delta} last={last:?}");
                    renewals += delta;
                    *before = current;
                }
            }
            eprintln!("automatic renewals during load hot={hot}: {renewals}");
            sample["automatic_renewals"] = renewals.into();
            if let Err(error) = barrier() {
                eprintln!("unqualified assignment load {sample}");
                return Err(error);
            }
            eprintln!("verified assignment load {sample}");
        }
        Ok(())
    }

    // Count queueing in latency. The fixed schedule makes dropped work
    // and late arrivals visible even when the provider stalls.
    async fn measure(&self, hot: bool, mode: &str) -> Result<serde_json::Value> {
        let Self {
            domain,
            remote,
            catalog,
            targets,
            batch,
            shared,
            readers,
        } = self;
        ensure!(
            readers.is_none(),
            "independent readers require all-path accounting"
        );
        let batch = *batch;
        // Bound in-flight work below the 32-dial limit per endpoint. Queueing
        // counts against the scheduled request's latency and the overall rate.
        // Each logical caller gets a task on the service pool and a read meter.
        let capacity = Arc::new(tokio::sync::Semaphore::new(if hot { 28 } else { 100 }));
        let mut tasks = Vec::with_capacity(100);
        let start = mono_ms();
        let before = catalog.object_traffic();
        for caller in 0..100usize {
            let targets = targets.clone();
            let capacity = capacity.clone();
            let work = async move {
                let mut samples = Vec::with_capacity(100);
                for turn in 0..100usize {
                    let at = start + (turn * 100 + caller / 20 * 20) as u64;
                    asyncrt::sleep_until(at).await;
                    let id = if hot {
                        0
                    } else {
                        (turn * 100 + caller) % targets.len()
                    };
                    let _permit = capacity.acquire().await?;
                    let dispatched = mono_ms();
                    let (resolver, address, peer) = &targets[id];
                    let connected = ApplicationProbe::assign(resolver, *address, *peer)
                        .await
                        .with_context(|| {
                            format!("assignment caller={caller} turn={turn} target={id}")
                        })?;
                    let finished = mono_ms();
                    samples.push(AssignmentLatency {
                        total: finished.saturating_sub(at),
                        queue: dispatched.saturating_sub(at),
                        connect: connected.saturating_sub(dispatched),
                        challenge: finished.saturating_sub(connected),
                    });
                }
                Ok::<_, anyhow::Error>(samples)
            };
            match domain.spawn_on(remote, super::fixture::fault::count_reads(work)) {
                Ok(task) => tasks.push(task),
                Err(error) => {
                    drop(futures_util::future::join_all(tasks).await);
                    return Err(error.into());
                }
            }
        }
        let mut samples = Vec::with_capacity(10_000);
        let mut client_reads = 0usize;
        for joined in futures_util::future::join_all(tasks).await {
            let (calls, reads) = joined?;
            samples.extend(calls?);
            client_reads += reads.values().sum::<usize>();
        }
        ensure!(samples.len() == 10_000);
        asyncrt::sleep_until(start + 10_000).await;
        let elapsed = mono_ms() - start;
        let after = catalog.object_traffic();
        let traffic =
            |t: &crate::bucket::CatalogTraffic| if batch { t.batches } else { t.individual };
        let a = traffic(&after);
        let b = traffic(&before);
        let reads =
            |select: fn(&crate::bucket::CatalogActivity) -> &crate::bucket::ObjectTraffic| {
                let new = select(&after.activity);
                let old = select(&before.activity);
                (new.gets - old.gets) + (new.heads - old.heads)
            };
        // Independent percentiles can belong to different calls. The latency
        // gate still uses elapsed time from each call's scheduled start.
        let mut p99 = |field: fn(&AssignmentLatency) -> u64| {
            let (_, sample, _) = samples.select_nth_unstable_by_key(9899, field);
            field(sample)
        };
        let total = p99(|s| s.total);
        let phase_p99_ms = serde_json::json!({
            "queue": p99(|s| s.queue),
            "connect": p99(|s| s.connect),
            "challenge": p99(|s| s.challenge),
        });
        let target = if hot { "hot" } else { "uniform" };
        ensure!(client_reads > 0);
        Ok(serde_json::json!({
            "resolve_reads": reads(|t| &t.client_resolve),
            "confirm_reads": reads(|t| &t.client_confirm),
            "admit_reads": reads(|t| &t.server_admit),
            "managed_trust_reads": reads(|t| &t.managed_trust),
            "renewal_reads": reads(|t| &t.discovery_renewal),
            "renewal_puts": after.activity.discovery_renewal.puts-before.activity.discovery_renewal.puts,
            "heartbeat_reads": reads(|t| &t.heartbeat),
            "movement_reads": reads(|t| &t.movement),
            "mode":mode, "target": target, "batch": batch, "shared": shared, "owners": targets.len(),
            "callers": 100, "verified": samples.len(), "elapsed_ms": elapsed, "p99_ms": total,
            "phase_p99_ms": phase_p99_ms,
            "client_reads": client_reads, "availability_gets": a.gets-b.gets,
            "availability_heads": a.heads-b.heads, "historical_heads": a.historical_heads-b.historical_heads,
            "availability_puts": a.puts-b.puts, "historical_gets": a.historical_gets-b.historical_gets,
            "availability_read_bytes": a.read_bytes-b.read_bytes, "availability_write_bytes": a.attempted_write_bytes-b.attempted_write_bytes,
            "conflicts": a.conflicts-b.conflicts, "cancelled": a.cancelled-b.cancelled,
            "errors": a.failures-b.failures, "authority_gets": after.authority.gets-before.authority.gets,
            "authority_puts": after.authority.puts-before.authority.puts,
            "authority_heads": after.authority.heads-before.authority.heads,
            "availability_lists": a.lists-b.lists,
            "conditional_puts": a.conditional_puts-b.conditional_puts,
            "other_format_puts": (after.individual.puts - before.individual.puts)
                + (after.batches.puts - before.batches.puts) - (a.puts-b.puts),
        }))
    }
}
