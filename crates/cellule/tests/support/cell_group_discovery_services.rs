// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Run both prepublished and listener-owned services against the managed
//! test cluster. Only the provisioner serializes changes to the catalog head.
use super::{
    super::{service_owner_tests, FleetDiscoveryListener, Monitor, Peer, RaftFocaOptions},
    Fixture, Issuer, TIMEOUT,
};
use crate::{
    asyncrt::{self, mono_ms, sleep, ExecutionDomain, TaskHandle},
    raft::fleet_catalog::{
        FleetCatalog, FleetCatalogError, FleetRequestIdentity, FleetServiceJournal,
        FleetServiceRegistration,
    },
};
use anyhow::{ensure, Context, Result};
use cellule_logic::consensus::{NodeId, ProcessGeneration, ProposalId};
use std::{future::Future, num::NonZeroU64, sync::Arc, time::Duration};
use tokio::{net::TcpListener, runtime::Handle, sync::watch};

pub(super) enum Services {
    None,
    // The authenticated challenge target joins live in both profiles.
    Mixed(u128),
    Registered(u128),
}

pub(super) struct Prepared {
    catalog: FleetCatalog,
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
            catalog: first.catalog.clone(),
            domain: first.domain.clone(),
            remote,
            pending: Vec::new(),
            published: Vec::new(),
        };
        let count = match self {
            Self::None => return Ok(cohort),
            Self::Mixed(count) | Self::Registered(count) => count,
        };
        let catalog = &first.catalog;
        let mut cut = catalog.read(TIMEOUT).await?;
        let partition = cut.discovery_partition(owners[0].local);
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
            if challenge || matches!(self, Self::Registered(_)) {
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
        ensure!(mono_ms() - waiting < 15_000, "owner startup deadline");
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
            let listener = FleetDiscoveryListener::for_durable_registration(
                journal,
                request.clone(),
                self.reg.clone(),
                self.tls.clone(),
            )?;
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
                task.abort();
                ensure!((&mut task).await.is_err() && task.was_cancelled());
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
        self,
        mut monitors: Vec<Monitor>,
        exercise: F,
    ) -> Result<()>
    where
        F: FnOnce(Vec<Monitor>, Vec<Peer>) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        let Self {
            catalog,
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
                    reg.start(&catalog, &domain, &remote, journals.path())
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
                        .resolve_service(peer.node, TIMEOUT)
                        .await?
                        .context("live registration")?;
                    ensure!(live.boot == peer.boot && live.process == peer.process);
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
            exercise(monitors, expected).await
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
