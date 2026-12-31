// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Replace ten of 1,000 live participants on a fixed one-minute schedule.
//! The same host and application resolver follow each journaled replacement.
//! The existing fleet fixture owns shutdown, withdrawal and every task join.
use super::super::{suspended, RaftDiscoveryMode, SeededCells, Trust};
use super::*;
use crate::raft::{
    discovery::{
        partition_tests, FleetHeartbeatHandoff, FleetServiceBoot, FleetServiceEnrollment,
        FleetServiceMaterial,
    },
    fleet_catalog::FleetSnapshot,
};
use cellule::sdk::consensus::{
    ClientId, CommandId, CommandOptions, CommandReceipt, Durability, RaftCells,
};
use std::collections::BTreeSet;

const CHANGES: usize = 10;
const STEP_MS: u64 = 60_000 / CHANGES as u64;

struct Canary {
    index: usize,
    changes: watch::Sender<Option<FleetHeartbeatHandoff>>,
    current: watch::Receiver<Option<FleetServiceBoot>>,
    resolver: FleetServiceResolver,
}

pub(in super::super) struct Churn {
    issuer: Arc<Issuer>,
    targeted: bool,
    selected: BTreeSet<usize>,
    canaries: Vec<Canary>,
    publishers: Option<FleetCatalog>,
}

impl Churn {
    pub(super) fn new(issuer: Arc<Issuer>, targeted: bool) -> Self {
        Self {
            issuer,
            targeted,
            selected: BTreeSet::new(),
            canaries: Vec::new(),
            publishers: None,
        }
    }

    // Keep the continuously challenged service at index zero independent.
    pub(super) fn select(&mut self, cut: &FleetSnapshot, pending: &[Registration]) -> Result<()> {
        let mut partitions = BTreeSet::new();
        for (index, registration) in pending.iter().enumerate().skip(1) {
            if partitions.insert(cut.discovery_partition(registration.reg.reservation.spec.node)) {
                self.selected.insert(index);
            }
        }
        ensure!(partitions.len() == 7);
        for index in 1..pending.len() {
            if self.selected.len() == CHANGES {
                break;
            }
            self.selected.insert(index);
        }
        ensure!(self.selected.len() == CHANGES);
        Ok(())
    }

    pub(super) fn selected(&self, index: usize) -> bool {
        self.selected.contains(&index)
    }

    pub(super) async fn start(
        &mut self,
        index: usize,
        entry: Registration,
        catalog: &FleetCatalog,
        domain: &ExecutionDomain,
        remote: &Handle,
        root: &std::path::Path,
    ) -> Result<Running> {
        let direct = catalog.with_individual_heartbeats()?;
        self.publishers.get_or_insert_with(|| catalog.clone());
        let grant = entry.reg.reservation.clone();
        let reservation = service_owner_tests::request(&direct.read(TIMEOUT).await?, entry.n);
        ensure!(reservation.id == grant.id && entry.staged.is_none());
        let enrollment = FleetServiceEnrollment {
            spec: grant.spec,
            reservation,
            replaces: None,
            campaign: None,
        };
        let path = root.join(entry.n.to_string());
        let probe = ApplicationProbe::new(&direct, &entry.reg, Some(true))?;
        let resolver = probe.resolver.clone();
        let app = Arc::new(tokio::sync::Mutex::new(probe));
        let mut first = Some((entry.tls, entry.socket));
        let issuer = self.issuer.clone();
        let targeted = self.targeted;
        let (shutdown, stop) = watch::channel(false);
        let (report, current) = watch::channel(None);
        let (changes, commands) = watch::channel(None);
        let mut task = domain.spawn_on(remote, async move {
            enrollment
                .run_supervised(
                    &direct,
                    path,
                    |identity| {
                        let staged = first.take();
                        let mut reg = entry.reg.clone();
                        let app = app.clone();
                        let issuer = issuer.clone();
                        async move {
                            let (discovery, socket) = match staged {
                                Some(value) => value,
                                None => {
                                    let socket = TcpListener::bind("127.0.0.1:0").await?;
                                    let options = service_owner_tests::options(
                                        &issuer,
                                        socket.local_addr()?,
                                    )?;
                                    (
                                        if targeted {
                                            options.observe_only()
                                        } else {
                                            options
                                        },
                                        socket,
                                    )
                                }
                            };
                            reg.process = identity.process;
                            reg.replaces = identity.replaces;
                            let mut probe = app.lock().await;
                            // The predecessor is still live until the catalog CAS.
                            probe.address = None;
                            let application = Some(probe.bind(&mut reg).await?);
                            Ok(FleetServiceMaterial {
                                discovery,
                                socket,
                                address: reg.address,
                                application,
                            })
                        }
                    },
                    commands,
                    report,
                    stop,
                )
                .await
        })?;
        let canary = Canary {
            index,
            changes,
            current,
            resolver,
        };
        let (peer, monitor) = asyncrt::select! {
            joined = &mut task => {
                joined??;
                anyhow::bail!("enrollment ended during startup")
            }
            ready = canary.ready(catalog, None) => match ready {
                Ok(pair) => pair,
                Err(error) => {
                    shutdown.send_replace(true);
                    task.await??;
                    return Err(error);
                }
            },
        };
        self.canaries.push(canary);
        Ok(Running {
            peer,
            monitor,
            shutdown,
            task,
        })
    }

    pub(in super::super) async fn run(
        self,
        rx: &watch::Receiver<Trust>,
        monitors: &mut [Monitor],
        services: &mut [Peer],
        host: &RaftCells,
        seeds: &[SeededCells],
    ) -> Result<Writes> {
        ensure!(self.canaries.len() == CHANGES && monitors.len() == 1000 && seeds.len() == 2);
        let catalog = self.publishers.context("missing publisher")?;
        let mut writes = Writes(Vec::new());
        let start = mono_ms();
        let mut timings = Vec::new();
        let mut last = start;
        for (round, canary) in self.canaries.into_iter().enumerate() {
            let due = start + round as u64 * STEP_MS;
            asyncrt::sleep_until(due).await;
            let dispatched = mono_ms();
            ensure!(dispatched - due < 500, "missed churn slot");
            last = due;
            let index = canary.index;
            let previous = services[index];
            let (joined, committed) = futures_util::join!(
                canary.replace(&catalog, previous, self.targeted),
                writes.commit(host, seeds, round)
            );
            let (next, monitor, ready) = joined.with_context(|| format!("churn slot {round}"))?;
            committed?;
            services[index] = next;
            monitors[index] = monitor;
            timings.push((dispatched - start, ready - due));
            ensure!(ready - due < 5000, "join-to-ready deadline exceeded");
        }
        // Always include the final interval. A targeted owner can prove
        // fresh authority, never convergence of its disabled SWIM instance.
        let revision = catalog.read(TIMEOUT).await?.revision();
        if self.targeted {
            asyncrt::timeout(TIMEOUT, async {
                while !monitors.iter().all(|m| m.loopback_current(revision)) {
                    sleep(Duration::from_millis(50)).await;
                }
            })
            .await?;
            for monitor in monitors.iter() {
                suspended(monitor, revision)?;
            }
        } else {
            partition_tests::after_join(rx, monitors, revision, services, last).await?;
        }
        asyncrt::sleep_until(start + 60_000).await;
        let profile = if self.targeted { "targeted" } else { "active" };
        eprintln!(
            "verified service churn {}",
            serde_json::json!({
                "mode": profile, "timings_ms": timings, "elapsed_ms": mono_ms() - start,
                "quorum_writes": writes.0.len(), "partitions": 7,
            })
        );
        Ok(writes)
    }
}

impl Canary {
    async fn ready(
        &self,
        catalog: &FleetCatalog,
        prior: Option<ProposalId>,
    ) -> Result<(Peer, Monitor)> {
        asyncrt::timeout(Duration::from_secs(5), async {
            loop {
                ensure!(self.current.has_changed().is_ok(), "enrollment stopped");
                let boot = self.current.borrow().clone();
                if let Some(boot) = boot.filter(|b| Some(b.boot) != prior) {
                    if let Some(cut) = boot.monitor.loopback_trust() {
                        let row = cut
                            .services
                            .entries
                            .get(&boot.node)
                            .context("absent service row")?;
                        let peer = Peer::from_service(boot.node, row)?;
                        let status = catalog
                            .service_status(boot.node, TIMEOUT)
                            .await?
                            .context("absent service")?;
                        let endpoint = status.endpoint;
                        ensure!(
                            peer.boot == boot.boot
                                && peer.process == boot.process
                                && endpoint.boot == boot.boot
                                && endpoint.process == boot.process
                                && endpoint.heartbeat_batch().is_some() == prior.is_some()
                                && matches!(
                                    status.availability,
                                    FleetServiceAvailability::Live { .. }
                                )
                        );
                        ApplicationProbe::assign(&self.resolver, Some(endpoint.address), peer)
                            .await?;
                        return Ok((peer, boot.monitor));
                    }
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await?
    }

    async fn replace(
        &self,
        catalog: &FleetCatalog,
        old: Peer,
        targeted: bool,
    ) -> Result<(Peer, Monitor, u64)> {
        let previous = self
            .current
            .borrow()
            .clone()
            .context("no prior service control")?;
        let current = catalog
            .resolve_service(old.node, TIMEOUT)
            .await?
            .context("no prior endpoint")?;
        ensure!(
            current.boot == old.boot
                && previous.boot == old.boot
                && current.heartbeat_batch().is_none()
        );
        ApplicationProbe::assign(&self.resolver, Some(current.address), old).await?;
        self.changes
            .send(Some(FleetHeartbeatHandoff {
                current,
                publishers: catalog.clone(),
            }))
            .map_err(|_| anyhow::anyhow!("enrollment ended before handoff"))?;
        let (next, monitor) = self.ready(catalog, Some(old.boot)).await?;
        let ready = mono_ms();
        ensure!(next.node == old.node && next.process != old.process && next.epoch > old.epoch);
        ensure!(previous
            .set_discovery_mode(RaftDiscoveryMode::Active)
            .await
            .is_err());
        if targeted {
            suspended(&monitor, next.epoch)?;
        } else {
            ensure!(monitor.mode() == RaftDiscoveryMode::Active);
        }
        Ok((next, monitor, ready))
    }
}

pub(in super::super) struct Writes(Vec<(usize, CommandReceipt, u64, i64)>);

impl Writes {
    async fn commit(
        &mut self,
        host: &RaftCells,
        seeds: &[SeededCells],
        round: usize,
    ) -> Result<()> {
        // Distinct clients keep all ten receipts addressable after repair.
        let client = ClientId::new([100 + round as u8; 16])?;
        let id = CommandId::new(client, 1)?;
        let until = u64::try_from(asyncrt::wall_ms())? + 60_000;
        let delta = if round.is_multiple_of(2) { 1i64 } else { -1i64 };
        for (group, seed) in seeds.iter().enumerate() {
            let cell = host.cell(seed.cells[0].clone())?;
            let receipt = cell
                .command(
                    &cell.contract("Add")?,
                    delta.to_be_bytes().to_vec(),
                    CommandOptions::new(id, until),
                )
                .await?;
            ensure!(
                receipt.durability == Durability::Quorum
                    && receipt.id == id
                    && receipt.result == (if delta == 1 { 8i64 } else { 7i64 }).to_be_bytes()
                    && receipt.version.sequence.get()
                        == seed.receipts[0].version.sequence.get() + round as u64 + 1
            );
            self.0.push((group, receipt, until, delta));
        }
        Ok(())
    }

    pub(in super::super) async fn replay(
        self,
        host: &RaftCells,
        seeds: &[SeededCells],
    ) -> Result<()> {
        let count = self.0.len();
        ensure!(count == CHANGES * 2);
        for (group, original, until, delta) in self.0 {
            let cell = host.cell(seeds[group].cells[0].clone())?;
            let replay = cell
                .command(
                    &cell.contract("Add")?,
                    delta.to_be_bytes().to_vec(),
                    CommandOptions::new(original.id, until),
                )
                .await?;
            ensure!(
                replay.id == original.id
                    && replay.result == original.result
                    && replay.version.covers(&original.version) == Ok(true)
                    && replay.durability == Durability::Quorum
            );
        }
        eprintln!("verified {count} churn command receipts after both RF3 repairs");
        Ok(())
    }
}
