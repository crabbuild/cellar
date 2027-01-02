// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A foreground, discovery-only owner. All network and polling work is
//! scoped to run(). A registered listener owns its publication through shutdown.
use super::{
    observation::Renewal,
    supervisor::{renewal_spread_ms, Renewals},
    *,
};
use crate::{
    asyncrt,
    raft::fleet_catalog::{
        FleetCatalog, FleetCatalogError, FleetRequestIdentity, FleetServiceJournal,
        FleetServiceRegistration, FleetTrustSnapshot, SERVICE_COLLECT_MS,
    },
};
use anyhow::{ensure, Context};
use parking_lot::Mutex;
use rand::Rng;
use std::time::Duration;
use tokio::{net::TcpListener, sync::watch};

const READ: Duration = Duration::from_secs(4);
const POLL_MS: u64 = 500;

struct Startup {
    options: RaftFocaOptions,
    journal: Option<FleetServiceJournal>,
    application: Option<FleetServiceApplication>,
}

/// A single-use listener for the exact published service boot. This has no
/// Raft peer, group, capacity, recovery or engine registration authority.
pub struct FleetDiscoveryListener {
    catalog: FleetCatalog,
    local: NodeId,
    boot: ProposalId,
    process: ProcessGeneration,
    startup: Mutex<Option<Startup>>,
    registration: Option<Box<(FleetRequestIdentity, FleetServiceRegistration)>>,
    monitor: Monitor,
    hints: Queue,
}

impl FleetDiscoveryListener {
    /// Attach to an existing publication. The provisioner owns withdrawal.
    pub fn new(
        catalog: &FleetCatalog,
        node: NodeId,
        boot: ProposalId,
        process: ProcessGeneration,
        options: RaftFocaOptions,
    ) -> anyhow::Result<Self> {
        ensure!(
            options.rotations.is_none(),
            "replace a service boot through the catalog"
        );
        Ok(Self {
            catalog: catalog.owned_client(catalog.service_domain()),
            local: node,
            boot,
            process,
            startup: Mutex::new(Some(Startup {
                options,
                journal: None,
                application: None,
            })),
            registration: None,
            monitor: Monitor::default(),
            hints: Queue::default(),
        })
    }

    /// Publish a reserved service when `run` or `run_bound` starts. The caller
    /// supplies a durable, unique request for this process and must keep its
    /// original payload for reconciliation. The request ID becomes the boot.
    /// A new listener requires the exact expected revision. Reconcile an
    /// interrupted run through the catalog before creating a replacement.
    ///
    /// After a successful publication, returning from the listener attempts
    /// bounded withdrawal of that boot even on startup or transport errors.
    /// Signal stop and await the result. Dropping the future or crashing cannot
    /// run cleanup. The reservation survives, with no storage or voting rights.
    pub fn for_registration(
        catalog: &FleetCatalog,
        request: FleetRequestIdentity,
        registration: FleetServiceRegistration,
        options: RaftFocaOptions,
    ) -> anyhow::Result<Self> {
        let mut owner = Self::new(
            catalog,
            registration.reservation.spec.node,
            ProposalId::new(request.id)?,
            registration.process,
            options,
        )?;
        owner.registration = Some(Box::new((request, registration)));
        Ok(owner)
    }

    /// Consume an exclusive journal for this reservation. The exact catalog
    /// mutation is synced before publication. After cancellation, failure or
    /// process loss, reopen the same directory before issuing a fresh request.
    pub fn for_durable_registration(
        journal: FleetServiceJournal,
        request: FleetRequestIdentity,
        registration: FleetServiceRegistration,
        options: RaftFocaOptions,
    ) -> anyhow::Result<Self> {
        let catalog = journal.catalog(registration.reservation.spec.node)?;
        let mut owner = Self::for_registration(catalog, request, registration, options)?;
        let startup = owner
            .startup
            .get_mut()
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("listener already used"))?;
        startup.journal = Some(journal);
        Ok(owner)
    }

    /// Attach the independently authenticated application endpoint before
    /// starting a durable registration. Its pin is part of the journaled
    /// publication. Graceful stop drains assignments before withdrawal.
    pub fn with_application(
        mut self,
        application: FleetServiceApplication,
    ) -> anyhow::Result<Self> {
        let (_, registration) = self
            .registration
            .as_deref()
            .ok_or_else(|| anyhow::anyhow!("missing service registration"))?;
        let startup = self
            .startup
            .get_mut()
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("listener already used"))?;
        ensure!(
            startup.journal.is_some() && startup.application.is_none(),
            "one application per durable service registration"
        );
        application.validate(
            registration.address,
            &registration.reservation.spec.server_name,
            startup.options.advertise.certificate,
        )?;
        startup.application = Some(application);
        Ok(self)
    }

    pub(super) fn monitor(&self) -> Monitor {
        self.monitor.clone()
    }

    pub(super) fn process(&self) -> ProcessGeneration {
        self.process
    }

    /// Local observations only. The verification clock belongs to this owner.
    pub fn page(
        &self,
        cursor: Option<&str>,
        limit: usize,
    ) -> anyhow::Result<Option<RaftDiscoveryPage>> {
        self.monitor.page(cursor, limit)
    }

    /// An advisory refresh candidate. Always resolve current authority by ID.
    pub fn next_refresh(&self) -> Option<NodeId> {
        self.hints.lock().pop_first()
    }

    /// Suspend only gossip while preserving publication, availability,
    /// trust polling and application service. Resume verifies the current
    /// credentials and commits a new gossip generation before traffic.
    /// Automatic renewals and resumes share three changes per ten minutes.
    /// A rate-limited resume leaves the service in targeted-only mode.
    pub async fn set_discovery_mode(&self, mode: RaftDiscoveryMode) -> anyhow::Result<()> {
        self.monitor.set_mode(mode).await
    }

    async fn read(
        &self,
        previous: Option<&FleetTrustSnapshot>,
    ) -> Result<Trust, FleetCatalogError> {
        let checked = asyncrt::mono_ms();
        let cut = self.catalog.base_trust(previous, READ).await?;
        self.project(checked, cut, previous).await
    }

    async fn poll_trust(&self, current: &FleetTrustSnapshot) -> Result<Trust, FleetCatalogError> {
        // Charge queueing to the age of the observation, including slow I/O.
        let checked = asyncrt::mono_ms();
        let cut = self.catalog.periodic_service_trust(current, READ).await?;
        self.project(checked, cut, Some(current)).await
    }

    async fn project(
        &self,
        checked: u64,
        mut cut: FleetTrustSnapshot,
        previous: Option<&FleetTrustSnapshot>,
    ) -> Result<Trust, FleetCatalogError> {
        if let Some(old) = previous {
            cut.check_successor(old)?;
        }
        self.catalog
            .project_services(self.local, &mut cut, previous, READ)
            .await?;
        Ok((checked, cut))
    }

    fn check<'a>(
        &self,
        cut: &'a FleetTrustSnapshot,
        options: &RaftFocaOptions,
    ) -> anyhow::Result<&'a str> {
        let record = cut
            .services
            .entries
            .get(&self.local)
            .ok_or_else(|| anyhow::anyhow!("missing discovery service publication"))?;
        ensure!(
            record.boot == self.boot.bytes()
                && record.process == self.process.bytes()
                && record.ad == options.advertise
                && !cut.revoked(record.ad.certificate)
                && !record
                    .application_certificate
                    .is_some_and(|pin| cut.revoked(pin))
                && cut.node(self.local).is_none(),
            "superseded or revoked discovery service"
        );
        Ok(&record.server_name)
    }

    /// Runs on the catalog execution domain. Signal true or close the channel
    /// to stop. An invalid binding stops the owner. Publish a new
    /// boot with a fresh leaf before restarting a retired instance.
    pub async fn run(&self, stop: watch::Receiver<bool>) -> anyhow::Result<()> {
        self.start(None, stop).await
    }

    /// Keep a port bound across publication and startup. The listener must
    /// match the configured local bind address, including the port.
    pub async fn run_bound(
        &self,
        listener: TcpListener,
        stop: watch::Receiver<bool>,
    ) -> anyhow::Result<()> {
        self.start(Some(listener), stop).await
    }

    async fn start(
        &self,
        bound: Option<TcpListener>,
        stop: watch::Receiver<bool>,
    ) -> anyhow::Result<()> {
        let startup = self
            .startup
            .lock()
            .take()
            .ok_or_else(|| anyhow::anyhow!("listener already used"))?;
        // Keep the nested gossip, heartbeat and application futures out of
        // the caller's spawn type. Dropping this future still drops all work.
        let run: futures_util::future::BoxFuture<'_, anyhow::Result<()>> =
            Box::pin(self.run_owned(startup, bound, stop));
        let result = self.catalog.service_domain().run(run).await?;
        self.monitor.phase("stopped");
        self.hints.lock().clear();
        result
    }

    async fn run_owned(
        &self,
        startup: Startup,
        bound: Option<TcpListener>,
        stop: watch::Receiver<bool>,
    ) -> anyhow::Result<()> {
        if *stop.borrow() || stop.has_changed().is_err() {
            return Ok(());
        }
        let Startup {
            options,
            journal,
            application,
        } = startup;
        let listener = match bound {
            Some(socket) => {
                ensure!(
                    socket.local_addr()? == options.bind,
                    "service discovery bind mismatch"
                );
                socket
            }
            None => TcpListener::bind(options.bind).await?,
        };
        let Some((request, registration)) = self.registration.as_deref() else {
            return self.listen(options, listener, None, None, stop).await;
        };
        let signer = self.catalog.heartbeat_signer();
        // A stop cannot cancel an entered publication. Resolve the same
        // journal request first, then retire it without opening traffic.
        if !crate::bucket::CatalogPurpose::Registration
            .during(self.catalog.publish_listener(
                request,
                registration,
                &options,
                journal.as_ref(),
                (
                    application.as_ref().map(FleetServiceApplication::pin),
                    signer.as_ref(),
                ),
                || *stop.borrow() || stop.has_changed().is_err(),
            ))
            .await
            .context("service publication")?
        {
            return Ok(());
        }
        let result = self
            .listen(options, listener, application, signer, stop)
            .await;
        if let Err(error) = crate::bucket::CatalogPurpose::Registration
            .during(
                self.catalog
                    .withdraw_listener(request, self.local, self.boot),
            )
            .await
        {
            let context = match result {
                Ok(()) => "service withdrawal unconfirmed".to_owned(),
                Err(cause) => {
                    format!("service withdrawal unconfirmed after listener error: {cause:#}")
                }
            };
            return Err(anyhow::Error::new(error).context(context));
        }
        if let Some(journal) = journal {
            journal
                .store(None)
                .await
                .context("clear withdrawn service journal")?;
        }
        result
    }

    pub(super) async fn listen(
        &self,
        options: RaftFocaOptions,
        listener: TcpListener,
        application: Option<FleetServiceApplication>,
        signer: Option<ed25519_dalek::SigningKey>,
        mut stop: watch::Receiver<bool>,
    ) -> anyhow::Result<()> {
        if *stop.borrow() || stop.has_changed().is_err() {
            return Ok(());
        }
        // A receipt may refer to a superseded boot. Always reread authority.
        let (mut at, mut first) = self.read(None).await.context("initial service authority")?;
        let name = self.check(&first, &options)?.to_owned();
        asyncrt::timeout(READ, options.preflight(name))
            .await
            .map_err(|_| anyhow::anyhow!("discovery TLS preflight timed out"))??;
        let heartbeat = if self.registration.is_some() {
            Some(
                self.catalog
                    .start_heartbeat(
                        self.local,
                        self.boot,
                        self.process,
                        signer,
                        application
                            .as_ref()
                            .is_some_and(FleetServiceApplication::shares_reads),
                    )
                    .await
                    .context("initial service availability")?,
            )
        } else {
            None
        };
        // Catalog reads and TLS preflight can consume the entire trust
        // window under load. Re-read authority before starting any traffic.
        // The old cut remains the rollback fence, never a source of freshness.
        if asyncrt::mono_ms().saturating_sub(at) >= 5000 {
            let refresh = self.read(Some(&first));
            let (checked, successor) = asyncrt::select! {
                _ = stop.changed() => return Ok(()),
                result = refresh => result?,
            };
            self.check(&successor, &options)?;
            ensure!(
                first.services.entries.get(&self.local)
                    == successor.services.entries.get(&self.local),
                "service publication changed during startup"
            );
            ensure!(
                asyncrt::mono_ms().saturating_sub(checked) < 5000,
                "stale service boot"
            );
            at = checked;
            first = successor;
        }
        let (tx, rx) = watch::channel((at, first.clone()));
        self.monitor
            .attach(self.local, self.catalog.service_domain(), rx.clone());
        let suspended = self.monitor.mode() == RaftDiscoveryMode::TargetedOnly;
        let mut control = self.monitor.control(options.observe_only && !suspended);
        let listener = if suspended {
            drop(listener);
            self.monitor.phase("suspended");
            None
        } else {
            Some(listener)
        };
        let mut owner = Service {
            local: self.local,
            listener,
            options,
            monitor: self.monitor.clone(),
            hints: self.hints.clone(),
            revision: first.revision(),
        };
        let application_stop = stop.clone();
        let gossip = async {
            let mut current = first;
            let mut renewals = Renewals::default();
            let mut suspended = None;
            loop {
                if *stop.borrow() || stop.has_changed().is_err() {
                    return Ok(());
                }
                let seeds = owner.resume_seeds(&mut suspended, &current);
                let turn = asyncrt::select! {
                    result = self.serve(&owner, &mut current, &tx, rx.clone(), stop.clone(), seeds) => Ok(result),
                    request = owner.transport_change(&mut control) => Err(request),
                };
                let result = match turn {
                    Ok(result) => result,
                    Err(request) if request.mode == RaftDiscoveryMode::TargetedOnly => {
                        owner.listener = None;
                        self.hints.lock().clear();
                        self.monitor.policy(request.mode);
                        self.monitor.phase("suspended");
                        let _ = request.reply.send(Ok(()));
                        continue;
                    }
                    Err(request) => {
                        let prepared = async {
                            let now = asyncrt::mono_ms();
                            ensure!(
                                now >= renewals.not_before(now),
                                "discovery renewal rate limited"
                            );
                            let (at, cut) = tx.borrow().clone();
                            ensure!(
                                asyncrt::mono_ms().saturating_sub(at) < 5000
                                    && !cut.disruption_held,
                                "service resume requires fresh authority"
                            );
                            let name = self.check(&cut, &owner.options)?.to_owned();
                            asyncrt::timeout(READ, owner.options.preflight(name))
                                .await
                                .map_err(|_| anyhow::anyhow!("service resume TLS timeout"))??;
                            Ok::<_, anyhow::Error>(TcpListener::bind(owner.options.bind).await?)
                        }
                        .await;
                        let socket = match prepared {
                            Ok(socket) => socket,
                            Err(error) => {
                                let _ = request.reply.send(Err(error));
                                continue;
                            }
                        };
                        self.monitor.phase("renewing");
                        let mut resume = Some((request, socket));
                        let work = self.rejoin(&owner.options, &tx, Renewal::Resume, 0, &mut stop);
                        let Some((at, cut)) = mode::during_renewal(
                            &self.monitor,
                            &mut owner.listener,
                            &mut resume,
                            &mut control,
                            work,
                        )
                        .await?
                        else {
                            return Ok(());
                        };
                        current = cut.clone();
                        tx.send_replace((at, cut));
                        renewals.committed(asyncrt::mono_ms());
                        // A superseding suspension closes the socket but
                        // cannot undo a confirmed generation change.
                        let pending = resume.map(|(request, socket)| {
                            owner.listener = Some(socket);
                            self.monitor.policy(request.mode);
                            request
                        });
                        self.monitor.renewed(Renewal::Resume);
                        if let Some(request) = pending {
                            let _ = request.reply.send(Ok(()));
                        }
                        continue;
                    }
                };
                let cause = match result {
                    Ok(()) => return Ok(()),
                    Err(error) => match error.downcast_ref::<Renewal>() {
                        Some(cause) => *cause,
                        None => return Err(error),
                    },
                };
                self.monitor.phase("renewing");
                self.hints.lock().clear();
                let not_before = renewals.not_before(asyncrt::mono_ms());
                let work = self.rejoin(&owner.options, &tx, cause, not_before, &mut stop);
                let Some((checked, cut)) = mode::during_renewal(
                    &self.monitor,
                    &mut owner.listener,
                    &mut None,
                    &mut control,
                    work,
                )
                .await?
                else {
                    return Ok(());
                };
                current = cut.clone();
                tx.send_replace((checked, cut));
                renewals.committed(asyncrt::mono_ms());
                self.monitor.renewed(cause);
            }
        };
        // Availability continues across a gossip rejoin, including backoff.
        // A failed heartbeat stops the listener. Stop drops the heartbeat
        // before draining handlers and withdrawing the exact boot.
        let gossip = async {
            match heartbeat {
                Some(lease) => asyncrt::select! {
                    result = gossip => result,
                    result = lease.maintain() => result.context("renew service heartbeat"),
                },
                None => gossip.await,
            }
        };
        match application {
            Some(application) => {
                Box::pin(application.run(
                    &self.catalog,
                    self.local,
                    self.boot,
                    self.process,
                    application_stop,
                    Box::pin(gossip),
                ))
                .await
            }
            None => gossip.await,
        }
    }

    async fn serve(
        &self,
        owner: &Service,
        current: &mut FleetTrustSnapshot,
        tx: &watch::Sender<Trust>,
        rx: watch::Receiver<Trust>,
        mut stop: watch::Receiver<bool>,
        resume_seeds: Option<seeds::ResumeSeeds>,
    ) -> anyhow::Result<()> {
        // Other owners need a poll to learn our freshly published identity.
        // Accept authenticated traffic immediately. Delay only unsolicited
        // announcements, once per publication, never on each roster update.
        let announce_after = if self.registration.is_some() {
            let delay = asyncrt::rng("service-discovery-announce")
                .gen_range(POLL_MS..=POLL_MS + POLL_MS / 2);
            asyncrt::mono_ms().saturating_add(delay)
        } else {
            0
        };
        let run = owner.run(rx, stop.clone(), announce_after, resume_seeds);
        let poll = async {
            loop {
                if *stop.borrow() {
                    return Ok(());
                }
                asyncrt::select! {
                    _ = stop.changed() => return Ok(()),
                    _ = asyncrt::sleep(Duration::from_millis(POLL_MS - SERVICE_COLLECT_MS)) => (),
                }
                let (checked, cut) = match self.poll_trust(current).await {
                    Ok(next) => next,
                    Err(
                        FleetCatalogError::Overloaded
                        | FleetCatalogError::Unconfirmed
                        | FleetCatalogError::Storage(_),
                    ) => continue,
                    Err(e) => return Err(anyhow::Error::from(e)),
                };
                self.check(&cut, &owner.options)?;
                *current = cut.clone();
                tx.send_replace((checked, cut));
            }
        };
        asyncrt::select! {
            result = run => result,
            result = poll => result,
        }
    }

    // The retired Foca instance and all its in-flight requests are gone.
    // Keep the bound port and resume only after reading our own committed
    // successor. A newer head alone never resolves a lost response.
    async fn rejoin(
        &self,
        options: &RaftFocaOptions,
        tx: &watch::Sender<Trust>,
        cause: Renewal,
        not_before: u64,
        stop: &mut watch::Receiver<bool>,
    ) -> anyhow::Result<Option<Trust>> {
        let previous = tx.borrow().1.clone();
        let generation = previous
            .services
            .entries
            .get(&self.local)
            .ok_or_else(|| anyhow::anyhow!("missing original service binding"))?
            .generation;
        let successor = generation
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("service generation exhausted"))?;
        let mut rng = asyncrt::rng("service-discovery-rejoin");
        let spread = renewal_spread_ms(
            cause,
            previous.service_count as usize + previous.nodes().len(),
        );
        let initial = if spread == 0 {
            0
        } else {
            rng.gen_range(1000..=spread)
        };
        let now = asyncrt::mono_ms();
        let mut attempt_at = now.saturating_add(initial).max(not_before);
        if spread != 0 {
            tracing::info!(
                event = "service_discovery_renewal_scheduled",
                reason = %cause,
                delay_ms = attempt_at.saturating_sub(now),
                "waiting for the first service generation write"
            );
        }
        let mut pending: Option<FleetTrustSnapshot> = None;
        let mut confirmed = None;
        loop {
            if *stop.borrow() || stop.has_changed().is_err() {
                return Ok(None);
            }
            // Stagger the generation write, never the trust poll. Backoff
            // can outlast the five-second trust window by several minutes.
            let delay = attempt_at.saturating_sub(asyncrt::mono_ms()).min(POLL_MS);
            asyncrt::select! {
                _ = stop.changed()=>return Ok(None),
                _ = asyncrt::sleep(Duration::from_millis(delay))=>(),
            }
            let now = asyncrt::mono_ms();
            let due = now >= attempt_at;
            if due {
                attempt_at = now.saturating_add(if spread == 0 {
                    POLL_MS
                } else {
                    rng.gen_range(1000..=spread)
                });
            }
            let prior = tx.borrow().1.clone();
            let (checked, cut) = match self.read(Some(&prior)).await {
                Ok(next) => next,
                Err(
                    FleetCatalogError::Overloaded
                    | FleetCatalogError::Unconfirmed
                    | FleetCatalogError::Storage(_),
                ) => continue,
                Err(e) => return Err(e.into()),
            };
            self.check(&cut, options)?;
            if asyncrt::mono_ms().saturating_sub(checked) >= 5000 {
                continue;
            }
            let observed = cut.services.entries[&self.local].generation;
            if let Some(revision) = confirmed {
                ensure!(
                    cut.revision() >= revision && observed == successor,
                    "unconfirmed service successor"
                );
                return Ok(Some((checked, cut)));
            }
            if observed == generation {
                // Only a complete read of our unchanged generation can
                // refresh the monitor while the Foca instance is retired.
                tx.send_replace((checked, cut.clone()));
                if !due || cut.disruption_held {
                    continue;
                }
                // An intervening commit still carrying the old generation
                // proves an earlier CAS could no longer win at that revision.
                pending = Some(cut);
            } else {
                ensure!(observed == successor, "unexpected service generation");
                ensure!(pending.is_some(), "foreign service successor");
                if !due {
                    continue;
                }
            }
            let request = pending
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("foreign service successor"))?;
            match self
                .catalog
                .renew_service(
                    request,
                    self.local,
                    options,
                    || *stop.borrow() || stop.has_changed().is_err(),
                    READ,
                )
                .await
            {
                Ok(at) => {
                    confirmed = Some(at);
                    attempt_at = 0;
                }
                Err(FleetCatalogError::Conflict) if observed == generation => (),
                Err(
                    FleetCatalogError::Overloaded
                    | FleetCatalogError::Unconfirmed
                    | FleetCatalogError::Storage(_),
                ) => (),
                Err(e) => return Err(e.into()),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::discovery::service_owner_tests as fixture;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn renewal_backoff_polls_trust_and_rejects_revocation_before_the_next_write(
    ) -> anyhow::Result<()> {
        let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
        let (catalog, mut cut) = fixture::setup(&domain, 1).await?;
        let socket = TcpListener::bind("127.0.0.1:0").await?;
        let options = fixture::options(&fixture::issuer()?, socket.local_addr()?)?;
        let (reg, boot) = fixture::publish(&catalog, &mut cut, 1, &options).await?;
        let node = reg.reservation.spec.node;
        let listener =
            FleetDiscoveryListener::new(&catalog, node, boot, reg.process, options.clone())?;
        let result = domain
            .run(async {
                let (tx, mut rx) = watch::channel(listener.read(None).await?);
                let (_end, mut stop) = watch::channel(false);
                let hold = asyncrt::mono_ms() + 60_000;
                let rejoin = listener.rejoin(&options, &tx, Renewal::Defunct, hold, &mut stop);
                let observe = async {
                    asyncrt::sleep(Duration::from_millis(5_500)).await;
                    let (at, trust) = rx.borrow_and_update().clone();
                    ensure!(
                        asyncrt::mono_ms() - at < 5000,
                        "trust expired during backoff"
                    );
                    ensure!(trust.revision() == cut.revision());
                    ensure!(trust.services.entries[&node].generation.get() == 1);
                    let request = fixture::request(&cut, 3);
                    catalog
                        .revoke_discovery_certificate(
                            &cut,
                            &request,
                            options.advertise.certificate,
                            READ,
                        )
                        .await?;
                    Ok::<_, anyhow::Error>(())
                };
                let mut rejoin = Box::pin(rejoin);
                asyncrt::select! {
                    result = &mut rejoin => {
                        result?;
                        anyhow::bail!("rejoined before release")
                    },
                    ready = observe => ready?,
                }
                let rejection = asyncrt::timeout(READ, rejoin).await?;
                ensure!(
                    matches!(rejection, Err(e) if e.to_string().contains("superseded or revoked"))
                );
                ensure!(catalog.read(READ).await?.revision() == cut.revision() + 1);
                Ok::<_, anyhow::Error>(())
            })
            .await?;
        domain.shutdown().await;
        result
    }
}
