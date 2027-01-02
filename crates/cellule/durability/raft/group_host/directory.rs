// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One bounded physical-node discovery owner, joined by the shared SDK service.
//! Endpoints and rooted membership are independent of current-term Raft authority.
use super::*;
use crate::application::consensus::group_client::ControlServiceKind;
use crate::raft::discovery;
use crate::raft::hosting::RaftCellsOperator;
use crate::raft::{
    catalog::{NodeRegistration, NodeView},
    fleet_catalog::{FleetHostAuthorization, FleetTrustReader, FleetTrustSnapshot},
    host::RaftNodeDirectoryOptions,
    storage::ReplicaLog,
    transport::RaftTransport,
    transport_options::RaftPeerNode,
};
use rand::RngCore;
use std::{collections::BTreeMap, time::Duration};
use tokio::sync::watch;

#[derive(Clone)]
enum Trusted {
    Configured(RaftPeerNode),
    Enrolled(Box<FleetHostAuthorization>),
}

pub(super) struct Directory {
    options: RaftNodeDirectoryOptions,
    registrations: Vec<NodeRegistration>,
    published: BTreeMap<cellule_logic::consensus::ClusterId, NodeView>,
    trusted: Vec<Trusted>,
    reader: Option<FleetTrustReader>,
    rooted: Option<FleetTrustSnapshot>,
    targeted: bool,
    foca: Option<discovery::Service>,
    hints: discovery::Queue,
    safety: Option<watch::Receiver<discovery::Trust>>,
    reservation: usize,
    checked: u64,
    cursor: usize,
    own_revision: u64,
    routers: Option<super::router_directory::RouterDirectory>,
}

pub(super) fn remaining(log: &ReplicaLog, deadline: u64) -> anyhow::Result<Duration> {
    let ms = deadline
        .checked_sub(log.domain().mono_ms()?)
        .filter(|ms| *ms > 0)
        .ok_or_else(|| anyhow::anyhow!("node directory original deadline"))?;
    Ok(Duration::from_millis(ms))
}

fn trusted(trust: &FleetTrustSnapshot) -> Vec<Trusted> {
    trust
        .nodes()
        .iter()
        .filter(|n| n.permits_transport())
        .cloned()
        .map(|node| Trusted::Enrolled(Box::new(node)))
        .collect()
}

fn endpoint_failure(
    error: crate::raft::transport::TransportError,
) -> crate::raft::completion::RuntimeError {
    use crate::raft::{completion::RuntimeError, transport::TransportError};
    match error {
        TransportError::Runtime(error) => error,
        TransportError::Overloaded => RuntimeError::Overloaded,
        TransportError::Closed => RuntimeError::Closed,
        TransportError::Timeout => RuntimeError::DeadlineExceeded,
        _ => RuntimeError::NotReady,
    }
}

pub(super) async fn prepare(
    prepared: &mut Prepared,
    options: &mut crate::raft::host::RaftHostOptions,
    log: &ReplicaLog,
    transport: &RaftTransport,
) -> anyhow::Result<Option<Directory>> {
    let Some(settings) = options.node_directory.clone() else {
        return Ok(None);
    };
    let local = log.limits();
    let mut peers: BTreeMap<_, _> = prepared
        .peers
        .iter()
        .cloned()
        .map(|p| (p.node, p))
        .collect();
    let own = peers
        .get(&local.node)
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("node directory requires an explicit self endpoint"))?;
    anyhow::ensure!(
        own.disk == local.disk
            && own.process == local.process
            && own.label == transport.local_label(),
        "directory self endpoint disagrees with engine owner"
    );
    for peer in peers.values() {
        peer.validate_endpoint()?;
    }
    if let Some(managed) = &options.managed {
        // Check the rooted descriptor before either a permanent storage pin or
        // a boot CAS. Advertised addresses may differ from local bind addresses.
        managed.authorization.check_boot_endpoint(&own)?;
        if let Some(foca) = &options.foca {
            crate::asyncrt::timeout(
                Duration::from_millis(settings.timeout_ms),
                foca.preflight(managed.authorization.server_name().to_owned()),
            )
            .await
            .map_err(|_| anyhow::anyhow!("discovery boot preflight deadline"))??;
        }
    }
    let deadline = log
        .domain()
        .mono_ms()?
        .checked_add(settings.timeout_ms)
        .ok_or_else(|| anyhow::anyhow!("directory deadline overflow"))?;
    let mut namespaces = BTreeMap::new();
    for ns in &prepared.namespaces {
        namespaces
            .entry(ns.directory.namespace_config().cluster)
            .or_insert_with(|| ns.directory.namespace().clone());
    }
    let mut registrations = Vec::new();
    for namespace in namespaces.into_values() {
        registrations.push(
            namespace
                .register_node_storage(log, remaining(log, deadline)?)
                .await?,
        );
    }
    let targeted = options.targeted_directory;
    let discovery = options.foca.as_ref().map(|f| f.advertise);
    let listener = match options.foca.clone() {
        Some(config) => Some((tokio::net::TcpListener::bind(config.bind).await?, config)),
        None => None,
    };
    let checked = log.domain().mono_ms()?;
    let dependencies = targeted
        .then(|| super::registration::endpoint_dependencies(prepared, log))
        .transpose()?;
    let mut rooted = None;
    let mut reader = None;
    // Bind once for the complete host, before publishing any process endpoint or
    // attaching a group. The engine update must actually sync before admission.
    if let Some(managed) = options.managed.as_mut() {
        let mut id = [0; 16];
        crate::asyncrt::rng("fleet-host-boot").fill_bytes(&mut id);
        let id = cellule_logic::consensus::ProposalId::new(id)?;
        let join_key = crate::asyncrt::services()
            .peer_probe_signer()?
            .public_key_bytes();
        let host = &managed.authorization;
        let (bound, update) =
            if host.state() == crate::raft::fleet_catalog::FleetNodeState::RestartPending {
                host.bind_restart_boot(
                    log,
                    id,
                    join_key,
                    discovery,
                    deadline,
                    remaining(log, deadline)?,
                )
                .await?
            } else {
                let bound = host
                    .bind_boot(
                        log.storage_instance()?,
                        local.process,
                        id,
                        join_key,
                        discovery,
                        remaining(log, deadline)?,
                    )
                    .await?;
                let update = crate::raft::fleet_stop::LifecycleUpdate::Boot {
                    boot: bound.boot_binding()?,
                    deadline,
                };
                (bound, update)
            };
        log.update_lifecycle(update).await?;
        remaining(log, deadline)?;
        managed.authorization = bound;
        if let Some(selector) = log.lifecycle_guard()?.and_then(|g| g.quiescing().cloned()) {
            crate::asyncrt::services()
                .raft_lifecycle()
                .install_startup_maintenance(&selector)?;
        }
        let trust = managed
            .authorization
            .trust_snapshot(remaining(log, deadline)?)
            .await?;
        require_local(&trust, log)?;
        anyhow::ensure!(
            targeted || trust.nodes().len() <= transport.peer_limit(),
            "fleet exceeds transport peer bound"
        );
        prepared.isolated_peers = Some(
            managed
                .authorization
                .verified_transport_exclusions(&trust, remaining(log, deadline)?)
                .await?,
        );
        transport.install_fleet_trust(trust.clone())?;
        reader = Some(managed.authorization.trust_reader());
        rooted = Some(trust);
    }
    let mut own_revision = 0;
    let mut published = BTreeMap::new();
    for registration in &registrations {
        let view = registration
            .publication(own.clone(), remaining(log, deadline)?)
            .await?
            .publish(remaining(log, deadline)?)
            .await?;
        own_revision = own_revision.max(view.revision());
        transport.accept_node_view(view.clone(), &own)?;
        if targeted && rooted.is_some() {
            published.insert(registration.cluster(), view);
        }
        if let Some(trust) = &rooted {
            for node in trust.nodes().iter().filter(|n| {
                n.node() != local.node
                    && n.permits_transport()
                    && dependencies
                        .as_ref()
                        .is_none_or(|set| set.contains(&n.node()))
            }) {
                if let Some(view) = registration
                    .observe_fleet_node(node, remaining(log, deadline)?)
                    .await?
                {
                    let peer = view.peer().clone();
                    transport.accept_node_view(view, &peer)?;
                    peers.insert(peer.node, peer);
                }
            }
        }
    }
    let selected = rooted.as_ref().map_or_else(
        || peers.values().cloned().map(Trusted::Configured).collect(),
        trusted,
    );
    let routers = reader.as_ref().and_then(|_| {
        super::router_directory::RouterDirectory::new(
            prepared
                .namespaces
                .iter()
                .map(|namespace| namespace.directory.clone()),
            transport.cell_query_route_limit(),
        )
    });
    prepared.peers = peers.into_values().collect();
    let hints = discovery::Queue::default();
    let foca = listener.map(|(listener, options)| discovery::Service {
        monitor: Default::default(),
        listener: Some(listener),
        options,
        local: local.node,
        revision: own_revision,
        hints: hints.clone(),
    });
    Ok(Some(Directory {
        reservation: options.directory_reservation(),
        checked,
        foca,
        hints,
        safety: None,
        options: settings,
        registrations,
        published,
        trusted: selected,
        reader,
        rooted,
        targeted,
        cursor: 0,
        own_revision,
        routers,
    }))
}

pub(crate) fn require_local(trust: &FleetTrustSnapshot, log: &ReplicaLog) -> anyhow::Result<()> {
    let limits = log.limits();
    let boot = log
        .lifecycle_guard()?
        .ok_or_else(|| anyhow::anyhow!("missing synced managed boot"))?
        .boot;
    let host = trust
        .node(limits.node)
        .ok_or_else(|| anyhow::anyhow!("local node removed from fleet"))?;
    anyhow::ensure!(
        host.permits_transport()
            && host.boot_binding()? == boot
            && boot.disk == limits.disk.bytes()
            && boot.process == limits.process.bytes()
            && boot.engine == log.storage_instance()?.bytes(),
        "local fleet boot superseded"
    );
    Ok(())
}

// Independent of endpoint queues, dial deadlines and application traffic.
// Only a complete pin/head read and successful installation renew freshness.
async fn safety_poll(
    log: &ReplicaLog,
    transport: &RaftTransport,
    reader: FleetTrustReader,
    updates: watch::Sender<discovery::Trust>,
    mut stop: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    use crate::raft::fleet_catalog::FleetCatalogError;
    let mut current = updates.borrow().1.clone();
    let mut initial = true;
    let mut last_complete = None;
    while !*stop.borrow() {
        let at = log.domain().mono_ms()?;
        let timeout = Duration::from_secs(5);
        let result = if initial {
            initial = false;
            reader.refresh(Some(&current), timeout).await.map(Some)
        } else if last_complete.take() == Some(at / 1000) {
            // Every slot still reads the mutable authority. Verify the
            // immutable creation pin once per second, on change or after
            // any failed poll. Only a complete cut advances the watch.
            reader.probe(&current, timeout).await
        } else {
            reader.poll(&current, timeout).await.map(Some)
        };
        match result {
            Ok(None) => {
                require_local(&current, log)?;
                last_complete = Some(at / 1000);
            }
            Ok(Some(trust)) => {
                require_local(&trust, log)?;
                current = transport.install_refreshed_fleet_trust(trust)?;
                require_local(&current, log)?;
                updates.send_replace((at, current.clone()));
                last_complete = Some(at / 1000);
            }
            Err(error @ (FleetCatalogError::Conflict | FleetCatalogError::Corrupt(_))) => {
                return Err(error.into())
            }
            Err(error) => tracing::debug!(%error, "targeted trust check unavailable"),
        }
        crate::asyncrt::select! {
            _ = stop.changed() => break,
            _ = crate::asyncrt::sleep(reader.next_poll_delay()?) => (),
        }
    }
    Ok(())
}

impl Directory {
    fn fresh(&self) -> bool {
        self.safety.as_ref().is_none_or(|s| {
            s.has_changed().is_ok() && crate::asyncrt::mono_ms().saturating_sub(s.borrow().0) < 5000
        })
    }

    pub(super) fn start(
        mut self,
        service: &RaftCells,
        log: ReplicaLog,
        transport: RaftTransport,
    ) -> anyhow::Result<()> {
        let lease =
            service.register_control_service(ControlServiceKind::Directory, self.reservation)?;
        let mut foca = self.foca.take();
        let monitor = if self.targeted {
            let trust = self
                .rooted
                .clone()
                .context("targeted discovery requires initial trust")?;
            let reader = self
                .reader
                .as_ref()
                .context("missing trust reader")?
                .independent();
            let (tx, rx) = watch::channel((self.checked, trust));
            if let Some(owner) = &mut foca {
                owner.monitor = service.discovery_monitor();
                owner.monitor.attach(owner.local, log.domain(), rx.clone());
            }
            self.safety = Some(rx);
            Some((tx, reader))
        } else {
            None
        };
        let mut stop = lease.stop_receiver();
        let mut requests = service.bind_router_refresh()?;
        let observer = service.internal_observer();
        log.domain().spawn_cleanup(async move {
            let _lease = lease;
            let check_stop = stop.clone();
            let gossip_stop = stop.clone();
            let updates = self.safety.clone();
            let renewal = self.reader.as_ref().map(FleetTrustReader::independent);
            let safety = async {
                if let Some((tx, reader)) = monitor {
                    if let Err(error) = safety_poll(&log, &transport, reader, tx, check_stop).await {
                        tracing::warn!(%error, "independent directory check fenced local owner");
                        drop(RaftCellsOperator::new(&observer).close());
                    }
                }
            };
            let gossip = async {
                if let (Some(owner), Some(trust),Some(reader)) = (foca, updates,renewal) {
                    let observed=owner.monitor.clone();
                    if let Err(error) = owner.supervise(reader,trust,gossip_stop,|cut|require_local(cut,&log)).await {
                        observed.phase("stopped");
                        tracing::warn!(%error, "Foca stopped, continuing targeted discovery");
                    }
                }
            };
            let endpoints = async {
                let mut directory = self;
                loop {
                    if *stop.borrow() { break; }
                    // Entered discovery work is retained until its original bounded
                    // operation finishes. Shutdown never drops it at a select edge.
                    if let Err(error) = directory.refresh(&log, &transport, &observer, None).await {
                        tracing::debug!(%error, "shared node directory fenced local owner");
                        drop(RaftCellsOperator::new(&observer).close()); // requests independently owned joined closure
                        break;
                    }
                    let sleep = crate::asyncrt::sleep(Duration::from_millis(directory.options.poll_ms));
                    tokio::pin!(sleep);
                    loop {
                        if *stop.borrow() { break; }
                        crate::asyncrt::select! {
                            _ = stop.changed() => break,
                            _ = &mut sleep => break,
                            Some(request) = requests.recv() => {
                                match request {
                                    super::RouterRefreshRequest::Track { history, _memory } => {
                                        if let Some(routers) = &mut directory.routers {
                                            if let Err(error) = routers.track_hint(&transport, history) {
                                                tracing::debug!(?history, %error, "router hint tracking deferred");
                                            }
                                        }
                                    }
                                    super::RouterRefreshRequest::Observe { owner } => {
                                        let target = owner.target();
                                        let deadline = owner.deadline();
                                        // A dropped caller cannot cancel entered discovery;
                                        // retain its reservation through the original deadline.
                                        let result = match target {
                                            super::RouterRefreshTarget::Membership(history) => Box::pin(directory.refresh_target(&log, &transport, &observer, history, deadline)).await,
                                            super::RouterRefreshTarget::Endpoint { cluster, node } => Box::pin(directory.refresh_endpoint(&log, &transport, &observer, cluster, node, deadline)).await,
                                        };
                                        owner.complete(result);
                                    }
                                }
                            }
                        }
                    }
                }
                // Retire every queued reservation and notify its waiters before
                // releasing the directory service lease observed by joined close.
                requests.close();
                while requests.try_recv().is_ok() {}
            };
            futures_util::join!(safety, gossip, endpoints);
        })?.detach();
        Ok(())
    }

    async fn refresh_target(
        &mut self,
        log: &ReplicaLog,
        transport: &RaftTransport,
        observer: &RaftCells,
        history: GroupHistory,
        deadline: u64,
    ) -> Result<super::RouterRefreshOutcome, crate::raft::completion::RuntimeError> {
        use crate::raft::completion::RuntimeError;
        remaining(log, deadline).map_err(|_| RuntimeError::DeadlineExceeded)?;
        let refreshed = if self.targeted {
            self.refresh_trust(log, transport, deadline).await
        } else {
            self.refresh(log, transport, observer, Some(deadline)).await
        };
        if let Err(error) = refreshed {
            tracing::debug!(%error, "targeted directory refresh fenced local owner");
            drop(RaftCellsOperator::new(observer).close());
            return Err(RuntimeError::Closed);
        }
        if !self.fresh() {
            return Err(RuntimeError::NotReady);
        }
        let (Some(routers), Some(reader), Some(trust)) =
            (&mut self.routers, &self.reader, &self.rooted)
        else {
            return Err(RuntimeError::NotReady);
        };
        transport
            .seed_control_until(deadline, async {
                Ok(Box::pin(routers.refresh_target(
                    log,
                    transport,
                    observer,
                    reader,
                    trust,
                    super::router_directory::TargetRefresh {
                        registrations: &self.registrations,
                        history,
                        deadline,
                    },
                ))
                .await)
            })
            .await
            .map_err(|error| {
                tracing::debug!(?history, %error, "targeted router discovery admission refused");
                RuntimeError::NotReady
            })?
            .map_err(|error| {
                tracing::debug!(?history, %error, "targeted router discovery unavailable");
                RuntimeError::NotReady
            })
    }

    async fn refresh_endpoint(
        &mut self,
        log: &ReplicaLog,
        transport: &RaftTransport,
        observer: &RaftCells,
        cluster: cellule_logic::consensus::ClusterId,
        node: cellule_logic::consensus::NodeId,
        deadline: u64,
    ) -> Result<super::RouterRefreshOutcome, crate::raft::completion::RuntimeError> {
        use crate::raft::completion::RuntimeError;
        remaining(log, deadline).map_err(|_| RuntimeError::DeadlineExceeded)?;
        if node == log.limits().node {
            return Err(RuntimeError::NotReady);
        }
        let deadline = deadline.min(
            log.domain()
                .mono_ms()
                .map_err(|_| RuntimeError::Closed)?
                .checked_add(self.options.timeout_ms)
                .ok_or_else(|| RuntimeError::Invalid("endpoint refresh deadline".into()))?,
        );
        if let Err(error) = self.refresh_trust(log, transport, deadline).await {
            tracing::debug!(%error, "targeted endpoint refresh fenced local owner");
            drop(RaftCellsOperator::new(observer).close());
            return Err(RuntimeError::Closed);
        }
        if !self.fresh() {
            return Err(RuntimeError::NotReady);
        }
        let trusted = self
            .trusted
            .iter()
            .find(|trusted| match trusted {
                Trusted::Configured(peer) => peer.node == node,
                Trusted::Enrolled(host) => host.node() == node && host.cluster() == cluster,
            })
            .cloned()
            .ok_or(RuntimeError::NotReady)?;
        for registration in self
            .registrations
            .iter()
            .filter(|registration| registration.cluster() == cluster)
        {
            // No group/range directory or quorum membership observation belongs
            // to endpoint repair. The verified current node view alone changes
            // physical routes; destination admission still checks all authority.
            let view = transport
                .seed_control_until(deadline, async {
                    let timeout = remaining(log, deadline)
                        .map_err(|_| crate::raft::transport::TransportError::Timeout)?;
                    Ok(match &trusted {
                        Trusted::Configured(peer) => registration.observe_node(peer, timeout).await,
                        Trusted::Enrolled(host) => {
                            registration.observe_fleet_node(host, timeout).await
                        }
                    })
                })
                .await
                .map_err(endpoint_failure)?
                .map_err(|error| match error {
                    crate::raft::catalog::CatalogError::Runtime(error) => error,
                    crate::raft::catalog::CatalogError::Log(error) => RuntimeError::Storage(error),
                    _ => RuntimeError::NotReady,
                })?;
            if !self.fresh() {
                return Err(RuntimeError::NotReady);
            }
            let Some(view) = view else {
                continue;
            };
            let peer = view.peer().clone();
            let expected = match &trusted {
                Trusted::Configured(peer) => peer,
                Trusted::Enrolled(_) => &peer,
            };
            transport
                .accept_node_view(view, expected)
                .map_err(endpoint_failure)?;
            return Ok(super::RouterRefreshOutcome::Current);
        }
        Err(RuntimeError::NotReady)
    }

    async fn refresh_trust(
        &mut self,
        log: &ReplicaLog,
        transport: &RaftTransport,
        deadline: u64,
    ) -> anyhow::Result<()> {
        if let Some(safety) = &self.safety {
            let trust = safety.borrow().1.clone();
            require_local(&trust, log)?;
            if self
                .rooted
                .as_ref()
                .is_none_or(|old| !std::ptr::eq(old.nodes(), trust.nodes()))
            {
                self.trusted = trusted(&trust);
            }
            self.rooted = Some(trust);
            return Ok(());
        }
        if let Some(reader) = &self.reader {
            let result = transport
                .seed_control_until(deadline, async {
                    let timeout = remaining(log, deadline)
                        .map_err(|_| crate::raft::transport::TransportError::Timeout)?;
                    Ok(reader.refresh(self.rooted.as_ref(), timeout).await)
                })
                .await;
            match result {
                Ok(Ok(trust)) => {
                    require_local(&trust, log)?;
                    let trust = transport.install_refreshed_fleet_trust(trust)?;
                    require_local(&trust, log)?;
                    self.trusted = trusted(&trust);
                    self.rooted = Some(trust);
                }
                // Missing metadata is not revocation or loss of a live quorum.
                Ok(Err(
                    error @ (crate::raft::fleet_catalog::FleetCatalogError::Conflict
                    | crate::raft::fleet_catalog::FleetCatalogError::Corrupt(_)),
                )) => return Err(error.into()),
                Ok(Err(error)) => tracing::debug!(%error, "fleet trust read unavailable"),
                Err(error) => tracing::debug!(%error, "fleet trust read refused"),
            }
        }
        Ok(())
    }

    async fn refresh(
        &mut self,
        log: &ReplicaLog,
        transport: &RaftTransport,
        observer: &RaftCells,
        original_deadline: Option<u64>,
    ) -> anyhow::Result<()> {
        let deadline = log
            .domain()
            .mono_ms()?
            .checked_add(self.options.timeout_ms)
            .ok_or_else(|| anyhow::anyhow!("directory deadline overflow"))?;
        let deadline = original_deadline.map_or(deadline, |original| original.min(deadline));
        self.refresh_trust(log, transport, deadline).await?;
        if !self.fresh() {
            return Ok(());
        }
        let targets = self
            .targeted
            .then(|| transport.directory_targets())
            .transpose()?;
        let selected: Vec<_> = self
            .trusted
            .iter()
            .filter(|entry| match entry {
                Trusted::Configured(_) => true,
                Trusted::Enrolled(host) => targets
                    .as_ref()
                    .is_none_or(|set| set.contains(&host.node())),
            })
            .collect();
        let total = self
            .registrations
            .len()
            .checked_mul(selected.len())
            .ok_or_else(|| anyhow::anyhow!("directory inventory overflow"))?;
        if total == 0 {
            return Ok(());
        }
        let mut batch = Vec::new();
        for _ in 0..self.options.batch_nodes.min(total) {
            self.cursor %= total;
            batch.push((
                self.registrations[self.cursor / selected.len()].clone(),
                (*selected[self.cursor % selected.len()]).clone(),
            ));
            self.cursor = (self.cursor + 1) % total;
        }
        // One slot can favor a hint. Never trade away the rotating lane.
        if self.targeted && batch.len() >= 2 {
            let hints = std::mem::take(&mut *self.hints.lock());
            if let Some(Trusted::Enrolled(host)) = selected.into_iter().find(|t| {
                matches!(t, Trusted::Enrolled(h) if hints.contains(&h.node())
                    && !batch.iter().any(|(_, b)| matches!(b, Trusted::Enrolled(p) if p.node() == h.node())))
            }) {
                // Return the displaced position to the next pass.
                self.cursor = (self.cursor + total - 1) % total;
                batch.pop();
                batch.push((self.registrations[0].clone(), Trusted::Enrolled(host.clone())));
            }
        }
        // A timer can rule out local supersession by comparing the exact
        // startup publication. This check cannot install or refresh a route.
        let published = original_deadline.is_none().then_some(&self.published);
        let results = futures_util::future::join_all(batch.into_iter().map(
            |(registration, trusted)| async move {
                let result = transport
                    .seed_control_until(deadline, async {
                        let timeout = remaining(log, deadline)
                            .map_err(|_| crate::raft::transport::TransportError::Timeout)?;
                        Ok(match &trusted {
                            Trusted::Configured(peer) => {
                                registration.observe_node(peer, timeout).await
                            }
                            Trusted::Enrolled(node) => {
                                if let Some(own) = published
                                    .and_then(|views| views.get(&registration.cluster()))
                                    .filter(|view| {
                                        node.matches_peer(view.peer())
                                            && node.storage_instance()
                                                == Some(view.storage_instance())
                                    })
                                {
                                    match registration.local_view_unchanged(own, timeout).await {
                                        Ok(true) => return Ok(Ok(None)),
                                        Err(error) => return Ok(Err(error)),
                                        Ok(false) => (),
                                    }
                                }
                                let timeout = remaining(log, deadline)
                                    .map_err(|_| crate::raft::transport::TransportError::Timeout)?;
                                registration.observe_fleet_node(node, timeout).await
                            }
                        })
                    })
                    .await;
                (trusted, result)
            },
        ))
        .await;
        if !self.fresh() {
            return Ok(());
        }
        for (trusted, result) in results {
            let view = match result {
                Ok(Ok(Some(view))) => view,
                Ok(Ok(None)) => continue,
                Ok(Err(error)) => {
                    tracing::debug!(%error, "node view unavailable");
                    continue;
                }
                Err(error) => {
                    tracing::debug!(%error, "node discovery refused");
                    continue;
                }
            };
            let peer = view.peer().clone();
            let local = log.limits();
            anyhow::ensure!(
                peer.node != local.node
                    || (view.storage_instance() == log.storage_instance()?
                        && !(peer.process != local.process && view.revision() > self.own_revision)),
                "local process view superseded"
            );
            let expected = match &trusted {
                Trusted::Configured(p) => p,
                Trusted::Enrolled(_) => &peer,
            };
            if let Err(error) = transport.accept_node_view(view, expected) {
                tracing::debug!(%error, "node process refresh refused");
            }
        }
        if let (Some(routers), Some(reader), Some(trust)) =
            (&mut self.routers, &self.reader, &self.rooted)
        {
            match transport
                .seed_control_until(deadline, async {
                    Ok(
                        Box::pin(
                            routers.refresh(log, transport, observer, reader, trust, deadline),
                        )
                        .await,
                    )
                })
                .await
            {
                Ok(Ok(())) => (),
                Ok(Err(error)) => tracing::debug!(%error, "router membership refresh unavailable"),
                Err(error) => tracing::debug!(%error, "router discovery refused"),
            }
        }
        Ok(())
    }
}
