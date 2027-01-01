// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Physical group routing on the existing node transport's queues and sockets.
use super::*;
use crate::raft::cache::GroupLog;
use crate::raft::catalog::{InitialMember, NodeView};
use crate::raft::cell_groups::{CellGroupQuorumMembership, CellGroupRuntime, PeerSender};
use crate::raft::group_host::{RouterRefreshClient, RouterRefreshKey};
use crate::raft::member_state::{members, JoiningMember};
use cellule_logic::consensus::{DiskLineage, EngineInstanceId, MemberId, NodeIdentity};
use std::sync::{MutexGuard, Weak};

type PhysicalRoute = GroupRoute<GroupHistory>;
type PhysicalPeer = RaftPeer<GroupHistory>;

pub(super) fn joined_physical_peer(
    history: GroupHistory,
    joined: &JoiningMember,
    view: &NodeView,
) -> Option<PhysicalPeer> {
    let node = view.peer();
    if view.cluster() != history.cluster || node.node != joined.node || node.disk != joined.disk {
        return None;
    }
    Some(RaftPeer {
        replica: ReplicaIdentity {
            scope: history,
            member: joined.member,
            node: joined.node,
            disk: joined.disk,
            process: node.process,
        },
        label: node.label.clone(),
        server_name: node.server_name.clone(),
        control_address: node.control_address,
        data_address: node.data_address,
        query_address: node.query_address,
    })
}

fn endpoint_request(
    registry: &Registry,
    view: &PhysicalRoute,
    node: NodeId,
) -> Result<(RouterRefreshClient, RouterRefreshKey), RuntimeError> {
    let peer = view
        .peers
        .iter()
        .find(|peer| peer.replica.node == node)
        .ok_or(RuntimeError::NotFound)?;
    let observation = registry
        .node_views
        .get(&node)
        .map(|view| (view.storage_instance(), view.revision()));
    let key = RouterRefreshKey::endpoint(
        view.scope.cluster,
        NodeIdentity {
            node,
            disk: peer.replica.disk,
            process: peer.replica.process,
        },
        observation,
    );
    let client = registry
        .router_refresh
        .clone()
        .ok_or(RuntimeError::NotFound)?;
    Ok((client, key))
}

pub(super) struct SendRoute {
    pub(super) route: Arc<PhysicalRoute>,
    pub(super) peer: PhysicalPeer,
}

pub(super) fn permitted(
    group: &GroupLog<GroupHistory>,
    peers: &[&ReplicaIdentity<GroupHistory>],
) -> Result<(), TransportError> {
    let cache = group
        .read()
        .map_err(|e| TransportError::Runtime(e.into()))?;
    let conf = &cache.conf_state;
    for peer in peers {
        if !cache.membership.permits_group(peer)
            || !conf
                .voters
                .iter()
                .chain(&conf.voters_outgoing)
                .chain(&conf.learners)
                .chain(&conf.learners_next)
                .any(|member| *member == peer.member.get())
        {
            return Err(TransportError::StalePeer);
        }
    }
    Ok(())
}

/// The exact routing and standby observations stamped on one local proposal.
#[derive(Clone, Debug)]
pub(crate) struct UnmanagedStandby {
    pub(crate) history: GroupHistory,
    pub(crate) identity: NodeIdentity,
    pub(crate) engine: EngineInstanceId,
    pub(crate) revision: u64,
    route: Weak<PhysicalRoute>,
    local_engine: EngineInstanceId,
    pub(crate) learner: Option<MemberId>,
}

/// The queued repair retains the registry lock capability of its exact
/// transport. Its mailbox need not carry the transport's runtime types.
pub(crate) trait UnmanagedRepairTransport: Send + Sync {
    fn lock_unmanaged_repair(
        &self,
        expected: Option<&UnmanagedStandby>,
    ) -> Result<UnmanagedRepairGuard<'_>, RuntimeError>;
}

/// Holds the accepted routing view until a synchronous append returns.
pub(crate) struct UnmanagedRepairGuard<'a> {
    _registry: MutexGuard<'a, Registry>,
}

impl UnmanagedRepairTransport for RaftTransport {
    fn lock_unmanaged_repair(
        &self,
        expected: Option<&UnmanagedStandby>,
    ) -> Result<UnmanagedRepairGuard<'_>, RuntimeError> {
        let registry = self.unmanaged_repair_registry(expected)?;
        Ok(UnmanagedRepairGuard {
            _registry: registry,
        })
    }
}

fn unmanaged_replacement_view<'a>(
    registry: &'a Registry,
    route: &PhysicalRoute,
    engine: EngineInstanceId,
    node: NodeId,
    disk: DiskLineage,
    learner: Option<MemberId>,
) -> Result<&'a NodeView, RuntimeError> {
    let mut existing = route
        .peers
        .iter()
        .filter(|peer| Some(peer.replica.member) != learner);
    if existing
        .clone()
        .any(|peer| peer.replica.node == node || peer.replica.disk == disk)
    {
        return Err(RuntimeError::Invalid(
            "replacement reuses a roster node or disk".into(),
        ));
    }
    let standby = registry
        .node_views
        .get(&node)
        .ok_or(RuntimeError::NotReady)?;
    if standby.cluster() != route.scope.cluster
        || standby.peer().node != node
        || standby.peer().disk != disk
    {
        return Err(RuntimeError::Invalid(
            "unmanaged replacement standby identity".into(),
        ));
    }
    if let Some(member) = learner {
        if route
            .peers
            .iter()
            .find(|peer| peer.replica.member == member)
            .is_none_or(|peer| !standby.peer().same_host(peer))
        {
            return Err(RuntimeError::StaleCompletion);
        }
    }
    if existing
        .clone()
        .any(|peer| peer.replica.process == standby.peer().process)
    {
        return Err(RuntimeError::Invalid(
            "replacement reuses a roster process".into(),
        ));
    }
    if standby.storage_instance() == engine
        || existing.any(|peer| {
            registry
                .node_views
                .get(&peer.replica.node)
                .is_some_and(|view| {
                    view.cluster() == route.scope.cluster
                        && view.storage_instance() == standby.storage_instance()
                })
        })
    {
        return Err(RuntimeError::Invalid(
            "replacement reuses a roster engine".into(),
        ));
    }
    Ok(standby)
}

impl RaftTransport {
    pub(crate) fn unmanaged_replacement_endpoints(
        &self,
        observed: &CellGroupQuorumMembership,
        replacement: &JoiningMember,
    ) -> Result<(Arc<PhysicalRoute>, UnmanagedStandby), RuntimeError> {
        self.unmanaged_endpoints(observed, replacement, None)
    }

    /// Match the already committed nonvoting learner to the currently accepted
    /// physical standby before taking the process-local promotion fence.
    pub(crate) fn unmanaged_learner_endpoint(
        &self,
        observed: &CellGroupQuorumMembership,
        replacement: &JoiningMember,
    ) -> Result<UnmanagedStandby, RuntimeError> {
        if !observed
            .configuration()
            .learners
            .contains(&replacement.member.get())
            || observed
                .membership()
                .joined(replacement.member)?
                .is_none_or(|(binding, _)| binding != *replacement)
        {
            return Err(RuntimeError::StaleCompletion);
        }
        let (_, standby) =
            self.unmanaged_endpoints(observed, replacement, Some(replacement.member))?;
        Ok(standby)
    }

    fn unmanaged_endpoints(
        &self,
        observed: &CellGroupQuorumMembership,
        replacement: &JoiningMember,
        learner: Option<MemberId>,
    ) -> Result<(Arc<PhysicalRoute>, UnmanagedStandby), RuntimeError> {
        let registry = self.unmanaged_repair_registry(None)?;
        let route = registry
            .physical_groups
            .get(&observed.replica().scope)
            .ok_or(RuntimeError::NotReady)?;
        let roster = members(observed.configuration());
        if route.schema_digest != observed.root().route().schema_digest
            || route.peers.len() != roster.len()
            || route.peers.iter().any(|peer| {
                !roster.contains(&peer.replica.member.get())
                    || !observed.membership().permits_group(&peer.replica)
            })
            || !route
                .peers
                .iter()
                .any(|peer| &peer.replica == observed.replica())
        {
            return Err(RuntimeError::StaleCompletion);
        }
        let local_engine = observed.engine();
        let standby = unmanaged_replacement_view(
            &registry,
            route,
            local_engine,
            replacement.node,
            replacement.disk,
            learner,
        )?;
        Ok((
            route.clone(),
            UnmanagedStandby {
                history: route.scope,
                identity: NodeIdentity {
                    node: standby.peer().node,
                    disk: standby.peer().disk,
                    process: standby.peer().process,
                },
                engine: standby.storage_instance(),
                revision: standby.revision(),
                // A queued change must not retain a superseded peer roster.
                route: Arc::downgrade(route),
                local_engine,
                learner,
            },
        ))
    }

    fn unmanaged_repair_registry(
        &self,
        expected: Option<&UnmanagedStandby>,
    ) -> Result<MutexGuard<'_, Registry>, RuntimeError> {
        let state = &self.handle.0;
        let registry = state.registry.lock().map_err(|_| RuntimeError::Closed)?;
        state.admit(&registry).map_err(|_| RuntimeError::Closed)?;
        if registry.fleet_trust.is_some() {
            return Err(RuntimeError::Invalid(
                "unmanaged replacement transport".into(),
            ));
        }
        if let Some(expected) = expected {
            let route = registry
                .physical_groups
                .get(&expected.history)
                .filter(|route| std::ptr::eq(Arc::as_ptr(*route), expected.route.as_ptr()))
                .ok_or(RuntimeError::StaleCompletion)?;
            let standby = unmanaged_replacement_view(
                &registry,
                route,
                expected.local_engine,
                expected.identity.node,
                expected.identity.disk,
                expected.learner,
            )?;
            if standby.peer().process != expected.identity.process
                || standby.storage_instance() != expected.engine
                || standby.revision() != expected.revision
            {
                return Err(RuntimeError::StaleCompletion);
            }
        }
        Ok(registry)
    }

    pub(crate) fn uses_shared_runtime(&self, runtime: &CellGroupRuntime) -> bool {
        self.handle.0.runtime.same_owner(runtime)
    }

    pub(crate) fn bind_router_refresh(
        &self,
        memory: Arc<Budget>,
    ) -> Result<mpsc::Receiver<crate::raft::group_host::RouterRefreshRequest>, RuntimeError> {
        let state = &self.handle.0;
        let mut registry = state.registry.lock().map_err(|_| RuntimeError::Closed)?;
        state.admit(&registry).map_err(|_| RuntimeError::Closed)?;
        if registry.router_refresh.is_some() {
            return Err(RuntimeError::AlreadyAttached);
        }
        let (client, receiver) = crate::raft::group_host::RouterRefreshClient::channel(
            memory,
            state.domain.clone(),
            state.performance.clone(),
        )?;
        registry.router_refresh = Some(client);
        Ok(receiver)
    }

    /// Record actual use of an already cached hint without making data traffic
    /// wait for Fleet/S3. The existing directory owns bounded refresh afterward.
    pub(crate) fn note_managed_router(&self, history: GroupHistory) {
        let state = &self.handle.0;
        let client = {
            let Ok(registry) = state.registry.lock() else {
                return;
            };
            if state.admit(&registry).is_err() || !registry.cell_query_groups.contains_key(&history)
            {
                return;
            }
            registry.router_refresh.clone()
        };
        if let Some(client) = client {
            client.note(history);
        }
    }

    pub(crate) async fn refresh_managed_router(
        &self,
        history: GroupHistory,
        deadline: u64,
    ) -> Result<(), RuntimeError> {
        use crate::raft::group_host::RouterRefreshOutcome;
        match self.refresh_cell_router(history, deadline).await? {
            RouterRefreshOutcome::Current => Ok(()),
            RouterRefreshOutcome::StalePlacement => Err(RuntimeError::NotReady),
        }
    }

    pub(crate) async fn refresh_cell_router(
        &self,
        history: GroupHistory,
        deadline: u64,
    ) -> Result<crate::raft::group_host::RouterRefreshOutcome, RuntimeError> {
        let (client, key) = {
            let state = &self.handle.0;
            let registry = state.registry.lock().map_err(|_| RuntimeError::Closed)?;
            state.admit(&registry).map_err(|_| RuntimeError::Closed)?;
            let route = registry.cell_query_groups.get(&history);
            let configuration = route.and_then(|route| registry.leaders.generation(route));
            let key = crate::raft::group_host::RouterRefreshKey::new(history, route, configuration);
            let client = registry
                .router_refresh
                .clone()
                .ok_or(RuntimeError::NotFound)?;
            (client, key)
        };
        self.handle.0.performance.increment(
            crate::raft::performance::Counter::CellMembershipRefreshes,
            1,
        );
        client.request(key, deadline).await
    }

    pub(crate) async fn refresh_cell_endpoint(
        &self,
        route: &cellule_logic::cell_group::GroupRoute,
        node: NodeId,
        deadline: u64,
    ) -> Result<(), RuntimeError> {
        let request = {
            let state = &self.handle.0;
            let registry = state.registry.lock().map_err(|_| RuntimeError::Closed)?;
            state.admit(&registry).map_err(|_| RuntimeError::Closed)?;
            let view = registry
                .cell_query_groups
                .get(&route.history)
                .ok_or(RuntimeError::NotFound)?;
            if view.schema_digest != route.schema_digest {
                return Err(RuntimeError::NotReady);
            }
            endpoint_request(&registry, view, node)?
        };
        self.request_cell_endpoint(request, deadline).await
    }

    /// Repair only the selected member's authenticated boot mismatch. The
    /// controller supplies its active-local versus ingress-only routing source;
    /// a retained physical source must not shadow the ingress discovery view.
    pub(crate) async fn refresh_cell_query_endpoint(
        &self,
        route: &cellule_logic::cell_group::GroupRoute,
        member: MemberId,
        router: bool,
        deadline: u64,
    ) -> Result<(), TransportError> {
        let request = {
            let state = &self.handle.0;
            let registry = state.registry.lock().map_err(|_| TransportError::Closed)?;
            state.admit(&registry)?;
            let view = if router {
                registry.cell_query_groups.get(&route.history)
            } else {
                registry.physical_groups.get(&route.history)
            }
            .ok_or(TransportError::UnknownGroup)?;
            if view.schema_digest != route.schema_digest {
                return Err(TransportError::Identity);
            }
            let Some(node) = State::changed_cell_endpoint(&registry, view, member) else {
                return Ok(());
            };
            endpoint_request(&registry, view, node).map_err(TransportError::Runtime)?
        };
        self.request_cell_endpoint(request, deadline)
            .await
            .map_err(TransportError::Runtime)
    }

    async fn request_cell_endpoint(
        &self,
        (client, key): (RouterRefreshClient, RouterRefreshKey),
        deadline: u64,
    ) -> Result<(), RuntimeError> {
        self.handle
            .0
            .performance
            .increment(crate::raft::performance::Counter::CellEndpointRefreshes, 1);
        match client.request(key, deadline).await? {
            crate::raft::group_host::RouterRefreshOutcome::Current => Ok(()),
            crate::raft::group_host::RouterRefreshOutcome::StalePlacement => {
                Err(RuntimeError::NotReady)
            }
        }
    }

    /// Remove dispatch only after the exact retired source/member loses its consensus claim.
    /// Old pools/streams retain their physical admission until their own exit.
    pub(crate) fn retire_physical_group(
        &self,
        retired: &crate::raft::cell_groups::RetiredSource,
    ) -> Result<(), TransportError> {
        let state = &self.handle.0;
        let log = state.runtime.log();
        retired.check(log).map_err(|_| TransportError::Refused)?;
        let history = retired.history();
        let group = log
            .cell_group(&history)
            .map_err(|_| TransportError::UnknownGroup)?;
        if group.consensus_claimed.load(Ordering::Acquire) {
            return Err(TransportError::Refused);
        }
        let mut registry = state.registry.lock().map_err(|_| TransportError::Closed)?;
        state.admit(&registry)?;
        group_snapshots::revoke(&mut registry, &history);
        registry.physical_groups.remove(&history);
        registry.physical_owners.remove(&history);
        registry.missing_birth_peers.remove(&history);
        registry.prune_pools();
        Ok(())
    }

    /// Install already-authorized physical membership. This creates no group,
    /// grants no serving authority and changes no committed configuration.
    pub fn install_physical_group(&self, route: PhysicalRoute) -> Result<(), TransportError> {
        self.install_physical(route, None, None).map(|_| ())
    }

    pub(crate) fn register_physical_group(
        &self,
        route: PhysicalRoute,
        birth: impl Iterator<Item = InitialMember>,
    ) -> Result<PhysicalRegistration, TransportError> {
        let missing = birth
            .filter(|member| {
                !route
                    .peers
                    .iter()
                    .any(|p| p.replica.member == member.member)
            })
            .collect();
        let (route, owner) = self.install_physical(route, Some(missing), None)?;
        Ok(PhysicalRegistration {
            state: Arc::downgrade(&self.handle.0),
            route,
            owner,
            checkpoint: None,
        })
    }

    pub(super) fn install_physical(
        &self,
        route: PhysicalRoute,
        registration: Option<Box<[InitialMember]>>,
        refresh: Option<Arc<()>>,
    ) -> Result<(Arc<PhysicalRoute>, Arc<()>), TransportError> {
        let exclusive = registration.is_some();
        let state = &self.handle.0;
        let runtime = &state.runtime;
        let group = runtime
            .log()
            .cell_group(&route.scope)
            .map_err(|_| TransportError::UnknownGroup)?;
        if route.revision == 0 || route.peers.is_empty() || route.peers.len() > 128 {
            return Err(TransportError::Invalid("physical group route".into()));
        }
        let cache = group
            .read()
            .map_err(|e| TransportError::Runtime(e.into()))?;
        if cache
            .group_manifest
            .as_ref()
            .is_none_or(|root| root.route().schema_digest != route.schema_digest)
        {
            return Err(TransportError::Identity);
        }
        drop(cache);
        let local = group.identity();
        let mut members = BTreeSet::new();
        let mut nodes = BTreeSet::new();
        for peer in &route.peers {
            if peer.replica.scope != route.scope
                || !members.insert(peer.replica.member)
                || !nodes.insert(peer.replica.node)
            {
                return Err(TransportError::Identity);
            }
            RaftPeerNode::from(peer).validate_endpoint()?;
            permitted(&group, &[&peer.replica])?;
        }
        let own = route
            .peers
            .iter()
            .find(|p| p.replica == *local)
            .ok_or(TransportError::Identity)?;
        if own.label != state.auth.source()
            || own.control_address != state.local_control
            || own.data_address != state.local_data
            || own.query_address != state.local_query
        {
            return Err(TransportError::Identity);
        }
        let mut registry = state.registry.lock().map_err(|_| TransportError::Closed)?;
        state.admit(&registry)?;
        if let Some(expected) = &refresh {
            if !registry
                .physical_owners
                .get(&route.scope)
                .is_some_and(|owner| Arc::ptr_eq(owner, expected))
            {
                return Err(TransportError::StalePeer);
            }
        }
        for peer in &route.peers {
            registry.check_node_view(&RaftPeerNode::from(peer))?;
        }
        let replaces_discovery = registry.cell_query_groups.contains_key(&route.scope);
        if let Some(old) = registry.physical_groups.get(&route.scope) {
            if exclusive {
                return Err(TransportError::Identity);
            }
            if **old == route {
                let owner = registry
                    .physical_owners
                    .get(&route.scope)
                    .ok_or(TransportError::Closed)?;
                return Ok((old.clone(), owner.clone()));
            }
            if old.revision >= route.revision || old.schema_digest != route.schema_digest {
                return Err(TransportError::StalePeer);
            }
            for peer in &route.peers {
                if old.peers.iter().any(|p| {
                    p.replica.member == peer.replica.member
                        && (p.replica.node != peer.replica.node
                            || p.replica.disk != peer.replica.disk)
                }) {
                    return Err(TransportError::Identity);
                }
            }
        } else if !replaces_discovery && registry.route_count() >= state.options.max_groups {
            return Err(TransportError::Overloaded);
        }
        let physical: Vec<_> = route
            .peers
            .iter()
            .filter(|p| p.replica.node != local.node)
            .map(RaftPeerNode::from)
            .collect();
        for peer in &physical {
            if registry
                .physical_groups
                .values()
                .chain(registry.cell_query_groups.values())
                .filter(|view| view.scope != route.scope)
                .flat_map(|view| &view.peers)
                .any(|other| other.replica.node == peer.node && !peer.same_host(other))
                || registry
                    .origins
                    .values()
                    .chain(registry.inspection_origins.values())
                    .filter_map(|g| g.peer.as_ref())
                    .any(|other| other.node == peer.node && other != peer)
            {
                return Err(TransportError::StalePeer);
            }
        }
        let starts = state.prepare_pools(&mut registry, &physical)?;
        let route = Arc::new(route);
        if refresh.is_none() {
            group_snapshots::revoke(&mut registry, &route.scope);
            registry.missing_birth_peers.remove(&route.scope);
            if let Some(missing) = registration.filter(|peers| !peers.is_empty()) {
                registry.missing_birth_peers.insert(route.scope, missing);
            }
        }
        let owner = refresh.unwrap_or_else(|| Arc::new(()));
        // Only this fully validated local engine/membership can replace an
        // advisory route. Revoke its queued route identities under the same
        // registry lock; discovery itself never creates a physical owner.
        registry.cell_query_groups.remove(&route.scope);
        registry.cell_query_lifetimes.remove(&route.scope);
        registry.physical_owners.insert(route.scope, owner.clone());
        registry.physical_groups.insert(route.scope, route.clone());
        registry.prune_pools();
        drop(registry);
        if let Err(error) = state.start_pools(starts) {
            if exclusive {
                drop(PhysicalRegistration {
                    state: Arc::downgrade(state),
                    route,
                    owner,
                    checkpoint: None,
                });
            }
            return Err(error);
        }
        Ok((route, owner))
    }

    /// Rebuild advisory peer routes from committed membership. The roster
    /// supplies member and disk bindings, and accepted node views supply their
    /// current endpoints. Managed groups also require the rooted fleet cut.
    pub(crate) fn reconcile_physical_roster(
        &self,
        history: &GroupHistory,
    ) -> Result<(), TransportError> {
        let state = &self.handle.0;
        let runtime = &state.runtime;
        let (old, owner, has_isolated_peer) = {
            let registry = state.registry.lock().map_err(|_| TransportError::Closed)?;
            state.admit(&registry)?;
            let old = registry
                .physical_groups
                .get(history)
                .cloned()
                .ok_or(TransportError::UnknownGroup)?;
            let owner = registry
                .physical_owners
                .get(history)
                .cloned()
                .ok_or(TransportError::UnknownGroup)?;
            let has_isolated_peer = registry.fleet_trust.as_ref().is_some_and(|trust| {
                old.peers.iter().any(|peer| {
                    trust
                        .node(peer.replica.node)
                        .is_some_and(|node| node.is_isolated())
                })
            });
            (old, owner, has_isolated_peer)
        };
        let group = runtime
            .log()
            .cell_group(history)
            .map_err(|_| TransportError::UnknownGroup)?;
        // Never hold a group read guard while taking the registry lock. A queued
        // writer can otherwise deadlock against registry->group authorization.
        let (binding, members) = {
            let cache = group
                .read()
                .map_err(|e| TransportError::Runtime(e.into()))?;
            let fleet = cache.membership.fleet_status();
            if fleet.is_none()
                && cache
                    .membership
                    .repair_status()
                    .map_err(|error| TransportError::Runtime(error.into()))?
                    .is_none()
            {
                return Ok(());
            }
            let current = crate::raft::member_state::members(&cache.conf_state);
            if !has_isolated_peer
                && current.len() == old.peers.len()
                && old.peers.iter().all(|peer| {
                    current.contains(&peer.replica.member.get())
                        && cache.membership.permits_group(&peer.replica)
                })
            {
                return Ok(());
            }
            if !current.contains(&group.identity().member.get()) {
                return Err(TransportError::StalePeer);
            }
            let members = current
                .into_iter()
                .map(|id| {
                    let member = cellule_logic::consensus::MemberId::new(id)
                        .map_err(|_| TransportError::Identity)?;
                    let joined = cache
                        .membership
                        .joined(member)
                        .map_err(|e| TransportError::Runtime(e.into()))?;
                    Ok((member, joined.map(|(binding, _)| binding)))
                })
                .collect::<Result<Vec<_>, TransportError>>()?;
            (fleet.map(|fleet| fleet.binding), members)
        };
        let peers = {
            let mut registry = state.registry.lock().map_err(|_| TransportError::Closed)?;
            state.admit(&registry)?;
            if !registry
                .physical_owners
                .get(history)
                .is_some_and(|current| Arc::ptr_eq(current, &owner))
            {
                return Err(TransportError::StalePeer);
            }
            let trust = match (&binding, &registry.fleet_trust) {
                (Some(binding), Some(trust))
                    if trust.fleet() == binding.fleet()
                        && trust.catalog() == binding.catalog()
                        && trust.cluster() == history.cluster =>
                {
                    Some(Arc::clone(trust))
                }
                (Some(_), None) => return Ok(()),
                (None, None) => None,
                _ => return Err(TransportError::Refused),
            };
            let mut peers = Vec::with_capacity(members.len());
            for (member, joined) in members {
                let prior = old.peers.iter().find(|peer| peer.replica.member == member);
                // The committed configuration identifies initial members by ID
                // alone. A seeded learner may have started without their views.
                // Recover a missing binding only from this registration's birth
                // permit and the current authorized disk, never from gossip.
                let binding = joined.or_else(|| {
                    if prior.is_some() {
                        return None;
                    }
                    let initial = registry
                        .missing_birth_peers
                        .get(history)?
                        .iter()
                        .find(|p| p.member == member)?;
                    let host = trust.as_ref()?.node(initial.node)?;
                    host.permits_transport().then(|| JoiningMember {
                        member,
                        node: initial.node,
                        disk: host.disk(),
                    })
                });
                let peer = if let Some(binding) = binding {
                    // The repair worker may have inspected the learner on a
                    // different host. Each voter needs its own verified view.
                    if trust.is_some() {
                        registry.request_view(binding.node);
                    }
                    let Some(view) = registry.node_views.get(&binding.node) else {
                        continue;
                    };
                    if registry.check_node_view(view.peer()).is_err()
                        || trust.as_ref().is_some_and(|t| {
                            t.node(binding.node)
                                .and_then(|host| host.storage_instance())
                                != Some(view.storage_instance())
                        })
                    {
                        continue;
                    }
                    let Some(peer) = joined_physical_peer(*history, &binding, view) else {
                        continue;
                    };
                    peer
                } else if let Some(prior) = prior {
                    prior.clone()
                } else {
                    continue;
                };
                // Only rooted permanent quarantine can omit an initial voter
                // whose retained endpoint would otherwise reject the whole
                // refreshed route, including a newly admitted learner. Keep
                // its durable membership and seed-owner/resource debt intact.
                if peer.replica.node != group.identity().node
                    && trust
                        .as_ref()
                        .and_then(|trust| trust.node(peer.replica.node))
                        .is_some_and(|node| node.is_isolated())
                {
                    continue;
                }
                peers.push(peer);
            }
            peers
        };
        if peers == old.peers {
            return Ok(());
        }
        let revision = old
            .revision
            .checked_add(1)
            .ok_or(TransportError::StalePeer)?;
        self.install_physical(
            PhysicalRoute {
                scope: *history,
                schema_digest: old.schema_digest,
                revision,
                peers,
            },
            None,
            Some(owner),
        )?;
        Ok(())
    }

    pub fn remove_physical_group(&self, history: &GroupHistory) -> Result<(), TransportError> {
        let state = &self.handle.0;
        let mut registry = state.registry.lock().map_err(|_| TransportError::Closed)?;
        state.admit(&registry)?;
        group_snapshots::revoke(&mut registry, history);
        registry.physical_groups.remove(history);
        registry.physical_owners.remove(history);
        registry.missing_birth_peers.remove(history);
        registry.prune_pools();
        Ok(())
    }

    /// Lets a group's consensus worker send for itself, to peers it has a route
    /// for. The transport keeps that worker's runtime alive, not the reverse.
    pub(crate) fn peer_sender(&self) -> Box<dyn PeerSender> {
        Box::new(DirectSender(Arc::downgrade(&self.handle)))
    }

    /// Queue a physical-group frame on existing bounded per-node lanes. Delivery
    /// acknowledges receiver admission only. Snapshots use the bounded checkpoint stream.
    pub fn submit_physical(
        &self,
        history: &GroupHistory,
        message: Message,
    ) -> Result<Delivery, TransportError> {
        self.submit_physical_inner(history, &message, true, None)
    }

    /// Retain the runtime's exact prior-protocol send admission through physical
    /// transport completion, independently of the Delivery response waiter.
    pub fn submit_cell_group_event(
        &self,
        event: &crate::raft::cell_groups::CellGroupRuntimeEvent,
    ) -> Result<Delivery, TransportError> {
        self.submit_event(event, true)
    }

    fn submit_event(
        &self,
        event: &crate::raft::cell_groups::CellGroupRuntimeEvent,
        discover: bool,
    ) -> Result<Delivery, TransportError> {
        let crate::raft::cell_groups::CellGroupEffect::Message(message) = event
            .effect()
            .map_err(|e| TransportError::Runtime(e.clone()))?
        else {
            return Err(TransportError::Protocol);
        };
        self.submit_physical_inner(
            &event.group(),
            message,
            discover,
            Some(event.delivery_admission()),
        )
    }

    fn submit_physical_inner(
        &self,
        history: &GroupHistory,
        message: &Message,
        discover: bool,
        source: Option<Arc<Permit>>,
    ) -> Result<Delivery, TransportError> {
        let state = &self.handle.0;
        let runtime = &state.runtime;
        if message.get_msg_type() == MessageType::MsgSnapshot {
            self.reconcile_physical_roster(history)?;
            return self.submit_group_checkpoint(history, message.clone(), source);
        }
        let lane = frame::classify(message)?;
        let size = message.compute_size() as usize;
        if size > frame::payload_limit(lane, &state.options) {
            return Err(TransportError::Limit);
        }
        let registry = state.registry.lock().map_err(|_| TransportError::Closed)?;
        state.admit(&registry)?;
        let route = registry
            .physical_groups
            .get(history)
            .ok_or(TransportError::UnknownGroup)?
            .clone();
        let group = runtime
            .log()
            .cell_group(history)
            .map_err(|_| TransportError::UnknownGroup)?;
        let local = group.identity().clone();
        if message.from != local.member.get() {
            return Err(TransportError::Identity);
        }
        let peer = match route
            .peers
            .iter()
            .find(|p| p.replica.member.get() == message.to)
        {
            Some(peer) => peer.clone(),
            None if discover => {
                // Only a missing route needs discovery on ordinary traffic.
                // Retry once, before allocating/charging a serialized frame.
                drop(registry);
                self.reconcile_physical_roster(history)?;
                return self.submit_physical_inner(history, message, false, source);
            }
            None => return Err(TransportError::StalePeer),
        };
        if peer.replica.node == local.node {
            return Err(TransportError::Identity);
        }
        permitted(&group, &[&local, &peer.replica])?;
        let pool = registry
            .pools
            .get(&peer.replica.node)
            .ok_or(TransportError::StalePeer)?
            .clone();
        drop(registry);
        let charge = size + state.options.max_header_bytes + frame::PREFIX + frame::TAG;
        let node = state
            .outgoing
            .lane(lane)
            .acquire(charge)
            .ok_or(TransportError::Overloaded)?;
        let peer_permit = pool
            .outgoing
            .lane(lane)
            .acquire(charge)
            .ok_or(TransportError::Overloaded)?;
        let body = message
            .write_to_bytes()
            .map_err(|_| TransportError::Protocol)?;
        frame::scan_message(&body, state.options.max_entries)?;
        let wire = Route::new_group(
            &local,
            state.auth.source(),
            &peer.replica,
            &peer.label,
            route.schema_digest,
        )?;
        let mut header = RequestHeader::new(wire, 1, lane, &body);
        let registry = state.registry.lock().map_err(|_| TransportError::Closed)?;
        state.admit(&registry)?;
        if !registry
            .physical_groups
            .get(history)
            .is_some_and(|r| Arc::ptr_eq(r, &route))
            || !registry
                .pools
                .get(&peer.replica.node)
                .is_some_and(|p| Arc::ptr_eq(p, &pool))
        {
            return Err(TransportError::StalePeer);
        }
        let sequence = state
            .sequence
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_add(1))
            .map_err(|_| TransportError::Closed)?
            + 1;
        header.set_sequence(sequence);
        let (result, wait) = oneshot::channel();
        let request = SendRequest {
            _source: source,
            member: peer.replica.member,
            route: SendRoute { route, peer },
            header,
            body,
            result: Some(result),
            queued: Some(state.performance.timer(match lane {
                Lane::Control => Operation::ControlQueue,
                Lane::Data => Operation::DataQueue,
            })),
            _node: node,
            _peer: peer_permit,
        };
        pool.tx[lane_index(lane)].try_send(request).map_err(|e| {
            let error = match &e {
                mpsc::error::TrySendError::Full(_) => TransportError::Overloaded,
                mpsc::error::TrySendError::Closed(_) => TransportError::Closed,
            };
            if let Some(timer) = e.into_inner().queued.take() {
                timer.finish(false);
            }
            error
        })?;
        Ok(Delivery { result: wait })
    }
}

struct DirectSender(Weak<Handle>);

impl PeerSender for DirectSender {
    fn send(&self, event: &crate::raft::cell_groups::CellGroupRuntimeEvent) -> bool {
        self.0.upgrade().is_some_and(|handle| {
            // Finding a missing route reads the membership, away from this turn.
            RaftTransport { handle }.submit_event(event, false).is_ok()
        })
    }
}

impl State {
    pub(super) fn current_physical(&self, route: &Arc<PhysicalRoute>, peer: &PhysicalPeer) -> bool {
        self.registry.lock().is_ok_and(|r| {
            self.admit(&r).is_ok()
                && r.physical_groups
                    .get(&route.scope)
                    .is_some_and(|current| Arc::ptr_eq(current, route))
                && r.pools
                    .get(&peer.replica.node)
                    .is_some_and(|pool| pool.peer.same_host(peer))
                && self
                    .runtime
                    .log()
                    .cell_group(&route.scope)
                    .is_ok_and(|group| {
                        permitted(&group, &[group.identity(), &peer.replica]).is_ok()
                    })
        })
    }

    pub(super) fn authorize_physical(&self, wire: &Route) -> Result<Arc<Pool>, TransportError> {
        let runtime = &self.runtime;
        let (source, target) = wire.decode_group()?;
        let registry = self.registry.lock().map_err(|_| TransportError::Closed)?;
        self.admit(&registry)?;
        let route = registry
            .physical_groups
            .get(&target.scope)
            .ok_or(TransportError::UnknownGroup)?;
        let group = runtime
            .log()
            .cell_group(&target.scope)
            .map_err(|_| TransportError::UnknownGroup)?;
        if *group.identity() != target
            || wire.target_label() != self.auth.source()
            || wire.schema() != route.schema_digest
        {
            return Err(TransportError::StalePeer);
        }
        let peer = route
            .peers
            .iter()
            .find(|p| p.replica == source && p.label == wire.source_label())
            .ok_or(TransportError::StalePeer)?;
        permitted(&group, &[&source, &target])?;
        registry
            .pools
            .get(&source.node)
            .filter(|pool| pool.peer.same_host(peer))
            .cloned()
            .ok_or(TransportError::StalePeer)
    }
}

impl Registry {
    pub(super) fn check_physical_endpoint(
        &self,
        peer: &RaftPeerNode,
    ) -> Result<(), TransportError> {
        if self
            .command_origins
            .values()
            .filter_map(|grant| grant.peer.as_ref())
            .any(|old| old.node == peer.node && old != peer)
        {
            return Err(TransportError::StalePeer);
        }
        if self
            .physical_groups
            .values()
            .chain(self.cell_query_groups.values())
            .flat_map(|route| &route.peers)
            .any(|other| other.replica.node == peer.node && !peer.same_host(other))
        {
            return Err(TransportError::StalePeer);
        }
        Ok(())
    }
}

/// Removing an old registration must never remove a replacement route.
pub(crate) struct PhysicalRegistration {
    state: std::sync::Weak<State>,
    route: Arc<PhysicalRoute>,
    owner: Arc<()>,
    pub(crate) checkpoint: Option<CellGroupCheckpointRegistration>,
}

impl Drop for PhysicalRegistration {
    fn drop(&mut self) {
        let Some(state) = self.state.upgrade() else {
            return;
        };
        if let Ok(mut registry) = state.registry.lock() {
            if registry
                .physical_owners
                .get(&self.route.scope)
                .is_some_and(|owner| Arc::ptr_eq(owner, &self.owner))
            {
                group_snapshots::revoke(&mut registry, &self.route.scope);
                registry.physical_groups.remove(&self.route.scope);
                registry.physical_owners.remove(&self.route.scope);
                registry.missing_birth_peers.remove(&self.route.scope);
                registry.prune_pools();
            }
        };
    }
}
