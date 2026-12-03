// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Node-owned TLS connections multiplex groups. Independent control, data and
//! query listeners/workers/budgets preserve progress while queries await LTX.

use super::budget::{Budget, Permit};
use super::completion::RuntimeError;
use super::mailbox;
use super::performance::{Operation, Timer};
use super::runtime::RaftRuntime;
use cellar_logic::cell_group::GroupHistory;
#[path = "transport_runtime.rs"]
mod runtime_adapter;
use runtime_adapter::TransportRuntime;
#[path = "group_snapshot_transport/mod.rs"]
mod group_snapshots;
#[path = "transport_shared.rs"]
mod shared;
pub(crate) use shared::{UnmanagedRepairTransport, UnmanagedStandby};
#[cfg(all(test, not(cellar_internal_tests)))]
#[path = "transport_shared_fixture.rs"]
mod shared_fixture;
use super::transport_frame::{self as frame, Disposition, FrameHead, RequestHeader, Route};
use super::transport_options::{NamespaceQueryOrigin, RaftPeerNode, RaftTls, TransportOptions};
use crate::asyncrt::DomainToken;
use crate::peer_auth::PeerAuth;
use ::raft::prelude::{Message, MessageType};
use cellar_logic::consensus::{ClusterId, GroupScope, NamespaceId, NodeId, ReplicaIdentity};
pub(crate) use group_snapshots::seed::Grant as CellGroupSeedGrant;
pub(crate) use group_snapshots::seed::{ManagedArchiveSeed, ManagedPeerSeed};
pub use group_snapshots::{
    CellGroupCheckpointRegistration, CellGroupSeedError, CellGroupSeedSession,
};
use protobuf::Message as _;
use serde::{Deserialize, Serialize};
pub(crate) use shared::PhysicalRegistration;
use shared::SendRoute;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::io::IoSlice;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot, watch, Notify, Semaphore};

#[path = "command_cell_transport.rs"]
mod cell_commands;
#[path = "query_cell_transport.rs"]
mod cell_queries;
#[path = "command_origins.rs"]
mod command_origins;
#[path = "query_reply.rs"]
mod query_replies;
pub(crate) use cell_commands::CellRemoteNameResponse;
pub use cell_commands::{
    CellCommandGateway, CellRemoteCommandResponse, CellRemoteEnrollmentResponse,
    CellRemoteReceiptResponse,
};
#[path = "query_cell_discovery.rs"]
mod cell_query_discovery;
#[path = "leader_cache.rs"]
mod leader_cache;
pub(crate) use leader_cache::LeaderLookup;
#[path = "leader_probe.rs"]
mod leader_probe;
pub(crate) use leader_probe::LeaderProbeOutcome;
#[path = "transport_control_send.rs"]
mod control_sender;
#[path = "transport_directory.rs"]
mod directory;
#[path = "transport_fleet.rs"]
mod fleet;
#[path = "fleet_action_transport.rs"]
pub(crate) mod fleet_actions;
#[path = "fleet_inspection_transport.rs"]
pub(crate) mod fleet_inspections;
#[path = "fleet_stop_transport.rs"]
pub(crate) mod fleet_stops;
#[path = "inspection_transport.rs"]
pub(crate) mod inspections;
#[path = "transport_metrics.rs"]
mod metrics;
#[path = "node_inspection_transport.rs"]
pub(crate) mod node_inspections;
#[path = "park_transport.rs"]
mod parks;
#[path = "session_transport.rs"]
mod sessions;
pub(crate) use parks::ParkDeliveryReceipt;
pub(crate) use sessions::SessionSource;
#[path = "query_transport.rs"]
mod queries;
pub(crate) use cell_queries::CellQueryContext;
pub use cell_queries::{CellQueryGateway, CellRemoteQueryResponse};
#[path = "transport_resources.rs"]
mod resources;
#[path = "transport_send.rs"]
mod sender;
pub(crate) use resources::ResourceObserver;
#[path = "snapshot_transport.rs"]
pub(crate) mod snapshots;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Lane {
    Control,
    Data,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TransportError {
    Invalid(String),
    Io(String),
    Tls(String),
    Runtime(RuntimeError),
    Authentication,
    Query(cellar_logic::consensus::CommandFailure),
    Command(cellar_logic::consensus::CommandFailure),
    /// Authenticated proof that this remote attempt entered no producer. It
    /// establishes nothing about any preceding attempt of the same command.
    CommandRejected(cellar_logic::consensus::CommandFailure),
    /// The local sender owns proof that this attempt never entered a request
    /// exchange. This settles only this attempt, never an earlier unknown one.
    CommandNotSent(cellar_logic::consensus::CommandFailure),
    /// Authenticated terminal origin denial. This carries no non-commit proof
    /// and cannot erase uncertainty from this or an earlier command attempt.
    CommandOriginRefused,
    Protocol,
    Identity,
    Replay,
    UnknownGroup,
    StalePeer,
    Refused,
    Limit,
    Overloaded,
    Timeout,
    Closed,
}

impl TransportError {
    /// A socket can disappear during TLS negotiation. Keep genuine TLS errors
    /// distinct so read availability retries cannot soften authentication.
    /// This classification supplies no mutation disposition or replay authority.
    fn tls_handshake(error: std::io::Error) -> Self {
        use std::io::ErrorKind;
        let tls = error
            .get_ref()
            .is_some_and(|cause| cause.is::<rustls::Error>());
        if !tls
            && matches!(
                error.kind(),
                ErrorKind::ConnectionAborted
                    | ErrorKind::ConnectionRefused
                    | ErrorKind::ConnectionReset
                    | ErrorKind::BrokenPipe
                    | ErrorKind::NotConnected
                    | ErrorKind::TimedOut
                    | ErrorKind::UnexpectedEof
            )
        {
            Self::from(error)
        } else {
            Self::Tls(error.to_string())
        }
    }

    /// A read-only transport failure carries no mutation disposition. Keep this
    /// translation out of command submission: a lost write reply remains
    /// ambiguous even when the transport is unavailable.
    pub(crate) fn for_read(self) -> Self {
        match self {
            Self::Io(cause) => {
                tracing::debug!(target: "cellar::raft::query_transport", %cause, "read transport unavailable");
                Self::Query(cellar_logic::consensus::CommandFailure::Unavailable)
            }
            error => error,
        }
    }
}

impl std::fmt::Display for TransportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Raft transport: {self:?}")
    }
}

impl std::error::Error for TransportError {}

impl From<std::io::Error> for TransportError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e.to_string())
    }
}

impl From<RuntimeError> for TransportError {
    fn from(e: RuntimeError) -> Self {
        Self::Runtime(e)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RaftPeer<S = GroupScope> {
    pub replica: ReplicaIdentity<S>,
    pub label: String,
    pub server_name: String,
    pub control_address: SocketAddr,
    pub data_address: SocketAddr,
    pub query_address: SocketAddr,
}

impl<S> RaftPeer<S> {
    fn same_host(&self, other: &Self) -> bool {
        self.replica.node == other.replica.node
            && self.replica.disk == other.replica.disk
            && self.replica.process == other.replica.process
            && self.label == other.label
            && self.server_name == other.server_name
            && self.control_address == other.control_address
            && self.data_address == other.data_address
            && self.query_address == other.query_address
    }
}

impl<S> From<&RaftPeer<S>> for RaftPeerNode {
    fn from(peer: &RaftPeer<S>) -> Self {
        Self {
            node: peer.replica.node,
            disk: peer.replica.disk,
            process: peer.replica.process,
            label: peer.label.clone(),
            server_name: peer.server_name.clone(),
            control_address: peer.control_address,
            data_address: peer.data_address,
            query_address: peer.query_address,
        }
    }
}

impl RaftPeerNode {
    pub(crate) fn validate_endpoint(&self) -> Result<(), TransportError> {
        if crate::machine::validate_node_name(&self.label).is_err()
            || rustls::pki_types::ServerName::try_from(self.server_name.clone()).is_err()
            || self.control_address.port() == 0
            || self.data_address.port() == 0
            || self.query_address.port() == 0
            || self.control_address == self.data_address
            || self.control_address == self.query_address
            || self.data_address == self.query_address
        {
            return Err(TransportError::Identity);
        }
        Ok(())
    }

    fn address(&self, lane: Lane) -> SocketAddr {
        match lane {
            Lane::Control => self.control_address,
            Lane::Data => self.data_address,
        }
    }

    fn same_host<S>(&self, peer: &RaftPeer<S>) -> bool {
        self.node == peer.replica.node
            && self.disk == peer.replica.disk
            && self.process == peer.replica.process
            && self.label == peer.label
            && self.server_name == peer.server_name
            && self.control_address == peer.control_address
            && self.data_address == peer.data_address
            && self.query_address == peer.query_address
    }
}

/// An already authorized routing view, installed by the membership controller.
/// Installing it never creates storage or changes Raft's configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupRoute<S = GroupScope> {
    pub scope: S,
    pub schema_digest: [u8; 32],
    pub revision: u64,
    pub peers: Vec<RaftPeer<S>>,
}

/// Message admission only. No durability, commit or applied position is implied.
pub struct Delivery {
    result: oneshot::Receiver<Result<(), TransportError>>,
}

impl Delivery {
    pub async fn accepted(self) -> Result<(), TransportError> {
        self.result.await.map_err(|_| TransportError::Closed)?
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TransportUsage {
    pub inspection_bytes: usize,
    pub inspection_items: usize,
    pub control_bytes: usize,
    pub data_bytes: usize,
    pub control_items: usize,
    pub data_items: usize,
    pub query_bytes: usize,
    pub query_items: usize,
    pub tasks: usize,
    pub peers: usize,
    pub groups: usize,
    pub accepted: u64,
    pub refused: u64,
    pub failed: u64,
}

struct Banks {
    control: Arc<Budget>,
    data: Arc<Budget>,
    query: Arc<Budget>,
}

impl Banks {
    fn new(control: usize, data: usize, query: usize, items: usize) -> Self {
        Self::with_query(control, data, Budget::new(query, items), items)
    }

    fn with_query(control: usize, data: usize, query: Arc<Budget>, items: usize) -> Self {
        Self {
            control: Budget::new(control, items),
            data: Budget::new(data, items),
            query,
        }
    }

    fn lane(&self, lane: Lane) -> &Arc<Budget> {
        match lane {
            Lane::Control => &self.control,
            Lane::Data => &self.data,
        }
    }
}

struct SendRequest {
    // The runtime configuration fence survives a dropped Delivery waiter.
    _source: Option<Arc<Permit>>,
    route: SendRoute,
    member: cellar_logic::consensus::MemberId,
    header: RequestHeader,
    body: Vec<u8>,
    snapshot: bool,
    result: Option<oneshot::Sender<Result<(), TransportError>>>,
    queued: Option<Timer>,
    _node: Permit,
    _peer: Permit,
}

struct Pool {
    peer: RaftPeerNode,
    tx: [mailbox::Sender<SendRequest>; 2],
    query: mailbox::Sender<queries::SendQuery>,
    outgoing: Banks,
    incoming: Banks,
    stop: watch::Sender<bool>,
}

struct PoolStart {
    pool: Arc<Pool>,
    control: mailbox::Receiver<SendRequest>,
    data: mailbox::Receiver<SendRequest>,
    query: mailbox::Receiver<queries::SendQuery>,
    guards: [TaskGuard; 3],
}

struct Registry {
    closed: bool,
    tasks: usize,
    groups: BTreeMap<GroupScope, Arc<GroupRoute>>,
    physical_groups: BTreeMap<GroupHistory, Arc<GroupRoute<GroupHistory>>>,
    // One bounded lifecycle token per physical route. Advisory process/member
    // refreshes keep it; explicit replacement/removal starts another lifetime.
    physical_owners: BTreeMap<GroupHistory, Arc<()>>,
    group_checkpoint_pool: Option<crate::raft::cell_groups::CellGroupCheckpointPool>,
    group_archive_seeds: Option<crate::raft::cell_groups::ArchiveSeedClient>,
    group_checkpoints: BTreeMap<GroupHistory, std::sync::Weak<group_snapshots::Endpoint>>,
    query_groups: BTreeMap<GroupScope, Arc<GroupRoute>>,
    cell_query_groups: BTreeMap<GroupHistory, Arc<GroupRoute<GroupHistory>>>,
    // One scalar lifetime per bounded discovery entry, independent of endpoint
    // snapshots and advisory leader generations. Entered RPCs pin this lifetime.
    cell_query_lifetimes: BTreeMap<GroupHistory, Arc<()>>,
    leaders: leader_cache::Cache,
    command_origins: BTreeMap<(ClusterId, NamespaceId, NodeId), Arc<queries::OriginGrant>>,
    origins: BTreeMap<(ClusterId, NamespaceId, NodeId), Arc<queries::OriginGrant>>,
    inspection_origins: BTreeMap<(ClusterId, NamespaceId, NodeId), Arc<queries::OriginGrant>>,
    inspection_peers: BTreeMap<NodeId, Arc<Budget>>,
    pools: BTreeMap<NodeId, Arc<Pool>>,
    node_views: BTreeMap<NodeId, crate::raft::catalog::NodeView>,
    fleet_trust: Option<Arc<crate::raft::fleet_catalog::FleetTrustSnapshot>>,
    seed_peers: BTreeMap<NodeId, directory::SeedPeer>,
    router_refresh: Option<super::group_host::RouterRefreshClient>,
}

impl Registry {
    fn route_count(&self) -> usize {
        self.groups.len()
            + self.physical_groups.len()
            + self.query_groups.len()
            + self.cell_query_groups.len()
    }

    fn prune_pools(&mut self) {
        self.cell_query_lifetimes
            .retain(|history, _| self.cell_query_groups.contains_key(history));
        self.leaders.prune(&self.cell_query_groups);
        let used: BTreeSet<_> = self
            .groups
            .values()
            .chain(self.query_groups.values())
            .flat_map(|route| route.peers.iter().map(|peer| peer.replica.node))
            .chain(
                self.physical_groups
                    .values()
                    .chain(self.cell_query_groups.values())
                    .flat_map(|route| route.peers.iter().map(|peer| peer.replica.node)),
            )
            .chain(
                self.origins
                    .values()
                    .chain(self.command_origins.values())
                    .filter_map(|grant| grant.peer.as_ref().map(|peer| peer.node)),
            )
            .collect();
        self.pools.retain(|node, pool| {
            if used.contains(node) {
                true
            } else {
                pool.stop.send_replace(true);
                false
            }
        });
    }
}

struct State {
    performance: Arc<super::performance::Registry>,
    domain: DomainToken,
    runtime: TransportRuntime,
    auth: Arc<PeerAuth>,
    tls: RaftTls,
    options: TransportOptions,
    local_control: SocketAddr,
    local_data: SocketAddr,
    local_query: SocketAddr,
    cell_command_gateways:
        Mutex<BTreeMap<(ClusterId, NamespaceId), std::sync::Weak<cell_commands::Gateway>>>,
    cell_query_gateways:
        Mutex<BTreeMap<(ClusterId, NamespaceId), std::sync::Weak<cell_queries::Gateway>>>,
    fleet_gateway:
        Mutex<Option<std::sync::Weak<crate::application::consensus::group_client::Handle>>>,
    /// The process-local owner of shared-group WebSocket transports.
    session_owner: Mutex<Option<std::sync::Weak<crate::ws_shared::SharedSessions>>>,
    registry: Mutex<Registry>,
    leader_probes: leader_probe::Probes,
    outgoing: Banks,
    incoming: Banks,
    stop: watch::Sender<bool>,
    done: Notify,
    sequence: AtomicU64,
    accepted: AtomicU64,
    refused: AtomicU64,
    failed: AtomicU64,
    claim: Mutex<Option<Box<dyn Send + Sync>>>,
    snapshot_source_budget: Arc<Budget>,
    snapshot_receive_budget: Arc<Budget>,
    snapshot_connections: Arc<Semaphore>,
    seed_metadata: Arc<Budget>,
    inspection_metadata: Arc<Budget>,
    inspection_enabled: AtomicBool,
    control_connections: Arc<Semaphore>,
    data_connections: Arc<Semaphore>,
    query_connections: Arc<Semaphore>,
    // The old single sender retained at most one query socket per peer.
    // Concurrent exchanges share that same node-wide physical ceiling.
    outgoing_query_slots: Arc<Semaphore>,
    consensus_connections: Arc<Semaphore>,
    outgoing_connections: resources::Connections,
}

struct Handle(Arc<State>);

impl Drop for Handle {
    fn drop(&mut self) {
        self.0.stop();
    }
}

#[derive(Clone)]
pub struct RaftTransport {
    handle: Arc<Handle>,
}

struct TaskGuard(Arc<State>);

impl Drop for TaskGuard {
    fn drop(&mut self) {
        let finished = {
            let mut registry = self.0.lifecycle_registry();
            registry.tasks -= 1;
            registry.closed && registry.tasks == 0
        };
        if finished {
            if let Ok(mut claim) = self.0.claim.lock() {
                claim.take();
            }
        }
        self.0.done.notify_waiters();
    }
}

// Field drop order releases sockets/queued permits before decrementing the task
// count, including cancellation before the task's first poll.
struct OwnedTask {
    future: Pin<Box<dyn Future<Output = ()> + Send>>,
    _guard: TaskGuard,
}

impl Future for OwnedTask {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.future.as_mut().poll(cx)
    }
}

impl RaftTransport {
    pub(crate) fn peer_limit(&self) -> usize {
        self.handle.0.options.max_peers
    }

    /// All three listeners must be caller-bound. Accepted sockets, deadlines and
    /// workers belong to the runtime's execution domain and join on its shutdown.
    pub async fn start(
        runtime: RaftRuntime,
        auth: Arc<PeerAuth>,
        tls: RaftTls,
        control: TcpListener,
        data: TcpListener,
        query: TcpListener,
        options: TransportOptions,
    ) -> Result<Self, TransportError> {
        Self::start_runtime(
            TransportRuntime::Legacy(runtime),
            auth,
            tls,
            control,
            data,
            query,
            options,
        )
        .await
    }

    pub async fn start_shared(
        runtime: super::cell_groups::CellGroupRuntime,
        auth: Arc<PeerAuth>,
        tls: RaftTls,
        control: TcpListener,
        data: TcpListener,
        query: TcpListener,
        options: TransportOptions,
    ) -> Result<Self, TransportError> {
        Self::start_runtime(
            TransportRuntime::Shared(runtime),
            auth,
            tls,
            control,
            data,
            query,
            options,
        )
        .await
    }

    async fn start_runtime(
        runtime: TransportRuntime,
        auth: Arc<PeerAuth>,
        tls: RaftTls,
        control: TcpListener,
        data: TcpListener,
        query: TcpListener,
        options: TransportOptions,
    ) -> Result<Self, TransportError> {
        options.validate()?;
        let local_control = control.local_addr()?;
        let local_data = data.local_addr()?;
        let local_query = query.local_addr()?;
        if local_control == local_data || local_query == local_control || local_query == local_data
        {
            return Err(TransportError::Invalid(
                "separate control/data/query listeners required".into(),
            ));
        }
        let domain = runtime.log().domain();
        domain.mono_ms().map_err(|_| TransportError::Closed)?;
        let claim = runtime.claim_transport()?;
        let (stop, _) = watch::channel(false);
        let snapshot_memory = snapshots::memory_bound(&options);
        let seed_recovery_memory = options.max_seed_recovery_bytes;
        let performance = runtime.log().performance();
        let state = Arc::new(State {
            performance,
            domain,
            runtime,
            auth,
            tls,
            local_control,
            local_data,
            local_query,
            fleet_gateway: Mutex::new(None),
            session_owner: Mutex::new(None),
            cell_command_gateways: Mutex::new(BTreeMap::new()),
            cell_query_gateways: Mutex::new(BTreeMap::new()),
            registry: Mutex::new(Registry {
                closed: false,
                tasks: 0,
                groups: BTreeMap::new(),
                physical_groups: BTreeMap::new(),
                physical_owners: BTreeMap::new(),
                group_checkpoint_pool: None,
                group_archive_seeds: None,
                group_checkpoints: BTreeMap::new(),
                query_groups: BTreeMap::new(),
                cell_query_groups: BTreeMap::new(),
                cell_query_lifetimes: BTreeMap::new(),
                leaders: leader_cache::Cache::new(&options),
                command_origins: BTreeMap::new(),
                origins: BTreeMap::new(),
                inspection_origins: BTreeMap::new(),
                inspection_peers: BTreeMap::new(),
                pools: BTreeMap::new(),
                node_views: BTreeMap::new(),
                fleet_trust: None,
                seed_peers: BTreeMap::new(),
                router_refresh: None,
            }),
            leader_probes: leader_probe::Probes::new(&options),
            outgoing: Banks::new(
                options.node_control_bytes,
                options.node_data_bytes,
                options.node_query_bytes,
                options.queue_items * options.max_peers,
            ),
            incoming: Banks::new(
                options.node_control_bytes,
                options.node_data_bytes,
                options.node_query_bytes,
                options.max_connections_per_lane,
            ),
            stop,
            done: Notify::new(),
            sequence: AtomicU64::new(0),
            accepted: AtomicU64::new(0),
            refused: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            control_connections: Arc::new(Semaphore::new(options.max_connections_per_lane)),
            data_connections: Arc::new(Semaphore::new(options.max_connections_per_lane)),
            query_connections: Arc::new(Semaphore::new(options.max_connections_per_lane)),
            outgoing_query_slots: Arc::new(Semaphore::new(options.max_peers)),
            consensus_connections: Arc::new(Semaphore::new(options.max_connections_per_lane)),
            outgoing_connections: resources::Connections::default(),
            inspection_metadata: Budget::new(
                inspections::META_BYTES * inspections::SLOTS,
                inspections::SLOTS,
            ),
            inspection_enabled: AtomicBool::new(false),
            options,
            claim: Mutex::new(Some(claim)),
            snapshot_source_budget: Budget::new(snapshot_memory, 1),
            snapshot_receive_budget: Budget::new(snapshot_memory + seed_recovery_memory, 1),
            snapshot_connections: Arc::new(Semaphore::new(1)),
            seed_metadata: Budget::new(group_snapshots::seed::GRANT_RESERVATION_BYTES, 1),
        });
        let service = Self {
            handle: Arc::new(Handle(state.clone())),
        };
        for (listener, lane) in [(control, Lane::Control), (data, Lane::Data)] {
            let worker = state.clone();
            state.spawn(async move {
                worker.listen(listener, lane).await;
            })?;
        }
        let worker = state.clone();
        state.spawn(async move {
            worker.listen_queries(query).await;
        })?;
        Ok(service)
    }

    pub fn control_address(&self) -> SocketAddr {
        self.handle.0.local_control
    }

    pub fn data_address(&self) -> SocketAddr {
        self.handle.0.local_data
    }

    pub fn query_address(&self) -> SocketAddr {
        self.handle.0.local_query
    }

    pub fn install_group(&self, route: GroupRoute) -> Result<(), TransportError> {
        let state = &self.handle.0;
        route
            .scope
            .validate()
            .map_err(|_| TransportError::Identity)?;
        let group = state
            .runtime
            .log()
            .group(&route.scope)
            .map_err(|_| TransportError::UnknownGroup)?;
        let local = group.identity();
        if route.revision == 0 || route.peers.is_empty() || route.peers.len() > 128 {
            return Err(TransportError::Invalid("invalid group route".into()));
        }
        let cache = group
            .read()
            .map_err(|e| TransportError::Runtime(e.into()))?;
        let conf = cache.conf_state.clone();
        let membership = cache.membership.clone();
        drop(cache);
        let members: BTreeSet<_> = conf
            .voters
            .iter()
            .chain(&conf.voters_outgoing)
            .chain(&conf.learners)
            .chain(&conf.learners_next)
            .copied()
            .collect();
        let mut ids = BTreeSet::new();
        let mut nodes = BTreeSet::new();
        for peer in &route.peers {
            if peer.replica.scope != route.scope
                || !members.contains(&peer.replica.member.get())
                || !membership.permits(&peer.replica)
                || !ids.insert(peer.replica.member)
                || !nodes.insert(peer.replica.node)
                || crate::machine::validate_node_name(&peer.label).is_err()
                || rustls::pki_types::ServerName::try_from(peer.server_name.clone()).is_err()
                || peer.control_address == peer.data_address
                || peer.query_address == peer.control_address
                || peer.query_address == peer.data_address
            {
                return Err(TransportError::Identity);
            }
        }
        let own = route
            .peers
            .iter()
            .find(|p| p.replica.member == local.member)
            .ok_or(TransportError::Identity)?;
        if own.replica != *local || own.label != state.auth.source() {
            return Err(TransportError::Identity);
        }
        let mut registry = state.registry.lock().map_err(|_| TransportError::Closed)?;
        state.admit(&registry)?;
        for peer in &route.peers {
            registry.check_node_view(&RaftPeerNode::from(peer))?;
            registry.check_physical_endpoint(&RaftPeerNode::from(peer))?;
        }
        if registry.query_groups.contains_key(&route.scope) {
            return Err(TransportError::Identity);
        }
        if let Some(old) = registry.groups.get(&route.scope) {
            if **old == route {
                return Ok(());
            }
            if old.revision >= route.revision || old.schema_digest != route.schema_digest {
                return Err(TransportError::StalePeer);
            }
            for peer in &route.peers {
                if let Some(previous) = old
                    .peers
                    .iter()
                    .find(|p| p.replica.member == peer.replica.member)
                {
                    if previous.replica.node != peer.replica.node
                        || previous.replica.disk != peer.replica.disk
                    {
                        return Err(TransportError::Identity);
                    }
                }
            }
        } else if registry.route_count() >= state.options.max_groups {
            return Err(TransportError::Overloaded);
        }
        // Existing peers' physical addresses/process must agree across groups.
        // A controller removes conflicting old routing views before replacement.
        for peer in route.peers.iter().filter(|p| p.replica.node != local.node) {
            if registry
                .groups
                .values()
                .filter(|g| g.scope != route.scope)
                .flat_map(|g| &g.peers)
                .any(|p| p.replica.node == peer.replica.node && !p.same_host(peer))
            {
                return Err(TransportError::StalePeer);
            }
        }
        let physical: Vec<_> = route
            .peers
            .iter()
            .filter(|peer| peer.replica.node != local.node)
            .map(RaftPeerNode::from)
            .collect();
        for peer in &physical {
            if registry
                .query_groups
                .values()
                .flat_map(|view| &view.peers)
                .any(|other| other.replica.node == peer.node && !peer.same_host(other))
                || registry
                    .origins
                    .values()
                    .filter_map(|grant| grant.peer.as_ref())
                    .any(|other| other.node == peer.node && other != peer)
            {
                return Err(TransportError::StalePeer);
            }
        }
        let starts = state.prepare_pools(&mut registry, &physical)?;
        registry.groups.insert(route.scope.clone(), Arc::new(route));
        registry.prune_pools();
        drop(registry);
        state.start_pools(starts)?;
        Ok(())
    }

    pub fn remove_group(&self, scope: &GroupScope) -> Result<(), TransportError> {
        let state = &self.handle.0;
        let mut registry = state.registry.lock().map_err(|_| TransportError::Closed)?;
        state.admit(&registry)?;
        registry.groups.remove(scope);
        registry.prune_pools();
        drop(registry);
        Ok(())
    }

    /// Queue without waiting on a slow peer. The returned delivery owns the
    /// completion only; queued/in-flight bytes remain charged if it is dropped.
    /// Immediate refusal has not delivered a message; the dispatcher must retain
    /// or report it as unreachable. Accepted queue failures are reported here.
    pub fn submit(&self, scope: &GroupScope, message: Message) -> Result<Delivery, TransportError> {
        let state = &self.handle.0;
        let lane = frame::classify(&message)?;
        let size = message.compute_size() as usize;
        if size > frame::payload_limit(lane, &state.options) {
            return Err(TransportError::Limit);
        }
        let registry = state.registry.lock().map_err(|_| TransportError::Closed)?;
        state.admit(&registry)?;
        let route = registry
            .groups
            .get(scope)
            .ok_or(TransportError::UnknownGroup)?
            .clone();
        let local = state
            .runtime
            .log()
            .group(scope)
            .map_err(|_| TransportError::UnknownGroup)?
            .identity()
            .clone();
        if message.from != local.member.get() {
            return Err(TransportError::Identity);
        }
        let peer = route
            .peers
            .iter()
            .find(|p| p.replica.member.get() == message.to)
            .ok_or(TransportError::Identity)?
            .clone();
        if peer.replica.node == local.node {
            return Err(TransportError::Identity);
        }
        let pool = registry
            .pools
            .get(&peer.replica.node)
            .ok_or(TransportError::StalePeer)?
            .clone();
        drop(registry);
        let charge = size + state.options.max_header_bytes + frame::PREFIX + frame::TAG;
        let node_permit = state
            .outgoing
            .lane(lane)
            .acquire(charge)
            .ok_or(TransportError::Overloaded)?;
        let peer_permit = pool
            .outgoing
            .lane(lane)
            .acquire(charge)
            .ok_or(TransportError::Overloaded)?;
        // Encoding and hashing bulk data must not hold the shared registry
        // mutex or allocate decoded Entry copies on the sender.
        let body = message
            .write_to_bytes()
            .map_err(|_| TransportError::Protocol)?;
        let wire_route = Route::new(
            &local,
            state.auth.source(),
            &peer.replica,
            &peer.label,
            route.schema_digest,
        )?;
        frame::scan_message(&body, state.options.max_entries)?;
        let mut header = RequestHeader::new(wire_route, 1, lane, &body);
        let registry = state.registry.lock().map_err(|_| TransportError::Closed)?;
        state.admit(&registry)?;
        if !registry
            .groups
            .get(scope)
            .is_some_and(|r| Arc::ptr_eq(r, &route))
            || !registry
                .pools
                .get(&peer.replica.node)
                .is_some_and(|p| Arc::ptr_eq(p, &pool))
        {
            return Err(TransportError::StalePeer);
        }
        // Assign and enqueue under one short lock so concurrent senders cannot
        // invert the authenticated sequence on a shared connection.
        let sequence = state
            .sequence
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_add(1))
            .map_err(|_| TransportError::Closed)?
            + 1;
        header.set_sequence(sequence);
        let (result, wait) = oneshot::channel();
        let request = SendRequest {
            _source: None,
            route: SendRoute::Legacy {
                scope: scope.clone(),
                route,
                peer: peer.clone(),
            },
            member: peer.replica.member,
            header,
            body,
            snapshot: message.get_msg_type() == MessageType::MsgSnapshot,
            result: Some(result),
            queued: Some(state.performance.timer(match lane {
                Lane::Control => Operation::ControlQueue,
                Lane::Data => Operation::DataQueue,
            })),
            _node: node_permit,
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

    pub fn usage(&self) -> TransportUsage {
        self.handle.0.usage()
    }

    pub fn peer_usage(&self, node: NodeId) -> Result<TransportUsage, TransportError> {
        let state = &self.handle.0;
        let registry = state.registry.lock().map_err(|_| TransportError::Closed)?;
        let pool = registry.pools.get(&node).ok_or(TransportError::StalePeer)?;
        let (cb, ci) = pool.outgoing.control.usage();
        let (db, di) = pool.outgoing.data.usage();
        let (rcb, rci) = pool.incoming.control.usage();
        let (rdb, rdi) = pool.incoming.data.usage();
        let (qb, qi) = pool.outgoing.query.usage();
        let (rqb, rqi) = pool.incoming.query.usage();
        Ok(TransportUsage {
            control_bytes: cb + rcb,
            data_bytes: db + rdb,
            control_items: ci + rci,
            data_items: di + rdi,
            query_bytes: qb + rqb,
            query_items: qi + rqi,
            ..Default::default()
        })
    }

    pub(crate) async fn seed_control_until<T>(
        &self,
        deadline: u64,
        future: impl Future<Output = Result<T, TransportError>>,
    ) -> Result<T, TransportError> {
        self.handle.0.seed_until(deadline, future).await
    }

    pub(crate) fn seed_deadline(&self) -> Result<u64, TransportError> {
        let state = &self.handle.0;
        Ok(state
            .domain
            .mono_ms()
            .map_err(|_| TransportError::Closed)?
            .saturating_add(state.options.snapshot_timeout_ms))
    }

    /// Release sockets, queued permits and worker resources. Domain shutdown
    /// additionally joins the owning execution-domain task registry.
    pub async fn close(&self) {
        let state = &self.handle.0;
        state.stop();
        loop {
            let done = state.done.notified();
            tokio::pin!(done);
            done.as_mut().enable();
            if state.lifecycle_registry().tasks == 0 {
                return;
            }
            done.await;
        }
    }
}

fn lane_index(lane: Lane) -> usize {
    match lane {
        Lane::Control => 0,
        Lane::Data => 1,
    }
}

impl State {
    async fn seed_until<T>(
        &self,
        deadline: u64,
        future: impl Future<Output = Result<T, TransportError>>,
    ) -> Result<T, TransportError> {
        let now = self.domain.mono_ms().map_err(|_| TransportError::Closed)?;
        let mut stopped = self.stop.subscribe();
        if now >= deadline {
            return Err(TransportError::Timeout);
        }
        if *stopped.borrow() {
            return Err(TransportError::Closed);
        }
        let timer = self
            .domain
            .sleep_until(deadline)
            .map_err(|_| TransportError::Closed)?;
        let result = crate::asyncrt::select! {
            _ = timer => Err(TransportError::Timeout),
            _ = stopped.changed() => Err(TransportError::Closed),
            result = future => result,
        };
        // A poll can cross expiry before yielding its ready success or error.
        // Selection alone cannot enforce the original deadline after that poll.
        if self.domain.mono_ms().map_err(|_| TransportError::Closed)? >= deadline {
            return Err(TransportError::Timeout);
        }
        result
    }

    async fn seed_io<T>(
        &self,
        deadline: u64,
        future: impl Future<Output = Result<T, TransportError>>,
    ) -> Result<T, TransportError> {
        let now = self.domain.mono_ms().map_err(|_| TransportError::Closed)?;
        if now >= deadline {
            return Err(TransportError::Timeout);
        }
        let timer = self
            .domain
            .sleep_until(deadline)
            .map_err(|_| TransportError::Closed)?;
        let result = crate::asyncrt::select! {
            _ = timer => Err(TransportError::Timeout),
            result = self.bounded(None, future) => result,
        };
        if self.domain.mono_ms().map_err(|_| TransportError::Closed)? >= deadline {
            return Err(TransportError::Timeout);
        }
        result
    }

    /// Reserve every worker before mutating a view. Callers perform all other
    /// fallible validation first, release the registry lock, then start workers.
    fn prepare_pools(
        self: &Arc<Self>,
        registry: &mut Registry,
        peers: &[RaftPeerNode],
    ) -> Result<Vec<PoolStart>, TransportError> {
        let new_nodes = peers
            .iter()
            .filter(|peer| !registry.pools.contains_key(&peer.node))
            .count();
        let replacing = peers
            .iter()
            .filter(|peer| {
                registry
                    .pools
                    .get(&peer.node)
                    .is_none_or(|pool| pool.peer != **peer)
            })
            .count();
        if registry.pools.len() + new_nodes > self.options.max_peers
            || registry.tasks + 3 * replacing > self.task_limit()
        {
            return Err(TransportError::Overloaded);
        }
        let mut starts = Vec::new();
        for peer in peers {
            if registry
                .pools
                .get(&peer.node)
                .is_some_and(|pool| pool.peer == *peer)
            {
                continue;
            }
            // Metadata-only and routed work for one physical peer share the
            // same incoming query bank, including work from a retiring boot.
            let incoming_query = registry
                .seed_peers
                .get(&peer.node)
                .map(|seed| seed.incoming_query.clone())
                .or_else(|| {
                    registry
                        .pools
                        .get(&peer.node)
                        .map(|pool| pool.incoming.query.clone())
                })
                .unwrap_or_else(|| {
                    Budget::new(
                        self.options.peer_query_bytes,
                        self.options.max_connections_per_lane,
                    )
                });
            if let Some(old) = registry.pools.remove(&peer.node) {
                old.stop.send_replace(true);
            }
            let (control, crx) = mailbox::channel(self.options.queue_items);
            let (data, drx) = mailbox::channel(self.options.queue_items);
            let (query, qrx) = mailbox::channel(self.options.queue_items);
            let (stop, _) = watch::channel(false);
            let pool = Arc::new(Pool {
                peer: peer.clone(),
                tx: [control, data],
                query,
                stop,
                outgoing: Banks::new(
                    self.options.peer_control_bytes,
                    self.options.peer_data_bytes,
                    self.options.peer_query_bytes,
                    self.options.queue_items,
                ),
                incoming: Banks::with_query(
                    self.options.peer_control_bytes,
                    self.options.peer_data_bytes,
                    incoming_query,
                    self.options.max_connections_per_lane,
                ),
            });
            registry.tasks += 3;
            starts.push(PoolStart {
                pool: pool.clone(),
                control: crx,
                data: drx,
                query: qrx,
                guards: [
                    TaskGuard(self.clone()),
                    TaskGuard(self.clone()),
                    TaskGuard(self.clone()),
                ],
            });
            registry.pools.insert(peer.node, pool);
        }
        Ok(starts)
    }

    fn start_pools(self: &Arc<Self>, starts: Vec<PoolStart>) -> Result<(), TransportError> {
        for start in starts {
            let PoolStart {
                pool,
                control,
                data,
                query,
                guards: [cg, dg, qg],
            } = start;
            for (lane, rx, guard) in [(Lane::Control, control, cg), (Lane::Data, data, dg)] {
                let worker = self.clone();
                let pool = pool.clone();
                self.spawn_reserved(guard, async move {
                    worker.send_loop(pool, lane, rx).await;
                })?;
            }
            let worker = self.clone();
            self.spawn_reserved(qg, async move {
                worker.send_queries(pool, query).await;
            })?;
        }
        Ok(())
    }

    /// Poison closes ordinary admission. Cleanup still reads the real owner
    /// count; a poisoned lock must never stand in for successful resource join.
    fn lifecycle_registry(&self) -> std::sync::MutexGuard<'_, Registry> {
        match self.registry.lock() {
            Ok(registry) => registry,
            Err(poisoned) => {
                let mut registry = poisoned.into_inner();
                registry.closed = true;
                self.stop.send_replace(true);
                registry
            }
        }
    }

    fn admit(&self, registry: &Registry) -> Result<(), TransportError> {
        if registry.closed || self.domain.mono_ms().is_err() || self.runtime.admit().is_err() {
            Err(TransportError::Closed)
        } else {
            Ok(())
        }
    }

    fn task_limit(&self) -> usize {
        // Prepared-file and receive owners each have a stop observer. Both
        // pairs are bounded node-wide, independently of peer/group count.
        7 + 6 * self.options.max_peers
            + 3 * self.options.max_connections_per_lane
            + usize::from(self.inspection_enabled.load(Ordering::Acquire)) * inspections::SLOTS
    }

    fn stop(&self) {
        let finished = {
            let mut registry = self.lifecycle_registry();
            registry.closed = true;
            registry.leaders.clear();
            registry.tasks == 0
        };
        self.stop.send_replace(true);
        if let Ok(mut gateway) = self.fleet_gateway.lock() {
            gateway.take();
        }
        if let Ok(mut gateways) = self.cell_command_gateways.lock() {
            gateways.clear();
        }
        if let Ok(mut gateways) = self.cell_query_gateways.lock() {
            gateways.clear();
        }
        if finished {
            if let Ok(mut claim) = self.claim.lock() {
                claim.take();
            }
        }
    }

    fn spawn(
        self: &Arc<Self>,
        future: impl Future<Output = ()> + Send + 'static,
    ) -> Result<(), TransportError> {
        let guard = self.reserve_task()?;
        self.spawn_reserved(guard, future)
    }

    fn reserve_task(self: &Arc<Self>) -> Result<TaskGuard, TransportError> {
        let mut registry = self.registry.lock().map_err(|_| TransportError::Closed)?;
        self.admit(&registry)?;
        if registry.tasks >= self.task_limit() {
            return Err(TransportError::Overloaded);
        }
        registry.tasks += 1;
        drop(registry);
        Ok(TaskGuard(self.clone()))
    }

    fn spawn_reserved(
        self: &Arc<Self>,
        guard: TaskGuard,
        future: impl Future<Output = ()> + Send + 'static,
    ) -> Result<(), TransportError> {
        self.domain
            .spawn_detached(
                "raft-transport",
                OwnedTask {
                    future: Box::pin(future),
                    _guard: guard,
                },
            )
            .map_err(|_| TransportError::Closed)?
            .detach();
        Ok(())
    }

    fn usage(&self) -> TransportUsage {
        let (cb, ci) = self.outgoing.control.usage();
        let (db, di) = self.outgoing.data.usage();
        let (rcb, rci) = self.incoming.control.usage();
        let (rdb, rdi) = self.incoming.data.usage();
        let (qb, qi) = self.outgoing.query.usage();
        let (rqb, rqi) = self.incoming.query.usage();
        let registry = self.lifecycle_registry();
        let (inspection_bytes, inspection_items) = self.inspection_metadata.usage();
        TransportUsage {
            inspection_bytes,
            inspection_items,
            control_bytes: cb + rcb,
            data_bytes: db + rdb,
            control_items: ci + rci,
            data_items: di + rdi,
            query_bytes: qb + rqb,
            query_items: qi + rqi,
            tasks: registry.tasks,
            peers: registry.pools.len(),
            groups: registry.groups.len() + registry.physical_groups.len(),
            accepted: self.accepted.load(Ordering::Acquire),
            refused: self.refused.load(Ordering::Acquire),
            failed: self.failed.load(Ordering::Acquire),
        }
    }

    fn current(&self, request: &SendRequest) -> bool {
        match &request.route {
            SendRoute::Legacy { scope, route, peer } => self.current_route(scope, route, peer),
            SendRoute::Physical { route, peer } => self.current_physical(route, peer),
        }
    }

    fn current_route(&self, scope: &GroupScope, route: &Arc<GroupRoute>, peer: &RaftPeer) -> bool {
        self.registry.lock().is_ok_and(|r| {
            self.admit(&r).is_ok()
                && r.groups.get(scope).is_some_and(|g| Arc::ptr_eq(g, route))
                && r.pools
                    .get(&peer.replica.node)
                    .is_some_and(|p| p.peer.same_host(peer))
                && self.runtime.log().group(scope).is_ok_and(|group| {
                    group.read().is_ok_and(|g| {
                        let conf = &g.conf_state;
                        if !g.membership.permits(group.identity())
                            || !g.membership.permits(&peer.replica)
                        {
                            return false;
                        }
                        [group.identity().member.get(), peer.replica.member.get()]
                            .into_iter()
                            .all(|member| {
                                conf.voters
                                    .iter()
                                    .chain(&conf.voters_outgoing)
                                    .chain(&conf.learners)
                                    .chain(&conf.learners_next)
                                    .any(|id| *id == member)
                            })
                    })
                })
        })
    }

    fn authorize(&self, header: &RequestHeader) -> Result<Arc<Pool>, TransportError> {
        self.authorize_route(&header.route)
    }

    fn authorize_route(&self, wire: &Route) -> Result<Arc<Pool>, TransportError> {
        if wire.is_group() {
            return self.authorize_physical(wire);
        }
        let (source, target) = wire.decode()?;
        let registry = self.registry.lock().map_err(|_| TransportError::Closed)?;
        self.admit(&registry)?;
        let route = registry
            .groups
            .get(&target.scope)
            .ok_or(TransportError::UnknownGroup)?;
        let group = self
            .runtime
            .log()
            .group(&target.scope)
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
        let cache = group
            .read()
            .map_err(|e| TransportError::Runtime(e.into()))?;
        if !cache.membership.permits(&source) || !cache.membership.permits(&target) {
            return Err(TransportError::StalePeer);
        }
        let conf = &cache.conf_state;
        for member in [source.member.get(), target.member.get()] {
            if !conf
                .voters
                .iter()
                .chain(&conf.voters_outgoing)
                .chain(&conf.learners)
                .chain(&conf.learners_next)
                .any(|id| *id == member)
            {
                return Err(TransportError::StalePeer);
            }
        }
        registry
            .pools
            .get(&source.node)
            .filter(|p| p.peer.same_host(peer))
            .cloned()
            .ok_or(TransportError::StalePeer)
    }

    async fn bounded<T>(
        &self,
        pool: Option<&Pool>,
        future: impl Future<Output = Result<T, TransportError>>,
    ) -> Result<T, TransportError> {
        let mut stop = self.stop.subscribe();
        let mut peer_stop = pool.map(|p| p.stop.subscribe());
        if *stop.borrow() || peer_stop.as_ref().is_some_and(|s| *s.borrow()) {
            return Err(TransportError::Closed);
        }
        let now = self.domain.mono_ms().map_err(|_| TransportError::Closed)?;
        let mut deadline = self
            .domain
            .sleep_until(now.saturating_add(self.options.io_timeout_ms))
            .map_err(|_| TransportError::Closed)?;
        crate::asyncrt::select! {
            _ = stop.changed() => Err(TransportError::Closed),
            _ = async { match peer_stop.as_mut() { Some(s) => { let _ = s.changed().await; }, None => std::future::pending::<()>().await } } => Err(TransportError::StalePeer),
            _ = &mut deadline => Err(TransportError::Timeout),
            result = future => result,
        }
    }

    async fn listen(self: Arc<Self>, listener: TcpListener, lane: Lane) {
        let slots = if lane == Lane::Control {
            self.control_connections.clone()
        } else {
            self.data_connections.clone()
        };
        let mut stop = self.stop.subscribe();
        loop {
            if *stop.borrow() {
                return;
            }
            let accepted = crate::asyncrt::select! {
                _ = stop.changed() => return,
                accepted = listener.accept() => accepted,
            };
            let Ok((stream, _)) = accepted else {
                return;
            };
            let Ok(slot) = slots.clone().try_acquire_owned() else {
                drop(stream);
                continue;
            };
            let state = self.clone();
            match self.spawn(async move {
                let _slot = slot;
                let _ = state.clone().receive_connection(stream, lane).await;
            }) {
                Ok(()) | Err(TransportError::Overloaded) => (),
                Err(_) => return,
            }
        }
    }

    async fn receive_connection(
        self: Arc<Self>,
        stream: TcpStream,
        lane: Lane,
    ) -> Result<(), TransportError> {
        stream.set_nodelay(true)?;
        let stream = self.observed_socket(stream, lane.into());
        let acceptor = tokio_rustls::TlsAcceptor::from(self.tls.server.clone());
        let mut stream = self
            .bounded(None, async {
                acceptor
                    .accept(stream)
                    .await
                    .map_err(|e| TransportError::Tls(e.to_string()))
            })
            .await?;
        // Mutation budgets include a delayed first prefix and header. Capture
        // this once per connection, without adding a clock read per Raft frame.
        let connected_at = self.domain.mono_ms().map_err(|_| TransportError::Closed)?;
        let exporter = stream
            .get_ref()
            .1
            .export_keying_material([0; 32], frame::EXPORT_LABEL, None)
            .map_err(|e| TransportError::Tls(e.to_string()))?;
        let mut sequence = 0;
        let mut source_host = None;
        let mut control_slot = None;
        loop {
            let mut prefix = [0; frame::PREFIX];
            self.bounded(None, async {
                stream.read_exact(&mut prefix).await?;
                Ok(())
            })
            .await?;
            if &prefix[..4] == node_inspections::REQUEST_MAGIC {
                if lane != Lane::Control
                    || sequence != 0
                    || !self.inspection_enabled.load(Ordering::Acquire)
                {
                    return Err(TransportError::Protocol);
                }
                let exporter = stream
                    .get_ref()
                    .1
                    .export_keying_material([0; 32], node_inspections::EXPORT_LABEL, None)
                    .map_err(|error| TransportError::Tls(error.to_string()))?;
                return self
                    .receive_node_inspection(&mut stream, &exporter, prefix)
                    .await;
            }
            if &prefix[..4] == fleet_actions::REQUEST_MAGIC {
                if lane != Lane::Control
                    || sequence != 0
                    || !self.inspection_enabled.load(Ordering::Acquire)
                {
                    return Err(TransportError::Protocol);
                }
                let exporter = stream
                    .get_ref()
                    .1
                    .export_keying_material([0; 32], fleet_actions::EXPORT_LABEL, None)
                    .map_err(|error| TransportError::Tls(error.to_string()))?;
                return self
                    .receive_fleet_action(&mut stream, &exporter, prefix, connected_at)
                    .await;
            }
            if &prefix[..4] == sessions::REQUEST_MAGIC {
                if lane != Lane::Control || sequence != 0 {
                    return Err(TransportError::Protocol);
                }
                let exporter = stream
                    .get_ref()
                    .1
                    .export_keying_material([0; 32], sessions::EXPORT_LABEL, None)
                    .map_err(|error| TransportError::Tls(error.to_string()))?;
                return self
                    .receive_session(&mut stream, &exporter, prefix, connected_at)
                    .await;
            }
            if &prefix[..4] == parks::REQUEST_MAGIC {
                if lane != Lane::Control || sequence != 0 {
                    return Err(TransportError::Protocol);
                }
                let exporter = stream
                    .get_ref()
                    .1
                    .export_keying_material([0; 32], parks::EXPORT_LABEL, None)
                    .map_err(|error| TransportError::Tls(error.to_string()))?;
                return self
                    .receive_park(&mut stream, &exporter, prefix, connected_at)
                    .await;
            }
            if &prefix[..4] == fleet_stops::REQUEST_MAGIC {
                if lane != Lane::Control
                    || sequence != 0
                    || !self.inspection_enabled.load(Ordering::Acquire)
                {
                    return Err(TransportError::Protocol);
                }
                let exporter = stream
                    .get_ref()
                    .1
                    .export_keying_material([0; 32], fleet_stops::EXPORT_LABEL, None)
                    .map_err(|error| TransportError::Tls(error.to_string()))?;
                return self
                    .receive_fleet_stop(&mut stream, &exporter, prefix, connected_at)
                    .await;
            }
            if &prefix[..4] == fleet_inspections::REQUEST_MAGIC {
                if lane != Lane::Control
                    || sequence != 0
                    || !self.inspection_enabled.load(Ordering::Acquire)
                {
                    return Err(TransportError::Protocol);
                }
                let exporter = stream
                    .get_ref()
                    .1
                    .export_keying_material([0; 32], fleet_inspections::EXPORT_LABEL, None)
                    .map_err(|error| TransportError::Tls(error.to_string()))?;
                return self
                    .receive_fleet_inspection(&mut stream, &exporter, prefix)
                    .await;
            }
            if &prefix[..4] == group_snapshots::seed::REQUEST_MAGIC {
                if lane != Lane::Data || sequence != 0 {
                    return Err(TransportError::Protocol);
                }
                let exporter = stream
                    .get_ref()
                    .1
                    .export_keying_material([0; 32], group_snapshots::seed::EXPORT_LABEL, None)
                    .map_err(|error| TransportError::Tls(error.to_string()))?;
                return self
                    .receive_group_seed(&mut stream, &exporter, prefix)
                    .await;
            }
            if &prefix[..4] == group_snapshots::START_MAGIC {
                if lane != Lane::Data || sequence != 0 {
                    return Err(TransportError::Protocol);
                }
                return self
                    .receive_group_checkpoint(&mut stream, &exporter, prefix)
                    .await;
            }
            if lane == Lane::Control && control_slot.is_none() {
                control_slot = Some(
                    self.consensus_connections
                        .clone()
                        .try_acquire_owned()
                        .map_err(|_| TransportError::Overloaded)?,
                );
            }
            let head = self
                .bounded(
                    None,
                    read_head_after_prefix(&mut stream, &self.options, lane, false, prefix),
                )
                .await?;
            let header = head.request(&self.auth, &exporter)?;
            if header.lane != lane || header.sequence()? <= sequence {
                return Err(TransportError::Replay);
            }
            let host = header.route.source_host()?;
            if source_host.as_ref().is_some_and(|h| *h != host) {
                return Err(TransportError::StalePeer);
            }
            source_host = Some(host);
            sequence = header.sequence()?;
            let pool = match self.authorize(&header) {
                Ok(pool) => pool,
                Err(error) => {
                    self.refused.fetch_add(1, Ordering::Relaxed);
                    let reply = frame::response_head(
                        &self.auth,
                        &exporter,
                        &header,
                        &head.tag,
                        disposition(&error),
                        &self.options,
                    )?;
                    let _ = self.bounded(None, write_head(&mut stream, &reply)).await;
                    // The body remains unread. Close rather than resynchronizing
                    // on attacker-chosen bytes or creating an unknown group.
                    return Err(error);
                }
            };
            let charge = head.payload_len + head.header.len() + frame::PREFIX + frame::TAG;
            let _node = self
                .incoming
                .lane(lane)
                .acquire(charge)
                .ok_or(TransportError::Overloaded)?;
            let _peer = pool
                .incoming
                .lane(lane)
                .acquire(charge)
                .ok_or(TransportError::Overloaded)?;
            let mut body = vec![0; head.payload_len];
            self.bounded(Some(&pool), async {
                stream.read_exact(&mut body).await?;
                Ok(())
            })
            .await?;
            let message = header.verify_body(&body, &self.options)?;
            // Routing/configuration may have changed while reading the body.
            self.authorize(&header)?;
            let admission = self.performance.timer(match lane {
                Lane::Control => Operation::ControlAdmit,
                Lane::Data => Operation::DataAdmit,
            });
            let result = self
                .bounded(Some(&pool), async {
                    self.runtime
                        .admit_route(&header.route, message)
                        .await
                        .map_err(TransportError::from)
                })
                .await;
            admission.finish(result.is_ok());
            let accepted = result.is_ok();
            let status = result
                .as_ref()
                .err()
                .map_or(Disposition::Accepted, disposition);
            let reply = frame::response_head(
                &self.auth,
                &exporter,
                &header,
                &head.tag,
                status,
                &self.options,
            )?;
            self.bounded(Some(&pool), write_head(&mut stream, &reply))
                .await?;
            if accepted {
                self.accepted.fetch_add(1, Ordering::Relaxed);
            } else {
                self.refused.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

fn disposition(error: &TransportError) -> Disposition {
    match error {
        TransportError::UnknownGroup | TransportError::Runtime(RuntimeError::NotFound) => {
            Disposition::UnknownGroup
        }
        TransportError::StalePeer | TransportError::Identity => Disposition::StalePeer,
        TransportError::Overloaded | TransportError::Runtime(RuntimeError::Overloaded) => {
            Disposition::Overloaded
        }
        _ => Disposition::Refused,
    }
}

// Header memory is bounded by the independently limited connection slots. Body
// memory is acquired separately only after header authentication/authorization.
async fn read_head<S: AsyncRead + Unpin>(
    stream: &mut S,
    options: &TransportOptions,
    lane: Lane,
    response: bool,
) -> Result<FrameHead, TransportError> {
    let mut prefix = [0; frame::PREFIX];
    stream.read_exact(&mut prefix).await?;
    read_head_after_prefix(stream, options, lane, response, prefix).await
}

async fn read_head_after_prefix<S: AsyncRead + Unpin>(
    stream: &mut S,
    options: &TransportOptions,
    lane: Lane,
    response: bool,
    prefix: [u8; frame::PREFIX],
) -> Result<FrameHead, TransportError> {
    let (header_len, payload_len) = frame::parse_prefix(&prefix, options, lane, response)?;
    let mut header = vec![0; header_len];
    stream.read_exact(&mut header).await?;
    let mut tag = [0; frame::TAG];
    stream.read_exact(&mut tag).await?;
    Ok(FrameHead {
        prefix,
        header,
        tag,
        payload_len,
    })
}

async fn write_head<S: AsyncWrite + Unpin>(
    stream: &mut S,
    head: &FrameHead,
) -> Result<(), TransportError> {
    write_frame(stream, head, &[]).await
}

async fn write_frame<S: AsyncWrite + Unpin>(
    stream: &mut S,
    head: &FrameHead,
    body: &[u8],
) -> Result<(), TransportError> {
    // TLS otherwise seals a separate record for each small write. Vectored
    // I/O coalesces the frame without copying its bounded payload or changing
    // the authenticated bytes, frame ordering, or per-frame acknowledgement.
    let mut slices = [
        IoSlice::new(&head.prefix),
        IoSlice::new(&head.header),
        IoSlice::new(&head.tag),
        IoSlice::new(body),
    ];
    let mut remaining = &mut slices[..];
    while remaining.iter().any(|slice| !slice.is_empty()) {
        let written = stream.write_vectored(remaining).await?;
        if written == 0 {
            return Err(std::io::Error::from(std::io::ErrorKind::WriteZero).into());
        }
        IoSlice::advance_slices(&mut remaining, written);
    }
    stream.flush().await?;
    Ok(())
}

#[cfg(all(test, not(cellar_internal_tests)))]
#[path = "transport_tests.rs"]
mod tests;
