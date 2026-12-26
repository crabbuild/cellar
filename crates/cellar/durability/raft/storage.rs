// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! One domain-owned engine worker. Every successful mutation has crossed fsync.

use super::cache::{
    genesis, validate_conf, CachedGroup, GroupLog, GroupWrite, SnapshotChange, StoredGroup,
};
use super::cell_groups::{
    reclaim::ReclaimCells, CellGroupApplier, CellGroupReclaimError, CellGroupReclaimLimits,
    CellGroupReclaimReport, PreparedGroupManifest,
};
use super::filesystem::EngineFileSystem;
use super::fleet_stop::{Guard, LifecycleRecord, LifecycleUpdate};
use super::options::{LogOpenMode, ReplicaLogOptions};
use super::performance::{
    Counter as MeasuredCounter, Operation as Measured, Registry as Performance,
};
use super::records::{
    self, GroupRecord, MappingRecord, NodeRecord, RootRecord, GROUP_KEY, ROOT_KEY,
};
use super::spare_files::{self, SpareFiles};
use ::raft::prelude::{ConfState, Entry};
use cellar_logic::cell_group::{GroupHistory, GroupRoute};
use cellar_logic::consensus::{
    EngineInstanceId, GroupScope, MemberId, OperationId, ReplicaIdentity,
};
use cellar_ltx::{FileSystem, HostFileLock};
use protobuf::Message;
use raft_engine::{Command, Engine, LogBatch, MessageExt, ReadableSize, RecoveryMode};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex, RwLock};
use std::time::Duration;
use tokio::sync::{oneshot, Notify};

#[path = "storage_batch.rs"]
mod batch;

#[path = "storage_segment_purge.rs"]
mod segment_purge;
pub use segment_purge::RaftSegmentPurgeReceipt;

#[path = "storage_segments.rs"]
mod segments;
pub use segments::{RaftSegmentFile, RaftSegmentId, RaftSegmentInventory, RaftSegmentQueue};

#[cfg(test)]
#[path = "storage_cell_genesis_tests.rs"]
mod cell_genesis_tests;

#[cfg(test)]
#[path = "storage_genesis_tests.rs"]
mod genesis_tests;

#[cfg(test)]
#[path = "storage_lifecycle_tests.rs"]
mod lifecycle_tests;

const LIFECYCLE_KEY: &[u8] = b"cellar-node-lifecycle";

#[derive(Clone)]
struct EngineCaches {
    log_retention: Arc<super::cell_groups::log_retention::NodeLogRetention>,
    lifecycle: Arc<Mutex<LifecycleRecord>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LogError {
    Invalid(String),
    Io(String),
    Corrupt(String),
    WrongIdentity,
    LostStableState,
    AlreadyExists,
    NotFound,
    Overloaded,
    Closed,
}

impl fmt::Display for LogError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "Raft storage: {self:?}")
    }
}

impl std::error::Error for LogError {}

impl From<std::io::Error> for LogError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error.to_string())
    }
}

fn engine_error(error: raft_engine::Error) -> LogError {
    match error {
        raft_engine::Error::Corruption(_)
        | raft_engine::Error::Codec(_)
        | raft_engine::Error::Protobuf(_) => records::corrupt(error),
        _ => LogError::Io(error.to_string()),
    }
}

impl LogError {
    fn fatal(&self) -> bool {
        matches!(self, Self::Io(_) | Self::Corrupt(_) | Self::LostStableState)
    }
}

#[derive(Clone, Debug)]
pub struct GroupBootstrap {
    pub scope: GroupScope,
    pub member: MemberId,
    pub birth_digest: [u8; 32],
    pub voters: Vec<MemberId>,
    pub learners: Vec<MemberId>,
}

impl GroupBootstrap {
    fn configuration(&self) -> Result<ConfState, LogError> {
        self.scope
            .validate()
            .map_err(|error| LogError::Invalid(error.to_string()))?;
        initial_configuration(self.member, &self.voters, &self.learners)
    }
}

/// Physical genesis for a whole cell range. Construction supplies no membership
/// claim or serving authority; those require the catalog bootstrap protocol.
#[derive(Clone, Debug)]
pub struct CellGroupBootstrap {
    pub route: GroupRoute,
    pub member: MemberId,
    pub voters: Vec<MemberId>,
    pub learners: Vec<MemberId>,
}

impl CellGroupBootstrap {
    fn configuration(&self) -> Result<ConfState, LogError> {
        super::cell_groups::GroupManifest::genesis(self.route.clone())
            .map_err(|error| LogError::Invalid(error.to_string()))?;
        initial_configuration(self.member, &self.voters, &self.learners)
    }
}

fn initial_configuration(
    member: MemberId,
    voters: &[MemberId],
    learners: &[MemberId],
) -> Result<ConfState, LogError> {
    let mut conf = ConfState::default();
    conf.set_voters(voters.iter().map(|id| id.get()).collect());
    conf.set_learners(learners.iter().map(|id| id.get()).collect());
    validate_conf(&conf).map_err(|error| LogError::Invalid(error.to_string()))?;
    super::member_state::GroupMembership::initial(&conf)
        .validate(&conf, 1)
        .map_err(|error| LogError::Invalid(error.to_string()))?;
    if !conf.voters.contains(&member.get()) && !conf.learners.contains(&member.get()) {
        return Err(LogError::WrongIdentity);
    }
    Ok(conf)
}

/// Identity-bound observation of one successfully synced batch. Disjoint queued
/// requests may share a physical sequence; each receipt keeps its original
/// operation and exact ordered group identities.
#[derive(Clone, Debug)]
pub struct SyncReceipt<S = GroupScope> {
    pub operation: OperationId,
    pub sequence: u64,
    pub groups: Vec<ReplicaIdentity<S>>,
}

type Catalog = Arc<RwLock<BTreeMap<GroupHistory, StoredGroup>>>;

fn release_closed_pins(groups: &Catalog) -> Result<(), LogError> {
    let (groups, mut result) = match groups.read() {
        Ok(groups) => (groups, Ok(())),
        Err(error) => (
            error.into_inner(),
            Err(LogError::Corrupt("closed log catalog poisoned".into())),
        ),
    };
    for group in groups.values() {
        let released = group.release_closed_pins();
        result = result.and(released);
    }
    result
}

type Reply<T> = oneshot::Sender<Result<T, LogError>>;

#[derive(Clone)]
pub struct ReplicaLog {
    inner: Arc<LogHandle>,
}

struct LogHandle {
    log_retention: Arc<super::cell_groups::log_retention::NodeLogRetention>,
    snapshot_scratch: cellar_ltx::stream_snapshot::ScratchPool,
    performance: Arc<Performance>,
    instance: std::sync::OnceLock<cellar_logic::consensus::EngineInstanceId>,
    owner: Arc<()>,
    sender: mpsc::SyncSender<Request>,
    domain: crate::asyncrt::DomainToken,
    groups: Catalog,
    pending: Arc<AtomicUsize>,
    pending_items: Arc<AtomicUsize>,
    lifecycle_cache: Arc<Mutex<LifecycleRecord>>,
    options: ReplicaLogOptions,
    settle_periodic_purges: bool,
    closing: Arc<AtomicBool>,
    runtime_claimed: AtomicBool,
    sql_claimed: AtomicBool,
    abort: Arc<AtomicBool>,
    closed: Arc<AtomicBool>,
    terminal: Arc<Terminal>,
}

struct Terminal {
    result: Mutex<Option<Result<(), LogError>>>,
    changed: Notify,
}

impl Terminal {
    async fn wait(&self) -> Result<(), LogError> {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let result = self
                .result
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone();
            if let Some(result) = result {
                return result;
            }
            changed.await;
        }
    }
}

impl Drop for LogHandle {
    fn drop(&mut self) {
        self.abort.store(true, Ordering::Release);
    }
}

struct Permit {
    pending: Arc<AtomicUsize>,
    bytes: usize,
    items: Arc<AtomicUsize>,
}

impl Permit {
    fn acquire(
        pending: Arc<AtomicUsize>,
        bytes: usize,
        maximum: usize,
        items: Arc<AtomicUsize>,
        maximum_items: usize,
    ) -> Result<Self, LogError> {
        items
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                current
                    .checked_add(1)
                    .filter(|&total| total <= maximum_items)
            })
            .map_err(|_| LogError::Overloaded)?;
        let mut permit = Self {
            pending,
            bytes: 0,
            items,
        };
        permit
            .pending
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                current.checked_add(bytes).filter(|&total| total <= maximum)
            })
            .map_err(|_| LogError::Overloaded)?;
        permit.bytes = bytes;
        Ok(permit)
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.pending.fetch_sub(self.bytes, Ordering::AcqRel);
        self.items.fetch_sub(1, Ordering::AcqRel);
    }
}

struct Request {
    queued: super::performance::Timer,
    work: Work,
    _permit: Permit,
}

struct ManagedCells {
    binding: super::member_state::FleetGroupBinding,
    allow_genesis: bool,
    boot: super::fleet_stop::BootBinding,
}

enum ImportedGenesis {
    Recovery(Box<super::cell_groups::RecoverySeed>),
    Transfer(Box<super::cell_groups::TransferSeed>),
}

impl ImportedGenesis {
    fn binding(&self) -> (&CellGroupBootstrap, &super::cell_groups::GroupManifest) {
        match self {
            Self::Recovery(seed) => (seed.bootstrap(), seed.genesis()),
            Self::Transfer(seed) => (seed.bootstrap(), seed.genesis()),
        }
    }

    fn check(
        &self,
        owner: &Arc<()>,
        identity: &ReplicaIdentity<GroupHistory>,
        engine: EngineInstanceId,
    ) -> Result<(), LogError> {
        match self {
            Self::Recovery(seed) => seed.check(owner, identity, engine),
            Self::Transfer(seed) => seed.check(owner, identity, engine),
        }
    }
}

enum Work {
    NodeFence(Reply<u64>),
    Lifecycle(Box<LifecycleUpdate>, Reply<Guard>),
    Create(
        GroupBootstrap,
        Option<Box<super::member_state::FleetGroupBinding>>,
        Reply<GroupLog>,
    ),
    CreateCells(
        CellGroupBootstrap,
        Option<Arc<super::transport::CellGroupSeedGrant>>,
        Option<Box<ManagedCells>>,
        Reply<GroupLog<GroupHistory>>,
    ),
    ImportCells(ImportedGenesis, Reply<GroupLog<GroupHistory>>),
    Persist(OperationId, Vec<GroupWrite>, Reply<SyncReceipt>),
    PersistCells(
        OperationId,
        Vec<GroupWrite<GroupHistory>>,
        Reply<SyncReceipt<GroupHistory>>,
    ),
    ReclaimCells(
        Box<ReclaimCells>,
        MaintenanceLease,
        Reply<Result<CellGroupReclaimReport, CellGroupReclaimError>>,
    ),
    ReclaimSource(
        Box<super::cell_groups::source_reclaim::Permit>,
        Reply<SourceReclaimAck>,
    ),
    SourceStatus(GroupHistory, Reply<Option<SourceReclaimAck>>),
    FinishSource(Box<SourceReclaimAck>, Reply<SourceReclaimAck>),
    ReclaimMember(
        Box<super::cell_groups::member_reclaim::Permit>,
        Reply<MemberReclaimAck>,
    ),
    MemberStatus(GroupHistory, Reply<Option<MemberReclaimAck>>),
    FinishMember(Box<MemberReclaimAck>, Reply<MemberReclaimAck>),
    SegmentInventory(Reply<RaftSegmentInventory>),
    SegmentPurge(u64, Reply<RaftSegmentPurgeReceipt>),
    SegmentPurgeSchedule(Reply<SegmentPurgeSchedule>),
    Purge(Reply<()>),
}

pub(crate) struct SegmentPurgeSchedule {
    pub latest: u64,
    pub due: bool,
}

/// Opaque engine-bound acknowledgement. Only this engine worker creates it.
#[derive(Clone)]
pub(crate) struct SourceReclaimAck {
    owner: Arc<()>,
    record: super::cell_groups::source_reclaim::Record,
}

/// Local engine authority is retained through page/image collection and the
/// caller's root settlement. A deserialized record cannot construct this ack.
#[derive(Clone)]
pub(crate) struct MemberReclaimAck {
    owner: Arc<()>,
    record: super::cell_groups::member_reclaim::Record,
}

impl MemberReclaimAck {
    pub(crate) fn record(&self) -> &super::cell_groups::member_reclaim::Record {
        &self.record
    }

    pub(crate) fn check(&self, log: &ReplicaLog) -> Result<(), LogError> {
        if !Arc::ptr_eq(&self.owner, &log.inner.owner) {
            return Err(LogError::WrongIdentity);
        }
        self.record.validate(
            log.storage_instance()?.bytes(),
            log.limits().node,
            log.limits().disk,
        )
    }
}

impl SourceReclaimAck {
    /// Completed engine/page collection permits dropping bounded in-memory
    /// retirement fences. The permanent source refusal remains in this engine;
    /// this acknowledgement never permits a new mapping for the source.
    pub(crate) fn reclaimed_history(&self, log: &ReplicaLog) -> Result<GroupHistory, LogError> {
        self.check(log)?;
        let history = self.record.source.scope()?;
        if !self.record.complete {
            return Err(LogError::Overloaded);
        }
        match log.cell_group(&history) {
            Err(LogError::NotFound) => Ok(history),
            Ok(_) => Err(LogError::Overloaded),
            Err(error) => Err(error),
        }
    }

    pub(crate) fn record(&self) -> &super::cell_groups::source_reclaim::Record {
        &self.record
    }

    pub(crate) fn check(&self, log: &ReplicaLog) -> Result<(), LogError> {
        if !Arc::ptr_eq(&self.owner, &log.inner.owner) {
            return Err(LogError::WrongIdentity);
        }
        self.record.validate(
            log.storage_instance()?.bytes(),
            log.limits().node,
            log.limits().disk,
        )
    }
}

/// Exclusive consensus ownership; normal release follows a final storage fence.
pub(crate) struct RuntimeLease(Arc<LogHandle>);

/// Held by the SQL owner, physical workers and retained response admission.
pub(crate) struct SqlPoolLease(Arc<LogHandle>);

// Maintenance performs no consensus writes of its own. It may refund an
// unqueued reservation, but an entered operation retains both claims to exit.
struct MaintenanceLease {
    runtime: Option<RuntimeLease>,
    _sql: Arc<SqlPoolLease>,
}

impl Drop for MaintenanceLease {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.release();
        }
    }
}

impl Drop for SqlPoolLease {
    fn drop(&mut self) {
        self.0.sql_claimed.store(false, Ordering::Release);
    }
}

impl RuntimeLease {
    /// Dropping an unfenced worker deliberately leaves the claim poisoned.
    pub(crate) fn release(self) {
        self.0.runtime_claimed.store(false, Ordering::Release);
    }
}

impl ReplicaLog {
    /// Advisory node-wide logical retained-entry debt and reservation use.
    /// This is not physical file accounting or an admission capability.
    pub fn cell_group_log_retention_usage(
        &self,
    ) -> Result<super::cell_groups::CellGroupLogRetentionUsage, LogError> {
        self.admit()?;
        self.inner.log_retention.usage()
    }

    pub(crate) fn performance(&self) -> Arc<Performance> {
        self.inner.performance.clone()
    }

    /// Cumulative observations for this engine and its owning host, if present.
    pub fn performance_snapshot(&self) -> crate::raft::hosting::RaftPerformanceSnapshot {
        self.inner.performance.snapshot()
    }

    /// Stable engine-creation identity, not a vote or group membership proof.
    pub fn storage_instance(&self) -> Result<cellar_logic::consensus::EngineInstanceId, LogError> {
        self.admit()?;
        self.inner.instance.get().copied().ok_or(LogError::Closed)
    }

    /// Allocate a durable node-local directory revision through a nonempty
    /// synced root fence. This cannot settle a Raft group persistence ticket.
    pub async fn reserve_node_revision(&self) -> Result<u64, LogError> {
        self.request(1024, Work::NodeFence).await
    }

    pub(crate) async fn update_lifecycle(
        &self,
        update: LifecycleUpdate,
    ) -> Result<Guard, LogError> {
        self.request(8192, |reply| Work::Lifecycle(Box::new(update), reply))
            .await
    }

    /// Last fsynced local lifecycle state, retained after the engine joins.
    /// This observation alone supplies no physical closure proof.
    pub(crate) fn lifecycle_guard(&self) -> Result<Option<Guard>, LogError> {
        Ok(self
            .inner
            .lifecycle_cache
            .lock()
            .map_err(|_| LogError::Closed)?
            .guard
            .clone())
    }

    pub(crate) fn claim_runtime(&self) -> Result<RuntimeLease, LogError> {
        self.admit()?;
        self.inner
            .runtime_claimed
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| LogError::AlreadyExists)?;
        Ok(RuntimeLease(self.inner.clone()))
    }

    pub(crate) fn claim_sql_pool(&self) -> Result<Arc<SqlPoolLease>, LogError> {
        self.admit()?;
        self.inner
            .sql_claimed
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| LogError::AlreadyExists)?;
        Ok(Arc::new(SqlPoolLease(self.inner.clone())))
    }

    pub(crate) fn domain(&self) -> crate::asyncrt::DomainToken {
        self.inner.domain.clone()
    }

    pub(crate) fn owner(&self) -> Arc<()> {
        self.inner.owner.clone()
    }

    pub(crate) fn limits(&self) -> &ReplicaLogOptions {
        &self.inner.options
    }

    pub async fn open(
        options: ReplicaLogOptions,
        filesystem: Arc<dyn FileSystem>,
    ) -> Result<Self, LogError> {
        Self::open_observed(options, filesystem, None, false).await
    }

    pub(crate) fn snapshot_scratch(&self) -> cellar_ltx::stream_snapshot::ScratchPool {
        self.inner.snapshot_scratch.clone()
    }

    pub(crate) async fn open_observed(
        options: ReplicaLogOptions,
        filesystem: Arc<dyn FileSystem>,
        performance: Option<Arc<Performance>>,
        settle_periodic_purges: bool,
    ) -> Result<Self, LogError> {
        options.validate()?;
        let snapshot_scratch =
            cellar_ltx::stream_snapshot::ScratchPool::new(options.snapshot_scratch)
                .map_err(|e| LogError::Invalid(e.to_string()))?;
        let files = StorageFiles {
            filesystem,
            snapshot_scratch: snapshot_scratch.clone(),
        };
        let domain = crate::asyncrt::services()
            .domain_token()
            .ok_or(LogError::Closed)?;
        let performance = performance.unwrap_or_else(|| Performance::new(domain.clone()));
        let (sender, receiver) = mpsc::sync_channel(options.queue_capacity);
        let (ready, wait) = oneshot::channel();
        let groups = Arc::new(RwLock::new(BTreeMap::new()));
        let closed = Arc::new(AtomicBool::new(false));
        let log_retention = super::cell_groups::log_retention::NodeLogRetention::new(
            options.cell_group_retention,
            closed.clone(),
        );
        let abort = Arc::new(AtomicBool::new(false));
        let terminal = Arc::new(Terminal {
            result: Mutex::new(None),
            changed: Notify::new(),
        });
        let closing = Arc::new(AtomicBool::new(false));
        let owner = Arc::new(());
        let lifecycle_cache = Arc::new(Mutex::new(LifecycleRecord::empty()));
        let handle = Self {
            inner: Arc::new(LogHandle {
                log_retention: log_retention.clone(),
                snapshot_scratch,
                performance: performance.clone(),
                instance: std::sync::OnceLock::new(),
                owner: owner.clone(),
                sender,
                domain: domain.clone(),
                groups: groups.clone(),
                pending: Arc::new(AtomicUsize::new(0)),
                pending_items: Arc::new(AtomicUsize::new(0)),
                lifecycle_cache: lifecycle_cache.clone(),
                options: options.clone(),
                settle_periodic_purges,
                closing: closing.clone(),
                runtime_claimed: AtomicBool::new(false),
                sql_claimed: AtomicBool::new(false),
                abort: abort.clone(),
                closed: closed.clone(),
                terminal: terminal.clone(),
            }),
        };
        let worker_domain = domain.clone();
        // The task registry joins begun blocking work on domain shutdown even
        // if the open waiter or public handle is dropped.
        let _worker = domain
            .blocking(move || {
                struct ClosedOnDrop(Arc<AtomicBool>, Arc<Terminal>, Catalog);

                impl Drop for ClosedOnDrop {
                    fn drop(&mut self) {
                        self.0.store(true, Ordering::Release);
                        let _ = release_closed_pins(&self.2);
                        // Worker/resources unwind before this outer guard. A
                        // panic may close admission early, but cannot fake join.
                        let mut terminal = self
                            .1
                            .result
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        if terminal.is_none() {
                            *terminal = Some(Err(LogError::Closed));
                        }
                        drop(terminal);
                        self.1.changed.notify_waiters();
                    }
                }
                let guard = ClosedOnDrop(closed.clone(), terminal.clone(), groups.clone());
                let result = Worker::open(
                    options,
                    files,
                    groups,
                    owner,
                    closed.clone(),
                    EngineCaches {
                        log_retention,
                        lifecycle: lifecycle_cache,
                    },
                    performance,
                );
                let mut worker = match result {
                    Ok(worker) => worker,
                    Err(error) => {
                        let _ = ready.send(Err(error));
                        return;
                    }
                };
                let instance = worker
                    .root
                    .identity
                    .instance(worker.options.node, worker.options.disk);
                if ready.send(instance).is_err() {
                    return;
                }
                let result = worker.run(
                    receiver,
                    &worker_domain,
                    &abort,
                    &closing,
                    settle_periodic_purges,
                );
                closed.store(true, Ordering::Release);
                // Engine drop joins its metrics thread; directory locks are owned
                // by this same worker and cannot outlive its completion.
                drop(worker);
                // Closed public metadata handles may outlive this worker. They
                // must not keep image/page-directory locks through cache pins.
                let result = result.and(release_closed_pins(&guard.2));
                *terminal
                    .result
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(result);
                terminal.changed.notify_waiters();
            })
            .map_err(|_| LogError::Closed)?;
        let instance = wait.await.map_err(|_| LogError::Closed)??;
        handle
            .inner
            .instance
            .set(instance)
            .map_err(|_| LogError::WrongIdentity)?;
        handle.admit()?;
        Ok(handle)
    }

    pub(crate) fn group_count(&self) -> Result<usize, LogError> {
        self.group_count_with_pending(None)
    }

    /// Count an admitted slot once while ownership transfers to the durable
    /// catalog. One lock prevents a sync racing two independent observations.
    pub(crate) fn group_count_with_pending(
        &self,
        pending: Option<&GroupScope>,
    ) -> Result<usize, LogError> {
        self.admit()?;
        let groups = self.inner.groups.read().map_err(|_| LogError::Closed)?;
        let additional = match pending {
            Some(scope) => {
                scope.validate().map_err(|_| LogError::WrongIdentity)?;
                match groups.get(&GroupHistory::from(scope)) {
                    Some(group) => {
                        if &group.as_cell()?.identity.scope != scope {
                            return Err(LogError::WrongIdentity);
                        }
                        false
                    }
                    None => true,
                }
            }
            None => false,
        };
        groups
            .len()
            .checked_add(usize::from(additional))
            .ok_or(LogError::Overloaded)
    }

    pub fn groups(&self) -> Result<Vec<GroupLog>, LogError> {
        self.admit()?;
        self.inner
            .groups
            .read()
            .map_err(|_| LogError::Closed)?
            .values()
            .map(|group| group.as_cell().cloned())
            .collect()
    }

    pub fn cell_groups(&self) -> Result<Vec<GroupLog<GroupHistory>>, LogError> {
        self.admit()?;
        self.inner
            .groups
            .read()
            .map_err(|_| LogError::Closed)?
            .values()
            .map(|group| group.as_cells().cloned())
            .collect()
    }

    /// Reconcile every physical group in this engine, then collect a bounded
    /// batch of unselected image/page files. Supply one exact applier per group,
    /// including unattached/retired groups, and every additional durable archive
    /// or transition root. Image stores must belong exclusively to this node
    /// engine. Live reader/transfer pins remain protected independently.
    ///
    /// Runtime and SQL ownership must have joined shutdown before maintenance;
    /// the engine reserves both claims until verification/deletion finishes.
    /// A busy applier refuses instead of waiting. Cancellation retains work and admission;
    /// log.close() joins physical completion. This supplies no serving, archive
    /// coverage, log truncation or voting authority.
    pub async fn reclaim_cell_storage(
        &self,
        appliers: Vec<CellGroupApplier>,
        retained: Vec<PreparedGroupManifest>,
        limits: CellGroupReclaimLimits,
    ) -> Result<CellGroupReclaimReport, CellGroupReclaimError> {
        let work = ReclaimCells::new(appliers, retained, limits)?;
        let bytes = work.reservation_bytes()?;
        let runtime = self.claim_runtime().map_err(|e| match e {
            LogError::AlreadyExists => CellGroupReclaimError::Busy,
            e => CellGroupReclaimError::Log(e),
        })?;
        let sql = match self.claim_sql_pool() {
            Ok(sql) => sql,
            Err(error) => {
                runtime.release();
                return Err(match error {
                    LogError::AlreadyExists => CellGroupReclaimError::Busy,
                    e => CellGroupReclaimError::Log(e),
                });
            }
        };
        let lease = MaintenanceLease {
            runtime: Some(runtime),
            _sql: sql,
        };
        self.request(bytes, |reply| {
            Work::ReclaimCells(Box::new(work), lease, reply)
        })
        .await
        .map_err(CellGroupReclaimError::Log)?
    }

    pub fn cell_group(&self, history: &GroupHistory) -> Result<GroupLog<GroupHistory>, LogError> {
        self.admit()?;
        self.inner
            .groups
            .read()
            .map_err(|_| LogError::Closed)?
            .get(history)
            .ok_or(LogError::NotFound)?
            .as_cells()
            .cloned()
    }

    pub async fn create_cell_group(
        &self,
        bootstrap: CellGroupBootstrap,
    ) -> Result<GroupLog<GroupHistory>, LogError> {
        bootstrap.configuration()?;
        self.request(16 * 1024, |reply| {
            Work::CreateCells(bootstrap, None, None, reply)
        })
        .await
    }

    pub(crate) async fn stage_cell_group(
        &self,
        bootstrap: CellGroupBootstrap,
        grant: Arc<super::transport::CellGroupSeedGrant>,
    ) -> Result<GroupLog<GroupHistory>, LogError> {
        grant.check_log(self)?;
        self.request(96 * 1024, |reply| {
            Work::CreateCells(bootstrap, Some(grant), None, reply)
        })
        .await
    }

    /// The catalog-selected initial membership and fleet guard are persisted
    /// in the same first engine sync. An existing unguarded history refuses.
    pub(crate) async fn create_managed_cell_group(
        &self,
        bootstrap: CellGroupBootstrap,
        authorization: &super::fleet_catalog::FleetGroupAuthorization,
        boot: &super::fleet_stop::BootBinding,
    ) -> Result<GroupLog<GroupHistory>, LogError> {
        let conf = bootstrap.configuration()?;
        if !authorization.matches_scope(&bootstrap.route.history)
            || authorization.history_digests()
                != (bootstrap.route.birth_digest, bootstrap.route.schema_digest)
        {
            return Err(LogError::WrongIdentity);
        }
        let binding = authorization.binding().clone();
        boot.validate()?;
        if boot.fleet != binding.fleet()
            || boot.catalog != binding.catalog()
            || boot.node != self.limits().node.bytes()
            || boot.disk != self.limits().disk.bytes()
            || boot.engine != self.storage_instance()?.bytes()
            || boot.process != self.limits().process.bytes()
            || self
                .lifecycle_guard()?
                .is_none_or(|guard| !guard.admits_group_start(boot))
        {
            return Err(LogError::WrongIdentity);
        }
        super::member_state::GroupMembership::managed_initial(&conf, binding.clone())?;
        self.request(24 * 1024, |reply| {
            Work::CreateCells(
                bootstrap,
                None,
                Some(Box::new(ManagedCells {
                    binding,
                    allow_genesis: authorization.allows_managed_genesis(),
                    boot: boot.clone(),
                })),
                reply,
            )
        })
        .await
    }

    pub(crate) async fn install_recovery_seed(
        &self,
        seed: super::cell_groups::RecoverySeed,
    ) -> Result<GroupLog<GroupHistory>, LogError> {
        self.install_imported_seed(ImportedGenesis::Recovery(Box::new(seed)))
            .await
    }

    pub(crate) async fn install_transfer_seed(
        &self,
        seed: super::cell_groups::TransferSeed,
    ) -> Result<GroupLog<GroupHistory>, LogError> {
        self.install_imported_seed(ImportedGenesis::Transfer(Box::new(seed)))
            .await
    }

    async fn install_imported_seed(
        &self,
        seed: ImportedGenesis,
    ) -> Result<GroupLog<GroupHistory>, LogError> {
        let (bootstrap, _) = seed.binding();
        let identity = ReplicaIdentity {
            scope: bootstrap.route.history,
            member: bootstrap.member,
            node: self.limits().node,
            disk: self.limits().disk,
            process: self.limits().process,
        };
        seed.check(&self.owner(), &identity, self.storage_instance()?)?;
        self.request(96 * 1024, |reply| Work::ImportCells(seed, reply))
            .await
    }

    /// Read occupied identities and locally durable completed membership under
    /// the engine catalog lock and short per-group cache reads. This catalog is
    /// append-only for an engine instance; retired bindings remain.
    #[cfg(test)]
    pub(crate) fn physical_inventory(
        &self,
        pending: Option<&GroupScope>,
    ) -> Result<super::physical_inventory::RaftPhysicalInventory, LogError> {
        self.admit()?;
        let groups = self.inner.groups.read().map_err(|_| LogError::Closed)?;
        super::physical_inventory::capture(&groups, pending)
    }

    /// Complete physical occupancy for a cell-group engine, including retained
    /// histories and an optional initializing group. This is not serving or
    /// membership authority. Legacy application engines refuse this accessor.
    pub fn cell_group_inventory(
        &self,
        pending: Option<&GroupHistory>,
    ) -> Result<super::physical_inventory::RaftPhysicalInventory, LogError> {
        self.admit()?;
        let groups = self.inner.groups.read().map_err(|_| LogError::Closed)?;
        super::physical_inventory::capture_cells(&groups, pending)
    }

    pub fn group(&self, scope: &GroupScope) -> Result<GroupLog, LogError> {
        self.admit()?;
        scope.validate().map_err(|_| LogError::WrongIdentity)?;
        let groups = self.inner.groups.read().map_err(|_| LogError::Closed)?;
        let group = groups
            .get(&GroupHistory::from(scope))
            .ok_or(LogError::NotFound)?
            .as_cell()?;
        if &group.identity.scope != scope {
            return Err(LogError::WrongIdentity);
        }
        Ok(group.clone())
    }

    pub async fn create_group(&self, bootstrap: GroupBootstrap) -> Result<GroupLog, LogError> {
        bootstrap.configuration()?;
        self.request(4096, |reply| Work::Create(bootstrap, None, reply))
            .await
    }

    pub(crate) async fn create_managed_group(
        &self,
        bootstrap: GroupBootstrap,
        binding: super::member_state::FleetGroupBinding,
    ) -> Result<GroupLog, LogError> {
        let conf = bootstrap.configuration()?;
        if !binding.matches_scope(&bootstrap.scope) {
            return Err(LogError::WrongIdentity);
        }
        super::member_state::GroupMembership::managed_initial(&conf, binding.clone())?;
        self.request(24 * 1024, |reply| {
            Work::Create(bootstrap, Some(Box::new(binding)), reply)
        })
        .await
    }

    pub async fn persist_cells(
        &self,
        operation: OperationId,
        writes: Vec<GroupWrite<GroupHistory>>,
    ) -> Result<SyncReceipt<GroupHistory>, LogError> {
        self.persist_cells_with_admission(operation, writes, || {})
            .await
    }

    /// Notify only after the bounded worker owns the complete request. This
    /// grants no durability proof; the exact SyncReceipt still follows sync.
    pub(crate) async fn persist_cells_with_admission(
        &self,
        operation: OperationId,
        writes: Vec<GroupWrite<GroupHistory>>,
        admitted: impl FnOnce() + Send,
    ) -> Result<SyncReceipt<GroupHistory>, LogError> {
        let bytes = self.write_bytes(operation, &writes)?;
        self.request_with_admission(
            bytes,
            |reply| Work::PersistCells(operation, writes, reply),
            admitted,
        )
        .await
    }

    /// Enable a local irreversible retention requirement before archive I/O.
    /// The fixed nonzero operation correlates only this private idempotent
    /// metadata write. Its receipt is never a business or durability response;
    /// the storage worker assigns the actual durable sync sequence.
    pub(crate) async fn require_cell_group_archive(
        &self,
        history: &GroupHistory,
        activation: Arc<super::cell_groups::archive_compaction::ArchiveActivation>,
    ) -> Result<(), LogError> {
        let group = self.cell_group(history)?;
        activation.drained(&group.archive_compaction)?;
        let required = group.read()?.archive_required;
        if !required {
            let mut write = GroupWrite::new(&group);
            write.require_archive = Some(activation);
            self.persist_cells(OperationId::new(1), vec![write]).await?;
        } else {
            activation.published(&group.archive_compaction)?;
        }
        Ok(())
    }

    pub async fn persist(
        &self,
        operation: OperationId,
        writes: Vec<GroupWrite>,
    ) -> Result<SyncReceipt, LogError> {
        let bytes = self.write_bytes(operation, &writes)?;
        self.request(bytes, |reply| Work::Persist(operation, writes, reply))
            .await
    }

    fn write_bytes<S: Clone>(
        &self,
        operation: OperationId,
        writes: &[GroupWrite<S>],
    ) -> Result<usize, LogError> {
        if operation.get() == 0 {
            return Err(LogError::Invalid("zero persistence operation".into()));
        }
        let mut bytes = 1024_usize;
        for write in writes {
            bytes = bytes
                .checked_add(write.estimated_bytes()?)
                .ok_or(LogError::Overloaded)?;
        }
        if bytes > self.inner.options.max_batch_bytes {
            return Err(LogError::Overloaded);
        }
        Ok(bytes)
    }

    /// Reclaim obsolete shared engine files, retaining every group's live log,
    /// votes and checkpoint. This does not authorize logical compaction.
    pub(crate) async fn reclaim_source(
        &self,
        permit: super::cell_groups::source_reclaim::Permit,
    ) -> Result<SourceReclaimAck, LogError> {
        self.request(32 * 1024, |reply| {
            Work::ReclaimSource(Box::new(permit), reply)
        })
        .await
    }

    pub(crate) async fn reclaim_member(
        &self,
        permit: super::cell_groups::member_reclaim::Permit,
    ) -> Result<MemberReclaimAck, LogError> {
        self.request(32 * 1024, |reply| {
            Work::ReclaimMember(Box::new(permit), reply)
        })
        .await
    }

    pub(crate) async fn member_reclamation(
        &self,
        history: GroupHistory,
    ) -> Result<Option<MemberReclaimAck>, LogError> {
        self.request(4096, |reply| Work::MemberStatus(history, reply))
            .await
    }

    pub(crate) async fn finish_member_reclamation(
        &self,
        ack: MemberReclaimAck,
    ) -> Result<MemberReclaimAck, LogError> {
        ack.check(self)?;
        self.request(4096, |reply| Work::FinishMember(Box::new(ack), reply))
            .await
    }

    pub(crate) async fn source_reclamation(
        &self,
        history: GroupHistory,
    ) -> Result<Option<SourceReclaimAck>, LogError> {
        self.request(4096, |reply| Work::SourceStatus(history, reply))
            .await
    }

    pub(crate) async fn finish_source_reclamation(
        &self,
        ack: SourceReclaimAck,
    ) -> Result<SourceReclaimAck, LogError> {
        ack.check(self)?;
        self.request(4096, |reply| Work::FinishSource(Box::new(ack), reply))
            .await
    }

    /// Sample the engine's segment files in the storage worker, ordered with
    /// writes and purge. The caller owns the returned inventory.
    pub async fn segment_inventory(&self) -> Result<RaftSegmentInventory, LogError> {
        self.request(segments::INVENTORY_BYTES, Work::SegmentInventory)
            .await
    }

    /// Purge with a recoverable file receipt. Numbers start at one and advance
    /// by one per engine. Reusing the current number resumes the pending purge
    /// or returns its exact completed receipt.
    pub async fn purge_segments(&self, number: u64) -> Result<RaftSegmentPurgeReceipt, LogError> {
        self.request(segment_purge::PURGE_BYTES, |reply| {
            Work::SegmentPurge(number, reply)
        })
        .await
    }

    pub(crate) fn settles_periodic_purges(&self) -> bool {
        self.inner.settle_periodic_purges && self.inner.options.purge_interval_ms.is_some()
    }

    pub(crate) async fn segment_purge_schedule(&self) -> Result<SegmentPurgeSchedule, LogError> {
        self.request(1024, Work::SegmentPurgeSchedule).await
    }

    pub async fn purge(&self) -> Result<(), LogError> {
        self.request(1024, Work::Purge).await
    }

    /// Close admission, drain submitted work, fence and join physical storage
    /// ownership. Concurrent/repeated waiters observe the same terminal result;
    /// dropping one waiter does not abandon shutdown. Errors also wait for the
    /// engine and directory locks to be released.
    pub async fn close(&self) -> Result<(), LogError> {
        // The worker owns draining/fencing, independently of every close
        // waiter. Admission-closed is distinct from physically joined.
        self.inner.closing.store(true, Ordering::Release);
        self.inner.terminal.wait().await
    }

    fn admit(&self) -> Result<(), LogError> {
        if self.inner.closing.load(Ordering::Acquire)
            || self.inner.closed.load(Ordering::Acquire)
            || self.inner.domain.mono_ms().is_err()
        {
            return Err(LogError::Closed);
        }
        Ok(())
    }

    async fn request<T>(
        &self,
        bytes: usize,
        build: impl FnOnce(Reply<T>) -> Work,
    ) -> Result<T, LogError> {
        self.request_with_admission(bytes, build, || {}).await
    }

    async fn request_with_admission<T>(
        &self,
        bytes: usize,
        build: impl FnOnce(Reply<T>) -> Work,
        admitted: impl FnOnce() + Send,
    ) -> Result<T, LogError> {
        self.admit()?;
        let permit = Permit::acquire(
            self.inner.pending.clone(),
            bytes,
            self.inner.options.max_pending_bytes,
            self.inner.pending_items.clone(),
            self.inner.options.queue_capacity + 1,
        )?;
        let (reply, wait) = oneshot::channel();
        self.inner
            .sender
            .try_send(Request {
                queued: self.inner.performance.timer(Measured::EngineQueue),
                work: build(reply),
                _permit: permit,
            })
            .map_err(|error| match error {
                mpsc::TrySendError::Full(_) => LogError::Overloaded,
                mpsc::TrySendError::Disconnected(_) => LogError::Closed,
            })?;
        admitted();
        let result = wait.await.map_err(|_| LogError::Closed)?;
        if self.inner.domain.mono_ms().is_err() {
            return Err(LogError::Closed);
        }
        result
    }
}

pub(crate) struct EntryCodec;

impl MessageExt for EntryCodec {
    type Entry = Entry;

    fn index(entry: &Entry) -> u64 {
        entry.index
    }
}

struct Worker {
    log_retention: Arc<super::cell_groups::log_retention::NodeLogRetention>,
    filesystem: Arc<dyn FileSystem>,
    snapshot_scratch: cellar_ltx::stream_snapshot::ScratchPool,
    performance: Arc<Performance>,
    engine: Engine<EngineFileSystem>,
    _directory_lock: HostFileLock,
    options: ReplicaLogOptions,
    root: RootRecord,
    mappings: BTreeMap<u64, MappingRecord>,
    groups: Catalog,
    owner: Arc<()>,
    closed: Arc<AtomicBool>,
    cache_bytes: usize,
    lifecycle: LifecycleRecord,
    lifecycle_cache: Arc<Mutex<LifecycleRecord>>,
    purge_pending: bool,
    segment_purge_number: u64,
    group_commit: batch::GroupCommit,
}

struct StorageFiles {
    filesystem: Arc<dyn FileSystem>,
    snapshot_scratch: cellar_ltx::stream_snapshot::ScratchPool,
}

impl Worker {
    fn open(
        options: ReplicaLogOptions,
        files: StorageFiles,
        groups: Catalog,
        owner: Arc<()>,
        closed: Arc<AtomicBool>,
        caches: EngineCaches,
        performance: Arc<Performance>,
    ) -> Result<Self, LogError> {
        let StorageFiles {
            filesystem: fs,
            snapshot_scratch,
        } = files;
        match options.mode {
            LogOpenMode::Create => create_directory_durably(fs.as_ref(), &options.directory)?,
            LogOpenMode::Resume => match fs.metadata(&options.directory) {
                Ok(metadata) if metadata.is_dir => (),
                Ok(_) => return Err(LogError::LostStableState),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    return Err(LogError::LostStableState)
                }
                Err(error) => return Err(error.into()),
            },
        }
        let directory_lock = fs
            .lock_file(&options.directory.join("CELLAR_LOCK"))
            .map_err(|error| LogError::Io(format!("node directory lock: {error}")))?;
        let marker = options.directory.join("node.json");
        let log_directory = options.directory.join("log");
        let expected = match options.mode {
            LogOpenMode::Create => {
                for entry in fs.read_dir_iter(&options.directory)? {
                    if entry?.file_name != "CELLAR_LOCK" {
                        return Err(LogError::AlreadyExists);
                    }
                }
                let mut nonce = [0; 16];
                use rand::RngCore as _;
                crate::asyncrt::rng("raft-storage-instance").fill_bytes(&mut nonce);
                let instance = cellar_logic::consensus::EngineInstanceId::new(nonce)
                    .map_err(|_| LogError::Invalid("empty storage instance identity".into()))?;
                let expected = NodeRecord::new(options.node, options.disk, instance);
                let mut file = fs.create_new(&marker)?;
                file.write_all(&records::encode(&expected)?)?;
                file.sync_all()?;
                fs.sync_all(&options.directory)?;
                expected
            }
            LogOpenMode::Resume => {
                let mut file = fs.open(&marker).map_err(|_| LogError::LostStableState)?;
                let length = file.file_len()?;
                if length > 4096 {
                    return Err(LogError::Corrupt("oversized node marker".into()));
                }
                let found: NodeRecord = records::decode(&file.read_exact_at(0, length as usize)?)?;
                found.instance(options.node, options.disk)?;
                if !fs
                    .metadata(&log_directory)
                    .map_err(|_| LogError::LostStableState)?
                    .is_dir
                {
                    return Err(LogError::LostStableState);
                }
                found
            }
        };
        // The configured file length can differ from the one the log's files
        // were made with.
        let spare_length = spare_files::recorded_length(fs.as_ref(), &options.directory)?;
        // A sibling of the log: the inventory there names every file.
        let spares = SpareFiles::open(
            fs.clone(),
            options.directory.join("log-spare"),
            options.target_file_bytes,
            crate::asyncrt::services()
                .domain_token()
                .ok_or(LogError::Closed)?,
        )?;
        let config = raft_engine::Config {
            dir: log_directory
                .to_str()
                .ok_or_else(|| LogError::Invalid("non-UTF-8 log directory".into()))?
                .to_owned(),
            recovery_mode: RecoveryMode::AbsoluteConsistency,
            recovery_threads: 1,
            target_file_size: ReadableSize(options.target_file_bytes),
            purge_threshold: ReadableSize(options.purge_threshold_bytes),
            enable_log_recycle: false,
            prefill_for_recycle: false,
            preallocated_file_size: spare_length.map(ReadableSize),
            ..Default::default()
        };
        let engine_files =
            EngineFileSystem::new(fs.clone(), performance.clone()).with_spares(spares);
        let engine =
            Engine::open_with_file_system(config, Arc::new(engine_files)).map_err(engine_error)?;
        // Recovery left no unwritten zeros behind, and no spare is taken yet.
        if spare_length != Some(options.target_file_bytes) {
            spare_files::record_length(fs.as_ref(), &options.directory, options.target_file_bytes)?;
        }
        let root = match options.mode {
            LogOpenMode::Create => {
                let root = RootRecord {
                    identity: expected,
                    next_key: 1,
                    sequence: 0,
                };
                let mut batch = LogBatch::default();
                batch
                    .put(0, ROOT_KEY.to_vec(), records::encode(&root)?)
                    .map_err(engine_error)?;
                batch
                    .put(
                        0,
                        LIFECYCLE_KEY.to_vec(),
                        records::encode(&LifecycleRecord::empty())?,
                    )
                    .map_err(engine_error)?;
                engine.write(&mut batch, true).map_err(engine_error)?;
                fs.sync_all(&log_directory)?;
                fs.sync_all(&options.directory)?;
                root
            }
            LogOpenMode::Resume => {
                let root: RootRecord =
                    records::decode(&engine.get(0, ROOT_KEY).ok_or(LogError::LostStableState)?)?;
                if root.identity != expected || root.next_key == 0 {
                    return Err(LogError::WrongIdentity);
                }
                root
            }
        };
        let bytes = engine
            .get(0, LIFECYCLE_KEY)
            .ok_or(LogError::LostStableState)?;
        if bytes.len() > 4096 {
            return Err(LogError::Corrupt("oversized node lifecycle record".into()));
        }
        let lifecycle: LifecycleRecord = records::decode(&bytes)?;
        lifecycle.validate().map_err(|error| {
            LogError::Corrupt(format!("invalid node lifecycle record: {error}"))
        })?;
        if lifecycle.guard.as_ref().is_some_and(|guard| {
            guard.boot.node != options.node.bytes()
                || guard.boot.disk != options.disk.bytes()
                || guard.boot.engine != root.identity.storage_instance
        }) {
            return Err(LogError::WrongIdentity);
        }
        *caches.lifecycle.lock().map_err(|_| LogError::Closed)? = lifecycle.clone();
        let mut worker = Self {
            log_retention: caches.log_retention,
            filesystem: fs.clone(),
            snapshot_scratch,
            performance,
            engine,
            _directory_lock: directory_lock,
            options,
            root,
            mappings: BTreeMap::new(),
            groups,
            owner,
            closed,
            cache_bytes: 0,
            lifecycle,
            lifecycle_cache: caches.lifecycle,
            // A previous process may have synced compaction without purging.
            purge_pending: true,
            segment_purge_number: 0,
            group_commit: Default::default(),
        };
        worker.recover()?;
        Ok(worker)
    }

    fn recover(&mut self) -> Result<(), LogError> {
        self.cache_bytes = usize::try_from(self.source_budget()?)
            .map_err(|_| LogError::Overloaded)?
            .checked_mul(super::cell_groups::source_reclaim::CACHE_BYTES)
            .ok_or(LogError::Overloaded)?;
        self.cache_bytes = self
            .cache_bytes
            .checked_add(self.recover_segment_purge_cache()?)
            .ok_or(LogError::Overloaded)?;
        if self.cache_bytes > self.options.max_cache_bytes {
            return Err(LogError::Overloaded);
        }
        let mut mappings = Vec::new();
        let mut failure = None;
        self.engine
            .scan_raw_messages(0, Some(b"g:"), Some(b"g;"), false, |key, bytes| {
                if mappings.len() >= self.options.max_groups {
                    failure = Some(LogError::Overloaded);
                    return false;
                }
                let mapping: MappingRecord = match records::decode(bytes) {
                    Ok(mapping) => mapping,
                    Err(error) => {
                        failure = Some(error);
                        return false;
                    }
                };
                match mapping.catalog_key() {
                    Ok(expected) if expected == key => mappings.push(mapping),
                    _ => {
                        failure = Some(LogError::Corrupt("invalid catalog key".into()));
                        return false;
                    }
                }
                true
            })
            .map_err(engine_error)?;
        if let Some(error) = failure {
            return Err(error);
        }
        let mut known = BTreeSet::from([0]);
        let mut application = None;
        for mapping in mappings {
            if self
                .engine
                .get(
                    0,
                    &super::cell_groups::source_reclaim::key(mapping.history()?.group),
                )
                .is_some()
            {
                return Err(LogError::Corrupt(
                    "live mapping also has source tombstone".into(),
                ));
            }
            if let Some(previous) = self.member_status(mapping.history()?)? {
                if !mapping.is_cells()
                    || !previous.record.permits_mapping(
                        mapping.history()?,
                        mapping.birth_digest,
                        mapping.member,
                    )
                {
                    return Err(records::corrupt("live mapping violates member refusal"));
                }
            }
            if application
                .replace(mapping.is_cells())
                .is_some_and(|kind| kind != mapping.is_cells())
            {
                return Err(LogError::Corrupt("mixed engine application domains".into()));
            }
            if mapping.key == 0 || mapping.key >= self.root.next_key || !known.insert(mapping.key) {
                return Err(LogError::Corrupt(
                    "reused or unallocated numeric group key".into(),
                ));
            }
            let bytes = self
                .engine
                .get(mapping.key, GROUP_KEY)
                .ok_or(LogError::LostStableState)?;
            let record: GroupRecord = records::decode(&bytes)?;
            if record.mapping != mapping {
                return Err(LogError::Corrupt("group/catalog identity mismatch".into()));
            }
            let mut cache = record.metadata_cache()?;
            if record.last_index < cache.snapshot.get_metadata().index
                || record.last_index - cache.snapshot.get_metadata().index
                    > self.options.max_entries_per_group as u64
            {
                return Err(LogError::Corrupt("invalid retained log range".into()));
            }
            for index in cache.first_index()..=record.last_index {
                let entry = self
                    .engine
                    .get_entry::<EntryCodec>(mapping.key, index)
                    .map_err(engine_error)?
                    .ok_or_else(|| LogError::Corrupt("missing retained entry".into()))?;
                if entry.index != index {
                    return Err(LogError::Corrupt("misplaced retained entry".into()));
                }
                cache.entries.append(&[entry])?;
                if cache.bytes() > self.options.max_cache_bytes {
                    return Err(LogError::Overloaded);
                }
            }
            if self
                .engine
                .last_index(mapping.key)
                .is_some_and(|index| index != record.last_index)
            {
                return Err(LogError::Corrupt("log tail disagrees with metadata".into()));
            }
            cache.validate(self.options.max_entries_per_group)?;
            let conf =
                ConfState::parse_from_bytes(&mapping.initial_conf).map_err(records::corrupt)?;
            validate_conf(&conf)?;
            self.cache_bytes = self
                .cache_bytes
                .checked_add(cache.bytes())
                .ok_or(LogError::Overloaded)?;
            if self.cache_bytes > self.options.max_cache_bytes {
                return Err(LogError::Overloaded);
            }
            let handle = self.handle(&mapping, cache)?;
            if self
                .groups
                .write()
                .map_err(|_| LogError::Closed)?
                .insert(handle.history(), handle)
                .is_some()
            {
                return Err(LogError::Corrupt("duplicate logical group mapping".into()));
            }
            self.mappings.insert(mapping.key, mapping);
        }
        if self
            .engine
            .raft_groups()
            .into_iter()
            .any(|key| !known.contains(&key))
        {
            return Err(LogError::Corrupt("orphan engine group".into()));
        }
        Ok(())
    }

    fn handle(&self, mapping: &MappingRecord, cache: CachedGroup) -> Result<StoredGroup, LogError> {
        let initial =
            ConfState::parse_from_bytes(&mapping.initial_conf).map_err(records::corrupt)?;
        validate_conf(&initial)?;
        if initial.get_unknown_fields().iter().next().is_some() {
            return Err(LogError::Corrupt(
                "unknown initial configuration fields".into(),
            ));
        }
        if !cache
            .membership
            .same_birth(&super::member_state::GroupMembership::initial(&initial))
        {
            return Err(LogError::Corrupt("member binding birth mismatch".into()));
        }
        mapping.validate_cache(&cache)?;
        if mapping.is_cells() {
            Ok(StoredGroup::Cells(self.scoped_handle(
                mapping,
                cache,
                mapping.history()?,
            )?))
        } else {
            Ok(StoredGroup::Cell(self.scoped_handle(
                mapping,
                cache,
                mapping.application_scope()?,
            )?))
        }
    }

    fn scoped_handle<S>(
        &self,
        mapping: &MappingRecord,
        mut cache: CachedGroup,
        scope: S,
    ) -> Result<GroupLog<S>, LogError> {
        cache.recovery_genesis = mapping.recovery_genesis().cloned().map(Arc::new);
        cache.seed_anchor = mapping.seed_anchor().cloned().map(Arc::new);
        let metadata_bytes =
            records::encode(&GroupRecord::from_cache(mapping.clone(), &cache)?)?.len();
        let log_retention = if mapping.is_cells() {
            Some(
                self.log_retention
                    .register(mapping.key, cache.entries.charge())?,
            )
        } else {
            None
        };
        Ok(GroupLog {
            reclaimed: Arc::new(AtomicBool::new(false)),
            archive_compaction: Arc::new(
                super::cell_groups::archive_compaction::ArchiveCompaction::new(
                    cache.archive_required,
                    log_retention,
                ),
            ),
            consensus_claimed: Arc::new(AtomicBool::new(false)),
            defers_images: Arc::new(AtomicBool::new(false)),
            scratch_directory: self.options.directory.clone(),
            snapshot_scratch: self.snapshot_scratch.clone(),
            filesystem: self.filesystem.clone(),
            key: mapping.key,
            birth_digest: mapping.birth_digest,
            identity: ReplicaIdentity {
                scope,
                node: self.options.node,
                member: MemberId::new(mapping.member).map_err(records::corrupt)?,
                disk: self.options.disk,
                process: self.options.process,
            },
            owner: self.owner.clone(),
            closed: self.closed.clone(),
            cache: Arc::new(RwLock::new(cache)),
            cache_revision: Arc::new(AtomicU64::new(self.root.sequence)),
            metadata_bytes: Arc::new(AtomicUsize::new(metadata_bytes)),
        })
    }

    fn fence(&mut self, batch: &mut LogBatch) -> Result<u64, LogError> {
        let root = self.prepare_fence(batch)?;
        self.write_fenced(batch, root)
    }

    fn prepare_fence(&self, batch: &mut LogBatch) -> Result<RootRecord, LogError> {
        let sequence = self
            .root
            .sequence
            .checked_add(1)
            .ok_or_else(|| LogError::Corrupt("sync sequence exhausted".into()))?;
        let mut root = self.root.clone();
        root.sequence = sequence;
        // A nonempty marker is required: upstream Engine::sync passes an empty
        // batch which does not flush. No false flush proof may escape here.
        batch
            .put(0, ROOT_KEY.to_vec(), records::encode(&root)?)
            .map_err(engine_error)?;
        Ok(root)
    }

    fn write_fenced(&mut self, batch: &mut LogBatch, root: RootRecord) -> Result<u64, LogError> {
        self.engine.write(batch, true).map_err(engine_error)?;
        let sequence = root.sequence;
        self.root = root;
        self.purge_pending = true;
        Ok(sequence)
    }

    fn change_lifecycle(&mut self, update: LifecycleUpdate) -> Result<Guard, LogError> {
        let boot = update.boot();
        if boot.node != self.options.node.bytes()
            || boot.disk != self.options.disk.bytes()
            || boot.process != self.options.process.bytes()
            || boot.engine != self.root.identity.storage_instance
        {
            return Err(LogError::WrongIdentity);
        }
        let next = self.lifecycle.change(update)?;
        let guard = next.guard.clone().ok_or(LogError::WrongIdentity)?;
        if next == self.lifecycle {
            return Ok(guard);
        }
        let bytes = records::encode(&next)?;
        if bytes.len() > 4096 {
            return Err(LogError::Overloaded);
        }
        let mut batch = LogBatch::default();
        batch
            .put(0, LIFECYCLE_KEY.to_vec(), bytes)
            .map_err(engine_error)?;
        self.fence(&mut batch)?;
        self.lifecycle = next;
        *self.lifecycle_cache.lock().map_err(|_| LogError::Closed)? = self.lifecycle.clone();
        Ok(guard)
    }

    fn create(
        &mut self,
        bootstrap: GroupBootstrap,
        binding: Option<super::member_state::FleetGroupBinding>,
    ) -> Result<GroupLog, LogError> {
        let conf = bootstrap.configuration()?;
        if let Some(group) = self
            .groups
            .read()
            .map_err(|_| LogError::Closed)?
            .get(&GroupHistory::from(&bootstrap.scope))
        {
            let group = group.as_cell()?;
            let mapping = self
                .mappings
                .get(&group.key)
                .ok_or(LogError::LostStableState)?;
            if group.identity.scope == bootstrap.scope
                && mapping.member == bootstrap.member.get()
                && mapping.birth_digest == bootstrap.birth_digest
                && mapping.initial_conf == conf.write_to_bytes().map_err(records::corrupt)?
            {
                if let Some(binding) = &binding {
                    let cache = group.read()?;
                    if !cache
                        .membership
                        .fleet_status()
                        .is_some_and(|status| status.binding == *binding)
                        || !super::member_state::members(&cache.conf_state)
                            .contains(&bootstrap.member.get())
                        || !cache.membership.permits(group.identity())
                    {
                        return Err(LogError::WrongIdentity);
                    }
                }
                return Ok(group.clone());
            }
            return Err(LogError::WrongIdentity);
        }
        let mut cache = genesis(conf.clone());
        if let Some(binding) = binding {
            if !binding.matches_scope(&bootstrap.scope) {
                return Err(LogError::WrongIdentity);
            }
            cache.membership =
                super::member_state::GroupMembership::managed_initial(&conf, binding)?;
        }
        self.create_cache(bootstrap, conf, cache)
    }

    fn create_cache(
        &mut self,
        bootstrap: GroupBootstrap,
        conf: ConfState,
        cache: CachedGroup,
    ) -> Result<GroupLog, LogError> {
        let mapping = MappingRecord::new(self.root.next_key, &bootstrap, &conf)?;
        self.insert_mapping(mapping, cache, None)?
            .as_cell()
            .cloned()
    }

    fn create_cells(
        &mut self,
        bootstrap: CellGroupBootstrap,
        seed: Option<&super::transport::CellGroupSeedGrant>,
        managed: Option<ManagedCells>,
    ) -> Result<GroupLog<GroupHistory>, LogError> {
        if seed.is_some() && managed.is_some() {
            return Err(LogError::WrongIdentity);
        }
        if managed.as_ref().is_some_and(|managed| {
            self.lifecycle
                .guard
                .as_ref()
                .is_none_or(|guard| !guard.admits_group_start(&managed.boot))
        }) {
            return Err(LogError::WrongIdentity);
        }
        let conf = if let Some(seed) = seed {
            seed.check(
                &self.owner,
                bootstrap.route.history,
                &ReplicaIdentity {
                    scope: bootstrap.route.history,
                    node: self.options.node,
                    disk: self.options.disk,
                    process: self.options.process,
                    member: bootstrap.member,
                },
            )?;
            seed.check_lifecycle(self.lifecycle.guard.as_ref())?;
            seed.initial_configuration(&bootstrap)?
        } else {
            bootstrap.configuration()?
        };
        if let Some(group) = self
            .groups
            .read()
            .map_err(|_| LogError::Closed)?
            .get(&bootstrap.route.history)
        {
            let group = group.as_cells()?;
            let mapping = self
                .mappings
                .get(&group.key)
                .ok_or(LogError::LostStableState)?;
            let mut expected = MappingRecord::new_cells(group.key, &bootstrap, &conf)?;
            if let Some(anchor) = mapping.seed_anchor() {
                expected = expected.with_seed_anchor(anchor)?;
            }
            if mapping != &expected {
                return Err(LogError::WrongIdentity);
            }
            let cache = group.read()?;
            mapping.validate_cache(&cache)?;
            let binding = managed
                .as_ref()
                .map(|m| &m.binding)
                .or_else(|| seed.and_then(|grant| grant.managed_binding()));
            let staged = seed
                .map(|seed| seed.initial_membership(&conf))
                .transpose()?;
            match (binding, cache.membership.fleet_status()) {
                (Some(binding), Some(status)) if binding == &status.binding => {
                    if seed.is_none()
                        && (!super::member_state::members(&cache.conf_state)
                            .contains(&bootstrap.member.get())
                            || !cache.membership.permits_group(group.identity()))
                    {
                        return Err(LogError::WrongIdentity);
                    }
                }
                (Some(_), None)
                    if staged.as_ref() == Some(&cache.membership)
                        && cache.group_seed.is_none()
                        && cache.applied.position.index.get() == 1
                        && cache.group_manifest.as_ref().is_some_and(|root| {
                            root.root().cells() == 0 && root.position().index.get() == 1
                        }) => {}
                (None, None) => (),
                _ => return Err(LogError::WrongIdentity),
            }
            return Ok(group.clone());
        }
        let mapping = MappingRecord::new_cells(self.root.next_key, &bootstrap, &conf)?;
        let mut cache = genesis(conf.clone());
        if let Some(managed) = managed {
            if !managed.allow_genesis {
                return Err(LogError::WrongIdentity);
            }
            let binding = managed.binding;
            if !binding.matches_scope(&bootstrap.route.history) {
                return Err(LogError::WrongIdentity);
            }
            cache.membership =
                super::member_state::GroupMembership::managed_initial(&conf, binding)?;
        }
        if let Some(seed) = seed {
            // Preserve the source's real genesis/enrollment origin. The learner
            // remains outside this birth configuration until authenticated install.
            cache.membership = seed.initial_membership(&conf)?;
        }
        let bootstrap_history = bootstrap.route.history;
        cache.group_manifest = Some(
            super::cell_groups::GroupManifest::genesis(bootstrap.route)
                .map_err(|error| LogError::Invalid(error.to_string()))?,
        );
        let rejoin = if let Some(previous) = self.member_status(bootstrap_history)? {
            seed.and_then(|grant| grant.managed_binding())
                == Some(previous.record.member.authorization()?.binding())
        } else {
            false
        };
        self.insert_mapping_with_member_admission(mapping, cache, None, rejoin)?
            .as_cells()
            .cloned()
    }

    fn import_cells(
        &mut self,
        seed: &ImportedGenesis,
        domain: &crate::asyncrt::DomainToken,
    ) -> Result<GroupLog<GroupHistory>, LogError> {
        let (bootstrap, marker) = seed.binding();
        seed.check(
            &self.owner,
            &ReplicaIdentity {
                scope: bootstrap.route.history,
                member: bootstrap.member,
                node: self.options.node,
                disk: self.options.disk,
                process: self.options.process,
            },
            EngineInstanceId::new(self.root.identity.storage_instance).map_err(records::corrupt)?,
        )?;
        let conf = bootstrap.configuration()?;
        let guard = self.lifecycle.guard.as_ref();
        let now = domain.mono_ms().map_err(|_| LogError::Closed)?;
        let managed = match seed {
            ImportedGenesis::Recovery(seed) => seed.managed_binding(guard, now)?,
            ImportedGenesis::Transfer(seed) => seed.managed_binding(guard, now)?,
        }
        .map(|binding| {
            super::member_state::GroupMembership::managed_initial(&conf, binding.clone())
        })
        .transpose()?;
        if let Some(group) = self
            .groups
            .read()
            .map_err(|_| LogError::Closed)?
            .get(&bootstrap.route.history)
        {
            let group = group.as_cells()?;
            let expected = MappingRecord::new_imported_cells(group.key, bootstrap, &conf, marker)?;
            let cache = group.read()?;
            if self.mappings.get(&group.key) != Some(&expected)
                || cache.group_manifest.as_ref() != Some(marker)
                || managed
                    .as_ref()
                    .is_some_and(|membership| membership != &cache.membership)
            {
                return Err(LogError::WrongIdentity);
            }
            return Ok(group.clone());
        }
        let mapping =
            MappingRecord::new_imported_cells(self.root.next_key, bootstrap, &conf, marker)?;
        let mut cache = genesis(conf);
        if let Some(membership) = managed {
            cache.membership = membership;
        }
        cache.group_manifest = Some(marker.clone());
        if marker.is_recovery_genesis() {
            cache.recovery_genesis = Some(Arc::new(marker.clone()));
        }
        self.insert_mapping(mapping, cache, Some(seed))?
            .as_cells()
            .cloned()
    }

    fn insert_mapping(
        &mut self,
        mapping: MappingRecord,
        cache: CachedGroup,
        imported: Option<&ImportedGenesis>,
    ) -> Result<StoredGroup, LogError> {
        self.insert_mapping_with_member_admission(mapping, cache, imported, false)
    }

    fn insert_mapping_with_member_admission(
        &mut self,
        mapping: MappingRecord,
        mut cache: CachedGroup,
        imported: Option<&ImportedGenesis>,
        admitted_member: bool,
    ) -> Result<StoredGroup, LogError> {
        let history = mapping.history()?;
        if let Some(previous) = self.member_status(history)? {
            if !admitted_member
                || !previous
                    .record
                    .permits_mapping(history, mapping.birth_digest, mapping.member)
            {
                return Err(LogError::WrongIdentity);
            }
        }
        if self
            .engine
            .get(0, &super::cell_groups::source_reclaim::key(history.group))
            .is_some()
        {
            // Validate the stored refusal as well as refusing identity reuse.
            self.source_status(history)?;
            return Err(LogError::WrongIdentity);
        }
        if self.mappings.len() >= self.options.max_groups {
            return Err(LogError::Overloaded);
        }
        {
            let groups = self.groups.read().map_err(|_| LogError::Closed)?;
            if groups.keys().any(|h| h.group == history.group)
                || groups
                    .values()
                    .any(|group| group.is_cells() != mapping.is_cells())
            {
                return Err(LogError::WrongIdentity);
            }
        }
        let key = self.root.next_key;
        if mapping.key != key {
            return Err(LogError::WrongIdentity);
        }
        let next_key = key.checked_add(1).ok_or(LogError::Overloaded)?;
        cache.validate(self.options.max_entries_per_group)?;
        let bytes = cache.bytes();
        if self
            .cache_bytes
            .checked_add(bytes)
            .is_none_or(|total| total > self.options.max_cache_bytes)
        {
            return Err(LogError::Overloaded);
        }
        let prepared = match imported {
            Some(ImportedGenesis::Recovery(seed)) => Some(seed.prepare(&self.closed)?),
            Some(ImportedGenesis::Transfer(seed)) => Some(seed.prepare(&self.closed)?),
            None => None,
        };
        let mut publication = prepared.map(|(root, publication)| {
            cache.manifest_pins = Some(root.images.clone());
            publication
        });
        let mut batch = LogBatch::default();
        batch
            .put(0, mapping.catalog_key()?, records::encode(&mapping)?)
            .map_err(engine_error)?;
        batch
            .put(
                key,
                GROUP_KEY.to_vec(),
                records::encode(&GroupRecord::from_cache(mapping.clone(), &cache)?)?,
            )
            .map_err(engine_error)?;
        let previous_key = self.root.next_key;
        self.root.next_key = next_key;
        if let Some(publication) = &mut publication {
            publication.arm();
        }
        if let Err(error) = self.fence(&mut batch) {
            self.root.next_key = previous_key;
            return Err(error);
        }
        if let Some(publication) = publication {
            publication
                .commit()
                .map_err(|error| LogError::Io(error.to_string()))?;
        }
        let handle = self.handle(&mapping, cache)?;
        self.groups
            .write()
            .map_err(|_| LogError::Closed)?
            .insert(history, handle.clone());
        self.mappings.insert(key, mapping);
        self.cache_bytes += bytes;
        Ok(handle)
    }

    fn persist<S: Clone>(
        &mut self,
        operation: OperationId,
        writes: &[GroupWrite<S>],
    ) -> Result<SyncReceipt<S>, LogError> {
        let mut unique = BTreeSet::new();
        let mut candidates = Vec::with_capacity(writes.len());
        let mut next_bytes = self.cache_bytes;
        let mut batch = LogBatch::default();
        let mut archive_admissions = Vec::new();
        let mut log_admissions = Vec::new();
        for write in writes {
            if !Arc::ptr_eq(&write.group.owner, &self.owner) || !unique.insert(write.group.key) {
                return Err(LogError::WrongIdentity);
            }
            let mapping = self
                .mappings
                .get(&write.group.key)
                .ok_or(LogError::WrongIdentity)?;
            let old = write.group.read()?;
            if write.checkpoint_admission.is_some()
                && (write.require_archive.is_some()
                    || !matches!(
                        &write.snapshot,
                        Some(SnapshotChange::CellGroupCheckpoint(_))
                    ))
            {
                return Err(LogError::WrongIdentity);
            }
            if let Some(activation) = &write.require_archive {
                activation.drained(&write.group.archive_compaction)?;
            }
            if let Some(SnapshotChange::CellGroupCheckpoint(prepared)) = &write.snapshot {
                let admission = match &write.checkpoint_admission {
                    Some(admission) => {
                        admission.validate(&write.group.archive_compaction, prepared.marker())?;
                        admission.clone()
                    }
                    None => write
                        .group
                        .archive_compaction
                        .admit(prepared.marker())?
                        .ok_or(LogError::Overloaded)?,
                };
                archive_admissions.push(admission);
            }
            let next = old.changed(
                write,
                self.options.max_entries_per_group,
                mapping.history()?,
            )?;
            let persisted_mapping = if let Some(anchor) = &next.seed_anchor {
                if old.group_seed.is_none() && write.seed_grant.is_none() {
                    return Err(LogError::WrongIdentity);
                }
                mapping.with_seed_anchor(anchor)?
            } else {
                mapping.clone()
            };
            if persisted_mapping != *mapping {
                batch
                    .put(
                        0,
                        persisted_mapping.catalog_key()?,
                        records::encode(&persisted_mapping)?,
                    )
                    .map_err(engine_error)?;
            }
            let mut leases = Vec::new();
            if let Some(retention) = write.group.log_retention() {
                let indices: BTreeSet<_> = write.entries.iter().map(|e| e.index).collect();
                if !write
                    .log_reservations
                    .keys()
                    .all(|index| indices.contains(index))
                {
                    return Err(LogError::WrongIdentity);
                }
                for entry in &write.entries {
                    if let Some(lease) = write.log_reservations.get(&entry.index) {
                        lease.validate(retention, entry)?;
                        leases.push(lease.clone());
                    } else if old.entries.get(&entry.index) != Some(entry) {
                        leases.push(retention.reserve_entry(entry)?);
                    }
                }
            } else if !write.log_reservations.is_empty() {
                return Err(LogError::WrongIdentity);
            }
            log_admissions.push(leases);
            next_bytes = next_bytes
                .checked_sub(old.bytes())
                .and_then(|size| size.checked_add(next.bytes()))
                .ok_or(LogError::Overloaded)?;
            if next_bytes > self.options.max_cache_bytes {
                return Err(LogError::Overloaded);
            }
            drop(old);
            if let Some(change) = &write.snapshot {
                match change {
                    SnapshotChange::Install { .. } | SnapshotChange::CellGroup(_) => {
                        batch.add_command(write.group.key, Command::Clean)
                    }
                    SnapshotChange::CellGroupCheckpoint(prepared) => batch.add_command(
                        write.group.key,
                        Command::Compact {
                            index: prepared.snapshot().get_metadata().index + 1,
                        },
                    ),
                    SnapshotChange::Checkpoint(snapshot) => batch.add_command(
                        write.group.key,
                        Command::Compact {
                            index: snapshot.get_metadata().index + 1,
                        },
                    ),
                }
            }
            batch
                .add_entries::<EntryCodec>(write.group.key, &write.entries)
                .map_err(engine_error)?;
            let metadata =
                records::encode(&GroupRecord::from_cache(persisted_mapping.clone(), &next)?)?;
            let metadata_bytes = metadata.len();
            batch
                .put(write.group.key, GROUP_KEY.to_vec(), metadata)
                .map_err(engine_error)?;
            candidates.push((persisted_mapping, next, metadata_bytes));
        }
        // Retain both closures before any engine I/O. Failed preflight drops
        // unarmed reservations; once armed, an unknown outcome keeps both roots
        // and quarantines collection until recovery reconstructs the selection.
        let mut publications = Vec::new();
        for write in writes {
            if let Some(prepared) = write.prepared_group_manifest() {
                let previous = write.group.group_manifest()?;
                let local = matches!(
                    &write.snapshot,
                    Some(SnapshotChange::CellGroupCheckpoint(_))
                );
                let mut pin = prepared
                    .begin_publication(
                        &write.group,
                        previous.as_ref(),
                        local || matches!(&write.snapshot, Some(SnapshotChange::CellGroup(_))),
                    )
                    .map_err(|e| LogError::Invalid(e.to_string()))?;
                if local {
                    pin.preserve_current();
                }
                publications.push(pin);
            }
        }
        for write in writes {
            if let Some(grant) = &write.seed_grant {
                grant.check(
                    &self.owner,
                    self.mappings[&write.group.key].history()?,
                    write.group.identity(),
                )?;
                grant.check_lifecycle(self.lifecycle.guard.as_ref())?;
            }
        }
        // Live apply defers the file and directory syncs of the packs and
        // extents a root references. Complete them before this batch can make
        // that root the recovery selection.
        for write in writes {
            if let Some(prepared) = write.prepared_group_manifest() {
                prepared
                    .barriers
                    .settle()
                    .map_err(|e| LogError::Invalid(e.to_string()))?;
            }
        }
        // Estimates do not replace a check of the actual serialized metadata.
        // Bound the complete encoded batch, including its nonempty root fence,
        // before arming publications or entering physical I/O. An oversized
        // cohort can then fall back to its original requests without ambiguity.
        let root = self.prepare_fence(&mut batch)?;
        if batch.approximate_size() > self.options.max_batch_bytes {
            return Err(LogError::Overloaded);
        }
        for publication in &mut publications {
            publication.arm();
        }
        let sequence = self.write_fenced(&mut batch, root)?;
        // No cache write lock is held during engine I/O. Readers may continue
        // to observe the previous durable prefix while a sync is stalled.
        for (write, (mapping, next, metadata_bytes)) in writes.iter().zip(candidates) {
            let mut cache = write
                .group
                .cache
                .write()
                .map_err(|_| LogError::Corrupt("cache publication lock poisoned".into()))?;
            // The owner may have served newer committed entries since `next`
            // was prepared. This write never takes them back.
            let served = cache.applied_root.take();
            *cache = next;
            cache.keep_applied_root(served);
            write
                .group
                .metadata_bytes
                .store(metadata_bytes, Ordering::Release);
            self.mappings.insert(write.group.key, mapping);
            // Publish invalidation while still holding the cache write lock.
            // A reader observing this revision can only acquire the new cache;
            // an older revision observed before this publication is refreshed
            // on its next lookup. Failed syncs never advance the revision.
            write
                .group
                .cache_revision
                .store(sequence, Ordering::Release);
        }
        for publication in publications {
            publication
                .commit()
                .map_err(|e| LogError::Corrupt(e.to_string()))?;
        }
        for (write, leases) in writes.iter().zip(&log_admissions) {
            if let Some(retention) = write.group.log_retention() {
                let cache = write.group.read()?;
                retention
                    .publish(cache.entries.charge(), leases)
                    .map_err(|error| {
                        LogError::Corrupt(format!("retained log publication: {error}"))
                    })?;
            }
        }
        for write in writes {
            if let Some(activation) = &write.require_archive {
                activation
                    .published(&write.group.archive_compaction)
                    .map_err(|error| {
                        LogError::Corrupt(format!("archive policy publication: {error}"))
                    })?;
            }
        }
        self.cache_bytes = next_bytes;
        self.performance
            .increment(MeasuredCounter::PersistGroups, writes.len() as u64);
        for write in writes {
            self.performance
                .increment(MeasuredCounter::PersistEntries, write.entries.len() as u64);
            for entry in &write.entries {
                self.performance.increment(
                    MeasuredCounter::PersistEntryBytes,
                    u64::from(entry.compute_size()),
                );
            }
        }
        Ok(SyncReceipt {
            operation,
            sequence,
            groups: writes
                .iter()
                .map(|write| write.group.identity.clone())
                .collect(),
        })
    }

    fn source_budget(&self) -> Result<u32, LogError> {
        let Some(bytes) = self
            .engine
            .get(0, super::cell_groups::source_reclaim::BUDGET_KEY)
        else {
            return Ok(0);
        };
        if bytes.len() > 128 {
            return Err(records::corrupt("oversized retired-source budget"));
        }
        let budget: super::cell_groups::source_reclaim::Budget = records::decode(&bytes)?;
        if budget.format != 1 || budget.count == 0 || u64::from(budget.count) >= self.root.next_key
        {
            return Err(records::corrupt("invalid retired-source budget"));
        }
        if budget.count > self.options.max_source_tombstones {
            return Err(LogError::Overloaded);
        }
        Ok(budget.count)
    }

    fn source_status(&self, history: GroupHistory) -> Result<Option<SourceReclaimAck>, LogError> {
        let Some(bytes) = self
            .engine
            .get(0, &super::cell_groups::source_reclaim::key(history.group))
        else {
            return Ok(None);
        };
        if bytes.len() > super::cell_groups::source_reclaim::MAX_RECORD_BYTES
            || self.source_budget()? == 0
        {
            return Err(records::corrupt("source tombstone size or budget"));
        }
        let record: super::cell_groups::source_reclaim::Record = records::decode(&bytes)?;
        record
            .validate(
                self.root.identity.storage_instance,
                self.options.node,
                self.options.disk,
            )
            .map_err(|_| records::corrupt("invalid source tombstone"))?;
        if record.source.scope()? != history {
            return Err(LogError::WrongIdentity);
        }
        if record.old_key >= self.root.next_key
            || record.sequence > self.root.sequence
            || self.engine.get(record.old_key, GROUP_KEY).is_some()
            || self.engine.last_index(record.old_key).is_some()
        {
            return Err(records::corrupt("source tombstone disagrees with engine"));
        }
        Ok(Some(SourceReclaimAck {
            owner: self.owner.clone(),
            record,
        }))
    }

    fn member_status(&self, history: GroupHistory) -> Result<Option<MemberReclaimAck>, LogError> {
        use super::cell_groups::{member_reclaim, source_reclaim};
        let Some(bytes) = self.engine.get(0, &member_reclaim::key(history.group)) else {
            return Ok(None);
        };
        if bytes.len() > source_reclaim::MAX_RECORD_BYTES || self.source_budget()? == 0 {
            return Err(records::corrupt("member fence size or budget"));
        }
        let record: member_reclaim::Record = records::decode(&bytes)?;
        record
            .validate(
                self.root.identity.storage_instance,
                self.options.node,
                self.options.disk,
            )
            .map_err(|_| records::corrupt("invalid member fence"))?;
        if record.member.scope()? != history {
            return Err(LogError::WrongIdentity);
        }
        if record.old_key >= self.root.next_key
            || record.sequence > self.root.sequence
            || self.engine.get(record.old_key, GROUP_KEY).is_some()
            || self.engine.last_index(record.old_key).is_some()
            || self
                .engine
                .get(0, &source_reclaim::key(history.group))
                .is_some()
        {
            return Err(records::corrupt("member fence disagrees with engine"));
        }
        Ok(Some(MemberReclaimAck {
            owner: self.owner.clone(),
            record,
        }))
    }

    fn reclaim_member(
        &mut self,
        permit: super::cell_groups::member_reclaim::Permit,
    ) -> Result<MemberReclaimAck, LogError> {
        use super::cell_groups::{member_reclaim, source_reclaim};
        permit.check(
            &self.owner,
            self.root.identity.storage_instance,
            self.options.node,
            self.options.disk,
        )?;
        let history = permit.member.scope()?;
        let previous = self.member_status(history)?;
        if let Some(previous) = &previous {
            if previous.record.member == permit.member {
                return Ok(previous.clone());
            }
            if !previous
                .record
                .permits_mapping(history, permit.member.birth, permit.member.member)
            {
                return Err(LogError::WrongIdentity);
            }
        }
        if self
            .engine
            .get(0, &source_reclaim::key(history.group))
            .is_some()
        {
            return Err(LogError::WrongIdentity);
        }
        let group = self
            .groups
            .read()
            .map_err(|_| LogError::Closed)?
            .get(&history)
            .ok_or(LogError::NotFound)?
            .as_cells()?
            .clone();
        permit.check_group(&group)?;
        let mapping = self
            .mappings
            .get(&group.key)
            .ok_or(LogError::WrongIdentity)?
            .clone();
        let bytes = group.read()?.bytes();
        let record = member_reclaim::Record {
            format: 1,
            member: permit.member,
            engine: self.root.identity.storage_instance,
            node: self.options.node.bytes(),
            disk: self.options.disk.bytes(),
            old_key: group.key,
            before_groups: u32::try_from(self.mappings.len()).map_err(|_| LogError::Overloaded)?,
            bytes_per_group: permit.bytes_per_group,
            sequence: self
                .root
                .sequence
                .checked_add(1)
                .ok_or(LogError::Overloaded)?,
            complete: false,
        };
        // One bounded high-water fence per group. Repeated removals replace it;
        // all earlier member IDs remain forbidden without growing metadata.
        let extra = u32::from(previous.is_none());
        let count = self
            .source_budget()?
            .checked_add(extra)
            .ok_or(LogError::Overloaded)?;
        if count > self.options.max_source_tombstones {
            return Err(LogError::Overloaded);
        }
        let cache_bytes = self
            .cache_bytes
            .checked_sub(bytes)
            .and_then(|n| n.checked_add(extra as usize * source_reclaim::CACHE_BYTES))
            .ok_or_else(|| records::corrupt("member fence cache accounting"))?;
        if cache_bytes > self.options.max_cache_bytes {
            return Err(LogError::Overloaded);
        }
        let encoded = records::encode(&record)?;
        if encoded.len() > source_reclaim::MAX_RECORD_BYTES {
            return Err(LogError::Overloaded);
        }
        let retention = group.log_retention().ok_or(LogError::WrongIdentity)?;
        let mut batch = LogBatch::default();
        batch
            .put(
                0,
                source_reclaim::BUDGET_KEY.to_vec(),
                records::encode(&source_reclaim::Budget { format: 1, count })?,
            )
            .map_err(engine_error)?;
        batch.add_command(group.key, Command::Clean);
        batch.delete(0, mapping.catalog_key()?);
        batch
            .put(0, member_reclaim::key(history.group), encoded)
            .map_err(engine_error)?;
        retention.freeze_reclamation()?;
        group.reclaimed.store(true, Ordering::Release);
        self.fence(&mut batch)?;
        retention
            .finish_reclamation()
            .map_err(|_| records::corrupt("reclaimed member retention ledger"))?;
        Self::clear_reclaimed_cache(&group)?;
        self.groups
            .write()
            .map_err(|_| records::corrupt("reclaimed member catalog lock"))?
            .remove(&history);
        self.mappings.remove(&group.key);
        self.cache_bytes = cache_bytes;
        Ok(MemberReclaimAck {
            owner: self.owner.clone(),
            record,
        })
    }

    fn finish_member(&mut self, ack: MemberReclaimAck) -> Result<MemberReclaimAck, LogError> {
        if !Arc::ptr_eq(&ack.owner, &self.owner) {
            return Err(LogError::WrongIdentity);
        }
        let mut current = self
            .member_status(ack.record.member.scope()?)?
            .ok_or(LogError::NotFound)?;
        if current.record.member != ack.record.member {
            return Err(LogError::WrongIdentity);
        }
        if !current.record.complete {
            current.record.complete = true;
            current.record.sequence = self
                .root
                .sequence
                .checked_add(1)
                .ok_or(LogError::Overloaded)?;
            let mut batch = LogBatch::default();
            batch
                .put(
                    0,
                    super::cell_groups::member_reclaim::key(current.record.member.scope()?.group),
                    records::encode(&current.record)?,
                )
                .map_err(engine_error)?;
            self.fence(&mut batch)?;
        }
        Ok(current)
    }

    fn clear_reclaimed_cache(group: &GroupLog<GroupHistory>) -> Result<(), LogError> {
        let mut cache = group
            .cache
            .write()
            .map_err(|_| records::corrupt("reclaimed cache lock"))?;
        cache.manifest_pins.take();
        cache.group_manifest.take();
        cache.checkpoint_manifest.take();
        cache.recovery_genesis.take();
        cache.entries = Default::default();
        cache.snapshot = ::raft::prelude::Snapshot::default();
        cache.conf_state = ConfState::default();
        cache.membership = super::member_state::GroupMembership::initial(&cache.conf_state);
        cache.local_park.take();
        cache.applied.image.take();
        Ok(())
    }

    fn reclaim_source(
        &mut self,
        permit: super::cell_groups::source_reclaim::Permit,
    ) -> Result<SourceReclaimAck, LogError> {
        permit.check(
            &self.owner,
            self.root.identity.storage_instance,
            self.options.node,
            self.options.disk,
        )?;
        let history = permit.source.scope()?;
        if let Some(previous) = self.source_status(history)? {
            return if previous.record.source == permit.source {
                Ok(previous)
            } else {
                Err(LogError::WrongIdentity)
            };
        }
        let group = self
            .groups
            .read()
            .map_err(|_| LogError::Closed)?
            .get(&history)
            .ok_or(LogError::NotFound)?
            .as_cells()?
            .clone();
        permit.check_group(&group)?;
        let mapping = self
            .mappings
            .get(&group.key)
            .ok_or(LogError::WrongIdentity)?
            .clone();
        let bytes = group.read()?.bytes();
        let record = super::cell_groups::source_reclaim::Record {
            format: 1,
            source: permit.source,
            engine: self.root.identity.storage_instance,
            node: self.options.node.bytes(),
            disk: self.options.disk.bytes(),
            old_key: group.key,
            sequence: self
                .root
                .sequence
                .checked_add(1)
                .ok_or(LogError::Overloaded)?,
            complete: false,
        };
        let retention = group.log_retention().ok_or(LogError::WrongIdentity)?;
        // A permanent history tombstone subsumes a completed member fence.
        let previous = self.member_status(history)?;
        if previous.as_ref().is_some_and(|ack| {
            !ack.record
                .permits_mapping(history, mapping.birth_digest, mapping.member)
        }) {
            return Err(LogError::WrongIdentity);
        }
        let extra = u32::from(previous.is_none());
        let count = self
            .source_budget()?
            .checked_add(extra)
            .ok_or(LogError::Overloaded)?;
        if count > self.options.max_source_tombstones {
            return Err(LogError::Overloaded);
        }
        let cache_bytes = self
            .cache_bytes
            .checked_sub(bytes)
            .and_then(|n| {
                n.checked_add(extra as usize * super::cell_groups::source_reclaim::CACHE_BYTES)
            })
            .ok_or_else(|| records::corrupt("source cache accounting"))?;
        if cache_bytes > self.options.max_cache_bytes {
            return Err(LogError::Overloaded);
        }
        let encoded = records::encode(&record)?;
        if encoded.len() > super::cell_groups::source_reclaim::MAX_RECORD_BYTES {
            return Err(LogError::Overloaded);
        }
        let mut batch = LogBatch::default();
        batch
            .put(
                0,
                super::cell_groups::source_reclaim::BUDGET_KEY.to_vec(),
                records::encode(&super::cell_groups::source_reclaim::Budget { format: 1, count })?,
            )
            .map_err(engine_error)?;
        batch.delete(0, super::cell_groups::member_reclaim::key(history.group));
        batch.add_command(group.key, Command::Clean);
        batch.delete(0, mapping.catalog_key()?);
        batch
            .put(
                0,
                super::cell_groups::source_reclaim::key(history.group),
                encoded,
            )
            .map_err(engine_error)?;
        retention.freeze_reclamation()?;
        group.reclaimed.store(true, Ordering::Release);
        self.fence(&mut batch)?;
        // No capacity/pin refund precedes the atomic Clean plus refusal record.
        retention
            .finish_reclamation()
            .map_err(|_| records::corrupt("reclaimed retention ledger"))?;
        Self::clear_reclaimed_cache(&group)?;
        self.groups
            .write()
            .map_err(|_| records::corrupt("reclaimed group catalog lock"))?
            .remove(&history);
        self.mappings.remove(&group.key);
        self.cache_bytes = cache_bytes;
        Ok(SourceReclaimAck {
            owner: self.owner.clone(),
            record,
        })
    }

    fn finish_source(&mut self, ack: SourceReclaimAck) -> Result<SourceReclaimAck, LogError> {
        if !Arc::ptr_eq(&ack.owner, &self.owner) {
            return Err(LogError::WrongIdentity);
        }
        let mut current = self
            .source_status(ack.record.source.scope()?)?
            .ok_or(LogError::NotFound)?;
        if current.record.source != ack.record.source {
            return Err(LogError::WrongIdentity);
        }
        if !current.record.complete {
            current.record.complete = true;
            current.record.sequence = self
                .root
                .sequence
                .checked_add(1)
                .ok_or(LogError::Overloaded)?;
            let mut batch = LogBatch::default();
            batch
                .put(
                    0,
                    super::cell_groups::source_reclaim::key(current.record.source.scope()?.group),
                    records::encode(&current.record)?,
                )
                .map_err(engine_error)?;
            self.fence(&mut batch)?;
        }
        Ok(current)
    }

    fn purge(&mut self) -> Result<(), LogError> {
        let timer = self.performance.timer(Measured::EnginePurge);
        let result = (|| {
            // Engine rewriting preserves live entries for every group. Returned
            // candidates are hints, never authority to compact unapplied history.
            let candidates = self.engine.purge_expired_files().map_err(engine_error)?;
            self.fence(&mut LogBatch::default())?;
            // Revisit cold groups the engine could not yet rewrite. Otherwise
            // an idle engine does no further periodic I/O until another write.
            self.purge_pending = !candidates.is_empty();
            Ok(())
        })();
        timer.finish(result.is_ok());
        result
    }

    fn run(
        &mut self,
        receiver: mpsc::Receiver<Request>,
        domain: &crate::asyncrt::DomainToken,
        abort: &AtomicBool,
        closing: &AtomicBool,
        settle_periodic_purges: bool,
    ) -> Result<(), LogError> {
        let mut purge_at = domain
            .mono_ms()
            .map_err(|_| LogError::Closed)?
            .saturating_add(self.options.purge_interval_ms.unwrap_or(0));
        let mut deferred = None;
        loop {
            if abort.load(Ordering::Acquire)
                || self.closed.load(Ordering::Acquire)
                || domain.mono_ms().is_err()
            {
                return Err(LogError::Closed);
            }
            if !settle_periodic_purges && !closing.load(Ordering::Acquire) && self.purge_pending {
                if let Some(interval) = self.options.purge_interval_ms {
                    let now = domain.mono_ms().map_err(|_| LogError::Closed)?;
                    if now >= purge_at {
                        // A no-op engine purge would still add our durable
                        // fence. Match managed scheduling's engine predicate;
                        // every later write rearms this metadata-only check.
                        if self.engine.needs_purge() {
                            self.purge()?;
                        } else {
                            self.purge_pending = false;
                        }
                        purge_at = domain
                            .mono_ms()
                            .map_err(|_| LogError::Closed)?
                            .saturating_add(interval);
                    }
                }
            }
            let received = match deferred.take() {
                Some(request) => Ok(request),
                None => receiver.recv_timeout(Duration::from_millis(10)),
            };
            let request = match received {
                Ok(request) => request,
                Err(mpsc::RecvTimeoutError::Timeout) if closing.load(Ordering::Acquire) => {
                    return self.fence(&mut LogBatch::default()).map(|_| ())
                }
                Err(mpsc::RecvTimeoutError::Timeout) => continue,
                Err(mpsc::RecvTimeoutError::Disconnected) => return Err(LogError::Closed),
            };
            request.queued.finish(true);
            let fatal = match request.work {
                Work::NodeFence(reply) => {
                    let result = self.fence(&mut LogBatch::default());
                    let fatal = result.as_ref().err().filter(|error| error.fatal()).cloned();
                    if fatal.is_some() {
                        self.closed.store(true, Ordering::Release);
                    }
                    let _ = reply.send(result);
                    fatal
                }
                Work::Lifecycle(update, reply) => {
                    let result = match domain.mono_ms() {
                        Ok(now) if now < update.deadline() => self.change_lifecycle(*update),
                        Ok(_) => Err(LogError::Invalid("expired node lifecycle command".into())),
                        Err(_) => Err(LogError::Closed),
                    };
                    let fatal = result.as_ref().err().filter(|error| error.fatal()).cloned();
                    if fatal.is_some() {
                        self.closed.store(true, Ordering::Release);
                    }
                    let _ = reply.send(result);
                    fatal
                }
                Work::Create(bootstrap, binding, reply) => {
                    let result = self.create(bootstrap, binding.map(|binding| *binding));
                    let fatal = result.as_ref().err().filter(|error| error.fatal()).cloned();
                    if fatal.is_some() {
                        self.closed.store(true, Ordering::Release);
                    }
                    let _ = reply.send(result);
                    fatal
                }
                Work::CreateCells(bootstrap, seed, binding, reply) => {
                    let result = self.create_cells(bootstrap, seed.as_deref(), binding.map(|b| *b));
                    let fatal = result.as_ref().err().filter(|error| error.fatal()).cloned();
                    if fatal.is_some() {
                        self.closed.store(true, Ordering::Release);
                    }
                    let _ = reply.send(result);
                    fatal
                }
                Work::ImportCells(seed, reply) => {
                    let result = self.import_cells(&seed, domain);
                    let fatal = result.as_ref().err().filter(|error| error.fatal()).cloned();
                    if fatal.is_some() {
                        self.closed.store(true, Ordering::Release);
                    }
                    // Drop the consumed copy before waking the caller. Any
                    // remaining prepared roots keep their admission and pins.
                    drop(seed);
                    let _ = reply.send(result);
                    fatal
                }
                Work::PersistCells(operation, writes, reply) => {
                    let outcome = self.persist_cell_requests(
                        batch::Cells {
                            operation,
                            writes,
                            reply,
                            permit: request._permit,
                        },
                        &receiver,
                        domain,
                    );
                    deferred = outcome.deferred;
                    outcome.fatal
                }
                Work::ReclaimCells(work, lease, reply) => {
                    let result = (|| {
                        let groups = self
                            .groups
                            .read()
                            .map_err(|_| LogError::Closed)?
                            .values()
                            .map(|g| g.as_cells().cloned())
                            .collect::<Result<Vec<_>, _>>()?;
                        Ok(work.run(&self.owner, groups))
                    })();
                    // Physical stores quarantine their own uncertain deletes;
                    // a refused maintenance request cannot relabel log state.
                    drop(lease);
                    let _ = reply.send(result);
                    None
                }
                Work::Persist(operation, writes, reply) => {
                    let timer = self.performance.timer(Measured::EnginePersist);
                    let result = self.persist(operation, &writes);
                    drop(writes);
                    timer.finish(result.is_ok());
                    let fatal = result.as_ref().err().filter(|error| error.fatal()).cloned();
                    if fatal.is_some() {
                        self.closed.store(true, Ordering::Release);
                    }
                    let _ = reply.send(result);
                    fatal
                }
                Work::ReclaimSource(permit, reply) => {
                    let result = self.reclaim_source(*permit);
                    let fatal = result.as_ref().err().filter(|error| error.fatal()).cloned();
                    if fatal.is_some() {
                        self.closed.store(true, Ordering::Release);
                    }
                    let _ = reply.send(result);
                    fatal
                }
                Work::ReclaimMember(permit, reply) => {
                    let result = self.reclaim_member(*permit);
                    let fatal = result.as_ref().err().filter(|error| error.fatal()).cloned();
                    if fatal.is_some() {
                        self.closed.store(true, Ordering::Release);
                    }
                    let _ = reply.send(result);
                    fatal
                }
                Work::MemberStatus(history, reply) => {
                    let result = self.member_status(history);
                    let fatal = result.as_ref().err().filter(|error| error.fatal()).cloned();
                    if fatal.is_some() {
                        self.closed.store(true, Ordering::Release);
                    }
                    let _ = reply.send(result);
                    fatal
                }
                Work::FinishMember(ack, reply) => {
                    let result = self.finish_member(*ack);
                    let fatal = result.as_ref().err().filter(|error| error.fatal()).cloned();
                    if fatal.is_some() {
                        self.closed.store(true, Ordering::Release);
                    }
                    let _ = reply.send(result);
                    fatal
                }
                Work::SourceStatus(history, reply) => {
                    let result = self.source_status(history);
                    let fatal = result.as_ref().err().filter(|error| error.fatal()).cloned();
                    if fatal.is_some() {
                        self.closed.store(true, Ordering::Release);
                    }
                    let _ = reply.send(result);
                    fatal
                }
                Work::FinishSource(ack, reply) => {
                    let result = self.finish_source(*ack);
                    let fatal = result.as_ref().err().filter(|error| error.fatal()).cloned();
                    if fatal.is_some() {
                        self.closed.store(true, Ordering::Release);
                    }
                    let _ = reply.send(result);
                    fatal
                }
                Work::SegmentInventory(reply) => {
                    let _ = reply.send(self.segment_inventory());
                    None
                }
                Work::SegmentPurge(number, reply) => {
                    let sequence = self.root.sequence;
                    let result = self.purge_segments(number);
                    if self.root.sequence != sequence {
                        purge_at = domain
                            .mono_ms()
                            .map_err(|_| LogError::Closed)?
                            .saturating_add(self.options.purge_interval_ms.unwrap_or(0));
                    }
                    let fatal = result.as_ref().err().filter(|error| error.fatal()).cloned();
                    if fatal.is_some() {
                        self.closed.store(true, Ordering::Release);
                    }
                    let _ = reply.send(result);
                    fatal
                }
                Work::SegmentPurgeSchedule(reply) => {
                    let now = domain.mono_ms().map_err(|_| LogError::Closed)?;
                    let _ = reply.send(Ok(SegmentPurgeSchedule {
                        latest: self.segment_purge_number,
                        due: now >= purge_at && self.purge_pending && self.engine.needs_purge(),
                    }));
                    None
                }
                Work::Purge(reply) if settle_periodic_purges => {
                    let _ = reply.send(Err(LogError::Invalid(
                        "managed Raft purge requires settlement".into(),
                    )));
                    None
                }
                Work::Purge(reply) => {
                    let result = self.purge();
                    purge_at = domain
                        .mono_ms()
                        .map_err(|_| LogError::Closed)?
                        .saturating_add(self.options.purge_interval_ms.unwrap_or(0));
                    let fatal = result.as_ref().err().cloned();
                    if fatal.is_some() {
                        self.closed.store(true, Ordering::Release);
                    }
                    let _ = reply.send(result);
                    fatal
                }
            };
            if let Some(error) = fatal {
                return Err(error);
            }
        }
    }
}

fn create_directory_durably(
    fs: &dyn FileSystem,
    directory: &std::path::Path,
) -> Result<(), LogError> {
    let mut missing = Vec::new();
    let mut path = directory;
    loop {
        match fs.metadata(path) {
            Ok(metadata) if metadata.is_dir => break,
            Ok(_) => {
                return Err(LogError::Invalid(
                    "Raft directory ancestor is not a directory".into(),
                ))
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                missing.push(path.to_path_buf())
            }
            Err(error) => return Err(error.into()),
        }
        let parent = parent_directory(path);
        if parent == path || missing.len() > 256 {
            return Err(LogError::Invalid(
                "Raft directory has no usable ancestor".into(),
            ));
        }
        path = parent;
    }
    fs.create_dir_all(directory)?;
    // A directory fsync covers its entries, not the name linking it from its
    // parent. Every newly created ancestor needs both sides of that boundary.
    for path in missing {
        fs.sync_all(&path)?;
        fs.sync_all(parent_directory(&path))?;
    }
    Ok(())
}

fn parent_directory(path: &std::path::Path) -> &std::path::Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(std::path::Path::new("."))
}
