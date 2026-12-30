// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Cell-history admission and commands on the existing fixed node SQL workers.

mod admission;
pub(crate) use admission::{SqlCapacityWait, SqlStageCredit};
pub(super) mod progress;
mod rpc_cache;
mod rpc_commit;
pub(super) use rpc_cache::RpcCache;
pub(crate) use rpc_commit::RpcCommitContext;
mod apply;
mod apply_cache;
mod checkpoint_task;
mod cleanup_task;
mod preparation;
mod warm_readers;
mod warm_writers;
pub(in crate::raft::host_sql) use warm_writers::WarmWriterTracker;
mod workspace_opening;
pub use apply::CellGroupPreparedApply;
pub(in crate::raft::host_sql) use apply::{ApplyRequest, ApplyTasks};
mod query;
pub(crate) use query::{ReadRetention, RegisteredQuery};
#[cfg(test)]
mod settling_tests;
mod worker;
#[cfg(test)]
mod workspace_tests;
pub use query::{CellSqlEffectScan, CellSqlQueryResult, CellSqlReceiptLookup};

use super::{Budget, Envelope, Permit, Pool, ResourceObserver, Worker, WorkerReservation};
use crate::application::consensus::CommandAdmission;
use crate::raft::cell_groups::{
    cell_image_history_digest, CellEnrollmentAuthority, CellEnrollmentState,
    CellExecutionAuthority, CellReconciliationAuthority, EnrollmentRecord, SettlementForecast,
};
use crate::raft::completion::RuntimeError;
use crate::raft::execution::{
    CellCommittedReceipt, CellEnrollmentAttempt, CellEnrollmentResolution, CellPreparedCommand,
    CellPrivateEnrollment, CellPrivateExecutor, CellProposalRejection, CellReconciliation,
    CellStageOutcome, CellSubmissionOutcome, CommandAttempt, ExecutionError, ExecutionLimits,
    PrivateOptions, RootPrivateOptions,
};
use crate::raft::runtime::Terminal;
use crate::raft::storage::ReplicaLog;
use crate::storage::CommandTransaction;
use admission::{Admission, Bytes, CellLease};
use cellule_logic::cell_group::{CellHistory, GroupHistory, GroupRoute};
use cellule_logic::consensus::{CommandFailure, ProposalId};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};
use tokio::sync::{oneshot, Notify};
pub(super) use worker::{Cells, Request};

#[derive(Clone, Copy, Debug, serde::Serialize)]
pub struct CellSqlLimits {
    /// Fixed SQL owners; physical apply shares the independent node admission bank.
    pub workers: usize,
    pub queue_per_worker: usize,
    pub max_pending_cells: usize,
    pub group_pending_cells: usize,
    /// Each of the SQL producer and independent apply budgets has this ceiling.
    /// Configure their combined envelope as twice this value.
    pub node_bytes: usize,
    pub group_bytes: usize,
}

impl CellSqlLimits {
    fn validate(self) -> Result<(), ExecutionError> {
        if !(1..=256).contains(&self.workers)
            || !(1..=4096).contains(&self.queue_per_worker)
            || !(1..=65_536).contains(&self.max_pending_cells)
            || self.group_pending_cells == 0
            || self.group_pending_cells > self.max_pending_cells
            || self.group_bytes == 0
            || self.group_bytes > self.node_bytes
        {
            return Err(ExecutionError::Invalid("cell SQL pool limits"));
        }
        Ok(())
    }
}

/// Extent configuration without a live private workspace. The admitted SQL
/// worker joins domain-owned preparation and cleanup; queued requests do no I/O.
#[derive(Clone)]
pub struct CellSqlRootOptions {
    pub host: cellule_ltx::LtxHost,
    pub sqlite_vfs: Option<String>,
    pub images: cellule_ltx::internal::NodeExtentStore,
    pub query_services: cellule_ltx::generation::ReadServices,
    pub application_digest: [u8; 32],
    pub limits: ExecutionLimits,
    pub cache_directory: std::path::PathBuf,
    pub cache_pool: cellule_ltx::stream_snapshot::ScratchPool,
    pub cache: cellule_ltx::internal::CacheLimits,
}

#[derive(Clone)]
pub enum CellSqlOptions {
    Materialized(PrivateOptions),
    Extents(CellSqlRootOptions),
}

impl CellSqlOptions {
    pub(crate) fn limits(&self) -> ExecutionLimits {
        match self {
            Self::Materialized(o) => o.limits,
            Self::Extents(o) => o.limits,
        }
    }

    fn application_digest(&self) -> [u8; 32] {
        match self {
            Self::Materialized(o) => o.application_digest,
            Self::Extents(o) => o.application_digest,
        }
    }

    fn open_enrollment(
        self,
        root: Option<RootPrivateOptions>,
        authority: CellEnrollmentAuthority,
        root_apply_limits: Option<cellule_ltx::apply::ApplyLimits>,
    ) -> Result<CellPrivateEnrollment, ExecutionError> {
        match (self, root) {
            (Self::Materialized(o), None) => CellPrivateEnrollment::open(o, authority),
            (Self::Extents(_), Some(root)) => CellPrivateEnrollment::open_rooted_with_apply_limits(
                root,
                authority,
                root_apply_limits,
            ),
            _ => Err(ExecutionError::Invalid("SQL workspace preparation kind")),
        }
    }

    fn open(
        self,
        root: Option<RootPrivateOptions>,
        authority: CellExecutionAuthority,
        root_apply_limits: Option<cellule_ltx::apply::ApplyLimits>,
    ) -> Result<CellPrivateExecutor, ExecutionError> {
        match (self, root) {
            (Self::Materialized(o), None) => CellPrivateExecutor::open_cursor_image(o, authority),
            (Self::Extents(_), Some(root)) => CellPrivateExecutor::open_rooted_with_apply_limits(
                root,
                authority,
                root_apply_limits,
            ),
            _ => Err(ExecutionError::Invalid("SQL workspace preparation kind")),
        }
    }
}

impl CellSqlRootOptions {
    #[cfg(test)]
    fn prepare(self, cell: &CellHistory) -> Result<RootPrivateOptions, ExecutionError> {
        self.prepare_workspace(cell, false)
    }

    fn prepare_workspace(
        self,
        cell: &CellHistory,
        growing: bool,
    ) -> Result<RootPrivateOptions, ExecutionError> {
        use cellule_ltx::internal::StoreError;
        use sha2::{Digest, Sha256};
        let history = cell_image_history_digest(cell);
        let bounds = RootPrivateOptions::workspace_bounds(self.limits)?;
        let mut acquired = None;
        for slot in 0..crate::raft::execution::MAX_CURSOR_IMAGES {
            let id = if slot == 0 {
                history
            } else {
                let mut hash = Sha256::new();
                hash.update(b"cellule/raft/cursor-image/1");
                hash.update(history);
                hash.update((slot as u64).to_le_bytes());
                hash.finalize().into()
            };
            let created = if growing {
                self.images.create_growing_workspace(id, bounds)
            } else {
                self.images.create_disposable_workspace(id, bounds)
            };
            match created {
                Ok(workspace) => {
                    acquired = Some(workspace);
                    break;
                }
                Err(StoreError::Busy) => (),
                Err(StoreError::Limit) => return Err(overloaded()),
                Err(error) => return Err(crate::raft::execution::storage(error)),
            }
        }
        let workspace = acquired.ok_or_else(overloaded)?;
        Ok(RootPrivateOptions {
            workspace,
            host: self.host,
            sqlite_vfs: self.sqlite_vfs,
            images: self.images,
            query_services: self.query_services,
            application_digest: self.application_digest,
            limits: self.limits,
            cache_directory: self.cache_directory,
            cache_pool: self.cache_pool,
            cache: self.cache,
        })
    }
}

pub struct CellSqlEnrollment {
    record: EnrollmentRecord,
    _retention: OutputRetention,
    s3: Option<Box<crate::raft::cell_groups::S3OutputProof>>,
}

impl CellSqlEnrollment {
    pub fn record(&self) -> &EnrollmentRecord {
        &self.record
    }

    /// Achieved output durability, never inferred from creation metadata alone.
    pub fn durability(&self) -> cellule_logic::consensus::Durability {
        if self.s3.is_some() {
            cellule_logic::consensus::Durability::S3
        } else {
            cellule_logic::consensus::Durability::Quorum
        }
    }

    pub(crate) fn retain_for_archive(
        mut self: Box<Self>,
        permit: Arc<Mutex<crate::raft::budget::Permit>>,
    ) -> Box<Self> {
        self._retention = OutputRetention::Archive { _permit: permit };
        self
    }

    pub(crate) fn with_archive_proof(
        mut self,
        proof: Box<crate::raft::cell_groups::S3OutputProof>,
    ) -> Self {
        self.s3 = Some(proof);
        self
    }
}

pub enum CellSqlEnrollmentResolution {
    Committed(Box<CellSqlEnrollment>),
    NotCommitted,
    Conflict,
}

/// Clones retain both node and group admission through delivery and submission.
#[derive(Clone)]
pub struct CellSqlPrepared {
    prepared: CellPreparedCommand,
    _bytes: Arc<Bytes>,
    /// Raft may hold this entry. Its owner sets this before the submission, and
    /// the SQL worker reads it before anything that depends on it.
    handed_off: Arc<AtomicBool>,
}

impl CellSqlPrepared {
    pub(crate) fn cancel_before_submission(
        &self,
    ) -> Result<Option<CellSqlRejection>, RuntimeError> {
        Ok(self
            .prepared
            .cancel_before_submission()?
            .map(|proof| CellSqlRejection {
                proof,
                _bytes: self._bytes.clone(),
            }))
    }

    pub async fn submit(
        &self,
        runtime: &crate::raft::cell_groups::CellGroupRuntime,
    ) -> Result<CellSqlSubmission, RuntimeError> {
        let outcome = runtime
            .submit_retained(self.prepared.clone(), Some(self._bytes.clone()))
            .await?;
        Ok(self.submission(outcome))
    }

    /// Submit, and have the accepted entry settled as soon as its group applies
    /// it under `route`.
    pub(crate) async fn submit_and_settle(
        &self,
        runtime: &crate::raft::cell_groups::CellGroupRuntime,
        pool: &CellGroupSqlPool,
        route: &GroupRoute,
        cell: CellHistory,
    ) -> Result<(CellSqlSubmission, CellSqlSettling), RuntimeError> {
        let (reply, settled) = oneshot::channel();
        let then = SettleApplied {
            pool: pool.downgrade(),
            proposal: self.proposal(),
            route: route.clone(),
            reply,
        };
        let outcome = runtime
            .submit_observed(
                self.prepared.clone(),
                Some(self._bytes.clone()),
                cell,
                Box::new(then),
            )
            .await?;
        Ok((self.submission(outcome), CellSqlSettling(settled)))
    }

    fn submission(&self, outcome: CellSubmissionOutcome) -> CellSqlSubmission {
        match outcome {
            CellSubmissionOutcome::Accepted(accepted) => CellSqlSubmission::Accepted(accepted),
            CellSubmissionOutcome::Rejected(proof) => {
                CellSqlSubmission::Rejected(CellSqlRejection {
                    proof,
                    _bytes: self._bytes.clone(),
                })
            }
        }
    }

    pub fn rejection(&self) -> Result<Option<CellSqlRejection>, RuntimeError> {
        Ok(self.prepared.rejection()?.map(|proof| CellSqlRejection {
            proof,
            _bytes: self._bytes.clone(),
        }))
    }

    /// Whether committed root checkpoints of this RPC invocation precede this
    /// final preparation, so that its seal leaves the invocation ambiguous.
    pub(crate) fn follows_checkpoint(&self) -> bool {
        self.prepared.follows_checkpoint()
    }

    pub fn term(&self) -> cellule_logic::consensus::Term {
        self.prepared.term()
    }

    pub fn bytes(&self) -> &[u8] {
        self.prepared.bytes()
    }

    pub fn proposal(&self) -> ProposalId {
        self.prepared.proposal()
    }
}

pub enum CellSqlSubmission {
    Accepted(crate::raft::cell_groups::CellGroupProposal),
    Rejected(CellSqlRejection),
}

pub(crate) enum CellSqlReceiptSettlement {
    Prepared(CellSqlPrepared),
    Observed(Box<CellSqlQueryResult>),
}

pub(crate) enum CellSqlReceiptReconciliation {
    Observed(Box<CellSqlQueryResult>),
    Excluded,
    Pending,
}

/// Retains the original SQL output budget through delivery and lost responses.
#[derive(Clone)]
pub struct CellSqlRejection {
    proof: CellProposalRejection,
    _bytes: Arc<Bytes>,
}

pub struct CellSqlReceipt {
    receipt: CellCommittedReceipt,
    _retention: OutputRetention,
}

enum OutputRetention {
    Sql {
        _bytes: Arc<Bytes>,
    },
    Archive {
        _permit: Arc<Mutex<crate::raft::budget::Permit>>,
    },
}

impl CellSqlReceipt {
    /// Only a resolved output can transfer its bytes to an independently admitted
    /// archive owner. Acquire that reservation before releasing SQL retention.
    pub(crate) fn retain_for_archive(
        mut self: Box<Self>,
        permit: Arc<Mutex<crate::raft::budget::Permit>>,
    ) -> Box<Self> {
        self._retention = OutputRetention::Archive { _permit: permit };
        self
    }

    pub fn receipt(&self) -> &CellCommittedReceipt {
        &self.receipt
    }
}

// A stage error after a received worker reply cannot hide an installed producer:
// Stage and Initialize insert pending ownership only on successful Prepared branches.
// A lost reply is deliberately different and requires recovery/joined shutdown.
pub(crate) struct CellSqlStageFailure {
    pub error: ExecutionError,
    pub unresolved: bool,
    /// The request was refused before enqueue; no initializer/callback entered.
    pub before_enqueue: bool,
    /// The SQL worker proved this RPC was refused before application entry.
    pub refused_before_rpc_entry: bool,
    /// The worker proved private opening failed before application entry or
    /// the callback rolled back before staging any root checkpoint.
    pub failed_before_checkpoint: bool,
    /// The writer lease refused before enqueue or application callback entry.
    pub writer_busy: bool,
    /// Only a received, fitting node/group reservation refusal grants this.
    pub capacity_wait: Option<SqlCapacityWait>,
}

impl CellSqlStageFailure {
    fn known(error: ExecutionError) -> Self {
        Self {
            error,
            unresolved: false,
            before_enqueue: false,
            refused_before_rpc_entry: false,
            failed_before_checkpoint: false,
            writer_busy: false,
            capacity_wait: None,
        }
    }

    fn admission(error: ExecutionError) -> Self {
        Self {
            before_enqueue: true,
            writer_busy: matches!(error, ExecutionError::Busy),
            ..Self::known(error)
        }
    }
}

type SqlReply = Result<CellSqlOutcome, ExecutionError>;

pub enum CellSqlOutcome {
    Prepared(CellSqlPrepared),
    Receipt(Box<CellSqlReceipt>),
    /// A received overload before starting the application RPC.
    OverloadedBeforeRpcEntry,
    /// A received pre-entry refusal or rollback before any staged root checkpoint.
    FailedBeforeCheckpoint(ExecutionError),
    Submitted,
    Reconciled(CellSqlReconciliation),
    /// The exact producer is retained, with no receipt or non-commit proof.
    ReconciliationPending,
    /// The preparation is retained, but its observation remains uncertain.
    ReconciliationRetained,
    Enrollment(Box<CellSqlEnrollment>),
    EnrollmentResolved(CellSqlEnrollmentResolution),
    Rejected,
    Queried(CellSqlQueryResult),
    ReceiptLookedUp(CellSqlReceiptLookup),
    EffectsScanned(CellSqlEffectScan),
}

pub enum CellSqlReconciliation {
    Committed(Box<CellSqlReceipt>),
    NotCommitted,
    Refused(CommandFailure),
}

pub(crate) enum CellSqlReconciliationObservation {
    Pending,
    /// This confirms ownership only; the caller must not cache the view.
    Retained,
    Resolved(CellSqlReconciliation),
}

impl CellSqlReconciliationObservation {
    fn from_reply(reply: SqlReply) -> Result<Self, ExecutionError> {
        match reply? {
            CellSqlOutcome::Reconciled(resolution) => Ok(Self::Resolved(resolution)),
            CellSqlOutcome::ReconciliationPending => Ok(Self::Pending),
            CellSqlOutcome::ReconciliationRetained => Ok(Self::Retained),
            _ => Err(ExecutionError::Invalid("cell SQL reconciliation response")),
        }
    }
}

/// Settles an accepted entry in the turn that applies it, without a round trip
/// through the dispatcher. If it cannot, it drops `reply`.
struct SettleApplied {
    pool: WeakCellGroupSqlPool,
    proposal: ProposalId,
    route: GroupRoute,
    reply: oneshot::Sender<SqlReply>,
}

impl crate::raft::cell_groups::OnApplied for SettleApplied {
    fn is_closed(&self) -> bool {
        self.reply.is_closed()
    }

    fn applied(self: Box<Self>, authority: CellReconciliationAuthority) {
        let Self {
            pool,
            proposal,
            route,
            reply,
        } = *self;
        // The dispatcher decides about a changed route when it asks for itself.
        let Some(pool) = pool.upgrade().filter(|_| authority.route() == &route) else {
            return;
        };
        if let Err(error) = pool.settle_applied(proposal, authority, reply) {
            tracing::trace!(target: "cellule::raft::sql_publish", ?error,
                "applied entry left to its dispatcher");
        }
    }
}

/// The settlement that a group requests when it applies an accepted entry.
pub(crate) struct CellSqlSettling(oneshot::Receiver<SqlReply>);

impl CellSqlSettling {
    /// The settled outcome, or `None` to leave it to ordinary reconciliation:
    /// the group could not request it, or it did not resolve the producer.
    /// Neither the group nor the SQL worker keeps the request when it closes.
    /// An error that asking again cannot resolve is final here too.
    pub(crate) async fn wait(self) -> Result<Option<CellSqlReconciliation>, ExecutionError> {
        let Ok(reply) = self.0.await else {
            return Ok(None);
        };
        match CellSqlReconciliationObservation::from_reply(reply) {
            Ok(CellSqlReconciliationObservation::Resolved(resolution)) => Ok(Some(resolution)),
            Ok(
                CellSqlReconciliationObservation::Pending
                | CellSqlReconciliationObservation::Retained,
            )
            | Err(
                ExecutionError::Uncertain
                | ExecutionError::Busy
                | ExecutionError::Refused(CommandFailure::Overloaded),
            ) => Ok(None),
            Err(error) => Err(error),
        }
    }
}

#[derive(Clone, Copy, Debug, serde::Serialize)]
pub struct CellSqlUsage {
    pub limits: CellSqlLimits,
    pub closing: bool,
    /// Independent progress budget; not included in SQL producer retention.
    pub apply_retained_bytes: usize,
    pub apply_retained_operations: usize,
    /// Exclusive writer leases; parked invocations remain charged in retained_operations.
    pub active_cells: usize,
    pub idle_activations: usize,
    pub retained_activations: usize,
    pub activation_capacity: usize,
    pub retained_bytes: usize,
    /// Producer reservations and physical queries. Joined immutable query
    /// replies retain their bytes and pool lease without an operation item.
    pub retained_operations: usize,
    pub running_workers: usize,
    pub worker_capacity: usize,
    pub queued_or_running: usize,
    /// Reserved progress lanes, retained through queued and physical apply.
    /// The independent apply bank counts individual retained operations.
    pub completion_reservations: usize,
}

#[derive(Clone, Copy)]
pub(crate) enum CellSqlStageMode {
    Lookup,
    Verification,
    InvokeBefore(u64),
    /// Reserve settlement time only until the callback starts. A captured
    /// invocation must still be prepared and sealed under its real deadline.
    InvokeWithSettlement {
        latest: u64,
        deadline: u64,
    },
}

pub(crate) struct StageEntry {
    mode: CellSqlStageMode,
    credit: Option<SqlStageCredit>,
    forecast: Option<SettlementForecast>,
}

impl StageEntry {
    pub(in crate::raft) fn with_forecast(mut self, forecast: SettlementForecast) -> Self {
        self.forecast = Some(forecast);
        self
    }
}

impl CellSqlStageMode {
    pub(crate) fn entry(self, credit: Option<SqlStageCredit>) -> StageEntry {
        StageEntry {
            mode: self,
            credit,
            forecast: None,
        }
    }

    fn verification(allow_new: bool) -> Self {
        if allow_new {
            Self::Verification
        } else {
            Self::Lookup
        }
    }

    fn allows_new(self) -> bool {
        !matches!(self, Self::Lookup)
    }

    fn expired(self, now: u64) -> bool {
        matches!(self, Self::InvokeBefore(at) | Self::InvokeWithSettlement { latest: at, .. } if now >= at)
    }

    fn entered(self) -> Self {
        match self {
            Self::InvokeWithSettlement { deadline, .. } => Self::InvokeBefore(deadline),
            mode => mode,
        }
    }
}

#[derive(Clone)]
pub struct CellGroupSqlPool {
    inner: Arc<Handle>,
}

pub(crate) struct WeakCellGroupSqlPool(std::sync::Weak<Handle>);

impl WeakCellGroupSqlPool {
    pub(crate) fn upgrade(&self) -> Option<CellGroupSqlPool> {
        self.0.upgrade().map(|inner| CellGroupSqlPool { inner })
    }
}

impl CellGroupSqlPool {
    pub(in crate::raft) fn read_pressure(&self) -> u8 {
        self.inner.resources.pressure()
    }

    pub(crate) fn retire_parked_for_handoff(&self) {
        self.inner.retire_parked.store(true, Ordering::Release);
        for worker in &self.inner.workers {
            worker.sender.wake.wake();
        }
    }

    pub(crate) fn retain_binding_bytes(
        &self,
        group: GroupHistory,
        bytes: usize,
    ) -> Result<Arc<dyn Send + Sync>, ExecutionError> {
        Ok(self.inner.admission.reserve_read(group, bytes)?)
    }

    pub(crate) fn downgrade(&self) -> WeakCellGroupSqlPool {
        WeakCellGroupSqlPool(Arc::downgrade(&self.inner))
    }
}

struct Handle {
    engine_owner: Arc<()>,
    workers: Vec<Worker>,
    resources: ResourceObserver,
    admission: Arc<Admission>,
    apply_admission: Arc<Budget>,
    apply_cache: Arc<apply_cache::ApplyCache>,
    warm_tracker: Arc<WarmWriterTracker>,
    activations: Arc<RpcCache>,
    closing: Arc<AtomicBool>,
    retire_parked: Arc<AtomicBool>,
    stop: Arc<Notify>,
    terminal: Arc<Terminal>,
    performance: Arc<crate::raft::performance::Registry>,
}

impl Drop for Handle {
    fn drop(&mut self) {
        self.closing.store(true, Ordering::Release);
        self.stop.notify_one();
    }
}

fn unavailable() -> ExecutionError {
    ExecutionError::Refused(CommandFailure::Unavailable)
}

/// Initial per-command SQL byte reservation before actual capture size is known.
/// Incremental growth charges additional bytes as SQLite/LTX output grows.
const INITIAL_STAGE_OVERHEAD_BYTES: usize = 256 * 1024;

pub(super) fn initial_stage_bytes(limits: ExecutionLimits, input_bytes: usize) -> Option<usize> {
    let worst_case = limits
        .envelope
        .max_payload_bytes
        .checked_mul(4)?
        .checked_add(input_bytes)?
        .checked_add(limits.max_result_bytes)?
        .checked_add(4096)?;
    let initial = input_bytes
        .checked_add(INITIAL_STAGE_OVERHEAD_BYTES)?
        .checked_add(limits.max_result_bytes)?
        .checked_add(4096)?;
    Some(initial.min(worst_case))
}

pub(super) fn capture_growth_bytes(encoded_bytes: usize, max_result: usize) -> Option<usize> {
    encoded_bytes
        .checked_mul(4)?
        .checked_add(max_result)?
        .checked_add(4096)
}

fn overloaded() -> ExecutionError {
    ExecutionError::Refused(CommandFailure::Overloaded)
}

impl CellGroupSqlPool {
    pub(crate) fn belongs_to_engine(&self, owner: &Arc<()>) -> bool {
        Arc::ptr_eq(&self.inner.engine_owner, owner)
    }

    pub(crate) fn uses_domain(&self, domain: &crate::asyncrt::DomainToken) -> bool {
        self.inner.workers[0].domain.same_owner(domain)
    }

    pub fn start(log: &ReplicaLog, limits: CellSqlLimits) -> Result<Self, ExecutionError> {
        Self::start_with_apply_limits(log, limits, None)
    }

    pub fn start_with_warm_writers(
        log: &ReplicaLog,
        limits: CellSqlLimits,
        warm_writers: usize,
    ) -> Result<Self, ExecutionError> {
        Self::start_with_options(log, limits, None, warm_writers, 0)
    }

    /// Start with a node-wide bound on parked read-only connections.
    pub fn start_with_warm_readers(
        log: &ReplicaLog,
        limits: CellSqlLimits,
        warm_readers: usize,
    ) -> Result<Self, ExecutionError> {
        Self::start_with_options(log, limits, None, 0, warm_readers)
    }

    pub(crate) fn start_with_apply_limits(
        log: &ReplicaLog,
        limits: CellSqlLimits,
        root_apply_limits: Option<cellule_ltx::apply::ApplyLimits>,
    ) -> Result<Self, ExecutionError> {
        Self::start_with_options(log, limits, root_apply_limits, 0, 0)
    }

    pub(crate) fn start_with_options(
        log: &ReplicaLog,
        limits: CellSqlLimits,
        root_apply_limits: Option<cellule_ltx::apply::ApplyLimits>,
        warm_writers: usize,
        warm_readers: usize,
    ) -> Result<Self, ExecutionError> {
        limits.validate()?;
        if warm_writers > 1024 {
            return Err(ExecutionError::Invalid("SQL warm writer limit"));
        }
        if warm_readers > 1024 {
            return Err(ExecutionError::Invalid("SQL warm reader limit"));
        }
        if let Some(profile) = root_apply_limits {
            profile
                .validate()
                .map_err(crate::raft::execution::storage)?;
        }
        log.cell_groups().map_err(crate::raft::execution::storage)?;
        let lease = log
            .claim_sql_pool()
            .map_err(crate::raft::execution::storage)?;
        let domain = log.domain();
        let warm_tracker = WarmWriterTracker::new(warm_writers, limits.workers);
        let mut pool = Pool::start(
            domain.clone(),
            limits.workers,
            limits.queue_per_worker,
            limits.max_pending_cells,
            log.performance(),
            root_apply_limits,
            warm_tracker.clone(),
            warm_readers,
        )?;
        let workers = (0..limits.workers)
            .map(|n| pool.worker(n))
            .collect::<Result<Vec<_>, _>>()?;
        let resources = pool.resource_observer();
        let activations = pool.activations.clone();
        let closing = pool.stopped.clone();
        let retire_parked = pool.retire_parked.clone();
        let stop = Arc::new(Notify::new());
        let terminal = Arc::new(Terminal::new());
        let inner = Arc::new(Handle {
            engine_owner: log.owner(),
            workers,
            resources,
            admission: Admission::new(
                limits,
                lease.clone(),
                log.limits().max_groups,
                log.performance(),
            ),
            // Each group applies serially, but its next committed entry's
            // prefetch takes a second item beside the active apply. Bytes
            // remain the memory bound.
            apply_admission: Budget::new(
                limits.node_bytes,
                log.limits()
                    .max_groups
                    .checked_mul(2)
                    .ok_or(ExecutionError::Invalid("apply admission items"))?,
            ),
            apply_cache: Arc::new(apply_cache::ApplyCache::default()),
            warm_tracker,
            activations,
            closing: closing.clone(),
            retire_parked,
            stop: stop.clone(),
            terminal: terminal.clone(),
            performance: log.performance(),
        });
        let cleanup_domain = domain.clone();
        let apply_cache = inner.apply_cache.clone();
        // Cleanup owns the join handles, so cancelling a close waiter cannot
        // release physical workers. Domain shutdown also joins this cleanup.
        domain.spawn_cleanup(async move {
            struct Complete(Arc<Terminal>);

            impl Drop for Complete {
                fn drop(&mut self) { self.0.complete(Err(RuntimeError::Closed)); }
            }
            let _complete = Complete(terminal.clone());
            let _physical_lease = lease;
            crate::asyncrt::select! { _ = stop.notified() => (), _ = cleanup_domain.wait_for_work() => () }
            closing.store(true, Ordering::Release);
            let result = pool.join().await.map_err(|e| RuntimeError::Protocol(e.to_string()));
            drop(pool);
            apply_cache.clear();
            drop(_physical_lease);
            terminal.complete(result);
        }).map_err(|_| unavailable())?;
        Ok(Self { inner })
    }

    pub(crate) fn retire_group(&self, history: GroupHistory) -> Result<bool, ExecutionError> {
        let drained = self.inner.admission.retire(history)?;
        self.inner.warm_tracker.mark_retired(history);
        for worker in &self.inner.workers {
            worker.sender.wake.wake();
        }
        drop(self.inner.apply_cache.take(history)?);
        Ok(drained && self.inner.warm_tracker.is_drained(history))
    }

    pub(crate) fn resume_reclaimed_member(
        &self,
        proof: &crate::raft::storage::MemberReclaimAck,
        log: &crate::raft::storage::ReplicaLog,
    ) -> Result<(), ExecutionError> {
        proof.check(log).map_err(crate::raft::execution::storage)?;
        let history = proof
            .record()
            .member
            .scope()
            .map_err(crate::raft::execution::storage)?;
        if !proof.record().complete
            || !matches!(
                log.cell_group(&history),
                Err(crate::raft::storage::LogError::NotFound)
            )
            || !self.inner.warm_tracker.is_drained(history)
        {
            return Err(ExecutionError::Busy);
        }
        self.inner.admission.release_reclaimed_group(history)?;
        self.inner.warm_tracker.release_reclaimed(history);
        Ok(())
    }

    pub(crate) fn release_reclaimed_source(
        &self,
        proof: &crate::raft::storage::SourceReclaimAck,
        log: &crate::raft::storage::ReplicaLog,
    ) -> Result<(), ExecutionError> {
        let history = proof
            .reclaimed_history(log)
            .map_err(crate::raft::execution::storage)?;
        if !self.inner.warm_tracker.is_drained(history) {
            return Err(ExecutionError::Busy);
        }
        self.inner.admission.release_reclaimed_group(history)?;
        self.inner.warm_tracker.release_reclaimed(history);
        Ok(())
    }

    pub(crate) fn writer_progress(&self) -> tokio::sync::watch::Receiver<()> {
        self.inner.admission.writer_progress()
    }

    pub(crate) fn note_writer_wait(
        &self,
        cell: &CellHistory,
    ) -> Result<impl Send + Sync, ExecutionError> {
        self.admit()?;
        self.inner.admission.note_writer_wait(cell)
    }

    pub fn usage(&self) -> Result<CellSqlUsage, ExecutionError> {
        let (active_cells, retained_bytes, retained_operations) = self.inner.admission.usage()?;
        let resources = self.inner.resources.capture().ok_or_else(unavailable)?;
        let (apply_retained_bytes, apply_retained_operations) = self.inner.apply_admission.usage();
        let (idle_activations, retained_activations, activation_capacity) =
            self.inner.activations.usage()?;
        Ok(CellSqlUsage {
            limits: self.inner.admission.limits(),
            closing: self.inner.closing.load(Ordering::Acquire),
            apply_retained_bytes,
            apply_retained_operations,
            active_cells,
            idle_activations,
            retained_activations,
            activation_capacity,
            retained_bytes,
            retained_operations,
            running_workers: resources.running_workers,
            worker_capacity: resources.worker_capacity,
            queued_or_running: resources.work_reservations,
            completion_reservations: self
                .inner
                .workers
                .iter()
                .map(|w| 1 - w.completion_slots.available_permits())
                .sum(),
        })
    }

    fn admit(&self) -> Result<(), ExecutionError> {
        if self.inner.closing.load(Ordering::Acquire) {
            return Err(unavailable());
        }
        Ok(())
    }

    /// Admit and queue progress work. The returned receiver only delivers the
    /// answer; dropping it leaves the queued work and its custody in place.
    async fn send_progress(
        &self,
        cell: CellHistory,
        action: worker::Action,
    ) -> Result<oneshot::Receiver<SqlReply>, ExecutionError> {
        self.admit()?;
        let worker = self.cell_worker(&cell)?;
        worker.domain.mono_ms().map_err(|_| unavailable())?;
        let queued = worker
            .performance
            .timer(crate::raft::performance::Operation::SqlQueue);
        let (lane, queue) = match worker
            .completion_slots
            .acquire_queued(|| {
                worker
                    .slots
                    .clone()
                    .try_acquire_owned()
                    .map_err(|error| match error {
                        tokio::sync::TryAcquireError::Closed => unavailable(),
                        tokio::sync::TryAcquireError::NoPermits => overloaded(),
                    })
            })
            .await
        {
            Ok(slot) => slot,
            Err(error) => {
                queued.finish(false);
                return Err(error);
            }
        };
        self.enqueue(
            worker,
            cell,
            action,
            WorkerReservation::Progress {
                _lane: lane,
                _queue: queue,
            },
            queued,
        )
    }

    async fn call(&self, cell: CellHistory, action: worker::Action) -> SqlReply {
        let wait = if action.progress_priority() {
            self.send_progress(cell, action).await?
        } else {
            // Ordinary queued work (immutable reads) waits for a bounded worker
            // queue slot instead of refusing a transiently full queue. Callers
            // bound this wait by their own deadline; stage and initialization
            // keep their immediate refusal through `send_ordinary`.
            self.admit()?;
            let worker = self.cell_worker(&cell)?;
            worker.domain.mono_ms().map_err(|_| unavailable())?;
            let permit = match worker.slots.clone().try_acquire_owned() {
                Ok(permit) => permit,
                Err(tokio::sync::TryAcquireError::Closed) => return Err(unavailable()),
                Err(tokio::sync::TryAcquireError::NoPermits) => {
                    worker
                        .performance
                        .increment(crate::raft::performance::Counter::SqlWorkerQueueWaits, 1);
                    worker
                        .slots
                        .clone()
                        .acquire_owned()
                        .await
                        .map_err(|_| unavailable())?
                }
            };
            let queued = worker
                .performance
                .timer(crate::raft::performance::Operation::SqlQueue);
            self.enqueue(
                worker,
                cell,
                action,
                WorkerReservation::Ordinary { _permit: permit },
                queued,
            )?
        };
        wait.await.map_err(|_| unavailable())?
    }

    fn cell_worker(&self, cell: &CellHistory) -> Result<&Worker, ExecutionError> {
        let hash = cell_image_history_digest(cell);
        let index = u64::from_le_bytes(
            hash[..8]
                .try_into()
                .map_err(|_| ExecutionError::Invalid("cell worker key"))?,
        ) % self.inner.workers.len() as u64;
        Ok(&self.inner.workers[index as usize])
    }

    fn send_ordinary(
        &self,
        cell: CellHistory,
        action: worker::Action,
    ) -> Result<oneshot::Receiver<SqlReply>, ExecutionError> {
        self.admit()?;
        let worker = self.cell_worker(&cell)?;
        worker.domain.mono_ms().map_err(|_| unavailable())?;
        let slot = if action.progress_priority() {
            let (lane, queue) = worker.completion_slots.acquire()?;
            WorkerReservation::Progress {
                _lane: lane,
                _queue: queue,
            }
        } else {
            let permit = worker
                .slots
                .clone()
                .try_acquire_owned()
                .map_err(|error| match error {
                    tokio::sync::TryAcquireError::Closed => unavailable(),
                    tokio::sync::TryAcquireError::NoPermits => overloaded(),
                })?;
            WorkerReservation::Ordinary { _permit: permit }
        };
        let queued = worker
            .performance
            .timer(crate::raft::performance::Operation::SqlQueue);
        self.enqueue(worker, cell, action, slot, queued)
    }

    fn enqueue(
        &self,
        worker: &Worker,
        cell: CellHistory,
        action: worker::Action,
        slot: WorkerReservation,
        queued: crate::raft::performance::Timer,
    ) -> Result<oneshot::Receiver<SqlReply>, ExecutionError> {
        self.admit()?;
        worker.domain.mono_ms().map_err(|_| unavailable())?;
        let (reply, wait) = oneshot::channel();
        worker
            .sender
            .try_send(Envelope::Shared(Request {
                cell,
                action,
                reply,
                _slot: slot,
                queued,
            }))
            .map_err(|_| unavailable())?;
        Ok(wait)
    }

    /// The owning worker retains the callback and admission even if this waiter
    /// is cancelled. Caller-provided callbacks are the verification boundary;
    /// the production host must dispatch registered operations here.
    pub async fn stage(
        &self,
        options: CellSqlOptions,
        authority: CellExecutionAuthority,
        attempt: CommandAttempt,
        allow_new: bool,
        callback: impl FnOnce(&CommandTransaction<'_>) -> anyhow::Result<Vec<u8>> + Send + 'static,
    ) -> Result<CellSqlOutcome, ExecutionError> {
        self.stage_callback(
            options,
            authority,
            attempt,
            allow_new,
            worker::Callback::Verification(Box::new(callback)),
        )
        .await
    }

    /// Dispatch an authorized namespace's compiled class on the same fixed
    /// workers and receipt path. The class is checked against the selected route
    /// schema; contract, input digest and inbox identity are checked on the worker
    /// before receipt lookup. Cancellation retains the same physical ownership.
    pub async fn stage_registered(
        &self,
        options: CellSqlOptions,
        authority: CellExecutionAuthority,
        attempt: CommandAttempt,
        class: Arc<crate::application::consensus::RaftClass>,
        input: Vec<u8>,
        allow_new: bool,
    ) -> Result<CellSqlOutcome, ExecutionError> {
        self.stage_registered_owned(
            options,
            authority,
            attempt,
            class,
            input,
            CellSqlStageMode::verification(allow_new).entry(None),
        )
        .await
        .map_err(|failure| failure.error)
    }

    pub(crate) async fn stage_registered_owned(
        &self,
        options: CellSqlOptions,
        authority: CellExecutionAuthority,
        attempt: CommandAttempt,
        class: Arc<crate::application::consensus::RaftClass>,
        input: Vec<u8>,
        entry: StageEntry,
    ) -> Result<CellSqlOutcome, CellSqlStageFailure> {
        self.stage_compiled_owned(
            options,
            authority,
            attempt,
            entry,
            worker::Callback::Registered {
                class,
                input: input.into_boxed_slice(),
                admission: CommandAdmission::Public,
                commits: None,
            },
        )
        .await
    }

    pub(crate) async fn stage_rpc_owned(
        &self,
        options: CellSqlOptions,
        authority: CellExecutionAuthority,
        attempt: CommandAttempt,
        class: Arc<crate::application::consensus::RaftClass>,
        input: Vec<u8>,
        commits: RpcCommitContext,
    ) -> Result<CellSqlOutcome, CellSqlStageFailure> {
        self.stage_compiled_owned(
            options,
            authority,
            attempt,
            CellSqlStageMode::InvokeBefore(commits.deadline).entry(None),
            worker::Callback::Registered {
                class,
                input: input.into_boxed_slice(),
                admission: commits.admission,
                commits: Some(Box::new(commits)),
            },
        )
        .await
    }

    pub(crate) async fn stage_command_lookup(
        &self,
        options: CellSqlOptions,
        authority: CellExecutionAuthority,
        attempt: CommandAttempt,
        class: Arc<crate::application::consensus::RaftClass>,
        input: Vec<u8>,
        admission: CommandAdmission,
    ) -> Result<CellSqlOutcome, CellSqlStageFailure> {
        self.stage_compiled_owned(
            options,
            authority,
            attempt,
            CellSqlStageMode::Lookup.entry(None),
            worker::Callback::Registered {
                class,
                input: input.into_boxed_slice(),
                admission,
                commits: None,
            },
        )
        .await
    }

    pub(crate) async fn stage_system_owned(
        &self,
        options: CellSqlOptions,
        authority: CellExecutionAuthority,
        attempt: CommandAttempt,
        class: Arc<crate::application::consensus::RaftClass>,
        input: Vec<u8>,
        mode: CellSqlStageMode,
    ) -> Result<CellSqlOutcome, CellSqlStageFailure> {
        self.stage_compiled_owned(
            options,
            authority,
            attempt,
            mode.entry(None),
            worker::Callback::Registered {
                class,
                input: input.into_boxed_slice(),
                admission: CommandAdmission::System,
                commits: None,
            },
        )
        .await
    }

    pub(crate) async fn stage_receipt_settlement(
        &self,
        options: CellSqlOptions,
        authority: CellExecutionAuthority,
        attempt: CommandAttempt,
        settlement: crate::raft::execution::ReceiptSettlement,
        deadline: u64,
    ) -> Result<CellSqlReceiptSettlement, CellSqlStageFailure> {
        match self
            .stage_owned(
                options,
                authority,
                attempt,
                CellSqlStageMode::InvokeBefore(deadline).entry(None),
                worker::Callback::ReceiptSettlement(settlement),
            )
            .await?
        {
            CellSqlOutcome::Prepared(prepared) => Ok(CellSqlReceiptSettlement::Prepared(prepared)),
            CellSqlOutcome::Queried(result) => {
                Ok(CellSqlReceiptSettlement::Observed(Box::new(result)))
            }
            _ => Err(CellSqlStageFailure::known(ExecutionError::Invalid(
                "binding settlement stage response",
            ))),
        }
    }

    async fn stage_compiled_owned(
        &self,
        options: CellSqlOptions,
        authority: CellExecutionAuthority,
        attempt: CommandAttempt,
        entry: StageEntry,
        callback: worker::Callback,
    ) -> Result<CellSqlOutcome, CellSqlStageFailure> {
        let worker::Callback::Registered { input, .. } = &callback else {
            return Err(CellSqlStageFailure::known(ExecutionError::Invalid(
                "compiled command callback",
            )));
        };
        if input.len() > options.limits().envelope.max_payload_bytes {
            return Err(CellSqlStageFailure::known(overloaded()));
        }
        self.stage_owned(options, authority, attempt, entry, callback)
            .await
    }

    async fn stage_callback(
        &self,
        options: CellSqlOptions,
        authority: CellExecutionAuthority,
        attempt: CommandAttempt,
        allow_new: bool,
        callback: worker::Callback,
    ) -> SqlReply {
        self.stage_owned(
            options,
            authority,
            attempt,
            CellSqlStageMode::verification(allow_new).entry(None),
            callback,
        )
        .await
        .map_err(|failure| failure.error)
    }

    async fn stage_owned(
        &self,
        options: CellSqlOptions,
        authority: CellExecutionAuthority,
        attempt: CommandAttempt,
        entry: StageEntry,
        callback: worker::Callback,
    ) -> Result<CellSqlOutcome, CellSqlStageFailure> {
        let (cell, action) = self
            .stage_request(options, authority, attempt, entry, callback)
            .await?;
        let wait = self
            .send_ordinary(cell, action)
            .map_err(|error| self.stage_failure(error, true))?;
        match wait.await.map_err(|_| CellSqlStageFailure {
            error: unavailable(),
            unresolved: true,
            before_enqueue: false,
            refused_before_rpc_entry: false,
            failed_before_checkpoint: false,
            writer_busy: false,
            capacity_wait: None,
        })? {
            Ok(CellSqlOutcome::OverloadedBeforeRpcEntry) => {
                let mut failure = self.stage_failure(overloaded(), false);
                failure.refused_before_rpc_entry = true;
                Err(failure)
            }
            Ok(CellSqlOutcome::FailedBeforeCheckpoint(error)) => {
                let mut failure = self.stage_failure(error, false);
                failure.failed_before_checkpoint = true;
                Err(failure)
            }
            result => result.map_err(|error| self.stage_failure(error, false)),
        }
    }

    fn stage_failure(&self, error: ExecutionError, before_enqueue: bool) -> CellSqlStageFailure {
        if matches!(error, ExecutionError::Refused(CommandFailure::Overloaded)) {
            self.inner.performance.increment(
                if before_enqueue {
                    crate::raft::performance::Counter::SqlStageAdmissionRefusals
                } else {
                    crate::raft::performance::Counter::SqlStageExecutionRefusals
                },
                1,
            );
        }
        if before_enqueue {
            CellSqlStageFailure::admission(error)
        } else {
            CellSqlStageFailure::known(error)
        }
    }

    fn stage_reservation_failure(&self, refusal: admission::Failure) -> CellSqlStageFailure {
        let mut failure = self.stage_failure(refusal.error, true);
        failure.capacity_wait = refusal.wait;
        failure
    }

    async fn stage_request(
        &self,
        options: CellSqlOptions,
        mut authority: CellExecutionAuthority,
        attempt: CommandAttempt,
        entry: StageEntry,
        callback: worker::Callback,
    ) -> Result<(CellHistory, worker::Action), CellSqlStageFailure> {
        let StageEntry {
            mode,
            credit,
            forecast,
        } = entry;
        self.admit()
            .map_err(|error| self.stage_failure(error, true))?;
        if !authority.belongs_to_engine(&self.inner.engine_owner) {
            return Err(self.stage_failure(ExecutionError::Invalid("cell SQL engine owner"), true));
        }
        if attempt.request.operation.is_empty() || attempt.request.operation.len() > 128 {
            return Err(self.stage_failure(ExecutionError::Invalid("command operation"), true));
        }
        let limits = options.limits();
        limits
            .validate()
            .map_err(|error| self.stage_failure(error, true))?;
        let input_bytes = match &callback {
            worker::Callback::Verification(_) | worker::Callback::ReceiptSettlement(_) => 0,
            worker::Callback::Registered { input, .. } => input.len(),
        };
        // Admit with a small initial byte reservation and grow incrementally
        // once actual SQLite/LTX capture size is known. Disk/workspace
        // reservation is separately enforced by the chosen image owner.
        let bytes = initial_stage_bytes(limits, input_bytes)
            .ok_or_else(|| self.stage_failure(overloaded(), true))?;
        // Only a public, single-stage invocation can be shed before opening.
        // RPC continuations and maintenance keep their joined reservations.
        let incremental = matches!(
            mode,
            CellSqlStageMode::InvokeBefore(_) | CellSqlStageMode::InvokeWithSettlement { .. }
        ) && matches!(&callback, worker::Callback::Registered {
                admission: CommandAdmission::Public, commits: None, class, ..
            } if !class.is_cell_rpc(&attempt.request.operation));
        let cell = authority.cell().version.history.clone();
        let group = authority.route().history;
        let (lease, bytes) = if let (
            CellSqlStageMode::InvokeBefore(deadline),
            worker::Callback::Registered {
                class,
                input,
                admission,
                commits: Some(commits),
            },
        ) = (mode, &callback)
        {
            let maintenance =
                crate::application::consensus::native_work::is_provider_reconciliation(
                    *admission,
                    class.name(),
                    &attempt.request.operation,
                    input,
                );
            if class.is_cell_rpc(&attempt.request.operation) {
                let fence = authority.activation_fence();
                let domain = self.inner.workers[0].domain.clone();
                let timeout = domain
                    .sleep_until(deadline)
                    .map_err(|_| self.stage_failure(unavailable(), true))?;
                let waiting = async {
                    let reserved = if maintenance {
                        // Background cleanup cannot make a foreground lifecycle
                        // owner park merely to wait for that same guard. A
                        // pre-enqueue refusal leaves its installation untouched.
                        self.inner
                            .admission
                            .reserve_stage(&cell, group, bytes)
                            .map_err(|failure| self.stage_reservation_failure(failure))?
                    } else {
                        self.inner
                            .admission
                            .reserve_queued(&cell, group, bytes)
                            .await
                            .map_err(|failure| self.stage_reservation_failure(failure))?
                    };
                    self.admit()
                        .map_err(|error| self.stage_failure(error, true))?;
                    // The old writer may have proven several roots while this
                    // request waited. Rebase only before any application entry,
                    // keeping the original term/history fence and command ID.
                    let fresh = commits
                        .entry_authority(&domain, &cell, &fence)
                        .await
                        .map_err(|error| self.stage_failure(error, true))?;

                    Ok::<_, CellSqlStageFailure>((reserved, fresh))
                };
                let (reserved, fresh) = crate::asyncrt::select_biased! {
                    "original SQL writer admission deadline";
                    _=timeout=>return Err(self.stage_failure(crate::raft::execution::authority_failure(RuntimeError::DeadlineExceeded), true)),
                    result=waiting=>result?,
                };
                authority = fresh;
                reserved
            } else {
                self.inner
                    .admission
                    .reserve_stage(&cell, group, bytes)
                    .map_err(|failure| self.stage_reservation_failure(failure))?
            }
        } else {
            self.inner
                .admission
                .reserve_retry(&cell, group, bytes, credit)
                .map_err(|failure| self.stage_reservation_failure(failure))?
        };
        Ok((
            cell,
            worker::Action::Stage(Box::new(worker::Stage {
                forecast,
                incremental,
                options,
                authority,
                attempt,
                mode,
                callback,
                lease,
                bytes,
            })),
        ))
    }

    /// Initialize one logical cell on the existing blocking pool. The creation
    /// ID is immutable retry identity; a committed retry returns its original
    /// enrollment record without opening SQLite or rerunning the callback.
    pub async fn initialize(
        &self,
        options: CellSqlOptions,
        authority: CellEnrollmentAuthority,
        attempt: CellEnrollmentAttempt,
        initialize: impl FnOnce(&CommandTransaction<'_>) -> anyhow::Result<()> + Send + 'static,
    ) -> Result<CellSqlOutcome, ExecutionError> {
        self.initialize_owned(options, authority, attempt, initialize)
            .await
            .map_err(|failure| failure.error)
    }

    pub(crate) async fn initialize_owned(
        &self,
        options: CellSqlOptions,
        authority: CellEnrollmentAuthority,
        attempt: CellEnrollmentAttempt,
        initialize: impl FnOnce(&CommandTransaction<'_>) -> anyhow::Result<()> + Send + 'static,
    ) -> Result<CellSqlOutcome, CellSqlStageFailure> {
        let (cell, action) = self
            .initialize_request(options, authority, attempt, initialize)
            .map_err(CellSqlStageFailure::admission)?;
        let wait = self
            .send_ordinary(cell, action)
            .map_err(CellSqlStageFailure::admission)?;
        wait.await
            .map_err(|_| CellSqlStageFailure {
                error: unavailable(),
                unresolved: true,
                before_enqueue: false,
                refused_before_rpc_entry: false,
                failed_before_checkpoint: false,
                writer_busy: false,
                capacity_wait: None,
            })?
            .map_err(CellSqlStageFailure::known)
    }

    fn initialize_request(
        &self,
        options: CellSqlOptions,
        authority: CellEnrollmentAuthority,
        attempt: CellEnrollmentAttempt,
        initialize: impl FnOnce(&CommandTransaction<'_>) -> anyhow::Result<()> + Send + 'static,
    ) -> Result<(CellHistory, worker::Action), ExecutionError> {
        self.admit()?;
        if !authority
            .state()
            .belongs_to_engine(&self.inner.engine_owner)
        {
            return Err(ExecutionError::Invalid("cell SQL engine owner"));
        }
        authority
            .check()
            .map_err(crate::raft::execution::authority_failure)?;
        if options.application_digest() != authority.state().route().schema_digest {
            return Err(ExecutionError::Invalid("enrollment schema"));
        }
        let limits = options.limits();
        limits.validate()?;
        let bytes = if authority.state().record().is_some() {
            4096
        } else {
            initial_stage_bytes(limits, 0).ok_or_else(overloaded)?
        };
        let cell = authority.state().cell().clone();
        let (lease, bytes) =
            self.inner
                .admission
                .reserve(&cell, authority.state().route().history, bytes)?;
        Ok((
            cell,
            worker::Action::Initialize(Box::new(worker::Initialize {
                options,
                authority,
                attempt,
                callback: Box::new(initialize),
                lease,
                bytes,
            })),
        ))
    }

    pub async fn resolve_enrollment(
        &self,
        creation: ProposalId,
        state: CellEnrollmentState,
    ) -> Result<CellSqlEnrollmentResolution, ExecutionError> {
        if !state.belongs_to_engine(&self.inner.engine_owner) {
            return Err(ExecutionError::Invalid("cell SQL engine owner"));
        }
        let cell = state.cell().clone();
        match self
            .call(
                cell,
                worker::Action::ResolveEnrollment(creation, Box::new(state)),
            )
            .await?
        {
            CellSqlOutcome::EnrollmentResolved(resolution) => Ok(resolution),
            _ => Err(ExecutionError::Invalid("enrollment resolution response")),
        }
    }

    /// Recover a lost stage response without another callback or producer.
    pub async fn resume(
        &self,
        cell: CellHistory,
        proposal: ProposalId,
    ) -> Result<CellSqlPrepared, ExecutionError> {
        match self.call(cell, worker::Action::Resume(proposal)).await? {
            CellSqlOutcome::Prepared(prepared) => Ok(prepared),
            _ => Err(ExecutionError::Invalid("cell SQL resume response")),
        }
    }

    pub async fn mark_submitted(
        &self,
        cell: CellHistory,
        proposal: ProposalId,
    ) -> Result<(), ExecutionError> {
        match self.call(cell, worker::Action::Submit(proposal)).await? {
            CellSqlOutcome::Submitted => Ok(()),
            _ => Err(ExecutionError::Invalid("cell SQL submit response")),
        }
    }

    /// Record that raft may hold this preparation, before its submission. The
    /// worker finds the mark with whatever it does next for the producer. Only
    /// the preparation's owner may call this.
    pub(crate) fn hand_off(&self, prepared: &CellSqlPrepared) -> Result<(), ExecutionError> {
        self.admit()?;
        prepared.handed_off.store(true, Ordering::Release);
        Ok(())
    }

    /// Close the private writer only for this exact, irreversibly sealed
    /// preparation. A generic error or another producer's proof cannot do this.
    pub async fn reject(
        &self,
        cell: CellHistory,
        rejection: CellSqlRejection,
    ) -> Result<(), ExecutionError> {
        if !rejection.proof.belongs_to_engine(&self.inner.engine_owner) {
            return Err(ExecutionError::Invalid("cell rejection engine"));
        }
        match self
            .call(cell, worker::Action::Reject(Box::new(rejection)))
            .await?
        {
            CellSqlOutcome::Rejected => Ok(()),
            _ => Err(ExecutionError::Invalid("cell rejection response")),
        }
    }

    pub async fn finish(
        &self,
        authority: CellExecutionAuthority,
    ) -> Result<CellSqlReceipt, ExecutionError> {
        if !authority.belongs_to_engine(&self.inner.engine_owner) {
            return Err(ExecutionError::Invalid("cell SQL engine owner"));
        }
        let cell = authority.cell().version.history.clone();
        match self
            .call(cell, worker::Action::Finish(Box::new(authority)))
            .await?
        {
            CellSqlOutcome::Receipt(receipt) => Ok(*receipt),
            _ => Err(ExecutionError::Invalid("cell SQL finish response")),
        }
    }

    pub(crate) async fn finish_receipt_settlement(
        &self,
        authority: CellExecutionAuthority,
    ) -> Result<CellSqlQueryResult, ExecutionError> {
        if !authority.belongs_to_engine(&self.inner.engine_owner) {
            return Err(ExecutionError::Invalid("cell SQL engine owner"));
        }
        let cell = authority.cell().version.history.clone();
        match self
            .call(
                cell,
                worker::Action::FinishReceiptSettlement(Box::new(authority)),
            )
            .await?
        {
            CellSqlOutcome::Queried(result) => Ok(result),
            _ => Err(ExecutionError::Invalid(
                "binding settlement finish response",
            )),
        }
    }

    pub(crate) async fn reconcile_receipt_settlement(
        &self,
        proposal: ProposalId,
        authority: CellReconciliationAuthority,
    ) -> Result<CellSqlReceiptReconciliation, ExecutionError> {
        if !authority.belongs_to_engine(&self.inner.engine_owner) {
            return Err(ExecutionError::Invalid("cell SQL engine owner"));
        }
        let cell = authority.cell().version.history.clone();
        match self
            .call(
                cell,
                worker::Action::ReconcileReceiptSettlement(proposal, Box::new(authority)),
            )
            .await?
        {
            CellSqlOutcome::Queried(result) => {
                Ok(CellSqlReceiptReconciliation::Observed(Box::new(result)))
            }
            CellSqlOutcome::Reconciled(CellSqlReconciliation::NotCommitted) => {
                Ok(CellSqlReceiptReconciliation::Excluded)
            }
            CellSqlOutcome::ReconciliationPending | CellSqlOutcome::ReconciliationRetained => {
                Ok(CellSqlReceiptReconciliation::Pending)
            }
            _ => Err(ExecutionError::Invalid(
                "binding settlement reconciliation response",
            )),
        }
    }

    /// Release a producer only after receipt resolution or a newer applied
    /// term excludes its proposal. Cancellation leaves resolution on the worker;
    /// a lost response must be reconciled against receipts, never inferred failed.
    pub async fn reconcile(
        &self,
        proposal: ProposalId,
        authority: CellReconciliationAuthority,
    ) -> Result<CellSqlReconciliation, ExecutionError> {
        match self.observe_reconciliation(proposal, authority).await? {
            CellSqlReconciliationObservation::Pending
            | CellSqlReconciliationObservation::Retained => Err(ExecutionError::Uncertain),
            CellSqlReconciliationObservation::Resolved(resolution) => Ok(resolution),
        }
    }

    pub(crate) async fn observe_reconciliation(
        &self,
        proposal: ProposalId,
        authority: CellReconciliationAuthority,
    ) -> Result<CellSqlReconciliationObservation, ExecutionError> {
        if !authority.belongs_to_engine(&self.inner.engine_owner) {
            return Err(ExecutionError::Invalid("cell SQL engine owner"));
        }
        let cell = authority.cell().version.history.clone();
        CellSqlReconciliationObservation::from_reply(
            self.call(
                cell,
                worker::Action::Reconcile(proposal, Box::new(authority)),
            )
            .await,
        )
    }

    /// Queue the settlement of an entry that its group has just applied. This
    /// never waits: a refusal drops `reply`.
    fn settle_applied(
        &self,
        proposal: ProposalId,
        authority: CellReconciliationAuthority,
        reply: oneshot::Sender<SqlReply>,
    ) -> Result<(), ExecutionError> {
        if !authority.belongs_to_engine(&self.inner.engine_owner) {
            return Err(ExecutionError::Invalid("cell SQL engine owner"));
        }
        self.admit()?;
        let cell = authority.cell().version.history.clone();
        let worker = self.cell_worker(&cell)?;
        worker.domain.mono_ms().map_err(|_| unavailable())?;
        let queued = worker
            .performance
            .timer(crate::raft::performance::Operation::SqlQueue);
        worker.sender.settle(Envelope::Shared(Request {
            cell,
            action: worker::Action::Reconcile(proposal, Box::new(authority)),
            reply,
            _slot: WorkerReservation::Settlement,
            queued,
        }))
    }

    pub async fn close(&self) -> Result<(), ExecutionError> {
        self.inner.closing.store(true, Ordering::Release);
        self.inner.admission.close();
        self.inner.stop.notify_one();
        self.inner
            .terminal
            .wait()
            .await
            .map_err(crate::raft::execution::storage)
    }
}
