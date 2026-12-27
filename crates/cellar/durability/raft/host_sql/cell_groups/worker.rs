// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use super::preparation::Preparation;
use super::rpc_cache::RpcActivation;
use super::*;
use std::collections::{BTreeMap, VecDeque};

#[path = "cleanup.rs"]
mod cleanup;
use cleanup::Retiring;

#[path = "opening.rs"]
mod opening;
#[path = "suspended_rpc.rs"]
mod rpc;
#[path = "stage.rs"]
mod stage;

type VerificationCallback =
    Box<dyn FnOnce(&CommandTransaction<'_>) -> anyhow::Result<Vec<u8>> + Send>;

pub(super) enum Callback {
    Verification(VerificationCallback),
    ReceiptSettlement(crate::raft::execution::ReceiptSettlement),
    Registered {
        class: Arc<crate::application::consensus::RaftClass>,
        input: Box<[u8]>,
        admission: CommandAdmission,
        commits: Option<Box<RpcCommitContext>>,
    },
}

pub(super) struct Stage {
    pub forecast: Option<SettlementForecast>,
    pub incremental: bool,
    pub options: CellSqlOptions,
    pub authority: CellExecutionAuthority,
    pub attempt: CommandAttempt,
    pub mode: CellSqlStageMode,
    pub callback: Callback,
    pub lease: CellLease,
    pub bytes: Arc<Bytes>,
}

// The request's authority is consumed exactly once when SQL opens. Its callback
// and original admission remain retained independently through rejected cleanup.
struct Capture {
    options: CellSqlOptions,
    attempt: CommandAttempt,
    mode: CellSqlStageMode,
    callback: Callback,
    lease: CellLease,
    bytes: Arc<Bytes>,
}

impl Stage {
    fn is_cell_rpc(&self) -> bool {
        matches!(
            &self.callback,
            Callback::Registered { class, .. }
                if class.is_cell_rpc(&self.attempt.request.operation)
        )
    }
}

type Initializer = Box<dyn FnOnce(&CommandTransaction<'_>) -> anyhow::Result<()> + Send>;

pub(super) struct Initialize {
    pub options: CellSqlOptions,
    pub authority: CellEnrollmentAuthority,
    pub attempt: CellEnrollmentAttempt,
    pub callback: Initializer,
    pub lease: CellLease,
    pub bytes: Arc<Bytes>,
}

pub(super) enum Action {
    Stage(Box<Stage>),
    Initialize(Box<Initialize>),
    ResolveEnrollment(ProposalId, Box<CellEnrollmentState>),
    Resume(ProposalId),
    Submit(ProposalId),
    /// The preparation's owner is handing the entry to raft and does not wait
    /// for this, so raft may apply the entry first.
    HandOff(ProposalId),
    Finish(Box<CellExecutionAuthority>),
    FinishReceiptSettlement(Box<CellExecutionAuthority>),
    Reconcile(ProposalId, Box<CellReconciliationAuthority>),
    ReconcileReceiptSettlement(ProposalId, Box<CellReconciliationAuthority>),
    Reject(Box<CellSqlRejection>),
    Query(Box<super::query::Query>),
}

impl Action {
    pub(super) fn progress_priority(&self) -> bool {
        !matches!(self, Self::Stage(_) | Self::Initialize(_) | Self::Query(_))
    }
}

pub(in crate::raft::host_sql) struct Request {
    pub cell: CellHistory,
    pub(super) queued: crate::raft::performance::Timer,
    pub(super) action: Action,
    pub(super) reply: oneshot::Sender<Result<CellSqlOutcome, ExecutionError>>,
    pub(super) _slot: WorkerReservation,
}

impl Request {
    pub(in crate::raft::host_sql) fn progress_priority(&self) -> bool {
        self.action.progress_priority()
    }
}

// Pool six early releases per worker. A hot shard may use an idle shard's
// credit, but each detached producer still holds its own permit through
// resolution. Writers retaining scratch need no permit. At 100 ops/s a
// capture still missed at capture time in 525 of about 5,900 commands and
// then waited 345 ms on average; doubling the budget removes most misses
// without changing any producer guard.
const DETACHED_PER_WORKER: usize = 6;

struct CapturedWorkspace {
    slot: Option<tokio::sync::OwnedSemaphorePermit>,
    elapsed: crate::raft::performance::Timer,
}

struct Pending {
    // Physical scratch can finish independently of a submitted proposal.
    // Join it before dropping the producer, lease or admission.
    scratch: Option<super::cleanup_task::CleanupTask>,
    captured: Option<CapturedWorkspace>,
    producer: Producer,
    prepared: CellSqlPrepared,
    submitted: bool,
    _lease: CellLease,
    activation: Option<RpcActivation>,
}

struct StageRetention {
    captured: Option<CapturedWorkspace>,
    lease: CellLease,
    bytes: Arc<Bytes>,
    max_result: usize,
}

struct Preparing {
    // Joined before the executor, writer lease and bytes also on unwinding.
    task: Preparation,
    executor: CellPrivateExecutor,
    cell: CellHistory,
    mode: CellSqlStageMode,
    reply: oneshot::Sender<SqlReply>,
    retention: StageRetention,
    activation: Option<RpcActivation>,
    waker: std::task::Waker,
}

enum Producer {
    Command(Box<CellPrivateExecutor>),
    Enrollment(Box<CellPrivateEnrollment>),
}

impl Producer {
    fn mark_submitted(&mut self, proposal: ProposalId) -> Result<(), ExecutionError> {
        match self {
            Self::Command(executor) => executor.mark_submitted(proposal),
            Self::Enrollment(executor) => executor.mark_submitted(proposal),
        }
    }

    fn command(&mut self) -> Result<&mut CellPrivateExecutor, ExecutionError> {
        match self {
            Self::Command(executor) => Ok(executor),
            Self::Enrollment(_) => Err(ExecutionError::Invalid("command producer required")),
        }
    }

    fn close(self) -> Result<(), ExecutionError> {
        match self {
            Self::Command(executor) => (*executor).close(),
            Self::Enrollment(executor) => (*executor).close(),
        }
    }
}

struct Evicting {
    task: super::cleanup_task::CleanupTask,
    waker: std::task::Waker,
    _pin: warm_writers::WarmGroupPin,
}

// Match the per-worker workspace opening concurrency without queueing deep
// speculative backlogs whose deadlines expire behind physical I/O.
const MAX_SPECULATIVE_OPENINGS: usize = 16;

// Keep one cold successor behind a blocked opener. Additional starts
// retain their original admission, without racing for the same refund.
// Even a warm hit can fall back to a cold open, so keep the absolute cap.
const CONTENDED_OPENINGS: usize = 2;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum OpeningAdmission {
    Start,
    Defer,
    Refuse,
}

fn opening_admission(openings: usize, waiting: bool, warm: bool) -> OpeningAdmission {
    if openings >= MAX_SPECULATIVE_OPENINGS {
        OpeningAdmission::Refuse
    } else if waiting && openings >= CONTENDED_OPENINGS && !warm {
        OpeningAdmission::Defer
    } else {
        OpeningAdmission::Start
    }
}

#[test]
fn contended_openings_allow_one_successor_and_bounded_warm_hits() {
    use OpeningAdmission::*;
    assert_eq!(opening_admission(1, true, false), Start);
    assert_eq!(opening_admission(2, true, false), Defer);
    assert_eq!(opening_admission(2, true, true), Start);
    assert_eq!(
        opening_admission(MAX_SPECULATIVE_OPENINGS - 1, false, false),
        Start
    );
    assert_eq!(
        opening_admission(MAX_SPECULATIVE_OPENINGS - 1, true, false),
        Defer
    );
    assert_eq!(
        opening_admission(MAX_SPECULATIVE_OPENINGS, false, true),
        Refuse
    );
    assert_eq!(
        opening_admission(MAX_SPECULATIVE_OPENINGS, true, true),
        Refuse
    );
    assert_eq!(
        opening_admission(MAX_SPECULATIVE_OPENINGS, true, false),
        Refuse
    );
}

pub(in crate::raft::host_sql) struct Cells {
    opening: VecDeque<opening::Opening>,
    detached: Arc<tokio::sync::Semaphore>,
    workspace_lane: Arc<tokio::sync::Semaphore>,
    pending: BTreeMap<CellHistory, Pending>,
    suspended: VecDeque<rpc::Suspended>,
    preparing: VecDeque<Preparing>,
    retiring: VecDeque<Retiring>,
    warm_writers: warm_writers::WarmWriterCache,
    warm_readers: warm_readers::WarmReaders<super::query::ParkedReader>,
    evicting: VecDeque<Evicting>,
    seen_retired_epoch: u64,
    seen_reader_epoch: u64,
    activations: Arc<RpcCache>,
    wake: Arc<crate::raft::host_sql::WorkerWake>,
    performance: Arc<crate::raft::performance::Registry>,
    root_apply_limits: Option<cellar_ltx::apply::ApplyLimits>,
}

impl Cells {
    pub(in crate::raft::host_sql) fn detached_budget(
        workers: usize,
    ) -> Result<Arc<tokio::sync::Semaphore>, ExecutionError> {
        let capacity = workers
            .checked_mul(DETACHED_PER_WORKER)
            .filter(|n| *n <= tokio::sync::Semaphore::MAX_PERMITS)
            .ok_or(ExecutionError::Invalid("SQL detached workspace capacity"))?;
        Ok(Arc::new(tokio::sync::Semaphore::new(capacity)))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "each worker fixes its apply limits, warm connection bounds and shared detached budget at start"
    )]
    pub(in crate::raft::host_sql) fn new(
        activations: Arc<RpcCache>,
        wake: Arc<crate::raft::host_sql::WorkerWake>,
        performance: Arc<crate::raft::performance::Registry>,
        root_apply_limits: Option<cellar_ltx::apply::ApplyLimits>,
        warm_capacity: usize,
        reader_capacity: usize,
        warm_tracker: Arc<warm_writers::WarmWriterTracker>,
        detached: Arc<tokio::sync::Semaphore>,
    ) -> Self {
        let seen_retired_epoch = warm_tracker.retired_epoch();
        Self {
            opening: VecDeque::new(),
            detached,
            workspace_lane: Arc::new(tokio::sync::Semaphore::new(MAX_SPECULATIVE_OPENINGS)),
            pending: BTreeMap::new(),
            suspended: VecDeque::new(),
            preparing: VecDeque::new(),
            retiring: VecDeque::new(),
            warm_readers: warm_readers::WarmReaders::new(reader_capacity, warm_tracker.clone()),
            warm_writers: warm_writers::WarmWriterCache::new(warm_capacity, warm_tracker),
            evicting: VecDeque::new(),
            seen_retired_epoch,
            seen_reader_epoch: seen_retired_epoch,
            activations,
            wake,
            performance,
            root_apply_limits,
        }
    }

    pub(super) fn evict_warm_writer(
        &mut self,
        writer: crate::raft::execution::WarmCellWriter,
        pin: warm_writers::WarmGroupPin,
        domain: &crate::asyncrt::DomainToken,
    ) {
        let cleanup = writer.into_cleanup();
        self.evicting.push_back(Evicting {
            task: super::cleanup_task::CleanupTask::observed(
                cleanup,
                domain,
                self.performance.clone(),
            ),
            waker: std::task::Waker::from(Arc::new(crate::raft::host_sql::ApplyWake(
                self.wake.clone(),
            ))),
            _pin: pin,
        });
    }

    pub(super) fn poll_warm_writers(
        &mut self,
        domain: &crate::asyncrt::DomainToken,
        retire_parked: &AtomicBool,
        now: u64,
    ) -> Result<bool, ExecutionError> {
        let mut progressed = false;
        for _ in 0..self.evicting.len() {
            let Some(mut frame) = self.evicting.pop_front() else {
                break;
            };
            let mut cx = std::task::Context::from_waker(&frame.waker);
            match frame.task.poll(&mut cx) {
                std::task::Poll::Pending => self.evicting.push_back(frame),
                std::task::Poll::Ready(Err(error)) if preparation::task_failed(&error) => {
                    self.evicting.push_front(frame);
                    return Err(error);
                }
                std::task::Poll::Ready(result) => {
                    if let Err(error) = result {
                        tracing::warn!(%error, "evicted warm SQL writer cleanup failed");
                    }
                    drop(frame);
                    progressed = true;
                }
            }
        }
        let retired_epoch = self.warm_writers.tracker().retired_epoch();
        // Parked readers close in place: they own no workspace to clean up.
        let readers = if retire_parked.load(Ordering::Acquire) {
            self.warm_readers.drain_all()
        } else if retired_epoch != self.seen_reader_epoch {
            self.seen_reader_epoch = retired_epoch;
            self.warm_readers.drain_retired()
        } else {
            self.warm_readers
                .drain_expired(now, warm_readers::IDLE_TTL_MS)
        };
        progressed |= readers > 0;
        if retire_parked.load(Ordering::Acquire) && !self.warm_writers.is_empty() {
            for parked in self.warm_writers.drain_all() {
                let (writer, pin) = parked.into_parts();
                self.evict_warm_writer(writer, pin, domain);
                progressed = true;
            }
        } else if retired_epoch != self.seen_retired_epoch {
            self.seen_retired_epoch = retired_epoch;
            for parked in self.warm_writers.drain_retired() {
                let (writer, pin) = parked.into_parts();
                self.evict_warm_writer(writer, pin, domain);
                progressed = true;
            }
        } else if !self.warm_writers.is_empty() {
            for parked in self
                .warm_writers
                .drain_expired(now, warm_writers::IDLE_TTL_MS)
            {
                let (writer, pin) = parked.into_parts();
                self.evict_warm_writer(writer, pin, domain);
                progressed = true;
            }
        }
        Ok(progressed)
    }

    pub fn execute(
        &mut self,
        request: Request,
        max: usize,
        domain: &crate::asyncrt::DomainToken,
        stopped: &AtomicBool,
        performance: &Arc<crate::raft::performance::Registry>,
    ) {
        let Request {
            cell,
            mut action,
            reply,
            _slot,
            queued,
        } = request;
        let operation = match &action {
            Action::Stage(_) | Action::Initialize(_) => {
                crate::raft::performance::Operation::SqlStage
            }
            Action::Finish(_)
            | Action::FinishReceiptSettlement(_)
            | Action::Reconcile(..)
            | Action::ReconcileReceiptSettlement(..)
            | Action::ResolveEnrollment(..)
            | Action::Reject(_) => crate::raft::performance::Operation::SqlPublish,
            Action::Query(_) => crate::raft::performance::Operation::SqlQuery,
            _ => crate::raft::performance::Operation::SqlOther,
        };
        let publication = match &action {
            Action::Finish(_) => Some("finish"),
            Action::FinishReceiptSettlement(_) => Some("finish-binding"),
            Action::Reconcile(..) => Some("reconcile"),
            Action::ReconcileReceiptSettlement(..) => Some("reconcile-binding"),
            Action::ResolveEnrollment(..) => Some("resolve-enrollment"),
            Action::Reject(_) => Some("reject"),
            _ => None,
        };
        let timer = performance.timer(operation);
        let result = match domain.mono_ms() {
            Ok(now) if !stopped.load(Ordering::Acquire) => {
                queued.finish(true);
                if let Action::Stage(stage) = &mut action {
                    if let (
                        CellSqlStageMode::InvokeWithSettlement { latest, deadline },
                        Some(forecast),
                    ) = (&mut stage.mode, &stage.forecast)
                    {
                        *latest = forecast.latest_entry(now, *deadline);
                    }
                }
                // Only incremental public commands can be shed here. RPC
                // continuations, enrollment and apply keep their own bounds.
                let admission = match &action {
                    Action::Stage(stage)
                        if stage.incremental
                            && matches!(&stage.options, CellSqlOptions::Extents(_)) =>
                    {
                        opening_admission(
                            self.opening.len(),
                            self.opening.iter().any(opening::Opening::contended),
                            self.warm_writers.contains(&cell),
                        )
                    }
                    _ => OpeningAdmission::Start,
                };
                match action {
                    Action::Stage(stage)
                        if stage.incremental
                            && (stage.mode.expired(now)
                                || admission == OpeningAdmission::Refuse) =>
                    {
                        performance.increment(
                            if stage.mode.expired(now) {
                                crate::raft::performance::Counter::SqlOpeningExpired
                            } else {
                                crate::raft::performance::Counter::SqlOpeningFull
                            },
                            1,
                        );
                        performance.increment(
                            crate::raft::performance::Counter::SqlPrivateOpenRefusals,
                            1,
                        );
                        timer.finish(false);
                        // No callback or proposal entered. Preserve uncertainty
                        // from attempts preceding this invocation.
                        let _ =
                            reply.send(Ok(CellSqlOutcome::FailedBeforeCheckpoint(overloaded())));
                        return;
                    }
                    Action::Stage(stage) if stage.mode.expired(now) => Err(
                        crate::raft::execution::authority_failure(RuntimeError::DeadlineExceeded),
                    ),
                    action @ (Action::Stage(_) | Action::Initialize(_)) => {
                        self.start_opening(
                            cell,
                            action,
                            opening::Completion {
                                defer: admission == OpeningAdmission::Defer,
                                reply,
                                slot: _slot,
                                timer,
                            },
                            max,
                            domain,
                            now,
                        );
                        return;
                    }
                    action @ (Action::Finish(_)
                    | Action::FinishReceiptSettlement(_)
                    | Action::Reconcile(..)
                    | Action::ReconcileReceiptSettlement(..)) => {
                        self.start_settlement(
                            cell,
                            action,
                            cleanup::Completion {
                                reply,
                                slot: _slot,
                                timer,
                                at: now,
                            },
                            domain,
                        );
                        return;
                    }
                    Action::Query(query) => {
                        // Retirement requires every same-cell private frame to
                        // join. Its discovery must not mask runnable callbacks.
                        let binding_ready = !self.opening.iter().any(|frame| frame.cell == cell)
                            && !self.suspended.iter().any(|rpc| rpc.belongs_to(&cell))
                            && !self
                                .preparing
                                .iter()
                                .any(|preparation| preparation.cell == cell)
                            && !self.retiring.iter().any(|frame| frame.cell == cell);
                        let writer_idle = binding_ready && !self.pending.contains_key(&cell);
                        // A writer parked at exactly the selected image answers
                        // without opening an image, or writing one that so far
                        // exists only in the log.
                        let mut writer =
                            self.warm_writers.lend(&cell, query.group(), query.image());
                        let lent = writer.is_some();
                        let result = super::query::run(
                            *query,
                            &mut writer,
                            domain,
                            binding_ready,
                            writer_idle,
                            performance,
                            &mut self.warm_readers,
                        );
                        if lent {
                            if let Some(parked) = self.warm_writers.restore(&cell, writer, now) {
                                let (writer, pin) = parked.into_parts();
                                self.evict_warm_writer(writer, pin, domain);
                            }
                        }
                        result
                    }
                    action => self.run(cell, action),
                }
            }
            _ => {
                queued.finish(false);
                Err(unavailable())
            }
        };
        // A lost receiver drops only the delivery. Pending owns both the
        // private writer and per-cell reservation until exact settlement.
        if let (Some(action), Err(error)) = (publication, &result) {
            tracing::trace!(target: "cellar::raft::sql_publish", action, ?error,
                "private publication attempt remains unresolved");
        }
        timer.finish(
            result.is_ok()
                && !matches!(
                    &result,
                    Ok(CellSqlOutcome::ReconciliationPending
                        | CellSqlOutcome::ReconciliationRetained)
                ),
        );
        let _ = reply.send(result);
    }

    fn run(&mut self, cell: CellHistory, action: Action) -> Result<CellSqlOutcome, ExecutionError> {
        match action {
            Action::Query(_) => Err(ExecutionError::Invalid("query worker dispatch")),
            Action::Stage(_) => Err(ExecutionError::Invalid("stage worker dispatch")),
            Action::Initialize(_) => Err(ExecutionError::Invalid("initialization worker dispatch")),
            Action::ResolveEnrollment(creation, state) => {
                let pending = self
                    .pending
                    .get_mut(&cell)
                    .ok_or(ExecutionError::Uncertain)?;
                let Producer::Enrollment(executor) = &mut pending.producer else {
                    return Err(ExecutionError::Invalid("enrollment producer required"));
                };
                let outcome = executor.resolve(creation, *state)?;
                let pending = self
                    .pending
                    .remove(&cell)
                    .ok_or(ExecutionError::Uncertain)?;
                pending.producer.close()?;
                if let Some(activation) = pending.activation {
                    activation.close()?;
                }
                let outcome = match outcome {
                    CellEnrollmentResolution::Committed(record) => {
                        CellSqlEnrollmentResolution::Committed(Box::new(CellSqlEnrollment {
                            record: *record,
                            _retention: OutputRetention::Sql {
                                _bytes: pending.prepared._bytes,
                            },
                            s3: None,
                        }))
                    }
                    CellEnrollmentResolution::NotCommitted => {
                        CellSqlEnrollmentResolution::NotCommitted
                    }
                    CellEnrollmentResolution::Conflict => CellSqlEnrollmentResolution::Conflict,
                };
                Ok(CellSqlOutcome::EnrollmentResolved(outcome))
            }
            Action::Resume(proposal) => {
                let pending = self.pending.get(&cell).ok_or(ExecutionError::Uncertain)?;
                if pending.prepared.proposal() != proposal {
                    return Err(ExecutionError::Invalid("cell producer proposal"));
                }
                Ok(CellSqlOutcome::Prepared(pending.prepared.clone()))
            }
            Action::Reject(rejection) => {
                let pending = self.pending.get(&cell).ok_or(ExecutionError::Uncertain)?;
                if !pending
                    .prepared
                    .prepared
                    .matches_rejection(&rejection.proof)
                {
                    return Err(ExecutionError::Invalid("cell rejection preparation"));
                }
                let pending = self
                    .pending
                    .remove(&cell)
                    .ok_or(ExecutionError::Uncertain)?;
                // The proof permanently seals every submission clone. Close
                // physical SQL ownership before dropping logical-name admission.
                let scratch = pending
                    .scratch
                    .map_or(Ok(()), super::cleanup_task::CleanupTask::join_current);
                let closed = pending.producer.close();
                let retired = pending.activation.map_or(Ok(()), RpcActivation::close);
                scratch.and(closed).and(retired)?;
                Ok(CellSqlOutcome::Rejected)
            }
            Action::Submit(proposal) => {
                let pending = self
                    .pending
                    .get_mut(&cell)
                    .ok_or(ExecutionError::Uncertain)?;
                if pending.prepared.proposal() != proposal {
                    return Err(ExecutionError::Invalid("cell producer proposal"));
                }
                if !pending.submitted {
                    pending.producer.mark_submitted(proposal)?;
                    pending.submitted = true;
                }
                Ok(CellSqlOutcome::Submitted)
            }
            Action::HandOff(proposal) => {
                let pending = self
                    .pending
                    .get_mut(&cell)
                    .ok_or(ExecutionError::Uncertain)?;
                if pending.prepared.proposal() != proposal {
                    return Err(ExecutionError::Invalid("cell producer proposal"));
                }
                if !pending.submitted {
                    pending.producer.command()?.record_submission(proposal)?;
                    pending.submitted = true;
                }
                Ok(CellSqlOutcome::Submitted)
            }
            Action::Finish(_)
            | Action::FinishReceiptSettlement(_)
            | Action::Reconcile(..)
            | Action::ReconcileReceiptSettlement(..) => {
                Err(ExecutionError::Invalid("settlement worker dispatch"))
            }
        }
    }

    fn count_update(&self, input: &crate::raft::execution::CellPrivatePreparation) {
        self.performance.increment(
            if input.is_settled() {
                crate::raft::performance::Counter::CellUpdateProofs
            } else {
                crate::raft::performance::Counter::CellUpdatePreviews
            },
            1,
        );
    }

    fn check_capacity(&self, cell: &CellHistory, max: usize) -> Result<(), ExecutionError> {
        if self.opening.iter().any(|frame| &frame.cell == cell)
            || self.pending.contains_key(cell)
            || self.preparing.iter().any(|p| &p.cell == cell)
            || self.retiring.iter().any(|frame| &frame.cell == cell)
        {
            return Err(ExecutionError::Busy);
        }
        if self.opening.len()
            + self.pending.len()
            + self.suspended.len()
            + self.preparing.len()
            + self.retiring.len()
            >= max
        {
            return Err(overloaded());
        }
        Ok(())
    }

    fn publish_stage(
        &mut self,
        cell: CellHistory,
        executor: CellPrivateExecutor,
        result: Result<CellStageOutcome, ExecutionError>,
        retention: StageRetention,
        activation: Option<RpcActivation>,
        now: u64,
    ) -> SqlReply {
        let StageRetention {
            captured,
            lease,
            mut bytes,
            max_result,
        } = retention;
        match result {
            Ok(CellStageOutcome::Prepared(prepared)) => {
                let adjust = prepared
                    .bytes()
                    .len()
                    .checked_add(max_result)
                    .and_then(|n| n.checked_add(4096))
                    .ok_or_else(overloaded)
                    .and_then(|retained| Bytes::adjust(&mut bytes, retained));
                if let Err(error) = adjust {
                    executor.close()?;
                    if let Some(activation) = activation {
                        activation.close()?;
                    }
                    return Err(error);
                }
                let prepared = CellSqlPrepared {
                    prepared,
                    _bytes: bytes,
                };
                self.pending.insert(
                    cell,
                    Pending {
                        scratch: None,
                        captured,
                        producer: Producer::Command(Box::new(executor)),
                        prepared: prepared.clone(),
                        submitted: false,
                        _lease: lease,
                        activation,
                    },
                );
                Ok(CellSqlOutcome::Prepared(prepared))
            }
            Ok(CellStageOutcome::Duplicate(receipt)) => {
                executor.close()?;
                if let Some(activation) = activation {
                    self.activations.put(cell, activation, now)?;
                }
                let retained = receipt
                    .receipt
                    .result()
                    .len()
                    .checked_add(4096)
                    .ok_or_else(overloaded)?;
                Bytes::adjust(&mut bytes, retained)?;
                Ok(CellSqlOutcome::Receipt(Box::new(CellSqlReceipt {
                    receipt: *receipt,
                    _retention: OutputRetention::Sql { _bytes: bytes },
                })))
            }
            Err(error) => {
                executor.close()?;
                if let Some(activation) = activation {
                    activation.close()?;
                }
                Err(error)
            }
        }
    }

    pub fn close(&mut self, failed: bool) -> Result<(), ExecutionError> {
        let closure = if failed {
            rpc::Closure::Failed
        } else {
            rpc::Closure::Graceful
        };
        let mut result = Ok(());
        for opening in std::mem::take(&mut self.opening) {
            if let Err(error) = opening.close(closure) {
                result = Err(error);
            }
        }
        for retiring in std::mem::take(&mut self.retiring) {
            if let Err(error) = retiring.close(&self.activations, closure) {
                result = Err(error);
            }
        }
        for preparing in std::mem::take(&mut self.preparing) {
            if let Err(error) = preparing.close(closure) {
                result = Err(error);
            }
        }
        for suspended in std::mem::take(&mut self.suspended) {
            if let Err(error) = suspended.close(closure) {
                result = Err(error);
            }
        }
        for (_, pending) in std::mem::take(&mut self.pending) {
            if let Some(scratch) = pending.scratch {
                if let Err(error) = scratch.join_current() {
                    result = Err(error);
                }
            }
            if let Err(error) = pending.producer.close() {
                result = Err(error);
            }
            if let Some(activation) = pending.activation {
                if let Err(error) = activation.close() {
                    result = Err(error);
                }
            }
        }
        for mut evicting in std::mem::take(&mut self.evicting) {
            if let Err(error) = evicting.task.join(&evicting.waker) {
                result = Err(error);
            }
        }
        for parked in self.warm_writers.drain_all() {
            if let Err(error) = parked.writer.close() {
                result = Err(error);
            }
        }
        self.warm_readers.drain_all();
        let cached = self.activations.close();
        result.and(cached)
    }
}
