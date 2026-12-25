// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! One cell's private SQL/receipt producer under a physical group's authority.
//! The node's SQL pool must own this synchronous object and join its callbacks.

use super::*;
use crate::application::consensus::group_protocol::{
    CellGroupEntry, GroupCommand, GroupEntryBinding, GroupEntryLimits, GroupLtx, GroupMutation,
};
use crate::raft::cell_groups::{
    cell_image_history_digest, CellExecutionAuthority, CellReconciliationAuthority,
};
use crate::raft::completion::RuntimeError;
use crate::raft::receipts::{
    BindingReservationDecision, BindingSettlementOutcome, StagedInvocationExpiry,
};
use cellar_logic::cell_group::{CellVersion, MutationSequence};

#[path = "cell_preparation.rs"]
mod preparation;
pub(crate) use preparation::{CellPrivatePreparation, CellPrivatePrepared, CellStageCapture};

#[path = "cell_checkpoint.rs"]
mod checkpoint;
pub(crate) use checkpoint::{CellCheckpointGrant, CellCheckpointPrepared};

#[path = "cell_rpc.rs"]
mod rpc;
pub(crate) use rpc::{
    CellCheckpointRetired, CellCheckpointRetirement, CellRpcDispatch, CellRpcEnvironment,
    CellRpcStart, CellRpcTurn, ReservedBinding,
};

/// A receipt proven against the exact committed cell image. This is not S3 coverage.
pub struct CellCommittedReceipt {
    pub receipt: StoredReceipt,
    pub version: CellVersion,
    pub position: LogPosition,
    /// Decision for the selected version, which may cover a prior receipt.
    pub witness: cellar_logic::cell_group::CommitWitness,
}

/// Private admission for a receipt-free receipt transition at one cell owner.
#[derive(Clone)]
pub(crate) struct ReceiptSettlement {
    pub target_history: [u8; 32],
    pub target_term: Term,
    pub work: ReceiptSettlementWork,
}

#[derive(Clone)]
pub(crate) enum ReceiptSettlementWork {
    Binding {
        source_claim: [u8; 32],
        decision: BindingReservationDecision,
    },
    Invocation(StagedInvocationExpiry),
}

impl ReceiptSettlementWork {
    fn observe(
        &self,
        connection: &rusqlite::Connection,
        request: &CommandRequest,
        limits: &ExecutionLimits,
        cell_sequence: u64,
    ) -> Result<Option<BindingSettlementOutcome>, ExecutionError> {
        match self {
            Self::Binding {
                source_claim,
                decision,
            } => receipts::observe_binding_settlement(
                connection,
                request,
                *source_claim,
                *decision,
                limits,
                cell_sequence,
            ),
            Self::Invocation(staged) => staged.observe(connection),
        }
    }

    fn apply(
        &self,
        connection: &rusqlite::Connection,
        attempt: &CommandAttempt,
        limits: &ExecutionLimits,
    ) -> anyhow::Result<()> {
        let now = attempt.inputs.now_unix_millis;
        match self {
            Self::Binding {
                source_claim,
                decision,
            } => {
                anyhow::ensure!(
                    receipts::settle_binding_reservation(
                        connection,
                        &attempt.request,
                        *source_claim,
                        *decision,
                        limits,
                        now,
                    )?,
                    CommandFailure::CorruptState
                );
            }
            Self::Invocation(staged) => {
                anyhow::ensure!(staged.apply(connection, now)?, ExecutionError::Busy);
            }
        }
        Ok(())
    }
}

/// The exact result of an applied private mutation at Quorum. S3 callers must
/// prove independent archive coverage before releasing this output.
pub(crate) struct CellReceiptSettlement {
    pub replica: cellar_logic::consensus::ReplicaIdentity<cellar_logic::cell_group::GroupHistory>,
    pub observation: crate::raft::version::CellVersionObservation,
    pub outcome: BindingSettlementOutcome,
}

pub(crate) enum ReceiptSettlementCapture {
    Captured(Box<CellPrivatePreparation>),
    Observed(Box<CellReceiptSettlement>),
}

pub(crate) enum ReceiptSettlementReconciliation {
    Observed(Box<CellReceiptSettlement>),
    Excluded,
}

impl CellReceiptSettlement {
    fn new(authority: &CellExecutionAuthority, outcome: BindingSettlementOutcome) -> Self {
        Self {
            replica: authority.activation_fence().replica().clone(),
            observation: crate::raft::version::CellVersionObservation {
                version: authority.cell().version.clone(),
                witness: authority.cell().witness,
            },
            outcome,
        }
    }
}

impl CellCommittedReceipt {
    pub fn observation(&self) -> crate::raft::version::CellVersionObservation {
        crate::raft::version::CellVersionObservation {
            version: self.version.clone(),
            witness: self.witness,
        }
    }
}

pub enum CellStageOutcome {
    Prepared(CellPreparedCommand),
    Duplicate(Box<CellCommittedReceipt>),
}

pub enum CellReconciliation {
    /// The original request's receipt, from the inspected committed image.
    /// Its position identifies that image, not necessarily the original entry.
    Committed(Box<CellCommittedReceipt>),
    /// A newer-term applied barrier excludes the old proposal and the original
    /// request has no receipt. A retry must still pass fresh command admission.
    NotCommitted,
    /// A replicated receipt floor or conflicting identity prevents a retry.
    /// Expiration does not establish whether the original command committed.
    Refused(CommandFailure),
}

struct PendingCell {
    prepared: CellPreparedCommand,
    request: CommandRequest,
    result: CellVersion,
    /// Absent when capture proved the files and apply needs no image yet.
    _preview: Option<Preview>,
    _prepared_image: Option<std::sync::Arc<super::CellPreparedImage>>,
    submitted: bool,
    rpc_step: Option<u64>,
    rpc_prior_steps: u64,
    receipt_settlement: Option<ReceiptSettlement>,
}

struct StagePreparation {
    sequence: MutationSequence,
    log_reservation: std::sync::Arc<crate::raft::cell_groups::log_retention::LogReservation>,
    maintenance: Option<crate::raft::receipt_maintenance::Plan>,
}

enum StageAdmission {
    Duplicate(Box<CellCommittedReceipt>),
    New(StagePreparation),
}

pub struct CellPrivateExecutor {
    options: Options,
    authority: std::sync::Arc<CellExecutionAuthority>,
    working: Option<WorkingImage>,
    pending: Option<PendingCell>,
    preparing: Option<PreparationOwner>,
    poisoned: bool,
    receipt_cursor: Option<ClientId>,
    lock: Option<PrivateLock>,
}

/// A warm writer that cannot serve this authority, returned for eviction.
pub(crate) type WarmResumeRefusal = Box<(WarmCellWriter, CellExecutionAuthority)>;

/// Settlement either parks the quiescent writer or closes it normally.
pub(crate) enum WarmPark {
    Parked(Box<WarmCellWriter>, CellPrivateCleanup),
    Closed(CellPrivateCleanup),
}

/// A quiescent, committed SQLite writer retained between mutations on one cell
/// without holding any group authority, lease, byte permit or log reservation.
pub(crate) struct WarmCellWriter {
    options: Options,
    working: WorkingImage,
    receipt_cursor: Option<ClientId>,
    _lock: PrivateLock,
}

impl WarmCellWriter {
    /// Close SQLite and capture on the owning SQL worker, returning physical
    /// directory cleanup to run on a joined background task.
    pub(crate) fn into_cleanup(self) -> CellPrivateCleanup {
        let closed = self.working.close_cell_writer().map_err(storage);
        CellPrivateCleanup {
            options: Some(self.options),
            lock: Some(self._lock),
            closed,
            discard: true,
            retirement: None,
        }
    }

    pub(crate) fn close(self) -> Result<(), ExecutionError> {
        let store = self.options.images.root_store().cloned();
        self.working.close_cell(&self.options).map_err(storage)?;
        drop(self.options);
        drop(self._lock);
        if let Some(store) = store {
            if store.usage().map_err(storage)?.quarantined {
                return Err(storage(cellar_ltx::internal::StoreError::Quarantined));
            }
        }
        Ok(())
    }

    pub(crate) fn resume_materialized(
        self,
        options: &PrivateOptions,
        authority: CellExecutionAuthority,
    ) -> Result<CellPrivateExecutor, WarmResumeRefusal> {
        if !self.options.compatible_with_materialized(options) {
            return Err(Box::new((self, authority)));
        }
        self.resume_checked(authority)
    }

    pub(crate) fn resume_rooted(
        self,
        store: &cellar_ltx::internal::NodeExtentStore,
        application_digest: [u8; 32],
        limits: ExecutionLimits,
        sqlite_vfs: &Option<String>,
        root_apply_limits: Option<cellar_ltx::apply::ApplyLimits>,
        authority: CellExecutionAuthority,
    ) -> Result<CellPrivateExecutor, WarmResumeRefusal> {
        if !self.options.compatible_with_extents(
            store,
            application_digest,
            limits,
            sqlite_vfs,
            root_apply_limits,
        ) {
            return Err(Box::new((self, authority)));
        }
        self.resume_checked(authority)
    }

    /// Lend this writer's connection to one read-only query of exactly the
    /// image it captured last. Fresh authority selects that image; the writer
    /// supplies only its bytes.
    pub(crate) fn lend_query(
        &mut self,
        image: cellar_logic::cell_group::CellImage,
    ) -> Option<crate::storage::ImmutableQuery> {
        self.working.lend_query(image)
    }

    /// Take the connection back. After an error the writer must close: no
    /// command can use it again.
    pub(crate) fn restore_query(
        &mut self,
        query: crate::storage::ImmutableQuery,
    ) -> Result<(), ExecutionError> {
        self.working.restore_query(query).map_err(storage)
    }

    fn resume_checked(
        self,
        authority: CellExecutionAuthority,
    ) -> Result<CellPrivateExecutor, WarmResumeRefusal> {
        if authority.check().is_err()
            || self.working.database().quiescent().is_none()
            || authority.route().schema_digest != self.options.application_digest
            || !self.working.matches_cell(&self.options, authority.image())
        {
            return Err(Box::new((self, authority)));
        }
        // The writer's complete disk bounds are reserved again before it can
        // write. A full or quarantined inventory refuses here; opening then
        // waits for capacity or reports the failure.
        if self.working.resume(&self.options).is_err() {
            return Err(Box::new((self, authority)));
        }
        if self
            .working
            .trim_cell(&self.options, authority.image())
            .is_err()
        {
            return Err(Box::new((self, authority)));
        }
        if authority.check().is_err() {
            return Err(Box::new((self, authority)));
        }
        Ok(CellPrivateExecutor {
            options: self.options,
            authority: std::sync::Arc::new(authority),
            working: Some(self.working),
            pending: None,
            preparing: None,
            poisoned: false,
            receipt_cursor: self.receipt_cursor,
            lock: Some(self._lock),
        })
    }
}

/// Disposable physical custody before SQL opens or after SQLite and capture
/// close on their SQL owner. It contains no connection, continuation or callback.
pub(crate) struct CellPrivateCleanup {
    options: Option<Options>,
    lock: Option<PrivateLock>,
    closed: Result<(), ExecutionError>,
    discard: bool,
    retirement: Option<CellPrivateRetirement>,
}

/// Exact settlement has already been checked on SQL. Keep every preview and
/// log/image reservation until its existing physical cleanup owner joins.
pub(crate) struct CellPrivateRetirement {
    images: Images,
    pending: PendingCell,
}

impl CellPrivateRetirement {
    pub(crate) fn finish(self) -> Result<(), ExecutionError> {
        self.finish_observed(None)
    }

    pub(crate) fn finish_observed(
        self,
        performance: Option<&std::sync::Arc<crate::raft::performance::Registry>>,
    ) -> Result<(), ExecutionError> {
        use crate::raft::performance::Operation;
        let timer = performance.map(|p| p.timer(Operation::SqlCleanupPreviewRetire));
        let retired = match &self.pending._preview {
            Some(preview) => self.images.retire(preview).map_err(storage),
            None => Ok(()),
        };
        if let Some(timer) = timer {
            timer.finish(retired.is_ok());
        }
        retired?;
        let timer = performance.map(|p| p.timer(Operation::SqlCleanupLogRelease));
        let released = self
            .pending
            .prepared
            .release_log_reservation()
            .map_err(authority_failure);
        if let Some(timer) = timer {
            timer.finish(released.is_ok());
        }
        released
    }
}

impl CellPrivateCleanup {
    /// A parked writer whose proposal had no image of its own leaves only
    /// memory and a log reservation to release.
    pub(crate) fn is_light(&self) -> bool {
        self.options.is_none()
            && self.lock.is_none()
            && self
                .retirement
                .as_ref()
                .is_none_or(|retirement| retirement.pending._preview.is_none())
    }

    /// A workspace rejected before a SQLite writer or lock was adopted.
    pub(crate) fn unopened_workspace(options: RootPrivateOptions) -> Self {
        Self {
            options: Some(Options::rooted(options, None)),
            lock: None,
            closed: Ok(()),
            discard: false,
            retirement: None,
        }
    }

    /// Retire preview and log reservations while the settled workspace remains
    /// parked as a warm writer on its owning SQL worker.
    pub(crate) fn retirement_only(retirement: CellPrivateRetirement) -> Self {
        Self {
            options: None,
            lock: None,
            closed: Ok(()),
            discard: false,
            retirement: Some(retirement),
        }
    }

    #[cfg(test)]
    pub(crate) fn closed_workspace_for_test(
        options: RootPrivateOptions,
    ) -> Result<Self, ExecutionError> {
        // Custody tests start with a real disposable workspace and no SQLite
        // connection. Native integration separately covers SQL-owner closure.
        let options = Options::rooted(options, None);
        let lock = PrivateLock {
            _lock: options
                .host
                .filesystem()
                .lock_file(&options.directory.join("working.lock"))
                .map_err(storage)?,
            _workspace: options.images.workspace().cloned(),
        };
        Ok(Self {
            options: Some(options),
            lock: Some(lock),
            closed: Ok(()),
            discard: false,
            retirement: None,
        })
    }

    pub(crate) fn finish(self) -> Result<(), ExecutionError> {
        self.finish_observed(None)
    }

    pub(crate) fn finish_observed(
        self,
        performance: Option<&std::sync::Arc<crate::raft::performance::Registry>>,
    ) -> Result<(), ExecutionError> {
        let Self {
            options,
            lock,
            closed,
            discard,
            retirement,
        } = self;
        let store = options
            .as_ref()
            .and_then(|options| options.images.root_store().cloned())
            .or_else(|| {
                retirement
                    .as_ref()
                    .and_then(|retirement| retirement.images.root_store().cloned())
            });
        // Inventory serialization can wait on another cell's physical I/O.
        // This work shares the joined cleanup task, never the SQL callback lane.
        let retired = retirement.map_or(Ok(()), |work| work.finish_observed(performance));
        let discarded = if discard {
            options.as_ref().map_or(Ok(()), |options| {
                options.discard_cell_scratch().map_err(storage)
            })
        } else {
            Ok(())
        };
        // The final rooted pin removes the workspace and syncs its parent
        // before refunding. Failure keeps the charge and quarantines admission.
        drop(options);
        drop(lock);
        // Preserve close_cell's cleanup-before-close error precedence.
        retired.and(discarded).and(closed)?;
        if let Some(store) = store {
            if store.usage().map_err(storage)?.quarantined {
                return Err(storage(cellar_ltx::internal::StoreError::Quarantined));
            }
        }
        Ok(())
    }
}

enum PreparationOwner {
    Local(std::sync::Arc<()>),
    Checkpoint(std::sync::Arc<()>),
}

impl CellPrivateExecutor {
    pub(crate) fn open_cursor_image(
        options: PrivateOptions,
        authority: CellExecutionAuthority,
    ) -> Result<Self, ExecutionError> {
        Self::open_image_kind(options.into(), authority, true)
    }

    pub fn open(
        options: PrivateOptions,
        authority: CellExecutionAuthority,
    ) -> Result<Self, ExecutionError> {
        Self::open_image(options.into(), authority)
    }

    pub fn open_rooted(
        options: RootPrivateOptions,
        authority: CellExecutionAuthority,
    ) -> Result<Self, ExecutionError> {
        Self::open_rooted_with_apply_limits(options, authority, None)
    }

    pub(crate) fn open_rooted_with_apply_limits(
        options: RootPrivateOptions,
        authority: CellExecutionAuthority,
        limits: Option<cellar_ltx::apply::ApplyLimits>,
    ) -> Result<Self, ExecutionError> {
        Self::open_image(Options::rooted(options, limits), authority)
    }

    fn open_image(
        options: Options,
        authority: CellExecutionAuthority,
    ) -> Result<Self, ExecutionError> {
        Self::open_image_kind(options, authority, false)
    }

    fn open_image_kind(
        mut options: Options,
        authority: CellExecutionAuthority,
        cursor_images: bool,
    ) -> Result<Self, ExecutionError> {
        options.limits.validate()?;
        options.images.validate_workspace(options.limits)?;
        authority.check().map_err(authority_failure)?;
        if authority.route().schema_digest != options.application_digest {
            return Err(ExecutionError::Invalid("cell execution schema"));
        }
        // SQLite opens a written image. Write one still selected from the log
        // before this producer owns a private directory.
        let base = authority.image().sealed()?;
        let filesystem = options.host.filesystem();
        let directory = options.directory.clone();
        let mut acquired = None;
        for slot in 0..if cursor_images { MAX_CURSOR_IMAGES } else { 1 } {
            if slot != 0 {
                let mut name = directory
                    .file_name()
                    .ok_or(ExecutionError::Invalid("private directory name"))?
                    .to_os_string();
                name.push(format!(".cursor-{slot}"));
                options.directory = directory.with_file_name(name);
            }
            options.prepare_cell_scratch()?;
            match filesystem.lock_file(&options.directory.join("working.lock")) {
                Ok(lock) => {
                    acquired = Some(lock);
                    break;
                }
                Err(error) if cursor_images && error.kind() == std::io::ErrorKind::WouldBlock => (),
                Err(error) => return Err(storage(error)),
            }
        }
        let lock = PrivateLock {
            _lock: acquired.ok_or(ExecutionError::Refused(CommandFailure::Overloaded))?,
            _workspace: options.images.workspace().cloned(),
        };
        let working = match WorkingImage::open_cell(
            &options,
            &base,
            cell_image_history_digest(&authority.cell().version.history),
        ) {
            Ok(working) => working,
            Err(error) => {
                options.discard_cell_scratch().map_err(storage)?;
                return Err(storage(error));
            }
        };
        if let Err(error) = authority.check() {
            working.close_cell(&options).map_err(storage)?;
            return Err(authority_failure(error));
        }
        Ok(Self {
            options,
            authority: std::sync::Arc::new(authority),
            working: Some(working),
            pending: None,
            preparing: None,
            poisoned: false,
            receipt_cursor: None,
            lock: Some(lock),
        })
    }

    /// Invoke a registered application operation with this cell's logical
    /// identity. Validation precedes receipt lookup, including duplicate retries.
    pub fn stage_registered(
        &mut self,
        attempt: CommandAttempt,
        class: &RaftClass,
        input: &[u8],
        allow_new: bool,
    ) -> Result<CellStageOutcome, ExecutionError> {
        let captured =
            self.capture_registered(attempt, class, input, allow_new, CommandAdmission::Public)?;
        self.complete_capture(captured)
    }

    pub(crate) fn capture_registered(
        &mut self,
        attempt: CommandAttempt,
        class: &RaftClass,
        input: &[u8],
        allow_new: bool,
        admission: CommandAdmission,
    ) -> Result<CellStageCapture, ExecutionError> {
        let history = self.authority.cell().version.history.clone();
        let contract = super::registered::validate_admission(
            self.options.limits,
            self.options.application_digest,
            &history,
            &attempt.request,
            class,
            input,
            admission,
        )?;
        let command = attempt.request.id;
        let durability = attempt.request.durability;
        let route_epoch = self.authority.route().epoch;
        let limits = self.options.limits;
        let system_request = admission.is_system().then(|| attempt.request.clone());
        let origin = crate::storage::raft_binding_recovery::Origin {
            group: self.authority.route().history,
            term: self.authority.term().get(),
        };
        self.capture(attempt, allow_new, |transaction| {
            if let Some(request) = system_request {
                class.invoke_system_command(&history, &request, transaction, input, limits, origin)
            } else {
                class.invoke_command(
                    &contract,
                    crate::application::consensus::CommandTarget {
                        cell: &history,
                        route_epoch: Some(route_epoch),
                    },
                    command,
                    durability,
                    transaction,
                    input,
                )
            }
        })
    }

    /// Stage on an owning blocking worker. Callback output is retained only in
    /// the private receipt transaction; it cannot escape as a committed result.
    /// The host serializes unresolved producers by CellHistory, independently
    /// from the group's consensus owner and other cells' SQL work.
    pub fn stage(
        &mut self,
        attempt: CommandAttempt,
        allow_new: bool,
        callback: impl FnOnce(&CommandTransaction<'_>) -> anyhow::Result<Vec<u8>>,
    ) -> Result<CellStageOutcome, ExecutionError> {
        let captured = self.capture(attempt, allow_new, callback)?;
        self.complete_capture(captured)
    }

    pub(crate) fn capture(
        &mut self,
        attempt: CommandAttempt,
        allow_new: bool,
        callback: impl FnOnce(&CommandTransaction<'_>) -> anyhow::Result<Vec<u8>>,
    ) -> Result<CellStageCapture, ExecutionError> {
        let mut preparation = match self.prepare_stage(&attempt, allow_new, None)? {
            StageAdmission::Duplicate(receipt) => return Ok(CellStageCapture::Duplicate(receipt)),
            StageAdmission::New(preparation) => preparation,
        };
        let owner = self.invocation_owner()?;
        let working = self
            .working
            .as_mut()
            .ok_or(ExecutionError::RebuildRequired)?;
        command::apply(
            working.database_mut(),
            self.options.limits,
            &attempt,
            preparation.maintenance.take(),
            Some(owner),
            callback,
        )?;
        self.capture_stage_input(attempt, preparation)
            .map(|input| CellStageCapture::Captured(Box::new(input)))
    }

    fn prepare_stage(
        &mut self,
        attempt: &CommandAttempt,
        allow_new: bool,
        reserved_binding: Option<[u8; 32]>,
    ) -> Result<StageAdmission, ExecutionError> {
        self.check_stage_ready()?;
        let working = self
            .working
            .as_ref()
            .ok_or(ExecutionError::RebuildRequired)?;
        let connection = working.database().framework();
        let admission = if let Some(source_claim) = reserved_binding {
            command::prepare_reserved_binding(
                connection,
                self.options.limits,
                &mut self.receipt_cursor,
                attempt,
                allow_new,
                source_claim,
            )?
        } else {
            let invocation_owner = self.invocation_owner()?;
            command::prepare(
                connection,
                self.options.limits,
                &mut self.receipt_cursor,
                attempt,
                allow_new,
                Some(invocation_owner),
            )?
        };
        let maintenance = match admission {
            command::Admission::Duplicate => {
                return self
                    .read_receipt(&self.authority, &attempt.request)
                    .map(|receipt| StageAdmission::Duplicate(Box::new(receipt)))
            }
            command::Admission::New(maintenance) => maintenance,
        };
        self.begin_stage(maintenance).map(StageAdmission::New)
    }

    fn invocation_owner(&self) -> Result<ClientId, ExecutionError> {
        crate::raft::effects::system_client(&self.authority.cell().version.history)
            .map_err(ExecutionError::Refused)
    }

    fn check_stage_ready(&self) -> Result<(), ExecutionError> {
        if self.pending.is_some() || self.preparing.is_some() {
            return Err(ExecutionError::Busy);
        }
        if self.poisoned {
            return Err(ExecutionError::RebuildRequired);
        }
        self.authority.check().map_err(authority_failure)
    }

    fn begin_stage(
        &mut self,
        maintenance: Option<crate::raft::receipt_maintenance::Plan>,
    ) -> Result<StagePreparation, ExecutionError> {
        let log_reservation = self
            .authority
            .reserve_log(self.options.limits.envelope)
            .map_err(authority_failure)?;
        let sequence = self
            .authority
            .cell()
            .version
            .sequence
            .checked_next()
            .map_err(|_| ExecutionError::Invalid("cell mutation sequence exhausted"))?;
        self.poisoned = true;
        let working = self
            .working
            .as_mut()
            .ok_or(ExecutionError::RebuildRequired)?;
        working.begin_mutation();
        Ok(StagePreparation {
            sequence,
            log_reservation,
            maintenance,
        })
    }

    /// Capture the dedicated in-place proposal on the target writer. A
    /// terminal observation is handled on the private read path, without
    /// proposing an empty update or starting an ordinary command.
    pub(crate) fn capture_receipt_settlement(
        &mut self,
        attempt: CommandAttempt,
        settlement: ReceiptSettlement,
    ) -> Result<ReceiptSettlementCapture, ExecutionError> {
        self.check_stage_ready()?;
        let cell = self.authority.cell();
        if settlement.target_history != cell_image_history_digest(&cell.version.history) {
            return Err(ExecutionError::Refused(CommandFailure::WrongIncarnation));
        }
        if settlement.target_term != self.authority.term() {
            return Err(ExecutionError::Refused(CommandFailure::Unavailable));
        }
        let limits = self.options.limits;
        let working = self
            .working
            .as_ref()
            .ok_or(ExecutionError::RebuildRequired)?;
        if let Some(outcome) = settlement.work.observe(
            working.database().framework(),
            &attempt.request,
            &limits,
            cell.version.sequence.get(),
        )? {
            self.authority.check().map_err(authority_failure)?;
            return Ok(ReceiptSettlementCapture::Observed(Box::new(
                CellReceiptSettlement::new(&self.authority, outcome),
            )));
        }
        let owner = self.invocation_owner()?;
        let preparation = self.begin_stage(None)?;
        self.working
            .as_mut()
            .ok_or(ExecutionError::RebuildRequired)?
            .database_mut()
            .transaction(attempt.inputs, |transaction| {
                let connection = transaction.framework()?;
                settlement.work.apply(&connection, &attempt, &limits)?;
                command::finish(limits, &connection, Some(owner))
            })
            .map_err(private_failure)?;
        self.capture_stage_input(attempt, preparation).map(|input| {
            ReceiptSettlementCapture::Captured(Box::new(input.receipt_settlement(settlement)))
        })
    }

    /// Set before awaiting proposal submission. A dropped response never frees
    /// this producer for another callback or establishes that its effect failed.
    pub fn mark_submitted(&mut self, proposal: ProposalId) -> Result<(), ExecutionError> {
        self.authority.check().map_err(authority_failure)?;
        self.record_submission(proposal)
    }

    /// Record that raft may hold this entry, without checking the authority it
    /// was prepared under. A mark posted ahead of submission can be reached
    /// after the entry applied, and that apply retires the authority.
    pub(crate) fn record_submission(&mut self, proposal: ProposalId) -> Result<(), ExecutionError> {
        let pending = self
            .pending
            .as_mut()
            .ok_or(ExecutionError::Invalid("no cell proposal"))?;
        if pending.submitted || pending.prepared.proposal() != proposal {
            return Err(ExecutionError::Invalid("cell proposal submission"));
        }
        pending.submitted = true;
        Ok(())
    }

    /// Settle only the exact committed entry and cell result, using a fresh
    /// current-term authority from the actual owner. Another cell's progress,
    /// no-op or selected image cannot settle this receipt. Compacted entries
    /// require later receipt reconciliation, not an inferred proposal proof.
    pub fn finish(
        &mut self,
        committed: CellExecutionAuthority,
    ) -> Result<CellCommittedReceipt, ExecutionError> {
        let receipt = self.committed_receipt(&committed)?;
        self.retire_reconciled()?;
        Ok(receipt)
    }

    /// The SQL pool keeps the response and original admission until the returned
    /// retirement and writer cleanup have completed on their physical owner.
    pub(crate) fn finish_for_cleanup(
        &mut self,
        committed: CellExecutionAuthority,
    ) -> Result<(CellCommittedReceipt, CellPrivateRetirement), ExecutionError> {
        let receipt = self.committed_receipt(&committed)?;
        Ok((receipt, self.defer_retirement()?))
    }

    fn committed_receipt(
        &self,
        committed: &CellExecutionAuthority,
    ) -> Result<CellCommittedReceipt, ExecutionError> {
        let pending = self.exact_commit(committed, authority_failure)?;
        if pending.receipt_settlement.is_some() {
            return Err(ExecutionError::Invalid(
                "binding settlement is not a command receipt",
            ));
        }
        if self.working.is_none() {
            // Scratch was released after capture. Read the exact proven image,
            // including a fresh authority check after the receipt lookup.
            return self.read_receipt(committed, &pending.request);
        }
        // No application work can run between capture and exact settlement.
        // The frozen writer produced the image proven by the committed entry.
        let connection = self.frozen_connection()?;
        let receipt = receipts::preflight(connection, &pending.request, &self.options.limits)?
            .ok_or(ExecutionError::Invalid("committed cell receipt missing"))?;
        committed.check().map_err(authority_failure)?;
        Ok(CellCommittedReceipt {
            receipt,
            version: committed.cell().version.clone(),
            position: committed.cell().last_mutation,
            witness: committed.cell().witness,
        })
    }

    fn exact_commit(
        &self,
        committed: &CellExecutionAuthority,
        map_authority_error: fn(RuntimeError) -> ExecutionError,
    ) -> Result<&PendingCell, ExecutionError> {
        let pending = self
            .pending
            .as_ref()
            .ok_or(ExecutionError::Invalid("no cell proposal"))?;
        if !pending.submitted
            || committed.route() != self.authority.route()
            || committed.cell().version != pending.result
        {
            return Err(ExecutionError::Invalid("committed cell proposal/image"));
        }
        committed
            .check_committed_entry(pending.prepared.bytes())
            .map_err(map_authority_error)?;
        committed.check().map_err(map_authority_error)?;
        Ok(pending)
    }

    fn frozen_connection(&self) -> Result<&rusqlite::Connection, ExecutionError> {
        let connection = self
            .working
            .as_ref()
            .ok_or(ExecutionError::RebuildRequired)?
            .database()
            .framework();
        if !connection.is_autocommit() {
            return Err(ExecutionError::Invalid(
                "committed cell writer is not frozen",
            ));
        }
        Ok(connection)
    }

    pub(crate) fn finish_receipt_settlement(
        &mut self,
        committed: CellExecutionAuthority,
    ) -> Result<(CellReceiptSettlement, CellPrivateRetirement), ExecutionError> {
        let pending = self.exact_commit(&committed, settlement_authority_failure)?;
        let settlement = pending
            .receipt_settlement
            .as_ref()
            .ok_or(ExecutionError::Invalid(
                "binding settlement producer required",
            ))?;
        let cell = committed.cell();
        let outcome = settlement
            .work
            .observe(
                self.frozen_connection()?,
                &pending.request,
                &self.options.limits,
                cell.version.sequence.get(),
            )?
            .ok_or(ExecutionError::Invalid(
                "committed binding settlement missing",
            ))?;
        if matches!(
            outcome,
            BindingSettlementOutcome::OriginalReceipt | BindingSettlementOutcome::Expired
        ) || (matches!(settlement.work, ReceiptSettlementWork::Invocation(_))
            && outcome != BindingSettlementOutcome::Interrupted)
        {
            return Err(ExecutionError::Invalid(
                "binding settlement image contains a business receipt",
            ));
        }
        committed.check().map_err(settlement_authority_failure)?;
        let proof = CellReceiptSettlement::new(&committed, outcome);
        Ok((proof, self.defer_retirement()?))
    }

    /// Reconcile an admitted maintenance proposal by the exact reservation
    /// state. Only a newer applied barrier can exclude an absent transition.
    pub(crate) fn reconcile_receipt_settlement(
        &mut self,
        proposal: ProposalId,
        authority: CellReconciliationAuthority,
    ) -> Result<Option<(ReceiptSettlementReconciliation, CellPrivateRetirement)>, ExecutionError>
    {
        let pending = self.pending.as_ref().ok_or(ExecutionError::Uncertain)?;
        if pending.prepared.proposal() != proposal
            || !self.authority.accepts_reconciliation(&authority)
        {
            return Err(ExecutionError::Invalid(
                "binding settlement reconciliation identity",
            ));
        }
        let settlement = pending
            .receipt_settlement
            .as_ref()
            .ok_or(ExecutionError::Invalid(
                "binding settlement producer required",
            ))?;
        authority.check().map_err(settlement_authority_failure)?;
        let cell = authority.cell();
        let inspect = |connection: &rusqlite::Connection| {
            settlement.work.observe(
                connection,
                &pending.request,
                &self.options.limits,
                cell.version.sequence.get(),
            )
        };
        let observed = if pending.submitted
            && cell.version == pending.result
            && authority
                .retains_committed_entry(pending.prepared.bytes())
                .map_err(settlement_authority_failure)?
        {
            inspect(self.frozen_connection()?)?
        } else {
            let database = self
                .options
                .images
                .read_cell(&self.options, &authority.image().sealed()?)
                .map_err(storage)?;
            inspect(database.connection())?
        };
        authority.check().map_err(settlement_authority_failure)?;
        let resolution = match observed {
            Some(outcome) => {
                ReceiptSettlementReconciliation::Observed(Box::new(CellReceiptSettlement {
                    replica: self.authority.activation_fence().replica().clone(),
                    observation: crate::raft::version::CellVersionObservation {
                        version: cell.version.clone(),
                        witness: cell.witness,
                    },
                    outcome,
                }))
            }
            None if authority.term() > self.authority.term() => {
                ReceiptSettlementReconciliation::Excluded
            }
            None => return Ok(None),
        };
        Ok(Some((resolution, self.defer_retirement()?)))
    }

    /// Native state can survive only a receipt at this exact final image.
    /// Intermediate RPC checkpoints cannot return an instance to the idle cache.
    pub(crate) fn prepared_final_version(&self) -> Option<CellVersion> {
        self.pending
            .as_ref()
            .filter(|pending| pending.rpc_step.is_none() && pending.receipt_settlement.is_none())
            .map(|pending| pending.result.clone())
    }

    /// The pending final command only reserves or retires a binding sequence,
    /// so a parked native instance still matches the image it commits.
    pub(crate) fn pending_binding_maintenance(&self) -> bool {
        self.pending.as_ref().is_some_and(|pending| {
            pending.rpc_step.is_none()
                && pending.receipt_settlement.is_none()
                && binding_seal::maintains_bindings(&pending.request.operation)
        })
    }

    /// Resolve the original request without requiring the original log entry.
    /// Missing receipts cannot retire an ambiguous same-term proposal. The
    /// caller must close this disposable producer after successful resolution.
    /// A selected image that advances during inspection leaves the original
    /// producer uncertain; retry with a fresh reconciliation observation.
    pub fn reconcile(
        &mut self,
        proposal: ProposalId,
        authority: CellReconciliationAuthority,
    ) -> Result<CellReconciliation, ExecutionError> {
        let Some(resolution) = self.inspect_reconciliation(proposal, authority)? else {
            return Err(ExecutionError::Uncertain);
        };
        self.retire_reconciled()?;
        Ok(resolution)
    }

    pub(crate) fn reconcile_for_cleanup(
        &mut self,
        proposal: ProposalId,
        authority: CellReconciliationAuthority,
    ) -> Result<Option<(CellReconciliation, CellPrivateRetirement)>, ExecutionError> {
        let Some(resolution) = self.inspect_reconciliation(proposal, authority)? else {
            return Ok(None);
        };
        Ok(Some((resolution, self.defer_retirement()?)))
    }

    fn inspect_reconciliation(
        &self,
        proposal: ProposalId,
        authority: CellReconciliationAuthority,
    ) -> Result<Option<CellReconciliation>, ExecutionError> {
        let pending = self.pending.as_ref().ok_or(ExecutionError::Uncertain)?;
        if pending.receipt_settlement.is_some() {
            return Err(ExecutionError::Invalid(
                "binding settlement requires its private observer",
            ));
        }
        if pending.prepared.proposal() != proposal
            || !self.authority.accepts_reconciliation(&authority)
        {
            return Err(ExecutionError::Invalid("cell reconciliation identity"));
        }
        let observe_uncertain = |phase: &'static str| {
            tracing::trace!(target: "cellar::raft::cell_reconciliation", phase,
                command = ?pending.request.id,
                base_sequence = self.authority.cell().version.sequence.get(),
                expected_sequence = pending.result.sequence.get(),
                observed_sequence = authority.cell().version.sequence.get(),
                base_term = self.authority.term().get(),
                observed_term = authority.term().get(),
                submitted = pending.submitted,
                prior_steps = pending.rpc_prior_steps,
                rpc_step = ?pending.rpc_step,
                "private receipt remains uncertain");
        };
        let current_error = |error| match error {
            RuntimeError::NotReady => {
                observe_uncertain("authority-not-ready");
                ExecutionError::Uncertain
            }
            error => authority_failure(error),
        };
        let check = || authority.check().map_err(current_error);
        check()?;
        let lookup = |connection: &rusqlite::Connection| {
            if let Some(step) = pending.rpc_step {
                receipts::lookup_rpc_identity(connection, &pending.request, &self.options.limits)
                    .map(|receipt| {
                        receipt.filter(|receipt| match receipt.rpc {
                            RpcReceiptState::Completed => true,
                            RpcReceiptState::Unfinished { step: actual, .. } => actual >= step,
                            RpcReceiptState::Interrupted { .. } | RpcReceiptState::Sealed => false,
                        })
                    })
            } else {
                receipts::lookup_identity(connection, &pending.request, &self.options.limits)
            }
        };
        let receipt = if authority.cell().version == self.authority.cell().version {
            if pending.rpc_prior_steps == 0 {
                // Staging established absence in this exact immutable base;
                // an enrollment image need not yet have receipt tables.
                Ok(None)
            } else {
                // Continuing this RPC already validated its unfinished receipt
                // in this exact base. The final private receipt proves neither
                // completion nor absence until its own result image applies.
                observe_uncertain("unchanged-checkpoint");
                Err(ExecutionError::Uncertain)
            }
        } else if pending.submitted
            && self.working.is_some()
            && authority.cell().version == pending.result
            && authority
                .retains_committed_entry(pending.prepared.bytes())
                .map_err(current_error)?
        {
            // The pending producer still owns the writer, with no application
            // work since capture. Exact version and committed-entry evidence
            // bind its frozen SQL state to the selected immutable image.
            let connection = self
                .working
                .as_ref()
                .ok_or(ExecutionError::RebuildRequired)?
                .database()
                .framework();
            if !connection.is_autocommit() {
                return Err(ExecutionError::Invalid("cell receipt writer is not frozen"));
            }
            lookup(connection)
        } else {
            let inspect = |connection: &rusqlite::Connection| {
                if let Some(step) = pending.rpc_step {
                    receipts::lookup_rpc_identity(
                        connection,
                        &pending.request,
                        &self.options.limits,
                    )
                    .map(|receipt| {
                        receipt.filter(|receipt| match receipt.rpc {
                            RpcReceiptState::Completed => true,
                            RpcReceiptState::Unfinished { step: actual, .. } => actual >= step,
                            RpcReceiptState::Interrupted { .. } | RpcReceiptState::Sealed => false,
                        })
                    })
                } else {
                    receipts::lookup_identity(connection, &pending.request, &self.options.limits)
                }
            };
            // The producer is frozen while pending. Reuse its captured data
            // only when this independently checked applied view selects the
            // exact result. Later images and unavailable or busy connections
            // still use immutable inspection. Neither path supplies S3 proof.
            let captured = self
                .working
                .as_ref()
                .filter(|_| authority.cell().version == pending.result)
                .and_then(|working| working.captured_connection(pending.result.image));
            if let Some(connection) = captured {
                inspect(connection)
            } else {
                let database = self
                    .options
                    .images
                    .read_cell(&self.options, &authority.image().sealed()?)
                    .map_err(storage)?;
                inspect(database.connection())
            }
        };
        let resolution = match receipt {
            Ok(Some(receipt)) => CellReconciliation::Committed(Box::new(CellCommittedReceipt {
                receipt,
                version: authority.cell().version.clone(),
                position: authority.cell().last_mutation,
                witness: authority.cell().witness,
            })),
            Ok(None) if authority.term() > self.authority.term() => {
                CellReconciliation::NotCommitted
            }
            Err(ExecutionError::Refused(
                failure @ (CommandFailure::CommandExpired | CommandFailure::CommandConflict),
            )) if authority.term() > self.authority.term() => CellReconciliation::Refused(failure),
            // A newer barrier can exclude this final proposal while earlier
            // root transactions remain committed under the same invocation.
            Err(ExecutionError::Uncertain)
                if authority.term() > self.authority.term() && pending.rpc_prior_steps != 0 =>
            {
                CellReconciliation::Refused(CommandFailure::Unavailable)
            }
            // This exact immutable image contains an intermediate receipt,
            // which cannot supply the final RPC response. A checked same-term
            // view stays pending until its term or cell version changes.
            Err(ExecutionError::Uncertain)
                if authority.term() == self.authority.term() && pending.rpc_prior_steps != 0 =>
            {
                check()?;
                return Ok(None);
            }
            Err(error) => return Err(error),
            Ok(None) => {
                check()?;
                return Ok(None);
            }
        };
        check()?;
        Ok(Some(resolution))
    }

    fn defer_retirement(&mut self) -> Result<CellPrivateRetirement, ExecutionError> {
        let pending = self.pending.take().ok_or(ExecutionError::Uncertain)?;
        self.poisoned = true;
        Ok(CellPrivateRetirement {
            images: self.options.images.clone(),
            pending,
        })
    }

    /// The caller has established the matching applied receipt or newer-term
    /// absence proof. Keep the preview and log reservation until cleanup joins.
    fn retire_reconciled(&mut self) -> Result<(), ExecutionError> {
        let pending = self.pending.as_ref().ok_or(ExecutionError::Uncertain)?;
        // Only exact committed/reconciliation authority retires a private
        // preview. Pending retains its live pin through physical settlement.
        if let Some(preview) = &pending._preview {
            self.options.images.retire(preview).map_err(storage)?;
        }
        pending
            .prepared
            .release_log_reservation()
            .map_err(authority_failure)?;
        self.pending = None;
        self.poisoned = true;
        Ok(())
    }

    fn read_receipt(
        &self,
        authority: &CellExecutionAuthority,
        request: &CommandRequest,
    ) -> Result<CellCommittedReceipt, ExecutionError> {
        authority.check().map_err(authority_failure)?;
        let database = self
            .options
            .images
            .read_cell(&self.options, &authority.image().sealed()?)
            .map_err(storage)?;
        let receipt = receipts::preflight(database.connection(), request, &self.options.limits)?
            .ok_or(ExecutionError::Invalid("committed cell receipt missing"))?;
        authority.check().map_err(authority_failure)?;
        Ok(CellCommittedReceipt {
            receipt,
            version: authority.cell().version.clone(),
            position: authority.cell().last_mutation,
            witness: authority.cell().witness,
        })
    }

    /// Join and close the disposable writer. It never changes the outcome of
    /// an already submitted entry; recovery reads the committed cell image.
    pub fn close(mut self) -> Result<(), ExecutionError> {
        let store = self.options.images.root_store().cloned();
        if let Some(working) = self.working.take() {
            working.close_cell(&self.options).map_err(storage)?;
        }
        drop(self.options);
        drop(self.lock);
        if let Some(store) = store {
            if store.usage().map_err(storage)?.quarantined {
                return Err(storage(cellar_ltx::internal::StoreError::Quarantined));
            }
        }
        Ok(())
    }

    /// Split only a settled writer's physical cleanup from its SQL closure.
    /// The caller retains its reply, writer lease and bytes until finish joins.
    pub(crate) fn close_writer(
        mut self,
        retirement: CellPrivateRetirement,
    ) -> Result<CellPrivateCleanup, ExecutionError> {
        if self.pending.is_some() || self.preparing.is_some() {
            self.close()?;
            return Err(ExecutionError::Invalid("unsettled private cleanup"));
        }
        let discard = self.working.is_some();
        let closed = self.working.take().map_or(Ok(()), |working| {
            working.close_cell_writer().map_err(storage)
        });
        Ok(CellPrivateCleanup {
            options: Some(self.options),
            lock: self.lock,
            closed,
            discard,
            retirement: Some(retirement),
        })
    }

    /// Whether settlement could still park this captured writer for warm
    /// reuse. A writer that cannot be parked may release its scratch early.
    pub(crate) fn may_park_warm(&self) -> bool {
        self.pending.is_none()
            && self.lock.is_some()
            && self
                .working
                .as_ref()
                .is_some_and(|working| working.is_reusable(&self.options))
            && self
                .options
                .images
                .has_warm_workspace_headroom(self.options.limits)
    }

    /// Park a settled, quiescent writer for warm reuse when its WAL, reuse
    /// count and shared extent-store headroom allow; otherwise close normally.
    pub(crate) fn try_park_warm(
        mut self,
        retirement: CellPrivateRetirement,
    ) -> Result<WarmPark, ExecutionError> {
        // A writer whose scratch was released after capture has no
        // workspace or directory lock left to park.
        if self.pending.is_none()
            && self.preparing.is_none()
            && self.lock.is_some()
            && self
                .working
                .as_ref()
                .is_some_and(|working| working.is_reusable(&self.options))
            && self
                .options
                .images
                .has_warm_workspace_headroom(self.options.limits)
            && self
                .working
                .as_ref()
                .is_some_and(|working| working.idle(&self.options).is_ok())
        {
            if let (Some(working), Some(lock)) = (self.working.take(), self.lock.take()) {
                let warm = WarmCellWriter {
                    options: self.options,
                    working,
                    receipt_cursor: self.receipt_cursor,
                    _lock: lock,
                };
                return Ok(WarmPark::Parked(
                    Box::new(warm),
                    CellPrivateCleanup::retirement_only(retirement),
                ));
            }
        }
        self.close_writer(retirement).map(WarmPark::Closed)
    }
}

pub(crate) fn authority_failure(error: RuntimeError) -> ExecutionError {
    match error {
        RuntimeError::Overloaded => ExecutionError::Refused(CommandFailure::Overloaded),
        RuntimeError::NotReady | RuntimeError::NotLeader | RuntimeError::Closed => {
            ExecutionError::Refused(CommandFailure::Unavailable)
        }
        other => storage(other),
    }
}

fn settlement_authority_failure(error: RuntimeError) -> ExecutionError {
    match error {
        RuntimeError::NotReady | RuntimeError::NotLeader | RuntimeError::StaleCompletion => {
            // The selected cut advanced before the SQL worker finished the
            // proof. Keep its admitted producer for a fresh observation.
            ExecutionError::Uncertain
        }
        error => authority_failure(error),
    }
}

#[cfg(test)]
mod settlement_authority_tests {
    use super::*;
    use crate::raft::storage::LogError;

    #[test]
    fn a_stale_settlement_cut_retains_the_producer_but_pool_loss_is_fatal() {
        for error in [
            RuntimeError::NotReady,
            RuntimeError::NotLeader,
            RuntimeError::StaleCompletion,
        ] {
            assert!(matches!(
                settlement_authority_failure(error),
                ExecutionError::Uncertain
            ));
        }
        assert!(matches!(
            settlement_authority_failure(RuntimeError::Closed),
            ExecutionError::Refused(CommandFailure::Unavailable)
        ));
        assert!(matches!(
            settlement_authority_failure(RuntimeError::Storage(LogError::Closed)),
            ExecutionError::Storage(_)
        ));
    }
}
