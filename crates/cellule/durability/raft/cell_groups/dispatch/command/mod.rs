// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Routed commands retain their originating producer until exact resolution.
//! The node controller drives publication; acceptance is only provisional.
mod output;
mod owned;
mod reconcile;
mod remote;
use output::PendingOutput;

use super::*;
use crate::application::consensus::command_request_digest;
use crate::application::consensus::CommandAdmission;
use crate::raft::host_sql::cell_groups::{
    CellSqlReconciliationObservation, CellSqlSettling, SqlCapacityWait, SqlStageCredit,
};
use crate::raft::{
    cell_groups::CellSqlStageMode,
    execution::{binding_seal, CommandAttempt, CommandRequest, ReservedBinding},
};
use crate::storage::CommandInputs;
use cellule_logic::cell_group::CellVersion;
use cellule_logic::consensus::{CommandFailure, CommandId, Durability, Term};
use cellule_ltx::generation::ImageId;

#[derive(Clone)]
pub struct CellCommandRequest {
    pub id: CommandId,
    pub contract: OperationContract,
    pub input: Vec<u8>,
    pub durability: Durability,
    pub retry_until_ms: u64,
}

#[derive(Debug)]
pub struct CellCommandError {
    pub command: CommandId,
    /// Set when the command is offered to SQL staging or sent to a destination.
    /// It returns to the ambiguity of earlier attempts only when SQL refuses
    /// before enqueue or proves an overload before RPC entry, an exact seal
    /// retires that preparation, or the destination's authenticated reply
    /// rejects that attempt. A cell RPC sealed after committing a root
    /// checkpoint stays ambiguous because that checkpoint and its child calls
    /// outlive the seal. A definite
    /// `CommandFailure::Interrupted` reports committed checkpoints and a
    /// final transaction that cannot commit. Other definite errors report
    /// non-commit. Retry an ambiguous error with the same command identity.
    pub ambiguous: bool,
    pub cause: Box<CellDispatchError>,
}

impl fmt::Display for CellCommandError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "cell command {:?} (ambiguous={}): {}",
            self.command, self.ambiguous, self.cause
        )
    }
}

// The message already names the dispatch condition, so the chain continues
// at its internal cause instead of repeating that condition.
impl std::error::Error for CellCommandError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        std::error::Error::source(self.cause.as_ref())
    }
}

impl CellCommandError {
    pub(crate) fn proves_interruption(&self, original: CommandId) -> bool {
        !self.ambiguous
            && self.command == original
            && matches!(self.cause.refusal(), Some(CommandFailure::Interrupted { command, .. }) if *command == original)
    }
}

pub enum CellCommandPreparation {
    Prepared,
    Committed(CellCommandResponse),
}

pub enum CellCommandSubmission {
    Accepted(CellGroupProposal),
    /// An exact shared preparation was irreversibly sealed before append.
    Rejected,
}

pub enum CellCommandSettlement {
    Committed(CellCommandResponse),
    NotCommitted,
    Refused(CommandFailure),
}

pub struct CellCommandResponse {
    output: CommandOutput,
}

enum CommandOutput {
    Local {
        receipt: Box<CellSqlReceipt>,
        token: CellVersionToken,
        s3: Option<Box<super::super::controller::S3OutputProof>>,
    },
    Remote(Box<crate::raft::transport::CellRemoteCommandResponse>),
    Reconciled(Box<super::receipt::ResolvedCommandReceipt>),
}

impl CellCommandResponse {
    fn from_receipt(response: CellReceiptResponse) -> Option<Self> {
        response.into_command_receipt().map(|receipt| Self {
            output: CommandOutput::Reconciled(Box::new(receipt)),
        })
    }

    /// A remote acknowledgement carries authenticated output metadata, never a
    /// locally inspected SQL image or a local archive-settlement proof.
    pub fn local_receipt(&self) -> Option<&crate::raft::execution::CellCommittedReceipt> {
        match &self.output {
            CommandOutput::Local { receipt, .. } => Some(receipt.receipt()),
            CommandOutput::Remote(_) | CommandOutput::Reconciled(_) => None,
        }
    }

    #[cfg(feature = "qualification-sql-reply-loss")]
    pub(crate) fn qualification_archive_marker(&self) -> Option<&GroupManifest> {
        match &self.output {
            CommandOutput::Local {
                s3: Some(proof), ..
            } => Some(proof.qualification_archive_marker()),
            _ => None,
        }
    }

    pub fn result(&self) -> &[u8] {
        match &self.output {
            CommandOutput::Local { receipt, .. } => receipt.receipt().receipt.result(),
            CommandOutput::Remote(response) => response.result(),
            CommandOutput::Reconciled(response) => response.result(),
        }
    }

    pub fn observation(&self) -> crate::raft::version::CellVersionObservation {
        match &self.output {
            CommandOutput::Local { receipt, .. } => receipt.receipt().observation(),
            CommandOutput::Remote(response) => response.observation().clone(),
            CommandOutput::Reconciled(response) => response.observation().clone(),
        }
    }

    pub fn token(&self) -> &CellVersionToken {
        match &self.output {
            CommandOutput::Local { token, .. } => token,
            CommandOutput::Remote(response) => response.token(),
            CommandOutput::Reconciled(response) => response.token(),
        }
    }

    pub fn durability(&self) -> Durability {
        match &self.output {
            CommandOutput::Local { s3: Some(_), .. } => Durability::S3,
            CommandOutput::Local { s3: None, .. } => Durability::Quorum,
            CommandOutput::Remote(response) => response.durability(),
            CommandOutput::Reconciled(response) => response.durability(),
        }
    }
}

struct Origin {
    runtime: CellGroupRuntime,
    sql: CellGroupSqlPool,
    options: CellSqlOptions,
    route: GroupRoute,
    proposal: ProposalId,
    preview: ImageId,
    prepared: Option<CellSqlPrepared>,
    submitted: bool,
    // The settlement that an accepted submission's group will request.
    settling: Option<CellSqlSettling>,
    // Only a positive worker observation can populate this per-invocation
    // hint. It retains no image pin or authority and never resolves a command.
    pending_view: Option<(Term, CellVersion)>,
    // Ambiguity before this preparation entered SQL staging. An exact seal
    // settles only the uncertainty that this staging added.
    prior_ambiguity: bool,
}

/// The controller retains this non-cloneable invocation across waiter cancellation.
/// Dropping it never releases the SQL worker's unresolved physical producer.
pub struct CellCommandInvocation {
    _submission: Option<crate::rpc_reservation::Reservation>,
    dispatcher: CellGroupDispatcher,
    admission_kind: CommandAdmission,
    cell: CellHistory,
    request: CellCommandRequest,
    binding_arm: Option<binding_seal::PrepareSource>,
    inputs: CommandInputs,
    session: CellRoutingSession,
    attempt: Option<CellRouteAttempt>,
    dispatched: bool,
    ambiguous: bool,
    writer_wait: bool,
    capacity_wait: Option<SqlCapacityWait>,
    origin: Option<Origin>,
    output: Option<PendingOutput>,
    archive_invocation: Option<super::super::controller::S3Invocation>,
    remote_route: Option<super::RemoteMutationRoute>,
    binding_reservation_term: Option<cellule_logic::consensus::Term>,
    _admission: Permit,
}

/// Synchronous request capture for the node queue. No SQL or routing I/O has
/// begun; dropping this preparation releases only its invocation reservation.
pub(crate) struct PendingCellCommand {
    submission: Option<crate::rpc_reservation::Reservation>,
    dispatcher: CellGroupDispatcher,
    cell: CellHistory,
    request: CellCommandRequest,
    binding_arm: Option<binding_seal::PrepareSource>,
    limits: CellRoutingLimits,
    cached: Option<ResolvedCellRoute>,
    captured: Option<CommandInputs>,
    admission_kind: CommandAdmission,
    started: u64,
    deadline: u64,
    admission: Permit,
}

impl CellGroupDispatcher {
    /// Capture invocation admission and the original deadline immediately.
    /// Polling constructs routing state; it never restarts the timeout.
    pub fn command(
        &self,
        cell: CellHistory,
        request: CellCommandRequest,
        limits: CellRoutingLimits,
        cached: Option<ResolvedCellRoute>,
    ) -> impl std::future::Future<Output = Result<CellCommandInvocation, CellCommandError>>
           + Send
           + 'static {
        self.command_with_inputs(cell, request, limits, cached, None)
    }

    pub(crate) fn command_with_inputs(
        &self,
        cell: CellHistory,
        request: CellCommandRequest,
        limits: CellRoutingLimits,
        cached: Option<ResolvedCellRoute>,
        captured: Option<CommandInputs>,
    ) -> impl std::future::Future<Output = Result<CellCommandInvocation, CellCommandError>>
           + Send
           + 'static {
        let pending = self.prepare_command(
            cell,
            request,
            limits,
            cached,
            captured,
            CommandAdmission::Public,
        );
        async move { pending?.finish().await }
    }

    pub(crate) async fn system_command(
        &self,
        cell: CellHistory,
        request: CellCommandRequest,
        limits: CellRoutingLimits,
    ) -> Result<CellCommandInvocation, CellCommandError> {
        self.prepare_command(cell, request, limits, None, None, CommandAdmission::System)?
            .finish()
            .await
    }

    pub(crate) fn prepare_command(
        &self,
        cell: CellHistory,
        mut request: CellCommandRequest,
        limits: CellRoutingLimits,
        cached: Option<ResolvedCellRoute>,
        captured: Option<CommandInputs>,
        admission_kind: CommandAdmission,
    ) -> Result<PendingCellCommand, CellCommandError> {
        let error = |cause| CellCommandError {
            command: request.id,
            ambiguous: false,
            cause: Box::new(cause),
        };
        admission_kind
            .validate_client(request.id.client)
            .map_err(|failure| {
                error(CellDispatchError::execution(ExecutionError::Refused(
                    failure,
                )))
            })?;
        let started = self.domain.mono_ms().map_err(|_| error(closed()))?;
        let maximum_ms = if admission_kind.is_system()
            && request.contract.operation == crate::application::consensus::native_work::OPERATION
        {
            300_000
        } else {
            CellRoutingLimits::MAX_TIMEOUT_MS
        };
        let deadline = limits
            .deadline_at_bounded(started, maximum_ms)
            .ok_or_else(|| {
                error(CellDispatchError::routing(CellRoutingError {
                    reason: CellRoutingFailure::InvalidRequest,
                    ambiguous_command: None,
                }))
            })?;
        request.durability = request
            .durability
            .max(self.directory.namespace_config().minimum_durability);
        if request.durability == Durability::S3 && self.s3.is_none() {
            return Err(error(CellDispatchError::execution(
                ExecutionError::Refused(CommandFailure::UnsupportedCapability),
            )));
        }
        if request.contract.operation.len() > 128
            || request.input.len() > self.limits.max_input_bytes
        {
            return Err(error(CellDispatchError::runtime(RuntimeError::Overloaded)));
        }
        if request.contract.kind != OperationKind::Command {
            return Err(error(CellDispatchError::Registration(
                RegistrationError::KindMismatch,
            )));
        }
        self.class
            .validate_command_admission(&request.contract, admission_kind)
            .map_err(|e| error(CellDispatchError::Registration(e)))?;
        if admission_kind.is_system()
            && request.id.client
                != crate::application::consensus::native_container_outbound::system_client(
                    &cell,
                    &request.contract.operation,
                )
                .map_err(|failure| {
                    error(CellDispatchError::execution(ExecutionError::Refused(
                        failure,
                    )))
                })?
        {
            return Err(error(CellDispatchError::execution(
                ExecutionError::Refused(CommandFailure::UnsupportedCapability),
            )));
        }
        let size = request
            .input
            .len()
            .checked_mul(2)
            .and_then(|n| n.checked_add(8192))
            .ok_or_else(|| error(CellDispatchError::runtime(RuntimeError::Overloaded)))?;
        let admission = self.budget.acquire(size).ok_or_else(|| {
            tracing::debug!(
                target: "cellule::raft::dispatch_admission",
                operation = %request.contract.operation,
                bytes = size,
                usage = ?self.budget.usage(),
                "command invocation refused by the dispatcher budget"
            );
            error(CellDispatchError::runtime(RuntimeError::Overloaded))
        })?;
        request.input = request.input.into_boxed_slice().into_vec();
        request.contract.operation = request.contract.operation.into_boxed_str().into_string();
        Ok(PendingCellCommand {
            submission: None,
            dispatcher: self.clone(),
            cell,
            request,
            binding_arm: None,
            limits,
            cached,
            captured,
            admission_kind,
            started,
            deadline,
            admission,
        })
    }
}

impl PendingCellCommand {
    pub(crate) fn bind_source_arm(&mut self, source: Option<binding_seal::PrepareSource>) {
        self.binding_arm = source;
    }

    pub(crate) fn retain_submission(
        &mut self,
        reservation: Option<crate::rpc_reservation::Reservation>,
    ) {
        self.submission = reservation;
    }

    pub(crate) fn controller_admission(
        &self,
        domain: &DomainToken,
    ) -> Result<(CommandId, u64, usize), CellCommandError> {
        let error = |cause| CellCommandError {
            command: self.request.id,
            ambiguous: false,
            cause: Box::new(cause),
        };
        if !self.dispatcher.uses_domain(domain) {
            return Err(error(CellDispatchError::Invalid(
                "command dispatcher domain",
            )));
        }
        if domain.mono_ms().map_err(|_| error(closed()))? >= self.deadline {
            return Err(error(CellDispatchError::runtime(
                RuntimeError::DeadlineExceeded,
            )));
        }
        let bytes = self
            .request
            .input
            .len()
            .checked_mul(2)
            .and_then(|n| n.checked_add(8192))
            .ok_or_else(|| error(CellDispatchError::runtime(RuntimeError::Overloaded)))?;
        Ok((self.request.id, self.deadline, bytes))
    }

    pub(crate) async fn finish(self) -> Result<CellCommandInvocation, CellCommandError> {
        let Self {
            submission,
            dispatcher,
            cell,
            request,
            binding_arm,
            limits,
            cached,
            captured,
            admission_kind,
            started,
            deadline: _,
            admission,
        } = self;
        let error = |cause| CellCommandError {
            command: request.id,
            ambiguous: false,
            cause: Box::new(cause),
        };
        if admission_kind.is_binding() != binding_arm.is_some() {
            return Err(error(CellDispatchError::execution(
                ExecutionError::Refused(CommandFailure::UnsupportedCapability),
            )));
        }
        let binding_deadline = if let Some(source) = &binding_arm {
            let target = &source.request.target;
            let valid_arm = matches!(
                source.request.expected,
                binding_seal::ExpectedSourceDecision::Armed(arm) if arm != [0; 32]
            );
            if !valid_arm
                || source.cluster != cell.cluster.bytes()
                || source.request.target_schema != dispatcher.class.schema_digest()
                || !dispatcher.class.is_cell_rpc(&request.contract.operation)
                || target.check_target(&cell).is_err()
                || target.format != 1
                || target.client != request.id.client.bytes()
                || target.sequence != request.id.sequence()
                || target.operation != request.contract.operation
                || target.contract != request.contract.digest
                || target.request_digest != command_request_digest(&request.input)
                || crate::storage::raft_binding_recovery::durability(target.durability).ok()
                    != Some(request.durability)
                || target.retry_until_ms != request.retry_until_ms
            {
                return Err(error(CellDispatchError::execution(
                    ExecutionError::Refused(CommandFailure::CommandConflict),
                )));
            }
            let now = dispatcher.domain.mono_ms().map_err(|_| error(closed()))?;
            let wall = u64::try_from(crate::asyncrt::wall_ms())
                .map_err(|_| error(CellDispatchError::runtime(RuntimeError::NotReady)))?;
            let remaining = source
                .request
                .deadline_unix_ms
                .min(request.retry_until_ms)
                .checked_sub(wall)
                .filter(|remaining| *remaining > 0)
                .ok_or_else(|| {
                    error(CellDispatchError::execution(ExecutionError::Refused(
                        CommandFailure::CommandExpired,
                    )))
                })?;
            Some(now.saturating_add(remaining))
        } else {
            None
        };
        let inputs = if let Some(inputs) = captured {
            inputs
        } else {
            dispatcher
                .domain
                .run(async {
                    use rand::RngCore as _;
                    let mut random = [0; 32];
                    crate::asyncrt::rng("cell-group-command-inputs").fill_bytes(&mut random);
                    CommandInputs {
                        now_unix_millis: crate::asyncrt::wall_ms().max(0) as u64,
                        random,
                    }
                })
                .await
                .map_err(|_| error(closed()))?
        };
        let mut session = dispatcher
            .directory
            .routing_session_bounded_in(
                dispatcher.domain.clone(),
                CellRouteRequest {
                    cell: cell.clone(),
                    operation: CellRouteOperation::Command(request.id),
                    fingerprint: fingerprint(&cell, &request, inputs, limits, admission_kind),
                },
                limits,
                cached,
                started,
                if admission_kind.is_system()
                    && request.contract.operation
                        == crate::application::consensus::native_work::OPERATION
                {
                    300_000
                } else {
                    CellRoutingLimits::MAX_TIMEOUT_MS
                },
            )
            .map_err(|e| error(CellDispatchError::routing(e)))?
            .using_cache(dispatcher.routes.clone());
        if let Some(deadline) = binding_deadline {
            session
                .constrain_deadline(deadline)
                .map_err(|cause| error(CellDispatchError::routing(cause)))?;
        }
        Ok(CellCommandInvocation {
            _submission: submission,
            dispatcher,
            admission_kind,
            cell,
            request,
            binding_arm,
            inputs,
            session,
            attempt: None,
            dispatched: false,
            ambiguous: false,
            writer_wait: false,
            capacity_wait: None,
            origin: None,
            output: None,
            archive_invocation: None,
            remote_route: None,
            binding_reservation_term: None,
            _admission: admission,
        })
    }
}

impl CellCommandInvocation {
    fn error(&self, cause: CellDispatchError) -> CellCommandError {
        let interrupted = matches!(cause.refusal(), Some(CommandFailure::Interrupted { command, .. })
            if *command == self.request.id);
        let requires_recovery = matches!(
            cause.refusal(),
            Some(CommandFailure::ApplicationOverloaded | CommandFailure::InvocationRetired)
        );
        CellCommandError {
            command: self.request.id,
            ambiguous: requires_recovery || (self.ambiguous && !interrupted),
            cause: Box::new(cause),
        }
    }

    fn checked<T>(
        &self,
        result: Result<T, CellDispatchError>,
        deadline: u64,
    ) -> Result<T, CellCommandError> {
        let output = result.map_err(|e| self.error(e))?;
        if self
            .dispatcher
            .domain
            .mono_ms()
            .map_err(|_| self.error(closed()))?
            >= deadline
        {
            return Err(self.error(CellDispatchError::runtime(RuntimeError::DeadlineExceeded)));
        }
        Ok(output)
    }

    pub fn attempt(&self) -> Option<&CellRouteAttempt> {
        self.attempt.as_ref()
    }

    pub async fn begin(&mut self) -> Result<(), CellCommandError> {
        if self.remote_route.is_some() {
            return Err(self.error(CellDispatchError::Invalid(
                "remote command destination route",
            )));
        }
        self.dispatched = true;
        let result = self
            .session
            .begin()
            .await
            .map_err(CellDispatchError::routing);
        self.attempt = Some(result.map_err(|e| self.error(e))?);
        self.dispatched = false;
        Ok(())
    }

    pub async fn retry(&mut self) -> Result<(), CellCommandError> {
        let previous = self.current()?.clone();
        self.dispatched = true;
        let result = self
            .session
            .retry(&previous)
            .await
            .map_err(CellDispatchError::routing);
        self.attempt = Some(result.map_err(|e| self.error(e))?);
        self.dispatched = false;
        Ok(())
    }

    pub async fn redirect(&mut self, hint: &GroupRoute) -> Result<(), CellCommandError> {
        let previous = self.current()?.clone();
        self.dispatched = true;
        let result = self
            .session
            .redirect(&previous, hint)
            .await
            .map_err(CellDispatchError::routing);
        self.attempt = Some(result.map_err(|e| self.error(e))?);
        self.dispatched = false;
        Ok(())
    }

    fn current(&self) -> Result<&CellRouteAttempt, CellCommandError> {
        self.attempt
            .as_ref()
            .ok_or_else(|| self.error(CellDispatchError::Invalid("missing route")))
    }

    fn command_attempt(&self, origin: &Origin) -> CommandAttempt {
        CommandAttempt {
            request: CommandRequest {
                id: self.request.id,
                operation: self.request.contract.operation.clone(),
                contract_digest: self.request.contract.digest,
                request_digest: command_request_digest(&self.request.input),
                durability: self.request.durability,
                retry_until_ms: self.request.retry_until_ms,
            },
            proposal: origin.proposal,
            preview: origin.preview,
            inputs: self.inputs,
        }
    }

    /// Retain the origin before entering SQL. A cancelled or lost preparation
    /// response resumes that producer, never a second destination's callback.
    pub async fn prepare(
        &mut self,
        runtime: &CellGroupRuntime,
        sql: &CellGroupSqlPool,
        options: CellSqlOptions,
    ) -> Result<CellCommandPreparation, CellCommandError> {
        let attempt = self.current()?.clone();
        self.session
            .validate_attempt(&attempt)
            .map_err(|e| self.error(CellDispatchError::routing(e)))?;
        if self.dispatched {
            return Err(self.error(CellDispatchError::Invalid("consumed route attempt")));
        }
        self.dispatched = true;
        if self.origin.is_some() || self.output.is_some() {
            return self.resume().await;
        }
        let domain = self.dispatcher.domain.clone();
        if !runtime.uses_domain(&domain) || !sql.uses_domain(&domain) {
            return Err(self.error(CellDispatchError::Invalid("foreign execution domain")));
        }
        let timer = domain
            .sleep_until(attempt.deadline_ms())
            .map_err(|_| self.error(closed()))?;
        let result = crate::asyncrt::select! {
            result = self.prepare_at(&attempt, runtime, sql, options, None) => result,
            _ = timer => Err(CellDispatchError::runtime(RuntimeError::DeadlineExceeded)),
        };
        self.checked(result, attempt.deadline_ms())
    }

    async fn prove_source_arm(
        &self,
        authority: &CellExecutionAuthority,
        deadline: u64,
    ) -> Result<Option<ReservedBinding>, CellDispatchError> {
        let Some(source) = &self.binding_arm else {
            return Ok(None);
        };
        let binding_seal::ExpectedSourceDecision::Armed(_) = source.request.expected else {
            return Err(CellDispatchError::Invalid(
                "binding command requires an arm",
            ));
        };
        let now = self.dispatcher.domain.mono_ms().map_err(|_| closed())?;
        let remaining = deadline
            .checked_sub(now)
            .filter(|remaining| *remaining != 0)
            .ok_or(CellDispatchError::runtime(RuntimeError::DeadlineExceeded))?;
        let timeout =
            std::time::Duration::from_millis(remaining.min(binding_seal::MAX_PREPARE_WAIT_MS));
        self.dispatcher
            .require_binding_source(source, timeout)
            .await?;
        authority.check().map_err(CellDispatchError::runtime)?;
        // The worker's activation fence carries this same target term across
        // writer acquisition. Receipt admission then checks the exact row.
        Ok(Some(ReservedBinding {
            source_claim: source.request.target.source_claim,
            due: source
                .request
                .deadline_unix_ms
                .min(source.request.target.retry_until_ms),
        }))
    }

    async fn prepare_at(
        &mut self,
        attempt: &CellRouteAttempt,
        runtime: &CellGroupRuntime,
        sql: &CellGroupSqlPool,
        options: CellSqlOptions,
        credit: Option<SqlStageCredit>,
    ) -> Result<CellCommandPreparation, CellDispatchError> {
        let authority = runtime
            .log()
            .performance()
            .measure(
                crate::raft::performance::Operation::CellCommandAuthority,
                runtime.command_authority(attempt.route().history, self.cell.clone()),
            )
            .await
            .map_err(CellDispatchError::runtime)?;
        if authority.route() != attempt.route() {
            return Err(CellDispatchError::Invalid("destination route binding"));
        }
        let binding_reservation = self.binding_reservation_cell().is_some();
        if binding_reservation && self.binding_reservation_term != Some(authority.term()) {
            return Err(CellDispatchError::runtime(RuntimeError::NotReady));
        }
        let reserved_binding = self
            .prove_source_arm(&authority, attempt.deadline_ms())
            .await?;
        if self.request.durability == Durability::S3 {
            let archive = self
                .dispatcher
                .s3
                .as_ref()
                .ok_or(CellDispatchError::Invalid("S3 command owner"))?;
            // Reserve also needs a foreground receipt proof. Avoid launching
            // a competing background cut between its apply and proof admission.
            if binding_reservation
                || self
                    .dispatcher
                    .class
                    .is_cell_rpc(&self.request.contract.operation)
            {
                self.archive_invocation = Some(archive.invocation(
                    runtime,
                    attempt.route(),
                    attempt.deadline_ms(),
                    authority.cell().witness.position.index,
                )?);
            } else {
                archive.require_runtime(runtime)?;
                archive.require_group(attempt.route())?;
            }
        } else if self
            .dispatcher
            .class
            .is_cell_rpc(&self.request.contract.operation)
        {
            // Quorum callbacks also create dependent checkpoints. Coalesce
            // their intermediate background cuts without requiring an archive
            // registration for Quorum serving. This optional scheduling hint
            // grants no durability or authority; all execution/output checks
            // remain mandatory. Unlike a proved S3 result, Quorum completion
            // cannot renew this cohort's original background deferral window.
            if let Some(archive) = &self.dispatcher.s3 {
                self.archive_invocation = archive
                    .invocation(
                        runtime,
                        attempt.route(),
                        attempt.deadline_ms(),
                        authority.cell().witness.position.index,
                    )
                    .map(|invocation| {
                        // Only authenticated framework children need the idle
                        // gap before their parent submits another dependent
                        // call. Public/System callbacks keep their existing
                        // post-return background archival cadence.
                        if self.admission_kind.is_event() {
                            invocation.coalesce_until_deadline()
                        } else {
                            invocation
                        }
                    })
                    .ok();
            }
        }
        let (proposal, preview) = self
            .dispatcher
            .domain
            .run(async {
                use rand::RngCore as _;
                let mut proposal = [0; 16];
                let mut preview = [0; 16];
                let mut rng = crate::asyncrt::rng("cell-group-command-preparation");
                rng.fill_bytes(&mut proposal);
                rng.fill_bytes(&mut preview);
                (ProposalId::new(proposal), ImageId::new(preview))
            })
            .await
            .map_err(|_| closed())?;
        let proposal = proposal.map_err(|_| CellDispatchError::Invalid("proposal ID"))?;
        let preview = preview.map_err(|_| CellDispatchError::Invalid("preview ID"))?;
        self.writer_wait = false;
        self.capacity_wait = None;
        self.session
            .mark_submitted(attempt)
            .map_err(CellDispatchError::routing)?;
        let prior_ambiguity = self.ambiguous;
        self.ambiguous = true;
        self.origin = Some(Origin {
            runtime: runtime.clone(),
            sql: sql.clone(),
            options: options.clone(),
            route: attempt.route().clone(),
            proposal,
            preview,
            prepared: None,
            submitted: false,
            settling: None,
            pending_view: None,
            prior_ambiguity,
        });
        let command = self.command_attempt(
            self.origin
                .as_ref()
                .ok_or(CellDispatchError::Invalid("missing origin"))?,
        );
        let outcome = if self.admission_kind.is_system()
            && !self
                .dispatcher
                .class
                .is_cell_rpc(&self.request.contract.operation)
        {
            sql.stage_system_owned(
                options,
                authority,
                command,
                self.dispatcher.class.clone(),
                self.request.input.clone(),
                CellSqlStageMode::InvokeBefore(attempt.deadline_ms()),
            )
            .await
        } else if self
            .dispatcher
            .class
            .is_cell_rpc(&self.request.contract.operation)
        {
            let commits = crate::raft::host_sql::cell_groups::RpcCommitContext {
                runtime: runtime.clone(),
                archive: self.dispatcher.s3.clone(),
                route: attempt.route().clone(),
                limits: options.limits(),
                max_unfinished_invocations: self.dispatcher.max_unfinished_invocations,
                deadline: attempt.deadline_ms(),
                admission: self.admission_kind,
                bindings: self.dispatcher.bindings.get().cloned(),
                reserved_binding,
            };
            sql.stage_rpc_owned(
                options,
                authority,
                command,
                self.dispatcher.class.clone(),
                self.request.input.clone(),
                commits,
            )
            .await
        } else {
            // Budget for observed in-flight settlement before entering private
            // SQL. This only shortens speculative work. The invocation and
            // receipt keep the caller's original deadline and retry identity.
            let latest = attempt.deadline_ms().saturating_sub(
                runtime
                    .settle_bound_ms(&attempt.route().history)
                    .unwrap_or_default(),
            );
            sql.stage_registered_owned(
                options,
                authority,
                command,
                self.dispatcher.class.clone(),
                self.request.input.clone(),
                CellSqlStageMode::InvokeWithSettlement {
                    latest,
                    deadline: attempt.deadline_ms(),
                }
                .entry(credit)
                .with_forecast(runtime.settlement_forecast(attempt.route().history)),
            )
            .await
        };
        match outcome {
            Ok(outcome) => self.preparation(outcome).await,
            Err(failure) => {
                self.writer_wait = failure.writer_busy;
                self.capacity_wait = failure.capacity_wait;
                // Admission refusals and received Stage errors completed without
                // installing this producer. Lost replies retain the exact origin.
                if !failure.unresolved {
                    self.origin = None;
                }
                // Clear only the uncertainty this attempt added. A generic
                // worker error may follow application entry, including an
                // overload returned after a committed checkpoint. A callback
                // that failed before staging any checkpoint committed nothing.
                if failure.before_enqueue
                    || failure.refused_before_rpc_entry
                    || failure.failed_before_checkpoint
                {
                    self.ambiguous = prior_ambiguity;
                }
                Err(CellDispatchError::execution(failure.error))
            }
        }
    }

    async fn preparation(
        &mut self,
        outcome: CellSqlOutcome,
    ) -> Result<CellCommandPreparation, CellDispatchError> {
        match outcome {
            CellSqlOutcome::Prepared(prepared) => {
                self.origin
                    .as_mut()
                    .ok_or(CellDispatchError::Invalid("missing origin"))?
                    .prepared = Some(prepared);
                Ok(CellCommandPreparation::Prepared)
            }
            CellSqlOutcome::Receipt(receipt) => {
                let response = self.response(receipt).await?;
                Ok(CellCommandPreparation::Committed(response))
            }
            _ => Err(CellDispatchError::Invalid("command preparation response")),
        }
    }

    pub async fn resume(&mut self) -> Result<CellCommandPreparation, CellCommandError> {
        let deadline = self.current()?.deadline_ms();
        let domain = self.dispatcher.domain.clone();
        if domain.mono_ms().map_err(|_| self.error(closed()))? >= deadline {
            return Err(self.error(CellDispatchError::runtime(RuntimeError::DeadlineExceeded)));
        }
        let timer = domain
            .sleep_until(deadline)
            .map_err(|_| self.error(closed()))?;
        let result = crate::asyncrt::select! {
            result = self.resume_at() => result,
            _ = timer => Err(CellDispatchError::runtime(RuntimeError::DeadlineExceeded)),
        };
        self.checked(result, deadline)
    }

    async fn resume_at(&mut self) -> Result<CellCommandPreparation, CellDispatchError> {
        if self.output.is_some() {
            return self
                .finish_output()
                .await
                .map(CellCommandPreparation::Committed);
        }
        let origin = self
            .origin
            .as_ref()
            .ok_or(CellDispatchError::Invalid("missing origin"))?;
        match origin.sql.resume(self.cell.clone(), origin.proposal).await {
            Ok(prepared) => self.preparation(CellSqlOutcome::Prepared(prepared)).await,
            Err(ExecutionError::Uncertain) => self.lookup().await,
            Err(error) => Err(CellDispatchError::execution(error)),
        }
    }

    // A lost duplicate/settlement response can leave no pending producer. The
    // registered path with allow_new=false may return its receipt, never execute.
    async fn lookup(&mut self) -> Result<CellCommandPreparation, CellDispatchError> {
        let origin = self
            .origin
            .as_ref()
            .ok_or(CellDispatchError::Invalid("missing origin"))?;
        let authority = origin
            .runtime
            .execution_authority(origin.route.history, self.cell.clone())
            .await
            .map_err(CellDispatchError::runtime)?;
        if authority.route() != &origin.route {
            return Err(CellDispatchError::Invalid("origin route binding"));
        }
        let outcome = origin
            .sql
            .stage_command_lookup(
                origin.options.clone(),
                authority,
                self.command_attempt(origin),
                self.dispatcher.class.clone(),
                self.request.input.clone(),
                self.admission_kind,
            )
            .await
            .map_err(|failure| CellDispatchError::execution(failure.error))?;
        self.preparation(outcome).await
    }

    pub async fn submit(&mut self) -> Result<CellCommandSubmission, CellCommandError> {
        let deadline = self.current()?.deadline_ms();
        let domain = self.dispatcher.domain.clone();
        if domain.mono_ms().map_err(|_| self.error(closed()))? >= deadline {
            return Err(self.error(CellDispatchError::runtime(RuntimeError::DeadlineExceeded)));
        }
        let timer = domain
            .sleep_until(deadline)
            .map_err(|_| self.error(closed()))?;
        let result = crate::asyncrt::select! {
            result = self.submit_at(false) => result,
            _ = timer => Err(CellDispatchError::runtime(RuntimeError::DeadlineExceeded)),
        };
        self.checked(result, deadline)
    }

    /// `settle` also asks the group to settle the accepted entry as it applies
    /// it. Only an owned call consumes that; here the phase API's caller decides
    /// when to settle.
    async fn submit_at(
        &mut self,
        settle: bool,
    ) -> Result<CellCommandSubmission, CellDispatchError> {
        let origin = self
            .origin
            .as_mut()
            .ok_or(CellDispatchError::Invalid("missing origin"))?;
        let prepared = origin
            .prepared
            .as_ref()
            .ok_or(CellDispatchError::Invalid("missing preparation"))?;
        if let Some(proof) = prepared.rejection().map_err(CellDispatchError::runtime)? {
            return self.reject(proof).await;
        }
        origin.submitted = true;
        origin
            .sql
            .hand_off(prepared)
            .map_err(CellDispatchError::execution)?;
        let (submission, settling) = if settle {
            prepared
                .submit_and_settle(
                    &origin.runtime,
                    &origin.sql,
                    &origin.route,
                    self.cell.clone(),
                )
                .await
                .map(|(submission, settling)| (submission, Some(settling)))
        } else {
            let submission = prepared.submit(&origin.runtime).await;
            submission.map(|submission| (submission, None))
        }
        .map_err(CellDispatchError::runtime)?;
        match submission {
            CellSqlSubmission::Accepted(accepted) => {
                origin.settling = settling;
                Ok(CellCommandSubmission::Accepted(accepted))
            }
            CellSqlSubmission::Rejected(proof) => self.reject(proof).await,
        }
    }

    async fn reject(
        &mut self,
        proof: CellSqlRejection,
    ) -> Result<CellCommandSubmission, CellDispatchError> {
        let origin = self
            .origin
            .as_ref()
            .ok_or(CellDispatchError::Invalid("missing origin"))?;
        match origin.sql.reject(self.cell.clone(), proof).await {
            // The retained seal proves this exact preparation can never append;
            // Uncertain here means its worker cleanup has already removed it.
            Ok(()) | Err(ExecutionError::Uncertain) => (),
            Err(error) => return Err(CellDispatchError::execution(error)),
        }
        // That proof settles only the uncertainty this preparation's staging
        // added. Uncertainty retained from an earlier attempt stays. So does
        // that of a final RPC preparation staged after committed root
        // checkpoints: the seal excludes only this proposal, never those
        // transactions or the child calls they authorized.
        if let Some(origin) = self.origin.take() {
            let after_checkpoint = origin
                .prepared
                .as_ref()
                .is_none_or(CellSqlPrepared::follows_checkpoint);
            self.ambiguous = origin.prior_ambiguity || after_checkpoint;
        }
        Ok(CellCommandSubmission::Rejected)
    }

    /// Call after durable apply progress. Same-term absence remains uncertain;
    /// only the existing newer-term barrier can establish NotCommitted.
    pub async fn settle(&mut self) -> Result<CellCommandSettlement, CellCommandError> {
        let deadline = self.current()?.deadline_ms();
        let domain = self.dispatcher.domain.clone();
        if domain.mono_ms().map_err(|_| self.error(closed()))? >= deadline {
            return Err(self.error(CellDispatchError::runtime(RuntimeError::DeadlineExceeded)));
        }
        let timer = domain
            .sleep_until(deadline)
            .map_err(|_| self.error(closed()))?;
        let result = crate::asyncrt::select! {
            result = self.settle_at() => result,
            _ = timer => Err(CellDispatchError::runtime(RuntimeError::DeadlineExceeded)),
        };
        self.checked(result, deadline)
    }

    async fn settle_at(&mut self) -> Result<CellCommandSettlement, CellDispatchError> {
        if self.output.is_some() {
            return self
                .finish_output()
                .await
                .map(CellCommandSettlement::Committed);
        }
        let origin = self
            .origin
            .as_mut()
            .ok_or(CellDispatchError::Invalid("missing origin"))?;
        if !origin.submitted {
            return Err(CellDispatchError::Invalid("command not submitted"));
        }
        let authority = origin
            .runtime
            .reconciliation_authority(origin.route.history, self.cell.clone())
            .await
            .map_err(CellDispatchError::runtime)?;
        if authority.route() != &origin.route {
            return Err(CellDispatchError::Invalid("origin route binding"));
        }
        let view = (authority.term(), authority.cell().version.clone());
        if origin.pending_view.as_ref() == Some(&view) {
            // Fetch and check current route, membership, term and selected
            // leaf even when unrelated group progress needs no SQL work.
            authority.check().map_err(CellDispatchError::runtime)?;
            return Err(CellDispatchError::execution(ExecutionError::Uncertain));
        }
        origin.pending_view = None;
        match origin
            .sql
            .observe_reconciliation(origin.proposal, authority)
            .await
        {
            Ok(CellSqlReconciliationObservation::Pending) => {
                origin.pending_view = Some(view);
                Err(CellDispatchError::execution(ExecutionError::Uncertain))
            }
            Ok(CellSqlReconciliationObservation::Retained) => {
                // Ownership replaces a Resume round trip, but the next
                // attempt still needs fresh authority and SQL reconciliation.
                Err(CellDispatchError::execution(ExecutionError::Uncertain))
            }
            Ok(CellSqlReconciliationObservation::Resolved(resolution)) => {
                self.resolve(resolution).await
            }
            Err(ExecutionError::Uncertain) => {
                match origin.sql.resume(self.cell.clone(), origin.proposal).await {
                    Ok(_) => return Err(CellDispatchError::execution(ExecutionError::Uncertain)),
                    Err(ExecutionError::Uncertain) => (),
                    Err(error) => return Err(CellDispatchError::execution(error)),
                }
                match self.lookup().await? {
                    CellCommandPreparation::Committed(receipt) => {
                        Ok(CellCommandSettlement::Committed(receipt))
                    }
                    CellCommandPreparation::Prepared => {
                        Err(CellDispatchError::Invalid("lookup executed a command"))
                    }
                }
            }
            Err(error) => Err(CellDispatchError::execution(error)),
        }
    }

    async fn resolve(
        &mut self,
        resolution: CellSqlReconciliation,
    ) -> Result<CellCommandSettlement, CellDispatchError> {
        match resolution {
            CellSqlReconciliation::Committed(receipt) => {
                let response = self.response(receipt).await?;
                Ok(CellCommandSettlement::Committed(response))
            }
            CellSqlReconciliation::NotCommitted => {
                self.origin = None;
                Ok(CellCommandSettlement::NotCommitted)
            }
            CellSqlReconciliation::Refused(failure) => {
                self.origin = None;
                Ok(CellCommandSettlement::Refused(failure))
            }
        }
    }
}

fn fingerprint(
    cell: &CellHistory,
    request: &CellCommandRequest,
    inputs: CommandInputs,
    limits: CellRoutingLimits,
    admission_kind: CommandAdmission,
) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"cellule-cell-command-invocation-1\0");
    match admission_kind {
        CommandAdmission::Binding => hash.update(b"binding-command\0"),
        CommandAdmission::BindingEvent => hash.update(b"binding-event-command\0"),
        _ => (),
    }
    hash.update(cell_image_history_digest(cell));
    hash.update(request.id.client.bytes());
    hash.update(request.id.sequence().to_be_bytes());
    hash.update((request.contract.operation.len() as u32).to_be_bytes());
    hash.update(request.contract.operation.as_bytes());
    hash.update(request.contract.digest);
    hash.update(command_request_digest(&request.input));
    hash.update([match request.durability {
        Durability::Quorum => 1,
        Durability::S3 => 2,
    }]);
    hash.update(request.retry_until_ms.to_be_bytes());
    hash.update(inputs.now_unix_millis.to_be_bytes());
    hash.update(inputs.random);
    hash.update(limits.timeout.as_nanos().to_be_bytes());
    hash.update([limits.max_attempts]);
    hash.finalize().into()
}
