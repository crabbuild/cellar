// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A suspended SDK RPC retains one private transaction on its SQL owner.

use super::*;
use crate::application::storage::RaftDispatchContext;
use crate::application::{consensus::CommandTarget, HandlerFuture};
use crate::storage::ActiveCommand;
use std::sync::Arc;
use std::task::{Context, Poll};

pub(crate) enum CellRpcStart {
    Open(Box<CellRpcTurn>),
    Duplicate(Box<CellCommittedReceipt>),
}

/// Checked on SQL, then owned by physical retirement until the original owner
/// joins. No SQLite connection, callback or continuation crosses this handoff.
pub(crate) struct CellCheckpointRetirement {
    retirement: CellPrivateRetirement,
    retired: CellCheckpointRetired,
}

/// Only completed physical retirement can return this exact-owner continuation.
pub(crate) struct CellCheckpointRetired {
    previous: Arc<CellExecutionAuthority>,
    committed: CellExecutionAuthority,
    receipt: CellCommittedReceipt,
}

impl CellCheckpointRetirement {
    /// Metadata from the exact applied checkpoint may start S3 verification.
    /// It grants no continuation authority; only joined retirement returns that.
    pub(crate) fn archive_receipt(&self) -> Option<CellCommittedReceipt> {
        let receipt = &self.retired.receipt;
        (receipt.receipt.minimum_durability() == Durability::S3).then(|| CellCommittedReceipt {
            receipt: receipt.receipt.clone(),
            version: receipt.version.clone(),
            position: receipt.position,
            witness: receipt.witness,
        })
    }

    pub(crate) fn finish(self) -> Result<CellCheckpointRetired, ExecutionError> {
        self.retirement.finish()?;
        Ok(self.retired)
    }
}

pub(crate) struct CellRpcDispatch {
    pub domain: crate::asyncrt::DomainToken,
    pub deadline: u64,
    pub bindings: Option<Arc<dyn crate::application::cell_bindings::Host>>,
    pub max_unfinished_invocations: usize,
}

/// The exact source arm and the deadline already indexed by the target.
#[derive(Clone, Copy)]
pub(crate) struct ReservedBinding {
    pub source_claim: [u8; 32],
    pub due: u64,
}

pub(crate) struct CellRpcEnvironment<'a> {
    pub admission: CommandAdmission,
    pub reserved_binding: Option<ReservedBinding>,
    pub activation: &'a mut Option<crate::application::consensus::CellRpcActivation>,
    pub reserve: &'a mut dyn FnMut() -> Result<(), ExecutionError>,
    pub dispatch: Option<CellRpcDispatch>,
}

pub(crate) struct CellRpcTurn {
    future: HandlerFuture<Vec<u8>>,
    output: Option<anyhow::Result<Vec<u8>>>,
    transaction: ActiveCommand,
    attempt: CommandAttempt,
    reserved_binding: Option<[u8; 32]>,
    preparation: Option<StagePreparation>,
    step: u64,
    due: Option<u64>,
}

impl CellRpcTurn {
    pub(crate) fn retain_parked_image(
        &self,
        executor: CellPrivateExecutor,
    ) -> Result<(), ExecutionError> {
        let connection = executor
            .working
            .as_ref()
            .ok_or(ExecutionError::RebuildRequired)?
            .database()
            .framework();
        // SAFETY: the whole executor moves into the cursor arena below. Its
        // SQLite, capture VFS and admitted workspace outlive every retained VM.
        let database = unsafe { connection.handle() };
        self.transaction
            .retain_cursor_image(
                database,
                Box::new(move || executor.close().map_err(anyhow::Error::from)),
            )
            .map_err(private_failure)
    }

    /// Whether this invocation staged a root checkpoint. Until it does, none
    /// of its work can commit: a failure rolls back the whole attempt.
    pub(crate) fn staged_checkpoint(&self) -> bool {
        self.step != 0
    }

    pub(crate) fn can_park(&self) -> Result<bool, ExecutionError> {
        Ok(self.step != 0
            && self.output.as_ref().is_none_or(Result::is_ok)
            && self.transaction.can_park().map_err(private_failure)?)
    }

    pub(crate) fn can_poll_parked_io(&self) -> bool {
        self.step != 0 && self.transaction.can_poll_parked_io()
    }

    pub(crate) fn waiting_on_owned_io(&self) -> bool {
        self.step != 0
            && self.output.is_none()
            && (self.transaction.waiting_on_queries() || self.transaction.can_poll_parked_io())
    }

    pub(crate) fn poll_parked_io(&self, cx: &mut Context<'_>) -> Result<bool, ExecutionError> {
        self.transaction.poll_parked_io(cx).map_err(private_failure)
    }

    pub(crate) fn close_parked(self) -> Result<(), ExecutionError> {
        let dropped = drop_handler(self.future);
        self.transaction
            .close_parked()
            .and(dropped)
            .map_err(private_failure)
    }

    pub(crate) fn take_checkpoint(
        &self,
    ) -> Option<tokio::sync::oneshot::Sender<Result<(), String>>> {
        self.transaction.take_checkpoint()
    }

    /// Drive the owned waiter notified by a proven checkpoint before its
    /// dependent handler. Otherwise the handler observes its reply bridge as
    /// pending and can park even though the checkpoint has already completed.
    /// The SQL owner rechecks admission and authority around this bounded poll.
    pub(crate) fn poll_checkpoint_work(&self, cx: &mut Context<'_>) -> anyhow::Result<()> {
        self.transaction.poll_work(cx).map(|_| ())
    }

    pub(crate) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<anyhow::Result<Vec<u8>>> {
        if self.output.is_none() {
            match self
                .transaction
                .turn(|_| Ok(RaftClass::poll_cell_rpc(&mut self.future, cx)))
            {
                Ok(Poll::Ready(result)) => {
                    self.output = Some(result);
                    // Unreferenced tasks, such as abort timers, end with the
                    // root callback; referenced work still joins below.
                    if let Err(error) = self.transaction.close_unreferenced() {
                        return Poll::Ready(Err(error));
                    }
                }
                Ok(Poll::Pending) => (),
                Err(error) => return Poll::Ready(Err(error)),
            }
        }
        if self.output.as_ref().is_some_and(Result::is_err) {
            return Poll::Ready(self.output.take().expect("terminal RPC output"));
        }
        if self.transaction.has_facet_checkpoint() {
            return Poll::Pending;
        }
        match self.transaction.poll_work(cx) {
            Ok(true) => Poll::Pending,
            Ok(false) => self.output.take().map_or(Poll::Pending, Poll::Ready),
            Err(error) => Poll::Ready(Err(error)),
        }
    }
}

impl CellPrivateExecutor {
    pub(crate) fn start_rpc(
        &mut self,
        attempt: CommandAttempt,
        class: &RaftClass,
        input: &[u8],
        allow_new: bool,
        independent: bool,
        environment: CellRpcEnvironment<'_>,
    ) -> Result<CellRpcStart, ExecutionError> {
        let reserved_binding = environment
            .reserved_binding
            .map(|binding| binding.source_claim);
        if reserved_binding.is_some() != environment.admission.is_binding() {
            return Err(ExecutionError::Refused(
                CommandFailure::UnsupportedCapability,
            ));
        }
        let contract = super::super::registered::validate_admission(
            self.options.limits,
            self.options.application_digest,
            &self.authority.cell().version.history,
            &attempt.request,
            class,
            input,
            environment.admission,
        )?;
        let mut preparation = match self.prepare_stage(&attempt, allow_new, reserved_binding)? {
            StageAdmission::Duplicate(receipt) => return Ok(CellRpcStart::Duplicate(receipt)),
            StageAdmission::New(preparation) => preparation,
        };
        let dispatch_due = environment
            .dispatch
            .as_ref()
            .map(|dispatch| RaftDispatchContext::wall_deadline(&dispatch.domain, dispatch.deadline))
            .transpose()
            .map_err(private_failure)?;
        let reserved_due = environment.reserved_binding.map(|binding| binding.due);
        let due = reserved_due.or(dispatch_due);
        if let Some(dispatch) = environment.dispatch.as_ref() {
            let connection = self
                .working
                .as_ref()
                .ok_or(ExecutionError::RebuildRequired)?
                .database()
                .framework();
            let (count, _) =
                receipts::invocation_summary(connection, dispatch.max_unfinished_invocations)?;
            if count >= dispatch.max_unfinished_invocations as u64 {
                return Err(ExecutionError::Refused(CommandFailure::Overloaded));
            }
        }
        (environment.reserve)()?;
        let database = self
            .working
            .as_mut()
            .ok_or(ExecutionError::RebuildRequired)?
            .database_mut();
        let transaction = database
            .begin_with_activation(
                attempt.inputs,
                if independent {
                    self.options.limits.max_pending_transactions
                } else {
                    0
                },
                environment
                    .activation
                    .as_ref()
                    .map(|activation| activation.resources()),
            )
            .map_err(private_failure)?;
        // Entry already proves this committed image under Quorum. Capture the
        // baseline before maintenance and constructors: any private writes or
        // schema changes still require a checkpoint before dependent reads.
        transaction.mark_quorum_read_base(attempt.request.durability == Durability::Quorum);
        if let Some(CellRpcDispatch {
            domain,
            deadline,
            bindings,
            ..
        }) = environment.dispatch
        {
            transaction
                .bind_dispatch(RaftDispatchContext {
                    domain,
                    deadline,
                    schema_digest: class.schema_digest(),
                    result_limit: self.options.limits.max_result_bytes,
                    checkpoint_limit: self.options.limits.envelope.max_payload_bytes,
                    fence: self.authority.activation_fence(),
                    minimum: attempt.request.durability,
                    binding_source: bindings.and_then(|host| {
                        class.cell_configuration_digest().map(|configuration| {
                            crate::application::cell_bindings::Source {
                                host,
                                history: self.authority.cell().version.history.clone(),
                                group: self.authority.route().history,
                                term: self.authority.term().get(),
                                parent: attempt.request.id,
                                parent_fingerprint: attempt.request.request_digest,
                                configuration,
                                retry_until_ms: attempt.request.retry_until_ms,
                                now_unix_millis: attempt.inputs.now_unix_millis,
                                durability: attempt.request.durability,
                                deadline_unix_ms: dispatch_due
                                    .map(|deadline| deadline.min(reserved_due.unwrap_or(deadline))),
                                hint: Default::default(),
                            }
                        })
                    }),
                })
                .map_err(private_failure)?;
        }
        let future = transaction.turn(|tx| {
            command::maintain(&attempt, preparation.maintenance.take(), tx)?;
            self.authority.check().map_err(authority_failure)?;
            class.start_cell_rpc(
                &contract,
                CommandTarget {
                    cell: &self.authority.cell().version.history,
                    route_epoch: Some(self.authority.route().epoch),
                },
                input,
                tx,
                environment.activation,
            )
        });
        let future = match future {
            Ok(future) => future,
            Err(error) => {
                database.abort(transaction).map_err(private_failure)?;
                return Err(private_failure(error));
            }
        };
        Ok(CellRpcStart::Open(Box::new(CellRpcTurn {
            future,
            output: None,
            transaction,
            attempt,
            reserved_binding,
            preparation: Some(preparation),
            step: 0,
            due,
        })))
    }

    pub(crate) fn check_rpc(&self) -> Result<(), ExecutionError> {
        self.authority.check().map_err(authority_failure)
    }

    pub(crate) fn rpc_activation_fence(&self) -> crate::raft::cell_groups::CellActivationFence {
        self.authority.activation_fence()
    }

    pub(crate) fn rpc_term_current(&self) -> bool {
        self.authority.term_current()
    }

    pub(crate) fn finish_rpc(
        &mut self,
        turn: CellRpcTurn,
        result: anyhow::Result<Vec<u8>>,
    ) -> Result<CellPrivatePreparation, ExecutionError> {
        let CellRpcTurn {
            future,
            output: _,
            transaction,
            attempt,
            reserved_binding,
            preparation,
            step,
            due: _,
        } = turn;
        // A callback destructor runs with its Storage view uninstalled.
        let dropped = drop_handler(future);
        let cancelled = transaction.cancel_work();
        let owner = self.invocation_owner()?;
        let failure = result
            .as_ref()
            .err()
            .and_then(|error| {
                error.downcast_ref::<crate::application::consensus::native_work::Failure>()
            })
            .map(|failure| (failure.work.clone(), failure.leased_until, failure.at_ms));
        if let Some((work, leased_until, at_ms)) = failure {
            let cleanup = dropped.and(cancelled);
            // Reinstall the connection and roll back only unsynced application
            // writes. Earlier independently proven checkpoints remain intact.
            self.working
                .as_mut()
                .ok_or(ExecutionError::RebuildRequired)?
                .database_mut()
                .abort(transaction)
                .map_err(private_failure)?;
            cleanup.map_err(private_failure)?;
            self.check_rpc()?;
            if step == 0
                || attempt.request.operation
                    != crate::application::consensus::native_work::OPERATION
            {
                return Err(ExecutionError::Invalid("unproven native alarm failure"));
            }
            let limits = self.options.limits;
            self.working
                .as_mut()
                .ok_or(ExecutionError::RebuildRequired)?
                .database_mut()
                .transaction(attempt.inputs, |tx| {
                    if limits.max_result_bytes < 1 {
                        return Err(CommandFailure::Overloaded.into());
                    }
                    let connection = tx.framework()?;
                    crate::application::consensus::native_work::retry_failed(
                        &connection,
                        &work,
                        leased_until,
                        at_ms,
                        true,
                    )?;
                    // This is a completed private maintenance command, not a
                    // successful application result. Output 2 records failure.
                    receipts::complete_rpc(&connection, &attempt.request, &limits, step, vec![2])?;
                    command::finish(limits, &connection, Some(owner))
                })
                .map_err(private_failure)?;
        } else {
            let result = result.and_then(|result| {
                dropped?;
                cancelled?;
                self.check_rpc()?;
                transaction.turn(|tx| {
                    if result.len() > self.options.limits.max_result_bytes {
                        return Err(CommandFailure::Overloaded.into());
                    }
                    let connection = tx.framework()?;
                    if let Some(source_claim) = reserved_binding.filter(|_| step == 0) {
                        receipts::complete_reserved_rpc(
                            &connection,
                            &attempt.request,
                            source_claim,
                            &self.options.limits,
                            result,
                        )?;
                    } else {
                        receipts::complete_rpc(
                            &connection,
                            &attempt.request,
                            &self.options.limits,
                            step,
                            result,
                        )?;
                    }
                    command::finish(self.options.limits, &connection, Some(owner))
                })
            });
            self.working
                .as_mut()
                .ok_or(ExecutionError::RebuildRequired)?
                .database_mut()
                .settle(transaction, result)
                .map_err(|error| {
                    // This is adapter admission, not a SQL bank refusal. The
                    // result classifies the failure without settling earlier
                    // checkpoints or permitting the caller to replay.
                    if error.is::<crate::application::ApplicationOverloaded>() {
                        ExecutionError::Refused(CommandFailure::ApplicationOverloaded)
                    } else {
                        private_failure(error)
                    }
                })?;
        }
        Ok(self
            .capture_stage_input(
                attempt,
                preparation.ok_or(ExecutionError::Invalid("RPC preparation missing"))?,
            )?
            .completed_rpc(step))
    }

    pub(crate) fn stage_rpc_checkpoint(
        &mut self,
        turn: &mut CellRpcTurn,
    ) -> Result<(CellPrivatePreparation, CellCheckpointGrant), ExecutionError> {
        self.check_rpc()?;
        let step = turn
            .step
            .checked_add(1)
            .ok_or(ExecutionError::Invalid("RPC checkpoint exhausted"))?;
        let due = turn
            .due
            .ok_or(ExecutionError::Invalid("RPC checkpoint deadline"))?;
        let owner = self.invocation_owner()?;
        turn.transaction
            .prepare_checkpoint()
            .map_err(private_failure)?;
        turn.transaction
            .turn(|tx| {
                let connection = tx.framework()?;
                if let Some(source_claim) = turn.reserved_binding.filter(|_| step == 1) {
                    receipts::record_reserved_rpc_step(
                        &connection,
                        &turn.attempt.request,
                        source_claim,
                        &self.options.limits,
                        due,
                    )?;
                } else {
                    receipts::record_rpc_step(
                        &connection,
                        &turn.attempt.request,
                        &self.options.limits,
                        step,
                        due,
                    )?;
                }
                if step == 1 {
                    receipts::reserve_owner_identity(
                        &connection,
                        owner,
                        self.options.limits.max_client_identities,
                    )?;
                }
                command::finish(self.options.limits, &connection, Some(owner))
            })
            .map_err(private_failure)?;
        self.working
            .as_mut()
            .ok_or(ExecutionError::RebuildRequired)?
            .database_mut()
            .checkpoint(&turn.transaction)
            .map_err(private_failure)?;
        // Read the actual frozen row on its SQL owner, before handing immutable
        // capture to another task. This metadata grants no continuation rights.
        let receipt = if turn.attempt.request.durability == Durability::S3 {
            Some(
                receipts::lookup_rpc_identity(
                    self.working
                        .as_ref()
                        .ok_or(ExecutionError::RebuildRequired)?
                        .database()
                        .framework(),
                    &turn.attempt.request,
                    &self.options.limits,
                )?
                .ok_or(ExecutionError::Invalid("checkpoint captured receipt"))?,
            )
        } else {
            None
        };
        use rand::RngCore as _;
        let mut rng = crate::asyncrt::rng("cell-rpc-checkpoint");
        let mut proposal = [0; 16];
        let mut preview = [0; 16];
        rng.fill_bytes(&mut proposal);
        rng.fill_bytes(&mut preview);
        let attempt = CommandAttempt {
            request: turn.attempt.request.clone(),
            proposal: ProposalId::new(proposal)
                .map_err(|_| ExecutionError::Invalid("RPC checkpoint proposal"))?,
            preview: cellar_ltx::generation::ImageId::new(preview)
                .map_err(|_| ExecutionError::Invalid("RPC checkpoint preview"))?,
            inputs: turn.attempt.inputs,
        };
        let preparation = turn
            .preparation
            .take()
            .ok_or(ExecutionError::Invalid("RPC checkpoint preparation"))?;
        let captured = self
            .capture_stage_input(attempt, preparation)?
            .checkpoint(step);
        turn.step = step;
        let grant = self.checkpoint_grant(&captured, receipt)?;
        Ok((captured, grant))
    }

    pub(crate) fn rpc_checkpoint_version(
        &self,
    ) -> Result<cellar_logic::cell_group::CellVersion, ExecutionError> {
        self.pending
            .as_ref()
            .map(|pending| pending.result.clone())
            .ok_or(ExecutionError::Uncertain)
    }

    pub(crate) fn prepare_rpc_checkpoint_retirement(
        &mut self,
        committed: CellExecutionAuthority,
        reconciliation: CellReconciliationAuthority,
    ) -> Result<CellCheckpointRetirement, ExecutionError> {
        let pending = self.pending.as_ref().ok_or(ExecutionError::Uncertain)?;
        let step = pending
            .rpc_step
            .ok_or(ExecutionError::Invalid("RPC checkpoint kind"))?;
        if !pending.submitted
            || committed.route() != self.authority.route()
            || committed.term() != self.authority.term()
            || committed.cell().version != pending.result
            || reconciliation.term() != committed.term()
            || reconciliation.cell().version != pending.result
        {
            return Err(ExecutionError::Uncertain);
        }
        if !self.authority.accepts_reconciliation(&reconciliation)
            || !committed.accepts_reconciliation(&reconciliation)
        {
            return Err(ExecutionError::Invalid("cell reconciliation identity"));
        }
        let check = || {
            reconciliation.check().map_err(|error| match error {
                RuntimeError::NotReady => ExecutionError::Uncertain,
                error => authority_failure(error),
            })
        };
        check()?;
        committed.check().map_err(authority_failure)?;
        // This writer has not run application/owned work since capture and
        // retains its cell lease until checkpoint settlement. Its frozen SQL
        // state produced the exact image proven above. Read that same receipt
        // without opening another immutable connection/cache. Other images or
        // terms still use ordinary committed-image reconciliation.
        let receipt = {
            let connection = self
                .working
                .as_ref()
                .ok_or(ExecutionError::RebuildRequired)?
                .database()
                .framework();
            if !connection.is_autocommit() {
                return Err(ExecutionError::Invalid(
                    "RPC checkpoint writer is not frozen",
                ));
            }
            receipts::lookup_rpc_identity(connection, &pending.request, &self.options.limits)?
                .ok_or(ExecutionError::Uncertain)?
        };
        if receipt.unfinished_step() != Some(step) || !receipt.result().is_empty() {
            return Err(ExecutionError::Invalid("RPC checkpoint receipt binding"));
        }
        let receipt = CellCommittedReceipt {
            receipt,
            version: committed.cell().version.clone(),
            position: committed.cell().last_mutation,
            witness: committed.cell().witness,
        };
        check()?;
        committed.check().map_err(authority_failure)?;
        Ok(CellCheckpointRetirement {
            retirement: self.defer_retirement()?,
            retired: CellCheckpointRetired {
                previous: self.authority.clone(),
                committed,
                receipt,
            },
        })
    }

    pub(crate) fn adopt_rpc_checkpoint(
        &mut self,
        retired: CellCheckpointRetired,
    ) -> Result<CellCommittedReceipt, ExecutionError> {
        if self.pending.is_some()
            || self.preparing.is_some()
            || !Arc::ptr_eq(&self.authority, &retired.previous)
        {
            return Err(ExecutionError::Invalid("RPC checkpoint retirement owner"));
        }
        // Time, term and activation may change during physical retirement.
        // The owning SQL worker alone may adopt authority and resume the VM.
        retired.committed.check().map_err(authority_failure)?;
        self.authority = Arc::new(retired.committed);
        Ok(retired.receipt)
    }

    pub(crate) fn continue_rpc_checkpoint(
        &mut self,
        turn: &mut CellRpcTurn,
    ) -> Result<(), ExecutionError> {
        self.check_rpc()?;
        if self.pending.is_some() || turn.preparation.is_some() {
            return Err(ExecutionError::Invalid("RPC checkpoint remains pending"));
        }
        let read_source = turn.transaction.take_s3_read_source();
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
        let working = self
            .working
            .as_mut()
            .ok_or(ExecutionError::RebuildRequired)?;
        working
            .trim_cell(&self.options, self.authority.image())
            .map_err(storage)?;
        working.begin_mutation();
        working
            .database_mut()
            .continue_checkpoint(&turn.transaction)
            .map_err(private_failure)?;
        turn.transaction.mark_checkpoint_proven();
        turn.transaction.mark_quorum_read_base(
            turn.step != 0 && turn.attempt.request.durability == Durability::Quorum,
        );
        // Park can rebase onto another client's commit. SQLite counters alone
        // cannot establish S3 coverage of that image; retain only the exact
        // archived source version, and recheck birth/fence at each read.
        if turn.step != 0 && turn.attempt.request.durability == Durability::S3 {
            if let Some(proof) = read_source.filter(|proof| {
                proof.version() == &self.authority.cell().version
                    && proof.route() == self.authority.route()
            }) {
                turn.transaction.mark_s3_read_base(proof);
            }
        }
        turn.preparation = Some(StagePreparation {
            sequence,
            log_reservation,
            maintenance: None,
        });
        Ok(())
    }

    pub(crate) fn park_rpc(&mut self, turn: &mut CellRpcTurn) -> Result<(), ExecutionError> {
        self.check_rpc()?;
        if self.pending.is_some() || !turn.can_park()? {
            return Err(ExecutionError::Invalid("RPC is not between proven roots"));
        }
        self.working
            .as_mut()
            .ok_or(ExecutionError::RebuildRequired)?
            .database_mut()
            .park(&turn.transaction)
            .map_err(private_failure)?;
        turn.preparation = None;
        Ok(())
    }

    pub(crate) fn bind_rpc_s3_read_source(
        &self,
        turn: &CellRpcTurn,
        proof: Arc<crate::raft::cell_groups::S3ReadSourceProof>,
    ) -> Result<(), ExecutionError> {
        self.check_rpc()?;
        if turn.step == 0
            || turn.preparation.is_none()
            || turn.attempt.request.durability != Durability::S3
            || proof.version() != &self.authority.cell().version
            || proof.route() != self.authority.route()
        {
            return Err(ExecutionError::Invalid("S3 read source version"));
        }
        turn.transaction.mark_s3_read_base(proof);
        Ok(())
    }

    pub(crate) fn resume_rpc(&mut self, turn: &mut CellRpcTurn) -> Result<(), ExecutionError> {
        self.check_rpc()?;
        if turn.step == 0 || turn.preparation.is_some() || self.pending.is_some() {
            return Err(ExecutionError::Invalid("RPC resume state"));
        }
        let working = self
            .working
            .as_mut()
            .ok_or(ExecutionError::RebuildRequired)?;
        let receipt = receipts::lookup_rpc_identity(
            working.database_mut().framework(),
            &turn.attempt.request,
            &self.options.limits,
        )?;
        if receipt.as_ref().and_then(StoredReceipt::unfinished_step) != Some(turn.step) {
            return Err(ExecutionError::Uncertain);
        }
        self.continue_rpc_checkpoint(turn)
    }

    pub(crate) fn abort_rpc(&mut self, turn: CellRpcTurn) -> Result<(), ExecutionError> {
        let CellRpcTurn {
            future,
            transaction,
            ..
        } = turn;
        let dropped = drop_handler(future);
        let cancelled = transaction.cancel_work();
        self.working
            .as_mut()
            .ok_or(ExecutionError::RebuildRequired)?
            .database_mut()
            .abort(transaction)
            .and(dropped)
            .and(cancelled)
            .map_err(private_failure)
    }
}

fn drop_handler(future: HandlerFuture<Vec<u8>>) -> anyhow::Result<()> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(future)))
        .map_err(crate::native_worker::panic_error)
}
