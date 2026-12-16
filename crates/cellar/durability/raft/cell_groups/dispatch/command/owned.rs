// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Controller-only execution: response expiry never cancels a physical phase.
use super::*;
use tokio::sync::watch;

impl CellCommandInvocation {
    pub(crate) fn binding_reservation_cell(&self) -> Option<&CellHistory> {
        (self.admission_kind.is_system()
            && self.request.contract.operation == crate::raft::execution::binding_seal::RESERVE)
            .then_some(&self.cell)
    }

    pub(crate) fn binding_turn_refusal(&self) -> CellCommandError {
        self.error(CellDispatchError::execution(ExecutionError::Refused(
            CommandFailure::UnsupportedCapability,
        )))
    }

    pub(crate) fn bind_binding_reservation_term(&mut self, term: cellar_logic::consensus::Term) {
        self.binding_reservation_term = Some(term);
    }

    pub(crate) fn is_native_callback(&self) -> bool {
        self.admission_kind.is_system()
            && self.request.contract.operation
                == crate::application::consensus::native_work::OPERATION
    }

    pub(crate) fn native_callback_cell(&self) -> Option<&CellHistory> {
        self.is_native_callback().then_some(&self.cell)
    }

    pub(crate) fn controller_admission(
        &self,
        domain: &DomainToken,
    ) -> Result<(CommandId, u64, usize), CellCommandError> {
        if !self.dispatcher.domain.same_owner(domain)
            || self.attempt.is_some()
            || self.dispatched
            || self.origin.is_some()
            || self.output.is_some()
        {
            return Err(self.error(CellDispatchError::Invalid(
                "controller requires a fresh local invocation",
            )));
        }
        let deadline = self.session.deadline_ms();
        if domain.mono_ms().map_err(|_| self.error(closed()))? >= deadline {
            return Err(self.error(CellDispatchError::runtime(RuntimeError::DeadlineExceeded)));
        }
        let bytes = self
            .request
            .input
            .len()
            .checked_mul(2)
            .and_then(|n| n.checked_add(8192))
            .ok_or_else(|| self.error(CellDispatchError::runtime(RuntimeError::Overloaded)))?;
        Ok((self.request.id, deadline, bytes))
    }

    pub(crate) fn unresolved_group(&self) -> Option<cellar_logic::cell_group::GroupHistory> {
        self.origin.as_ref().map(|origin| origin.route.history)
    }

    pub(crate) fn unresolved(&self) -> bool {
        self.origin.is_some()
    }

    /// Whether this group's recent settle times predict that a write submitted
    /// now would outlive the command's deadline, including shared I/O.
    fn settle_misses_deadline(
        &self,
        runtime: &CellGroupRuntime,
        group: &cellar_logic::cell_group::GroupHistory,
    ) -> Result<bool, CellDispatchError> {
        let Some(bound) = runtime.settle_bound_ms(group) else {
            return Ok(false);
        };
        let now = self.dispatcher.domain.mono_ms().map_err(|_| closed())?;
        Ok(now.saturating_add(bound) >= self.session.deadline_ms())
    }

    /// When a command waiting before SQL entry rechecks the estimate: the time
    /// at which this group's current bound would reach the deadline.
    fn estimate_wake(
        &self,
        runtime: &CellGroupRuntime,
        group: &cellar_logic::cell_group::GroupHistory,
    ) -> u64 {
        let deadline = self.session.deadline_ms();
        runtime
            .settle_bound_ms(group)
            .map_or(deadline, |bound| deadline.saturating_sub(bound))
    }

    pub(super) fn expired(&self) -> Result<bool, CellDispatchError> {
        Ok(self.dispatcher.domain.mono_ms().map_err(|_| closed())? >= self.session.deadline_ms())
    }

    async fn cancel_unsubmitted(
        &mut self,
        progress: &mut watch::Receiver<()>,
    ) -> Result<bool, CellDispatchError> {
        let prepared = self
            .origin
            .as_ref()
            .and_then(|origin| origin.prepared.as_ref())
            .ok_or(CellDispatchError::Invalid("missing controller preparation"))?;
        let Some(proof) = prepared
            .cancel_before_submission()
            .map_err(CellDispatchError::runtime)?
        else {
            return Ok(false);
        };
        loop {
            match self.reject(proof.clone()).await {
                Ok(_) => return Ok(true),
                Err(CellDispatchError::Failed(DispatchFailure(DispatchFault::Execution(
                    ExecutionError::Busy | ExecutionError::Refused(CommandFailure::Overloaded),
                )))) => {
                    progress.changed().await.map_err(|_| closed())?;
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// The caller must keep this future/owner until resolution or joined node
    /// shutdown. It never resets routing deadlines or re-executes a callback.
    pub(crate) async fn run_owned(
        &mut self,
        runtime: &CellGroupRuntime,
        sql: &CellGroupSqlPool,
        options: CellSqlOptions,
        roster: &crate::raft::cell_groups::controller::GroupRoster,
        progress: &mut watch::Receiver<()>,
        routing: Option<MutationRouting<'_>>,
    ) -> Result<CellCommandResponse, CellCommandError> {
        self.session.track_command(runtime.log().performance());
        if let Some(expected) = &self.remote_route {
            // The sender selected one exact local destination. Replicated
            // seal/activation/recovery state fences it, independently of hint
            // freshness. SQL still requires the actual leader's cell authority.
            let selected = runtime
                .log()
                .cell_group(&expected.group)
                .and_then(|group| group.group_manifest())
                .map_err(|error| self.error(CellDispatchError::runtime(error.into())))?
                .ok_or_else(|| self.error(CellDispatchError::runtime(RuntimeError::NotFound)))?;
            if !selected.is_active() || !expected.matches(selected.route()) {
                return Err(self.error(CellDispatchError::runtime(RuntimeError::NotReady)));
            }
            let attempt = self
                .session
                .begin_destination(selected.route().clone())
                .map_err(|error| self.error(CellDispatchError::routing(error)))?;
            self.attempt = Some(attempt);
            self.dispatched = false;
        } else {
            self.begin().await?;
        }
        // Only an originating invocation may forward. An authenticated incoming
        // command stays local, so stale hints cannot create forwarding cycles.
        if let Some(routing) =
            routing.filter(|_| !self.admission_kind.is_system() && self.remote_route.is_none())
        {
            let transport = routing.transport;
            loop {
                let remote = loop {
                    let selected = Box::pin(super::super::mutation_route::mutation_peer(
                        runtime,
                        transport,
                        &self.session,
                        self.current()?,
                        &self.dispatcher.keys,
                        &self.dispatcher.domain,
                    ))
                    .await;
                    match selected {
                        Ok(member) => break member,
                        Err(MutationSelectionError::Retry(_))
                            if usize::from(self.current()?.ordinal())
                                < self.session.maximum_attempts() =>
                        {
                            routing
                                .backoff(
                                    &self.dispatcher.domain,
                                    self.session.deadline_ms(),
                                    self.session.maximum_attempts()
                                        - usize::from(self.current()?.ordinal()),
                                )
                                .await
                                .map_err(|cause| self.error(cause))?;
                            self.retry().await?;
                        }
                        Err(MutationSelectionError::StalePlacement)
                            if usize::from(self.current()?.ordinal())
                                < self.session.maximum_attempts() =>
                        {
                            // No callback or producer has entered. Only discovery
                            // retries here; a transmitted mutation is never retried.
                            let previous = self.current()?.clone();
                            let refreshed = self
                                .session
                                .refresh(&previous)
                                .await
                                .map_err(CellDispatchError::routing)
                                .map_err(|cause| self.error(cause))?;
                            self.attempt = Some(refreshed);
                        }
                        Err(cause) => return Err(self.error(cause.into_dispatch())),
                    }
                };
                if let Some(member) = remote {
                    match self.execute_remote(transport, member).await {
                        Ok(response) => {
                            return Ok(CellCommandResponse {
                                output: CommandOutput::Remote(Box::new(response)),
                            })
                        }
                        Err(error)
                            if !error.ambiguous
                                && (matches!(
                                    error.cause.refusal(),
                                    Some(
                                        CommandFailure::NotLeader { .. }
                                            | CommandFailure::Overloaded
                                    )
                                ) || matches!(
                                    error.cause.as_ref(),
                                    CellDispatchError::Failed(DispatchFailure(
                                        DispatchFault::Transport(
                                            crate::raft::transport::TransportError::CommandNotSent(
                                                _
                                            )
                                        )
                                    ))
                                ))
                                && usize::from(self.current()?.ordinal())
                                    < self.session.maximum_attempts() =>
                        {
                            // Only authenticated rejection or this sender's exact
                            // non-submission proof permits another destination.
                            // Inputs, ID, deadline and attempt bank stay owned by
                            // this invocation. An earlier unknown result wins.
                            // A leaderless authenticated refusal has no new route.
                            // Space these tickets across the same deadline instead
                            // of exhausting them all in the same election turn.
                            if matches!(
                                error.cause.refusal(),
                                Some(
                                    CommandFailure::Overloaded
                                        | CommandFailure::NotLeader { leader: None }
                                )
                            ) {
                                routing
                                    .backoff(
                                        &self.dispatcher.domain,
                                        self.session.deadline_ms(),
                                        self.session.maximum_attempts()
                                            - usize::from(self.current()?.ordinal()),
                                    )
                                    .await
                                    .map_err(|cause| self.error(cause))?;
                            }
                            self.retry().await?;
                            continue;
                        }
                        Err(error)
                            if matches!(
                                self.admission_kind,
                                CommandAdmission::Public | CommandAdmission::Binding
                            ) && error.ambiguous
                                && super::reconcile::retryable(&error.cause) =>
                        {
                            return self
                                .reconcile_remote(runtime, sql, options, &routing, error)
                                .await;
                        }
                        Err(error) => return Err(error),
                    }
                }
                break;
            }
        }
        let result = runtime
            .log()
            .performance()
            .measure(
                crate::raft::performance::Operation::CellCommandLocal,
                self.run_at(runtime, sql, options, roster, progress),
            )
            .await;
        result.map_err(|error| self.error(error))
    }

    async fn run_at(
        &mut self,
        runtime: &CellGroupRuntime,
        sql: &CellGroupSqlPool,
        options: CellSqlOptions,
        roster: &crate::raft::cell_groups::controller::GroupRoster,
        progress: &mut watch::Receiver<()>,
    ) -> Result<CellCommandResponse, CellDispatchError> {
        let attempt = self
            .attempt
            .as_ref()
            .ok_or(CellDispatchError::Invalid("missing route"))?
            .clone();
        self.session
            .validate_attempt(&attempt)
            .map_err(CellDispatchError::routing)?;
        if !roster
            .contains(&attempt.route().history)
            .map_err(CellDispatchError::runtime)?
        {
            return Err(CellDispatchError::runtime(RuntimeError::NotFound));
        }
        // Refuse before any preparation when this group's recent settle times
        // already predict a missed deadline. Nothing has been prepared, so the
        // refusal is definite and costs no SQL work on a forwarded retry.
        if self.settle_misses_deadline(runtime, &attempt.route().history)? {
            runtime.log().performance().increment(
                crate::raft::performance::Counter::CellCommandDeadlineRefusals,
                1,
            );
            return Err(CellDispatchError::execution(ExecutionError::Refused(
                CommandFailure::Overloaded,
            )));
        }
        self.dispatched = true;
        // Unlike the response-facing phase API, do not drop this SQL waiter at
        // the response deadline. It carries the exact preparation or refusal.
        let performance = runtime.log().performance();
        match performance
            .measure(
                crate::raft::performance::Operation::CellCommandPrepare,
                self.prepare_when_applied(&attempt, runtime, sql, options, roster, progress),
            )
            .await
        {
            Ok(CellCommandPreparation::Committed(response)) => return Ok(response),
            Ok(CellCommandPreparation::Prepared) => (),
            Err(error) if self.output.is_some() && output_retryable(&error) => {
                return self.finish_owned_output(progress).await;
            }
            Err(error) => return Err(error),
        }
        // Once submitted, a write that outlives its deadline has an ambiguous
        // outcome. Refuse while it is still definite when this group's recent
        // settle times predict a miss. Only an exact cancellation proof refuses;
        // an uncancellable preparation continues as before. A drained node
        // always admits and samples again.
        let group = attempt.route().history;
        if self.settle_misses_deadline(runtime, &group)?
            && self.cancel_unsubmitted(progress).await?
        {
            performance.increment(
                crate::raft::performance::Counter::CellCommandDeadlineRefusals,
                1,
            );
            return Err(CellDispatchError::execution(ExecutionError::Refused(
                CommandFailure::Overloaded,
            )));
        }
        let settling = runtime.start_settle(
            group,
            self.dispatcher.domain.mono_ms().map_err(|_| closed())?,
        );
        let accepted = performance
            .measure(
                crate::raft::performance::Operation::CellCommandSubmit,
                self.submit_owned(runtime, progress),
            )
            .await?;
        // Submission may have entered the owner despite a lost/error response.
        // Only an exact receipt or newer applied term can retire this producer.
        self.origin
            .as_mut()
            .ok_or(CellDispatchError::Invalid("missing origin"))?
            .submitted = true;
        let settled = performance
            .measure(
                crate::raft::performance::Operation::CellCommandSettle,
                self.settle_owned(runtime, accepted.as_ref(), progress),
            )
            .await;
        let outcome = match &settled {
            Ok(_) => crate::raft::cell_groups::runtime::Settled::Completed,
            Err(CellDispatchError::Failed(DispatchFailure(DispatchFault::Runtime(
                RuntimeError::DeadlineExceeded,
            )))) => crate::raft::cell_groups::runtime::Settled::DeadlineExceeded,
            Err(_) => crate::raft::cell_groups::runtime::Settled::Other,
        };
        if let Ok(now) = self.dispatcher.domain.mono_ms() {
            settling.finish(outcome, now);
        }
        settled
    }

    async fn submit_owned(
        &mut self,
        runtime: &CellGroupRuntime,
        progress: &mut watch::Receiver<()>,
    ) -> Result<Option<CellGroupProposal>, CellDispatchError> {
        let accepted = loop {
            if self.expired()? {
                if self.cancel_unsubmitted(progress).await? {
                    return Err(CellDispatchError::runtime(RuntimeError::DeadlineExceeded));
                }
                break None;
            }
            let submitted = self.submit_at().await;
            match &submitted {
                Ok(CellCommandSubmission::Accepted(proposal)) => {
                    tracing::trace!(target: "cellar::raft::sql_publish", phase = "accepted",
                        cell = ?self.cell, command = ?self.request.id, ?proposal);
                }
                Ok(CellCommandSubmission::Rejected) => {
                    tracing::trace!(target: "cellar::raft::sql_publish", phase = "sealed",
                        cell = ?self.cell, command = ?self.request.id);
                }
                Err(error) => {
                    tracing::trace!(target: "cellar::raft::sql_publish", phase = "submission-refused",
                        cell = ?self.cell, command = ?self.request.id, ?error);
                }
            }
            match submitted {
                Ok(CellCommandSubmission::Accepted(proposal)) => break Some(proposal),
                Ok(CellCommandSubmission::Rejected) => {
                    runtime.log().performance().increment(
                        crate::raft::performance::Counter::CellCommandSubmissionRejections,
                        1,
                    );
                    return Err(CellDispatchError::execution(ExecutionError::Refused(
                        CommandFailure::Overloaded,
                    )));
                }
                Err(CellDispatchError::Failed(DispatchFailure(DispatchFault::Runtime(
                    RuntimeError::NotReady | RuntimeError::Overloaded,
                ))))
                | Err(CellDispatchError::Failed(DispatchFailure(DispatchFault::Execution(
                    ExecutionError::Busy | ExecutionError::Refused(CommandFailure::Overloaded),
                )))) => {
                    // Retry only the exact prepared submission; no new callback.
                    progress.changed().await.map_err(|_| closed())?;
                }
                Err(CellDispatchError::Failed(DispatchFailure(DispatchFault::Runtime(
                    RuntimeError::NotLeader | RuntimeError::StaleCompletion,
                )))) => break None,
                Err(error) => {
                    // An untouched preparation can be sealed even if the SQL
                    // mark/submission mailbox refused. Other errors stay owned.
                    self.cancel_unsubmitted(progress).await?;
                    return Err(error);
                }
            }
        };
        Ok(accepted)
    }

    async fn settle_owned(
        &mut self,
        runtime: &CellGroupRuntime,
        accepted: Option<&CellGroupProposal>,
        progress: &mut watch::Receiver<()>,
    ) -> Result<CellCommandResponse, CellDispatchError> {
        accepted_apply::wait(runtime, accepted, progress).await?;
        loop {
            match self.settle_at().await {
                Ok(CellCommandSettlement::Committed(response)) => return Ok(response),
                Ok(CellCommandSettlement::NotCommitted) => {
                    return Err(CellDispatchError::execution(ExecutionError::Refused(
                        CommandFailure::Unavailable,
                    )))
                }
                Ok(CellCommandSettlement::Refused(reason)) => {
                    if matches!(reason, CommandFailure::Overloaded) {
                        runtime.log().performance().increment(
                            crate::raft::performance::Counter::CellCommandSettlementOverloads,
                            1,
                        );
                    }
                    return Err(CellDispatchError::execution(ExecutionError::Refused(
                        reason,
                    )));
                }
                Err(
                    error @ CellDispatchError::Failed(DispatchFailure(DispatchFault::Runtime(
                        RuntimeError::NotReady
                        | RuntimeError::NotLeader
                        | RuntimeError::Overloaded
                        | RuntimeError::StaleCompletion,
                    ))),
                )
                | Err(
                    error @ CellDispatchError::Failed(DispatchFailure(DispatchFault::Execution(
                        ExecutionError::Uncertain
                        | ExecutionError::Busy
                        | ExecutionError::Refused(CommandFailure::Overloaded),
                    ))),
                ) => {
                    if self.output.is_some() && output_retryable(&error) {
                        return self.finish_owned_output(progress).await;
                    }
                    // SQL has already resolved before an archive/output error.
                    // Never restart reconciliation after retiring its origin.
                    if self.origin.is_none() {
                        return Err(error);
                    }
                }
                Err(error) => return Err(error),
            }
            progress.changed().await.map_err(|_| closed())?;
        }
    }

    // A sampled ready leader can acquire an uncertified or same-cell pending
    // entry before this command requests private preparation. Wait without
    // minting a producer or spending another routing attempt. Certified other
    // cells can overlap preparation, but acknowledgement still requires exact
    // contiguous durable apply. After SQL entry, exact-producer reconciliation
    // owns the result.
    async fn prepare_when_applied(
        &mut self,
        attempt: &CellRouteAttempt,
        runtime: &CellGroupRuntime,
        sql: &CellGroupSqlPool,
        options: CellSqlOptions,
        roster: &crate::raft::cell_groups::controller::GroupRoster,
        progress: &mut watch::Receiver<()>,
    ) -> Result<CellCommandPreparation, CellDispatchError> {
        let group = attempt.route().history;
        let mut observed_cut = None;
        let mut apply_cutoff = None;
        let mut writers = sql.writer_progress();
        let mut waited = false;
        let mut archive_waited = false;
        let mut credit = None;
        loop {
            if self.expired()? {
                return Err(CellDispatchError::runtime(RuntimeError::DeadlineExceeded));
            }
            // Nothing has entered SQL while this command waited, so a refusal
            // is still definite. Once this group's settle estimate reaches the
            // deadline, a later admission would most likely outlive it: refuse
            // now instead of waiting into the response deadline, whose expiry
            // reports the outcome as ambiguous.
            let spent_apply_budget = match apply_cutoff {
                Some(cutoff) => self.dispatcher.domain.mono_ms().map_err(|_| closed())? >= cutoff,
                None => false,
            };
            if spent_apply_budget || (waited && self.settle_misses_deadline(runtime, &group)?) {
                runtime.log().performance().increment(
                    crate::raft::performance::Counter::CellCommandDeadlineRefusals,
                    1,
                );
                return Err(CellDispatchError::execution(ExecutionError::Refused(
                    CommandFailure::Overloaded,
                )));
            }
            // Subscribe before the authority request. Apply may finish while
            // that request or its subsequent read-only status reply is in flight.
            progress.borrow_and_update();
            writers.borrow_and_update();
            match self
                .prepare_at(attempt, runtime, sql, options.clone(), credit.take())
                .await
            {
                Err(
                    error @ CellDispatchError::Failed(DispatchFailure(DispatchFault::Execution(
                        ExecutionError::Busy | ExecutionError::Refused(CommandFailure::Overloaded),
                    ))),
                ) if (self.writer_wait || self.capacity_wait.is_some())
                    && self.origin.is_none()
                    && self.output.is_none() =>
                {
                    if crate::application::consensus::native_work::is_provider_reconciliation(
                        self.admission_kind,
                        self.dispatcher.class.name(),
                        &self.request.contract.operation,
                        &self.request.input,
                    ) || (self.admission_kind.is_system()
                        && matches!(
                            self.request.contract.operation.as_str(),
                            crate::storage::raft_binding_recovery::CLAIM
                                | crate::storage::raft_binding_recovery::SETTLE
                                | crate::storage::raft_binding_recovery::SETTLE_ABORT
                                | crate::storage::raft_binding_recovery::SETTLE_ARMED
                                | crate::storage::raft_binding_recovery::CONFIRM
                                | crate::raft::execution::binding_seal::OPERATION
                        ))
                    {
                        // The durable maintenance scheduler rereads committed
                        // state on its next turn. Release this command slot
                        // instead of waiting beside the live foreground writer.
                        // No initializer or mutation entered this refusal.
                        return Err(error);
                    }
                    // A received lease/bank refusal proves that no callback or
                    // producer entered. Wait for the holder to park/finish or
                    // budget credits to return. Fresh authority uses the same
                    // request ID, inputs, route ticket and original deadline.
                    // Worker/callback errors never acquire this retry proof.
                    let _writer_wait = sql
                        .note_writer_wait(&attempt.request().cell)
                        .map_err(CellDispatchError::execution)?;
                    let wake = self.estimate_wake(runtime, &group);
                    if let Some(wait) = &self.capacity_wait {
                        credit = runtime
                            .log()
                            .performance()
                            .measure(
                                crate::raft::performance::Operation::SqlCreditWait,
                                self.wait_for_capacity(wait, attempt, roster, progress, wake),
                            )
                            .await?;
                    } else {
                        let timer = self
                            .dispatcher
                            .domain
                            .sleep_until(wake)
                            .map_err(|_| closed())?;
                        let waiting = runtime
                            .log()
                            .performance()
                            .timer(crate::raft::performance::Operation::SqlWriterWait);
                        crate::asyncrt::select! {
                            result = progress.changed() => result.map_err(|_| closed())?,
                            result = writers.changed() => result.map_err(|_| closed())?,
                            _ = timer => (),
                        }
                        waiting.finish(true);
                    }
                    waited = true;
                }
                Err(CellDispatchError::Failed(DispatchFailure(DispatchFault::Runtime(
                    RuntimeError::NotReady,
                )))) if (!self.ambiguous || self.writer_wait || self.capacity_wait.is_some())
                    && self.origin.is_none()
                    && self.output.is_none() =>
                {
                    // A leader without its S3 archive refuses and queues discovery,
                    // which attaches an existing binding within milliseconds. Wait
                    // for that one outcome; a failed discovery still refuses below.
                    if !archive_waited && self.wait_for_archive(runtime, &group, progress).await? {
                        archive_waited = true;
                        waited = true;
                        continue;
                    }
                    let status = runtime
                        .status(attempt.route().history)
                        .await
                        .map_err(CellDispatchError::runtime)?;
                    let cut = (
                        status.term.get(),
                        status.applied.index.get(),
                        status.committed.get(),
                    );
                    if status.applied.index >= status.committed {
                        // The failed request may have raced the final apply.
                        // Retry a newly observed ready cut once; a stable fence,
                        // sealed source or inactive history must still refuse.
                        if status.ready && observed_cut != Some(cut) {
                            observed_cut = Some(cut);
                            continue;
                        }
                        return Err(CellDispatchError::runtime(RuntimeError::NotReady));
                    }
                    observed_cut = Some(cut);
                    tracing::debug!(
                        target: "cellar::raft::execution_readiness",
                        history = ?attempt.route().history,
                        applied = ?status.applied,
                        committed = ?status.committed,
                        "command waits for committed apply before SQL"
                    );
                    // Apply progress is node-wide. Unrelated wakes must not
                    // renew the wait for this cut or consume the entire caller
                    // budget before SQL. Only fresh public Quorum commands
                    // can shed here. Entered work retains its original owner.
                    let mut wake = self.session.deadline_ms();
                    if !self.ambiguous
                        && matches!(self.admission_kind, CommandAdmission::Public)
                        && self.request.durability == Durability::Quorum
                        && !self
                            .dispatcher
                            .class
                            .is_cell_rpc(&self.request.contract.operation)
                    {
                        let now = self.dispatcher.domain.mono_ms().map_err(|_| closed())?;
                        let cutoff = apply_cutoff
                            .get_or_insert_with(|| now + wake.saturating_sub(now).div_ceil(2));
                        wake = (*cutoff).min(self.estimate_wake(runtime, &group));
                    }
                    let timer = self
                        .dispatcher
                        .domain
                        .sleep_until(wake)
                        .map_err(|_| closed())?;
                    crate::asyncrt::select! {
                        result = progress.changed() => result.map_err(|_| closed())?,
                        _ = timer => (),
                    }
                    waited = true;
                }
                result => return result,
            }
        }
    }

    async fn wait_for_capacity(
        &self,
        capacity: &SqlCapacityWait,
        attempt: &CellRouteAttempt,
        roster: &crate::raft::cell_groups::controller::GroupRoster,
        progress: &mut watch::Receiver<()>,
        wake: u64,
    ) -> Result<Option<SqlStageCredit>, CellDispatchError> {
        // RPC and binding paths can wait on dependent work. They must not
        // reserve SQL bytes while refreshing those dependencies.
        let claim = matches!(self.admission_kind, CommandAdmission::Public)
            && !self
                .dispatcher
                .class
                .is_cell_rpc(&self.request.contract.operation);
        let mut released = std::pin::pin!(capacity.retry(claim));
        // The caller rechecks the deadline and the estimate at the wake time.
        let mut timer = std::pin::pin!(self
            .dispatcher
            .domain
            .sleep_until(wake)
            .map_err(|_| closed())?);
        loop {
            if !roster
                .contains(&attempt.route().history)
                .map_err(CellDispatchError::runtime)?
            {
                return Err(CellDispatchError::runtime(RuntimeError::NotFound));
            }
            // Controller retry ticks are lifecycle observations, not returned
            // SQL credit. Keep this registered budget waiter across those wakes
            // rather than repeatedly reserving and refusing the same request.
            crate::asyncrt::select! {
                credit = &mut released => return Ok(credit),
                result = progress.changed() => result.map_err(|_| closed())?,
                _ = &mut timer => return Ok(None),
            }
        }
    }

    /// Waits while this node discovers an S3 command's missing group archive.
    /// False when no discovery is pending, so the caller's refusal stands.
    async fn wait_for_archive(
        &self,
        runtime: &CellGroupRuntime,
        group: &cellar_logic::cell_group::GroupHistory,
        progress: &mut watch::Receiver<()>,
    ) -> Result<bool, CellDispatchError> {
        let Some(archive) = self
            .dispatcher
            .s3
            .as_ref()
            .filter(|_| self.request.durability == Durability::S3)
        else {
            return Ok(false);
        };
        if !archive.discovering(group)? {
            return Ok(false);
        }
        tracing::debug!(
            target: "cellar::raft::execution_readiness",
            history = ?group,
            "S3 command waits for archive discovery before SQL"
        );
        // The caller rechecks the deadline and the estimate at the wake time.
        let mut timer = std::pin::pin!(self
            .dispatcher
            .domain
            .sleep_until(self.estimate_wake(runtime, group))
            .map_err(|_| closed())?);
        // Discovery installs its outcome before leaving the pending set. The
        // controller signals progress after completion and on each retry tick.
        loop {
            crate::asyncrt::select! {
                result = progress.changed() => result.map_err(|_| closed())?,
                _ = &mut timer => return Ok(true),
            }
            if !archive.discovering(group)? {
                return Ok(true);
            }
        }
    }

    async fn finish_owned_output(
        &mut self,
        progress: &mut watch::Receiver<()>,
    ) -> Result<CellCommandResponse, CellDispatchError> {
        let performance = self.output_performance()?;
        performance
            .measure(
                crate::raft::performance::Operation::CellCommandOutputWait,
                self.wait_owned_output(progress),
            )
            .await
    }

    async fn wait_owned_output(
        &mut self,
        progress: &mut watch::Receiver<()>,
    ) -> Result<CellCommandResponse, CellDispatchError> {
        let domain = self.dispatcher.domain.clone();
        let deadline = self.session.deadline_ms();
        loop {
            let timer = domain.sleep_until(deadline).map_err(|_| closed())?;
            let result = crate::asyncrt::select! {
                result = self.finish_output() => result,
                _ = timer => Err(CellDispatchError::runtime(RuntimeError::DeadlineExceeded)),
            };
            match result {
                Ok(response) => return Ok(response),
                Err(error) if output_retryable(&error) => (),
                Err(error) => return Err(error),
            }
            // This is buffered committed output, not an unresolved SQL producer.
            // Progress wakes a fresh fence check without callbacks or proposals.
            let timer = domain.sleep_until(deadline).map_err(|_| closed())?;
            crate::asyncrt::select! {
                result = progress.changed() => result.map_err(|_| closed())?,
                _ = timer => return Err(CellDispatchError::runtime(RuntimeError::DeadlineExceeded)),
            }
        }
    }
}

fn output_retryable(error: &CellDispatchError) -> bool {
    matches!(
        error,
        CellDispatchError::Failed(DispatchFailure(DispatchFault::Runtime(
            RuntimeError::NotReady | RuntimeError::Overloaded | RuntimeError::StaleCompletion
        )))
    )
}
