// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Consumed immutable read tickets own work without cloning the retry bank.
use super::*;

/// The captured request and invocation admission are shared. Each physical SQL
/// or transport capture separately retains its destination's bounded admission.
/// Automatic routing owns at most one of these beside its serial fallback.
pub(in crate::raft::cell_groups) struct CellQueryExecution {
    dispatcher: CellGroupDispatcher,
    request: Arc<CellQueryRequest>,
    admission: QueryAdmission,
    source_proven: bool,
    sample_load: bool,
    local_registration_error: Option<RegistrationError>,
    attempt: CellRouteAttempt,
    leader_hint: Option<cellule_logic::consensus::MemberId>,
    dispatched: bool,
    _admission: Arc<Permit>,
}

impl CellQueryInvocation {
    pub(in crate::raft::cell_groups) fn take_execution(
        &mut self,
    ) -> Result<CellQueryExecution, CellDispatchError> {
        let attempt = self
            .attempt
            .as_ref()
            .ok_or(CellDispatchError::Invalid("missing route"))?;
        self.session
            .validate_attempt(attempt)
            .map_err(CellDispatchError::routing)?;
        if self.dispatched {
            return Err(CellDispatchError::Invalid("consumed route attempt"));
        }
        self.dispatched = true;
        Ok(CellQueryExecution {
            dispatcher: self.dispatcher.clone(),
            request: self.request.clone(),
            admission: self.admission,
            source_proven: self.lane.is_source_read(),
            sample_load: matches!(self.admission, QueryAdmission::Public)
                && matches!(
                    self.routing,
                    CellQueryRouting::LeastLoaded | CellQueryRouting::Adaptive
                ),
            local_registration_error: self.local_registration_error.clone(),
            attempt: attempt.clone(),
            leader_hint: None,
            dispatched: false,
            _admission: self._admission.clone(),
        })
    }

    pub(in crate::raft::cell_groups) fn validate_query_result(
        &self,
        attempt: &CellRouteAttempt,
    ) -> Result<(), CellDispatchError> {
        self.session
            .validate_query_result(attempt)
            .map_err(CellDispatchError::routing)
    }
}

impl CellQueryExecution {
    pub(in crate::raft::cell_groups) fn attempt(&self) -> &CellRouteAttempt {
        &self.attempt
    }

    pub(super) fn leader_hint(&self) -> Option<cellule_logic::consensus::MemberId> {
        self.leader_hint
    }

    pub(in crate::raft::cell_groups) async fn execute_retained(
        &mut self,
        runtime: &CellGroupRuntime,
        sql: &CellGroupSqlPool,
        options: CellSqlOptions,
        retention: Option<crate::raft::host_sql::cell_groups::ReadRetention>,
    ) -> Result<CellQueryResponse, CellDispatchError> {
        self.enter()?;
        let attempt = &self.attempt;
        if let Some(error) = &self.local_registration_error {
            return Err(CellDispatchError::Registration(error.clone()));
        }
        let domain = &self.dispatcher.domain;
        if !runtime.uses_domain(domain) || !sql.uses_domain(domain) {
            return Err(CellDispatchError::Invalid("foreign execution domain"));
        }
        let timer = domain
            .sleep_until(attempt.deadline_ms())
            .map_err(|_| closed())?;
        crate::asyncrt::select! {
            result = self.execute_at(attempt, runtime, sql, options, retention) => {
                let result = result?;
                if domain.mono_ms().map_err(|_| closed())? >= attempt.deadline_ms() {
                    return Err(CellDispatchError::runtime(RuntimeError::DeadlineExceeded));
                }
                Ok(result)
            }
            _ = timer => Err(CellDispatchError::runtime(RuntimeError::DeadlineExceeded)),
        }
    }

    pub(in crate::raft::cell_groups) async fn execute_remote(
        &mut self,
        transport: &crate::raft::transport::RaftTransport,
        member: cellule_logic::consensus::MemberId,
    ) -> Result<crate::raft::transport::CellRemoteQueryResponse, CellDispatchError> {
        self.enter()?;
        let attempt = &self.attempt;
        if !transport.uses_query_domain(&self.dispatcher.domain) {
            return Err(CellDispatchError::Invalid("foreign query domain"));
        }
        let now = self.dispatcher.domain.mono_ms().map_err(|_| closed())?;
        let timeout_ms = attempt
            .deadline_ms()
            .checked_sub(now)
            .filter(|ms| *ms > 0)
            .ok_or(CellDispatchError::runtime(RuntimeError::DeadlineExceeded))?;
        let call = crate::raft::query_wire::cell::CellQueryCall {
            request: (*self.request).clone(),
            admission: self.admission,
            source_proven: self.source_proven,
            sample_load: self.sample_load,
            timeout_ms,
            route_epoch: attempt.route().epoch.get(),
            birth_digest: attempt.route().birth_digest,
        };
        let timer = self
            .dispatcher
            .domain
            .sleep_until(attempt.deadline_ms())
            .map_err(|_| closed())?;
        let response = crate::asyncrt::select! {
            response = transport.query_cell(attempt.route(), &attempt.request().cell, member, call, crate::raft::transport::CellQueryContext { keys: self.dispatcher.keys.clone(), admission: self._admission.clone() }, attempt.deadline_ms()) => response,
            _ = timer => return Err(CellDispatchError::runtime(RuntimeError::DeadlineExceeded)),
        };
        let expired =
            self.dispatcher.domain.mono_ms().map_err(|_| closed())? >= attempt.deadline_ms();
        let response = response.map_err(|error| CellDispatchError::remote_read(error, expired))?;
        self.leader_hint = response.leader_hint;
        let response = response.result.map_err(|failure| {
            CellDispatchError::transport(crate::raft::transport::TransportError::Query(failure))
        })?;
        if self.dispatcher.domain.mono_ms().map_err(|_| closed())? >= attempt.deadline_ms() {
            return Err(CellDispatchError::runtime(RuntimeError::DeadlineExceeded));
        }
        // The transport used this invocation's immutable key configuration,
        // history and schema. Recheck the signed time bounds at the caller and
        // enforce the requested version floor independently of the destination.
        response
            .check_version_time(self.now().await?)
            .map_err(CellDispatchError::Version)?;
        if let CellQueryConsistency::AtLeast(token)
        | CellQueryConsistency::LinearizableAfter(token) = &self.request.consistency
        {
            let minimum = self
                .dispatcher
                .keys
                .verify_cell(
                    token,
                    &attempt.request().cell,
                    attempt.route().schema_digest,
                    self.now().await?,
                )
                .map_err(CellDispatchError::Version)?;
            let observed = &response.observation().version;
            if !observed
                .covers(&minimum.version)
                .map_err(|_| CellDispatchError::Version(VersionError::WrongHistory))?
                || matches!(
                    self.request.consistency,
                    CellQueryConsistency::LinearizableAfter(_)
                ) && observed.sequence <= minimum.version.sequence
            {
                return Err(CellDispatchError::runtime(RuntimeError::NotReady));
            }
        }
        Ok(response)
    }

    fn enter(&mut self) -> Result<(), CellDispatchError> {
        if self.dispatched {
            return Err(CellDispatchError::Invalid("consumed route attempt"));
        }
        self.dispatched = true;
        Ok(())
    }

    async fn execute_at(
        &self,
        attempt: &CellRouteAttempt,
        runtime: &CellGroupRuntime,
        sql: &CellGroupSqlPool,
        options: CellSqlOptions,
        retention: Option<crate::raft::host_sql::cell_groups::ReadRetention>,
    ) -> Result<CellQueryResponse, CellDispatchError> {
        let cell = &attempt.request().cell;
        let schema = self.dispatcher.class.schema_digest();
        let kv_inline_read = self
            .dispatcher
            .class
            .is_kv_inline_read_contract(&self.request.contract);
        let trace_kv_stage = |phase| {
            if kv_inline_read {
                tracing::debug!(
                    target: "cellule::raft::resource_read",
                    phase,
                    invocation = ?self.request.invocation,
                    group = ?attempt.route().history,
                    ordinal = attempt.ordinal(),
                    deadline_ms = attempt.deadline_ms(),
                    "executing KV read"
                );
            }
        };
        let consistency = match &self.request.consistency {
            CellQueryConsistency::Stale => CellReadConsistency::Stale,
            CellQueryConsistency::RecentSource { max_age_ms } => {
                CellReadConsistency::RecentSource {
                    max_age_ms: *max_age_ms,
                }
            }
            CellQueryConsistency::Linearizable => CellReadConsistency::Linearizable,
            CellQueryConsistency::AtLeast(token) => {
                let observation = self
                    .dispatcher
                    .keys
                    .verify_cell(token, cell, schema, self.now().await?)
                    .map_err(CellDispatchError::Version)?;
                CellReadConsistency::AtLeast(observation.version)
            }
            CellQueryConsistency::LinearizableAfter(token) => {
                let observation = self
                    .dispatcher
                    .keys
                    .verify_cell(token, cell, schema, self.now().await?)
                    .map_err(CellDispatchError::Version)?;
                CellReadConsistency::LinearizableAfter(observation.version)
            }
        };
        if consistency.is_linearizable() {
            // A parked local read must finish the same fresh-quorum wake as a
            // command before selecting a SQL image. Explicit historical modes
            // retain their separate consistency and admission contracts.
            trace_kv_stage("routing-read");
            runtime
                .routing_status(attempt.route().history, attempt.deadline_ms())
                .await
                .map_err(CellDispatchError::runtime)?;
        }
        // Queue metadata and KV lists use the leader's local policy, as
        // their commands do. A list also samples expiry on that leader.
        // Fresh quorum authority is still required below.
        let requires_leader_policy = matches!(
            self.admission,
            QueryAdmission::QueueOperator(_) | QueryAdmission::QueueMetrics(_)
        ) || (kv_inline_read
            && self.request.contract.operation == crate::application::kv::read::LIST_OPERATION);
        let policy_term = if requires_leader_policy {
            let observation = runtime
                .observe(attempt.route().history)
                .await
                .map_err(CellDispatchError::runtime)?;
            if observation.role != crate::raft::hosting::RaftReplicaRole::Leader {
                return Err(CellDispatchError::runtime(RuntimeError::NotReady));
            }
            Some(observation.status.term)
        } else {
            None
        };
        let may_wait =
            matches!(self.admission, QueryAdmission::Event(_)) && consistency.is_linearizable();
        let retention = Arc::new((retention, self._admission.clone()));
        let read_selected = |authority| {
            sql.query_registered_retained(
                options.clone(),
                authority,
                crate::raft::host_sql::cell_groups::RegisteredQuery {
                    class: self.dispatcher.class.clone(),
                    contract: self.request.contract.clone(),
                    input: self.request.input.clone(),
                    admission: self.admission,
                },
                Some(crate::raft::host_sql::cell_groups::ReadRetention::new(
                    retention.clone(),
                )),
            )
        };
        let mut consistency = consistency;
        let mut selected = loop {
            trace_kv_stage("waiting-for-read-index");
            let authority = runtime
                .read_authority(
                    attempt.route().history,
                    cell.clone(),
                    consistency,
                    attempt.deadline_ms(),
                )
                .await
                .map_err(CellDispatchError::runtime)?;
            if authority.route() != attempt.route() || authority.cell().version.history != *cell {
                return Err(CellDispatchError::Invalid("destination route binding"));
            }
            let observed = authority.cell().version.clone();
            trace_kv_stage("reading-sql");
            match read_selected(authority).await {
                Err(error) => match classify_query_error(error, may_wait) {
                    QueryError::WaitForChange => {
                        // Only the private event reader can defer its selected
                        // output. SQL has joined without a result or archive hold.
                        // Park this same invocation until this exact cell advances,
                        // then obtain fresh quorum authority before inspecting it.
                        // Neither unrelated group progress nor an old token wakes
                        // it; the attempt, fence and absolute deadline are retained.
                        consistency = CellReadConsistency::LinearizableAfter(observed);
                    }
                    QueryError::Return(error) => {
                        if matches!(
                            error,
                            CellDispatchError::Failed(DispatchFailure(DispatchFault::Execution(
                                ExecutionError::Refused(
                                    cellule_logic::consensus::CommandFailure::Overloaded
                                )
                            )))
                        ) {
                            runtime.log().performance().increment(
                                crate::raft::performance::Counter::CellReadExecutionRefusals,
                                1,
                            );
                            tracing::debug!(
                                target: "cellule::raft::read_refusal",
                                site = "sql",
                                ?cell,
                                group = ?attempt.route().history,
                                "local read refused by SQL execution"
                            );
                        }
                        return Err(error);
                    }
                },
                Ok(selected) => break selected,
            }
        };
        if let Some(term) = policy_term {
            let observation = runtime
                .observe(attempt.route().history)
                .await
                .map_err(CellDispatchError::runtime)?;
            if observation.role != crate::raft::hosting::RaftReplicaRole::Leader
                || observation.status.term != term
            {
                return Err(CellDispatchError::runtime(RuntimeError::NotReady));
            }
        }
        let archived_observation = (self
            .dispatcher
            .class
            .queue_operator_read_contract()
            .as_ref()
            == Some(&self.request.contract)
            || kv_inline_read)
            && self.dispatcher.host_binding()?.0.minimum_durability
                == cellule_logic::consensus::Durability::S3;
        let binding_prepare = matches!(self.admission, QueryAdmission::BindingPrepare(_));
        // A negative source decision confers no admission authority.
        let needs_archive = self.admission.minimum()
            == Some(cellule_logic::consensus::Durability::S3)
            && (!binding_prepare || selected.result() == [1]);
        if needs_archive || archived_observation {
            let client = self
                .dispatcher
                .s3
                .as_ref()
                .ok_or(CellDispatchError::runtime(RuntimeError::NotReady))?;
            trace_kv_stage("waiting-for-archive");
            let settled = client
                .query(
                    runtime,
                    attempt.route().clone(),
                    Box::new(selected),
                    attempt.deadline_ms(),
                )
                .await?;
            trace_kv_stage("checking-archive-authority");
            settled
                .proof
                .require_current(&self.dispatcher.domain, attempt.deadline_ms())
                .await?;
            if binding_prepare {
                let current_authority = runtime
                    .read_authority(
                        attempt.route().history,
                        cell.clone(),
                        CellReadConsistency::Linearizable,
                        attempt.deadline_ms(),
                    )
                    .await
                    .map_err(CellDispatchError::runtime)?;
                let archived = settled.selected.observation();
                let current = current_authority.cell();
                let covers = current
                    .version
                    .covers(&archived.version)
                    .map_err(|_| CellDispatchError::Invalid("archived binding prepare lineage"))?;
                if current_authority.route() != attempt.route()
                    || !covers
                    || (current.version.sequence == archived.version.sequence
                        && current.witness != archived.witness)
                {
                    return Err(CellDispatchError::runtime(RuntimeError::NotReady));
                }
                let fresh = read_selected(current_authority)
                    .await
                    .map_err(CellDispatchError::execution)?;
                if fresh.result() != [1] {
                    return Err(CellDispatchError::runtime(RuntimeError::NotReady));
                }
            }
            selected = *settled.selected;
            selected.retain_archive(settled.proof);
        }
        trace_kv_stage("issuing-version");
        let token = self
            .dispatcher
            .keys
            .issue_cell(selected.observation(), schema, self.now().await?)
            .map_err(CellDispatchError::Version)?;
        Ok(CellQueryResponse {
            selected: QuerySelection::Local(selected),
            token,
        })
    }

    async fn now(&self) -> Result<u64, CellDispatchError> {
        self.dispatcher
            .domain
            .run(async { crate::asyncrt::wall_ms().max(0) as u64 })
            .await
            .map_err(|_| closed())
    }
}

enum QueryError {
    WaitForChange,
    Return(CellDispatchError),
}

fn classify_query_error(error: ExecutionError, may_wait: bool) -> QueryError {
    if let ExecutionError::Storage(cause) = &error {
        if may_wait
            && cause.is::<crate::application::consensus::native_event_query::ActivationPending>()
        {
            return QueryError::WaitForChange;
        }
        match cause.downcast_ref::<RuntimeError>() {
            Some(RuntimeError::NotReady) => {
                // A term/source epoch can change without a cell mutation.
                // Return to the existing immutable-reader retry/routing path;
                // a new read still needs fresh quorum authority and the same
                // original deadline. Fenced and storage failures remain fatal.
                return QueryError::Return(CellDispatchError::runtime(RuntimeError::NotReady));
            }
            Some(RuntimeError::DeadlineExceeded) => {
                return QueryError::Return(CellDispatchError::runtime(
                    RuntimeError::DeadlineExceeded,
                ));
            }
            _ => (),
        }
    }
    QueryError::Return(CellDispatchError::execution(error))
}

#[cfg(test)]
#[path = "query_execution_tests.rs"]
mod tests;
