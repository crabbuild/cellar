// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Catalog-bound invocations over the existing consensus and SQL owners.
//! Routing observations never replace destination authority or ingress grants.

mod accepted_apply;
mod binding_recovery;
pub(crate) use binding_recovery::BindingTargetProof;
pub(in crate::raft::cell_groups) mod mutation_route;
pub(crate) use mutation_route::MutationRouting;
pub(super) use mutation_route::MutationSelectionError;
mod query_admission;
pub(super) use query_admission::QueryLane;
use query_admission::{BindingDispatchBudgets, PROOF_METADATA_BYTES, QUERY_BASE_BYTES};
mod query_execution;
mod query_routing;
pub(in crate::raft::cell_groups) use query_execution::CellQueryExecution;
mod receipt;
pub use query_routing::CellQueryRouting;
pub use receipt::{
    CellReceiptInvocation, CellReceiptRequest, CellReceiptResponse, CellReceiptSelection,
};

mod enrollment;
pub use enrollment::{
    CellEnrollmentError, CellEnrollmentInvocation, CellEnrollmentRequest, CellEnrollmentResponse,
};

mod command;
pub(crate) use command::PendingCellCommand;
pub use command::{
    CellCommandError, CellCommandInvocation, CellCommandPreparation, CellCommandRequest,
    CellCommandResponse, CellCommandSettlement, CellCommandSubmission,
};

use super::*;
use crate::application::consensus::{
    OperationContract, OperationKind, QueryAdmission, RaftClass, RegistrationError,
};
use crate::asyncrt::{DomainToken, ExecutionDomain};
use crate::raft::budget::{Budget, Permit};
use crate::raft::completion::RuntimeError;
use crate::raft::execution::ExecutionError;
use crate::raft::version::{CellVersionObservation, CellVersionToken, VersionError, VersionKeys};
use cellar_logic::cell_group::{CellHistory, GroupRoute};
use cellar_logic::consensus::ProposalId;
use sha2::{Digest, Sha256};
use std::{fmt, sync::Arc};

#[derive(Clone, Copy)]
pub struct CellDispatchLimits {
    /// Maximum retained group-range hints shared by this registration's clones.
    pub max_cached_routes: usize,
    /// Conservative reserved hint capacity; at least 8 KiB, at most 64 MiB.
    pub route_cache_bytes: usize,
    /// Maximum ordinary invocations. Each private binding budget is
    /// independently bounded by this count.
    pub max_invocations: usize,
    /// Ordinary retained bytes. Namespaces supporting private binding reads
    /// also reserve bytes for locally initiated proofs, forwarded proofs and
    /// target routing.
    pub retained_bytes: usize,
    pub max_input_bytes: usize,
}

#[derive(Clone, Debug)]
pub enum CellQueryConsistency {
    Stale,
    RecentSource {
        max_age_ms: u64,
    },
    AtLeast(CellVersionToken),
    Linearizable,
    /// A fresh quorum read strictly after an authenticated observed cell version.
    LinearizableAfter(CellVersionToken),
}

impl CellQueryConsistency {
    pub(crate) fn is_linearizable(&self) -> bool {
        matches!(self, Self::Linearizable | Self::LinearizableAfter(_))
    }
}

#[derive(Clone)]
pub struct CellQueryRequest {
    pub invocation: ProposalId,
    pub contract: OperationContract,
    pub input: Vec<u8>,
    pub consistency: CellQueryConsistency,
}

enum QueryOrigin {
    Initiated(CellQueryRouting),
    Forwarded {
        route: RemoteMutationRoute,
        deadline: u64,
    },
}

#[derive(Debug)]
pub enum CellDispatchError {
    Invalid(&'static str),
    Routing(CellRoutingError),
    Registration(RegistrationError),
    Runtime(RuntimeError),
    Execution(ExecutionError),
    Version(VersionError),
    Transport(crate::raft::transport::TransportError),
    Archive(Arc<CellGroupArchiveControlError>),
}

impl CellDispatchError {
    /// A typed application or readiness refusal from local execution or an
    /// authenticated remote reply, including local non-submission. This does
    /// not resolve a command error's ambiguity: callers
    /// must inspect `CellCommandError::ambiguous` and preserve its command ID.
    pub fn refusal(&self) -> Option<&cellar_logic::consensus::CommandFailure> {
        match self {
            Self::Runtime(RuntimeError::NotReady)
            | Self::Transport(crate::raft::transport::TransportError::CommandOriginRefused) => {
                Some(&cellar_logic::consensus::CommandFailure::Unavailable)
            }
            Self::Execution(ExecutionError::Refused(failure))
            | Self::Transport(
                crate::raft::transport::TransportError::Query(failure)
                | crate::raft::transport::TransportError::Command(failure)
                | crate::raft::transport::TransportError::CommandRejected(failure)
                | crate::raft::transport::TransportError::CommandNotSent(failure),
            ) => Some(failure),
            _ => None,
        }
    }
}

impl fmt::Display for CellDispatchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "cell dispatch: {self:?}")
    }
}

impl std::error::Error for CellDispatchError {}

/// One authorized namespace/class registration. Clones share invocation admission;
/// no cell owns a worker, timer loop or independent admission bank.
#[derive(Clone)]
pub struct CellGroupDispatcher {
    directory: RangeDirectory,
    class: Arc<RaftClass>,
    keys: VersionKeys,
    domain: DomainToken,
    limits: CellDispatchLimits,
    max_unfinished_invocations: usize,
    budget: Arc<Budget>,
    binding_budgets: BindingDispatchBudgets,
    routes: Arc<crate::raft::catalog::RouteCache>,
    s3: Option<super::controller::S3Client>,
    pub(crate) bindings: Arc<std::sync::OnceLock<Arc<dyn crate::application::cell_bindings::Host>>>,
}

impl CellGroupDispatcher {
    pub(crate) fn input_limit(&self) -> usize {
        self.limits.max_input_bytes
    }

    pub(in crate::raft::cell_groups) fn directory(&self) -> RangeDirectory {
        self.directory.clone()
    }

    pub(crate) fn host_binding(
        &self,
    ) -> Result<
        (
            crate::application::consensus::NamespaceConfig,
            Arc<RaftClass>,
            usize,
        ),
        CellDispatchError,
    > {
        // Reserve the configured invocation/cache envelopes, rather than only
        // their current usage, when admitting a node namespace registration.
        let bytes = self
            .binding_budgets
            .add_capacity(self.limits.retained_bytes)
            .and_then(|n| n.checked_add(self.limits.route_cache_bytes))
            .and_then(|n| n.checked_add(self.directory.cache_capacity_bytes()))
            .and_then(|n| n.checked_add(self.class.event_enrollment_bytes()))
            .and_then(|n| n.checked_add(8192))
            .ok_or(CellDispatchError::Runtime(RuntimeError::Overloaded))?;
        Ok((
            self.directory.namespace_config().clone(),
            self.class.clone(),
            bytes,
        ))
    }

    pub(crate) fn uses_domain(&self, domain: &DomainToken) -> bool {
        self.domain.same_owner(domain)
    }

    pub(crate) fn namespace(
        &self,
    ) -> (
        cellar_logic::consensus::ClusterId,
        cellar_logic::consensus::NamespaceId,
    ) {
        let config = self.directory.namespace_config();
        (config.cluster, config.namespace)
    }

    pub fn new(
        domain: &ExecutionDomain,
        directory: RangeDirectory,
        class: Arc<RaftClass>,
        keys: VersionKeys,
        limits: CellDispatchLimits,
    ) -> Result<Self, CellDispatchError> {
        let domain = domain.services().domain_token().ok_or_else(closed)?;
        Self::from_domain(domain, directory, class, keys, limits)
    }

    pub(crate) fn from_domain(
        domain: DomainToken,
        directory: RangeDirectory,
        class: Arc<RaftClass>,
        keys: VersionKeys,
        limits: CellDispatchLimits,
    ) -> Result<Self, CellDispatchError> {
        if class.schema_digest() != directory.namespace_config().schema_digest {
            return Err(CellDispatchError::Registration(
                RegistrationError::ContractMismatch,
            ));
        }
        if !(1..=65_536).contains(&limits.max_invocations)
            || limits.max_input_bytes == 0
            || limits
                .max_input_bytes
                .checked_mul(2)
                .and_then(|n| n.checked_add(8192))
                .is_none_or(|n| n > limits.retained_bytes)
        {
            return Err(CellDispatchError::Invalid("invocation limits"));
        }
        let budget = Budget::new(limits.retained_bytes, limits.max_invocations);
        let binding_budgets = BindingDispatchBudgets::new(
            limits.retained_bytes,
            limits.max_invocations,
            class.has_binding_maintenance(),
        );
        let routes = Arc::new(
            crate::raft::catalog::RouteCache::new(
                directory.clone(),
                limits.max_cached_routes,
                limits.route_cache_bytes,
                budget.clone(),
                limits.max_input_bytes * 2 + 8192,
            )
            .map_err(|_| CellDispatchError::Invalid("route cache limits"))?,
        );
        Ok(Self {
            routes,
            directory,
            class,
            keys,
            domain,
            limits,
            max_unfinished_invocations: 1_000_000,
            budget,
            binding_budgets,
            s3: None,
            bindings: Arc::default(),
        })
    }

    /// Bind local command, enrollment and receipt S3 settlement to the node archive owner.
    /// The destination group must already have an archive registration. Remote
    /// response settlement has a separate gate.
    pub fn with_s3(mut self, controller: &CellGroupController) -> Result<Self, CellDispatchError> {
        self.s3 = Some(
            controller
                .s3_client(&self.domain)
                .map_err(CellDispatchError::Runtime)?,
        );
        Ok(self)
    }

    pub(in crate::raft) fn with_effect_row_limit(mut self, max: u32) -> Self {
        self.max_unfinished_invocations = max as usize;
        self
    }

    pub(crate) fn effect_binding(
        &self,
        domain: &DomainToken,
    ) -> Result<
        (
            crate::application::consensus::NamespaceConfig,
            Arc<RaftClass>,
        ),
        CellDispatchError,
    > {
        let required_input = if self.class.outbox_definition().is_some() {
            32 * 1024
        } else {
            1024
        };
        if !self.domain.same_owner(domain)
            || !self.class.has_system_commands()
            || self.limits.max_input_bytes < required_input
        {
            return Err(CellDispatchError::Invalid(
                "effect dispatcher domain/class/input capacity",
            ));
        }
        Ok((
            self.directory.namespace_config().clone(),
            self.class.clone(),
        ))
    }

    /// Retained namespace range hints, never per-cell execution or authority.
    pub fn route_cache_usage(&self) -> Result<CellRouteCacheUsage, CellDispatchError> {
        self.routes.usage().map_err(catalog_failure)
    }

    /// Reuse existing bounded route metadata and a local applied manifest.
    /// Cold, remote-only or changed routes fall back to ordinary discovery.
    pub(in crate::raft::cell_groups) fn applied_history_hint(
        &self,
        log: &crate::raft::storage::ReplicaLog,
        cell: &cellar_logic::cell_group::CellId,
    ) -> Result<Option<CellHistory>, CellDispatchError> {
        if !self.uses_domain(&log.domain()) {
            return Err(CellDispatchError::Invalid("binding hint engine domain"));
        }
        let config = self.directory.namespace_config();
        let candidate = CellHistory {
            cluster: config.cluster,
            namespace: config.namespace,
            cell: cell.clone(),
            // Only a range-cache key; never used for enrollment or dispatch.
            incarnation: cellar_logic::consensus::IncarnationId::new([1; 16])
                .map_err(|_| CellDispatchError::Invalid("binding hint identity"))?,
        };
        let Some((route, _, _)) = self.routes.get(&candidate, 0).map_err(catalog_failure)? else {
            return Ok(None);
        };
        let group = match log.cell_group(&route.history) {
            Ok(group) => group,
            Err(crate::raft::storage::LogError::NotFound) => return Ok(None),
            Err(error) => return Err(CellDispatchError::Runtime(error.into())),
        };
        group
            .applied_history_hint(&route, cell, self.class.schema_digest())
            .map_err(|error| CellDispatchError::Runtime(error.into()))
    }

    /// Observe the current directory and invalidate verified changed intervals.
    /// Missing or over-budget proofs select full invalidation. Retained entries
    /// keep their original verified revisions rather than inheriting this head.
    /// This is host-driven metadata refresh, not a serving lease or a timer task.
    pub async fn refresh_routes(&self) -> Result<u64, CellDispatchError> {
        self.domain
            .run(self.routes.refresh())
            .await
            .map_err(|_| closed())?
            .map_err(catalog_failure)
    }

    /// Retained bytes and items across the namespace invocation budgets.
    pub fn usage(&self) -> (usize, usize) {
        self.binding_budgets.add_usage(self.budget.usage())
    }

    /// Freeze the complete request before discovery. Input copies for a physical
    /// attempt are included in this reservation; SQL additionally retains its
    /// own admission if the invocation waiter or router is dropped.
    pub fn query(
        &self,
        cell: CellHistory,
        request: CellQueryRequest,
        limits: CellRoutingLimits,
        cached: Option<ResolvedCellRoute>,
    ) -> Result<CellQueryInvocation, CellDispatchError> {
        self.query_routed(cell, request, limits, cached, CellQueryRouting::Local)
    }

    pub fn query_routed(
        &self,
        cell: CellHistory,
        request: CellQueryRequest,
        limits: CellRoutingLimits,
        cached: Option<ResolvedCellRoute>,
        routing: CellQueryRouting,
    ) -> Result<CellQueryInvocation, CellDispatchError> {
        self.query_routed_admitted(
            cell,
            request,
            limits,
            cached,
            routing,
            QueryAdmission::Public,
            false,
        )
    }

    /// `source_proven` marks a leaf read issued by an admitted command for
    /// its proven source; the controller admits it outside the ordinary lane.
    #[expect(
        clippy::too_many_arguments,
        reason = "the invocation captures its route, retry limits, admission and source lane"
    )]
    pub(crate) fn query_routed_admitted(
        &self,
        cell: CellHistory,
        request: CellQueryRequest,
        limits: CellRoutingLimits,
        cached: Option<ResolvedCellRoute>,
        routing: CellQueryRouting,
        admission: QueryAdmission,
        source_proven: bool,
    ) -> Result<CellQueryInvocation, CellDispatchError> {
        self.query_with_origin(
            cell,
            request,
            limits,
            cached,
            QueryOrigin::Initiated(routing),
            (admission, source_proven),
        )
    }

    pub(crate) fn forwarded_query(
        &self,
        cell: CellHistory,
        request: CellQueryRequest,
        limits: CellRoutingLimits,
        (admission, source_proven): (QueryAdmission, bool),
        route: RemoteMutationRoute,
        deadline: u64,
    ) -> Result<CellQueryInvocation, CellDispatchError> {
        self.query_with_origin(
            cell,
            request,
            limits,
            None,
            QueryOrigin::Forwarded { route, deadline },
            (admission, source_proven),
        )
    }

    fn query_with_origin(
        &self,
        cell: CellHistory,
        mut request: CellQueryRequest,
        limits: CellRoutingLimits,
        cached: Option<ResolvedCellRoute>,
        origin: QueryOrigin,
        (admission, source_proven): (QueryAdmission, bool),
    ) -> Result<CellQueryInvocation, CellDispatchError> {
        let started_at = self.domain.mono_ms().map_err(|_| closed())?;
        let (mut routing, remote) = match origin {
            QueryOrigin::Initiated(routing) => (routing, None),
            QueryOrigin::Forwarded { route, deadline } => {
                (CellQueryRouting::Local, Some((route, deadline)))
            }
        };
        routing.validate(limits)?;
        let binding_prepare = matches!(admission, QueryAdmission::BindingPrepare(_));
        let input_limit = if binding_prepare {
            crate::raft::execution::binding_seal::MAX_PREPARE_READ
        } else {
            self.limits.max_input_bytes
        };
        if request.contract.operation.len() > 128 || request.input.len() > input_limit {
            return Err(CellDispatchError::Runtime(RuntimeError::Overloaded));
        }
        if matches!(&request.consistency, CellQueryConsistency::RecentSource { max_age_ms }
            if !(1..=3_600_000).contains(max_age_ms))
        {
            return Err(CellDispatchError::Invalid("stale source age"));
        }
        if request.contract.kind != OperationKind::Query {
            return Err(CellDispatchError::Registration(
                RegistrationError::KindMismatch,
            ));
        }
        if self.class.queue_operator_read_contract().as_ref() == Some(&request.contract)
            && !matches!(request.consistency, CellQueryConsistency::Linearizable)
        {
            return Err(CellDispatchError::Invalid(
                "Queue operator read consistency",
            ));
        }
        if self.class.is_kv_inline_read_contract(&request.contract)
            && !matches!(request.consistency, CellQueryConsistency::Linearizable)
        {
            return Err(CellDispatchError::Invalid("KV inline read consistency"));
        }
        if let Some(minimum) = admission.minimum() {
            if !request.consistency.is_linearizable()
                || minimum < self.host_binding()?.0.minimum_durability
            {
                return Err(CellDispatchError::Invalid(
                    "resource metadata consistency/durability",
                ));
            }
        }
        let local_registration_error = match self
            .class
            .validate_query_admission(&request.contract, admission)
        {
            Ok(()) => None,
            Err(error @ RegistrationError::UnknownOperation(_))
                if !matches!(routing, CellQueryRouting::Local) =>
            {
                // An authenticated remote replica checks its own registration
                // before admitting this exact query contract.
                Some(error)
            }
            Err(error) => return Err(CellDispatchError::Registration(error)),
        };
        let metadata_bytes = if binding_prepare {
            if !matches!(request.consistency, CellQueryConsistency::Linearizable)
                || limits.timeout
                    > std::time::Duration::from_millis(
                        crate::raft::execution::binding_seal::MAX_PREPARE_WAIT_MS,
                    )
            {
                return Err(CellDispatchError::Invalid("binding prepare read limits"));
            }
            // Retain the encoded row and its decoded metadata while the
            // physical reader owns the invocation. This uses dispatcher bytes.
            PROOF_METADATA_BYTES
        } else {
            0
        };
        let bytes = request
            .input
            .len()
            .checked_mul(2)
            .and_then(|n| n.checked_add(QUERY_BASE_BYTES + metadata_bytes))
            .ok_or(CellDispatchError::Runtime(RuntimeError::Overloaded))?;
        let lane = QueryLane::for_request(admission, remote.is_some(), source_proven);
        let budget = self.binding_budgets.select(lane, &self.budget);
        let permit = budget.acquire(bytes).ok_or_else(|| {
            tracing::debug!(
                target: "cellar::raft::dispatch_admission",
                operation = %request.contract.operation,
                lane = lane.label(),
                bytes,
                usage = ?budget.usage(),
                limits = ?budget.capacity(),
                "query invocation refused by the dispatcher budget"
            );
            CellDispatchError::Runtime(RuntimeError::Overloaded)
        })?;
        request.input = request.input.into_boxed_slice().into_vec();
        request.contract.operation = request.contract.operation.into_boxed_str().into_string();
        let mut session = self
            .directory
            .routing_session_in(
                self.domain.clone(),
                CellRouteRequest {
                    cell: cell.clone(),
                    operation: CellRouteOperation::Query(request.invocation),
                    fingerprint: fingerprint(&cell, &request, limits, &routing, admission),
                },
                limits,
                cached,
                started_at,
            )
            .map_err(CellDispatchError::Routing)?
            .using_cache(self.routes.clone());
        let remote_route = if let Some((route, deadline)) = remote {
            session
                .constrain_deadline(deadline)
                .map_err(CellDispatchError::Routing)?;
            Some(route)
        } else {
            None
        };
        Ok(CellQueryInvocation {
            dispatcher: self.clone(),
            request: Arc::new(request),
            admission,
            routing,
            local_registration_error,
            leader_hint: None,
            session,
            attempt: None,
            remote_route,
            lane,
            dispatched: false,
            _admission: Arc::new(permit),
        })
    }
}

/// A non-cloneable invocation. Each ticket is consumed before entering async
/// destination work; retries and redirects share one original deadline/budget.
pub struct CellQueryInvocation {
    dispatcher: CellGroupDispatcher,
    request: Arc<CellQueryRequest>,
    admission: QueryAdmission,
    routing: CellQueryRouting,
    local_registration_error: Option<RegistrationError>,
    leader_hint: Option<cellar_logic::consensus::MemberId>,
    session: CellRoutingSession,
    attempt: Option<CellRouteAttempt>,
    remote_route: Option<RemoteMutationRoute>,
    lane: QueryLane,
    dispatched: bool,
    _admission: Arc<Permit>,
}

impl CellQueryInvocation {
    pub(super) fn lane(&self) -> QueryLane {
        self.lane
    }

    pub(crate) fn controller_admission(
        &self,
        domain: &DomainToken,
    ) -> Result<(ProposalId, u64, usize), CellDispatchError> {
        if !self.dispatcher.uses_domain(domain) || self.attempt.is_some() || self.dispatched {
            return Err(CellDispatchError::Invalid(
                "controller requires a fresh local query",
            ));
        }
        let deadline = self.session.deadline_ms();
        if domain.mono_ms().map_err(|_| closed())? >= deadline {
            return Err(CellDispatchError::Runtime(RuntimeError::DeadlineExceeded));
        }
        let bytes = self
            .request
            .input
            .len()
            .checked_mul(2)
            .and_then(|n| n.checked_add(QUERY_BASE_BYTES))
            .ok_or(CellDispatchError::Runtime(RuntimeError::Overloaded))?;
        Ok((self.request.invocation, deadline, bytes))
    }

    pub fn attempt(&self) -> Option<&CellRouteAttempt> {
        self.attempt.as_ref()
    }

    pub async fn begin(&mut self) -> Result<(), CellDispatchError> {
        self.dispatched = true;
        let attempt = if self.remote_route.is_some() {
            self.session.begin_current().await
        } else {
            self.session.begin().await
        }
        .map_err(CellDispatchError::Routing)?;
        if self
            .remote_route
            .as_ref()
            .is_some_and(|route| !route.matches(attempt.route()))
        {
            return Err(CellDispatchError::Invalid("remote query destination route"));
        }
        self.attempt = Some(attempt);
        self.dispatched = false;
        Ok(())
    }

    pub async fn retry(&mut self) -> Result<(), CellDispatchError> {
        let previous = self
            .attempt
            .as_ref()
            .ok_or(CellDispatchError::Invalid("missing route"))?;
        self.dispatched = true;
        let attempt = self
            .session
            .retry(previous)
            .await
            .map_err(CellDispatchError::Routing)?;
        self.attempt = Some(attempt);
        self.dispatched = false;
        Ok(())
    }

    pub(crate) async fn refresh(&mut self) -> Result<(), CellDispatchError> {
        let previous = self
            .attempt
            .as_ref()
            .ok_or(CellDispatchError::Invalid("missing route"))?;
        self.dispatched = true;
        let attempt = self
            .session
            .refresh(previous)
            .await
            .map_err(CellDispatchError::Routing)?;
        self.attempt = Some(attempt);
        self.dispatched = false;
        Ok(())
    }

    pub async fn redirect(&mut self, hint: &GroupRoute) -> Result<(), CellDispatchError> {
        let previous = self
            .attempt
            .as_ref()
            .ok_or(CellDispatchError::Invalid("missing route"))?;
        self.dispatched = true;
        let attempt = self
            .session
            .redirect(previous, hint)
            .await
            .map_err(CellDispatchError::Routing)?;
        self.attempt = Some(attempt);
        self.dispatched = false;
        Ok(())
    }

    /// Execute on a local destination with the same captured clock owner. Remote
    /// transports must preserve the remaining deadline through their own protocol;
    /// monotonic timestamps from unrelated hosts are never interchangeable.
    pub async fn execute(
        &mut self,
        runtime: &CellGroupRuntime,
        sql: &CellGroupSqlPool,
        options: CellSqlOptions,
    ) -> Result<CellQueryResponse, CellDispatchError> {
        self.execute_retained(runtime, sql, options, None).await
    }

    pub(crate) async fn execute_retained(
        &mut self,
        runtime: &CellGroupRuntime,
        sql: &CellGroupSqlPool,
        options: CellSqlOptions,
        retention: Option<crate::raft::host_sql::cell_groups::ReadRetention>,
    ) -> Result<CellQueryResponse, CellDispatchError> {
        let mut execution = self.take_execution()?;
        let response = execution
            .execute_retained(runtime, sql, options, retention)
            .await?;
        self.session
            .validate_attempt(execution.attempt())
            .map_err(CellDispatchError::Routing)?;
        Ok(response)
    }

    /// One remote attempt over the node's existing bounded peer query lane.
    /// The response owns its transport reservation until the caller drops it.
    pub async fn execute_remote(
        &mut self,
        transport: &crate::raft::transport::RaftTransport,
        member: cellar_logic::consensus::MemberId,
    ) -> Result<crate::raft::transport::CellRemoteQueryResponse, CellDispatchError> {
        let mut execution = self.take_execution()?;
        let result = execution.execute_remote(transport, member).await;
        self.leader_hint = execution.leader_hint();
        let response = result?;
        self.session
            .validate_attempt(execution.attempt())
            .map_err(CellDispatchError::Routing)?;
        Ok(response)
    }

    async fn now(&self) -> Result<u64, CellDispatchError> {
        self.dispatcher
            .domain
            .run(async { crate::asyncrt::wall_ms().max(0) as u64 })
            .await
            .map_err(|_| closed())
    }
}

pub struct CellQueryResponse {
    selected: QuerySelection,
    token: CellVersionToken,
}

enum QuerySelection {
    Local(CellSqlQueryResult),
    Remote(crate::raft::transport::CellRemoteQueryResponse),
}

impl CellQueryResponse {
    pub fn result(&self) -> &[u8] {
        match &self.selected {
            QuerySelection::Local(selected) => selected.result(),
            QuerySelection::Remote(selected) => selected.result(),
        }
    }

    pub fn observation(&self) -> &CellVersionObservation {
        match &self.selected {
            QuerySelection::Local(selected) => selected.observation(),
            QuerySelection::Remote(selected) => selected.observation(),
        }
    }

    pub fn token(&self) -> &CellVersionToken {
        &self.token
    }

    pub fn replica(
        &self,
    ) -> &cellar_logic::consensus::ReplicaIdentity<cellar_logic::cell_group::GroupHistory> {
        match &self.selected {
            QuerySelection::Local(selected) => selected.replica(),
            QuerySelection::Remote(selected) => selected.replica(),
        }
    }

    pub(crate) fn remote(selected: crate::raft::transport::CellRemoteQueryResponse) -> Self {
        let token = selected.token().clone();
        Self {
            selected: QuerySelection::Remote(selected),
            token,
        }
    }
}

fn closed() -> CellDispatchError {
    CellDispatchError::Runtime(RuntimeError::Closed)
}

fn fingerprint(
    cell: &CellHistory,
    request: &CellQueryRequest,
    limits: CellRoutingLimits,
    routing: &CellQueryRouting,
    admission: QueryAdmission,
) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"cellar-cell-query-invocation-1\0");
    hash.update([match admission {
        QueryAdmission::Public => 0,
        QueryAdmission::Event(cellar_logic::consensus::Durability::Quorum) => 1,
        QueryAdmission::Event(cellar_logic::consensus::Durability::S3) => 2,
        QueryAdmission::QueueOperator(cellar_logic::consensus::Durability::Quorum) => 3,
        QueryAdmission::QueueOperator(cellar_logic::consensus::Durability::S3) => 4,
        QueryAdmission::QueueMetrics(cellar_logic::consensus::Durability::Quorum) => 5,
        QueryAdmission::QueueMetrics(cellar_logic::consensus::Durability::S3) => 6,
        QueryAdmission::BindingPrepare(cellar_logic::consensus::Durability::Quorum) => 7,
        QueryAdmission::BindingPrepare(cellar_logic::consensus::Durability::S3) => 8,
    }]);
    hash.update(cell_image_history_digest(cell));
    hash.update(limits.timeout.as_nanos().to_be_bytes());
    hash.update([limits.max_attempts]);
    routing.fingerprint(&mut hash);
    hash.update(request.invocation.bytes());
    hash.update((request.contract.operation.len() as u32).to_be_bytes());
    hash.update(request.contract.operation.as_bytes());
    hash.update(request.contract.digest);
    hash.update((request.input.len() as u64).to_be_bytes());
    hash.update(&request.input);
    match &request.consistency {
        CellQueryConsistency::Stale => hash.update([0]),
        CellQueryConsistency::RecentSource { max_age_ms } => {
            hash.update([3]);
            hash.update(max_age_ms.to_be_bytes());
        }
        CellQueryConsistency::Linearizable => hash.update([1]),
        CellQueryConsistency::AtLeast(token) => {
            hash.update([2]);
            hash.update(token.as_str());
        }
        CellQueryConsistency::LinearizableAfter(token) => {
            hash.update([4]);
            hash.update(token.as_str());
        }
    }
    hash.finalize().into()
}

fn catalog_failure(error: crate::raft::catalog::CatalogError) -> CellDispatchError {
    CellDispatchError::Routing(CellRoutingError {
        reason: CellRoutingFailure::Catalog(error),
        ambiguous_command: None,
    })
}

/// Receiver-side destination constraint. Commands match the actual applied local
/// manifest before execution; enrollment/receipt paths retain catalog discovery.
pub(crate) struct RemoteMutationRoute {
    pub group: cellar_logic::cell_group::GroupHistory,
    pub schema: [u8; 32],
    pub epoch: u64,
    pub birth: [u8; 32],
}

impl RemoteMutationRoute {
    fn matches(&self, route: &GroupRoute) -> bool {
        self.group == route.history
            && self.schema == route.schema_digest
            && self.epoch == route.epoch.get()
            && self.birth == route.birth_digest
    }
}
