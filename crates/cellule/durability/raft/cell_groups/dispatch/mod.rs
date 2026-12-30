// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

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

#[cfg(test)]
mod error_tests;

use super::*;
use crate::application::consensus::{
    OperationContract, OperationKind, QueryAdmission, RaftClass, RegistrationError,
};
use crate::asyncrt::{DomainToken, ExecutionDomain};
use crate::raft::budget::{Budget, Permit};
use crate::raft::completion::RuntimeError;
use crate::raft::execution::ExecutionError;
use crate::raft::transport::TransportError;
use crate::raft::version::{CellVersionObservation, CellVersionToken, VersionError, VersionKeys};
use cellule_logic::cell_group::{CellHistory, GroupRoute};
use cellule_logic::consensus::{CommandFailure, CommandId, ProposalId};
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

/// Why a cell dispatch failed. Applications decide with
/// [`refusal`](Self::refusal), [`ambiguous_command`](Self::ambiguous_command)
/// and the `is_*` predicates; no error proves a command was rolled back.
#[derive(Debug)]
#[non_exhaustive]
pub enum CellDispatchError {
    Invalid(&'static str),
    Registration(RegistrationError),
    Version(VersionError),
    /// A routing, runtime, execution, transport or archive failure.
    Failed(DispatchFailure),
}

/// An internal routing, runtime, execution, transport or archive failure. Its
/// `Display` names the condition, and `source()` returns the internal cause.
// Unboxed so crate code can still match a cause in place by pattern.
pub struct DispatchFailure(pub(crate) DispatchFault);

/// The internal cause of a [`DispatchFailure`]. Unstable: only verification
/// code inspects it, through [`dispatch_fault`].
#[derive(Debug)]
pub enum DispatchFault {
    Routing(CellRoutingError),
    Runtime(RuntimeError),
    Execution(ExecutionError),
    Transport(TransportError),
    Archive(Arc<CellGroupArchiveControlError>),
}

/// The internal cause of a dispatch failure, for verification code.
pub fn dispatch_fault(error: &CellDispatchError) -> Option<&DispatchFault> {
    error.fault()
}

/// A dispatch error with an internal cause, for verification doubles.
pub fn dispatch_error(fault: DispatchFault) -> CellDispatchError {
    CellDispatchError::Failed(DispatchFailure(fault))
}

impl CellDispatchError {
    pub(crate) fn routing(error: CellRoutingError) -> Self {
        dispatch_error(DispatchFault::Routing(error))
    }

    pub(crate) fn runtime(error: RuntimeError) -> Self {
        dispatch_error(DispatchFault::Runtime(error))
    }

    pub(crate) fn execution(error: ExecutionError) -> Self {
        dispatch_error(DispatchFault::Execution(error))
    }

    pub(crate) fn transport(error: TransportError) -> Self {
        dispatch_error(DispatchFault::Transport(error))
    }

    /// Classify a failed remote read. Its replica holds the same deadline, but the
    /// remaining time travels in whole milliseconds: that replica can expire first
    /// and close the stream without a reply. Once the caller's own clock has passed
    /// the deadline, a lost stream and a transport timer both report that expiry.
    pub(crate) fn remote_read(error: TransportError, expired: bool) -> Self {
        match error {
            TransportError::Io(_) | TransportError::Timeout if expired => {
                Self::runtime(RuntimeError::DeadlineExceeded)
            }
            error => Self::transport(error.for_read()),
        }
    }

    pub(crate) fn archive(error: Arc<CellGroupArchiveControlError>) -> Self {
        dispatch_error(DispatchFault::Archive(error))
    }

    pub(crate) fn fault(&self) -> Option<&DispatchFault> {
        match self {
            Self::Failed(failure) => Some(&failure.0),
            _ => None,
        }
    }

    /// A typed application or readiness refusal from local execution or an
    /// authenticated remote reply, including local non-submission. This does
    /// not resolve a command error's ambiguity: callers
    /// must inspect `CellCommandError::ambiguous` and preserve its command ID.
    pub fn refusal(&self) -> Option<&CommandFailure> {
        match self.fault()? {
            DispatchFault::Runtime(RuntimeError::NotReady)
            | DispatchFault::Transport(TransportError::CommandOriginRefused) => {
                Some(&CommandFailure::Unavailable)
            }
            DispatchFault::Execution(ExecutionError::Refused(failure))
            | DispatchFault::Transport(
                TransportError::Query(failure)
                | TransportError::Command(failure)
                | TransportError::CommandRejected(failure)
                | TransportError::CommandNotSent(failure),
            ) => Some(failure),
            _ => None,
        }
    }

    /// The command a failed routing attempt may already have submitted; retry with this ID.
    pub fn ambiguous_command(&self) -> Option<CommandId> {
        match self.fault()? {
            DispatchFault::Routing(error) => error.ambiguous_command,
            _ => None,
        }
    }

    /// True for an execution `Uncertain` fault: the command may have committed.
    pub fn is_uncertain(&self) -> bool {
        self.fault().is_some_and(DispatchFault::uncertain)
    }

    /// True for a runtime `DeadlineExceeded` fault or a routing `Deadline` failure.
    pub fn is_deadline_exceeded(&self) -> bool {
        self.fault().is_some_and(DispatchFault::deadline_exceeded)
    }

    /// True for a runtime `NotReady` fault.
    pub fn is_not_ready(&self) -> bool {
        self.fault().is_some_and(DispatchFault::not_ready)
    }

    /// True for a runtime `NotLeader` fault.
    pub fn is_not_leader(&self) -> bool {
        self.fault().is_some_and(DispatchFault::not_leader)
    }

    /// True for a runtime `Overloaded`, execution `Busy` or transport `Overloaded` fault.
    pub fn is_overloaded(&self) -> bool {
        self.fault().is_some_and(DispatchFault::overloaded)
    }
}

impl DispatchFault {
    fn uncertain(&self) -> bool {
        matches!(self, Self::Execution(ExecutionError::Uncertain))
    }

    fn deadline_exceeded(&self) -> bool {
        match self {
            Self::Runtime(RuntimeError::DeadlineExceeded) => true,
            Self::Routing(error) => matches!(error.reason, CellRoutingFailure::Deadline),
            _ => false,
        }
    }

    fn not_ready(&self) -> bool {
        matches!(self, Self::Runtime(RuntimeError::NotReady))
    }

    fn not_leader(&self) -> bool {
        matches!(self, Self::Runtime(RuntimeError::NotLeader))
    }

    fn overloaded(&self) -> bool {
        matches!(
            self,
            Self::Runtime(RuntimeError::Overloaded)
                | Self::Execution(ExecutionError::Busy)
                | Self::Transport(TransportError::Overloaded)
        )
    }

    fn condition(&self) -> &'static str {
        if self.uncertain() {
            return "outcome uncertain";
        }
        if self.deadline_exceeded() {
            return "deadline exceeded";
        }
        if self.not_ready() {
            return "replica not ready";
        }
        if self.not_leader() {
            return "replica not leader";
        }
        if self.overloaded() {
            return "overloaded";
        }
        match self {
            Self::Routing(error) if error.ambiguous_command.is_some() => {
                "routing failed after the command may have been submitted"
            }
            Self::Routing(_) => "routing failed",
            Self::Runtime(_) => "Raft runtime failed",
            Self::Execution(ExecutionError::Refused(_)) => "command refused",
            Self::Execution(_) => "execution failed",
            Self::Transport(_) => "peer transport failed",
            Self::Archive(_) => "archive control failed",
        }
    }
}

impl fmt::Debug for DispatchFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.0, f)
    }
}

impl fmt::Display for DispatchFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "cell dispatch: {}", self.0.condition())
    }
}

impl std::error::Error for DispatchFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(match &self.0 {
            DispatchFault::Routing(error) => error,
            DispatchFault::Runtime(error) => error,
            DispatchFault::Execution(error) => error,
            DispatchFault::Transport(error) => error,
            DispatchFault::Archive(error) => error.as_ref(),
        })
    }
}

impl fmt::Display for CellDispatchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Failed(failure) => fmt::Display::fmt(failure, f),
            _ => write!(f, "cell dispatch: {self:?}"),
        }
    }
}

// `Failed` is transparent: its own message is the condition, so the chain
// continues at the internal cause instead of repeating that message.
impl std::error::Error for CellDispatchError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Failed(failure) => std::error::Error::source(failure),
            _ => None,
        }
    }
}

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
            .ok_or(CellDispatchError::runtime(RuntimeError::Overloaded))?;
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
        cellule_logic::consensus::ClusterId,
        cellule_logic::consensus::NamespaceId,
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
                .map_err(CellDispatchError::runtime)?,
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
        cell: &cellule_logic::cell_group::CellId,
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
            incarnation: cellule_logic::consensus::IncarnationId::new([1; 16])
                .map_err(|_| CellDispatchError::Invalid("binding hint identity"))?,
        };
        let Some((route, _, _)) = self.routes.get(&candidate, 0).map_err(catalog_failure)? else {
            return Ok(None);
        };
        let group = match log.cell_group(&route.history) {
            Ok(group) => group,
            Err(crate::raft::storage::LogError::NotFound) => return Ok(None),
            Err(error) => return Err(CellDispatchError::runtime(error.into())),
        };
        group
            .applied_history_hint(&route, cell, self.class.schema_digest())
            .map_err(|error| CellDispatchError::runtime(error.into()))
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
            return Err(CellDispatchError::runtime(RuntimeError::Overloaded));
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
            .ok_or(CellDispatchError::runtime(RuntimeError::Overloaded))?;
        let lane = QueryLane::for_request(admission, remote.is_some(), source_proven);
        let budget = self.binding_budgets.select(lane, &self.budget);
        let permit = budget.acquire(bytes).ok_or_else(|| {
            tracing::debug!(
                target: "cellule::raft::dispatch_admission",
                operation = %request.contract.operation,
                lane = lane.label(),
                bytes,
                usage = ?budget.usage(),
                limits = ?budget.capacity(),
                "query invocation refused by the dispatcher budget"
            );
            CellDispatchError::runtime(RuntimeError::Overloaded)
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
            .map_err(CellDispatchError::routing)?
            .using_cache(self.routes.clone());
        let remote_route = if let Some((route, deadline)) = remote {
            session
                .constrain_deadline(deadline)
                .map_err(CellDispatchError::routing)?;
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
    leader_hint: Option<cellule_logic::consensus::MemberId>,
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
            return Err(CellDispatchError::runtime(RuntimeError::DeadlineExceeded));
        }
        let bytes = self
            .request
            .input
            .len()
            .checked_mul(2)
            .and_then(|n| n.checked_add(QUERY_BASE_BYTES))
            .ok_or(CellDispatchError::runtime(RuntimeError::Overloaded))?;
        Ok((self.request.invocation, deadline, bytes))
    }

    pub fn attempt(&self) -> Option<&CellRouteAttempt> {
        self.attempt.as_ref()
    }

    pub async fn begin(&mut self) -> Result<(), CellDispatchError> {
        if self.remote_route.is_some() {
            return Err(CellDispatchError::Invalid("remote query destination route"));
        }
        self.dispatched = true;
        let attempt = self
            .session
            .begin()
            .await
            .map_err(CellDispatchError::routing)?;
        self.attempt = Some(attempt);
        self.dispatched = false;
        Ok(())
    }

    /// Begin on the replica that serves this invocation. Only an originating
    /// invocation consults the directory: a forwarded read already names one
    /// destination, whose applied manifest supplies and fences the route.
    pub(super) async fn begin_at(
        &mut self,
        runtime: &CellGroupRuntime,
    ) -> Result<(), CellDispatchError> {
        let Some(expected) = &self.remote_route else {
            return self.begin().await;
        };
        self.dispatched = true;
        let attempt = expected.begin(runtime, &mut self.session)?;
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
            .map_err(CellDispatchError::routing)?;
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
            .map_err(CellDispatchError::routing)?;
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
            .map_err(CellDispatchError::routing)?;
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
            .map_err(CellDispatchError::routing)?;
        Ok(response)
    }

    /// One remote attempt over the node's existing bounded peer query lane.
    /// The response owns its transport reservation until the caller drops it.
    pub async fn execute_remote(
        &mut self,
        transport: &crate::raft::transport::RaftTransport,
        member: cellule_logic::consensus::MemberId,
    ) -> Result<crate::raft::transport::CellRemoteQueryResponse, CellDispatchError> {
        let mut execution = self.take_execution()?;
        let result = execution.execute_remote(transport, member).await;
        self.leader_hint = execution.leader_hint();
        let response = result?;
        self.session
            .validate_attempt(execution.attempt())
            .map_err(CellDispatchError::routing)?;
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
    pub(in crate::raft) fn remote_load(&self) -> Option<crate::raft::leader_advice::ReadLoad> {
        match &self.selected {
            QuerySelection::Local(_) => None,
            QuerySelection::Remote(selected) => selected.read_load(),
        }
    }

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
    ) -> &cellule_logic::consensus::ReplicaIdentity<cellule_logic::cell_group::GroupHistory> {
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
    CellDispatchError::runtime(RuntimeError::Closed)
}

fn fingerprint(
    cell: &CellHistory,
    request: &CellQueryRequest,
    limits: CellRoutingLimits,
    routing: &CellQueryRouting,
    admission: QueryAdmission,
) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"cellule-cell-query-invocation-1\0");
    hash.update([match admission {
        QueryAdmission::Public => 0,
        QueryAdmission::Event(cellule_logic::consensus::Durability::Quorum) => 1,
        QueryAdmission::Event(cellule_logic::consensus::Durability::S3) => 2,
        QueryAdmission::QueueOperator(cellule_logic::consensus::Durability::Quorum) => 3,
        QueryAdmission::QueueOperator(cellule_logic::consensus::Durability::S3) => 4,
        QueryAdmission::QueueMetrics(cellule_logic::consensus::Durability::Quorum) => 5,
        QueryAdmission::QueueMetrics(cellule_logic::consensus::Durability::S3) => 6,
        QueryAdmission::BindingPrepare(cellule_logic::consensus::Durability::Quorum) => 7,
        QueryAdmission::BindingPrepare(cellule_logic::consensus::Durability::S3) => 8,
        QueryAdmission::Operator(cellule_logic::consensus::Durability::Quorum) => 9,
        QueryAdmission::Operator(cellule_logic::consensus::Durability::S3) => 10,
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
    CellDispatchError::routing(CellRoutingError {
        reason: CellRoutingFailure::Catalog(error),
        ambiguous_command: None,
    })
}

/// Receiver-side destination constraint. The sender selected this replica, so
/// its applied manifest must still match before the operation may begin.
pub(crate) struct RemoteMutationRoute {
    pub group: cellule_logic::cell_group::GroupHistory,
    pub schema: [u8; 32],
    pub epoch: u64,
    pub birth: [u8; 32],
}

impl RemoteMutationRoute {
    /// Consume the session's only local attempt from the replicated manifest.
    /// Applied seal, activation and recovery state fences this destination
    /// independently of any catalog hint, so an incoming operation costs no
    /// object request. SQL still requires fresh authority from this group.
    fn begin(
        &self,
        runtime: &CellGroupRuntime,
        session: &mut CellRoutingSession,
    ) -> Result<CellRouteAttempt, CellDispatchError> {
        let selected = runtime
            .log()
            .cell_group(&self.group)
            .and_then(|group| {
                let cache = group.read()?;
                Ok(cache
                    .serving_manifest()
                    .map(|root| (root.is_active(), root.route().clone())))
            })
            .map_err(|error| CellDispatchError::runtime(error.into()))?;
        let (active, route) = selected.ok_or(CellDispatchError::runtime(RuntimeError::NotFound))?;
        if !active || !self.matches(&route) {
            return Err(CellDispatchError::runtime(RuntimeError::NotReady));
        }
        session
            .begin_destination(route)
            .map_err(CellDispatchError::routing)
    }

    fn matches(&self, route: &GroupRoute) -> bool {
        self.group == route.history
            && self.schema == route.schema_digest
            && self.epoch == route.epoch.get()
            && self.birth == route.birth_digest
    }
}
