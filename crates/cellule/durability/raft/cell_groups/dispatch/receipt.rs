// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Receipt-only dispatch never stages SQL or turns absence into non-commit.
use super::*;
use crate::application::consensus::command_request_digest;
use crate::raft::execution::{CommandRequest, StoredReceipt};
use cellule_logic::consensus::{CommandFailure, CommandId, Durability};

#[derive(Clone)]
pub struct CellReceiptRequest {
    pub id: CommandId,
    pub contract: OperationContract,
    pub input: Vec<u8>,
    pub durability: Durability,
}

pub struct CellReceiptInvocation {
    dispatcher: CellGroupDispatcher,
    cell: CellHistory,
    request: CellReceiptRequest,
    system: bool,
    session: CellRoutingSession,
    attempt: Option<CellRouteAttempt>,
    dispatched: bool,
    remote_route: Option<RemoteMutationRoute>,
    _admission: Permit,
}

pub struct CellReceiptResponse {
    output: ReceiptOutput,
}

enum ReceiptOutput {
    Local {
        command: CommandId,
        selected: Box<CellSqlReceiptLookup>,
        token: CellVersionToken,
        s3: Option<Box<super::super::controller::S3OutputProof>>,
    },
    Remote(Box<crate::raft::transport::CellRemoteReceiptResponse>),
}

/// One coherent quorum selection, bound to its original operation and deadline.
/// No result escapes before `response` satisfies the required durability. S3
/// admission takes SQL retention here; dropping this phase releases admission.
pub struct CellReceiptSelection<'a> {
    execution: ReceiptExecution<'a>,
    runtime: CellGroupRuntime,
    selected: Selected,
}

/// Borrow the original invocation's request and route bank. Command resolution
/// must not create another session, copy input ownership or acquire admission.
pub(super) struct ReceiptRequest<'a> {
    id: CommandId,
    contract: &'a OperationContract,
    input: &'a [u8],
    durability: Durability,
}

impl<'a> From<&'a CellReceiptRequest> for ReceiptRequest<'a> {
    fn from(request: &'a CellReceiptRequest) -> Self {
        Self {
            id: request.id,
            contract: &request.contract,
            input: &request.input,
            durability: request.durability,
        }
    }
}

impl<'a> From<&'a CellCommandRequest> for ReceiptRequest<'a> {
    fn from(request: &'a CellCommandRequest) -> Self {
        Self {
            id: request.id,
            contract: &request.contract,
            input: &request.input,
            durability: request.durability,
        }
    }
}

pub(super) struct ReceiptExecution<'a> {
    dispatcher: &'a CellGroupDispatcher,
    cell: &'a CellHistory,
    request: ReceiptRequest<'a>,
    session: &'a CellRoutingSession,
    attempt: CellRouteAttempt,
    system: bool,
}

/// A positive receipt and its original SQL/archive or physical reply custody.
/// Absence cannot construct this value; the result moves without another copy.
pub(super) struct ResolvedCommandReceipt {
    receipt: StoredReceipt,
    proof: CellReceiptResponse,
}

impl ResolvedCommandReceipt {
    pub(super) fn result(&self) -> &[u8] {
        self.receipt.result()
    }

    pub(super) fn observation(&self) -> &CellVersionObservation {
        self.proof.observation()
    }

    pub(super) fn token(&self) -> &CellVersionToken {
        self.proof.token()
    }

    pub(super) fn durability(&self) -> Durability {
        self.proof.durability()
    }
}

enum Selected {
    Quorum(Box<CellSqlReceiptLookup>),
    S3(Box<super::super::controller::S3LookupPrepared>),
}

impl CellReceiptSelection<'_> {
    pub async fn response(self) -> Result<CellReceiptResponse, CellDispatchError> {
        self.execution.response(&self.runtime, self.selected).await
    }
}

impl CellReceiptResponse {
    pub(super) fn into_command_receipt(mut self) -> Option<ResolvedCommandReceipt> {
        let receipt = match &mut self.output {
            ReceiptOutput::Local { selected, .. } => selected.take_receipt(),
            ReceiptOutput::Remote(response) => response.take_stored_receipt(),
        }?;
        Some(ResolvedCommandReceipt {
            receipt,
            proof: self,
        })
    }

    /// Achieved durability of this observation, including an ambiguous absence.
    pub fn durability(&self) -> Durability {
        match &self.output {
            ReceiptOutput::Local { s3: Some(_), .. } => Durability::S3,
            ReceiptOutput::Local { s3: None, .. } => Durability::Quorum,
            ReceiptOutput::Remote(response) => response.durability(),
        }
    }

    #[cfg(feature = "qualification-sql-reply-loss")]
    pub(crate) fn qualification_archive_marker(&self) -> Option<&GroupManifest> {
        match &self.output {
            ReceiptOutput::Local {
                s3: Some(proof), ..
            } => Some(proof.qualification_archive_marker()),
            _ => None,
        }
    }

    pub fn command(&self) -> CommandId {
        match &self.output {
            ReceiptOutput::Local { command, .. } => *command,
            ReceiptOutput::Remote(response) => response.command(),
        }
    }

    /// Receipt values may come from an authenticated remote observation; they
    /// are never a local SQL image or local archive-settlement proof. None is
    /// ambiguous and releases no producer, even after a quorum or S3 read.
    pub fn receipt(&self) -> Option<&StoredReceipt> {
        match &self.output {
            ReceiptOutput::Local { selected, .. } => selected.receipt(),
            ReceiptOutput::Remote(response) => response.stored_receipt(),
        }
    }

    pub fn observation(&self) -> &CellVersionObservation {
        match &self.output {
            ReceiptOutput::Local { selected, .. } => selected.observation(),
            ReceiptOutput::Remote(response) => response.observation(),
        }
    }

    pub fn token(&self) -> &CellVersionToken {
        match &self.output {
            ReceiptOutput::Local { token, .. } => token,
            ReceiptOutput::Remote(response) => response.token(),
        }
    }

    pub(crate) fn remote(response: crate::raft::transport::CellRemoteReceiptResponse) -> Self {
        Self {
            output: ReceiptOutput::Remote(Box::new(response)),
        }
    }
}

impl CellGroupDispatcher {
    pub fn lookup_receipt(
        &self,
        cell: CellHistory,
        request: CellReceiptRequest,
        limits: CellRoutingLimits,
        cached: Option<ResolvedCellRoute>,
    ) -> Result<CellReceiptInvocation, CellDispatchError> {
        self.prepare_receipt_lookup(cell, request, limits, cached, false)
    }

    /// Private maintenance reconciliation cannot grant public command authority.
    pub(crate) fn lookup_system_receipt(
        &self,
        cell: CellHistory,
        request: CellReceiptRequest,
        limits: CellRoutingLimits,
    ) -> Result<CellReceiptInvocation, CellDispatchError> {
        self.prepare_receipt_lookup(cell, request, limits, None, true)
    }

    fn prepare_receipt_lookup(
        &self,
        cell: CellHistory,
        mut request: CellReceiptRequest,
        limits: CellRoutingLimits,
        cached: Option<ResolvedCellRoute>,
        system: bool,
    ) -> Result<CellReceiptInvocation, CellDispatchError> {
        request.durability = request
            .durability
            .max(self.directory.namespace_config().minimum_durability);
        if request.durability == Durability::S3 && self.s3.is_none() {
            return Err(CellDispatchError::execution(ExecutionError::Refused(
                CommandFailure::UnsupportedCapability,
            )));
        }
        if request.contract.kind != OperationKind::Command {
            return Err(CellDispatchError::Registration(
                RegistrationError::KindMismatch,
            ));
        }
        if system {
            self.class.validate_system_operation(&request.contract)
        } else {
            self.class.validate_operation(&request.contract)
        }
        .map_err(CellDispatchError::Registration)?;
        if request.contract.operation.len() > 128
            || request.input.len() > self.limits.max_input_bytes
        {
            return Err(CellDispatchError::runtime(RuntimeError::Overloaded));
        }
        let bytes = request
            .input
            .len()
            .checked_mul(2)
            .and_then(|n| n.checked_add(8192))
            .ok_or(CellDispatchError::runtime(RuntimeError::Overloaded))?;
        let permit = self
            .budget
            .acquire(bytes)
            .ok_or(CellDispatchError::runtime(RuntimeError::Overloaded))?;
        request.contract.operation = request.contract.operation.into_boxed_str().into_string();
        request.input = request.input.into_boxed_slice().into_vec();
        let started = self.domain.mono_ms().map_err(|_| closed())?;
        let mut hash = Sha256::new();
        hash.update(b"cellule-cell-receipt-invocation-1\0");
        if system {
            hash.update(b"private-maintenance-1");
        }
        hash.update(cell_image_history_digest(&cell));
        hash.update(request.id.client.bytes());
        hash.update(request.id.sequence().to_be_bytes());
        hash.update((request.contract.operation.len() as u32).to_be_bytes());
        hash.update(request.contract.operation.as_bytes());
        hash.update(request.contract.digest);
        hash.update(command_request_digest(&request.input));
        hash.update([
            match request.durability {
                Durability::Quorum => 1,
                Durability::S3 => 2,
            },
            limits.max_attempts,
        ]);
        hash.update(limits.timeout.as_nanos().to_be_bytes());
        let session = self
            .directory
            .routing_session_in(
                self.domain.clone(),
                CellRouteRequest {
                    cell: cell.clone(),
                    operation: CellRouteOperation::Receipt(request.id),
                    fingerprint: hash.finalize().into(),
                },
                limits,
                cached,
                started,
            )
            .map_err(CellDispatchError::routing)?
            .using_cache(self.routes.clone());
        Ok(CellReceiptInvocation {
            dispatcher: self.clone(),
            cell,
            request,
            system,
            session,
            attempt: None,
            dispatched: false,
            remote_route: None,
            _admission: permit,
        })
    }
}

impl CellReceiptInvocation {
    pub(crate) fn is_remote_destination(&self) -> bool {
        self.remote_route.is_some()
    }

    pub(crate) fn maximum_attempts(&self) -> usize {
        self.session.maximum_attempts()
    }

    pub(crate) async fn refresh(&mut self) -> Result<(), CellDispatchError> {
        let previous = self.current()?.clone();
        self.dispatched = true;
        self.attempt = Some(
            self.session
                .refresh(&previous)
                .await
                .map_err(CellDispatchError::routing)?,
        );
        self.dispatched = false;
        Ok(())
    }

    pub(crate) async fn retry_leader(
        &mut self,
        retry_interval_ms: u64,
    ) -> Result<(), CellDispatchError> {
        super::mutation_route::backoff(
            &self.dispatcher.domain,
            self.session.deadline_ms(),
            retry_interval_ms,
            self.session.maximum_attempts() - usize::from(self.current()?.ordinal()),
        )
        .await?;
        self.retry().await
    }

    pub(in crate::raft::cell_groups) async fn remote_member(
        &self,
        runtime: &CellGroupRuntime,
        transport: &crate::raft::transport::RaftTransport,
    ) -> Result<Option<cellule_logic::consensus::MemberId>, MutationSelectionError> {
        super::mutation_route::mutation_peer(
            runtime,
            transport,
            &self.session,
            self.current()?,
            &self.dispatcher.keys,
            &self.dispatcher.domain,
        )
        .await
    }

    pub fn attempt(&self) -> Option<&CellRouteAttempt> {
        self.attempt.as_ref()
    }

    pub(crate) fn bind_remote_route(&mut self, route: RemoteMutationRoute) {
        self.remote_route = Some(route);
    }

    pub async fn begin(&mut self) -> Result<(), CellDispatchError> {
        if self.remote_route.is_some() {
            return Err(CellDispatchError::Invalid("receipt destination route"));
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

    /// Begin on the replica that serves this lookup. A forwarded one already
    /// names its destination; only an originating one consults the directory.
    pub(in crate::raft::cell_groups) async fn begin_at(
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
        let previous = self.current()?.clone();
        self.dispatched = true;
        self.attempt = Some(
            self.session
                .retry(&previous)
                .await
                .map_err(CellDispatchError::routing)?,
        );
        self.dispatched = false;
        Ok(())
    }

    pub async fn redirect(&mut self, hint: &GroupRoute) -> Result<(), CellDispatchError> {
        let previous = self.current()?.clone();
        self.dispatched = true;
        self.attempt = Some(
            self.session
                .redirect(&previous, hint)
                .await
                .map_err(CellDispatchError::routing)?,
        );
        self.dispatched = false;
        Ok(())
    }

    fn current(&self) -> Result<&CellRouteAttempt, CellDispatchError> {
        self.attempt
            .as_ref()
            .ok_or(CellDispatchError::Invalid("missing receipt route"))
    }

    pub async fn execute(
        &mut self,
        runtime: &CellGroupRuntime,
        sql: &CellGroupSqlPool,
        options: CellSqlOptions,
    ) -> Result<CellReceiptResponse, CellDispatchError> {
        self.select(runtime, sql, options).await?.response().await
    }

    /// Select one immutable quorum image under the original attempt/deadline.
    /// The selected phase retains this invocation until response settlement.
    pub async fn select(
        &mut self,
        runtime: &CellGroupRuntime,
        sql: &CellGroupSqlPool,
        options: CellSqlOptions,
    ) -> Result<CellReceiptSelection<'_>, CellDispatchError> {
        let attempt = self.current()?.clone();
        self.session
            .validate_attempt(&attempt)
            .map_err(CellDispatchError::routing)?;
        if self.dispatched {
            return Err(CellDispatchError::Invalid("consumed receipt attempt"));
        }
        self.dispatched = true;
        self.execution(attempt).select(runtime, sql, options).await
    }

    pub async fn execute_remote(
        &mut self,
        transport: &crate::raft::transport::RaftTransport,
        member: cellule_logic::consensus::MemberId,
    ) -> Result<crate::raft::transport::CellRemoteReceiptResponse, CellDispatchError> {
        let attempt = self.current()?.clone();
        self.session
            .validate_attempt(&attempt)
            .map_err(CellDispatchError::routing)?;
        if self.dispatched || self.remote_route.is_some() {
            return Err(CellDispatchError::Invalid("consumed receipt attempt"));
        }
        self.dispatched = true;
        self.execution(attempt)
            .execute_remote(transport, member)
            .await
    }

    fn execution(&self, attempt: CellRouteAttempt) -> ReceiptExecution<'_> {
        ReceiptExecution::new(
            &self.dispatcher,
            &self.cell,
            (&self.request).into(),
            &self.session,
            attempt,
            self.system,
        )
    }
}

impl<'a> ReceiptExecution<'a> {
    pub(super) fn new(
        dispatcher: &'a CellGroupDispatcher,
        cell: &'a CellHistory,
        request: ReceiptRequest<'a>,
        session: &'a CellRoutingSession,
        attempt: CellRouteAttempt,
        system: bool,
    ) -> Self {
        Self {
            dispatcher,
            cell,
            request,
            session,
            attempt,
            system,
        }
    }

    pub(super) async fn execute(
        self,
        runtime: &CellGroupRuntime,
        sql: &CellGroupSqlPool,
        options: CellSqlOptions,
    ) -> Result<CellReceiptResponse, CellDispatchError> {
        self.select(runtime, sql, options).await?.response().await
    }

    pub(super) async fn select(
        self,
        runtime: &CellGroupRuntime,
        sql: &CellGroupSqlPool,
        options: CellSqlOptions,
    ) -> Result<CellReceiptSelection<'a>, CellDispatchError> {
        let attempt = &self.attempt;
        self.session
            .validate_attempt(attempt)
            .map_err(CellDispatchError::routing)?;
        if !runtime.uses_domain(&self.dispatcher.domain)
            || !sql.uses_domain(&self.dispatcher.domain)
        {
            return Err(CellDispatchError::Invalid("receipt execution domain"));
        }
        if self.request.durability == Durability::S3 {
            let owner = self
                .dispatcher
                .s3
                .as_ref()
                .ok_or(CellDispatchError::Invalid("S3 receipt owner"))?;
            owner.require_runtime(runtime)?;
            owner.require_group(attempt.route())?;
        }
        let limits = match &options {
            CellSqlOptions::Materialized(o) => o.limits,
            CellSqlOptions::Extents(o) => o.limits,
        };
        let request = CommandRequest {
            id: self.request.id,
            operation: self.request.contract.operation.clone(),
            contract_digest: self.request.contract.digest,
            request_digest: command_request_digest(self.request.input),
            durability: self.request.durability,
            retry_until_ms: 0,
        };
        let authority = runtime
            .read_authority(
                attempt.route().history,
                (*self.cell).clone(),
                CellReadConsistency::Linearizable,
                attempt.deadline_ms(),
            )
            .await
            .map_err(CellDispatchError::runtime)?;
        if authority.route() != attempt.route() || authority.cell().version.history != *self.cell {
            return Err(CellDispatchError::Invalid("receipt destination route"));
        }
        let selected = if self.system {
            sql.lookup_system_receipt_registered(
                options,
                authority,
                self.dispatcher.class.clone(),
                request.clone(),
                self.request.input.to_vec(),
            )
            .await
        } else {
            sql.lookup_receipt_registered(
                options,
                authority,
                self.dispatcher.class.clone(),
                request.clone(),
                self.request.input.to_vec(),
            )
            .await
        }
        .map_err(CellDispatchError::execution)?;
        self.session
            .validate_attempt(attempt)
            .map_err(CellDispatchError::routing)?;
        let required = self.request.durability.max(
            selected
                .receipt()
                .map_or(Durability::Quorum, |row| row.minimum_durability()),
        );
        let selected = if required == Durability::S3 {
            let owner = self
                .dispatcher
                .s3
                .as_ref()
                .ok_or(CellDispatchError::execution(ExecutionError::Refused(
                    CommandFailure::UnsupportedCapability,
                )))?;
            Selected::S3(Box::new(owner.prepare_lookup(
                runtime,
                attempt.route().clone(),
                Box::new(selected),
                request,
                limits,
                attempt.deadline_ms(),
            )?))
        } else {
            Selected::Quorum(Box::new(selected))
        };
        Ok(CellReceiptSelection {
            execution: self,
            runtime: runtime.clone(),
            selected,
        })
    }

    async fn response(
        self,
        runtime: &CellGroupRuntime,
        selected: Selected,
    ) -> Result<CellReceiptResponse, CellDispatchError> {
        let attempt = &self.attempt;
        self.session
            .validate_attempt(attempt)
            .map_err(CellDispatchError::routing)?;
        let (selected, s3, authority) = match selected {
            Selected::Quorum(selected) => (selected, None, None),
            Selected::S3(prepared) => {
                let settled = prepared.response().await?;
                settled
                    .proof
                    .require_current(&self.dispatcher.domain, attempt.deadline_ms())
                    .await?;
                // Use a fresh read authority, whose leader fence tolerates later
                // cell writes, rather than retaining a private writer's base.
                let authority = runtime
                    .read_authority(
                        attempt.route().history,
                        (*self.cell).clone(),
                        CellReadConsistency::Linearizable,
                        attempt.deadline_ms(),
                    )
                    .await
                    .map_err(CellDispatchError::runtime)?;
                if authority.route() != attempt.route()
                    || authority.cell().version.history != *self.cell
                {
                    return Err(CellDispatchError::Invalid(
                        "S3 receipt current route/history",
                    ));
                }
                if authority.cell().version.sequence
                    < settled.selected.observation().version.sequence
                {
                    return Err(CellDispatchError::runtime(RuntimeError::NotReady));
                }
                if authority.cell().version == settled.selected.observation().version
                    && authority.cell().witness != settled.selected.observation().witness
                {
                    return Err(CellDispatchError::Invalid("S3 receipt current decision"));
                }
                (settled.selected, Some(settled.proof), Some(authority))
            }
        };
        let now = self
            .dispatcher
            .domain
            .run(async { crate::asyncrt::wall_ms().max(0) as u64 })
            .await
            .map_err(|_| closed())?;
        let token = self
            .dispatcher
            .keys
            .issue_cell(selected.observation(), attempt.route().schema_digest, now)
            .map_err(CellDispatchError::Version)?;
        self.session
            .validate_attempt(attempt)
            .map_err(CellDispatchError::routing)?;
        if let Some(authority) = authority {
            authority
                .check(self.dispatcher.domain.mono_ms().map_err(|_| closed())?)
                .map_err(CellDispatchError::runtime)?;
        }
        if let Some(failure) = selected.receipt().and_then(StoredReceipt::interruption) {
            return Err(CellDispatchError::execution(ExecutionError::Refused(
                failure,
            )));
        }
        Ok(CellReceiptResponse {
            output: ReceiptOutput::Local {
                command: self.request.id,
                selected,
                token,
                s3,
            },
        })
    }

    pub(super) async fn execute_remote(
        self,
        transport: &crate::raft::transport::RaftTransport,
        member: cellule_logic::consensus::MemberId,
    ) -> Result<crate::raft::transport::CellRemoteReceiptResponse, CellDispatchError> {
        let attempt = &self.attempt;
        self.session
            .validate_attempt(attempt)
            .map_err(CellDispatchError::routing)?;
        if !transport.uses_command_domain(&self.dispatcher.domain) {
            return Err(CellDispatchError::Invalid("receipt transport domain"));
        }
        let timeout_ms = attempt
            .deadline_ms()
            .checked_sub(self.dispatcher.domain.mono_ms().map_err(|_| closed())?)
            .filter(|n| *n > 0)
            .ok_or(CellDispatchError::runtime(RuntimeError::DeadlineExceeded))?;
        let call = crate::raft::query_wire::receipt::CellReceiptCall {
            request: CellReceiptRequest {
                id: self.request.id,
                contract: self.request.contract.clone(),
                input: self.request.input.to_vec(),
                durability: self.request.durability,
            },
            timeout_ms,
            route_epoch: attempt.route().epoch.get(),
            birth_digest: attempt.route().birth_digest,
        };
        let response = self
            .dispatcher
            .domain
            .run(transport.lookup_cell_receipt(
                attempt.route(),
                self.cell,
                member,
                call,
                self.dispatcher.keys.clone(),
                attempt.deadline_ms(),
            ))
            .await
            .map_err(|_| closed())?
            .map_err(|error| match error {
                crate::raft::transport::TransportError::Command(CommandFailure::Ambiguous {
                    ..
                }) => CellDispatchError::execution(ExecutionError::Uncertain),
                crate::raft::transport::TransportError::Command(failure) => {
                    CellDispatchError::execution(ExecutionError::Refused(failure))
                }
                other => CellDispatchError::transport(other),
            })?;
        self.session
            .validate_attempt(attempt)
            .map_err(CellDispatchError::routing)?;
        Ok(response)
    }
}
