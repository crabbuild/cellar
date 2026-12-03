// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Bounded maintenance on an exact target history, never business redispatch.

use super::*;
use crate::raft::cell_groups::dispatch::mutation_route::MutationSelectionError;
use crate::raft::cell_groups::{
    BindingTargetProof, CellCommandRequest, CellDispatchError, CellEffectAuthority,
    CellGroupDispatcher, CellReadConsistency, CellRoutingLimits, CellSqlOptions,
};
use crate::raft::execution::binding_seal;
use crate::raft::receipts::BindingReservationDecision;
use cellar_logic::{
    cell_group::{CellHistory, GroupRoute},
    consensus::{ClientId, CommandFailure, CommandId, Term},
};

impl CellGroupController {
    pub(crate) async fn binding_target_routed(
        &self,
        dispatcher: &CellGroupDispatcher,
        transport: &RaftTransport,
        options: CellSqlOptions,
        request: (
            CellHistory,
            [u8; 32],
            binding_seal::TargetOperation,
            CellRoutingLimits,
        ),
    ) -> Result<binding_seal::TargetReceipt, CellDispatchError> {
        let shared = &self.handle.0;
        let (cell, schema, operation, mut limits) = request;
        let kind = operation.kind();
        if let binding_seal::TargetOperation::Reserve(source) = &operation {
            let now = shared
                .domain
                .run(async { crate::asyncrt::wall_ms() })
                .await
                .map_err(|_| CellDispatchError::Runtime(RuntimeError::Closed))?;
            let now = u64::try_from(now)
                .map_err(|_| CellDispatchError::Invalid("binding reservation clock"))?;
            let remaining = source
                .request
                .deadline_unix_ms
                .min(source.request.target.retry_until_ms)
                .checked_sub(now)
                .filter(|ms| *ms != 0)
                .ok_or(CellDispatchError::Execution(ExecutionError::Refused(
                    CommandFailure::CommandExpired,
                )))?;
            limits.timeout = limits
                .timeout
                .min(std::time::Duration::from_millis(remaining));
        }
        let operation_digest = operation
            .proof_digest()
            .map_err(|_| CellDispatchError::Invalid("binding target request digest"))?;
        let minimum =
            crate::storage::raft_binding_recovery::durability(operation.request().durability)
                .map_err(|_| CellDispatchError::Invalid("binding target policy"))?
                .max(dispatcher.host_binding()?.0.minimum_durability);
        let (mut session, _admission, keys) =
            dispatcher.binding_target_session(cell.clone(), &operation, schema, limits)?;
        let mut attempt = session.begin().await.map_err(CellDispatchError::Routing)?;
        loop {
            let selected = crate::raft::cell_groups::dispatch::mutation_route::mutation_peer(
                &shared.runtime,
                transport,
                &session,
                &attempt,
                &keys,
                &shared.domain,
            )
            .await;
            if selected.is_ok() && kind != binding_seal::TargetRead::Retirement {
                // A transport error after dispatch cannot resolve the effect.
                // All later attempts use the same source and target identity.
                session
                    .mark_submitted(&attempt)
                    .map_err(CellDispatchError::Routing)?;
            }
            let result = match selected {
                Ok(Some(member)) => transport
                    .send_binding_target(
                        attempt.route(),
                        &cell,
                        member,
                        operation.clone(),
                        keys.clone(),
                        session.deadline_ms(),
                    )
                    .await
                    .map_err(CellDispatchError::Transport),
                Ok(None) => {
                    let destination = (attempt.route().clone(), session.deadline_ms());
                    match &operation {
                        binding_seal::TargetOperation::Retire(request) => {
                            self.binding_retire_local(
                                dispatcher,
                                options.clone(),
                                cell.clone(),
                                destination,
                                request.clone(),
                            )
                            .await
                        }
                        binding_seal::TargetOperation::Reserve(source) => {
                            self.binding_reserve_local(
                                dispatcher,
                                options.clone(),
                                cell.clone(),
                                destination,
                                source.as_ref().clone(),
                            )
                            .await
                        }
                        binding_seal::TargetOperation::Abort(source) => {
                            self.binding_abort_local(
                                dispatcher,
                                options.clone(),
                                cell.clone(),
                                destination,
                                source.as_ref().clone(),
                            )
                            .await
                        }
                        binding_seal::TargetOperation::RetireReservation(source) => {
                            self.binding_retire_reservation_local(
                                dispatcher,
                                options.clone(),
                                cell.clone(),
                                destination,
                                source.as_ref().clone(),
                            )
                            .await
                        }
                    }
                    .map(|proof| proof.into_receipt(kind, operation_digest))
                }
                Err(MutationSelectionError::StalePlacement)
                    if usize::from(attempt.ordinal()) < session.maximum_attempts() =>
                {
                    attempt = session
                        .refresh(&attempt)
                        .await
                        .map_err(CellDispatchError::Routing)?;
                    continue;
                }
                Err(MutationSelectionError::Terminal(error)) => return Err(error),
                Err(error) => Err(error.into_dispatch()),
            };
            match result {
                Ok(receipt) => {
                    if receipt.observation.version.history != cell
                        || receipt.durability < minimum
                        || receipt.kind != kind
                        || receipt.operation_digest != operation_digest
                    {
                        return Err(CellDispatchError::Invalid("binding target receipt proof"));
                    }
                    return Ok(receipt);
                }
                Err(error)
                    if kind == binding_seal::TargetRead::Reservation
                        && matches!(error.refusal(), Some(CommandFailure::CommandExpired)) =>
                {
                    return Err(error)
                }
                Err(error)
                    if usize::from(attempt.ordinal()) < session.maximum_attempts()
                        && !matches!(
                            error.refusal(),
                            Some(
                                CommandFailure::WrongIncarnation
                                    | CommandFailure::CommandConflict
                                    | CommandFailure::UnsupportedCapability
                                    | CommandFailure::CorruptState
                            )
                        ) =>
                {
                    crate::raft::cell_groups::dispatch::mutation_route::backoff(
                        &shared.domain,
                        session.deadline_ms(),
                        shared.limits.retry_interval_ms,
                        session.maximum_attempts() - usize::from(attempt.ordinal()),
                    )
                    .await?;
                    attempt = session
                        .retry(&attempt)
                        .await
                        .map_err(CellDispatchError::Routing)?;
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Read one coherent allocator value. Discovery admission is released before
    /// the command needs the same one-slot node/SQL budget.
    pub(crate) async fn binding_next_system(
        &self,
        dispatcher: &CellGroupDispatcher,
        options: CellSqlOptions,
        cell: CellHistory,
        route: GroupRoute,
        deadline: u64,
    ) -> Result<CommandId, CellDispatchError> {
        next_system(&self.handle.0, dispatcher, options, cell, route, deadline).await
    }

    pub(crate) async fn container_outbound_next(
        &self,
        options: CellSqlOptions,
        cell: CellHistory,
        route: GroupRoute,
        deadline: u64,
    ) -> Result<CommandId, CellDispatchError> {
        next_local_client(
            &self.handle.0,
            options,
            cell,
            route,
            deadline,
            crate::application::consensus::native_container_outbound::client(),
        )
        .await
    }

    pub(crate) async fn binding_retire_local(
        &self,
        dispatcher: &CellGroupDispatcher,
        options: CellSqlOptions,
        cell: CellHistory,
        target: (GroupRoute, u64),
        request: binding_seal::Request,
    ) -> Result<BindingTargetProof, CellDispatchError> {
        let shared = &self.handle.0;
        let _work = shared
            .registration()
            .map_err(CellDispatchError::Runtime)?
            .work
            .take();
        let (route, deadline) = target;
        let sql = shared
            .sql
            .upgrade()
            .ok_or(CellDispatchError::Runtime(RuntimeError::Closed))?;
        if let Some(proof) = dispatcher
            .observe_binding_target(
                &shared.runtime,
                &sql,
                options.clone(),
                &cell,
                (&route, deadline),
                (&request, binding_seal::TargetRead::Retirement),
            )
            .await?
        {
            return Ok(proof);
        }
        let minimum = crate::storage::raft_binding_recovery::durability(request.durability)
            .map_err(|_| CellDispatchError::Invalid("binding retirement policy"))?;
        let id = self
            .binding_next_system(
                dispatcher,
                options.clone(),
                cell.clone(),
                route.clone(),
                deadline,
            )
            .await?;
        let remaining = deadline
            .checked_sub(
                shared
                    .domain
                    .mono_ms()
                    .map_err(|_| CellDispatchError::Runtime(RuntimeError::Closed))?,
            )
            .filter(|n| *n != 0)
            .ok_or(CellDispatchError::Runtime(RuntimeError::DeadlineExceeded))?;
        let retry_until_ms = u64::try_from(crate::asyncrt::wall_ms())
            .map_err(|_| CellDispatchError::Invalid("binding clock"))?
            .checked_add(options.limits().max_retry_window_ms.min(60_000))
            .ok_or(CellDispatchError::Invalid("binding retry horizon"))?;
        let mut invocation = dispatcher
            .system_command(
                cell,
                CellCommandRequest {
                    id,
                    contract: binding_seal::contract(),
                    input: serde_json::to_vec(&request)
                        .map_err(|_| CellDispatchError::Invalid("binding request"))?,
                    durability: minimum,
                    retry_until_ms,
                },
                CellRoutingLimits {
                    timeout: std::time::Duration::from_millis(remaining),
                    max_attempts: 1,
                },
            )
            .await
            .map_err(|e| *e.cause)?;
        invocation
            .bind_remote_route(
                crate::raft::cell_groups::dispatch::RemoteMutationRoute {
                    group: route.history,
                    schema: route.schema_digest,
                    epoch: route.epoch.get(),
                    birth: route.birth_digest,
                },
                deadline,
            )
            .map_err(|e| *e.cause)?;
        let call = self
            .command(invocation, options)
            .map_err(|e| *e.error.cause)?;
        let response = call.response().await.map_err(|e| {
            e.cause.refusal().cloned().map_or(
                CellDispatchError::Execution(ExecutionError::Uncertain),
                |failure| CellDispatchError::Execution(ExecutionError::Refused(failure)),
            )
        })?;
        if response.result().len() != 1
            || response.result()[0] > 2
            || response.durability() < minimum
        {
            return Err(CellDispatchError::Invalid("binding retirement proof"));
        }
        Ok(BindingTargetProof::Command(response))
    }

    /// A receiver proves the live source prepare while holding a bounded
    /// target turn. Admission moves that turn to the node's command owner.
    pub(crate) async fn binding_reserve_local(
        &self,
        dispatcher: &CellGroupDispatcher,
        options: CellSqlOptions,
        cell: CellHistory,
        (route, deadline): (GroupRoute, u64),
        source: binding_seal::PrepareSource,
    ) -> Result<BindingTargetProof, CellDispatchError> {
        let shared = &self.handle.0;
        let _work = shared
            .registration()
            .map_err(CellDispatchError::Runtime)?
            .work
            .take();
        let (namespace, class, _) = dispatcher.host_binding()?;
        if !matches!(
            source.request.expected,
            binding_seal::ExpectedSourceDecision::Prepared
        ) || source.cluster != cell.cluster.bytes()
            || source.request.target_schema != route.schema_digest
            || class.schema_digest() != route.schema_digest
        {
            return Err(CellDispatchError::Invalid("binding reservation route"));
        }
        let (turn, fence, term) =
            authorize_target_binding(shared, dispatcher, &cell, (&route, deadline), &source)
                .await?;
        let request = source.request;
        let now = u64::try_from(crate::asyncrt::wall_ms())
            .map_err(|_| CellDispatchError::Invalid("binding reservation clock"))?;
        let business_remaining = request
            .deadline_unix_ms
            .min(request.target.retry_until_ms)
            .checked_sub(now)
            .filter(|ms| *ms != 0)
            .ok_or(CellDispatchError::Execution(ExecutionError::Refused(
                CommandFailure::CommandExpired,
            )))?;
        let deadline = deadline.min(
            shared
                .domain
                .mono_ms()
                .map_err(|_| CellDispatchError::Runtime(RuntimeError::Closed))?
                .saturating_add(business_remaining),
        );
        let sql = shared
            .sql
            .upgrade()
            .ok_or(CellDispatchError::Runtime(RuntimeError::Closed))?;
        if let Some(proof) = dispatcher
            .observe_binding_target(
                &shared.runtime,
                &sql,
                options.clone(),
                &cell,
                (&route, deadline),
                (&request.target, binding_seal::TargetRead::Reservation),
            )
            .await?
        {
            fence.check().map_err(CellDispatchError::Runtime)?;
            return Ok(proof);
        }

        let minimum = crate::storage::raft_binding_recovery::durability(request.target.durability)
            .map_err(|_| CellDispatchError::Invalid("binding reservation policy"))?
            .max(namespace.minimum_durability);
        let id = next_system(
            shared,
            dispatcher,
            options.clone(),
            cell.clone(),
            route.clone(),
            deadline,
        )
        .await?;
        let retry_until_ms = now
            .checked_add(options.limits().max_retry_window_ms.min(60_000))
            .ok_or(CellDispatchError::Invalid(
                "binding reservation retry horizon",
            ))?;
        let mut invocation = dispatcher
            .system_command(
                cell,
                CellCommandRequest {
                    id,
                    contract: binding_seal::reservation_contract(),
                    input: serde_json::to_vec(&binding_seal::ReservationRequest {
                        target: request.target,
                        deadline_unix_ms: request.deadline_unix_ms,
                    })
                    .map_err(|_| CellDispatchError::Invalid("binding reservation request"))?,
                    durability: minimum,
                    retry_until_ms,
                },
                CellRoutingLimits {
                    timeout: binding_target_remaining(shared, deadline)?,
                    max_attempts: 1,
                },
            )
            .await
            .map_err(|error| *error.cause)?;
        fence.check().map_err(CellDispatchError::Runtime)?;
        invocation.bind_binding_reservation_term(term);
        invocation
            .bind_remote_route(
                crate::raft::cell_groups::dispatch::RemoteMutationRoute {
                    group: route.history,
                    schema: route.schema_digest,
                    epoch: route.epoch.get(),
                    birth: route.birth_digest,
                },
                deadline,
            )
            .map_err(|error| *error.cause)?;
        let call =
            super::commands::admit_with_binding_turn(shared, invocation, options, Some(turn))
                .map_err(|error| *error.error.cause)?;
        let response = call.response().await.map_err(|error| {
            let cause = match error.cause.as_ref() {
                CellDispatchError::Archive(_) => "archive",
                CellDispatchError::Runtime(RuntimeError::DeadlineExceeded) => "deadline",
                cause if cause.refusal().is_some() => "refusal",
                _ => "execution",
            };
            tracing::debug!(
                target: "cellar::raft::binding",
                phase = "target-reservation-response",
                command = ?id,
                ?minimum,
                cause,
                ambiguous = error.ambiguous,
            );
            error.cause.refusal().cloned().map_or(
                CellDispatchError::Execution(ExecutionError::Uncertain),
                |failure| CellDispatchError::Execution(ExecutionError::Refused(failure)),
            )
        })?;
        if !matches!(response.result(), [0 | 1]) || response.durability() < minimum {
            return Err(CellDispatchError::Invalid("binding reservation proof"));
        }
        Ok(BindingTargetProof::Command(response))
    }

    /// Authenticate pre-arm cleanup under the target's current term before
    /// transferring the turn and physical work to the controller owner.
    pub(crate) async fn binding_abort_local(
        &self,
        dispatcher: &CellGroupDispatcher,
        options: CellSqlOptions,
        cell: CellHistory,
        destination: (GroupRoute, u64),
        source: binding_seal::PrepareSource,
    ) -> Result<BindingTargetProof, CellDispatchError> {
        if source.abort_claim().is_none() {
            return Err(CellDispatchError::Invalid("binding abort claim"));
        }
        self.binding_settle_local(
            dispatcher,
            options,
            cell,
            destination,
            (source, BindingReservationDecision::AbortedBeforeArm),
        )
        .await
    }

    /// Retire the exact armed reservation after proving the source's claim.
    pub(crate) async fn binding_retire_reservation_local(
        &self,
        dispatcher: &CellGroupDispatcher,
        options: CellSqlOptions,
        cell: CellHistory,
        destination: (GroupRoute, u64),
        source: binding_seal::PrepareSource,
    ) -> Result<BindingTargetProof, CellDispatchError> {
        if source.retiring_claim().is_none() {
            return Err(CellDispatchError::Invalid("armed binding retirement claim"));
        }
        self.binding_settle_local(
            dispatcher,
            options,
            cell,
            destination,
            (source, BindingReservationDecision::Armed),
        )
        .await
    }

    async fn binding_settle_local(
        &self,
        dispatcher: &CellGroupDispatcher,
        mut options: CellSqlOptions,
        cell: CellHistory,
        (route, deadline): (GroupRoute, u64),
        (source, decision): (binding_seal::PrepareSource, BindingReservationDecision),
    ) -> Result<BindingTargetProof, CellDispatchError> {
        let shared = &self.handle.0;
        let (_, class, _) = dispatcher.host_binding()?;
        if !class.has_binding_maintenance()
            || source.cluster != cell.cluster.bytes()
            || source.request.target_schema != route.schema_digest
            || class.schema_digest() != route.schema_digest
        {
            return Err(CellDispatchError::Invalid("binding settlement route"));
        }
        let work = shared
            .registration()
            .map_err(CellDispatchError::Runtime)?
            .work
            .take();
        let (turn, fence, term) =
            authorize_target_binding(shared, dispatcher, &cell, (&route, deadline), &source)
                .await?;
        let original = source.request.target;
        let request = original.original(&class, &cell).map_err(|error| {
            error.downcast_ref::<CommandFailure>().cloned().map_or(
                CellDispatchError::Invalid("binding settlement target identity"),
                |failure| CellDispatchError::Execution(ExecutionError::Refused(failure)),
            )
        })?;
        let authority = shared
            .runtime
            .independent_cell_authority(route.history, cell.clone())
            .await
            .map_err(CellDispatchError::Runtime)?;
        if authority.route() != &route || authority.term() != term {
            return Err(CellDispatchError::Runtime(RuntimeError::NotReady));
        }
        fence.check().map_err(CellDispatchError::Runtime)?;

        let bytes =
            super::commands::option_bytes(&mut options).map_err(CellDispatchError::Runtime)?;
        let permit = shared
            .commands
            .acquire(bytes + 40 * 1024)
            .ok_or(CellDispatchError::Runtime(RuntimeError::Overloaded))?;
        use rand::RngCore as _;
        let mut rng = crate::asyncrt::rng("binding-reservation-settlement");
        let mut proposal = [0; 16];
        let mut preview = [0; 16];
        let mut random = [0; 32];
        rng.fill_bytes(&mut proposal);
        rng.fill_bytes(&mut preview);
        rng.fill_bytes(&mut random);
        let attempt = crate::raft::execution::CommandAttempt {
            request,
            proposal: cellar_logic::consensus::ProposalId::new(proposal)
                .map_err(|_| CellDispatchError::Invalid("binding settlement proposal"))?,
            preview: cellar_ltx::generation::ImageId::new(preview)
                .map_err(|_| CellDispatchError::Invalid("binding settlement image"))?,
            inputs: crate::storage::CommandInputs {
                now_unix_millis: u64::try_from(crate::asyncrt::wall_ms())
                    .map_err(|_| CellDispatchError::Invalid("binding settlement clock"))?,
                random,
            },
        };
        let settlement = crate::raft::execution::ReceiptSettlement {
            target_history: original.target_history,
            target_term: term,
            work: crate::raft::execution::ReceiptSettlementWork::Binding {
                source_claim: original.source_claim,
                decision,
            },
        };
        let timeout = shared
            .domain
            .sleep_until(deadline)
            .map_err(|_| CellDispatchError::Runtime(RuntimeError::Closed))?;
        binding_target_remaining(shared, deadline)?;
        let (reply, receiver) = tokio::sync::oneshot::channel();
        shared
            .requests
            .try_send(requests::Request::ReceiptSettlement(Box::new(
                binding_settlement::Request {
                    dispatcher: dispatcher.clone(),
                    options,
                    authority,
                    attempt,
                    settlement,
                    deadline,
                    reply: binding_settlement::Reply::Binding { original, reply },
                    retention: admission::Retention {
                        _permit: permit,
                        _work: work,
                        _callback: None,
                        binding_turn: Some(turn),
                    },
                },
            )))
            .map_err(|error| {
                CellDispatchError::Runtime(match error {
                    tokio::sync::mpsc::error::TrySendError::Closed(_) => RuntimeError::Closed,
                    tokio::sync::mpsc::error::TrySendError::Full(_) => RuntimeError::Overloaded,
                })
            })?;
        crate::asyncrt::select_biased! {
            "binding settlement output deadline";
            _ = timeout => Err(CellDispatchError::Runtime(RuntimeError::DeadlineExceeded)),
            result = receiver => result.map_err(|_| CellDispatchError::Runtime(RuntimeError::Closed))?,
        }
    }
}

fn binding_target_remaining(
    shared: &Shared,
    deadline: u64,
) -> Result<std::time::Duration, CellDispatchError> {
    let now = shared
        .domain
        .mono_ms()
        .map_err(|_| CellDispatchError::Runtime(RuntimeError::Closed))?;
    let remaining = deadline
        .checked_sub(now)
        .filter(|ms| *ms != 0)
        .ok_or(CellDispatchError::Runtime(RuntimeError::DeadlineExceeded))?;
    Ok(std::time::Duration::from_millis(remaining))
}

/// Keep a bounded turn and target fence while the source confirms the decision.
async fn authorize_target_binding(
    shared: &Shared,
    dispatcher: &CellGroupDispatcher,
    cell: &CellHistory,
    (route, deadline): (&GroupRoute, u64),
    source: &binding_seal::PrepareSource,
) -> Result<(admission::CallbackCell, CellEffectAuthority, Term), CellDispatchError> {
    source
        .request
        .target
        .check_target(cell)
        .map_err(|failure| CellDispatchError::Execution(ExecutionError::Refused(failure)))?;
    let turn = shared
        .binding_turns
        .acquire(cell)
        .map_err(CellDispatchError::Runtime)?;
    let execution = shared
        .runtime
        .independent_cell_authority(route.history, cell.clone())
        .await
        .map_err(CellDispatchError::Runtime)?;
    if execution.route() != route {
        return Err(CellDispatchError::Runtime(RuntimeError::NotReady));
    }
    let term = execution.term();
    let version = execution.cell().version.clone();
    let fence = execution
        .effect_authority(&version, term)
        .map_err(CellDispatchError::Runtime)?;
    let host = dispatcher
        .bindings
        .get()
        .ok_or(CellDispatchError::Invalid("binding source host"))?;
    if !host
        .prove_binding_source(source.clone(), binding_target_remaining(shared, deadline)?)
        .await
        .map_err(|error| {
            error.downcast_ref::<CommandFailure>().cloned().map_or(
                CellDispatchError::Runtime(RuntimeError::NotReady),
                |failure| CellDispatchError::Execution(ExecutionError::Refused(failure)),
            )
        })?
    {
        return Err(CellDispatchError::Execution(ExecutionError::Refused(
            CommandFailure::Unavailable,
        )));
    }
    fence.check().map_err(CellDispatchError::Runtime)?;
    Ok((turn, fence, term))
}

pub(super) async fn next_system(
    shared: &Shared,
    dispatcher: &CellGroupDispatcher,
    options: CellSqlOptions,
    cell: CellHistory,
    route: GroupRoute,
    deadline: u64,
) -> Result<CommandId, CellDispatchError> {
    let (_, class, _) = dispatcher.host_binding()?;
    if !class.has_binding_maintenance() || class.schema_digest() != route.schema_digest {
        return Err(CellDispatchError::Registration(
            crate::application::consensus::RegistrationError::ContractMismatch,
        ));
    }
    let client = crate::raft::effects::system_client(&cell)
        .map_err(|failure| CellDispatchError::Execution(ExecutionError::Refused(failure)))?;
    next_local_client(shared, options, cell, route, deadline, client).await
}

async fn next_local_client(
    shared: &Shared,
    options: CellSqlOptions,
    cell: CellHistory,
    route: GroupRoute,
    deadline: u64,
    client: ClientId,
) -> Result<CommandId, CellDispatchError> {
    let sql = shared
        .sql
        .upgrade()
        .ok_or(CellDispatchError::Runtime(RuntimeError::Closed))?;
    loop {
        let selected = async {
            let authority = shared
                .runtime
                .read_authority(
                    route.history,
                    cell.clone(),
                    CellReadConsistency::Linearizable,
                    deadline,
                )
                .await
                .map_err(CellDispatchError::Runtime)?;
            if authority.route() != &route {
                return Err(CellDispatchError::Invalid("binding maintenance route"));
            }
            // The SQL owner already bounds and joins this read. Do not acquire
            // command admission or inspect effect payloads to read one counter;
            // active business commands must be able to coexist with discovery.
            let read = sql
                .query(options.clone(), authority, move |database, _| {
                    Ok(crate::raft::effects::scan::next_client_command(
                        database.connection(),
                        client,
                    )?
                    .sequence()
                    .to_be_bytes()
                    .to_vec())
                })
                .await
                .map_err(CellDispatchError::Execution)?;
            if read.version().history != cell {
                return Err(CellDispatchError::Invalid(
                    "local command allocator history",
                ));
            }
            let sequence = u64::from_be_bytes(
                read.result()
                    .try_into()
                    .map_err(|_| CellDispatchError::Invalid("local command allocator result"))?,
            );
            drop(read);
            CommandId::new(client, sequence)
                .map_err(|_| CellDispatchError::Invalid("local command allocator sequence"))
        }
        .await;
        match selected {
            Err(CellDispatchError::Runtime(RuntimeError::Overloaded | RuntimeError::NotReady))
            | Err(CellDispatchError::Execution(
                ExecutionError::Busy | ExecutionError::Refused(CommandFailure::Overloaded),
            )) => {
                let now = shared
                    .domain
                    .mono_ms()
                    .map_err(|_| CellDispatchError::Runtime(RuntimeError::Closed))?;
                if now >= deadline {
                    return Err(CellDispatchError::Runtime(RuntimeError::DeadlineExceeded));
                }
                // Only repeat the read, within its original maintenance budget.
                // Retrying the whole turn would publish another source claim.
                shared
                    .domain
                    .sleep_until(
                        now.saturating_add(shared.limits.retry_interval_ms)
                            .min(deadline),
                    )
                    .map_err(|_| CellDispatchError::Runtime(RuntimeError::Closed))?
                    .await;
            }
            result => return result,
        }
    }
}
