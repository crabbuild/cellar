// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Own receipt-free settlement through acknowledgement or late apply.
use super::*;
use crate::raft::cell_groups::{
    BindingTargetProof, CellDispatchError, CellExecutionAuthority, CellGroupDispatcher,
    CellSqlOptions, DispatchFailure, DispatchFault,
};
use crate::raft::execution::{
    binding_seal, CommandAttempt, ReceiptSettlement, ReceiptSettlementWork,
};
use crate::raft::host_sql::cell_groups::{
    CellSqlReceiptReconciliation, CellSqlReceiptSettlement, CellSqlSubmission,
};
use crate::raft::receipts::{
    BindingReservationDecision, BindingSettlementOutcome, StagedInvocationExpiry,
};
use cellar_logic::{
    cell_group::{CellHistory, GroupHistory},
    consensus::CommandFailure,
};
use tokio::sync::{oneshot, watch};

pub(super) struct Request {
    pub dispatcher: CellGroupDispatcher,
    pub options: CellSqlOptions,
    pub authority: CellExecutionAuthority,
    pub attempt: CommandAttempt,
    pub settlement: ReceiptSettlement,
    pub deadline: u64,
    pub reply: Reply,
    pub retention: admission::Retention,
}

pub(super) enum Reply {
    Binding {
        original: binding_seal::Request,
        reply: oneshot::Sender<Result<BindingTargetProof, CellDispatchError>>,
    },
    Invocation(oneshot::Sender<Result<(), CellDispatchError>>),
}

impl Reply {
    fn is_closed(&self) -> bool {
        match self {
            Self::Binding { reply, .. } => reply.is_closed(),
            Self::Invocation(reply) => reply.is_closed(),
        }
    }

    fn send(self, result: Result<Option<BindingTargetProof>, CellDispatchError>) {
        match self {
            Self::Binding { reply, .. } => {
                let _ = reply.send(result.and_then(|proof| {
                    proof.ok_or(CellDispatchError::Invalid(
                        "binding settlement proof missing",
                    ))
                }));
            }
            Self::Invocation(reply) => {
                let _ = reply.send(result.map(drop));
            }
        }
    }
}

pub(super) async fn expire_invocation(
    shared: &Shared,
    dispatcher: &CellGroupDispatcher,
    mut options: CellSqlOptions,
    discovered: &CellExecutionAuthority,
    staged: StagedInvocationExpiry,
    deadline: u64,
) -> Result<(), CellDispatchError> {
    let cell = discovered.cell().version.history.clone();
    let route = discovered.route();
    let work = shared
        .registration()
        .map_err(CellDispatchError::runtime)?
        .work
        .take();
    let turn = shared
        .binding_turns
        .acquire(&cell)
        .map_err(CellDispatchError::runtime)?;
    let authority = shared
        .runtime
        .independent_cell_authority(route.history, cell.clone())
        .await
        .map_err(CellDispatchError::runtime)?;
    if authority.route() != route
        || authority.term() != discovered.term()
        || expired(shared, deadline)?
    {
        return Err(CellDispatchError::runtime(RuntimeError::NotReady));
    }
    let option_bytes =
        super::commands::option_bytes(&mut options).map_err(CellDispatchError::runtime)?;
    let permit = option_bytes
        .checked_add(4096)
        .and_then(|bytes| shared.commands.acquire(bytes))
        .ok_or(CellDispatchError::runtime(RuntimeError::Overloaded))?;
    use rand::RngCore as _;
    let mut rng = crate::asyncrt::rng("invocation-receipt-settlement");
    let mut proposal = [0; 16];
    let mut preview = [0; 16];
    let mut random = [0; 32];
    rng.fill_bytes(&mut proposal);
    rng.fill_bytes(&mut preview);
    rng.fill_bytes(&mut random);
    let attempt = CommandAttempt {
        request: staged.original().clone(),
        proposal: cellar_logic::consensus::ProposalId::new(proposal)
            .map_err(|_| CellDispatchError::Invalid("invocation settlement proposal"))?,
        preview: cellar_ltx::generation::ImageId::new(preview)
            .map_err(|_| CellDispatchError::Invalid("invocation settlement image"))?,
        inputs: crate::storage::CommandInputs {
            now_unix_millis: u64::try_from(crate::asyncrt::wall_ms())
                .map_err(|_| CellDispatchError::Invalid("invocation settlement clock"))?,
            random,
        },
    };
    let settlement = ReceiptSettlement {
        target_history: crate::raft::cell_groups::cell_image_history_digest(&cell),
        target_term: authority.term(),
        work: ReceiptSettlementWork::Invocation(staged),
    };
    let (reply, receiver) = oneshot::channel();
    shared
        .requests
        .try_send(requests::Request::ReceiptSettlement(Box::new(Request {
            dispatcher: dispatcher.clone(),
            options,
            authority,
            attempt,
            settlement,
            deadline,
            reply: Reply::Invocation(reply),
            retention: admission::Retention {
                _permit: permit,
                _work: work,
                _callback: None,
                binding_turn: Some(turn),
            },
        })))
        .map_err(|error| {
            CellDispatchError::runtime(match error {
                tokio::sync::mpsc::error::TrySendError::Closed(_) => RuntimeError::Closed,
                tokio::sync::mpsc::error::TrySendError::Full(_) => RuntimeError::Overloaded,
            })
        })?;
    tokio::pin!(receiver);
    loop {
        if shared.closing.load(std::sync::atomic::Ordering::Acquire) {
            return Err(CellDispatchError::runtime(RuntimeError::Closed));
        }
        let now = shared
            .domain
            .mono_ms()
            .map_err(|_| CellDispatchError::runtime(RuntimeError::Closed))?;
        if now >= deadline {
            return Err(CellDispatchError::runtime(RuntimeError::DeadlineExceeded));
        }
        // Shutdown joins effects before retiring the controller's SQL producers.
        // Dropping this waiter leaves the admitted proposal owned by the controller.
        let timer = shared
            .domain
            .sleep_until(now.saturating_add(100).min(deadline))
            .map_err(|_| CellDispatchError::runtime(RuntimeError::Closed))?;
        crate::asyncrt::select_biased! {
            "invocation settlement effect deadline and shutdown";
            _ = timer => (),
            result = &mut receiver => return result.map_err(|_| CellDispatchError::runtime(RuntimeError::Closed))?,
        }
    }
}

pub(super) struct Unresolved {
    pub group: GroupHistory,
    pub failure: CellGroupControllerError,
    _retention: admission::Retention,
}

impl Request {
    pub(super) async fn drive(
        self,
        runtime: CellGroupRuntime,
        sql: CellGroupSqlPool,
        shared: &Shared,
        mut progress: watch::Receiver<()>,
    ) -> requests::Completed {
        let Self {
            dispatcher,
            options,
            authority,
            attempt,
            settlement,
            deadline,
            reply,
            retention,
        } = self;
        let cell = authority.cell().version.history.clone();
        let route = authority.route().clone();
        let work = settlement.work.clone();
        let mut unresolved = false;
        let result = async {
            if reply.is_closed() || expired(shared, deadline)? {
                return Err(CellDispatchError::runtime(RuntimeError::DeadlineExceeded));
            }
            settle(
                &runtime,
                &sql,
                shared,
                &mut progress,
                options.clone(),
                authority,
                attempt,
                settlement,
                deadline,
                &reply,
                &mut unresolved,
            )
            .await?;
            match (&reply, work) {
                (
                    Reply::Binding { original, .. },
                    ReceiptSettlementWork::Binding { decision, .. },
                ) => dispatcher
                    .observe_binding_target(
                        &runtime,
                        &sql,
                        options,
                        &cell,
                        (&route, deadline),
                        (original, observation_kind(decision)),
                    )
                    .await?
                    .map(Some)
                    .ok_or(CellDispatchError::runtime(RuntimeError::NotReady)),
                (Reply::Invocation(_), ReceiptSettlementWork::Invocation(staged)) => {
                    dispatcher
                        .prove_invocation_expiry(
                            &runtime,
                            &sql,
                            options,
                            &cell,
                            (&route, deadline),
                            staged,
                        )
                        .await?;
                    Ok(None)
                }
                _ => Err(CellDispatchError::Invalid("receipt settlement output kind")),
            }
        }
        .await;
        if unresolved {
            let failure = match result {
                Err(CellDispatchError::Failed(DispatchFailure(DispatchFault::Runtime(error)))) => {
                    CellGroupControllerError::Runtime(error)
                }
                Err(CellDispatchError::Failed(DispatchFailure(DispatchFault::Execution(
                    error,
                )))) => CellGroupControllerError::Apply(Arc::new(error)),
                Err(CellDispatchError::Invalid(reason)) => {
                    CellGroupControllerError::Invalid(reason)
                }
                _ => CellGroupControllerError::Invalid("unresolved binding settlement producer"),
            };
            reply.send(Err(CellDispatchError::runtime(
                RuntimeError::GroupQuarantined,
            )));
            requests::Completed::ReceiptSettlement(Box::new(Unresolved {
                group: route.history,
                failure,
                _retention: retention,
            }))
        } else {
            reply.send(result);
            requests::Completed::Settled
        }
    }
}

fn expired(shared: &Shared, deadline: u64) -> Result<bool, CellDispatchError> {
    Ok(shared
        .domain
        .mono_ms()
        .map_err(|_| CellDispatchError::runtime(RuntimeError::Closed))?
        >= deadline)
}

#[expect(
    clippy::too_many_arguments,
    reason = "the owning turn retains the exact authority, proposal and response deadline"
)]
async fn settle(
    runtime: &CellGroupRuntime,
    sql: &CellGroupSqlPool,
    shared: &Shared,
    progress: &mut watch::Receiver<()>,
    options: CellSqlOptions,
    authority: CellExecutionAuthority,
    attempt: CommandAttempt,
    settlement: ReceiptSettlement,
    deadline: u64,
    reply: &Reply,
    unresolved: &mut bool,
) -> Result<(), CellDispatchError> {
    let cell: CellHistory = authority.cell().version.history.clone();
    let route = authority.route().clone();
    let proposal = attempt.proposal;
    let work = settlement.work.clone();
    let prepared = match sql
        .stage_receipt_settlement(options, authority, attempt, settlement, deadline)
        .await
    {
        Ok(CellSqlReceiptSettlement::Observed(result)) => {
            return check_observation(&work, result.result())
        }
        Ok(CellSqlReceiptSettlement::Prepared(prepared)) => prepared,
        Err(error) if error.unresolved => {
            *unresolved = true;
            sql.resume(cell.clone(), proposal)
                .await
                .map_err(CellDispatchError::execution)?
        }
        Err(error) => return Err(CellDispatchError::execution(error.error)),
    };
    *unresolved = true;
    sql.mark_submitted(cell.clone(), proposal)
        .await
        .map_err(CellDispatchError::execution)?;
    loop {
        if reply.is_closed() || expired(shared, deadline)? {
            if let Some(rejected) = prepared
                .cancel_before_submission()
                .map_err(CellDispatchError::runtime)?
            {
                sql.reject(cell, rejected)
                    .await
                    .map_err(CellDispatchError::execution)?;
                *unresolved = false;
                return Err(CellDispatchError::runtime(RuntimeError::DeadlineExceeded));
            }
            break;
        }
        match prepared.submit(runtime).await {
            Ok(CellSqlSubmission::Rejected(rejected)) => {
                sql.reject(cell, rejected)
                    .await
                    .map_err(CellDispatchError::execution)?;
                *unresolved = false;
                return Err(CellDispatchError::execution(ExecutionError::Refused(
                    CommandFailure::Unavailable,
                )));
            }
            Ok(CellSqlSubmission::Accepted(_))
            | Err(RuntimeError::NotLeader | RuntimeError::StaleCompletion) => break,
            Err(RuntimeError::NotReady | RuntimeError::Overloaded) => {
                let expiry = shared
                    .domain
                    .sleep_until(deadline)
                    .map_err(|_| CellDispatchError::runtime(RuntimeError::Closed))?;
                crate::asyncrt::select! {
                    changed = progress.changed() => changed.map_err(|_| CellDispatchError::runtime(RuntimeError::Closed))?,
                    _ = expiry => (),
                }
            }
            Err(error) => return Err(CellDispatchError::runtime(error)),
        }
    }

    // A response failure cannot retire the target writer. Observe exact apply
    // or a newer applied exclusion while retaining the same proposed bytes.
    loop {
        if let Ok(authority) = runtime
            .execution_authority(route.history, cell.clone())
            .await
        {
            if authority.route() == &route
                && authority.term() == prepared.term()
                && authority.check_committed_entry(prepared.bytes()).is_ok()
            {
                match sql.finish_receipt_settlement(authority).await {
                    Ok(result) => {
                        *unresolved = false;
                        return check_observation(&work, result.result());
                    }
                    Err(ExecutionError::Busy | ExecutionError::Uncertain) => (),
                    Err(error) => return Err(CellDispatchError::execution(error)),
                }
            }
        }
        let observed = runtime
            .reconciliation_authority(route.history, cell.clone())
            .await;
        match observed {
            Ok(authority) if authority.route() == &route => {
                match sql.reconcile_receipt_settlement(proposal, authority).await {
                    Ok(CellSqlReceiptReconciliation::Observed(result)) => {
                        *unresolved = false;
                        return check_observation(&work, result.result());
                    }
                    Ok(CellSqlReceiptReconciliation::Excluded) => {
                        *unresolved = false;
                        return Err(CellDispatchError::execution(ExecutionError::Refused(
                            CommandFailure::Unavailable,
                        )));
                    }
                    Ok(CellSqlReceiptReconciliation::Pending)
                    | Err(ExecutionError::Busy | ExecutionError::Uncertain) => (),
                    Err(error) => return Err(CellDispatchError::execution(error)),
                }
            }
            Ok(_) => {
                return Err(CellDispatchError::Invalid(
                    "binding settlement reconciliation route",
                ))
            }
            Err(
                RuntimeError::NotLeader
                | RuntimeError::NotReady
                | RuntimeError::StaleCompletion
                | RuntimeError::Overloaded,
            ) => (),
            Err(error) => return Err(CellDispatchError::runtime(error)),
        }
        progress
            .changed()
            .await
            .map_err(|_| CellDispatchError::runtime(RuntimeError::Closed))?;
    }
}

fn observation_kind(decision: BindingReservationDecision) -> binding_seal::TargetRead {
    match decision {
        BindingReservationDecision::Armed => binding_seal::TargetRead::RetireReservation,
        BindingReservationDecision::AbortedBeforeArm => binding_seal::TargetRead::Abort,
    }
}

fn check_observation(
    work: &ReceiptSettlementWork,
    observed: &[u8],
) -> Result<(), CellDispatchError> {
    let matches = match work {
        ReceiptSettlementWork::Binding { decision, .. } => {
            observation_kind(*decision).accepts_observation(observed)
        }
        ReceiptSettlementWork::Invocation(_) => {
            BindingSettlementOutcome::accepts_invocation(observed)
        }
    };
    if !matches {
        return Err(CellDispatchError::Invalid("binding settlement proof"));
    }
    Ok(())
}
