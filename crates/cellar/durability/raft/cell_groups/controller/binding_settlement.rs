// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Own target reservation settlement through acknowledgement or late apply.
use super::*;
use crate::raft::cell_groups::{
    BindingTargetProof, CellDispatchError, CellExecutionAuthority, CellGroupDispatcher,
    CellSqlOptions,
};
use crate::raft::execution::{binding_seal, BindingSettlement, CommandAttempt};
use crate::raft::host_sql::cell_groups::{
    CellSqlBindingReconciliation, CellSqlBindingSettlement, CellSqlSubmission,
};
use crate::raft::receipts::BindingReservationDecision;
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
    pub settlement: BindingSettlement,
    pub original: binding_seal::Request,
    pub deadline: u64,
    pub reply: oneshot::Sender<Result<BindingTargetProof, CellDispatchError>>,
    pub retention: admission::Retention,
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
            original,
            deadline,
            reply,
            retention,
        } = self;
        let cell = authority.cell().version.history.clone();
        let route = authority.route().clone();
        let kind = observation_kind(settlement.decision);
        let mut unresolved = false;
        let result = async {
            if reply.is_closed() || expired(shared, deadline)? {
                return Err(CellDispatchError::Runtime(RuntimeError::DeadlineExceeded));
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
            dispatcher
                .observe_binding_target(
                    &runtime,
                    &sql,
                    options,
                    &cell,
                    (&route, deadline),
                    (&original, kind),
                )
                .await?
                .ok_or(CellDispatchError::Runtime(RuntimeError::NotReady))
        }
        .await;
        if unresolved {
            let failure = match result {
                Err(CellDispatchError::Runtime(error)) => CellGroupControllerError::Runtime(error),
                Err(CellDispatchError::Execution(error)) => {
                    CellGroupControllerError::Apply(Arc::new(error))
                }
                Err(CellDispatchError::Invalid(reason)) => {
                    CellGroupControllerError::Invalid(reason)
                }
                _ => CellGroupControllerError::Invalid("unresolved binding settlement producer"),
            };
            let _ = reply.send(Err(CellDispatchError::Runtime(
                RuntimeError::GroupQuarantined,
            )));
            requests::Completed::BindingSettlement(Box::new(Unresolved {
                group: route.history,
                failure,
                _retention: retention,
            }))
        } else {
            let _ = reply.send(result);
            requests::Completed::Query
        }
    }
}

fn expired(shared: &Shared, deadline: u64) -> Result<bool, CellDispatchError> {
    Ok(shared
        .domain
        .mono_ms()
        .map_err(|_| CellDispatchError::Runtime(RuntimeError::Closed))?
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
    settlement: BindingSettlement,
    deadline: u64,
    reply: &oneshot::Sender<Result<BindingTargetProof, CellDispatchError>>,
    unresolved: &mut bool,
) -> Result<(), CellDispatchError> {
    let cell: CellHistory = authority.cell().version.history.clone();
    let route = authority.route().clone();
    let proposal = attempt.proposal;
    let kind = observation_kind(settlement.decision);
    let prepared = match sql
        .stage_binding_settlement(options, authority, attempt, settlement, deadline)
        .await
    {
        Ok(CellSqlBindingSettlement::Observed(result)) => {
            return check_observation(kind, result.result())
        }
        Ok(CellSqlBindingSettlement::Prepared(prepared)) => prepared,
        Err(error) if error.unresolved => {
            *unresolved = true;
            sql.resume(cell.clone(), proposal)
                .await
                .map_err(CellDispatchError::Execution)?
        }
        Err(error) => return Err(CellDispatchError::Execution(error.error)),
    };
    *unresolved = true;
    sql.mark_submitted(cell.clone(), proposal)
        .await
        .map_err(CellDispatchError::Execution)?;
    loop {
        if reply.is_closed() || expired(shared, deadline)? {
            if let Some(rejected) = prepared
                .cancel_before_submission()
                .map_err(CellDispatchError::Runtime)?
            {
                sql.reject(cell, rejected)
                    .await
                    .map_err(CellDispatchError::Execution)?;
                *unresolved = false;
                return Err(CellDispatchError::Runtime(RuntimeError::DeadlineExceeded));
            }
            break;
        }
        match prepared.submit(runtime).await {
            Ok(CellSqlSubmission::Rejected(rejected)) => {
                sql.reject(cell, rejected)
                    .await
                    .map_err(CellDispatchError::Execution)?;
                *unresolved = false;
                return Err(CellDispatchError::Execution(ExecutionError::Refused(
                    CommandFailure::Unavailable,
                )));
            }
            Ok(CellSqlSubmission::Accepted(_))
            | Err(RuntimeError::NotLeader | RuntimeError::StaleCompletion) => break,
            Err(RuntimeError::NotReady | RuntimeError::Overloaded) => {
                let expiry = shared
                    .domain
                    .sleep_until(deadline)
                    .map_err(|_| CellDispatchError::Runtime(RuntimeError::Closed))?;
                crate::asyncrt::select! {
                    changed = progress.changed() => changed.map_err(|_| CellDispatchError::Runtime(RuntimeError::Closed))?,
                    _ = expiry => (),
                }
            }
            Err(error) => return Err(CellDispatchError::Runtime(error)),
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
                match sql.finish_binding_settlement(authority).await {
                    Ok(result) => {
                        *unresolved = false;
                        return check_observation(kind, result.result());
                    }
                    Err(ExecutionError::Busy | ExecutionError::Uncertain) => (),
                    Err(error) => return Err(CellDispatchError::Execution(error)),
                }
            }
        }
        let observed = runtime
            .reconciliation_authority(route.history, cell.clone())
            .await;
        match observed {
            Ok(authority) if authority.route() == &route => {
                match sql.reconcile_binding_settlement(proposal, authority).await {
                    Ok(CellSqlBindingReconciliation::Observed(result)) => {
                        *unresolved = false;
                        return check_observation(kind, result.result());
                    }
                    Ok(CellSqlBindingReconciliation::Excluded) => {
                        *unresolved = false;
                        return Err(CellDispatchError::Execution(ExecutionError::Refused(
                            CommandFailure::Unavailable,
                        )));
                    }
                    Ok(CellSqlBindingReconciliation::Pending)
                    | Err(ExecutionError::Busy | ExecutionError::Uncertain) => (),
                    Err(error) => return Err(CellDispatchError::Execution(error)),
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
            Err(error) => return Err(CellDispatchError::Runtime(error)),
        }
        progress
            .changed()
            .await
            .map_err(|_| CellDispatchError::Runtime(RuntimeError::Closed))?;
    }
}

fn observation_kind(decision: BindingReservationDecision) -> binding_seal::TargetRead {
    match decision {
        BindingReservationDecision::Armed => binding_seal::TargetRead::RetireReservation,
        BindingReservationDecision::AbortedBeforeArm => binding_seal::TargetRead::Abort,
    }
}

fn check_observation(
    kind: binding_seal::TargetRead,
    observed: &[u8],
) -> Result<(), CellDispatchError> {
    if !kind.accepts_observation(observed) {
        return Err(CellDispatchError::Invalid("binding settlement proof"));
    }
    Ok(())
}
