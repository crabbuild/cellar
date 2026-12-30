// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Receipt reads follow selected groups without staging any mutation.
use super::*;
use crate::raft::cell_groups::dispatch::MutationSelectionError;
use crate::raft::cell_groups::{
    CellDispatchError, CellReceiptInvocation, CellReceiptResponse, CellSqlOptions,
};
use cellule_logic::consensus::CommandFailure;

pub(super) async fn execute(
    shared: &Shared,
    mut invocation: CellReceiptInvocation,
    options: CellSqlOptions,
    transport: Option<&RaftTransport>,
) -> Result<CellReceiptResponse, CellDispatchError> {
    let routed = !invocation.is_remote_destination() && transport.is_some();
    invocation.begin_at(&shared.runtime).await?;
    loop {
        let attempt = invocation
            .attempt()
            .ok_or(CellDispatchError::runtime(RuntimeError::NotFound))?;
        let ordinal = usize::from(attempt.ordinal());
        let local = shared
            .groups
            .contains(&attempt.route().history)
            .map_err(CellDispatchError::runtime)?;
        let result = if local {
            let sql = shared
                .sql
                .upgrade()
                .ok_or(CellDispatchError::runtime(RuntimeError::Closed))?;
            invocation
                .execute(&shared.runtime, &sql, options.clone())
                .await
        } else if !routed {
            // Received RPCs always execute locally; they never become routers.
            Err(CellDispatchError::runtime(RuntimeError::NotFound))
        } else if let Some(transport) = transport {
            match invocation.remote_member(&shared.runtime, transport).await {
                Ok(Some(member)) => invocation
                    .execute_remote(transport, member)
                    .await
                    .map(CellReceiptResponse::remote),
                Ok(None) => Err(CellDispatchError::runtime(RuntimeError::NotFound)),
                Err(MutationSelectionError::Retry(_))
                    if ordinal < invocation.maximum_attempts() =>
                {
                    invocation
                        .retry_leader(shared.limits.retry_interval_ms)
                        .await?;
                    continue;
                }
                Err(MutationSelectionError::StalePlacement)
                    if ordinal < invocation.maximum_attempts() =>
                {
                    invocation.refresh().await?;
                    continue;
                }
                Err(error) => return Err(error.into_dispatch()),
            }
        } else {
            Err(CellDispatchError::runtime(RuntimeError::NotFound))
        };
        match result {
            Ok(response) => return Ok(response),
            // A full replica is still the right one, on this node as on a remote
            // leader. Immediate retries would spend every attempt before its
            // admitted work releases capacity.
            Err(error)
                if routed
                    && ordinal < invocation.maximum_attempts()
                    && (error.is_overloaded()
                        || matches!(
                            error.refusal(),
                            Some(CommandFailure::NotLeader { .. } | CommandFailure::Overloaded)
                        )) =>
            {
                invocation
                    .retry_leader(shared.limits.retry_interval_ms)
                    .await?;
            }
            Err(error)
                if routed
                    && ordinal < invocation.maximum_attempts()
                    && super::query_routes::retryable(&error) =>
            {
                invocation.refresh().await?;
            }
            Err(error) => return Err(error),
        }
    }
}
