// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Reads share the node queue and SQL owner, independently of waiters.
use super::admission::Retention;
use super::calls::Delivery;
use super::*;
use crate::raft::cell_groups::{
    CellDispatchError, CellQueryInvocation, CellQueryResponse, CellSqlOptions,
};
use cellar_logic::consensus::ProposalId;
use tokio::sync::oneshot;

pub(super) struct Request {
    invocation: CellQueryInvocation,
    options: CellSqlOptions,
    reply: oneshot::Sender<Delivery<CellQueryResponse, CellDispatchError, Retention>>,
    permit: Arc<Retention>,
}

/// Dropping or expiring the response does not cancel an admitted query callback.
/// Its physical connection and reservation remain owned until the callback exits.
pub struct CellQueryCall {
    inner: calls::Call<ProposalId, CellQueryResponse, CellDispatchError, Retention>,
}

impl CellQueryCall {
    pub async fn response(self) -> Result<CellQueryResponse, Arc<CellDispatchError>> {
        self.inner.response().await
    }
}

impl CellGroupController {
    /// Queue one fresh registered query synchronously. It retains its original
    /// consistency, token and deadline through discovery, read barrier and SQL.
    pub fn query(
        &self,
        invocation: CellQueryInvocation,
        mut options: CellSqlOptions,
    ) -> Result<CellQueryCall, CellDispatchError> {
        let shared = &self.handle.0;
        let (identity, deadline, bytes) = invocation.controller_admission(&shared.domain)?;
        let mut registration = shared.registration().map_err(CellDispatchError::Runtime)?;
        if shared.closing.load(Ordering::Acquire) {
            return Err(CellDispatchError::Runtime(RuntimeError::Closed));
        }
        let bytes = bytes
            .checked_add(commands::option_bytes(&mut options).map_err(CellDispatchError::Runtime)?)
            .ok_or(CellDispatchError::Runtime(RuntimeError::Overloaded))?;
        // Source and child can both retain ordinary admission on this node.
        // The child's exact source proof must enter before it can release either.
        let budget = if invocation.is_binding_source_read() {
            &shared.binding_source_reads
        } else {
            &shared.commands
        };
        let permit = budget
            .acquire(bytes)
            .ok_or(CellDispatchError::Runtime(RuntimeError::Overloaded))?;
        let (reply, receiver) = oneshot::channel();
        shared
            .requests
            .try_send(requests::Request::Query(Box::new(Request {
                invocation,
                options,
                reply,
                permit: Arc::new(Retention {
                    _permit: permit,
                    _work: registration.work.take(),
                    _callback: None,
                    binding_turn: None,
                }),
            })))
            .map_err(|error| {
                CellDispatchError::Runtime(match error {
                    tokio::sync::mpsc::error::TrySendError::Closed(_) => RuntimeError::Closed,
                    tokio::sync::mpsc::error::TrySendError::Full(_) => RuntimeError::Overloaded,
                })
            })?;
        Ok(CellQueryCall {
            inner: calls::Call {
                receiver,
                identity,
                deadline,
                domain: shared.domain.clone(),
                failure: |_, reason| CellDispatchError::Runtime(reason),
            },
        })
    }
}

pub(super) async fn drive(
    request: Request,
    runtime: CellGroupRuntime,
    sql: CellGroupSqlPool,
    shared: Arc<Shared>,
    transport: RaftTransport,
) {
    let Request {
        mut invocation,
        options,
        reply,
        permit,
    } = request;
    let result = super::query_routes::execute(
        &mut invocation,
        &runtime,
        &sql,
        &transport,
        &shared,
        options,
        permit.clone(),
    )
    .await
    .map_err(Arc::new);
    if let Err(error) = &result {
        tracing::debug!(
            target: "cellar::raft::read_refusal",
            phase = "returned",
            ?error,
            "cell read failed"
        );
    }
    let _ = reply.send(Delivery {
        result,
        _permit: permit,
    });
}
