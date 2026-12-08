// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Bounded HTTP body reads owned by the original shared-group invocation.

use super::buffer::{buffer, collect};
use crate::application::{consensus, Context};
use crate::engine_api::{HttpChunkStream, HttpResponse, RequestBody};
use crate::raft_hosting;
use anyhow::{anyhow, Result};

pub(super) async fn read(
    context: &Context,
    stream: HttpChunkStream,
    headers: Vec<(String, String)>,
) -> Result<Vec<u8>> {
    context.check_binding_turn()?;
    let dispatch = crate::storage::capture_raft_dispatch()?
        .ok_or(consensus::CommandFailure::UnsupportedCapability)?;
    let limit = dispatch.result_limit()?;
    let (lifetime, cancelled) = tokio::sync::oneshot::channel::<()>();
    // Moving the stream into the owned task keeps it out of the SQLite turn.
    // The original source proof, current authority and absolute deadline gate
    // every poll. A dropped reader cancels I/O; the SQL owner still joins it.
    let call = dispatch.schedule_read(move |remaining| async move {
        crate::asyncrt::select_biased! { "a dropped body reader prevents further stream polls";
            _ = cancelled => Err(anyhow!("HTTP body reader cancelled")),
            result = crate::asyncrt::timeout(remaining, buffer(HttpResponse {
                status: 200,
                body: Vec::new(),
                headers,
                stream: Some(stream),
                websocket: None,
                write_position: None,
                observed_position: None,
            }, Some(limit))) => result.map_err(|_| raft_hosting::RuntimeError::DeadlineExceeded)?,
        }
    });
    let _lifetime = lifetime;
    let response = call.future.await??;
    context.check_binding_turn()?;
    Ok(response.body)
}

/// Read an owned request body stream inside the shared invocation, with its
/// writer held and before the call's source proof, so the proof covers every
/// write its producer made. The body is bounded by `limit` (`Overloaded`) and
/// by the original deadline (`DeadlineExceeded`). Byte bodies pass through.
pub(in crate::application) async fn materialize(
    context: &Context,
    body: RequestBody,
    limit: usize,
) -> Result<RequestBody> {
    let RequestBody::Stream(id) = body else {
        return Ok(body);
    };
    context.check_binding_turn()?;
    let remaining = crate::storage::capture_raft_dispatch()?
        .ok_or(consensus::CommandFailure::UnsupportedCapability)?
        .remaining_timeout()?;
    materialize_stream(context, id, limit, remaining).await
}

pub(in crate::application) async fn materialize_stream(
    context: &Context,
    id: u64,
    limit: usize,
    remaining: std::time::Duration,
) -> Result<RequestBody> {
    let stream = context
        .io
        .transfer_body_stream(id)
        .ok_or_else(|| anyhow!("fetch: body stream is not owned"))?
        .take_stream(id)
        .map_err(anyhow::Error::msg)?;
    let bytes = crate::asyncrt::timeout(remaining, collect(stream, Vec::new(), limit))
        .await
        .map_err(|_| raft_hosting::RuntimeError::DeadlineExceeded)??;
    context.check_binding_turn()?;
    Ok(RequestBody::Bytes(bytes.into()))
}

/// Drain a shared fetch handler's streamed response into its command receipt.
/// No byte leaves before that receipt. The body must fit the result bound
/// (`Overloaded`) and finish by the invocation's original deadline
/// (`DeadlineExceeded`); either failure fails the invocation, as a buffered
/// response over the bound already does.
pub(crate) async fn drain_receipt(response: HttpResponse, limit: usize) -> Result<HttpResponse> {
    if response.stream.is_none() {
        return Ok(response);
    }
    let remaining = crate::storage::capture_raft_dispatch()?
        .ok_or(consensus::CommandFailure::UnsupportedCapability)?
        .remaining_timeout()?;
    crate::asyncrt::timeout(remaining, buffer(response, Some(limit)))
        .await
        .map_err(|_| raft_hosting::RuntimeError::DeadlineExceeded)?
}
