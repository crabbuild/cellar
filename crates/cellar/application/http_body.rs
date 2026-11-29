// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Bounded HTTP body reads owned by the original shared-group invocation.

use crate::application::{consensus, Context};
use crate::engine_api::{HttpChunkStream, HttpResponse};
use anyhow::{anyhow, Result};
use futures_util::StreamExt;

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
            }, Some(limit))) => result.map_err(|_| consensus::RuntimeError::DeadlineExceeded)?,
        }
    });
    let _lifetime = lifetime;
    let response = call.future.await??;
    context.check_binding_turn()?;
    Ok(response.body)
}

pub(in crate::application) async fn buffer(
    mut response: HttpResponse,
    limit: Option<usize>,
) -> Result<HttpResponse> {
    let Some(limit) = limit else {
        return Ok(response);
    };
    anyhow::ensure!(
        response.websocket.is_none(),
        consensus::CommandFailure::UnsupportedCapability
    );
    let headers = response
        .headers
        .iter()
        .try_fold(0usize, |bytes, (name, value)| {
            bytes
                .checked_add(name.len())
                .and_then(|n| n.checked_add(value.len()))
        })
        .ok_or(consensus::CommandFailure::Overloaded)?;
    let maximum = limit
        .checked_sub(headers)
        .and_then(|n| n.checked_sub(64))
        .ok_or(consensus::CommandFailure::Overloaded)?;
    anyhow::ensure!(
        response.body.len() <= maximum,
        consensus::CommandFailure::Overloaded
    );
    if let Some(mut stream) = response.stream.take() {
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(anyhow::Error::msg)?;
            anyhow::ensure!(
                chunk.len() <= maximum - response.body.len(),
                consensus::CommandFailure::Overloaded
            );
            response.body.extend_from_slice(&chunk);
        }
    }
    Ok(response)
}
