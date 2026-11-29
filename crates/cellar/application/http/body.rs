// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Bounded HTTP body reads owned by the original shared-group invocation.

use super::buffer::buffer;
use crate::application::{consensus, Context};
use crate::engine_api::{HttpChunkStream, HttpResponse};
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
            }, Some(limit))) => result.map_err(|_| consensus::RuntimeError::DeadlineExceeded)?,
        }
    });
    let _lifetime = lifetime;
    let response = call.future.await??;
    context.check_binding_turn()?;
    Ok(response.body)
}
