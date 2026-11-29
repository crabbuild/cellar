// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Quorum/S3 source proof and bounded external I/O under the original turn.
use super::*;
use futures_util::StreamExt;
use std::time::Duration;

pub(super) fn request(
    context: &Context,
    method: &str,
    url: &str,
    headers: &[(String, String)],
    body: Option<&RequestBody>,
    route_bytes: usize,
) -> Result<()> {
    if context.raft_storage.is_none() {
        return Ok(());
    }
    let dispatch = crate::storage::capture_raft_dispatch()?
        .ok_or(consensus::CommandFailure::UnsupportedCapability)?;
    let mut bytes = route_bytes
        .checked_add(url.len())
        .and_then(|bytes| bytes.checked_add(method.len()))
        .ok_or(consensus::CommandFailure::Overloaded)?;
    for (name, value) in headers {
        bytes = bytes
            .checked_add(name.len())
            .and_then(|n| n.checked_add(value.len()))
            .ok_or(consensus::CommandFailure::Overloaded)?;
    }
    match body {
        None => (),
        Some(RequestBody::Bytes(body)) => {
            bytes = bytes
                .checked_add(body.len())
                .ok_or(consensus::CommandFailure::Overloaded)?
        }
        Some(RequestBody::Stream(_)) => {
            anyhow::bail!(consensus::CommandFailure::UnsupportedCapability)
        }
    }
    anyhow::ensure!(
        bytes <= dispatch.checkpoint_limit()?,
        consensus::CommandFailure::Overloaded
    );
    Ok(())
}

pub(super) fn rpc_request(
    context: &Context,
    operation: &crate::WorkerRpcOperation,
    route_bytes: usize,
) -> Result<()> {
    if context.raft_storage.is_none() {
        return Ok(());
    }
    let dispatch = crate::storage::capture_raft_dispatch()?
        .ok_or(consensus::CommandFailure::UnsupportedCapability)?;
    let (path, arguments) = match operation {
        crate::WorkerRpcOperation::Get { path } => (path, 0),
        crate::WorkerRpcOperation::Call { path, args } => (path, args.len()),
    };
    // Charge a length marker even for empty path components. The original
    // source bound covers the complete owned call before its first I/O poll.
    let bytes = path.iter().try_fold(
        route_bytes
            .checked_add(arguments)
            .ok_or(consensus::CommandFailure::Overloaded)?,
        |bytes, name| {
            bytes
                .checked_add(8)
                .and_then(|bytes| bytes.checked_add(name.len()))
                .ok_or(consensus::CommandFailure::Overloaded)
        },
    )?;
    anyhow::ensure!(
        bytes <= dispatch.checkpoint_limit()?,
        consensus::CommandFailure::Overloaded
    );
    Ok(())
}

pub(super) fn call<T, F, Fut>(context: &Context, action: F) -> HandlerFuture<T>
where
    T: Send + 'static,
    F: FnOnce(Option<usize>) -> Fut + Send + 'static,
    Fut: Future<Output = Result<T>> + Send + 'static,
{
    let admitted = (|| {
        context.check_binding_turn()?;
        if context.raft_storage.is_none() {
            return Ok(None);
        }
        let dispatch = crate::storage::capture_raft_dispatch()?
            .ok_or(consensus::CommandFailure::UnsupportedCapability)?;
        let limit = dispatch.result_limit()?;
        // Reject a nested SQL transaction before scheduling or polling I/O.
        dispatch.binding_source()?;
        Ok::<_, anyhow::Error>(Some((dispatch, limit)))
    })();
    let context = context.clone();
    match admitted {
        Err(error) => Box::pin(async move { Err(error) }),
        Ok(None) => Box::pin(async move {
            let result = action(None).await;
            context.check_turn()?;
            result
        }),
        Ok(Some((dispatch, limit))) => {
            let (lifetime, cancelled) = tokio::sync::oneshot::channel::<()>();
            // The SQL owner commits the source checkpoint at the requested
            // minimum before action is constructed. Every subsequent I/O poll
            // checks the same activation, history, term and original deadline.
            let call = dispatch.schedule_io(move |remaining: Duration| async move {
                crate::asyncrt::select_biased! { "a dropped HTTP/service caller prevents further external polls";
                    _ = cancelled => Err(anyhow!("HTTP/service caller cancelled")),
                    result = crate::asyncrt::timeout(remaining, action(Some(limit))) => result?,
                }
            });
            Box::pin(async move {
                // Also retained by an unpolled future. Drop cancels external
                // I/O, while the SQL owner still joins the proof and task.
                let _lifetime = lifetime;
                call.future.await?
            })
        }
    }
}

pub(super) async fn buffer(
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
