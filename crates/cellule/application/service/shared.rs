// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Quorum/S3 source proof and bounded external I/O under the original turn.
use super::*;
use cellule_native::web::{AbortReason, AbortSignal};
use std::time::Duration;

pub(in crate::application) fn request(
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
    let budget = body_budget(context, method, url, headers, route_bytes)?;
    let body = match body {
        None => 0,
        Some(RequestBody::Bytes(body)) => body.len(),
        // Callers that send bodies materialize an owned stream first.
        Some(RequestBody::Stream(_)) => {
            anyhow::bail!(consensus::CommandFailure::UnsupportedCapability)
        }
    };
    anyhow::ensure!(body <= budget, consensus::CommandFailure::Overloaded);
    Ok(())
}

/// The body bytes a shared request may carry: the source checkpoint bound,
/// less the route, method, URL and headers that the same checkpoint holds.
pub(in crate::application) fn body_budget(
    context: &Context,
    method: &str,
    url: &str,
    headers: &[(String, String)],
    route_bytes: usize,
) -> Result<usize> {
    anyhow::ensure!(
        context.raft_storage.is_some(),
        consensus::CommandFailure::UnsupportedCapability
    );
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
    dispatch
        .checkpoint_limit()?
        .checked_sub(bytes)
        .ok_or_else(|| consensus::CommandFailure::Overloaded.into())
}

pub(in crate::application) fn rpc_request(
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

/// Resolve with the caller's abort reason; never without a signal.
async fn aborted(signal: Option<AbortSignal>) -> AbortReason {
    match signal {
        Some(signal) => signal.cancelled().await,
        None => std::future::pending().await,
    }
}

/// Run `action` as owned I/O of a shared invocation, or directly on Fleet.
/// A shared call also observes `signal`: its writer may be parked, and then
/// only the owned task, not the caller, can see the abort and end the call.
pub(in crate::application) fn call<T, F, Fut>(
    context: &Context,
    signal: Option<&AbortSignal>,
    action: F,
) -> HandlerFuture<T>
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
            let signal = signal.cloned();
            // The SQL owner commits the source checkpoint at the requested
            // minimum before action is constructed. Every subsequent I/O poll
            // checks the same activation, history, term and original deadline.
            let call = dispatch.schedule_io(move |remaining: Duration| async move {
                crate::asyncrt::select_biased! { "a dropped caller or a latched abort prevents further external polls";
                    _ = cancelled => Err(anyhow!("HTTP/service caller cancelled")),
                    reason = aborted(signal) => Err(anyhow::Error::new(reason)),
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
