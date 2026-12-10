// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Sockets of a shared-group invocation. The invocation owns each transport:
//! every operation is owned I/O of its command, and an operation that sends
//! starts only after the source proof of the invocation's preceding writes.
//! The command closes the transport when it ends, also when it fails or its
//! fence changes, so no socket carries over to another invocation or leader.
//!
//! The owner needs only an opened byte transport behind a socket ID, which
//! `host_tcp` keeps. This increment opens TCP and TLS dials; see
//! `docs/design/multi-raft/cell-groups/auxiliary-apis.md#increment-4-tcp-sockets`
//! for the provider stream that can sit behind the same `Socket`.

use super::*;
use crate::application::consensus::CommandFailure;
use crate::raft::hosting::RuntimeError;
use std::time::Duration;

/// Closes one socket when the command of the invocation that opened it ends.
struct Owned {
    service: Arc<host::TcpService>,
    id: u64,
}

impl Drop for Owned {
    fn drop(&mut self) {
        host::free_in(&self.service, self.id);
    }
}

/// Give the current invocation socket `id` and run its opening as owned I/O.
/// The opening sends, so it follows the source proof.
pub(super) fn open(
    context: &Context,
    service: &Arc<host::TcpService>,
    id: u64,
    operation: BoxFuture<'static, std::result::Result<host::SocketInfo, String>>,
) -> Result<Opening> {
    own(context, service, id)?;
    let opening = dispatch(context, true, CancellationToken::new(), async move {
        operation.await.map_err(anyhow::Error::msg)
    })?;
    Ok(async move {
        opening
            .await
            .map_err(|error| error.to_string())?
            .map_err(|error| error.to_string())
    }
    .boxed()
    .shared())
}

pub(super) fn own(context: &Context, service: &Arc<host::TcpService>, id: u64) -> Result<()> {
    let authority = context
        .raft_storage
        .as_ref()
        .ok_or(CommandFailure::UnsupportedCapability)?;
    crate::storage::own_raft_resource(
        authority,
        Box::new(Owned {
            service: service.clone(),
            id,
        }),
    )
}

/// One socket operation as owned I/O of the invocation. A send keeps its call
/// order and runs even if its answer is dropped, as on Fleet. A read whose
/// answer is dropped ends, so it cannot keep the command open.
pub(super) fn schedule<T: Send + 'static>(
    context: &Context,
    state: Arc<State>,
    send: bool,
    future: impl std::future::Future<Output = Result<T>> + Send + 'static,
) -> HandlerFuture<T> {
    let abandoned = CancellationToken::new();
    let call = match dispatch(context, send, abandoned.clone(), future) {
        Ok(call) => call,
        Err(error) => return ready(error),
    };
    let abandon = (!send).then(|| abandoned.drop_guard());
    let context = context.clone();
    Box::pin(async move {
        let _abandon = abandon;
        state.check(&context)?;
        let result = call.await??;
        state.check(&context)?;
        Ok(result)
    })
}

/// Schedule `future` after the invocation's source proof, within its original
/// deadline. Sends need a proven checkpoint of the preceding writes; reads may
/// reuse an unchanged proof.
pub(in crate::application) fn dispatch<T: Send + 'static>(
    context: &Context,
    send: bool,
    abandoned: CancellationToken,
    future: impl std::future::Future<Output = Result<T>> + Send + 'static,
) -> Result<HandlerFuture<Result<T>>> {
    context.check_binding_turn()?;
    let dispatch =
        crate::storage::capture_raft_dispatch()?.ok_or(CommandFailure::UnsupportedCapability)?;
    // An open Storage transaction cannot wait for its own source proof.
    dispatch.binding_source()?;
    let action = move |remaining: Duration| async move {
        crate::asyncrt::select_biased! { "an abandoned read ends before it takes bytes";
            _ = abandoned.cancelled() => Err(anyhow!("invocation transport operation was cancelled")),
            result = crate::asyncrt::timeout(remaining, future) => {
                result.map_err(|_| RuntimeError::DeadlineExceeded)?
            },
        }
    };
    let call = if send {
        dispatch.try_schedule_effect(action)?
    } else {
        dispatch.schedule_read(action)
    };
    Ok(call.future)
}
