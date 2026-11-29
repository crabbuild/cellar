// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Client transports of shared-group WebSocket sessions (increment 1).
//!
//! The connection task owns its claimed session. Each inbound frame or close
//! becomes one ordered framework command for the cell's leader, and released
//! frames arrive through the node-local session owner's bounded queue. A
//! revoked leader term closes the transport with 1012 instead of moving it;
//! the client reconnects through ordinary routing.
use super::websocket::{echo_websocket_close, pump_cell_socket, write_ws_out, CloseInitiator};
use crate::application::consensus::native_websocket::{Event, Request, DELIVERED, OPERATION};
use crate::application::consensus::CommandFailure;
use crate::engine_api::{RpcData, SharedWebSocket};
use crate::ws_registry::{WsIn, WsOut};
use crate::ws_shared::{Claimed, Transport};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// How quickly an idle transport notices that its leader term ended.
const FENCE_POLL: Duration = Duration::from_millis(250);

/// Submits a session's events with one ingress cursor, so consecutive frames
/// reuse the previous receipt's sequence hint.
struct Events {
    scope: String,
    name: Option<String>,
    configuration: [u8; 32],
    session: u64,
    token: [u8; 32],
    cursor: std::sync::Arc<crate::application::consensus::ingress_cursor::Cursor>,
}

impl Events {
    fn new(transport: &Transport) -> Self {
        Self {
            scope: transport.scope.clone(),
            name: transport.name.clone(),
            configuration: transport.configuration,
            session: transport.claimed.key.id,
            token: transport.claimed.token,
            cursor: Default::default(),
        }
    }

    async fn submit(&self, event: Event) -> anyhow::Result<u8> {
        let services = crate::asyncrt::services();
        let now = crate::asyncrt::mono_ms();
        let deadline = now
            .checked_add(services.operation_deadline_ms()?)
            .ok_or(CommandFailure::Unavailable)?;
        let owner = services.raft_lifecycle().application_service()?;
        // Admission charges the frame's own bytes; the bounded copy is released
        // with the reservation when the command completes.
        let charged = match &event {
            Event::Message(WsIn::Text(text)) => bytes::Bytes::copy_from_slice(text.as_bytes()),
            Event::Message(WsIn::Binary(data)) => bytes::Bytes::copy_from_slice(data),
            Event::Close { reason, .. } => bytes::Bytes::copy_from_slice(reason.as_bytes()),
        };
        let admitted = services
            .admit_outbound_rpc(
                &self.scope,
                self.name.as_deref(),
                OPERATION,
                &RpcData::Structured(charged),
            )
            .ok_or_else(|| {
                if services.accepts_work() {
                    CommandFailure::Overloaded
                } else {
                    CommandFailure::Unavailable
                }
            })?;
        let mut call_scope = crate::host_rpc::CallScope::default();
        call_scope.ingress_cursor = Some(self.cursor.clone());
        owner
            .websocket_event(
                admitted,
                call_scope.with_deadline(deadline),
                deadline,
                self.configuration,
                Request {
                    session: self.session,
                    token: self.token,
                    event,
                },
            )
            .await
    }
}

/// Carry one claimed session until either side closes it or its term ends.
pub(super) async fn session_task<S>(
    shared: SharedWebSocket,
    mut socket: fastwebsockets::WebSocket<S>,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let Some(mut transport) = shared.transport else {
        return;
    };
    socket.set_auto_close(false);
    let events = Events::new(&transport);
    let sessions = transport.claimed.sessions();
    let Claimed {
        key, owner, fence, ..
    } = &transport.claimed;
    let (key, owner, fence) = (*key, *owner, fence.clone());
    let revoked = AtomicBool::new(false);
    let (close, writer) = {
        let pump = pump_cell_socket(socket, &mut transport.claimed.frames, true, |data| {
            let (events, sessions, revoked) = (&events, &sessions, &revoked);
            async move {
                if let WsIn::Text(text) = &data {
                    // Matching frames are answered by the owner, as in Fleet,
                    // without an invocation or a replicated write.
                    let at = crate::asyncrt::wall_ms() as f64;
                    if let Some(reply) = sessions.auto_respond(&key, text, at) {
                        sessions.deliver(&key, &owner, vec![WsOut::Text(reply)]);
                        return Ok(());
                    }
                }
                match events.submit(Event::Message(data)).await? {
                    DELIVERED => Ok(()),
                    _ => {
                        revoked.store(true, Ordering::Release);
                        Err(CommandFailure::Unavailable.into())
                    }
                }
            }
        });
        let watcher = async {
            loop {
                crate::asyncrt::sleep(FENCE_POLL).await;
                if !fence.current() {
                    revoked.store(true, Ordering::Release);
                    sessions.close(&key, 1012, "service restart");
                    return;
                }
            }
        };
        let mut pump = std::pin::pin!(pump);
        crate::asyncrt::select! {
            result = &mut pump => result,
            _ = watcher => pump.await,
        }
    };
    if revoked.load(Ordering::Acquire) || !fence.current() {
        // A later term owns this cell; it purges the row, so no callback runs.
        if close.initiator != CloseInitiator::Application {
            let _ = write_ws_out(&writer, WsOut::Close(1012, "service restart".into())).await;
        }
        return;
    }
    let (code, reason, clean) = close.state.clone();
    if let Err(error) = events
        .submit(Event::Close {
            code,
            reason,
            clean,
        })
        .await
    {
        tracing::warn!(target: "cellar::websocket::shared", %error, session = key.id, "shared WebSocket close dispatch failed");
    }
    // Frames released by the close handler follow its proof; forward them
    // before answering the peer's close.
    let mut handler_sent_close = close.initiator == CloseInitiator::Application;
    while let Ok(frame) = transport.claimed.frames.try_recv() {
        handler_sent_close |= matches!(frame, WsOut::Close(..));
        if !write_ws_out(&writer, frame).await {
            break;
        }
    }
    if close.initiator == CloseInitiator::Peer {
        echo_websocket_close(&writer, &close.state, handler_sent_close).await;
    }
}

/// A claimed session whose HTTP upgrade failed reports transport loss, so the
/// handler observes the close and the cell's row is removed.
pub(super) async fn abandon(shared: SharedWebSocket) {
    let Some(transport) = shared.transport else {
        return;
    };
    let events = Events::new(&transport);
    if let Err(error) = events
        .submit(Event::Close {
            code: 1006,
            reason: String::new(),
            clean: false,
        })
        .await
    {
        tracing::warn!(target: "cellar::websocket::shared", %error, session = transport.claimed.key.id, "abandoned shared WebSocket close failed");
    }
}
