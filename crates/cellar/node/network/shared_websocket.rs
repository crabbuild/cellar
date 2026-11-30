// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Client transports of shared-group WebSocket sessions.
//!
//! The connection task owns its claimed session. Each inbound frame or close
//! becomes one ordered framework command for the cell's current leader, and
//! released frames arrive through this process's bounded session queue.
//! Sessions survive leader moves. A transport this process closes itself,
//! because a batch outcome became unknowable or its lease lapsed, reports
//! transport loss; one the leader no longer lists reports nothing.
use super::websocket::{echo_websocket_close, pump_cell_socket, write_ws_out, CloseInitiator};
use crate::application::consensus::native_websocket::{Event, Request, DELIVERED, OPERATION};
use crate::application::consensus::CommandFailure;
use crate::engine_api::{RpcData, SharedWebSocket};
use crate::ws_registry::{WsIn, WsOut};
use crate::ws_shared::{Ending, SessionKey, SharedSessions, Transport};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// How quickly an idle transport notices that its owner lease lapsed.
const LEASE_POLL: Duration = Duration::from_secs(1);

type DialedSocket = fastwebsockets::WebSocket<hyper_util::rt::TokioIo<hyper::upgrade::Upgraded>>;

/// A connection this process dialed for a shared-group cell, held unread until
/// the session's open is released. Dropping it closes the connection.
pub(crate) struct Dialed {
    app: super::AppHandle,
    socket: DialedSocket,
    protocol: String,
}

impl Dialed {
    pub(super) fn new(app: super::AppHandle, socket: DialedSocket, protocol: String) -> Self {
        Self {
            app,
            socket,
            protocol,
        }
    }
}

impl crate::ws_shared::Dial for Dialed {
    fn start(self: Box<Self>, transport: Transport) {
        let Self {
            app,
            socket,
            protocol,
        } = *self;
        let shared = SharedWebSocket {
            session: transport.claimed.key.id,
            transport: Some(transport),
        };
        // A stopped executor drops the task, and with it the connection.
        let _ = app
            .websockets
            .send(Box::pin(run(shared, socket, Some(protocol))));
    }
}

/// Submits a session's events with one ingress cursor, so consecutive frames
/// reuse the previous receipt's sequence hint.
struct Events {
    scope: String,
    name: Option<String>,
    configuration: [u8; 32],
    key: SessionKey,
    token: [u8; 32],
    sessions: Arc<SharedSessions>,
    cursor: Arc<crate::application::consensus::ingress_cursor::Cursor>,
}

impl Events {
    fn new(transport: &Transport) -> Self {
        Self {
            scope: transport.scope.clone(),
            name: transport.name.clone(),
            configuration: transport.configuration,
            key: transport.claimed.key,
            token: transport.claimed.token,
            sessions: transport.claimed.sessions(),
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
            Event::Open { protocol } => bytes::Bytes::copy_from_slice(protocol.as_bytes()),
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
                    session: self.key.id,
                    token: self.token,
                    auto_response_at: self.sessions.auto_response_at(&self.key),
                    event,
                },
            )
            .await
    }
}

/// Carry one claimed session until either side closes it or this process
/// ends its transport.
pub(super) async fn session_task<S>(shared: SharedWebSocket, socket: fastwebsockets::WebSocket<S>)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    run(shared, socket, None).await
}

/// A dialed session first reports its open, so the handler observes
/// `WebSocketOpen` before any frame the peer already sent.
async fn run<S>(
    shared: SharedWebSocket,
    mut socket: fastwebsockets::WebSocket<S>,
    opening: Option<String>,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let Some(mut transport) = shared.transport else {
        return;
    };
    socket.set_auto_close(false);
    let events = Events::new(&transport);
    if let Some(protocol) = opening {
        match events.submit(Event::Open { protocol }).await {
            Ok(DELIVERED) => (),
            outcome => {
                if let Err(error) = &outcome {
                    tracing::warn!(target: "cellar::websocket::shared", %error, session = transport.claimed.key.id, "dialed WebSocket open dispatch failed");
                }
                // An unadmitted open has no session to report to.
                let _ = socket
                    .write_frame(fastwebsockets::Frame::close(1012, b"service restart"))
                    .await;
                return;
            }
        }
    }
    let sessions = transport.claimed.sessions();
    let key = transport.claimed.key;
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
                        sessions.send(&key, WsOut::Text(reply));
                        return Ok(());
                    }
                }
                match events.submit(Event::Message(data)).await {
                    Ok(DELIVERED) => Ok(()),
                    Ok(_) => {
                        revoked.store(true, Ordering::Release);
                        Err(CommandFailure::Unavailable.into())
                    }
                    Err(error) => {
                        // The outcome may be unknown; the transport closes
                        // rather than resubmitting the frame.
                        tracing::warn!(target: "cellar::websocket::shared", %error, session = key.id, "shared WebSocket event dispatch failed");
                        Err(error)
                    }
                }
            }
        });
        let watcher = async {
            loop {
                crate::asyncrt::sleep(LEASE_POLL).await;
                if sessions.lapsed(&key) {
                    // No leader reached this owner for a full lease.
                    sessions.close(&key, 1012, "service restart", Ending::Lost);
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
    let ending = transport.claimed.ending();
    if revoked.load(Ordering::Acquire) || ending == Ending::Revoked {
        // The leader no longer lists this session, so no callback is due here.
        if close.initiator != CloseInitiator::Application {
            let _ = write_ws_out(&writer, WsOut::Close(1012, "service restart".into())).await;
        }
        return;
    }
    let (code, reason, clean) = if ending == Ending::Lost {
        // This process ended the transport; the handler observes its loss.
        (1006, String::new(), false)
    } else {
        close.state.clone()
    };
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
