// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Modified for Cellar.

//! WebSockets on the ingress: accepting them, proxying them to the owner,
//! and the tasks that pump each one.
//!
//! A socket outlives the request that opened it, so each becomes its own
//! task. Three shapes exist — a local socket to a cell on this node, a
//! socket proxied to the owning peer, and a socket the worker opened
//! outbound — and they differ only in what sits on the far end.
use super::*;

/// Where the events of one socket go.
///
/// Resolved once, when the socket's task starts, and passed to every event of
/// the socket. The core's cancel path closes a socket and unregisters it
/// before the socket task dispatches the close, so a route read again at
/// that point would find no facet record and name the facet's scope as a
/// cell. Routing a request to that scope starts an activation for a cell
/// that no Worker exports.
#[derive(Clone)]
enum SocketRoute {
    /// A socket that a cell accepted.
    Cell(String),
    /// A socket that a Durable Object facet accepted. Routing, activity, and
    /// the output gate belong to the root cell. Only the handler runs in
    /// the facet.
    Facet {
        scope: String,
        facet: crate::ws_registry::FacetSocket,
    },
}

impl SocketRoute {
    /// Read the route of `target` while it is still registered.
    fn of(target: &crate::engine_api::WsTarget) -> Self {
        match crate::ws_registry::ws_facet(target.id) {
            Some(facet) => Self::Facet {
                scope: target.scope.clone(),
                facet,
            },
            None => Self::Cell(target.scope.clone()),
        }
    }

    /// The scope that accepted the socket: the cell, or the facet.
    fn scope(&self) -> &str {
        match self {
            Self::Cell(cell) => cell,
            Self::Facet { scope, .. } => scope,
        }
    }

    /// The cell that owns the socket.
    fn cell(&self) -> &str {
        match self {
            Self::Cell(cell) => cell,
            Self::Facet { facet, .. } => &facet.root,
        }
    }
}

async fn dispatch_ws_message(
    app: &AppHandle,
    socket: &SocketRoute,
    ws_id: u64,
    data: crate::ws_registry::WsIn,
) -> anyhow::Result<()> {
    let scope = socket.scope();
    // The auto-response short circuit: a matched text frame is answered here
    // in the shell and never becomes a `webSocketMessage`. No routing, no
    // activity, no wake — a hibernated cell stays hibernated, which is the
    // feature.
    if let crate::ws_registry::WsIn::Text(text) = &data {
        if let Some(response) = crate::ws_registry::ws_auto_response(scope, ws_id, text) {
            crate::ws_registry::ws_emit_batch(vec![(
                ws_id,
                crate::ws_registry::WsOut::Text(response),
            )]);
            return Ok(());
        }
    }
    let Routed { request, route } = app
        .websocket_request(socket.cell().to_string(), ws_id)
        .await
        .map_err(|error| anyhow::anyhow!("route WebSocket {scope}: {error:?}"))?;
    anyhow::ensure!(route == Route::Local, "WebSocket owner moved off node");
    // The handler's output must reach the gate even when the caller stops
    // waiting. A socket task stops reading, and drops this future, once its own
    // socket closes, but the handler it started runs on regardless. A dropped
    // reply loses a captured batch that already reserved places on other
    // sockets, and a lost batch must close those sockets with 1011 because the
    // gate never answered for it. A task, which a dropped handle only
    // detaches, therefore owns everything from the handoff on. Routing stays
    // above it: a message the cell never received has no output to lose.
    let app = app.clone();
    let scope = scope.to_string();
    let socket = socket.clone();
    let (started, receive) = tokio::sync::oneshot::channel();
    let delivery = crate::asyncrt::spawn(async move {
        deliver_ws_message(&app, &socket, request, ws_id, data, started).await
    });
    // The reader waits only until the first turn. Keep observing completion:
    // ignoring the detached task would hide failures and leave a broken
    // connection open. The delivery still owns its activity and output gate
    // handoff even if this socket closes while the handler is suspended.
    crate::asyncrt::spawn(async move {
        let failure = match delivery.await {
            Ok(Ok(())) => return,
            Ok(Err(error)) => format!("{error:#}"),
            Err(panic) => format!("WebSocket message delivery panicked: {panic}"),
        };
        tracing::warn!(scope, ws_id, %failure, "WebSocket message delivery failed");
        crate::ws_registry::ws_close(ws_id, 1011, "WebSocket message delivery failed");
    })
    .detach();
    receive.await.context("WebSocket message did not start")
}

/// Run `webSocketMessage` and hand its output to the cell's barrier queue.
async fn deliver_ws_message(
    app: &AppHandle,
    socket: &SocketRoute,
    request: u64,
    ws_id: u64,
    data: crate::ws_registry::WsIn,
    started: tokio::sync::oneshot::Sender<()>,
) -> anyhow::Result<()> {
    let scope = socket.cell();
    let activity = app.activity(request, scope.to_string());
    let runtime = app.runtime.as_ref().context("no cell runtime")?;
    let dispatched = match socket {
        SocketRoute::Cell(cell) => runtime.ws_message(cell.clone(), ws_id, data, started).await,
        SocketRoute::Facet { scope, facet } => {
            runtime
                .facet_ws_message(scope.clone(), facet, ws_id, data, started)
                .await
        }
    };
    let dispatch = match dispatched {
        Ok(dispatch) => dispatch,
        // A handler that failed after it committed opens the barrier a
        // successful writer's batch opens, with no frames behind it: the
        // commit is as unproven either way, and a read-only batch or response
        // that followed would otherwise trail nothing and reveal it (#715).
        // The frames it captured before it failed are dropped, as before.
        //
        // A facet's failed handler opens no barrier. Its position counts in
        // the facet's stream, which the root cell's gate would read as its
        // own, and the facet's next output proves that whole stream anyway.
        Err(error) => {
            let position = match socket {
                SocketRoute::Cell(_) => crate::engine_api::failed_write_position(&error),
                SocketRoute::Facet { .. } => None,
            };
            if let Some(position) = position {
                // The barrier is registered before the activity guard
                // drops: the core reads the still-pinned request when it
                // opens the barrier, and a guard dropped first would let
                // the cell be released under an unregistered write.
                if let Err(stopped) = app
                    .ws_output(request, scope.to_string(), Vec::new(), Some(position), None)
                    .await
                {
                    tracing::warn!(scope, position, %stopped, "no barrier for a failed webSocketMessage handler's write");
                }
            }
            drop(activity);
            return Err(error);
        }
    };
    // A read-only frame can reveal another event's unproven write, so all
    // captured frames pass through the cell's barrier queue before emission.
    if !dispatch.frames.is_empty() || dispatch.write_position.is_some() {
        if let Err(stopped) = app
            .ws_output(
                request,
                scope.to_string(),
                dispatch.frames,
                dispatch.write_position,
                dispatch.observed_position,
            )
            .await
        {
            tracing::warn!(scope, %stopped, "no barrier for a webSocketMessage handler's output");
        }
    }
    drop(activity);
    Ok(())
}

async fn dispatch_ws_closed(
    app: &AppHandle,
    socket: &SocketRoute,
    ws_id: u64,
    code: u16,
    reason: String,
    was_clean: bool,
) -> anyhow::Result<()> {
    let scope = socket.scope();
    let Routed { request, route } = app
        .websocket_request(socket.cell().to_string(), ws_id)
        .await
        .map_err(|error| anyhow::anyhow!("route WebSocket close {scope}: {error:?}"))?;
    anyhow::ensure!(route == Route::Local, "WebSocket owner moved off node");
    let _activity = app.activity(request, socket.cell().to_string());
    let runtime = app.runtime.as_ref().context("no cell runtime")?;
    match socket {
        SocketRoute::Cell(cell) => {
            let answer = runtime
                .ws_closed(cell.clone(), ws_id, code, reason, was_clean)
                .await;
            gate_lifecycle_write(app, request, cell, &answer).await;
            answer.map(|_| ())
        }
        // No lifecycle barrier, for the reason a failed facet message opens
        // none.
        SocketRoute::Facet { scope, facet } => {
            runtime
                .facet_ws_closed(scope.clone(), facet, ws_id, code, reason, was_clean)
                .await
        }
    }
}

/// Open the barrier a lifecycle handler's write needs.
///
/// `webSocketOpen` and `webSocketClose` answer nothing a client sees, so a
/// write they made opens a barrier with no frames behind it, whether the
/// handler returned or failed after it committed. A read-only batch or
/// response that follows then trails that barrier instead of revealing the
/// write while a crash can still lose it (#715).
async fn gate_lifecycle_write(
    app: &AppHandle,
    request: u64,
    scope: &str,
    answer: &anyhow::Result<Option<u64>>,
) {
    let position = match answer {
        Ok(position) => *position,
        Err(error) => crate::engine_api::failed_write_position(error),
    };
    if let Some(position) = position {
        tracing::debug!(
            scope,
            position,
            failed = answer.is_err(),
            "gate lifecycle write"
        );
        if let Err(stopped) = app
            .ws_output(request, scope.to_string(), Vec::new(), Some(position), None)
            .await
        {
            tracing::warn!(scope, position, %stopped, "no barrier for a lifecycle handler's write");
        }
    }
}

async fn finish_websocket(
    app: &AppHandle,
    target: &crate::engine_api::WsTarget,
    code: u16,
    reason: String,
    was_clean: bool,
) {
    let socket = SocketRoute::of(target);
    let _ = dispatch_ws_closed(app, &socket, target.id, code, reason, was_clean).await;
    app.websocket_closed(socket.cell().to_string(), target.id);
    crate::ws_registry::ws_unregister(target.id);
}

/// Release a WebSocket that the Worker accepted but that cellar will not upgrade.
///
/// `accept()` registers the socket and charges it to the scope's regular-socket
/// count before the Worker's response reaches this code, and `WsTarget` is plain
/// data: dropping it releases nothing. A rejection that only returns an error
/// status therefore leaks the registration and the count for the life of the
/// process, and the Worker never sees a close. A remote target is registered on
/// the owner node instead, so the entry node has nothing to release — the same
/// split that the upgrade-failure path makes. 1006 is the code for a connection
/// that closed without a close frame, which is exactly what happened.
pub(super) async fn reject_accepted_websocket(
    app: &AppHandle,
    target: &crate::engine_api::WsTarget,
    reason: &str,
) {
    if target.tunnel.is_none() {
        finish_websocket(app, target, 1006, reason.to_string(), false).await;
    }
}

/// Answer a Worker response on a connection that did not upgrade.
///
/// A response with a socket reaches a client only through `handle_websocket`
/// or a tunneled upgrade, so every other response path answers through this
/// function. workerd checks each response against the request it answers and
/// throws a `TypeError`, which an HTTP client receives as a 500. The object
/// that answers a Durable Object call applies the same check in
/// `dispatch_local_fetch` and `dispatch_forwarded_fetch`. This check therefore
/// covers the top-level Worker's own response, and a path such as `/do/` that
/// cannot upgrade at all.
pub(super) async fn reply_without_upgrade(
    app: &AppHandle,
    mut worker_response: HttpResponse,
    preserve_representation_length: bool,
) -> HttpReply {
    let Some(websocket) = worker_response.websocket.take() else {
        return runtime_response(worker_response, preserve_representation_length);
    };
    refuse_websocket_without_upgrade(app, websocket).await
}

/// Release a socket on a path that cannot upgrade, and answer with a 500.
///
/// Dropping a Worker socket or a tunnel claim releases it, and a local cell
/// socket needs the explicit close. workerd's 500 has an empty body; cellar
/// names the `TypeError` in the body, as it does for any other Worker failure.
pub(super) async fn refuse_websocket_without_upgrade(
    app: &AppHandle,
    websocket: HttpResponseWebSocket,
) -> HttpReply {
    let error = format!("TypeError: {WEBSOCKET_WITHOUT_UPGRADE}");
    if let Ok(PendingWebSocket::Cell(target)) = PendingWebSocket::new(websocket) {
        reject_accepted_websocket(app, &target, &error).await;
    }
    response(
        StatusCode::INTERNAL_SERVER_ERROR,
        format!("Worker failed: {error}"),
    )
}

/// One accepted WebSocket response after it returns from JavaScript.
///
/// Keep the response shape in one value through every validation and executor
/// exit. A tunneled response attaches its parked connection lifetime here,
/// so dropping an unfinished response cannot leave host state behind.
enum PendingWebSocket {
    Worker(crate::ws_registry::WorkerWebSocket),
    Cell(crate::engine_api::WsTarget),
    Tunnel {
        target: crate::engine_api::WsTarget,
        upgrade: super::peer_tunnel::TunnelUpgradeClaim,
    },
    /// A shared-group session whose transport this node's owner claimed.
    Shared(Box<crate::engine_api::SharedWebSocket>),
}

impl PendingWebSocket {
    fn new(websocket: HttpResponseWebSocket) -> anyhow::Result<Self> {
        Ok(match websocket {
            HttpResponseWebSocket::Worker(worker) => Self::Worker(worker),
            HttpResponseWebSocket::Cell(target) => match target.tunnel {
                Some(parked) => Self::Tunnel {
                    target,
                    upgrade: super::peer_tunnel::claim_upgrade(parked)?,
                },
                None => Self::Cell(target),
            },
            HttpResponseWebSocket::Shared(shared) => {
                anyhow::ensure!(
                    shared.transport.is_some(),
                    "shared-group WebSocket has no claimed transport"
                );
                Self::Shared(shared)
            }
        })
    }

    fn target(&self) -> Option<&crate::engine_api::WsTarget> {
        match self {
            Self::Worker(_) | Self::Shared(_) => None,
            Self::Cell(target) => Some(target),
            Self::Tunnel { target, .. } => Some(target),
        }
    }
}

enum OutboundWebSocketSink {
    /// A socket that a Durable Object dialed. A facet's socket routes,
    /// registers, and gates through the facet's root, as an accepted facet
    /// socket does.
    Cell {
        app: Box<AppHandle>,
        socket: SocketRoute,
    },
    Isolate(crate::ws_registry::WsPullSender),
}

/// Cancellation may interrupt opening while the Actor/runtime is registering
/// the socket. Release residency and output ownership on every exit path.
struct OutboundRegistration {
    id: u64,
    cell: Option<(AppHandle, String)>,
}

impl Drop for OutboundRegistration {
    fn drop(&mut self) {
        crate::ws_registry::ws_unregister(self.id);
        if let Some((app, cell)) = &self.cell {
            app.websocket_closed(cell.clone(), self.id);
        }
    }
}

impl OutboundWebSocketSink {
    async fn open(&self, websocket: u64, protocol: String) -> anyhow::Result<()> {
        match self {
            Self::Cell { app, socket } => {
                let cell = socket.cell();
                let Routed { request, route } = app
                    .request(cell.to_string())
                    .await
                    .map_err(|error| anyhow::anyhow!("route outbound WebSocket: {error:?}"))?;
                anyhow::ensure!(
                    route == Route::Local,
                    "outbound WebSocket cell moved off node"
                );
                let _activity = app.activity(request, cell.to_string());
                app.websocket_opened(cell.to_string(), websocket, WebSocketKind::Outbound)
                    .await?;
                let runtime = app.runtime.as_ref().context("no cell runtime")?;
                let answer = match socket {
                    SocketRoute::Cell(cell) => {
                        let answer = runtime.ws_open(cell.clone(), websocket, protocol).await;
                        gate_lifecycle_write(app, request, cell, &answer).await;
                        answer.map(|_| ())
                    }
                    // No lifecycle barrier, for the reason a failed facet
                    // message opens none.
                    SocketRoute::Facet { scope, facet } => {
                        runtime
                            .facet_ws_open(scope.clone(), facet, websocket, protocol)
                            .await
                    }
                };
                if answer.is_err() {
                    app.websocket_closed(cell.to_string(), websocket);
                }
                answer
            }
            Self::Isolate(tx) => tx
                .send(crate::ws_registry::WsPull::Open(protocol))
                .await
                .map_err(|_| anyhow::anyhow!("isolate stopped reading WebSocket")),
        }
    }

    async fn message(&self, websocket: u64, data: crate::ws_registry::WsIn) -> anyhow::Result<()> {
        match self {
            Self::Cell { app, socket } => dispatch_ws_message(app, socket, websocket, data).await,
            Self::Isolate(tx) => tx
                .send(data.into())
                .await
                .map_err(|_| anyhow::anyhow!("isolate stopped reading WebSocket")),
        }
    }

    async fn closed(
        &self,
        websocket: u64,
        code: u16,
        reason: String,
        was_clean: bool,
    ) -> anyhow::Result<()> {
        match self {
            Self::Cell { app, socket } => {
                let result =
                    dispatch_ws_closed(app, socket, websocket, code, reason, was_clean).await;
                app.websocket_closed(socket.cell().to_string(), websocket);
                result
            }
            Self::Isolate(tx) => tx
                .send_close(code, reason, was_clean)
                .map_err(|_| anyhow::anyhow!("isolate stopped reading WebSocket")),
        }
    }

    /// Register the socket before any event of it can be dispatched. A
    /// facet's socket takes its record in the same insertion, so the
    /// registry never holds it under the facet's scope without the route.
    fn register(&self, websocket: u64) {
        if let Self::Cell { socket, .. } = self {
            let facet = match socket {
                SocketRoute::Cell(_) => None,
                SocketRoute::Facet { facet, .. } => Some(facet.clone()),
            };
            crate::ws_registry::ws_register_outbound(websocket, socket.scope(), facet);
        }
    }
}

/// Carry frames between a Durable Object's socket and a client end another
/// isolate in this process kept, after a `stub.fetch` upgrade.
///
/// A same-isolate pair links its two ends directly and never involves the
/// host. This pair cannot: the cell end lives in the cell's isolate and the
/// client end in the caller's, and neither can reach the other's heap. So
/// each direction takes the route an external client's frames take —
/// `dispatch_ws_message` into the cell, a pull queue out to the caller —
/// which is also why a hibernatable server end needs nothing special here.
///
/// The task ends when either side closes, and it unregisters both.
async fn local_websocket_pipe(
    app: AppHandle,
    id: u64,
    target: crate::engine_api::WsTarget,
    pull: Option<crate::ws_registry::WsPullSender>,
    reply: tokio::sync::oneshot::Sender<anyhow::Result<crate::ws_registry::OutboundWsOpen>>,
) -> anyhow::Result<()> {
    let Some(pull) = pull else {
        let _ = reply.send(Err(anyhow::anyhow!(
            "a bound WebSocket target needs an isolate queue"
        )));
        return Ok(());
    };
    // Both registrations flush whatever each end queued before it had
    // anywhere to send: the cell's greeting frame is queued while its own
    // fetch handler still runs, and the caller can send the moment it
    // accepts.
    let socket = SocketRoute::of(&target);
    let _caller = OutboundRegistration { id, cell: None };
    let mut server = OutboundRegistration {
        id: target.id,
        cell: Some((app.clone(), socket.cell().into())),
    };
    let (caller_tx, mut from_caller) = mpsc::unbounded_channel();
    let (cell_tx, mut from_cell) = mpsc::unbounded_channel();
    crate::ws_registry::ws_register(id, caller_tx);
    crate::ws_registry::ws_register(target.id, cell_tx);
    if reply
        .send(Ok(crate::ws_registry::OutboundWsOpen {
            protocol: None,
            headers: None,
            declined: None,
            dialed: None,
        }))
        .is_err()
    {
        finish_websocket(
            &app,
            &target,
            1006,
            "binding event was cancelled".into(),
            false,
        )
        .await;
        server.cell = None;
        return Ok(());
    }
    // Set only by a close the caller sent. A close from the cell needs no
    // entry here: the isolate that sent it has already told the cell's own
    // handler, and telling it again would be a second `webSocketClose`.
    let mut caller_close: Option<(u16, String)> = None;
    let mut server_close: Option<(u16, String)> = None;
    loop {
        crate::asyncrt::select! {
            frame = from_caller.recv() => match frame {
                Some(crate::ws_registry::WsOut::Text(text)) => {
                    if let Err(error) = dispatch_ws_message(
                        &app, &socket, target.id, crate::ws_registry::WsIn::Text(text),
                    ).await {
                        tracing::warn!(%error, scope = %target.scope, "kept WebSocket message failed");
                        break;
                    }
                }
                Some(crate::ws_registry::WsOut::Binary(bytes)) => {
                    if let Err(error) = dispatch_ws_message(
                        &app, &socket, target.id, crate::ws_registry::WsIn::Binary(bytes),
                    ).await {
                        tracing::warn!(%error, scope = %target.scope, "kept WebSocket message failed");
                        break;
                    }
                }
                Some(crate::ws_registry::WsOut::Close(code, reason)) => {
                    caller_close = Some((code, reason));
                    break;
                }
                // The caller's request retired and took its socket with it.
                None => break,
            },
            frame = from_cell.recv() => match frame {
                Some(crate::ws_registry::WsOut::Text(text)) => {
                    if pull.send(crate::ws_registry::WsPull::Text(text)).await.is_err() { break; }
                }
                Some(crate::ws_registry::WsOut::Binary(bytes)) => {
                    if pull.send(crate::ws_registry::WsPull::Binary(bytes)).await.is_err() { break; }
                }
                Some(crate::ws_registry::WsOut::Close(code, reason)) => {
                    let _ = pull.send_close(code, reason.clone(), true);
                    server_close = Some((code, reason));
                    break;
                }
                None => break,
            },
        }
    }
    if let Some((code, reason)) = caller_close {
        let _ = dispatch_ws_closed(&app, &socket, target.id, code, reason.clone(), true).await;
        let _ = pull.send_close(code, reason, true);
    } else if let Some((code, reason)) = server_close {
        let _ = dispatch_ws_closed(&app, &socket, target.id, code, reason, true).await;
    } else if !pull.is_closed() {
        let _ = pull.send_close(1006, "bound transport ended".into(), false);
    }
    crate::ws_registry::ws_pull_unregister(id);
    Ok(())
}

/// A Worker upgrade transfers the original request's queue and cleanup owner.
/// It can be consumed by another Worker or cell without an external TCP peer.
async fn worker_websocket_pipe(
    id: u64,
    worker: crate::ws_registry::WorkerWebSocket,
    pull: crate::ws_registry::WsPullSender,
    reply: tokio::sync::oneshot::Sender<anyhow::Result<crate::ws_registry::OutboundWsOpen>>,
) -> anyhow::Result<()> {
    use crate::ws_registry::{WsOut, WsPull};
    let _caller = OutboundRegistration { id, cell: None };
    let (caller_tx, mut from_caller) = mpsc::unbounded_channel();
    let (worker_tx, mut from_worker) = mpsc::unbounded_channel();
    crate::ws_registry::ws_register(id, caller_tx);
    crate::ws_registry::ws_register(worker.id(), worker_tx);
    if reply
        .send(Ok(crate::ws_registry::OutboundWsOpen {
            protocol: None,
            headers: None,
            declined: None,
            dialed: None,
        }))
        .is_err()
    {
        return Ok(());
    }
    let inbound = worker.inbound();
    loop {
        crate::asyncrt::select! {
            frame = from_caller.recv() => match frame {
                Some(WsOut::Text(text)) => if inbound.send(WsPull::Text(text)).await.is_err() { break; },
                Some(WsOut::Binary(bytes)) => if inbound.send(WsPull::Binary(bytes)).await.is_err() { break; },
                Some(WsOut::Close(code, reason)) => {
                    let _ = inbound.send_close(code, reason.clone(), true);
                    let _ = pull.send_close(code, reason, true);
                    break;
                },
                None => break,
            },
            frame = from_worker.recv() => match frame {
                Some(WsOut::Text(text)) => if pull.send(WsPull::Text(text)).await.is_err() { break; },
                Some(WsOut::Binary(bytes)) => if pull.send(WsPull::Binary(bytes)).await.is_err() { break; },
                Some(WsOut::Close(code, reason)) => {
                    let _ = pull.send_close(code, reason.clone(), true);
                    let _ = inbound.send_close(code, reason, true);
                    break;
                },
                None => break,
            },
        }
    }
    let _ = pull.send_close(1006, "bound Worker ended".into(), false);
    crate::ws_registry::ws_pull_unregister(id);
    Ok(())
}

/// A parked cross-node upgrade is already authenticated by the peer hop.
/// Consume it once and use the same RFC6455 pump as outbound TCP connections.
async fn tunnel_websocket_pipe(
    id: u64,
    upgrade: super::peer_tunnel::TunnelUpgradeClaim,
    pull: crate::ws_registry::WsPullSender,
    mut reply: tokio::sync::oneshot::Sender<anyhow::Result<crate::ws_registry::OutboundWsOpen>>,
) -> anyhow::Result<()> {
    let _caller = OutboundRegistration { id, cell: None };
    let stream = crate::asyncrt::select_biased! { "a cancelled binding releases its parked tunnel";
        _ = reply.closed() => return Ok(()),
        stream = upgrade.into_upgrade() => match stream {
            Ok(stream) => stream,
            Err(error) => { let _ = reply.send(Err(error.into())); return Ok(()); }
        },
    };
    let (output, mut frames) = mpsc::unbounded_channel();
    crate::ws_registry::ws_register(id, output);
    if reply
        .send(Ok(crate::ws_registry::OutboundWsOpen {
            protocol: None,
            headers: None,
            declined: None,
            dialed: None,
        }))
        .is_err()
    {
        return Ok(());
    }
    let socket = fastwebsockets::WebSocket::after_handshake(
        TokioIo::new(stream),
        fastwebsockets::Role::Client,
    );
    let sink = OutboundWebSocketSink::Isolate(pull);
    let (close, _) =
        pump_cell_socket(socket, &mut frames, true, |data| sink.message(id, data)).await;
    let _ = sink
        .closed(id, close.state.0, close.state.1, close.state.2)
        .await;
    crate::ws_registry::ws_pull_unregister(id);
    Ok(())
}

pub(crate) async fn outbound_websocket_task(
    app: AppHandle,
    request: crate::ws_registry::OutboundWsReq,
) -> anyhow::Result<()> {
    use hyper::header::{HeaderMap, HeaderName, HeaderValue, SEC_WEBSOCKET_PROTOCOL};

    let crate::ws_registry::OutboundWsReq {
        scope,
        id,
        url,
        protocols,
        pull,
        headers,
        want_response,
        target,
        facet,
        shared,
        mut reply,
    } = request;
    if let Some(target) = target {
        let target = match PendingWebSocket::new(target) {
            Ok(target) => target,
            Err(error) => {
                let _ = reply.send(Err(error));
                return Ok(());
            }
        };
        if reply.is_closed() || pull.is_none() {
            if let PendingWebSocket::Cell(target) = &target {
                finish_websocket(
                    &app,
                    target,
                    1006,
                    "upgrade owner was dropped".into(),
                    false,
                )
                .await;
            }
            let _ = reply.send(Err(anyhow::anyhow!(
                "a bound WebSocket needs its client queue"
            )));
            return Ok(());
        }
        let pull = pull.expect("checked bound client queue");
        return match target {
            PendingWebSocket::Cell(target) => {
                local_websocket_pipe(app, id, target, Some(pull), reply).await
            }
            PendingWebSocket::Worker(worker) => {
                worker_websocket_pipe(id, worker, pull, reply).await
            }
            PendingWebSocket::Tunnel { upgrade, .. } => {
                tunnel_websocket_pipe(id, upgrade, pull, reply).await
            }
            PendingWebSocket::Shared(shared) => {
                // A shared-group session has a public client transport only;
                // an in-process bound client needs its own session owner.
                super::shared_websocket::abandon(*shared).await;
                let _ = reply.send(Err(
                    crate::application::consensus::CommandFailure::UnsupportedCapability.into(),
                ));
                Ok(())
            }
        };
    }
    if reply.is_closed() {
        return Ok(());
    }
    // A shared-group dial hands its connection to the session owner instead.
    let dialer = shared.then(|| app.clone());
    let sink = match pull {
        Some(pull) => OutboundWebSocketSink::Isolate(pull),
        None => OutboundWebSocketSink::Cell {
            app: Box::new(app),
            socket: match facet {
                Some(facet) => SocketRoute::Facet { scope, facet },
                None => SocketRoute::Cell(scope),
            },
        },
    };
    let mut handshake = HeaderMap::new();
    for (name, value) in &headers {
        if matches!(
            name.to_ascii_lowercase().as_str(),
            "upgrade"
                | "connection"
                | "sec-websocket-key"
                | "sec-websocket-version"
                | "sec-websocket-protocol"
                | "host"
        ) {
            continue;
        }
        let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(value),
        ) else {
            continue;
        };
        handshake.insert(name, value);
    }
    if !protocols.is_empty() {
        handshake.insert(
            SEC_WEBSOCKET_PROTOCOL,
            HeaderValue::from_str(&protocols.join(", "))
                .context("invalid WebSocket subprotocol")?,
        );
    }
    let timeout = std::time::Duration::from_secs(10);
    let connected = crate::asyncrt::select_biased! { "a cancelled opening never publishes a socket";
        _ = reply.closed() => return Ok(()),
        result = tokio::time::timeout(timeout, crate::ws_client::connect(&url, handshake)) => result,
    };
    let connection = match connected {
        Ok(Ok(connection)) => connection,
        Ok(Err(crate::ws_client::Error::Declined(declined))) if want_response => {
            let declined = crate::ws_registry::DeclinedUpgrade {
                status: declined.status.as_u16(),
                headers: declined
                    .headers
                    .iter()
                    .map(|(name, value)| {
                        (
                            name.as_str().to_string(),
                            value.to_str().unwrap_or_default().to_string(),
                        )
                    })
                    .collect(),
                body: declined.body,
            };
            let _ = reply.send(Ok(crate::ws_registry::OutboundWsOpen {
                protocol: None,
                headers: None,
                declined: Some(declined),
                dialed: None,
            }));
            return Ok(());
        }
        Ok(Err(error)) => {
            let _ = reply.send(Err(anyhow::anyhow!("{error}")));
            return Ok(());
        }
        Err(_) => {
            let _ = reply.send(Err(anyhow::anyhow!(
                "outbound WebSocket handshake timed out after {}ms",
                timeout.as_millis()
            )));
            return Ok(());
        }
    };
    let headers = connection
        .headers
        .iter()
        .map(|(name, value)| {
            String::from_utf8(value.as_bytes().to_vec())
                .map(|value| (name.as_str().to_owned(), value))
        })
        .collect::<Result<Vec<_>, _>>();
    let headers = match headers {
        Ok(headers) => headers,
        Err(_) => {
            let _ = reply.send(Err(anyhow::anyhow!(
                "WebSocket response headers are not UTF-8"
            )));
            return Ok(());
        }
    };
    let socket = connection.socket;
    let protocol = connection
        .headers
        .get(SEC_WEBSOCKET_PROTOCOL)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    if protocol
        .as_ref()
        .is_some_and(|selected| !protocols.iter().any(|offered| offered == selected))
    {
        let _ = reply.send(Err(anyhow::anyhow!(
            "server selected an unrequested WebSocket subprotocol"
        )));
        return Ok(());
    }
    if let Some(app) = dialer {
        // A shared-group session starts only after its open is released.
        let dialed = super::shared_websocket::Dialed::new(
            app,
            socket,
            protocol.clone().unwrap_or_default(),
        );
        let _ = reply.send(Ok(crate::ws_registry::OutboundWsOpen {
            protocol,
            headers: Some(headers),
            declined: None,
            dialed: Some(crate::ws_registry::DialedSocket(Box::new(dialed))),
        }));
        return Ok(());
    }

    let (outbound, mut outputs) = mpsc::unbounded_channel();
    let mut registration = OutboundRegistration {
        id,
        cell: match &sink {
            OutboundWebSocketSink::Cell { app, socket } => {
                Some(((**app).clone(), socket.cell().into()))
            }
            OutboundWebSocketSink::Isolate(_) => None,
        },
    };
    sink.register(id);
    crate::ws_registry::ws_register(id, outbound);
    let opened = crate::asyncrt::select_biased! { "the opening owner cancels even a pending open handler";
        _ = reply.closed() => return Ok(()),
        result = sink.open(id, protocol.as_deref().unwrap_or_default().to_string()) => result,
    };
    if let Err(error) = opened {
        let _ = reply.send(Err(error));
        return Ok(());
    }
    if reply
        .send(Ok(crate::ws_registry::OutboundWsOpen {
            protocol,
            headers: Some(headers),
            declined: None,
            dialed: None,
        }))
        .is_err()
    {
        let _ = sink
            .closed(id, 1006, "opening event was cancelled".into(), false)
            .await;
        registration.cell = None;
        return Ok(());
    }

    // Ping and Close are answered by the reader's auto-pong and auto-close, as
    // the previous client library also did unprompted. The pump writes those
    // replies on the same socket, so nothing about that changes here.
    let (close, _writer) = {
        let sink = &sink;
        pump_cell_socket(socket, &mut outputs, true, move |data| {
            sink.message(id, data)
        })
        .await
    };
    let _ = sink
        .closed(id, close.state.0, close.state.1, close.state.2)
        .await;
    registration.cell = None;
    Ok(())
}

/// A close frame the peer sent is a clean close, as workerd reports it, even
/// when its payload is malformed and the code becomes a protocol error; only
/// a transport end without a frame (1006) is unclean.
fn websocket_close_details(payload: &[u8]) -> (u16, String) {
    match payload {
        [] => (1005, String::new()),
        [_] => (1002, String::new()),
        [first, second, reason @ ..] => {
            let Ok(reason) = std::str::from_utf8(reason) else {
                return (1007, String::new());
            };
            let code = u16::from_be_bytes([*first, *second]);
            if !cellar_logic::schedule::websocket_close_code_is_allowed(code) {
                return (1002, String::new());
            }
            (code, reason.to_string())
        }
    }
}

/// The write half of a cell socket, shared by the reader and the writer.
///
/// The reader needs it because auto-pong and auto-close hand their reply back to
/// the caller once a socket is split. The writer needs it for the cell's own
/// frames, and the close path needs it after both directions stop.
pub(super) type SocketWriter<S> =
    std::sync::Arc<tokio::sync::Mutex<fastwebsockets::WebSocketWrite<tokio::io::WriteHalf<S>>>>;

/// Close details: the code, the reason, and whether the close was clean.
pub(super) type CloseState = (u16, String, bool);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum CloseInitiator {
    Peer,
    Application,
    Transport,
}

#[derive(Debug, Eq, PartialEq)]
pub(super) struct PumpClose {
    pub(super) state: CloseState,
    pub(super) initiator: CloseInitiator,
}

/// A socket's ordered outbound queue: unbounded for Fleet cells, bounded for
/// shared-group sessions whose owner enforces a pending-frame limit.
pub(super) trait OutboundFrames {
    fn next_frame(
        &mut self,
    ) -> impl std::future::Future<Output = Option<crate::ws_registry::WsOut>> + Send + '_;
}

impl OutboundFrames for mpsc::UnboundedReceiver<crate::ws_registry::WsOut> {
    fn next_frame(
        &mut self,
    ) -> impl std::future::Future<Output = Option<crate::ws_registry::WsOut>> + Send + '_ {
        self.recv()
    }
}

impl OutboundFrames for mpsc::Receiver<crate::ws_registry::WsOut> {
    fn next_frame(
        &mut self,
    ) -> impl std::future::Future<Output = Option<crate::ws_registry::WsOut>> + Send + '_ {
        self.recv()
    }
}

pub(super) async fn write_ws_out<S>(ws: &SocketWriter<S>, out: crate::ws_registry::WsOut) -> bool
where
    S: tokio::io::AsyncWrite + Unpin,
{
    use fastwebsockets::Frame;
    let keep_open = matches!(
        out,
        crate::ws_registry::WsOut::Text(_) | crate::ws_registry::WsOut::Binary(_)
    );
    let frame = match out {
        crate::ws_registry::WsOut::Text(text) => Frame::text(text.into_bytes().into()),
        crate::ws_registry::WsOut::Binary(data) => Frame::binary(data.into()),
        crate::ws_registry::WsOut::Close(code, reason) => Frame::close(code, reason.as_bytes()),
    };
    ws.lock().await.write_frame(frame).await.is_ok() && keep_open
}

pub(super) async fn echo_websocket_close<S>(
    writer: &SocketWriter<S>,
    close: &CloseState,
    application_sent_close: bool,
) where
    S: tokio::io::AsyncWrite + Unpin,
{
    if let Some(code) =
        cellar_logic::schedule::websocket_echo_close(close.0, close.2, application_sent_close)
    {
        let _ = write_ws_out(
            writer,
            crate::ws_registry::WsOut::Close(code, close.1.clone()),
        )
        .await;
    }
}

/// Carry frames between a socket and the cell behind it until one side stops.
///
/// The read is never cancelled. `fastwebsockets::read_frame` consumes header
/// bytes from its buffer and then awaits for the payload, holding what it parsed
/// in local variables, so dropping that future keeps the buffer advanced and
/// loses the header. The next read then treats a payload byte as a frame header
/// and the stream never realigns. Earlier versions of both callers read the
/// socket in the same select as the cell's outbound queue, which drops the losing
/// future on every iteration. Cancelling a read mid-payload fails against that
/// shape.
///
/// One async block therefore owns each direction. The halves are split so that
/// the writer can write while the reader reads, and the writer stops on a signal
/// instead of being dropped, because dropping it can leave a partial frame on
/// the socket.
///
/// The caller sets `auto_close` and `auto_pong` on the socket before the pump
/// runs, and the pump keeps that choice: an automatic reply is written on the
/// same socket, exactly as the unsplit collector wrote it.
///
/// `outbound_close_is_clean` reports a close that the application sends as the
/// close state of the socket. The local path leaves that false, because it
/// answers an unclean end with its own protocol echo after the pump returns.
/// The initiator remains separate because only a peer close needs that echo.
///
/// The returned writer is still live, so the caller can write the close frames
/// that follow.
pub(super) async fn pump_cell_socket<S, F, Fut, O>(
    socket: fastwebsockets::WebSocket<S>,
    outputs: &mut O,
    outbound_close_is_clean: bool,
    mut inbound: F,
) -> (PumpClose, SocketWriter<S>)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    F: FnMut(crate::ws_registry::WsIn) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<()>>,
    O: OutboundFrames,
{
    use fastwebsockets::{FragmentCollectorRead, Frame as WsFrame, OpCode, Payload};

    let (reader, writer) = socket.split(tokio::io::split);
    let mut reader = FragmentCollectorRead::new(reader);
    let writer: SocketWriter<S> = std::sync::Arc::new(tokio::sync::Mutex::new(writer));

    let mut close = PumpClose {
        state: (1006, String::new(), false),
        initiator: CloseInitiator::Transport,
    };
    let (stop_writer, mut stopped) = tokio::sync::oneshot::channel::<()>();
    {
        let obligated_writer = writer.clone();
        let mut obligated = move |frame: WsFrame<'_>| {
            let writer = obligated_writer.clone();
            // The reply borrows the reader's buffer, and the write outlives the
            // callback, so the payload is copied out. The reader builds a pong
            // or a close echo unmasked, and `write_frame` masks it if the role
            // needs it, exactly as the unsplit collector did.
            let reply = WsFrame::new(
                frame.fin,
                frame.opcode,
                None,
                Payload::Owned(frame.payload.to_vec()),
            );
            async move { writer.lock().await.write_frame(reply).await }
        };

        let read = async {
            loop {
                let Ok(frame) = reader.read_frame(&mut obligated).await else {
                    return None;
                };
                let delivered = match frame.opcode {
                    OpCode::Text => {
                        inbound(crate::ws_registry::WsIn::Text(
                            String::from_utf8_lossy(&frame.payload).into_owned(),
                        ))
                        .await
                    }
                    OpCode::Binary => {
                        inbound(crate::ws_registry::WsIn::Binary(frame.payload.to_vec())).await
                    }
                    OpCode::Close => {
                        let (code, reason) = websocket_close_details(&frame.payload);
                        return Some(PumpClose {
                            state: (code, reason, true),
                            initiator: CloseInitiator::Peer,
                        });
                    }
                    _ => Ok(()),
                };
                if delivered.is_err() {
                    return None;
                }
            }
        };

        // `recv` and the stop signal are both cancel-safe, and the write runs in
        // the branch body, so no write is ever cancelled either.
        let write = async {
            loop {
                crate::asyncrt::select_biased! {
                    "a stop signal that ties an outbound frame prevents one more socket write";
                    _ = &mut stopped => return None,
                    output = outputs.next_frame() => {
                        let output = output?;
                        let closed = match &output {
                            crate::ws_registry::WsOut::Close(code, reason) => Some(PumpClose {
                                state: if outbound_close_is_clean {
                                    (*code, reason.clone(), true)
                                } else {
                                    (1006, String::new(), false)
                                },
                                initiator: CloseInitiator::Application,
                            }),
                            _ => None,
                        };
                        if !write_ws_out(&writer, output).await { return closed; }
                    }
                }
            }
        };

        let mut read = std::pin::pin!(read);
        let mut write = std::pin::pin!(write);
        crate::asyncrt::select! {
            result = &mut read => {
                if let Some(details) = result { close = details; }
                // Stop the writer between frames rather than dropping it, so a
                // frame it started reaches the socket whole.
                let _ = stop_writer.send(());
                let _ = write.await;
            }
            result = &mut write => {
                if let Some(details) = result { close = details; }
                // The read is dropped here. That is safe only because the pump
                // is over and the socket is never read again.
            }
        }
    }
    (close, writer)
}

/// Carry a client socket into the top-level Worker request that returned it.
///
/// A Durable Object has a stable scope, so its frames can return through a
/// later cell dispatch. A stateless Worker has no such address. Its pending
/// `__ws_next` operation therefore keeps this request and isolate resident,
/// and this task carries each client frame through that operation's queue.
async fn worker_websocket_task<S>(
    worker: crate::ws_registry::WorkerWebSocket,
    mut socket: fastwebsockets::WebSocket<S>,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    socket.set_auto_close(false);
    let id = worker.id();
    let inbound = worker.inbound();
    let (outbound, mut outputs) = mpsc::unbounded_channel();
    crate::ws_registry::ws_register(id, outbound);
    let (close, writer) = pump_cell_socket(socket, &mut outputs, true, move |data| {
        let inbound = inbound.clone();
        async move {
            inbound
                .send(data.into())
                .await
                .map_err(|_| anyhow::anyhow!("Worker stopped reading WebSocket"))
        }
    })
    .await;
    if close.initiator == CloseInitiator::Peer {
        echo_websocket_close(&writer, &close.state, false).await;
    }
    let _ = worker
        .inbound()
        .send_close(close.state.0, close.state.1, close.state.2);
}

pub(super) async fn websocket_task<S>(
    app: AppHandle,
    target: crate::engine_api::WsTarget,
    mut socket: fastwebsockets::WebSocket<S>,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    socket.set_auto_close(false);
    let route = SocketRoute::of(&target);
    let (outbound, mut outputs) = mpsc::unbounded_channel();
    crate::ws_registry::ws_register(target.id, outbound);
    // A close the cell sends does not become the close state here: the echo
    // below decides what the peer observes, so the pump must not claim the
    // close was clean.
    let (close, writer) = {
        let app = &app;
        let route = &route;
        let id = target.id;
        pump_cell_socket(socket, &mut outputs, false, move |data| {
            dispatch_ws_message(app, route, id, data)
        })
        .await
    };
    if let Err(error) = dispatch_ws_closed(
        &app,
        &route,
        target.id,
        close.state.0,
        close.state.1.clone(),
        close.state.2,
    )
    .await
    {
        tracing::warn!(
            %error,
            scope = %target.scope,
            websocket = target.id,
            "WebSocket close dispatch failed"
        );
    }

    // The close handler is allowed to choose the response code and reason.
    // Its output is queued while dispatch_ws_closed drives the application, so flush it
    // before unregistering the socket or considering a protocol-level echo.
    //
    // Its output can also still be behind the output gate: the handler may
    // read, and what it reads can belong to a write another request has not
    // proved durable yet. The drain below does not block, so a frame still in
    // flight leaves `handler_sent_close` false and the peer is answered with
    // the echo of its own close -- a clean close carrying the wrong reason,
    // which is indistinguishable from the handler choosing it.
    //
    // Bounded, and skipped outright on a draining node. The drain loop polls
    // the gate calls it already dispatched but never receives a new one: it
    // has no `gate_rx` arm. A ticket taken after the main loop broke is sent
    // to a live but unread channel and parks for good, so waiting on it here
    // would hold the socket task open until the drain hits its deadline. The
    // bound covers the same park reached the other way: `is_draining` is read
    // once, and shutdown can begin between that read and the wait. Giving up
    // costs the reason the handler chose, never a frame the gate has not
    // cleared -- the drain below still finds nothing, the echo still answers
    // the peer, and a frame released later lands on a socket that is gone.
    if !app.is_draining() {
        let waited = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            crate::ws_registry::ws_await_flushes(target.id),
        )
        .await;
        if waited.is_err() {
            tracing::warn!(
                scope = %target.scope,
                websocket = target.id,
                "gave up waiting for the close handler's frames"
            );
        }
    }
    let mut handler_sent_close = false;
    while let Ok(output) = outputs.try_recv() {
        handler_sent_close |= matches!(output, crate::ws_registry::WsOut::Close(_, _));
        if !write_ws_out(&writer, output).await {
            break;
        }
    }
    echo_websocket_close(&writer, &close.state, handler_sent_close).await;
    app.websocket_closed(route.cell().to_string(), target.id);
    crate::ws_registry::ws_unregister(target.id);
}

/// Headers that the WebSocket server must compute or remove for a 101.
///
/// `fastwebsockets` creates its response before the Worker runs, so blindly
/// appending the Worker's response afterwards can replace the accept hash or
/// restore framing fields that an upgrade cannot carry. This is the exclusion
/// set in kj's `acceptWebSocket`: it forces the three handshake fields, drops
/// the obsolete or request-only fields, and drops `Sec-WebSocket-Extensions`.
fn forwards_worker_websocket_header(name: &str) -> bool {
    !matches!(
        name.to_ascii_lowercase().as_str(),
        "connection"
            | "upgrade"
            | "sec-websocket-accept"
            | "keep-alive"
            | "te"
            | "trailer"
            | "content-length"
            | "transfer-encoding"
            | "sec-websocket-key"
            | "sec-websocket-version"
            | "sec-websocket-extensions"
    )
}

pub(crate) async fn handle_websocket<B>(mut request: Request<B>, app: AppHandle) -> HttpReply
where
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: std::error::Error + Send + Sync + 'static,
{
    let started = Instant::now();
    let cancellation = crate::runtime::RequestCancellationLifetime::stateless();
    let request_id = cancellation.request_id();
    let (mut upgrade_response, upgrade) = match fastwebsockets::upgrade::upgrade(&mut request) {
        Ok(upgrade) => upgrade,
        Err(error) => return response(StatusCode::BAD_REQUEST, format!("ws upgrade: {error}")),
    };
    let runtime = app.runtime.as_ref().expect("WebSocket runtime checked");
    let body_started = Instant::now();
    let (url, method, body, headers) = match request_payload(
        request,
        app.trust_forwarded_headers,
        app.max_request_body_bytes,
    )
    .await
    {
        Ok(payload) => payload,
        Err(response) => return *response,
    };
    let body_read_us = body_started.elapsed().as_micros() as u64;
    let worker_started = Instant::now();
    let mut worker_response = match runtime
        .fetch_worker_pool(url, method, body.into(), headers, cancellation)
        .await
    {
        Ok(response) => response,
        Err(error) => {
            emit_websocket_connection_timing(
                runtime,
                request_id,
                started,
                body_read_us,
                worker_started.elapsed().as_micros() as u64,
                WebSocketConnectionOutcome {
                    outcome: "worker_error",
                    route: "",
                    scope: "",
                    status: StatusCode::INTERNAL_SERVER_ERROR.as_u16(),
                },
            );
            return response(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Worker failed: {error:#}"),
            );
        }
    };
    let worker_dispatch_us = worker_started.elapsed().as_micros() as u64;
    let websocket = match worker_response.websocket.take() {
        Some(websocket) => match PendingWebSocket::new(websocket) {
            Ok(websocket) => websocket,
            Err(error) => {
                return response(
                    StatusCode::BAD_GATEWAY,
                    format!("tunneled WebSocket upgrade: {error}"),
                );
            }
        },
        None => {
            emit_websocket_connection_timing(
                runtime,
                request_id,
                started,
                body_read_us,
                worker_dispatch_us,
                WebSocketConnectionOutcome {
                    outcome: "rejected",
                    route: "",
                    scope: "",
                    status: worker_response.status,
                },
            );
            return runtime_response(worker_response, false);
        }
    };
    let target = websocket.target();
    if worker_response.status != 101 {
        emit_websocket_connection_timing(
            runtime,
            request_id,
            started,
            body_read_us,
            worker_dispatch_us,
            WebSocketConnectionOutcome {
                outcome: "rejected",
                route: "",
                scope: target.map_or("", |target| target.scope.as_str()),
                status: worker_response.status,
            },
        );
        if let Some(target) = target {
            reject_accepted_websocket(&app, target, "unsupported WebSocket route").await;
        }
        return response(StatusCode::BAD_GATEWAY, "unsupported WebSocket route");
    }
    // Workerd shallow-copies the Worker's complete header list into
    // `acceptWebSocket`, which preserves duplicate application fields such as
    // `Set-Cookie`. Validate the complete batch before changing the response,
    // because returning a partially copied handshake is never useful.
    let mut worker_headers = Vec::new();
    for (name, value) in &worker_response.headers {
        if !forwards_worker_websocket_header(name) {
            continue;
        }
        let parsed = hyper::header::HeaderName::from_bytes(name.as_bytes())
            .ok()
            .zip(hyper::header::HeaderValue::from_str(value).ok());
        let Some(header) = parsed else {
            let reason = format!("invalid WebSocket response header: {name}");
            emit_websocket_connection_timing(
                runtime,
                request_id,
                started,
                body_read_us,
                worker_dispatch_us,
                WebSocketConnectionOutcome {
                    outcome: "rejected",
                    route: "",
                    scope: target.map_or("", |target| target.scope.as_str()),
                    status: StatusCode::BAD_GATEWAY.as_u16(),
                },
            );
            if let Some(target) = target {
                reject_accepted_websocket(&app, target, &reason).await;
            }
            return response(StatusCode::BAD_GATEWAY, "invalid WebSocket response header");
        };
        worker_headers.push(header);
    }
    for (name, value) in worker_headers {
        upgrade_response.headers_mut().append(name, value);
    }
    emit_websocket_connection_timing(
        runtime,
        request_id,
        started,
        body_read_us,
        worker_dispatch_us,
        WebSocketConnectionOutcome {
            outcome: "accepted",
            route: match target {
                Some(target) if target.tunnel.is_some() => "remote",
                Some(_) => "local",
                None if matches!(websocket, PendingWebSocket::Shared(_)) => "shared",
                None => "worker",
            },
            scope: target.map_or("", |target| target.scope.as_str()),
            status: 101,
        },
    );
    let task_app = app.clone();
    let task = Box::pin(run_websocket_upgrade(task_app, upgrade, websocket));
    if app.websockets.send(task).is_err() {
        return response(
            StatusCode::SERVICE_UNAVAILABLE,
            "WebSocket executor stopped",
        );
    }
    upgrade_response.map(|body| body.map_err(|never| match never {}).boxed_unsync())
}

/// Finish the client upgrade through the same owned response value that
/// survives validation. Keeping this work in one future makes a failed client
/// upgrade and a cancelled executor task drop the same owned response.
async fn run_websocket_upgrade(
    task_app: AppHandle,
    upgrade: fastwebsockets::upgrade::UpgradeFut,
    websocket: PendingWebSocket,
) {
    match (upgrade.await, websocket) {
        (Ok(socket), PendingWebSocket::Worker(worker)) => {
            worker_websocket_task(worker, socket).await;
        }
        (Ok(socket), PendingWebSocket::Tunnel { upgrade, .. }) => {
            if let Err(error) = super::peer_tunnel::splice(socket.into_inner(), upgrade).await {
                eprintln!("cellar tunneled WebSocket splice ended: {error:#}");
            }
        }
        (Ok(socket), PendingWebSocket::Cell(target)) => {
            websocket_task(task_app, target, socket).await;
        }
        (Ok(socket), PendingWebSocket::Shared(shared)) => {
            super::shared_websocket::session_task(*shared, socket).await;
        }
        (Err(error), PendingWebSocket::Shared(shared)) => {
            eprintln!("cellar shared WebSocket upgrade failed: {error}");
            super::shared_websocket::abandon(*shared).await;
        }
        (Err(error), PendingWebSocket::Worker(_)) => {
            eprintln!("cellar Worker WebSocket upgrade failed: {error}");
        }
        (Err(error), PendingWebSocket::Cell(target)) => {
            eprintln!("cellar WebSocket upgrade failed: {error}");
            finish_websocket(&task_app, &target, 1006, String::new(), false).await;
        }
        (Err(error), PendingWebSocket::Tunnel { .. }) => {
            eprintln!("cellar tunneled WebSocket upgrade failed: {error}");
        }
    }
}

#[cfg(all(test, cellar_internal_tests))]
pub(super) async fn run_websocket_upgrade_for_test(
    task_app: AppHandle,
    upgrade: fastwebsockets::upgrade::UpgradeFut,
    websocket: HttpResponseWebSocket,
) {
    let websocket = PendingWebSocket::new(websocket).unwrap();
    run_websocket_upgrade(task_app, upgrade, websocket).await;
}

struct WebSocketConnectionOutcome<'a> {
    outcome: &'a str,
    route: &'a str,
    scope: &'a str,
    status: u16,
}

fn emit_websocket_connection_timing(
    runtime: &RuntimeManager,
    request_id: crate::engine_api::RequestId,
    started: Instant,
    body_read_us: u64,
    worker_dispatch_us: u64,
    event_outcome: WebSocketConnectionOutcome<'_>,
) {
    let WebSocketConnectionOutcome {
        outcome,
        route,
        scope,
        status,
    } = event_outcome;
    tracing::debug!(
        target: "timing",
        event = "websocket_connection_timing",
        outcome,
        route,
        scope,
        request_id = %crate::engine_api::request_id_string(request_id),
        node = runtime.node(),
        region = runtime.region(),
        runtime_version = env!("CARGO_PKG_VERSION"),
        status,
        total_us = started.elapsed().as_micros() as u64,
        body_read_us,
        worker_dispatch_us,
        "WebSocket connection resolved"
    );
}

// Both cell socket loops had the same hazard as the tunnel: they read the socket
// in the same select! as the cell's outbound queue, so an outbound frame that
// won the race dropped a read in progress. A lost frame keeps the workload
// ledger exact while delivery is not, so frame-level observation is required.
#[cfg(all(test, cellar_internal_tests))]
mod socket_cancel_private {
    include!(env!("CELLAR_CONFORMANCE_SOCKET_CANCEL_TESTS"));
}
