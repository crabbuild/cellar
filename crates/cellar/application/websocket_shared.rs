// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Shared-group WebSocket sessions: replicated rows, staged frames and the
//! release gate. Rows live in the private Raft image; transports stay with the
//! node-local session owner. A frame leaves only after a framework checkpoint
//! proves the invocation's preceding writes and its leader term is current.
//! See `docs/design/multi-raft/cell-groups/websocket-sessions.md`.
use super::{consensus::CommandFailure, Context};
use crate::storage::websocket_sessions::{self as rows, SessionRow};
use crate::ws_registry::WsOut;
use crate::ws_shared::{SessionFence, SessionKey};
use anyhow::{ensure, Result};
use rand::RngCore as _;
use std::sync::{Arc, Mutex};

/// The executing invocation's session scope, installed by the shared-group
/// command before application code runs.
#[derive(Clone)]
pub(crate) struct Scope {
    pub cell: [u8; 32],
    pub owner: [u8; 32],
    pub fence: Arc<dyn SessionFence>,
    /// The ingress nonce of an upgrade fetch reserved on this node.
    pub upgrade: Option<[u8; 16]>,
}

#[derive(Default)]
struct Staged {
    frames: Vec<(u64, WsOut)>,
    opened: Option<u64>,
    auto_response: Option<Option<(String, String)>>,
}

/// Per-invocation session state. It never outlives one shared-group command.
#[derive(Default)]
pub(crate) struct Invocation {
    scope: Mutex<Option<Scope>>,
    staged: Mutex<Staged>,
}

pub(crate) fn install(context: &Context, scope: Scope) {
    *context.state.shared_websocket.scope.lock().unwrap() = Some(scope);
}

pub(crate) fn is_shared(context: &Context) -> bool {
    context.raft_storage.is_some()
}

fn scope(context: &Context) -> Result<Scope> {
    context.check_binding_turn()?;
    context
        .state
        .shared_websocket
        .scope
        .lock()
        .unwrap()
        .clone()
        .ok_or_else(|| CommandFailure::UnsupportedCapability.into())
}

fn key(scope: &Scope, id: u64) -> SessionKey {
    SessionKey {
        cell: scope.cell,
        id,
    }
}

fn opened(context: &Context) -> Option<u64> {
    context.state.shared_websocket.staged.lock().unwrap().opened
}

/// Allocate a server id that no live session of this cell uses.
pub(crate) fn new_id(context: &Context) -> Result<u64> {
    scope(context)?;
    let mut rng = crate::asyncrt::rng("shared-websocket-id");
    for _ in 0..8 {
        let id = rng.next_u64();
        if id != 0 && rows::load(id)?.is_none() {
            return Ok(id);
        }
    }
    Err(CommandFailure::Overloaded.into())
}

/// A row is live for this invocation when its owner is the executing leader
/// term and the node still holds its transport, or this upgrade is opening it.
fn live(context: &Context, scope: &Scope, row: &SessionRow) -> bool {
    row.owner == scope.owner
        && (opened(context) == Some(row.id)
            || crate::asyncrt::services()
                .websockets()
                .shared()
                .owns(&key(scope, row.id), &scope.owner))
}

pub(crate) fn load(context: &Context, id: u64) -> Result<Option<SessionRow>> {
    let scope = scope(context)?;
    Ok(rows::load(id)?.filter(|row| live(context, &scope, row)))
}

pub(crate) fn list(context: &Context, tag: Option<&str>) -> Result<Vec<SessionRow>> {
    let scope = scope(context)?;
    Ok(rows::list(&scope.owner, tag)?
        .into_iter()
        .filter(|row| live(context, &scope, row))
        .collect())
}

/// Accept the one hibernatable server socket of an upgrade fetch.
pub(crate) fn accept(
    context: &Context,
    id: u64,
    tags: Vec<String>,
    attachment: Option<Vec<u8>>,
) -> Result<()> {
    let scope = scope(context)?;
    ensure!(
        scope.upgrade.is_some(),
        "shared-group WebSockets are accepted only by an upgrade fetch"
    );
    let mut staged = context.state.shared_websocket.staged.lock().unwrap();
    ensure!(
        staged.opened.is_none_or(|opened| opened == id),
        "an upgrade fetch accepts at most one WebSocket"
    );
    if staged.opened == Some(id) {
        return Ok(());
    }
    rows::open(&SessionRow {
        id,
        owner: scope.owner,
        protocol: String::new(),
        tags,
        attachment,
        opened_ms: crate::asyncrt::wall_ms(),
    })?;
    staged.opened = Some(id);
    Ok(())
}

/// Stage one outbound frame behind this invocation's release gate.
pub(crate) fn stage(context: &Context, id: u64, frame: WsOut) -> Result<()> {
    let scope = scope(context)?;
    ensure!(
        rows::load(id)?.is_some_and(|row| live(context, &scope, &row)),
        "WebSocket is not open in this leader term"
    );
    context
        .state
        .shared_websocket
        .staged
        .lock()
        .unwrap()
        .frames
        .push((id, frame));
    Ok(())
}

pub(crate) fn set_attachment(context: &Context, id: u64, attachment: &[u8]) -> Result<()> {
    let scope = scope(context)?;
    ensure!(
        rows::load(id)?.is_some_and(|row| live(context, &scope, &row)),
        "WebSocket is not open in this leader term"
    );
    rows::set_attachment(id, &scope.owner, Some(attachment))
}

/// Record the subprotocol the upgrade response negotiated.
pub(crate) fn set_protocol(context: &Context, id: u64, protocol: &str) -> Result<()> {
    let scope = scope(context)?;
    ensure!(
        opened(context) == Some(id),
        "only the opening upgrade negotiates a WebSocket protocol"
    );
    rows::set_protocol(id, &scope.owner, protocol)
}

pub(crate) fn auto_response(context: &Context) -> Result<Option<(String, String)>> {
    scope(context)?;
    if let Some(changed) = &context
        .state
        .shared_websocket
        .staged
        .lock()
        .unwrap()
        .auto_response
    {
        return Ok(changed.clone());
    }
    rows::auto_response()
}

pub(crate) fn set_auto_response(context: &Context, pair: Option<(String, String)>) -> Result<()> {
    scope(context)?;
    rows::set_auto_response(
        pair.as_ref()
            .map(|(request, response)| (request.as_str(), response.as_str())),
    )?;
    context
        .state
        .shared_websocket
        .staged
        .lock()
        .unwrap()
        .auto_response = Some(pair);
    Ok(())
}

pub(crate) fn auto_response_timestamp(context: &Context, id: u64) -> Result<Option<f64>> {
    let scope = scope(context)?;
    Ok(crate::asyncrt::services()
        .websockets()
        .shared()
        .auto_response_timestamp(&key(&scope, id)))
}

/// Delete rows that an earlier leader term accepted, and rows of this term
/// whose transports this node no longer holds. Either transport is gone; the
/// deletion commits with this invocation through consensus.
pub(crate) fn purge_stale(context: &Context) -> Result<()> {
    let scope = scope(context)?;
    rows::purge_stale(&scope.owner)?;
    let live = crate::asyncrt::services()
        .websockets()
        .shared()
        .live_ids(&scope.cell, &scope.owner);
    rows::purge_lost(&scope.owner, &live)?;
    Ok(())
}

/// Whether an inbound event may enter the handler: the row is owned by this
/// leader term and this node's transport presented the session's token.
pub(crate) fn admit_event(context: &Context, id: u64, token: &[u8; 32]) -> Result<bool> {
    let scope = scope(context)?;
    let sessions = crate::asyncrt::services().websockets().shared();
    Ok(rows::load(id)?.is_some_and(|row| row.owner == scope.owner)
        && sessions.authenticates(&key(&scope, id), &scope.owner, token))
}

/// Remove a closed session's row after its close callback returned.
pub(crate) fn remove(context: &Context, id: u64) -> Result<()> {
    scope(context)?;
    rows::remove(id)?;
    Ok(())
}

/// Release staged frames after the handler returned successfully. A failed
/// proof closes the cell's local sessions with 1011; a revoked term with 1012.
pub(crate) async fn release(context: &Context) -> Result<()> {
    let Some(scope) = context.state.shared_websocket.scope.lock().unwrap().clone() else {
        return Ok(());
    };
    let staged = std::mem::take(&mut *context.state.shared_websocket.staged.lock().unwrap());
    if staged.frames.is_empty() && staged.opened.is_none() && staged.auto_response.is_none() {
        return Ok(());
    }
    let sessions = crate::asyncrt::services().websockets().shared();
    if let Err(error) = context.storage()?.confirm_checkpoint().await {
        sessions.close_cell(&scope.cell, 1011, "durability unproven");
        return Err(error);
    }
    if !scope.fence.current() {
        sessions.close_cell(&scope.cell, 1012, "service restart");
        return Err(CommandFailure::Unavailable.into());
    }
    if let (Some(id), Some(nonce)) = (staged.opened, scope.upgrade) {
        sessions.install(nonce, key(&scope, id), scope.owner, scope.fence.clone())?;
        // A new transport starts from the replicated pair this term observes.
        sessions.set_auto_response(scope.cell, rows::auto_response()?);
    }
    if let Some(pair) = staged.auto_response {
        sessions.set_auto_response(scope.cell, pair);
    }
    let mut batches: Vec<(u64, Vec<WsOut>)> = Vec::new();
    for (id, frame) in staged.frames {
        match batches.iter_mut().find(|(batch, _)| *batch == id) {
            Some((_, frames)) => frames.push(frame),
            None => batches.push((id, vec![frame])),
        }
    }
    for (id, frames) in batches {
        // A session that closed meanwhile simply drops its released frames.
        let _ = sessions.deliver(&key(&scope, id), &scope.owner, frames);
    }
    Ok(())
}
