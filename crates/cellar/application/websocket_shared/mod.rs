// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Shared-group WebSocket sessions: replicated rows, staged output, two-phase
//! delivery and lease probes. Rows live in the private Raft image; transports
//! stay with the ingress process that owns them. A frame reaches a client only
//! after its owner prepared it, a framework checkpoint proved the invocation's
//! writes, and the executing leader term is still current. The node-level
//! [`Prober`] renews owners between lease commands. See
//! `docs/design/multi-raft/cell-groups/websocket-sessions.md`.
use super::{consensus::CommandFailure, Context};
use crate::raft::cell_groups::CellActivationFence;
use crate::storage::websocket_sessions::{self as rows, SessionRow};
use crate::ws_registry::WsOut;
use crate::ws_shared::{Action, Batch, Outcome, Owner, SessionKey, Term};
use anyhow::{ensure, Result};
use rand::RngCore as _;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};

mod prober;
pub(crate) use prober::Prober;

/// How often a cell's lease command probes each session owner. Between lease
/// commands, the node-level prober renews owners without a command.
pub(crate) const LEASE_INTERVAL_MS: i64 = 60_000;
/// While an owner has failed probes, the lease command probes again after this.
pub(crate) const RETRY_INTERVAL_MS: i64 = 10_000;
/// Consecutive failed probes after which an owner's sessions are lost.
pub(crate) const LOST_AFTER_FAILURES: u32 = 3;
/// The framework work reason that runs session leases.
pub(crate) const LEASE_REASON: &str = "websocket-lease";
/// The longest one leader-to-owner exchange may take.
const EXCHANGE_MS: u64 = 5_000;

/// The leader replica executing this invocation.
#[derive(Clone)]
pub(crate) struct Leader {
    pub fence: Arc<CellActivationFence>,
    pub term: Term,
}

impl Leader {
    pub(crate) fn new(fence: CellActivationFence) -> Self {
        let term = Term {
            group: crate::ws_shared::group_digest(&fence.replica().scope),
            term: fence.leader_term(),
        };
        Self {
            fence: Arc::new(fence),
            term,
        }
    }
}

/// An upgrade fetch's reservation nonce and descriptor.
#[derive(Clone, Copy)]
pub(crate) struct Upgrade {
    pub nonce: [u8; 16],
    pub owner: Owner,
    pub token: [u8; 32],
    pub sse: bool,
}

/// The executing invocation's session scope, installed by the shared-group
/// command before application code runs.
#[derive(Clone)]
pub(crate) struct Scope {
    pub cell: [u8; 32],
    pub leader: Leader,
    /// This process as a session owner.
    pub local: Owner,
    pub upgrade: Option<Upgrade>,
    /// The cell's own address, where sessions it dials submit their events.
    pub route: Option<crate::ws_shared::Route>,
}

#[derive(Default)]
struct Staged {
    frames: Vec<(u64, WsOut)>,
    bytes: usize,
    opened: Option<u64>,
    /// Sessions this invocation dialed; each reservation holds its connection.
    dialed: Vec<(u64, crate::ws_shared::Reservation)>,
    auto_response: Option<Option<(String, String)>>,
    /// This invocation opened or removed a row, so the renewal index changes.
    rows_changed: bool,
}

/// Per-invocation session state. It never outlives one shared-group command.
#[derive(Default)]
pub(crate) struct Invocation {
    scope: Mutex<Option<Scope>>,
    staged: Mutex<Staged>,
}

/// One exchange's result, distinguishing an owner whose process is gone.
enum Delivery {
    Outcome(Outcome),
    /// Another process now holds the owner's node: its transports are gone.
    Gone,
    /// This process refused the exchange before sending it, for lack of
    /// transport capacity or while closing. It says nothing about the owner.
    Busy,
    Failed,
}

pub(crate) fn install(context: &Context, scope: Scope) {
    *context.state.shared_websocket.scope.lock().unwrap() = Some(scope);
}

pub(crate) fn is_shared(context: &Context) -> bool {
    context.raft_storage.is_some()
}

pub(super) fn scope(context: &Context) -> Result<Scope> {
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

fn shared() -> Arc<crate::ws_shared::SharedSessions> {
    crate::asyncrt::services().websockets().shared()
}

/// Re-index the cell's live rows for renewal under this invocation's leader
/// term. The index is only a renewal hint: lease commands probe rows
/// authoritatively, so a failed refresh never fails the command.
fn index(scope: &Scope) {
    let prober = crate::asyncrt::services().websocket_prober();
    match rows::owners() {
        Ok(owners) => prober.refresh(scope, owners),
        Err(error) => {
            tracing::warn!(target: "cellar::websocket::shared", %error, "session renewal index not refreshed");
        }
    }
}

fn arm_lease(due: i64) -> Result<()> {
    crate::storage::raft_native_work(|db| {
        crate::application::consensus::native_work::arm_maintenance(db, LEASE_REASON, due)
    })
}

/// Allocate a server id that no session row of this cell uses.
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

/// A live row of this cell, wherever its owner is.
pub(crate) fn load(context: &Context, id: u64) -> Result<Option<SessionRow>> {
    scope(context)?;
    Ok(rows::load(id)?.filter(|row| !row.lost))
}

pub(crate) fn list(context: &Context, tag: Option<&str>) -> Result<Vec<SessionRow>> {
    scope(context)?;
    rows::list(tag)
}

/// Accept the one hibernatable server socket of an upgrade fetch. The row
/// names the ingress process that will hold the transport.
pub(crate) fn accept(
    context: &Context,
    id: u64,
    tags: Vec<String>,
    attachment: Option<Vec<u8>>,
) -> Result<()> {
    accept_session(context, id, tags, attachment, false)
}

pub(super) fn accept_sse(context: &Context, id: u64, tags: Vec<String>) -> Result<()> {
    accept_session(context, id, tags, None, true)
}

fn accept_session(
    context: &Context,
    id: u64,
    tags: Vec<String>,
    attachment: Option<Vec<u8>>,
    sse: bool,
) -> Result<()> {
    let scope = scope(context)?;
    let upgrade = scope
        .upgrade
        .filter(|upgrade| upgrade.sse == sse)
        .ok_or(CommandFailure::UnsupportedCapability)?;
    let mut staged = context.state.shared_websocket.staged.lock().unwrap();
    ensure!(
        staged.opened.is_none_or(|opened| opened == id),
        "a shared fetch accepts at most one session"
    );
    if staged.opened == Some(id) {
        return Ok(());
    }
    rows::open(&SessionRow {
        id,
        owner: upgrade.owner,
        token: upgrade.token,
        protocol: if sse {
            super::http::sse::PROTOCOL.into()
        } else {
            String::new()
        },
        tags,
        attachment,
        opened_ms: crate::asyncrt::wall_ms(),
        lost: false,
    })?;
    arm_lease(crate::asyncrt::wall_ms().saturating_add(LEASE_INTERVAL_MS))?;
    staged.opened = Some(id);
    staged.rows_changed = true;
    Ok(())
}

/// Stage one outbound frame behind this invocation's delivery gate.
pub(crate) fn stage(context: &Context, id: u64, frame: WsOut) -> Result<()> {
    scope(context)?;
    ensure!(
        rows::load(id)?.is_some_and(|row| !row.lost),
        "WebSocket is not open"
    );
    let mut staged = context.state.shared_websocket.staged.lock().unwrap();
    let bytes = staged
        .bytes
        .saturating_add(crate::ws_shared::frame_bytes(&frame));
    ensure!(
        bytes <= crate::ws_shared::MAX_BATCH_BYTES,
        CommandFailure::Overloaded
    );
    staged.bytes = bytes;
    staged.frames.push((id, frame));
    Ok(())
}

pub(crate) fn set_attachment(context: &Context, id: u64, attachment: &[u8]) -> Result<()> {
    scope(context)?;
    rows::set_attachment(id, Some(attachment))
}

/// Record the subprotocol the upgrade response negotiated.
pub(crate) fn set_protocol(context: &Context, id: u64, protocol: &str) -> Result<()> {
    scope(context)?;
    ensure!(
        protocol != super::http::sse::PROTOCOL,
        CommandFailure::UnsupportedCapability
    );
    ensure!(
        context.state.shared_websocket.staged.lock().unwrap().opened == Some(id),
        "only the opening upgrade negotiates a WebSocket protocol"
    );
    rows::set_protocol(id, protocol)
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

/// The owner's latest reported auto-response time for a session.
pub(crate) fn auto_response_timestamp(context: &Context, id: u64) -> Result<Option<f64>> {
    let scope = scope(context)?;
    let Some(row) = rows::load(id)?.filter(|row| !row.lost) else {
        return Ok(None);
    };
    let sessions = shared();
    Ok(if row.owner == scope.local {
        sessions.auto_response_at(&key(&scope, id))
    } else {
        sessions.observed(&key(&scope, id))
    })
}

/// Whether an inbound event may enter the handler: the row is live and the
/// event presents the token whose hash the row stores.
pub(crate) fn admit_event(
    context: &Context,
    session: u64,
    token: &[u8; 32],
    auto_response_at: Option<f64>,
) -> Result<bool> {
    let scope = scope(context)?;
    let admitted = rows::load(session)?
        .is_some_and(|row| !row.lost && row.token == crate::ws_shared::token_hash(token));
    if admitted {
        shared().observe(key(&scope, session), auto_response_at);
        // A cell's first session event in a leader term indexes it for
        // renewal, so owners need not wait for its next lease command.
        if !crate::asyncrt::services().websocket_prober().covers(&scope) {
            index(&scope);
        }
    }
    Ok(admitted)
}

/// Remove a closed session's row after its close callback returned.
pub(crate) fn remove(context: &Context, id: u64) -> Result<()> {
    let scope = scope(context)?;
    rows::remove(id)?;
    shared().forget(&key(&scope, id));
    context
        .state
        .shared_websocket
        .staged
        .lock()
        .unwrap()
        .rows_changed = true;
    Ok(())
}

/// Run the cell's lease work now if it has sessions, for a lease event.
/// Returns whether it armed the work.
pub(crate) fn wake_lease(context: &Context) -> Result<bool> {
    scope(context)?;
    if !rows::any()? {
        return Ok(false);
    }
    arm_lease(crate::asyncrt::wall_ms())?;
    Ok(true)
}

async fn exchange(scope: &Scope, owner: &Owner, action: Action, deadline: u64) -> Delivery {
    if owner == &scope.local {
        return Delivery::Outcome(shared().apply(scope.cell, scope.leader.term, action));
    }
    let attempt = async {
        let identity = crate::ws_shared::owner_identity(owner)?;
        let cells = crate::asyncrt::services()
            .raft_lifecycle()
            .application_service()?;
        let replica = scope.leader.fence.replica().clone();
        Ok::<_, anyhow::Error>(
            cells
                .transport()
                .session_exchange(
                    crate::raft::transport::SessionSource {
                        leader: &replica,
                        schema: scope.leader.fence.schema_digest(),
                        term: scope.leader.term.term,
                        cell: scope.cell,
                    },
                    &identity,
                    action,
                    deadline,
                )
                .await,
        )
    };
    match attempt.await {
        Ok(Ok(outcome)) => Delivery::Outcome(outcome),
        Ok(Err(crate::raft::transport::TransportError::StalePeer)) => Delivery::Gone,
        Ok(Err(
            crate::raft::transport::TransportError::Overloaded
            | crate::raft::transport::TransportError::Closed,
        )) => Delivery::Busy,
        Ok(Err(error)) => {
            tracing::warn!(target: "cellar::websocket::shared", ?error, "session exchange failed");
            Delivery::Failed
        }
        Err(error) => {
            tracing::warn!(target: "cellar::websocket::shared", %error, "session exchange unavailable");
            Delivery::Failed
        }
    }
}

fn exchange_deadline() -> u64 {
    crate::asyncrt::mono_ms().saturating_add(EXCHANGE_MS)
}

fn batch_id() -> u64 {
    let mut rng = crate::asyncrt::rng("shared-websocket-batch");
    loop {
        let id = rng.next_u64();
        if id != 0 {
            return id;
        }
    }
}

/// Abort prepared batches, best effort. A lost abort leaves its batch pending,
/// and the owner closes its targets when it cannot learn the outcome.
async fn abort(scope: &Scope, prepared: &[(Owner, u64)], close: Option<u16>) {
    let deadline = exchange_deadline();
    futures_util::future::join_all(
        prepared
            .iter()
            .map(|(owner, id)| exchange(scope, owner, Action::Abort(*id, close), deadline)),
    )
    .await;
}

/// Group staged output per owner, in staged order. Dialed opens belong to this
/// process; their reservations stay with the caller until delivery ends.
fn batches(
    scope: &Scope,
    staged: Staged,
    dialed: &[(u64, crate::ws_shared::Reservation)],
) -> Result<BTreeMap<Owner, Batch>> {
    let mut batches: BTreeMap<Owner, Batch> = BTreeMap::new();
    if let (Some(id), Some(upgrade)) = (staged.opened, scope.upgrade) {
        batches
            .entry(upgrade.owner)
            .or_default()
            .opens
            .push((id, upgrade.nonce));
    }
    for (id, reservation) in dialed {
        batches
            .entry(scope.local)
            .or_default()
            .opens
            .push((*id, reservation.nonce()));
    }
    let mut owners: HashMap<u64, Option<Owner>> = HashMap::new();
    for (id, frame) in staged.frames {
        let owner = match owners.get(&id) {
            Some(owner) => *owner,
            None => {
                let owner = rows::load(id)?.filter(|row| !row.lost).map(|row| row.owner);
                owners.insert(id, owner);
                owner
            }
        };
        // A session closed later in this invocation drops its output.
        if let Some(owner) = owner {
            batches.entry(owner).or_default().frames.push((id, frame));
        }
    }
    if let Some(pair) = staged.auto_response {
        for (owner, _) in rows::owners()? {
            batches.entry(owner).or_default().auto_response = Some(pair.clone());
        }
    } else if batches.values().any(|batch| !batch.opens.is_empty()) {
        // An owner learns the replicated pair with an open rather than at the
        // next lease probe, which may be a minute away. Commands of a cell
        // release in order, so this pair is current at its owner.
        let pair = rows::auto_response()?;
        for batch in batches.values_mut().filter(|batch| !batch.opens.is_empty()) {
            batch.auto_response = Some(pair.clone());
        }
    }
    Ok(batches)
}

/// Deliver staged output after the handler returned successfully. Owners
/// prepare it before the proof and deliver it after; see the module docs.
pub(crate) async fn release(context: &Context) -> Result<()> {
    let Some(scope) = context.state.shared_websocket.scope.lock().unwrap().clone() else {
        return Ok(());
    };
    let mut staged = std::mem::take(&mut *context.state.shared_websocket.staged.lock().unwrap());
    // Dialed connections close if this function returns before their release.
    let dialed = std::mem::take(&mut staged.dialed);
    let mut rows_changed = staged.rows_changed;
    if staged.frames.is_empty()
        && staged.opened.is_none()
        && dialed.is_empty()
        && staged.auto_response.is_none()
    {
        if rows_changed {
            index(&scope);
        }
        return Ok(());
    }
    let deadline = exchange_deadline();
    let prepares = batches(&scope, staged, &dialed)?
        .into_iter()
        .filter(|(_, batch)| !batch.is_empty())
        .map(|(owner, batch)| {
            let id = batch_id();
            let targets = batch.targets();
            let scope = &scope;
            async move {
                let delivery = exchange(scope, &owner, Action::Prepare(id, batch), deadline).await;
                (owner, id, targets, delivery)
            }
        });
    let mut prepared = Vec::new();
    let mut lost = Vec::new();
    let mut stale = false;
    for (owner, id, targets, delivery) in futures_util::future::join_all(prepares).await {
        match delivery {
            Delivery::Outcome(Outcome::Prepared | Outcome::Released) => prepared.push((owner, id)),
            Delivery::Outcome(Outcome::Stale) => stale = true,
            _ => lost.extend(targets),
        }
    }
    if stale {
        // A newer leader already reached an owner; this term cannot commit.
        tracing::warn!(target: "cellar::websocket::shared", term = scope.leader.term.term, "an owner accepted a newer leader term; output aborted");
        abort(&scope, &prepared, None).await;
        return Err(CommandFailure::Unavailable.into());
    }
    if !lost.is_empty() {
        // The committed state never lists a session that may have missed
        // committed output; the lease runs its close callback.
        rows::mark_lost(&lost)?;
        arm_lease(crate::asyncrt::wall_ms())?;
        rows_changed = true;
    }
    if let Err(error) = context.storage()?.confirm_checkpoint().await {
        tracing::warn!(target: "cellar::websocket::shared", %error, "output durability proof failed; prepared output closes with 1011");
        abort(&scope, &prepared, Some(1011)).await;
        return Err(error);
    }
    if !scope.leader.fence.term_current() {
        tracing::warn!(target: "cellar::websocket::shared", term = scope.leader.term.term, "leader term ended before release; prepared output closes with 1012");
        abort(&scope, &prepared, Some(1012)).await;
        return Err(CommandFailure::Unavailable.into());
    }
    let deadline = exchange_deadline();
    futures_util::future::join_all(
        prepared
            .iter()
            .map(|(owner, id)| exchange(&scope, owner, Action::Release(*id), deadline)),
    )
    .await;
    // A released dial was claimed at delivery; an unreleased one closes here.
    drop(dialed);
    if rows_changed {
        index(&scope);
    }
    Ok(())
}

/// Dial from this process for the executing cell. The dialing process owns the
/// session; its connection stays unread until the open is released.
pub(crate) async fn connect(
    context: &Context,
    url: String,
    protocols: Vec<String>,
    headers: Vec<(String, String)>,
    want_response: bool,
) -> Result<crate::application::websocket::UpgradeResponse> {
    let scope = scope(context)?;
    ensure!(scope.route.is_some(), CommandFailure::UnsupportedCapability);
    // The dial is an effect: prove the invocation's writes before it leaves.
    if let Err(error) = context.storage()?.confirm_checkpoint().await {
        tracing::warn!(target: "cellar::websocket::shared", %error, "dial durability proof failed");
        return Err(error);
    }
    ensure!(
        scope.leader.fence.term_current(),
        CommandFailure::Unavailable
    );
    let (reply, receive) = tokio::sync::oneshot::channel();
    crate::host_channels::outbound_ws_tx()
        .ok_or_else(|| anyhow::anyhow!("no outbound WebSocket channel"))?
        .send(crate::ws_registry::OutboundWsReq {
            scope: String::new(),
            id: crate::ws_registry::ws_next_id(),
            url: url.clone(),
            protocols,
            pull: None,
            headers,
            want_response,
            target: None,
            facet: None,
            shared: true,
            reply,
        })
        .map_err(|_| anyhow::anyhow!("outbound WebSocket channel closed"))?;
    let open = receive
        .await
        .map_err(|_| anyhow::anyhow!("WebSocket connector dropped"))??;
    if let Some(declined) = open.declined {
        return Ok(crate::application::websocket::UpgradeResponse::Declined(
            crate::engine_api::HttpResponse {
                status: declined.status,
                headers: declined.headers,
                body: declined.body,
                stream: None,
                websocket: None,
                write_position: None,
                observed_position: None,
            },
        ));
    }
    let dial = open
        .dialed
        .ok_or_else(|| anyhow::anyhow!("a shared dial returned no connection"))?;
    stage_dial(
        context,
        scope,
        dial.0,
        open.protocol.unwrap_or_default(),
        open.headers,
        (!want_response).then_some(url),
        Vec::new(),
    )
}

pub(crate) fn check_port_dial(context: &Context, tags: &[String]) -> Result<()> {
    rows::validate_tags(tags)?;
    let scope = scope(context)?;
    ensure!(scope.route.is_some(), CommandFailure::UnsupportedCapability);
    ensure!(
        scope.leader.fence.term_current(),
        CommandFailure::Unavailable
    );
    Ok(())
}

pub(crate) fn stage_port_dial(
    context: &Context,
    protocol: String,
    headers: Vec<(String, String)>,
    relay: Box<dyn crate::application::containers::ContainerPortRelay>,
    tags: Vec<String>,
) -> Result<crate::application::websocket::UpgradeResponse> {
    let scope = scope(context)?;
    let dial = Box::new(crate::daemon::PortDial::new(relay, protocol.clone()));
    stage_dial(context, scope, dial, protocol, Some(headers), None, tags)
}

fn stage_dial(
    context: &Context,
    scope: Scope,
    dial: Box<dyn crate::ws_shared::Dial>,
    protocol: String,
    headers: Option<Vec<(String, String)>>,
    url: Option<String>,
    tags: Vec<String>,
) -> Result<crate::application::websocket::UpgradeResponse> {
    rows::validate_protocol(&protocol)?;
    ensure!(
        protocol != super::http::sse::PROTOCOL,
        CommandFailure::UnsupportedCapability
    );
    let route = scope.route.ok_or(CommandFailure::UnsupportedCapability)?;
    let id = new_id(context)?;
    let expires = crate::asyncrt::mono_ms().saturating_add(EXCHANGE_MS.saturating_mul(12));
    let reservation = shared().reserve_dialed(expires, dial, route)?;
    rows::open(&SessionRow {
        id,
        owner: scope.local,
        token: reservation.token_hash(),
        protocol: protocol.clone(),
        tags,
        attachment: None,
        opened_ms: crate::asyncrt::wall_ms(),
        lost: false,
    })?;
    arm_lease(crate::asyncrt::wall_ms().saturating_add(LEASE_INTERVAL_MS))?;
    {
        let mut staged = context.state.shared_websocket.staged.lock().unwrap();
        staged.dialed.push((id, reservation));
        staged.rows_changed = true;
    }
    Ok(crate::application::websocket::UpgradeResponse::Upgraded(
        crate::application::websocket::WebSocket::dialed_shared(
            context, id, protocol, headers, url,
        ),
    ))
}

/// Probe every owner with its live rows. Rows a reachable owner does not hold,
/// rows of a replaced process and rows of an owner that failed too many
/// probes become lost. Returns the lowest lost session awaiting its callback.
pub(crate) async fn lease(context: &Context) -> Result<Option<u64>> {
    let scope = scope(context)?;
    let owners = rows::owners()?;
    let pair = rows::auto_response()?;
    let deadline = exchange_deadline();
    let probes = owners.iter().map(|(owner, ids)| {
        exchange(
            &scope,
            owner,
            Action::Probe(ids.clone(), pair.clone()),
            deadline,
        )
    });
    let sessions = shared();
    for ((owner, ids), delivery) in owners
        .iter()
        .zip(futures_util::future::join_all(probes).await)
    {
        match delivery {
            Delivery::Outcome(Outcome::Held(held)) => {
                rows::record_probe(owner, true)?;
                let held: HashSet<u64> = held
                    .into_iter()
                    .map(|(id, at)| {
                        sessions.observe(key(&scope, id), at);
                        id
                    })
                    .collect();
                let missing: Vec<u64> = ids
                    .iter()
                    .copied()
                    .filter(|id| !held.contains(id))
                    .collect();
                rows::mark_lost(&missing)?;
            }
            Delivery::Outcome(Outcome::Stale) => {
                // A newer leader already reached this owner.
                return Err(CommandFailure::Unavailable.into());
            }
            Delivery::Gone => {
                rows::mark_owner_lost(owner)?;
            }
            Delivery::Outcome(_) | Delivery::Busy | Delivery::Failed => {
                if rows::record_probe(owner, false)? >= LOST_AFTER_FAILURES {
                    rows::mark_owner_lost(owner)?;
                }
            }
        }
    }
    index(&scope);
    let Some(id) = rows::next_lost()? else {
        return Ok(None);
    };
    if rows::load(id)?.is_some_and(|row| row.protocol == super::http::sse::PROTOCOL) {
        remove(context, id)?;
        release(context).await?;
        return Ok(None);
    }
    Ok(Some(id))
}

fn next_probe_at(started_ms: i64, now: i64, interval: i64) -> i64 {
    started_ms.saturating_add(interval).max(now)
}

/// Re-arm at once for a lost session that still needs its callback. Measure
/// probe intervals from the start of the exchange so transport timeouts do
/// not extend the cadence that bounds owner-loss detection.
pub(crate) fn rearm_lease(started_ms: i64) -> Result<()> {
    let now = crate::asyncrt::wall_ms();
    if rows::next_lost()?.is_some() {
        arm_lease(now)
    } else if rows::any_failing()? {
        arm_lease(next_probe_at(started_ms, now, RETRY_INTERVAL_MS))
    } else if rows::any()? {
        arm_lease(next_probe_at(started_ms, now, LEASE_INTERVAL_MS))
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owner_loss_before_a_new_leader_indexes_the_cell_fits_the_lease() {
        let exchange = EXCHANGE_MS as i64;
        let mut probe = LEASE_INTERVAL_MS;
        for _ in 1..LOST_AFTER_FAILURES {
            probe = next_probe_at(probe, probe + exchange, RETRY_INTERVAL_MS);
        }
        assert_eq!(probe, 80_000);
        assert!(probe + exchange < crate::ws_shared::OWNER_LEASE_MS as i64);
    }
}
