// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Process-local state of shared-group WebSocket sessions.
//!
//! A session owner is the ingress process that holds a client transport. The
//! leader of the session's cell prepares each output batch here before its
//! durability proof and releases it after. A pending batch whose outcome can
//! no longer be known closes its targeted sessions instead of losing frames,
//! so a client sees its frames in order or a close. The owner refuses output
//! from an older leader term than one it already accepted for the cell. See
//! `docs/design/multi-raft/primitives.md`.
use crate::ws_registry::WsOut;
use anyhow::{ensure, Result};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};

/// Released frames one session may hold before its transport drains them.
/// A slow client that exceeds this bound is closed rather than buffered.
pub(crate) const MAX_PENDING_FRAMES: usize = 256;
/// Upgrade reservations one process may hold while their commands execute.
pub(crate) const MAX_RESERVATIONS: usize = 4096;
/// Frame bytes one invocation may stage and one delivery may carry. A batch
/// fits the transport's per-peer control budget with its framing.
pub(crate) const MAX_BATCH_BYTES: usize = 512 * 1024;
/// Session ids one delivery, probe or renewal may name: a cell's session bound.
pub(crate) const MAX_BATCH_IDS: usize = 1024;
/// An owner closes a cell's sessions after this long without leader contact.
/// It exceeds the 60-second lease command interval, so a cell whose current
/// leader has not yet indexed it for renewal keeps its sessions.
pub(crate) const OWNER_LEASE_MS: u64 = 90_000;

/// A session owner's exact process: node id, disk lineage and process
/// generation. A restarted node is a different owner.
pub(crate) type Owner = [u8; 48];

pub(crate) fn owner(identity: &cellule_logic::consensus::NodeIdentity) -> Owner {
    let mut owner = [0; 48];
    owner[..16].copy_from_slice(&identity.node.bytes());
    owner[16..32].copy_from_slice(&identity.disk.bytes());
    owner[32..].copy_from_slice(&identity.process.bytes());
    owner
}

pub(crate) fn owner_identity(owner: &Owner) -> Result<cellule_logic::consensus::NodeIdentity> {
    use cellule_logic::consensus::{DiskLineage, NodeId, ProcessGeneration};
    let part = |range: std::ops::Range<usize>| -> [u8; 16] {
        owner[range].try_into().expect("16-byte identity part")
    };
    Ok(cellule_logic::consensus::NodeIdentity {
        node: NodeId::new(part(0..16)).map_err(|_| anyhow::anyhow!("invalid session owner"))?,
        disk: DiskLineage::new(part(16..32))
            .map_err(|_| anyhow::anyhow!("invalid session owner"))?,
        process: ProcessGeneration::new(part(32..48))
            .map_err(|_| anyhow::anyhow!("invalid session owner"))?,
    })
}

/// A session within one logical cell history.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct SessionKey {
    pub cell: [u8; 32],
    pub id: u64,
}

/// The leader term an exchange is made under: a group digest and its term.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Term {
    pub group: [u8; 32],
    pub term: u64,
}

/// What this process reports after it closed a transport itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Ending {
    /// Application output or the peer closed it; report the close normally.
    Normal = 0,
    /// The leader no longer lists the session; report nothing.
    Revoked = 1,
    /// Output or lease outcome unknown; report transport loss (1006).
    Lost = 2,
}

impl Ending {
    fn load(value: &AtomicU8) -> Self {
        match value.load(Ordering::Acquire) {
            1 => Self::Revoked,
            2 => Self::Lost,
            _ => Self::Normal,
        }
    }
}

/// One invocation's output for one owner.
#[derive(Default)]
pub(crate) struct Batch {
    /// Sessions this batch opens, each with its upgrade reservation nonce.
    pub opens: Vec<(u64, [u8; 16])>,
    /// Frames in staged order.
    pub frames: Vec<(u64, WsOut)>,
    /// A replicated auto-response change: `Some(None)` clears the pair.
    pub auto_response: Option<Option<(String, String)>>,
}

impl Batch {
    pub(crate) fn is_empty(&self) -> bool {
        self.opens.is_empty() && self.frames.is_empty() && self.auto_response.is_none()
    }

    /// Sessions this batch opens or sends to, each once, in first-seen order.
    pub(crate) fn targets(&self) -> Vec<u64> {
        let mut seen = HashSet::new();
        self.opens
            .iter()
            .map(|(id, _)| *id)
            .chain(self.frames.iter().map(|(id, _)| *id))
            .filter(|id| seen.insert(*id))
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn frame_bytes(&self) -> usize {
        self.frames
            .iter()
            .map(|(_, frame)| frame_bytes(frame))
            .sum()
    }
}

pub(crate) fn frame_bytes(frame: &WsOut) -> usize {
    match frame {
        WsOut::Text(text) => text.len(),
        WsOut::Binary(data) => data.len(),
        WsOut::Close(_, reason) => 2 + reason.len(),
    }
}

/// One leader-to-owner exchange.
pub(crate) enum Action {
    Prepare(u64, Batch),
    Release(u64),
    Abort(u64, Option<u16>),
    Probe(Vec<u64>, Option<(String, String)>),
    /// A routine renewal outside any command; see [`SharedSessions::renew`].
    Renew(Vec<u64>),
}

/// The result of one owner-side exchange.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Outcome {
    Prepared,
    Released,
    Aborted,
    /// Probe reply: held ids with their latest auto-response timestamps.
    Held(Vec<(u64, Option<f64>)>),
    /// The owner already accepted a newer term for this cell.
    Stale,
    /// Another group, no matching batch, or an unknown reservation.
    Refused,
}

struct Session {
    /// The reservation that claims this transport; `None` once claimed.
    nonce: Option<[u8; 16]>,
    token: [u8; 32],
    sender: tokio::sync::mpsc::Sender<WsOut>,
    receiver: Option<tokio::sync::mpsc::Receiver<WsOut>>,
    ending: Arc<AtomicU8>,
    auto_response_at: Option<f64>,
}

struct Reserved {
    expires_ms: u64,
    token: [u8; 32],
    /// A cell-dialed connection, started when its open is released.
    dial: Option<(Box<dyn Dial>, Route)>,
}

/// A connection this process dialed for a shared-group cell. It stays unread
/// and unwritten until its session's open is released.
pub(crate) trait Dial: Send {
    /// Carry the released session; the dialer's executor owns the task.
    fn start(self: Box<Self>, transport: Transport);
}

/// The address a session's owner submits inbound events to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Route {
    pub scope: String,
    pub name: Option<String>,
    pub configuration: [u8; 32],
}

/// A receipt can reach ingress before the leader's release reaches this
/// owner. Dropping a superseded or aborted batch cancels its waiters.
struct Pending {
    id: u64,
    batch: Batch,
    open_waiters: Vec<tokio::sync::oneshot::Sender<()>>,
}

/// One cell's delivery stream at this owner.
struct Stream {
    term: Term,
    pending: Option<Pending>,
    released: Option<u64>,
    contact_ms: u64,
    auto_response: Option<(String, String)>,
}

#[derive(Default)]
struct Inner {
    reservations: HashMap<[u8; 16], Reserved>,
    sessions: HashMap<SessionKey, Session>,
    streams: HashMap<[u8; 32], Stream>,
    /// Leader side: auto-response timestamps reported by session owners.
    observed: HashMap<SessionKey, f64>,
}

/// One execution domain's shared-group session state.
#[derive(Default)]
pub(crate) struct SharedSessions {
    inner: Mutex<Inner>,
    pub(crate) sse_draining: tokio_util::sync::CancellationToken,
}

/// An ingress upgrade reservation. Dropping it before a claim removes the
/// reservation and any transport installed for it, so an abandoned upgrade
/// never retains a transport slot.
pub(crate) struct Reservation {
    sessions: Arc<SharedSessions>,
    nonce: [u8; 16],
    token: [u8; 32],
}

/// A claimed session plus the ingress identity its inbound events use.
pub(crate) struct Transport {
    pub claimed: Claimed,
    pub scope: String,
    pub name: Option<String>,
    pub configuration: [u8; 32],
}

/// A claimed transport, owned by the connection task that completes the
/// upgrade. Dropping it forgets the transport, so a failed or abandoned
/// upgrade never remains held.
pub(crate) struct Claimed {
    pub key: SessionKey,
    /// Authenticates this transport's inbound events to the cell's leader.
    pub token: [u8; 32],
    pub frames: tokio::sync::mpsc::Receiver<WsOut>,
    ending: Arc<AtomicU8>,
    sessions: Arc<SharedSessions>,
}

impl Claimed {
    /// The process-local owner that installed this session.
    pub(crate) fn sessions(&self) -> Arc<SharedSessions> {
        self.sessions.clone()
    }

    /// How this process ended the transport, if it closed it itself.
    pub(crate) fn ending(&self) -> Ending {
        Ending::load(&self.ending)
    }
}

impl Drop for Claimed {
    fn drop(&mut self) {
        self.sessions.remove(&self.key);
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let mut inner = self.sessions.inner.lock().unwrap();
        inner.reservations.remove(&self.nonce);
        inner
            .sessions
            .retain(|_, session| session.nonce != Some(self.nonce) || session.receiver.is_none());
    }
}

/// SHA-256 of an event token, as the replicated row stores it.
pub(crate) fn token_hash(token: &[u8; 32]) -> [u8; 32] {
    use sha2::Digest as _;
    let mut digest = sha2::Sha256::new();
    digest.update(b"cellule-shared-websocket-token-1\0");
    digest.update(token);
    digest.finalize().into()
}

/// The group digest that binds a cell's delivery stream at its owners.
pub(crate) fn group_digest(history: &cellule_logic::cell_group::GroupHistory) -> [u8; 32] {
    use sha2::Digest as _;
    let mut digest = sha2::Sha256::new();
    digest.update(b"cellule-shared-websocket-group-1\0");
    digest.update(history.cluster.bytes());
    digest.update(history.namespace.bytes());
    digest.update(history.group.bytes());
    digest.update(history.incarnation.bytes());
    digest.finalize().into()
}

impl Reservation {
    pub(crate) fn nonce(&self) -> [u8; 16] {
        self.nonce
    }

    /// The hash the upgrade descriptor carries; the token stays here.
    pub(crate) fn token_hash(&self) -> [u8; 32] {
        token_hash(&self.token)
    }

    /// Wait only for an already prepared open matching this receipt. The
    /// ingress operation owns the deadline and cancellation of the reservation.
    pub(crate) async fn claim_after_release(self, key: SessionKey) -> Option<Claimed> {
        let release = {
            let mut inner = self.sessions.inner.lock().unwrap();
            inner
                .streams
                .get_mut(&key.cell)
                .and_then(|stream| stream.pending.as_mut())
                .filter(|pending| pending.batch.opens.contains(&(key.id, self.nonce)))
                .map(|pending| {
                    let (send, receive) = tokio::sync::oneshot::channel();
                    pending.open_waiters.push(send);
                    receive
                })
        };
        if let Some(release) = release {
            release.await.ok()?;
        }
        self.claim(key)
    }

    /// Take the transport a released open installed for this reservation.
    fn claim(self, key: SessionKey) -> Option<Claimed> {
        let mut inner = self.sessions.inner.lock().unwrap();
        let session = inner
            .sessions
            .get_mut(&key)
            .filter(|session| session.nonce == Some(self.nonce))?;
        let frames = session.receiver.take()?;
        session.nonce = None;
        Some(Claimed {
            key,
            token: session.token,
            frames,
            ending: session.ending.clone(),
            sessions: self.sessions.clone(),
        })
    }
}

/// Close one session's transport: the reserved queue slot carries the frame.
fn end(session: Session, code: u16, reason: &str, ending: Ending) {
    session.ending.store(ending as u8, Ordering::Release);
    let _ = session.sender.try_send(WsOut::Close(code, reason.into()));
}

impl Inner {
    fn reserved(&self, nonce: &[u8; 16], now: u64) -> Option<&Reserved> {
        self.reservations
            .get(nonce)
            .filter(|reserved| reserved.expires_ms > now)
    }

    /// Close the sessions a batch targeted: its outcome is no longer knowable.
    fn abandon(&mut self, cell: [u8; 32], batch: &Batch, code: u16, reason: &str) {
        for id in batch.targets() {
            if let Some(session) = self.sessions.remove(&SessionKey { cell, id }) {
                end(session, code, reason, Ending::Lost);
            }
        }
    }

    /// Admit an exchange's term for `cell`. A newer term resolves a pending
    /// batch of the older term as unknowable.
    fn admit(&mut self, cell: [u8; 32], term: Term, now: u64) -> Result<(), Outcome> {
        let abandoned = match self.streams.get_mut(&cell) {
            Some(stream) if stream.term.group != term.group => return Err(Outcome::Refused),
            Some(stream) if term.term < stream.term.term => return Err(Outcome::Stale),
            Some(stream) => {
                stream.contact_ms = now;
                if term.term > stream.term.term {
                    stream.term = term;
                    stream.released = None;
                    stream.pending.take()
                } else {
                    None
                }
            }
            None => {
                self.streams.insert(
                    cell,
                    Stream {
                        term,
                        pending: None,
                        released: None,
                        contact_ms: now,
                        auto_response: None,
                    },
                );
                None
            }
        };
        if let Some(pending) = abandoned {
            self.abandon(cell, &pending.batch, 1012, "service restart");
        }
        Ok(())
    }

    /// Forget a cell's stream once it holds no transport and no pending batch.
    fn retire(&mut self, cell: &[u8; 32]) {
        if !self.sessions.keys().any(|key| &key.cell == cell)
            && self
                .streams
                .get(cell)
                .is_some_and(|stream| stream.pending.is_none())
        {
            self.streams.remove(cell);
        }
    }

    fn stream(&mut self, cell: &[u8; 32]) -> &mut Stream {
        self.streams
            .get_mut(cell)
            .expect("admit installs the cell's stream")
    }

    /// Install a released batch's opens and queue its frames in order. A
    /// dialed open is claimed at once; the caller starts it after unlocking.
    fn deliver(
        &mut self,
        owner: &Arc<SharedSessions>,
        cell: [u8; 32],
        batch: Batch,
        now: u64,
    ) -> Vec<(Box<dyn Dial>, Transport)> {
        let mut started = Vec::new();
        for (id, nonce) in batch.opens {
            let key = SessionKey { cell, id };
            let Some(reserved) = self
                .reservations
                .get_mut(&nonce)
                .filter(|reserved| reserved.expires_ms > now)
            else {
                // The upgrade gave up; the row becomes lost at the next probe.
                continue;
            };
            let token = reserved.token;
            let dial = reserved.dial.take();
            if self.sessions.contains_key(&key) {
                continue;
            }
            // One slot past the data bound is reserved for a terminal close.
            let (sender, receiver) = tokio::sync::mpsc::channel(MAX_PENDING_FRAMES + 1);
            let ending = Arc::new(AtomicU8::new(Ending::Normal as u8));
            let (nonce, receiver) = match dial {
                Some((dial, route)) => {
                    let claimed = Claimed {
                        key,
                        token,
                        frames: receiver,
                        ending: ending.clone(),
                        sessions: owner.clone(),
                    };
                    started.push((
                        dial,
                        Transport {
                            claimed,
                            scope: route.scope,
                            name: route.name,
                            configuration: route.configuration,
                        },
                    ));
                    (None, None)
                }
                None => (Some(nonce), Some(receiver)),
            };
            self.sessions.insert(
                key,
                Session {
                    nonce,
                    token,
                    sender,
                    receiver,
                    ending,
                    auto_response_at: None,
                },
            );
        }
        for (id, frame) in batch.frames {
            let key = SessionKey { cell, id };
            let Some(session) = self.sessions.get(&key) else {
                continue;
            };
            let terminal = matches!(frame, WsOut::Close(..));
            if !terminal && session.sender.capacity() <= 1 {
                // A slow client cannot reorder or drop frames; the reserved
                // slot carries its close instead.
                let session = self.sessions.remove(&key).expect("present");
                end(
                    session,
                    1008,
                    "WebSocket output queue is full",
                    Ending::Normal,
                );
                continue;
            }
            if session.sender.try_send(frame).is_err() {
                self.sessions.remove(&key);
            }
        }
        started
    }
}

impl SharedSessions {
    /// Reserve an ingress nonce before submitting an upgrade command, with a
    /// fresh event token that stays in this process.
    pub(crate) fn reserve(
        self: &Arc<Self>,
        nonce: [u8; 16],
        expires_ms: u64,
    ) -> Result<Reservation> {
        let mut token = [0; 32];
        rand::RngCore::fill_bytes(
            &mut crate::asyncrt::rng("shared-websocket-token"),
            &mut token,
        );
        let mut inner = self.inner.lock().unwrap();
        let now = crate::asyncrt::mono_ms();
        inner
            .reservations
            .retain(|_, reserved| reserved.expires_ms > now);
        ensure!(
            inner.reservations.len() < MAX_RESERVATIONS,
            crate::application::consensus::CommandFailure::Overloaded
        );
        ensure!(
            !inner.reservations.contains_key(&nonce),
            "duplicate WebSocket upgrade reservation"
        );
        inner.reservations.insert(
            nonce,
            Reserved {
                expires_ms,
                token,
                dial: None,
            },
        );
        Ok(Reservation {
            sessions: self.clone(),
            nonce,
            token,
        })
    }

    /// Reserve a cell-dialed connection under a fresh nonce and event token.
    /// Releasing its open starts the dial's session; dropping the reservation
    /// first drops the connection.
    pub(crate) fn reserve_dialed(
        self: &Arc<Self>,
        expires_ms: u64,
        dial: Box<dyn Dial>,
        route: Route,
    ) -> Result<Reservation> {
        let mut nonce = [0; 16];
        rand::RngCore::fill_bytes(
            &mut crate::asyncrt::rng("shared-websocket-dial"),
            &mut nonce,
        );
        let reservation = self.reserve(nonce, expires_ms)?;
        self.inner
            .lock()
            .unwrap()
            .reservations
            .get_mut(&nonce)
            .expect("reserved above")
            .dial = Some((dial, route));
        Ok(reservation)
    }

    /// Keep one batch pending without delivering it. A different pending batch
    /// of the same term was resolved by its leader; its outcome is unknown here.
    pub(crate) fn prepare(
        &self,
        cell: [u8; 32],
        term: Term,
        batch_id: u64,
        batch: Batch,
    ) -> Outcome {
        let mut inner = self.inner.lock().unwrap();
        let now = crate::asyncrt::mono_ms();
        if let Err(outcome) = inner.admit(cell, term, now) {
            return outcome;
        }
        if inner.stream(&cell).released == Some(batch_id) {
            return Outcome::Released;
        }
        if let Some(pending) = inner.stream(&cell).pending.take() {
            if pending.id == batch_id {
                inner.stream(&cell).pending = Some(pending);
                return Outcome::Prepared;
            }
            inner.abandon(cell, &pending.batch, 1012, "service restart");
        }
        if batch
            .opens
            .iter()
            .any(|(_, nonce)| inner.reserved(nonce, now).is_none())
        {
            return Outcome::Refused;
        }
        inner.stream(&cell).pending = Some(Pending {
            id: batch_id,
            batch,
            open_waiters: Vec::new(),
        });
        Outcome::Prepared
    }

    /// Deliver the pending batch after its leader proved it.
    pub(crate) fn release(self: &Arc<Self>, cell: [u8; 32], term: Term, batch_id: u64) -> Outcome {
        let (started, waiters) = {
            let mut inner = self.inner.lock().unwrap();
            let now = crate::asyncrt::mono_ms();
            if let Err(outcome) = inner.admit(cell, term, now) {
                return outcome;
            }
            let stream = inner.stream(&cell);
            if stream.released == Some(batch_id) {
                return Outcome::Released;
            }
            match stream.pending.take() {
                Some(pending) if pending.id == batch_id => {
                    stream.released = Some(batch_id);
                    if let Some(pair) = &pending.batch.auto_response {
                        stream.auto_response = pair.clone();
                    }
                    (
                        inner.deliver(self, cell, pending.batch, now),
                        pending.open_waiters,
                    )
                }
                other => {
                    stream.pending = other;
                    return Outcome::Refused;
                }
            }
        };
        for waiter in waiters {
            let _ = waiter.send(());
        }
        for (dial, transport) in started {
            dial.start(transport);
        }
        Outcome::Released
    }

    /// Discard the pending batch, optionally closing its targeted sessions.
    pub(crate) fn abort(
        &self,
        cell: [u8; 32],
        term: Term,
        batch_id: u64,
        close: Option<u16>,
    ) -> Outcome {
        let mut inner = self.inner.lock().unwrap();
        let now = crate::asyncrt::mono_ms();
        if let Err(outcome) = inner.admit(cell, term, now) {
            return outcome;
        }
        let stream = inner.stream(&cell);
        match stream.pending.take() {
            Some(pending) if pending.id == batch_id => {
                if let Some(code) = close {
                    let reason = if code == 1011 {
                        "durability unproven"
                    } else {
                        "service restart"
                    };
                    inner.abandon(cell, &pending.batch, code, reason);
                }
            }
            other => stream.pending = other,
        }
        Outcome::Aborted
    }

    /// Adopt the term, renew the cell's lease and the replicated pair, close
    /// transports the leader no longer lists, and report the listed ones held.
    pub(crate) fn probe(
        &self,
        cell: [u8; 32],
        term: Term,
        ids: &[u64],
        auto_response: Option<(String, String)>,
    ) -> Outcome {
        let mut inner = self.inner.lock().unwrap();
        let now = crate::asyncrt::mono_ms();
        if let Err(outcome) = inner.admit(cell, term, now) {
            return outcome;
        }
        let stream = inner.stream(&cell);
        stream.auto_response = auto_response;
        // The leader probes between commands, so its pending batch is resolved.
        if let Some(pending) = stream.pending.take() {
            inner.abandon(cell, &pending.batch, 1012, "service restart");
        }
        let listed: HashSet<u64> = ids.iter().copied().collect();
        let unlisted: Vec<SessionKey> = inner
            .sessions
            .keys()
            .filter(|key| key.cell == cell && !listed.contains(&key.id))
            .copied()
            .collect();
        for key in unlisted {
            if let Some(session) = inner.sessions.remove(&key) {
                end(session, 1012, "service restart", Ending::Revoked);
            }
        }
        Outcome::Held(
            ids.iter()
                .filter_map(|id| {
                    inner
                        .sessions
                        .get(&SessionKey { cell, id: *id })
                        .map(|session| (*id, session.auto_response_at))
                })
                .collect(),
        )
    }

    /// Adopt the term, renew the cell's lease and report the listed ids held.
    ///
    /// Unlike a probe, a renewal never resolves a pending batch, revokes an
    /// unlisted transport or changes the pair: it can overlap a command's
    /// delivery, and its id list can lag that command's rows. A cell with no
    /// stream here holds no transport, so nothing is renewed or created.
    pub(crate) fn renew(&self, cell: [u8; 32], term: Term, ids: &[u64]) -> Outcome {
        let mut inner = self.inner.lock().unwrap();
        if !inner.streams.contains_key(&cell) {
            return Outcome::Held(Vec::new());
        }
        let now = crate::asyncrt::mono_ms();
        if let Err(outcome) = inner.admit(cell, term, now) {
            return outcome;
        }
        Outcome::Held(
            ids.iter()
                .filter_map(|id| {
                    inner
                        .sessions
                        .get(&SessionKey { cell, id: *id })
                        .map(|session| (*id, session.auto_response_at))
                })
                .collect(),
        )
    }

    /// Apply one leader exchange that this process's transport authorized.
    pub(crate) fn apply(self: &Arc<Self>, cell: [u8; 32], term: Term, action: Action) -> Outcome {
        match action {
            Action::Prepare(batch_id, batch) => self.prepare(cell, term, batch_id, batch),
            Action::Release(batch_id) => self.release(cell, term, batch_id),
            Action::Abort(batch_id, close) => self.abort(cell, term, batch_id, close),
            Action::Probe(ids, pair) => self.probe(cell, term, &ids, pair),
            Action::Renew(ids) => self.renew(cell, term, &ids),
        }
    }

    /// Whether `key`'s cell went a full owner lease without leader contact.
    pub(crate) fn lapsed(&self, key: &SessionKey) -> bool {
        self.lapsed_at(key, crate::asyncrt::mono_ms())
    }

    pub(crate) fn lapsed_at(&self, key: &SessionKey, now: u64) -> bool {
        self.inner
            .lock()
            .unwrap()
            .streams
            .get(&key.cell)
            .is_none_or(|stream| now.saturating_sub(stream.contact_ms) >= OWNER_LEASE_MS)
    }

    /// The monotonic time of the cell's latest leader contact, if any.
    #[cfg(test)]
    pub(crate) fn contact_ms(&self, cell: &[u8; 32]) -> Option<u64> {
        self.inner
            .lock()
            .unwrap()
            .streams
            .get(cell)
            .map(|stream| stream.contact_ms)
    }

    /// Whether this process holds a transport for `key`, claimed or not.
    #[cfg(test)]
    pub(crate) fn owns(&self, key: &SessionKey) -> bool {
        self.inner.lock().unwrap().sessions.contains_key(key)
    }

    /// Close one transport this process holds.
    pub(crate) fn close(&self, key: &SessionKey, code: u16, reason: &str, ending: Ending) {
        let mut inner = self.inner.lock().unwrap();
        if let Some(session) = inner.sessions.remove(key) {
            end(session, code, reason, ending);
        }
        inner.retire(&key.cell);
    }

    /// End every transport this process holds, for example while it drains.
    /// Each reports transport loss to its cell's leader.
    pub(crate) fn close_all(&self, code: u16, reason: &str) {
        let mut inner = self.inner.lock().unwrap();
        for (_, session) in inner.sessions.drain() {
            end(session, code, reason, Ending::Lost);
        }
        inner.streams.retain(|_, stream| stream.pending.is_some());
    }

    /// Forget one transport after its connection task finished.
    pub(crate) fn remove(&self, key: &SessionKey) {
        let mut inner = self.inner.lock().unwrap();
        inner.sessions.remove(key);
        inner.retire(&key.cell);
    }

    /// Answer a matching frame without an invocation, as the Fleet host does.
    pub(crate) fn auto_respond(&self, key: &SessionKey, request: &str, at: f64) -> Option<String> {
        let mut inner = self.inner.lock().unwrap();
        let response = inner
            .streams
            .get(&key.cell)
            .and_then(|stream| stream.auto_response.as_ref())
            .filter(|(expected, _)| expected == request)
            .map(|(_, response)| response.clone())?;
        inner.sessions.get_mut(key)?.auto_response_at = Some(at);
        Some(response)
    }

    /// Queue one locally produced frame, such as an auto-response.
    pub(crate) fn send(&self, key: &SessionKey, frame: WsOut) -> bool {
        let inner = self.inner.lock().unwrap();
        inner.sessions.get(key).is_some_and(|session| {
            session.sender.capacity() > 1 && session.sender.try_send(frame).is_ok()
        })
    }

    /// The owner's latest auto-response time for `key`.
    pub(crate) fn auto_response_at(&self, key: &SessionKey) -> Option<f64> {
        self.inner
            .lock()
            .unwrap()
            .sessions
            .get(key)
            .and_then(|session| session.auto_response_at)
    }

    /// Leader side: remember an owner-reported auto-response time.
    pub(crate) fn observe(&self, key: SessionKey, at: Option<f64>) {
        let Some(at) = at else {
            return;
        };
        let mut inner = self.inner.lock().unwrap();
        // A bounded cache: an evicted time reads as never auto-responded.
        if inner.observed.len() >= 4 * MAX_RESERVATIONS && !inner.observed.contains_key(&key) {
            inner.observed.clear();
        }
        inner.observed.insert(key, at);
    }

    /// Leader side: forget a closed session's reported time.
    pub(crate) fn forget(&self, key: &SessionKey) {
        self.inner.lock().unwrap().observed.remove(key);
    }

    /// Leader side: the latest auto-response time an owner reported for `key`.
    pub(crate) fn observed(&self, key: &SessionKey) -> Option<f64> {
        self.inner.lock().unwrap().observed.get(key).copied()
    }

    #[cfg(test)]
    pub(crate) fn sessions(&self) -> usize {
        self.inner.lock().unwrap().sessions.len()
    }
}

#[cfg(test)]
#[path = "shared_tests.rs"]
mod tests;
