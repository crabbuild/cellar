// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Node-local transports of shared-group WebSocket sessions.
//!
//! Increment 1 keeps a session on the leader node that accepted it. The
//! replicated session row and this registry name the same owner digest, so a
//! later leader term never adopts a transport, and a transport never accepts a
//! frame released under another term. Frames reach a session only after their
//! invocation's durability proof; see `application::websocket_shared`.
use crate::ws_registry::WsOut;
use anyhow::{ensure, Result};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// Released frames one session may hold before its transport drains them.
/// A slow client that exceeds this bound is closed rather than buffered.
pub(crate) const MAX_PENDING_FRAMES: usize = 256;
/// Upgrade reservations one node may hold while their commands execute.
pub(crate) const MAX_RESERVATIONS: usize = 4096;

/// The leader-term fence a session was accepted under.
pub(crate) trait SessionFence: Send + Sync + 'static {
    fn current(&self) -> bool;
}

impl SessionFence for crate::raft::cell_groups::CellActivationFence {
    fn current(&self) -> bool {
        self.term_current()
    }
}

/// A session within one logical cell history.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct SessionKey {
    pub cell: [u8; 32],
    pub id: u64,
}

struct Session {
    owner: [u8; 32],
    fence: Arc<dyn SessionFence>,
    nonce: Option<[u8; 16]>,
    token: [u8; 32],
    sender: tokio::sync::mpsc::Sender<WsOut>,
    receiver: Option<tokio::sync::mpsc::Receiver<WsOut>>,
    auto_response_at: Option<f64>,
}

#[derive(Default)]
struct Inner {
    reservations: HashMap<[u8; 16], u64>,
    sessions: HashMap<SessionKey, Session>,
    auto_responses: HashMap<[u8; 32], (String, String)>,
}

/// One execution domain's shared-group session owner.
#[derive(Default)]
pub(crate) struct SharedSessions {
    inner: Mutex<Inner>,
}

/// An ingress upgrade reservation. Dropping it before a claim removes the
/// reservation and any session installed for it, so an abandoned upgrade
/// never retains a transport slot.
pub(crate) struct Reservation {
    sessions: Arc<SharedSessions>,
    nonce: [u8; 16],
}

/// A claimed session plus the ingress identity its inbound events use.
pub(crate) struct Transport {
    pub claimed: Claimed,
    pub scope: String,
    pub name: Option<String>,
    pub configuration: [u8; 32],
}

/// A claimed transport, owned by the connection task that completes the
/// upgrade. Dropping it forgets the node's transport, so a failed or
/// abandoned upgrade never remains listed as a live session.
pub(crate) struct Claimed {
    pub key: SessionKey,
    pub owner: [u8; 32],
    pub fence: Arc<dyn SessionFence>,
    /// Authenticates this transport's inbound events to the leader.
    pub token: [u8; 32],
    pub frames: tokio::sync::mpsc::Receiver<WsOut>,
    sessions: Arc<SharedSessions>,
}

impl Claimed {
    /// The node-local owner that installed this session.
    pub(crate) fn sessions(&self) -> Arc<SharedSessions> {
        self.sessions.clone()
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

impl Reservation {
    pub(crate) fn nonce(&self) -> [u8; 16] {
        self.nonce
    }

    /// Take the transport installed by this reservation's open command.
    pub(crate) fn claim(self, key: SessionKey) -> Option<Claimed> {
        let mut inner = self.sessions.inner.lock().unwrap();
        let session = inner
            .sessions
            .get_mut(&key)
            .filter(|session| session.nonce == Some(self.nonce))?;
        let frames = session.receiver.take()?;
        session.nonce = None;
        Some(Claimed {
            key,
            owner: session.owner,
            fence: session.fence.clone(),
            token: session.token,
            frames,
            sessions: self.sessions.clone(),
        })
    }
}

impl SharedSessions {
    /// Reserve an ingress nonce before submitting an upgrade command.
    pub(crate) fn reserve(
        self: &Arc<Self>,
        nonce: [u8; 16],
        expires_ms: u64,
    ) -> Result<Reservation> {
        let mut inner = self.inner.lock().unwrap();
        let now = crate::asyncrt::mono_ms();
        inner.reservations.retain(|_, expires| *expires > now);
        ensure!(
            inner.reservations.len() < MAX_RESERVATIONS,
            crate::application::consensus::CommandFailure::Overloaded
        );
        ensure!(
            inner.reservations.insert(nonce, expires_ms).is_none(),
            "duplicate WebSocket upgrade reservation"
        );
        Ok(Reservation {
            sessions: self.clone(),
            nonce,
        })
    }

    /// Whether this node's ingress is waiting for the upgrade with `nonce`.
    pub(crate) fn reserved(&self, nonce: &[u8; 16]) -> bool {
        let now = crate::asyncrt::mono_ms();
        self.inner
            .lock()
            .unwrap()
            .reservations
            .get(nonce)
            .is_some_and(|expires| *expires > now)
    }

    /// Bind a proven session to its reserved ingress. The transport stays
    /// unclaimed until the ingress observes the command's proven receipt.
    pub(crate) fn install(
        &self,
        nonce: [u8; 16],
        key: SessionKey,
        owner: [u8; 32],
        fence: Arc<dyn SessionFence>,
    ) -> Result<()> {
        let mut inner = self.inner.lock().unwrap();
        let now = crate::asyncrt::mono_ms();
        ensure!(
            inner
                .reservations
                .get(&nonce)
                .is_some_and(|expires| *expires > now),
            "WebSocket upgrade reservation expired"
        );
        ensure!(
            !inner.sessions.contains_key(&key),
            "WebSocket session already has a transport"
        );
        // One slot past the data bound is reserved for a terminal close frame.
        let (sender, receiver) = tokio::sync::mpsc::channel(MAX_PENDING_FRAMES + 1);
        let mut token = [0; 32];
        rand::RngCore::fill_bytes(
            &mut crate::asyncrt::rng("shared-websocket-token"),
            &mut token,
        );
        inner.sessions.insert(
            key,
            Session {
                owner,
                fence,
                nonce: Some(nonce),
                token,
                sender,
                receiver: Some(receiver),
                auto_response_at: None,
            },
        );
        Ok(())
    }

    /// Whether a live transport for `key` belongs to `owner` and its term.
    pub(crate) fn owns(&self, key: &SessionKey, owner: &[u8; 32]) -> bool {
        self.inner
            .lock()
            .unwrap()
            .sessions
            .get(key)
            .is_some_and(|session| &session.owner == owner && session.fence.current())
    }

    /// Whether an inbound event came from this node's claimed transport of
    /// `key` under `owner`. Application code never learns a session token.
    pub(crate) fn authenticates(
        &self,
        key: &SessionKey,
        owner: &[u8; 32],
        token: &[u8; 32],
    ) -> bool {
        self.inner
            .lock()
            .unwrap()
            .sessions
            .get(key)
            .is_some_and(|session| {
                session.receiver.is_none()
                    && &session.owner == owner
                    && &session.token == token
                    && session.fence.current()
            })
    }

    /// Ids of `cell`'s transports held for `owner`, claimed or awaiting a claim.
    pub(crate) fn live_ids(
        &self,
        cell: &[u8; 32],
        owner: &[u8; 32],
    ) -> std::collections::HashSet<u64> {
        self.inner
            .lock()
            .unwrap()
            .sessions
            .iter()
            .filter(|(key, session)| &key.cell == cell && &session.owner == owner)
            .map(|(key, _)| key.id)
            .collect()
    }

    /// Release proven frames in order. Returns false when the session is gone,
    /// owned by another term, or too slow; the caller then closes it.
    pub(crate) fn deliver(&self, key: &SessionKey, owner: &[u8; 32], frames: Vec<WsOut>) -> bool {
        let mut inner = self.inner.lock().unwrap();
        let Some(session) = inner
            .sessions
            .get(key)
            .filter(|session| &session.owner == owner && session.fence.current())
        else {
            return false;
        };
        for frame in frames {
            let terminal = matches!(frame, WsOut::Close(..));
            if !terminal && session.sender.capacity() <= 1 {
                // A slow client cannot reorder or drop frames; the reserved
                // slot carries its close instead.
                let _ = session
                    .sender
                    .try_send(WsOut::Close(1008, "WebSocket output queue is full".into()));
                inner.sessions.remove(key);
                return false;
            }
            if session.sender.try_send(frame).is_err() {
                inner.sessions.remove(key);
                return false;
            }
        }
        true
    }

    /// Close every local transport of one cell, for example after a failed
    /// durability proof (1011) or an ownership change (1012).
    pub(crate) fn close_cell(&self, cell: &[u8; 32], code: u16, reason: &str) {
        let mut inner = self.inner.lock().unwrap();
        inner.sessions.retain(|key, session| {
            if &key.cell != cell {
                return true;
            }
            let _ = session.sender.try_send(WsOut::Close(code, reason.into()));
            false
        });
        inner.auto_responses.remove(cell);
    }

    /// Close one transport, for example when its leader term ended.
    pub(crate) fn close(&self, key: &SessionKey, code: u16, reason: &str) {
        if let Some(session) = self.inner.lock().unwrap().sessions.remove(key) {
            let _ = session.sender.try_send(WsOut::Close(code, reason.into()));
        }
    }

    /// Forget one transport after its connection task finished.
    pub(crate) fn remove(&self, key: &SessionKey) {
        self.inner.lock().unwrap().sessions.remove(key);
    }

    pub(crate) fn set_auto_response(&self, cell: [u8; 32], pair: Option<(String, String)>) {
        let mut inner = self.inner.lock().unwrap();
        match pair {
            Some(pair) => {
                inner.auto_responses.insert(cell, pair);
            }
            None => {
                inner.auto_responses.remove(&cell);
            }
        }
    }

    /// Answer a matching frame without an invocation, as the Fleet host does.
    pub(crate) fn auto_respond(&self, key: &SessionKey, request: &str, at: f64) -> Option<String> {
        let mut inner = self.inner.lock().unwrap();
        let response = inner
            .auto_responses
            .get(&key.cell)
            .filter(|(expected, _)| expected == request)
            .map(|(_, response)| response.clone())?;
        inner.sessions.get_mut(key)?.auto_response_at = Some(at);
        Some(response)
    }

    pub(crate) fn auto_response_timestamp(&self, key: &SessionKey) -> Option<f64> {
        self.inner
            .lock()
            .unwrap()
            .sessions
            .get(key)
            .and_then(|session| session.auto_response_at)
    }

    #[cfg(test)]
    pub(crate) fn sessions(&self) -> usize {
        self.inner.lock().unwrap().sessions.len()
    }
}

#[cfg(test)]
#[path = "shared_tests.rs"]
mod tests;
