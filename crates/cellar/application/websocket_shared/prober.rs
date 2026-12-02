// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! The node-level prober: routine owner renewals outside consensus.
//!
//! Each process indexes the cells it leads that have sessions, with each
//! owner's live ids under the leader term that read them. Every renewal
//! interval it sends each indexed owner a `Renew` exchange without a command.
//! A renewal never resolves output or revokes a transport, because the index
//! can lag a command's rows; only lease commands probe authoritatively. A
//! missing id, a replaced owner process or a failed renewal submits a lease
//! event, so the cell's lease command probes at once. See
//! `docs/design/multi-raft/cell-groups/websocket-sessions.md`.
use super::{exchange, exchange_deadline, key, shared, Delivery, Scope};
use crate::application::consensus::native_websocket;
use crate::ws_shared::{Action, Outcome, Owner};
use futures_util::StreamExt as _;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

/// How often the prober renews each indexed owner.
pub(crate) const RENEW_INTERVAL_MS: u64 = 10_000;
/// Renewals, and separately lease events, that one round keeps in flight.
/// Each renewal holds transport control credit while it waits.
const CONCURRENCY: usize = 16;
/// Cells one process indexes. A cell past this bound is renewed only by its
/// lease command, which the owners' lease outlasts.
const MAX_CELLS: usize = 16_384;

/// Each owner of one cell with the ids of its live sessions.
type Owners = Vec<(Owner, Vec<u64>)>;

/// One process's renewal index and the loop that renews it. The loop runs
/// only while the index holds a cell; the execution domain aborts and joins
/// it at shutdown.
#[derive(Default)]
pub(crate) struct Prober {
    inner: Mutex<Inner>,
}

#[derive(Default)]
struct Inner {
    cells: HashMap<[u8; 32], Entry>,
    running: bool,
}

struct Entry {
    scope: Scope,
    owners: Owners,
    /// When the cell's latest lease event was submitted, in monotonic time.
    woken_ms: Option<u64>,
}

/// What one renewal shows about its owner.
#[derive(Debug, PartialEq, Eq)]
enum Verdict {
    /// The owner holds every listed session, or this process could not send
    /// the renewal and learned nothing.
    Held,
    /// A listed session is missing, the owner's process was replaced or the
    /// renewal failed: the cell's lease command must probe now.
    Lost,
    /// A newer leader already reached the owner, so this process no longer
    /// leads the cell.
    Superseded,
}

fn verdict(listed: &[u64], delivery: &Delivery) -> Verdict {
    match delivery {
        Delivery::Outcome(Outcome::Held(held)) => {
            let held: HashSet<u64> = held.iter().map(|(id, _)| *id).collect();
            if listed.iter().all(|id| held.contains(id)) {
                Verdict::Held
            } else {
                Verdict::Lost
            }
        }
        Delivery::Outcome(Outcome::Stale) => Verdict::Superseded,
        Delivery::Busy => Verdict::Held,
        Delivery::Outcome(_) | Delivery::Gone | Delivery::Failed => Verdict::Lost,
    }
}

impl Prober {
    /// Index the cell of `scope` under its leader term with its live rows per
    /// owner, starting the loop if it is idle. A cell without rows leaves the
    /// index.
    pub(crate) fn refresh(self: &Arc<Self>, scope: &Scope, owners: Owners) {
        let mut inner = self.inner.lock().unwrap();
        let previous = inner.cells.remove(&scope.cell);
        if owners.is_empty() || (previous.is_none() && inner.cells.len() >= MAX_CELLS) {
            return;
        }
        let woken_ms = previous
            .filter(|entry| entry.scope.leader.term == scope.leader.term)
            .and_then(|entry| entry.woken_ms);
        inner.cells.insert(
            scope.cell,
            Entry {
                scope: Scope {
                    upgrade: None,
                    ..scope.clone()
                },
                owners,
                woken_ms,
            },
        );
        if !inner.running {
            // A closing domain refuses the loop; lease commands still probe.
            inner.running = crate::asyncrt::try_spawn(run(Arc::downgrade(self))).is_ok();
        }
    }

    /// Whether this process indexed the cell under `scope`'s leader term.
    pub(crate) fn covers(&self, scope: &Scope) -> bool {
        self.inner
            .lock()
            .unwrap()
            .cells
            .get(&scope.cell)
            .is_some_and(|entry| entry.scope.leader.term == scope.leader.term)
    }

    /// Snapshot the cells whose leader term is still current and forget the
    /// rest. `None` stops the loop once no cell remains.
    fn round(&self) -> Option<Vec<(Scope, Owners)>> {
        let mut inner = self.inner.lock().unwrap();
        inner
            .cells
            .retain(|_, entry| entry.scope.leader.fence.term_current());
        if inner.cells.is_empty() {
            inner.running = false;
            return None;
        }
        Some(
            inner
                .cells
                .values()
                .map(|entry| (entry.scope.clone(), entry.owners.clone()))
                .collect(),
        )
    }

    /// Record one renewal's verdict. Returns whether to submit a lease event,
    /// at most once per cell and renewal interval.
    fn settle(&self, scope: &Scope, verdict: Verdict, now: u64) -> bool {
        let mut inner = self.inner.lock().unwrap();
        let Some(entry) = inner
            .cells
            .get_mut(&scope.cell)
            .filter(|entry| entry.scope.leader.term == scope.leader.term)
        else {
            // A refresh under another term replaced this cell's entry.
            return false;
        };
        match verdict {
            Verdict::Held => false,
            Verdict::Superseded => {
                inner.cells.remove(&scope.cell);
                false
            }
            Verdict::Lost => {
                if entry
                    .woken_ms
                    .is_some_and(|at| now.saturating_sub(at) < RENEW_INTERVAL_MS)
                {
                    return false;
                }
                entry.woken_ms = Some(now);
                true
            }
        }
    }

    /// Renew every indexed owner, then wake the lease of each cell that may
    /// have lost one.
    async fn renew(&self, round: Vec<(Scope, Owners)>) {
        let renewals = round.into_iter().flat_map(|(scope, owners)| {
            owners
                .into_iter()
                .map(move |(owner, ids)| (scope.clone(), owner, ids))
        });
        let woken: Vec<Scope> = futures_util::stream::iter(renewals)
            .map(|(scope, owner, ids)| async move {
                // Each renewal's own deadline: a queued one starts late.
                let delivery = exchange(
                    &scope,
                    &owner,
                    Action::Renew(ids.clone()),
                    exchange_deadline(),
                )
                .await;
                if let Delivery::Outcome(Outcome::Held(held)) = &delivery {
                    let sessions = shared();
                    for (id, at) in held {
                        sessions.observe(key(&scope, *id), *at);
                    }
                }
                let verdict = verdict(&ids, &delivery);
                (scope, verdict)
            })
            .buffer_unordered(CONCURRENCY)
            .filter_map(|(scope, verdict)| async move {
                self.settle(&scope, verdict, crate::asyncrt::mono_ms())
                    .then_some(scope)
            })
            .collect()
            .await;
        futures_util::stream::iter(woken)
            .for_each_concurrent(CONCURRENCY, |scope| async move { wake(&scope).await })
            .await;
    }
}

/// Renew the index every interval until it holds no cell.
async fn run(prober: Weak<Prober>) {
    loop {
        crate::asyncrt::sleep(Duration::from_millis(RENEW_INTERVAL_MS)).await;
        let Some(prober) = prober.upgrade() else {
            return;
        };
        let Some(round) = prober.round() else {
            return;
        };
        prober.renew(round).await;
    }
}

/// Submit a lease event to the cell, best effort: its next lease command
/// probes anyway.
async fn wake(scope: &Scope) {
    let Some(route) = &scope.route else {
        return;
    };
    if let Err(error) =
        native_websocket::submit(route, None, native_websocket::Request::lease()).await
    {
        tracing::warn!(target: "cellar::websocket::shared", %error, "session lease event failed");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn held(ids: &[u64]) -> Delivery {
        Delivery::Outcome(Outcome::Held(ids.iter().map(|id| (*id, None)).collect()))
    }

    #[test]
    fn renewals_wake_the_lease_only_for_possible_loss() {
        let cases = [
            (held(&[1, 2, 3]), Verdict::Held),
            (held(&[1]), Verdict::Lost),
            (held(&[]), Verdict::Lost),
            (Delivery::Gone, Verdict::Lost),
            (Delivery::Failed, Verdict::Lost),
            (Delivery::Outcome(Outcome::Refused), Verdict::Lost),
            (Delivery::Outcome(Outcome::Stale), Verdict::Superseded),
            (Delivery::Busy, Verdict::Held),
        ];
        for (delivery, expected) in cases {
            assert_eq!(verdict(&[1, 2], &delivery), expected);
        }
    }
}
