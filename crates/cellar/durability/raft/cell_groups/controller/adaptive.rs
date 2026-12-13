// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Per-ingress scheduling hints. The transport supplies every candidate and
//! the receiving replica still has to prove the requested read.
use crate::raft::transport::{CellQueryCandidates, GroupRoute};
use cellar_logic::{cell_group::GroupHistory, consensus::MemberId};
use std::{
    hash::{DefaultHasher, Hash, Hasher},
    sync::{Mutex, OnceLock, Weak},
};

// Direct-mapped, allocated only on opt-in. A collision loses statistics, never
// membership. Neither the table nor a pending sample pins the transport view.
#[derive(Default)]
pub(super) struct Feedback {
    slots: OnceLock<Box<[Mutex<Window>]>>,
}

#[derive(Default)]
struct Window {
    generation: u64,
    view: Weak<GroupRoute>,
    strong: bool,
    peers: Vec<(MemberId, Peer)>,
}

#[derive(Default)]
struct Peer {
    pending: usize,
    latency_us: u64,
    last_us: u64,
    retry_us: u64,
}

impl Peer {
    fn score(&self, now: u64, leader: bool) -> (bool, u64, bool) {
        // Explore idle unsampled peers once. Age old estimates out so that a
        // recovered follower can compete even under a light serial workload.
        let latency = if now.saturating_sub(self.last_us) >= 5_000_000 {
            0
        } else {
            self.latency_us
        };
        let cost = if latency == 0 && self.pending == 0 {
            0
        } else {
            // Reserve some leader capacity for writes and quorum coordination.
            let weight = 1 + self.pending as u64 + u64::from(leader);
            latency.max(100).saturating_mul(weight)
        };
        (now < self.retry_us, cost, leader)
    }
}

pub(super) struct Sample<'a> {
    slot: &'a Mutex<Window>,
    generation: u64,
    member: MemberId,
    start: u64,
    latency_us: u64,
    outcome: Option<(u64, bool)>,
}

impl Feedback {
    pub(super) fn select<'a>(
        &'a self,
        history: GroupHistory,
        strong: bool,
        plan: &mut CellQueryCandidates,
        now: u64,
    ) -> Option<Sample<'a>> {
        let slots = self
            .slots
            .get_or_init(|| (0..256).map(|_| Mutex::default()).collect());
        let mut hash = DefaultHasher::new();
        (history, strong).hash(&mut hash);
        let slot = &slots[hash.finish() as usize % slots.len()];
        let mut window = slot.lock().ok()?;
        if !window.view.ptr_eq(&plan.view) || window.strong != strong {
            *window = Window {
                generation: window.generation.wrapping_add(1),
                view: plan.view.clone(),
                strong,
                peers: plan
                    .members
                    .iter()
                    .map(|&id| (id, Peer::default()))
                    .collect(),
            };
        }
        let (index, &member) = plan.members.iter().enumerate().min_by_key(|(_, id)| {
            window
                .peers
                .iter()
                .find(|(member, _)| member == *id)
                .map(|(_, peer)| peer.score(now, Some(**id) == plan.leader))
        })?;
        let (_, peer) = window.peers.iter_mut().find(|(id, _)| *id == member)?;
        peer.pending += 1;
        let latency_us = peer.latency_us;
        plan.members.swap(0, index);
        Some(Sample {
            slot,
            generation: window.generation,
            member,
            start: now,
            latency_us,
            outcome: None,
        })
    }
}

impl Sample<'_> {
    /// A slow first read keeps its deadline. Only advance the existing
    /// fallback timer, leaving the original retry and admission limits intact.
    pub(super) fn hedge_ms(&self) -> u64 {
        if self.latency_us == 0 {
            100
        } else {
            self.latency_us.div_ceil(250).max(10)
        }
    }

    pub(super) fn finish(mut self, now: u64, success: bool) {
        self.outcome = Some((now, success));
    }
}

impl Drop for Sample<'_> {
    fn drop(&mut self) {
        let Ok(mut window) = self.slot.lock() else {
            return;
        };
        if window.generation != self.generation {
            return;
        }
        let Some((_, peer)) = window.peers.iter_mut().find(|(id, _)| *id == self.member) else {
            return;
        };
        peer.pending -= 1;
        // Cancellation and terminal application errors convey no health signal.
        if let Some((now, success)) = self.outcome {
            if success {
                let elapsed = now.saturating_sub(self.start).max(1);
                peer.latency_us =
                    if peer.latency_us == 0 || now.saturating_sub(peer.last_us) >= 5_000_000 {
                        elapsed
                    } else {
                        peer.latency_us.saturating_mul(3).saturating_add(elapsed) / 4
                    };
                peer.last_us = now;
            } else {
                peer.retry_us = now.saturating_add(250_000);
            }
        }
    }
}
