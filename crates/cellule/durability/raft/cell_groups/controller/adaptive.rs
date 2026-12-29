// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Per-ingress scheduling hints. The transport supplies every candidate and
//! the receiving replica still has to prove the requested read.
use super::{CellGroupController, CellGroupControllerError, Shared};
use crate::raft::{
    cell_groups::{CellGroupStatus, CellQueryInvocation, CellQueryResponse, CellQueryRouting},
    leader_advice::ReadLoad,
    transport::{CellQueryCandidates, GroupRoute},
};
use cellule_logic::{cell_group::GroupHistory, consensus::MemberId};
use std::{
    hash::{DefaultHasher, Hash, Hasher},
    sync::{atomic::Ordering, Mutex, OnceLock, Weak},
};

const ESTIMATE_US: u64 = 5_000_000;
const LOAD_US: u64 = 500_000;
const REFUSAL_US: u64 = 250_000;

impl CellGroupController {
    pub(crate) fn bind_read_zone(
        &self,
        profile: &crate::raft::inspection::RaftNodeProfile,
    ) -> Result<(), CellGroupControllerError> {
        use sha2::{Digest, Sha256};
        let digest = Sha256::new()
            .chain_update(profile.region.as_bytes())
            .chain_update([0])
            .chain_update(profile.zone.as_bytes())
            .finalize();
        let mut prefix = [0; 8];
        prefix.copy_from_slice(&digest[..8]);
        self.handle
            .0
            .read_zone
            .set(u64::from_be_bytes(prefix))
            .map_err(|_| CellGroupControllerError::Invalid("duplicate read zone"))
    }

    pub(in crate::raft) fn read_load(&self, status: &CellGroupStatus) -> Option<ReadLoad> {
        self.handle.0.read_load(status)
    }
}

impl Shared {
    pub(super) fn read_load(&self, status: &CellGroupStatus) -> Option<ReadLoad> {
        let sql = self.sql.upgrade()?.read_pressure();
        Some(ReadLoad {
            sql,
            writes: self.active_commands.load(Ordering::Relaxed).min(255) as u8,
            apply_lag: status
                .committed
                .get()
                .saturating_sub(status.applied.index.get())
                .min(u64::from(u16::MAX)) as u16,
            zone: self.read_zone.get().copied().unwrap_or_default(),
        })
    }
}

// Direct-mapped and lazily allocated. Neither a slot nor a pending sample
// pins a placement. A collision only discards hints.
#[derive(Default)]
pub(super) struct Feedback {
    slots: OnceLock<Box<[Mutex<Window>]>>,
}

#[derive(Default)]
struct Window {
    generation: u64,
    view: Weak<GroupRoute>,
    key: u64,
    progress: Progress,
    peers: Vec<(MemberId, Peer)>,
}

/// A new commit observed on this operation can put a follower behind its next
/// ReadIndex. Bias fresh reads toward a healthy leader during the burst. A
/// repeated, reordered or old-group witness must not extend this interval.
#[derive(Default)]
struct Progress {
    index: u64,
    until_us: u64,
}

impl Progress {
    fn observe(&mut self, index: u64, now: u64) {
        if index > self.index {
            if self.index != 0 {
                self.until_us = now.saturating_add(1_000_000);
            }
            self.index = index;
        }
    }
}

#[derive(Default)]
struct Peer {
    pending: usize,
    latency_us: u64,
    last_us: u64,
    retry_us: u64,
    load: Option<(u64, ReadLoad)>,
}

impl Peer {
    fn latency(&self, now: u64) -> u64 {
        if now.saturating_sub(self.last_us) >= ESTIMATE_US {
            0
        } else {
            self.latency_us
        }
    }

    fn score(&self, plan: &Ranking, id: MemberId) -> (bool, bool, u64, u64, bool) {
        let local = plan.local == Some(id);
        let leader = plan.leader == Some(id);
        let latency = self.latency(plan.now);
        let cold = latency == 0 && self.pending == 0;
        let pending = self.pending as u64;
        let load = if local {
            plan.local_load
        } else {
            self.load
                .filter(|(at, _)| plan.now.saturating_sub(*at) < LOAD_US)
                .map(|(_, load)| load)
        }
        .unwrap_or_default();
        let pressure = u64::from(load.sql);
        let work = 64 * pending + pressure;
        let remote = !local;
        let (cost, tie, last) = match plan.policy {
            CellQueryRouting::NearestReplica => {
                // Probe cold peers once, but don't pile up concurrent probes.
                let cost = if latency == 0 && !cold {
                    u64::MAX
                } else {
                    latency
                };
                (cost, pending, remote)
            }
            CellQueryRouting::LeastLoaded => (work, latency, remote),
            CellQueryRouting::FollowerPreferred => (pending, latency, remote),
            CellQueryRouting::Adaptive => {
                // A load unit is one SQL worker. Cap the influence of remote
                // hints, including lag relative to a potentially stale commit.
                let same_zone = plan.zone != 0 && load.zone == plan.zone;
                let distance = if local {
                    0
                } else if same_zone {
                    4
                } else {
                    8
                };
                let reserve = if leader {
                    64 + 32 * u64::from(load.writes.min(4))
                } else {
                    0
                };
                let lag = 16 * u64::from(load.apply_lag.min(16));
                let weight = 64 + work + reserve + lag + distance;
                let cost = if cold {
                    0
                } else {
                    latency.max(100).saturating_mul(weight)
                };
                (cost, u64::from(leader), remote)
            }
            _ => (0, 0, remote),
        };
        let less_preferred = match plan.policy {
            CellQueryRouting::FollowerPreferred => leader,
            CellQueryRouting::Adaptive if plan.recent_commits => {
                // Leave the normal cost comparison in control when the leader
                // is itself backed up. Health always outranks this preference.
                !leader || load.sql >= 128 || load.apply_lag > 1 || load.writes >= 4
            }
            _ => false,
        };
        (plan.now < self.retry_us, less_preferred, cost, tie, last)
    }
}

struct Ranking {
    policy: CellQueryRouting,
    recent_commits: bool,
    now: u64,
    leader: Option<MemberId>,
    local: Option<MemberId>,
    local_load: Option<ReadLoad>,
    zone: u64,
}

pub(super) struct Sample<'a> {
    slot: &'a Mutex<Window>,
    generation: u64,
    member: MemberId,
    start: u64,
    latency_us: u64,
    burst_leader: bool,
    outcome: Option<(u64, Option<Reading>)>,
}

struct Reading {
    load: Option<ReadLoad>,
    group: GroupHistory,
    index: u64,
}

impl Shared {
    pub(super) fn select_replica<'a>(
        &'a self,
        history: GroupHistory,
        invocation: &CellQueryInvocation,
        plan: &mut CellQueryCandidates,
        now: u64,
        tried: &[MemberId],
        reserve_leader: bool,
    ) -> Option<Sample<'a>> {
        let slots = self
            .adaptive
            .slots
            .get_or_init(|| (0..256).map(|_| Mutex::default()).collect());
        let mut hash = DefaultHasher::new();
        (
            history,
            invocation.linearizable(),
            invocation.operation_digest(),
        )
            .hash(&mut hash);
        let key = hash.finish();
        let slot = &slots[key as usize % slots.len()];
        let mut window = slot.lock().ok()?;
        if !window.view.ptr_eq(&plan.view) || window.key != key {
            *window = Window {
                generation: window.generation.wrapping_add(1),
                view: plan.view.clone(),
                key,
                progress: Progress::default(),
                peers: plan
                    .view
                    .upgrade()?
                    .peers
                    .iter()
                    .map(|p| (p.replica.member, Peer::default()))
                    .collect(),
            };
        }
        let ranking = Ranking {
            policy: invocation.routing(),
            recent_commits: invocation.linearizable() && now < window.progress.until_us,
            now,
            leader: plan.leader,
            local: plan.local,
            local_load: plan.local_load,
            zone: self.read_zone.get().copied().unwrap_or_default(),
        };
        let (index, &member) = plan
            .members
            .iter()
            .enumerate()
            .filter(|(_, id)| !tried.contains(id))
            .min_by_key(|(_, id)| {
                let score = window
                    .peers
                    .iter()
                    .find(|(member, _)| member == *id)
                    .map(|(_, peer)| peer.score(&ranking, **id));
                (reserve_leader && Some(**id) != plan.leader, score)
            })?;
        let (_, peer) = window.peers.iter_mut().find(|(id, _)| *id == member)?;
        let latency_us = peer.latency(now);
        peer.pending += 1;
        plan.members.swap(0, index);
        Some(Sample {
            slot,
            generation: window.generation,
            member,
            start: now,
            latency_us,
            burst_leader: ranking.recent_commits
                && ranking.leader == Some(member)
                && matches!(ranking.policy, CellQueryRouting::Adaptive),
            outcome: None,
        })
    }
}

// A fast quiet-period EWMA can start a wave of duplicate quorum reads
// during commit and apply. Give the leader room for one write burst, while
// retaining the ordinary deadline share as an upper bound at the call site.
fn hedge_delay(latency_us: u64, burst_leader: bool) -> u64 {
    let ordinary = if latency_us == 0 {
        100
    } else {
        latency_us.div_ceil(250).max(10)
    };
    if burst_leader {
        ordinary.max(250)
    } else {
        ordinary
    }
}

impl Sample<'_> {
    /// A slow first read keeps its deadline. Only advance the existing
    /// fallback timer, leaving the original retry and admission limits intact.
    pub(super) fn hedge_ms(&self) -> u64 {
        hedge_delay(self.latency_us, self.burst_leader)
    }

    pub(super) fn finish(mut self, now: u64, response: Option<&CellQueryResponse>) {
        let reading = response.map(|response| {
            let witness = &response.observation().witness;
            Reading {
                load: response.remote_load(),
                group: witness.group,
                index: witness.position.index.get(),
            }
        });
        self.outcome = Some((now, reading));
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
        if let Some((now, reading)) = self.outcome.take() {
            if let Some(reading) = reading {
                let elapsed = now.saturating_sub(self.start).max(1);
                let old = peer.latency(now);
                peer.latency_us = if old == 0 {
                    elapsed
                } else {
                    old.saturating_mul(3).saturating_add(elapsed) / 4
                };
                peer.last_us = now;
                // A delayed or reordered reply must not revive old pressure.
                if let Some(load) = reading.load {
                    if peer.load.is_none_or(|(at, _)| self.start >= at) {
                        peer.load = Some((self.start, load));
                    }
                }
                if window
                    .view
                    .upgrade()
                    .is_some_and(|view| view.scope == reading.group)
                {
                    window.progress.observe(reading.index, now);
                }
            } else {
                // A retryable refusal on a busy leader should divert the
                // current burst, without steering the next batch of reads
                // away for an entire write interval.
                let cooldown = if self.burst_leader {
                    10_000
                } else {
                    REFUSAL_US
                };
                peer.retry_us = now.saturating_add(cooldown);
            }
        }
    }
}

#[cfg(test)]
#[path = "adaptive_tests.rs"]
mod tests;
