// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Seed sampling for discovery announcements. Every selection resolves a
//! peer through the current verified roster.
use super::{NodeId, Peer, Roster};
use crate::raft::fleet_catalog::FleetTrustSnapshot;
use rand::{
    seq::{IteratorRandom, SliceRandom},
    Rng,
};
use std::collections::BTreeMap;

/// While targeted-only, keep a small random sample of identities, never
/// addresses, sockets or a previous catalog. Even if only one peer renewed,
/// only observers that sampled it will prefer it on simultaneous resume.
#[derive(Default)]
pub(super) struct ResumeSeeds {
    sampled: Vec<Peer>,
    cold_failures: u8,
    reduced_last_turn: bool,
}

impl ResumeSeeds {
    pub(super) fn capture(
        cut: &FleetTrustSnapshot,
        local: NodeId,
        rng: &mut impl Rng,
    ) -> anyhow::Result<Self> {
        let partition = cut.partition_of(local);
        let managed = cut.discovery_members(partition)?.map(|host| host.node());
        // Only sample the service projection already verified for this
        // observer. Never read another partition or retain its endpoints.
        let services = cut.services.entries.iter().filter_map(|(&node, row)| {
            (!cut.revoked(row.ad.certificate)
                && cut.partition_of(node) == partition
                && cut.node(node).is_none())
            .then_some(node)
        });
        let mut sample = managed
            .chain(services)
            .filter(|&node| node != local)
            .choose_multiple(rng, 24);
        sample.shuffle(rng);
        let peers = sample.into_iter().map(|node| {
            let Some(host) = cut.node(node) else {
                let row = cut
                    .services
                    .entries
                    .get(&node)
                    .ok_or_else(|| anyhow::anyhow!("missing service binding"))?;
                return Peer::from_service(node, row);
            };
            let (generation, _) = cut
                .discovery_for(host)
                .ok_or_else(|| anyhow::anyhow!("missing discovery binding"))?;
            Peer::from_host(host, generation)
        });
        Ok(Self {
            sampled: peers.collect::<anyhow::Result<_>>()?,
            ..Self::default()
        })
    }

    pub(super) fn failed(&mut self) {
        self.cold_failures = self.cold_failures.saturating_add(1);
    }

    /// After three failed cold dials, omit the two extra contacts every
    /// other turn. The normal cursor still advances by exactly one rank.
    pub(super) fn cold_limit(&mut self) -> usize {
        self.reduced_last_turn = self.cold_failures >= 3 && !self.reduced_last_turn;
        if self.reduced_last_turn {
            1
        } else {
            3
        }
    }

    /// A missed sample still has value while the listener is cold. Spend
    /// it on the first eligible round, even if every chosen dial fails.
    /// Never resample on a catalog update or move the retry deadline.
    pub(super) fn poll(
        pending: &mut Option<Self>,
        roster: &Roster,
        now: u64,
        started: u64,
        connected: usize,
    ) -> Vec<Peer> {
        let Some(sample) = pending else {
            return Vec::new();
        };
        if roster.len() <= 64
            || connected != 0
            || now.checked_sub(started).is_none_or(|age| age >= 30_000)
        {
            *pending = None;
            return Vec::new();
        }
        let targets = sample.targets(roster);
        if !targets.is_empty() {
            *pending = None;
        }
        targets
    }

    /// An offline rotation can also advance the generation. Keep the
    /// ordinary cursor intact for the next attempt.
    pub(super) fn targets(&self, roster: &Roster) -> Vec<Peer> {
        self.sampled
            .iter()
            .filter_map(|&old| {
                let current = *roster.get(&old.node)?;
                let generation = current.generation;
                (generation > old.generation && current == Peer { generation, ..old })
                    .then_some(current)
            })
            .take(3)
            .collect()
    }

    #[cfg(test)]
    pub(super) fn sampled(&self) -> &[Peer] {
        &self.sampled
    }
}

#[test]
fn late_resume_prefers_one_verified_wave_without_skipping_cold_ranks() {
    use super::tests::roster;
    let mut peers = roster(143);
    let local = *peers.values().next().unwrap();
    let old = *peers.values().nth(1).unwrap();
    let renewed = Peer {
        generation: old.generation.checked_add(1).unwrap(),
        ..old
    };
    let pending = || {
        Some(ResumeSeeds {
            sampled: vec![old],
            ..Default::default()
        })
    };
    let mut sample = pending();
    assert!(ResumeSeeds::poll(&mut sample, &peers, 600, 100, 0).is_empty());
    let state = sample.as_mut().unwrap();
    assert_eq!(state.cold_limit(), 3);
    state.failed();
    state.failed();
    assert_eq!(state.cold_limit(), 3);
    state.failed();
    assert_eq!(state.cold_limit(), 1);
    assert_eq!(state.cold_limit(), 3);
    peers.insert(
        old.node,
        Peer {
            epoch: old.epoch + 1,
            ..renewed
        },
    );
    assert!(ResumeSeeds::poll(&mut sample, &peers, 9000, 100, 0).is_empty());
    peers.insert(old.node, renewed);
    assert_eq!(
        ResumeSeeds::poll(&mut sample, &peers, 30_099, 100, 0),
        [renewed]
    );
    assert!(sample.is_none());
    for (time, connected) in [(30_100, 0), (99, 0), (800, 1)] {
        let mut sample = pending();
        assert!(ResumeSeeds::poll(&mut sample, &peers, time, 100, connected).is_empty());
        assert!(sample.is_none());
    }
    for size in [65, 143, 1000] {
        let peers = roster(size);
        let seeds = Seeds::new(&peers, local, std::iter::empty());
        let mut state = pending().unwrap();
        let mut seen = std::collections::BTreeSet::new();
        let mut cursor = 17;
        for _ in 1..size {
            let targets = seeds.targets(&peers, &mut cursor);
            seen.insert(targets[0].node);
            for _ in 0..state.cold_limit() {
                state.failed();
            }
        }
        assert_eq!(seen.len(), peers.len() - 1);
    }
    let mut small = roster(64);
    small.insert(old.node, renewed);
    let mut sample = pending();
    assert!(ResumeSeeds::poll(&mut sample, &small, 800, 100, 0).is_empty());
    assert!(sample.is_none());
}

/// Early listeners can exhaust their renewal window long before the last
/// listener returns. A direct retry then waits up to 30 seconds. Ask already
/// observed peers for a Feed during that wait, never the missing listener.
pub(super) struct FinalSamples {
    remaining: u8,
    next: Option<u64>,
}

impl FinalSamples {
    pub(super) fn new(resuming: bool) -> Self {
        Self {
            remaining: if resuming { 3 } else { 0 },
            next: None,
        }
    }

    /// Poll from the ordinary event loop after renewal sampling retires.
    /// No extra wakeups. Roster changes never replenish the per-resume cap.
    pub(super) fn poll(
        &mut self,
        now: u64,
        seeds: &Seeds,
        shedding: bool,
        rng: &mut impl Rng,
    ) -> Option<NodeId> {
        if self.remaining == 0 {
            return None;
        }
        let missing = seeds.ids.len() - seeds.connected;
        if seeds.ids.len() < 64 || missing == 0 || seeds.connected == 0 {
            self.remaining = 0;
            return None;
        }
        if missing != 1 || shedding {
            self.next = None;
            return None;
        }
        if self.next.is_some_and(|due| now < due) {
            return None;
        }
        let due = now.saturating_add(rng.gen_range(3000..=5000));
        self.next.replace(due)?;
        self.remaining -= 1;
        seeds.connected().choose(rng).copied()
    }
}

/// One budget per connected owner. During a staged restart, walking the
/// missing suffix can hit a different closed listener on *every* turn.
/// Per-address backoff would therefore allow the entire burst through.
#[derive(Default)]
pub(super) struct MissingRetry {
    retry_at: u64,
    at_failure: usize,
    peak: usize,
    growing_until: u64,
    growth_limit: Option<u64>,
    resuming: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Round {
    Ordinary,
    Missing,
    Backoff,
    Growing,
}

impl MissingRetry {
    pub(super) fn new(resuming: bool) -> Self {
        Self {
            resuming,
            ..Self::default()
        }
    }

    pub(super) fn round(&mut self, now: u64, total: usize, connected: usize) -> Round {
        // Initial cold attempts must visit every rank even on resume.
        // Losing an established view ends the special resume policy.
        if total > 64 && connected == 0 && self.peak == 0 && self.retry_at == 0 {
            return Round::Ordinary;
        }
        if total <= 64 || connected == 0 || connected + 1 >= total {
            self.reset();
            return Round::Ordinary;
        }
        if now < self.retry_at {
            return Round::Backoff;
        }
        if now < self.growing_until
            && connected >= self.at_failure + 3
            && total - connected > total.div_ceil(10).min(64)
            && (!self.resuming || connected == self.peak)
        {
            // A returning owner can see a wave before the first failed
            // dial. Start its one grace period on the first eligible turn.
            // Further joins cannot move this deadline.
            let limit = self
                .growth_limit
                .get_or_insert_with(|| now.saturating_add(30_000));
            if now < *limit {
                return Round::Growing;
            }
        }
        Round::Missing
    }

    pub(super) fn failed(&mut self, now: u64, connected: usize, rng: &mut impl Rng) {
        let delay = if self.retry_at == 0 {
            rng.gen_range(12_000..=15_000)
        } else {
            rng.gen_range(24_000..=30_000)
        };
        self.retry_at = now.saturating_add(delay);
        self.growth_limit = Some(self.retry_at.saturating_add(30_000));
        self.at_failure = connected;
        self.peak = connected;
        self.growing_until = 0;
    }

    /// During a wave of joins, probing the still-closed suffix rarely
    /// helps. Only new highs in observed membership can defer an attempt.
    /// Neither churn at the same size nor catalog updates buy extra time.
    pub(super) fn joined(&mut self, now: u64, connected: usize) {
        if (self.resuming || self.retry_at != 0) && connected > self.peak {
            self.peak = connected;
            // A staged rollout visits several partitions between local
            // joins. Allow a second five-second interval only on resume.
            self.growing_until = now.saturating_add(if self.resuming { 10_000 } else { 5000 });
        }
    }

    pub(super) fn reset(&mut self) {
        *self = Self::default();
    }
}

/// Keep connected IDs in the prefix and unobserved IDs in the suffix.
/// Crossing the boundary costs one swap. A cold start keeps catalog order
/// so the first three contacts are spread across independent ranks.
pub(super) struct Seeds {
    ids: Vec<NodeId>,
    rank: BTreeMap<NodeId, usize>,
    connected: usize,
}

impl Seeds {
    pub(super) fn new(roster: &Roster, own: Peer, active: impl Iterator<Item = Peer>) -> Self {
        let ids: Vec<_> = roster
            .keys()
            .copied()
            .filter(|id| *id != own.node)
            .collect();
        let rank = ids.iter().enumerate().map(|(i, id)| (*id, i)).collect();
        let mut seeds = Self {
            ids,
            rank,
            connected: 0,
        };
        for peer in active {
            seeds.observe(roster, peer, true);
        }
        seeds
    }

    fn swap(&mut self, a: usize, b: usize) {
        if a != b {
            self.ids.swap(a, b);
            self.rank.insert(self.ids[a], a);
            self.rank.insert(self.ids[b], b);
        }
    }

    fn set_connected(&mut self, i: usize, up: bool) {
        if up && i >= self.connected {
            self.swap(i, self.connected);
            self.connected += 1;
        } else if !up && i < self.connected {
            self.connected -= 1;
            self.swap(i, self.connected);
        }
    }

    /// Retired notifications cannot suppress a direct attempt to a successor.
    pub(super) fn observe(&mut self, roster: &Roster, peer: Peer, up: bool) {
        if roster.get(&peer.node) == Some(&peer) {
            if let Some(&i) = self.rank.get(&peer.node) {
                self.set_connected(i, up);
            }
        }
    }

    pub(super) fn remove(&mut self, id: NodeId) {
        if let Some(&i) = self.rank.get(&id) {
            self.set_connected(i, false);
            let last = self.ids.len() - 1;
            self.swap(self.rank[&id], last);
            self.ids.pop();
            self.rank.remove(&id);
        }
    }

    pub(super) fn insert(&mut self, id: NodeId) {
        self.rank.entry(id).or_insert_with(|| {
            self.ids.push(id);
            self.ids.len() - 1
        });
    }

    pub(super) fn is_connected(&self, id: NodeId) -> bool {
        self.rank
            .get(&id)
            .is_some_and(|&rank| rank < self.connected)
    }

    pub(super) fn connected(&self) -> &[NodeId] {
        &self.ids[..self.connected]
    }

    pub(super) fn targets(&self, roster: &Roster, cursor: &mut usize) -> Vec<Peer> {
        let candidates = if self.connected == self.ids.len() {
            &self.ids[..]
        } else {
            &self.ids[self.connected..]
        };
        if candidates.is_empty() {
            return Vec::new();
        }
        let count = if self.connected == 0 {
            candidates.len().min(3)
        } else {
            1
        };
        let start = *cursor % candidates.len();
        *cursor = start + 1;
        (0..count)
            .filter_map(|i| {
                let slot = (start + i * candidates.len() / count) % candidates.len();
                roster.get(&candidates[slot]).copied()
            })
            .collect()
    }
}
