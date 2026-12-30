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
pub(super) struct ResumeSeeds(Vec<Peer>);

impl ResumeSeeds {
    pub(super) fn capture(
        cut: &FleetTrustSnapshot,
        local: NodeId,
        rng: &mut impl Rng,
    ) -> anyhow::Result<Self> {
        let mut sample = cut
            .discovery_members(cut.partition_of(local))?
            .filter(|host| host.node() != local)
            .choose_multiple(rng, 24);
        sample.shuffle(rng);
        let peers = sample.into_iter().map(|host| {
            let (generation, _) = cut
                .discovery_for(host)
                .ok_or_else(|| anyhow::anyhow!("missing discovery binding"))?;
            Peer::from_host(host, generation)
        });
        Ok(Self(peers.collect::<anyhow::Result<_>>()?))
    }

    /// One cold round only. An offline rotation can also advance the
    /// generation. Keep the ordinary cursor intact for the next attempt.
    pub(super) fn targets(self, roster: &Roster) -> Vec<Peer> {
        self.0
            .into_iter()
            .filter_map(|old| {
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
        &self.0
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
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Round {
    Ordinary,
    Missing,
    Defer,
}

impl MissingRetry {
    pub(super) fn round(&mut self, now: u64, total: usize, connected: usize) -> Round {
        if total <= 64 || connected == 0 || connected + 1 >= total {
            self.reset();
            Round::Ordinary
        } else if now < self.retry_at
            || (now < self.growing_until
                && connected >= self.at_failure + 3
                && total - connected - 1 >= total.div_ceil(10).min(64))
        {
            Round::Defer
        } else {
            Round::Missing
        }
    }

    pub(super) fn failed(&mut self, now: u64, connected: usize, rng: &mut impl Rng) {
        let delay = if self.retry_at == 0 {
            rng.gen_range(12_000..=15_000)
        } else {
            rng.gen_range(24_000..=30_000)
        };
        self.retry_at = now.saturating_add(delay);
        self.at_failure = connected;
        self.peak = connected;
        self.growing_until = 0;
    }

    /// During a wave of joins, probing the still-closed suffix rarely
    /// helps. Only new highs in observed membership can defer an attempt.
    /// Neither churn at the same size nor catalog updates buy extra time.
    pub(super) fn joined(&mut self, now: u64, connected: usize) {
        if self.retry_at != 0 && connected > self.peak {
            self.peak = connected;
            self.growing_until = now
                .saturating_add(5000)
                .min(self.retry_at.saturating_add(30_000));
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
