// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Which nodes follow an owner: in an ordinary fleet those with the fewest
//! owners, under a protected profile those that its hard constraints allow,
//! with a deployment limit of 256 nodes.
use crate::log_tier::FollowerPolicy;

/// One node that an owner in an ordinary fleet could stream to.
#[derive(Clone, Copy, Debug)]
pub struct Follower<'a> {
    pub name: &'a str,
    /// It failed this owner a short while ago.
    pub doubtful: bool,
    /// How many other owners stream to it.
    pub owners: usize,
}

/// Choose the nodes that the fewest other owners stream to, so that no node
/// has to store the writes of a large part of the fleet.
///
/// The fair share of a node is `target` owners. Nodes are equal up to one more,
/// since a node that just died has few owners as well: they leave it while its
/// lease still looks live. Equals are taken in the order of a hash ring after
/// the owner, because owners that choose at the same moment see the same counts
/// and would otherwise all pick the same nodes. A doubtful node comes last, yet
/// it is better than none.
pub fn spread<'a>(owner: &str, mut nodes: Vec<Follower<'a>>, target: usize) -> Vec<&'a str> {
    let start = position(owner);
    nodes.sort_by_key(|node| {
        (
            node.doubtful,
            node.owners.max(target + 1),
            position(node.name).wrapping_sub(start),
            node.name,
        )
    });
    nodes.truncate(target);
    nodes.into_iter().map(|node| node.name).collect()
}

/// Every node of one build puts a name at the same place. Builds may differ,
/// because the place only spreads load.
fn position(name: &str) -> u64 {
    use std::hash::{DefaultHasher, Hash as _, Hasher as _};

    let mut hasher = DefaultHasher::new();
    name.hash(&mut hasher);
    hasher.finish()
}

#[derive(Clone, Copy, Debug)]
pub struct Candidate<'a> {
    pub name: &'a str,
    pub host: &'a str,
    pub region: &'a str,
    pub zone: &'a str,
    pub disk: &'a str,
    pub retained: bool,
}

impl Candidate<'_> {
    fn separate(self, other: Self, zones: bool) -> bool {
        self.name != other.name
            && self.disk != other.disk
            && self.host != other.host
            && (!zones || (self.region, self.zone) != (other.region, other.zone))
    }
}

/// Consider all pairs, so a high ranked single candidate cannot mask a
/// legal pair. Preserve a legal installed set at equal width.
pub fn select<'a>(
    owner: Candidate<'a>,
    candidates: &[Candidate<'a>],
    policy: FollowerPolicy,
    zones: bool,
) -> Vec<&'a str> {
    if candidates.len() > 255 {
        return Vec::new();
    }
    let mut eligible = candidates
        .iter()
        .copied()
        .filter(|c| owner.separate(*c, zones))
        .collect::<Vec<_>>();
    eligible.sort_by_key(|c| (!c.retained, c.name));
    if policy.target() == 2 {
        for (i, first) in eligible.iter().enumerate() {
            if let Some(second) = eligible[i + 1..]
                .iter()
                .find(|second| first.separate(**second, zones))
            {
                return vec![first.name, second.name];
            }
        }
    }
    if policy.minimum() == 1 {
        return eligible.first().map(|c| c.name).into_iter().collect();
    }
    Vec::new()
}

/// Disk utilization in basis points, incoming bytes/sec, fsync p99 in
/// microseconds and occupied append slots. Samples never grant admission.
pub type Pressure = [u64; 4];

/// Compare every legal pair. Use the same hard constraints and fallback
/// width as static selection, even if only part of the fleet reports load.
pub fn ranked<'a>(
    owner: Candidate<'a>,
    peers: &[Candidate<'a>],
    policy: FollowerPolicy,
    zones: bool,
    samples: &std::collections::BTreeMap<&str, Pressure>,
) -> Vec<&'a str> {
    let fallback = select(owner, peers, policy, zones);
    if fallback.is_empty() || peers.iter().any(|p| !samples.contains_key(p.name)) {
        return fallback;
    }
    let eligible: Vec<_> = peers
        .iter()
        .copied()
        .filter(|p| owner.separate(*p, zones))
        .collect();
    let mut best = None;
    for (i, a) in eligible.iter().enumerate() {
        for b in &eligible[i..] {
            if (fallback.len() == 1 && a.name != b.name)
                || (fallback.len() == 2 && !a.separate(*b, zones))
            {
                continue;
            }
            let x = samples[a.name];
            let y = samples[b.name];
            let score = (
                x[0].max(y[0]),
                x[1].max(y[1]),
                x[2].max(y[2]),
                x[3].max(y[3]),
                usize::from(!a.retained) + usize::from(!b.retained),
                a.name.min(b.name),
                a.name.max(b.name),
            );
            if best.is_none_or(|old| score < old) {
                best = Some(score);
            }
        }
    }
    match best {
        Some((_, _, _, _, _, a, b)) if a != b => vec![a, b],
        Some((_, _, _, _, _, a, _)) => vec![a],
        None => fallback,
    }
}

/// Discretionary changes require independent fresh observations and a
/// cooldown. Loss of eligibility bypasses this state entirely.
#[derive(Default)]
pub struct Balance {
    proposal: Vec<String>,
    observations: usize,
    last_sample: u64,
    since: u64,
    last_move: Option<u64>,
    changes: u64,
    short_since: Option<u64>,
    reduced_ms: u64,
}

impl Balance {
    pub fn consider(
        &mut self,
        now: u64,
        sampled: (u64, u64),
        proposed: &[&str],
        old: Pressure,
        new: Pressure,
    ) -> bool {
        let benefit = old[0].saturating_sub(new[0]) >= 500
            || (new[0] <= old[0]
                && (old[1].saturating_sub(new[1]) >= (old[1] / 5).max(1 << 20)
                    || (new[1] <= old[1]
                        && old[2].saturating_sub(new[2]) >= (old[2] / 5).max(5000))));
        if !benefit
            || proposed.is_empty()
            || self
                .last_move
                .is_some_and(|last| now.saturating_sub(last) < 60_000)
        {
            self.reset();
            return false;
        }
        if self.proposal != proposed {
            self.reset();
            self.since = now;
            self.proposal = proposed.iter().map(|s| s.to_string()).collect();
        }
        // A new minimum timestamp alone could count the same overloaded
        // member repeatedly as the other leases renew. Require the whole
        // comparison to be newer than the preceding sample window.
        if sampled.0 > self.last_sample {
            self.last_sample = sampled.1;
            self.observations += 1;
        }
        self.observations >= 3 && now.saturating_sub(self.since) >= 10_000
    }

    pub fn reset(&mut self) {
        self.proposal.clear();
        self.observations = 0;
        self.last_sample = 0;
    }

    pub fn installed(&mut self, now: u64) {
        if self.last_move.is_some() {
            self.changes += 1;
        }
        self.last_move = Some(now);
        self.reset();
    }

    pub fn observe(&mut self, now: u64, short: bool) -> (u64, u64) {
        if short {
            self.short_since.get_or_insert(now);
        } else if let Some(since) = self.short_since.take() {
            self.reduced_ms = self.reduced_ms.saturating_add(now.saturating_sub(since));
        }
        (
            self.changes,
            self.reduced_ms.saturating_add(
                self.short_since
                    .map_or(0, |since| now.saturating_sub(since)),
            ),
        )
    }
}
