// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Bounded leadership balancing. Observations select a request; only the Raft
//! owner can admit it against current term, configuration and actual progress.
use crate::cell_group::GroupHistory;
use crate::consensus::{GroupScope, LogIndex, MemberId, NodeId, Term};
use crate::raft_fleet::rank_group;
use crate::raft_placement::{NodeHealth, PlacedMember};
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug)]
pub struct LeaderPolicy {
    pub max_sample_age_ms: u64,
    pub min_transfer_interval_ms: u64,
    /// Minimum utilization difference in basis points (one point = 0.01%).
    pub deadband_basis_points: u16,
}

impl LeaderPolicy {
    /// Validate explicit policy bounds before collecting observations.
    pub fn validate(&self) -> Result<(), LeaderError> {
        if !(1..=3_600_000).contains(&self.max_sample_age_ms)
            || !(1..=3_600_000).contains(&self.min_transfer_interval_ms)
            || self.deadband_basis_points > 10_000
        {
            return Err(LeaderError::InvalidPolicy);
        }
        Ok(())
    }
}

pub struct LeaderView {
    pub scope: GroupScope,
    pub term: Term,
    pub revision: LogIndex,
    pub current: MemberId,
    pub committed: LogIndex,
    pub voters: Vec<PlacedMember>,
    pub joint: bool,
    pub repairing: bool,
    /// Receiver-local time of the last attempt or controller start. Failed
    /// attempts consume the interval too; retrying must not restart transfers.
    pub last_transfer_ms: u64,
}

#[derive(Clone, Debug)]
pub struct LeaderSample {
    pub binding: PlacedMember,
    pub sampled_ms: u64,
    pub health: NodeHealth,
    pub compatible: bool,
    pub draining: bool,
    pub leaders: u32,
    pub leader_capacity: u32,
    pub matched: LogIndex,
    pub applied: LogIndex,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaderMove {
    pub scope: GroupScope,
    pub expected_term: Term,
    pub expected_revision: LogIndex,
    pub target: PlacedMember,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaderError {
    InvalidPolicy,
    InvalidView,
    InvalidSample,
}

impl std::fmt::Display for LeaderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Raft leadership placement: {self:?}")
    }
}

impl std::error::Error for LeaderError {}

/// A current voter with a fresh, capacity-bound observation. Ranking a
/// maintenance handoff never grants permission to transfer leadership.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HandoffCandidate {
    pub node: NodeId,
    pub member: MemberId,
    pub leaders: u32,
    pub capacity: u32,
}

impl HandoffCandidate {
    fn compare(&self, other: &Self, scope: &GroupHistory) -> std::cmp::Ordering {
        // Compare projected fractions exactly, including at u32::MAX.
        ((u64::from(self.leaders) + 1) * u64::from(other.capacity))
            .cmp(&((u64::from(other.leaders) + 1) * u64::from(self.capacity)))
            .then_with(|| rank_group(scope, other.node).cmp(&rank_group(scope, self.node)))
            .then_with(|| self.node.cmp(&other.node))
    }
}

/// Rank eligible survivors of a required handoff by projected utilization.
/// The caller binds each observation to the current voter and must recheck
/// its boot, term, configuration, capacity and progress at admission.
pub fn select_handoff(
    scope: &GroupHistory,
    source: NodeId,
    candidates: impl IntoIterator<Item = HandoffCandidate>,
) -> Option<HandoffCandidate> {
    candidates
        .into_iter()
        .filter(|target| target.node != source && target.leaders < target.capacity)
        .min_by(|left, right| left.compare(right, scope))
}

impl From<&LeaderSample> for HandoffCandidate {
    fn from(sample: &LeaderSample) -> Self {
        Self {
            node: sample.binding.node,
            member: sample.binding.member,
            leaders: sample.leaders,
            capacity: sample.leader_capacity,
        }
    }
}

/// Check a group view and its voter samples before any balancing decision.
/// Count-based and workload-based balancing share these refusals.
pub(crate) fn validate_observations(
    view: &LeaderView,
    samples: &[LeaderSample],
    now_ms: u64,
) -> Result<(), LeaderError> {
    if view.scope.validate().is_err()
        || view.term.get() == 0
        || view.term.get() >= u64::MAX - 2
        || view.revision.get() == 0
        || view.revision.get() >= u64::MAX - 2
        || view.committed.get() == 0
        || view.committed.get() >= u64::MAX - 2
        || !(3..=16).contains(&view.voters.len())
        || view.last_transfer_ms > now_ms
    {
        return Err(LeaderError::InvalidView);
    }
    let mut members = BTreeSet::new();
    let mut nodes = BTreeSet::new();
    let mut disks = BTreeSet::new();
    if view.voters.iter().any(|voter| {
        !members.insert(voter.member) || !nodes.insert(voter.node) || !disks.insert(voter.disk)
    }) || !members.contains(&view.current)
    {
        return Err(LeaderError::InvalidView);
    }
    let mut observed = BTreeSet::new();
    if samples.len() > 16
        || samples.iter().any(|sample| {
            !observed.insert(sample.binding.member)
                || !view.voters.contains(&sample.binding)
                || sample.sampled_ms > now_ms
                || sample.leader_capacity == 0
                || sample.matched.get() >= u64::MAX - 2
                || sample.applied.get() >= u64::MAX - 2
        })
    {
        return Err(LeaderError::InvalidSample);
    }
    Ok(())
}

/// Whether a voter observation is no older than `max_sample_age_ms` and
/// reports a healthy node.
pub(crate) fn fresh(sample: &LeaderSample, max_sample_age_ms: u64, now_ms: u64) -> bool {
    now_ms
        .checked_sub(sample.sampled_ms)
        .is_some_and(|age| age <= max_sample_age_ms)
        && sample.health == NodeHealth::Healthy
}

/// Whether `target` may receive leadership of `view`: a fresh, compatible,
/// non-draining voter other than the current leader, with spare leader
/// capacity, that has matched and applied the view's committed index. A
/// merely reachable follower never qualifies.
pub(crate) fn eligible_target(
    view: &LeaderView,
    target: &LeaderSample,
    max_sample_age_ms: u64,
    now_ms: u64,
) -> bool {
    target.binding.member != view.current
        && fresh(target, max_sample_age_ms, now_ms)
        && target.compatible
        && !target.draining
        && target.leaders < target.leader_capacity
        && target.matched >= view.committed
        && target.applied >= view.committed
}

/// Select one current voter with fresh compatible applied/caught-up state.
/// Normal balancing must strictly reduce peak leader utilization after the
/// move, without reversing the relative load of the two nodes. Draining may
/// bypass the load threshold, but never target eligibility or the cooldown.
pub fn select_leader(
    view: &LeaderView,
    samples: &[LeaderSample],
    policy: LeaderPolicy,
    now_ms: u64,
) -> Result<Option<LeaderMove>, LeaderError> {
    policy.validate()?;
    validate_observations(view, samples, now_ms)?;
    if view.joint
        || view.repairing
        || now_ms - view.last_transfer_ms < policy.min_transfer_interval_ms
    {
        return Ok(None);
    }
    let Some(current) = samples.iter().find(|s| s.binding.member == view.current) else {
        return Ok(None);
    };
    if !fresh(current, policy.max_sample_age_ms, now_ms) || current.leaders == 0 {
        return Ok(None);
    }
    let c = u128::from(current.leaders);
    let capacity = u128::from(current.leader_capacity);
    let history = GroupHistory::from(&view.scope);
    let candidate = samples
        .iter()
        .filter(|target| {
            if !eligible_target(view, target, policy.max_sample_age_ms, now_ms) {
                return false;
            }
            if current.draining {
                return true;
            }
            let t = u128::from(target.leaders);
            let target_capacity = u128::from(target.leader_capacity);
            let difference = (c * target_capacity).checked_sub(t * capacity);
            difference.is_some_and(|difference| {
                difference > 0
                    && difference * 10_000
                        >= u128::from(policy.deadband_basis_points) * capacity * target_capacity
                    && (c - 1) * target_capacity >= (t + 1) * capacity
                    && (t + 1) * capacity < c * target_capacity
            })
        })
        .min_by(|left, right| {
            HandoffCandidate::from(*left).compare(&HandoffCandidate::from(*right), &history)
        });
    Ok(candidate.map(|target| LeaderMove {
        scope: view.scope.clone(),
        expected_term: view.term,
        expected_revision: view.revision,
        target: target.binding.clone(),
    }))
}

#[cfg(test)]
#[path = "raft_leadership_tests.rs"]
mod tests;
