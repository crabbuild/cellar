// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Optional workload-aware leader balancing (FO-05 decision core).
//!
//! A controller feeds complete, receiver-local workload windows into
//! [`LoadBalancer::observe`] and asks [`LoadBalancer::plan`] for at most one
//! optional leadership transfer. The result selects a request only: the group
//! owner still admits it against its current term, configuration and progress.
//! Required handoffs use [`crate::raft_leadership::select_handoff`] and never
//! wait for this planner. Nothing here writes fleet state, so business traffic
//! performs no new conditional write per command.
//!
//! Work is modelled per role, as the fleet-operations design requires: every
//! local voter pays its follower-equivalent apply cost, and a leader also pays
//! incremental execution work. A leadership transfer moves only the
//! incremental leader work; follower apply cost stays on both nodes. Unknown
//! load is never zero: a window that misses a node or a history stops optional
//! movement.
//!
//! Optional performance moves accept a lexicographic potential `(P, E)`:
//! `P` is the largest normalized node pressure and `E` sums
//! `capacity_share * utilization²`. A move must not raise `P` and must lower
//! `(P, E)`. All comparisons are exact integer cross-multiplications.
//!
//! At most one optional action is outstanding. After the owner settles it, the
//! next optional decision waits for a complete window that starts after the
//! settlement, so seed-time effects are never credited as relief. A group
//! whose observed relief does not support its prediction is suppressed.

use crate::consensus::{GroupScope, NodeId};
use crate::raft_leadership::{
    eligible_target, fresh, validate_observations, LeaderError, LeaderMove, LeaderSample,
    LeaderView,
};
use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// Nodes in one fleet window; the fleet implementation bound.
pub const MAX_NODES: usize = 64;
/// Groups one planning call may consider; the fleet history bound.
pub const MAX_CANDIDATES: usize = 10_000;
/// Groups whose optional candidacy may be suppressed at once.
pub const MAX_SUPPRESSED: usize = 10_000;
/// Longest window streak a policy may require.
pub const MAX_STREAK: u32 = 16;
/// Largest work or capacity figure, in CPU microseconds per window. The bound
/// keeps every exact comparison inside `u128`.
pub const MAX_WORK_MICROS: u64 = 1 << 40;

const BASIS_POINTS: u128 = 10_000;
const MAX_INTERVAL_MS: u64 = 86_400_000;

/// Explicit bounds for optional balancing. Times are receiver-local
/// milliseconds; work is CPU microseconds per window.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LoadPolicy {
    /// Exact length of every workload window.
    pub window_ms: u64,
    /// Oldest window end, relative to now, that may still justify a move.
    pub max_window_age_ms: u64,
    /// Oldest voter progress sample that may make a target eligible.
    pub max_sample_age_ms: u64,
    /// Source-target pressure gap that triggers optional movement.
    pub trigger_gap_basis_points: u32,
    /// Consecutive complete windows that must each show the trigger gap.
    pub trigger_windows: u32,
    /// Smallest predicted source pressure relief worth a transfer. It covers
    /// the measurement uncertainty of the role-cost estimate.
    pub uncertainty_basis_points: u32,
    /// Foreground p99 ceiling above which optional movement pauses.
    pub p99_ceiling_micros: u64,
    /// Share of the ceiling below which a window counts toward resuming.
    pub resume_watermark_basis_points: u32,
    /// Consecutive healthy windows required before optional movement resumes.
    pub resume_windows: u32,
    /// Consecutive windows of growing archive backlog that pause movement.
    pub backlog_growth_windows: u32,
    /// Minimum spacing of transfer attempts touching one node, as source or
    /// target. Failed attempts consume it too.
    pub node_attempt_interval_ms: u64,
    /// Minimum spacing of transfers of one group, measured from the view's
    /// last attempt.
    pub group_cooldown_ms: u64,
    /// Share of the predicted relief that a fresh post-settlement observation
    /// must show for the group to stay a candidate.
    pub support_basis_points: u32,
    /// How long an unsupported group stays out of optional candidacy.
    pub suppress_ms: u64,
}

impl LoadPolicy {
    /// The initial profile from the fleet-operations design: 10-second
    /// windows, a five-point gap held for three windows, a pause above the p99
    /// ceiling that lifts after three windows below 80% of it, one attempt per
    /// node per five seconds and a 60-second group cooldown.
    pub const fn initial(p99_ceiling_micros: u64) -> Self {
        Self {
            window_ms: 10_000,
            max_window_age_ms: 10_000,
            max_sample_age_ms: 10_000,
            trigger_gap_basis_points: 500,
            trigger_windows: 3,
            uncertainty_basis_points: 100,
            p99_ceiling_micros,
            resume_watermark_basis_points: 8_000,
            resume_windows: 3,
            backlog_growth_windows: 3,
            node_attempt_interval_ms: 5_000,
            group_cooldown_ms: 60_000,
            support_basis_points: 5_000,
            suppress_ms: 600_000,
        }
    }

    /// Validate explicit policy bounds before collecting observations.
    pub fn validate(&self) -> Result<(), LoadError> {
        let interval = 1..=MAX_INTERVAL_MS;
        let fraction = 1..=10_000;
        let streak = 1..=MAX_STREAK;
        if !interval.contains(&self.window_ms)
            || !interval.contains(&self.max_window_age_ms)
            || !interval.contains(&self.max_sample_age_ms)
            || !fraction.contains(&self.trigger_gap_basis_points)
            || !streak.contains(&self.trigger_windows)
            || self.uncertainty_basis_points > 10_000
            || self.p99_ceiling_micros == 0
            || !fraction.contains(&self.resume_watermark_basis_points)
            || !streak.contains(&self.resume_windows)
            || !streak.contains(&self.backlog_growth_windows)
            || !interval.contains(&self.node_attempt_interval_ms)
            || !interval.contains(&self.group_cooldown_ms)
            || !fraction.contains(&self.support_basis_points)
            || !interval.contains(&self.suppress_ms)
        {
            return Err(LoadError::InvalidPolicy);
        }
        Ok(())
    }
}

/// Foreground traffic a node served during one window.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Traffic {
    /// No foreground requests arrived. Idle is an explicit observation; it
    /// never stands in for a missing latency sample.
    Idle,
    /// Requests received, the subset refused, and the p99 latency.
    Measured {
        requests: u64,
        rejected: u64,
        p99_micros: u64,
    },
}

/// One node's receiver-local workload window, in CPU microseconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NodeWindow {
    pub node: NodeId,
    /// Process and profile revision that produced the sample. A change
    /// restarts the trigger streak.
    pub profile_revision: u64,
    /// Histories the node's inventory holds. Observing fewer is incomplete.
    pub histories_required: u32,
    pub histories_observed: u32,
    /// Work the node's accepted profile serves in one window.
    pub capacity_micros: u64,
    /// Host work independent of replicas.
    pub fixed_micros: u64,
    /// Follower-equivalent apply work of every local voter, leaders included.
    pub follower_micros: u64,
    /// Incremental execution work of the node's local leaders.
    pub leader_micros: u64,
    /// Admitted archive, seed and controller work.
    pub background_micros: u64,
    /// Archive work outstanding at the window end, in a declared unit.
    pub archive_backlog: u64,
    /// Whether CPU throttling was observed during the window.
    pub throttled: bool,
    pub traffic: Traffic,
}

impl NodeWindow {
    fn validate(&self) -> Result<(), LoadError> {
        let work = [
            self.capacity_micros,
            self.fixed_micros,
            self.follower_micros,
            self.leader_micros,
            self.background_micros,
        ];
        let traffic_invalid = matches!(
            self.traffic,
            Traffic::Measured { requests, rejected, .. } if requests == 0 || rejected > requests
        );
        if self.capacity_micros == 0
            || work.iter().any(|value| *value > MAX_WORK_MICROS)
            || traffic_invalid
        {
            return Err(LoadError::InvalidWindow);
        }
        Ok(())
    }

    /// Fixed, follower, incremental leader and background work.
    fn demand(&self) -> u128 {
        u128::from(self.fixed_micros)
            + u128::from(self.follower_micros)
            + u128::from(self.leader_micros)
            + u128::from(self.background_micros)
    }

    fn pressure(&self) -> Pressure {
        Pressure {
            demand: self.demand(),
            capacity: u128::from(self.capacity_micros),
        }
    }

    fn rejected(&self) -> bool {
        matches!(self.traffic, Traffic::Measured { rejected, .. } if rejected > 0)
    }
}

/// A complete observation of the fleet over `[start_ms, end_ms)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FleetWindow {
    pub start_ms: u64,
    pub end_ms: u64,
    /// Every node the fleet inventory requires in this window.
    pub inventory: BTreeSet<NodeId>,
    pub nodes: Vec<NodeWindow>,
}

/// Whether an accepted window can support optional decisions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WindowStatus {
    Complete,
    /// A node or history is missing, the window has the wrong length or it
    /// has expired. Optional movement stops until a new streak forms.
    Incomplete,
}

/// The pause latch for optional movement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Gate {
    Running,
    /// Paused under pressure; `healthy` counts consecutive healthy windows.
    Paused {
        healthy: u32,
    },
}

/// One optional transfer and the prediction that justified it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoadMove {
    pub transfer: LeaderMove,
    pub source: NodeId,
    pub target: NodeId,
    /// Incremental leader work predicted to leave the source per window.
    pub moved_micros: u64,
    /// Source demand in the window that justified the move.
    pub source_demand_micros: u64,
    /// Predicted largest fleet pressure after the move, in basis points.
    pub predicted_peak_basis_points: u64,
}

/// What a fresh post-settlement window showed for a completed transfer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObservedRelief {
    pub action: LoadMove,
    /// Source demand reduction in the first complete window that started at
    /// or after settlement.
    pub observed_micros: u64,
    /// False when the relief fell short of the policy share of the
    /// prediction or either node refused traffic in that window.
    pub supported: bool,
}

/// The owner's terminal result for an admitted attempt. An ambiguous result
/// is not settled: the action stays outstanding until it is reconciled.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransferOutcome {
    Transferred,
    Failed,
}

/// Why no optional transfer was proposed. Candidate refusals are ordered by
/// how far the furthest candidate progressed. These are planner diagnostics,
/// not claims that a node failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum HoldReason {
    /// No complete, unexpired window streak covers every required node.
    IncompleteSample,
    /// Optional movement is paused under foreground or backlog pressure.
    Paused,
    /// An admitted attempt has no terminal outcome yet.
    AwaitingSettlement,
    /// A settled transfer awaits its first post-settlement window.
    AwaitingObservation,
    /// Every group is joint, repairing, cooling down or suppressed.
    CoolingDown,
    NoEligibleLeaderTarget,
    /// No source-target gap held for the whole trigger streak.
    Untriggered,
    /// No transfer lowers the `(P, E)` potential without raising `P`.
    NoImprovement,
    BelowUncertaintyMargin,
    MoveBudgetExhausted,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LoadDecision {
    /// Boxed: the action carries the full group scope.
    Transfer(Box<LoadMove>),
    Hold(HoldReason),
}

/// One group the controller offers for optional balancing.
pub struct LoadCandidate<'a> {
    pub view: &'a LeaderView,
    pub samples: &'a [LeaderSample],
    /// Incremental leader work this group added to its leader's node in the
    /// latest window, in CPU microseconds.
    pub leader_micros: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LoadError {
    InvalidPolicy,
    InvalidWindow,
    InvalidCandidate,
    /// An optional action is already outstanding.
    ActionPending,
    /// The settlement names no outstanding admitted action.
    UnknownAction,
    Leader(LeaderError),
}

impl std::fmt::Display for LoadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Raft workload leader balancing: {self:?}")
    }
}

impl std::error::Error for LoadError {}

impl From<LeaderError> for LoadError {
    fn from(error: LeaderError) -> Self {
        Self::Leader(error)
    }
}

/// An exact ratio of demand to capacity.
#[derive(Clone, Copy, Debug)]
struct Pressure {
    demand: u128,
    capacity: u128,
}

impl Pressure {
    fn compare(self, other: Self) -> Ordering {
        (self.demand * other.capacity).cmp(&(other.demand * self.capacity))
    }

    fn basis_points(self) -> u128 {
        self.demand * BASIS_POINTS / self.capacity
    }
}

#[derive(Debug)]
enum Pending {
    Admitted(LoadMove),
    Settled { action: LoadMove, settled_ms: u64 },
}

struct Choice {
    peak: Pressure,
    action: LoadMove,
}

impl Choice {
    /// Lower predicted peak first, then more relief, then a stable order.
    fn better_than(&self, other: &Self) -> bool {
        match self.peak.compare(other.peak) {
            Ordering::Less => true,
            Ordering::Greater => false,
            Ordering::Equal => {
                (
                    Reverse(self.action.moved_micros),
                    &self.action.transfer.scope,
                    self.action.transfer.target.member,
                ) < (
                    Reverse(other.action.moved_micros),
                    &other.action.transfer.scope,
                    other.action.transfer.target.member,
                )
            }
        }
    }
}

/// Bounded state for optional workload balancing. Every collection is bounded
/// by the node, streak or suppression limits above.
#[derive(Debug)]
pub struct LoadBalancer {
    policy: LoadPolicy,
    last_end_ms: Option<u64>,
    latest: Option<FleetWindow>,
    /// Node pressure in basis points for up to `trigger_windows` contiguous
    /// complete windows, oldest first.
    streak: VecDeque<BTreeMap<NodeId, u128>>,
    backlog: Option<u128>,
    backlog_growth: u32,
    gate: Gate,
    attempts: BTreeMap<NodeId, u64>,
    pending: Option<Pending>,
    suppressed: BTreeMap<GroupScope, u64>,
    last_observed: Option<ObservedRelief>,
}

impl LoadBalancer {
    pub fn new(policy: LoadPolicy) -> Result<Self, LoadError> {
        policy.validate()?;
        Ok(Self {
            policy,
            last_end_ms: None,
            latest: None,
            streak: VecDeque::new(),
            backlog: None,
            backlog_growth: 0,
            gate: Gate::Running,
            attempts: BTreeMap::new(),
            pending: None,
            suppressed: BTreeMap::new(),
            last_observed: None,
        })
    }

    pub fn gate(&self) -> Gate {
        self.gate
    }

    /// The latest prediction compared with its post-settlement observation.
    pub fn last_observed(&self) -> Option<&ObservedRelief> {
        self.last_observed.as_ref()
    }

    /// Accept the next window. Windows must not overlap or run backwards. An
    /// incomplete window clears the trigger streak and resume progress.
    pub fn observe(&mut self, window: FleetWindow, now_ms: u64) -> Result<WindowStatus, LoadError> {
        if window.start_ms >= window.end_ms
            || window.end_ms > now_ms
            || window.nodes.len() > MAX_NODES
            || window.inventory.len() > MAX_NODES
            || self.last_end_ms.is_some_and(|end| window.start_ms < end)
        {
            return Err(LoadError::InvalidWindow);
        }
        let mut seen = BTreeSet::new();
        for node in &window.nodes {
            node.validate()?;
            if !seen.insert(node.node) {
                return Err(LoadError::InvalidWindow);
            }
        }
        self.last_end_ms = Some(window.end_ms);
        self.prune(now_ms);
        let complete = !window.inventory.is_empty()
            && seen == window.inventory
            && window.end_ms - window.start_ms == self.policy.window_ms
            && now_ms - window.end_ms <= self.policy.max_window_age_ms
            && window
                .nodes
                .iter()
                .all(|node| node.histories_observed >= node.histories_required);
        if !complete {
            self.streak.clear();
            self.latest = None;
            if let Gate::Paused { healthy } = &mut self.gate {
                *healthy = 0;
            }
            return Ok(WindowStatus::Incomplete);
        }
        let contiguous = self.latest.as_ref().is_some_and(|latest| {
            latest.end_ms == window.start_ms
                && latest.nodes.len() == window.nodes.len()
                && latest.nodes.iter().all(|before| {
                    window.nodes.iter().any(|after| {
                        after.node == before.node
                            && after.profile_revision == before.profile_revision
                    })
                })
        });
        if !contiguous {
            self.streak.clear();
        }
        self.streak.push_back(
            window
                .nodes
                .iter()
                .map(|node| (node.node, node.pressure().basis_points()))
                .collect(),
        );
        while self.streak.len() > self.policy.trigger_windows as usize {
            self.streak.pop_front();
        }
        self.update_gate(&window);
        self.observe_relief(&window, now_ms);
        self.latest = Some(window);
        Ok(WindowStatus::Complete)
    }

    /// Record that the owner admitted `action`. The attempt consumes the
    /// interval of both nodes whatever its outcome, and blocks further
    /// optional decisions until it is settled and observed.
    pub fn record_attempt(&mut self, action: &LoadMove, now_ms: u64) -> Result<(), LoadError> {
        if self.pending.is_some() {
            return Err(LoadError::ActionPending);
        }
        self.prune(now_ms);
        self.attempts.insert(action.source, now_ms);
        self.attempts.insert(action.target, now_ms);
        self.pending = Some(Pending::Admitted(action.clone()));
        Ok(())
    }

    /// Record the owner's terminal outcome for the admitted attempt on
    /// `scope`. A failure credits nothing; a transfer awaits observation.
    pub fn settle(
        &mut self,
        scope: &GroupScope,
        outcome: TransferOutcome,
        now_ms: u64,
    ) -> Result<(), LoadError> {
        let action = match &self.pending {
            Some(Pending::Admitted(action)) if action.transfer.scope == *scope => action.clone(),
            _ => return Err(LoadError::UnknownAction),
        };
        self.pending = match outcome {
            TransferOutcome::Transferred => Some(Pending::Settled {
                action,
                settled_ms: now_ms,
            }),
            TransferOutcome::Failed => None,
        };
        Ok(())
    }

    /// Propose at most one optional transfer from the latest complete window.
    pub fn plan(
        &self,
        candidates: &[LoadCandidate<'_>],
        now_ms: u64,
    ) -> Result<LoadDecision, LoadError> {
        if candidates.len() > MAX_CANDIDATES {
            return Err(LoadError::InvalidCandidate);
        }
        for candidate in candidates {
            validate_observations(candidate.view, candidate.samples, now_ms)?;
            if candidate.leader_micros > MAX_WORK_MICROS {
                return Err(LoadError::InvalidCandidate);
            }
        }
        match self.pending {
            Some(Pending::Admitted(_)) => {
                return Ok(LoadDecision::Hold(HoldReason::AwaitingSettlement))
            }
            Some(Pending::Settled { .. }) => {
                return Ok(LoadDecision::Hold(HoldReason::AwaitingObservation))
            }
            None => {}
        }
        let window = self.latest.as_ref().filter(|window| {
            now_ms
                .checked_sub(window.end_ms)
                .is_some_and(|age| age <= self.policy.max_window_age_ms)
        });
        let Some(window) = window else {
            return Ok(LoadDecision::Hold(HoldReason::IncompleteSample));
        };
        if self.streak.len() < self.policy.trigger_windows as usize {
            return Ok(LoadDecision::Hold(HoldReason::IncompleteSample));
        }
        if self.gate != Gate::Running {
            return Ok(LoadDecision::Hold(HoldReason::Paused));
        }
        let nodes: BTreeMap<NodeId, &NodeWindow> =
            window.nodes.iter().map(|node| (node.node, node)).collect();
        let mut reached: Option<HoldReason> = None;
        let mut best: Option<Choice> = None;
        for candidate in candidates {
            let view = candidate.view;
            if view.joint
                || view.repairing
                || now_ms - view.last_transfer_ms < self.policy.group_cooldown_ms
                || self
                    .suppressed
                    .get(&view.scope)
                    .is_some_and(|until| *until > now_ms)
            {
                reached = reached.max(Some(HoldReason::CoolingDown));
                continue;
            }
            let current = candidate
                .samples
                .iter()
                .find(|sample| sample.binding.member == view.current)
                .filter(|current| {
                    fresh(current, self.policy.max_sample_age_ms, now_ms)
                        && !current.draining
                        && current.leaders > 0
                });
            let Some(current) = current else {
                reached = reached.max(Some(HoldReason::NoEligibleLeaderTarget));
                continue;
            };
            let Some(source) = nodes.get(&current.binding.node) else {
                reached = reached.max(Some(HoldReason::IncompleteSample));
                continue;
            };
            if candidate.leader_micros > source.leader_micros {
                return Err(LoadError::InvalidCandidate);
            }
            let moved = u128::from(candidate.leader_micros);
            for sample in candidate.samples {
                if !eligible_target(view, sample, self.policy.max_sample_age_ms, now_ms) {
                    reached = reached.max(Some(HoldReason::NoEligibleLeaderTarget));
                    continue;
                }
                let Some(target) = nodes.get(&sample.binding.node) else {
                    reached = reached.max(Some(HoldReason::IncompleteSample));
                    continue;
                };
                if !self.sustained_gap(source.node, target.node) {
                    reached = reached.max(Some(HoldReason::Untriggered));
                    continue;
                }
                let Some(peak) = project(window, source, target, moved) else {
                    reached = reached.max(Some(HoldReason::NoImprovement));
                    continue;
                };
                if moved * BASIS_POINTS
                    < u128::from(self.policy.uncertainty_basis_points)
                        * u128::from(source.capacity_micros)
                {
                    reached = reached.max(Some(HoldReason::BelowUncertaintyMargin));
                    continue;
                }
                if !self.attempt_allowed(source.node, now_ms)
                    || !self.attempt_allowed(target.node, now_ms)
                {
                    reached = reached.max(Some(HoldReason::MoveBudgetExhausted));
                    continue;
                }
                let choice = Choice {
                    peak,
                    action: LoadMove {
                        transfer: LeaderMove {
                            scope: view.scope.clone(),
                            expected_term: view.term,
                            expected_revision: view.revision,
                            target: sample.binding.clone(),
                        },
                        source: source.node,
                        target: target.node,
                        moved_micros: candidate.leader_micros,
                        source_demand_micros: saturate(source.demand()),
                        predicted_peak_basis_points: saturate(peak.basis_points()),
                    },
                };
                if best.as_ref().is_none_or(|best| choice.better_than(best)) {
                    best = Some(choice);
                }
            }
        }
        Ok(match best {
            Some(choice) => LoadDecision::Transfer(Box::new(choice.action)),
            None => LoadDecision::Hold(reached.unwrap_or(HoldReason::NoEligibleLeaderTarget)),
        })
    }

    fn sustained_gap(&self, source: NodeId, target: NodeId) -> bool {
        let gap = u128::from(self.policy.trigger_gap_basis_points);
        self.streak.len() >= self.policy.trigger_windows as usize
            && self
                .streak
                .iter()
                .all(|window| match (window.get(&source), window.get(&target)) {
                    (Some(source), Some(target)) => source
                        .checked_sub(*target)
                        .is_some_and(|difference| difference >= gap),
                    _ => false,
                })
    }

    fn attempt_allowed(&self, node: NodeId, now_ms: u64) -> bool {
        self.attempts
            .get(&node)
            .is_none_or(|at| now_ms.saturating_sub(*at) >= self.policy.node_attempt_interval_ms)
    }

    fn update_gate(&mut self, window: &FleetWindow) {
        let backlog: u128 = window
            .nodes
            .iter()
            .map(|node| u128::from(node.archive_backlog))
            .sum();
        let growing = self.backlog.is_some_and(|before| backlog > before);
        self.backlog = Some(backlog);
        self.backlog_growth = if growing {
            self.backlog_growth.saturating_add(1)
        } else {
            0
        };
        let ceiling = u128::from(self.policy.p99_ceiling_micros);
        let watermark = ceiling * u128::from(self.policy.resume_watermark_basis_points);
        let mut measured = false;
        let mut over_ceiling = false;
        let mut over_watermark = false;
        for node in &window.nodes {
            if let Traffic::Measured { p99_micros, .. } = node.traffic {
                let p99 = u128::from(p99_micros);
                measured = true;
                over_ceiling |= p99 > ceiling;
                over_watermark |= p99 * BASIS_POINTS > watermark;
            }
        }
        let pressure = over_ceiling
            || window.nodes.iter().any(|node| node.throttled)
            || self.backlog_growth >= self.policy.backlog_growth_windows;
        self.gate = match self.gate {
            _ if pressure => Gate::Paused { healthy: 0 },
            Gate::Running => Gate::Running,
            Gate::Paused { .. } if growing || over_watermark => Gate::Paused { healthy: 0 },
            // Known idle traffic carries no latency evidence either way.
            Gate::Paused { healthy } if !measured => Gate::Paused { healthy },
            Gate::Paused { healthy } if healthy + 1 >= self.policy.resume_windows => Gate::Running,
            Gate::Paused { healthy } => Gate::Paused {
                healthy: healthy + 1,
            },
        };
    }

    fn observe_relief(&mut self, window: &FleetWindow, now_ms: u64) {
        let (action, settled_ms) = match &self.pending {
            Some(Pending::Settled { action, settled_ms }) => (action.clone(), *settled_ms),
            _ => return,
        };
        if window.start_ms < settled_ms {
            return;
        }
        let source = window.nodes.iter().find(|node| node.node == action.source);
        let target = window.nodes.iter().find(|node| node.node == action.target);
        let observed = source.map_or(0, |source| {
            u128::from(action.source_demand_micros).saturating_sub(source.demand())
        });
        let rejected =
            source.is_none_or(NodeWindow::rejected) || target.is_none_or(NodeWindow::rejected);
        let supported = !rejected
            && observed * BASIS_POINTS
                >= u128::from(action.moved_micros) * u128::from(self.policy.support_basis_points);
        self.pending = None;
        if !supported {
            self.suppress(action.transfer.scope.clone(), now_ms);
        }
        self.last_observed = Some(ObservedRelief {
            action,
            observed_micros: saturate(observed),
            supported,
        });
    }

    fn suppress(&mut self, scope: GroupScope, now_ms: u64) {
        self.suppressed.retain(|_, until| *until > now_ms);
        if self.suppressed.len() >= MAX_SUPPRESSED && !self.suppressed.contains_key(&scope) {
            let first = self
                .suppressed
                .iter()
                .min_by_key(|(_, until)| **until)
                .map(|(scope, _)| scope.clone());
            if let Some(first) = first {
                self.suppressed.remove(&first);
            }
        }
        self.suppressed
            .insert(scope, now_ms.saturating_add(self.policy.suppress_ms));
    }

    fn prune(&mut self, now_ms: u64) {
        let interval = self.policy.node_attempt_interval_ms;
        self.attempts
            .retain(|_, at| now_ms.saturating_sub(*at) < interval);
        self.suppressed.retain(|_, until| *until > now_ms);
    }
}

/// The predicted peak pressure after moving `moved` incremental leader work
/// from `source` to `target`, if the move does not raise the peak and lowers
/// the `(P, E)` potential.
fn project(
    window: &FleetWindow,
    source: &NodeWindow,
    target: &NodeWindow,
    moved: u128,
) -> Option<Pressure> {
    let before_source = source.pressure();
    let before_target = target.pressure();
    let after_source = Pressure {
        demand: before_source.demand - moved,
        capacity: before_source.capacity,
    };
    let after_target = Pressure {
        demand: before_target.demand + moved,
        capacity: before_target.capacity,
    };
    let others = window
        .nodes
        .iter()
        .filter(|node| node.node != source.node && node.node != target.node)
        .map(NodeWindow::pressure);
    let before = others
        .clone()
        .chain([before_source, before_target])
        .max_by(|left, right| left.compare(*right))?;
    let after = others
        .chain([after_source, after_target])
        .max_by(|left, right| left.compare(*right))?;
    match after.compare(before) {
        Ordering::Greater => None,
        Ordering::Less => Some(after),
        Ordering::Equal => {
            // E sums capacity_share * utilization², so only the two changed
            // nodes contribute to its change: compare sum(demand² / capacity)
            // after multiplying both sides by both capacities.
            let energy = |source: Pressure, target: Pressure| {
                source.demand * source.demand * target.capacity
                    + target.demand * target.demand * source.capacity
            };
            (energy(after_source, after_target) < energy(before_source, before_target))
                .then_some(after)
        }
    }
}

fn saturate(value: u128) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

#[cfg(test)]
#[path = "raft_leader_load_tests.rs"]
mod tests;
