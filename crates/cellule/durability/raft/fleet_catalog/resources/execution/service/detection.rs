// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bounded exact-boot observations. This service never admits evacuation or
//! isolation; its classifications remain ephemeral inputs to recovery policy.
use super::*;
use crate::raft::fleet_catalog::deadline::Deadline;
use crate::raft::fleet_stop::BootBinding;
use crate::raft::hosting::RaftCellsOperator;
use crate::raft::inspection::InspectionError;
use cellule_logic::consensus::NodeId;
pub use cellule_logic::raft_fleet::NodeHealth as FleetNodeHealth;
use cellule_logic::raft_fleet::{HealthObservation, HealthPolicy, HealthTracker};
use futures_util::{stream, StreamExt};
use std::collections::BTreeMap;

const MAX_AGE_MS: u64 = 5000;
const PROBES_PER_ROUND: usize = 4;
const CLEAN_MS: u64 = 300_000;

// Only a continuously running controller can attest a clean window. A
// restart, observation gap, roster change or renewed hold starts from zero.
struct CleanWindow {
    review: u64,
    nodes: Option<[u8; 32]>,
    start: u64,
    last: u64,
}

#[derive(Clone, Debug)]
pub struct FleetFailureDetectionOptions {
    /// Direct failures must recur across this interval; elapsed time alone is
    /// insufficient. Discovery gaps and unknown outcomes restart the interval.
    pub unavailability_grace: Duration,
    /// One original budget includes local admission, connection and reply.
    pub probe_timeout: Duration,
}

impl Default for FleetFailureDetectionOptions {
    fn default() -> Self {
        Self {
            unavailability_grace: Duration::from_secs(5),
            probe_timeout: Duration::from_millis(500),
        }
    }
}

impl FleetFailureDetectionOptions {
    pub(super) fn validate(&self) -> Result<()> {
        if self.unavailability_grace < Duration::from_secs(5)
            || self.unavailability_grace > Duration::from_secs(300)
            || self.probe_timeout < Duration::from_millis(1)
            || self.probe_timeout > Duration::from_millis(500)
        {
            return Err(FleetCatalogError::Invalid("failure detection bounds"));
        }
        Ok(())
    }

    fn policy(&self) -> HealthPolicy {
        // Validated before constructing the worker; no external clock values.
        HealthPolicy::new(self.unavailability_grace.as_millis() as u64, MAX_AGE_MS)
            .expect("validated failure detection bounds")
    }
}

/// Diagnostic connectivity of one exact boot, never a membership, physical
/// closure or eviction proof. Unavailable still requires platform isolation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FleetNodeFailureStatus {
    /// Only an active enrollment may enter a new evacuation. Registered
    /// control observers remain visible with unknown health. They do not
    /// consume probes or count toward a clean recovery window.
    pub active: bool,
    pub boot: BootBinding,
    pub health: FleetNodeHealth,
    pub consecutive_failures: u32,
    pub last_error: Option<InspectionError>,
    pub sample_age_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FleetFailureDetectionStatus {
    /// Minimum catalog revision checked by the direct probes and witness.
    /// Signed discovery-only publications can advance the head beyond it.
    pub observed_revision: u64,
    /// Age of the last completed probe round on this observer. A round
    /// samples a bounded batch, not necessarily the entire active roster.
    pub round_age_ms: Option<u64>,
    /// Review revision and uninterrupted elapsed time through the last
    /// completed round. A timer or a status read cannot extend the window.
    pub clean_window: Option<(u64, u64)>,
    /// Independent direct probe streak, scoped to the exact target and witness.
    pub witness_target: Option<BootBinding>,
    pub witness_boot: Option<BootBinding>,
    pub witness_failures: u32,
    pub witness_age_ms: Option<u64>,
    /// Local hold on new autonomous isolation and elective placement. Previously
    /// admitted work and permanent exclusion receipts remain authoritative.
    pub correlated_hold_ms: u64,
    /// Other enrolled boots. This monitor never diagnoses its own process.
    pub nodes: Vec<FleetNodeFailureStatus>,
    captured_at: u64,
}

impl FleetFailureDetectionStatus {
    pub(crate) fn is_recent(age_ms: Option<u64>) -> bool {
        age_ms.is_some_and(|age| age <= MAX_AGE_MS)
    }

    pub(crate) fn matches_control(&self, cut: &FleetSnapshot) -> bool {
        self.observed_revision != 0 && self.observed_revision == cut.head.control_revision
    }

    pub(super) fn age(&mut self, now: Option<u64>) {
        let elapsed = now.and_then(|now| now.checked_sub(self.captured_at));
        if let Some(age) = elapsed {
            self.correlated_hold_ms = self.correlated_hold_ms.saturating_sub(age);
        }
        self.round_age_ms = self.round_age_ms.and_then(|age| age.checked_add(elapsed?));
        if !Self::is_recent(self.round_age_ms) {
            self.clean_window = None;
        }
        self.witness_age_ms = self
            .witness_age_ms
            .and_then(|age| age.checked_add(elapsed?));
        if !Self::is_recent(self.witness_age_ms) {
            self.witness_boot = None;
            self.witness_target = None;
            self.witness_failures = 0;
            self.witness_age_ms = None;
        }
        for node in &mut self.nodes {
            node.sample_age_ms = node.sample_age_ms.and_then(|age| age.checked_add(elapsed?));
            if !Self::is_recent(node.sample_age_ms) {
                node.health = FleetNodeHealth::Unknown;
                node.consecutive_failures = 0;
            }
        }
    }
}

struct Node {
    active: bool,
    boot: BootBinding,
    tracker: HealthTracker,
    error: Option<InspectionError>,
}

// The immutable node root covers enrollment, boot and isolation state.
// This caches only the input to probe scheduling, never a health sample.
struct ProbeRoster {
    catalog: [u8; 32],
    root: Option<[u8; 32]>,
    origin: NodeId,
    active_boots_valid: bool,
}

pub(super) struct Detection {
    options: FleetFailureDetectionOptions,
    nodes: BTreeMap<NodeId, Node>,
    roster: Option<ProbeRoster>,
    active: Vec<NodeId>,
    after: Option<NodeId>,
    correlated_until: u64,
    clean: Option<CleanWindow>,
    completed_at: Option<u64>,
    pub(super) enrollment_count: usize,
    pub(super) witness: super::witness::WitnessGate,
    revision: u64,
    origin: Option<NodeId>,
}

// An unknown or cancelled observation must restart failure grace. An unrelated
// planning error after a completed observation must not erase that evidence.
struct ObservationTurn<'a> {
    detection: &'a mut Detection,
    complete: bool,
}

impl Drop for ObservationTurn<'_> {
    fn drop(&mut self) {
        if !self.complete {
            self.detection.invalidate();
        }
    }
}

impl Detection {
    pub fn new(options: FleetFailureDetectionOptions) -> Self {
        Self {
            options,
            nodes: BTreeMap::new(),
            roster: None,
            active: Vec::new(),
            after: None,
            correlated_until: 0,
            clean: None,
            completed_at: None,
            enrollment_count: 0,
            witness: Default::default(),
            revision: 0,
            origin: None,
        }
    }

    pub fn set_origin(&mut self, node: NodeId) {
        if self.origin.is_some_and(|previous| previous != node) {
            self.invalidate();
        }
        self.origin = Some(node);
    }

    pub fn invalidate(&mut self) {
        self.roster = None;
        self.witness.reset();
        self.clean = None;
        self.completed_at = None;
        for node in self.nodes.values_mut() {
            node.tracker = HealthTracker::default();
            node.error = None;
        }
    }

    pub fn view(&self, now: u64) -> FleetFailureDetectionStatus {
        let policy = self.options.policy();
        let witness = self.witness.status(now);
        let round_age_ms = self.completed_at.and_then(|last| now.checked_sub(last));
        FleetFailureDetectionStatus {
            round_age_ms,
            clean_window: self.clean.as_ref().and_then(|window| {
                (now.checked_sub(window.last)? <= MAX_AGE_MS)
                    .then_some((window.review, window.last.checked_sub(window.start)?))
            }),
            witness_target: witness.as_ref().map(|s| s.0.clone()),
            witness_boot: witness.as_ref().map(|s| s.1.clone()),
            witness_failures: witness.as_ref().map_or(0, |s| s.2),
            witness_age_ms: witness.map(|s| s.3),
            observed_revision: self.revision,
            correlated_hold_ms: self.correlated_until.saturating_sub(now),
            captured_at: now,
            nodes: self
                .nodes
                .values()
                .map(|node| FleetNodeFailureStatus {
                    active: node.active,
                    boot: node.boot.clone(),
                    health: node.tracker.state(policy, now),
                    consecutive_failures: node.tracker.consecutive_failures(policy, now),
                    last_error: node.error.clone(),
                    sample_age_ms: node.tracker.age_ms(now),
                })
                .collect(),
        }
    }

    // The automatic platform grant covers one failed host. Overlapping
    // failures require investigation even when the affected groups differ.
    fn update_hold(&mut self, now: u64) {
        if self.overlap(now, None).is_some() {
            self.correlated_until = now.saturating_add(CLEAN_MS);
        }
    }

    pub(super) fn needs_confirmation(&self, now: u64, isolated: &BootBinding) -> bool {
        let policy = self.options.policy();
        self.nodes.values().any(|n| {
            n.active
                && n.boot.node != isolated.node
                && n.tracker.consecutive_failures(policy, now) == 1
        })
    }

    pub(super) fn overlap(
        &self,
        now: u64,
        isolated: Option<&BootBinding>,
    ) -> Option<[BootBinding; 2]> {
        let policy = self.options.policy();
        let mut failed = isolated.into_iter().chain(
            self.nodes
                .values()
                .filter(|n| {
                    n.active
                        && isolated.is_none_or(|boot| boot.node != n.boot.node)
                        && n.tracker.consecutive_failures(policy, now) >= 2
                })
                .map(|n| &n.boot),
        );
        Some([failed.next()?.clone(), failed.next()?.clone()])
    }

    fn observe_clean(
        &mut self,
        review: Option<u64>,
        root: Option<[u8; 32]>,
        now: u64,
        healthy: bool,
    ) {
        let Some(review) = review.filter(|_| healthy) else {
            self.clean = None;
            return;
        };
        if let Some(clean) = &mut self.clean {
            if clean.review == review
                && clean.nodes == root
                && now
                    .checked_sub(clean.last)
                    .is_some_and(|gap| gap <= MAX_AGE_MS)
            {
                clean.last = now;
                return;
            }
        }
        self.clean = Some(CleanWindow {
            review,
            nodes: root,
            start: now,
            last: now,
        });
    }

    pub(super) fn clean_review(&self, now: u64) -> Option<u64> {
        let window = self.clean.as_ref()?;
        if now.checked_sub(window.last)? > MAX_AGE_MS
            || window.last.checked_sub(window.start)? < CLEAN_MS
        {
            return None;
        }
        // Every active peer must have supplied an authenticated responsive
        // sample in the window. Missing, refused or stale peers cannot count.
        let mut covered = 0;
        for node in self.nodes.values().filter(|n| n.active) {
            let age = node.tracker.age_ms(now)?;
            let sample = now.checked_sub(age)?;
            if node.error.is_some()
                || age > CLEAN_MS
                || sample < window.start
                || node.tracker.state(self.options.policy(), sample) != FleetNodeHealth::Healthy
            {
                return None;
            }
            covered += 1;
        }
        (covered > 0).then_some(window.review)
    }

    pub(super) fn held(&self, now: u64) -> bool {
        self.correlated_until > now
    }

    fn refresh_inventory(&mut self, current: BTreeMap<NodeId, (BootBinding, bool)>) {
        self.roster = None;
        self.active.clear();
        self.nodes.retain(|id, _| current.contains_key(id));
        for (id, (boot, active)) in current {
            if active {
                self.active.push(id);
            }
            let old = self.nodes.entry(id).or_insert_with(|| Node {
                active,
                boot: boot.clone(),
                tracker: HealthTracker::default(),
                error: None,
            });
            if old.boot != boot || old.active != active {
                *old = Node {
                    active,
                    boot,
                    tracker: HealthTracker::default(),
                    error: None,
                };
            }
        }
    }

    // Keep at least half of each turn for the independent sweep. A recent
    // direct failure needs a second sample before the tracker expires, even
    // if a full circuit takes minutes. Rumors never touch the tracker.
    fn batch(&mut self, now: u64, hint: Option<(NodeId, BootBinding)>) -> Vec<NodeId> {
        let mut batch = Vec::with_capacity(PROBES_PER_ROUND);
        let policy = self.options.policy();

        // Reserve at most half the probes for the longest failure streaks.
        // Keep the same node-ID tie break without sorting a failure storm.
        const PRIORITY: usize = PROBES_PER_ROUND / 2;
        let mut failures = Vec::with_capacity(PRIORITY);
        for &id in &self.active {
            let count = self.nodes[&id].tracker.consecutive_failures(policy, now);
            if count > 0 {
                let rank = (std::cmp::Reverse(count), id);
                let index = failures.partition_point(|old| *old < rank);
                if index < PRIORITY {
                    if failures.len() == PRIORITY {
                        failures.pop();
                    }
                    failures.insert(index, rank);
                }
            }
        }
        for (_, id) in failures {
            batch.push(id);
        }
        if let Some((id, boot)) = hint {
            if batch.len() < PRIORITY
                && !batch.contains(&id)
                && self
                    .nodes
                    .get(&id)
                    .is_some_and(|n| n.active && n.boot == boot)
            {
                batch.push(id);
            }
        }
        // A discovery boot can be registered before its Raft endpoint exists.
        // Keep those boots in the roster and enrollment count, but never let
        // a join wave delay observations of active placement and repair hosts.
        let ids = &self.active;
        let start = self
            .after
            .map_or(0, |after| ids.partition_point(|id| *id <= after));
        for id in ids[start..].iter().chain(&ids[..start]).copied() {
            if batch.len() == PROBES_PER_ROUND {
                break;
            }
            self.after = Some(id);
            if !batch.contains(&id) {
                batch.push(id);
            }
        }
        batch
    }

    pub async fn round(
        &mut self,
        catalog: &FleetCatalog,
        observer: &RaftCells,
        cut: &FleetSnapshot,
        deadline: &Deadline<'_>,
    ) -> Result<()> {
        let mut turn = ObservationTurn {
            detection: self,
            complete: false,
        };
        let result = turn
            .detection
            .observe_round(catalog, observer, cut, deadline)
            .await;
        turn.complete = result.is_ok();
        result
    }

    async fn prepare_roster(
        &mut self,
        catalog: &FleetCatalog,
        cut: &FleetSnapshot,
        deadline: &Deadline<'_>,
    ) -> Result<bool> {
        catalog.check_snapshot(cut)?;
        let owner = catalog.birth_owner()?;
        let root = cut.head.tables[FleetTable::Nodes.slot()];
        let origin = self
            .origin
            .ok_or(FleetCatalogError::Invalid("failure detection origin"))?;
        if let Some(prior) = &self.roster {
            if prior.catalog == owner.catalog && prior.root == root && prior.origin == origin {
                return Ok(prior.active_boots_valid);
            }
        }
        let records = catalog
            .run(deadline.remaining()?, catalog.node_records(cut))
            .await?;
        let count = records.len();
        let mut current = BTreeMap::new();
        let mut healthy = true;
        for record in records {
            if record.state == FleetNodeState::Active
                && (record.boot.is_none() || record.isolation.is_some())
            {
                healthy = false;
            }
            if record.boot.is_none()
                || record.isolation.is_some()
                || record.state == FleetNodeState::Removed
            {
                continue;
            }
            let boot = record.boot_binding(owner.catalog)?;
            let id = NodeId::new(boot.node)
                .map_err(|_| FleetCatalogError::Corrupt("failure detection node"))?;
            if id == origin {
                continue;
            }
            current.insert(id, (boot, record.state == FleetNodeState::Active));
        }
        self.refresh_inventory(current);
        self.enrollment_count = count;
        self.roster = Some(ProbeRoster {
            catalog: owner.catalog,
            root,
            origin,
            active_boots_valid: healthy,
        });
        Ok(healthy)
    }

    async fn observe_round(
        &mut self,
        catalog: &FleetCatalog,
        observer: &RaftCells,
        cut: &FleetSnapshot,
        deadline: &Deadline<'_>,
    ) -> Result<()> {
        let required = cut.head.control_revision;
        // An uncommitted isolation decision must never carry a witness
        // streak across a control change, even if the boot IDs recur.
        if self.revision != required {
            self.witness.reset();
        }
        let mut healthy = self.prepare_roster(catalog, cut, deadline).await?;
        let now = catalog.resource_now()?;
        let hint = observer.discovery_monitor().next_probe();
        let batch = self.batch(now, hint);
        let timeout = self.options.probe_timeout.min(deadline.remaining()?);
        let domain = &catalog.inner.domain;
        let mut probes = stream::iter(batch.iter().copied().map(|id| async move {
            let started = domain.mono_ms().map_err(|_| FleetCatalogError::Closed)?;
            let result = RaftCellsOperator::new(observer)
                .inspect_peer_node(id, required, timeout)
                .await;
            let finished = domain.mono_ms().map_err(|_| FleetCatalogError::Closed)?;
            Ok::<_, FleetCatalogError>((id, started, finished, result))
        }))
        .buffer_unordered(PROBES_PER_ROUND);
        while let Some(result) = probes.next().await {
            let (id, started, finished, result) = result?;
            let node = self.nodes.get_mut(&id).ok_or(FleetCatalogError::Conflict)?;
            let age = finished
                .checked_sub(started)
                .ok_or(FleetCatalogError::Closed)?;
            let (observation, age, error) = match result {
                Ok(sample) if sample.view.fleet_boot.as_ref() == Some(&node.boot) => (
                    HealthObservation::Responsive,
                    age.max(sample.sample_age_ms),
                    None,
                ),
                Ok(_) => (
                    HealthObservation::Unknown,
                    age,
                    Some(InspectionError::StalePeer),
                ),
                Err(error) => (classify(&error), age, Some(error)),
            };
            node.tracker
                .observe(self.options.policy(), finished, age, observation);
            if node.active
                && node.tracker.state(self.options.policy(), finished) != FleetNodeHealth::Healthy
            {
                healthy = false;
            }
            node.error = error;
        }
        // Check the full control state after all probes. Discovery alone
        // cannot replace a boot, revoke trust or change isolation policy.
        cut.check_probe_successor(&catalog.read(deadline.remaining()?).await?)?;
        let now = catalog.resource_now()?;
        self.update_hold(now);
        self.observe_clean(
            cut.automation_hold().and_then(|h| h.reviewed_revision),
            cut.head.tables[FleetTable::Nodes.slot()],
            now,
            healthy && !cut.disruption_held(),
        );
        self.revision = required;
        self.completed_at = Some(now);
        Ok(())
    }
}

fn classify(error: &InspectionError) -> HealthObservation {
    match error {
        InspectionError::Unreachable => HealthObservation::DirectFailure,
        InspectionError::Overloaded
        | InspectionError::Unavailable
        | InspectionError::Refused
        | InspectionError::StalePeer => HealthObservation::Unknown,
    }
}

#[cfg(test)]
#[path = "detection_tests.rs"]
mod tests;
