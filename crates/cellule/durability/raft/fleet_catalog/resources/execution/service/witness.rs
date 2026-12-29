// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A second direct connection attempt on a different physical host and in
//! another zone. The two controllers never compare wall or monotonic clocks.
use super::*;
use crate::raft::fleet_catalog::deadline::Deadline;
use crate::raft::fleet_stop::BootBinding;
use crate::raft::hosting::RaftCellsOperator;
use cellule_logic::consensus::NodeId;
use cellule_logic::raft_fleet::{HealthObservation, HealthPolicy, HealthTracker};

#[derive(Default)]
pub(super) struct WitnessGate {
    last: Option<NodeId>,
    sample: Option<Sample>,
}

struct Sample {
    target: BootBinding,
    witness: BootBinding,
    tracker: HealthTracker,
}

fn policy() -> HealthPolicy {
    HealthPolicy::new(30_000, 5000).expect("positive witness intervals")
}

impl WitnessGate {
    pub fn reset(&mut self) {
        self.sample = None;
    }

    pub fn status(&self, now: u64) -> Option<(BootBinding, BootBinding, u32, u64)> {
        let sample = self.sample.as_ref()?;
        let count = sample.tracker.consecutive_failures(policy(), now);
        let age = sample.tracker.age_ms(now)?;
        (count > 0).then(|| (sample.target.clone(), sample.witness.clone(), count, age))
    }

    // Start a fresh streak on a changed witness or failed boot. A partially
    // completed request (including cancellation) invalidates the old streak.
    pub async fn confirmed(
        &mut self,
        catalog: &FleetCatalog,
        observer: &RaftCells,
        view: &FleetFailureDetectionStatus,
        target: &FleetNodeFailureStatus,
        deadline: &Deadline<'_>,
    ) -> Result<bool> {
        let now = catalog.resource_now()?;
        let previous = self.sample.take().filter(|sample| {
            sample.target == target.boot && sample.tracker.consecutive_failures(policy(), now) > 0
        });
        let mut candidates = view
            .nodes
            .iter()
            .filter(|node| node.active && node.boot != target.boot);
        let selected = previous
            .as_ref()
            .and_then(|old| candidates.clone().find(|n| n.boot == old.witness))
            .or_else(|| {
                candidates
                    .clone()
                    .find(|n| self.last.is_none_or(|id| n.boot.node > id.bytes()))
            })
            .or_else(|| candidates.next());
        let Some(selected) = selected else {
            return Ok(false);
        };
        let id = NodeId::new(selected.boot.node)
            .map_err(|_| FleetCatalogError::Corrupt("witness node"))?;
        self.last = Some(id);
        if previous.as_ref().is_some_and(|s| {
            s.witness == selected.boot && s.tracker.age_ms(now).is_some_and(|a| a < 1000)
        }) {
            self.sample = previous;
            return Ok(false);
        }

        let operator = RaftCellsOperator::new(observer);
        let timeout = deadline.remaining()?.min(Duration::from_millis(500));
        let Ok(local) = operator
            .inspect_peer_node(operator.identity().node, view.observed_revision, timeout)
            .await
        else {
            return Ok(false);
        };
        let timeout = deadline.remaining()?.min(Duration::from_millis(1000));
        let until = catalog
            .resource_now()?
            .checked_add(timeout.as_millis() as u64)
            .ok_or(FleetCatalogError::Limit)?;
        let Ok(remote) = observer
            .transport()
            .witness_failure(id, &target.boot, view.observed_revision, until)
            .await
        else {
            return Ok(false);
        };
        let (Some(origin), Some(witness)) =
            (&local.view.current_enrollment, &remote.current_enrollment)
        else {
            return Ok(false);
        };
        if remote.fleet_boot.as_ref() != Some(&selected.boot)
            || origin.state != FleetNodeState::Active
            || witness.state != FleetNodeState::Active
            || origin.physical_host == witness.physical_host
            || local.view.node.profile.zone == remote.node.profile.zone
        {
            return Ok(false);
        }
        let mut sample = previous
            .filter(|s| s.witness == selected.boot)
            .unwrap_or_else(|| Sample {
                target: target.boot.clone(),
                witness: selected.boot.clone(),
                tracker: HealthTracker::default(),
            });
        let finished = catalog.resource_now()?;
        let age = finished.checked_sub(now).ok_or(FleetCatalogError::Closed)?;
        sample
            .tracker
            .observe(policy(), finished, age, HealthObservation::DirectFailure);
        let confirmed = sample.tracker.consecutive_failures(policy(), finished) >= 3
            && sample.tracker.state(policy(), finished) == FleetNodeHealth::Unavailable;
        self.sample = Some(sample);
        Ok(confirmed)
    }
}
