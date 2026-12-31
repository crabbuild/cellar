// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Local, read-only diagnostics. Never treat a probe as a membership proof.
use super::*;
use crate::raft::fleet_catalog::{
    FleetFailureDetectionStatus, FleetFailureRecoveryPhase, FleetNodeHealth, FleetSnapshot,
};
use crate::raft::hosting::RaftCellsOperator;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetWitness {
    pub target: String,
    pub witness: String,
    pub failures: u32,
    pub age_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetRepair {
    pub operation_id: String,
    pub node: String,
    pub phase: FleetFailureRecoveryPhase,
    pub verified_histories: u64,
    pub total_histories: u64,
    pub removed_revision: Option<u64>,
}

/// Snapshot of the observer's bounded direct probes. A round covers only a
/// batch. Unknown includes active peers with no recent, usable observation.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetController {
    pub observer: String,
    pub probe_revision: u64,
    pub matches_control: bool,
    pub round_age_ms: Option<u64>,
    pub consecutive_round_failures: u32,
    pub active_peers: usize,
    pub healthy: usize,
    pub suspect: usize,
    pub unavailable: usize,
    pub unknown: usize,
    /// Confirmed elapsed time for this review only. Full coverage and a
    /// subsequent catalog commit are still required to clear the hold.
    pub clean_elapsed_ms: Option<u64>,
    pub witness: Option<RaftFleetWitness>,
    pub repair: Option<RaftFleetRepair>,
}

impl RaftFleetController {
    /// Reject inconsistent summaries before presenting a remote status.
    pub fn validate(&self) -> Result<()> {
        records::id(&self.observer)?;
        let total = [self.healthy, self.suspect, self.unavailable, self.unknown]
            .into_iter()
            .try_fold(0usize, usize::checked_add);
        if self.active_peers > cellule_logic::raft_fleet::MAX_FLEET_NODES
            || total != Some(self.active_peers)
            || (self.matches_control && self.probe_revision == 0)
            || ((!self.matches_control
                || !FleetFailureDetectionStatus::is_recent(self.round_age_ms))
                && (self.unknown != self.active_peers
                    || self.clean_elapsed_ms.is_some()
                    || self.witness.is_some()))
        {
            return Err(RaftFleetFailure::invalid(
                "inconsistent controller probe evidence",
            ));
        }
        if let Some(sample) = &self.witness {
            records::id(&sample.target)?;
            records::id(&sample.witness)?;
            if sample.target == self.observer
                || sample.witness == self.observer
                || sample.target == sample.witness
                || sample.failures == 0
                || !FleetFailureDetectionStatus::is_recent(Some(sample.age_ms))
            {
                return Err(RaftFleetFailure::invalid(
                    "inconsistent independent witness",
                ));
            }
        }
        if let Some(repair) = &self.repair {
            records::id(&repair.node)?;
            records::id(&repair.operation_id)?;
            if repair.verified_histories > repair.total_histories
                || repair.removed_revision == Some(0)
                || (repair.phase == FleetFailureRecoveryPhase::Removed)
                    != repair.removed_revision.is_some()
            {
                return Err(RaftFleetFailure::invalid("inconsistent repair progress"));
            }
        }
        Ok(())
    }
}

impl RaftFleetControl {
    pub(super) fn local_controller(&self, root: &FleetSnapshot) -> Option<RaftFleetController> {
        let observer = RaftCellsOperator::new(self.node_observer.as_ref()?);
        let status = observer.local_detection(self.catalog.catalog_id().ok()?)?;
        let detection = status.failure_detection?;
        let matches_control = detection.matches_control(root);
        let fresh =
            matches_control && FleetFailureDetectionStatus::is_recent(detection.round_age_ms);
        let clean_elapsed_ms = detection.clean_window.and_then(|(revision, elapsed)| {
            (fresh && root.automation_hold()?.reviewed_revision == Some(revision))
                .then_some(elapsed)
        });
        let witness = match (
            detection.witness_target,
            detection.witness_boot,
            detection.witness_age_ms,
        ) {
            (Some(target), Some(witness), Some(age_ms)) if fresh => Some(RaftFleetWitness {
                target: hex::encode(target.node),
                witness: hex::encode(witness.node),
                age_ms,
                failures: detection.witness_failures,
            }),
            _ => None,
        };
        let repair = status.failure_recovery.map(|s| RaftFleetRepair {
            operation_id: hex::encode(s.context.operation().bytes()),
            node: hex::encode(s.context.boot().node),
            phase: s.phase,
            verified_histories: s.verified_histories,
            total_histories: s.total_histories,
            removed_revision: s.removed_revision,
        });
        let mut view = RaftFleetController {
            observer: hex::encode(observer.identity().node.bytes()),
            probe_revision: detection.observed_revision,
            matches_control,
            round_age_ms: detection.round_age_ms,
            consecutive_round_failures: status.consecutive_round_failures,
            active_peers: 0,
            healthy: 0,
            suspect: 0,
            unavailable: 0,
            unknown: 0,
            clean_elapsed_ms,
            witness,
            repair,
        };
        for peer in detection.nodes.iter().filter(|peer| peer.active) {
            view.active_peers += 1;
            match peer.health {
                _ if !fresh => view.unknown += 1,
                FleetNodeHealth::Healthy => view.healthy += 1,
                FleetNodeHealth::Suspect => view.suspect += 1,
                FleetNodeHealth::Unavailable => view.unavailable += 1,
                FleetNodeHealth::Unknown => view.unknown += 1,
            }
        }
        Some(view)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stale_or_mismatched_round_can_only_report_unknown_peers_and_prior_repair() {
        let mut view = RaftFleetController {
            observer: "01".repeat(16),
            probe_revision: 10,
            matches_control: true,
            round_age_ms: Some(5000),
            consecutive_round_failures: 0,
            active_peers: 2,
            healthy: 1,
            suspect: 1,
            unavailable: 0,
            unknown: 0,
            clean_elapsed_ms: None,
            witness: Some(RaftFleetWitness {
                target: "02".repeat(16),
                witness: "03".repeat(16),
                failures: 1,
                age_ms: 5000,
            }),
            repair: Some(RaftFleetRepair {
                operation_id: "04".repeat(16),
                node: "05".repeat(16),
                phase: FleetFailureRecoveryPhase::Removed,
                verified_histories: 3,
                total_histories: 3,
                removed_revision: Some(8),
            }),
        };
        assert!(view.validate().is_ok());
        view.matches_control = false;
        assert!(view.validate().is_err());
        view.matches_control = true;
        view.round_age_ms = Some(5001);
        assert!(view.validate().is_err());
        view.unknown = 2;
        view.healthy = 0;
        view.suspect = 0;
        assert!(view.validate().is_err());
        view.witness = None;
        assert!(view.validate().is_ok());
        view.clean_elapsed_ms = Some(100);
        assert!(view.validate().is_err());
        view.clean_elapsed_ms = None;
        view.repair.as_mut().unwrap().removed_revision = None;
        assert!(view.validate().is_err());
    }
}
