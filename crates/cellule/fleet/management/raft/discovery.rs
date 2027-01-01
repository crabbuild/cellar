// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Conditional observer-local policy changes. This path never performs a
//! membership change and never needs a quorum or a catalog read to suspend.
use super::*;
use crate::raft::hosting::{RaftCellsOperator, RaftDiscoveryMode};
use serde::{Deserialize, Serialize};

/// An operator must inspect the observer before changing its scheduling
/// policy. The basis is opaque and valid only for the sampled publication.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetDiscoveryChange {
    pub catalog_id: String,
    pub observer: String,
    pub expected_revision: u64,
    pub mode_basis: String,
    pub mode: RaftDiscoveryMode,
    pub request_id: String,
    pub reason: String,
}

impl RaftFleetDiscoveryChange {
    pub fn validate(&self) -> Result<()> {
        records::catalog_id(&self.catalog_id)?;
        records::id(&self.observer)?;
        records::revision(self.expected_revision)?;
        records::digest("mode basis", &self.mode_basis)?;
        records::id(&self.request_id)?;
        if self.reason.trim().is_empty()
            || self.reason.len() > 160
            || self.reason.chars().any(char::is_control)
        {
            return Err(RaftFleetFailure::invalid(
                "Supply a single-line discovery change reason of at most 160 bytes.",
            ));
        }
        Ok(())
    }
}

impl RaftFleetControl {
    /// Wait for the named local supervisor to acknowledge its policy. An
    /// unconfirmed call may already have closed or reopened the listener.
    /// Inspect discovery again before submitting a different change.
    pub async fn change_discovery_mode(
        &self,
        request: &RaftFleetDiscoveryChange,
        timeout: Duration,
    ) -> Result<()> {
        let turn = Turn::new(&self.domain, timeout)?;
        request.validate()?;
        self.check_catalog(&request.catalog_id)?;
        let page = self.discovery(None, 1)?;
        if page.observer != request.observer
            || page.observed_revision != request.expected_revision
            || page.mode_basis.as_ref() != Some(&request.mode_basis)
        {
            return Err(RaftFleetFailure {
                code: RaftFleetFailureCode::Conflict,
                outcome: RaftFleetOutcome::NotSubmitted,
                message: "The discovery observer or its policy changed. Inspect it again.".into(),
            });
        }
        if request.mode != RaftDiscoveryMode::TargetedOnly
            && (!page.fresh || matches!(page.phase.as_str(), "revoked" | "renewing" | "stopped"))
        {
            return Err(RaftFleetFailure {
                code: RaftFleetFailureCode::Blocked,
                outcome: RaftFleetOutcome::NotSubmitted,
                message: "Wait for a current discovery identity before enabling gossip.".into(),
            });
        }
        // Only a resume needs a new generation. Keep suspension and
        // changes between live scheduling policies available during repair.
        if page.disruption_held
            && page.mode == RaftDiscoveryMode::TargetedOnly
            && request.mode != RaftDiscoveryMode::TargetedOnly
        {
            return Err(RaftFleetFailure {
                code: RaftFleetFailureCode::Blocked,
                outcome: RaftFleetOutcome::NotSubmitted,
                message: "Wait for the fleet operation to release the disruption slot before resuming gossip.".into(),
            });
        }
        let observer = self
            .node_observer
            .as_ref()
            .ok_or_else(RaftFleetFailure::unsupported)?;
        let operator = RaftCellsOperator::new(observer);
        let result = turn
            .run(operator.change_discovery_mode(request.mode, request.mode_basis.clone()))
            .await;
        match result {
            Ok(Ok(())) => Ok(()),
            _ => Err(RaftFleetFailure::unavailable(
                "Discovery change unconfirmed. Inspect this observer's mode and generation.",
            )
            .after_write()),
        }
    }
}

#[test]
fn discovery_change_requires_a_pinned_sample_and_bounded_reason() {
    let mut request = RaftFleetDiscoveryChange {
        catalog_id: "ab".repeat(32),
        observer: "bc".repeat(16),
        expected_revision: 1,
        mode_basis: "cd".repeat(32),
        mode: RaftDiscoveryMode::TargetedOnly,
        request_id: "de".repeat(16),
        reason: "é".repeat(80),
    };
    request.validate().unwrap();
    for reason in [" ".into(), "multiple\nlines".into(), "é".repeat(81)] {
        request.reason = reason;
        assert!(request.validate().is_err());
    }
    request.reason = "suspend".into();
    for invalid in [
        RaftFleetDiscoveryChange {
            expected_revision: 0,
            ..request.clone()
        },
        RaftFleetDiscoveryChange {
            observer: "00".repeat(16),
            ..request.clone()
        },
        RaftFleetDiscoveryChange {
            mode_basis: "CD".repeat(32),
            ..request.clone()
        },
        RaftFleetDiscoveryChange {
            request_id: "de".repeat(15),
            ..request
        },
    ] {
        assert!(invalid.validate().is_err());
    }
}
