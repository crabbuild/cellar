// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Descriptive operator values. No serialized value grants Raft authority.
use super::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetBegin {
    /// Immutable catalog-generation digest returned by fleet status.
    pub catalog_id: String,
    pub operation_id: String,
    pub expected_revision: u64,
    pub keep: Vec<String>,
    pub policy: FleetTopologyPolicy,
}

impl RaftFleetBegin {
    /// Canonical set ordering also defines the management audit fingerprint.
    pub fn canonicalize(mut self) -> Result<Self> {
        catalog_id(&self.catalog_id)?;
        id(&self.operation_id)?;
        revision(self.expected_revision)?;
        let nodes = 4..=cellule_logic::raft_fleet::MAX_FLEET_NODES;
        if !nodes.contains(&self.keep.len()) {
            return Err(RaftFleetFailure::invalid(&format!(
                "a topology operation keeps {} to {} nodes",
                nodes.start(),
                nodes.end()
            )));
        }
        if self.policy.revision == 0 {
            return Err(RaftFleetFailure::invalid(
                "the policy revision must be nonzero",
            ));
        }
        if !(1..=50_000_000).contains(&self.policy.max_work) {
            return Err(RaftFleetFailure::invalid(
                "max_work must be from 1 to 50000000",
            ));
        }
        for node in &self.keep {
            id(node)?;
        }
        self.keep.sort();
        if self.keep.windows(2).any(|w| w[0] == w[1]) {
            return Err(RaftFleetFailure::invalid("duplicate keep node"));
        }
        Ok(self)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetCancel {
    pub catalog_id: String,
    pub request_id: String,
    pub expected_revision: u64,
}

impl RaftFleetCancel {
    pub fn validate(&self, operation: &str) -> Result<()> {
        catalog_id(&self.catalog_id)?;
        id(&self.request_id)?;
        id(operation)?;
        revision(self.expected_revision)?;
        if self.request_id == operation {
            return Err(RaftFleetFailure::invalid(
                "cancellation requires a distinct request ID",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetOperation {
    pub catalog_id: String,
    pub operation_id: String,
    pub request_id: String,
    pub principal: String,
    pub expected_revision: u64,
    pub keep: Vec<String>,
    pub policy: FleetTopologyPolicy,
    pub phase: FleetTopologyPhase,
    /// Settled completion or cancellation; it does not authorize node deletion.
    pub terminal: bool,
    /// Historical placement completion at applied_revision. This is not a
    /// fresh health/balance lease; cancellation does not produce this receipt.
    pub converged: bool,
    pub admitted_movements: u64,
    pub applied_revision: u64,
    pub observed_revision: u64,
    pub last_superseded_admission: Option<String>,
}

impl RaftFleetOperation {
    pub(super) fn from_root(value: FleetTopologyOperation, catalog_id: &str) -> Self {
        Self {
            catalog_id: catalog_id.into(),
            operation_id: hex::encode(value.identity.operation),
            request_id: hex::encode(value.identity.id),
            principal: value.identity.principal,
            expected_revision: value.identity.expected_revision,
            keep: value.keep.iter().map(|n| hex::encode(n.bytes())).collect(),
            policy: value.policy,
            phase: value.phase,
            terminal: matches!(
                value.phase,
                FleetTopologyPhase::Complete | FleetTopologyPhase::Cancelled
            ),
            converged: value.phase == FleetTopologyPhase::Complete,
            admitted_movements: value.admitted_movements,
            applied_revision: value.applied_revision,
            observed_revision: value.observed_revision,
            last_superseded_admission: value.last_superseded_admission.map(hex::encode),
        }
    }
}

impl RaftFleetOperation {
    /// Validate descriptive wire data before displaying terminal success.
    pub fn validate(&self) -> Result<()> {
        let canonical = RaftFleetBegin {
            catalog_id: self.catalog_id.clone(),
            operation_id: self.operation_id.clone(),
            expected_revision: self.expected_revision,
            keep: self.keep.clone(),
            policy: self.policy.clone(),
        }
        .canonicalize()?;
        id(&self.request_id)?;
        if let Some(candidate) = &self.last_superseded_admission {
            id(candidate)?;
        }
        if canonical.keep != self.keep
            || self.principal.is_empty()
            || self.principal.len() > 128
            || self.principal.chars().any(char::is_control)
            || self.applied_revision <= self.expected_revision
            || self.observed_revision < self.applied_revision
            || self.terminal
                != matches!(
                    self.phase,
                    FleetTopologyPhase::Complete | FleetTopologyPhase::Cancelled
                )
            || self.converged != (self.phase == FleetTopologyPhase::Complete)
        {
            return Err(RaftFleetFailure::invalid("inconsistent operation response"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetStatus {
    pub catalog_id: String,
    pub observed_revision: u64,
    /// Last local probe evidence, when this endpoint hosts a matching worker.
    /// This is independent of the authoritative catalog operation and hold.
    pub controller: Option<RaftFleetController>,
    /// Rooted pause for new automatic isolation and elective placement.
    pub automation_hold: Option<RaftFleetAutomationHold>,
    pub active: Option<RaftFleetOperation>,
    /// The retained keep policy may belong to an already completed operation.
    pub placement: Option<RaftFleetOperation>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetAcceptance {
    pub request_id: String,
    pub operation: RaftFleetOperation,
    /// A repeated audit request was reconciled against the real catalog.
    pub reconciled: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetMovement {
    pub reservation: String,
    pub cluster: String,
    pub namespace: String,
    pub group: String,
    pub incarnation: String,
    pub source: String,
    pub target: String,
    pub admitted_revision: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetMovements {
    pub catalog_id: String,
    pub operation_id: String,
    pub observed_revision: u64,
    pub entries: Vec<RaftFleetMovement>,
    /// A changed movement index invalidates this position: restart pagination.
    pub next_cursor: Option<String>,
}

pub(super) fn id(value: &str) -> Result<[u8; 16]> {
    let mut bytes = [0; 16];
    if value.len() != 32
        || hex::decode_to_slice(value, &mut bytes).is_err()
        || hex::encode(bytes) != value
        || bytes == [0; 16]
    {
        return Err(RaftFleetFailure::invalid(
            "IDs require 32 lowercase hexadecimal digits and must be nonzero",
        ));
    }
    Ok(bytes)
}

pub(super) fn catalog_id(value: &str) -> Result<()> {
    digest("catalog ID", value)
}

/// A digest that a request carries. The refusal names the field, since a
/// request carries several of them.
pub(super) fn digest(field: &str, value: &str) -> Result<()> {
    let mut digest = [0; 32];
    if value.len() != 64
        || hex::decode_to_slice(value, &mut digest).is_err()
        || hex::encode(digest) != value
        || digest == [0; 32]
    {
        return Err(RaftFleetFailure::invalid(&format!(
            "{field} requires a nonzero 64-digit lowercase hexadecimal digest"
        )));
    }
    Ok(())
}

pub(super) fn revision(value: u64) -> Result<()> {
    if value == 0 || value >= u64::MAX - 2 {
        Err(RaftFleetFailure::invalid("invalid expected revision"))
    } else {
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetHoldSubject {
    pub node: String,
    pub epoch: u64,
    pub process: String,
    pub boot: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetAutomationHold {
    pub hold_id: String,
    pub raised_revision: u64,
    pub reviewed_revision: Option<u64>,
    pub observer: String,
    pub failures: [RaftFleetHoldSubject; 2],
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetAutomationReview {
    pub catalog_id: String,
    pub hold_id: String,
    pub request_id: String,
    pub expected_revision: u64,
}

impl RaftFleetAutomationReview {
    pub fn validate(&self) -> Result<()> {
        catalog_id(&self.catalog_id)?;
        id(&self.hold_id)?;
        id(&self.request_id)?;
        revision(self.expected_revision)?;
        if self.request_id == self.hold_id {
            return Err(RaftFleetFailure::invalid(
                "review requires a distinct request ID",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetAutomationReceipt {
    pub request: RaftFleetAutomationReview,
    pub applied_revision: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_refused_topology_names_the_bound_it_broke() {
        let id = |n: u8| hex::encode([n; 16]);
        let valid = RaftFleetBegin {
            catalog_id: hex::encode([1; 32]),
            operation_id: id(1),
            expected_revision: 1,
            keep: (1..=4).map(id).collect(),
            policy: FleetTopologyPolicy {
                revision: 1,
                distinct_zones: false,
                distinct_regions: false,
                max_work: 1,
            },
        };
        assert!(valid.clone().canonicalize().is_ok());
        let mut too_few = valid.clone();
        too_few.keep.pop();
        let mut unversioned = valid.clone();
        unversioned.policy.revision = 0;
        let mut idle = valid;
        idle.policy.max_work = 0;
        for (request, bound) in [
            (too_few, "keeps 4 to 1024 nodes"),
            (unversioned, "policy revision"),
            (idle, "max_work"),
        ] {
            let refused = request.canonicalize().unwrap_err();
            assert!(refused.message.contains(bound), "{}", refused.message);
        }
    }
}
