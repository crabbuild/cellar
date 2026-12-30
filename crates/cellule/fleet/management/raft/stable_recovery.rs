// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Operator entry points for zero-quorum recovery of stable managed groups.
//!
//! No transition owns a stable group. Admission claims the Fleet `Recovery`
//! slot for an exact selection; archive selection and verification follow here.
//! The staged intent then uses the managed recovery calls for its barrier,
//! fence, replacement, reservation, seeds, publication, activation,
//! settlement, completion, serving release and retirement.
use super::*;
use crate::raft::{
    catalog::CellGroupArchiveBindingError,
    cell_groups::{CellGroupArchiveHold, CellGroupArchiveIntent, CellGroupArchiveRegistry},
    fleet_catalog::ManagedStableRecoveryObservation,
};
use serde::{Deserialize, Serialize};

const MAX_GROUPS: usize = 64;

/// Admit stable groups for recovery against the operator's observed roots.
/// Persist the request before calling, and retry it exactly after an
/// uncertain response.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetStableRecoveryRequest {
    pub catalog_id: String,
    pub namespace_id: String,
    /// The recovery operation. Its staged intent uses the same ID.
    pub operation_id: String,
    pub request_id: String,
    pub expected_revision: u64,
    /// The directory root from `stable_recovery_sources`.
    pub directory_digest: String,
    /// Current groups in directory range order.
    pub groups: Vec<RaftFleetTransitionGroup>,
}

impl RaftFleetStableRecoveryRequest {
    pub fn validate(&self, namespace: &str) -> Result<()> {
        records::catalog_id(&self.catalog_id)?;
        records::digest("directory_digest", &self.directory_digest)?;
        for id in [namespace, &self.operation_id, &self.request_id] {
            records::id(id)?;
        }
        records::revision(self.expected_revision)?;
        if self.namespace_id != namespace {
            return Err(RaftFleetFailure::invalid(
                "stable recovery selector mismatch",
            ));
        }
        if self.request_id == self.operation_id {
            return Err(RaftFleetFailure::invalid(
                "stable recovery admission requires a distinct request ID",
            ));
        }
        if self.groups.is_empty() || self.groups.len() > MAX_GROUPS {
            return Err(RaftFleetFailure::invalid(
                "stable recovery selects 1 to 64 groups",
            ));
        }
        for group in &self.groups {
            records::id(&group.group_id)?;
            records::id(&group.incarnation_id)?;
        }
        Ok(())
    }
}

/// Current stable sources an operator pins before admission. This read grants
/// no slot, archive or fence authority.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetStableRecoverySources {
    pub catalog_id: String,
    pub namespace_id: String,
    /// Fleet revision to use as the admission's expected revision.
    pub fleet_revision: u64,
    pub directory_digest: String,
    /// The selected groups in directory range order.
    pub groups: Vec<RaftFleetTransitionGroup>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetStableRecoveryAdmission {
    pub request: RaftFleetStableRecoveryRequest,
    /// Present only when this operation temporarily owns an evacuation slot.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub evacuation_operation: Option<String>,
    /// Rooted admission record digest, bound into every later stage.
    pub admission_digest: String,
    /// Revision that applied this request, including on exact replay.
    pub applied_revision: u64,
}

/// Rooted basis for choosing archives for one admitted stable recovery. This
/// read does not retain or verify archives, fence writers or authorize any
/// state change.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetStableRecoveryBasis {
    /// The parent operation remains responsible for terminal removal.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub evacuation_operation: Option<String>,
    pub catalog_id: String,
    pub namespace_id: String,
    pub operation_id: String,
    pub fleet_revision: u64,
    pub fleet_digest: String,
    pub directory_digest: String,
    pub admission_digest: String,
    /// Archive sources in directory range order.
    pub sources: Vec<RaftFleetTransitionGroup>,
}

impl RaftFleetStableRecoveryBasis {
    fn from_observation(
        catalog: &str,
        namespace: &str,
        observation: &ManagedStableRecoveryObservation,
    ) -> Result<Self> {
        let crate::raft::catalog::ManagedRecoveryOwner::Stable {
            operation,
            admission,
        } = observation.owner
        else {
            return Err(FleetCatalogError::Corrupt("stable recovery owner").into());
        };
        Ok(Self {
            evacuation_operation: observation.evacuation_operation.map(hex::encode),
            catalog_id: catalog.into(),
            namespace_id: namespace.into(),
            operation_id: hex::encode(operation),
            fleet_revision: observation.fleet_revision,
            fleet_digest: hex::encode(observation.fleet_digest),
            directory_digest: hex::encode(observation.directory_digest),
            admission_digest: hex::encode(admission),
            sources: observation
                .routes
                .iter()
                .map(|route| group(route.history))
                .collect(),
        })
    }
}

fn group(history: cellule_logic::cell_group::GroupHistory) -> RaftFleetTransitionGroup {
    RaftFleetTransitionGroup {
        group_id: hex::encode(history.group.bytes()),
        incarnation_id: hex::encode(history.incarnation.bytes()),
    }
}

fn directory_digest(value: &str) -> Result<[u8; 32]> {
    records::digest("directory_digest", value)?;
    let mut bytes = [0; 32];
    hex::decode_to_slice(value, &mut bytes)
        .map_err(|_| RaftFleetFailure::invalid("stable recovery digest"))?;
    Ok(bytes)
}

impl RaftFleetControl {
    /// Resolve the selected current groups in one rooted directory view, in
    /// range order. Refuses while a transition, import or recovery owns the
    /// topology. Use the result to pin a stable recovery admission.
    pub async fn stable_recovery_sources(
        &self,
        namespace: &str,
        groups: &[RaftFleetTransitionGroup],
        timeout: Duration,
    ) -> Result<RaftFleetStableRecoverySources> {
        let directory = self.managed_namespace(namespace)?;
        if groups.is_empty() || groups.len() > MAX_GROUPS {
            return Err(RaftFleetFailure::invalid(
                "stable recovery selects 1 to 64 groups",
            ));
        }
        let histories = groups
            .iter()
            .map(|group| group.history(directory))
            .collect::<Result<Vec<_>>>()?;
        let turn = Turn::new(&self.domain, timeout)?;
        let snapshot = self.catalog.read(turn.remaining()?).await?;
        let (directory_digest, routes) = self
            .domain
            .run(crate::asyncrt::timeout(
                turn.remaining()?,
                directory.observe_managed_stable_recovery(&histories),
            ))
            .await
            .map_err(|_| FleetCatalogError::Closed)?
            .map_err(|_| FleetCatalogError::Unconfirmed)?
            .map_err(FleetCatalogError::from)?;
        Ok(RaftFleetStableRecoverySources {
            catalog_id: self.catalog_id.clone(),
            namespace_id: namespace.into(),
            fleet_revision: snapshot.revision(),
            directory_digest: hex::encode(directory_digest),
            groups: routes.iter().map(|route| group(route.history)).collect(),
        })
    }

    /// Claim the Fleet `Recovery` slot for the exact selection. Every group
    /// must be a live managed history whose current route is unchanged since
    /// the pinned directory root. An exact retry returns the rooted admission.
    /// Admission fences nothing and grants no archive or serving authority.
    pub async fn admit_stable_recovery(
        &self,
        principal: &str,
        namespace: &str,
        request: &RaftFleetStableRecoveryRequest,
        timeout: Duration,
    ) -> Result<RaftFleetStableRecoveryAdmission> {
        self.admit_stable_selection(principal, namespace, request, None, timeout)
            .await
    }

    /// Explicitly authorize disaster recovery of stable groups affected by
    /// an isolated evacuation. Persist both operation IDs before submission.
    /// The catalog requires confirmed isolation, a matching predecessor and
    /// no unsettled movement. Retirement hands the slot back to that owner.
    /// Archive selection, approval and permanent fencing remain separate.
    pub async fn escalate_stable_recovery(
        &self,
        principal: &str,
        namespace: &str,
        evacuation_operation: &str,
        request: &RaftFleetStableRecoveryRequest,
        timeout: Duration,
    ) -> Result<RaftFleetStableRecoveryAdmission> {
        self.admit_stable_selection(
            principal,
            namespace,
            request,
            Some(records::id(evacuation_operation)?),
            timeout,
        )
        .await
    }

    async fn admit_stable_selection(
        &self,
        principal: &str,
        namespace: &str,
        request: &RaftFleetStableRecoveryRequest,
        predecessor: Option<[u8; 16]>,
        timeout: Duration,
    ) -> Result<RaftFleetStableRecoveryAdmission> {
        request.validate(namespace)?;
        self.check_catalog(&request.catalog_id)?;
        let directory = self.managed_namespace(namespace)?;
        let histories = request
            .groups
            .iter()
            .map(|group| group.history(directory))
            .collect::<Result<Vec<_>>>()?;
        let identity = FleetRequestIdentity {
            id: records::id(&request.request_id)?,
            operation: records::id(&request.operation_id)?,
            principal: principal.into(),
            expected_revision: request.expected_revision,
        };
        let turn = Turn::new(&self.domain, timeout)?;
        let snapshot = self.catalog.read(turn.remaining()?).await?;
        let admitted = self
            .catalog
            .admit_managed_stable_recovery(
                &snapshot,
                &identity,
                directory,
                &histories,
                (directory_digest(&request.directory_digest)?, predecessor),
                turn.remaining()?,
            )
            .await?;
        Ok(RaftFleetStableRecoveryAdmission {
            request: request.clone(),
            evacuation_operation: predecessor.map(hex::encode),
            admission_digest: hex::encode(admitted.admission_digest),
            applied_revision: admitted.applied_revision,
        })
    }

    /// Resolve the admitted selection while it holds the Fleet slot and the
    /// directory root is unchanged. This read does not retain or verify
    /// archives, fence writers or authorize any state change.
    pub async fn stable_recovery_basis(
        &self,
        namespace: &str,
        operation: &str,
        timeout: Duration,
    ) -> Result<RaftFleetStableRecoveryBasis> {
        let directory = self.managed_namespace(namespace)?;
        let observation = self
            .catalog
            .observe_managed_stable_recovery(directory, records::id(operation)?, timeout)
            .await?;
        RaftFleetStableRecoveryBasis::from_observation(self.catalog_id(), namespace, &observation)
    }

    /// Prepare an archive acquisition for one admitted source. This allocates
    /// no remote hold. Persist the complete intent before acquiring it.
    pub async fn prepare_stable_recovery_hold(
        &self,
        principal: &str,
        basis: &RaftFleetStableRecoveryBasis,
        source: &RaftFleetTransitionGroup,
        timeout: Duration,
    ) -> Result<CellGroupArchiveIntent> {
        let turn = Turn::new(&self.domain, timeout)?;
        let registry = self
            .stable_recovery_source_registry(principal, basis, source, &turn)
            .await?;
        self.domain
            .run(crate::asyncrt::timeout(
                turn.remaining()?,
                registry.prepare_acquire(&self.domain),
            ))
            .await
            .map_err(|_| FleetCatalogError::Closed)?
            .map_err(|_| FleetCatalogError::Unconfirmed)?
            .map_err(FleetCatalogError::from)
            .map_err(Into::into)
    }

    /// Acquire or reconcile the caller's original persisted intent. A lost
    /// response is an unknown allocation outcome; never release on timeout.
    /// An expired intent refuses with `Conflict`: prepare a new one.
    pub async fn acquire_stable_recovery_hold(
        &self,
        principal: &str,
        basis: &RaftFleetStableRecoveryBasis,
        source: &RaftFleetTransitionGroup,
        intent: &CellGroupArchiveIntent,
        timeout: Duration,
    ) -> Result<CellGroupArchiveHold> {
        let turn = Turn::new(&self.domain, timeout)?;
        let registry = self
            .stable_recovery_source_registry(principal, basis, source, &turn)
            .await?;
        self.domain
            .run(crate::asyncrt::timeout(
                turn.remaining()?,
                registry.acquire(&self.domain, intent),
            ))
            .await
            .map_err(|_| FleetCatalogError::Closed)?
            .map_err(|_| FleetCatalogError::Unconfirmed)?
            .map_err(super::recovery_sources::hold_acquisition_failure)
    }

    /// Replay the caller's retained hold for every admitted source, in
    /// `basis.sources` order. Stage the result with
    /// `stage_transition_recovery_intent` under the admitted operation ID.
    pub async fn verify_stable_recovery_archives(
        &self,
        principal: &str,
        basis: &RaftFleetStableRecoveryBasis,
        holds: Vec<CellGroupArchiveHold>,
        timeout: Duration,
    ) -> Result<RaftFleetVerifiedTransitionRecovery> {
        let turn = Turn::new(&self.domain, timeout)?;
        let (directory, observation) = self
            .authorize_stable_recovery(principal, basis, &turn)
            .await?;
        let services = self.transition_preparation.as_ref().ok_or_else(|| RaftFleetFailure {
            code: RaftFleetFailureCode::Unsupported,
            outcome: RaftFleetOutcome::NotSubmitted,
            message: "Recovery archive verification requires a trusted verifier on the management server.".into(),
        })?;
        let verified = self
            .catalog
            .verify_managed_stable_recovery_archives(
                directory,
                &observation,
                holds,
                &services.verifier,
                turn.remaining()?,
            )
            .await?;
        Ok(RaftFleetVerifiedTransitionRecovery::stable(
            basis.clone(),
            verified.intent_basis,
            observation.request.principal,
            verified.archives,
            verified.lineages,
        ))
    }

    async fn authorize_stable_recovery(
        &self,
        principal: &str,
        basis: &RaftFleetStableRecoveryBasis,
        turn: &Turn<'_>,
    ) -> Result<(&RangeDirectory, ManagedStableRecoveryObservation)> {
        self.check_catalog(&basis.catalog_id)?;
        let directory = self.managed_namespace(&basis.namespace_id)?;
        let observation = self
            .catalog
            .observe_managed_stable_recovery(
                directory,
                records::id(&basis.operation_id)?,
                turn.remaining()?,
            )
            .await?;
        if observation.request.principal != principal {
            return Err(RaftFleetFailure {
                code: RaftFleetFailureCode::Forbidden,
                outcome: RaftFleetOutcome::NotSubmitted,
                message: "The admitted recovery belongs to another principal.".into(),
            });
        }
        if RaftFleetStableRecoveryBasis::from_observation(
            self.catalog_id(),
            &basis.namespace_id,
            &observation,
        )? != *basis
        {
            return Err(FleetCatalogError::Conflict.into());
        }
        Ok((directory, observation))
    }

    async fn stable_recovery_source_registry(
        &self,
        principal: &str,
        basis: &RaftFleetStableRecoveryBasis,
        source: &RaftFleetTransitionGroup,
        turn: &Turn<'_>,
    ) -> Result<CellGroupArchiveRegistry> {
        let (directory, _) = self
            .authorize_stable_recovery(principal, basis, turn)
            .await?;
        if !basis.sources.contains(source) {
            return Err(FleetCatalogError::Conflict.into());
        }
        let birth = self
            .domain
            .run(crate::asyncrt::timeout(
                turn.remaining()?,
                directory.materialize_selected_history(source.history(directory)?),
            ))
            .await
            .map_err(|_| FleetCatalogError::Closed)?
            .map_err(|_| FleetCatalogError::Unconfirmed)?
            .map_err(FleetCatalogError::from)?;
        self.domain
            .run(crate::asyncrt::timeout(
                turn.remaining()?,
                directory.open_group_archive(&self.domain, &self.archive_pool, &birth),
            ))
            .await
            .map_err(|_| FleetCatalogError::Closed)?
            .map_err(|_| FleetCatalogError::Unconfirmed)?
            .map_err(|error| match error {
                CellGroupArchiveBindingError::Catalog(error) => FleetCatalogError::from(error),
                CellGroupArchiveBindingError::Archive(error) => FleetCatalogError::from(error),
            })
            .map_err(Into::into)
    }
}
