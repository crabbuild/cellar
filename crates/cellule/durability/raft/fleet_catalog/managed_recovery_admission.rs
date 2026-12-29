// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The rooted Fleet slot for zero-quorum recovery of stable managed groups.
//!
//! No transition owns a stable group, so its recovery admits its own
//! `Recovery` disruption. The record pins the exact selected histories and the
//! Fleet and directory roots it was admitted against. The ordinary managed
//! recovery stages then run under this slot, and retirement releases it.
use super::{
    disruption::{Disruption, SLOT_KEY},
    histories::{catalog_error, history_mutation, validate_request, Origin},
    managed_transitions::{root_digest, ManagedTransitionPermit},
    resources::Authority,
    *,
};
use crate::raft::{
    catalog::{CatalogError, ManagedRecoveryOwner, RangeDirectory},
    cell_groups::CellGroupArchiveHold,
};
use cellule_logic::{
    cell_group::{GroupHistory, GroupRoute},
    consensus::{GroupId, IncarnationId},
};
use serde::Deserialize;
use std::collections::BTreeSet;

pub(super) const KIND: u8 = 244;
pub(super) const PREFIX: &str = "managed-stable-recovery/";
const LIMIT: usize = 4096;
/// One intent holds at most 64 archive cuts.
const MAX_GROUPS: usize = 64;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Record {
    catalog: [u8; 32],
    namespace_root: [u8; 32],
    directory_root: [u8; 32],
    input_root: [u8; 32],
    /// Selected `(group, incarnation)` histories in directory range order.
    groups: Vec<([u8; 16], [u8; 16])>,
    pub(super) request: FleetRequestIdentity,
}

impl Record {
    pub(super) fn validate(&self, fleet: &FleetCatalog) -> Result<()> {
        validate_request(&self.request)?;
        let mut unique = BTreeSet::new();
        if self.catalog != fleet.catalog_id()?
            || [self.namespace_root, self.directory_root, self.input_root].contains(&[0; 32])
            || self.groups.is_empty()
            || self.groups.len() > MAX_GROUPS
            || self.groups.iter().any(|(group, incarnation)| {
                *group == [0; 16] || *incarnation == [0; 16] || !unique.insert(*group)
            })
        {
            return Err(FleetCatalogError::Invalid(
                "managed stable recovery binding",
            ));
        }
        Ok(())
    }

    pub(super) fn operation(&self) -> [u8; 16] {
        self.request.operation
    }

    pub(super) fn key(&self) -> String {
        operation_key(self.operation())
    }

    pub(super) fn check_basis(&self, snapshot: &FleetSnapshot) -> Result<()> {
        if self.request.expected_revision != snapshot.revision()
            || self.input_root != root_digest(snapshot)?
        {
            return Err(FleetCatalogError::Conflict);
        }
        Ok(())
    }

    pub(super) fn mutation(&self) -> Result<FleetMutation> {
        let value = encode(KIND, self, LIMIT)?;
        Ok(history_mutation(
            &self.request,
            vec![
                FleetChange {
                    table: FleetTable::Operations,
                    key: self.key(),
                    value: Some(value.clone()),
                },
                FleetChange {
                    table: FleetTable::Policy,
                    key: SLOT_KEY.into(),
                    value: Some(value),
                },
            ],
        ))
    }

    fn digest(&self) -> Result<[u8; 32]> {
        Ok(hash(&encode(KIND, self, LIMIT)?))
    }

    fn histories(&self, directory: &RangeDirectory) -> Result<Vec<GroupHistory>> {
        let config = directory.namespace_config();
        let invalid = |_| FleetCatalogError::Corrupt("managed stable recovery history");
        self.groups
            .iter()
            .map(|(group, incarnation)| {
                Ok(GroupHistory {
                    cluster: config.cluster,
                    namespace: config.namespace,
                    group: GroupId::new(*group).map_err(invalid)?,
                    incarnation: IncarnationId::new(*incarnation).map_err(invalid)?,
                })
            })
            .collect()
    }
}

fn operation_key(operation: [u8; 16]) -> String {
    format!("{PREFIX}{}", hex::encode(operation))
}

/// Private capability recovered only from the exact rooted stable admission.
pub(crate) struct ManagedStableRecoveryPermit {
    record: Record,
    digest: [u8; 32],
}

impl ManagedStableRecoveryPermit {
    fn new(record: Record) -> Result<Self> {
        let digest = record.digest()?;
        Ok(Self { record, digest })
    }

    pub(crate) fn owner(&self) -> ManagedRecoveryOwner {
        ManagedRecoveryOwner::Stable {
            operation: self.record.operation(),
            admission: self.digest,
        }
    }

    /// Refuse a different Fleet, namespace root or recovery owner.
    pub(crate) fn check(
        &self,
        directory: &RangeDirectory,
        owner: &ManagedRecoveryOwner,
    ) -> std::result::Result<(), CatalogError> {
        if directory
            .namespace_config()
            .managed_fleet
            .as_ref()
            .map(|owner| owner.catalog)
            != Some(self.record.catalog)
            || directory.namespace().root_digest() != self.record.namespace_root
            || self.owner() != *owner
        {
            return Err(CatalogError::ManagedAdmissionRequired);
        }
        Ok(())
    }

    /// The admitted source histories, in directory range order.
    pub(crate) fn groups(
        &self,
        directory: &RangeDirectory,
    ) -> std::result::Result<Vec<GroupHistory>, CatalogError> {
        self.record
            .histories(directory)
            .map_err(|_| CatalogError::Corrupt("managed stable recovery history"))
    }
}

/// The Fleet authority for one managed recovery stage.
pub(crate) enum ManagedRecoveryPermit {
    Transition(ManagedTransitionPermit),
    Stable(ManagedStableRecoveryPermit),
}

/// The rooted admission of one stable recovery.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FleetStableRecoveryAdmission {
    pub request: FleetRequestIdentity,
    /// Digest of the rooted admission record, bound into every later stage.
    pub admission_digest: [u8; 32],
    /// Directory root pinned at admission. The barrier requires it unchanged.
    pub directory_digest: [u8; 32],
    pub groups: Vec<GroupHistory>,
    /// Revision that applied the admission, including on exact replay.
    pub applied_revision: u64,
}

/// One admitted stable recovery and its source routes in a rooted view.
pub(crate) struct ManagedStableRecoveryObservation {
    pub(crate) fleet_revision: u64,
    pub(crate) fleet_digest: [u8; 32],
    pub(crate) request: FleetRequestIdentity,
    pub(crate) owner: ManagedRecoveryOwner,
    pub(crate) directory_digest: [u8; 32],
    pub(crate) routes: Vec<GroupRoute>,
}

impl FleetCatalog {
    /// Claim the empty disruption slot for one exact stable selection. The
    /// groups must be current, live managed histories in range order, against
    /// the caller's expected directory root, with no transition owning the
    /// topology. Persist the request before calling. An exact retry returns
    /// the rooted admission. This grants no fence, archive or serving authority.
    pub(crate) async fn admit_managed_stable_recovery(
        &self,
        snapshot: &FleetSnapshot,
        request: &FleetRequestIdentity,
        directory: &RangeDirectory,
        groups: &[GroupHistory],
        expected_directory: [u8; 32],
        timeout: Duration,
    ) -> Result<FleetStableRecoveryAdmission> {
        self.check_snapshot(snapshot)?;
        validate_request(request)?;
        let deadline = deadline::Deadline::new(self, timeout)?;
        if self
            .active_topology_operation(snapshot, deadline.remaining()?)
            .await?
            .is_some()
        {
            return Err(FleetCatalogError::Conflict);
        }
        self.run(
            deadline.remaining()?,
            Box::pin(async {
                let selected: Vec<_> = groups
                    .iter()
                    .map(|history| (history.group.bytes(), history.incarnation.bytes()))
                    .collect();
                if let Some(active) = self.active_disruption(snapshot).await? {
                    return match active {
                        Disruption::Recovery(record) if record.operation() == request.operation => {
                            if record.request != *request
                                || record.groups != selected
                                || record.directory_root != expected_directory
                            {
                                return Err(FleetCatalogError::PayloadConflict);
                            }
                            self.stable_recovery_admission(snapshot, directory, record)
                                .await
                        }
                        other => Err(FleetCatalogError::DisruptionInProgress {
                            operation: other.operation(),
                        }),
                    };
                }
                if self
                    .inner
                    .lookup(
                        snapshot.head.tables[FleetTable::Operations.slot()],
                        &operation_key(request.operation),
                    )
                    .await?
                    .is_some()
                {
                    // A released recovery keeps its operation permanently.
                    return Err(FleetCatalogError::PayloadConflict);
                }
                self.require_transition_membership_idle(snapshot).await?;
                self.require_namespace_declaration(snapshot, directory.namespace(), None)
                    .await?;
                let domain = &self.inner.domain;
                let (directory_root, routes) = domain
                    .run(directory.observe_managed_stable_recovery(groups))
                    .await
                    .map_err(|_| FleetCatalogError::Closed)?
                    .map_err(catalog_error)?;
                if directory_root != expected_directory {
                    return Err(FleetCatalogError::Conflict);
                }
                for route in &routes {
                    self.require_live_stable_source(snapshot, directory, route)
                        .await?;
                }
                let record = Record {
                    catalog: self.catalog_id()?,
                    namespace_root: directory.namespace().root_digest(),
                    directory_root,
                    input_root: root_digest(snapshot)?,
                    groups: selected,
                    request: request.clone(),
                };
                record.validate(self)?;
                record.check_basis(snapshot)?;
                let mutation = record.mutation()?;
                mutation.validate()?;
                let committed = self
                    .commit_with_disruption(
                        snapshot,
                        &mutation,
                        None,
                        Authority::ManagedStableRecovery,
                        || Ok(()),
                    )
                    .await?;
                Ok(FleetStableRecoveryAdmission {
                    request: request.clone(),
                    admission_digest: record.digest()?,
                    directory_digest: directory_root,
                    groups: groups.to_vec(),
                    applied_revision: committed.applied_revision,
                })
            }),
        )
        .await
    }

    async fn stable_recovery_admission(
        &self,
        snapshot: &FleetSnapshot,
        directory: &RangeDirectory,
        record: Record,
    ) -> Result<FleetStableRecoveryAdmission> {
        let applied_revision = self
            .inner
            .committed(
                &snapshot.head,
                &hex::encode(record.request.id),
                hash(&encode(REQUEST_KIND, &record.mutation()?, REQUEST_LIMIT)?),
            )
            .await?
            .ok_or(FleetCatalogError::Corrupt(
                "managed stable recovery journal",
            ))?;
        Ok(FleetStableRecoveryAdmission {
            admission_digest: record.digest()?,
            directory_digest: record.directory_root,
            groups: record.histories(directory)?,
            request: record.request,
            applied_revision,
        })
    }

    /// A stable source is a live, Fleet-admitted managed history whose
    /// rooted route matches the directory's current selection.
    async fn require_live_stable_source(
        &self,
        snapshot: &FleetSnapshot,
        directory: &RangeDirectory,
        route: &GroupRoute,
    ) -> Result<()> {
        let key = self
            .binding(&route.history)?
            .key()
            .map_err(|_| FleetCatalogError::Corrupt("stable recovery history key"))?;
        let history = self.history_inner(snapshot, &key).await?;
        if history.state != FleetHistoryState::Live
            || history.origin != Origin::Managed
            || !history.check_route(directory, route)
        {
            return Err(FleetCatalogError::Conflict);
        }
        Ok(())
    }

    /// Reopen the exact admitted stable recovery that holds the slot, then
    /// resolve its sources in one rooted directory view. The directory root
    /// must still equal the root pinned at admission.
    pub(crate) async fn observe_managed_stable_recovery(
        &self,
        directory: &RangeDirectory,
        operation: [u8; 16],
        timeout: Duration,
    ) -> Result<ManagedStableRecoveryObservation> {
        self.run(
            timeout,
            Box::pin(async {
                let snapshot = self.inner.current().await?;
                let fleet_digest = root_digest(&snapshot)?;
                let Some(Disruption::Recovery(record)) = self.active_disruption(&snapshot).await?
                else {
                    return Err(FleetCatalogError::Conflict);
                };
                if record.operation() != operation {
                    return Err(FleetCatalogError::Conflict);
                }
                let groups = record.histories(directory)?;
                let permit = ManagedStableRecoveryPermit::new(record)?;
                let owner = permit.owner();
                permit.check(directory, &owner).map_err(catalog_error)?;
                let (directory_digest, routes) = self
                    .inner
                    .domain
                    .run(directory.observe_managed_stable_recovery(&groups))
                    .await
                    .map_err(|_| FleetCatalogError::Closed)?
                    .map_err(catalog_error)?;
                if directory_digest != permit.record.directory_root
                    || root_digest(&self.inner.current().await?)? != fleet_digest
                {
                    return Err(FleetCatalogError::Conflict);
                }
                Ok(ManagedStableRecoveryObservation {
                    fleet_revision: snapshot.revision(),
                    fleet_digest,
                    request: permit.record.request.clone(),
                    owner,
                    directory_digest,
                    routes,
                })
            }),
        )
        .await
    }

    /// The exact stable admission that holds the slot, for a stable owner.
    pub(super) async fn managed_stable_recovery_permit_at(
        &self,
        snapshot: &FleetSnapshot,
        directory: &RangeDirectory,
        owner: &ManagedRecoveryOwner,
    ) -> Result<ManagedStableRecoveryPermit> {
        let Some(Disruption::Recovery(active)) = self.active_disruption(snapshot).await? else {
            return Err(FleetCatalogError::Conflict);
        };
        let permit = ManagedStableRecoveryPermit::new(active)?;
        if permit.owner() != *owner {
            return Err(FleetCatalogError::Conflict);
        }
        permit.check(directory, owner).map_err(catalog_error)?;
        Ok(permit)
    }

    /// Inventory proof that a stable recovery retired this history. The
    /// admission record supplies the exact retired set after slot release.
    pub(super) async fn require_stable_retired_history(
        &self,
        snapshot: &FleetSnapshot,
        directory: &RangeDirectory,
        route: &GroupRoute,
        operation: [u8; 16],
        retirement: [u8; 32],
    ) -> Result<()> {
        let bytes = self
            .inner
            .lookup(
                snapshot.head.tables[FleetTable::Operations.slot()],
                &operation_key(operation),
            )
            .await?
            .ok_or(FleetCatalogError::InventoryIncomplete)?;
        let record: Record = decode(KIND, &bytes, LIMIT)?;
        record.validate(self)?;
        if record.operation() != operation
            || record.namespace_root != directory.namespace().root_digest()
        {
            return Err(FleetCatalogError::InventoryIncomplete);
        }
        self.confirm_managed_stable_recovery(snapshot, &record)
            .await?;
        let histories = record.histories(directory)?;
        self.require_stable_recovery_retired_history(
            snapshot, operation, &histories, route, retirement,
        )
        .await
    }

    pub(super) async fn confirm_managed_stable_recovery(
        &self,
        snapshot: &FleetSnapshot,
        record: &Record,
    ) -> Result<()> {
        let digest = hash(&encode(REQUEST_KIND, &record.mutation()?, REQUEST_LIMIT)?);
        if self
            .inner
            .committed(&snapshot.head, &hex::encode(record.request.id), digest)
            .await?
            .is_none()
        {
            return Err(FleetCatalogError::Corrupt(
                "managed stable recovery journal",
            ));
        }
        Ok(())
    }

    /// Only the admission may write a stable recovery operation. While one
    /// holds the slot, only the recovery's own reservation, settlement and
    /// retirement may change histories, and only retirement releases the slot.
    pub(super) async fn check_stable_recovery_mutation(
        &self,
        snapshot: &FleetSnapshot,
        mutation: &FleetMutation,
        authority: Authority,
    ) -> Result<()> {
        if authority != Authority::ManagedStableRecovery
            && mutation.changes.iter().any(|change| {
                change.table == FleetTable::Operations && change.key.starts_with(PREFIX)
            })
        {
            return Err(FleetCatalogError::Invalid(
                "managed stable recovery operation authority",
            ));
        }
        if snapshot.head.disruption.is_some()
            && (matches!(
                authority,
                Authority::Topology | Authority::TopologyAdmission
            ) || mutation.changes.iter().any(|change| match change.table {
                FleetTable::Histories => !matches!(
                    authority,
                    Authority::ManagedRecoveryReservation
                        | Authority::ManagedRecoverySettlement
                        | Authority::ManagedRecoveryRetirement
                ),
                FleetTable::Admissions => true,
                FleetTable::Policy => {
                    change.key == SLOT_KEY
                        && !matches!(
                            authority,
                            Authority::ManagedStableRecovery | Authority::ManagedRecoveryRetirement
                        )
                }
                _ => false,
            }))
        {
            if let Some(Disruption::Recovery(record)) = self.active_disruption(snapshot).await? {
                return Err(FleetCatalogError::DisruptionInProgress {
                    operation: record.operation(),
                });
            }
        }
        Ok(())
    }
}

impl FleetCatalog {
    /// Replay the caller's retained hold for every admitted source, in range
    /// order, against one exact Fleet and directory root. Each hold must still
    /// be the selected active archive head. The result is the input to a
    /// stable recovery intent; it locks no topology and fences no writer.
    pub(crate) async fn verify_managed_stable_recovery_archives(
        &self,
        directory: &RangeDirectory,
        observation: &ManagedStableRecoveryObservation,
        holds: Vec<CellGroupArchiveHold>,
        verifier: &FleetGroupArchiveVerifier,
        timeout: Duration,
    ) -> Result<super::managed_transitions::VerifiedManagedTransitionArchives> {
        self.run(
            timeout,
            Box::pin(async {
                let snapshot = self.inner.current().await?;
                if root_digest(&snapshot)? != observation.fleet_digest {
                    return Err(FleetCatalogError::Conflict);
                }
                self.managed_stable_recovery_permit_at(&snapshot, directory, &observation.owner)
                    .await?;
                if holds.len() != observation.routes.len()
                    || observation.routes.iter().zip(&holds).any(|(route, hold)| {
                        hold.marker().route() != route || !hold.marker().is_active()
                    })
                {
                    return Err(FleetCatalogError::Conflict);
                }
                let domain = &self.inner.domain;
                let storage = directory.namespace_config().image_storage;
                let mut verified = Vec::with_capacity(holds.len());
                for (route, hold) in observation.routes.iter().zip(&holds) {
                    let birth = domain
                        .run(directory.materialize_selected_history(route.history))
                        .await
                        .map_err(|_| FleetCatalogError::Closed)?
                        .map_err(catalog_error)?;
                    if birth.route() != route {
                        return Err(FleetCatalogError::Conflict);
                    }
                    let registry = directory
                        .open_group_archive(domain, verifier.archives(), &birth)
                        .await
                        .map_err(super::managed_transitions::transfer_archive_error)?;
                    registry.require_selected_hold(domain, hold).await?;
                    let receiver = verifier.receiver(domain, route, storage).await?;
                    let coverage = registry
                        .verify_hold(domain, hold, verifier.tails(), receiver)
                        .await?;
                    verified.push((registry, coverage));
                }
                let lineages = self
                    .recovery_voter_lineages(
                        &snapshot,
                        directory,
                        observation.routes.iter(),
                        verified.iter().map(|(_, coverage)| coverage),
                    )
                    .await?;
                for (registry, coverage) in &verified {
                    registry
                        .require_selected_hold(domain, coverage.hold())
                        .await?;
                }
                let current = domain
                    .run(directory.observe())
                    .await
                    .map_err(|_| FleetCatalogError::Closed)?
                    .map_err(catalog_error)?;
                if current.digest() != observation.directory_digest
                    || root_digest(&self.inner.current().await?)? != observation.fleet_digest
                {
                    return Err(FleetCatalogError::Conflict);
                }
                Ok(
                    super::managed_transitions::VerifiedManagedTransitionArchives {
                        intent_basis: ManagedRecoveryIntentBasis {
                            owner: observation.owner,
                            fleet_root: observation.fleet_digest,
                            fleet_revision: observation.fleet_revision,
                            directory_root: observation.directory_digest,
                            publication: None,
                        },
                        archives: verified.into_iter().map(|(_, coverage)| coverage).collect(),
                        lineages,
                    },
                )
            }),
        )
        .await
    }
}

#[cfg(test)]
#[path = "managed_recovery_admission_tests.rs"]
mod tests;
