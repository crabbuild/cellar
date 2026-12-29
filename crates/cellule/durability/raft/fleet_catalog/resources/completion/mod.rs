// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Terminal quorum plus physical work exit, ordered with retained floors.
mod proofs;
mod records;
use super::super::isolation::IsolationProof;
use super::records::{Book, Record, Reference};
use super::*;
use crate::application::consensus::RaftCells;
use crate::raft::host::RaftPeerNodeObservation;
use crate::raft::hosting::RaftCellsOperator;
use cellule_logic::consensus::ProposalId;
use records::Completion;
pub(super) use records::Floor;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Settlement {
    Complete,
    Fenced,
    Aborted,
}

enum PhysicalRole {
    Completed { member: u64, sequence: u64 },
    CancelledOwner { member: u64 },
    AbortedTarget { member: u64 },
    EmptyTarget,
}

enum OwnerClosure {
    Observed(Box<RaftPeerNodeObservation>),
    Isolated(IsolationProof),
}

const COMPLETE_PREFIX: &str = "resource-completion/";
const FLOOR_PREFIX: &str = "resource-floor/";
const COMPLETE_KIND: u8 = 63;
const FLOOR_KIND: u8 = 64;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FleetMovementCompletionRequest {
    pub identity: FleetRequestIdentity,
    pub reservation: [u8; 16],
    /// Current deployment occupancy evidence. It must cover retained state;
    /// the adapter independently adds physical inventory/runtime lower bounds.
    pub attestation: FleetResourceAttestation,
}

pub struct FleetMovementCompletion {
    reservation: [u8; 16],
    applied: u64,
    observed: u64,
    isolated_sources: Vec<[u8; 16]>,
    retained_target: bool,
}

/// Historical settlement of an unused, quorum-fenced permit. This is distinct
/// from successful replica replacement and never grants storage reclamation.
pub struct FleetFencedMovementCompletion {
    inner: FleetMovementCompletion,
}

/// Historical settlement of a quorum-aborted learner. A retained destination
/// history remains charged to capacity; this receipt grants no storage cleanup.
pub struct FleetAbortedMovementCompletion {
    inner: FleetMovementCompletion,
}

impl FleetAbortedMovementCompletion {
    pub fn reservation(&self) -> [u8; 16] {
        self.inner.reservation()
    }

    pub fn applied_revision(&self) -> u64 {
        self.inner.applied_revision()
    }

    pub fn observed_revision(&self) -> u64 {
        self.inner.observed_revision()
    }

    /// Exact local learner history was present at settlement. It may still be
    /// behind the abort; all original seed owners must already have applied it.
    pub fn retained_target(&self) -> bool {
        self.inner.retained_target
    }
}

impl FleetFencedMovementCompletion {
    pub fn reservation(&self) -> [u8; 16] {
        self.inner.reservation()
    }

    pub fn applied_revision(&self) -> u64 {
        self.inner.applied_revision()
    }

    pub fn observed_revision(&self) -> u64 {
        self.inner.observed_revision()
    }
}

impl FleetMovementCompletion {
    /// Removed seed owners closed by trusted deployment isolation, rather than
    /// a live physical-inventory probe. Their retained storage remains charged.
    pub fn isolated_sources(&self) -> &[[u8; 16]] {
        &self.isolated_sources
    }

    pub fn reservation(&self) -> [u8; 16] {
        self.reservation
    }

    pub fn applied_revision(&self) -> u64 {
        self.applied
    }

    pub fn observed_revision(&self) -> u64 {
        self.observed
    }
}

impl FleetMovementCompletionRequest {
    fn validate(&self) -> Result<()> {
        crate::raft::fleet_catalog::histories::validate_request(&self.identity)?;
        ProposalId::new(self.reservation).map_err(|_| invalid())?;
        self.attestation.validate()
    }
}

fn invalid() -> FleetCatalogError {
    FleetCatalogError::Invalid("movement completion")
}

fn completion_key(id: [u8; 16]) -> String {
    format!("{COMPLETE_PREFIX}{}", hex::encode(id))
}

fn floor_key(node: [u8; 16]) -> String {
    format!("{FLOOR_PREFIX}{}", hex::encode(node))
}

impl FleetCatalog {
    /// Complete a successful membership move and release its active work slot.
    /// Retains the consumed permit, original debit, journal and physical floors.
    /// Expiry, uncertainty, active workers and incomplete local apply retain debt.
    pub async fn complete_movement(
        &self,
        snapshot: &FleetSnapshot,
        request: &FleetMovementCompletionRequest,
        observer: &RaftCells,
        timeout: Duration,
    ) -> Result<FleetMovementCompletion> {
        self.settle_movement(snapshot, request, observer, timeout, Settlement::Complete)
            .await
    }

    /// Settle an unused reservation only after its exact permit is durably
    /// fenced on every original owner. Own fresh quorum observations followed
    /// by physical worker-exit and empty-target probes. Missing or changed boots,
    /// seeding, joint and aborted work retain their debt. Exact committed retries
    /// precede live probes and cannot be reinterpreted as successful replacement.
    pub async fn settle_fenced_movement(
        &self,
        snapshot: &FleetSnapshot,
        request: &FleetMovementCompletionRequest,
        observer: &RaftCells,
        timeout: Duration,
    ) -> Result<FleetFencedMovementCompletion> {
        self.settle_movement(snapshot, request, observer, timeout, Settlement::Fenced)
            .await
            .map(|inner| FleetFencedMovementCompletion { inner })
    }

    /// Settle the exact consumed permit only after every original seed owner
    /// observes its committed abort and then proves physical seed-worker exit.
    /// The destination must be empty or retain only this exact learner binding;
    /// its occupied engine and storage remain charged by the monotonic floor.
    /// Missing/changed boots and in-flight work preserve the active debit.
    pub async fn settle_aborted_movement(
        &self,
        snapshot: &FleetSnapshot,
        request: &FleetMovementCompletionRequest,
        observer: &RaftCells,
        timeout: Duration,
    ) -> Result<FleetAbortedMovementCompletion> {
        self.settle_movement(snapshot, request, observer, timeout, Settlement::Aborted)
            .await
            .map(|inner| FleetAbortedMovementCompletion { inner })
    }

    pub(super) async fn settle_movement(
        &self,
        snapshot: &FleetSnapshot,
        request: &FleetMovementCompletionRequest,
        observer: &RaftCells,
        timeout: Duration,
        settlement: Settlement,
    ) -> Result<FleetMovementCompletion> {
        self.check_snapshot(snapshot)?;
        request.validate()?;
        let deadline = super::super::deadline::Deadline::new(self, timeout)?;
        let start = self
            .run(deadline.remaining()?, async {
                let current = self.inner.current().await?;
                let previous = self.completion_request(request, settlement).await?;
                if let Some((mutation, record)) = &previous {
                    if let Some(applied) = self.resource_applied(&current, mutation).await? {
                        return Ok(Err(FleetMovementCompletion {
                            reservation: request.reservation,
                            applied,
                            observed: current.revision(),
                            isolated_sources: record.isolated_sources.clone(),
                            retained_target: record.retained_target,
                        }));
                    }
                }
                if current.token != snapshot.token
                    || request.identity.expected_revision != snapshot.revision()
                {
                    return Err(FleetCatalogError::Conflict);
                }
                let row = self
                    .admitted_resource(snapshot, request.reservation)
                    .await?;
                if row.permit.is_none()
                    || row.seed_owners.is_none()
                    || row.request.identity.operation != request.identity.operation
                    || !row.matches_target_attestation(
                        &request.attestation,
                        settlement == Settlement::Complete,
                    )
                {
                    return Err(FleetCatalogError::Conflict);
                }
                let book = self.resource_book(snapshot).await?;
                if !book.rows.contains(&Reference {
                    id: request.reservation,
                    digest: hash(&row.encode()?),
                }) {
                    return Err(FleetCatalogError::Conflict);
                }
                if request.attestation.boot != row.request.attestation.boot {
                    self.confirm_retained_movement_target(
                        snapshot,
                        &row,
                        &request.attestation.boot,
                    )
                    .await?;
                }
                let scope = row
                    .permit
                    .as_ref()
                    .ok_or_else(invalid)?
                    .binding()
                    .scope()
                    .map_err(|_| invalid())?;
                let authorization = self.binding(&scope)?;
                let history = self.history_inner(snapshot, &row.request.group).await?;
                if history.binding() != &authorization
                    || *history.state() != FleetHistoryState::Live
                {
                    return Err(FleetCatalogError::Conflict);
                }
                Ok(Ok((row, previous, scope)))
            })
            .await?;
        let (row, previous, scope) = match start {
            Ok(inputs) => inputs,
            Err(receipt) => {
                deadline.remaining()?;
                return Ok(receipt);
            }
        };
        let authorization = self
            .authorize_group(snapshot, &scope, deadline.remaining()?)
            .await?;
        let probe_started = self.resource_now()?;
        let quorum_node = match settlement {
            Settlement::Complete => row.node,
            Settlement::Fenced | Settlement::Aborted => row
                .request
                .movement
                .as_ref()
                .ok_or_else(invalid)?
                .source()?,
        };
        let quorum = RaftCellsOperator::new(observer)
            .observe_peer_fleet_membership(
                quorum_node,
                authorization.clone(),
                snapshot.revision(),
                deadline.remaining()?,
            )
            .await
            .map_err(FleetCatalogError::Observation)?;
        // Fence application must precede worker-exit samples on every possible
        // seed provider. No provider can grant a new seed for this sequence
        // afterward; already running work still has to exit physically.
        let mut cancelled_owners = Vec::new();
        if settlement != Settlement::Complete {
            for owner in row.seed_owners.as_ref().ok_or_else(invalid)? {
                let node = NodeId::new(owner.node).map_err(|_| invalid())?;
                let sample = if node == quorum_node {
                    quorum.clone()
                } else {
                    RaftCellsOperator::new(observer)
                        .observe_peer_fleet_membership(
                            node,
                            authorization.clone(),
                            snapshot.revision(),
                            deadline.remaining()?,
                        )
                        .await
                        .map_err(FleetCatalogError::Observation)?
                };
                self.run(
                    deadline.remaining()?,
                    self.check_cancelled_owner(snapshot, &row, owner, &sample, settlement),
                )
                .await?;
                cancelled_owners.push(sample);
            }
        }
        let target = RaftCellsOperator::new(observer)
            .inspect_peer_physical_inventory(row.node, snapshot.revision(), deadline.remaining()?)
            .await
            .map_err(FleetCatalogError::Observation)?;
        // Every original voter may have served this learner. A permanently
        // isolated obsolete voter can substitute rooted platform evidence for
        // its physical probe. Surviving voters must still answer live probes.
        let owners = row.seed_owners.as_ref().ok_or_else(invalid)?;
        let obsolete = row
            .request
            .movement
            .as_ref()
            .ok_or_else(invalid)?
            .plan()?
            .obsolete
            .get();
        let mut sources = Vec::with_capacity(owners.len());
        for owner in owners {
            let node = NodeId::new(owner.node).map_err(|_| invalid())?;
            let host = self
                .run(deadline.remaining()?, self.host_from_record(snapshot, node))
                .await?;
            if host.record.isolation.is_some() {
                if settlement != Settlement::Complete || owner.member != obsolete {
                    return Err(FleetCatalogError::Conflict);
                }
                let proof = self
                    .run(
                        deadline.remaining()?,
                        self.confirm_node_isolation(snapshot, &host.record),
                    )
                    .await?;
                sources.push(OwnerClosure::Isolated(proof));
            } else {
                sources.push(OwnerClosure::Observed(Box::new(
                    RaftCellsOperator::new(observer)
                        .inspect_peer_physical_inventory(
                            node,
                            snapshot.revision(),
                            deadline.remaining()?,
                        )
                        .await
                        .map_err(FleetCatalogError::Observation)?,
                )));
            }
        }
        self.require_resource_age(probe_started)?;
        if [quorum.sample_age_ms(), target.sample_age_ms]
            .into_iter()
            .chain(sources.iter().filter_map(|source| match source {
                OwnerClosure::Observed(sample) => Some(sample.sample_age_ms),
                OwnerClosure::Isolated(_) => None,
            }))
            .chain(cancelled_owners.iter().map(|sample| sample.sample_age_ms()))
            .any(|age| age > MAX_SAMPLE_AGE_MS)
        {
            return Err(FleetCatalogError::Unconfirmed);
        }
        self.run(deadline.remaining()?, async {
            if self.inner.current().await?.token != snapshot.token {
                return Err(FleetCatalogError::Conflict);
            }
            match settlement {
                Settlement::Complete => {
                    self.check_movement_completion(
                        snapshot,
                        &row,
                        &request.attestation.boot,
                        &quorum,
                        &target,
                        &sources,
                    )
                    .await?;
                }
                Settlement::Fenced | Settlement::Aborted => {
                    self.check_cancelled_movement(
                        snapshot,
                        &row,
                        &target,
                        &sources,
                        &cancelled_owners,
                        settlement,
                    )
                    .await?;
                }
            }
            let current = &target.view;
            let physical = request
                .attestation
                .used
                .high_water(row.physical)
                .high_water(FleetResourceBounds {
                    engine_slots: current.node.groups,
                    durable_bytes: current.node.reserved_bytes,
                    memory_bytes: current.startup_bounds.bounded_buffer_bytes,
                })
                .high_water(self.resource_floor(snapshot, &request.attestation).await?);
            let floor = Floor {
                format: 1,
                boot: request.attestation.boot.clone(),
                physical,
            };
            let record = Completion {
                format: 1,
                settlement,
                request: request.clone(),
                input_root: hash(&encode(HEAD_KIND, &snapshot.head, ROOT_LIMIT)?),
                resource: hash(&row.encode()?),
                permit: hash(
                    &row.permit
                        .as_ref()
                        .ok_or_else(invalid)?
                        .encode()
                        .map_err(|_| invalid())?,
                ),
                target_inventory: target
                    .inventory
                    .as_ref()
                    .ok_or(FleetCatalogError::Unconfirmed)?
                    .digest(),
                source_inventory: {
                    let mut digests = b"cellule-completed-seed-owners-1".to_vec();
                    for source in &sources {
                        match source {
                            OwnerClosure::Observed(source) => {
                                digests.push(0);
                                digests.extend_from_slice(
                                    &source
                                        .inventory
                                        .as_ref()
                                        .ok_or(FleetCatalogError::Unconfirmed)?
                                        .digest(),
                                );
                            }
                            OwnerClosure::Isolated(proof) => {
                                digests.push(1);
                                digests.extend_from_slice(&proof.digest);
                            }
                        }
                    }
                    for sample in &cancelled_owners {
                        digests.extend_from_slice(&sample.membership().replica().node.bytes());
                        digests.extend_from_slice(
                            &sample
                                .membership()
                                .membership_revision()
                                .get()
                                .to_be_bytes(),
                        );
                        digests
                            .extend_from_slice(&sample.membership().barrier().get().to_be_bytes());
                    }
                    hash(&digests)
                },
                isolated_sources: sources
                    .iter()
                    .filter_map(|source| match source {
                        OwnerClosure::Isolated(proof) => Some(proof.boot.node),
                        OwnerClosure::Observed(_) => None,
                    })
                    .collect(),
                retained_target: target
                    .inventory
                    .as_ref()
                    .ok_or(FleetCatalogError::Unconfirmed)?
                    .group_history(&scope)
                    .is_some(),
                membership_revision: quorum.membership().membership_revision().get(),
                barrier: quorum.membership().barrier().get(),
                physical,
            };
            let mut book = self.resource_book(snapshot).await?;
            let reference = Reference {
                id: request.reservation,
                digest: record.resource,
            };
            let index = book
                .rows
                .iter()
                .position(|r| r == &reference)
                .ok_or(FleetCatalogError::Conflict)?;
            book.rows.remove(index);
            let mut mutation = FleetMutation {
                id: request.identity.id,
                operation: request.identity.operation,
                principal: request.identity.principal.clone(),
                expected_revision: request.identity.expected_revision,
                changes: vec![
                    FleetChange {
                        table: FleetTable::Operations,
                        key: completion_key(request.reservation),
                        value: Some(record.encode()?),
                    },
                    FleetChange {
                        table: FleetTable::Operations,
                        key: floor_key(row.node.bytes()),
                        value: Some(floor.encode()?),
                    },
                    FleetChange {
                        table: FleetTable::Policy,
                        key: BOOK_KEY.into(),
                        value: Some(book.encode()?),
                    },
                ],
            };
            if record.needs_cleanup() {
                mutation
                    .changes
                    .push(self.enqueue_member_cleanup(snapshot, &row).await?);
            }
            if previous.as_ref().is_some_and(|(old, _)| old != &mutation) {
                return Err(FleetCatalogError::Conflict);
            }
            mutation.validate()?;
            let committed = self
                .commit_with_disruption(snapshot, &mutation, None, Authority::Completion, || {
                    deadline.remaining()?;
                    self.require_resource_age(probe_started)?;
                    Ok(())
                })
                .await?;
            let applied = self
                .resource_applied(&committed.snapshot, &mutation)
                .await?
                .ok_or(FleetCatalogError::Unconfirmed)?;
            deadline.remaining()?;
            Ok(FleetMovementCompletion {
                reservation: request.reservation,
                applied,
                observed: committed.snapshot.revision(),
                isolated_sources: record.isolated_sources,
                retained_target: record.retained_target,
            })
        })
        .await
    }
}
