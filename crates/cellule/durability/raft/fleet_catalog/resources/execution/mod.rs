// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Durable permit/configuration progress is the cursor. Each turn performs at
//! most one seed and one configuration action, or one terminal settlement CAS.
mod receive;
mod service;
mod work;
use super::completion::Settlement;
use super::records::{Record, Reference};
use super::*;
use crate::application::consensus::RaftCells;
use crate::raft::host::RaftPeerFleetMembershipObservation;
use crate::raft::member_state::FleetPermitPhase;
use cellule_logic::consensus::ProposalId;
use rand::RngCore;
pub(crate) use service::{ConfiguredAutomaticTopology, MovementServiceWork};
pub use service::{
    FleetAutomaticRecoveryOptions, FleetAutomaticTopologyOptions, FleetAutomaticTopologyStatus,
    FleetAutomaticTopologyWait, FleetFailureDetectionOptions, FleetFailureDetectionStatus,
    FleetFailureRecoveryContext, FleetFailureRecoveryOptions, FleetFailureRecoveryPhase,
    FleetFailureRecoveryPlatform, FleetFailureRecoveryStatus, FleetIsolatedRepairServiceStatus,
    FleetMovementEvidence, FleetMovementService, FleetMovementServiceEntry,
    FleetMovementServiceFailure, FleetMovementServiceOptions, FleetMovementServiceStatus,
    FleetNodeFailureStatus, FleetNodeHealth, FleetTopologyCollectionOptions, FleetTopologyEvidence,
    FleetTopologyServiceInputs, FleetTopologyServiceStatus,
};
pub(crate) use work::{MovementAction, MovementCommand};

/// Caller-retained deployment occupancy evidence is required for settlement.
/// A requalified replacement on the same retained engine can provide its new
/// boot after the exact Joint entry commits. The receiver separately measures
/// physical lower bounds. This value grants no reservation or plan changes.
#[derive(Clone, Debug)]
pub struct FleetMovementExecutionRequest {
    pub reservation: [u8; 16],
    pub attestation: FleetResourceAttestation,
    pub from_s3: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FleetMovementPhase {
    Reserved,
    Seeding,
    Joint,
    Complete,
    Fenced,
    Aborted,
}

/// Phase is the fresh observation before this turn's action, never a prediction
/// from an RPC acknowledgement. Only settled=true denotes the verified terminal
/// receipt/root-CAS boundary; retaining it supplies no current-health lease.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FleetMovementProgress {
    pub reservation: [u8; 16],
    pub phase: FleetMovementPhase,
    pub settled: bool,
    pub observed_revision: u64,
}

/// Descriptive bounded active-work inventory; it is not an execution grant.
#[derive(Clone, Debug)]
pub struct FleetPendingMovement {
    pub reservation: [u8; 16],
    pub group: GroupHistory,
    pub plan: crate::raft::member_state::RepairPlan,
}

/// Every rooted unresolved debit, including resource-only admissions. These
/// descriptive values grant no settlement, membership or physical release.
#[derive(Clone, Debug)]
pub struct FleetPendingReservation {
    pub reservation: [u8; 16],
    pub group: cellule_logic::cell_group::GroupHistory,
    pub target: cellule_logic::consensus::NodeId,
    pub boot: crate::raft::fleet_stop::FleetBootBinding,
    pub peak: FleetResourceBounds,
    pub executable_movement: bool,
}

impl FleetCatalog {
    pub async fn pending_reservations(
        &self,
        snapshot: &FleetSnapshot,
        timeout: Duration,
    ) -> Result<Vec<FleetPendingReservation>> {
        self.check_snapshot(snapshot)?;
        self.run(timeout, async {
            if self.inner.current().await?.token != snapshot.token {
                return Err(FleetCatalogError::Conflict);
            }
            let book = self.resource_book(snapshot).await?;
            let rows = self.resource_rows(snapshot, &book).await?;
            self.check_resource_permits(snapshot, &rows).await?;
            let mut result = Vec::with_capacity(rows.len());
            for row in rows {
                let history = self.history_inner(snapshot, &row.request.group).await?;
                result.push(FleetPendingReservation {
                    reservation: row.request.identity.id,
                    group: history.binding().scope().map_err(|_| invalid())?,
                    target: row.node,
                    boot: row.request.attestation.boot.clone(),
                    peak: row.request.peak,
                    executable_movement: row.request.movement.is_some(),
                });
            }
            Ok(result)
        })
        .await
    }

    /// List active resource-backed membership moves (at most two). Resource-only
    /// reservations have no executable membership intent and are not returned.
    pub async fn pending_movements(
        &self,
        snapshot: &FleetSnapshot,
        timeout: Duration,
    ) -> Result<Vec<FleetPendingMovement>> {
        self.check_snapshot(snapshot)?;
        self.run(timeout, async {
            if self.inner.current().await?.token != snapshot.token {
                return Err(FleetCatalogError::Conflict);
            }
            let book = self.resource_book(snapshot).await?;
            let rows = self.resource_rows(snapshot, &book).await?;
            rows.into_iter()
                .filter(|row| row.request.movement.is_some())
                .map(|row| {
                    Ok(FleetPendingMovement {
                        reservation: row.request.identity.id,
                        group: row
                            .permit
                            .as_ref()
                            .ok_or_else(invalid)?
                            .binding()
                            .scope()
                            .map_err(|_| invalid())?,
                        plan: row.request.movement.as_ref().ok_or_else(invalid)?.plan()?,
                    })
                })
                .collect()
        })
        .await
    }

    /// Reconcile one exact admitted move through the authenticated control lane.
    /// Recreated callers discover the same work from pending_movements. A lost
    /// action reply requires another fresh observation; it never releases debt.
    /// Read-only leader discovery may resample within the turn deadline.
    /// Actions are not retried within a turn; progress needs no application traffic.
    pub fn reconcile_movement<'a>(
        &'a self,
        snapshot: &'a FleetSnapshot,
        request: &'a FleetMovementExecutionRequest,
        observer: &'a RaftCells,
        timeout: Duration,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<FleetMovementProgress>> + Send + 'a>> {
        // Keep the multi-phase control future out of callers' inline state.
        // Concurrent reconcilers otherwise multiply large debug-build poll
        // frames even while those callers are awaiting unrelated startup work.
        Box::pin(async move {
            self.check_snapshot(snapshot)?;
            ProposalId::new(request.reservation).map_err(|_| invalid())?;
            request.attestation.validate()?;
            let deadline = super::super::deadline::Deadline::new(self, timeout)?;
            let (row, terminal) = self
                .run(deadline.remaining()?, async {
                    if self.inner.current().await?.token != snapshot.token {
                        return Err(FleetCatalogError::Conflict);
                    }
                    let row = self
                        .admitted_resource(snapshot, request.reservation)
                        .await?;
                    let terminal = self.resource_settlement(snapshot, &row).await?;
                    if terminal.is_none() {
                        self.check_executable_movement(snapshot, &row).await?;
                    }
                    Ok((row, terminal))
                })
                .await?;
            let progress = |phase, settled, observed_revision| FleetMovementProgress {
                reservation: request.reservation,
                phase,
                settled,
                observed_revision,
            };
            if let Some((kind, _)) = terminal {
                return Ok(progress(
                    match kind {
                        Settlement::Complete => FleetMovementPhase::Complete,
                        Settlement::Fenced => FleetMovementPhase::Fenced,
                        Settlement::Aborted => FleetMovementPhase::Aborted,
                    },
                    true,
                    snapshot.revision(),
                ));
            }
            if !row.matches_target_attestation(&request.attestation, true) {
                return Err(FleetCatalogError::Conflict);
            }
            let retained_target = request.attestation.boot != row.request.attestation.boot;
            if retained_target {
                self.run(
                    deadline.remaining()?,
                    self.confirm_retained_movement_target(
                        snapshot,
                        &row,
                        &request.attestation.boot,
                    ),
                )
                .await?;
            }
            let proof = self
                .movement_leader(snapshot, &row, observer, &deadline)
                .await?;
            let permit = row.permit.as_ref().ok_or_else(invalid)?;
            let status = proof.membership().status();
            let phase = if status.consumed_sequence.checked_add(1) == Some(permit.sequence())
                && status.phase.is_none_or(|phase| !phase.active())
                && proof.membership().membership_revision() == permit.expected_revision()
            {
                FleetMovementPhase::Reserved
            } else if status.permit.as_ref() == Some(permit)
                && status.consumed_sequence == permit.sequence()
            {
                match status.phase {
                    Some(FleetPermitPhase::Seeding) => FleetMovementPhase::Seeding,
                    Some(FleetPermitPhase::Joint) => FleetMovementPhase::Joint,
                    Some(FleetPermitPhase::Complete) => FleetMovementPhase::Complete,
                    Some(FleetPermitPhase::Fenced) => FleetMovementPhase::Fenced,
                    Some(FleetPermitPhase::Aborted) => FleetMovementPhase::Aborted,
                    None => return Err(FleetCatalogError::Conflict),
                }
            } else {
                return Err(FleetCatalogError::Conflict);
            };
            if retained_target
                && !matches!(
                    phase,
                    FleetMovementPhase::Joint | FleetMovementPhase::Complete
                )
            {
                return Err(FleetCatalogError::Conflict);
            }
            let leader = proof.membership().replica().node;
            let revision = proof.membership().membership_revision().get();
            let action = match phase {
                FleetMovementPhase::Reserved => MovementAction::Begin,
                FleetMovementPhase::Seeding => {
                    self.send_movement_action(
                        snapshot,
                        &row,
                        row.node,
                        MovementAction::Activate {
                            source: proof.membership().replica().member.get(),
                            source_node: leader.bytes(),
                            from_s3: request.from_s3,
                        },
                        observer,
                        &deadline,
                    )
                    .await?;
                    MovementAction::Promote { revision }
                }
                FleetMovementPhase::Joint => MovementAction::Finish { revision },
                FleetMovementPhase::Complete
                | FleetMovementPhase::Fenced
                | FleetMovementPhase::Aborted => {
                    // Every attempt removes the same exact active row. On an
                    // ambiguous reply the next turn first reads its permanent
                    // receipt, including after all caller-local state was lost.
                    let identity = self
                        .run(deadline.remaining()?, async {
                            let mut id = [0; 16];
                            crate::asyncrt::rng("fleet-movement-settlement").fill_bytes(&mut id);
                            ProposalId::new(id).map_err(|_| FleetCatalogError::Limit)?;
                            Ok(FleetRequestIdentity {
                                id,
                                operation: row.request.identity.operation,
                                principal: "fleet-movement-executor".into(),
                                expected_revision: snapshot.revision(),
                            })
                        })
                        .await?;
                    let settlement = FleetMovementCompletionRequest {
                        identity,
                        reservation: request.reservation,
                        attestation: request.attestation.clone(),
                    };
                    let kind = match phase {
                        FleetMovementPhase::Complete => Settlement::Complete,
                        FleetMovementPhase::Fenced => Settlement::Fenced,
                        FleetMovementPhase::Aborted => Settlement::Aborted,
                        _ => return Err(invalid()),
                    };
                    // Use one guarded settlement future rather than composing the
                    // public typed wrappers in the orchestration frame.
                    let observed = self
                        .settle_movement(
                            snapshot,
                            &settlement,
                            observer,
                            deadline.remaining()?,
                            kind,
                        )
                        .await
                        .map_err(|error| match error {
                            // Provider I/O may fail after the terminal CAS has
                            // committed. This turn cannot claim rollback; the
                            // next turn must inspect the permanent receipt.
                            FleetCatalogError::Storage(_) => FleetCatalogError::Unconfirmed,
                            other => other,
                        })?
                        .observed_revision();
                    return Ok(progress(phase, true, observed));
                }
            };
            self.send_movement_action(snapshot, &row, leader, action, observer, &deadline)
                .await?;
            Ok(progress(phase, false, snapshot.revision()))
        })
    }
}

fn invalid() -> FleetCatalogError {
    FleetCatalogError::Invalid("movement execution")
}
