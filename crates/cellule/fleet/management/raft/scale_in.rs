// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One bounded reconciliation turn over the existing topology and evacuation
//! protocols. There is no second source of membership or stop authority.
use super::*;
use crate::raft::fleet_catalog::FleetNodeState as State;
use crate::raft::hosting::RaftCellsOperator;
use cellule_logic::raft_fleet::scale_in::{next, Departure, Step};
use serde::Serialize;
use sha2::{Digest, Sha256};

/// A historical observation. Only an exact platform observation can confirm
/// deprovisioning. Neither this value nor placement permits disk deletion.
#[derive(Debug, Serialize)]
pub struct RaftFleetScaleInProgress {
    pub placement: RaftFleetOperation,
    pub child: Option<RaftFleetEvacuationProgress>,
    pub removed: Vec<RaftFleetEvacuationProgress>,
    pub all_removed: bool,
}

fn derive(parent: [u8; 16], node: [u8; 16], stage: u8, revision: u64) -> [u8; 16] {
    let hash = Sha256::new()
        .chain_update(b"cellule/scale-in/v1")
        .chain_update(parent)
        .chain_update(node)
        .chain_update([stage])
        .chain_update(revision.to_be_bytes())
        .finalize();
    let mut id = [0; 16];
    id.copy_from_slice(&hash[..16]);
    id
}

impl RaftFleetControl {
    /// Drive the exact request through catalog removal. The caller owns this
    /// future and the separate topology worker. Dropping the future or reaching
    /// the deadline does not cancel durable work. Resume using the same request.
    /// The protection and ingress conditions of [Self::advance_scale_in] apply.
    pub async fn run_scale_in(
        &self,
        principal: &str,
        request: RaftFleetBegin,
        timeout: Duration,
    ) -> Result<RaftFleetScaleInProgress> {
        if timeout.as_millis() == 0 || timeout > Duration::from_secs(86_400) {
            return Err(RaftFleetFailure::invalid("invalid scale-in deadline"));
        }
        let now = || self.domain.mono_ms().map_err(|_| FleetCatalogError::Closed);
        let deadline = now()?
            .checked_add(timeout.as_millis() as u64)
            .ok_or(FleetCatalogError::Limit)?;
        let mut backoff = poll_backoff::PollBackoff::default();
        let mut previous = None;
        loop {
            let remaining = deadline.saturating_sub(now()?);
            if remaining == 0 {
                return Err(RaftFleetFailure {
                    code: RaftFleetFailureCode::WaitTimeout, outcome: RaftFleetOutcome::Unknown,
                    message: "Scale-in timed out. Reconcile the original request before retiring any host.".into(),
                });
            }
            let changed = match Box::pin(self.advance_scale_in(
                principal,
                request.clone(),
                Duration::from_millis(remaining.min(30_000)),
            ))
            .await
            {
                Ok(progress) if progress.all_removed => return Ok(progress),
                Ok(progress) => {
                    let observed = (
                        progress.placement.observed_revision,
                        progress
                            .child
                            .map(|c| (c.node_id, c.phase, c.checked_histories)),
                    );
                    let changed = previous.as_ref() != Some(&observed);
                    previous = Some(observed);
                    changed
                }
                Err(error)
                    if matches!(
                        error.code,
                        RaftFleetFailureCode::Busy
                            | RaftFleetFailureCode::Unavailable
                            | RaftFleetFailureCode::Blocked
                    ) =>
                {
                    false
                }
                Err(error) => return Err(error),
            };
            let delay = backoff.delay(
                changed,
                0,
                Duration::from_millis(50),
                Duration::from_secs(2),
            );
            self.domain
                .sleep_until(deadline.min(now()?.saturating_add(delay.as_millis() as u64)))
                .map_err(|_| FleetCatalogError::Closed)?
                .await;
        }
    }

    /// Reissue the same request and principal until all_removed. This includes
    /// explicit consent to stop every original active boot outside keep.
    /// The platform must protect the entire fleet from independent termination,
    /// drain ingress from departures and retain the controller on a survivor.
    /// A separately owned topology worker executes the desired placement.
    /// Retain this control between calls for incremental archive verification.
    pub async fn advance_scale_in(
        &self,
        principal: &str,
        request: RaftFleetBegin,
        timeout: Duration,
    ) -> Result<RaftFleetScaleInProgress> {
        let turn = Turn::new(&self.domain, timeout)?;
        let request = request.canonicalize()?;
        self.check_catalog(&request.catalog_id)?;
        // Lifecycle identities have a tighter bound than topology requests.
        if principal.len() > 128 {
            return Err(RaftFleetFailure::invalid("operator principal"));
        }
        let parent = records::id(&request.operation_id)?;
        let keep = request
            .keep
            .iter()
            .map(|n| records::id(n))
            .collect::<Result<Vec<_>>>()?;
        let observer = self
            .node_observer
            .as_ref()
            .ok_or_else(RaftFleetFailure::unsupported)?;
        let local = RaftCellsOperator::new(observer).identity();
        if self.removal_verification.is_none() || !keep.contains(&local.node.bytes()) {
            return Err(RaftFleetFailure::invalid(
                "scale-in needs a retained observer and removal verifier",
            ));
        }
        let root = self.catalog.read(turn.remaining()?).await?;
        let identity = FleetRequestIdentity {
            id: parent,
            operation: parent,
            expected_revision: request.expected_revision,
            principal: principal.into(),
        };
        let roster = self
            .catalog
            .scale_in_roster(
                &root,
                identity,
                keep.clone(),
                request.policy.clone(),
                turn.remaining()?,
            )
            .await?;
        let mut victims = Vec::new();
        let mut states = Vec::new();
        for n in roster {
            if keep.contains(&n.node) {
                if n.state != State::Active
                    || n.operation.is_some()
                    || (n.node == local.node.bytes()
                        && (n.process != Some(local.process.bytes())
                            || n.disk != local.disk.bytes()))
                {
                    return Err(FleetCatalogError::Conflict.into());
                }
                continue;
            }
            // An evacuation permanently binds its canonical ID *before*
            // the exclusion CAS. A different root while still Active proves
            // that attempt cannot win. Once admitted, recover the original
            // basis from the journal, never substitute a newer revision.
            let basis = match n.operation {
                None => root.revision(),
                Some(operation) => {
                    let id = ProposalId::new(operation).map_err(|_| FleetCatalogError::Conflict)?;
                    let admission = self
                        .catalog
                        .evacuation_admission(&root, id, turn.remaining()?)
                        .await?;
                    if admission.node().bytes() != n.node {
                        return Err(FleetCatalogError::PayloadConflict.into());
                    }
                    admission.inventory_revision()
                }
            };
            let child = derive(parent, n.node, 0, basis);
            states.push(match (n.state, n.operation) {
                (State::Active, None) => Departure::Active,
                (State::Draining, Some(id)) if id == child => Departure::Draining,
                (State::Finalizing, Some(id)) if id == child => Departure::Finalizing,
                (State::Removed, Some(id)) if id == child => Departure::Removed,
                _ => return Err(FleetCatalogError::Conflict.into()),
            });
            victims.push((n, child));
        }
        let placement = self.begin(principal, request, turn.remaining()?).await?;
        let mut progress = RaftFleetScaleInProgress {
            placement,
            child: None,
            removed: Vec::new(),
            all_removed: false,
        };
        if progress.placement.phase == FleetTopologyPhase::Running && next(false, &states).is_some()
        {
            return Ok(progress);
        }
        if progress.placement.observed_revision != root.revision() && progress.placement.converged {
            // An admission or cleanup raced the snapshot. Observe a coherent
            // cut before deciding which child (if any) needs another turn.
            return Ok(progress);
        }
        if !progress.placement.converged
            || self
                .catalog
                .active_topology_operation(&root, turn.remaining()?)
                .await?
                .is_some()
            || self
                .catalog
                .placement_topology_operation(&root, turn.remaining()?)
                .await?
                .is_none_or(|p| p.identity.operation != parent)
        {
            return Err(FleetCatalogError::Conflict.into());
        }
        let step = next(true, &states).ok_or(FleetCatalogError::Conflict)?;
        for (n, child) in victims
            .iter()
            .take_while(|(n, _)| n.state == State::Removed)
        {
            let receipt = self
                .evacuation_status(&hex::encode(child), turn.remaining()?)
                .await?
                .removal
                .ok_or(FleetCatalogError::Unconfirmed)?;
            if receipt.node_id != hex::encode(n.node)
                || receipt.stop_id != Some(hex::encode(derive(parent, n.node, 3, 0)))
                || receipt.closure_digest.is_none()
            {
                return Err(FleetCatalogError::PayloadConflict.into());
            }
            progress.removed.push(receipt);
        }
        let i = match step {
            Step::AllRemoved => {
                if self.catalog.read(turn.remaining()?).await?.revision() != root.revision() {
                    return Err(FleetCatalogError::Conflict.into());
                }
                progress.all_removed = true;
                return Ok(progress);
            }
            Step::WaitForPlacement => return Err(FleetCatalogError::Conflict.into()),
            Step::Exclude(i) | Step::Verify(i) | Step::ReconcileStop(i) => i,
        };
        let (victim, child) = &victims[i];
        let node = hex::encode(victim.node);
        let operation = |stage| RaftFleetNodeOperation {
            catalog_id: self.catalog_id.clone(),
            operation_id: hex::encode(child),
            request_id: hex::encode(derive(
                parent,
                victim.node,
                stage,
                if stage == 3 { 0 } else { root.revision() },
            )),
            expected_revision: root.revision(),
        };
        progress.child = Some(match step {
            Step::Exclude(_) => {
                self.evacuate_node(principal, &node, operation(1), turn.remaining()?)
                    .await?
            }
            Step::Verify(_) => {
                Box::pin(self.prepare_node_removal(
                    principal,
                    &node,
                    operation(2),
                    turn.remaining()?,
                ))
                .await?
            }
            Step::ReconcileStop(_) => {
                let mut stop = operation(3);
                let stop_id = stop.request_id.clone();
                if let Some(revision) = self
                    .catalog
                    .operator_stop_revision(records::id(&stop_id)?, turn.remaining()?)
                    .await?
                {
                    stop.expected_revision = revision;
                }
                let result = self
                    .stop_evacuated_node(
                        principal,
                        &node,
                        RaftFleetNodeStop {
                            operation: stop,
                            expected_process: hex::encode(
                                victim.process.ok_or(FleetCatalogError::Conflict)?,
                            ),
                        },
                        turn.remaining()?,
                    )
                    .await?;
                if result.phase == RaftFleetEvacuationPhase::Joined {
                    self.remove_node(
                        principal,
                        &node,
                        RaftFleetNodeRemove {
                            operation: operation(4),
                            stop_id,
                        },
                        turn.remaining()?,
                    )
                    .await?
                } else {
                    result
                }
            }
            _ => return Err(FleetCatalogError::Conflict.into()),
        });
        Ok(progress)
    }
}
