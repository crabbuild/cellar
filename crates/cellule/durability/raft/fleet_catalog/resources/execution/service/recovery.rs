// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Durable failure exclusion precedes a retryable trusted platform effect.
use super::*;
use crate::raft::catalog::RangeDirectory;
use crate::raft::fleet_catalog::deadline::Deadline;
use crate::raft::fleet_catalog::disruption::Disruption;
use crate::raft::fleet_stop::BootBinding;
use cellule_logic::consensus::{NodeId, ProposalId};
use sha2::{Digest, Sha256};

/// Rooted permanent isolation intent, recovered from the operation journal.
/// This is not evidence that the boot is stopped or permission to delete data.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FleetFailureRecoveryContext {
    operation: ProposalId,
    boot: BootBinding,
}

impl FleetFailureRecoveryContext {
    pub fn operation(&self) -> ProposalId {
        self.operation
    }

    pub fn boot(&self) -> &BootBinding {
        &self.boot
    }
}

/// Trusted deployment integration for automatic failure recovery. Installation
/// explicitly authorizes irreversible isolation of detected failed boots.
/// Futures are deadline-bound and dropped on shutdown; external effects may
/// still complete. Reconcile retries by the same operation and exact boot,
/// including after controller loss. Never target a node name's replacement.
/// A successful response must be stable and prove the process and every worker
/// stopped, with restart prevented. Retain the volume, engine and resources.
/// Network failure, missing container discovery and timeouts are not proof.
pub trait FleetFailureRecoveryPlatform: Send + Sync {
    /// Require a second active host in another zone to confirm direct
    /// failure for at least 30 seconds. Mandatory above 64 enrollments.
    fn require_cross_zone_witness(&self) -> bool {
        false
    }

    /// Complete managed namespace handles; the catalog independently checks
    /// rooted coverage before admitting exclusion and at terminal removal.
    /// Called throughout verification; this callback performs no platform mutation.
    fn namespaces<'a>(
        &'a self,
        timeout: Duration,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<RangeDirectory>>> + Send + 'a>>;

    fn isolate<'a>(
        &'a self,
        context: &'a FleetFailureRecoveryContext,
        timeout: Duration,
    ) -> Pin<Box<dyn Future<Output = Result<FleetIsolationAttestation>> + Send + 'a>>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FleetFailureRecoveryPhase {
    IsolationPending,
    Repairing,
    VerifyingFinalization,
    VerifyingRemoval,
    Removed,
}

/// Local diagnostics. Only Removed follows a journal-confirmed terminal
/// receipt; no phase authorizes storage reclamation or grants a health lease.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FleetFailureRecoveryStatus {
    pub context: FleetFailureRecoveryContext,
    pub phase: FleetFailureRecoveryPhase,
    pub verified_histories: u64,
    pub total_histories: u64,
    pub removed_revision: Option<u64>,
}

pub(super) struct Target {
    pub context: FleetFailureRecoveryContext,
    pub isolation: Option<ProposalId>,
    pub finalizing: bool,
}

pub(super) struct Recovery {
    origin: Option<BootBinding>,
    pending_hold: Option<[BootBinding; 2]>,
    last_overlap_check: Option<u64>,
    pub detection: super::detection::Detection,
    platform: Arc<dyn FleetFailureRecoveryPlatform>,
    evidence: Arc<dyn FleetIsolatedRepairEvidence>,
    repair: Option<(ProposalId, super::isolated::IsolatedRepairService)>,
    removal: super::removal::Removal,
    last: Option<FleetFailureRecoveryContext>,
}

impl Recovery {
    pub fn new(
        platform: Arc<dyn FleetFailureRecoveryPlatform>,
        evidence: Arc<dyn FleetIsolatedRepairEvidence>,
        options: FleetFailureRecoveryOptions,
    ) -> Self {
        Self {
            origin: None,
            pending_hold: None,
            last_overlap_check: None,
            detection: super::detection::Detection::new(options.detection.clone()),
            removal: super::removal::Removal::new(options, platform.clone()),
            last: None,
            platform,
            evidence,
            repair: None,
        }
    }

    pub(super) fn admit_origin(&mut self, host: &FleetHostAuthorization) -> Result<()> {
        if !host.state().permits_admitted_movement() {
            return Err(FleetCatalogError::Conflict);
        }
        self.origin = Some(host.boot_binding()?);
        self.detection.set_origin(host.node());
        Ok(())
    }

    // Preserve an observation across a losing CAS or ambiguous response.
    // Only a rooted hold or a checked release supersedes this local barrier.
    async fn reconcile_hold(
        &mut self,
        catalog: &FleetCatalog,
        cut: &FleetSnapshot,
        isolated: Option<&BootBinding>,
        deadline: &Deadline<'_>,
    ) -> Result<bool> {
        let now = catalog.resource_now()?;
        let origin = self.origin.as_ref().ok_or(FleetCatalogError::Closed)?;
        let hold = cut.automation_hold();
        if hold.is_some_and(|h| h.reviewed_revision.is_none()) {
            self.pending_hold = None;
            return Ok(true);
        }
        if let Some(failures) = self.detection.overlap(now, isolated) {
            self.pending_hold = Some(failures);
        }
        if let Some([a, b]) = &self.pending_hold {
            let current = catalog.read(deadline.remaining()?).await?;
            cut.check_probe_successor(&current)?;
            catalog
                .hold_automation(&current, origin, [a, b], deadline.remaining()?)
                .await?;
            self.pending_hold = None;
            return Ok(true);
        }
        if let Some(review) = self.detection.clean_review(now) {
            if hold.is_some_and(|h| h.reviewed_revision == Some(review)) {
                let current = catalog.read(deadline.remaining()?).await?;
                cut.check_probe_successor(&current)?;
                catalog
                    .clear_automation_hold(&current, origin, review, deadline.remaining()?, || {
                        if self.detection.clean_review(catalog.resource_now()?) == Some(review) {
                            Ok(())
                        } else {
                            Err(FleetCatalogError::Unconfirmed)
                        }
                    })
                    .await?;
            }
        }
        Ok(hold.is_some())
    }

    /// Use a fraction of the turn to keep inspecting the other boots while
    /// an existing disruption owns the slot. Its receipts always take priority.
    pub(super) async fn check_overlap(
        &mut self,
        catalog: &FleetCatalog,
        observer: &RaftCells,
        cut: &FleetSnapshot,
        deadline: &Deadline<'_>,
    ) -> Result<()> {
        let now = catalog.resource_now()?;
        if self
            .last_overlap_check
            .is_some_and(|last| now.saturating_sub(last) < 1000)
        {
            return Ok(());
        }
        self.last_overlap_check = Some(now);
        let Some(origin) = &self.origin else {
            return Ok(());
        };
        let isolated = catalog
            .run(deadline.remaining()?, async {
                let node = NodeId::new(origin.node).map_err(|_| FleetCatalogError::Closed)?;
                let host = catalog.host_from(cut, node).await?;
                if host.boot_binding()? != *origin || host.state() != FleetNodeState::Active {
                    return Err(FleetCatalogError::Conflict);
                }
                Ok(match catalog.active_disruption(cut).await? {
                    Some(Disruption::Evacuation(record)) => record.failure_boot().cloned(),
                    _ => None,
                })
            })
            .await?;
        self.detection
            .round(catalog, observer, cut, deadline)
            .await?;
        // A platform callback can consume the entire remaining turn. Confirm
        // a second loss within the same reserved budget before its sample
        // expires. This can only pause work, never authorize an isolation.
        if let Some(boot) = &isolated {
            let now = catalog.resource_now()?;
            if self.detection.overlap(now, Some(boot)).is_none()
                && self.detection.needs_confirmation(now, boot)
                && cut
                    .automation_hold()
                    .is_none_or(|h| h.reviewed_revision.is_some())
            {
                self.detection
                    .round(catalog, observer, cut, deadline)
                    .await?;
            }
        }
        self.reconcile_hold(catalog, cut, isolated.as_ref(), deadline)
            .await?;
        Ok(())
    }

    async fn reconcile_completed(
        &mut self,
        catalog: &FleetCatalog,
        cut: &FleetSnapshot,
        deadline: &Deadline<'_>,
        status: &watch::Sender<FleetMovementServiceStatus>,
    ) -> Result<()> {
        let Some(context) = &self.last else {
            return Ok(());
        };
        let Some(receipt) = catalog
            .isolated_removal_receipt(cut, context.operation, deadline.remaining()?)
            .await?
        else {
            return Ok(());
        };
        if receipt.node() != context.boot.node {
            return Err(FleetCatalogError::Conflict);
        }
        status.send_modify(|s| {
            if let Some(r) = &mut s.failure_recovery {
                r.phase = FleetFailureRecoveryPhase::Removed;
                r.removed_revision = Some(receipt.applied_revision());
            }
        });
        // The immutable committed receipt is settled. Do not reread it on
        // every idle detection round or retain its runtime proof workspace.
        self.last = None;
        self.repair = None;
        self.removal.clear();
        Ok(())
    }

    pub fn pass_delay(&self, options: &FleetMovementServiceOptions) -> Option<Duration> {
        self.repair
            .as_ref()
            .and_then(|(_, r)| r.pass_delay(options))
    }

    pub fn round<'a>(
        &'a mut self,
        catalog: &'a FleetCatalog,
        observer: &'a RaftCells,
        cut: &'a FleetSnapshot,
        options: &'a FleetMovementServiceOptions,
        deadline: &'a Deadline<'_>,
        status: &'a watch::Sender<FleetMovementServiceStatus>,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        // The complete replay/removal turn must not inflate every enclosing
        // service poll frame. Keep one owned turn under the existing service
        // admission and original deadline; cancellation drops it before join.
        Box::pin(async move {
            let active = catalog
                .run(deadline.remaining()?, async {
                    cut.check_probe_successor(&catalog.inner.current().await?)?;
                    let origin = self.origin.as_ref().ok_or(FleetCatalogError::Closed)?;
                    let node = NodeId::new(origin.node)
                        .map_err(|_| FleetCatalogError::Corrupt("recovery origin"))?;
                    let host = catalog.host_from(cut, node).await?;
                    if host.boot_binding()? != *origin || !host.state().permits_admitted_movement()
                    {
                        return Err(FleetCatalogError::Conflict);
                    }
                    let Some(disruption) = catalog.active_disruption(cut).await? else {
                        if host.state() != FleetNodeState::Active {
                            return Err(FleetCatalogError::Conflict);
                        }
                        return Ok(None);
                    };
                    let operation = disruption.operation();
                    let Disruption::Evacuation(record) = disruption else {
                        return Err(FleetCatalogError::DisruptionInProgress { operation });
                    };
                    let boot = record
                        .failure_boot()
                        .cloned()
                        .ok_or(FleetCatalogError::DisruptionInProgress { operation })?;
                    let operation = ProposalId::new(operation)
                        .map_err(|_| FleetCatalogError::Corrupt("failure operation"))?;
                    let node = NodeId::new(boot.node)
                        .map_err(|_| FleetCatalogError::Corrupt("failure node"))?;
                    let host = catalog.host_from_record(cut, node).await?;
                    if host.record.operation() != Some(operation.bytes()) {
                        return Err(FleetCatalogError::Conflict);
                    }
                    let finalizing = match host.state() {
                        FleetNodeState::Draining => {
                            catalog.checked_active_evacuation(cut, operation).await?;
                            false
                        }
                        FleetNodeState::Finalizing => true,
                        _ => return Err(FleetCatalogError::Conflict),
                    };
                    if host.record.boot_binding(catalog.birth_owner()?.catalog)? != boot {
                        return Err(FleetCatalogError::Conflict);
                    }
                    let isolation = host
                        .record
                        .isolation
                        .map(ProposalId::new)
                        .transpose()
                        .map_err(|_| FleetCatalogError::Corrupt("failure isolation"))?;
                    if isolation.is_some() {
                        catalog.confirm_node_isolation(cut, &host.record).await?;
                    }
                    if finalizing && isolation.is_none() {
                        return Err(FleetCatalogError::Conflict);
                    }
                    Ok(Some(Target {
                        context: FleetFailureRecoveryContext { operation, boot },
                        isolation,
                        finalizing,
                    }))
                })
                .await;
            if matches!(&active, Err(FleetCatalogError::DisruptionInProgress { .. })) {
                // A different operation may claim the slot after our terminal CAS
                // committed but before its acknowledgement was reconciled.
                self.reconcile_completed(catalog, cut, deadline, status)
                    .await?;
            }
            let Some(target) = active? else {
                self.repair = None;
                self.removal.clear();
                self.reconcile_completed(catalog, cut, deadline, status)
                    .await?;
                self.detection
                    .round(catalog, observer, cut, deadline)
                    .await?;
                if Box::pin(self.reconcile_hold(catalog, cut, None, deadline)).await? {
                    self.detection.witness.reset();
                    return Ok(());
                }
                let now = catalog
                    .inner
                    .domain
                    .mono_ms()
                    .map_err(|_| FleetCatalogError::Closed)?;
                let view = self.detection.view(now);
                let mut suspects = view.nodes.iter().filter(|n| {
                    n.active
                        && matches!(
                            n.health,
                            FleetNodeHealth::Suspect | FleetNodeHealth::Unavailable
                        )
                });
                let Some(failed) = suspects.next() else {
                    self.detection.witness.reset();
                    return Ok(());
                };
                if view.correlated_hold_ms > 0
                    || suspects.next().is_some()
                    || failed.health != FleetNodeHealth::Unavailable
                    || failed.consecutive_failures < 3
                {
                    self.detection.witness.reset();
                    return Ok(());
                }
                let count = self.detection.enrollment_count;
                super::isolated::IsolatedRepairService::preflight(observer, count)?;
                if (count > 64 || self.platform.require_cross_zone_witness())
                    && !Box::pin(
                        self.detection
                            .witness
                            .confirmed(catalog, observer, &view, failed, deadline),
                    )
                    .await?
                {
                    return Ok(());
                }
                let expires_at = now
                    .checked_add(
                        5000u64
                            .checked_sub(
                                failed.sample_age_ms.ok_or(FleetCatalogError::Unconfirmed)?,
                            )
                            .ok_or(FleetCatalogError::Unconfirmed)?,
                    )
                    .ok_or(FleetCatalogError::Limit)?;
                let namespaces = self.platform.namespaces(deadline.remaining()?).await?;
                // Discovery may have advanced during direct witness and
                // inventory reads. Construct the first request at the fresh
                // head without extending evidence age or retrying a mutation.
                let current = catalog.read(deadline.remaining()?).await?;
                cut.check_probe_successor(&current)?;
                let cut = &current;
                let operation = identity(b"operation", &failed.boot, cut.revision())?;
                let request = FleetRequestIdentity {
                    id: identity(b"exclusion", &failed.boot, cut.revision())?,
                    operation,
                    principal: "fleet-failure-recovery".into(),
                    expected_revision: cut.revision(),
                };
                catalog
                    .begin_failure_evacuation(
                        cut,
                        &request,
                        (failed.boot.clone(), expires_at),
                        &namespaces,
                        deadline.remaining()?,
                    )
                    .await?;
                // Do not dispatch an external effect in the admission turn. The
                // next turn must recover and authenticate the durable intent.
                return Ok(());
            };
            let context = &target.context;
            if self.last.as_ref() != Some(context) {
                self.removal.clear();
                self.repair = None;
                self.last = Some(context.clone());
                status.send_modify(|s| s.isolated_repair = None);
            }
            status.send_modify(|s| {
                if s.failure_recovery
                    .as_ref()
                    .is_none_or(|r| r.context != *context)
                {
                    s.failure_recovery = Some(FleetFailureRecoveryStatus {
                        context: context.clone(),
                        phase: FleetFailureRecoveryPhase::IsolationPending,
                        verified_histories: 0,
                        total_histories: 0,
                        removed_revision: None,
                    });
                }
                if target.isolation.is_some() {
                    if let Some(r) = &mut s.failure_recovery {
                        if r.phase == FleetFailureRecoveryPhase::IsolationPending {
                            r.phase = FleetFailureRecoveryPhase::Repairing;
                        }
                    }
                }
            });
            if target.isolation.is_none() {
                let attestation = self
                    .platform
                    .isolate(context, deadline.remaining()?)
                    .await?;
                if attestation.boot != context.boot {
                    return Err(FleetCatalogError::Invalid("platform isolation boot"));
                }
                let request = FleetNodeIsolationRequest {
                    identity: FleetRequestIdentity {
                        id: identity(b"isolation", &context.boot, cut.revision())?,
                        operation: context.operation.bytes(),
                        principal: "fleet-failure-recovery".into(),
                        expected_revision: cut.revision(),
                    },
                    attestation,
                };
                catalog
                    .attest_node_isolation(cut, &request, deadline.remaining()?)
                    .await?;
                return Ok(());
            }
            if target.finalizing {
                // The durable finalization record is revalidated by preparation;
                // the Draining-only repair admission must not gate this phase.
                return self
                    .removal
                    .round(catalog, observer, cut, &target, deadline, status)
                    .await;
            }
            if self
                .repair
                .as_ref()
                .is_none_or(|(operation, _)| *operation != context.operation)
            {
                self.repair = Some((
                    context.operation,
                    super::isolated::IsolatedRepairService::new(
                        context.operation,
                        self.evidence.clone(),
                    ),
                ));
            }
            if let Some((_, repair)) = &mut self.repair {
                repair
                    .round(catalog, observer, cut, options, deadline, status)
                    .await?;
            }
            let ready = status.borrow().isolated_repair.as_ref().is_some_and(|r| {
                r.operation == context.operation
                    && r.inventory_exhausted
                    && r.blocked_histories == 0
            });
            if ready {
                self.removal
                    .round(catalog, observer, cut, &target, deadline, status)
                    .await?;
            }
            Ok(())
        })
    }
}

fn identity(phase: &[u8], boot: &BootBinding, revision: u64) -> Result<[u8; 16]> {
    let mut hash = Sha256::new();
    hash.update(b"cellule-failure-recovery-1");
    hash.update(phase);
    hash.update(revision.to_be_bytes());
    hash.update(
        serde_json::to_vec(boot)
            .map_err(|_| FleetCatalogError::Invalid("failure boot encoding"))?,
    );
    let bytes: [u8; 32] = hash.finalize().into();
    let id: [u8; 16] = bytes[..16]
        .try_into()
        .map_err(|_| FleetCatalogError::Invalid("failure identity"))?;
    ProposalId::new(id).map_err(|_| FleetCatalogError::Invalid("failure identity"))?;
    Ok(id)
}
