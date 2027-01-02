// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Shared platform, occupancy and service fixture for automatic isolation.
use super::*;
use cellule::raft::hosting::{
    FleetBootBinding, FleetCatalog, FleetCatalogError, FleetFailureDetectionOptions,
    FleetFailureRecoveryContext, FleetFailureRecoveryOptions, FleetFailureRecoveryPlatform,
    FleetGroupArchiveVerifier, FleetIsolatedRepairContext, FleetIsolatedRepairEvidence,
    FleetIsolatedRepairInputs, FleetIsolationAttestation, FleetMovementEvidence,
    FleetMovementExecutionRequest, FleetMovementService, FleetMovementServiceOptions,
    FleetMovementServiceStatus, FleetPendingMovement, FleetResourceAttestation,
    FleetResourceBounds, FleetTopologyHistoryResources, FleetTopologyNodeResources,
    FleetTopologyPolicy, RaftCellsOperator, RaftHostObservation,
};
use cellule::raft::verification::cell_groups::RangeDirectory;
use std::{
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, AtomicUsize},
        Mutex,
    },
};

type CatalogResult<T> = std::result::Result<T, FleetCatalogError>;

struct Callback(Arc<AtomicUsize>);

impl Drop for Callback {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

pub(super) trait Joined: Send + Sync + 'static {
    fn joined(&self, boot: &FleetBootBinding) -> bool;
}

impl Joined for RaftCells {
    fn joined(&self, _: &FleetBootBinding) -> bool {
        RaftCellsOperator::new(self).is_closed()
    }
}

pub(super) struct Platform<S = RaftCells> {
    pub(super) cross_zone: bool,
    pub(super) catalog: FleetCatalog,
    pub(super) directories: Vec<RangeDirectory>,
    pub(super) boot: FleetBootBinding,
    pub(super) stopped: S,
    pub(super) hold: AtomicBool,
    pub(super) active: Arc<AtomicUsize>,
    pub(super) entered: tokio::sync::Notify,
    pub(super) contexts: Mutex<Vec<FleetFailureRecoveryContext>>,
}

impl<S: Joined> FleetFailureRecoveryPlatform for Platform<S> {
    fn require_cross_zone_witness(&self) -> bool {
        self.cross_zone
    }

    fn namespaces<'a>(
        &'a self,
        _: Duration,
    ) -> Pin<Box<dyn Future<Output = CatalogResult<Vec<RangeDirectory>>> + Send + 'a>> {
        Box::pin(async move { Ok(self.directories.clone()) })
    }

    fn isolate<'a>(
        &'a self,
        context: &'a FleetFailureRecoveryContext,
        timeout: Duration,
    ) -> Pin<Box<dyn Future<Output = CatalogResult<FleetIsolationAttestation>> + Send + 'a>> {
        Box::pin(async move {
            if context.boot() != &self.boot || !self.stopped.joined(&self.boot) {
                return Err(FleetCatalogError::Invalid(
                    "fixture isolation boot not joined",
                ));
            }
            let cut = self.catalog.read(timeout).await?;
            let admission = self
                .catalog
                .evacuation_admission(&cut, context.operation(), timeout)
                .await?;
            if admission.node().bytes() != self.boot.node {
                return Err(FleetCatalogError::Invalid(
                    "fixture isolation before exclusion",
                ));
            }
            {
                let mut contexts = self.contexts.lock().unwrap();
                if contexts.last().is_some_and(|old| old != context) {
                    return Err(FleetCatalogError::Conflict);
                }
                contexts.push(context.clone());
            }
            self.active.fetch_add(1, Ordering::AcqRel);
            let _callback = Callback(self.active.clone());
            self.entered.notify_one();
            while self.hold.load(Ordering::Acquire) {
                cellule::asyncrt::sleep(Duration::from_millis(10)).await;
            }
            Ok(FleetIsolationAttestation {
                boot: self.boot.clone(),
                evidence_digest: [92; 32],
                evidence_reference: "fixture/complete-node-joined-and-restart-disabled".into(),
            })
        })
    }
}

#[async_trait::async_trait]
pub(super) trait Resources: Sync + Send + 'static {
    fn node(&self) -> NodeId;

    async fn sample(&self, timeout: Duration) -> CatalogResult<(FleetResourceAttestation, u64)>;
}

#[async_trait::async_trait]
impl Resources for RaftCells {
    fn node(&self) -> NodeId {
        RaftCellsOperator::new(self).identity().node
    }

    async fn sample(&self, timeout: Duration) -> CatalogResult<(FleetResourceAttestation, u64)> {
        let view = RaftCellsOperator::new(self)
            .observe_node(timeout)
            .await
            .map_err(|_| FleetCatalogError::Unconfirmed)?;
        let bytes = view.node.profile.bytes_per_group;
        Ok((occupancy(view)?, bytes))
    }
}

pub(super) struct Inputs<H = RaftCells> {
    pub(super) hosts: Vec<H>,
    pub(super) directories: Vec<RangeDirectory>,
    pub(super) histories: Vec<GroupHistory>,
    pub(super) failed: FleetBootBinding,
    pub(super) calls: AtomicUsize,
    // Inject one closed planning source and one closed refresh per admitted
    // movement. Record retries by durable reservation, not by vector index.
    pub(super) closed_evidence: Option<Mutex<std::collections::BTreeMap<[u8; 16], usize>>>,
}

pub(super) fn occupancy(view: RaftHostObservation) -> CatalogResult<FleetResourceAttestation> {
    Ok(FleetResourceAttestation {
        boot: view.fleet_boot.ok_or(FleetCatalogError::Unconfirmed)?,
        profile_revision: 1,
        used: FleetResourceBounds {
            engine_slots: view.node.groups,
            durable_bytes: 1024 * 1024,
            memory_bytes: 64 * 1024 * 1024,
        },
        evidence_digest: [73; 32],
        evidence_reference: "fixture-only/automatic-group-repair-occupancy".into(),
    })
}

impl<H: Resources> FleetIsolatedRepairEvidence for Inputs<H> {
    fn refresh<'a>(
        &'a self,
        context: &'a FleetIsolatedRepairContext,
        timeout: Duration,
    ) -> Pin<Box<dyn Future<Output = CatalogResult<FleetIsolatedRepairInputs>> + Send + 'a>> {
        Box::pin(async move {
            if !self.histories.contains(&context.group) || context.failed_boot != self.failed {
                return Err(FleetCatalogError::Conflict);
            }
            let attempt = self.calls.fetch_add(1, Ordering::AcqRel);
            if self.closed_evidence.is_some() && attempt == 0 {
                return Err(FleetCatalogError::Closed);
            }
            let mut nodes = Vec::new();
            let mut bytes = 0;
            for host in &self.hosts {
                let (attestation, profile_bytes) = host.sample(timeout).await?;
                bytes = bytes.max(profile_bytes);
                nodes.push(FleetTopologyNodeResources {
                    attestation,
                    reserve: FleetResourceBounds {
                        engine_slots: 0,
                        durable_bytes: 0,
                        memory_bytes: 8 * 1024 * 1024,
                    },
                });
            }
            let bounds = FleetResourceBounds {
                engine_slots: 1,
                durable_bytes: bytes,
                memory_bytes: 8 * 1024 * 1024,
            };
            Ok(FleetIsolatedRepairInputs {
                policy: FleetTopologyPolicy {
                    revision: 1,
                    distinct_zones: false,
                    distinct_regions: false,
                    max_work: 1_000_000,
                },
                history: FleetTopologyHistoryResources {
                    group: context.group,
                    resident: bounds,
                    peak: bounds,
                },
                nodes,
                namespaces: self.directories.clone(),
            })
        })
    }
}

impl<H: Resources> FleetMovementEvidence for Inputs<H> {
    fn refresh<'a>(
        &'a self,
        movement: &'a FleetPendingMovement,
        timeout: Duration,
    ) -> Pin<Box<dyn Future<Output = CatalogResult<FleetMovementExecutionRequest>> + Send + 'a>>
    {
        Box::pin(async move {
            if let Some(attempts) = &self.closed_evidence {
                let mut attempts = attempts.lock().unwrap();
                let count = attempts.entry(movement.reservation).or_default();
                *count += 1;
                if *count == 1 {
                    return Err(FleetCatalogError::Closed);
                }
            }
            let host = self
                .hosts
                .iter()
                .find(|host| host.node() == movement.plan.replacement.node)
                .ok_or(FleetCatalogError::InventoryIncomplete)?;
            Ok(FleetMovementExecutionRequest {
                reservation: movement.reservation,
                attestation: host.sample(timeout).await?.0,
                from_s3: true,
            })
        })
    }
}

fn options() -> FleetMovementServiceOptions {
    FleetMovementServiceOptions {
        reclaim_removed_members: false,
        interval: Duration::from_millis(50),
        retry_max_interval: Duration::from_millis(500),
        turn_timeout: TIMEOUT,
    }
}

pub(super) async fn start(
    catalog: &FleetCatalog,
    observer: &RaftCells,
    inputs: &Arc<Inputs<impl Resources>>,
    platform: &Arc<impl FleetFailureRecoveryPlatform + 'static>,
    verifier: &FleetGroupArchiveVerifier,
) -> Result<FleetMovementService> {
    Ok(catalog
        .start_failure_recovery_service(
            observer.clone(),
            inputs.clone(),
            inputs.clone(),
            platform.clone(),
            options(),
            FleetFailureRecoveryOptions {
                detection: FleetFailureDetectionOptions::default(),
                archive: verifier.clone(),
            },
        )
        .await?)
}

// Avoid dumping a thousand physical boot records and key material on failure.
fn recovery_summary(mut status: FleetMovementServiceStatus) -> String {
    let detection = status.failure_detection.take().map(|d| {
        let active = d.nodes.iter().filter(|n| n.active).count();
        (
            d.observed_revision,
            d.nodes.len(),
            active,
            d.witness_failures,
        )
    });
    let repair = status.isolated_repair.as_ref().map(|r| {
        (
            r.histories_checked,
            r.blocked_histories,
            r.last_blocked_failure,
        )
    });
    let phase = status.failure_recovery.as_ref().map(|r| r.phase);
    format!("running={} rounds={} revision={:?} failure={:?} detection(revision,total,active,witnesses)={detection:?} phase={phase:?} repair(checked,blocked,failure)={repair:?} settled={} pending={}",
        status.running, status.poll_rounds, status.last_revision, status.last_round_failure, status.settled_movements, status.work.len())
}

pub(super) async fn wait(
    service: &FleetMovementService,
    ready: impl Fn(&FleetMovementServiceStatus) -> bool,
) -> Result<()> {
    // Keep the existing automatic fleet fixture's sixteen five-second round
    // envelope. Individual calls, failure grace and service turns stay bounded.
    tokio::time::timeout(TIMEOUT * 16, async {
        loop {
            let status = service.status();
            if ready(&status) {
                return Ok::<_, anyhow::Error>(());
            }
            ensure!(
                status.running,
                "failure recovery stopped: {}",
                recovery_summary(status)
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .with_context(|| {
        format!(
            "automatic group recovery deadline: {}",
            recovery_summary(service.status())
        )
    })??;
    Ok(())
}
