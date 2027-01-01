// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Typed operator access to rooted topology and node operations. Configure
//! namespace handles and any live observer on the trusted server. Placement
//! proofs remain host-owned; capacity-granted operators explicitly attest limits.
mod automatic_partition;
pub(crate) use automatic_partition::ConfiguredPartition;
pub use automatic_partition::{
    RaftFleetAutomaticPartitionOptions, RaftFleetPartitionPlacementPolicy,
};
mod connection;
mod controller;
pub use controller::{RaftFleetController, RaftFleetRepair, RaftFleetWitness};
mod discovery;
pub use discovery::RaftFleetDiscoveryChange;
mod failure;
mod first_group;
mod hibernation;
mod inventory;
pub use inventory::{
    RaftFleetCellPage, RaftFleetCellRow, RaftFleetClassCells, RaftFleetGroupRow,
    RaftFleetGroupSample, RaftFleetInventory, RaftFleetNamespaceRow, RaftFleetNodeRow,
    RaftFleetPendingMaintenance, RaftFleetPendingPark, RaftFleetReplicaRow,
};
mod lifecycle;
mod maintenance;
pub use maintenance::*;
mod nodes;
mod partition;
mod partition_inventory;
mod partition_observation;
mod partition_selection;
mod partition_service;
mod poll_backoff;
pub use partition::{
    RaftFleetPartitionPoll, RaftFleetPartitionPressure, RaftFleetPartitionRecommendation,
    RaftFleetPartitionScheduler,
};
pub use partition_service::{
    RaftFleetPartitionExecutionPolicy, RaftFleetPartitionPlanContext, RaftFleetPartitionPlanner,
    RaftFleetPartitionService, RaftFleetPartitionServiceOptions, RaftFleetPartitionServiceStatus,
};
mod records;
mod recovery_selection;
mod recovery_sources;
mod scale_in;
pub use scale_in::RaftFleetScaleInProgress;
mod stable_recovery;
mod transition;
mod transition_admission;
mod transition_child;
mod transition_seal;
mod transition_service;
mod transition_verify;
use crate::application::consensus::RaftCells;
use crate::asyncrt::{DomainToken, ExecutionDomain};
use crate::raft::catalog::RangeDirectory;
use crate::raft::cell_groups::{CellGroupArchiveLimits, CellGroupArchivePool};
use crate::raft::fleet_catalog::{
    FleetCatalog, FleetCatalogError, FleetCursor, FleetRequestIdentity, FleetTopologyIntentRequest,
    FleetTopologyOperation, FleetTopologyPhase, FleetTopologyPolicy,
};
use cellule_logic::consensus::{NamespaceId, NodeId, ProposalId};
pub use connection::{RaftFleetConnection, RaftFleetNamespace, RaftFleetNamespaceScope};
pub use failure::{RaftFleetFailure, RaftFleetFailureCode, RaftFleetOutcome};
pub use first_group::{
    RaftFleetFirstGroupAcceptance, RaftFleetFirstGroupMutation, RaftFleetFirstGroupPlan,
    RaftFleetFirstGroupPublish, RaftFleetFirstGroupStage, RaftFleetFirstGroupStandby,
    RaftFleetFirstGroupVoter,
};
pub use hibernation::{
    RaftFleetParkPhase, RaftFleetParkRequest, RaftFleetParkStatus, RaftFleetWakeStatus,
};
pub use lifecycle::{
    RaftFleetEvacuationAcceptance, RaftFleetEvacuationDebt, RaftFleetEvacuationPhase,
    RaftFleetEvacuationProgress, RaftFleetEvacuationStatus, RaftFleetNodeCancel,
    RaftFleetNodeOperation, RaftFleetNodeRemove, RaftFleetNodeStop, RaftFleetVerificationBlocker,
    RaftFleetVerificationReason, RaftFleetVerificationStage,
};
pub use nodes::{
    RaftFleetCapacityAttestation, RaftFleetNodeAcceptance, RaftFleetNodeAction,
    RaftFleetNodeAdmission, RaftFleetNodeCapacity, RaftFleetNodeDescriptor, RaftFleetNodeState,
    RaftFleetNodeStatus, RaftFleetRegisterNode,
};
pub use records::{
    RaftFleetAcceptance, RaftFleetAutomationHold, RaftFleetAutomationReceipt,
    RaftFleetAutomationReview, RaftFleetBegin, RaftFleetCancel, RaftFleetHoldSubject,
    RaftFleetMovement, RaftFleetMovements, RaftFleetOperation, RaftFleetStatus,
};
pub use recovery_selection::RaftFleetTransitionRecoverySelection;
pub use stable_recovery::{
    RaftFleetStableRecoveryAdmission, RaftFleetStableRecoveryBasis, RaftFleetStableRecoveryRequest,
    RaftFleetStableRecoverySources,
};
use std::{sync::Arc, time::Duration};
pub use transition::{
    RaftFleetTransitionActivation, RaftFleetTransitionActivationPosition,
    RaftFleetTransitionActivationRequest, RaftFleetTransitionCancel,
    RaftFleetTransitionCancellation, RaftFleetTransitionPreparation,
    RaftFleetTransitionPrepareRequest, RaftFleetTransitionPublication,
    RaftFleetTransitionPublishRequest, RaftFleetTransitionRecoveryBasis, RaftFleetTransitionResume,
    RaftFleetTransitionResumeAcceptance, RaftFleetTransitionResumeStep,
    RaftFleetTransitionSealAuthorization, RaftFleetTransitionSealRequest,
    RaftFleetTransitionStatus,
};
pub use transition_admission::{
    RaftFleetTransitionAdmission, RaftFleetTransitionAdmissionRequest, RaftFleetTransitionBasis,
    RaftFleetTransitionChild, RaftFleetTransitionGroup, RaftFleetTransitionPartition,
};
pub use transition_service::{
    RaftFleetTransitionExecutionRequest, RaftFleetTransitionService,
    RaftFleetTransitionServiceOptions, RaftFleetTransitionServiceStatus,
};

pub use transition_child::{
    RaftFleetTransitionChildSetup, RaftFleetTransitionChildSetupRequest,
    RaftFleetTransitionChildSetupResult, RaftFleetTransitionChildStep,
};
pub use transition_seal::{
    RaftFleetTransitionSourceArchive, RaftFleetTransitionSourceCut,
    RaftFleetTransitionSourceRetirement, RaftFleetTransitionSourceSeal,
    RaftFleetTransitionSourceSealRequest,
};

pub use transition_verify::{
    RaftFleetPreparedRecoveryRange, RaftFleetTransitionArchiveVerification,
    RaftFleetVerifiedTransitionRecovery,
};

type Result<T> = std::result::Result<T, RaftFleetFailure>;

/// Management adapter, independent of HTTP and human authentication. A separate
/// explicitly started node-owned topology service executes admitted work. This
/// handle's existence says nothing about controller or node availability.
#[derive(Clone)]
pub struct RaftFleetControl {
    catalog: FleetCatalog,
    catalog_id: String,
    namespaces: Arc<[RangeDirectory]>,
    domain: DomainToken,
    node_observer: Option<RaftCells>,
    archive_pool: CellGroupArchivePool,
    transition_preparation: Option<transition::Preparation>,
    removal_verification: Option<Arc<lifecycle::verification::Verification>>,
}

impl RaftFleetControl {
    pub fn new(
        domain: &ExecutionDomain,
        catalog: FleetCatalog,
        namespaces: Vec<RangeDirectory>,
    ) -> Result<Self> {
        if namespaces.len() > 64 {
            return Err(RaftFleetFailure::invalid("too many managed namespaces"));
        }
        let domain = domain
            .services()
            .domain_token()
            .ok_or(FleetCatalogError::Closed)?;
        Self::from_domain(domain, catalog, namespaces)
    }

    pub(crate) fn from_domain(
        domain: DomainToken,
        catalog: FleetCatalog,
        namespaces: Vec<RangeDirectory>,
    ) -> Result<Self> {
        if namespaces.len() > 64 {
            return Err(RaftFleetFailure::invalid("too many managed namespaces"));
        }
        let catalog_id = hex::encode(catalog.catalog_id()?);
        Ok(Self {
            catalog,
            catalog_id,
            namespaces: namespaces.into(),
            domain,
            node_observer: None,
            archive_pool: CellGroupArchivePool::new(CellGroupArchiveLimits::default())
                .map_err(FleetCatalogError::from)?,
            transition_preparation: None,
            removal_verification: None,
        })
    }

    pub(crate) fn with_archive_pool(mut self, pool: CellGroupArchivePool) -> Self {
        self.archive_pool = pool;
        self
    }

    fn managed_namespace(&self, namespace: &str) -> Result<&RangeDirectory> {
        let id = NamespaceId::new(records::id(namespace)?)
            .map_err(|_| RaftFleetFailure::invalid("managed namespace ID"))?;
        let mut found = self
            .namespaces
            .iter()
            .filter(|directory| directory.namespace_config().namespace == id);
        let directory = found.next().ok_or_else(|| RaftFleetFailure {
            code: RaftFleetFailureCode::NotFound,
            outcome: RaftFleetOutcome::NotSubmitted,
            message: "The namespace is outside configured fleet management.".into(),
        })?;
        if found.next().is_some() {
            return Err(RaftFleetFailure::invalid(
                "duplicate configured managed namespace",
            ));
        }
        Ok(directory)
    }

    pub fn catalog_id(&self) -> &str {
        &self.catalog_id
    }

    fn check_catalog(&self, expected: &str) -> Result<()> {
        if expected != self.catalog_id {
            return Err(RaftFleetFailure {
                code: RaftFleetFailureCode::Conflict,
                outcome: RaftFleetOutcome::NotSubmitted,
                message: "The catalog generation differs from the request; it was not dispatched."
                    .into(),
            });
        }
        Ok(())
    }

    /// Catalog turns refuse rather than queue, so concurrent observers would
    /// see each other as overload. Observations are repeatable: a busy catalog
    /// is retried with backoff inside the caller's deadline.
    async fn observe<T, F>(&self, timeout: Duration, read: impl Fn(Duration) -> F) -> Result<T>
    where
        F: std::future::Future<Output = Result<T>>,
    {
        const RETRY: Duration = Duration::from_millis(5);
        const MAX_RETRY: Duration = Duration::from_millis(100);
        let turn = Turn::new(&self.domain, timeout)?;
        let mut backoff = poll_backoff::PollBackoff::default();
        let mut busy = 0;
        loop {
            let error = match read(turn.remaining()?).await {
                Err(error) if error.code == RaftFleetFailureCode::Busy => error,
                result => return result,
            };
            busy += 1;
            let wake = self
                .domain
                .mono_ms()
                .map_err(|_| FleetCatalogError::Closed)?
                .saturating_add(backoff.delay(false, busy, RETRY, MAX_RETRY).as_millis() as u64);
            if wake >= turn.deadline {
                return Err(error);
            }
            self.domain
                .sleep_until(wake)
                .map_err(|_| FleetCatalogError::Closed)?
                .await;
        }
    }

    /// Advisory observer-local discovery, independent of catalog access and Raft quorum.
    pub fn discovery(
        &self,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<crate::raft::hosting::RaftDiscoveryPage> {
        if !(1..=128).contains(&limit) || cursor.is_some_and(|c| c.len() > 160) {
            return Err(RaftFleetFailure::invalid("invalid discovery page"));
        }
        let observer = self
            .node_observer
            .as_ref()
            .ok_or_else(RaftFleetFailure::unsupported)?;
        let page = crate::raft::hosting::RaftCellsOperator::new(observer)
            .discovery(cursor, limit)
            .map_err(|_| {
                RaftFleetFailure::unavailable(
                    "Discovery cut unavailable or cursor expired. Refresh the first page.",
                )
            })?
            .ok_or_else(RaftFleetFailure::unsupported)?;
        if page.catalog_id != self.catalog_id {
            return Err(RaftFleetFailure::unavailable(
                "Discovery observer belongs to another catalog.",
            ));
        }
        Ok(page)
    }

    pub async fn status(&self, timeout: Duration) -> Result<RaftFleetStatus> {
        self.observe(timeout, |timeout| self.status_once(timeout))
            .await
    }

    async fn status_once(&self, timeout: Duration) -> Result<RaftFleetStatus> {
        let turn = Turn::new(&self.domain, timeout)?;
        let root = self.catalog.read(turn.remaining()?).await?;
        let active = self
            .catalog
            .active_topology_operation(&root, turn.remaining()?)
            .await?
            .map(|v| RaftFleetOperation::from_root(v, &self.catalog_id));
        let placement = self
            .catalog
            .placement_topology_operation(&root, turn.remaining()?)
            .await?
            .map(|v| RaftFleetOperation::from_root(v, &self.catalog_id));
        Ok(RaftFleetStatus {
            catalog_id: self.catalog_id.clone(),
            observed_revision: root.revision(),
            controller: self.local_controller(&root),
            automation_hold: root.automation_hold().map(|h| RaftFleetAutomationHold {
                hold_id: hex::encode(h.id),
                raised_revision: h.raised_revision,
                reviewed_revision: h.reviewed_revision,
                observer: hex::encode(h.observer.node),
                failures: h.failures.clone().map(|s| RaftFleetHoldSubject {
                    node: hex::encode(s.node),
                    epoch: s.epoch,
                    process: hex::encode(s.process),
                    boot: hex::encode(s.boot),
                }),
            }),
            active,
            placement,
        })
    }

    /// A review permits a controller to start fresh observation. The
    /// original receipt remains replayable after release or a new incident.
    pub async fn review_automation_hold(
        &self,
        principal: &str,
        request: RaftFleetAutomationReview,
        timeout: Duration,
    ) -> Result<RaftFleetAutomationReceipt> {
        request.validate()?;
        self.check_catalog(&request.catalog_id)?;
        let turn = Turn::new(&self.domain, timeout)?;
        let root = self.catalog.read(turn.remaining()?).await?;
        let commit = self
            .catalog
            .review_automation_hold(
                &root,
                &FleetRequestIdentity {
                    id: records::id(&request.request_id)?,
                    operation: records::id(&request.hold_id)?,
                    principal: principal.into(),
                    expected_revision: request.expected_revision,
                },
                turn.remaining()?,
            )
            .await?;
        Ok(RaftFleetAutomationReceipt {
            request,
            applied_revision: commit.applied_revision,
        })
    }

    pub async fn operation(
        &self,
        operation: &str,
        timeout: Duration,
    ) -> Result<RaftFleetOperation> {
        self.observe(timeout, |timeout| self.operation_once(operation, timeout))
            .await
    }

    async fn operation_once(
        &self,
        operation: &str,
        timeout: Duration,
    ) -> Result<RaftFleetOperation> {
        let operation = ProposalId::new(records::id(operation)?)
            .map_err(|_| RaftFleetFailure::invalid("operation ID"))?;
        let turn = Turn::new(&self.domain, timeout)?;
        let root = self.catalog.read(turn.remaining()?).await?;
        self.catalog.find_topology_operation(&root, operation, turn.remaining()?).await?.map(|v| RaftFleetOperation::from_root(v, &self.catalog_id))
            .ok_or(RaftFleetFailure { code: RaftFleetFailureCode::NotFound, outcome: RaftFleetOutcome::Unknown,
                message: "The operation is absent at this observed catalog revision; an in-flight request may still commit.".into() })
    }

    pub async fn begin(
        &self,
        principal: &str,
        request: RaftFleetBegin,
        timeout: Duration,
    ) -> Result<RaftFleetOperation> {
        let request = request.canonicalize()?;
        self.check_catalog(&request.catalog_id)?;
        let operation = records::id(&request.operation_id)?;
        let keep = request
            .keep
            .iter()
            .map(|s| NodeId::new(records::id(s)?).map_err(|_| RaftFleetFailure::invalid("node ID")))
            .collect::<Result<Vec<_>>>()?;
        // Never reject an old expected revision before the core's canonical
        // retry lookup: a lost reply may already have advanced the root.
        let turn = Turn::new(&self.domain, timeout)?;
        let root = self.catalog.read(turn.remaining()?).await?;
        self.catalog
            .begin_topology(
                &root,
                &FleetTopologyIntentRequest {
                    identity: FleetRequestIdentity {
                        id: operation,
                        operation,
                        principal: principal.into(),
                        expected_revision: request.expected_revision,
                    },
                    keep,
                    policy: request.policy,
                },
                &self.namespaces,
                turn.remaining()?,
            )
            .await
            .map(|v| RaftFleetOperation::from_root(v, &self.catalog_id))
            .map_err(Into::into)
    }

    pub async fn cancel(
        &self,
        principal: &str,
        operation: &str,
        request: RaftFleetCancel,
        timeout: Duration,
    ) -> Result<RaftFleetOperation> {
        request.validate(operation)?;
        self.check_catalog(&request.catalog_id)?;
        let turn = Turn::new(&self.domain, timeout)?;
        let root = self.catalog.read(turn.remaining()?).await?;
        self.catalog
            .cancel_topology(
                &root,
                &FleetRequestIdentity {
                    id: records::id(&request.request_id)?,
                    operation: records::id(operation)?,
                    principal: principal.into(),
                    expected_revision: request.expected_revision,
                },
                turn.remaining()?,
            )
            .await
            .map(|v| RaftFleetOperation::from_root(v, &self.catalog_id))
            .map_err(Into::into)
    }

    pub async fn movements(
        &self,
        operation: &str,
        cursor: Option<&str>,
        limit: usize,
        timeout: Duration,
    ) -> Result<RaftFleetMovements> {
        let operation_id = operation.to_string();
        let operation = ProposalId::new(records::id(operation)?)
            .map_err(|_| RaftFleetFailure::invalid("operation ID"))?;
        if !(1..=128).contains(&limit) {
            return Err(RaftFleetFailure::invalid(
                "movement page limit must be 1–128",
            ));
        }
        let cursor = cursor
            .map(FleetCursor::from_token)
            .transpose()
            .map_err(|_| RaftFleetFailure::invalid("invalid movement cursor"))?;
        let turn = Turn::new(&self.domain, timeout)?;
        let root = self.catalog.read(turn.remaining()?).await?;
        let page = self
            .catalog
            .topology_movements(&root, operation, cursor.as_ref(), limit, turn.remaining()?)
            .await?;
        let next_cursor = page
            .next
            .as_ref()
            .map(FleetCursor::to_token)
            .transpose()
            .map_err(FleetCatalogError::from)?;
        let entries = page
            .entries
            .into_iter()
            .map(|m| RaftFleetMovement {
                reservation: hex::encode(m.reservation),
                cluster: hex::encode(m.group.cluster.bytes()),
                namespace: hex::encode(m.group.namespace.bytes()),
                group: hex::encode(m.group.group.bytes()),
                incarnation: hex::encode(m.group.incarnation.bytes()),
                source: hex::encode(m.source.bytes()),
                target: hex::encode(m.target.bytes()),
                admitted_revision: m.admitted_revision,
            })
            .collect();
        Ok(RaftFleetMovements {
            catalog_id: self.catalog_id.clone(),
            operation_id,
            observed_revision: root.revision(),
            entries,
            next_cursor,
        })
    }

    /// Observe a terminal operation without mutating it. Timeout never cancels
    /// the operation; callers retain its exact ID and can resume observation.
    pub async fn wait(
        &self,
        operation: &str,
        timeout: Duration,
        interval: Duration,
    ) -> Result<RaftFleetOperation> {
        records::id(operation)?;
        if timeout.is_zero()
            || timeout > Duration::from_secs(86_400)
            || interval < Duration::from_millis(50)
            || interval > Duration::from_secs(5)
        {
            return Err(RaftFleetFailure::invalid("invalid wait bounds"));
        }
        let now = self
            .domain
            .mono_ms()
            .map_err(|_| FleetCatalogError::Closed)?;
        let deadline = now
            .checked_add(timeout.as_millis() as u64)
            .ok_or_else(|| RaftFleetFailure::invalid("wait deadline"))?;
        loop {
            let now = self
                .domain
                .mono_ms()
                .map_err(|_| FleetCatalogError::Closed)?;
            if now >= deadline {
                return Err(RaftFleetFailure {
                    code: RaftFleetFailureCode::WaitTimeout,
                    outcome: RaftFleetOutcome::Unknown,
                    message: "Observation timed out; the fleet operation remains unchanged.".into(),
                });
            }
            match self
                .operation(
                    operation,
                    Duration::from_millis((deadline - now).min(5_000)),
                )
                .await
            {
                Ok(view) if view.terminal => return Ok(view),
                Ok(_) => {}
                Err(error)
                    if matches!(
                        error.code,
                        RaftFleetFailureCode::NotFound | RaftFleetFailureCode::Busy
                    ) => {}
                Err(error) => return Err(error),
            }
            let now = self
                .domain
                .mono_ms()
                .map_err(|_| FleetCatalogError::Closed)?;
            self.domain
                .sleep_until(deadline.min(now.saturating_add(interval.as_millis() as u64)))
                .map_err(|_| FleetCatalogError::Closed)?
                .await;
        }
    }
}

// One deadline covers all reads and admission phases in an operator call.
struct Turn<'a> {
    domain: &'a DomainToken,
    deadline: u64,
}

impl<'a> Turn<'a> {
    /// Catalog deadlines refuse a longer budget too.
    const MAX: Duration = Duration::from_secs(60);

    fn new(domain: &'a DomainToken, timeout: Duration) -> Result<Self> {
        if timeout.as_millis() == 0 || timeout > Self::MAX {
            return Err(RaftFleetFailure::invalid(
                "operator timeout must be 1–60000 ms",
            ));
        }
        let now = domain.mono_ms().map_err(|_| FleetCatalogError::Closed)?;
        let deadline = now
            .checked_add(timeout.as_millis() as u64)
            .ok_or_else(|| RaftFleetFailure::invalid("operator deadline"))?;
        Ok(Self { domain, deadline })
    }

    async fn run<F: std::future::Future>(&self, future: F) -> Result<F::Output> {
        self.remaining()?;
        let timer = self
            .domain
            .sleep_until(self.deadline)
            .map_err(|_| FleetCatalogError::Closed)?;
        crate::asyncrt::select! {
            _ = timer => Err(FleetCatalogError::Unconfirmed.into()),
            result = self.domain.run(future) => result.map_err(|_| RaftFleetFailure::from(FleetCatalogError::Closed)),
        }
    }

    fn remaining(&self) -> Result<Duration> {
        let now = self
            .domain
            .mono_ms()
            .map_err(|_| FleetCatalogError::Closed)?;
        let ms = self
            .deadline
            .checked_sub(now)
            .filter(|ms| *ms > 0)
            .ok_or(FleetCatalogError::Unconfirmed)?;
        Ok(Duration::from_millis(ms))
    }
}
