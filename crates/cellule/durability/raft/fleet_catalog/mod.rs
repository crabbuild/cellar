//! Bounded CAS coordination. These records never grant Raft membership or votes.
//! A retained mutation journal resolves ambiguous writes after later revisions.

mod archive_replay;
mod automation_hold;
mod revocation;
mod trust_rollout;
pub(crate) use trust_rollout::Stage as TrustStage;
pub use trust_rollout::{FleetServiceRollout, Stage as FleetIssuerStage};
mod boots;
pub use archive_replay::{FleetGroupArchiveReplayOptions, FleetGroupArchiveVerifier};
mod capacity;
mod deadline;
mod discovery_index;
mod discovery_services;
mod service_availability;
mod service_batches;
mod service_grants;
mod service_names;
pub(crate) use service_names::ServiceSelection;
mod service_observations;
pub(crate) use service_observations::SERVICE_COLLECT_MS;
mod service_reads;
pub use service_availability::{
    FleetHeartbeatPressure, FleetServiceAvailability, FleetServiceStatus,
};
pub use service_batches::{FleetHeartbeatChange, FleetHeartbeatRouting, FleetHeartbeatShard};
pub(crate) use service_reads::Comparison;
pub use service_reads::{FleetServiceReadMode, FleetServiceReadStatus};
mod service_journal;
mod service_lifecycle;
pub(crate) use discovery_services::{Binding as ServiceBinding, ServicePartition};
pub use discovery_services::{FleetServiceEndpoint, FleetServiceRegistration};
pub use service_journal::FleetServiceJournal;
mod disruption;
mod docker_isolation;
mod evacuation;
mod execution;
mod failure_recovery;
mod finalization;
mod histories;
mod imports;
mod index;
mod isolation;
mod maintenance;
mod managed_park;
mod managed_partition_cancel;
mod managed_partition_work;
pub(crate) use managed_park::{
    ManagedParkOperation, ManagedParkPermit, ManagedParkPhase, ManagedParkSettlement,
};
mod managed_transition_admission;
pub(crate) use managed_transition_admission::TransitionOperatorStep;
mod managed_source_quiescence;
mod managed_source_settlement;
mod managed_transition_capacity;
mod managed_transition_execution;
pub(crate) use managed_transition_execution::ManagedTransitionExecution;
mod managed_recovery_admission;
pub use managed_recovery_admission::FleetStableRecoveryAdmission;
pub(crate) use managed_recovery_admission::{
    ManagedRecoveryPermit, ManagedStableRecoveryObservation,
};
mod managed_recovery_fence;
pub(crate) use managed_recovery_fence::PreparedManagedRecoveryFence;
pub use managed_recovery_fence::{
    FleetFencedTransitionRecovery, FleetTransitionRecoveryFenceRequest,
};
mod managed_recovery_intent;
pub use managed_recovery_intent::{FleetTransitionRecoveryBarrier, FleetTransitionRecoveryIntent};
pub(crate) use managed_recovery_intent::{ManagedRecoveryIntentBasis, ManagedRecoveryIntentInput};
mod managed_recovery_inventory;
mod managed_recovery_quorum;
pub(crate) use managed_recovery_quorum::FleetPublishedRecoveryVoter;
pub use managed_recovery_quorum::{FleetRecoveryAttachRequest, FleetRecoverySeedQuorums};
mod managed_recovery_replacement;
mod managed_recovery_reservation;
mod managed_recovery_retirement;
pub use managed_recovery_retirement::FleetRecoveryRetirement;
mod managed_recovery_settlement;
pub use managed_recovery_replacement::FleetTransitionRecoveryReplacement;
pub use managed_recovery_reservation::FleetRecoveryRangeReservation;
pub(crate) use managed_recovery_reservation::{
    ManagedRecoverySeedAuthority, ManagedRecoverySeedSelection,
};
pub(crate) use managed_recovery_settlement::FleetManagedRecoveryCompletion;
pub use managed_recovery_settlement::FleetRecoverySettlement;
mod managed_transfer_baseline;
mod managed_transition_replay;
pub use managed_recovery_inventory::FleetRecoveryVoterLineage;
mod managed_transitions;
pub use managed_transitions::ReopenedManagedCellGroupTransition;
pub(crate) use managed_transitions::{
    ManagedTransitionPermit, ManagedTransitionRecoveryObservation, TransferVoterAdmission,
};
mod namespaces;
mod nodes;
mod partition_placement;
pub(crate) use partition_placement::PartitionPlacementRequest;
mod permits;
mod placement;
mod records;
mod reservations;
pub use reservations::{FleetNodeReservation, FleetNodeReservationPage};
mod resources;
mod retired_nodes;
mod scale_in;
mod topology_view;
pub use topology_view::{
    FleetHistoryView, FleetMemberView, FleetNamespaceView, FleetNodeView, MAX_TOPOLOGY_HISTORIES,
};

pub use capacity::{
    fleet_capacity_profile_digest, FleetCapacityAction, FleetCapacityAdmission,
    FleetCapacityAttestation, FleetCapacityAuthorization, FleetCapacityRequest,
};
pub use docker_isolation::{FleetDockerIsolation, FleetDockerResourcePolicy, FleetDockerResources};
pub use evacuation::FleetEvacuationAdmission;
pub(crate) use execution::FleetExecutionCommand;
pub(crate) use finalization::FleetRemovalAttempt;
pub use finalization::{
    FleetEvacuationArchive, FleetEvacuationCancelFence, FleetEvacuationCancelRequest,
    FleetEvacuationCancellation, FleetEvacuationCandidate, FleetEvacuationVerification,
    FleetFinalizationAdmission, FleetIsolatedRemovalAdmission, FleetIsolatedRemovalRequest,
    FleetRemovalAdmission, FleetRemovalRequest,
};
pub use histories::{
    FleetBirthAuthorization, FleetBirthReservation, FleetHistory, FleetHistoryState,
};
pub use imports::{FleetImportPhase, FleetNamespaceImport};
pub use isolation::{FleetIsolationAttestation, FleetNodeIsolation, FleetNodeIsolationRequest};
pub(crate) use maintenance::RestartServiceWork;
pub use maintenance::{
    FleetRestartAdmission, FleetRestartBirthAction, FleetRestartBirthResolution,
    FleetRestartGateAdmission, FleetRestartGateCancelRequest, FleetRestartGateRequest,
    FleetRestartHistoryProgress, FleetRestartOfflineAdmission, FleetRestartOfflineRequest,
    FleetRestartOperatorAction, FleetRestartOperatorActionAdmission,
    FleetRestartOperatorActionRequest, FleetRestartOperatorAdmission,
    FleetRestartOperatorCancelAdmission, FleetRestartOperatorCancelRequest,
    FleetRestartOperatorCancelled, FleetRestartOperatorCompleted, FleetRestartOperatorDriver,
    FleetRestartOperatorPhase, FleetRestartOperatorProgress, FleetRestartOperatorRequest,
    FleetRestartOperatorStatus, FleetRestartPendingWork, FleetRestartReadyAdmission,
    FleetRestartReadyRequest, FleetRestartRequest, FleetRestartResumeAdmission,
    FleetRestartResumeCompleteRequest, FleetRestartResumeCompletion, FleetRestartResumePhase,
    FleetRestartResumeProgress, FleetRestartResumeRequest, FleetRestartResumeVerification,
    FleetRestartReturnAdmission, FleetRestartReturnRequest, FleetRestartRuntimeCandidate,
    FleetRestartRuntimeProgress, FleetRestartService, FleetRestartServiceOptions,
    FleetRestartServiceStatus, FleetRestartSettlementBlocker, FleetRestartSettlementProgress,
    FleetRestartStopAdmission, FleetRestartStopRefreshRequest, FleetRestartStopRequest,
    FleetRestartVerification,
};
pub(crate) use maintenance::{
    RestartActionContext, RestartLeadershipCommand, ResumeLeadershipCommand,
};
pub use namespaces::{
    FleetInventory, RaftManagedArchiveProvisioning, RaftManagedFirstGroup,
    RaftManagedFirstGroupRequest,
};
pub use nodes::{
    FleetHostAuthorization, FleetNodeEligibility, FleetNodeSpec, FleetNodeState,
    FleetRequestIdentity,
};
pub(crate) use nodes::{FleetIsolatedTransportPeers, FleetTrustReader, FleetTrustSnapshot};
pub use permits::{FleetGroupAuthorization, FleetPermitAuthorization};
pub use placement::FleetReplicaSeparation;
pub(crate) use resources::MovementServiceWork;
pub use resources::{
    FleetAbortedMovementCompletion, FleetFencedMovementCompletion, FleetMovementAdmission,
    FleetMovementCompletion, FleetMovementCompletionRequest, FleetMovementRequest,
    FleetResourceAdmission, FleetResourceAttestation, FleetResourceBounds, FleetResourceRequest,
};
pub use resources::{
    FleetAutomaticRecoveryOptions, FleetAutomaticTopologyOptions, FleetAutomaticTopologyStatus,
    FleetAutomaticTopologyWait, FleetFailureDetectionOptions, FleetFailureDetectionStatus,
    FleetFailureRecoveryContext, FleetFailureRecoveryOptions, FleetFailureRecoveryPhase,
    FleetFailureRecoveryPlatform, FleetFailureRecoveryStatus, FleetIsolatedRepairContext,
    FleetIsolatedRepairEvidence, FleetIsolatedRepairInputs, FleetIsolatedRepairServiceStatus,
    FleetMovementEvidence, FleetMovementService, FleetMovementServiceEntry,
    FleetMovementServiceFailure, FleetMovementServiceOptions, FleetMovementServiceStatus,
    FleetNodeFailureStatus, FleetNodeHealth, FleetTopologyCollectionOptions, FleetTopologyEvidence,
    FleetTopologyServiceInputs, FleetTopologyServiceStatus,
};
pub use resources::{
    FleetMovementExecutionRequest, FleetMovementPhase, FleetMovementProgress, FleetPendingMovement,
    FleetPendingReservation,
};
pub use resources::{
    FleetTopologyHistoryResources, FleetTopologyNodeResources, FleetTopologyPlan,
    FleetTopologyPolicy, FleetTopologyPreview, FleetTopologyRequest, FleetTopologyVerification,
};
pub use resources::{
    FleetTopologyIntentRequest, FleetTopologyMovementEntry, FleetTopologyMovementPage,
    FleetTopologyOperation, FleetTopologyPhase,
};
pub(crate) use resources::{MovementAction, MovementCommand};

use records::{CommitRecord, Head, Pin};
pub use records::{FleetChange, FleetMutation, FleetTable};

use crate::asyncrt::{DomainToken, ExecutionDomain};
use crate::bucket::Bucket;
use cellule_logic::consensus::{ClusterId, IncarnationId};
use serde::{de::DeserializeOwned, Serialize};
use std::{fmt, future::Future, num::NonZeroU16, sync::Arc, time::Duration};
use tokio::sync::Mutex;

const ROOT_LIMIT: usize = 1024 * 1024;
const REQUEST_LIMIT: usize = 256 * 1024;
const PAGE_LIMIT: usize = 64 * 1024;
const HEAD_KIND: u8 = 40;
const REQUEST_KIND: u8 = 42;
const PIN_KIND: u8 = 43;
const COMMIT_KIND: u8 = 44;
const HISTORY_LIMIT: u64 = 65_536;
const ORDINARY_HISTORY_LIMIT: u64 = HISTORY_LIMIT - 16_384;

// Only the proof-checked recovery path may consume the reserve. Updates to
// existing records remain possible while the fleet is above the ordinary cap.
fn allocate_history(count: u64, authority: resources::Authority) -> Result<u64> {
    let limit = if authority == resources::Authority::ManagedRecoveryReservation {
        HISTORY_LIMIT
    } else {
        ORDINARY_HISTORY_LIMIT
    };
    count
        .checked_add(1)
        .filter(|n| *n <= limit)
        .ok_or(FleetCatalogError::Limit)
}

#[test]
fn only_recovery_can_consume_reserved_histories() {
    use resources::Authority::{ManagedRecoveryReservation, None};
    assert_eq!(allocate_history(49_151, None).unwrap(), 49_152);
    assert!(allocate_history(49_152, None).is_err());
    assert_eq!(
        allocate_history(65_535, ManagedRecoveryReservation).unwrap(),
        65_536
    );
    assert!(allocate_history(65_536, ManagedRecoveryReservation).is_err());
}

#[derive(Debug)]
pub enum FleetCatalogError {
    Invalid(&'static str),
    Corrupt(&'static str),
    Conflict,
    PayloadConflict,
    /// A precondition that refused the request before anything was written.
    Refused(&'static str),
    MissingRoot,
    InventoryIncomplete,
    DisruptionInProgress {
        operation: [u8; 16],
    },
    SettlementInProgress {
        admission: [u8; 16],
    },
    Limit,
    Overloaded,
    Unconfirmed,
    Closed,
    Storage(anyhow::Error),
    Observation(super::inspection::InspectionError),
    Resource(cellule_logic::raft_fleet::LedgerError),
    Topology(cellule_logic::raft_fleet::TopologyError),
}

impl From<super::catalog::CatalogError> for FleetCatalogError {
    fn from(error: super::catalog::CatalogError) -> Self {
        match error {
            super::catalog::CatalogError::Invalid(reason) => Self::Invalid(reason),
            super::catalog::CatalogError::Corrupt(reason) => Self::Corrupt(reason),
            super::catalog::CatalogError::Limit => Self::Limit,
            super::catalog::CatalogError::Storage(error) => Self::Storage(error.into()),
            super::catalog::CatalogError::FleetAuthority(error) => *error,
            _ => Self::Corrupt("index storage contract"),
        }
    }
}

impl From<crate::raft::cell_groups::CellGroupArchiveError> for FleetCatalogError {
    fn from(error: crate::raft::cell_groups::CellGroupArchiveError) -> Self {
        use crate::raft::cell_groups::CellGroupArchiveError;
        match error {
            CellGroupArchiveError::Invalid(reason) => Self::Invalid(reason),
            CellGroupArchiveError::Limit => Self::Limit,
            CellGroupArchiveError::Busy => Self::Overloaded,
            CellGroupArchiveError::Conflict => Self::Conflict,
            CellGroupArchiveError::Timeout
            | CellGroupArchiveError::Expired
            | CellGroupArchiveError::Unconfirmed => Self::Unconfirmed,
            CellGroupArchiveError::Stopped => Self::Closed,
            error => Self::Storage(error.into()),
        }
    }
}

impl fmt::Display for FleetCatalogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "fleet catalog: {self:?}")
    }
}

impl std::error::Error for FleetCatalogError {}

type Result<T> = std::result::Result<T, FleetCatalogError>;

#[derive(Clone)]
pub struct FleetCatalog {
    inner: Arc<Inner>,
}

struct Inner {
    bucket: Bucket,
    domain: DomainToken,
    prefix: String,
    cluster: [u8; 16],
    incarnation: [u8; 16],
    // One bounded turn owns the request and root. A commit can retain one table
    // index path and one journal path while preparing its immutable pages.
    // Contending callers receive backpressure rather than an unbounded queue.
    turn: Mutex<()>,
    service_batches: Option<Arc<service_batches::Writer>>,
    heartbeat_io: Arc<service_batches::HeartbeatIo>,
    // Isolated from service, endpoint and operator reads.
    managed_polls: Arc<service_observations::Queue<(Head, String)>>,
    service_reads: Arc<parking_lot::Mutex<FleetServiceReadStatus>>,
    node_claims: parking_lot::Mutex<Option<nodes::NodeClaims>>,
}

#[derive(Clone)]
pub struct FleetSnapshot {
    owner: Arc<Inner>,
    head: Head,
    token: String,
}

impl FleetSnapshot {
    /// A probe may span discovery-only commits. The control revision also
    /// catches a change followed by restoration of the original table roots.
    /// Mutations still require the exact current snapshot and its token.
    fn check_probe_successor(&self, current: &Self) -> Result<()> {
        if Arc::ptr_eq(&self.owner, &current.owner)
            && ((current.token == self.token && current.head == self.head)
                || (current.token != self.token && current.head.discovery_successor_of(&self.head)))
        {
            return Ok(());
        }
        Err(FleetCatalogError::Conflict)
    }

    pub fn revision(&self) -> u64 {
        self.head.revision
    }

    pub fn replica_separation(&self) -> FleetReplicaSeparation {
        self.head.replica_separation
    }

    /// Fleet-wide immutable count of independent Foca membership sets.
    pub fn discovery_partitions(&self) -> NonZeroU16 {
        self.head.discovery_partitions
    }

    /// Zero-based routing assignment. This also works before registration
    /// so a provisioner can check distribution. It confers no admission.
    pub fn discovery_partition(&self, node: cellule_logic::consensus::NodeId) -> u16 {
        discovery_index::partition(self.discovery_partitions(), node)
    }

    /// True while a planned offline operation holds the rooted disruption
    /// slot. This observation grants no lifecycle authority.
    pub fn disruption_held(&self) -> bool {
        self.head.disruption.is_some()
    }
}

pub use crate::raft::coordination_index::{
    IndexCursor as FleetCursor, IndexEntry as FleetEntry, IndexPage as FleetPage,
};

pub struct FleetCommit {
    pub snapshot: FleetSnapshot,
    /// The original applied revision, even when subsequent writers advanced it.
    pub applied_revision: u64,
}

impl FleetCatalog {
    /// Object-store adapter traffic for this catalog and its owned clients.
    /// Includes failed and cancelled attempts, excluding SDK-internal retries.
    pub fn object_traffic(&self) -> crate::bucket::CatalogTraffic {
        self.inner.bucket.traffic()
    }

    // A registered worker shares installed addressing and backend authority,
    // with its own bounded request turn under the owning node's domain.
    pub(crate) fn owned_client(&self, domain: DomainToken) -> Self {
        Self {
            inner: Arc::new(Inner {
                bucket: self.inner.bucket.clone(),
                heartbeat_io: self.inner.heartbeat_io.clone(),
                managed_polls: self.inner.managed_polls.clone(),
                service_reads: self.inner.service_reads.clone(),
                service_batches: self
                    .inner
                    .service_batches
                    .clone()
                    .filter(|_| domain.same_owner(&self.inner.domain)),
                domain,
                prefix: self.inner.prefix.clone(),
                cluster: self.inner.cluster,
                incarnation: self.inner.incarnation,
                turn: Mutex::new(()),
                node_claims: Default::default(),
            }),
        }
    }

    /// Immutable cluster, fleet-incarnation and addressing binding. This is a
    /// descriptive request pin, not a current-root or mutation capability.
    pub fn catalog_id(&self) -> Result<[u8; 32]> {
        Ok(self.birth_owner()?.catalog)
    }

    pub fn new(
        domain: &ExecutionDomain,
        bucket: Bucket,
        cluster: ClusterId,
        incarnation: IncarnationId,
        prefix: &str,
    ) -> Result<Self> {
        let prefix = crate::replica_storage::normalize_prefix(prefix)
            .map_err(|_| FleetCatalogError::Invalid("prefix"))?;
        if prefix.len() > 1024 {
            return Err(FleetCatalogError::Limit);
        }
        let domain = domain
            .services()
            .domain_token()
            .ok_or(FleetCatalogError::Closed)?;
        Ok(Self {
            inner: Arc::new(Inner {
                bucket: bucket.metered(domain.clone()),
                heartbeat_io: Default::default(),
                managed_polls: Arc::new(service_observations::Queue::collecting(
                    nodes::POLL_COLLECT_MS,
                )),
                service_reads: Default::default(),
                service_batches: None,
                domain,
                prefix: format!("{prefix}raft/{}/fleet/", hex::encode(cluster.bytes())),
                cluster: cluster.bytes(),
                incarnation: incarnation.bytes(),
                turn: Mutex::new(()),
                node_claims: Default::default(),
            }),
        })
    }

    /// Explicit bootstrap only. A surviving pin forbids recreating a lost root.
    pub async fn initialize(&self, timeout: Duration) -> Result<FleetSnapshot> {
        self.initialize_with_replica_separation(FleetReplicaSeparation::PhysicalHosts, timeout)
            .await
    }

    /// Bootstrap an explicitly selected failure-domain contract. Existing fleet
    /// roots must match; this operation never changes an established policy.
    pub async fn initialize_with_replica_separation(
        &self,
        separation: FleetReplicaSeparation,
        timeout: Duration,
    ) -> Result<FleetSnapshot> {
        self.initialize_with_discovery_partitions(separation, NonZeroU16::MIN, timeout)
            .await
    }

    /// Pin the Foca partition count at fleet creation. Existing fleets must
    /// match. Partition boundaries do not restrict Raft placement, verified
    /// targeted lookups, credential revocation or recovery authority.
    pub async fn initialize_with_discovery_partitions(
        &self,
        separation: FleetReplicaSeparation,
        partitions: NonZeroU16,
        timeout: Duration,
    ) -> Result<FleetSnapshot> {
        self.run(timeout, async {
            let pin = self.inner.read::<Pin>("pin", PIN_KIND, PAGE_LIMIT).await?;
            let found = self.inner.read_head().await?;
            if pin.is_some() && found.is_none() {
                return Err(FleetCatalogError::MissingRoot);
            }
            if let Some((pin, _)) = pin {
                self.inner.validate_pin(&pin)?;
                if pin.discovery_partitions != partitions {
                    return Err(FleetCatalogError::Conflict);
                }
            }
            let genesis = Head::new(
                self.inner.cluster,
                self.inner.incarnation,
                separation,
                partitions,
            );
            let head = if let Some((head, token)) = found {
                self.inner.validate_head(&head)?;
                if head.replica_separation != separation || head.discovery_partitions != partitions
                {
                    return Err(FleetCatalogError::Conflict);
                }
                (head, token)
            } else {
                let bytes = encode(HEAD_KIND, &genesis, ROOT_LIMIT)?;
                self.inner.create_exact("head", &bytes, ROOT_LIMIT).await?;
                self.inner
                    .read_head()
                    .await?
                    .ok_or(FleetCatalogError::Unconfirmed)?
            };
            if self
                .inner
                .read::<Pin>("pin", PIN_KIND, PAGE_LIMIT)
                .await?
                .is_none()
            {
                // No mutation is admitted until the genesis pin is confirmed.
                if head.0 != genesis {
                    return Err(FleetCatalogError::Corrupt("missing non-genesis pin"));
                }
                let bytes = encode(
                    PIN_KIND,
                    &self.inner.pin(separation, partitions)?,
                    PAGE_LIMIT,
                )?;
                self.inner.create_exact("pin", &bytes, PAGE_LIMIT).await?;
            }
            if head.0.discovery_partitions != partitions || head.0.replica_separation != separation
            {
                return Err(FleetCatalogError::Conflict);
            }
            self.inner.snapshot(head.0, head.1)
        })
        .await
    }

    pub async fn read(&self, timeout: Duration) -> Result<FleetSnapshot> {
        self.run(timeout, self.inner.current()).await
    }

    pub async fn get(
        &self,
        snapshot: &FleetSnapshot,
        table: FleetTable,
        key: &str,
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>> {
        self.check_snapshot(snapshot)?;
        records::validate_key(key)?;
        self.run(
            timeout,
            self.inner.lookup(snapshot.head.tables[table.slot()], key),
        )
        .await
    }

    pub async fn page(
        &self,
        snapshot: &FleetSnapshot,
        table: FleetTable,
        after: Option<&FleetCursor>,
        limit: usize,
        timeout: Duration,
    ) -> Result<FleetPage> {
        self.check_snapshot(snapshot)?;
        if !(1..=128).contains(&limit) {
            return Err(FleetCatalogError::Limit);
        }
        let index = snapshot.head.tables[table.slot()];
        if after.is_some_and(|cursor| cursor.index != index) {
            return Err(FleetCatalogError::Invalid("cursor index"));
        }
        self.run(timeout, self.inner.scan(index, after, limit))
            .await
    }

    /// Commit one exact mutation. Retry the same ID/payload after an unknown result.
    pub async fn commit(
        &self,
        snapshot: &FleetSnapshot,
        mutation: &FleetMutation,
        timeout: Duration,
    ) -> Result<FleetCommit> {
        self.check_snapshot(snapshot)?;
        mutation.validate()?;
        self.run(timeout, self.commit_inner(snapshot, mutation))
            .await
    }

    fn check_snapshot(&self, snapshot: &FleetSnapshot) -> Result<()> {
        if !Arc::ptr_eq(&self.inner, &snapshot.owner) {
            return Err(FleetCatalogError::Invalid("snapshot owner"));
        }
        Ok(())
    }

    fn run<'a, T: 'a>(
        &'a self,
        timeout: Duration,
        work: impl Future<Output = Result<T>> + 'a,
    ) -> impl Future<Output = Result<T>> + 'a {
        // Retain admitted work behind one owned pointer before constructing the
        // catalog turn. Large replay futures must not inflate the turn and each
        // caller's poll frame on the way into the object-store HTTP client.
        let work = Box::pin(work);
        async move {
            if timeout.is_zero() || timeout > Duration::from_secs(60) {
                return Err(FleetCatalogError::Invalid("timeout"));
            }
            let _turn = self
                .inner
                .turn
                .try_lock()
                .map_err(|_| FleetCatalogError::Overloaded)?;
            let deadline = self
                .inner
                .domain
                .mono_ms()
                .map_err(|_| FleetCatalogError::Closed)?
                .checked_add(timeout.as_millis() as u64)
                .ok_or(FleetCatalogError::Limit)?;
            let timer = self
                .inner
                .domain
                .sleep_until(deadline)
                .map_err(|_| FleetCatalogError::Closed)?;
            let result = crate::asyncrt::select! {
                _=timer=>Err(FleetCatalogError::Unconfirmed),
                result=work=>result,
            };
            self.inner
                .domain
                .mono_ms()
                .map_err(|_| FleetCatalogError::Closed)?;
            result
        }
    }

    async fn commit_inner(
        &self,
        snapshot: &FleetSnapshot,
        mutation: &FleetMutation,
    ) -> Result<FleetCommit> {
        Box::pin(self.commit_checked(snapshot, mutation, || Ok(()))).await
    }

    async fn commit_checked(
        &self,
        snapshot: &FleetSnapshot,
        mutation: &FleetMutation,
        check: impl FnOnce() -> Result<()>,
    ) -> Result<FleetCommit> {
        // The full root transaction contains nested S3 and index futures.
        // Keep them off the startup polling frame when a voter binds a boot.
        Box::pin(self.commit_with_disruption(
            snapshot,
            mutation,
            None,
            resources::Authority::None,
            check,
        ))
        .await
    }

    // Only owned proof paths supply terminal release or movement authority.
    // Generic mutations cannot acquire either from serialized receipt bytes.
    async fn commit_with_disruption(
        &self,
        snapshot: &FleetSnapshot,
        mutation: &FleetMutation,
        release: Option<[u8; 32]>,
        movement: resources::Authority,
        check: impl FnOnce() -> Result<()>,
    ) -> Result<FleetCommit> {
        let bytes = encode(REQUEST_KIND, mutation, REQUEST_LIMIT)?;
        let digest = hash(&bytes);
        let key = hex::encode(mutation.id);
        let current = self.inner.current().await?;
        if let Some(applied_revision) = self.inner.committed(&current.head, &key, digest).await? {
            return Ok(FleetCommit {
                snapshot: current,
                applied_revision,
            });
        }
        if current.token != snapshot.token || mutation.expected_revision != snapshot.revision() {
            return Err(FleetCatalogError::Conflict);
        }
        let hold = snapshot.check_automation_event(mutation, movement)?;
        Box::pin(self.check_managed_transition_mutation(snapshot, mutation, movement)).await?;
        self.check_park_mutation(snapshot, mutation, movement)
            .await?;
        self.check_stable_recovery_mutation(snapshot, mutation, movement)
            .await?;
        let restore =
            if movement == resources::Authority::ManagedRecoveryRetirement && release.is_some() {
                match Box::pin(self.active_disruption(snapshot)).await? {
                    Some(disruption::Disruption::Recovery(r)) => r.parent.map(|p| p.slot),
                    Some(disruption::Disruption::Transition(_)) => None,
                    _ => return Err(FleetCatalogError::Conflict),
                }
            } else {
                None
            };
        self.check_failure_recovery_mutation(snapshot, mutation, movement, restore)
            .await?;
        if snapshot.head.retirements.is_some() {
            Box::pin(self.check_retired_claims(snapshot, mutation)).await?;
        }
        self.check_isolation_mutation(snapshot, mutation, movement)
            .await?;
        self.check_restart_settlement_mutation(mutation, movement)?;
        self.check_restart_readiness_mutation(mutation, movement)?;
        self.check_restart_stop_mutation(mutation, movement)?;
        self.check_restart_return_mutation(mutation, movement)?;
        self.check_restart_resume_mutation(mutation, movement)?;
        self.check_restart_operator_mutation(mutation, movement)?;
        self.check_resource_mutation(snapshot, mutation, movement)
            .await?;
        self.check_topology_mutation(snapshot, mutation, movement)
            .await?;
        let mut next = snapshot.head.clone();
        next.automation_hold = hold;
        next.trust_rollout = Box::pin(self.check_rollout(snapshot, mutation, movement)).await?;
        Box::pin(self.apply_service_change(snapshot, &mut next, mutation, movement)).await?;
        Box::pin(self.apply_reservations(snapshot, &mut next, mutation, movement)).await?;
        next.discovery_denials =
            Box::pin(self.check_revocation(snapshot, mutation, movement)).await?;
        Box::pin(self.reserve_discovery_leaves(&mut next, mutation, movement)).await?;
        // Denied disruption requests must not reserve immutable IDs. The
        // journal replay check above still resolves already entered work.
        for change in &mutation.changes {
            if change.table == FleetTable::Policy && change.key == evacuation::SLOT_KEY {
                next.disruption = if let Some(expected) = release {
                    if next.disruption != Some(expected) {
                        return Err(FleetCatalogError::Conflict);
                    }
                    // A child retiring its last history must restore its
                    // original owner in the same head CAS. Never publish an
                    // empty slot between the two disruption owners.
                    if change.value.as_deref().map(hash) != restore {
                        return Err(FleetCatalogError::Conflict);
                    }
                    restore
                } else {
                    Some(self.next_disruption(
                        snapshot,
                        mutation,
                        next.disruption,
                        change.value.as_deref(),
                        movement,
                    )?)
                };
            }
        }
        self.inner
            .create_exact(&format!("requests/{key}"), &bytes, REQUEST_LIMIT)
            .await?;
        next.revision = next
            .revision
            .checked_add(1)
            .ok_or(FleetCatalogError::Limit)?;
        let record = CommitRecord {
            request_digest: digest,
            revision: next.revision,
        };
        let journal = self.inner.update(
            next.journal,
            &key,
            Some(encode(COMMIT_KIND, &record, PAGE_LIMIT)?),
            0,
        );
        // The journal describes the request and new revision. Its immutable
        // path does not depend on the table pages. Both paths must complete
        // before the current authority check and the one publishing CAS.
        let tables = Box::pin(self.apply_table_changes(&mut next, mutation, movement, release));
        let (tables, journal) = futures_util::future::join(tables, journal).await;
        tables?;
        next.journal = journal?;
        Box::pin(self.prepare_service_grants(&snapshot.head, &mut next, mutation, movement))
            .await?;
        next.stamp_control(&snapshot.head, movement);
        let bytes = encode(HEAD_KIND, &next, ROOT_LIMIT)?;
        check()?;
        let result = self
            .inner
            .bucket
            .put_cas(&self.inner.key("head"), bytes, Some(&snapshot.token))
            .await;
        // Always reconcile the journal, including a clean conflict caused by an
        // earlier identical submission. Never retry a CAS internally.
        let observed = self.inner.current().await?;
        if let Some(applied_revision) = self.inner.committed(&observed.head, &key, digest).await? {
            return Ok(FleetCommit {
                snapshot: observed,
                applied_revision,
            });
        }
        match result {
            Ok(None) => Err(FleetCatalogError::Conflict),
            Err(error) => Err(FleetCatalogError::Storage(error)),
            Ok(Some(_)) => Err(FleetCatalogError::Unconfirmed),
        }
    }

    async fn apply_table_changes(
        &self,
        next: &mut Head,
        mutation: &FleetMutation,
        movement: resources::Authority,
        release: Option<[u8; 32]>,
    ) -> Result<()> {
        let retiring = self.terminal_roster_release(mutation, release)?;
        for change in &mutation.changes {
            if reservations::reserved(change) || discovery_services::reserved(change) {
                // Published exclusively through the rooted partition index.
                continue;
            }
            if change.table == FleetTable::Nodes {
                Box::pin(self.update_roster(next, change, retiring.as_ref())).await?;
            }
            if change.table == FleetTable::Operations
                && change.key.starts_with(discovery_index::PREFIX)
            {
                if movement != resources::Authority::Discovery {
                    return Err(FleetCatalogError::Invalid("reserved discovery key"));
                }
                discovery_index::apply_floor(next, change)?;
                next.discovery = self
                    .inner
                    .update(next.discovery, &change.key, change.value.clone(), 0)
                    .await?;
                continue;
            }
            let slot = change.table.slot();
            if change.table == FleetTable::Policy && change.key == namespaces::KEY {
                next.namespace_count = namespaces::next_namespace_count(
                    next.namespace_count,
                    change.value.as_deref(),
                )?;
            }
            if change.table == FleetTable::Histories {
                let existed = self
                    .inner
                    .lookup(next.tables[slot], &change.key)
                    .await?
                    .is_some();
                next.history_count = match (existed, change.value.is_some()) {
                    (false, true) => allocate_history(next.history_count, movement)?,
                    (true, false) => next
                        .history_count
                        .checked_sub(1)
                        .ok_or(FleetCatalogError::Corrupt("history count"))?,
                    _ => next.history_count,
                };
                if next.history_count > HISTORY_LIMIT {
                    return Err(FleetCatalogError::Limit);
                }
            }
            next.tables[slot] = self
                .inner
                .update(next.tables[slot], &change.key, change.value.clone(), 0)
                .await?;
        }
        Ok(())
    }
}

impl Inner {
    fn key(&self, tail: &str) -> String {
        format!("{}{tail}", self.prefix)
    }

    fn pin(&self, separation: FleetReplicaSeparation, partitions: NonZeroU16) -> Result<Pin> {
        Ok(Pin {
            cluster: self.cluster,
            incarnation: self.incarnation,
            initial_replica_separation: separation,
            discovery_partitions: partitions,
            genesis: hash(&encode(
                HEAD_KIND,
                &Head::new(self.cluster, self.incarnation, separation, partitions),
                ROOT_LIMIT,
            )?),
        })
    }

    fn validate_pin(&self, pin: &Pin) -> Result<()> {
        if pin != &self.pin(pin.initial_replica_separation, pin.discovery_partitions)? {
            return Err(FleetCatalogError::Corrupt("fleet pin"));
        }
        Ok(())
    }

    fn validate_head(&self, head: &Head) -> Result<()> {
        if let Some(policy) = &head.trust_rollout {
            policy.validate()?;
        }
        if let Some(hold) = &head.automation_hold {
            hold.validate(head.revision)?;
        }
        if head.cluster != self.cluster
            || head.incarnation != self.incarnation
            || head.protocol_digest != crate::application::consensus::protocol::protocol_identity()
            || head.revision == 0
            || head.control_revision == 0
            || head.control_revision > head.revision
            || head.services == Some([0; 32])
            || head.service_grants == Some([0; 16])
            || head.service_names == Some([0; 32])
            || (head.services.is_none() && head.service_names.is_some())
            || head.services.is_some() != (head.service_count != 0)
            || u64::from(head.service_count) > head.reservation_count
            || head.services.is_some() && head.discovery_pins.is_none()
            || head
                .trust_rollout
                .as_ref()
                .is_some_and(|r| r.validate_services(head.service_count).is_err())
            || head.reservations == Some([0; 32])
            || head.reservations.is_some() != (head.reservation_count > 0)
            || head.reservation_count >= head.revision
            || head.discovery_pins == Some([0; 32])
            || head.discovery.is_some() && head.discovery_pins.is_none()
            || (head.control_revision < head.revision
                && ((head.discovery.is_none() && head.services.is_none())
                    || head.journal.is_none()))
            || head.retirements.as_ref().is_some_and(|r| {
                r.claims == [0; 32]
                    || head.tables[FleetTable::Nodes.slot()].is_none()
                    || r.roster == head.tables[FleetTable::Nodes.slot()]
            })
            || head.format != 1
            || head.history_count > HISTORY_LIMIT
            || head.namespace_count > 64
            || head.tables[FleetTable::Policy.slot()].is_none() && head.namespace_count != 0
            || head.tables[FleetTable::Histories.slot()].is_none() && head.history_count != 0
            || head.tables[FleetTable::Policy.slot()].is_none() && head.disruption.is_some()
        {
            return Err(FleetCatalogError::Corrupt("fleet identity/revision"));
        }
        Ok(())
    }

    fn snapshot(self: &Arc<Self>, head: Head, token: String) -> Result<FleetSnapshot> {
        self.validate_head(&head)?;
        Ok(FleetSnapshot {
            owner: self.clone(),
            head,
            token,
        })
    }

    async fn read<T: DeserializeOwned + Serialize>(
        &self,
        tail: &str,
        kind: u8,
        limit: usize,
    ) -> Result<Option<(T, String)>> {
        let value = self
            .bucket
            .get_bounded(&self.key(tail), limit)
            .await
            .map_err(FleetCatalogError::Storage)?;
        value
            .map(|(bytes, token)| Ok((decode(kind, &bytes, limit)?, token)))
            .transpose()
    }

    async fn read_head(&self) -> Result<Option<(Head, String)>> {
        self.read("head", HEAD_KIND, ROOT_LIMIT).await
    }

    async fn current(self: &Arc<Self>) -> Result<FleetSnapshot> {
        let (pin, _) = self
            .read::<Pin>("pin", PIN_KIND, PAGE_LIMIT)
            .await?
            .ok_or(FleetCatalogError::MissingRoot)?;
        self.validate_pin(&pin)?;
        let (head, token) = self
            .read_head()
            .await?
            .ok_or(FleetCatalogError::MissingRoot)?;
        if head.discovery_partitions != pin.discovery_partitions {
            return Err(FleetCatalogError::Corrupt("discovery partition policy"));
        }
        self.snapshot(head, token)
    }

    async fn create_exact(&self, tail: &str, bytes: &[u8], limit: usize) -> Result<()> {
        let key = self.key(tail);
        let put = self.bucket.put_cas(&key, bytes.to_vec(), None).await;
        match self
            .bucket
            .get_bounded(&key, limit)
            .await
            .map_err(FleetCatalogError::Storage)?
        {
            Some((actual, _)) if actual.as_ref() == bytes => Ok(()),
            Some(_) => Err(FleetCatalogError::PayloadConflict),
            None => match put {
                Err(error) => Err(FleetCatalogError::Storage(error)),
                _ => Err(FleetCatalogError::Unconfirmed),
            },
        }
    }

    async fn committed(&self, head: &Head, key: &str, digest: [u8; 32]) -> Result<Option<u64>> {
        let Some(bytes) = self.lookup(head.journal, key).await? else {
            return Ok(None);
        };
        let record: CommitRecord = decode(COMMIT_KIND, &bytes, PAGE_LIMIT)?;
        if record.request_digest != digest {
            return Err(FleetCatalogError::PayloadConflict);
        }
        if record.revision <= 1 || record.revision > head.revision {
            return Err(FleetCatalogError::Corrupt("journal revision"));
        }
        Ok(Some(record.revision))
    }
}

fn encode(kind: u8, value: &impl Serialize, limit: usize) -> Result<Vec<u8>> {
    super::catalog_wire::encode(kind, value, limit).map_err(convert)
}

fn decode<T: DeserializeOwned + Serialize>(kind: u8, bytes: &[u8], limit: usize) -> Result<T> {
    super::catalog_wire::decode(kind, bytes, limit).map_err(convert)
}

fn convert(error: super::catalog::CatalogError) -> FleetCatalogError {
    match error {
        super::catalog::CatalogError::Limit => FleetCatalogError::Limit,
        _ => FleetCatalogError::Corrupt("fleet record encoding"),
    }
}

fn hash(bytes: &[u8]) -> [u8; 32] {
    super::catalog_wire::digest(bytes)
}

pub(crate) use resources::ConfiguredAutomaticTopology;
