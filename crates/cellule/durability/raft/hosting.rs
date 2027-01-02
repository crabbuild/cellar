// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Contracts for hosting and operating Raft cell groups.
//!
//! Node and cell-group host options, catalogs, fleet services, inspection,
//! membership and transport live here, outside the application SDK.
//! Applications use [`crate::sdk`].
//!
//! [`NodeRaft`] starts the Raft cell host of an embedded [`Node`](crate::sdk::Node)
//! and submits its fleet stop requests. [`HostRaft`] installs the Raft cell host
//! in a compiled application's [`Host`](crate::sdk::Host).
//! [`RaftCellsOperator`] operates a running cell host; applications take cell
//! handles from [`RaftCells`](crate::sdk::consensus::RaftCells).

pub use crate::application::consensus::archive_status::{
    ArchiveFailure, ArchiveReadiness, ArchiveStatus,
};
pub use crate::application::consensus::group_client::{
    CellGroupCollectionFailure, CellGroupCollectionUsage, CellGroupControlError,
    CellGroupControlServiceUsage, CellGroupImageUsage, CellGroupResourceUsage,
    CellGroupStartupError, LearnerActivation, RaftCellsOperator, RaftCloseError, RaftGroupHandle,
    UnmanagedReplacementPreflight,
};
pub use crate::application::consensus::group_protocol::GroupEntryLimits;
pub use crate::application::consensus::performance::{
    RaftDurationBucket, RaftOperationPerformance, RaftPerformanceCounter, RaftPerformanceSnapshot,
};
pub use crate::application::consensus::protocol::{
    CellUpdate, EnvelopeLimits, ImageCommitment, LtxImage, LtxUpdate, ProtocolError,
};
pub use crate::application::consensus::readiness::{RaftQueryReadiness, RaftReplicaRole};
pub use crate::application::consensus::resources::{
    RaftBudgetUsage, RaftConnectionReservations, RaftControllerResources, RaftExtentUsage,
    RaftGroupResources, RaftImageUsage, RaftQueryPinUsage, RaftResourceUsage, RaftSqlUsage,
    RaftTransportBanks, RaftTransportResources,
};
pub use crate::daemon::{HostRaft, NativeRaftCells, NativeRaftNode};
#[cfg(not(cellule_internal_tests))]
pub use crate::daemon::{NodeRaft, NodeRaftConfig, NodeRaftListeners, NodeRaftService};
pub use crate::raft::archive::{ArchiveLimits, ArchiveReference};
pub use crate::raft::catalog::{
    BirthDisposition, BirthProposal, Catalog, CatalogError, CatalogOptions, DisasterFenceAuthority,
    DisasterFenceRequest, DisasterRecoveryRequest, InitialMember, ManagedRecoverySeedQuorum,
    ManagedRecoveryVoterSeed,
};
pub use crate::raft::cell_groups::{
    CellGroupArchiveControlError, CellGroupArchiveLimits, CellGroupArchivePool,
    CellGroupArchiveStatus, CellGroupArchiveTailLimits, CellGroupArchiveTailPool,
    CellGroupArchiveUploadLimits, CellGroupBirthSpec, CellGroupCheckpointLimits,
    CellGroupCheckpointPolicy, CellGroupControllerError, CellGroupControllerLimits,
    CellGroupDisasterFenceRequest, CellGroupHostLimits, CellGroupObservation,
    CellGroupPartitionCell, CellGroupPartitionContext, CellGroupPartitionObservation,
    CellGroupPartitionWriter, CellGroupPayloadLimits, CellGroupPayloadUsage,
    CellGroupPermanentFenceAuthority, CellGroupProposal, CellGroupProvisionLimits,
    CellGroupQuorumMembership, CellGroupRecoveryLimits, CellGroupRecoveryPool,
    CellGroupSealOutcome, CellGroupSourceRetirement, CellGroupSourceRetirementAck,
    CellGroupTransferActivation, CellGroupTransferActivationAck, CellGroupTransferArchive,
    CellGroupTransitionSource, CellGroupWorkload, CellSqlLimits, DirectoryLimits,
    DirectoryPublication, GroupSourceSeal, InstalledTransferVoter, ManifestLimits,
    TransferChildQuorum, TransferInstallQuorum, VerifiedCellGroupTransitionSources,
};
pub use crate::raft::completion::{
    LeadershipTransfer, MemberProgress, ReplicationStatus, RuntimeError,
};
pub use crate::raft::disaster::S3DisasterRecovery;
pub use crate::raft::discovery::{
    FleetDiscoveryListener, FleetHeartbeatCredentials, FleetHeartbeatHandoff, FleetHeartbeatRoute,
    FleetNamedService, FleetServiceApplication, FleetServiceBoot, FleetServiceConnection,
    FleetServiceCredentials, FleetServiceDialError, FleetServiceEnrollment, FleetServiceInstances,
    FleetServiceIssue, FleetServiceMaterial, FleetServiceName, FleetServiceRelayTraffic,
    FleetServiceResolver, FleetServiceWatch, RaftDiscoveryConnectionFailures, RaftDiscoveryMember,
    RaftDiscoveryMode, RaftDiscoveryPage, RaftDiscoveryRollout,
};
pub use crate::raft::fleet_catalog::{
    fleet_capacity_profile_digest, FleetAbortedMovementCompletion, FleetAutomaticRecoveryOptions,
    FleetAutomaticTopologyOptions, FleetAutomaticTopologyStatus, FleetAutomaticTopologyWait,
    FleetCapacityAction, FleetCapacityAdmission, FleetCapacityAttestation,
    FleetCapacityAuthorization, FleetCapacityRequest, FleetCatalog, FleetCatalogError, FleetCursor,
    FleetDockerIsolation, FleetDockerResourcePolicy, FleetDockerResources,
    FleetFailureDetectionOptions, FleetFailureDetectionStatus, FleetFailureRecoveryContext,
    FleetFailureRecoveryOptions, FleetFailureRecoveryPhase, FleetFailureRecoveryPlatform,
    FleetFailureRecoveryStatus, FleetFencedMovementCompletion, FleetFencedTransitionRecovery,
    FleetGroupArchiveReplayOptions, FleetGroupArchiveVerifier, FleetGroupAuthorization,
    FleetHeartbeatChange, FleetHeartbeatPressure, FleetHeartbeatRouting, FleetHeartbeatShard,
    FleetHostAuthorization, FleetIsolatedRepairContext, FleetIsolatedRepairEvidence,
    FleetIsolatedRepairInputs, FleetIsolatedRepairServiceStatus, FleetIsolationAttestation,
    FleetIssuerStage, FleetMovementAdmission, FleetMovementCompletion,
    FleetMovementCompletionRequest, FleetMovementEvidence, FleetMovementExecutionRequest,
    FleetMovementPhase, FleetMovementProgress, FleetMovementRequest, FleetMovementService,
    FleetMovementServiceEntry, FleetMovementServiceFailure, FleetMovementServiceOptions,
    FleetMovementServiceStatus, FleetNodeEligibility, FleetNodeFailureStatus, FleetNodeHealth,
    FleetNodeIsolation, FleetNodeIsolationRequest, FleetNodeReservation, FleetNodeReservationPage,
    FleetNodeSpec, FleetNodeState, FleetPendingMovement, FleetPendingReservation,
    FleetPermitAuthorization, FleetRecoveryAttachRequest, FleetRecoveryRangeReservation,
    FleetRecoveryRetirement, FleetRecoverySeedQuorums, FleetRecoverySettlement,
    FleetRecoveryVoterLineage, FleetReplicaSeparation, FleetRequestIdentity,
    FleetResourceAdmission, FleetResourceAttestation, FleetResourceBounds, FleetResourceRequest,
    FleetServiceAvailability, FleetServiceEndpoint, FleetServiceJournal, FleetServiceReadMode,
    FleetServiceReadStatus, FleetServiceRegistration, FleetServiceRollout, FleetServiceStatus,
    FleetStableRecoveryAdmission, FleetTopologyCollectionOptions, FleetTopologyEvidence,
    FleetTopologyHistoryResources, FleetTopologyIntentRequest, FleetTopologyMovementEntry,
    FleetTopologyMovementPage, FleetTopologyNodeResources, FleetTopologyOperation,
    FleetTopologyPhase, FleetTopologyPlan, FleetTopologyPolicy, FleetTopologyPreview,
    FleetTopologyRequest, FleetTopologyServiceInputs, FleetTopologyServiceStatus,
    FleetTopologyVerification, FleetTransitionRecoveryBarrier, FleetTransitionRecoveryFenceRequest,
    FleetTransitionRecoveryIntent, FleetTransitionRecoveryReplacement,
    RaftManagedArchiveProvisioning, RaftManagedFirstGroup, RaftManagedFirstGroupRequest,
    ReopenedManagedCellGroupTransition,
};
pub use crate::raft::fleet_quorum_batch::FleetQuorumCheck;
pub use crate::raft::fleet_stop::{
    FleetBootBinding, FleetStopAcceptance, FleetStopAction, FleetStopRequest, VerifiedFleetClosure,
};
pub use crate::raft::group_host::{
    CellGroupNodeArchiveOptions, CellGroupNodeLimits, RaftCellsConfig,
    RaftGroupArchiveInitialization, RaftGroupAssignment, RaftGroupPlacement, RaftNamespaceConfig,
    RaftNamespaceInitialization, RaftNamespaceProvisioning,
};
pub use crate::raft::host::{
    FleetImageState, FleetMembershipConfiguration, FleetMembershipObservation, FleetPublishedCut,
    FleetPublishedImage, RaftArchiveOptions, RaftCellsServices, RaftControllerOptions,
    RaftControllerStatus, RaftExtentCacheLimits, RaftExtentLimits, RaftExtentOptions,
    RaftFocaOptions, RaftFocaRotation, RaftFocaTrustChange, RaftHostEnrollmentObservation,
    RaftHostObservation, RaftHostOptions, RaftHostStartupBounds, RaftInspectionScanOptions,
    RaftManagedHostOptions, RaftNamespaceRegistration, RaftNodeDirectoryOptions,
    RaftPeerFleetMembershipObservation, RaftPeerNode, RaftPeerNodeObservation,
};
pub use crate::raft::inspection::{
    CellInspection, GroupInspection, InspectionError, LeaderLoad, MemberInspection, NodeInspection,
    RaftNodeProfile, ReplicaOccupancy,
};
pub use crate::raft::member_state::{
    FleetGroupBinding, FleetMembershipPermit, FleetMembershipStatus, FleetPermitPhase,
    JoiningMember, RepairPhase, RepairPlan, RepairStatus, RepairStep,
};
pub use crate::raft::operations::RaftCloseReportLimits;
pub use crate::raft::options::{LogOpenMode, RaftRuntimeOptions, ReplicaLogOptions};
pub use crate::raft::physical_inventory::{RaftPhysicalHistory, RaftPhysicalInventory};
pub use crate::raft::receipt_maintenance::ReceiptMaintenanceLimits;
pub use crate::raft::transport_options::{
    NamespaceCommandOrigin, NamespaceInspectionOrigin, NamespaceQueryOrigin, RaftTls,
    TransportOptions,
};
pub use crate::raft::version::{
    VersionKeys, VersionSigningKey, VersionToken, VersionVerificationKey, MAX_ISSUER_CLOCK_LEAD_MS,
};
pub use cellule_logic::cell_group::{CellBound, CellRange, RouteEpoch};
pub use cellule_logic::cell_group_placement::{
    HotCell, PartitionBasis, PartitionDecision, PartitionLimits, PartitionLoad, PartitionPolicy,
    PartitionSample, PartitionTracker, SplitReason, WaitReason,
};
pub use cellule_logic::raft_leadership::LeaderPolicy;
pub use cellule_logic::raft_placement::PlacementPolicy;
