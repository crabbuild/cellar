// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Unstable host-storage interfaces for integration verification and embedding.

pub use crate::raft::apply::{ImageApplier, ImageApplyError, PublishedImage};
pub use crate::raft::archive::{
    ArchiveDependency, ArchiveError, ArchiveLimits, ArchiveMetadata, ArchiveRecoverySet,
    ArchiveReference, ArchiveVerifier, CellArchive, CommittedArchiveCut, RootAllocation,
    RootArchiveReference, RootArchiveSnapshot, RootDescriptor, RootIntent, RootProtection,
    RootReference, RootRegistry, RootRegistryId, RootReservation,
};
pub use crate::raft::cache::{CommittedImage, DurableApply, GroupLog, GroupWrite, SnapshotChange};
pub use crate::raft::catalog::{
    BirthDisposition, BirthInventoryCursor, BirthInventoryEntry, BirthInventoryPage, BirthProposal,
    BootstrapPermit, Catalog, CatalogError, CatalogOptions, FrozenBirthInventory, GroupBirth,
    InitialMember, NamespaceCatalog, NamespaceConfig, NodePublication, NodeRegistration, NodeView,
    RaftImageStorage, VoterPolicy,
};
pub use crate::raft::completion::{
    AcceptedProposal, ApplyCompletion, ApplyTicket, GroupStatus, RuntimeError, RuntimeEvent,
    RuntimeEventKind, SnapshotCompletion,
};
pub use crate::raft::execution::{
    AppliedExecution, CellCommittedReceipt, CellEnrollmentAttempt, CellEnrollmentResolution,
    CellPreparedCommand, CellPrivateEnrollment, CellPrivateExecutor, CellProposalRejection,
    CellReconciliation, CellStageOutcome, CellSubmissionOutcome, CommandAttempt, CommandAuthority,
    CommandRequest, CommittedReceipt, ExecutionError, ExecutionLimits, ExecutionStatus,
    PreparedCommand, PrivateExecutor, PrivateOptions, RootPrivateOptions, StageOutcome,
    StoredReceipt,
};
pub use crate::raft::fleet_catalog::{
    FleetBirthAuthorization, FleetBirthReservation, FleetCatalog, FleetCatalogError, FleetChange,
    FleetCommit, FleetCursor, FleetEntry, FleetEvacuationAdmission, FleetEvacuationArchive,
    FleetEvacuationCancelFence, FleetEvacuationCancelRequest, FleetEvacuationCancellation,
    FleetEvacuationCandidate, FleetEvacuationVerification, FleetFinalizationAdmission,
    FleetHistory, FleetHistoryState, FleetImportPhase, FleetInventory,
    FleetIsolatedRemovalAdmission, FleetIsolatedRemovalRequest, FleetMutation,
    FleetNamespaceImport, FleetPage, FleetRemovalAdmission, FleetRemovalRequest,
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
    FleetRestartRuntimeProgress, FleetRestartSettlementBlocker, FleetRestartSettlementProgress,
    FleetRestartStopAdmission, FleetRestartStopRefreshRequest, FleetRestartStopRequest,
    FleetRestartVerification, FleetSnapshot, FleetTable,
};
pub use crate::raft::inspection::{
    CellInspection, LeaderLoad, MemberInspection, NodeInspection, RaftNodeProfile, ReplicaOccupancy,
};
pub use crate::raft::member_state::{GroupMembership, JoiningMember};
pub use crate::raft::options::RaftRuntimeOptions;
pub use crate::raft::options::{LogOpenMode, ReplicaLogOptions};
pub use crate::raft::rooted::{RootImageApplier, RootPublishedImage};
pub use crate::raft::runtime::{RaftRuntime, RuntimeEvents};
pub use crate::raft::snapshot::{
    PreparedSnapshot, RootSnapshotSet, RootSnapshotSource, SnapshotCheckpoint, SnapshotDownload,
    SnapshotError, SnapshotLimits, SnapshotPackage, SnapshotReference,
};
pub use crate::raft::storage::{
    CellGroupBootstrap, GroupBootstrap, LogError, RaftSegmentFile, RaftSegmentId,
    RaftSegmentInventory, RaftSegmentPurgeReceipt, RaftSegmentQueue, ReplicaLog, SyncReceipt,
};
pub use crate::raft::transport::{
    CellGroupCheckpointRegistration, CellGroupSeedError, CellGroupSeedSession, Delivery,
    GroupRoute, Lane, RaftPeer, RaftTransport, TransportError, TransportUsage,
};
pub use crate::raft::transport_options::{
    NamespaceCommandOrigin, NamespaceInspectionOrigin, NamespaceQueryOrigin, RaftTls,
    TransportOptions,
};
#[cfg(feature = "qualification-sql-reply-loss")]
/// Process-local fault control for the private binding settlement qualification.
#[path = "binding_settlement_probe.rs"]
pub mod binding_settlement_probe;

#[cfg(feature = "qualification-sql-reply-loss")]
/// One-shot diagnostics for packaged SQL, named Fetch and event append
/// reply-loss qualification.
#[path = "sql_reply_loss_probe.rs"]
pub mod sql_reply_loss_probe;

/// Contracts under integration into the replacement group runtime.
pub mod cell_groups {
    pub use crate::application::consensus::group_client::kv_expiry_observation::{
        kv_expiry_witness, KvExpiryRow, KvExpiryWitness,
    };
    pub use crate::application::consensus::group_contracts::cell_routing_key;
    pub use crate::application::consensus::group_protocol::*;
    pub use crate::raft::cell_groups::*;
    pub use crate::raft::version::{CellVersionObservation, CellVersionToken};
    pub use cellule_logic::cell_group::{
        CellBound, CellHistory, CellId, CellImage, CellImageCommitment, CellKey, CellRange,
        CellVersion, CommitWitness, GroupHistory, GroupRoute, MembershipRevision, MutationSequence,
        ParkGeneration, RouteEpoch, TransitionId,
    };
}

/// Exercise a registered callback against a fixture-owned immutable database.
/// The fixture owns the observation and pin. This grants no read authority.
pub fn verify_cell_query(
    class: &crate::sdk::RaftClass,
    contract: &crate::sdk::OperationContract,
    input: &[u8],
    schema: [u8; 32],
    observation: &cell_groups::CellVersionObservation,
    database: crate::storage::ImmutableQuery,
    limits: ExecutionLimits,
) -> Result<Vec<u8>, ExecutionError> {
    use crate::application::consensus::QueryAdmission;
    use crate::raft::execution;
    execution::validate_admitted_query(
        class,
        contract,
        input,
        schema,
        limits,
        QueryAdmission::Public,
    )?;
    observation
        .version
        .image
        .validate()
        .and_then(|()| observation.witness.validate(&observation.version.history))
        .map_err(|_| ExecutionError::Invalid("cell query observation"))?;
    let bytes = class
        .invoke_cell_query(
            contract,
            observation,
            database.with_result_limit(limits.max_result_bytes),
            input,
            QueryAdmission::Public,
        )
        .map_err(execution::storage)?;
    if bytes.len() > limits.max_result_bytes {
        return Err(ExecutionError::Refused(
            cellule_logic::consensus::CommandFailure::Overloaded,
        ));
    }
    Ok(bytes)
}
