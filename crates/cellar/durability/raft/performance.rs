// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Host/engine-lifetime observations with bounded storage and short lock scopes.
use crate::asyncrt::DomainToken;
use crate::raft::hosting::{
    RaftDurationBucket, RaftOperationPerformance, RaftPerformanceCounter, RaftPerformanceSnapshot,
};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc, Mutex,
};

pub(super) const BOUNDS_US: [u64; 22] = [
    50,
    100,
    250,
    500,
    1000,
    2500,
    5000,
    10_000,
    25_000,
    50_000,
    100_000,
    250_000,
    1_000_000,
    5_000_000,
    30_000_000,
    60_000_000,
    120_000_000,
    300_000_000,
    900_000_000,
    1_800_000_000,
    3_600_000_000,
    u64::MAX,
];

#[derive(Clone, Copy)]
pub(crate) enum Operation {
    EngineQueue,
    EngineFileSync,
    EngineDirectorySync,
    EnginePersist,
    SqlQueue,
    SqlStage,
    SqlPrepare,
    SqlPublish,
    SqlQuery,
    SqlImagePrepare,
    SqlImageInspect,
    SqlManifestPrepare,
    SqlManifestRecheck,
    SqlArchiveCapture,
    SqlOther,
    ObjectGet,
    ObjectPutCreate,
    ObjectPutUpdate,
    ObjectPutOverwrite,
    ControllerProbe,
    ControllerAction,
    ControlQueue,
    DataQueue,
    ControlExchange,
    DataExchange,
    QueryReplyWrite,
    ControlAdmit,
    DataAdmit,
    ArchiveAdmissionCheck,
    ArchiveAdmissionWait,
    ArchivePublicationBatch,
    SnapshotEncode,
    RecoveryAuthorize,
    RecoveryPeerFetch,
    RecoveryPeerReceive,
    RecoveryAppendQueue,
    RecoveryAppend,
    RecoveryArchiveFetch,
    RecoveryPeerVerify,
    RecoveryArchiveReplay,
    RecoveryInstall,
    RecoveryArchiveWait,
    SnapshotEncodeQueue,
    SnapshotSeedEncode,
    SnapshotCheckpointEncode,
    SnapshotTransferEncode,
    ArchivePhysicalAdmission,
    ArchivePhysicalQueue,
    EnginePurge,
    FirstGroupArchive,
    FirstGroupAttach,
    FirstGroupQuorum,
    CellCommandLocal,
    CellCommandS3Coverage,
    CellCommandOutputCheck,
    CellCommandOutputWait,
    CellCommandS3Freshness,
    CellCommandPrepare,
    CellCommandSubmit,
    CellCommandSettle,
    CellCheckpointPrepare,
    CellCheckpointSubmit,
    CellCheckpointHandoff,
    CellCheckpointProof,
    CellRootSettle,
    CellRootSettleAppendWait,
    ObjectList,
    ObjectDelete,
    SqlCreditWait,
    CellCommandAuthority,
    SqlPrivateOpen,
    SqlWriterWait,
    SqlCaptureGrowth,
    SqlWorkspaceLane,
    SqlWorkspaceCapacity,
    SqlWorkspaceAllocate,
    SqlExecutorOpen,
    SqlWorkspaceReuse,
    SqlWriterCleanup,
    SqlCleanupQueue,
    SqlCleanupPhysical,
    SqlCleanupPreviewRetire,
    SqlCleanupLogRelease,
    SqlCleanupRemove,
    SqlCleanupSyncWait,
    SqlCleanupSync,
    CellRootImageSync,
    CellRootPageSync,
    CellRootImageFileSync,
    CellRootImageDirectorySync,
    CellReadAuthority,
    SqlQueryOpen,
    SqlCapturedCleanup,
    SqlCapturedRetention,
    SqlCapturedDetached,
}

const OPERATIONS: [Operation; 95] = [
    Operation::EngineQueue,
    Operation::EngineFileSync,
    Operation::EngineDirectorySync,
    Operation::EnginePersist,
    Operation::SqlQueue,
    Operation::SqlStage,
    Operation::SqlPrepare,
    Operation::SqlPublish,
    Operation::SqlQuery,
    Operation::SqlImagePrepare,
    Operation::SqlImageInspect,
    Operation::SqlManifestPrepare,
    Operation::SqlManifestRecheck,
    Operation::SqlArchiveCapture,
    Operation::SqlOther,
    Operation::ObjectGet,
    Operation::ObjectPutCreate,
    Operation::ObjectPutUpdate,
    Operation::ObjectPutOverwrite,
    Operation::ControllerProbe,
    Operation::ControllerAction,
    Operation::ControlQueue,
    Operation::DataQueue,
    Operation::ControlExchange,
    Operation::DataExchange,
    Operation::QueryReplyWrite,
    Operation::ControlAdmit,
    Operation::DataAdmit,
    Operation::ArchiveAdmissionCheck,
    Operation::ArchiveAdmissionWait,
    Operation::ArchivePublicationBatch,
    Operation::SnapshotEncode,
    Operation::RecoveryAuthorize,
    Operation::RecoveryPeerFetch,
    Operation::RecoveryPeerReceive,
    Operation::RecoveryAppendQueue,
    Operation::RecoveryAppend,
    Operation::RecoveryArchiveFetch,
    Operation::RecoveryPeerVerify,
    Operation::RecoveryArchiveReplay,
    Operation::RecoveryInstall,
    Operation::RecoveryArchiveWait,
    Operation::SnapshotEncodeQueue,
    Operation::SnapshotSeedEncode,
    Operation::SnapshotCheckpointEncode,
    Operation::SnapshotTransferEncode,
    Operation::ArchivePhysicalAdmission,
    Operation::ArchivePhysicalQueue,
    Operation::EnginePurge,
    Operation::FirstGroupArchive,
    Operation::FirstGroupAttach,
    Operation::FirstGroupQuorum,
    Operation::CellCommandLocal,
    Operation::CellCommandS3Coverage,
    Operation::CellCommandOutputCheck,
    Operation::CellCommandOutputWait,
    Operation::CellCommandS3Freshness,
    Operation::CellCommandPrepare,
    Operation::CellCommandSubmit,
    Operation::CellCommandSettle,
    Operation::CellCheckpointPrepare,
    Operation::CellCheckpointSubmit,
    Operation::CellCheckpointHandoff,
    Operation::CellCheckpointProof,
    Operation::CellRootSettle,
    Operation::CellRootSettleAppendWait,
    Operation::ObjectList,
    Operation::ObjectDelete,
    Operation::SqlCreditWait,
    Operation::CellCommandAuthority,
    Operation::SqlPrivateOpen,
    Operation::SqlWriterWait,
    Operation::SqlCaptureGrowth,
    Operation::SqlWorkspaceLane,
    Operation::SqlWorkspaceCapacity,
    Operation::SqlWorkspaceAllocate,
    Operation::SqlExecutorOpen,
    Operation::SqlWorkspaceReuse,
    Operation::SqlWriterCleanup,
    Operation::SqlCleanupQueue,
    Operation::SqlCleanupPhysical,
    Operation::SqlCleanupPreviewRetire,
    Operation::SqlCleanupLogRelease,
    Operation::SqlCleanupRemove,
    Operation::SqlCleanupSyncWait,
    Operation::SqlCleanupSync,
    Operation::CellRootImageSync,
    Operation::CellRootPageSync,
    Operation::CellRootImageFileSync,
    Operation::CellRootImageDirectorySync,
    Operation::CellReadAuthority,
    Operation::SqlQueryOpen,
    Operation::SqlCapturedCleanup,
    Operation::SqlCapturedRetention,
    Operation::SqlCapturedDetached,
];

impl Operation {
    fn name(self) -> &'static str {
        match self {
            Self::EngineQueue => "engine_queue",
            Self::EngineFileSync => "engine_file_sync",
            Self::EngineDirectorySync => "engine_directory_sync",
            Self::EnginePersist => "engine_persist",
            Self::SqlQueue => "sql_queue",
            Self::SqlStage => "sql_stage",
            Self::SqlPrepare => "sql_prepare",
            Self::SqlPublish => "sql_publish",
            Self::SqlQuery => "sql_query",
            Self::SqlImagePrepare => "sql_image_prepare",
            Self::SqlImageInspect => "sql_image_inspect",
            Self::SqlManifestPrepare => "sql_manifest_prepare",
            Self::SqlManifestRecheck => "sql_manifest_recheck",
            Self::SqlArchiveCapture => "sql_archive_capture",
            Self::SqlOther => "sql_other",
            Self::ObjectGet => "object_get",
            Self::ObjectPutCreate => "object_put_create",
            Self::ObjectPutUpdate => "object_put_update",
            Self::ObjectPutOverwrite => "object_put_overwrite",
            Self::ControllerProbe => "controller_probe",
            Self::ControllerAction => "controller_action",
            Self::ControlQueue => "transport_control_queue",
            Self::DataQueue => "transport_data_queue",
            Self::ControlExchange => "transport_control_exchange",
            Self::DataExchange => "transport_data_exchange",
            Self::QueryReplyWrite => "transport_query_reply_write",
            Self::ControlAdmit => "transport_control_admit",
            Self::DataAdmit => "transport_data_admit",
            Self::ArchiveAdmissionCheck => "archive_admission_check",
            Self::ArchiveAdmissionWait => "archive_admission_wait",
            Self::ArchivePublicationBatch => "archive_publication_batch",
            Self::SnapshotEncode => "snapshot_encode",
            Self::RecoveryAuthorize => "recovery_authorize",
            Self::RecoveryPeerFetch => "recovery_peer_fetch",
            Self::RecoveryPeerReceive => "recovery_peer_receive",
            Self::RecoveryAppendQueue => "recovery_append_queue",
            Self::RecoveryAppend => "recovery_append",
            Self::RecoveryArchiveFetch => "recovery_archive_fetch",
            Self::RecoveryPeerVerify => "recovery_peer_verify",
            Self::RecoveryArchiveReplay => "recovery_archive_replay",
            Self::RecoveryInstall => "recovery_install",
            Self::RecoveryArchiveWait => "recovery_archive_wait",
            Self::SnapshotEncodeQueue => "snapshot_encode_queue",
            Self::SnapshotSeedEncode => "snapshot_seed_encode",
            Self::SnapshotCheckpointEncode => "snapshot_checkpoint_encode",
            Self::SnapshotTransferEncode => "snapshot_transfer_encode",
            Self::ArchivePhysicalAdmission => "archive_physical_admission",
            Self::ArchivePhysicalQueue => "archive_physical_queue",
            Self::EnginePurge => "engine_purge",
            Self::FirstGroupArchive => "first_group_archive",
            Self::FirstGroupAttach => "first_group_attach",
            Self::FirstGroupQuorum => "first_group_quorum",
            Self::CellCommandLocal => "cell_command_local",
            Self::CellCommandS3Coverage => "cell_command_s3_coverage",
            Self::CellCommandOutputCheck => "cell_command_output_check",
            Self::CellCommandOutputWait => "cell_command_output_wait",
            Self::CellCommandS3Freshness => "cell_command_s3_freshness",
            Self::CellCommandPrepare => "cell_command_prepare",
            Self::CellCommandSubmit => "cell_command_submit",
            Self::CellCommandSettle => "cell_command_settle",
            Self::CellCheckpointPrepare => "cell_checkpoint_prepare",
            Self::CellCheckpointSubmit => "cell_checkpoint_submit",
            Self::CellCheckpointHandoff => "cell_checkpoint_handoff",
            Self::CellCheckpointProof => "cell_checkpoint_proof",
            Self::CellRootSettle => "cell_root_settle",
            Self::ObjectList => "object_list",
            Self::ObjectDelete => "object_delete",
            Self::SqlCreditWait => "sql_credit_wait",
            Self::CellCommandAuthority => "cell_command_authority",
            Self::SqlPrivateOpen => "sql_private_open",
            Self::SqlWriterWait => "sql_writer_wait",
            Self::SqlCaptureGrowth => "sql_capture_growth",
            Self::SqlWorkspaceLane => "sql_workspace_lane",
            Self::SqlWorkspaceCapacity => "sql_workspace_capacity",
            Self::SqlWorkspaceAllocate => "sql_workspace_allocate",
            Self::SqlExecutorOpen => "sql_executor_open",
            Self::SqlWorkspaceReuse => "sql_workspace_reuse",
            Self::SqlWriterCleanup => "sql_writer_cleanup",
            Self::SqlCleanupQueue => "sql_cleanup_queue",
            Self::SqlCleanupPhysical => "sql_cleanup_physical",
            Self::SqlCleanupPreviewRetire => "sql_cleanup_preview_retire",
            Self::SqlCleanupLogRelease => "sql_cleanup_log_release",
            Self::SqlCleanupRemove => "sql_cleanup_remove",
            Self::SqlCleanupSyncWait => "sql_cleanup_sync_wait",
            Self::SqlCleanupSync => "sql_cleanup_sync",
            Self::CellRootImageSync => "cell_root_image_sync",
            Self::CellRootPageSync => "cell_root_page_sync",
            Self::CellRootImageFileSync => "cell_root_image_file_sync",
            Self::CellRootImageDirectorySync => "cell_root_image_directory_sync",
            Self::CellReadAuthority => "cell_read_authority",
            Self::SqlQueryOpen => "sql_query_open",
            Self::SqlCapturedCleanup => "sql_captured_cleanup",
            Self::SqlCapturedRetention => "sql_captured_retention",
            Self::SqlCapturedDetached => "sql_captured_detached",
            Self::CellRootSettleAppendWait => "cell_root_settle_append_wait",
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Counter {
    EngineReadBytes,
    EngineWriteRequestedBytes,
    EngineWriteCompletedBytes,
    PersistGroups,
    PersistEntries,
    PersistEntryBytes,
    SqlStageInputBytes,
    SqlPreparedProposalBytes,
    SqlPreparedLtxBytes,
    SqlQueryInputBytes,
    SqlQueryOutputBytes,
    ObjectReadBytes,
    ObjectPutRequestedBytes,
    ObjectPutConfirmedBytes,
    ControlReadBytes,
    ControlWriteBytes,
    DataReadBytes,
    DataWriteBytes,
    QueryReadBytes,
    QueryWriteBytes,
    ArchiveAdmissionGranted,
    ArchiveAdmissionObservationRefused,
    ArchiveAdmissionRetainedBytesRefused,
    ArchiveAdmissionRetainedEntriesRefused,
    ArchiveAdmissionReservedBytesDeferred,
    ArchiveAdmissionReservedEntriesDeferred,
    ArchivePublicationCutSucceeded,
    ArchivePublicationCutFailed,
    ArchiveCoverageAdvanced,
    ArchiveCoverageIndexAdvance,
    ArchiveCoverageImagePending,
    ArchiveCoverageRejected,
    ArchiveCoverageUnchanged,
    ArchiveCoverageMissingCell,
    RecoveryPeerReceivedBytes,
    RecoveryPeerAppendedBytes,
    SnapshotSeedEncodedBytes,
    SnapshotCheckpointEncodedBytes,
    SnapshotTransferEncodedBytes,
    SnapshotPreparedHits,
    SnapshotPreparedMisses,
    SnapshotPreparedReusedBytes,
    CellCommandAttempts,
    CellCommandProbes,
    CellCommandPreAdmissionRefusals,
    CellCommandUnconfirmedReplies,
    CellLeaderAdviceHits,
    CellCommandDirectoryLookups,
    CellMembershipRefreshes,
    CellMembershipBackgroundObservations,
    CellMembershipDiscoveryOwners,
    CellMembershipRefreshJoins,
    CellReadBarriers,
    CellReadCohortJoins,
    CellBindingAppliedHistoryHints,
    CellReadCohortsStarted,
    CellLeaderProbeOwners,
    CellLeaderProbeJoins,
    CellLeaderProbeFinishes,
    CellGroupTickRounds,
    CellGroupTicksRequested,
    CellGroupTicksCoalesced,
    CellGroupTicksExecuted,
    CellGroupElectionTimeouts,
    CellGroupTickAdmissionRefusals,
    CellEndpointRefreshes,
    CellEndpointDiscoveryOwners,
    CellEndpointRefreshJoins,
    CellKvLocalPayloadPreparations,
    CellKvResolvedPayloadPreparations,
    // Node-wide phase observations are not per-command outcome or retry proofs.
    SqlNodeAdmissionRefusals,
    SqlGroupAdmissionRefusals,
    /// A read waited for a full SQL worker queue instead of refusing.
    SqlWorkerQueueWaits,
    /// Immediate refusals of ordinary runtime calls by the node request bank.
    RuntimeRequestRefusals,
    /// Immediate refusals because the runtime request queue was full.
    RuntimeQueueRefusals,
    /// Cell reads refused by the node-wide read pin bank.
    CellReadPinRefusals,
    /// Cell reads refused by one group's pending-read bank.
    CellReadGroupRefusals,
    /// Cell reads refused because the node's read cohorts were full.
    CellReadCohortRefusals,
    /// Cell reads that waited for a node read pin or runtime request slot.
    CellReadCapacityWaits,
    /// Public stateless ingress calls that waited for control metadata credit.
    CellIngressAdmissionWaits,
    /// Immutable reads refused by the node or group SQL byte/item bank. The
    /// node and group counters also count these, beside staging refusals.
    SqlReadAdmissionRefusals,
    /// Local cell read attempts that SQL execution refused as overloaded, at
    /// any site. A routed read may still succeed on another replica.
    CellReadExecutionRefusals,
    /// History discoveries that reserve their own control metadata credit and
    /// found the bank full. Discovery inside an admitted request takes none.
    CellNameDiscoveryRefusals,
    /// Resource queries without an applied history hint, for example after a
    /// route cache miss, that first discovered their cell's history.
    CellResourceHistoryDiscoveries,
    SqlWorkerAdmissionRefusals,
    SqlStageAdmissionRefusals,
    SqlStageExecutionRefusals,
    SqlPrivateOpenRefusals,
    SqlInvocationWriterParks,
    SqlInvocationWriterResumes,
    CellCommandSubmissionRejections,
    CellCommandSettlementOverloads,
    CellNameSelections,
    CellBindingRecoveryClaims,
    CellBindingRecoverySettlements,
    CellIngressSequenceHints,
    CellApplyPreparedPairs,
    CellApplyPrefetchHits,
    CellApplyPrefetchEvictions,
    CellApplyPrefetchNoSuccessor,
    CellApplyPrefetchAdmissionRefusals,
    CellApplyPrefetchSkipped,
    CellCommandDeadlineRefusals,
    ObjectHeadRequests,
    ObjectNotFound,
    ObjectPreconditionFailures,
    ObjectListEntries,
    ObjectCatalogReads,
    ObjectCatalogWrites,
    ObjectDirectoryReads,
    ObjectDirectoryWrites,
    ObjectRegistryReads,
    ObjectRegistryWrites,
    ObjectCheckpointReads,
    ObjectCheckpointWrites,
    ObjectTailReads,
    ObjectTailWrites,
    ObjectPayloadReads,
    ObjectPayloadWrites,
    ObjectOtherReads,
    ObjectOtherWrites,
    ObjectConfirmationReads,
    ObjectVerificationReads,
    ObjectCollectionReads,
    ObjectRestoreReads,
    ObjectBackgroundStarts,
    ObjectForegroundStarts,
    SqlOpeningFull,
    SqlOpeningExpired,
    CellReadLeaseHits,
    CellReadLeaseProbes,
    EngineGroupCommitLingers,
    EngineGroupCommitLingerJoins,
    SqlQueryWarmHits,
}

const COUNTERS: [Counter; 134] = [
    Counter::EngineReadBytes,
    Counter::EngineWriteRequestedBytes,
    Counter::EngineWriteCompletedBytes,
    Counter::PersistGroups,
    Counter::PersistEntries,
    Counter::PersistEntryBytes,
    Counter::SqlStageInputBytes,
    Counter::SqlPreparedProposalBytes,
    Counter::SqlPreparedLtxBytes,
    Counter::SqlQueryInputBytes,
    Counter::SqlQueryOutputBytes,
    Counter::ObjectReadBytes,
    Counter::ObjectPutRequestedBytes,
    Counter::ObjectPutConfirmedBytes,
    Counter::ControlReadBytes,
    Counter::ControlWriteBytes,
    Counter::DataReadBytes,
    Counter::DataWriteBytes,
    Counter::QueryReadBytes,
    Counter::QueryWriteBytes,
    Counter::ArchiveAdmissionGranted,
    Counter::ArchiveAdmissionObservationRefused,
    Counter::ArchiveAdmissionRetainedBytesRefused,
    Counter::ArchiveAdmissionRetainedEntriesRefused,
    Counter::ArchiveAdmissionReservedBytesDeferred,
    Counter::ArchiveAdmissionReservedEntriesDeferred,
    Counter::ArchivePublicationCutSucceeded,
    Counter::ArchivePublicationCutFailed,
    Counter::ArchiveCoverageAdvanced,
    Counter::ArchiveCoverageIndexAdvance,
    Counter::ArchiveCoverageImagePending,
    Counter::ArchiveCoverageRejected,
    Counter::ArchiveCoverageUnchanged,
    Counter::ArchiveCoverageMissingCell,
    Counter::RecoveryPeerReceivedBytes,
    Counter::RecoveryPeerAppendedBytes,
    Counter::SnapshotSeedEncodedBytes,
    Counter::SnapshotCheckpointEncodedBytes,
    Counter::SnapshotTransferEncodedBytes,
    Counter::SnapshotPreparedHits,
    Counter::SnapshotPreparedMisses,
    Counter::SnapshotPreparedReusedBytes,
    Counter::CellCommandAttempts,
    Counter::CellCommandProbes,
    Counter::CellCommandPreAdmissionRefusals,
    Counter::CellCommandUnconfirmedReplies,
    Counter::CellLeaderAdviceHits,
    Counter::CellCommandDirectoryLookups,
    Counter::CellMembershipRefreshes,
    Counter::CellMembershipBackgroundObservations,
    Counter::CellMembershipDiscoveryOwners,
    Counter::CellMembershipRefreshJoins,
    Counter::CellReadBarriers,
    Counter::CellReadCohortJoins,
    Counter::CellBindingAppliedHistoryHints,
    Counter::CellReadCohortsStarted,
    Counter::CellLeaderProbeOwners,
    Counter::CellLeaderProbeJoins,
    Counter::CellLeaderProbeFinishes,
    Counter::CellGroupTickRounds,
    Counter::CellGroupTicksRequested,
    Counter::CellGroupTicksCoalesced,
    Counter::CellGroupTicksExecuted,
    Counter::CellGroupElectionTimeouts,
    Counter::CellGroupTickAdmissionRefusals,
    Counter::CellEndpointRefreshes,
    Counter::CellEndpointDiscoveryOwners,
    Counter::CellEndpointRefreshJoins,
    Counter::CellKvLocalPayloadPreparations,
    Counter::CellKvResolvedPayloadPreparations,
    Counter::SqlNodeAdmissionRefusals,
    Counter::SqlGroupAdmissionRefusals,
    Counter::SqlWorkerAdmissionRefusals,
    Counter::SqlStageAdmissionRefusals,
    Counter::SqlStageExecutionRefusals,
    Counter::SqlPrivateOpenRefusals,
    Counter::SqlInvocationWriterParks,
    Counter::SqlInvocationWriterResumes,
    Counter::CellCommandSubmissionRejections,
    Counter::CellCommandSettlementOverloads,
    Counter::CellNameSelections,
    Counter::CellBindingRecoveryClaims,
    Counter::CellBindingRecoverySettlements,
    Counter::CellIngressSequenceHints,
    Counter::CellApplyPreparedPairs,
    Counter::CellApplyPrefetchHits,
    Counter::CellApplyPrefetchEvictions,
    Counter::CellApplyPrefetchNoSuccessor,
    Counter::CellApplyPrefetchAdmissionRefusals,
    Counter::CellApplyPrefetchSkipped,
    Counter::CellCommandDeadlineRefusals,
    Counter::SqlWorkerQueueWaits,
    Counter::RuntimeRequestRefusals,
    Counter::RuntimeQueueRefusals,
    Counter::CellReadPinRefusals,
    Counter::CellReadGroupRefusals,
    Counter::CellReadCohortRefusals,
    Counter::CellReadCapacityWaits,
    Counter::CellIngressAdmissionWaits,
    Counter::SqlReadAdmissionRefusals,
    Counter::CellReadExecutionRefusals,
    Counter::CellNameDiscoveryRefusals,
    Counter::CellResourceHistoryDiscoveries,
    Counter::ObjectHeadRequests,
    Counter::ObjectNotFound,
    Counter::ObjectPreconditionFailures,
    Counter::ObjectListEntries,
    Counter::ObjectCatalogReads,
    Counter::ObjectCatalogWrites,
    Counter::ObjectDirectoryReads,
    Counter::ObjectDirectoryWrites,
    Counter::ObjectRegistryReads,
    Counter::ObjectRegistryWrites,
    Counter::ObjectCheckpointReads,
    Counter::ObjectCheckpointWrites,
    Counter::ObjectTailReads,
    Counter::ObjectTailWrites,
    Counter::ObjectPayloadReads,
    Counter::ObjectPayloadWrites,
    Counter::ObjectOtherReads,
    Counter::ObjectOtherWrites,
    Counter::ObjectConfirmationReads,
    Counter::ObjectVerificationReads,
    Counter::ObjectCollectionReads,
    Counter::ObjectRestoreReads,
    Counter::ObjectBackgroundStarts,
    Counter::ObjectForegroundStarts,
    Counter::SqlOpeningFull,
    Counter::SqlOpeningExpired,
    Counter::CellReadLeaseHits,
    Counter::CellReadLeaseProbes,
    Counter::EngineGroupCommitLingers,
    Counter::EngineGroupCommitLingerJoins,
    Counter::SqlQueryWarmHits,
];

impl Counter {
    fn name(self) -> &'static str {
        match self {
            Self::SqlNodeAdmissionRefusals => "sql_node_admission_refusals",
            Self::SqlGroupAdmissionRefusals => "sql_group_admission_refusals",
            Self::SqlWorkerQueueWaits => "sql_worker_queue_waits",
            Self::RuntimeRequestRefusals => "runtime_request_refusals",
            Self::RuntimeQueueRefusals => "runtime_queue_refusals",
            Self::CellReadPinRefusals => "cell_read_pin_refusals",
            Self::CellReadGroupRefusals => "cell_read_group_refusals",
            Self::CellReadCohortRefusals => "cell_read_cohort_refusals",
            Self::CellReadCapacityWaits => "cell_read_capacity_waits",
            Self::CellIngressAdmissionWaits => "cell_ingress_admission_waits",
            Self::SqlReadAdmissionRefusals => "sql_read_admission_refusals",
            Self::CellReadExecutionRefusals => "cell_read_execution_refusals",
            Self::CellNameDiscoveryRefusals => "cell_name_discovery_admission_refusals",
            Self::ObjectHeadRequests => "object_head_requests",
            Self::ObjectNotFound => "object_not_found",
            Self::ObjectPreconditionFailures => "object_precondition_failures",
            Self::ObjectCatalogReads => "object_catalog_reads",
            Self::ObjectCatalogWrites => "object_catalog_writes",
            Self::ObjectDirectoryReads => "object_directory_reads",
            Self::ObjectDirectoryWrites => "object_directory_writes",
            Self::ObjectRegistryReads => "object_registry_reads",
            Self::ObjectRegistryWrites => "object_registry_writes",
            Self::ObjectCheckpointReads => "object_checkpoint_reads",
            Self::ObjectCheckpointWrites => "object_checkpoint_writes",
            Self::ObjectTailReads => "object_tail_reads",
            Self::ObjectTailWrites => "object_tail_writes",
            Self::ObjectPayloadReads => "object_payload_reads",
            Self::ObjectPayloadWrites => "object_payload_writes",
            Self::ObjectOtherReads => "object_other_reads",
            Self::ObjectOtherWrites => "object_other_writes",
            Self::ObjectConfirmationReads => "object_confirmation_reads",
            Self::ObjectVerificationReads => "object_verification_reads",
            Self::ObjectCollectionReads => "object_collection_reads",
            Self::ObjectRestoreReads => "object_restore_reads",
            Self::ObjectBackgroundStarts => "object_background_starts",
            Self::ObjectForegroundStarts => "object_foreground_starts",
            Self::SqlOpeningFull => "sql_opening_full",
            Self::SqlOpeningExpired => "sql_opening_expired",
            Self::ObjectListEntries => "object_list_entries",
            Self::CellResourceHistoryDiscoveries => "cell_resource_history_discoveries",
            Self::SqlWorkerAdmissionRefusals => "sql_worker_admission_refusals",
            Self::SqlStageAdmissionRefusals => "sql_stage_admission_refusals",
            Self::SqlStageExecutionRefusals => "sql_stage_execution_refusals",
            Self::SqlPrivateOpenRefusals => "sql_private_open_refusals",
            Self::SqlInvocationWriterParks => "sql_invocation_writer_parks",
            Self::SqlInvocationWriterResumes => "sql_invocation_writer_resumes",
            Self::CellCommandSubmissionRejections => "cell_command_submission_rejections",
            Self::CellCommandSettlementOverloads => "cell_command_settlement_overloads",
            Self::CellCommandDeadlineRefusals => "cell_command_deadline_refusals",
            Self::CellIngressSequenceHints => "cell_ingress_sequence_hints",
            Self::CellApplyPreparedPairs => "cell_apply_prepared_pairs",
            Self::CellApplyPrefetchHits => "cell_apply_prefetch_hits",
            Self::CellApplyPrefetchEvictions => "cell_apply_prefetch_evictions",
            Self::CellApplyPrefetchNoSuccessor => "cell_apply_prefetch_no_successor",
            Self::CellApplyPrefetchAdmissionRefusals => "cell_apply_prefetch_admission_refusals",
            Self::CellApplyPrefetchSkipped => "cell_apply_prefetch_skipped",
            Self::CellBindingRecoveryClaims => "cell_binding_recovery_claims",
            Self::CellBindingRecoverySettlements => "cell_binding_recovery_settlements",
            Self::CellNameSelections => "cell_name_quorum_selections",
            Self::CellKvResolvedPayloadPreparations => "cell_kv_resolved_payload_preparations",
            Self::CellKvLocalPayloadPreparations => "cell_kv_local_payload_preparations",
            Self::CellBindingAppliedHistoryHints => "cell_binding_applied_history_hints",
            Self::CellEndpointRefreshes => "cell_endpoint_demand_refreshes",
            Self::CellEndpointDiscoveryOwners => "cell_endpoint_discovery_owners",
            Self::CellEndpointRefreshJoins => "cell_endpoint_refresh_joins",
            Self::CellGroupTickRounds => "cell_group_tick_rounds",
            Self::CellGroupTicksRequested => "cell_group_ticks_requested",
            Self::CellGroupTicksCoalesced => "cell_group_ticks_coalesced",
            Self::CellGroupTicksExecuted => "cell_group_ticks_executed",
            Self::CellGroupElectionTimeouts => "cell_group_election_timeouts",
            Self::CellGroupTickAdmissionRefusals => "cell_group_tick_admission_refusals",
            Self::CellLeaderProbeOwners => "cell_leader_probe_owners",
            Self::CellLeaderProbeJoins => "cell_leader_probe_joins",
            Self::CellLeaderProbeFinishes => "cell_leader_probe_finishes",
            Self::CellMembershipDiscoveryOwners => "cell_membership_discovery_owners",
            Self::CellMembershipRefreshJoins => "cell_membership_refresh_joins",
            Self::CellReadBarriers => "cell_linearizable_read_barriers",
            Self::CellReadLeaseHits => "cell_linearizable_read_lease_hits",
            Self::CellReadLeaseProbes => "cell_linearizable_read_lease_probes",
            Self::EngineGroupCommitLingers => "engine_group_commit_lingers",
            Self::EngineGroupCommitLingerJoins => "engine_group_commit_linger_joins",
            Self::SqlQueryWarmHits => "sql_query_warm_hits",
            Self::CellReadCohortJoins => "cell_linearizable_read_cohort_joins",
            Self::CellReadCohortsStarted => "cell_linearizable_read_cohorts_started",
            Self::CellCommandDirectoryLookups => "cell_command_directory_lookups",
            Self::CellMembershipBackgroundObservations => "cell_membership_background_observations",
            Self::CellMembershipRefreshes => "cell_membership_demand_refreshes",
            Self::CellLeaderAdviceHits => "cell_leader_advice_hits",
            Self::CellCommandAttempts => "cell_command_rpc_attempts",
            Self::CellCommandProbes => "cell_command_leader_probes",
            Self::CellCommandPreAdmissionRefusals => "cell_command_pre_admission_refusals",
            Self::CellCommandUnconfirmedReplies => "cell_command_unconfirmed_replies",
            Self::EngineReadBytes => "engine_file_read_bytes",
            Self::EngineWriteRequestedBytes => "engine_file_write_requested_bytes",
            Self::EngineWriteCompletedBytes => "engine_file_write_completed_bytes",
            Self::PersistGroups => "engine_persist_groups",
            Self::PersistEntries => "engine_persist_entries",
            Self::PersistEntryBytes => "engine_persist_entry_bytes",
            Self::SqlStageInputBytes => "sql_stage_input_bytes",
            Self::SqlPreparedProposalBytes => "sql_prepared_proposal_bytes",
            Self::SqlPreparedLtxBytes => "sql_prepared_ltx_bytes",
            Self::SqlQueryInputBytes => "sql_query_input_bytes",
            Self::SqlQueryOutputBytes => "sql_query_output_bytes",
            Self::ObjectReadBytes => "object_get_body_bytes",
            Self::ObjectPutRequestedBytes => "object_put_requested_bytes",
            Self::ObjectPutConfirmedBytes => "object_put_confirmed_bytes",
            Self::ControlReadBytes => "transport_control_read_bytes",
            Self::ControlWriteBytes => "transport_control_write_bytes",
            Self::DataReadBytes => "transport_data_read_bytes",
            Self::DataWriteBytes => "transport_data_write_bytes",
            Self::QueryReadBytes => "transport_query_read_bytes",
            Self::QueryWriteBytes => "transport_query_write_bytes",
            Self::ArchiveAdmissionGranted => "archive_admission_granted",
            Self::ArchiveAdmissionObservationRefused => "archive_admission_observation_refused",
            Self::ArchiveAdmissionRetainedBytesRefused => {
                "archive_admission_retained_bytes_refused"
            }
            Self::ArchiveAdmissionRetainedEntriesRefused => {
                "archive_admission_retained_entries_refused"
            }
            Self::ArchiveAdmissionReservedBytesDeferred => {
                "archive_admission_reserved_bytes_deferred"
            }
            Self::ArchiveAdmissionReservedEntriesDeferred => {
                "archive_admission_reserved_entries_deferred"
            }
            Self::ArchivePublicationCutSucceeded => "archive_publication_cut_succeeded",
            Self::ArchivePublicationCutFailed => "archive_publication_cut_failed",
            Self::ArchiveCoverageAdvanced => "archive_coverage_advanced",
            Self::ArchiveCoverageIndexAdvance => "archive_coverage_index_advance",
            Self::ArchiveCoverageImagePending => "archive_coverage_image_pending",
            Self::ArchiveCoverageRejected => "archive_coverage_rejected",
            Self::ArchiveCoverageUnchanged => "archive_coverage_unchanged",
            Self::ArchiveCoverageMissingCell => "archive_coverage_missing_cell",
            Self::RecoveryPeerReceivedBytes => "recovery_peer_received_bytes",
            Self::RecoveryPeerAppendedBytes => "recovery_peer_appended_bytes",
            Self::SnapshotSeedEncodedBytes => "snapshot_seed_encoded_bytes",
            Self::SnapshotCheckpointEncodedBytes => "snapshot_checkpoint_encoded_bytes",
            Self::SnapshotTransferEncodedBytes => "snapshot_transfer_encoded_bytes",
            Self::SnapshotPreparedHits => "snapshot_prepared_hits",
            Self::SnapshotPreparedMisses => "snapshot_prepared_misses",
            Self::SnapshotPreparedReusedBytes => "snapshot_prepared_reused_bytes",
        }
    }
}

#[derive(Default)]
struct Samples {
    started: u64,
    succeeded: u64,
    failed: u64,
    abandoned: u64,
    unavailable: u64,
    sum: u64,
    buckets: [u64; BOUNDS_US.len()],
}

pub(crate) struct Registry {
    clock: DomainToken,
    source: String,
    available: AtomicBool,
    saturated: AtomicBool,
    counters: [AtomicU64; COUNTERS.len()],
    operations: [Mutex<Samples>; OPERATIONS.len()],
}

impl Registry {
    pub(crate) fn new(clock: DomainToken) -> Arc<Self> {
        use rand::RngCore as _;
        let mut source = [0; 16];
        crate::asyncrt::rng("raft-performance-source").fill_bytes(&mut source);
        Arc::new(Self {
            clock,
            source: hex::encode(source),
            available: AtomicBool::new(true),
            saturated: AtomicBool::new(false),
            counters: std::array::from_fn(|_| AtomicU64::new(0)),
            operations: std::array::from_fn(|_| Mutex::new(Samples::default())),
        })
    }

    pub(crate) fn mark_unavailable(&self) {
        self.available.store(false, Ordering::Relaxed);
    }

    fn add(&self, value: &mut u64, amount: u64) {
        match value.checked_add(amount) {
            Some(next) => *value = next,
            None => {
                *value = u64::MAX;
                self.saturated.store(true, Ordering::Relaxed);
            }
        }
    }

    pub(crate) fn increment(&self, counter: Counter, amount: u64) {
        let _ = self.counters[counter as usize].fetch_update(
            Ordering::Relaxed,
            Ordering::Relaxed,
            |value| {
                Some(value.checked_add(amount).unwrap_or_else(|| {
                    self.saturated.store(true, Ordering::Relaxed);
                    u64::MAX
                }))
            },
        );
    }

    fn update(&self, operation: Operation, f: impl FnOnce(&mut Samples)) {
        match self.operations[operation as usize].lock() {
            Ok(mut sample) => f(&mut sample),
            Err(_) => self.available.store(false, Ordering::Relaxed),
        }
    }

    pub(crate) fn timer(self: &Arc<Self>, operation: Operation) -> Timer {
        let start = self.clock.mono_us().ok();
        self.update(operation, |sample| self.add(&mut sample.started, 1));
        Timer {
            registry: self.clone(),
            operation,
            start,
            outcome: None,
        }
    }

    /// The timer follows the future's lifetime. Errors count as failures;
    /// cancellation drops the timer as abandoned rather than inventing success.
    pub(crate) async fn measure<T, E>(
        self: &Arc<Self>,
        operation: Operation,
        future: impl std::future::Future<Output = Result<T, E>>,
    ) -> Result<T, E> {
        let timer = self.timer(operation);
        let result = future.await;
        timer.finish(result.is_ok());
        result
    }

    fn record(&self, operation: Operation, outcome: Option<bool>, elapsed: Option<u64>) {
        self.update(operation, |sample| {
            match outcome {
                Some(true) => self.add(&mut sample.succeeded, 1),
                Some(false) => self.add(&mut sample.failed, 1),
                None => self.add(&mut sample.abandoned, 1),
            };
            if let Some(us) = elapsed {
                let bucket = BOUNDS_US.partition_point(|bound| *bound < us);
                self.add(&mut sample.buckets[bucket], 1);
                self.add(&mut sample.sum, us);
            } else {
                self.add(&mut sample.unavailable, 1);
            }
        });
    }

    pub(crate) fn snapshot(&self) -> RaftPerformanceSnapshot {
        let sampled_at_us = self.clock.mono_us().ok();
        let operations = OPERATIONS
            .iter()
            .map(|operation| {
                let sample = match self.operations[*operation as usize].lock() {
                    Ok(sample) => sample,
                    Err(poison) => {
                        self.available.store(false, Ordering::Relaxed);
                        poison.into_inner()
                    }
                };
                let mut count = 0u64;
                let buckets = BOUNDS_US
                    .iter()
                    .zip(sample.buckets)
                    .map(|(bound, n)| {
                        self.add(&mut count, n);
                        RaftDurationBucket {
                            upper_us: (*bound != u64::MAX).then_some(*bound),
                            count,
                        }
                    })
                    .collect();
                RaftOperationPerformance {
                    name: operation.name(),
                    started: sample.started,
                    succeeded: sample.succeeded,
                    failed: sample.failed,
                    abandoned: sample.abandoned,
                    timing_unavailable: sample.unavailable,
                    count,
                    sum_us: sample.sum,
                    buckets,
                }
            })
            .collect();
        RaftPerformanceSnapshot {
            source: self.source.clone(),
            available: self.available.load(Ordering::Relaxed),
            saturated: self.saturated.load(Ordering::Relaxed),
            sampled_at_us,
            counters: COUNTERS
                .iter()
                .map(|counter| RaftPerformanceCounter {
                    name: counter.name(),
                    value: self.counters[*counter as usize].load(Ordering::Relaxed),
                })
                .collect(),
            operations,
        }
    }
}

pub(crate) struct Timer {
    registry: Arc<Registry>,
    operation: Operation,
    start: Option<u64>,
    outcome: Option<bool>,
}

impl Timer {
    pub(crate) fn finish(mut self, succeeded: bool) {
        self.outcome = Some(succeeded);
    }
}

impl Drop for Timer {
    fn drop(&mut self) {
        let elapsed = self
            .start
            .zip(self.registry.clock.mono_us().ok())
            .and_then(|(start, end)| end.checked_sub(start));
        self.registry.record(self.operation, self.outcome, elapsed);
    }
}

#[cfg(test)]
#[path = "performance_tests.rs"]
mod tests;
