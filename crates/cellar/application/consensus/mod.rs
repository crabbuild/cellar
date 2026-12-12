// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Command/query consensus contracts for opt-in Raft namespaces.
//!
//! These values describe durable identities and physical update envelopes.
//! Transport, storage and command registration are supplied by the host.

pub(crate) mod admission;
pub(crate) mod archive_status;
mod class;
pub(crate) use class::{
    callback_active, framework_dispatch, require_framework_dispatch, CommandAdmission,
    CommandTarget, QueryAdmission,
};
pub(crate) mod group_client;
pub(crate) mod group_contracts;
pub(crate) use group_contracts::cell_routing_key;
pub(crate) mod group_protocol;
pub(crate) mod ingress_cursor;
mod native_applications;
pub use native_applications::RaftApplications;
mod native_cell;
mod native_configuration;
pub(crate) mod native_container_outbound;
mod native_event_enrollment;
pub(crate) mod native_event_query;
pub(crate) mod native_event_rpc;
pub(crate) mod native_fetch;
pub(crate) mod native_ingress;
pub(crate) mod native_operator_query;
pub(crate) mod native_queue_metrics;
pub(crate) mod native_queue_query;
mod native_services;
pub(crate) mod native_websocket;
mod native_workflow;
pub(in crate::application) use native_workflow::workflow_service;
pub(crate) mod native_work;
pub(crate) mod sql_ingress_identity;
pub(in crate::application) use native_services::{
    cron_service, event_service, kv_service, queue_service, sql_service,
};
pub(crate) mod native_rpc;
pub(crate) use native_cell::CellRpcActivation;
pub(in crate::application) use native_configuration::AdmittedCellConfiguration;
pub(crate) use native_configuration::NativeCellConfiguration;
pub(crate) mod performance;
pub(crate) mod protocol;
pub(crate) mod readiness;
mod resource_metrics;
pub(crate) mod resources;

pub use crate::raft::effects::{
    RaftAlarmLimits, RaftBlobLimits, RaftBlobReference, RaftDeliveryRequest, RaftEffectOptions,
    RaftEffectSigningKey, RaftEffectSink, RaftEffectSourceGrant, RaftEffectTarget,
    RaftEffectVerificationKey, RaftInbox, RaftNativeEffectSink, RaftOutbox, RaftOutboxLimits,
    RaftOutboxProgress,
};

pub use crate::raft::catalog::{ManagedBirthOwner, NamespaceConfig, RaftImageStorage, VoterPolicy};

pub use crate::raft::cell_groups::{
    CellCommandError, CellDispatchError, CellDispatchLimits, CellEnrollmentError,
    CellEnrollmentRequest, CellEnrollmentResponse, CellReceiptRequest, CellReceiptResponse,
    DispatchFailure,
};
pub use crate::raft::operations::{
    RaftCloseFailure, RaftDrainReport, RaftNodeShutdownError, RaftNodeShutdownReport,
};
pub use crate::raft::version::VersionError;
pub use crate::storage::{CommandInputs, CommandTransaction, FacetDatabase};
pub use class::{
    command_request_digest, CommandContext, OperationContract, OperationKind, QueryContext,
    QueryVersion, RaftClass, RegistrationError,
};

pub use crate::raft::cell_groups::{
    CellSqlEnrollment, EnrollmentError, EnrollmentRecord, ProtocolFailure,
};
pub use crate::raft::execution::StoredReceipt;
pub use crate::raft::version::CellVersionToken;
pub use cellar_logic::cell_group::{CellImage, CellImageCommitment, MutationSequence};
pub use cellar_logic::cell_group::{CommitWitness, GroupHistory};
pub use group_client::{
    CommandOptions, CommandReceipt, MutationOutcomes, QueryConsistency, QueryOptions, QueryResult,
    QueryRouting, RaftCellHandle, RaftCells, RaftCloseReport, RaftGroupCloseReport,
    StaleReadPolicy,
};

pub use crate::raft::version::CellVersionObservation;
pub use cellar_logic::cell_group::{CellHistory, CellId, CellVersion};
pub use cellar_logic::consensus::{
    ClientId, ClusterId, CommandFailure, CommandId, CommittedVersion, DiskLineage, Durability,
    EngineInstanceId, GroupId, GroupScope, IncarnationId, LogIndex, LogPosition, MemberId,
    NamespaceId, NodeId, NodeIdentity, ProcessGeneration, ProposalId, Refusal, Term,
};
pub use cellar_logic::NamespaceMode;
