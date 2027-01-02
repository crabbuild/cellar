// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Management observations and owner-routed operations shared by HTTP hosts.
//!
//! This client observes fleet metadata; it never acquires cell authority or
//! opens a cell's SQLite files. Authentication of the human operator belongs
//! to the embedding management service.

mod blob;
pub use blob::MAX_BLOB_DOWNLOAD_BYTES;
mod crons;
mod event_inventory;
mod events;
mod filesystem;
pub use crons::CronConfiguration;
pub use events::{EventStreamAction, OutboxAction};
pub use filesystem::{
    FilesystemCellPage, FilesystemEntry, FilesystemEntryKind, FilesystemQuotas, FilesystemReply,
    FilesystemRequest, FilesystemState, FilesystemUsage,
};
mod inventory;
mod kv;
pub use kv::{EditExpiration, EditIdentity, KvEdit, RevisionCondition};
mod nodes;
mod services;
pub(crate) use services::ServiceInstance;
pub use services::{ServiceObservation, ServiceReport};
mod operations;
mod retirement;
pub(crate) use retirement::Retirement;
pub use retirement::RetirementRequest;
mod raft;
pub(crate) use raft::ConfiguredPartition;
mod raft_stop;
pub use nodes::NodeAction;
pub(crate) use nodes::NodeRequest;
pub(crate) use operations::receipt_key;
pub use operations::{StopMode, StopProof, StopReceipt};
pub use raft::{
    FleetRestartService, FleetRestartServiceOptions, FleetRestartServiceStatus,
    RaftFleetAcceptance, RaftFleetAutomaticPartitionOptions, RaftFleetAutomationHold,
    RaftFleetAutomationReceipt, RaftFleetAutomationReview, RaftFleetBegin,
    RaftFleetBirthResolution, RaftFleetCancel, RaftFleetCapacityAttestation, RaftFleetCellPage,
    RaftFleetCellRow, RaftFleetClassCells, RaftFleetConnection, RaftFleetControl,
    RaftFleetController, RaftFleetDiscoveryChange, RaftFleetEvacuationAcceptance,
    RaftFleetEvacuationDebt, RaftFleetEvacuationPhase, RaftFleetEvacuationProgress,
    RaftFleetEvacuationStatus, RaftFleetFailure, RaftFleetFailureCode,
    RaftFleetFirstGroupAcceptance, RaftFleetFirstGroupMutation, RaftFleetFirstGroupPlan,
    RaftFleetFirstGroupPublish, RaftFleetFirstGroupStage, RaftFleetFirstGroupStandby,
    RaftFleetFirstGroupVoter, RaftFleetGroupRow, RaftFleetGroupSample, RaftFleetHoldSubject,
    RaftFleetInventory, RaftFleetMaintenanceAcceptance, RaftFleetMaintenanceAction,
    RaftFleetMaintenanceCancel, RaftFleetMaintenancePhase, RaftFleetMaintenancePrepare,
    RaftFleetMaintenanceReturnContext, RaftFleetMaintenanceStatus, RaftFleetMovement,
    RaftFleetMovements, RaftFleetNamespace, RaftFleetNamespaceRow, RaftFleetNamespaceScope,
    RaftFleetNodeAcceptance, RaftFleetNodeAction, RaftFleetNodeAdmission, RaftFleetNodeCancel,
    RaftFleetNodeCapacity, RaftFleetNodeDescriptor, RaftFleetNodeOperation, RaftFleetNodeRemove,
    RaftFleetNodeRow, RaftFleetNodeState, RaftFleetNodeStatus, RaftFleetNodeStop,
    RaftFleetOperation, RaftFleetOutcome, RaftFleetParkPhase, RaftFleetParkRequest,
    RaftFleetParkStatus, RaftFleetPartitionExecutionPolicy, RaftFleetPartitionPlacementPolicy,
    RaftFleetPartitionPlanContext, RaftFleetPartitionPlanner, RaftFleetPartitionPoll,
    RaftFleetPartitionPressure, RaftFleetPartitionRecommendation, RaftFleetPartitionScheduler,
    RaftFleetPartitionService, RaftFleetPartitionServiceOptions, RaftFleetPartitionServiceStatus,
    RaftFleetPendingMaintenance, RaftFleetPendingPark, RaftFleetPreparedRecoveryRange,
    RaftFleetRegisterNode, RaftFleetRepair, RaftFleetReplicaRow, RaftFleetScaleInProgress,
    RaftFleetStatus, RaftFleetTransitionActivation, RaftFleetTransitionActivationPosition,
    RaftFleetTransitionActivationRequest, RaftFleetTransitionAdmission,
    RaftFleetTransitionAdmissionRequest, RaftFleetTransitionArchiveVerification,
    RaftFleetTransitionBasis, RaftFleetTransitionCancel, RaftFleetTransitionCancellation,
    RaftFleetTransitionChild, RaftFleetTransitionChildSetup, RaftFleetTransitionChildSetupRequest,
    RaftFleetTransitionChildSetupResult, RaftFleetTransitionChildStep,
    RaftFleetTransitionExecutionRequest, RaftFleetTransitionGroup, RaftFleetTransitionPartition,
    RaftFleetTransitionPreparation, RaftFleetTransitionPrepareRequest,
    RaftFleetTransitionPublication, RaftFleetTransitionPublishRequest,
    RaftFleetTransitionRecoveryBasis, RaftFleetTransitionRecoverySelection,
    RaftFleetTransitionResume, RaftFleetTransitionResumeAcceptance, RaftFleetTransitionResumeStep,
    RaftFleetTransitionSealAuthorization, RaftFleetTransitionSealRequest,
    RaftFleetTransitionService, RaftFleetTransitionServiceOptions,
    RaftFleetTransitionServiceStatus, RaftFleetTransitionSourceArchive,
    RaftFleetTransitionSourceCut, RaftFleetTransitionSourceRetirement,
    RaftFleetTransitionSourceSeal, RaftFleetTransitionSourceSealRequest, RaftFleetTransitionStatus,
    RaftFleetVerificationBlocker, RaftFleetVerificationReason, RaftFleetVerificationStage,
    RaftFleetVerifiedTransitionRecovery, RaftFleetWakeStatus, RaftFleetWitness,
};
pub use raft::{
    RaftFleetStableRecoveryAdmission, RaftFleetStableRecoveryBasis, RaftFleetStableRecoveryRequest,
    RaftFleetStableRecoverySources,
};
pub use raft_stop::{RaftStopHandoff, RaftStopOwners, RaftStopProof};
mod routing;
mod websockets;
mod workflows;
pub use crate::application::workflow::OperatorAction as WorkflowAction;

pub use inventory::{
    ApplicationView, BindingView, CellView, EventBindingView, NodeView, Page, PageRequest,
};

pub use crate::refusal::FailedChange;

use crate::bucket::Bucket;
use crate::operator_cell::{Reachable, Subject};
use crate::refusal::unsent;
use anyhow::{anyhow, ensure, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;

/// Explicit transport policy. Library construction never reads CLI options.
///
/// A failed change may still have been made. [`FailedChange::of`] says what its
/// error proves.
#[derive(Clone)]
pub struct FleetClient {
    bucket: Bucket,
    allow_public_peers: bool,
    supervisor: Option<std::path::PathBuf>,
    raft: Option<RaftFleetControl>,
    declared: Option<std::sync::Arc<[crate::protocol::Manifest]>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueAction {
    Info,
    Peek,
    Pause,
    Resume,
    Redrive,
    Purge,
}

impl FleetClient {
    pub fn new(bucket: Bucket, allow_public_peers: bool) -> Self {
        Self {
            bucket,
            allow_public_peers,
            supervisor: None,
            raft: None,
            declared: None,
        }
    }

    /// Install trusted Raft coordination and namespace handles explicitly.
    /// Ordinary management clients retain no Raft mutation capability.
    pub fn with_raft_fleet(mut self, control: RaftFleetControl) -> Self {
        self.raft = Some(control);
        self
    }

    /// Serve this complete application inventory instead of bucket deployment
    /// pointers, for hosts that compile their applications rather than adopt
    /// published packages, such as Raft cell groups. Manifests are trusted
    /// server configuration; the first one is the fleet's primary application.
    pub fn with_declared_applications(
        mut self,
        manifests: Vec<crate::protocol::Manifest>,
    ) -> Result<Self> {
        ensure!(
            (1..=64).contains(&manifests.len()),
            "declare between 1 and 64 applications"
        );
        let mut names = std::collections::BTreeSet::new();
        for manifest in &manifests {
            ensure!(
                inventory::valid_application_name(&manifest.script_name)
                    && names.insert(manifest.script_name.as_str()),
                "invalid or duplicate declared application {}",
                manifest.script_name
            );
        }
        self.declared = Some(manifests.into());
        Ok(self)
    }

    pub fn raft_fleet(&self) -> Option<&RaftFleetControl> {
        self.raft.as_ref()
    }

    async fn call(&self, scope: String, name: Option<&str>, body: Value) -> Result<Value> {
        self.route(scope, name)
            .await
            .map_err(unsent)?
            .call(body)
            .await
    }

    /// Finds the nodes that can carry a request to a cell, and sends nothing yet.
    async fn route(&self, scope: String, name: Option<&str>) -> Result<Reachable> {
        let entrances = self.routing_entrances(&scope).await?;
        let subject = Subject {
            noun: "resource",
            source: "dashboard",
            timeout: Duration::from_secs(30),
        };
        Ok(
            Reachable::from_entrances(&self.bucket, subject, scope, name, entrances)
                .await?
                .with_response_limit(8 * 1024 * 1024),
        )
    }

    /// SQL is authorized by the host before calling this method. Database
    /// identity comes from a declared binding, not a browser-supplied scope.
    pub async fn sql(&self, database: &str, sql: &str, readonly: bool) -> Result<Value> {
        ensure!(
            !sql.trim().is_empty() && sql.len() <= 64 * 1024,
            unsent(anyhow!("SQL must contain 1–65536 bytes"))
        );
        let result = self
            .call(
                crate::engine_api::sql_cell_scope(database),
                None,
                json!({"console": {"sql": sql, "readonly": readonly}}),
            )
            .await?;
        ensure!(result["count"].is_u64() && result["results"].is_array(), "node does not support the dashboard SQL console response; inspect the operation before retrying");
        Ok(result)
    }

    pub async fn sql_migrations(&self, database: &str, table: &str, after: u64) -> Result<Value> {
        ensure!(
            cellule_native::sql::valid_migrations_table(table),
            "invalid migration table"
        );
        let result = self
            .call(
                crate::engine_api::sql_cell_scope(database),
                None,
                json!({"console_migrations":{"table":table,"after":after}}),
            )
            .await?;
        ensure!(
            result["items"].is_array() && result["exists"].is_boolean() && result["table"] == table,
            "node does not support dashboard migration history"
        );
        Ok(result)
    }

    pub async fn kv_list(&self, namespace: &str, prefix: &str, after: &str) -> Result<Value> {
        ensure!(
            prefix.len() <= 512 && after.len() <= 512,
            "key filter is too long"
        );
        self.call(
            crate::engine_api::kv_cell_scope(namespace, 0),
            None,
            json!({"op": "list", "prefix": prefix, "after": after, "limit": 100}),
        )
        .await
    }

    pub async fn kv_get(&self, namespace: &str, key: &str) -> Result<Value> {
        self.call(
            crate::engine_api::kv_cell_scope(
                namespace,
                cellule_logic::kv::shard_of(key, cellule_logic::kv::SHARDS),
            ),
            None,
            json!({"op": "get", "key": key}),
        )
        .await
    }

    pub async fn kv_put(
        &self,
        namespace: &str,
        key: &str,
        bytes: Vec<u8>,
        metadata: Option<Value>,
        expiration_ttl: Option<u64>,
    ) -> Result<Value> {
        use base64::Engine;
        kv::check_key(key)?;
        ensure!(
            bytes.len() <= 1024 * 1024,
            unsent(anyhow!("dashboard values are limited to 1 MiB"))
        );
        let large = bytes.len() > cellule_logic::kv::MAX_INLINE_VALUE_BYTES;
        self.call(
            crate::engine_api::kv_cell_scope(namespace, cellule_logic::kv::shard_of(key, cellule_logic::kv::SHARDS)),
            None,
            json!({
                "op": if large { "put-base64" } else { "put" },
                "key": key,
                "value": if large { Value::String(base64::engine::general_purpose::STANDARD.encode(&bytes)) } else { json!(bytes) },
                "tag": "bytes", "metadata": metadata.map(|v| v.to_string()),
                "expirationTtl": expiration_ttl,
            }),
        )
        .await
    }

    pub async fn kv_delete(&self, namespace: &str, key: &str) -> Result<Value> {
        self.call(
            crate::engine_api::kv_cell_scope(
                namespace,
                cellule_logic::kv::shard_of(key, cellule_logic::kv::SHARDS),
            ),
            None,
            json!({"op": "delete", "keys": [key]}),
        )
        .await
    }

    pub async fn queue(&self, queue: &str, action: QueueAction, limit: u32) -> Result<Value> {
        ensure!(
            (1..=100).contains(&limit),
            unsent(anyhow!("limit must be between 1 and 100"))
        );
        self.call(
            crate::engine_api::queue_cell_scope(queue),
            Some(queue),
            json!({"op": action, "limit": limit, "console": true}),
        )
        .await
    }

    /// Only a signed probe establishes current reachability. A live lease is
    /// advisory observation and must not be presented as that proof.
    pub async fn probe(&self, node: &str) -> Result<Value> {
        ensure!(valid_node_id(node), "invalid node ID");
        let lease = crate::fleet::live_node_lease(&self.bucket, node)
            .await?
            .ok_or_else(|| anyhow::anyhow!("node lease expired"))?;
        let address = crate::startup::parse_advertise(&lease.addr)?;
        ensure!(
            self.allow_public_peers || !address.is_public_ip(),
            "public peer addresses are disabled"
        );
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(5))
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        let auth = crate::peer_auth::PeerAuth::new(
            crate::peer_auth::load_existing(&self.bucket).await?,
            "dashboard",
        )?;
        crate::peer_probe::probe(&http, &lease, &auth).await?;
        Ok(
            json!({"node": node, "generation": lease.generation, "reachable": true, "observed_at": crate::ownership_store::now_ms()}),
        )
    }
}

fn valid_node_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
}
