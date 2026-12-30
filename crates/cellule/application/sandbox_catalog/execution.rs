// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Host-selected child executors and bounded authenticated calls.
use super::{SandboxAllocation, SandboxAllocationState, SandboxCatalog, SandboxParentState};
use crate::application::{Context, HandlerFuture};
use crate::runtime::sandbox_execution::{Action, Authority, Identity, Reply};
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::sync::Arc;

pub const MAX_SANDBOX_MESSAGE_BYTES: usize = 256 * 1024;

/// Host registration for a dedicated execution class. Ordinary application
/// dispatch to this class is refused. Every call gets fresh child event authority.
/// Destroy must prove exact-resource retirement and be safe to repeat after
/// revalidation. An unknown create or command must never be replayed internally.
pub trait SandboxExecutor: Send + Sync + 'static {
    /// Stable digest of provider/account/image/policy configuration, without secrets.
    fn configuration_digest(&self) -> &str;

    /// Native placement requires an Engine even for observations and cleanup.
    /// Only creation needs a free instance slot. A live owner stays authoritative.
    fn requires_native_capacity(&self) -> bool {
        false
    }

    /// Opt in to host-managed noninteractive commands for dedicated native children.
    /// Include this permission in the registered configuration digest.
    fn managed_executions(&self) -> bool {
        false
    }

    fn execute(
        self: Arc<Self>,
        context: Context,
        operation: String,
        input: Value,
    ) -> HandlerFuture<Value>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SandboxFailureKind {
    Capacity,
    Refused,
    Unknown,
}

/// A returned refusal describes this operation. A lost transport reply remains
/// unknown, even if the destination may have refused before provider effects.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SandboxFailure {
    pub kind: SandboxFailureKind,
}

impl std::fmt::Display for SandboxFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self.kind {
            SandboxFailureKind::Capacity => "sandbox capacity refused before provider submission",
            SandboxFailureKind::Refused => "sandbox operation refused before provider submission",
            SandboxFailureKind::Unknown => "sandbox outcome requires reconciliation",
        })
    }
}

impl std::error::Error for SandboxFailure {}

pub(crate) fn digest(parameters: &Value) -> Result<String> {
    // Feature unification can enable serde_json's insertion-ordered maps.
    // Sort recursively so the identity never depends on input key order.
    let mut ordered = parameters.clone();
    ordered.sort_all_objects();
    let encoded = serde_json::to_vec(&ordered)?;
    ensure!(
        encoded.len() <= MAX_SANDBOX_MESSAGE_BYTES,
        "sandbox message exceeds byte limit"
    );
    Ok(hex::encode(Sha256::digest(encoded)))
}

pub(super) fn registration(context: &Context, scope: &str) -> Result<(String, bool)> {
    if context.raft_storage.is_some() {
        let source = crate::storage::capture_raft_dispatch()?
            .ok_or(crate::application::consensus::CommandFailure::UnsupportedCapability)?
            .binding_source()?;
        return Ok((
            source
                .host
                .sandbox_configuration(&source.history, source.configuration, scope)?,
            false,
        ));
    }
    let class = scope
        .split_once(':')
        .ok_or_else(|| anyhow::anyhow!("sandbox target has no class"))?
        .0;
    let executor = context
        .worker_config
        .native_application
        .as_ref()
        .and_then(|app| app.sandbox_executor(class))
        .ok_or_else(|| anyhow::anyhow!("sandbox executor is not registered"))?;
    Ok((
        executor.configuration_digest().into(),
        executor.requires_native_capacity(),
    ))
}

impl SandboxCatalog {
    /// Reserve and start one named child in a host-configured execution class.
    /// A repeated call consults the child's durable creation intent; it cannot
    /// replay an entered create. Proven capacity refusal permits a later retry.
    /// Shared-group Ready metadata remains private to the calling command until
    /// its next gated source effect, explicit checkpoint or final output proof.
    /// Use `confirm_ready` when a separate parent checkpoint is required.
    pub fn start_child(
        &self,
        context: &Context,
        name: &str,
        binding: &str,
        parameters: Value,
    ) -> HandlerFuture<SandboxAllocation> {
        let catalog = self.clone();
        let context = context.clone();
        let name = name.to_string();
        let binding = binding.to_string();
        Box::pin(async move {
            let digest = digest(&parameters)?;
            let target = context
                .namespace(&binding)?
                .id_from_name("configuration")
                .scope();
            let (configuration, _) = registration(&context, &target)?;
            let reserved = if context.raft_storage.is_some() {
                // No reservation has escaped to application code. The owned
                // binding gate below proves it together with the original RPC
                // intent, at the source minimum, before any target I/O.
                let (parent, reservation) = catalog.prepare_reservation(
                    &context,
                    &name,
                    &binding,
                    &digest,
                    Some(&configuration),
                )?;
                catalog.current(&context, &parent, Some(&reservation.allocation))?;
                reservation.allocation
            } else {
                catalog
                    .reserve_registered(&context, &name, &binding, &digest, Some(&configuration))
                    .await?
                    .allocation
            };
            catalog
                .call_child(&context, &reserved, Action::Start, parameters)
                .await?;
            // Re-read: a concurrent parent retirement/deletion closes this
            // acknowledgement even if the child accepted the earlier start.
            let current = catalog
                .get(&context, &name)?
                .ok_or_else(|| anyhow::anyhow!("sandbox reservation disappeared"))?;
            ensure!(
                current.generation == reserved.generation,
                "sandbox generation changed during startup"
            );
            if context.raft_storage.is_some() {
                // The child receipt and private binding completion are already
                // verified. Prove Ready with the next source effect or final
                // command output, rather than forcing a second S3 gate first.
                // Explicit confirm_ready retains its independently awaited sync.
                let (parent, allocation) = catalog.prepare_transition(
                    &context,
                    &current,
                    SandboxAllocationState::Ready,
                )?;
                catalog.current(&context, &parent, Some(&allocation))?;
                Ok(allocation)
            } else {
                catalog.confirm_ready(&context, &current).await
            }
        })
    }

    /// Observe the same child/provider identity without creating or resuming it.
    pub fn inspect_child(
        &self,
        context: &Context,
        expected: &SandboxAllocation,
    ) -> HandlerFuture<Value> {
        self.call_child(context, expected, Action::Inspect, serde_json::json!({}))
    }

    /// Execute a bounded operation without exporting invocation-local handles.
    /// Commands are never retried automatically after a lost response.
    pub fn execute_child(
        &self,
        context: &Context,
        expected: &SandboxAllocation,
        operation: &str,
        input: Value,
    ) -> HandlerFuture<Value> {
        self.call_child(
            context,
            expected,
            Action::Call {
                operation: operation.into(),
            },
            input,
        )
    }

    /// Persist cleanup intent, then delete the exact child. Failed or cancelled
    /// cleanup remains scheduled independently of the application's alarm.
    pub fn destroy_child(
        &self,
        context: &Context,
        expected: &SandboxAllocation,
    ) -> HandlerFuture<SandboxAllocation> {
        let catalog = self.clone();
        let context = context.clone();
        let expected = expected.clone();
        Box::pin(async move {
            let result = async {
                let deleting = if context.raft_storage.is_some() {
                    // Include deletion intent and any maintenance retry claim
                    // in the binding's original source input proof. Nothing
                    // escapes this owned call before that gate; a lost proof
                    // retains the same discovery and minimum durability.
                    let (parent, allocation) = catalog.prepare_transition(
                        &context,
                        &expected,
                        SandboxAllocationState::Deleting,
                    )?;
                    catalog.current(&context, &parent, Some(&allocation))?;
                    allocation
                } else {
                    catalog.begin_delete(&context, &expected).await?
                };
                catalog
                    .call_child(&context, &deleting, Action::Destroy, serde_json::json!({}))
                    .await?;
                catalog.confirm_deleted(&context, &deleting).await
            }
            .await;
            if result.is_err() {
                // A concurrent cleanup can confirm this exact generation while
                // this call awaits RPC/durability. Its committed tombstone is
                // positive evidence; an error or an absent record is not.
                if let Some(current) = catalog.get(&context, &expected.name)? {
                    let mut retired = expected;
                    retired.state = SandboxAllocationState::Deleted;
                    retired.revision = current.revision;
                    if current == retired {
                        context.storage()?.sync().await?;
                        ensure!(
                            catalog.get(&context, &current.name)?.as_ref() == Some(&current),
                            "sandbox replacement raced deletion acknowledgement"
                        );
                        return Ok(current);
                    }
                }
            }
            result
        })
    }

    pub(crate) fn call_child(
        &self,
        context: &Context,
        expected: &SandboxAllocation,
        action: Action,
        input: Value,
    ) -> HandlerFuture<Value> {
        let prepared: Result<_> = (|| {
            let scope = self.check(context)?;
            ensure!(
                self.get(context, &expected.name)?.as_ref() == Some(expected),
                "sandbox allocation checkpoint changed"
            );
            let parent = self
                .parent(context)?
                .ok_or_else(|| anyhow::anyhow!("sandbox parent missing"))?;
            let cleanup = matches!(action, Action::Destroy);
            ensure!(
                if cleanup {
                    expected.state == SandboxAllocationState::Deleting
                } else {
                    parent.state == SandboxParentState::Active
                        && matches!(
                            expected.state,
                            SandboxAllocationState::Reserved | SandboxAllocationState::Ready
                        )
                },
                "sandbox lifecycle refuses operation"
            );
            action.validate()?;
            digest(&input)?;
            let (configuration, native_capacity) =
                registration(context, &expected.execution_scope)?;
            let identity = Identity::new(scope, &parent, expected, &configuration)?;
            let storage_scope = if context.raft_storage.is_some() {
                crate::storage::RAFT_STORAGE_SCOPE
            } else {
                scope
            };
            crate::storage::sandbox_work::check_registration(
                storage_scope,
                expected,
                &configuration,
            )?;
            let authority = Authority::new(identity, action, native_capacity)?;
            // Shared event_rpc stages its exact binding intent and proves all
            // source writes before constructing target I/O. An earlier flush
            // would split that atomic input into two S3 checkpoints. Fleet
            // dispatch retains its explicit parent checkpoint.
            let flush = if context.raft_storage.is_some() {
                None
            } else {
                Some(context.storage()?.confirm_checkpoint())
            };
            Ok((authority, flush))
        })();
        let catalog = self.clone();
        let context = context.clone();
        let expected = expected.clone();
        Box::pin(async move {
            let (authority, flush) = prepared?;
            if let Some(flush) = flush {
                flush.await?;
            }
            catalog.check(&context)?;
            ensure!(
                catalog.get(&context, &expected.name)?.as_ref() == Some(&expected),
                "sandbox allocation changed before dispatch"
            );
            if !matches!(authority.action(), Action::Destroy) {
                ensure!(
                    catalog
                        .parent(&context)?
                        .is_some_and(|parent| parent.state == SandboxParentState::Active),
                    "sandbox parent admission closed"
                );
            }
            let cleanup = matches!(authority.action(), Action::Destroy);
            let result = if let Some(history) = super::shared::parent_history(&context)? {
                let shared = super::shared::Authority::new(&history, authority)?;
                crate::application::cell_bindings::event_rpc(
                    &context,
                    expected.execution_scope.clone(),
                    Some(expected.execution_name.clone()),
                    crate::runtime::sandbox_execution::METHOD.into(),
                    crate::engine_api::RpcData::Json(serde_json::to_string(&input)?),
                    crate::application::consensus::native_event_rpc::Authority::Sandbox(shared),
                )
                .await?
            } else {
                crate::native_worker::sandbox_rpc(
                    &context,
                    authority,
                    expected.execution_name.clone(),
                    input,
                )
                .await?
            };
            catalog.check(&context)?;
            ensure!(
                catalog.get(&context, &expected.name)?.as_ref() == Some(&expected),
                "sandbox allocation changed while awaiting child reply"
            );
            if !cleanup {
                ensure!(
                    catalog
                        .parent(&context)?
                        .is_some_and(|parent| parent.state == SandboxParentState::Active),
                    "sandbox parent admission closed while awaiting child reply"
                );
            }
            let reply: Reply =
                serde_json::from_value(crate::application::decode_rpc(&result)?.to_json()?)?;
            match reply {
                Reply::Success(value) => Ok(value),
                Reply::Failure(failure) => Err(failure.into()),
            }
        })
    }
}
