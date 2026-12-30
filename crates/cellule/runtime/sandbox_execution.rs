// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Private, peer-authenticated child execution; ordinary RPC cannot mint authority.
use super::sandbox_command;
use crate::application::{containers::*, Context, Invocation, Output};
use crate::storage::sandbox_children as children;
use anyhow::{ensure, Context as _, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub(crate) const METHOD: &str = "__sandboxExecute";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Identity {
    pub parent_scope: String,
    pub parent_incarnation: String,
    pub name: String,
    pub generation: u64,
    pub execution_scope: String,
    pub parameters_digest: String,
    pub configuration_digest: String,
}

impl Identity {
    pub(crate) fn new(
        scope: &str,
        parent: &SandboxParent,
        allocation: &SandboxAllocation,
        configuration: &str,
    ) -> Result<Self> {
        ensure!(
            scope == parent.scope && parent.incarnation == allocation.parent_incarnation,
            "sandbox parent identity mismatch"
        );
        let identity = Self {
            parent_scope: scope.into(),
            parent_incarnation: parent.incarnation.clone(),
            name: allocation.name.clone(),
            generation: allocation.generation,
            execution_scope: allocation.execution_scope.clone(),
            parameters_digest: allocation.parameters_digest.clone(),
            configuration_digest: configuration.into(),
        };
        identity.validate()?;
        Ok(identity)
    }

    pub(crate) fn validate(&self) -> Result<()> {
        use crate::application::sandbox_catalog::values;
        for scope in [&self.parent_scope, &self.execution_scope] {
            ensure!(
                cellule_logic::cell::valid_cell_scope(scope) && scope.contains(':'),
                "invalid sandbox authority scope"
            );
        }
        ensure!(
            self.parent_scope != self.execution_scope,
            "sandbox cannot be its own parent"
        );
        values::name(&self.name)?;
        ensure!(
            values::hex(&self.parent_incarnation, 32)
                && values::hex(&self.parameters_digest, 64)
                && values::hex(&self.configuration_digest, 64)
                && (1..=i64::MAX as u64).contains(&self.generation),
            "invalid sandbox execution identity"
        );
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Action {
    Start,
    Inspect,
    Destroy,
    Call { operation: String },
}

impl Action {
    // Only the dedicated, authenticated framework execution class can omit its
    // entry snapshot. These calls do not read Container::running; their normal
    // adapter still proves the original intent and fences every provider I/O.
    // Unknown/new operations keep observation until their contract is audited.
    pub(crate) fn requires_running_snapshot(&self) -> bool {
        match self {
            Self::Destroy => false,
            Self::Call { operation } => !matches!(
                operation.as_str(),
                "container.capabilities"
                    | "container.exec_output"
                    | "container.file.read"
                    | "container.file.write"
                    | "container.file.stat"
                    | "container.file.list"
            ),
            _ => true,
        }
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if let Self::Call { operation } = self {
            ensure!(
                sandbox_command::supports(operation)
                    || matches!(
                        operation.as_str(),
                        "container.capabilities"
                            | "container.running"
                            | "container.exec_output"
                            | "container.file.read"
                            | "container.file.write"
                            | "container.file.stat"
                            | "container.file.list"
                            | "container.port.wait_ready"
                            | "container.port.fetch"
                    ),
                "unsupported bounded sandbox operation"
            );
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
enum Kind {
    #[serde(rename = "sandbox-execution-v1")]
    Execute,
}

#[doc(hidden)]
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Authority {
    native_capacity: bool,
    kind: Kind,
    identity: Identity,
    action: Action,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NativePlacement {
    Start,
    Service,
}

impl Authority {
    pub(crate) fn new(identity: Identity, action: Action, native_capacity: bool) -> Result<Self> {
        let authority = Self {
            native_capacity,
            kind: Kind::Execute,
            identity,
            action,
        };
        authority.validate()?;
        Ok(authority)
    }

    pub(crate) fn validate(&self) -> Result<()> {
        self.identity.validate()?;
        if let Action::Call { operation } = &self.action {
            ensure!(
                self.native_capacity || !sandbox_command::supports(operation),
                "managed executions require a native child"
            );
        }
        self.action.validate()
    }

    pub(crate) fn validate_target(&self, scope: &str, method: &str) -> Result<()> {
        self.validate()?;
        ensure!(
            scope == self.identity.execution_scope && method == METHOD,
            "sandbox authority does not match its target"
        );
        Ok(())
    }

    pub(crate) fn scope(&self) -> &str {
        &self.identity.execution_scope
    }

    pub(crate) fn requires_native_capacity(&self) -> bool {
        self.native_placement() == Some(NativePlacement::Start)
    }

    pub(crate) fn native_placement(&self) -> Option<NativePlacement> {
        self.native_capacity.then_some(match self.action {
            Action::Start => NativePlacement::Start,
            _ => NativePlacement::Service,
        })
    }

    pub(crate) fn action(&self) -> &Action {
        &self.action
    }

    pub(crate) fn parent_scope(&self) -> &str {
        &self.identity.parent_scope
    }

    pub(crate) fn configuration(&self) -> &str {
        &self.identity.configuration_digest
    }

    pub(crate) fn execution_name(&self) -> Result<String> {
        crate::application::sandbox_catalog::values::execution_name(
            &self.identity.parent_scope,
            &self.identity.parent_incarnation,
            &self.identity.name,
            self.identity.generation,
        )
    }
}

#[derive(Serialize, Deserialize)]
#[serde(
    tag = "status",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub(crate) enum Reply {
    Success(Value),
    Failure(SandboxFailure),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Phase {
    Unstarted,
    Starting,
    Ready,
    Deleting,
    Deleted,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Record {
    pub identity: Identity,
    pub phase: Phase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<sandbox_command::Command>,
    pub container_spec: Option<crate::container::ContainerSpec>,
}

pub(super) async fn save(context: &Context, record: &Record) -> Result<()> {
    let scope = &context
        .identity()
        .context("sandbox child has no identity")?
        .scope;
    if context.raft_storage.is_some() {
        let authority = context
            .sandbox_authority
            .as_ref()
            .ok_or(crate::application::consensus::CommandFailure::UnsupportedCapability)?;
        crate::storage::sandbox_shared::save_child(
            &crate::application::sandbox_catalog::shared::history(context)?,
            authority.parent_digest()?,
            record,
        )?;
    } else {
        children::save(scope, record)?;
    }
    if context.raft_storage.is_none() {
        context.storage()?.sync().await?;
    }
    // Shared execution proves these private phase writes with the Container
    // adapter's mandatory input gate before any effect, or its own final output
    // gate before exposing a terminal reply. No separate phase-only S3 barrier
    // or reusable external-I/O authority is needed.

    context.check_binding_turn()?;
    Ok(())
}

async fn run(context: &Context, authority: Authority, input: Value) -> Result<Value> {
    ensure!(
        !context.worker_config.source_recovery
            || matches!(authority.action, Action::Destroy | Action::Inspect),
        "removed sandbox classes only admit cleanup and inspection"
    );
    let scope = &context
        .identity()
        .context("sandbox child has no identity")?
        .scope;
    let executor = match crate::application::sandbox_catalog::native::executor(context)? {
        Some(executor) => executor,
        None => context
            .worker_config
            .native_application
            .as_ref()
            .and_then(|app| app.sandbox_executor(&context.identity().unwrap().class))
            .context("sandbox executor is not registered")?,
    };
    ensure!(
        executor.configuration_digest() == authority.identity.configuration_digest
            && executor.requires_native_capacity() == authority.native_capacity,
        "sandbox executor configuration changed"
    );
    let lifecycle = BindingJournal::open(context, "sandbox-execution")?;
    let _guard = lifecycle.lock_lifecycle(context).await?;
    let prior = if context.raft_storage.is_some() {
        let authority = context
            .sandbox_authority
            .as_ref()
            .ok_or(crate::application::consensus::CommandFailure::UnsupportedCapability)?;
        crate::storage::sandbox_shared::child(
            &crate::application::sandbox_catalog::shared::history(context)?,
            authority.parent_digest()?,
        )?
    } else {
        children::load(scope)?
    };
    if let Some(prior) = &prior {
        ensure!(
            prior.identity == authority.identity,
            "sandbox child belongs to another parent or configuration"
        );
    }
    let attach = prior.is_none();
    let mut record = prior.unwrap_or(Record {
        container_spec: context
            .worker_config
            .containers
            .iter()
            .find(|spec| scope.starts_with(&format!("{}:", spec.class_name)))
            .cloned(),
        command: None,
        identity: authority.identity,
        phase: Phase::Unstarted,
    });
    // The first start binds the full identity with Starting before provider
    // entry. A destroy arriving first binds it with the Deleted tombstone.
    // Neither needs a separate Unstarted checkpoint under the lifecycle lock.
    if attach && !matches!(authority.action, Action::Start | Action::Destroy) {
        save(context, &record).await?;
    }
    if context.worker_config.source_recovery
        && executor.requires_native_capacity()
        && !matches!(record.phase, Phase::Unstarted | Phase::Deleted)
    {
        let spec = record
            .container_spec
            .clone()
            .context("native cleanup specification missing")?;
        crate::container::engine()
            .await?
            .attach_retained(scope, std::sync::Arc::new(spec))
            .await?;
    }
    match authority.action {
        Action::Start => {
            ensure!(
                !executor.requires_native_capacity() || record.container_spec.is_some(),
                SandboxFailure {
                    kind: SandboxFailureKind::Refused
                }
            );
            ensure!(
                crate::application::sandbox_catalog::execution::digest(&input)?
                    == record.identity.parameters_digest,
                "sandbox start parameters changed"
            );
            match record.phase {
                Phase::Ready => {
                    let observed = executor
                        .execute(context.clone(), "container.reconcile".into(), json!({}))
                        .await?;
                    if observed["state"] == "running" {
                        return Ok(json!({"state":"ready"}));
                    }
                    return Err(SandboxFailure {
                        kind: SandboxFailureKind::Unknown,
                    }
                    .into());
                }
                Phase::Unstarted => {}
                _ => {
                    return Err(SandboxFailure {
                        kind: SandboxFailureKind::Unknown,
                    }
                    .into())
                }
            }
            record.phase = Phase::Starting;
            save(context, &record).await?;
            match executor
                .execute(context.clone(), "container.start".into(), input)
                .await
            {
                Ok(_) => {
                    record.phase = Phase::Ready;
                    save(context, &record).await?;
                    Ok(json!({"state":"ready"}))
                }
                Err(error) => {
                    if error
                        .downcast_ref::<SandboxFailure>()
                        .is_some_and(|failure| failure.kind != SandboxFailureKind::Unknown)
                    {
                        record.phase = Phase::Unstarted;
                        save(context, &record).await?;
                    }
                    Err(error)
                }
            }
        }
        Action::Inspect => {
            if record.phase == Phase::Deleted {
                return Ok(json!({"state":"deleted"}));
            }
            let observed = executor
                .execute(context.clone(), "container.reconcile".into(), json!({}))
                .await?;
            if observed["state"] == "running" && record.phase == Phase::Starting {
                record.phase = Phase::Ready;
                save(context, &record).await?;
            }
            Ok(json!({"state":record.phase,"provider":observed}))
        }
        Action::Destroy => {
            if record.phase == Phase::Deleted {
                return Ok(json!({"state":"deleted"}));
            }
            if record.phase == Phase::Unstarted {
                // This terminal write also preserves the proof that provider
                // creation never entered; a crash cannot lose that distinction.
                record.phase = Phase::Deleted;
                save(context, &record).await?;
                return Ok(json!({"state":"deleted"}));
            }
            record.phase = Phase::Deleting;
            save(context, &record).await?;
            executor
                .execute(context.clone(), "container.destroy".into(), json!({}))
                .await?;
            record.phase = Phase::Deleted;
            save(context, &record).await?;
            Ok(json!({"state":"deleted"}))
        }
        Action::Call { operation } => {
            ensure!(
                record.phase == Phase::Ready,
                "sandbox is not ready for commands"
            );
            let managed = context.raft_storage.is_none()
                && executor.requires_native_capacity()
                && executor.managed_executions();
            if sandbox_command::supports(&operation) {
                ensure!(
                    managed,
                    SandboxFailure {
                        kind: SandboxFailureKind::Refused
                    }
                );
                return sandbox_command::run(context, &mut record, &operation, input).await;
            }
            let capabilities = managed && operation == "container.capabilities";
            let mut value = executor.execute(context.clone(), operation, input).await?;
            if capabilities {
                value["operations"]
                    .as_array_mut()
                    .context("missing child operations")?
                    .extend(sandbox_command::OPERATIONS.map(Value::from));
            }
            Ok(value)
        }
    }
}

pub(crate) async fn invoke(
    context: Context,
    invocation: Invocation,
    authority: Authority,
) -> Result<Output> {
    context.check_binding_turn()?;
    let Invocation::CellRpc { method, args } = invocation else {
        anyhow::bail!("sandbox execution requires RPC");
    };
    authority.validate_target(
        &context
            .identity()
            .context("sandbox child identity missing")?
            .scope,
        &method,
    )?;
    ensure!(
        args.payload_bytes() <= MAX_SANDBOX_MESSAGE_BYTES,
        "sandbox request exceeds byte limit"
    );
    let input = crate::application::decode_rpc(&args)?.to_json()?;
    crate::application::sandbox_catalog::execution::digest(&input)?;
    let destroy = matches!(authority.action, Action::Destroy);
    let reply = match run(&context, authority, input).await {
        Ok(value) => {
            if destroy && context.raft_storage.is_none() {
                crate::storage::sandbox_erasure::prepare(&context.identity().unwrap().scope)?;
                crate::application::sandbox_catalog::maintenance::publish(&context)?;
                context.storage()?.sync().await?;
            }
            Reply::Success(value)
        }
        Err(error) => {
            tracing::debug!(target: "cellule::sandbox::execution", error = ?error, "sandbox execution deferred or failed");
            Reply::Failure(error.downcast_ref::<SandboxFailure>().cloned().unwrap_or(
                SandboxFailure {
                    kind: SandboxFailureKind::Unknown,
                },
            ))
        }
    };
    let value = serde_json::to_value(reply)?;
    crate::application::sandbox_catalog::execution::digest(&value)?;
    Ok(Output::Rpc(crate::application::encode_rpc(
        &cellule_native::clone::StructuredValue::from_json(value)?,
    )?))
}

/// Exact authenticated destroy retries survive removal of the child's SQLite.
/// No other operation or generation can use the permanent receipt.
pub(crate) async fn retired_reply(
    runtime: Option<&crate::runtime::RuntimeManager>,
    authority: Option<&crate::runtime::RpcAuthority>,
) -> Result<Option<crate::engine_api::RpcData>> {
    let (Some(runtime), Some(crate::runtime::RpcAuthority::Sandbox(authority))) =
        (runtime, authority)
    else {
        return Ok(None);
    };
    let Some(record) = runtime.retirements.get(authority.scope()).await? else {
        return Ok(None);
    };
    ensure!(
        matches!(authority.action, Action::Destroy)
            && record.evidence
                == crate::cell_runtime::retirement::Evidence::child(&authority.identity)?,
        "sandbox has been permanently retired"
    );
    Ok(Some(crate::engine_api::RpcData::Json(
        serde_json::to_string(&Reply::Success(json!({"state":"deleted"})))?,
    )))
}

#[cfg(test)]
#[path = "sandbox_execution_tests.rs"]
mod tests;
