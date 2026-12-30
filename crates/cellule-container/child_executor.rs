// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bounded provider operations for authenticated, independently owned children.
use crate::{Adapter, Cancelled, Fencing, Limits, Operation, Provider, Session, Validation};
use anyhow::{ensure, Result};
use cellule::sdk::{
    containers::{
        BindingIntent, BindingJournal, BindingObservation, DeleteSafety, SandboxExecutor,
        SandboxFailure, SandboxFailureKind,
    },
    Context, HandlerFuture,
};
use serde_json::Value;
use std::sync::Arc;

/// Registers a provider for a dedicated `Application::sandbox_executor` class.
/// Include account, image, policy and provider settings in the host-supplied
/// configuration digest. Never put credentials in the digest's source manifest.
/// Each operation gets a fresh invocation session; no process/socket handles
/// cross child calls. All binary bodies and combined output are bounded to 64 KiB.
#[derive(Clone)]
pub struct ChildExecutor {
    adapter: Adapter,
    configuration: String,
    limits: Limits,
    managed: bool,
}

impl ChildExecutor {
    /// Enable one host-managed execution per native child generation.
    /// The configuration digest must cover this permission and the native profile.
    pub fn native_with_executions(configuration_digest: String) -> Result<Self> {
        let mut executor = Self::new(Arc::new(crate::Native), configuration_digest)?;
        executor.managed = true;
        Ok(executor)
    }

    pub fn new(provider: Arc<dyn Provider>, configuration_digest: String) -> Result<Self> {
        ensure!(
            configuration_digest.len() == 64
                && configuration_digest
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)),
            "invalid sandbox executor configuration digest"
        );
        for operation in [Operation::Start, Operation::Reconcile, Operation::Destroy] {
            ensure!(
                provider.operations().contains(&operation),
                "sandbox executor requires start, reconcile and destroy"
            );
        }
        ensure!(
            provider.fencing() == Fencing::NativeCell
                || provider.maintenance_backend().is_some_and(
                    |backend| backend.delete_safety() == DeleteSafety::RevalidateExactResource
                ),
            "sandbox executor requires repeat-safe exact-resource cleanup"
        );
        Ok(Self {
            adapter: Adapter::new(provider),
            configuration: configuration_digest,
            managed: false,
            limits: Limits {
                max_body_bytes: 64 * 1024,
            },
        })
    }

    // A direct provider can lose the create response after reserving a fresh
    // generation. Re-enter lifecycle admission only for observation. No error
    // here can turn the original uncertainty into permission to retry.
    async fn confirm_start(
        &self,
        context: &Context,
        session: &Session,
        journal: BindingJournal,
    ) -> Option<Value> {
        let pending = journal.load(context).ok()??.record;
        if pending.intent != BindingIntent::Running
            || pending.observation != BindingObservation::Pending
            || pending.generation != 1
        {
            return None;
        }
        journal.check_retention(context).ok()?;
        let observed = session
            .execute(
                context,
                Operation::Reconcile,
                serde_json::json!({}),
                &self.limits,
            )
            .await
            .ok()?;
        journal.check_retention(context).ok()?;
        let current = journal.load(context).ok()??.record;
        let generation = pending.generation.to_string();
        (observed["state"] == "running"
            && observed["generation"] == generation
            && current.generation == pending.generation
            && current.request_id == pending.request_id
            && current.intent == BindingIntent::Running
            && current.observation == BindingObservation::Confirmed)
            .then_some(Value::String(generation))
    }
}

fn bounded(operation: Operation) -> bool {
    matches!(
        operation,
        Operation::Capabilities
            | Operation::Running
            | Operation::Start
            | Operation::Reconcile
            | Operation::Destroy
            | Operation::ExecOutput
            | Operation::ReadFile
            | Operation::WriteFile
            | Operation::StatFile
            | Operation::ListFiles
            | Operation::WaitPort
            | Operation::Fetch
    )
}

impl SandboxExecutor for ChildExecutor {
    fn requires_native_capacity(&self) -> bool {
        self.adapter.provider().fencing() == Fencing::NativeCell
    }

    fn managed_executions(&self) -> bool {
        self.managed
    }

    fn configuration_digest(&self) -> &str {
        &self.configuration
    }

    fn execute(
        self: Arc<Self>,
        context: Context,
        operation: String,
        input: Value,
    ) -> HandlerFuture<Value> {
        Box::pin(async move {
            let operation = Operation::parse(&operation).map_err(|_| SandboxFailure {
                kind: SandboxFailureKind::Refused,
            })?;
            ensure!(
                bounded(operation),
                SandboxFailure {
                    kind: SandboxFailureKind::Refused
                }
            );
            let provider = self.adapter.provider();
            // An existing journal might belong to an earlier start with
            // different parameters. It cannot prove this call succeeded.
            let fresh = match (operation, provider.fencing(), provider.binding_name()) {
                (Operation::Start, Fencing::LocalChecksAndExpiry, Some(binding)) => {
                    BindingJournal::open(&context, binding)
                        .ok()
                        .filter(|journal| matches!(journal.load(&context), Ok(None)))
                }
                _ => None,
            };
            let session = self.adapter.session();
            let result = session
                .execute(&context, operation, input, &self.limits)
                .await;
            match result {
                Ok(value) if operation == Operation::Capabilities => {
                    let mut capabilities: crate::Capabilities = serde_json::from_value(value)?;
                    capabilities
                        .operations
                        .retain(|name| Operation::parse(name).is_ok_and(bounded));
                    capabilities.synchronous_running = false;
                    capabilities.queued_lifecycle = false;
                    capabilities.max_resources = Some(0);
                    Ok(serde_json::to_value(capabilities)?)
                }
                Ok(value) => Ok(value),
                Err(error) => {
                    let kind = if error.is::<cellule::container::CapacityExceeded>() {
                        SandboxFailureKind::Capacity
                    } else if error.is::<Validation>()
                        || error
                            .downcast_ref::<Cancelled>()
                            .is_some_and(Cancelled::before_dispatch)
                    {
                        SandboxFailureKind::Refused
                    } else {
                        if let Some(journal) = fresh.filter(|_| !error.is::<Cancelled>()) {
                            if let Some(generation) =
                                self.confirm_start(&context, &session, journal).await
                            {
                                return Ok(generation);
                            }
                        }
                        SandboxFailureKind::Unknown
                    };
                    Err(SandboxFailure { kind }.into())
                }
            }
        })
    }
}
