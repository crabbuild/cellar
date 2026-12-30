// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Normal provider sessions backed by independently durable execution ownership.
pub mod docker;
mod endpoint;
mod leased_relay;
mod lifecycle;
mod native;
mod outbound;
mod port_stream;
mod preparation;
mod protocol;
pub mod remote;
mod session;
pub mod volume;
use crate::{
    Environment, Fencing, Limits, Operation, PreparedProviderCall, Provider, ProviderFuture,
    ProviderSession,
};
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::{containers::*, Context};
pub use endpoint::ControllerEndpoint;
pub use lifecycle::OperationRefused;
pub use native::NativeContainerAdapter;
pub use outbound::OutboundMailbox;
pub use protocol::{Reply, Request};
pub use session::SessionFailure;
use std::sync::{Arc, OnceLock};

const OPERATIONS: &[Operation] = &[
    Operation::Start,
    Operation::Destroy,
    Operation::Reconcile,
    Operation::Running,
    Operation::Monitor,
    Operation::Signal,
    Operation::SetInactivityTimeout,
    Operation::ExecOutput,
    Operation::ReadFile,
    Operation::WriteFile,
    Operation::StatFile,
    Operation::ListFiles,
];

const SESSION_OPERATIONS: &[Operation] = &[
    Operation::Exec,
    Operation::ReadStdout,
    Operation::ReadStderr,
    Operation::WriteStdin,
    Operation::CloseStdin,
    Operation::WaitExec,
    Operation::KillExec,
    Operation::ExecInfo,
    Operation::ResizeExec,
    Operation::WaitPort,
    Operation::Fetch,
    Operation::FetchStream,
    Operation::Connect,
    Operation::ReadSocket,
    Operation::WriteSocket,
    Operation::CloseWrite,
    Operation::CloseSocket,
    Operation::ConnectWebSocket,
    Operation::ReceiveWebSocket,
    Operation::SendText,
    Operation::SendBinary,
    Operation::CloseWebSocket,
    Operation::ReadResponse,
    Operation::CancelResponse,
    Operation::Release,
];

/// Host-selected Linux container bridge using the durable controller protocol.
/// The selected backend must implement Request/Reply and actual remote fencing;
/// the controller is not a Docker driver. Remote endpoints must authenticate
/// callers; `remote` supplies the bounded mutually authenticated TLS protocol.
/// Shared-group declarations must pin `identity()` in their provider binding.
#[derive(Clone)]
pub struct ControllerProvider {
    controller: Arc<dyn ControllerEndpoint>,
    identity: BackendIdentity,
}

impl ControllerProvider {
    pub fn new(controller: Arc<ExecutionController>) -> Result<Self> {
        Self::from_endpoint(controller)
    }

    /// Select a local controller or an authenticated remote controller. The
    /// endpoint identity must match the declared shared-group provider binding.
    pub fn from_endpoint(controller: Arc<dyn ControllerEndpoint>) -> Result<Self> {
        ensure!(
            controller.limits().max_inflight >= 2,
            "container observations need reserved control capacity"
        );
        let identity = controller.identity();
        Ok(Self {
            controller,
            identity,
        })
    }

    pub fn identity(&self) -> BackendIdentity {
        self.identity.clone()
    }

    async fn fence(
        &self,
        context: &Context,
        journal: &BindingJournal,
        lifecycle: Option<&BindingLifecycleGuard>,
    ) -> Result<ExecutionGrant> {
        match lifecycle {
            Some(lifecycle) => {
                lifecycle
                    .fence_execution(context, self.controller.clone())
                    .await
            }
            None => {
                journal
                    .fence_execution(
                        context,
                        journal.lock_lifecycle(context).await?,
                        self.controller.clone(),
                    )
                    .await
            }
        }
    }

    /// Only the Docker execution profile owns process streams and closes and
    /// joins them before a higher claim activates.
    pub(super) fn supports_sessions(&self) -> bool {
        self.identity.provider == docker::PROVIDER
    }

    fn confirmed(record: Option<BindingCheckpoint>) -> Result<BindingCheckpoint> {
        let record = record.context("controller resource is unbound")?;
        ensure!(
            record.record.intent == BindingIntent::Running
                && record.record.observation == BindingObservation::Confirmed,
            "controller resource requires lifecycle reconciliation"
        );
        Ok(record)
    }

    /// Open one provider process session as a single Execute mutation with
    /// the invocation's next automatic operation ID. A same-ID retry or receipt
    /// lookup returns the original session and never starts a second process.
    /// An unknown outcome stays pending for reconciliation; it is not replayed.
    pub(super) async fn open_session(
        &self,
        context: &Context,
        operation: Operation,
        input: serde_json::Value,
        lifecycle: &BindingLifecycleGuard,
    ) -> Result<(Reply, ExecutionGrant, ExecutionOperation)> {
        let journal = BindingJournal::open(context, &self.identity.binding)?;
        journal.check_retention(context)?;
        Self::confirmed(journal.load(context)?)?;
        let grant = self.fence(context, &journal, Some(lifecycle)).await?;
        let bytes = serde_json::to_vec(&Request::new(operation, input))?;
        let request = grant.next_operation(context, ExecutionOperationKind::Execute, &bytes)?;
        let opening = request.clone();
        let controller = self.controller.clone();
        let outcome = grant
            .dispatch(context, move |claim| {
                Self::submit(controller, claim, request, bytes)
            })
            .await?;
        let reply = Self::reply(outcome, grant.claim(), operation)?;
        // The application keeps the session after this call returns. It must
        // not keep the binding's lifecycle, which Destroy and Start need.
        Ok((reply, grant.release_lifecycle(context)?, opening))
    }

    async fn reconcile_pending(
        controller: Arc<dyn ControllerEndpoint>,
        claim: ExecutionClaim,
    ) -> Result<()> {
        for original in controller.clone().pending(claim.clone()).await? {
            match original.operation.kind {
                ExecutionOperationKind::Read | ExecutionOperationKind::Inspect => {}
                ExecutionOperationKind::Create
                | ExecutionOperationKind::Execute
                | ExecutionOperationKind::Write
                | ExecutionOperationKind::Delete
                | ExecutionOperationKind::Signal
                | ExecutionOperationKind::Configure => {
                    // Observe the original receipt only. Unknown remains debt;
                    // no recovery call may resubmit a mutation or renew its ID.
                    controller
                        .clone()
                        .reconcile(claim.clone(), original)
                        .await?;
                }
            }
        }
        Ok(())
    }

    async fn reconcile_mutations(&self, context: &Context, grant: &ExecutionGrant) -> Result<()> {
        let controller = self.controller.clone();
        grant
            .dispatch(context, move |claim| {
                Self::reconcile_pending(controller, claim)
            })
            .await
    }

    async fn observe(&self, context: &Context, grant: &ExecutionGrant) -> Result<Reply> {
        let bytes = serde_json::to_vec(&Request::new(Operation::Running, serde_json::json!({})))?;
        let request = grant.next_operation(context, ExecutionOperationKind::Inspect, &bytes)?;
        let controller = self.controller.clone();
        let outcome = grant
            .dispatch(context, move |claim| async move {
                // These controller lookups share one admitted I/O closure. Each
                // still checks the same immutable claim, and none lends SQL
                // authority or replays provider work. Physical lifecycle/data
                // mutations retain their own intent and output proofs.
                Self::reconcile_pending(controller.clone(), claim.clone()).await?;
                controller.execute(claim, request, bytes).await
            })
            .await?;
        let reply = Self::reply(outcome, grant.claim(), Operation::Running)?;
        ensure!(
            reply.value.is_boolean(),
            ExecutionControllerFailure::UnknownOperation
        );
        Ok(reply)
    }

    fn reply(
        outcome: ExecutionOutcome,
        claim: &ExecutionClaim,
        operation: Operation,
    ) -> Result<Reply> {
        match outcome {
            ExecutionOutcome::Completed(bytes) => Reply::decode(&bytes, claim, operation)
                .context(ExecutionControllerFailure::UnknownOperation),
            ExecutionOutcome::Refused | ExecutionOutcome::ExpiredBeforeSubmission => {
                Err(OperationRefused.into())
            }
        }
    }

    async fn call(
        &self,
        context: &Context,
        grant: &ExecutionGrant,
        operation: Operation,
        input: serde_json::Value,
        stable_id: Option<[u8; 16]>,
    ) -> Result<Reply> {
        let bytes = serde_json::to_vec(&Request::new(operation, input))?;
        let mut request = grant.next_operation(context, protocol::kind(operation)?, &bytes)?;
        if let Some(id) = stable_id {
            request.id = id;
        }
        let controller = self.controller.clone();
        let result = grant
            .dispatch(context, move |claim| {
                Self::submit(controller, claim, request, bytes)
            })
            .await?;
        Self::reply(result, grant.claim(), operation)
    }

    async fn submit(
        controller: Arc<dyn ControllerEndpoint>,
        claim: ExecutionClaim,
        request: ExecutionOperation,
        payload: Vec<u8>,
    ) -> Result<ExecutionOutcome> {
        if request.kind != ExecutionOperationKind::Create {
            // Dedicated Sandbox calls can omit an unused running snapshot,
            // but still owe exact receipt reconciliation before a new call.
            // Keep lookup and submission in the same admitted I/O closure;
            // unknown debt refuses here without replay or a renewed identity.
            Self::reconcile_pending(controller.clone(), claim.clone()).await?;
        }
        controller.execute(claim, request, payload).await
    }

    async fn execute(
        &self,
        context: &Context,
        operation: Operation,
        input: serde_json::Value,
        lifecycle: Option<&BindingLifecycleGuard>,
        start: Option<lifecycle::StartPreparation>,
    ) -> Result<serde_json::Value> {
        let journal = BindingJournal::open(context, &self.identity.binding)?;
        match operation {
            Operation::Start => {
                self.start(
                    context,
                    &journal,
                    lifecycle.context("controller Start requires lifecycle admission")?,
                    input,
                    start,
                )
                .await
            }
            Operation::Destroy => {
                self.destroy(
                    context,
                    &journal,
                    lifecycle.context("controller Destroy requires lifecycle admission")?,
                )
                .await
            }
            Operation::Reconcile => {
                self.reconcile(
                    context,
                    &journal,
                    lifecycle.context("controller Reconcile requires lifecycle admission")?,
                )
                .await
            }
            _ => {
                journal.check_retention(context)?;
                let record = journal.load(context)?;
                if record
                    .as_ref()
                    .is_none_or(|record| record.record.is_retired())
                    && operation == Operation::Running
                {
                    return Ok(serde_json::json!(false));
                }
                Self::confirmed(record)?;
                if let Some(lifecycle) = lifecycle.filter(|_| {
                    matches!(
                        operation,
                        Operation::ReadFile | Operation::StatFile | Operation::ListFiles
                    )
                }) {
                    let bytes = serde_json::to_vec(&Request::new(operation, input))?;
                    let controller = self.controller.clone();
                    let outcome = lifecycle
                        .inspect_execution(
                            context,
                            self.controller.clone(),
                            protocol::kind(operation)?,
                            bytes,
                            move |claim, request, payload| async move {
                                let result =
                                    Self::submit(controller, claim.clone(), request, payload)
                                        .await?;
                                Self::reply(result, &claim, operation)
                            },
                        )
                        .await?;
                    return Ok(outcome.value);
                }
                let grant = self.fence(context, &journal, lifecycle).await?;
                let grant = if operation.is_read() {
                    grant.release_lifecycle(context)?
                } else {
                    grant
                };
                Ok(self
                    .call(context, &grant, operation, input, None)
                    .await?
                    .value)
            }
        }
    }
}

impl Provider for ControllerProvider {
    fn name(&self) -> &str {
        &self.identity.provider
    }

    fn binding_name(&self) -> Option<&str> {
        Some(&self.identity.binding)
    }

    fn environment(&self) -> Environment {
        Environment::Linux
    }

    fn fencing(&self) -> Fencing {
        Fencing::ProviderEnforced
    }

    fn operations(&self) -> &[Operation] {
        if self.supports_sessions() {
            static AVAILABLE: OnceLock<Vec<Operation>> = OnceLock::new();
            AVAILABLE.get_or_init(|| {
                let mut available = docker::OPERATIONS.to_vec();
                available.extend_from_slice(SESSION_OPERATIONS);
                available
            })
        } else {
            OPERATIONS
        }
    }

    fn shared_binding(&self) -> Option<BackendIdentity> {
        self.supports_sessions().then(|| self.identity())
    }

    fn exec_pty(&self) -> bool {
        self.supports_sessions()
    }

    fn max_body_bytes(&self) -> usize {
        let limits = self.controller.limits();
        // Reserve the controller frame and base64 expansion before advertising
        // a bound on raw chunks to the guest.
        limits
            .max_payload_bytes
            .min(limits.max_result_bytes)
            .saturating_sub(256)
            / 4
            * 3
    }

    fn session_adapter(
        &self,
        operation: Operation,
        limits: &Limits,
    ) -> Result<Option<Arc<dyn ContainerAdapter>>> {
        if self.supports_sessions() && SESSION_OPERATIONS.contains(&operation) {
            return Ok(Some(Arc::new(NativeContainerAdapter::new(
                Arc::new(self.clone()),
                limits.clone(),
            )?)));
        }
        Ok(None)
    }

    fn open(&self) -> Box<dyn ProviderSession> {
        Box::new(self.clone())
    }
}

impl ProviderSession for ControllerProvider {
    fn prepare_admitted<'a>(
        &'a self,
        context: &'a Context,
        operation: Operation,
        input: serde_json::Value,
        _limits: &'a Limits,
        lifecycle: Option<&'a BindingLifecycleGuard>,
    ) -> Result<PreparedProviderCall<'a>> {
        self.prepare_call(context, operation, input, lifecycle)
    }

    fn lifecycle_admission(&self, operation: Operation) -> bool {
        !operation.is_read()
    }

    fn execute<'a>(
        &'a self,
        _context: &'a Context,
        _operation: Operation,
        _input: serde_json::Value,
        _limits: &'a Limits,
    ) -> ProviderFuture<'a> {
        Box::pin(async { anyhow::bail!("controller provider requires checked session dispatch") })
    }

    fn execute_admitted<'a>(
        &'a self,
        context: &'a Context,
        operation: Operation,
        input: serde_json::Value,
        _limits: &'a Limits,
        lifecycle: Option<&'a BindingLifecycleGuard>,
    ) -> ProviderFuture<'a> {
        Box::pin(self.execute(context, operation, input, lifecycle, None))
    }
}
