// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Lifecycle for remote providers with a deterministic name and verifiable metadata.
use crate::{
    Environment, Fencing, Limits, Operation, Provider, ProviderFuture, ProviderSession,
    Reconciliation, ReconciliationState, Validation,
};
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::{
    containers::{
        BackendIdentity, BindingCheckpoint, BindingIntent, BindingJournal, BindingObservation,
        BindingRecord, DeleteSafety, MaintenanceAction, MaintenanceBackend,
    },
    Context, HandlerFuture,
};
use rand::RngCore;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{future::Future, sync::Arc, time::Duration};

mod handles;
mod settings;

pub(crate) use handles::{Handle, HandleKind, Handles};
pub(crate) use settings::{endpoint, environment, pairs, token, Settings};

/// Lifecycle, bounded exec and file operations shared by every named backend.
pub(crate) const BASE_OPERATIONS: &[Operation] = &[
    Operation::Running,
    Operation::Reconcile,
    Operation::Start,
    Operation::Destroy,
    Operation::ExecOutput,
    Operation::ReadFile,
    Operation::WriteFile,
    Operation::StatFile,
    Operation::ListFiles,
];

const BASE_DATA: &[Operation] = &[
    Operation::ExecOutput,
    Operation::ReadFile,
    Operation::WriteFile,
    Operation::StatFile,
    Operation::ListFiles,
];

/// Calls on a handle this invocation already holds. The backend rechecks the
/// sandbox proof on every call, so no separate remote inspection precedes them.
fn follows_handle(operation: Operation) -> bool {
    matches!(
        operation,
        Operation::ReadStdout
            | Operation::ReadStderr
            | Operation::WriteStdin
            | Operation::CloseStdin
            | Operation::WaitExec
            | Operation::KillExec
            | Operation::ExecInfo
            | Operation::ResizeExec
            | Operation::Release
            | Operation::ReadResponse
            | Operation::CancelResponse
    )
}

/// Waits whose total duration the guest controls. Each backend request stays
/// bounded by the provider timeout; the wait itself ends with data, EOF, exit,
/// readiness or cancellation of the invocation.
fn waits(operation: Operation) -> bool {
    matches!(
        operation,
        Operation::ReadStdout
            | Operation::ReadStderr
            | Operation::WaitExec
            | Operation::ReadResponse
            | Operation::WaitPort
    )
}

/// Guest-driven work counts toward idle supervision. Output polling and
/// handle bookkeeping do not, which keeps reads free of durable writes.
fn records_activity(operation: Operation) -> bool {
    !matches!(
        operation,
        Operation::ReadStdout
            | Operation::ReadStderr
            | Operation::WaitExec
            | Operation::ExecInfo
            | Operation::Release
            | Operation::ReadResponse
            | Operation::CancelResponse
    )
}

fn hash(value: &Value) -> String {
    format!("{:x}", Sha256::digest(value.to_string()))
}

pub(crate) struct Name {
    pub(crate) value: String,
    pub(crate) proof: String,
}

impl Name {
    fn new(context: &Context, record: &BindingRecord, settings: &Settings) -> Result<Self> {
        ensure!(
            record.request_id.len() == 32
                && record
                    .request_id
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit()),
            "invalid provider request identity"
        );
        let identity = context
            .identity()
            .context("provider requires a root cell")?;
        // The random request ID is unique across cells and generations. Verify
        // the full proof too, before adopting or removing the named resource.
        Ok(Self {
            value: format!("cellule-{}", record.request_id),
            proof: hash(&json!([
                identity.scope,
                settings.binding,
                record.generation,
                record.request_id,
                record.configuration_digest,
                record.parameters_digest
            ])),
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum State {
    Pending,
    Running,
    Stopped,
    Deleting,
    Destroyed,
}

pub(crate) struct Resource {
    pub(crate) id: String,
    pub(crate) state: State,
}

/// An authenticated backend acknowledgement that create was rejected before allocation.
#[derive(Debug)]
pub(crate) struct CreateRefused;

impl std::fmt::Display for CreateRefused {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("remote provider refused the create configuration")
    }
}

impl std::error::Error for CreateRefused {}

pub(crate) trait Backend: Clone + Send + Sync + 'static {
    const NAME: &'static str;

    fn settings(&self) -> &Settings;

    fn digest(&self) -> String;

    fn start_options(&self, input: &Value) -> Result<Value>;

    fn validate(&self, operation: Operation, input: &Value) -> Result<()>;

    fn create(
        &self,
        context: &Context,
        name: &Name,
        options: Value,
    ) -> impl Future<Output = Result<Resource>> + Send;

    fn inspect(
        &self,
        context: &Context,
        name: &Name,
        exact_id: Option<&str>,
    ) -> impl Future<Output = Result<Option<Resource>>> + Send;

    fn delete(
        &self,
        context: &Context,
        name: &Name,
        id: &str,
    ) -> impl Future<Output = Result<()>> + Send;

    fn data(
        &self,
        context: &Context,
        name: &Name,
        id: &str,
        operation: Operation,
        input: Value,
        limits: &Limits,
    ) -> impl Future<Output = Result<Value>> + Send;

    /// Every operation this backend implements, including `BASE_OPERATIONS`.
    fn advertised_operations(&self) -> &'static [Operation] {
        BASE_OPERATIONS
    }

    /// Whether exec accepts terminal allocation.
    fn terminal_exec(&self) -> bool {
        false
    }

    /// Live process and response handles one invocation may hold.
    fn handle_limit(&self) -> usize {
        0
    }

    /// Largest body this backend bridges, before per-operation limits.
    fn body_limit(&self) -> usize {
        usize::MAX
    }

    /// Interactive process, port, response and snapshot operations. Opening
    /// calls follow a proof that the journaled generation runs; follow-up
    /// calls carry a handle from `handles`, scoped to this invocation.
    fn session(
        &self,
        context: &Context,
        name: &Name,
        operation: Operation,
        input: Value,
        limits: &Limits,
        handles: &Handles,
    ) -> impl Future<Output = Result<Value>> + Send {
        let _ = (context, name, input, limits, handles);
        async move { anyhow::bail!("unsupported provider operation {}", operation.name()) }
    }
}

struct Named<B> {
    backend: B,
    handles: Handles,
}

impl<B> Named<B> {
    fn new(backend: B) -> Self {
        Self {
            backend,
            handles: Handles::default(),
        }
    }
}

impl<B: Backend> Provider for B {
    fn name(&self) -> &str {
        B::NAME
    }

    fn binding_name(&self) -> Option<&str> {
        Some(&self.settings().binding)
    }

    fn environment(&self) -> Environment {
        Environment::Linux
    }

    fn fencing(&self) -> Fencing {
        Fencing::LocalChecksAndExpiry
    }

    fn max_resources(&self) -> Option<usize> {
        Some(self.handle_limit())
    }

    fn exec_pty(&self) -> bool {
        self.terminal_exec()
    }

    fn max_body_bytes(&self) -> usize {
        self.body_limit()
    }

    fn operations(&self) -> &[Operation] {
        self.advertised_operations()
    }

    fn maintenance_backend(&self) -> Option<Arc<dyn MaintenanceBackend>> {
        Some(Arc::new(Named::new(self.clone())))
    }

    fn open(&self) -> Box<dyn ProviderSession> {
        Box::new(Named::new(self.clone()))
    }
}

impl<B: Backend> ProviderSession for Named<B> {
    fn execute<'a>(
        &'a self,
        context: &'a Context,
        operation: Operation,
        input: Value,
        limits: &'a Limits,
    ) -> ProviderFuture<'a> {
        Box::pin(async move {
            let journal = self.journal(context)?;
            let execute = async {
                let current = journal.load(context)?;
                let name = current
                    .as_ref()
                    .filter(|current| !current.record.is_retired())
                    .map(|current| self.checked_name(context, &current.record))
                    .transpose()?;
                match operation {
                    Operation::Start => {
                        journal.check_retention(context)?;
                        let options = self
                            .backend
                            .start_options(&input["options"])
                            .context(Validation)?;
                        self.start(context, &journal, current, options).await
                    }
                    Operation::Running => {
                        let Some((current, name)) = current.zip(name) else {
                            return Ok(json!(false));
                        };
                        ensure!(
                            current.record.observation == BindingObservation::Confirmed,
                            "provider lifecycle requires reconciliation"
                        );
                        let resource = self.inspect(context, &current.record, &name).await?;
                        ensure!(
                            journal.load(context)?.as_ref() == Some(&current),
                            "provider binding changed"
                        );
                        Ok(json!(
                            resource.is_some_and(|item| item.state == State::Running)
                        ))
                    }
                    Operation::Reconcile => self.reconcile(context, &journal, current, name).await,
                    Operation::Destroy => {
                        if let Some((current, name)) = current.zip(name) {
                            self.destroy(context, &journal, current, &name).await?;
                        }
                        Ok(Value::Null)
                    }
                    _ if follows_handle(operation) => {
                        self.backend
                            .validate(operation, &input)
                            .context(Validation)?;
                        self.follow(context, &journal, current, name, operation, input, limits)
                            .await
                    }
                    _ => {
                        self.backend
                            .validate(operation, &input)
                            .context(Validation)?;
                        let (current, name) = current
                            .zip(name)
                            .context("provider has no active binding")?;
                        self.data(context, &journal, current, &name, operation, input, limits)
                            .await
                    }
                }
            };
            if waits(operation) {
                execute.await
            } else {
                self.bounded(execute).await
            }
        })
    }
}

impl<B: Backend> Named<B> {
    fn journal(&self, context: &Context) -> Result<BindingJournal> {
        BindingJournal::open(context, &self.backend.settings().binding)
    }

    async fn bounded<T>(&self, work: impl Future<Output = Result<T>>) -> Result<T> {
        cellule::asyncrt::timeout(
            Duration::from_millis(self.backend.settings().timeout_ms),
            work,
        )
        .await
        .map_err(|_| {
            anyhow::anyhow!("provider operation timed out; submitted effects may have occurred")
        })?
    }

    fn checked_name(&self, context: &Context, record: &BindingRecord) -> Result<Name> {
        ensure!(record.provider == B::NAME && record.configuration_digest == self.backend.digest(),
            "binding belongs to another provider configuration; retire it using its original provider");
        Name::new(context, record, self.backend.settings())
    }

    async fn inspect(
        &self,
        context: &Context,
        record: &BindingRecord,
        name: &Name,
    ) -> Result<Option<Resource>> {
        let resource = self
            .backend
            .inspect(context, name, record.resource_id.as_deref())
            .await?;
        if let (Some(item), Some(id)) = (&resource, &record.resource_id) {
            ensure!(item.id == *id, "provider resource ID changed");
        }
        Ok(resource)
    }

    async fn start(
        &self,
        context: &Context,
        journal: &BindingJournal,
        previous: Option<BindingCheckpoint>,
        options: Value,
    ) -> Result<Value> {
        ensure!(
            previous
                .as_ref()
                .is_none_or(|item| item.record.is_retired()),
            "provider binding already exists or requires reconciliation"
        );
        let generation = previous.as_ref().map_or(Ok(1), |item| {
            item.record
                .generation
                .checked_add(1)
                .context("provider generation exhausted")
        })?;
        let mut nonce = [0u8; 16];
        cellule::asyncrt::rng("container.named_remote.create").fill_bytes(&mut nonce);
        let record = BindingRecord {
            provider: B::NAME.into(),
            configuration_digest: self.backend.digest(),
            parameters_digest: hash(&options),
            generation,
            request_id: nonce.iter().map(|byte| format!("{byte:02x}")).collect(),
            resource_id: None,
            intent: BindingIntent::Running,
            observation: BindingObservation::Pending,
        };
        let name = Name::new(context, &record, self.backend.settings())?;
        let pending = journal
            .compare_exchange(context, previous.as_ref().map(|item| item.revision), record)
            .await?;
        if let Err(error) = journal.check_retention(context) {
            if error.is::<cellule::sdk::containers::RetentionExpired>() {
                // This reservation has never crossed the remote boundary.
                Self::retire(context, journal, pending).await?;
            }
            return Err(error);
        }
        let mut resource = match self.backend.create(context, &name, options).await {
            Err(error) if error.is::<CreateRefused>() => {
                Self::retire(context, journal, pending).await?;
                return Err(error.context(Validation));
            }
            result => result?,
        };
        let mut record = pending.record;
        record.resource_id = Some(resource.id.clone());
        let pending = journal
            .compare_exchange(context, Some(pending.revision), record)
            .await?;
        while resource.state == State::Pending {
            cellule::asyncrt::sleep(Duration::from_millis(250)).await;
            resource = self
                .inspect(context, &pending.record, &name)
                .await?
                .context("provider stopped reporting an accepted create; reconcile its binding")?;
        }
        ensure!(
            resource.state == State::Running,
            "provider resource failed to start; reconcile its binding"
        );
        Self::confirm(context, journal, pending, resource).await?;
        Ok(json!(generation.to_string()))
    }

    async fn confirm(
        context: &Context,
        journal: &BindingJournal,
        current: BindingCheckpoint,
        resource: Resource,
    ) -> Result<()> {
        journal.check_retention(context)?;
        let mut record = current.record;
        record.resource_id = Some(resource.id);
        record.observation = BindingObservation::Confirmed;
        journal
            .compare_exchange(context, Some(current.revision), record)
            .await?;
        Ok(())
    }

    async fn retire(
        context: &Context,
        journal: &BindingJournal,
        current: BindingCheckpoint,
    ) -> Result<()> {
        let mut record = current.record;
        record.intent = BindingIntent::Deleted;
        record.observation = BindingObservation::Confirmed;
        journal
            .compare_exchange(context, Some(current.revision), record)
            .await?;
        Ok(())
    }

    async fn reconcile(
        &self,
        context: &Context,
        journal: &BindingJournal,
        current: Option<BindingCheckpoint>,
        name: Option<Name>,
    ) -> Result<Value> {
        use ReconciliationState as Lifecycle;
        let Some(current) = current else {
            return Ok(Reconciliation::value(Lifecycle::Unbound, None));
        };
        let generation = Some(current.record.generation);
        let Some(name) = name else {
            return Ok(Reconciliation::value(Lifecycle::Deleted, generation));
        };
        let resource = self.inspect(context, &current.record, &name).await?;
        let state = match resource {
            None => {
                ensure!(
                    current.record.observation == BindingObservation::Confirmed
                        || current.record.intent == BindingIntent::Deleted,
                    "provider create remains unresolved; absence cannot authorize replacement"
                );
                Self::retire(context, journal, current).await?;
                Lifecycle::Deleted
            }
            Some(item) if item.state == State::Destroyed => {
                Self::retire(context, journal, current).await?;
                Lifecycle::Deleted
            }
            Some(item)
                if item.state == State::Deleting
                    || current.record.intent == BindingIntent::Deleted =>
            {
                Lifecycle::Deleting
            }
            Some(item) if item.state == State::Running => {
                if current.record.observation != BindingObservation::Confirmed {
                    Self::confirm(context, journal, current, item).await?;
                }
                Lifecycle::Running
            }
            Some(item) => {
                // Keep the precise ID even if the resource was recovered before it became ready.
                if current.record.resource_id.is_none() {
                    let mut record = current.record;
                    record.resource_id = Some(item.id);
                    journal
                        .compare_exchange(context, Some(current.revision), record)
                        .await?;
                }
                ensure!(
                    item.state != State::Pending,
                    "provider resource is still provisioning"
                );
                Lifecycle::Stopped
            }
        };
        Ok(Reconciliation::value(state, generation))
    }

    async fn destroy(
        &self,
        context: &Context,
        journal: &BindingJournal,
        mut current: BindingCheckpoint,
        name: &Name,
    ) -> Result<()> {
        let resource = self.inspect(context, &current.record, name).await?;
        let Some(resource) = resource else {
            ensure!(
                current.record.observation == BindingObservation::Confirmed
                    || current.record.intent == BindingIntent::Deleted,
                "unresolved provider create cannot be forgotten"
            );
            return Self::retire(context, journal, current).await;
        };
        if resource.state == State::Destroyed {
            return Self::retire(context, journal, current).await;
        }
        if current.record.intent != BindingIntent::Deleted {
            let mut record = current.record;
            record.resource_id = Some(resource.id.clone());
            record.intent = BindingIntent::Deleted;
            record.observation = BindingObservation::Pending;
            current = journal
                .compare_exchange(context, Some(current.revision), record)
                .await?;
        }
        if resource.state != State::Deleting {
            self.backend.delete(context, name, &resource.id).await?;
        }
        loop {
            let observed = self.inspect(context, &current.record, name).await?;
            if observed.is_none_or(|item| item.state == State::Destroyed) {
                return Self::retire(context, journal, current).await;
            }
            cellule::asyncrt::sleep(Duration::from_millis(250)).await;
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn data(
        &self,
        context: &Context,
        journal: &BindingJournal,
        current: BindingCheckpoint,
        name: &Name,
        operation: Operation,
        input: Value,
        limits: &Limits,
    ) -> Result<Value> {
        ensure!(
            current.record.intent == BindingIntent::Running
                && current.record.observation == BindingObservation::Confirmed,
            "provider lifecycle requires reconciliation"
        );
        journal.check_retention(context)?;
        let resource = self
            .inspect(context, &current.record, name)
            .await?
            .context("provider resource expired or was removed")?;
        ensure!(
            resource.state == State::Running,
            "provider resource is not running"
        );
        journal.check_retention(context)?;
        ensure!(
            journal.load(context)?.as_ref() == Some(&current),
            "provider binding changed during inspection"
        );
        let result = if BASE_DATA.contains(&operation) {
            self.backend
                .data(context, name, &resource.id, operation, input, limits)
                .await?
        } else {
            self.backend
                .session(context, name, operation, input, limits, &self.handles)
                .await?
        };
        if records_activity(operation) {
            journal.activity(context, current.record.generation).await?;
        }
        Ok(result)
    }

    /// Continue work on an invocation handle. A handle from a retired or
    /// replaced generation fails; release and cancellation stay local then.
    #[allow(clippy::too_many_arguments)]
    async fn follow(
        &self,
        context: &Context,
        journal: &BindingJournal,
        current: Option<BindingCheckpoint>,
        name: Option<Name>,
        operation: Operation,
        input: Value,
        limits: &Limits,
    ) -> Result<Value> {
        let id = crate::values::field(&input, "id").context(Validation)?;
        let live = current.zip(name).filter(|(current, _)| {
            current.record.intent == BindingIntent::Running
                && current.record.observation == BindingObservation::Confirmed
        });
        let Some((current, name)) = live else {
            // The remote handle ended with its sandbox. Releasing it is local.
            return match operation {
                Operation::CancelResponse => {
                    self.handles.remove(id);
                    Ok(Value::Null)
                }
                Operation::Release => {
                    self.handles
                        .remove(id)
                        .context("unknown invocation resource")
                        .context(Validation)?;
                    Ok(Value::Null)
                }
                _ => {
                    ensure!(self.handles.contains(id), Validation);
                    anyhow::bail!("provider lifecycle requires reconciliation")
                }
            };
        };
        journal.check_retention(context)?;
        let result = self
            .backend
            .session(context, &name, operation, input, limits, &self.handles)
            .await?;
        if records_activity(operation) {
            journal.activity(context, current.record.generation).await?;
        }
        Ok(result)
    }
}

impl<B: Backend> MaintenanceBackend for Named<B> {
    fn identity(&self) -> BackendIdentity {
        BackendIdentity {
            binding: self.backend.settings().binding.clone(),
            provider: B::NAME.into(),
            configuration_digest: self.backend.digest(),
        }
    }

    fn delete_safety(&self) -> DeleteSafety {
        DeleteSafety::RevalidateExactResource
    }

    fn maintain(
        self: Arc<Self>,
        context: Context,
        expected: BindingCheckpoint,
        action: MaintenanceAction,
    ) -> HandlerFuture<()> {
        Box::pin(async move {
            let journal = self.journal(&context)?;
            ensure!(
                journal.load(&context)?.as_ref() == Some(&expected),
                "maintenance names a superseded checkpoint"
            );
            if expected.record.is_retired() {
                return Ok(());
            }
            let name = self.checked_name(&context, &expected.record)?;
            self.bounded(async {
                match action {
                    MaintenanceAction::Inspect => {
                        self.reconcile(&context, &journal, Some(expected), Some(name))
                            .await?;
                    }
                    MaintenanceAction::Delete => {
                        self.destroy(&context, &journal, expected, &name).await?
                    }
                }
                Ok(())
            })
            .await
        })
    }
}
