// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Host-only durable provider metadata. Guest storage cannot authorize a remote ID.
pub(crate) use super::containers::LifecycleLocks;
use super::{
    containers::{
        BackgroundAdmission, ForegroundProbe, InspectionAdmission, LifecycleHold, ProviderAuthority,
    },
    Context, HandlerFuture,
};
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

pub const MAX_BINDINGS: usize = 64;
pub const MAX_BINDING_BYTES: usize = 16 * 1024;

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct ProviderDeclaration {
    pub(crate) provider: String,
    pub(crate) configuration_digest: String,
}

pub(crate) type ProviderDeclarations = std::collections::BTreeMap<String, ProviderDeclaration>;

impl ProviderDeclaration {
    pub(crate) fn new(provider: String, configuration_digest: [u8; 32]) -> Result<Self> {
        ensure!(valid_provider(&provider), "invalid binding provider");
        ensure!(
            configuration_digest != [0; 32],
            "empty provider configuration digest"
        );
        Ok(Self {
            provider,
            configuration_digest: hex::encode(configuration_digest),
        })
    }

    pub(crate) fn accepts(&self, record: &BindingRecord) -> bool {
        record.provider == self.provider && record.configuration_digest == self.configuration_digest
    }
}

fn valid_provider(provider: &str) -> bool {
    !provider.is_empty()
        && provider.len() <= 128
        && provider
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BindingIntent {
    Running,
    Deleted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BindingObservation {
    Pending,
    Confirmed,
}

/// Credential-free backend identity and lifecycle intent. Pending includes lost
/// responses; it must be reconciled, never treated as permission to replay.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BindingRecord {
    pub provider: String,
    pub configuration_digest: String,
    pub parameters_digest: String,
    pub generation: u64,
    pub request_id: String,
    pub resource_id: Option<String>,
    pub intent: BindingIntent,
    pub observation: BindingObservation,
}

impl BindingRecord {
    /// Durable retirement evidence permits a fresh generation under a new host
    /// configuration. A pending delete or elapsed local timer does not.
    pub fn is_retired(&self) -> bool {
        self.intent == BindingIntent::Deleted && self.observation == BindingObservation::Confirmed
    }

    pub(crate) fn validate(&self) -> Result<()> {
        let hex = |value: &str, length| {
            value.len() == length
                && value
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        };
        ensure!(valid_provider(&self.provider), "invalid binding provider");
        ensure!(
            hex(&self.configuration_digest, 64)
                && hex(&self.parameters_digest, 64)
                && hex(&self.request_id, 32),
            "invalid binding digest or request identity"
        );
        ensure!(
            (1..=i64::MAX as u64).contains(&self.generation),
            "invalid binding generation"
        );
        ensure!(
            self.resource_id
                .as_ref()
                .is_none_or(|id| !id.is_empty() && id.len() <= 4096 && !id.contains('\0')),
            "invalid provider resource ID"
        );
        ensure!(
            self.intent != BindingIntent::Running
                || self.observation != BindingObservation::Confirmed
                || self.resource_id.is_some(),
            "a confirmed running binding requires a resource ID"
        );
        Ok(())
    }

    pub(crate) fn follows(&self, previous: Option<&Self>) -> Result<()> {
        self.validate()?;
        let initial = self.intent == BindingIntent::Running
            && self.observation == BindingObservation::Pending
            && self.resource_id.is_none();
        let Some(previous) = previous else {
            ensure!(
                initial && self.generation == 1,
                "a binding must begin with its first pending create"
            );
            return Ok(());
        };
        let retired = previous.is_retired();
        if self.generation != previous.generation {
            ensure!(
                retired
                    && previous.generation.checked_add(1) == Some(self.generation)
                    && initial
                    && self.request_id != previous.request_id,
                "new binding generations require confirmed retirement and a fresh request identity"
            );
            return Ok(());
        }
        ensure!(
            self.provider == previous.provider
                && self.configuration_digest == previous.configuration_digest
                && self.parameters_digest == previous.parameters_digest
                && self.request_id == previous.request_id,
            "binding configuration or request identity changed within a generation"
        );
        ensure!(
            previous
                .resource_id
                .as_ref()
                .is_none_or(|id| self.resource_id.as_ref() == Some(id)),
            "a binding cannot replace or forget a known resource"
        );
        ensure!(
            !retired || self == previous,
            "a retired binding cannot be reopened in its old generation"
        );
        ensure!(
            previous.intent != BindingIntent::Deleted || self.intent == BindingIntent::Deleted,
            "deletion intent cannot be reversed"
        );
        ensure!(
            previous.observation != BindingObservation::Confirmed
                || self.observation == BindingObservation::Confirmed
                || (previous.intent == BindingIntent::Running
                    && self.intent == BindingIntent::Deleted),
            "confirmed work cannot become pending again"
        );
        Ok(())
    }
}

/// Activation epoch records provenance only. It is not a globally monotonic
/// ownership token and cannot replace fencing enforced by the remote service.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BindingCheckpoint {
    pub revision: u64,
    pub activation_epoch: u64,
    pub record: BindingRecord,
}

/// One host-configured binding, bound to one original root-cell invocation.
/// Records survive events, deleteAll and activation recovery; this handle does not.
#[derive(Clone)]
pub struct BindingJournal {
    pub(super) name: Arc<str>,
    pub(super) authority: Arc<ProviderAuthority>,
}

/// Serializes lifecycle transitions for one binding in the current activation.
/// Dropping releases the slot. This supplies no remote fencing or rollback.
#[must_use = "keep the guard until lifecycle I/O and checkpointing have settled"]
pub struct BindingLifecycleGuard {
    guard: LifecycleHold,
    name: Arc<str>,
    authority: Arc<ProviderAuthority>,
    foreground: Option<ForegroundProbe>,
}

impl BindingLifecycleGuard {
    pub(super) fn hold(&self) -> LifecycleHold {
        self.guard.clone()
    }

    /// Fence provider work using this invocation's existing lifecycle admission.
    /// The returned grant retains the same guard; no second lock is acquired.
    /// Keep it through lifecycle I/O and settlement. The controller must still
    /// authenticate and independently fence every provider request. Native/Fleet
    /// events refuse shared execution fencing before reserving a claim.
    pub fn fence_execution(
        &self,
        context: &Context,
        authority: Arc<dyn super::containers::ExecutionFenceAuthority>,
    ) -> HandlerFuture<super::containers::ExecutionGrant> {
        let journal = BindingJournal {
            name: self.name.clone(),
            authority: self.authority.clone(),
        };
        journal.fence_execution(context, self.retained(), authority)
    }

    /// Activate the exact proven claim and perform one bounded inspection in
    /// the same owned I/O turn. The callback must enforce the supplied claim
    /// and reconcile uncertain mutations before observing provider state.
    /// The original deadline and lifecycle admission remain held throughout;
    /// this cannot submit a mutating operation or return an execution grant.
    pub fn inspect_execution<T, F, Fut>(
        &self,
        context: &Context,
        authority: Arc<dyn super::containers::ExecutionFenceAuthority>,
        kind: super::containers::ExecutionOperationKind,
        payload: Vec<u8>,
        inspect: F,
    ) -> HandlerFuture<T>
    where
        T: Send + 'static,
        F: FnOnce(
                super::containers::ExecutionClaim,
                super::containers::ExecutionOperation,
                Vec<u8>,
            ) -> Fut
            + Send
            + 'static,
        Fut: std::future::Future<Output = Result<T>> + Send + 'static,
    {
        let journal = BindingJournal {
            name: self.name.clone(),
            authority: self.authority.clone(),
        };
        journal.inspect_execution(context, self.retained(), authority, kind, payload, inspect)
    }

    /// Framework work retains its existing admission through both provider I/O
    /// and result settlement. This does not acquire the mutex a second time.
    pub(super) fn retained(&self) -> Self {
        Self {
            guard: self.guard.clone(),
            name: self.name.clone(),
            authority: self.authority.clone(),
            foreground: self.foreground.clone(),
        }
    }

    pub(super) fn inspection_admission(
        &self,
        deadline_ms: i64,
        logical_ms: i64,
    ) -> Option<InspectionAdmission> {
        self.foreground
            .clone()
            .map(|foreground| InspectionAdmission::new(foreground, deadline_ms, logical_ms))
    }

    pub(super) fn check(&self, context: &Context, journal: &BindingJournal) -> Result<()> {
        ensure!(
            self.guard.held(),
            super::consensus::CommandFailure::Unavailable
        );
        self.authority.check(context)?;
        ensure!(
            self.name == journal.name,
            "provider lifecycle guard belongs to another binding"
        );
        journal.check(context)?;
        Ok(())
    }
}

impl BindingJournal {
    pub fn open(context: &Context, name: &str) -> Result<Self> {
        crate::storage::container_bindings::validate_name(name)?;
        let journal = Self {
            name: name.into(),
            authority: Arc::new(context.container_provider_authority()?),
        };
        journal.check(context)?;
        Ok(journal)
    }

    pub(super) fn check<'a>(&self, context: &'a Context) -> Result<&'a str> {
        self.authority.check(context)?;
        let storage = context.storage()?;
        ensure!(
            storage.resources().transaction.lock().unwrap().is_none(),
            "provider journals cannot be used inside storage callbacks"
        );
        if let Some(authority) = &context.raft_storage {
            ensure!(
                authority
                    .resources
                    .provider_bindings
                    .get()
                    .is_some_and(|bindings| bindings.contains_key(self.name.as_ref())),
                super::consensus::CommandFailure::UnsupportedCapability
            );
            match &context.container_supervision {
                Some(supervision) => ensure!(
                    authority
                        .resources
                        .provider_supervision
                        .get()
                        .is_some_and(|installed| Arc::ptr_eq(installed, supervision)),
                    super::consensus::CommandFailure::UnsupportedCapability
                ),
                None => ensure!(
                    authority.resources.provider_supervision.get().is_none()
                        && crate::storage::container_maintenance::list(
                            crate::storage::RAFT_STORAGE_SCOPE
                        )?
                        .is_empty(),
                    super::consensus::CommandFailure::UnsupportedCapability
                ),
            }
            return Ok(crate::storage::RAFT_STORAGE_SCOPE);
        }
        Ok(&context.identity().unwrap().scope)
    }

    fn check_record(&self, context: &Context, record: &BindingRecord) -> Result<()> {
        if let Some(authority) = &context.raft_storage {
            ensure!(
                authority
                    .resources
                    .provider_bindings
                    .get()
                    .and_then(|bindings| bindings.get(self.name.as_ref()))
                    .is_some_and(|declaration| declaration.accepts(record)),
                "provider journal does not match its declared backend configuration"
            );
        }
        Ok(())
    }

    pub fn load(&self, context: &Context) -> Result<Option<BindingCheckpoint>> {
        let scope = self.check(context)?;
        let checkpoint = crate::storage::container_bindings::load(scope, &self.name)?;
        if let Some(checkpoint) = &checkpoint {
            self.check_record(context, &checkpoint.record)?;
        }
        Ok(checkpoint)
    }

    /// Wait for exclusive lifecycle admission across event sessions and native
    /// maintenance for this binding. Check authority again after waiting, then
    /// load the checkpoint under the guard before deciding or issuing effects.
    /// Command/file work stays concurrent and must check its original generation.
    /// Acquisition is cancellable; do not reacquire while holding this guard.
    /// A contended shared-group wait proves the original invocation at its
    /// required durability before parking its private writer. Only an unchanged
    /// unfinished receipt from this invocation can reuse its existing proof.
    /// Routine background inspection yields while this contended admission's
    /// proof is pending. Required cleanup still competes for a free lock.
    /// Cancellation releases the local reservation.
    pub fn lock_lifecycle(&self, context: &Context) -> HandlerFuture<BindingLifecycleGuard> {
        let prepared = (|| {
            self.check(context)?;
            context
                .storage()?
                .resources()
                .provider_lifecycle
                .get(&self.name, MAX_BINDINGS)
        })();
        let journal = self.clone();
        let context = context.clone();
        Box::pin(async move {
            let lock = prepared?;
            journal.check(&context)?;
            let guard = if context.raft_storage.is_some() {
                lock.lock_shared(move |lock| async move {
                    // The owner of this lock can need its writer again to
                    // finish a checkpoint. Waiting with our private writer
                    // would prevent that owner from releasing the lock.
                    crate::storage::capture_raft_dispatch()?
                        .ok_or(super::consensus::CommandFailure::UnsupportedCapability)?
                        // Parking requires this invocation's unfinished
                        // receipt. Reuse its proof only while unchanged;
                        // dirty work still checkpoints before parking.
                        // Entry/read authority alone cannot resume it.
                        .schedule_effect(move |_| lock.lock_owned())
                        .future
                        .await
                })
                .await?
            } else {
                lock.lock().await
            };
            journal.check(&context)?;
            Ok(BindingLifecycleGuard {
                guard: LifecycleHold::new(guard),
                name: journal.name,
                authority: journal.authority,
                foreground: None,
            })
        })
    }

    /// Background shared-group maintenance must not publish a waiting receipt
    /// just to wait for a foreground lifecycle owner. A refusal leaves its
    /// private work claim uncommitted and the durable obligation discoverable.
    pub(super) fn try_lock_lifecycle(
        &self,
        context: &Context,
        admission: BackgroundAdmission,
    ) -> Result<Option<BindingLifecycleGuard>> {
        self.check(context)?;
        let lock = context
            .storage()?
            .resources()
            .provider_lifecycle
            .get(&self.name, MAX_BINDINGS)?;
        let foreground = lock.foreground_probe();
        let Some(guard) = lock.try_background(admission) else {
            return Ok(None);
        };
        self.check(context)?;
        Ok(Some(BindingLifecycleGuard {
            guard: LifecycleHold::new(guard),
            name: self.name.clone(),
            authority: self.authority.clone(),
            foreground: Some(foreground),
        }))
    }

    fn check_running_generation(&self, context: &Context, generation: u64) -> Result<()> {
        let checkpoint = self.load(context)?;
        ensure!(
            checkpoint.as_ref().is_some_and(|checkpoint| {
                checkpoint.record.generation == generation
                    && checkpoint.record.intent == BindingIntent::Running
                    && checkpoint.record.observation == BindingObservation::Confirmed
            }),
            "provider binding changed during operation; outcome may be unknown"
        );
        Ok(())
    }

    /// A successful application interaction may extend idle retention, never
    /// the original maximum lifetime. Provider polling must not call this.
    /// Publication requires the same confirmed running generation before and
    /// after durability. A failure after provider work does not prove rollback.
    pub fn activity(&self, context: &Context, generation: u64) -> HandlerFuture<()> {
        let prepared = (|| {
            self.check_running_generation(context, generation)?;
            let scope = self.check(context)?;
            let changed = crate::storage::container_maintenance::activity(
                scope,
                &self.name,
                generation,
                crate::asyncrt::wall_ms().max(0),
            )?;
            if changed {
                super::container_supervision::controller::publish(context)?;
            }
            changed
                .then(|| context.storage().map(|storage| storage.sync()))
                .transpose()
        })();
        let journal = self.clone();
        let context = context.clone();
        Box::pin(async move {
            if let Some(flush) = prepared? {
                flush.await?;
            }
            journal.check_running_generation(&context, generation)?;
            Ok(())
        })
    }

    /// Refuse new application work after a supervised retention deadline.
    /// Reconciliation and explicit destruction remain available.
    pub fn check_retention(&self, context: &Context) -> Result<()> {
        let scope = self.check(context)?;
        if let Some(task) = crate::storage::container_maintenance::list(scope)?
            .into_iter()
            .find(|task| task.binding == self.name.as_ref())
        {
            if task.deadline()? <= crate::asyncrt::wall_ms().max(task.logical_ms) {
                return Err(super::container_supervision::RetentionExpired.into());
            }
        }
        Ok(())
    }

    /// Prepare a shared-group binding change in the current invocation's private
    /// transaction, without submitting a checkpoint or waiting for durability.
    /// This is local preparation, like `Storage::put_json`; the returned record
    /// is not an execution grant or proof that the change committed.
    ///
    /// Before provider I/O, await `fence_execution` or the provider authority's
    /// `before_effect` gate. They prove all prepared state at the invocation's
    /// original Quorum/S3 minimum. If no further I/O is needed, the ordinary
    /// command output gate proves this observation together with its receipt.
    /// Retain lifecycle admission through I/O and settlement. Changed records
    /// invalidate existing execution grants; refresh before another effect.
    ///
    /// Native/Fleet events use `compare_exchange`; this preparation path refuses
    /// them before mutation rather than returning an unproven native checkpoint.
    pub fn prepare_exchange(
        &self,
        context: &Context,
        expected: Option<u64>,
        record: BindingRecord,
    ) -> Result<BindingCheckpoint> {
        ensure!(
            context.raft_storage.is_some(),
            super::consensus::CommandFailure::UnsupportedCapability
        );
        self.prepare_local(context, expected, record)
    }

    fn prepare_local(
        &self,
        context: &Context,
        expected: Option<u64>,
        record: BindingRecord,
    ) -> Result<BindingCheckpoint> {
        let scope = self.check(context)?;
        self.check_record(context, &record)?;
        let checkpoint = crate::storage::container_bindings::compare_exchange(
            scope,
            &self.name,
            expected,
            context.identity().unwrap().epoch,
            record.clone(),
            context
                .container_supervision
                .as_ref()
                .and_then(|registry| registry.find(&self.name, &record))
                .map(|registration| registration.policy),
            crate::asyncrt::wall_ms().max(0),
        )?;
        if context.raft_storage.is_none() {
            super::container_supervision::controller::publish(context)?;
        }
        Ok(checkpoint)
    }

    /// Atomically replace the expected revision and await its required durability
    /// proof before returning. An error after the write can leave a retained
    /// pending intent. A successful return does not grant remote fencing.
    /// Shared retirement keeps its maintenance obligation until framework
    /// confirmation also fences the independent controller at this checkpoint.
    pub fn compare_exchange(
        &self,
        context: &Context,
        expected: Option<u64>,
        record: BindingRecord,
    ) -> HandlerFuture<BindingCheckpoint> {
        let prepared = (|| {
            let checkpoint = self.prepare_local(context, expected, record)?;
            Ok::<_, anyhow::Error>((checkpoint, context.storage()?.sync()))
        })();
        let journal = self.clone();
        let context = context.clone();
        Box::pin(async move {
            let (checkpoint, flush) = prepared?;
            flush.await?;
            let current = journal.load(&context)?;
            ensure!(
                current.as_ref() == Some(&checkpoint),
                "binding revision changed while awaiting durability"
            );
            Ok(checkpoint)
        })
    }
}
