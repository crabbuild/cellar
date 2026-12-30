// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Independently owned, bounded Docker execution. Application commands execute
//! inside an isolated container; its root is a host-owned idle scaffold, never
//! an application entrypoint. Generation changes stop the old process tree.
//! Changes of owner within a running generation fence invocation sessions
//! and keep the process namespace. No mutation is replayed.
mod admission;
mod engine;
mod journal;
mod network;
#[cfg(test)]
#[path = "receipt_tests.rs"]
mod receipt_tests;
mod relay;
#[cfg(test)]
#[path = "restart_tests.rs"]
mod restart_tests;
mod session;
mod submission;
mod upgrade;
#[cfg(test)]
#[path = "volume_tests.rs"]
mod volume_tests;
mod volumes;
mod work;
use super::{Reply, Request};
use admission::Admission;
use anyhow::{ensure, Context as _, Result};
use cellule::{
    asyncrt::ExecutionDomain,
    sdk::{consensus::CellHistory, containers::*, HandlerFuture},
};
use engine::Engine;
use journal::{Journal, PhysicalOperation, Slot};
pub use network::DockerOutboundOptions;
use serde::{Deserialize, Serialize};
use session::Scope;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
};
use tokio::sync::{Notify, Semaphore};
pub use volumes::{DockerVolumeCheckpoint, DockerVolumeCustody, DockerVolumeRestore};

pub(super) const PROVIDER: &str = "docker-exec";
pub(super) const OPERATIONS: &[crate::Operation] = &[
    crate::Operation::Start,
    crate::Operation::Destroy,
    crate::Operation::Reconcile,
    crate::Operation::Running,
    crate::Operation::Monitor,
    crate::Operation::Signal,
    crate::Operation::ExecOutput,
    crate::Operation::ReadFile,
    crate::Operation::WriteFile,
    crate::Operation::StatFile,
    crate::Operation::ListFiles,
];

pub(super) fn validate_parameters(
    operation: crate::Operation,
    input: &serde_json::Value,
) -> Result<()> {
    ensure!(
        OPERATIONS.contains(&operation) || super::protocol::session(operation),
        cellule::sdk::consensus::CommandFailure::UnsupportedCapability
    );
    if operation == crate::Operation::Start {
        let options = &input["options"];
        ensure!(
            options["entrypoint"].is_null() && options["enable_internet"].as_bool() != Some(true),
            "Docker exec profile uses a host-owned idle root and isolated networking"
        );
        if let Some(labels) = options["labels"].as_array() {
            for label in labels {
                ensure!(
                    !label[0]
                        .as_str()
                        .unwrap_or_default()
                        .starts_with("cellule."),
                    "reserved Docker execution label"
                );
            }
        }
    }
    if operation == crate::Operation::ExecOutput {
        ensure!(
            input["options"]["pty"].is_null(),
            cellule::sdk::consensus::CommandFailure::UnsupportedCapability
        );
    }
    if operation == crate::Operation::Exec {
        // The PID handshake passes argv to `exec`; refuse what it cannot
        // carry here, before the opening is journaled or enters the Engine.
        ensure!(
            input["options"]["cmd"][0]
                .as_str()
                .is_some_and(|command| !command.is_empty() && !command.starts_with('-')),
            "exec requires a nonempty executable without a leading hyphen"
        );
    }
    if operation == crate::Operation::ConnectWebSocket {
        ensure!(
            matches!(input["custody"].as_str(), Some("leased" | "invocation")),
            "invalid port custody"
        );
        upgrade::request(input, "cellule-handshake-validation")?;
    }
    if operation == crate::Operation::Connect {
        ensure!(
            input["custody"] == "invocation",
            "TCP relay requires invocation custody"
        );
    }
    Ok(())
}

/// Immutable host policy. The image must be preinstalled by digest and contain
/// `/bin/sleep`. Its fixed idle root is infrastructure, not an application
/// callback. Custom root entrypoints, Internet access and host mounts refuse.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DockerOptions {
    pub directory: PathBuf,
    pub socket: PathBuf,
    pub binding: String,
    pub owner: String,
    pub image: String,
    pub memory_bytes: u64,
    pub nano_cpus: u64,
    pub pids: u32,
    pub max_resources: usize,
    pub max_operations: usize,
    pub max_inflight: usize,
    /// Live interactive process sessions per binding. Each retains at most
    /// `max_body_bytes` of unread output per stream until its opening deadline.
    pub max_sessions: usize,
    pub max_body_bytes: usize,
    pub max_operation_ms: u64,
    /// Install the offline helper namespace and permit explicitly configured
    /// routes through the provider's fenced proxy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outbound: Option<DockerOutboundOptions>,
    /// Serve the workspace volume through an independent custody authority,
    /// for checkpointed volumes. Without it, only a retained volume recovers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custody: Option<DockerVolumeCustody>,
}

impl DockerOptions {
    fn validate(&self) -> Result<()> {
        if let Some(outbound) = &self.outbound {
            outbound.validate()?;
        }
        if let Some(custody) = &self.custody {
            custody.validate()?;
        }
        ensure!(
            self.directory.is_absolute() && self.socket.is_absolute(),
            "Docker storage/socket paths must be absolute"
        );
        ensure!(
            !self.binding.is_empty()
                && self.binding.len() <= 128
                && self
                    .binding
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_'),
            "invalid Docker binding"
        );
        ensure!(
            self.owner.len() == 32 && self.owner.bytes().all(|b| b.is_ascii_hexdigit()),
            "Docker owner requires a unique 128-bit hex identity"
        );
        let image = self
            .image
            .strip_prefix("sha256:")
            .context("Docker backend requires an immutable local image ID")?;
        ensure!(
            image.len() == 64 && image.bytes().all(|b| b.is_ascii_hexdigit()),
            "invalid Docker image digest"
        );
        ensure!(
            (16 * 1024 * 1024..=16 * 1024 * 1024 * 1024).contains(&self.memory_bytes)
                && (1_000_000..=16_000_000_000).contains(&self.nano_cpus)
                && (8..=4096).contains(&self.pids)
                && (1..=128).contains(&self.max_resources)
                && (1..=4096).contains(&self.max_operations)
                && (2..=128).contains(&self.max_inflight)
                && (1..=64).contains(&self.max_sessions)
                && (1..=64 * 1024).contains(&self.max_body_bytes)
                && (1..=60_000).contains(&self.max_operation_ms),
            "invalid Docker resource bounds"
        );
        Ok(())
    }

    fn digest(&self) -> Result<[u8; 32]> {
        let mut digest = Sha256::new();
        digest.update(b"cellule-docker-execution-1");
        digest.update(serde_json::to_vec(self)?);
        Ok(digest.finalize().into())
    }

    pub fn identity(&self) -> Result<BackendIdentity> {
        self.validate()?;
        Ok(BackendIdentity {
            binding: self.binding.clone(),
            provider: PROVIDER.into(),
            configuration_digest: hex(&self.digest()?),
        })
    }
}

/// Independently verifies permanent old-host fencing. Docker process termination
/// alone cannot stop old Cellule hosts from restarting on another engine.
/// Implementations must be idempotent and fail closed on unknown outcomes.
pub trait DockerHistoryFence: Send + Sync + 'static {
    fn fence(self: Arc<Self>, old: CellHistory, successor: CellHistory) -> HandlerFuture<()>;
}

/// A controller-only Engine owner with independent durable fences and receipts.
/// Keep its private socket and journal out of application containers/voter disks.
pub struct DockerBackend {
    options: DockerOptions,
    identity: BackendIdentity,
    domain: Arc<ExecutionDomain>,
    engine: Engine,
    journal: Arc<Journal>,
    admission: Admission,
    capacity: Arc<Semaphore>,
    observations: Arc<Semaphore>,
    jobs: Mutex<BTreeMap<String, BTreeMap<[u8; 16], u64>>>,
    sessions: Arc<session::Sessions>,
    changed: Notify,
    closed: AtomicBool,
    history_fence: Arc<dyn DockerHistoryFence>,
}

struct Job {
    backend: Arc<DockerBackend>,
    key: String,
    operation: [u8; 16],
}

enum FencePurpose {
    Activate,
    Restore,
}

#[derive(PartialEq, Eq)]
enum FenceTransition {
    Active,
    SameGeneration,
    StopNamespace,
}

impl Drop for Job {
    fn drop(&mut self) {
        if let Ok(mut jobs) = self.backend.jobs.lock() {
            if let Some(operations) = jobs.get_mut(&self.key) {
                operations.remove(&self.operation);
                if operations.is_empty() {
                    jobs.remove(&self.key);
                }
            }
        }
        self.backend.changed.notify_waiters();
    }
}

pub(super) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

impl DockerBackend {
    pub async fn create(
        domain: Arc<ExecutionDomain>,
        options: DockerOptions,
        history_fence: Arc<dyn DockerHistoryFence>,
    ) -> Result<Arc<Self>> {
        Self::initialize(domain, options, history_fence, true).await
    }

    /// Open the original independently durable store. Missing/corrupt state or
    /// another daemon/image refuses. Opening fences the old application and
    /// helper processes before admitting any effects. Submitted mutations whose
    /// physical result was not durably recorded require operator reconciliation.
    pub async fn open(
        domain: Arc<ExecutionDomain>,
        options: DockerOptions,
        history_fence: Arc<dyn DockerHistoryFence>,
    ) -> Result<Arc<Self>> {
        Self::initialize(domain, options, history_fence, false).await
    }

    async fn initialize(
        domain: Arc<ExecutionDomain>,
        options: DockerOptions,
        history_fence: Arc<dyn DockerHistoryFence>,
        create: bool,
    ) -> Result<Arc<Self>> {
        let identity = options.identity()?;
        let engine = Engine::new(&options)?;
        let id = domain.run(engine.check()).await??;
        if let Some(custody) = &options.custody {
            domain.run(custody.verify()).await??;
        }
        if create {
            ensure!(
                domain.run(engine.resources(None)).await??.is_empty()
                    && domain.run(engine.volumes()).await??.is_empty()
                    && domain
                        .run(engine.network_inventory(None))
                        .await??
                        .is_empty(),
                "Docker owner already has resources; restore its original backend store"
            );
        }
        let fs = domain.run(async { cellule::asyncrt::fs() }).await?;
        let policy = options.clone();
        let journal = domain
            .blocking(move || {
                if create {
                    Journal::create(policy, fs, id)
                } else {
                    Journal::open(policy, fs, &id)
                }
            })?
            .await??;
        engine
            .records
            .set(journal.clone())
            .map_err(|_| anyhow::anyhow!("Docker custody journal already established"))?;
        if !create {
            // Journal::open has made every slot durably inactive under the
            // original store lock. Join the old processes even if an unresolved
            // mutation prevents opening the backend for further operations.
            domain.run(engine.stop_all(None)).await??;
            journal.view(|state| {
                ensure!(
                    state
                        .slots
                        .values()
                        .all(
                            |slot| slot.operations.values().all(|op| op.outcome.is_some()
                                || matches!(
                                    op.operation.kind,
                                    ExecutionOperationKind::Inspect | ExecutionOperationKind::Read
                                ))
                        ),
                    ExecutionControllerFailure::RecoveryPending
                );
                Ok(())
            })?;
        }
        let backend = Arc::new(Self {
            capacity: Arc::new(Semaphore::new(options.max_inflight)),
            observations: Arc::new(Semaphore::new(options.max_inflight - 1)),
            sessions: session::Sessions::new(options.max_sessions, options.max_body_bytes),
            options,
            identity,
            domain,
            engine,
            journal,
            admission: Admission::default(),
            jobs: Mutex::new(BTreeMap::new()),
            changed: Notify::new(),
            closed: AtomicBool::new(false),
            history_fence,
        });
        Ok(backend)
    }

    async fn update<T: Send + 'static>(
        &self,
        update: impl FnOnce(&mut journal::State) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let journal = self.journal.clone();
        self.domain
            .blocking(move || journal.change(update))?
            .await?
    }

    async fn wait_jobs(&self, key: Option<&str>) -> Result<()> {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let done = {
                let jobs = self
                    .jobs
                    .lock()
                    .map_err(|_| anyhow::anyhow!("Docker job inventory poisoned"))?;
                key.map_or(jobs.is_empty(), |key| !jobs.contains_key(key))
            };
            if done {
                return Ok(());
            }
            changed.await;
        }
    }

    /// The monotonic deadline captured when the operation's job was admitted.
    fn job_deadline(&self, claim: &ExecutionClaim, operation: &ExecutionOperation) -> Result<u64> {
        Ok(self
            .jobs
            .lock()
            .map_err(|_| ExecutionControllerFailure::Unavailable)?
            .get(&journal::key(claim))
            .and_then(|jobs| jobs.get(&operation.id))
            .copied()
            .ok_or(ExecutionControllerFailure::UnknownOperation)?)
    }

    fn check_operation(
        &self,
        claim: &ExecutionClaim,
        operation: &ExecutionOperation,
    ) -> Result<()> {
        self.journal.check(claim)?;
        let deadline = self.job_deadline(claim, operation)?;
        ensure!(
            cellule::asyncrt::mono_ms() < deadline
                && u64::try_from(cellule::asyncrt::wall_ms())? < operation.expires_unix_ms,
            ExecutionControllerFailure::UnknownOperation
        );
        Ok(())
    }

    async fn record_outcome(
        &self,
        key: String,
        id: String,
        outcome: ExecutionOutcome,
    ) -> Result<()> {
        self.update(move |state| {
            let operation = state
                .slots
                .get_mut(&key)
                .context("Docker fence missing")?
                .operations
                .get_mut(&id)
                .context("Docker operation missing")?;
            ensure!(
                operation.outcome.is_none()
                    && (!operation.awaiting_outbound_entry
                        || matches!(
                            outcome,
                            ExecutionOutcome::Refused | ExecutionOutcome::ExpiredBeforeSubmission
                        )),
                ExecutionControllerFailure::RecoveryPending
            );
            operation.awaiting_outbound_entry = false;
            operation.outcome = Some(outcome);
            Ok(())
        })
        .await
    }

    /// A failed transport/output collector cannot establish the outcome of a
    /// submitted mutation. Keep its original operation unknown and stop the
    /// process namespace before releasing the owned job. Do not take admission:
    /// a concurrent revocation holds it while joining this very job.
    async fn quarantine_mutation(&self, key: &str) -> Result<()> {
        let pending_key = key.to_owned();
        let inactive = self
            .update(move |state| {
                let slot = state
                    .slots
                    .get_mut(&pending_key)
                    .context("Docker fence missing")?;
                slot.active = false;
                slot.transition = slot
                    .transition
                    .checked_add(1)
                    .context("Docker fence transition exhausted")?;
                Ok(())
            })
            .await;
        // Attempt physical termination even if durable storage failed. That
        // failure still refuses subsequent admission through the journal.
        // The next revocation joins the closed sessions' custody.
        let closed = self.sessions.close(Scope::Binding(key));
        let stopped = self.engine.stop_all(Some(key)).await;
        inactive?;
        closed?;
        stopped
    }

    /// Stop admission, stop all owned processes, join started operations and
    /// repeat termination after joins to cover a Create already in flight.
    /// Retain containers and the independent store for exact reopening.
    pub async fn shutdown(self: &Arc<Self>) -> Result<()> {
        let service = self.clone();
        self.domain
            .run(async move { service.shutdown_owned().await })
            .await?
    }

    async fn shutdown_owned(&self) -> Result<()> {
        self.closed.store(true, Ordering::Release);
        let _admission = self.admission.exclusive().await;
        let inactive = self
            .update(|state| {
                for slot in state.slots.values_mut() {
                    slot.active = false;
                }
                Ok(())
            })
            .await;
        // Persistence or an earlier termination failure must not bypass the
        // remaining cleanup. Joining covers entered jobs; the final stop also
        // covers a Create that completed after the first inventory. Return the
        // original failure even when the process namespace has been stopped.
        let closed = self.sessions.close(Scope::All);
        let stopped = self.engine.stop_all(None).await;
        let joined = self.wait_jobs(None).await;
        // Openings joined above may have started custody after the close.
        let sessions = self.sessions.join(Scope::All).await;
        let stopped_after_join = self.engine.stop_all(None).await;
        inactive
            .and(closed)
            .and(stopped)
            .and(joined)
            .and(sessions)
            .and(stopped_after_join)
    }

    fn fence(
        self: Arc<Self>,
        successor: Option<ExecutionClaim>,
        purpose: FencePurpose,
    ) -> HandlerFuture<()> {
        Box::pin(async move {
            let claim = successor.context("Docker revocation requires an exact successor")?;
            let service = self.clone();
            self.domain
                .run(async move { service.revoke_to(claim, purpose).await })
                .await?
        })
    }

    async fn revoke_to(
        self: &Arc<Self>,
        successor: ExecutionClaim,
        purpose: FencePurpose,
    ) -> Result<()> {
        ensure!(
            !self.closed.load(Ordering::Acquire),
            ExecutionControllerFailure::Unavailable
        );
        let key = journal::key(&successor);
        let admission = self.admission.resource(&key).await?;
        // Shutdown closes before waiting for exclusive admission. A revocation
        // queued earlier must recheck after entering, before any journal/Engine
        // mutation can reactivate its scaffold.
        ensure!(
            !self.closed.load(Ordering::Acquire),
            ExecutionControllerFailure::Unavailable
        );
        let service = self.clone();
        // Only an admitted fence owns work past cancellation. Keep admission
        // through cleanup so a retry cannot interrupt an inactive transition.
        self.domain
            .spawn(async move {
                let _admission = admission;
                service.fence_claim(key, successor, purpose).await
            })?
            .await?
    }

    async fn fence_claim(
        &self,
        key: String,
        successor: ExecutionClaim,
        purpose: FencePurpose,
    ) -> Result<()> {
        let claim = successor.clone();
        let transition = self
            .update(move |state| {
                ensure!(
                    !state.revoked.contains(&journal::history(&claim)?),
                    ExecutionControllerFailure::RevokedHistory
                );
                let logical = journal::logical(claim.history(), claim.binding())?;
                let history = journal::history(&claim)?;
                ensure!(
                    !state.recoveries.contains_key(&logical),
                    ExecutionControllerFailure::RecoveryPending
                );
                ensure!(
                    state
                        .incarnations
                        .get(&logical)
                        .is_none_or(|current| *current == history),
                    ExecutionControllerFailure::RevokedHistory
                );
                state.incarnations.insert(logical, history);
                if let Some(slot) = state.slots.get_mut(&journal::key(&claim)) {
                    ensure!(
                        claim.sequence() >= slot.high.sequence(),
                        ExecutionControllerFailure::StaleClaim
                    );
                    ensure!(
                        claim.sequence() != slot.high.sequence() || claim == slot.high,
                        ExecutionControllerFailure::ConflictingRequest
                    );
                    if slot.active && claim == slot.high {
                        return Ok(FenceTransition::Active);
                    }
                    let transition = if slot.active && claim.same_running_generation(&slot.high) {
                        FenceTransition::SameGeneration
                    } else {
                        FenceTransition::StopNamespace
                    };
                    slot.high = claim;
                    slot.active = false;
                    slot.transition = slot
                        .transition
                        .checked_add(1)
                        .context("Docker fence transition exhausted")?;
                    Ok(transition)
                } else {
                    state.slots.insert(
                        journal::key(&claim),
                        Slot {
                            high: claim,
                            active: false,
                            transition: 1,
                            operations: BTreeMap::new(),
                        },
                    );
                    Ok(FenceTransition::StopNamespace)
                }
            })
            .await?;
        if transition == FenceTransition::Active {
            return Ok(());
        }
        let stop_namespace = transition == FenceTransition::StopNamespace;
        let scope = if stop_namespace {
            Scope::Binding(&key)
        } else {
            Scope::Invocations(&key)
        };
        self.sessions.close(scope)?;
        if stop_namespace {
            self.engine.stop_all(Some(&key)).await?;
        }
        self.wait_jobs(Some(&key)).await?;
        // An opening joined with the jobs may have installed custody after
        // the first close. A generation change also rescans for late creates.
        self.sessions.join(scope).await?;
        if stop_namespace {
            self.engine.stop_all(Some(&key)).await?;
        } else if let Some(run) = self.engine.network(&key)? {
            // A retained process namespace gets a new proxy activation. Old
            // routes and requests are joined before the successor is admitted.
            run.clear().await?;
        }
        self.journal.view(|state| {
            let slot = state.slots.get(&key).context("Docker fence missing")?;
            ensure!(
                slot.operations.values().all(|op| op.outcome.is_some()
                    || matches!(
                        op.operation.kind,
                        ExecutionOperationKind::Inspect | ExecutionOperationKind::Read
                    )),
                ExecutionControllerFailure::RecoveryPending
            );
            Ok(())
        })?;
        self.engine
            .resume_scaffold(self, &successor, !stop_namespace, purpose)
            .await?;
        self.update(move |state| {
            let slot = state.slots.get_mut(&key).context("Docker fence missing")?;
            ensure!(
                slot.high == successor,
                ExecutionControllerFailure::StaleClaim
            );
            slot.active = true;
            Ok(())
        })
        .await
    }

    async fn reconcile_operation(
        &self,
        current: ExecutionClaim,
        original: ExecutionPendingOperation,
    ) -> Result<Option<ExecutionOutcome>> {
        // Existing immutable receipts are read-only and remain available while
        // unrelated physical fencing holds admission. Unknown stays unknown.
        let existing = self
            .journal
            .view(|state| Ok(state.original_operation(&current, &original)?.cloned()))?;
        if let Some(existing) = existing {
            // An entered operation keeps its exact receipt, including unknown
            // outcomes. Expiry never converts physical uncertainty into refusal.
            return Ok(existing.outcome);
        }
        if u64::try_from(cellule::asyncrt::wall_ms())? < original.operation.expires_unix_ms {
            return Ok(None);
        }
        // Only sealing absence must exclude physical reservation and job
        // installation. Engine inventory is never authoritative here.
        let key = journal::key(&original.claim);
        let _admission = self.admission.resource(&key).await?;
        self.update(move |state| {
            // Validate again in the durable transition. A cancelled waiter can
            // release admission while its owned journal write is still joining.
            if let Some(existing) = state.original_operation(&current, &original)? {
                return Ok(existing.outcome.clone());
            }
            let outcome = ExecutionOutcome::ExpiredBeforeSubmission;
            state
                .slots
                .get_mut(&journal::key(&original.claim))
                .context("original Docker history missing")?
                .operations
                .insert(
                    hex(&original.operation.id),
                    PhysicalOperation {
                        claim: original.claim,
                        operation: original.operation,
                        outcome: Some(outcome.clone()),
                        awaiting_outbound_entry: false,
                    },
                );
            // A delayed execute must encounter this exact immutable receipt.
            // Reply only after the tombstone has been synced successfully.
            Ok(Some(outcome))
        })
        .await
    }
}

impl DockerBackend {
    /// Serve one call on a live session of this exact active claim. Nothing
    /// here takes binding admission: revocation takes it, closes the session
    /// underneath a waiting call and joins the custody that applies effects.
    async fn session_call(
        &self,
        claim: ExecutionClaim,
        opening: [u8; 16],
        token: Option<[u8; 32]>,
        payload: Vec<u8>,
    ) -> Result<Vec<u8>> {
        ensure!(
            !self.closed.load(Ordering::Acquire),
            ExecutionControllerFailure::Unavailable
        );
        let check = || match token {
            Some(_) => self.journal.view(|state| state.check_generation(&claim)),
            None => self.journal.check(&claim),
        };
        check()?;
        let session = self
            .sessions
            .get(&journal::key(&claim), &opening)?
            .filter(|session| session.claim == claim)
            .ok_or(ExecutionControllerFailure::StaleClaim)?;
        let call = super::protocol::SessionRequest::decode(
            &payload,
            self.options.max_body_bytes,
            self.options.max_operation_ms,
        )
        .context(ExecutionControllerFailure::ConflictingRequest)?;
        if let Some(token) = token {
            session.renew(&token)?;
        } else {
            session.check_invocation()?;
        }
        let result = session.call(call, self.options.max_operation_ms).await?;
        check()?;
        super::protocol::SessionReply::encode(result)
    }
}

impl ExecutionControllerBackend for DockerBackend {
    fn supports_outbound(&self, protocol: ContainerOutboundProtocol) -> bool {
        self.options
            .outbound
            .as_ref()
            .is_some_and(|options| options.supports(protocol))
    }

    fn identity(&self) -> BackendIdentity {
        self.identity.clone()
    }

    fn revoke(
        self: Arc<Self>,
        _: Option<ExecutionClaim>,
        successor: Option<ExecutionClaim>,
        _: Vec<ExecutionPendingOperation>,
    ) -> HandlerFuture<()> {
        self.fence(successor, FencePurpose::Activate)
    }

    fn restore_fence(
        self: Arc<Self>,
        _: Option<ExecutionClaim>,
        successor: Option<ExecutionClaim>,
        _: Vec<ExecutionPendingOperation>,
    ) -> HandlerFuture<()> {
        self.fence(successor, FencePurpose::Restore)
    }

    fn execute(
        self: Arc<Self>,
        claim: ExecutionClaim,
        operation: ExecutionOperation,
        payload: Vec<u8>,
    ) -> HandlerFuture<ExecutionOutcome> {
        Box::pin(async move {
            let service = self.clone();
            self.domain
                .run(async move {
                    // Capture the original expiry and capacity in this caller's
                    // first domain poll, before scheduling any durable work.
                    let submission = service.prepare_submission(claim, operation, payload)?;
                    let owner = service.clone();
                    // Dropping the caller detaches this bounded domain task.
                    // It keeps custody through reservation and job installation,
                    // so a joined pre-entry write can still seal original expiry.
                    service
                        .domain
                        .spawn(async move { owner.submit(submission).await })?
                        .await?
                })
                .await?
        })
    }

    fn reconcile(
        self: Arc<Self>,
        current: ExecutionClaim,
        original: ExecutionPendingOperation,
    ) -> HandlerFuture<Option<ExecutionOutcome>> {
        Box::pin(async move {
            let service = self.clone();
            self.domain
                .run(async move { service.reconcile_operation(current, original).await })
                .await?
        })
    }

    fn session(
        self: Arc<Self>,
        claim: ExecutionClaim,
        opening: [u8; 16],
        payload: Vec<u8>,
    ) -> HandlerFuture<Vec<u8>> {
        Box::pin(async move {
            let service = self.clone();
            self.domain
                .run(async move { service.session_call(claim, opening, None, payload).await })
                .await?
        })
    }

    fn leased_session(
        self: Arc<Self>,
        claim: ExecutionClaim,
        opening: [u8; 16],
        token: [u8; 32],
        payload: Vec<u8>,
    ) -> HandlerFuture<Vec<u8>> {
        Box::pin(async move {
            let service = self.clone();
            self.domain
                .run(async move {
                    service
                        .session_call(claim, opening, Some(token), payload)
                        .await
                })
                .await?
        })
    }

    fn configured_session(
        self: Arc<Self>,
        claim: ExecutionClaim,
        opening: [u8; 16],
        payload: Vec<u8>,
    ) -> HandlerFuture<Vec<u8>> {
        Box::pin(async move {
            let service = self.clone();
            self.domain
                .run(async move {
                    ensure!(
                        !service.closed.load(Ordering::Acquire),
                        ExecutionControllerFailure::Unavailable
                    );
                    let check = || {
                        service
                            .journal
                            .view(|state| state.check_configured_session(&claim, opening))
                    };
                    check()?;
                    let run = service
                        .engine
                        .network(&journal::key(&claim))?
                        .context(ExecutionControllerFailure::StaleClaim)?;
                    let mailbox = run.mailbox(opening)?;
                    let response = mailbox.exchange(&payload).await?;
                    check()?;
                    Ok(response)
                })
                .await?
        })
    }

    fn revoke_history(
        self: Arc<Self>,
        old: CellHistory,
        successor: CellHistory,
        _: Option<ExecutionClaim>,
        _: Vec<ExecutionPendingOperation>,
    ) -> HandlerFuture<()> {
        let domain = self.domain.clone();
        Box::pin(async move {
            domain
                .run(async move {
                    ensure!(
                        old.cluster == successor.cluster
                            && old.namespace == successor.namespace
                            && old.cell == successor.cell
                            && old.incarnation != successor.incarnation,
                        "invalid Docker history transition"
                    );
                    let _admission = self.admission.exclusive().await;
                    let revoked = journal::history_id(&old)?;
                    let logical = journal::logical(&old, &self.options.binding)?;
                    let new = journal::history_id(&successor)?;
                    let pending_logical = logical.clone();
                    let pending_new = new.clone();
                    let pending_old = revoked.clone();
                    let old_copy = old.clone();
                    self.update(move |state| {
                        ensure!(
                            state
                                .incarnations
                                .get(&pending_logical)
                                .is_some_and(
                                    |current| current == &pending_old || current == &pending_new
                                ),
                            "Docker recovery source history is unknown"
                        );
                        ensure!(
                            state
                                .recoveries
                                .get(&pending_logical)
                                .is_none_or(|target| target == &pending_new),
                            "Docker recovery successor conflicts"
                        );
                        state.recoveries.insert(pending_logical, pending_new);
                        state.revoked.insert(revoked);
                        for slot in state.slots.values_mut() {
                            if slot.high.history() == &old_copy {
                                slot.active = false;
                            }
                        }
                        Ok(())
                    })
                    .await?;
                    let keys = self.journal.view(|state| {
                        Ok(state
                            .slots
                            .iter()
                            .filter(|(_, slot)| slot.high.history() == &old)
                            .map(|(key, _)| key.clone())
                            .collect::<Vec<_>>())
                    })?;
                    for key in &keys {
                        self.sessions.close(Scope::Binding(key))?;
                        self.engine.stop_all(Some(key)).await?;
                        self.wait_jobs(Some(key)).await?;
                        self.sessions.join(Scope::Binding(key)).await?;
                        self.engine.stop_all(Some(key)).await?;
                    }
                    self.history_fence.clone().fence(old, successor).await?;
                    for key in &keys {
                        self.engine.stop_all(Some(key)).await?;
                    }
                    self.update(move |state| {
                        ensure!(
                            state.recoveries.get(&logical) == Some(&new),
                            "Docker recovery transition changed"
                        );
                        state.incarnations.insert(logical.clone(), new);
                        state.recoveries.remove(&logical);
                        Ok(())
                    })
                    .await
                })
                .await?
        })
    }
}
