// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Independently owned engine fences and original physical-operation outcomes.
use super::DockerOptions;
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::containers::{
    ExecutionClaim, ExecutionControllerFailure, ExecutionOperation, ExecutionOperationKind,
    ExecutionOutcome, ExecutionPendingOperation,
};
use cellule_ltx::{FileSystem, HostFileLock};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
};

const MAGIC: &[u8] = b"CELLULE_DOCKER_BACKEND_1\n";
const MAX_RECORD_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PhysicalOperation {
    pub claim: ExecutionClaim,
    pub operation: ExecutionOperation,
    pub outcome: Option<ExecutionOutcome>,
    /// An outbound rule is reserved but cannot reach its helper until this
    /// marker has been cleared in a synced journal transition.
    pub awaiting_outbound_entry: bool,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Slot {
    pub high: ExecutionClaim,
    pub active: bool,
    pub transition: u64,
    pub operations: BTreeMap<String, PhysicalOperation>,
}

/// One original custody operation that owns a volume's write admission.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct VolumeHold {
    pub operation: [u8; 16],
    /// The canonical request digest; a reused ID with other bytes refuses.
    pub digest: [u8; 32],
}

/// A custody-managed workspace volume. The instance identity comes from the
/// custody authority and is checked against it whenever the volume is used.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct VolumeRecord {
    /// The resource key of the binding that owns the volume.
    pub key: String,
    /// The creation token Docker's driver call must present.
    pub token: [u8; 16],
    /// Absent until custody reserves a restored instance.
    pub instance: Option<[u8; 32]>,
    pub checkpoint: Option<VolumeHold>,
    /// The restore that installed this instance, until it is activated.
    pub restore: Option<VolumeHold>,
}

impl VolumeRecord {
    pub fn held(&self) -> bool {
        self.checkpoint.is_some() || self.restore.is_some()
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct State {
    pub format: u8,
    pub configuration: [u8; 32],
    pub engine: String,
    pub slots: BTreeMap<String, Slot>,
    pub revoked: BTreeSet<String>,
    pub incarnations: BTreeMap<String, String>,
    pub recoveries: BTreeMap<String, String>,
    /// Custody-managed workspace volumes by Docker volume name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub volumes: BTreeMap<String, VolumeRecord>,
}

impl State {
    /// Recheck custody inside the serialized durable transition. A cancelled
    /// async waiter may release admission while its earlier write still joins.
    pub fn reserve(&mut self, operation: PhysicalOperation) -> Result<()> {
        self.check(&operation.claim)?;
        let key = key(&operation.claim);
        let id = super::hex(&operation.operation.id);
        let slot = self.slots.get_mut(&key).context("Docker fence missing")?;
        if let Some(existing) = slot.operations.get(&id) {
            ensure!(
                existing.claim == operation.claim && existing.operation == operation.operation,
                ExecutionControllerFailure::ConflictingRequest
            );
            anyhow::bail!(ExecutionControllerFailure::UnknownOperation);
        }
        slot.operations.insert(id, operation);
        Ok(())
    }

    pub fn enter_outbound(
        &mut self,
        claim: &ExecutionClaim,
        operation: &ExecutionOperation,
    ) -> Result<()> {
        self.check(claim)?;
        let entry = self
            .slots
            .get_mut(&key(claim))
            .and_then(|slot| slot.operations.get_mut(&super::hex(&operation.id)))
            .filter(|entry| entry.claim == *claim && entry.operation == *operation)
            .context(ExecutionControllerFailure::ConflictingRequest)?;
        ensure!(
            entry.awaiting_outbound_entry && entry.outcome.is_none(),
            ExecutionControllerFailure::UnknownOperation
        );
        entry.awaiting_outbound_entry = false;
        Ok(())
    }

    fn current_slot(&self, claim: &ExecutionClaim) -> Result<&Slot> {
        ensure!(
            !self.revoked.contains(&history(claim)?),
            ExecutionControllerFailure::RevokedHistory
        );
        let logical = logical(claim.history(), claim.binding())?;
        ensure!(
            self.incarnations.get(&logical) == Some(&history(claim)?),
            ExecutionControllerFailure::RevokedHistory
        );
        ensure!(
            !self.recoveries.contains_key(&logical),
            ExecutionControllerFailure::RecoveryPending
        );
        self.slots
            .get(&key(claim))
            .context(ExecutionControllerFailure::StaleClaim)
    }

    pub fn check(&self, claim: &ExecutionClaim) -> Result<()> {
        let slot = self.current_slot(claim)?;
        ensure!(slot.high == *claim, ExecutionControllerFailure::StaleClaim);
        ensure!(slot.active, ExecutionControllerFailure::RecoveryPending);
        // A volume checkpoint or an unactivated restore suspends every
        // provider effect of the binding until its operation settles.
        ensure!(
            !self.volume_held(&key(claim)),
            ExecutionControllerFailure::RecoveryPending
        );
        Ok(())
    }

    /// The claim is the binding's current one, whether or not it is active.
    pub fn check_current(&self, claim: &ExecutionClaim) -> Result<()> {
        let slot = self.current_slot(claim)?;
        ensure!(slot.high == *claim, ExecutionControllerFailure::StaleClaim);
        Ok(())
    }

    pub fn volume_held(&self, key: &str) -> bool {
        self.volumes
            .values()
            .any(|record| record.key == key && record.held())
    }

    pub fn check_generation(&self, claim: &ExecutionClaim) -> Result<()> {
        let slot = self.current_slot(claim)?;
        ensure!(
            claim.same_running_generation(&slot.high),
            ExecutionControllerFailure::StaleClaim
        );
        ensure!(slot.active, ExecutionControllerFailure::Busy);
        ensure!(
            !self.volume_held(&key(claim)),
            ExecutionControllerFailure::RecoveryPending
        );
        Ok(())
    }

    pub fn check_configured_session(
        &self,
        claim: &ExecutionClaim,
        opening: [u8; 16],
    ) -> Result<()> {
        let slot = self.current_slot(claim)?;
        ensure!(slot.high == *claim, ExecutionControllerFailure::StaleClaim);
        ensure!(slot.active, ExecutionControllerFailure::RecoveryPending);
        ensure!(
            !self.volume_held(&key(claim)),
            ExecutionControllerFailure::RecoveryPending
        );
        let operation = slot
            .operations
            .get(&super::hex(&opening))
            .filter(|operation| {
                operation.claim == *claim
                    && operation.operation.kind == ExecutionOperationKind::Configure
            })
            .context(ExecutionControllerFailure::StaleClaim)?;
        // The helper can install its route before the replacement journal is
        // synced. Receiving or acknowledging callbacks requires the original
        // operation's published receipt.
        match &operation.outcome {
            Some(ExecutionOutcome::Completed(bytes)) if bytes.is_empty() => Ok(()),
            None => anyhow::bail!(ExecutionControllerFailure::RecoveryPending),
            Some(_) => anyhow::bail!(ExecutionControllerFailure::StaleClaim),
        }
    }

    pub fn original_operation(
        &self,
        current: &ExecutionClaim,
        original: &ExecutionPendingOperation,
    ) -> Result<Option<&PhysicalOperation>> {
        self.check(current)?;
        ensure!(
            logical(current.history(), current.binding())?
                == logical(original.claim.history(), original.claim.binding())?
                && original.operation.id != [0; 16]
                && original.operation.expires_unix_ms > 0,
            ExecutionControllerFailure::ConflictingRequest
        );
        let slot = self
            .slots
            .get(&key(&original.claim))
            .context("original Docker history missing")?;
        ensure!(
            original.claim.sequence() <= slot.high.sequence()
                && (original.claim.sequence() != slot.high.sequence()
                    || original.claim == slot.high),
            ExecutionControllerFailure::ConflictingRequest
        );
        let operation = slot.operations.get(&super::hex(&original.operation.id));
        if let Some(operation) = operation {
            ensure!(
                operation.claim == original.claim && operation.operation == original.operation,
                ExecutionControllerFailure::ConflictingRequest
            );
        }
        Ok(operation)
    }
}

pub(super) struct Journal {
    options: DockerOptions,
    fs: Arc<dyn FileSystem>,
    // Physical replacement has one writer. Published state remains available
    // to synchronous admission/receipt reads while that writer syncs files.
    writer: Mutex<()>,
    state: Mutex<Arc<State>>,
    _lock: HostFileLock,
    poisoned: AtomicBool,
    #[cfg(test)]
    pub(super) attempts: std::sync::atomic::AtomicUsize,
}

pub(super) fn key(claim: &ExecutionClaim) -> String {
    super::hex(&claim.resource_key())
}

pub(super) fn history(claim: &ExecutionClaim) -> Result<String> {
    history_id(claim.history())
}

pub(super) fn logical(
    history: &cellule::sdk::consensus::CellHistory,
    binding: &str,
) -> Result<String> {
    let mut hash = Sha256::new();
    hash.update(b"cellule-docker-logical-binding-1");
    hash.update(history.cluster.bytes());
    hash.update(history.namespace.bytes());
    hash.update((history.cell.as_str().len() as u64).to_be_bytes());
    hash.update(history.cell.as_str().as_bytes());
    hash.update((binding.len() as u64).to_be_bytes());
    hash.update(binding.as_bytes());
    Ok(super::hex(&hash.finalize()))
}

pub(super) fn history_id(history: &cellule::sdk::consensus::CellHistory) -> Result<String> {
    let mut hash = Sha256::new();
    hash.update(b"cellule-docker-history-1");
    hash.update(history.cluster.bytes());
    hash.update(history.namespace.bytes());
    hash.update(history.incarnation.bytes());
    hash.update((history.cell.as_str().len() as u64).to_be_bytes());
    hash.update(history.cell.as_str().as_bytes());
    Ok(super::hex(&hash.finalize()))
}

impl Journal {
    pub fn create(
        options: DockerOptions,
        fs: Arc<dyn FileSystem>,
        engine: String,
    ) -> Result<Arc<Self>> {
        match fs.symlink_metadata(&options.directory) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Ok(_) => anyhow::bail!("Docker backend directory exists; open its original state"),
            Err(e) => return Err(e.into()),
        }
        cellule_ltx::host::create_dir_all_durable(&*fs, &options.directory)?;
        let lock = fs.lock_file(&options.directory.join("backend.lock"))?;
        let state = State {
            format: 1,
            configuration: options.digest()?,
            engine,
            slots: BTreeMap::new(),
            revoked: BTreeSet::new(),
            incarnations: BTreeMap::new(),
            recoveries: BTreeMap::new(),
            volumes: BTreeMap::new(),
        };
        let journal = Arc::new(Self {
            options,
            fs,
            writer: Mutex::new(()),
            state: Mutex::new(Arc::new(state.clone())),
            _lock: lock,
            poisoned: AtomicBool::new(false),
            #[cfg(test)]
            attempts: std::sync::atomic::AtomicUsize::new(0),
        });
        journal.write(&state)?;
        Ok(journal)
    }

    pub fn open(
        options: DockerOptions,
        fs: Arc<dyn FileSystem>,
        engine: &str,
    ) -> Result<Arc<Self>> {
        ensure!(
            fs.symlink_metadata(&options.directory)?.is_dir,
            "Docker backend directory missing or linked"
        );
        let lock = fs.lock_file(&options.directory.join("backend.lock"))?;
        let state = read(&*fs, &options.directory.join("state"))?;
        ensure!(
            state.format == 1 && state.configuration == options.digest()? && state.engine == engine,
            "Docker backend identity, configuration or engine changed"
        );
        ensure!(
            state.slots.len() <= options.max_resources
                && state.revoked.len() <= options.max_resources,
            "Docker backend inventory exceeds bound"
        );
        ensure!(
            state.incarnations.len() <= options.max_resources
                && state.recoveries.len() <= options.max_resources
                && state.volumes.len() <= options.max_resources,
            "Docker backend history inventory exceeds bound"
        );
        ensure!(
            options.custody.is_some() || state.volumes.is_empty(),
            "Docker backend records custody volumes without a custody authority"
        );
        for (key, slot) in &state.slots {
            ensure!(
                *key == self::key(&slot.high) && slot.operations.len() <= options.max_operations,
                "invalid Docker backend fence inventory"
            );
            for (id, operation) in &slot.operations {
                ensure!(
                    *id == super::hex(&operation.operation.id)
                        && self::key(&operation.claim) == *key
                        && operation.claim.sequence() <= slot.high.sequence()
                        && (!operation.awaiting_outbound_entry
                            || (operation.outcome.is_none()
                                && operation.operation.kind == ExecutionOperationKind::Configure)),
                    "invalid Docker backend operation inventory"
                );
            }
        }
        let journal = Arc::new(Self {
            options,
            fs,
            writer: Mutex::new(()),
            state: Mutex::new(Arc::new(state)),
            _lock: lock,
            poisoned: AtomicBool::new(false),
            #[cfg(test)]
            attempts: std::sync::atomic::AtomicUsize::new(0),
        });
        // Opening is never admission. The controller must reassert every exact
        // fence, joining old execution before this backend accepts an effect.
        journal.change(|state| {
            for slot in state.slots.values_mut() {
                slot.active = false;
                slot.transition = slot
                    .transition
                    .checked_add(1)
                    .context("Docker fence transition exhausted")?;
                for operation in slot.operations.values_mut() {
                    if operation.awaiting_outbound_entry {
                        // The original owner is excluded by the store lock.
                        // Helper entry was impossible while this marker held.
                        operation.awaiting_outbound_entry = false;
                        operation.outcome = Some(ExecutionOutcome::Refused);
                    }
                }
            }
            Ok(())
        })?;
        Ok(journal)
    }

    pub fn view<T>(&self, read: impl FnOnce(&State) -> Result<T>) -> Result<T> {
        ensure!(
            !self.poisoned.load(Ordering::Acquire) && !self.writer.is_poisoned(),
            ExecutionControllerFailure::Unavailable
        );
        let state = self
            .state
            .lock()
            .map_err(|_| anyhow::anyhow!("Docker backend state poisoned"))?
            .clone();
        ensure!(
            !self.poisoned.load(Ordering::Acquire) && !self.writer.is_poisoned(),
            ExecutionControllerFailure::Unavailable
        );
        read(&state)
    }

    pub fn check(&self, claim: &ExecutionClaim) -> Result<()> {
        self.view(|state| state.check(claim))
    }

    pub fn change<T>(&self, update: impl FnOnce(&mut State) -> Result<T>) -> Result<T> {
        ensure!(
            !self.poisoned.load(Ordering::Acquire),
            "Docker backend storage is unavailable"
        );
        #[cfg(test)]
        self.attempts.fetch_add(1, Ordering::Release);
        let _writer = self
            .writer
            .lock()
            .map_err(|_| anyhow::anyhow!("Docker backend writer poisoned"))?;
        // A queued writer may have passed the first check before its
        // predecessor's uncertain persistence failure. It cannot touch disk.
        ensure!(
            !self.poisoned.load(Ordering::Acquire),
            "Docker backend storage is unavailable"
        );
        let current = self
            .state
            .lock()
            .map_err(|_| anyhow::anyhow!("Docker backend state poisoned"))?
            .clone();
        let mut next = (*current).clone();
        let result = update(&mut next)?;
        ensure!(
            next.slots.len() <= self.options.max_resources
                && next.revoked.len() <= self.options.max_resources
                && next.incarnations.len() <= self.options.max_resources
                && next.recoveries.len() <= self.options.max_resources
                && next
                    .slots
                    .values()
                    .all(|slot| slot.operations.len() <= self.options.max_operations),
            "Docker backend receipt capacity exhausted"
        );
        if let Err(error) = self.write(&next) {
            self.poisoned.store(true, Ordering::Release);
            return Err(error);
        }
        *self
            .state
            .lock()
            .map_err(|_| anyhow::anyhow!("Docker backend state poisoned"))? = Arc::new(next);
        Ok(result)
    }

    fn write(&self, state: &State) -> Result<()> {
        let body = serde_json::to_vec(state)?;
        // Reserve the largest bounded encoded result before physical entry.
        // Never discover receipt-capacity exhaustion only after an effect.
        let pending = state
            .slots
            .values()
            .map(|slot| {
                slot.operations
                    .values()
                    .filter(|op| op.outcome.is_none())
                    .count()
            })
            .sum::<usize>();
        let reservation = pending
            .checked_mul((self.options.max_body_bytes * 2 + 4096) * 4 + 256)
            .and_then(|reserved| reserved.checked_add(body.len()))
            .context("Docker receipt reservation overflow")?;
        ensure!(
            reservation <= MAX_RECORD_BYTES,
            "Docker result receipt capacity exhausted before execution"
        );
        let mut bytes = Vec::with_capacity(MAGIC.len() + 32 + body.len());
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&Sha256::digest(&body));
        bytes.extend_from_slice(&body);
        ensure!(
            bytes.len() <= MAX_RECORD_BYTES,
            "Docker backend record exceeds bound"
        );
        let temporary = self.options.directory.join("state.next");
        let mut file = self.fs.create(&temporary)?;
        file.write_all_window(&bytes)?;
        file.sync_all()?;
        self.fs
            .rename(&temporary, &self.options.directory.join("state"))?;
        self.fs.sync_all(&self.options.directory)?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "journal_tests.rs"]
mod tests;

fn read(fs: &dyn FileSystem, path: &Path) -> Result<State> {
    ensure!(
        fs.symlink_metadata(path)?.is_file,
        "Docker state is not a regular file"
    );
    let mut file = fs.open(path)?;
    let len = usize::try_from(file.file_len()?)?;
    let offset = MAGIC.len() + 32;
    ensure!(
        (offset..=MAX_RECORD_BYTES).contains(&len),
        "Docker state length exceeds bound"
    );
    let bytes = file.read_exact_at(0, len)?;
    ensure!(
        &bytes[..MAGIC.len()] == MAGIC
            && bytes[MAGIC.len()..offset] == Sha256::digest(&bytes[offset..])[..],
        "Docker state checksum differs"
    );
    serde_json::from_slice(&bytes[offset..]).context("decode Docker backend state")
}
