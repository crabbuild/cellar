// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! An independent custody authority for checkpointed Docker volumes.
//!
//! The authority serves a Docker volume driver and a private control API from
//! its own journal. Each volume instance has a random identity that never
//! repeats, and its storage carries that identity in a marker outside the
//! application-writable mount. Docker attaches a volume only by consuming a
//! single-use lease that the controller armed, so attachments keep refusing
//! while the controller is offline; every refusal is journaled.
//!
//! A checkpoint closes write admission under its original operation, seals
//! once every attachment has drained, and captures the quiescent bytes into an
//! immutable manifest over content-addressed chunks. Its receipt survives lost
//! replies and restarts under the same operation ID. A restore reserves a fresh
//! instance before any destination bytes exist, installs and verifies the
//! selected manifest in isolation, and keeps write admission closed until the
//! controller activates it under the original restore operation.
mod chunks;
mod control;
mod journal;
mod manifest;
mod plugin;
mod profile;
mod server;
mod tree;

pub use chunks::VolumeStore;
pub use control::{CustodyClient, CustodyIdentity};
pub use journal::LeaseOutcome;
pub use manifest::{
    CheckpointReceipt, CheckpointRequest, CheckpointScope, ChunkRef, EntryKind, ManifestEntry,
    ManifestReference, RestoreReceipt, RestoreRequest, VolumeManifest,
};
pub use plugin::TOKEN_OPTION;
pub use profile::VolumeProfile;
pub use server::CustodyServer;

use anyhow::{anyhow, ensure, Context as _, Result};
use bytes::Bytes;
use cellule::asyncrt::ExecutionDomain;
use journal::{Admission, Journal, Origin, Phase, RestorePhase, State};
use manifest::hex_bytes;
use object_store::ObjectStore;
use rand::RngCore as _;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashSet},
    fmt,
    os::fd::OwnedFd,
    path::PathBuf,
    sync::{Arc, Mutex},
};

const DATA: &str = "data";
const MARKER: &str = "instance";
const MAX_MARKER_BYTES: usize = 512;
const MAX_ROOT_ENTRIES: usize = 65_536;

/// Typed refusals. Each keeps its meaning across the control protocol.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CustodyFailure {
    /// The client is pinned to a different custody authority.
    AuthorityChanged,
    UnknownVolume,
    UnknownOperation,
    /// The volume's live instance differs from the one the caller holds.
    InstanceChanged,
    /// The instance's storage is missing or its marker does not verify.
    Lost,
    AdmissionClosed,
    Busy,
    /// Attachments remain; the caller must stop them before sealing.
    Attached,
    Capacity,
    /// The operation ID was used with different request bytes.
    Conflict,
    /// The original deadline passed before physical entry.
    Expired,
    /// The operation has already passed the requested transition.
    Completed,
    Abandoned,
    /// The operation has not reached the requested transition yet.
    Pending,
    /// The volume holding this operation was deleted.
    Retired,
    Unavailable,
}

impl fmt::Display for CustodyFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::AuthorityChanged => "provider-volume custody authority changed",
            Self::UnknownVolume => "unknown provider volume",
            Self::UnknownOperation => "unknown provider-volume operation",
            Self::InstanceChanged => "provider-volume instance changed",
            Self::Lost => "provider-volume storage is missing or unverifiable",
            Self::AdmissionClosed => "provider-volume write admission is closed",
            Self::Busy => "provider volume is busy",
            Self::Attached => "provider volume still has attachments",
            Self::Capacity => "provider-volume custody capacity exhausted",
            Self::Conflict => "provider-volume operation ID was reused with different bytes",
            Self::Expired => "provider-volume operation deadline passed before entry",
            Self::Completed => "provider-volume operation already completed",
            Self::Abandoned => "provider-volume operation was abandoned",
            Self::Pending => "provider-volume operation is still pending",
            Self::Retired => "provider volume holding this operation was deleted",
            Self::Unavailable => "provider-volume custody is unavailable",
        })
    }
}

impl std::error::Error for CustodyFailure {}

/// The typed refusal carried by an error, if any.
pub fn failure_of(error: &anyhow::Error) -> Option<CustodyFailure> {
    error.downcast_ref::<CustodyFailure>().copied()
}

/// Inventory bounds. The journal is one bounded record, so these bound it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CustodyLimits {
    pub max_volumes: usize,
    /// Unconsumed leases per volume.
    pub max_leases: usize,
    /// Concurrent attachments per volume.
    pub max_mounts: usize,
    /// Checkpoint records retained per live volume.
    pub max_checkpoints: usize,
    pub max_restores: usize,
    pub max_retired: usize,
    pub max_lease_ms: u64,
}

impl Default for CustodyLimits {
    fn default() -> Self {
        Self {
            max_volumes: 128,
            max_leases: 4,
            max_mounts: 16,
            max_checkpoints: 32,
            max_restores: 128,
            max_retired: 1024,
            max_lease_ms: 60_000,
        }
    }
}

impl CustodyLimits {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            (1..=1024).contains(&self.max_volumes)
                && (1..=16).contains(&self.max_leases)
                && (1..=64).contains(&self.max_mounts)
                && (1..=256).contains(&self.max_checkpoints)
                && (1..=1024).contains(&self.max_restores)
                && (1..=16_384).contains(&self.max_retired)
                && (1_000..=300_000).contains(&self.max_lease_ms),
            "invalid provider-volume custody limits"
        );
        // A coarse upper bound on the encoded journal, so a full inventory can
        // always persist its next transition.
        let volume = 2048 + self.max_leases * 256 + self.max_mounts * 384;
        let checkpoints = self.max_checkpoints * 3072;
        let worst = self
            .max_volumes
            .checked_mul(volume + checkpoints)
            .and_then(|bytes| bytes.checked_add(self.max_restores * 2048))
            .and_then(|bytes| {
                bytes.checked_add(self.max_retired * (512 + self.max_checkpoints * 40))
            })
            .context("provider-volume custody limits overflow")?;
        ensure!(
            worst <= journal::MAX_RECORD_BYTES,
            "provider-volume custody limits exceed the journal record bound"
        );
        Ok(())
    }
}

/// Ownership the admitted provider applies to a fresh mount and its entries.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VolumeOwnership {
    pub uid: u32,
    pub gid: u32,
}

/// The authority's immutable configuration, bound into its journal.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CustodyOptions {
    /// Private journal directory, on storage independent of `volumes`.
    pub directory: PathBuf,
    /// Private root of the volume instances. Each mount is
    /// `<volumes>/<instance>/data`; the instance marker stays outside it.
    pub volumes: PathBuf,
    /// The Docker volume driver this authority serves.
    pub driver: String,
    /// Isolates this authority's manifests and chunks within its store.
    pub store_prefix: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ownership: Option<VolumeOwnership>,
    pub profile: VolumeProfile,
    pub limits: CustodyLimits,
}

impl CustodyOptions {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.directory.is_absolute() && self.volumes.is_absolute(),
            "provider-volume custody paths must be absolute"
        );
        ensure!(
            !self.directory.starts_with(&self.volumes)
                && !self.volumes.starts_with(&self.directory),
            "provider-volume journal and volumes need separate trees"
        );
        ensure!(
            journal::bounded(&self.driver, 64)
                && self
                    .driver
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-'),
            "invalid provider-volume driver name"
        );
        self.profile.validate()?;
        self.limits.validate()
    }

    pub fn digest(&self) -> Result<[u8; 32]> {
        let mut digest = Sha256::new();
        digest.update(b"cellule-volume-custody-1\0");
        digest.update(serde_json::to_vec(self)?);
        Ok(digest.finalize().into())
    }
}

/// A volume's custody state, as one consistent journal observation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VolumeInspection {
    #[serde(with = "hex_bytes")]
    pub authority: [u8; 16],
    pub volume: String,
    #[serde(with = "hex_bytes")]
    pub instance: [u8; 32],
    /// The instance marker and mount directory verify against the journal.
    pub verified: bool,
    /// The operation that holds write admission closed, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub closed_by: Option<String>,
    /// The restore operation that installed this instance, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restored_by: Option<String>,
    /// The Engine's lookups see this name.
    pub presented: bool,
    /// Active Docker mount IDs.
    pub mounts: Vec<String>,
    pub leases: usize,
    pub attachments: u64,
    pub refusals: u64,
    pub last_attachment: Option<u64>,
    pub last_refusal: Option<u64>,
    /// The journal position of this observation.
    pub position: u64,
}

/// The durable phase of one original checkpoint operation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case", deny_unknown_fields)]
pub enum CheckpointStatus {
    /// Admission is closed; these attachments must stop before sealing.
    Closed {
        mounts: Vec<String>,
    },
    /// The bytes are quiescent; capture has not finished.
    Sealed,
    /// The manifest is durable and write admission stays closed.
    Captured {
        receipt: CheckpointReceipt,
    },
    Released {
        receipt: CheckpointReceipt,
        publication: String,
    },
    Abandoned,
}

/// The durable phase of one original restore operation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case", deny_unknown_fields)]
pub enum RestoreStatus {
    Reserved {
        #[serde(with = "hex_bytes")]
        instance: [u8; 32],
    },
    /// Installed and verified in isolation; admission stays closed.
    Installed {
        receipt: RestoreReceipt,
    },
    Activated {
        receipt: RestoreReceipt,
    },
    Abandoned,
}

/// The authority. Physical work runs on its execution domain; journal
/// transitions are synced before any reply that depends on them.
pub struct VolumeCustody {
    options: CustodyOptions,
    authority: [u8; 16],
    domain: Arc<ExecutionDomain>,
    journal: Arc<Journal>,
    root: OwnedFd,
    store: VolumeStore,
    // In-process serialization of physical work under one operation ID.
    operations: Mutex<BTreeMap<[u8; 16], Arc<tokio::sync::Mutex<()>>>>,
}

type Serial = Arc<tokio::sync::OwnedMutexGuard<()>>;

fn random<const N: usize>() -> [u8; N] {
    let mut bytes = [0u8; N];
    cellule::asyncrt::rng("volume-custody").fill_bytes(&mut bytes);
    bytes
}

fn unix_now() -> Result<u64> {
    u64::try_from(cellule::asyncrt::wall_ms()).context("wall clock precedes the Unix epoch")
}

impl VolumeCustody {
    /// Create a new authority over an empty volumes root.
    pub async fn create(
        domain: Arc<ExecutionDomain>,
        options: CustodyOptions,
        store: Arc<dyn ObjectStore>,
    ) -> Result<Arc<Self>> {
        Self::initialize(domain, options, store, true).await
    }

    /// Reopen the original authority. A missing or changed journal refuses.
    pub async fn open(
        domain: Arc<ExecutionDomain>,
        options: CustodyOptions,
        store: Arc<dyn ObjectStore>,
    ) -> Result<Arc<Self>> {
        Self::initialize(domain, options, store, false).await
    }

    async fn initialize(
        domain: Arc<ExecutionDomain>,
        options: CustodyOptions,
        store: Arc<dyn ObjectStore>,
        create: bool,
    ) -> Result<Arc<Self>> {
        options.validate()?;
        let configuration = options.digest()?;
        let store = VolumeStore::new(store, &options.store_prefix)?;
        let (fs, authority) = domain
            .run(async { (cellule::asyncrt::fs(), random::<16>()) })
            .await?;
        let settings = options.clone();
        let (journal, root) = domain
            .blocking(move || -> Result<_> {
                let root = tree::open_directory(&settings.volumes)?;
                tree::check_private(&root)?;
                let journal = if create {
                    ensure!(
                        tree::is_empty(&root)?,
                        "provider-volume root is not empty; open its original authority"
                    );
                    Journal::create(
                        settings.directory.clone(),
                        settings.limits,
                        fs,
                        authority,
                        configuration,
                    )?
                } else {
                    Journal::open(
                        settings.directory.clone(),
                        settings.limits,
                        fs,
                        configuration,
                    )?
                };
                Ok((journal, root))
            })?
            .await??;
        let authority = journal.view(|state| Ok(state.authority))?;
        let custody = Arc::new(Self {
            options,
            authority,
            domain,
            journal,
            root,
            store,
            operations: Mutex::new(BTreeMap::new()),
        });
        custody.sweep().await?;
        Ok(custody)
    }

    pub fn authority(&self) -> [u8; 16] {
        self.authority
    }

    pub fn options(&self) -> &CustodyOptions {
        &self.options
    }

    pub fn store(&self) -> &VolumeStore {
        &self.store
    }

    /// The host path Docker mounts for an instance.
    pub fn mountpoint(&self, instance: &[u8; 32]) -> PathBuf {
        self.options.volumes.join(hex::encode(instance)).join(DATA)
    }

    async fn change<T: Send + 'static>(
        &self,
        update: impl FnOnce(&mut State) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let journal = self.journal.clone();
        self.domain
            .blocking(move || journal.change(update))?
            .await?
    }

    async fn physical<T: Send + 'static>(
        self: &Arc<Self>,
        work: impl FnOnce(&Self) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let custody = self.clone();
        self.domain.blocking(move || work(&custody))?.await?
    }

    /// Serialize physical work under one operation. Blocking work holds a
    /// clone of the guard, so a retry after a dropped request waits until
    /// the earlier walk or install has stopped touching the instance.
    async fn serialize(&self, operation: [u8; 16]) -> Result<Serial> {
        let lock = {
            let mut operations = self
                .operations
                .lock()
                .map_err(|_| CustodyFailure::Unavailable)?;
            operations.retain(|_, lock| Arc::strong_count(lock) > 1);
            operations.entry(operation).or_default().clone()
        };
        Ok(Arc::new(lock.lock_owned().await))
    }

    fn marker(&self, volume: &str, instance: &[u8; 32]) -> Vec<u8> {
        format!(
            "CELLULE_VOLUME_INSTANCE_1\nauthority={}\ninstance={}\nvolume={volume}\n",
            hex::encode(self.authority),
            hex::encode(instance)
        )
        .into_bytes()
    }

    /// Create an instance's private directory, marker and empty mount.
    /// Repeating it for the same reserved instance is harmless.
    fn materialize(&self, volume: &str, instance: &[u8; 32]) -> Result<OwnedFd> {
        let directory = tree::ensure_directory(&self.root, &hex::encode(instance), 0o700)?;
        tree::write_marker(&directory, MARKER, &self.marker(volume, instance))?;
        let data = tree::ensure_directory(&directory, DATA, 0o755)?;
        ensure!(
            tree::same_device(&directory, &data)?,
            "provider-volume mount directory is a nested mount"
        );
        tree::set_owner(&data, self.ownership())?;
        Ok(data)
    }

    fn ownership(&self) -> Option<(u32, u32)> {
        self.options
            .ownership
            .map(|ownership| (ownership.uid, ownership.gid))
    }

    /// Open an instance's mount after verifying its marker. Any mismatch,
    /// absence or link reports the instance as lost.
    fn open_instance(&self, volume: &str, instance: &[u8; 32]) -> Result<OwnedFd> {
        let verify = || -> Result<OwnedFd> {
            let directory = tree::open_child(&self.root, &hex::encode(instance))?
                .context("provider-volume instance directory is missing")?;
            let marker = tree::read_marker(&directory, MARKER, MAX_MARKER_BYTES)?
                .context("provider-volume instance marker is missing")?;
            ensure!(
                marker == self.marker(volume, instance),
                "provider-volume instance marker differs"
            );
            let data = tree::open_child(&directory, DATA)?
                .context("provider-volume mount directory is missing")?;
            ensure!(
                tree::same_device(&directory, &data)?,
                "provider-volume mount directory is a nested mount"
            );
            Ok(data)
        };
        verify().map_err(|error| error.context(CustodyFailure::Lost))
    }

    fn verified(&self, volume: &str, instance: &[u8; 32]) -> bool {
        self.open_instance(volume, instance).is_ok()
    }

    /// Delete every instance directory the journal no longer keeps: retired
    /// and abandoned instances whose removal a crash interrupted, including
    /// those whose records the bounded inventory has since forgotten.
    async fn sweep(self: &Arc<Self>) -> Result<()> {
        let keep = self.journal.view(|state| {
            let mut keep: HashSet<String> = state
                .volumes
                .values()
                .map(|volume| hex::encode(volume.instance))
                .collect();
            keep.extend(
                state
                    .restores
                    .values()
                    .filter(|restore| matches!(restore.phase, RestorePhase::Reserved { .. }))
                    .map(|restore| hex::encode(restore.instance)),
            );
            Ok(keep)
        })?;
        self.physical(move |custody| {
            for name in tree::child_names(&custody.root, MAX_ROOT_ENTRIES)? {
                let instance = name.len() == 64
                    && name
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte));
                if instance && !keep.contains(&name) {
                    tree::remove_child(&custody.root, &name)?;
                }
            }
            Ok(())
        })
        .await
    }

    /// Register a fresh instance under the controller's creation token, or
    /// return the instance the original create registered.
    pub async fn create_volume(
        self: &Arc<Self>,
        volume: String,
        token: [u8; 16],
    ) -> Result<[u8; 32]> {
        manifest::validate_volume_name(&volume)?;
        let limits = self.options.limits;
        let name = volume.clone();
        let candidate = random::<32>();
        let instance = self
            .change(move |state| state.create_volume(&limits, &name, token, candidate))
            .await?;
        self.physical(move |custody| custody.materialize(&volume, &instance).map(drop))
            .await?;
        Ok(instance)
    }

    /// Retire an idle instance and delete its storage.
    pub async fn remove_volume(self: &Arc<Self>, volume: String, instance: [u8; 32]) -> Result<()> {
        let limits = self.options.limits;
        self.change(move |state| state.remove_volume(&limits, &volume, instance))
            .await?;
        self.physical(move |custody| tree::remove_child(&custody.root, &hex::encode(instance)))
            .await
    }

    /// The Engine now stores this name with the controller's labels: show it
    /// to the Engine's lookups. Repeating it changes nothing.
    pub async fn present(self: &Arc<Self>, volume: String, instance: [u8; 32]) -> Result<()> {
        let limits = self.options.limits;
        self.change(move |state| state.present(&limits, &volume, instance))
            .await
    }

    pub async fn inspect(self: &Arc<Self>, volume: String) -> Result<VolumeInspection> {
        let (inspection, instance) = self.journal.view(|state| {
            let record = state
                .volumes
                .get(&volume)
                .context(CustodyFailure::UnknownVolume)?;
            let inspection = VolumeInspection {
                authority: state.authority,
                volume: volume.clone(),
                instance: record.instance,
                verified: false,
                closed_by: match &record.admission {
                    Admission::Open => None,
                    Admission::Closed { operation, .. } => Some(hex::encode(operation)),
                },
                restored_by: match &record.origin {
                    Origin::Restored { operation, .. } => Some(hex::encode(operation)),
                    Origin::Created { .. } => None,
                },
                presented: state.presented.contains(&volume),
                mounts: record.mounts.keys().cloned().collect(),
                leases: record.leases.len(),
                attachments: record.attachments,
                refusals: record.refusals,
                last_attachment: record.last_attachment,
                last_refusal: record.last_refusal,
                position: state.sequence,
            };
            Ok((inspection, record.instance))
        })?;
        let name = inspection.volume.clone();
        let verified = self
            .physical(move |custody| Ok(custody.verified(&name, &instance)))
            .await?;
        Ok(VolumeInspection {
            verified,
            ..inspection
        })
    }

    /// Arm a single-use attachment lease for the exact live instance.
    pub async fn arm(
        self: &Arc<Self>,
        volume: String,
        instance: [u8; 32],
        purpose: String,
        lease: [u8; 16],
        expires_unix_ms: u64,
    ) -> Result<()> {
        self.journal.view(|state| {
            let record = state
                .volumes
                .get(&volume)
                .context(CustodyFailure::UnknownVolume)?;
            ensure!(record.instance == instance, CustodyFailure::InstanceChanged);
            Ok(())
        })?;
        let name = volume.clone();
        self.physical(move |custody| custody.open_instance(&name, &instance).map(drop))
            .await?;
        let limits = self.options.limits;
        let now = unix_now()?;
        self.change(move |state| {
            state.arm(
                &limits,
                &volume,
                instance,
                &purpose,
                lease,
                now,
                expires_unix_ms,
            )
        })
        .await
    }

    pub async fn disarm(&self, volume: String, lease: [u8; 16]) -> Result<LeaseOutcome> {
        self.change(move |state| state.disarm(&volume, lease)).await
    }

    /// Forget attachments that the controller proved have no process left.
    pub async fn detach(
        &self,
        volume: String,
        instance: [u8; 32],
        mounts: Vec<String>,
    ) -> Result<()> {
        self.change(move |state| state.detach(&volume, instance, &mounts))
            .await
    }

    pub async fn checkpoint_status(&self, operation: [u8; 16]) -> Result<CheckpointStatus> {
        self.journal.view(|state| {
            let (name, checkpoint) = state.checkpoint(&operation)?;
            Ok(match checkpoint.phase {
                Phase::Closed { .. } => CheckpointStatus::Closed {
                    mounts: state.volumes[&name].mounts.keys().cloned().collect(),
                },
                Phase::Sealed { .. } => CheckpointStatus::Sealed,
                Phase::Captured { receipt, .. } => CheckpointStatus::Captured { receipt },
                Phase::Released {
                    receipt,
                    publication,
                    ..
                } => CheckpointStatus::Released {
                    receipt,
                    publication,
                },
                Phase::Abandoned { .. } => CheckpointStatus::Abandoned,
            })
        })
    }

    /// Advance one original checkpoint as far as its attachments allow:
    /// close write admission, seal once drained, then capture and record
    /// the manifest. Repeating the request reconciles the same operation.
    pub async fn checkpoint(
        self: &Arc<Self>,
        request: CheckpointRequest,
    ) -> Result<CheckpointStatus> {
        request.validate()?;
        ensure!(
            request.profile == self.options.profile.digest(),
            CustodyFailure::Conflict
        );
        let digest = request.digest()?;
        let operation = request.operation;
        let serial = self.serialize(operation).await?;
        let limits = self.options.limits;
        let now = unix_now()?;
        self.change(move |state| state.close(&limits, &request, digest, now))
            .await?;
        loop {
            match self.checkpoint_status(operation).await? {
                CheckpointStatus::Closed { mounts } if !mounts.is_empty() => {
                    return Ok(CheckpointStatus::Closed { mounts });
                }
                CheckpointStatus::Closed { .. } => {
                    let now = unix_now()?;
                    match self.change(move |state| state.seal(&operation, now)).await {
                        Ok(_) => {}
                        // An unmount raced in; report the current inventory.
                        Err(error) if failure_of(&error) == Some(CustodyFailure::Attached) => {}
                        Err(error) => return Err(error),
                    }
                }
                CheckpointStatus::Sealed => {
                    let receipt = self.capture(operation, serial.clone()).await?;
                    self.change(move |state| state.captured(&receipt)).await?;
                }
                status => return Ok(status),
            }
        }
    }

    /// Capture the sealed bytes. Chunks upload while the tree is walked; the
    /// manifest is written last, so a reachable manifest implies its chunks.
    async fn capture(
        self: &Arc<Self>,
        operation: [u8; 16],
        serial: Serial,
    ) -> Result<CheckpointReceipt> {
        let (volume, checkpoint) = self.journal.view(|state| state.checkpoint(&operation))?;
        let Phase::Sealed { at: sealed } = checkpoint.phase else {
            anyhow::bail!(CustodyFailure::Conflict);
        };
        let request = checkpoint.request;
        let profile = self.options.profile;
        // Each side owns its channel end, so either failing stops the other.
        let (sender, mut receiver) = tokio::sync::mpsc::channel::<([u8; 32], Bytes)>(2);
        let custody = self.clone();
        let name = volume.clone();
        let instance = request.instance;
        let walker = self.domain.blocking(move || -> Result<tree::Captured> {
            let _serial = serial;
            let root = custody.open_instance(&name, &instance)?;
            let mut sent = HashSet::new();
            tree::capture(&root, &profile, &mut |digest, bytes| {
                if sent.insert(digest) {
                    sender
                        .blocking_send((digest, Bytes::copy_from_slice(bytes)))
                        .map_err(|_| anyhow!("provider-volume upload stopped"))?;
                }
                Ok(())
            })
        })?;
        let store = &self.store;
        let upload = async move {
            while let Some((digest, bytes)) = receiver.recv().await {
                store.put_chunk(digest, bytes).await?;
            }
            Ok::<_, anyhow::Error>(())
        };
        let (walked, uploaded) = futures_util::future::join(walker, upload).await;
        let captured = walked??;
        uploaded?;
        let manifest = VolumeManifest {
            format: 1,
            authority: self.authority,
            instance,
            operation,
            request: checkpoint.digest,
            scope: request.scope.clone(),
            profile,
            sealed,
            total_bytes: captured.total_bytes,
            entries: captured.entries,
        };
        let reference = self.store.put_manifest(&manifest).await?;
        Ok(CheckpointReceipt {
            operation,
            request: checkpoint.digest,
            authority: self.authority,
            volume,
            instance,
            sealed,
            scope: manifest.scope.clone(),
            manifest: reference,
            entries: u32::try_from(manifest.entries.len())?,
            chunks: u32::try_from(manifest.chunk_count())?,
            total_bytes: manifest.total_bytes,
        })
    }

    /// Reopen write admission once the exact cut retains the manifest.
    pub async fn release(
        &self,
        operation: [u8; 16],
        publication: String,
    ) -> Result<CheckpointReceipt> {
        self.change(move |state| state.release(&operation, &publication))
            .await
    }

    /// Reopen write admission after the cell excluded publication.
    pub async fn abandon(&self, operation: [u8; 16]) -> Result<()> {
        // An in-flight capture finishes first, so admission never reopens
        // while the walk still reads the sealed bytes.
        let _serial = self.serialize(operation).await?;
        self.change(move |state| state.abandon(&operation)).await
    }

    pub async fn restore_status(&self, operation: [u8; 16]) -> Result<RestoreStatus> {
        self.journal.view(|state| {
            Ok(match state.restore(&operation)?.phase {
                RestorePhase::Reserved { .. } => RestoreStatus::Reserved {
                    instance: state.restore(&operation)?.instance,
                },
                RestorePhase::Installed { receipt, .. } => RestoreStatus::Installed { receipt },
                RestorePhase::Activated { receipt, .. } => RestoreStatus::Activated { receipt },
                RestorePhase::Abandoned { .. } => RestoreStatus::Abandoned,
            })
        })
    }

    /// Install a selected manifest into a fresh isolated instance under the
    /// original restore operation. Retries continue the same reservation.
    pub async fn restore(self: &Arc<Self>, request: RestoreRequest) -> Result<RestoreStatus> {
        request.validate()?;
        let digest = request.digest()?;
        let operation = request.operation;
        let serial = self.serialize(operation).await?;
        let limits = self.options.limits;
        let now = unix_now()?;
        let candidate = random::<32>();
        let reservation = request.clone();
        let restore = self
            .change(move |state| {
                state.reserve_restore(&limits, &reservation, digest, candidate, now)
            })
            .await?;
        match restore.phase {
            RestorePhase::Reserved { .. } => {}
            RestorePhase::Abandoned { .. } => anyhow::bail!(CustodyFailure::Abandoned),
            _ => return self.restore_status(operation).await,
        }
        // Verify the exact selected manifest before any destination bytes.
        let manifest = self.store.get_manifest(&request.manifest).await?;
        ensure!(
            manifest.operation == request.checkpoint
                && manifest.scope == request.source
                && manifest.profile == self.options.profile,
            CustodyFailure::Conflict
        );
        let instance = restore.instance;
        let volume = request.volume.clone();
        let owner = self.ownership();
        let (sender, mut receiver) = tokio::sync::mpsc::channel::<Bytes>(2);
        let custody = self.clone();
        let selected = manifest.clone();
        let held = serial.clone();
        let installer = self.domain.blocking(move || -> Result<()> {
            let _serial = held;
            // The reservation owns this instance's storage alone; a partial
            // earlier attempt is cleared before installing again.
            let data = custody.materialize(&volume, &instance)?;
            tree::clear(&data, 0)?;
            let mut installer = tree::Installer::new(data, owner)?;
            for entry in &selected.entries {
                match entry.kind {
                    EntryKind::Directory => installer.directory(entry)?,
                    EntryKind::File => {
                        let mut file = installer.create_file(entry)?;
                        for _ in &entry.chunks {
                            let bytes = receiver
                                .blocking_recv()
                                .context("provider-volume download stopped")?;
                            tree::Installer::write_chunk(&mut file, &bytes)?;
                        }
                        tree::Installer::finish_file(file, entry)?;
                    }
                }
            }
            let root = installer.finish(&selected)?;
            tree::verify(&root, &selected)
        })?;
        let store = &self.store;
        let entries = &manifest.entries;
        let download = async move {
            for chunk in entries.iter().flat_map(|entry| &entry.chunks) {
                let bytes = store.get_chunk(chunk).await?;
                if sender.send(bytes).await.is_err() {
                    break;
                }
            }
            Ok::<_, anyhow::Error>(())
        };
        let (installed, downloaded) = futures_util::future::join(installer, download).await;
        downloaded?;
        installed??;
        let receipt = RestoreReceipt {
            operation,
            request: digest,
            authority: self.authority,
            volume: request.volume.clone(),
            instance,
            manifest: request.manifest,
            entries: u32::try_from(manifest.entries.len())?,
            total_bytes: manifest.total_bytes,
            installed: 0,
        };
        let receipt = self
            .change(move |state| state.install_restore(&receipt))
            .await?;
        drop(serial);
        Ok(RestoreStatus::Installed { receipt })
    }

    /// Reopen write admission after the fresh binding is committed.
    pub async fn activate(&self, operation: [u8; 16]) -> Result<RestoreReceipt> {
        self.change(move |state| state.activate_restore(&operation))
            .await
    }

    /// Refuse a restore that was never activated, forever, and delete its
    /// storage. An installed instance is discarded with its volume record.
    pub async fn abandon_restore(self: &Arc<Self>, operation: [u8; 16]) -> Result<()> {
        let _serial = self.serialize(operation).await?;
        let instance = self
            .change(move |state| state.abandon_restore(&operation))
            .await?;
        self.physical(move |custody| tree::remove_child(&custody.root, &hex::encode(instance)))
            .await
    }
}

#[cfg(test)]
#[path = "custody_tests.rs"]
mod custody_tests;
