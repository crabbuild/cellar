// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Custody-managed workspace volumes.
//!
//! An independent [custody authority](crate::controller::volume) serves the
//! Docker volume driver. The controller journals each instance it creates,
//! checks the authority's live instance whenever it uses the volume, and
//! starts containers only by consuming a lease it armed for that start. Docker
//! therefore cannot attach the volume while this controller is offline.
//!
//! Checkpoint and restore are typed operator operations, not provider
//! operations. Each journals a hold under its original operation ID before any
//! physical effect; the hold suspends every provider effect of the binding
//! until the operation settles, across restarts and owner changes.
use super::{
    engine::Engine,
    journal::{self, VolumeHold, VolumeRecord},
    session::Scope,
    DockerBackend,
};
use crate::controller::volume::{
    failure_of, CheckpointReceipt, CheckpointRequest, CheckpointScope, CheckpointStatus,
    CustodyClient, CustodyFailure, LeaseOutcome, ManifestReference, RestoreReceipt, RestoreRequest,
    RestoreStatus, TOKEN_OPTION,
};
use anyhow::{ensure, Context as _, Result};
use cellule::{
    docker::ContainerId,
    sdk::containers::{ExecutionClaim, ExecutionControllerFailure, ExecutionOperation},
};
use rand::RngCore as _;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{path::PathBuf, sync::atomic::Ordering, sync::Arc};

/// A start lease lives long enough for one container start.
const LEASE_MS: u64 = 30_000;
/// The destination scope's resource before its binding starts.
const UNSTARTED: &str = "unstarted";

/// The custody authority that serves this backend's workspace volumes. The
/// pinned identity and profile are part of the backend configuration digest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DockerVolumeCustody {
    /// The authority's private control socket.
    pub control: PathBuf,
    /// The Docker volume driver the authority serves.
    pub driver: String,
    /// The authority identity: 32 lowercase hex digits.
    pub authority: String,
    /// The mount-profile digest: 64 lowercase hex digits.
    pub profile: String,
}

fn decode<const N: usize>(value: &str, name: &str) -> Result<[u8; N]> {
    ensure!(
        value.len() == N * 2
            && value
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)),
        "invalid provider-volume custody {name}"
    );
    let mut bytes = [0u8; N];
    hex::decode_to_slice(value, &mut bytes)?;
    Ok(bytes)
}

impl DockerVolumeCustody {
    pub(super) fn validate(&self) -> Result<()> {
        ensure!(
            self.control.is_absolute(),
            "provider-volume custody socket path must be absolute"
        );
        ensure!(
            (1..=64).contains(&self.driver.len())
                && self.driver != "local"
                && self
                    .driver
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-'),
            "invalid provider-volume custody driver"
        );
        self.authority_id()?;
        self.profile_digest()?;
        Ok(())
    }

    fn authority_id(&self) -> Result<[u8; 16]> {
        decode(&self.authority, "authority")
    }

    fn profile_digest(&self) -> Result<[u8; 32]> {
        decode(&self.profile, "profile")
    }

    pub(super) fn client(&self) -> Result<CustodyClient> {
        Ok(CustodyClient::new(
            self.control.clone(),
            self.authority_id()?,
        ))
    }

    /// The socket must serve the pinned authority, driver and profile.
    pub(super) async fn verify(&self) -> Result<()> {
        let identity = CustodyClient::discover(&self.control).await?;
        ensure!(
            identity.authority == self.authority_id()?
                && identity.driver == self.driver
                && identity.profile == self.profile_digest()?,
            CustodyFailure::AuthorityChanged
        );
        Ok(())
    }
}

/// An operator's checkpoint of one binding's workspace volume.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DockerVolumeCheckpoint {
    pub operation: [u8; 16],
    /// The cell's effective durability minimum: `quorum` or `s3`.
    pub durability: String,
    /// The original deadline for entering a new capture.
    pub expires_unix_ms: u64,
}

/// An operator's restore of a selected checkpoint into a fresh binding,
/// before that binding's first start.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DockerVolumeRestore {
    pub operation: [u8; 16],
    /// The manifest named by the selected checkpoint receipt.
    pub manifest: ManifestReference,
    /// The original checkpoint operation that captured it.
    pub checkpoint: [u8; 16],
    /// The source binding scope recorded in that manifest.
    pub source: CheckpointScope,
    /// The destination cell's effective durability minimum.
    pub durability: String,
    pub expires_unix_ms: u64,
}

fn now() -> Result<u64> {
    Ok(u64::try_from(cellule::asyncrt::wall_ms())?)
}

impl Engine {
    pub(super) fn driver(&self) -> &str {
        self.options
            .custody
            .as_ref()
            .map_or("local", |custody| custody.driver.as_str())
    }

    fn records(&self) -> Result<&Arc<journal::Journal>> {
        self.records
            .get()
            .context("Docker custody journal is not established")
    }

    pub(super) fn record(&self, volume: &str) -> Result<Option<VolumeRecord>> {
        self.records()?
            .view(|state| Ok(state.volumes.get(volume).cloned()))
    }

    /// The authority's live instance must be the one this controller
    /// recorded, and its storage must verify. Matching names, labels or a
    /// driver alone survive delete and recreate, so they prove nothing.
    pub(super) async fn verify_custody(&self, volume: &str) -> Result<()> {
        let Some(custody) = &self.custody else {
            return Ok(());
        };
        let record = self
            .record(volume)?
            .context(CustodyFailure::UnknownVolume)?;
        let instance = record.instance.context(CustodyFailure::Pending)?;
        let inspection = custody.inspect(volume).await?;
        ensure!(
            inspection.instance == instance,
            CustodyFailure::InstanceChanged
        );
        ensure!(inspection.verified, CustodyFailure::Lost);
        Ok(())
    }

    /// Create the workspace volume. With custody, the instance is journaled
    /// under the start operation before Docker can name it, and an activated
    /// restore for this binding supplies its instance instead. The authority
    /// shows the name to Docker's lookups only once Docker stores it with this
    /// binding's labels; a lookup before then cannot name it without them.
    pub(super) async fn create_volume(
        &self,
        backend: &DockerBackend,
        claim: &ExecutionClaim,
        operation: &ExecutionOperation,
        volume: &str,
        labels: &Value,
    ) -> Result<()> {
        let Some(custody) = &self.custody else {
            self.call(
                "POST",
                "/volumes/create",
                Some(json!({"Name":volume,"Driver":"local","Labels":labels})),
            )
            .await?;
            return Ok(());
        };
        let key = journal::key(claim);
        let token = match self.record(volume)? {
            Some(record) if record.instance.is_some() => {
                ensure!(
                    record.key == key && !record.held(),
                    ExecutionControllerFailure::RecoveryPending
                );
                record.token
            }
            existing => {
                let token = operation.id;
                ensure!(
                    existing
                        .as_ref()
                        .is_none_or(|record| record.key == key && record.token == token),
                    ExecutionControllerFailure::ConflictingRequest
                );
                let (current, name, limit) =
                    (claim.clone(), volume.to_owned(), self.options.max_resources);
                backend
                    .update(move |state| {
                        state.check(&current)?;
                        if !state.volumes.contains_key(&name) {
                            ensure!(
                                state.volumes.len() < limit,
                                ExecutionControllerFailure::Capacity
                            );
                            state.volumes.insert(
                                name,
                                VolumeRecord {
                                    key,
                                    token,
                                    instance: None,
                                    checkpoint: None,
                                    restore: None,
                                },
                            );
                        }
                        Ok(())
                    })
                    .await?;
                let instance = custody.create_volume(volume, token).await?;
                let name = volume.to_owned();
                backend
                    .update(move |state| {
                        let record = state
                            .volumes
                            .get_mut(&name)
                            .context(CustodyFailure::UnknownVolume)?;
                        ensure!(
                            record.instance.is_none_or(|existing| existing == instance),
                            CustodyFailure::InstanceChanged
                        );
                        record.instance = Some(instance);
                        Ok(())
                    })
                    .await?;
                token
            }
        };
        backend.check_operation(claim, operation)?;
        self.call(
            "POST",
            "/volumes/create",
            Some(json!({
                "Name":volume,"Driver":self.driver(),"Labels":labels,
                "DriverOpts":{(TOKEN_OPTION):hex::encode(token)},
            })),
        )
        .await?;
        let instance = self
            .record(volume)?
            .and_then(|record| record.instance)
            .context(CustodyFailure::UnknownVolume)?;
        custody.present(volume, instance).await?;
        self.verify_custody(volume).await
    }

    /// Start a stopped container. With custody, the start must consume a
    /// lease armed for exactly this attachment; the lease is disarmed after.
    pub(super) async fn start_container(
        &self,
        claim: &ExecutionClaim,
        id: &ContainerId,
    ) -> Result<()> {
        let path = format!("/containers/{id}/start");
        let Some(custody) = &self.custody else {
            return self.call("POST", &path, None).await.map(drop);
        };
        let volume = self.volume_name(claim);
        let instance = self
            .record(&volume)?
            .and_then(|record| record.instance)
            .context(CustodyFailure::UnknownVolume)?;
        let mut lease = [0u8; 16];
        cellule::asyncrt::rng("docker-volume-lease").fill_bytes(&mut lease);
        custody
            .arm(&volume, instance, "scaffold", lease, now()? + LEASE_MS)
            .await?;
        let started = self.call("POST", &path, None).await;
        let outcome = custody.disarm(&volume, lease).await;
        started?;
        ensure!(
            outcome? == LeaseOutcome::Consumed,
            "Docker started the scaffold without its provider-volume lease"
        );
        Ok(())
    }

    /// Retire the custody instance so Docker's driver will forget the name.
    /// An instance whose start was interrupted before it was journaled is
    /// found by name: only this controller creates names in its namespace.
    pub(super) async fn remove_custody_volume(&self, volume: &str) -> Result<()> {
        let Some(custody) = &self.custody else {
            return Ok(());
        };
        let record = self.record(volume)?;
        ensure!(
            !record.as_ref().is_some_and(VolumeRecord::held),
            ExecutionControllerFailure::RecoveryPending
        );
        let instance = match record.and_then(|record| record.instance) {
            Some(instance) => Some(instance),
            None => match custody.inspect(volume).await {
                Ok(inspection) => Some(inspection.instance),
                Err(error) if failure_of(&error) == Some(CustodyFailure::UnknownVolume) => None,
                Err(error) => return Err(error),
            },
        };
        if let Some(instance) = instance {
            match custody.remove_volume(volume, instance).await {
                Err(error) if failure_of(&error) != Some(CustodyFailure::UnknownVolume) => {
                    return Err(error)
                }
                _ => {}
            }
        }
        Ok(())
    }

    pub(super) async fn forget_volume(&self, backend: &DockerBackend, volume: &str) -> Result<()> {
        if self.custody.is_none() {
            return Ok(());
        }
        let name = volume.to_owned();
        backend
            .update(move |state| {
                state.volumes.remove(&name);
                Ok(())
            })
            .await
    }

    /// Whether a checkpoint or unactivated restore holds the binding.
    pub(super) fn volume_held(&self, claim: &ExecutionClaim) -> Result<bool> {
        if self.custody.is_none() {
            return Ok(false);
        }
        self.records()?
            .view(|state| Ok(state.volume_held(&journal::key(claim))))
    }
}

impl DockerBackend {
    fn custody(&self) -> Result<&CustodyClient> {
        self.engine
            .custody
            .as_ref()
            .context(cellule::sdk::consensus::CommandFailure::UnsupportedCapability)
    }

    fn volume_scope(
        &self,
        claim: &ExecutionClaim,
        durability: &str,
        resource: &str,
    ) -> Result<CheckpointScope> {
        let record = &claim.checkpoint().record;
        let scope = CheckpointScope {
            history: journal::history(claim)?,
            binding: claim.binding().to_owned(),
            generation: record.generation,
            create_request: record.request_id.clone(),
            resource: resource.to_owned(),
            controller: self.identity.configuration_digest.clone(),
            durability: durability.to_owned(),
        };
        scope.validate()?;
        Ok(scope)
    }

    /// The binding's recorded volume and the claim's currency, read together.
    fn held_volume(&self, claim: &ExecutionClaim) -> Result<(String, VolumeRecord)> {
        let volume = self.engine.volume_name(claim);
        let record = self.journal.view(|state| {
            state.check_current(claim)?;
            let record = state
                .volumes
                .get(&volume)
                .cloned()
                .context(CustodyFailure::UnknownVolume)?;
            ensure!(
                record.key == journal::key(claim),
                CustodyFailure::UnknownVolume
            );
            Ok(record)
        })?;
        Ok((volume, record))
    }

    /// Checkpoint a binding's workspace volume under an original operation.
    ///
    /// The hold is journaled first; from then on every provider effect of the
    /// binding refuses. The binding's sessions and processes are stopped and
    /// joined, then custody closes write admission, seals once the engine's
    /// attachments drained, and captures the sealed bytes. `Closed` asks the
    /// caller to retry; retrying the same request, also through a successor
    /// claim, reconciles the same operation.
    pub async fn checkpoint_volume(
        self: &Arc<Self>,
        claim: ExecutionClaim,
        request: DockerVolumeCheckpoint,
    ) -> Result<CheckpointStatus> {
        let service = self.clone();
        self.domain
            .run(async move { service.checkpoint_owned(claim, request).await })
            .await?
    }

    async fn checkpoint_owned(
        &self,
        claim: ExecutionClaim,
        request: DockerVolumeCheckpoint,
    ) -> Result<CheckpointStatus> {
        ensure!(
            !self.closed.load(Ordering::Acquire),
            ExecutionControllerFailure::Unavailable
        );
        let custody = self.custody()?;
        let key = journal::key(&claim);
        let _admission = self.admission.resource(&key).await?;
        let resource = claim
            .checkpoint()
            .record
            .resource_id
            .clone()
            .context("the binding has no started workspace volume")?;
        let (volume, record) = self.held_volume(&claim)?;
        let instance = record.instance.context(CustodyFailure::Pending)?;
        let profile = self
            .options
            .custody
            .as_ref()
            .context(CustodyFailure::Unavailable)?
            .profile_digest()?;
        let checkpoint = CheckpointRequest {
            operation: request.operation,
            volume: volume.clone(),
            instance,
            scope: self.volume_scope(&claim, &request.durability, &resource)?,
            profile,
            expires_unix_ms: request.expires_unix_ms,
        };
        checkpoint.validate()?;
        let hold = VolumeHold {
            operation: request.operation,
            digest: checkpoint.digest()?,
        };
        let (current, name, at) = (claim.clone(), volume.clone(), now()?);
        let deadline = checkpoint.expires_unix_ms;
        self.update(move |state| {
            state.check_current(&current)?;
            let record = state
                .volumes
                .get_mut(&name)
                .context(CustodyFailure::UnknownVolume)?;
            match record.checkpoint {
                Some(existing) if existing == hold => Ok(()),
                Some(existing) if existing.operation == hold.operation => {
                    Err(ExecutionControllerFailure::ConflictingRequest.into())
                }
                Some(_) => Err(ExecutionControllerFailure::Busy.into()),
                None => {
                    ensure!(
                        record.restore.is_none(),
                        ExecutionControllerFailure::RecoveryPending
                    );
                    ensure!(at < deadline, CustodyFailure::Expired);
                    record.checkpoint = Some(hold);
                    Ok(())
                }
            }
        })
        .await?;
        // Suspend and join the binding as a namespace fence does.
        self.sessions.close(Scope::Binding(&key))?;
        self.engine.stop_all(Some(&key)).await?;
        self.wait_jobs(Some(&key)).await?;
        self.sessions.join(Scope::Binding(&key)).await?;
        self.engine.stop_all(Some(&key)).await?;
        let status = custody.checkpoint(&checkpoint).await?;
        let CheckpointStatus::Closed { mounts } = status else {
            return Ok(status);
        };
        // The scaffold is stopped and joined, and only its starts receive
        // leases, so these attachments have no process left. An engine that
        // skipped an unmount cannot keep the seal waiting.
        custody.detach(&volume, instance, mounts).await?;
        custody.checkpoint(&checkpoint).await
    }

    pub async fn volume_checkpoint_status(
        &self,
        claim: &ExecutionClaim,
        operation: [u8; 16],
    ) -> Result<CheckpointStatus> {
        let custody = self.custody()?;
        self.held_volume(claim)?;
        custody.checkpoint_status(operation).await
    }

    /// Reopen write admission once the exact cell archive cut retains the
    /// manifest; `publication` names that cut. The scaffold restarts with the
    /// binding's next process operation.
    pub async fn release_volume(
        self: &Arc<Self>,
        claim: ExecutionClaim,
        operation: [u8; 16],
        publication: String,
    ) -> Result<CheckpointReceipt> {
        let service = self.clone();
        self.domain
            .run(async move {
                service
                    .settle_checkpoint(claim, operation, Some(publication))
                    .await?
                    .context("released checkpoint has no receipt")
            })
            .await?
    }

    /// Reopen write admission after the cell excluded publication.
    pub async fn abandon_volume_checkpoint(
        self: &Arc<Self>,
        claim: ExecutionClaim,
        operation: [u8; 16],
    ) -> Result<()> {
        let service = self.clone();
        self.domain
            .run(async move {
                service
                    .settle_checkpoint(claim, operation, None)
                    .await
                    .map(drop)
            })
            .await?
    }

    async fn settle_checkpoint(
        &self,
        claim: ExecutionClaim,
        operation: [u8; 16],
        publication: Option<String>,
    ) -> Result<Option<CheckpointReceipt>> {
        let custody = self.custody()?;
        let key = journal::key(&claim);
        let _admission = self.admission.resource(&key).await?;
        let (volume, record) = self.held_volume(&claim)?;
        let held = match record.checkpoint {
            Some(hold) if hold.operation == operation => true,
            Some(_) => anyhow::bail!(ExecutionControllerFailure::Busy),
            // A lost reply: custody reconciles the settled operation.
            None => false,
        };
        let receipt = match publication {
            Some(publication) => {
                let receipt = custody.release(operation, &publication).await?;
                ensure!(
                    receipt.volume == volume && Some(receipt.instance) == record.instance,
                    CustodyFailure::InstanceChanged
                );
                Some(receipt)
            }
            None if held => {
                custody.abandon(operation).await?;
                None
            }
            None => {
                ensure!(
                    custody.checkpoint_status(operation).await? == CheckpointStatus::Abandoned,
                    CustodyFailure::UnknownOperation
                );
                None
            }
        };
        if held {
            self.update(move |state| {
                if let Some(record) = state.volumes.get_mut(&volume) {
                    if record
                        .checkpoint
                        .is_some_and(|hold| hold.operation == operation)
                    {
                        record.checkpoint = None;
                    }
                }
                Ok(())
            })
            .await?;
        }
        Ok(receipt)
    }

    /// Install a selected checkpoint into the fresh binding's volume before
    /// its first start. The volume stays unusable, and the binding's start
    /// refuses, until [`Self::activate_restored_volume`].
    pub async fn restore_volume(
        self: &Arc<Self>,
        claim: ExecutionClaim,
        request: DockerVolumeRestore,
    ) -> Result<RestoreStatus> {
        let service = self.clone();
        self.domain
            .run(async move { service.restore_owned(claim, request).await })
            .await?
    }

    async fn restore_owned(
        &self,
        claim: ExecutionClaim,
        request: DockerVolumeRestore,
    ) -> Result<RestoreStatus> {
        ensure!(
            !self.closed.load(Ordering::Acquire),
            ExecutionControllerFailure::Unavailable
        );
        let custody = self.custody()?;
        let key = journal::key(&claim);
        let _admission = self.admission.resource(&key).await?;
        ensure!(
            claim.checkpoint().record.resource_id.is_none(),
            "a volume restore installs into a binding before its first start"
        );
        let volume = self.engine.volume_name(&claim);
        let restore = RestoreRequest {
            operation: request.operation,
            volume: volume.clone(),
            token: request.operation,
            manifest: request.manifest,
            checkpoint: request.checkpoint,
            source: request.source,
            destination: self.volume_scope(&claim, &request.durability, UNSTARTED)?,
            expires_unix_ms: request.expires_unix_ms,
        };
        restore.validate()?;
        let hold = VolumeHold {
            operation: request.operation,
            digest: restore.digest()?,
        };
        let (current, name, at) = (claim.clone(), volume.clone(), now()?);
        let (limit, deadline) = (self.options.max_resources, restore.expires_unix_ms);
        self.update(move |state| {
            state.check_current(&current)?;
            match state.volumes.get(&name) {
                Some(record) => ensure!(
                    record.key == key
                        && record.token == hold.operation
                        && record.restore.is_none_or(|existing| existing == hold),
                    ExecutionControllerFailure::ConflictingRequest
                ),
                None => {
                    ensure!(at < deadline, CustodyFailure::Expired);
                    ensure!(
                        state.volumes.len() < limit,
                        ExecutionControllerFailure::Capacity
                    );
                    state.volumes.insert(
                        name,
                        VolumeRecord {
                            key,
                            token: hold.operation,
                            instance: None,
                            checkpoint: None,
                            restore: Some(hold),
                        },
                    );
                }
            }
            Ok(())
        })
        .await?;
        let status = custody.restore(&restore).await?;
        if let RestoreStatus::Installed { receipt } | RestoreStatus::Activated { receipt } = &status
        {
            ensure!(receipt.volume == volume, CustodyFailure::InstanceChanged);
            let instance = receipt.instance;
            self.update(move |state| {
                let record = state
                    .volumes
                    .get_mut(&volume)
                    .context(CustodyFailure::UnknownVolume)?;
                ensure!(
                    record.instance.is_none_or(|existing| existing == instance),
                    CustodyFailure::InstanceChanged
                );
                record.instance = Some(instance);
                Ok(())
            })
            .await?;
        }
        Ok(status)
    }

    pub async fn volume_restore_status(
        &self,
        claim: &ExecutionClaim,
        operation: [u8; 16],
    ) -> Result<RestoreStatus> {
        let custody = self.custody()?;
        self.held_volume(claim)?;
        custody.restore_status(operation).await
    }

    /// Open the restored instance once the fresh binding is committed. The
    /// binding's start then attaches the restored instance.
    pub async fn activate_restored_volume(
        self: &Arc<Self>,
        claim: ExecutionClaim,
        operation: [u8; 16],
    ) -> Result<RestoreReceipt> {
        let service = self.clone();
        self.domain
            .run(async move { service.activate_owned(claim, operation).await })
            .await?
    }

    async fn activate_owned(
        &self,
        claim: ExecutionClaim,
        operation: [u8; 16],
    ) -> Result<RestoreReceipt> {
        let custody = self.custody()?;
        let key = journal::key(&claim);
        let _admission = self.admission.resource(&key).await?;
        let (volume, record) = self.held_volume(&claim)?;
        ensure!(
            record.token == operation
                && record
                    .restore
                    .is_none_or(|hold| hold.operation == operation),
            CustodyFailure::UnknownOperation
        );
        let instance = record.instance.context(CustodyFailure::Pending)?;
        let receipt = custody.activate(operation).await?;
        ensure!(
            receipt.volume == volume && receipt.instance == instance,
            CustodyFailure::InstanceChanged
        );
        self.update(move |state| {
            if let Some(record) = state.volumes.get_mut(&volume) {
                if record
                    .restore
                    .is_some_and(|hold| hold.operation == operation)
                {
                    record.restore = None;
                }
            }
            Ok(())
        })
        .await?;
        Ok(receipt)
    }

    /// Discard a restore that was never activated, with its instance.
    pub async fn abandon_volume_restore(
        self: &Arc<Self>,
        claim: ExecutionClaim,
        operation: [u8; 16],
    ) -> Result<()> {
        let service = self.clone();
        self.domain
            .run(async move { service.abandon_restore_owned(claim, operation).await })
            .await?
    }

    async fn abandon_restore_owned(
        &self,
        claim: ExecutionClaim,
        operation: [u8; 16],
    ) -> Result<()> {
        let custody = self.custody()?;
        let key = journal::key(&claim);
        let _admission = self.admission.resource(&key).await?;
        let volume = self.engine.volume_name(&claim);
        let held = self.journal.view(|state| {
            state.check_current(&claim)?;
            Ok(match state.volumes.get(&volume) {
                Some(record) => {
                    ensure!(
                        record.key == key
                            && record
                                .restore
                                .is_some_and(|hold| hold.operation == operation),
                        CustodyFailure::Completed
                    );
                    true
                }
                None => false,
            })
        })?;
        custody.abandon_restore(operation).await?;
        if held {
            self.update(move |state| {
                if state
                    .volumes
                    .get(&volume)
                    .and_then(|record| record.restore)
                    .is_some_and(|hold| hold.operation == operation)
                {
                    state.volumes.remove(&volume);
                }
                Ok(())
            })
            .await?;
        }
        Ok(())
    }
}
