// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The custody authority's independent journal: volume instances, leased
//! attachments and original checkpoint and restore operations.
use super::manifest::{
    hex_bytes, validate_volume_name, CheckpointReceipt, CheckpointRequest, RestoreReceipt,
    RestoreRequest,
};
use super::{CustodyFailure, CustodyLimits};
use anyhow::{ensure, Context as _, Result};
use cellule_ltx::{FileSystem, HostFileLock};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
};

const MAGIC: &[u8] = b"CELLULE_VOLUME_CUSTODY_1\n";
pub(super) const MAX_RECORD_BYTES: usize = 16 * 1024 * 1024;

/// Whether new attachments may be admitted at all.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Admission {
    Open,
    /// An original checkpoint or an unactivated restore owns the volume.
    Closed {
        #[serde(with = "hex_bytes")]
        operation: [u8; 16],
        at: u64,
    },
}

/// A controller authorization for exactly one Docker attachment.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Lease {
    pub purpose: String,
    pub expires_unix_ms: u64,
    pub armed: u64,
}

/// One admitted Docker attachment. Docker reuses an active mount ID when it
/// enters the same container's volumes again, for example for an archive
/// request, so each ID counts its outstanding mounts.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Mount {
    #[serde(with = "hex_bytes")]
    pub lease: [u8; 16],
    pub purpose: String,
    pub at: u64,
    pub count: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Phase {
    /// Write admission closed; earlier attachments may still be draining.
    Closed { at: u64 },
    /// No attachment exists or can be admitted: the bytes are quiescent.
    Sealed { at: u64 },
    /// The manifest and every chunk are durable; the upload hold remains.
    Captured { at: u64, receipt: CheckpointReceipt },
    /// Publication evidence released the hold and reopened admission.
    Released {
        at: u64,
        receipt: CheckpointReceipt,
        publication: String,
    },
    /// The cell excluded publication; admission reopened without a cut.
    Abandoned { at: u64 },
}

impl Phase {
    pub fn terminal(&self) -> bool {
        matches!(self, Self::Released { .. } | Self::Abandoned { .. })
    }

    fn at(&self) -> u64 {
        match self {
            Self::Closed { at }
            | Self::Sealed { at }
            | Self::Captured { at, .. }
            | Self::Released { at, .. }
            | Self::Abandoned { at } => *at,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Checkpoint {
    #[serde(with = "hex_bytes")]
    pub digest: [u8; 32],
    pub request: CheckpointRequest,
    pub phase: Phase,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "origin", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Origin {
    Created {
        #[serde(with = "hex_bytes")]
        token: [u8; 16],
    },
    Restored {
        #[serde(with = "hex_bytes")]
        operation: [u8; 16],
        #[serde(with = "hex_bytes")]
        token: [u8; 16],
    },
}

impl Origin {
    pub fn token(&self) -> [u8; 16] {
        match self {
            Self::Created { token } | Self::Restored { token, .. } => *token,
        }
    }
}

/// A live volume instance. The instance ID never repeats, so deleting and
/// recreating a volume under the same name always changes it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Volume {
    #[serde(with = "hex_bytes")]
    pub instance: [u8; 32],
    pub origin: Origin,
    pub created: u64,
    pub admission: Admission,
    pub leases: BTreeMap<String, Lease>,
    pub mounts: BTreeMap<String, Mount>,
    pub attachments: u64,
    pub refusals: u64,
    pub last_attachment: Option<u64>,
    pub last_refusal: Option<u64>,
    pub checkpoints: BTreeMap<String, Checkpoint>,
}

impl Volume {
    fn active_checkpoint(&self) -> Option<(&String, &Checkpoint)> {
        self.checkpoints
            .iter()
            .find(|(_, checkpoint)| !checkpoint.phase.terminal())
    }
}

/// A deleted instance. Its identity and checkpoint operations stay retired.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Retired {
    pub volume: String,
    #[serde(with = "hex_bytes")]
    pub instance: [u8; 32],
    pub at: u64,
    pub operations: BTreeSet<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum RestorePhase {
    /// The instance is reserved before any destination bytes exist.
    Reserved { at: u64 },
    /// Verified, synced and registered; admission stays closed.
    Installed { at: u64, receipt: RestoreReceipt },
    /// The controller committed the fresh binding and reopened admission.
    Activated { at: u64, receipt: RestoreReceipt },
    /// Refused before activation; the reservation can never install or
    /// activate, and its instance is deleted.
    Abandoned { at: u64 },
}

impl RestorePhase {
    fn terminal(&self) -> bool {
        matches!(self, Self::Activated { .. } | Self::Abandoned { .. })
    }

    fn at(&self) -> u64 {
        match self {
            Self::Reserved { at }
            | Self::Installed { at, .. }
            | Self::Activated { at, .. }
            | Self::Abandoned { at } => *at,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Restore {
    #[serde(with = "hex_bytes")]
    pub digest: [u8; 32],
    pub volume: String,
    #[serde(with = "hex_bytes")]
    pub instance: [u8; 32],
    #[serde(with = "hex_bytes")]
    pub token: [u8; 16],
    pub expires_unix_ms: u64,
    pub phase: RestorePhase,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct State {
    pub format: u8,
    #[serde(with = "hex_bytes")]
    pub authority: [u8; 16],
    #[serde(with = "hex_bytes")]
    pub configuration: [u8; 32],
    /// Every transition advances this position; receipts name positions.
    pub sequence: u64,
    pub volumes: BTreeMap<String, Volume>,
    /// Retired instances by their retirement position.
    pub retired: BTreeMap<u64, Retired>,
    pub restores: BTreeMap<String, Restore>,
    /// Names the controller confirmed the Engine stores, each created through
    /// this driver with the controller's token. The plugin protocol shows the
    /// Engine only these names: the Engine remembers any volume its lookup
    /// finds, without the controller's labels, and never creates it after.
    pub presented: BTreeSet<String>,
}

/// The decision for one Docker attachment request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum MountDecision {
    Admitted { instance: [u8; 32] },
    Refused(&'static str),
}

/// What happened to an armed lease.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LeaseOutcome {
    /// Never consumed; it can no longer admit an attachment.
    Disarmed,
    /// An attachment that is still active consumed it.
    Consumed,
    /// Expired, already drained or unknown; it cannot admit an attachment.
    Absent,
}

pub(super) fn bounded(value: &str, maximum: usize) -> bool {
    (1..=maximum).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b':' | b'-'))
}

impl State {
    pub fn new(authority: [u8; 16], configuration: [u8; 32]) -> Self {
        Self {
            format: 1,
            authority,
            configuration,
            sequence: 0,
            volumes: BTreeMap::new(),
            retired: BTreeMap::new(),
            restores: BTreeMap::new(),
            presented: BTreeSet::new(),
        }
    }

    fn next(&mut self) -> Result<u64> {
        self.sequence = self
            .sequence
            .checked_add(1)
            .context("custody journal position exhausted")?;
        Ok(self.sequence)
    }

    fn known_instance(&self, instance: &[u8; 32]) -> bool {
        self.retired.values().any(|r| r.instance == *instance)
            || self.volumes.values().any(|v| v.instance == *instance)
            || self.restores.values().any(|r| r.instance == *instance)
    }

    fn known_operation(&self, operation: &[u8; 16]) -> bool {
        let hex = hex::encode(operation);
        self.restores.contains_key(&hex)
            || self.volumes.values().any(|volume| {
                volume.checkpoints.contains_key(&hex)
                    || matches!(volume.origin, Origin::Restored { operation: origin, .. } if origin == *operation)
            })
            || self
                .retired
                .values()
                .any(|retired| retired.operations.contains(&hex))
    }

    fn volume_mut(&mut self, name: &str) -> Result<&mut Volume> {
        self.volumes
            .get_mut(name)
            .context(CustodyFailure::UnknownVolume)
    }

    fn checkpoint_volume(&self, operation: &[u8; 16]) -> Result<String> {
        let hex = hex::encode(operation);
        if let Some((name, _)) = self
            .volumes
            .iter()
            .find(|(_, volume)| volume.checkpoints.contains_key(&hex))
        {
            return Ok(name.clone());
        }
        ensure!(
            !self
                .retired
                .values()
                .any(|retired| retired.operations.contains(&hex)),
            CustodyFailure::Retired
        );
        Err(CustodyFailure::UnknownOperation.into())
    }

    pub fn checkpoint(&self, operation: &[u8; 16]) -> Result<(String, Checkpoint)> {
        let name = self.checkpoint_volume(operation)?;
        let checkpoint = self.volumes[&name].checkpoints[&hex::encode(operation)].clone();
        Ok((name, checkpoint))
    }

    fn reserved(&self) -> usize {
        self.restores
            .values()
            .filter(|restore| matches!(restore.phase, RestorePhase::Reserved { .. }))
            .count()
    }

    /// Register a fresh instance, or confirm the original create's token.
    pub fn create_volume(
        &mut self,
        limits: &CustodyLimits,
        name: &str,
        token: [u8; 16],
        candidate: [u8; 32],
    ) -> Result<[u8; 32]> {
        validate_volume_name(name)?;
        ensure!(
            token != [0; 16],
            "provider volume requires a creation token"
        );
        if let Some(volume) = self.volumes.get(name) {
            ensure!(volume.origin.token() == token, CustodyFailure::Conflict);
            return Ok(volume.instance);
        }
        ensure!(
            !self.restores.values().any(|restore| restore.volume == name
                && matches!(restore.phase, RestorePhase::Reserved { .. })),
            CustodyFailure::Busy
        );
        ensure!(
            self.volumes.len() + self.reserved() < limits.max_volumes,
            CustodyFailure::Capacity
        );
        ensure!(
            candidate != [0; 32] && !self.known_instance(&candidate),
            "provider-volume instance identity collided"
        );
        let at = self.next()?;
        self.volumes.insert(
            name.to_owned(),
            Volume {
                instance: candidate,
                origin: Origin::Created { token },
                created: at,
                admission: Admission::Open,
                leases: BTreeMap::new(),
                mounts: BTreeMap::new(),
                attachments: 0,
                refusals: 0,
                last_attachment: None,
                last_refusal: None,
                checkpoints: BTreeMap::new(),
            },
        );
        Ok(candidate)
    }

    /// Retire an idle instance. Its identity and operations stay retired; the
    /// oldest retirement record yields once the bounded inventory is full.
    pub fn remove_volume(
        &mut self,
        limits: &CustodyLimits,
        name: &str,
        instance: [u8; 32],
    ) -> Result<()> {
        let volume = self
            .volumes
            .get(name)
            .context(CustodyFailure::UnknownVolume)?;
        ensure!(volume.instance == instance, CustodyFailure::InstanceChanged);
        ensure!(
            volume.mounts.is_empty()
                && volume.admission == Admission::Open
                && volume.active_checkpoint().is_none(),
            CustodyFailure::Busy
        );
        while self.retired.len() >= limits.max_retired {
            self.retired.pop_first();
        }
        let at = self.next()?;
        let volume = self.volumes.remove(name).context("volume vanished")?;
        self.retired.insert(
            at,
            Retired {
                volume: name.to_owned(),
                instance: volume.instance,
                at,
                operations: volume.checkpoints.into_keys().collect(),
            },
        );
        Ok(())
    }

    /// Show the Engine a name it now stores with the controller's labels.
    /// The name stays shown, whatever instance holds it, until the Engine
    /// removes it; the controller verifies the instance on every use.
    pub fn present(
        &mut self,
        limits: &CustodyLimits,
        name: &str,
        instance: [u8; 32],
    ) -> Result<()> {
        let volume = self
            .volumes
            .get(name)
            .context(CustodyFailure::UnknownVolume)?;
        ensure!(volume.instance == instance, CustodyFailure::InstanceChanged);
        if self.presented.contains(name) {
            return Ok(());
        }
        if self.presented.len() >= limits.max_volumes {
            // A name without an instance was left by an interrupted deletion.
            let volumes = &self.volumes;
            self.presented.retain(|name| volumes.contains_key(name));
        }
        ensure!(
            self.presented.len() < limits.max_volumes,
            CustodyFailure::Capacity
        );
        self.next()?;
        self.presented.insert(name.to_owned());
        Ok(())
    }

    /// The Engine removes a name only once no instance holds it.
    pub fn withdraw(&mut self, name: &str) -> Result<()> {
        ensure!(
            !self.volumes.contains_key(name),
            "provider volume {name} is retained by its custody authority; delete it through its controller"
        );
        if self.presented.remove(name) {
            self.next()?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn arm(
        &mut self,
        limits: &CustodyLimits,
        name: &str,
        instance: [u8; 32],
        purpose: &str,
        lease: [u8; 16],
        now_unix_ms: u64,
        expires_unix_ms: u64,
    ) -> Result<()> {
        ensure!(
            bounded(purpose, 64)
                && lease != [0; 16]
                && expires_unix_ms > now_unix_ms
                && expires_unix_ms - now_unix_ms <= limits.max_lease_ms,
            "invalid provider-volume lease"
        );
        let at = self.next()?;
        let volume = self.volume_mut(name)?;
        ensure!(volume.instance == instance, CustodyFailure::InstanceChanged);
        ensure!(
            volume.admission == Admission::Open,
            CustodyFailure::AdmissionClosed
        );
        volume
            .leases
            .retain(|_, lease| lease.expires_unix_ms > now_unix_ms);
        let key = hex::encode(lease);
        ensure!(
            !volume.leases.contains_key(&key)
                && !volume.mounts.values().any(|mount| mount.lease == lease),
            CustodyFailure::Conflict
        );
        ensure!(
            volume.leases.len() < limits.max_leases,
            CustodyFailure::Capacity
        );
        volume.leases.insert(
            key,
            Lease {
                purpose: purpose.to_owned(),
                expires_unix_ms,
                armed: at,
            },
        );
        Ok(())
    }

    pub fn disarm(&mut self, name: &str, lease: [u8; 16]) -> Result<LeaseOutcome> {
        let volume = self
            .volumes
            .get(name)
            .context(CustodyFailure::UnknownVolume)?;
        let key = hex::encode(lease);
        if !volume.leases.contains_key(&key) {
            return Ok(
                if volume.mounts.values().any(|mount| mount.lease == lease) {
                    LeaseOutcome::Consumed
                } else {
                    LeaseOutcome::Absent
                },
            );
        }
        self.next()?;
        self.volume_mut(name)?.leases.remove(&key);
        Ok(LeaseOutcome::Disarmed)
    }

    /// Admit a new attachment only by consuming the oldest unexpired lease.
    /// Every refusal is journaled as evidence of an unmanaged attempt.
    ///
    /// `verified` names the instance whose storage the caller just verified.
    pub fn mount(
        &mut self,
        limits: &CustodyLimits,
        name: &str,
        mount: &str,
        now_unix_ms: u64,
        verified: Option<[u8; 32]>,
    ) -> Result<MountDecision> {
        ensure!(bounded(mount, 128), "invalid Docker mount identity");
        if !self.volumes.contains_key(name) {
            return Ok(MountDecision::Refused("unknown provider volume"));
        }
        let at = self.next()?;
        let volume = self.volume_mut(name)?;
        volume
            .leases
            .retain(|_, lease| lease.expires_unix_ms > now_unix_ms);
        let refusal = if verified != Some(volume.instance) {
            Some("provider-volume storage is unverifiable")
        } else if let Some(existing) = volume.mounts.get_mut(mount) {
            // The same active attachment entering its volumes again adds no
            // writer and needs no lease, even while admission is closed.
            existing.count = existing
                .count
                .checked_add(1)
                .context("provider-volume mount count exhausted")?;
            return Ok(MountDecision::Admitted {
                instance: volume.instance,
            });
        } else if volume.admission != Admission::Open {
            Some("provider-volume write admission is closed")
        } else if volume.mounts.len() >= limits.max_mounts {
            Some("provider-volume attachment capacity exhausted")
        } else if volume.leases.is_empty() {
            Some("provider-volume attachment has no controller lease")
        } else {
            None
        };
        if let Some(reason) = refusal {
            volume.refusals = volume.refusals.saturating_add(1);
            volume.last_refusal = Some(at);
            return Ok(MountDecision::Refused(reason));
        }
        let (key, lease) = volume
            .leases
            .iter()
            .min_by_key(|(_, lease)| lease.armed)
            .map(|(key, lease)| (key.clone(), lease.clone()))
            .context("lease vanished")?;
        volume.leases.remove(&key);
        let mut id = [0u8; 16];
        hex::decode_to_slice(&key, &mut id)?;
        volume.mounts.insert(
            mount.to_owned(),
            Mount {
                lease: id,
                purpose: lease.purpose,
                at,
                count: 1,
            },
        );
        volume.attachments = volume.attachments.saturating_add(1);
        volume.last_attachment = Some(at);
        Ok(MountDecision::Admitted {
            instance: volume.instance,
        })
    }

    /// Release one mount of an attachment; returns whether any record changed.
    pub fn unmount(&mut self, name: &str, mount: &str) -> Result<bool> {
        let present = self
            .volumes
            .get(name)
            .is_some_and(|volume| volume.mounts.contains_key(mount));
        if !present {
            return Ok(false);
        }
        self.next()?;
        let volume = self.volume_mut(name)?;
        let entry = volume.mounts.get_mut(mount).context("mount vanished")?;
        entry.count = entry.count.saturating_sub(1);
        if entry.count == 0 {
            volume.mounts.remove(mount);
        }
        Ok(true)
    }

    /// Forget attachments whose processes the controller proved are gone,
    /// for example after an engine crash skipped their unmount.
    pub fn detach(&mut self, name: &str, instance: [u8; 32], mounts: &[String]) -> Result<()> {
        let volume = self
            .volumes
            .get(name)
            .context(CustodyFailure::UnknownVolume)?;
        ensure!(volume.instance == instance, CustodyFailure::InstanceChanged);
        ensure!(
            mounts.iter().all(|mount| volume.mounts.contains_key(mount)),
            CustodyFailure::Conflict
        );
        if mounts.is_empty() {
            return Ok(());
        }
        self.next()?;
        let volume = self.volume_mut(name)?;
        for mount in mounts {
            volume.mounts.remove(mount);
        }
        Ok(())
    }

    /// Close write admission under the original checkpoint operation.
    pub fn close(
        &mut self,
        limits: &CustodyLimits,
        request: &CheckpointRequest,
        digest: [u8; 32],
        now_unix_ms: u64,
    ) -> Result<Phase> {
        let key = hex::encode(request.operation);
        if let Some(existing) = self
            .volumes
            .values()
            .find_map(|volume| volume.checkpoints.get(&key))
        {
            ensure!(existing.digest == digest, CustodyFailure::Conflict);
            return Ok(existing.phase.clone());
        }
        ensure!(
            !self.known_operation(&request.operation),
            CustodyFailure::Conflict
        );
        ensure!(
            now_unix_ms < request.expires_unix_ms,
            CustodyFailure::Expired
        );
        let at = self.next()?;
        let volume = self.volume_mut(&request.volume)?;
        ensure!(
            volume.instance == request.instance,
            CustodyFailure::InstanceChanged
        );
        ensure!(
            volume.admission == Admission::Open && volume.active_checkpoint().is_none(),
            CustodyFailure::Busy
        );
        if volume.checkpoints.len() >= limits.max_checkpoints {
            // Forget the oldest finished record whose original deadline has
            // passed: a replay of it refuses as expired, never runs again.
            let oldest = volume
                .checkpoints
                .iter()
                .filter(|(_, checkpoint)| {
                    checkpoint.phase.terminal() && checkpoint.request.expires_unix_ms <= now_unix_ms
                })
                .min_by_key(|(_, checkpoint)| checkpoint.phase.at())
                .map(|(key, _)| key.clone());
            if let Some(key) = oldest {
                volume.checkpoints.remove(&key);
            }
        }
        ensure!(
            volume.checkpoints.len() < limits.max_checkpoints,
            CustodyFailure::Capacity
        );
        volume.leases.clear();
        volume.admission = Admission::Closed {
            operation: request.operation,
            at,
        };
        let phase = Phase::Closed { at };
        volume.checkpoints.insert(
            key,
            Checkpoint {
                digest,
                request: request.clone(),
                phase: phase.clone(),
            },
        );
        Ok(phase)
    }

    fn checkpoint_mut(&mut self, operation: &[u8; 16]) -> Result<&mut Checkpoint> {
        let name = self.checkpoint_volume(operation)?;
        self.volume_mut(&name)?
            .checkpoints
            .get_mut(&hex::encode(operation))
            .context("checkpoint vanished")
    }

    /// Seal once every attachment has drained. A new physical capture can
    /// begin only before the original deadline; a sealed one may finish later.
    pub fn seal(&mut self, operation: &[u8; 16], now_unix_ms: u64) -> Result<u64> {
        let (name, checkpoint) = self.checkpoint(operation)?;
        match checkpoint.phase {
            Phase::Sealed { at } => Ok(at),
            Phase::Closed { .. } => {
                ensure!(
                    self.volumes[&name].mounts.is_empty(),
                    CustodyFailure::Attached
                );
                ensure!(
                    now_unix_ms < checkpoint.request.expires_unix_ms,
                    CustodyFailure::Expired
                );
                let at = self.next()?;
                self.checkpoint_mut(operation)?.phase = Phase::Sealed { at };
                Ok(at)
            }
            Phase::Captured { .. } | Phase::Released { .. } => {
                Err(CustodyFailure::Completed.into())
            }
            Phase::Abandoned { .. } => Err(CustodyFailure::Abandoned.into()),
        }
    }

    pub fn captured(&mut self, receipt: &CheckpointReceipt) -> Result<()> {
        let (_, checkpoint) = self.checkpoint(&receipt.operation)?;
        match checkpoint.phase {
            Phase::Sealed { at } => {
                ensure!(
                    receipt.sealed == at && receipt.request == checkpoint.digest,
                    "checkpoint receipt names another seal"
                );
                let now = self.next()?;
                self.checkpoint_mut(&receipt.operation)?.phase = Phase::Captured {
                    at: now,
                    receipt: receipt.clone(),
                };
                Ok(())
            }
            Phase::Captured {
                receipt: existing, ..
            } if existing == *receipt => Ok(()),
            Phase::Abandoned { .. } => Err(CustodyFailure::Abandoned.into()),
            _ => Err(CustodyFailure::Conflict.into()),
        }
    }

    /// Reopen admission after the exact cut retains the captured manifest.
    pub fn release(
        &mut self,
        operation: &[u8; 16],
        publication: &str,
    ) -> Result<CheckpointReceipt> {
        ensure!(
            bounded(publication, 512),
            "invalid provider-volume publication evidence"
        );
        let (name, checkpoint) = self.checkpoint(operation)?;
        match checkpoint.phase {
            Phase::Captured { receipt, .. } => {
                let at = self.next()?;
                self.checkpoint_mut(operation)?.phase = Phase::Released {
                    at,
                    receipt: receipt.clone(),
                    publication: publication.to_owned(),
                };
                reopen(self.volume_mut(&name)?, operation);
                Ok(receipt)
            }
            Phase::Released {
                receipt,
                publication: existing,
                ..
            } => {
                ensure!(existing == publication, CustodyFailure::Conflict);
                Ok(receipt)
            }
            Phase::Abandoned { .. } => Err(CustodyFailure::Abandoned.into()),
            Phase::Closed { .. } | Phase::Sealed { .. } => Err(CustodyFailure::Pending.into()),
        }
    }

    /// Reopen admission after the cell excluded publication of this cut.
    pub fn abandon(&mut self, operation: &[u8; 16]) -> Result<()> {
        let (name, checkpoint) = self.checkpoint(operation)?;
        match checkpoint.phase {
            Phase::Abandoned { .. } => Ok(()),
            Phase::Released { .. } => Err(CustodyFailure::Completed.into()),
            _ => {
                let at = self.next()?;
                self.checkpoint_mut(operation)?.phase = Phase::Abandoned { at };
                reopen(self.volume_mut(&name)?, operation);
                Ok(())
            }
        }
    }

    /// Reserve the destination instance before any of its bytes exist.
    pub fn reserve_restore(
        &mut self,
        limits: &CustodyLimits,
        request: &RestoreRequest,
        digest: [u8; 32],
        candidate: [u8; 32],
        now_unix_ms: u64,
    ) -> Result<Restore> {
        let key = hex::encode(request.operation);
        if let Some(existing) = self.restores.get(&key) {
            ensure!(existing.digest == digest, CustodyFailure::Conflict);
            return Ok(existing.clone());
        }
        ensure!(
            !self.known_operation(&request.operation),
            CustodyFailure::Conflict
        );
        ensure!(
            now_unix_ms < request.expires_unix_ms,
            CustodyFailure::Expired
        );
        ensure!(
            !self.volumes.contains_key(&request.volume)
                && !self.restores.values().any(|restore| {
                    restore.volume == request.volume
                        && matches!(restore.phase, RestorePhase::Reserved { .. })
                }),
            CustodyFailure::Busy
        );
        if self.restores.len() >= limits.max_restores {
            // As for checkpoints: only a finished record past its original
            // deadline is forgotten, so a replay refuses as expired.
            let oldest = self
                .restores
                .iter()
                .filter(|(_, restore)| {
                    restore.phase.terminal() && restore.expires_unix_ms <= now_unix_ms
                })
                .min_by_key(|(_, restore)| restore.phase.at())
                .map(|(key, _)| key.clone());
            if let Some(key) = oldest {
                self.restores.remove(&key);
            }
        }
        ensure!(
            self.restores.len() < limits.max_restores
                && self.volumes.len() + self.reserved() < limits.max_volumes,
            CustodyFailure::Capacity
        );
        ensure!(
            candidate != [0; 32] && !self.known_instance(&candidate),
            "provider-volume instance identity collided"
        );
        let at = self.next()?;
        let restore = Restore {
            digest,
            volume: request.volume.clone(),
            instance: candidate,
            token: request.token,
            expires_unix_ms: request.expires_unix_ms,
            phase: RestorePhase::Reserved { at },
        };
        self.restores.insert(key, restore.clone());
        Ok(restore)
    }

    pub fn restore(&self, operation: &[u8; 16]) -> Result<Restore> {
        self.restores
            .get(&hex::encode(operation))
            .cloned()
            .context(CustodyFailure::UnknownOperation)
    }

    /// Record a verified install and register the isolated instance.
    pub fn install_restore(&mut self, receipt: &RestoreReceipt) -> Result<RestoreReceipt> {
        let key = hex::encode(receipt.operation);
        let restore = self.restore(&receipt.operation)?;
        match restore.phase {
            RestorePhase::Reserved { .. } => {}
            RestorePhase::Installed {
                receipt: existing, ..
            }
            | RestorePhase::Activated {
                receipt: existing, ..
            } => return Ok(existing),
            RestorePhase::Abandoned { .. } => return Err(CustodyFailure::Abandoned.into()),
        }
        ensure!(
            receipt.instance == restore.instance
                && receipt.volume == restore.volume
                && receipt.request == restore.digest,
            "restore receipt names another instance"
        );
        ensure!(
            !self.volumes.contains_key(&restore.volume),
            CustodyFailure::Busy
        );
        let at = self.next()?;
        let mut receipt = receipt.clone();
        receipt.installed = at;
        self.volumes.insert(
            restore.volume.clone(),
            Volume {
                instance: restore.instance,
                origin: Origin::Restored {
                    operation: receipt.operation,
                    token: restore.token,
                },
                created: at,
                admission: Admission::Closed {
                    operation: receipt.operation,
                    at,
                },
                leases: BTreeMap::new(),
                mounts: BTreeMap::new(),
                attachments: 0,
                refusals: 0,
                last_attachment: None,
                last_refusal: None,
                checkpoints: BTreeMap::new(),
            },
        );
        self.restores
            .get_mut(&key)
            .context("restore vanished")?
            .phase = RestorePhase::Installed {
            at,
            receipt: receipt.clone(),
        };
        Ok(receipt)
    }

    /// Open the restored instance after the fresh binding is committed.
    pub fn activate_restore(&mut self, operation: &[u8; 16]) -> Result<RestoreReceipt> {
        let key = hex::encode(operation);
        let restore = self.restore(operation)?;
        match restore.phase {
            RestorePhase::Installed { receipt, .. } => {
                let at = self.next()?;
                let volume = self.volume_mut(&restore.volume)?;
                ensure!(
                    volume.instance == restore.instance,
                    CustodyFailure::InstanceChanged
                );
                reopen(volume, operation);
                self.restores
                    .get_mut(&key)
                    .context("restore vanished")?
                    .phase = RestorePhase::Activated {
                    at,
                    receipt: receipt.clone(),
                };
                Ok(receipt)
            }
            RestorePhase::Activated { receipt, .. } => Ok(receipt),
            RestorePhase::Reserved { .. } => Err(CustodyFailure::Pending.into()),
            RestorePhase::Abandoned { .. } => Err(CustodyFailure::Abandoned.into()),
        }
    }

    /// Permanently refuse a restore that was never activated. An installed
    /// instance has never admitted an attachment, so it is discarded whole.
    pub fn abandon_restore(&mut self, operation: &[u8; 16]) -> Result<[u8; 32]> {
        let key = hex::encode(operation);
        let restore = self.restore(operation)?;
        match restore.phase {
            RestorePhase::Reserved { .. } => {}
            RestorePhase::Installed { .. } => {
                let volume = self
                    .volumes
                    .get(&restore.volume)
                    .context(CustodyFailure::UnknownVolume)?;
                ensure!(
                    volume.instance == restore.instance
                        && volume.mounts.is_empty()
                        && volume.leases.is_empty(),
                    "installed restore admitted an attachment before activation"
                );
            }
            RestorePhase::Abandoned { .. } => return Ok(restore.instance),
            RestorePhase::Activated { .. } => return Err(CustodyFailure::Completed.into()),
        }
        let at = self.next()?;
        if matches!(restore.phase, RestorePhase::Installed { .. }) {
            self.volumes.remove(&restore.volume);
        }
        self.restores
            .get_mut(&key)
            .context("restore vanished")?
            .phase = RestorePhase::Abandoned { at };
        Ok(restore.instance)
    }

    pub fn validate(&self, limits: &CustodyLimits) -> Result<()> {
        ensure!(
            self.format == 1
                && self.authority != [0; 16]
                && self.volumes.len() <= limits.max_volumes
                && self.retired.len() <= limits.max_retired
                && self.restores.len() <= limits.max_restores
                && self.presented.len() <= limits.max_volumes,
            "invalid custody journal inventory"
        );
        for name in &self.presented {
            validate_volume_name(name)?;
        }
        let mut instances = BTreeSet::new();
        for (name, volume) in &self.volumes {
            validate_volume_name(name)?;
            ensure!(
                instances.insert(volume.instance)
                    && volume.leases.len() <= limits.max_leases
                    && volume.mounts.len() <= limits.max_mounts
                    && volume.mounts.values().all(|mount| mount.count > 0)
                    && volume.checkpoints.len() <= limits.max_checkpoints
                    && volume
                        .checkpoints
                        .values()
                        .filter(|checkpoint| !checkpoint.phase.terminal())
                        .count()
                        <= 1
                    && volume.checkpoints.iter().all(|(key, checkpoint)| {
                        *key == hex::encode(checkpoint.request.operation)
                            && checkpoint.request.volume == *name
                            && checkpoint.request.instance == volume.instance
                    }),
                "invalid custody volume inventory"
            );
            let owner = match &volume.admission {
                Admission::Open => None,
                Admission::Closed { operation, .. } => Some(hex::encode(operation)),
            };
            let active = volume.active_checkpoint().map(|(key, _)| key.clone());
            let restoring = match &volume.origin {
                Origin::Restored { operation, .. } => self
                    .restores
                    .get(&hex::encode(operation))
                    .filter(|restore| matches!(restore.phase, RestorePhase::Installed { .. }))
                    .map(|_| hex::encode(operation)),
                Origin::Created { .. } => None,
            };
            ensure!(
                owner == active.or(restoring),
                "custody admission differs from its owning operation"
            );
        }
        for (key, restore) in &self.restores {
            ensure!(
                key.len() == 32 && validate_volume_name(&restore.volume).is_ok(),
                "invalid custody restore inventory"
            );
        }
        Ok(())
    }
}

fn reopen(volume: &mut Volume, operation: &[u8; 16]) {
    if matches!(volume.admission, Admission::Closed { operation: owner, .. } if owner == *operation)
    {
        volume.admission = Admission::Open;
    }
}

/// Synced, checksummed state under an exclusive directory lock.
pub(super) struct Journal {
    directory: PathBuf,
    limits: CustodyLimits,
    fs: Arc<dyn FileSystem>,
    // One writer persists at a time; readers observe the last synced state.
    writer: Mutex<()>,
    state: Mutex<Arc<State>>,
    _lock: HostFileLock,
    poisoned: AtomicBool,
}

impl Journal {
    pub fn create(
        directory: PathBuf,
        limits: CustodyLimits,
        fs: Arc<dyn FileSystem>,
        authority: [u8; 16],
        configuration: [u8; 32],
    ) -> Result<Arc<Self>> {
        match fs.symlink_metadata(&directory) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Ok(_) => anyhow::bail!("custody directory exists; open its original journal"),
            Err(error) => return Err(error.into()),
        }
        cellule_ltx::host::create_dir_all_durable(&*fs, &directory)?;
        let lock = fs.lock_file(&directory.join("custody.lock"))?;
        let state = State::new(authority, configuration);
        let journal = Arc::new(Self {
            directory,
            limits,
            fs,
            writer: Mutex::new(()),
            state: Mutex::new(Arc::new(state.clone())),
            _lock: lock,
            poisoned: AtomicBool::new(false),
        });
        journal.persist(&encode(&state)?)?;
        Ok(journal)
    }

    pub fn open(
        directory: PathBuf,
        limits: CustodyLimits,
        fs: Arc<dyn FileSystem>,
        configuration: [u8; 32],
    ) -> Result<Arc<Self>> {
        ensure!(
            fs.symlink_metadata(&directory)?.is_dir,
            "custody directory missing or linked"
        );
        let lock = fs.lock_file(&directory.join("custody.lock"))?;
        let state = read(&*fs, &directory.join("state"))?;
        ensure!(
            state.configuration == configuration,
            "custody configuration changed"
        );
        state.validate(&limits)?;
        Ok(Arc::new(Self {
            directory,
            limits,
            fs,
            writer: Mutex::new(()),
            state: Mutex::new(Arc::new(state)),
            _lock: lock,
            poisoned: AtomicBool::new(false),
        }))
    }

    pub fn view<T>(&self, read: impl FnOnce(&State) -> Result<T>) -> Result<T> {
        ensure!(
            !self.poisoned.load(Ordering::Acquire),
            CustodyFailure::Unavailable
        );
        let state = self
            .state
            .lock()
            .map_err(|_| CustodyFailure::Unavailable)?
            .clone();
        read(&state)
    }

    /// Persist one transition before acknowledging it. A failed or uncertain
    /// write leaves the authority unavailable rather than serving unproven
    /// state; a refused or oversized transition leaves it unchanged.
    pub fn change<T>(&self, update: impl FnOnce(&mut State) -> Result<T>) -> Result<T> {
        let _writer = self
            .writer
            .lock()
            .map_err(|_| CustodyFailure::Unavailable)?;
        ensure!(
            !self.poisoned.load(Ordering::Acquire),
            CustodyFailure::Unavailable
        );
        let current = self
            .state
            .lock()
            .map_err(|_| CustodyFailure::Unavailable)?
            .clone();
        let mut next = (*current).clone();
        let result = update(&mut next)?;
        if next == *current {
            return Ok(result);
        }
        next.validate(&self.limits)?;
        let bytes = encode(&next)?;
        if let Err(error) = self.persist(&bytes) {
            self.poisoned.store(true, Ordering::Release);
            return Err(error);
        }
        *self.state.lock().map_err(|_| CustodyFailure::Unavailable)? = Arc::new(next);
        Ok(result)
    }

    fn persist(&self, bytes: &[u8]) -> Result<()> {
        let temporary = self.directory.join("state.next");
        let mut file = self.fs.create(&temporary)?;
        file.write_all_window(bytes)?;
        file.sync_all()?;
        self.fs.rename(&temporary, &self.directory.join("state"))?;
        self.fs.sync_all(&self.directory)?;
        Ok(())
    }
}

fn encode(state: &State) -> Result<Vec<u8>> {
    let body = serde_json::to_vec(state)?;
    let mut bytes = Vec::with_capacity(MAGIC.len() + 32 + body.len());
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&Sha256::digest(&body));
    bytes.extend_from_slice(&body);
    ensure!(bytes.len() <= MAX_RECORD_BYTES, CustodyFailure::Capacity);
    Ok(bytes)
}

fn read(fs: &dyn FileSystem, path: &Path) -> Result<State> {
    ensure!(
        fs.symlink_metadata(path)?.is_file,
        "custody state is not a regular file"
    );
    let mut file = fs.open(path)?;
    let length = usize::try_from(file.file_len()?)?;
    let offset = MAGIC.len() + 32;
    ensure!(
        (offset..=MAX_RECORD_BYTES).contains(&length),
        "custody state length exceeds bound"
    );
    let bytes = file.read_exact_at(0, length)?;
    ensure!(
        &bytes[..MAGIC.len()] == MAGIC
            && bytes[MAGIC.len()..offset] == Sha256::digest(&bytes[offset..])[..],
        "custody state checksum differs"
    );
    serde_json::from_slice(&bytes[offset..]).context("decode custody state")
}

#[cfg(test)]
#[path = "journal_tests.rs"]
mod tests;
