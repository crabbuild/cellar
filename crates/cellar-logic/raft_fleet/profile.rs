// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Desired, accepted and observed resource profiles for an intact node resize.
//!
//! A target profile is a request, not capacity. The node stays excluded from
//! new work while a resize is pending, and its placement ceiling is the
//! componentwise minimum of the accepted and target limits: a reduction takes
//! effect before new work can arrive, and an increase grants nothing yet.
//! Capacity changes only after the same engine boots under the target
//! configuration, reports limits that cover the target and passes host
//! validation, with retained state still fitting. A failed or mismatched boot
//! keeps the node excluded and may later reconcile the original profile.
//!
//! Every transition advances the node-operation epoch. Fit assessments and
//! work admissions bind to an epoch, so a stale assessment or admission cannot
//! bypass a newer ceiling. These values grant no platform or membership
//! authority; the adapter persists each returned record atomically.

use super::{ResourceKind, Resources};
use crate::consensus::EngineInstanceId;

/// A complete resource profile for one node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NodeProfile {
    pub revision: u64,
    /// Digest of the complete target boot configuration.
    pub config_digest: [u8; 32],
    /// Scheduling input only. More CPU never raises hard resource limits.
    pub cpu_millicores: u64,
    pub limits: Resources,
}

impl NodeProfile {
    fn validate(&self) -> Result<(), ProfileError> {
        if self.revision == 0
            || self.config_digest == [0; 32]
            || self.cpu_millicores == 0
            || self.limits.engine_slots == 0
            || self.limits.durable_bytes == 0
            || self.limits.memory_bytes == 0
        {
            return Err(ProfileError::InvalidProfile);
        }
        Ok(())
    }
}

/// A local physical-fit assessment bound to one node-operation epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetainedFit {
    pub epoch: u64,
    /// Retained physical high water: every history including retired and
    /// unattached ones, fixed pools, images and snapshot ownership. A lower
    /// live replica count alone never lowers it.
    pub occupancy: Resources,
    /// Staging and recovery reserve that must stay available.
    pub reserve: Resources,
    /// Whether the stopped process's physical workers and readers joined.
    pub joined: bool,
}

/// What the restarted process reports about itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BootObservation {
    pub engine: EngineInstanceId,
    pub process_generation: u64,
    pub config_digest: [u8; 32],
    pub cpu_millicores: u64,
    /// Limits read from the running process or an explicit deployment
    /// attestation. A desired descriptor is never proof of an applied limit.
    pub effective: Resources,
    /// Existing host validation passed: storage probes, peer
    /// authentication, snapshot support and object-store access.
    pub validated: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResizePhase {
    /// Excluded from new work; the original process still runs.
    Admitted,
    /// The exact process stopped at `generation` and its work joined. Only
    /// now may the operator change platform limits.
    Stopped { generation: u64, failed_boots: u32 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PendingResize {
    pub target: NodeProfile,
    pub phase: ResizePhase,
}

/// The durable profile state of one intact engine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProfileRecord {
    pub engine: EngineInstanceId,
    /// Monotonic node-operation epoch.
    pub epoch: u64,
    /// The accepted profile whose observed limits back current capacity.
    pub effective: NodeProfile,
    pub pending: Option<PendingResize>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BootOutcome {
    /// The target profile is now effective and the node may take work.
    Accepted,
    /// The process booted under the original profile; the resize ended
    /// without a capacity change.
    Reverted,
    /// The boot matched neither profile, did not cover it or failed
    /// validation. The node stays excluded; restarting again needs an
    /// explicit operator decision.
    Excluded { failed_boots: u32 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProfileError {
    InvalidProfile,
    InvalidObservation,
    /// A different resize is already pending.
    ResizePending,
    /// The operation needs a pending resize in a different phase.
    WrongPhase,
    StaleEpoch,
    /// The target does not advance the accepted profile revision.
    StaleRevision,
    /// The old process's workers have not joined.
    NotJoined,
    /// Retained state plus reserves exceed the reduced target.
    RetainedStateCapacity(ResourceKind),
    /// A different engine answered: a replaced disk or copied engine is
    /// not an intact resize.
    IdentityChanged,
    /// The platform may already have changed; observe a boot instead.
    ObservationRequired,
    /// The node is excluded from new work while a resize is pending.
    Excluded,
    CapacityExceeded(ResourceKind),
    EpochExhausted,
}

impl std::fmt::Display for ProfileError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Raft fleet node profile: {self:?}")
    }
}

impl std::error::Error for ProfileError {}

impl ProfileRecord {
    pub fn new(engine: EngineInstanceId, effective: NodeProfile) -> Result<Self, ProfileError> {
        effective.validate()?;
        Ok(Self {
            engine,
            epoch: 1,
            effective,
            pending: None,
        })
    }

    /// The highest projected occupancy new work may reach. While a resize is
    /// pending it never exceeds either profile.
    pub fn ceiling(&self) -> Resources {
        match self.pending {
            None => self.effective.limits,
            Some(pending) => lower(self.effective.limits, pending.target.limits),
        }
    }

    /// Check a work admission computed at `epoch` against the current
    /// ceiling. Any transition since then refuses it.
    pub fn admit_work(&self, epoch: u64, projected: Resources) -> Result<(), ProfileError> {
        if epoch != self.epoch {
            return Err(ProfileError::StaleEpoch);
        }
        if self.pending.is_some() {
            return Err(ProfileError::Excluded);
        }
        match shortfall(projected, self.ceiling()) {
            Some(kind) => Err(ProfileError::CapacityExceeded(kind)),
            None => Ok(()),
        }
    }

    /// Admit a resize to `target`. Any reduced limit must still cover the
    /// retained state and reserves in a fit taken at the current epoch.
    pub fn admit(&self, target: NodeProfile, fit: RetainedFit) -> Result<Self, ProfileError> {
        target.validate()?;
        if self.pending.is_some() {
            return Err(ProfileError::ResizePending);
        }
        if target.revision <= self.effective.revision {
            return Err(ProfileError::StaleRevision);
        }
        self.require_fit(target, fit)?;
        Ok(Self {
            epoch: self.next_epoch()?,
            pending: Some(PendingResize {
                target,
                phase: ResizePhase::Admitted,
            }),
            ..*self
        })
    }

    /// Record the owned stop of the exact process at `generation`. A
    /// reduction rechecks persistent fit after the old work joined, before
    /// the operator lowers external limits.
    pub fn stopped(&self, generation: u64, fit: RetainedFit) -> Result<Self, ProfileError> {
        let pending = self.pending.ok_or(ProfileError::WrongPhase)?;
        if pending.phase != ResizePhase::Admitted || generation == 0 {
            return Err(ProfileError::WrongPhase);
        }
        if !fit.joined {
            return Err(ProfileError::NotJoined);
        }
        self.require_fit(pending.target, fit)?;
        Ok(Self {
            epoch: self.next_epoch()?,
            pending: Some(PendingResize {
                target: pending.target,
                phase: ResizePhase::Stopped {
                    generation,
                    failed_boots: 0,
                },
            }),
            ..*self
        })
    }

    /// Cancel before the stop. After the stop the platform may already have
    /// changed, so only an observed boot can end the resize.
    pub fn cancel(&self) -> Result<Self, ProfileError> {
        match self.pending {
            Some(PendingResize {
                phase: ResizePhase::Admitted,
                ..
            }) => Ok(Self {
                epoch: self.next_epoch()?,
                pending: None,
                ..*self
            }),
            Some(_) => Err(ProfileError::ObservationRequired),
            None => Err(ProfileError::WrongPhase),
        }
    }

    /// Classify the restarted process. `fit` is the persistent occupancy
    /// measured at the new startup.
    pub fn observe_boot(
        &self,
        boot: BootObservation,
        fit: RetainedFit,
    ) -> Result<(Self, BootOutcome), ProfileError> {
        let pending = self.pending.ok_or(ProfileError::WrongPhase)?;
        let ResizePhase::Stopped {
            generation,
            failed_boots,
        } = pending.phase
        else {
            return Err(ProfileError::WrongPhase);
        };
        if boot.engine != self.engine {
            return Err(ProfileError::IdentityChanged);
        }
        if boot.process_generation <= generation || boot.config_digest == [0; 32] {
            return Err(ProfileError::InvalidObservation);
        }
        if fit.epoch != self.epoch {
            return Err(ProfileError::StaleEpoch);
        }
        let epoch = self.next_epoch()?;
        let serves = |profile: NodeProfile| {
            boot.validated
                && boot.config_digest == profile.config_digest
                && boot.cpu_millicores >= profile.cpu_millicores
                && boot.effective.covers(profile.limits)
                && fits(profile.limits, fit).is_ok()
        };
        if serves(pending.target) {
            let record = Self {
                epoch,
                effective: pending.target,
                pending: None,
                ..*self
            };
            return Ok((record, BootOutcome::Accepted));
        }
        if serves(self.effective) {
            let record = Self {
                epoch,
                pending: None,
                ..*self
            };
            return Ok((record, BootOutcome::Reverted));
        }
        let failed_boots = failed_boots.saturating_add(1);
        let record = Self {
            epoch,
            pending: Some(PendingResize {
                target: pending.target,
                phase: ResizePhase::Stopped {
                    generation: boot.process_generation,
                    failed_boots,
                },
            }),
            ..*self
        };
        Ok((record, BootOutcome::Excluded { failed_boots }))
    }

    fn require_fit(&self, target: NodeProfile, fit: RetainedFit) -> Result<(), ProfileError> {
        if fit.epoch != self.epoch {
            return Err(ProfileError::StaleEpoch);
        }
        // Only a reduced limit can newly overflow; an increase never needs to
        // prove that the old limits were respected.
        let need = fits_need(fit)?;
        let (current, next) = (self.effective.limits, target.limits);
        let overflow = [
            (
                next.engine_slots < current.engine_slots && need.engine_slots > next.engine_slots,
                ResourceKind::EngineSlots,
            ),
            (
                next.durable_bytes < current.durable_bytes
                    && need.durable_bytes > next.durable_bytes,
                ResourceKind::DurableBytes,
            ),
            (
                next.memory_bytes < current.memory_bytes && need.memory_bytes > next.memory_bytes,
                ResourceKind::MemoryBytes,
            ),
        ];
        if let Some((_, kind)) = overflow.into_iter().find(|(overflows, _)| *overflows) {
            return Err(ProfileError::RetainedStateCapacity(kind));
        }
        Ok(())
    }

    fn next_epoch(&self) -> Result<u64, ProfileError> {
        self.epoch
            .checked_add(1)
            .ok_or(ProfileError::EpochExhausted)
    }
}

fn fits_need(fit: RetainedFit) -> Result<Resources, ProfileError> {
    fit.occupancy
        .checked_add(fit.reserve)
        .map_err(|_| ProfileError::InvalidObservation)
}

fn fits(limits: Resources, fit: RetainedFit) -> Result<(), ProfileError> {
    match shortfall(fits_need(fit)?, limits) {
        Some(kind) => Err(ProfileError::RetainedStateCapacity(kind)),
        None => Ok(()),
    }
}

fn lower(left: Resources, right: Resources) -> Resources {
    Resources {
        engine_slots: left.engine_slots.min(right.engine_slots),
        durable_bytes: left.durable_bytes.min(right.durable_bytes),
        memory_bytes: left.memory_bytes.min(right.memory_bytes),
    }
}

fn shortfall(need: Resources, limits: Resources) -> Option<ResourceKind> {
    if need.engine_slots > limits.engine_slots {
        Some(ResourceKind::EngineSlots)
    } else if need.durable_bytes > limits.durable_bytes {
        Some(ResourceKind::DurableBytes)
    } else if need.memory_bytes > limits.memory_bytes {
        Some(ResourceKind::MemoryBytes)
    } else {
        None
    }
}

#[cfg(test)]
#[path = "profile_tests.rs"]
mod tests;
