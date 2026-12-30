// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Public admission and work registration share a short barrier. Sealing first
//! prevents new callers, then waits for any prior registration to become visible
//! before the Node samples application work. No guard crosses an await or I/O.
use super::CommandFailure;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, MutexGuard, OnceLock,
};

pub(crate) enum Access {
    Application,
    #[cfg(test)]
    Control,
    Cleanup,
}

/// The rejection is captured while holding the registration barrier; callers
/// must not infer a cause by resampling flags after the barrier is released.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RegistrationRefusal {
    Closed,
    Maintenance,
}

#[derive(Default)]
pub(crate) struct Admission {
    draining: AtomicBool,
    gate: Mutex<()>,
    maintenance: OnceLock<Arc<crate::raft::fleet_stop::MaintenanceAdmission>>,
}

impl Admission {
    pub(crate) fn is_draining(&self) -> bool {
        self.draining.load(Ordering::Acquire)
    }

    pub(crate) fn registration(
        &self,
        access: Access,
    ) -> Result<MutexGuard<'_, ()>, CommandFailure> {
        self.registration_reason(access)
            .map_err(|_| CommandFailure::Unavailable)
    }

    pub(crate) fn registration_reason(
        &self,
        access: Access,
    ) -> Result<MutexGuard<'_, ()>, RegistrationRefusal> {
        let guard = self.gate.lock().map_err(|_| RegistrationRefusal::Closed)?;
        if self.is_draining() && !matches!(access, Access::Cleanup) {
            return Err(RegistrationRefusal::Closed);
        }
        if matches!(access, Access::Application)
            && self
                .maintenance
                .get()
                .is_some_and(|gate| gate.raft_closed())
        {
            return Err(RegistrationRefusal::Maintenance);
        }
        Ok(guard)
    }

    pub(crate) fn bind_maintenance(
        &self,
        gate: Arc<crate::raft::fleet_stop::MaintenanceAdmission>,
    ) -> Result<(), CommandFailure> {
        if self
            .maintenance
            .get()
            .is_some_and(|old| Arc::ptr_eq(old, &gate))
        {
            return Ok(());
        }
        self.maintenance
            .set(gate)
            .map_err(|_| CommandFailure::Unavailable)
    }

    pub(crate) fn application_paused(&self) -> bool {
        self.is_draining() || self.maintenance_paused()
    }

    /// Reversible maintenance stops new background captures as well as public
    /// work. Permanent shutdown still needs its normal retention cleanup.
    pub(crate) fn maintenance_paused(&self) -> bool {
        self.maintenance
            .get()
            .is_some_and(|gate| gate.public_closed())
    }

    pub(crate) fn seal(&self) -> Result<(), CommandFailure> {
        self.draining.store(true, Ordering::Release);
        self.barrier()
    }

    pub(crate) fn barrier(&self) -> Result<(), CommandFailure> {
        drop(self.gate.lock().map_err(|_| CommandFailure::Unavailable)?);
        Ok(())
    }

    pub(crate) fn is_poisoned(&self) -> bool {
        self.gate.is_poisoned()
    }
}

#[cfg(all(test, not(cellule_internal_tests)))]
#[path = "admission_tests.rs"]
mod tests;
