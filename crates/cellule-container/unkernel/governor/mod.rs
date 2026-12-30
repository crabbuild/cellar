// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Provider-local admission. All limits for a scope and the entire host are
//! checked together. Capacity belongs to the allocation, not the request.
mod meter;
pub(super) use meter::{Cpu, Worker};

use super::{Config, Runtime, Unkernel};
use crate::Validation;
use anyhow::{ensure, Result};
use cellule::sdk::containers::LinuxRuntimeLoad;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

/// Optional limits for one native Wasmtime provider. Unset limits are unlimited.
/// The existing guest count, RAM size, lifetime and template caps also apply.
#[derive(Clone, Copy, Debug, Default)]
pub struct RuntimeLimits {
    total: Option<usize>,
    cell: Option<usize>,
    checkpoints: Option<usize>,
    cell_guests: Option<usize>,
    vcpus: Option<usize>,
    cell_vcpus: Option<usize>,
    cpu: Option<Duration>,
    rate: Option<Duration>,
}

impl RuntimeLimits {
    /// Combined live Linux RAM, hardware shadow tables and checkpoint pages
    /// across the provider.
    pub fn total_memory_mib(mut self, mib: usize) -> Self {
        self.total = Some(mib);
        self
    }

    /// Combined RAM for a cell scope across ownership epochs.
    pub fn cell_memory_mib(mut self, mib: usize) -> Self {
        self.cell = Some(mib);
        self
    }

    /// Sub-limit on sparse RAM for snapshots, templates, workspace bases
    /// and temporary page copies during capture, decode and delta processing.
    pub fn checkpoint_memory_mib(mut self, mib: usize) -> Self {
        self.checkpoints = Some(mib);
        self
    }

    /// Maximum number of concurrent Linux guests in a cell scope.
    pub fn max_guests_per_cell(mut self, guests: usize) -> Self {
        self.cell_guests = Some(guests);
        self
    }

    /// Maximum concurrent virtual CPU workers across the provider.
    pub fn max_vcpus(mut self, cpus: usize) -> Self {
        self.vcpus = Some(cpus);
        self
    }

    /// Maximum concurrent virtual CPU workers in one cell scope.
    pub fn max_vcpus_per_cell(mut self, cpus: usize) -> Self {
        self.cell_vcpus = Some(cpus);
        self
    }

    /// Provider-wide worker CPU budget replenished continuously, with a
    /// burst allowance of one second's budget. For example 1500 ms allows
    /// 1.5 CPU cores on average. An over-budget sample interrupts its guest.
    pub fn cpu_time_per_second(mut self, duration: Duration) -> Self {
        self.rate = Some(duration);
        self
    }

    /// Sampled CPU time summed across all vCPUs, including boot.
    /// A supervised guest pays for its whole child process, including setup.
    /// A disposable job has one guest. A resident VM shares this budget
    /// across commands until retirement. Requires a thread CPU clock.
    pub fn cpu_time_per_guest(mut self, duration: Duration) -> Self {
        self.cpu = Some(duration);
        self
    }
}

/// Reason for a refusal or CPU interruption. A checkpoint or CPU failure
/// can occur after guest code ran. Never automatically replay a mutation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResourceLimit {
    Guests,
    CellGuests,
    VirtualCpus,
    CellVirtualCpus,
    Memory,
    CellMemory,
    CheckpointMemory,
    WorkspaceRetention,
    VolumeRetention,
    CpuTime,
}

impl std::fmt::Display for ResourceLimit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Linux runtime resource limit exceeded ({self:?})")
    }
}

impl std::error::Error for ResourceLimit {}

/// Current reservations and lifetime high-water marks for a governed provider.
/// Memory includes guest RAM, hardware shadow table reservations and saved
/// pages. It excludes other RSS overhead, code, roots, storage and I/O buffers.
#[derive(Debug, Default, Clone, Copy, serde::Serialize)]
pub struct ResourceUsage {
    pub guests: usize,
    pub vcpus: usize,
    pub memory_bytes: usize,
    pub checkpoint_bytes: usize,
    pub peak_guests: usize,
    pub peak_vcpus: usize,
    pub peak_memory_bytes: usize,
    pub peak_checkpoint_bytes: usize,
    pub refusals: u64,
    pub cpu_interruptions: u64,
    /// Sum of worker CPU samples when CPU metering is enabled.
    pub sampled_cpu_ns: u64,
}

#[derive(Default)]
struct State {
    usage: ResourceUsage,
    bucket: Option<meter::Bucket>,
    cells: HashMap<Arc<str>, Allocation>,
}

#[derive(Default, Clone, Copy)]
struct Allocation {
    guests: usize,
    vcpus: usize,
    bytes: usize,
}

pub(super) struct Governor {
    pub(super) metrics: Arc<Mutex<LinuxRuntimeLoad>>,
    limits: RuntimeLimits,
    state: Mutex<State>,
}

impl Config {
    /// Install a governor before constructing the native provider. Reject
    /// zero limits, overflow and unsupported CPU clocks at configuration time.
    pub fn resource_limits(mut self, limits: RuntimeLimits) -> Result<Self> {
        ensure!(matches!(self.runtime, Runtime::Wasmtime(_)), Validation);
        self.governor = Some(Arc::new(Governor::new(limits)?));
        Ok(self)
    }

    pub(super) fn account(&self, scope: &str) -> Option<Account> {
        self.governor.as_ref().map(|host| Account {
            host: host.clone(),
            scope: scope.into(),
        })
    }
}

impl Unkernel {
    /// Size a dedicated sandbox node for one active guest per resident cell.
    /// Bound initial placement and rebalance weight without raising the
    /// operator's resident limit. The governor admits each actual guest
    /// against live usage, including extra workspaces within a single cell.
    pub fn configure_sandbox_placement(
        &self,
        actor: &mut cellule::sdk::ActorOptions,
        reserve_mib: usize,
    ) -> Result<usize> {
        let config = &self.host.config;
        let image = config.runtime.image().ok_or(Validation)?;
        let limits = config.governor.as_ref().ok_or(Validation)?.limits;
        let ram = (config.memory_mib as usize) << 20;
        let cpus = image.virtual_cpus() as usize;
        let reserve = reserve_mib.checked_mul(1 << 20).ok_or(Validation)?;
        let available = limits
            .total
            .ok_or(Validation)?
            .checked_sub(reserve)
            .ok_or(Validation)?;
        let capacity = config
            .max_guests
            .min(actor.core.max_resident)
            .min(available / ram)
            .min(limits.vcpus.ok_or(Validation)? / cpus);
        ensure!(
            capacity > 0
                && limits.cell.is_none_or(|limit| limit >= ram)
                && limits.cell_vcpus.is_none_or(|limit| limit >= cpus),
            Validation
        );
        actor.placement_weight = u64::try_from(capacity)?;
        actor.core.max_resident = capacity;
        Ok(capacity)
    }

    /// Snapshot this governor's contribution to Linux fleet telemetry.
    /// The provider lifetime bounds these counters, including managed calls
    /// from cells that have already been evicted.
    pub fn runtime_load(&self) -> Option<LinuxRuntimeLoad> {
        self.host
            .config
            .governor
            .as_ref()
            .map(|g| *g.metrics.lock().unwrap())
    }

    /// Observe the shared provider ledger. Returns None without a governor.
    pub fn resource_usage(&self) -> Option<ResourceUsage> {
        self.host
            .config
            .governor
            .as_ref()
            .map(|g| g.state.lock().unwrap().usage)
    }
}

impl Governor {
    fn report(&self, u: ResourceUsage) {
        let mut load = self.metrics.lock().unwrap();
        load.guests = u.guests as u64;
        load.vcpus = u.vcpus as u64;
        load.memory_bytes = u.memory_bytes as u64;
        load.checkpoint_bytes = u.checkpoint_bytes as u64;
        load.refusals = u.refusals;
        load.cpu_interruptions = u.cpu_interruptions;
    }

    pub(super) fn guests_full(&self) -> ResourceLimit {
        let mut state = self.state.lock().unwrap();
        state.usage.refusals = state.usage.refusals.saturating_add(1);
        self.report(state.usage);
        ResourceLimit::Guests
    }

    fn new(mut limits: RuntimeLimits) -> Result<Self> {
        for n in [&mut limits.total, &mut limits.cell, &mut limits.checkpoints]
            .into_iter()
            .flatten()
        {
            *n = n.checked_mul(1 << 20).ok_or(Validation)?;
            ensure!(*n != 0, Validation);
        }
        for n in [limits.cell_guests, limits.vcpus, limits.cell_vcpus]
            .into_iter()
            .flatten()
        {
            ensure!(n != 0, Validation);
        }
        for cpu in [limits.cpu, limits.rate].into_iter().flatten() {
            ensure!(
                !cpu.is_zero() && u64::try_from(cpu.as_nanos()).is_ok(),
                Validation
            );
            meter::now()?;
        }
        Ok(Self {
            limits,
            metrics: LinuxRuntimeLoad::register(),
            state: Mutex::default(),
        })
    }
}

#[derive(Clone)]
pub(in crate::unkernel) struct Account {
    host: Arc<Governor>,
    scope: Arc<str>,
}

impl Account {
    pub(in crate::unkernel) fn same_budget(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.host, &other.host) && self.scope == other.scope
    }

    fn check(&self, state: &State, add: Allocation) -> Result<(), ResourceLimit> {
        let l = self.host.limits;
        let u = state.usage;
        let c = state.cells.get(&self.scope).copied().unwrap_or_default();
        let fits = |used: usize, extra: usize, limit: Option<usize>| {
            extra <= limit.unwrap_or(usize::MAX) - used
        };
        if !fits(c.guests, add.guests, l.cell_guests) {
            return Err(ResourceLimit::CellGuests);
        }
        if !fits(c.vcpus, add.vcpus, l.cell_vcpus) {
            return Err(ResourceLimit::CellVirtualCpus);
        }
        if !fits(u.vcpus, add.vcpus, l.vcpus) {
            return Err(ResourceLimit::VirtualCpus);
        }
        if add.guests == 0 && !fits(u.checkpoint_bytes, add.bytes, l.checkpoints) {
            return Err(ResourceLimit::CheckpointMemory);
        }
        if !fits(c.bytes, add.bytes, l.cell) {
            return Err(ResourceLimit::CellMemory);
        }
        if !fits(u.memory_bytes, add.bytes, l.total) {
            return Err(ResourceLimit::Memory);
        }
        Ok(())
    }

    fn reserve(&self, add: Allocation) -> Result<()> {
        let mut state = self.host.state.lock().unwrap();
        if let Err(reason) = self.check(&state, add) {
            state.usage.refusals = state.usage.refusals.saturating_add(1);
            self.host.report(state.usage);
            return Err(reason.into());
        }
        let cell = state.cells.entry(self.scope.clone()).or_default();
        cell.guests += add.guests;
        cell.vcpus += add.vcpus;
        cell.bytes += add.bytes;
        let u = &mut state.usage;
        u.guests += add.guests;
        u.vcpus += add.vcpus;
        u.memory_bytes += add.bytes;
        if add.guests == 0 {
            u.checkpoint_bytes += add.bytes;
        }
        u.peak_guests = u.peak_guests.max(u.guests);
        u.peak_vcpus = u.peak_vcpus.max(u.vcpus);
        u.peak_memory_bytes = u.peak_memory_bytes.max(u.memory_bytes);
        u.peak_checkpoint_bytes = u.peak_checkpoint_bytes.max(u.checkpoint_bytes);
        self.host.report(*u);
        Ok(())
    }

    fn release(&self, sub: Allocation) {
        let mut state = self.host.state.lock().unwrap();
        let cell = state.cells.get_mut(&self.scope).unwrap();
        cell.guests -= sub.guests;
        cell.vcpus -= sub.vcpus;
        cell.bytes -= sub.bytes;
        if cell.bytes == 0 {
            state.cells.remove(&self.scope);
        }
        state.usage.guests -= sub.guests;
        state.usage.vcpus -= sub.vcpus;
        state.usage.memory_bytes -= sub.bytes;
        if sub.guests == 0 {
            state.usage.checkpoint_bytes -= sub.bytes;
        }
        self.host.report(state.usage);
    }

    // Advisory only. Every allocation still reserves its bytes under the lock.
    pub(super) fn fits_checkpoint(&self, bytes: usize) -> bool {
        self.check(
            &self.host.state.lock().unwrap(),
            Allocation {
                bytes,
                ..Default::default()
            },
        )
        .is_ok()
    }

    pub(super) fn pressure(&self, mib: u32, cpus: u32) -> Option<ResourceLimit> {
        self.check(
            &self.host.state.lock().unwrap(),
            Allocation::guest(mib, cpus),
        )
        .err()
    }

    pub(super) fn admit_process(self, mib: u32, cpus: u32) -> Result<Arc<Lease>> {
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        ensure!(
            self.host.limits.cpu.is_none() && self.host.limits.rate.is_none(),
            "worker CPU metering requires Linux or macOS"
        );
        self.admit(mib, cpus)
    }

    pub(super) fn admit(self, mib: u32, cpus: u32) -> Result<Arc<Lease>> {
        let allocation = Allocation::guest(mib, cpus);
        self.reserve(allocation)?;
        Ok(Arc::new(Lease {
            account: self,
            allocation,
        }))
    }
}

impl Allocation {
    fn guest(mib: u32, cpus: u32) -> Self {
        Self {
            guests: 1,
            vcpus: cpus as usize,
            bytes: (mib as usize) << 20,
        }
    }
}

pub(super) struct Lease {
    pub(super) account: Account,
    allocation: Allocation,
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.account.release(self.allocation);
    }
}

/// Charge sparse payloads as they are materialized, including partial
/// failures. The owner moves with the page vectors and is never serialized.
#[derive(Default)]
pub(in crate::unkernel) struct Pages {
    pub(in crate::unkernel) account: Option<Account>,
    bytes: usize,
}

impl Pages {
    pub(in crate::unkernel) fn new(account: Option<Account>) -> Self {
        Self { account, bytes: 0 }
    }

    pub(in crate::unkernel) fn grow(&mut self, bytes: usize) -> Result<()> {
        if bytes == 0 {
            return Ok(());
        }
        if let Some(account) = &self.account {
            account.reserve(Allocation {
                bytes,
                ..Default::default()
            })?;
            self.bytes += bytes;
        }
        Ok(())
    }
}

impl Drop for Pages {
    fn drop(&mut self) {
        if self.bytes > 0 {
            if let Some(account) = &self.account {
                account.release(Allocation {
                    bytes: self.bytes,
                    ..Default::default()
                });
            }
        }
    }
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
pub(super) use tests::account as test_account;

#[cfg(test)]
#[path = "../governor_tests.rs"]
mod tests;
