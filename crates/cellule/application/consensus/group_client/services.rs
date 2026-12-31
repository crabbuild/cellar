// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bounded per-node control services. Closing signals every admitted worker,
//! then joins its actual lifetime before consensus/storage shutdown proceeds.
use super::*;
use crate::raft::{
    budget::{Budget, Permit},
    fleet_catalog::{FleetCatalogError, FleetMovementServiceStatus},
};
use tokio::sync::{watch, Notify};

#[derive(Clone, Copy)]
pub(crate) enum ControlServiceKind {
    Movement,
    Restart,
    Directory,
    Recovery,
    Reclamation,
    Transfer,
    Transition,
    Partition,
    Cron,
}

impl ControlServiceKind {
    fn slot(self) -> usize {
        match self {
            Self::Movement => 0,
            Self::Restart => 1,
            Self::Directory => 2,
            Self::Recovery => 3,
            Self::Reclamation => 4,
            Self::Transfer => 5,
            Self::Transition => 6,
            Self::Partition => 7,
            Self::Cron => 8,
        }
    }
}

struct Entry {
    id: u64,
    bytes: usize,
    stop: watch::Sender<bool>,
    // The registration owns the subscription, never a service or stop handle.
    // Explicit and automatic workers occupy the same exclusive slot.
    detection: Option<([u8; 32], watch::Receiver<FleetMovementServiceStatus>)>,
}

#[derive(Default)]
struct State {
    closing: bool,
    next: u64,
    slots: [Option<Entry>; 9],
    partition: Option<crate::fleet::management::RaftFleetPartitionService>,
    partition_config: Option<crate::fleet::management::ConfiguredPartition>,
    topology: Option<crate::raft::fleet_catalog::FleetMovementService>,
    topology_config: Option<crate::raft::fleet_catalog::ConfiguredAutomaticTopology>,
}

pub(super) struct Services {
    state: Mutex<State>,
    finished: Notify,
    pub(super) memory: Arc<Budget>,
    /// Application calls from their ingress to their reply. They never spend
    /// control credit, and administration never waits behind them.
    pub(super) ingress: Arc<Budget>,
}

pub(crate) struct ControlServiceLease {
    owner: Arc<Services>,
    kind: ControlServiceKind,
    id: u64,
    stop: watch::Receiver<bool>,
    memory: Option<Permit>,
}

pub(crate) struct ControlServiceCompletion(watch::Sender<bool>);

impl ControlServiceCompletion {
    pub(crate) fn new(done: watch::Sender<bool>) -> Self {
        Self(done)
    }
}

impl Drop for ControlServiceCompletion {
    fn drop(&mut self) {
        self.0.send_replace(true);
    }
}

impl ControlServiceLease {
    pub(crate) fn stop_receiver(&self) -> watch::Receiver<bool> {
        self.stop.clone()
    }

    pub(crate) fn publish_detection(
        &self,
        catalog: [u8; 32],
        status: watch::Receiver<FleetMovementServiceStatus>,
    ) -> Result<(), FleetCatalogError> {
        let mut state = self
            .owner
            .state
            .lock()
            .map_err(|_| FleetCatalogError::Closed)?;
        let entry = state.slots[ControlServiceKind::Movement.slot()]
            .as_mut()
            .filter(|entry| entry.id == self.id)
            .ok_or(FleetCatalogError::Closed)?;
        entry.detection = Some((catalog, status));
        Ok(())
    }
}

impl Drop for ControlServiceLease {
    fn drop(&mut self) {
        // Release the worker's memory before advertising completed physical
        // ownership. A cancelled close waiter does not remove this entry.
        self.memory.take();
        let mut state = self.owner.state.lock().unwrap_or_else(|p| p.into_inner());
        if state.slots[self.kind.slot()]
            .as_ref()
            .is_some_and(|e| e.id == self.id)
        {
            state.slots[self.kind.slot()] = None;
        }
        drop(state);
        self.owner.finished.notify_waiters();
    }
}

impl Services {
    pub(super) fn new(memory: Arc<Budget>, ingress: Arc<Budget>) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State::default()),
            finished: Notify::new(),
            memory,
            ingress,
        })
    }

    fn register(
        self: &Arc<Self>,
        kind: ControlServiceKind,
        bytes: usize,
    ) -> Result<ControlServiceLease, FleetCatalogError> {
        let mut state = self.state.lock().map_err(|_| FleetCatalogError::Closed)?;
        if state.closing {
            return Err(FleetCatalogError::Closed);
        }
        if state.slots[kind.slot()].is_some() {
            return Err(FleetCatalogError::Overloaded);
        }
        let memory = self
            .memory
            .acquire(bytes)
            .ok_or(FleetCatalogError::Overloaded)?;
        state.next = state.next.checked_add(1).ok_or(FleetCatalogError::Limit)?;
        let id = state.next;
        let (stop, receiver) = watch::channel(false);
        state.slots[kind.slot()] = Some(Entry {
            id,
            bytes,
            stop,
            detection: None,
        });
        Ok(ControlServiceLease {
            owner: self.clone(),
            kind,
            id,
            stop: receiver,
            memory: Some(memory),
        })
    }

    pub(super) fn usage(&self) -> CellGroupControlServiceUsage {
        let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        let mut usage = CellGroupControlServiceUsage::default();
        for entry in state.slots.iter().flatten() {
            usage.workers += 1;
            usage.bytes += entry.bytes;
        }
        usage
    }

    pub(super) async fn close(&self) {
        loop {
            let notified = self.finished.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let released = {
                let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
                state.closing = true;
                for entry in state.slots.iter().flatten() {
                    entry.stop.send_replace(true);
                }
                if state.slots.iter().all(Option::is_none) {
                    // Configured recovery owns node-local replay stores. A
                    // closed SDK handle may outlive this boot; it must not keep
                    // those stores locked or retain a platform/controller cycle.
                    // Workers have joined before these final owners are taken.
                    Some((
                        state.partition.take(),
                        state.partition_config.take(),
                        state.topology.take(),
                        state.topology_config.take(),
                    ))
                } else {
                    None
                }
            };
            if let Some(owners) = released {
                // Platform/configuration destructors must run outside the short
                // service lock; they may release other node-owned capabilities.
                drop(owners);
                return;
            }
            notified.await;
        }
    }
}

impl RaftCells {
    pub(crate) fn configure_automatic_topology(
        &self,
        config: crate::raft::fleet_catalog::ConfiguredAutomaticTopology,
    ) -> Result<(), FleetCatalogError> {
        let mut state = self
            .handle
            .core
            .services
            .state
            .lock()
            .map_err(|_| FleetCatalogError::Closed)?;
        if state.closing || state.topology_config.is_some() {
            return Err(FleetCatalogError::Conflict);
        }
        state.topology_config = Some(config);
        Ok(())
    }

    pub(crate) fn configure_automatic_partitions(
        &self,
        control: crate::fleet::management::RaftFleetControl,
        options: crate::fleet::management::RaftFleetAutomaticPartitionOptions,
    ) -> Result<(), FleetCatalogError> {
        let mut state = self
            .handle
            .core
            .services
            .state
            .lock()
            .map_err(|_| FleetCatalogError::Closed)?;
        if state.closing || state.partition_config.is_some() {
            return Err(FleetCatalogError::Conflict);
        }
        state.partition_config =
            Some(crate::fleet::management::ConfiguredPartition { control, options });
        Ok(())
    }

    pub(crate) fn retain_partition_service(
        &self,
        service: crate::fleet::management::RaftFleetPartitionService,
    ) -> Result<(), FleetCatalogError> {
        let mut state = self
            .handle
            .core
            .services
            .state
            .lock()
            .map_err(|_| FleetCatalogError::Closed)?;
        if state.closing || state.partition.is_some() {
            return Err(FleetCatalogError::Conflict);
        }
        state.partition = Some(service);
        Ok(())
    }

    /// Node installs its existing stop owner from the actual bound boot, after
    /// startup has synced the lifecycle guard. No caller-provided preboot clone.
    pub(crate) fn fleet_stop_services(
        &self,
    ) -> Result<Option<crate::raft::fleet_stop::Services>, FleetCatalogError> {
        let core = &self.handle.core;
        let Some(authorization) = &core.managed else {
            return Ok(None);
        };
        let boot = authorization.boot_binding()?;
        let signer = crate::asyncrt::services()
            .peer_probe_signer()
            .map_err(|_| FleetCatalogError::Closed)?;
        if core
            .log
            .lifecycle_guard()
            .map_err(|_| FleetCatalogError::Closed)?
            .is_none_or(|guard| guard.boot != boot)
            || boot.node != core.node.node.bytes()
            || boot.disk != core.node.disk.bytes()
            || boot.process != core.node.process.bytes()
            || boot.engine != core.engine.bytes()
            || boot.join_key != signer.public_key_bytes()
        {
            return Err(FleetCatalogError::Conflict);
        }
        Ok(Some(crate::raft::fleet_stop::Services {
            authorization: authorization.clone(),
            log: core.log.clone(),
            signer,
        }))
    }

    // Internal loops must not retain the last external SDK lifetime. An active
    // service is joined by the registry, independently of its public handle.
    pub(crate) fn internal_observer(&self) -> Self {
        Self {
            handle: self.handle.clone(),
            lifetime: None,
        }
    }

    pub(crate) fn control_budget(&self) -> &Arc<Budget> {
        &self.handle.core.services.memory
    }

    pub(crate) fn ingress_budget(&self) -> &Arc<Budget> {
        &self.handle.core.services.ingress
    }

    pub(crate) fn register_control_service(
        &self,
        kind: ControlServiceKind,
        bytes: usize,
    ) -> Result<ControlServiceLease, FleetCatalogError> {
        if RaftCellsOperator::new(self).is_closed() || self.handle.admission.is_draining() {
            return Err(FleetCatalogError::Closed);
        }
        self.handle.core.services.register(kind, bytes)
    }

    pub(crate) async fn installed_host(
        &self,
        timeout: Duration,
    ) -> Result<crate::raft::fleet_catalog::FleetHostAuthorization, FleetCatalogError> {
        if RaftCellsOperator::new(self).is_closed() {
            return Err(FleetCatalogError::Closed);
        }
        let core = &self.handle.core;
        let host = core.managed.as_ref().ok_or(FleetCatalogError::Invalid(
            "control service requires managed host",
        ))?;
        let expected = host.boot_binding()?;
        let current = host.refresh(timeout).await?;
        let boot = current.boot_binding()?;
        if boot != expected
            || boot.node != core.node.node.bytes()
            || boot.disk != core.node.disk.bytes()
            || boot.process != core.node.process.bytes()
            || boot.engine != core.engine.bytes()
            || core
                .log
                .lifecycle_guard()
                .map_err(|_| FleetCatalogError::Closed)?
                .is_none_or(|guard| !guard.admits_group_start(&boot))
        {
            return Err(FleetCatalogError::Conflict);
        }
        Ok(current)
    }

    pub(crate) async fn start_movement_worker(
        &self,
        mut work: crate::raft::fleet_catalog::MovementServiceWork,
        timeout: Duration,
    ) -> Result<(), FleetCatalogError> {
        let host = self.installed_host(timeout).await?;
        work.admit(&host)?;
        self.handle
            .domain
            .spawn_cleanup(async move { work.run().await })
            .map_err(|_| FleetCatalogError::Closed)?
            .detach();
        Ok(())
    }

    pub(crate) async fn start_restart_worker(
        &self,
        mut work: crate::raft::fleet_catalog::RestartServiceWork,
        timeout: Duration,
    ) -> Result<(), FleetCatalogError> {
        let host = self.installed_host(timeout).await?;
        work.admit(&host)?;
        self.handle
            .domain
            .spawn_cleanup(async move { work.run().await })
            .map_err(|_| FleetCatalogError::Closed)?
            .detach();
        Ok(())
    }
}

impl RaftCellsOperator<'_> {
    /// Read the node's own worker on its clock. A management server can
    /// observe multiple catalogs and must never mix their local evidence.
    pub(crate) fn local_detection(&self, catalog: [u8; 32]) -> Option<FleetMovementServiceStatus> {
        if self.is_closed() {
            return None;
        }
        let receiver = {
            let state = self.cells.handle.core.services.state.lock().ok()?;
            let (owner, receiver) = state.slots[ControlServiceKind::Movement.slot()]
                .as_ref()?
                .detection
                .as_ref()?;
            if state.closing || *owner != catalog {
                return None;
            }
            receiver.clone()
        };
        let status = FleetMovementServiceStatus::snapshot(&receiver, &self.cells.handle.domain);
        status.running.then_some(status)
    }

    /// Diagnostic status of the configured whole-group movement owner.
    pub fn automatic_topology_status(
        &self,
    ) -> Option<crate::raft::fleet_catalog::FleetMovementServiceStatus> {
        self.cells
            .handle
            .core
            .services
            .state
            .lock()
            .ok()?
            .topology
            .as_ref()
            .map(|s| s.status())
    }

    /// Join the configured balancing/repair worker. Durable intents, exact
    /// movement IDs, entered effects and physical debt remain for resume.
    pub async fn suspend_automatic_topology(&self) {
        let service = self
            .cells
            .handle
            .core
            .services
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .topology
            .take();
        if let Some(service) = service {
            service.shutdown().await;
        }
    }

    /// Rebuild the configured owner from stored configuration. Existing admitted
    /// moves and fenced repair take priority over automatic placement selection.
    pub async fn resume_automatic_topology(&self) -> Result<(), FleetCatalogError> {
        let config = {
            let state = self
                .cells
                .handle
                .core
                .services
                .state
                .lock()
                .map_err(|_| FleetCatalogError::Closed)?;
            if state.closing {
                return Err(FleetCatalogError::Closed);
            }
            if state.topology.is_some() {
                return Err(FleetCatalogError::Overloaded);
            }
            state
                .topology_config
                .clone()
                .ok_or(FleetCatalogError::Invalid(
                    "no automatic topology configuration",
                ))?
        };
        let service = Box::pin(config.catalog.start_automatic_topology_service(
            self.cells.clone(),
            config.namespaces,
            config.options,
        ))
        .await?;
        let mut state = self
            .cells
            .handle
            .core
            .services
            .state
            .lock()
            .map_err(|_| FleetCatalogError::Closed)?;
        if state.closing || state.topology.is_some() {
            return Err(FleetCatalogError::Conflict);
        }
        state.topology = Some(service);
        Ok(())
    }

    /// Advisory status for partition management started by host configuration.
    pub fn partition_service_status(
        &self,
    ) -> Option<crate::fleet::management::RaftFleetPartitionServiceStatus> {
        self.cells
            .handle
            .core
            .services
            .state
            .lock()
            .ok()?
            .partition
            .as_ref()
            .map(|service| service.status())
    }

    /// Join the configured controller. Persisted operations and physical debt
    /// remain owned by their original journals for a subsequent resume.
    pub async fn suspend_automatic_partitions(&self) {
        let service = self
            .cells
            .handle
            .core
            .services
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .partition
            .take();
        if let Some(service) = service {
            service.shutdown().await;
        }
    }

    /// Resume the configured owner without supplying placement callbacks,
    /// operation IDs or private replay stores. Restored work takes priority.
    pub async fn resume_automatic_partitions(
        &self,
        timeout: Duration,
    ) -> Result<(), crate::fleet::management::RaftFleetFailure> {
        let config = {
            let state = self
                .cells
                .handle
                .core
                .services
                .state
                .lock()
                .map_err(|_| FleetCatalogError::Closed)?;
            if state.closing {
                return Err(FleetCatalogError::Closed.into());
            }
            if state.partition.is_some() {
                return Err(FleetCatalogError::Overloaded.into());
            }
            state
                .partition_config
                .clone()
                .ok_or(FleetCatalogError::Invalid(
                    "no automatic partition configuration",
                ))?
        };
        let service = Box::pin(config.control.start_automatic_partition_service(
            self.cells,
            config.options.sizing,
            config.options.placement,
            config.options.service,
            timeout,
        ))
        .await?;
        self.cells.retain_partition_service(service)?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "services_tests.rs"]
mod tests;
