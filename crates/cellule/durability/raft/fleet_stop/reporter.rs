// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bounded Node-owned guard work outlives disconnected request waiters.
use super::*;
use crate::actor::ShutdownMode;
use crate::asyncrt::{TaskHandle, TaskPanic};
use crate::node_lifecycle::NodeOutcome;
use crate::peer_probe::PeerProbeSigner;
use crate::raft::fleet_catalog::{FleetCatalog, FleetCatalogError, FleetHostAuthorization};
use crate::raft::storage::{LogError, ReplicaLog};
use std::{
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};

type Result<T> = std::result::Result<T, FleetCatalogError>;

pub(crate) struct Services {
    pub authorization: FleetHostAuthorization,
    pub log: ReplicaLog,
    pub signer: Arc<PeerProbeSigner>,
}

struct Job {
    request: FleetStopRequest,
    origin: Option<Box<BootBinding>>,
    deadline: u64,
    reply: oneshot::Sender<Result<FleetStopAcceptance>>,
}

pub(crate) struct Reporter {
    guard: Arc<GuardOwner>,
    jobs: StopJobs<Job>,
}

struct GuardOwner {
    boot: BootBinding,
    log: ReplicaLog,
    catalog: FleetCatalog,
    signer: Arc<PeerProbeSigner>,
    shutdown: mpsc::UnboundedSender<ShutdownMode>,
    signaled: OnceLock<bool>,
    maintenance: Arc<MaintenanceAdmission>,
    maintenance_dispatch: Arc<OnceLock<MaintenanceSender>>,
    gateway: crate::application::consensus::RaftCells,
}

/// The only sender belongs to the reporter. Sealing drops admission and lets
/// the worker drain everything the reporter already accepted.
struct StopJobs<J> {
    sender: Mutex<Option<mpsc::Sender<J>>>,
    join: tokio::sync::Mutex<StopJoin>,
}

enum StopJoin {
    Running(TaskHandle<()>),
    Joined(std::result::Result<(), TaskPanic>),
}

impl<J: Send + 'static> StopJobs<J> {
    fn start<F>(mut apply: impl FnMut(J) -> F + Send + 'static) -> Result<Self>
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let (sender, mut jobs) = mpsc::channel(1);
        let worker = crate::asyncrt::try_spawn(async move {
            while let Some(job) = jobs.recv().await {
                apply(job).await;
            }
        })
        .map_err(|_| FleetCatalogError::Closed)?;
        Ok(Self {
            sender: Mutex::new(Some(sender)),
            join: tokio::sync::Mutex::new(StopJoin::Running(worker)),
        })
    }

    fn submit(&self, job: J) -> Result<()> {
        self.sender
            .lock()
            .map_err(|_| FleetCatalogError::Closed)?
            .as_ref()
            .ok_or(FleetCatalogError::Closed)?
            .try_send(job)
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => FleetCatalogError::Overloaded,
                mpsc::error::TrySendError::Closed(_) => FleetCatalogError::Closed,
            })
    }

    fn seal(&self) {
        // A poisoned sender still has to be dropped to let the worker end.
        self.sender
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take();
    }

    async fn close(&self) -> std::result::Result<(), TaskPanic> {
        self.seal();
        let mut join = self.join.lock().await;
        // Keep the handle installed while waiting so another close can take
        // over the join when this waiter is cancelled.
        match &mut *join {
            StopJoin::Joined(result) => result.clone(),
            StopJoin::Running(worker) => {
                let result = worker.await;
                *join = StopJoin::Joined(result.clone());
                result
            }
        }
    }
}

impl Reporter {
    pub fn start(
        services: Services,
        shutdown: mpsc::UnboundedSender<ShutdownMode>,
        maintenance: Arc<MaintenanceAdmission>,
        maintenance_dispatch: Arc<OnceLock<MaintenanceSender>>,
        gateway: crate::application::consensus::RaftCells,
    ) -> Result<Arc<Self>> {
        let boot = services
            .log
            .lifecycle_guard()
            .map_err(log_error)?
            .ok_or(FleetCatalogError::Corrupt("missing synced boot guard"))?
            .boot;
        if boot.node != services.authorization.node().bytes()
            || boot.disk != services.authorization.disk().bytes()
            || boot.fleet != services.authorization.fleet()
            || boot.join_key != services.signer.public_key_bytes()
        {
            return Err(FleetCatalogError::Conflict);
        }
        let guard = Arc::new(GuardOwner {
            boot,
            log: services.log,
            catalog: services.authorization.stop_catalog(),
            signer: services.signer,
            shutdown,
            signaled: OnceLock::new(),
            maintenance,
            maintenance_dispatch,
            gateway,
        });
        let worker = guard.clone();
        let jobs = StopJobs::start(move |job: Job| {
            let guard = worker.clone();
            async move {
                let result = guard
                    .apply(&job.request, job.origin.as_deref(), job.deadline)
                    .await;
                // Dropping a caller never cancels an admitted engine update or
                // the following stop signal. The Node owns this task and join.
                let _ = job.reply.send(result);
            }
        })?;
        Ok(Arc::new(Self { guard, jobs }))
    }

    /// Drain the reporter before shutting down the Raft services its jobs use.
    pub(crate) async fn close(&self) -> std::result::Result<(), TaskPanic> {
        self.jobs.close().await
    }

    pub async fn submit(
        &self,
        request: FleetStopRequest,
        timeout: Duration,
    ) -> Result<FleetStopAcceptance> {
        if timeout.as_millis() == 0 || timeout > Duration::from_secs(60) {
            return Err(FleetCatalogError::Invalid("stop timeout"));
        }
        let deadline = self
            .guard
            .log
            .domain()
            .mono_ms()
            .map_err(|_| FleetCatalogError::Closed)?
            .checked_add(timeout.as_millis() as u64)
            .ok_or(FleetCatalogError::Limit)?;
        self.submit_until(request, None, deadline).await
    }

    /// The transport and this reporter share the physical Node domain clock.
    /// Preserve the receiver's original deadline through queueing and fsync.
    pub(crate) async fn submit_peer(
        &self,
        request: FleetStopRequest,
        origin: BootBinding,
        deadline: u64,
    ) -> Result<FleetStopAcceptance> {
        self.submit_until(request, Some(Box::new(origin)), deadline)
            .await
    }

    async fn submit_until(
        &self,
        request: FleetStopRequest,
        origin: Option<Box<BootBinding>>,
        deadline: u64,
    ) -> Result<FleetStopAcceptance> {
        request
            .selector
            .validate()
            .map_err(|_| FleetCatalogError::Invalid("stop request"))?;
        if let Some(origin) = &origin {
            origin
                .validate()
                .map_err(|_| FleetCatalogError::Invalid("stop origin"))?;
        }
        if request.selector.boot != self.guard.boot {
            return Err(FleetCatalogError::Conflict);
        }
        if self.guard.remaining(deadline)? > Duration::from_secs(60) {
            return Err(FleetCatalogError::Invalid("stop deadline"));
        }
        // Peer maintenance stop/resume renew proof via the survivor leader,
        // which in turn inspects this node. Holding this transport waiter
        // through that exchange consumes a third slot in the same two-slot
        // peer metadata bank. The existing bounded worker owns proof and guard
        // sync after enqueue; return uncertainty, never acceptance, until an
        // exact retry observes the synced effect.
        let release_peer_waiter = if origin.is_some()
            && request.selector.purpose == LifecyclePurpose::Maintenance
            && matches!(
                request.action,
                FleetStopAction::Stop | FleetStopAction::Resume
            ) {
            let guard = self
                .guard
                .log
                .lifecycle_guard()
                .map_err(log_error)?
                .ok_or(FleetCatalogError::Corrupt("missing local guard"))?;
            match request.action {
                FleetStopAction::Stop => guard.accepted() != Some(&request.selector),
                FleetStopAction::Resume => guard
                    .resumed()
                    .is_none_or(|(selector, _)| *selector != request.selector),
                _ => false,
            }
        } else {
            false
        };
        if release_peer_waiter {
            // Preserve typed authority/payload refusals before handing work to
            // the bounded owner. The worker rechecks this exact context after
            // queueing, then gathers fresh physical/quorum evidence before sync.
            self.guard
                .catalog
                .verify_local_stop(
                    &request.selector,
                    request.action,
                    origin.as_deref(),
                    self.guard.remaining(deadline)?,
                )
                .await?;
        }
        let (reply, response) = oneshot::channel();
        self.jobs.submit(Job {
            request,
            origin,
            deadline,
            reply,
        })?;
        if release_peer_waiter {
            return Err(FleetCatalogError::Unconfirmed);
        }
        let result = crate::asyncrt::timeout(self.guard.remaining(deadline)?, response)
            .await
            .map_err(|_| FleetCatalogError::Unconfirmed)?
            .map_err(|_| FleetCatalogError::Unconfirmed)?;
        self.guard.remaining(deadline)?;
        result
    }

    /// Called only by the surrounding host after the entire Node domain joins.
    pub async fn joined(
        &self,
        outcome: &anyhow::Result<NodeOutcome>,
        executor: tokio::runtime::Handle,
    ) {
        self.guard.report_closure(outcome, executor).await;
    }
}

impl GuardOwner {
    fn remaining(&self, deadline: u64) -> Result<Duration> {
        let now = self
            .log
            .domain()
            .mono_ms()
            .map_err(|_| FleetCatalogError::Closed)?;
        deadline
            .checked_sub(now)
            .filter(|ms| *ms > 0)
            .map(Duration::from_millis)
            .ok_or(FleetCatalogError::Unconfirmed)
    }

    async fn apply(
        &self,
        request: &FleetStopRequest,
        origin: Option<&BootBinding>,
        deadline: u64,
    ) -> Result<FleetStopAcceptance> {
        if request.selector.boot != self.boot {
            return Err(FleetCatalogError::Conflict);
        }
        if matches!(
            request.action,
            FleetStopAction::Resume
                | FleetStopAction::ObserveResume
                | FleetStopAction::ObserveQuiescence
        ) {
            return super::resume::Receiver {
                catalog: &self.catalog,
                log: &self.log,
                admission: self.maintenance.clone(),
                gateway: &self.gateway,
            }
            .apply(request, origin, deadline)
            .await;
        }
        let cached = self
            .log
            .lifecycle_guard()
            .map_err(log_error)?
            .ok_or(FleetCatalogError::Corrupt("missing local guard"))?;
        if cached.accepted() == Some(&request.selector) && request.action == FleetStopAction::Stop {
            // Exact already-admitted work retains its original scope even if
            // its caller's response or deadline was lost.
            signal_stop(&self.signaled, &self.shutdown)?;
            return Ok(request.acceptance());
        }
        self.catalog
            .verify_local_stop(
                &request.selector,
                request.action,
                origin,
                self.remaining(deadline)?,
            )
            .await?;
        self.remaining(deadline)?;
        let maintenance_stop = if request.action == FleetStopAction::Stop
            && request.selector.purpose == LifecyclePurpose::Maintenance
        {
            Some(
                self.catalog
                    .renew_restart_stop(
                        &request.selector,
                        &self.gateway,
                        LocalQuiescence::new(self.log.clone(), self.maintenance.clone()),
                        self.remaining(deadline)?,
                    )
                    .await?,
            )
        } else {
            None
        };
        self.remaining(deadline)?;
        if request.action == FleetStopAction::Quiesce && self.maintenance_dispatch.get().is_none() {
            return Err(FleetCatalogError::Invalid(
                "maintenance application gate unavailable",
            ));
        }
        let update = match request.action {
            FleetStopAction::Resume
            | FleetStopAction::ObserveResume
            | FleetStopAction::ObserveQuiescence => return Err(FleetCatalogError::PayloadConflict),
            FleetStopAction::Quiesce => LifecycleUpdate::Quiesce {
                selector: request.selector.clone(),
                deadline,
            },
            FleetStopAction::Stop => match maintenance_stop {
                Some(proof) => LifecycleUpdate::MaintenanceStop {
                    selector: request.selector.clone(),
                    quiescence: Box::new(proof.quiescence),
                    deadline: deadline.min(proof.deadline),
                },
                None => LifecycleUpdate::Stop {
                    selector: request.selector.clone(),
                    deadline,
                },
            },
            FleetStopAction::Fence => LifecycleUpdate::Fence {
                boot: request.selector.boot.clone(),
                epoch: request.selector.epoch,
                operation: request.selector.operation,
                request: request.selector.request,
                deadline,
            },
        };
        self.log.update_lifecycle(update).await.map_err(log_error)?;
        if request.action == FleetStopAction::Quiesce {
            self.maintenance.begin(&request.selector)?;
            let (reply, response) = oneshot::channel();
            self.maintenance_dispatch
                .get()
                .ok_or(FleetCatalogError::Closed)?
                .try_send(MaintenanceCommand {
                    selector: request.selector.clone(),
                    deadline,
                    reply,
                })
                .map_err(|_| FleetCatalogError::Unconfirmed)?;
            crate::asyncrt::timeout(self.remaining(deadline)?, response)
                .await
                .map_err(|_| FleetCatalogError::Unconfirmed)?
                .map_err(|_| FleetCatalogError::Unconfirmed)??;
            self.remaining(deadline)?;
            if !self.maintenance.matches(&request.selector) {
                return Err(FleetCatalogError::Conflict);
            }
        }
        if request.action == FleetStopAction::Fence {
            self.maintenance.fence(&request.selector)?;
        }
        if request.action == FleetStopAction::Stop {
            signal_stop(&self.signaled, &self.shutdown)?;
        }
        Ok(request.acceptance())
    }

    /// Called only by the surrounding host after the entire Node domain joins.
    /// A separate bounded reporting domain owns this final store operation.
    async fn report_closure(
        &self,
        outcome: &anyhow::Result<NodeOutcome>,
        executor: tokio::runtime::Handle,
    ) {
        let selector = match self.log.lifecycle_guard() {
            Ok(Some(guard)) if guard.boot == self.boot => guard.accepted().cloned(),
            _ => None,
        };
        let Some(selector) = selector else {
            return;
        };
        let sink = match self.catalog.closure_sink(&selector) {
            Ok(sink) => sink,
            Err(error) => {
                tracing::warn!(%error, "fleet closure sink refused");
                return;
            }
        };
        let reporting = crate::asyncrt::ExecutionDomain::new(executor);
        let result = reporting
            .run(async {
                crate::asyncrt::timeout(
                    Duration::from_secs(5),
                    sink.joined(selector, &self.signer, outcome),
                )
                .await
            })
            .await;
        if !matches!(result, Ok(Ok(Ok(())))) {
            tracing::warn!(?result, "fleet physical closure was not confirmed");
        }
        reporting.shutdown().await;
    }
}

fn signal_stop(
    signaled: &OnceLock<bool>,
    shutdown: &mpsc::UnboundedSender<ShutdownMode>,
) -> Result<()> {
    // The driver may still be joining physical I/O while accepted retries
    // arrive. Remember the one delivery outcome without growing its queue.
    if *signaled.get_or_init(|| shutdown.send(ShutdownMode::Preserve).is_ok()) {
        Ok(())
    } else {
        Err(FleetCatalogError::Unconfirmed)
    }
}

pub(super) fn log_error(error: LogError) -> FleetCatalogError {
    match error {
        LogError::WrongIdentity | LogError::AlreadyExists => FleetCatalogError::Conflict,
        LogError::Overloaded => FleetCatalogError::Overloaded,
        LogError::Closed => FleetCatalogError::Closed,
        LogError::Invalid(_) => FleetCatalogError::Unconfirmed,
        other => FleetCatalogError::Storage(anyhow::Error::new(other)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn fleet_stop_close_drains_accepted_jobs_after_a_join_waiter_leaves() {
        let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
        domain
            .run(async {
                let (entered, mut applied) = mpsc::unbounded_channel();
                let release = Arc::new(tokio::sync::Notify::new());
                let worker_release = release.clone();
                let jobs = StopJobs::start(move |job| {
                    let entered = entered.clone();
                    let release = worker_release.clone();
                    async move {
                        entered.send(job).unwrap();
                        if job == 1 {
                            release.notified().await;
                        }
                    }
                })
                .unwrap();
                jobs.submit(1).unwrap();
                assert_eq!(applied.recv().await, Some(1));
                jobs.submit(2).unwrap();

                let mut close = Box::pin(jobs.close());
                assert!(futures_util::poll!(&mut close).is_pending());
                assert!(matches!(jobs.submit(3), Err(FleetCatalogError::Closed)));
                drop(close);

                release.notify_one();
                jobs.close().await.unwrap();
                assert_eq!(applied.try_recv().unwrap(), 2);
                assert!(matches!(
                    applied.try_recv(),
                    Err(mpsc::error::TryRecvError::Disconnected)
                ));
            })
            .await
            .unwrap();
        domain.shutdown().await;
    }

    #[test]
    fn fleet_stop_signal_retries_are_bounded() {
        let (sender, mut commands) = mpsc::unbounded_channel();
        let signaled = OnceLock::new();
        for _ in 0..10_000 {
            assert!(signal_stop(&signaled, &sender).is_ok());
        }
        assert!(matches!(commands.try_recv(), Ok(ShutdownMode::Preserve)));
        assert!(matches!(
            commands.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        drop(commands);
        assert!(signal_stop(&signaled, &sender).is_ok());

        let (sender, commands) = mpsc::unbounded_channel();
        drop(commands);
        let signaled = OnceLock::new();
        for _ in 0..2 {
            assert!(matches!(
                signal_stop(&signaled, &sender),
                Err(FleetCatalogError::Unconfirmed)
            ));
        }
    }
}
