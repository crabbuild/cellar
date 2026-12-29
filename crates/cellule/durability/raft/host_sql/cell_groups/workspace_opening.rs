// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Prepare a rooted workspace without occupying its SQL owner. The original
//! request/continuation retains all admission until this physical owner joins.

use super::cleanup_task::CleanupTask;
use super::*;
use crate::raft::execution::CellPrivateCleanup;
use crate::raft::performance::{Operation, Registry, Timer};
use futures_util::future::BoxFuture;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, Wake, Waker};
use tokio::sync::{AcquireError, OwnedSemaphorePermit, Semaphore};

pub(super) struct SqlOpening {
    options: CellSqlOptions,
    cell: CellHistory,
    domain: crate::asyncrt::DomainToken,
    lane: Arc<Semaphore>,
    waiting: Option<BoxFuture<'static, Result<OwnedSemaphorePermit, AcquireError>>>,
    // Each concurrent opening keeps its lane through adoption or cleanup.
    permit: Option<OwnedSemaphorePermit>,
    task: Option<crate::asyncrt::TaskHandle<Result<(), ExecutionError>>>,
    returned: Arc<Mutex<Option<RootPrivateOptions>>>,
    physical_failure: bool,
    entered: Arc<AtomicBool>,
    prepared: Option<RootPrivateOptions>,
    capacity_deadline: Option<u64>,
    refund_until: Option<u64>,
    forecast: Option<SettlementForecast>,
    growing: bool,
    deferred: bool,
    releases: Option<tokio::sync::watch::Receiver<()>>,
    capacity_retry: Option<BoxFuture<'static, ()>>,
    cleanup: Option<CleanupTask>,
    denied: Option<ExecutionError>,
    performance: Option<Arc<Registry>>,
    lane_time: Option<Timer>,
    capacity_time: Option<Timer>,
    finished: bool,
}

impl SqlOpening {
    pub(super) fn new(
        options: &CellSqlOptions,
        cell: &CellHistory,
        domain: &crate::asyncrt::DomainToken,
        lane: Arc<Semaphore>,
    ) -> Self {
        Self {
            options: options.clone(),
            cell: cell.clone(),
            domain: domain.clone(),
            lane,
            waiting: None,
            permit: None,
            task: None,
            returned: Arc::new(Mutex::new(None)),
            physical_failure: false,
            entered: Arc::new(AtomicBool::new(false)),
            prepared: None,
            capacity_deadline: None,
            refund_until: None,
            forecast: None,
            growing: false,
            deferred: false,
            releases: None,
            capacity_retry: None,
            cleanup: None,
            denied: None,
            performance: None,
            lane_time: None,
            capacity_time: None,
            finished: false,
        }
    }

    pub(super) fn observed(mut self, performance: Arc<Registry>) -> Self {
        self.performance = Some(performance);
        self
    }

    pub(super) fn growing_wal(mut self, growing: bool) -> Self {
        self.growing = growing;
        self
    }

    /// Only allocation can wait here, before the supplied SQL closure enters.
    /// The original invocation deadline and complete physical charges remain.
    pub(super) fn wait_for_capacity_before(mut self, deadline: u64) -> Self {
        self.capacity_deadline = Some(deadline);
        self
    }

    /// A speculative writer must leave time for capture and durable
    /// settlement. Bound only a contended inventory wait, once per opening.
    /// Neither an uncontended allocation nor an entered callback loses time.
    pub(super) fn reserve_completion_time(mut self, now: u64, deadline: u64) -> Self {
        if self.growing {
            self.refund_until = Some(now + deadline.saturating_sub(now).div_ceil(2));
        }
        self
    }

    pub(super) fn with_forecast(mut self, forecast: Option<SettlementForecast>) -> Self {
        self.forecast = forecast;
        self
    }

    // An old prediction can expire while the write that caused it drains.
    // Re-evaluate on release and timer wake. Never extend the hard deadline.
    fn latest_entry(&self, now: u64, deadline: u64) -> u64 {
        self.forecast
            .as_ref()
            .map_or(deadline, |forecast| forecast.latest_entry(now, deadline))
    }

    fn check_capacity_deadline(&self) -> Result<(), ExecutionError> {
        if let Some(deadline) = self.capacity_deadline {
            let now = self.domain.mono_ms().map_err(|_| unavailable())?;
            if now >= deadline {
                return Err(crate::raft::execution::authority_failure(
                    RuntimeError::DeadlineExceeded,
                ));
            }
            if now >= self.latest_entry(now, deadline) {
                return Err(overloaded());
            }
            // A release can reach the SQL worker after the wait budget.
            if (self.deferred || self.capacity_retry.is_some())
                && self.refund_until.is_some_and(|at| now >= at)
            {
                return Err(overloaded());
            }
        }
        Ok(())
    }

    /// Keep the original refund and settlement budget while waiting for
    /// an earlier opening. No physical lane or release subscription yet.
    pub(super) fn defer(&mut self) {
        self.deferred = true;
        self.capacity_time = self
            .performance
            .as_ref()
            .map(|p| p.timer(Operation::SqlWorkspaceCapacity));
    }

    pub(super) fn deferred(&self) -> bool {
        self.deferred
    }

    pub(super) fn try_promote(&mut self, available: bool) -> Result<bool, ExecutionError> {
        self.check_capacity_deadline()?;
        if available {
            self.deferred = false;
            if let Some(timer) = self.capacity_time.take() {
                timer.finish(true);
            }
        }
        Ok(available)
    }

    /// This opening owns one worker lane while waiting for a refund.
    pub(super) fn waiting_for_capacity(&self) -> bool {
        self.capacity_retry.is_some()
    }

    fn wait_for_refund(
        &mut self,
        refusal: Option<&ExecutionError>,
    ) -> Result<bool, ExecutionError> {
        let Some(deadline) = self.capacity_deadline else {
            return Ok(false);
        };
        if self.prepared.is_some()
            || !matches!(
                refusal,
                None | Some(ExecutionError::Refused(CommandFailure::Overloaded))
            )
        {
            return Ok(false);
        }
        let CellSqlOptions::Extents(options) = &self.options else {
            return Ok(false);
        };
        let Some((usage, limits)) = options.images.observer().capture() else {
            return Ok(false);
        };
        // The subscription predates this snapshot. A full item bank can
        // only become available through a workspace release. Byte pressure
        // alone may clear when an unrelated extent is reclaimed, so let the
        // real allocator decide that case before waiting.
        if refusal.is_none() && usage.workspaces < limits.max_workspaces {
            return Ok(false);
        }
        let bounds = RootPrivateOptions::workspace_bounds(options.limits)?;
        let charge = if self.growing {
            bounds.initial_reservation()
        } else {
            bounds.reservation()
        }
        .map_err(crate::raft::execution::storage)?;
        // This is a discardable scheduling hint. Allocation still acquires the
        // required reservation from the live store. Do not wait for a
        // workspace that cannot fit even after live workspace owners release.
        if usage.quarantined
            || limits.max_workspaces == 0
            || !usage
                .bytes
                .checked_sub(usage.workspace_bytes)
                .and_then(|bytes| bytes.checked_add(charge))
                .is_some_and(|bytes| bytes <= limits.max_bytes)
        {
            return Ok(false);
        }
        let now = self.domain.mono_ms().map_err(|_| unavailable())?;
        if now >= deadline {
            return Err(crate::raft::execution::authority_failure(
                RuntimeError::DeadlineExceeded,
            ));
        }
        let deadline = self.latest_entry(now, deadline);
        let deadline = self.refund_until.map_or(deadline, |at| deadline.min(at));
        if now >= deadline {
            return Err(overloaded());
        }
        // The opening retains its lane. Neither SQL nor another blocking
        // owner waits for disk credit.
        self.capacity_time = self
            .performance
            .as_ref()
            .map(|p| p.timer(Operation::SqlWorkspaceCapacity));
        let mut releases = self.releases.take().ok_or_else(unavailable)?;
        let limit = self
            .domain
            .sleep_until(deadline)
            .map_err(|_| unavailable())?;
        self.capacity_retry = Some(Box::pin(async move {
            crate::asyncrt::select_biased! { "an expired opening cannot claim newly released capacity";
                _ = limit => (),
                _ = releases.changed() => (),
            }
        }));
        Ok(true)
    }

    // The two callers open a command/enrollment on their SQL thread. Success
    // must adopt the workspace before this owner's extra pin can be released.
    pub(super) fn poll_with<T>(
        &mut self,
        cx: &mut Context<'_>,
        admission: Result<(), ExecutionError>,
        open: impl FnOnce(Option<RootPrivateOptions>) -> Result<T, ExecutionError>,
    ) -> Poll<Result<T, ExecutionError>> {
        if self.finished {
            return Poll::Ready(Err(ExecutionError::Invalid("consumed SQL opening")));
        }
        if self.denied.is_none() {
            self.denied = admission.and_then(|_| self.check_capacity_deadline()).err();
        }
        let mut open = Some(open);
        loop {
            if let Some(cleanup) = &mut self.cleanup {
                let result = match cleanup.poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(result) => result,
                };
                self.cleanup = None;
                self.finished = true;
                return Poll::Ready(match result {
                    Err(error) => {
                        self.physical_failure = true;
                        Err(error)
                    }
                    Ok(()) => Err(self.denied.take().unwrap_or_else(unavailable)),
                });
            }
            if let Some(task) = &mut self.task {
                let joined = match Pin::new(task).poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(joined) => joined,
                };
                self.task = None;
                // The blocking task returns no workspace value. Its last pin
                // is in this owner's slot even if task delivery is cancelled.
                self.prepared = self.returned.lock().unwrap().take();
                if let Err(error) = joined
                    .map_err(crate::raft::execution::storage)
                    .and_then(|r| r)
                {
                    if self.entered.load(Ordering::Acquire) {
                        if self.denied.is_none() {
                            match self.wait_for_refund(Some(&error)) {
                                Ok(true) => continue,
                                Ok(false) => (),
                                Err(error) => {
                                    self.denied = Some(error);
                                    continue;
                                }
                            }
                        }
                        self.physical_failure = !matches!(
                            error,
                            ExecutionError::Refused(_)
                                | ExecutionError::Busy
                                | ExecutionError::Invalid(_)
                        );
                        self.denied = Some(error);
                    } else {
                        // Rejected/cancelled before entry: no physical operation
                        // began. Keep an earlier deadline/authority refusal.
                        self.denied.get_or_insert_with(unavailable);
                    }
                }
            }
            if self.denied.is_none() {
                self.denied = self.check_capacity_deadline().err();
            }
            if self.denied.is_some() {
                self.capacity_retry = None;
                if let Some(root) = self.prepared.take() {
                    self.cleanup = Some(CleanupTask::new(
                        CellPrivateCleanup::unopened_workspace(root),
                        &self.domain,
                    ));
                    continue;
                }
                self.waiting = None;
                self.finished = true;
                return Poll::Ready(Err(self.denied.take().unwrap_or_else(unavailable)));
            }
            let rooted = matches!(self.options, CellSqlOptions::Extents(_));
            if rooted && self.prepared.is_none() {
                if let Some(retry) = &mut self.capacity_retry {
                    if retry.as_mut().poll(cx).is_pending() {
                        return Poll::Pending;
                    }
                    if let Err(error) = self.check_capacity_deadline() {
                        self.denied = Some(error);
                        continue;
                    }
                    self.capacity_retry = None;
                    if let Some(timer) = self.capacity_time.take() {
                        timer.finish(true);
                    }
                }
                if self.permit.is_none() {
                    if self.waiting.is_none() {
                        self.lane_time = self
                            .performance
                            .as_ref()
                            .map(|p| p.timer(Operation::SqlWorkspaceLane));
                        let lane = self.lane.clone();
                        self.waiting = Some(Box::pin(async move { lane.acquire_owned().await }));
                    }
                    let permit = match self
                        .waiting
                        .as_mut()
                        .expect("workspace lane wait")
                        .as_mut()
                        .poll(cx)
                    {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Ok(permit)) => permit,
                        Poll::Ready(Err(_)) => {
                            self.finished = true;
                            return Poll::Ready(Err(unavailable()));
                        }
                    };
                    self.waiting = None;
                    if let Some(timer) = self.lane_time.take() {
                        timer.finish(true);
                    }
                    self.permit = Some(permit);
                }
                let CellSqlOptions::Extents(options) = &self.options else {
                    return Poll::Ready(Err(ExecutionError::Invalid("workspace preparation kind")));
                };
                // Subscribe before crossing the blocking boundary. A last-pin
                // refund between refusal and this owner's next poll is visible.
                self.releases = self
                    .capacity_deadline
                    .map(|_| options.images.workspace_releases());
                let growing = self.growing;
                let options = options.clone();
                if growing {
                    match self.wait_for_refund(None) {
                        Ok(true) => continue,
                        Ok(false) => (),
                        Err(error) => {
                            self.denied = Some(error);
                            continue;
                        }
                    }
                }
                let cell = self.cell.clone();
                let returned = self.returned.clone();
                self.entered.store(false, Ordering::Release);
                let entered = self.entered.clone();
                let performance = self.performance.clone();
                match self.domain.blocking(move || {
                    entered.store(true, Ordering::Release);
                    let timer = performance
                        .as_ref()
                        .map(|p| p.timer(Operation::SqlWorkspaceAllocate));
                    let root = options.prepare_workspace(&cell, growing);
                    if let Some(timer) = timer {
                        timer.finish(root.is_ok());
                    }
                    let mut root = root?;
                    if let Some(performance) = performance {
                        let mut active: Option<Timer> = None;
                        root.workspace
                            .observe_cleanup(move |event| {
                                use cellule_ltx::internal::WorkspaceCleanup::*;
                                if let Some(timer) = active.take() {
                                    timer.finish(event != Failed);
                                }
                                let operation = match event {
                                    Removing => Operation::SqlCleanupRemove,
                                    WaitingForSync => Operation::SqlCleanupSyncWait,
                                    Syncing => Operation::SqlCleanupSync,
                                    Complete | Failed => return,
                                };
                                active = Some(performance.timer(operation));
                            })
                            .map_err(crate::raft::execution::storage)?;
                    }
                    *returned.lock().unwrap() = Some(root);
                    Ok(())
                }) {
                    Ok(task) => self.task = Some(task),
                    Err(_) => {
                        self.finished = true;
                        return Poll::Ready(Err(unavailable()));
                    }
                }
                continue;
            }
            let timer = self
                .performance
                .as_ref()
                .map(|p| p.timer(Operation::SqlExecutorOpen));
            let result =
                open.take().expect("one SQL open per preparation")(self.prepared.as_ref().cloned());
            if let Some(timer) = timer {
                timer.finish(result.is_ok());
            }
            match result {
                Ok(opened) => {
                    // The returned SQL owner now pins this same workspace.
                    self.prepared = None;
                    self.finished = true;
                    return Poll::Ready(Ok(opened));
                }
                Err(error) => {
                    self.denied = Some(error);
                    // Retaining the original pin across `open` prevents a
                    // rejected clone from doing final cleanup on SQL.
                }
            }
        }
    }

    pub(super) fn close(&mut self, waker: &Waker) -> Result<(), ExecutionError> {
        if self.finished {
            return Ok(());
        }
        let mut cx = Context::from_waker(waker);
        loop {
            match self.poll_with::<()>(&mut cx, Err(unavailable()), |_| Err(unavailable())) {
                Poll::Pending => std::thread::park(),
                Poll::Ready(Err(error)) => {
                    return if self.physical_failure {
                        Err(error)
                    } else {
                        Ok(())
                    }
                }
                Poll::Ready(Ok(())) => return Ok(()),
            }
        }
    }
}

struct ThreadWake(std::thread::Thread);

impl Wake for ThreadWake {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

impl Drop for SqlOpening {
    fn drop(&mut self) {
        let waker = Waker::from(Arc::new(ThreadWake(std::thread::current())));
        if let Err(error) = self.close(&waker) {
            tracing::error!(%error, "failed to join SQL workspace preparation");
        }
    }
}

#[cfg(test)]
#[path = "workspace_opening_tests.rs"]
mod tests;
