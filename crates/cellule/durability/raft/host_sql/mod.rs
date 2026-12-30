// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Fixed SQL owners share admission with bounded physical apply tasks. Domain
//! cancellation joins callbacks and file work before these owners release locks.

pub(crate) mod cell_groups;
use super::budget::{Budget, Permit};
use super::execution::ExecutionError;
use super::performance::Registry as Performance;
use cellule_logic::consensus::CommandFailure;
use std::collections::VecDeque;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc, Arc, OnceLock,
};
use std::time::Duration;
use tokio::sync::Semaphore;

trait Scheduled {
    fn same_cell(&self, other: &Self) -> bool;

    fn progress_priority(&self) -> bool;
}

enum Envelope {
    Shared(cell_groups::Request),
    GroupApply(Box<cell_groups::ApplyRequest>),
}

/// A readiness token wakes the existing physical owner without another queue
/// entry, semaphore reservation or per-cell task.
struct WorkerWake(OnceLock<std::thread::Thread>);

impl WorkerWake {
    fn wake(&self) {
        if let Some(thread) = self.0.get() {
            thread.unpark();
        }
    }
}

struct ApplyWake(Arc<WorkerWake>);

impl std::task::Wake for ApplyWake {
    fn wake(self: Arc<Self>) {
        self.0.wake();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.wake();
    }
}

#[derive(Clone)]
struct Port {
    sender: mpsc::SyncSender<Envelope>,
    /// Settlements of applied entries. A prepared producer sends at most one,
    /// so its own admission bounds them and they take no queue slot.
    settled: mpsc::Sender<Envelope>,
    wake: Arc<WorkerWake>,
}

impl Port {
    fn try_send(&self, request: Envelope) -> Result<(), ExecutionError> {
        self.sender
            .try_send(request)
            .map_err(|_| ExecutionError::Refused(CommandFailure::Unavailable))?;
        self.wake.wake();
        Ok(())
    }

    fn settle(&self, request: Envelope) -> Result<(), ExecutionError> {
        self.settled
            .send(request)
            .map_err(|_| ExecutionError::Refused(CommandFailure::Unavailable))?;
        self.wake.wake();
        Ok(())
    }
}

impl Scheduled for Envelope {
    fn same_cell(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Shared(a), Self::Shared(b)) => a.cell == b.cell,
            (Self::GroupApply(a), Self::GroupApply(b)) => a.group == b.group,
            _ => false,
        }
    }

    fn progress_priority(&self) -> bool {
        match self {
            Self::Shared(request) => request.progress_priority(),
            Self::GroupApply(_) => true,
        }
    }
}

struct RequestQueue<T> {
    receiver: mpsc::Receiver<T>,
    settled: mpsc::Receiver<T>,
    pending: VecDeque<T>,
    capacity: usize,
    progress_streak: usize,
}

impl<T: Scheduled> RequestQueue<T> {
    fn new(receiver: mpsc::Receiver<T>, settled: mpsc::Receiver<T>, capacity: usize) -> Self {
        Self {
            receiver,
            settled,
            pending: VecDeque::new(),
            capacity,
            progress_streak: 0,
        }
    }

    fn next(&mut self, wait: Duration) -> Result<T, mpsc::RecvTimeoutError> {
        // A settlement is the last request of its producer, so it passes no
        // earlier work that it depends on.
        if self.progress_streak < 3 {
            if let Ok(request) = self.settled.try_recv() {
                self.progress_streak += 1;
                return Ok(request);
            }
        }
        if self.pending.is_empty() {
            let request = match self.receiver.try_recv() {
                Ok(request) => request,
                Err(mpsc::TryRecvError::Disconnected) => {
                    return Err(mpsc::RecvTimeoutError::Disconnected)
                }
                Err(mpsc::TryRecvError::Empty) => {
                    if let Ok(request) = self.settled.try_recv() {
                        return Ok(request);
                    }
                    // Both queue producers and callback wakers unpark this
                    // owner. A callback-only wake has no envelope: return to
                    // polling suspended work immediately. The park token
                    // also preserves a wake between try_recv and parking.
                    std::thread::park_timeout(wait);
                    self.receiver.try_recv().map_err(|error| match error {
                        mpsc::TryRecvError::Empty => mpsc::RecvTimeoutError::Timeout,
                        mpsc::TryRecvError::Disconnected => mpsc::RecvTimeoutError::Disconnected,
                    })?
                }
            };
            self.pending.push_back(request);
        }
        // All requests, including this local batch and the executing callback,
        // retain the same worker semaphore permits. Draining does not enlarge
        // admission, and never waits to assemble a batch.
        while self.pending.len() < self.capacity {
            match self.receiver.try_recv() {
                Ok(request) => self.pending.push_back(request),
                Err(_) => break,
            }
        }
        // Short progress work frees committed commands or archive retention.
        // Never pass earlier work for the same cell. After three selections,
        // serve the oldest request so ongoing progress cannot starve callbacks.
        let index = if self.progress_streak < 3 {
            self.pending
                .iter()
                .enumerate()
                .find(|(index, request)| {
                    request.progress_priority()
                        && !self
                            .pending
                            .iter()
                            .take(*index)
                            .any(|earlier| earlier.same_cell(request))
                })
                .map_or(0, |(index, _)| index)
        } else {
            0
        };
        let request = self
            .pending
            .remove(index)
            .ok_or(mpsc::RecvTimeoutError::Disconnected)?;
        self.progress_streak = if request.progress_priority() {
            self.progress_streak.saturating_add(1).min(3)
        } else {
            0
        };
        Ok(request)
    }
}

pub(crate) struct Pool {
    activations: Arc<cell_groups::RpcCache>,
    performance: Arc<Performance>,
    domain: crate::asyncrt::DomainToken,
    senders: Vec<Port>,
    completion_slots: Vec<Arc<CompletionLane>>,
    slots: Vec<Arc<Semaphore>>,
    workers: Vec<crate::asyncrt::TaskHandle<Result<(), ExecutionError>>>,
    stopped: Arc<AtomicBool>,
    retire_parked: Arc<AtomicBool>,
    running: Arc<AtomicUsize>,
    per_worker_capacity: usize,
}

/// Retains only semaphore/counter metadata, never a worker, image or connection.
pub(crate) struct ResourceObserver {
    activations: std::sync::Weak<cell_groups::RpcCache>,
    activation_capacity: usize,
    slots: Vec<Arc<Semaphore>>,
    stopped: Arc<AtomicBool>,
    running: Arc<AtomicUsize>,
    per_worker_capacity: usize,
}

impl ResourceObserver {
    /// Sample only atomics on the read path. Full usage also visits the
    /// activation cache and is reserved for inspection.
    pub(super) fn pressure(&self) -> u8 {
        let reserved: usize = self
            .slots
            .iter()
            .map(|slots| {
                self.per_worker_capacity
                    .saturating_sub(slots.available_permits())
            })
            .sum();
        let busy = reserved.max(self.running.load(Ordering::Relaxed));
        (busy.saturating_mul(64) / self.slots.len().max(1)).min(255) as u8
    }

    pub(crate) fn capture(&self) -> Option<crate::raft::hosting::RaftSqlUsage> {
        let work_capacity = self.slots.len().checked_mul(self.per_worker_capacity)?;
        let work_reservations = self.slots.iter().try_fold(0usize, |sum, slots| {
            sum.checked_add(
                self.per_worker_capacity
                    .checked_sub(slots.available_permits())?,
            )
        })?;
        let running_workers = self.running.load(Ordering::Acquire);
        if running_workers > self.slots.len() {
            return None;
        }
        let (idle_activations, retained_activations, activation_capacity) =
            match self.activations.upgrade() {
                Some(cache) => cache.usage().ok()?,
                None if self.stopped.load(Ordering::Acquire) => (0, 0, self.activation_capacity),
                None => return None,
            };
        Some(crate::raft::hosting::RaftSqlUsage {
            running_workers,
            worker_capacity: self.slots.len(),
            work_reservations,
            work_capacity,
            idle_activations,
            retained_activations,
            activation_capacity,
            queue_closed: self.stopped.load(Ordering::Acquire),
        })
    }
}

struct Running(Arc<AtomicUsize>);

impl Running {
    fn enter(running: Arc<AtomicUsize>) -> Self {
        running.fetch_add(1, Ordering::AcqRel);
        Self(running)
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

enum WorkerReservation {
    Ordinary {
        _permit: tokio::sync::OwnedSemaphorePermit,
    },
    Progress {
        _lane: Arc<tokio::sync::OwnedSemaphorePermit>,
        _queue: tokio::sync::OwnedSemaphorePermit,
    },
    /// The producer that it settles keeps its own admission.
    Settlement,
}

/// One reserved progress lane per SQL owner. Its lease survives every queued
/// or physical user, while a separate one-entry queue permit prevents apply
/// and SQL completion envelopes from occupying ordinary queue capacity. Physical operations
/// still own the independent apply byte/item bank and controller concurrency.
struct CompletionLane {
    slots: Arc<Semaphore>,
    queue: Arc<Semaphore>,
    lease: std::sync::Mutex<std::sync::Weak<tokio::sync::OwnedSemaphorePermit>>,
}

impl CompletionLane {
    fn new() -> Self {
        Self {
            slots: Arc::new(Semaphore::new(1)),
            queue: Arc::new(Semaphore::new(1)),
            lease: std::sync::Mutex::new(std::sync::Weak::new()),
        }
    }

    fn acquire(
        &self,
    ) -> Result<
        (
            Arc<tokio::sync::OwnedSemaphorePermit>,
            tokio::sync::OwnedSemaphorePermit,
        ),
        ExecutionError,
    > {
        let queued = self
            .queue
            .clone()
            .try_acquire_owned()
            .map_err(Self::refusal)?;
        self.hold(queued)
    }

    async fn acquire_queued<T: Send>(
        &self,
        admit_waiter: impl FnOnce() -> Result<T, ExecutionError> + Send,
    ) -> Result<
        (
            Arc<tokio::sync::OwnedSemaphorePermit>,
            tokio::sync::OwnedSemaphorePermit,
        ),
        ExecutionError,
    > {
        let queued = cell_groups::progress::reserve(&self.queue, admit_waiter).await?;
        self.hold(queued)
    }

    fn hold(
        &self,
        queued: tokio::sync::OwnedSemaphorePermit,
    ) -> Result<
        (
            Arc<tokio::sync::OwnedSemaphorePermit>,
            tokio::sync::OwnedSemaphorePermit,
        ),
        ExecutionError,
    > {
        let mut prior = self
            .lease
            .lock()
            .map_err(|_| ExecutionError::Refused(CommandFailure::Unavailable))?;
        let held = match prior.upgrade() {
            Some(held) => held,
            None => {
                let held = Arc::new(
                    self.slots
                        .clone()
                        .try_acquire_owned()
                        .map_err(Self::refusal)?,
                );
                *prior = Arc::downgrade(&held);
                held
            }
        };
        Ok((held, queued))
    }

    fn refusal(error: tokio::sync::TryAcquireError) -> ExecutionError {
        match error {
            tokio::sync::TryAcquireError::Closed => {
                ExecutionError::Refused(CommandFailure::Unavailable)
            }
            tokio::sync::TryAcquireError::NoPermits => {
                ExecutionError::Refused(CommandFailure::Overloaded)
            }
        }
    }

    fn available_permits(&self) -> usize {
        self.slots.available_permits()
    }
}

/// A bounded port into one existing SQL owner. It owns no worker and cannot
/// outlive pool shutdown admission; dynamic initialization uses this same port.
#[derive(Clone)]
pub(crate) struct Worker {
    performance: Arc<Performance>,
    domain: crate::asyncrt::DomainToken,
    sender: Port,
    completion_slots: Arc<CompletionLane>,
    slots: Arc<Semaphore>,
}

impl Pool {
    #[expect(
        clippy::too_many_arguments,
        reason = "the pool fixes its worker shape, admission, apply limits and warm connection bounds at start"
    )]
    pub(in crate::raft::host_sql) fn start(
        domain: crate::asyncrt::DomainToken,
        count: usize,
        queue: usize,
        max_cells: usize,
        performance: Arc<Performance>,
        root_apply_limits: Option<cellule_ltx::apply::ApplyLimits>,
        warm_tracker: Arc<cell_groups::WarmWriterTracker>,
        warm_readers: usize,
    ) -> Result<Self, ExecutionError> {
        let stopped = Arc::new(AtomicBool::new(false));
        let retire_parked = Arc::new(AtomicBool::new(false));
        let running = Arc::new(AtomicUsize::new(0));
        let mut pool = Self {
            activations: cell_groups::RpcCache::new(max_cells),
            performance: performance.clone(),
            domain: domain.clone(),
            senders: vec![],
            completion_slots: vec![],
            slots: vec![],
            workers: vec![],
            stopped: stopped.clone(),
            retire_parked: retire_parked.clone(),
            running: running.clone(),
            per_worker_capacity: queue,
        };
        let detached = cell_groups::Cells::detached_budget(count)?;
        for worker_index in 0..count {
            let detached = detached.clone();
            let capacity = queue
                .checked_add(1)
                .ok_or(ExecutionError::Invalid("SQL queue capacity"))?;
            let (sender, receiver) = mpsc::sync_channel::<Envelope>(capacity);
            let (settled, settlements) = mpsc::channel::<Envelope>();
            let owner = domain.clone();
            let performance = performance.clone();
            let stopped = stopped.clone();
            let retire_parked = retire_parked.clone();
            let running = running.clone();
            let activations = pool.activations.clone();
            let worker_warm_capacity = warm_tracker.worker_capacity(worker_index);
            // Split parked readers as parked writers are split.
            let worker_reader_capacity =
                warm_readers / count + usize::from(worker_index < warm_readers % count);
            let worker_warm_tracker = warm_tracker.clone();
            let wake = Arc::new(WorkerWake(OnceLock::new()));
            let worker_wake = wake.clone();
            let task = domain
                .blocking(move || {
                    // This guard drops after cells/connections finish cleanup,
                    // including errors and callback unwinding. A waiter cannot
                    // retire this physical worker count.
                    let _running = Running::enter(running);
                    worker_wake.0.set(std::thread::current()).map_err(|_| {
                        ExecutionError::Invalid("SQL worker wake already installed")
                    })?;
                    let apply_waker =
                        std::task::Waker::from(Arc::new(ApplyWake(worker_wake.clone())));
                    let mut shared = cell_groups::Cells::new(
                        activations,
                        worker_wake,
                        performance.clone(),
                        root_apply_limits,
                        worker_warm_capacity,
                        worker_reader_capacity,
                        worker_warm_tracker,
                        detached,
                    );
                    // Drop apply owners before cells/connections on unwinding.
                    let mut applying = cell_groups::ApplyTasks::new(apply_waker, max_cells);
                    let mut requests = RequestQueue::new(receiver, settlements, capacity);
                    let result = (|| {
                        loop {
                            applying.poll()?;
                            if stopped.load(Ordering::Acquire) || owner.mono_ms().is_err() {
                                break;
                            }
                            let wait = if shared.poll_suspended(
                                &owner,
                                &stopped,
                                &retire_parked,
                                &performance,
                            )? {
                                // Give queued work its turn before trying the next
                                // ready continuation without the idle tick delay.
                                Duration::ZERO
                            } else {
                                Duration::from_millis(10)
                            };
                            let request = match requests.next(wait) {
                                Ok(request) => request,
                                Err(mpsc::RecvTimeoutError::Timeout) => continue,
                                Err(mpsc::RecvTimeoutError::Disconnected) => break,
                            };
                            match request {
                                Envelope::GroupApply(request) => {
                                    applying.start(
                                        *request,
                                        &owner,
                                        stopped.clone(),
                                        performance.clone(),
                                    )?;
                                }
                                Envelope::Shared(request) => {
                                    shared.execute(
                                        request,
                                        max_cells,
                                        &owner,
                                        &stopped,
                                        &performance,
                                    );
                                }
                            }
                        }
                        Ok(())
                    })();
                    // Join physical apply before retiring callbacks, image
                    // custody or the physical SQL-owner count, even on errors.
                    let applied = applying.join();
                    let closed = shared.close(result.is_err());
                    result.and(applied).and(closed)
                })
                .map_err(|_| ExecutionError::Refused(CommandFailure::Unavailable))?;
            pool.senders.push(Port {
                sender,
                settled,
                wake,
            });
            pool.slots.push(Arc::new(Semaphore::new(queue)));
            pool.completion_slots.push(Arc::new(CompletionLane::new()));
            pool.workers.push(task);
        }
        Ok(pool)
    }

    pub(crate) fn resource_observer(&self) -> ResourceObserver {
        ResourceObserver {
            activations: Arc::downgrade(&self.activations),
            activation_capacity: self.activations.capacity(),
            slots: self.slots.clone(),
            stopped: self.stopped.clone(),
            running: self.running.clone(),
            per_worker_capacity: self.per_worker_capacity,
        }
    }

    pub fn worker(&self, worker: usize) -> Result<Worker, ExecutionError> {
        let sender = self
            .senders
            .get(worker)
            .cloned()
            .ok_or(ExecutionError::Invalid("SQL worker"))?;
        Ok(Worker {
            performance: self.performance.clone(),
            domain: self.domain.clone(),
            sender,
            completion_slots: self.completion_slots[worker].clone(),
            slots: self.slots[worker].clone(),
        })
    }

    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        for slots in &self.slots {
            slots.close();
        }
        for lane in &self.completion_slots {
            lane.slots.close();
            lane.queue.close();
        }
        for port in &self.senders {
            port.wake.wake();
        }
    }

    pub async fn join(&mut self) -> Result<(), ExecutionError> {
        self.stop();
        let mut result = Ok(());
        for worker in self.workers.drain(..) {
            match worker.await {
                Ok(Ok(())) => (),
                Ok(Err(error)) => result = Err(error),
                Err(error) => result = Err(ExecutionError::Storage(anyhow::Error::new(error))),
            }
        }
        result
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq)]
    enum Item {
        Queued(u8),
        Settled(u8),
    }

    impl Scheduled for Item {
        fn same_cell(&self, _: &Self) -> bool {
            false
        }

        fn progress_priority(&self) -> bool {
            false
        }
    }

    fn drain(queue: &mut RequestQueue<Item>) -> Vec<Item> {
        std::iter::from_fn(|| queue.next(Duration::ZERO).ok()).collect()
    }

    #[test]
    fn settlements_pass_queued_work_without_starving_it() {
        use Item::{Queued, Settled};
        let (sender, receiver) = mpsc::sync_channel(2);
        let (settled, settlements) = mpsc::channel();
        let mut queue = RequestQueue::new(receiver, settlements, 2);
        for item in 0..5 {
            settled.send(Settled(item)).unwrap();
        }
        // With nothing else to do, none of them waits for a turn.
        assert_eq!(drain(&mut queue), [0, 1, 2, 3, 4].map(Settled));

        for item in 0..2 {
            sender.send(Queued(item)).unwrap();
        }
        for item in 5..10 {
            settled.send(Settled(item)).unwrap();
        }
        assert_eq!(
            drain(&mut queue),
            [
                Queued(0),
                Settled(5),
                Settled(6),
                Settled(7),
                Queued(1),
                Settled(8),
                Settled(9),
            ]
        );

        drop(queue);
        assert!(settled.send(Settled(10)).is_err(), "its worker is gone");
    }
}
