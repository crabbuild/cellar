// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Modified for Cellule.

// This module owns the ambient production primitives which the boundary lint
// prohibits elsewhere.
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

//! The production execution facade for cellule.
//!
//! This module delegates tasks and timers to Tokio and obtains nondeterministic
//! process values from the host. A cfg-gated build can replace this module
//! with another execution backend.
//! Library work enters an instance-owned [`ExecutionDomain`]; the command-line
//! runner can install a single fallback domain with [`set_host_handle`].

use crate::host_services::HostServices;
use rand::{CryptoRng, RngCore};
use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt;
use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::task::{Context, Poll};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

static PROCESS_DOMAIN: OnceLock<Arc<ProductionDomain>> = OnceLock::new();

// Typed so the daemon can acquire its data root once settings name it, long
// after the process domain began serving.
static PROCESS_FILESYSTEM: OnceLock<Arc<cellule_ltx::host::RootedFileSystem>> = OnceLock::new();
static FALLBACK_SERVICES: OnceLock<Arc<HostServices>> = OnceLock::new();
static RUNTIME_SERVICES: OnceLock<Mutex<HashMap<tokio::runtime::Id, Weak<HostServices>>>> =
    OnceLock::new();
static SELECT_STATE: OnceLock<AtomicU64> = OnceLock::new();

/// Caller-owned UTC milliseconds for one execution domain. Sampling must be
/// fast and nonblocking. Negative samples clamp to zero; wall time may move
/// backward. Monotonic timers and operation budgets use a separate host clock.
pub type WallClock = dyn Fn() -> i64 + Send + Sync;

thread_local! {
    static SPAWNS: RefCell<Vec<Spawn>> = const { RefCell::new(Vec::new()) };
    static CURRENT_DOMAIN: RefCell<Option<Arc<ProductionDomain>>> = const { RefCell::new(None) };
    static OWNED_TASK: std::cell::Cell<Option<tokio::task::Id>> = const { std::cell::Cell::new(None) };
}

struct ProductionDomain {
    owner: Arc<ProductionDomainOwner>,
    services: Arc<HostServices>,
    filesystem: Arc<dyn cellule_ltx::FileSystem>,
    next_core_request: AtomicU64,
    next_async_op: AtomicU64,
    process_tag: u64,
    wall_clock: Option<Arc<WallClock>>,
}

impl ProductionDomain {
    fn new(handle: tokio::runtime::Handle) -> Arc<Self> {
        Self::with_services(handle, Arc::new(HostServices::production()))
    }

    fn with_services(handle: tokio::runtime::Handle, services: Arc<HostServices>) -> Arc<Self> {
        Self::with_clock(handle, services, None)
    }

    fn with_clock(
        handle: tokio::runtime::Handle,
        services: Arc<HostServices>,
        wall_clock: Option<Arc<WallClock>>,
    ) -> Arc<Self> {
        Self::with_filesystem(
            handle,
            services,
            wall_clock,
            Arc::new(cellule_ltx::DirectFileSystem),
        )
    }

    fn with_filesystem(
        handle: tokio::runtime::Handle,
        services: Arc<HostServices>,
        wall_clock: Option<Arc<WallClock>>,
        filesystem: Arc<dyn cellule_ltx::FileSystem>,
    ) -> Arc<Self> {
        let owner = Arc::new(ProductionDomainOwner::new(handle));
        let token = DomainToken::new(&owner);
        services.bind_domain(token.clone());
        let domain = Arc::new(Self {
            owner,
            services,
            filesystem,
            next_core_request: AtomicU64::new(1),
            next_async_op: AtomicU64::new(1),
            process_tag: u64::from(std::process::id()),
            wall_clock,
        });
        let _ = domain.owner.domain.set(Arc::downgrade(&domain));
        domain
    }
}

// No lazy initialization: a first call from a thread whose current runtime is
// not the shared one, such as the core's, would bind every later spawn to that
// runtime and silently put effect work back on the lease timer thread.
fn installed_domain() -> Option<Arc<ProductionDomain>> {
    CURRENT_DOMAIN
        .with(|slot| slot.borrow().clone())
        .or_else(|| PROCESS_DOMAIN.get().cloned())
}

fn current_domain() -> Arc<ProductionDomain> {
    installed_domain()
        .expect("enter an ExecutionDomain or call set_host_handle before domain access")
}

struct ProductionDomainOwner {
    handle: tokio::runtime::Handle,
    started_at: Instant,
    domain: OnceLock<Weak<ProductionDomain>>,
    closed: AtomicBool,
    resources_closed: AtomicBool,
    closed_notice: tokio::sync::Notify,
    /// The last application task ended, or cleanup ended with none left.
    tasks_done: tokio::sync::Notify,
    next_task: AtomicU64,
    tasks: Mutex<TrackedTasks>,
}

#[derive(Default)]
struct TrackedTasks {
    by_id: HashMap<u64, TrackedTask>,
    /// Tasks that are not cleanup.
    application: usize,
}

impl TrackedTasks {
    fn insert(&mut self, id: u64, task: TrackedTask) {
        self.application += usize::from(!task.cleanup);
        self.by_id.insert(id, task);
    }

    /// Whether a join may now find what it waits for.
    fn remove(&mut self, id: u64) -> bool {
        if let Some(task) = self.by_id.remove(&id) {
            self.application -= usize::from(!task.cleanup);
        }
        self.application == 0
    }
}

struct TrackedTask {
    abort: Option<tokio::task::AbortHandle>,
    cleanup: bool,
}

impl ProductionDomainOwner {
    fn new(handle: tokio::runtime::Handle) -> Self {
        Self {
            handle,
            started_at: Instant::now(),
            domain: OnceLock::new(),
            closed: AtomicBool::new(false),
            resources_closed: AtomicBool::new(false),
            closed_notice: tokio::sync::Notify::new(),
            tasks_done: tokio::sync::Notify::new(),
            next_task: AtomicU64::new(1),
            tasks: Mutex::default(),
        }
    }

    fn close(&self) {
        // Admission and closure share the same lock. Reservations whose
        // executor submission is still pending attach and cancel their handle
        // after closure; shutdown keeps waiting for their registration.
        let tasks = {
            let tasks = self.tasks.lock().unwrap();
            if self.closed.swap(true, Ordering::AcqRel) {
                return;
            }
            tasks
                .by_id
                .values()
                .filter(|task| !task.cleanup)
                .filter_map(|task| task.abort.clone())
                .collect::<Vec<_>>()
        };
        self.closed_notice.notify_waiters();
        for task in tasks {
            task.abort();
        }
        if let Some(domain) = self.domain.get().and_then(Weak::upgrade) {
            let _scope = DomainScope::enter(domain.clone());
            domain.services.close_resources();
        }
        self.resources_closed.store(true, Ordering::Release);
        self.tasks_done.notify_waiters();
    }

    // Entered roots belong to the caller's task. Wake them through the close
    // notice instead of aborting the surrounding application's task, and join
    // their scoped destructors just as we join spawned work.
    fn register_task(self: &Arc<Self>, cleanup: bool) -> Result<TaskRegistration, DomainClosed> {
        let mut tasks = self.tasks.lock().unwrap();
        if !cleanup && self.closed.load(Ordering::Acquire) {
            return Err(DomainClosed);
        }
        let id = self.next_task.fetch_add(1, Ordering::Relaxed);
        tasks.insert(
            id,
            TrackedTask {
                abort: None,
                cleanup,
            },
        );
        Ok(TaskRegistration {
            owner: Arc::downgrade(self),
            id,
        })
    }

    // Tokio may drop rejected work synchronously (including on an executor
    // that has shut down). Dispatch must never hold the registry mutex: that
    // work's registration destructor removes its reservation from this map.
    fn publish_task(&self, id: u64, abort: tokio::task::AbortHandle, cleanup: bool) {
        let cancel = {
            let mut tasks = self.tasks.lock().unwrap();
            if let Some(task) = tasks.by_id.get_mut(&id) {
                task.abort = Some(abort.clone());
            }
            !cleanup && self.closed.load(Ordering::Acquire)
        };
        if cancel {
            abort.abort();
        }
    }

    fn spawn<T, F>(self: &Arc<Self>, future: F) -> Result<TaskHandle<T>, DomainClosed>
    where
        T: Send + 'static,
        F: Future<Output = T> + Send + 'static,
    {
        self.spawn_inner(&self.handle, future, false)
    }

    // Private cleanup retains its owner and is joined after admission closes.
    fn spawn_inner<T, F>(
        self: &Arc<Self>,
        executor: &tokio::runtime::Handle,
        future: F,
        cleanup: bool,
    ) -> Result<TaskHandle<T>, DomainClosed>
    where
        T: Send + 'static,
        F: Future<Output = T> + Send + 'static,
    {
        let domain = self
            .domain
            .get()
            .and_then(Weak::upgrade)
            .ok_or(DomainClosed)?;
        let registration = match self.register_task(cleanup) {
            Ok(registration) => registration,
            Err(error) => {
                let _scope = DomainScope::enter(domain);
                drop(future);
                return Err(error);
            }
        };
        let id = registration.id;
        let mut future = ScopedFuture::new(domain, future);
        future.skip_when_closed = !cleanup;
        future.is_task = true;
        future.registration = Some(registration);
        let inner = executor.spawn(future);
        self.publish_task(id, inner.abort_handle(), cleanup);
        Ok(TaskHandle {
            inner: TaskInner::Async(inner),
            cancelled: false,
        })
    }

    fn blocking<T, F>(self: &Arc<Self>, operation: F) -> Result<TaskHandle<T>, DomainClosed>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        let domain = self
            .domain
            .get()
            .and_then(Weak::upgrade)
            .ok_or(DomainClosed)?;
        let registration = match self.register_task(false) {
            Ok(registration) => registration,
            Err(error) => {
                let _scope = DomainScope::enter(domain);
                drop(operation);
                return Err(error);
            }
        };
        let id = registration.id;
        let mut work = ScopedBlocking {
            domain,
            operation: Some(operation),
            registration: Some(registration),
        };
        let inner = self.handle.spawn_blocking(move || {
            let _scope = DomainScope::enter(work.domain.clone());
            // Serialize the beginning of work with closure. Work which began
            // first may finish and is joined; a queued operation returns an
            // admission error instead of panicking or running after closure.
            let admitted = {
                let _tasks = work.domain.owner.tasks.lock().unwrap();
                !work.domain.owner.closed.load(Ordering::Acquire)
            };
            if !admitted {
                return Err(DomainClosed);
            }
            Ok(work.operation.take().unwrap()())
        });
        self.publish_task(id, inner.abort_handle(), false);
        Ok(TaskHandle {
            inner: TaskInner::Blocking(inner),
            cancelled: false,
        })
    }
}

struct TaskRegistration {
    owner: Weak<ProductionDomainOwner>,
    id: u64,
}

impl Drop for TaskRegistration {
    fn drop(&mut self) {
        if let Some(owner) = self.owner.upgrade() {
            let done = owner.tasks.lock().unwrap().remove(self.id);
            if done {
                owner.tasks_done.notify_waiters();
            }
        }
    }
}

struct DomainScope(Option<Arc<ProductionDomain>>);

impl DomainScope {
    fn enter(domain: Arc<ProductionDomain>) -> Self {
        Self(CURRENT_DOMAIN.with(|slot| slot.replace(Some(domain))))
    }
}

impl Drop for DomainScope {
    fn drop(&mut self) {
        CURRENT_DOMAIN.with(|slot| slot.replace(self.0.take()));
    }
}

// Only a task submitted with Handle::spawn is known to allow a worker
// handoff. A caller's LocalSet can report a multi-thread runtime while still
// forbidding block_in_place. Keep the task identity, not just a thread flag,
// so nested caller-owned tasks cannot inherit that permission.
struct OwnedTaskScope(Option<tokio::task::Id>);

impl OwnedTaskScope {
    fn enter() -> Self {
        Self(OWNED_TASK.replace(tokio::task::try_id()))
    }
}

impl Drop for OwnedTaskScope {
    fn drop(&mut self) {
        OWNED_TASK.set(self.0);
    }
}

// An executor can reject a blocking closure before its first instruction.
// Its captures and registration must still be destroyed under their owner.
struct ScopedBlocking<F> {
    domain: Arc<ProductionDomain>,
    operation: Option<F>,
    registration: Option<TaskRegistration>,
}

impl<F> Drop for ScopedBlocking<F> {
    fn drop(&mut self) {
        let _scope = DomainScope::enter(self.domain.clone());
        drop(self.operation.take());
        drop(self.registration.take());
    }
}

// Install authority for each poll and for cancellation cleanup, rather than
// tying it to a worker thread or whichever host happens to run there first.
struct ScopedFuture<F> {
    domain: Arc<ProductionDomain>,
    future: Option<Pin<Box<F>>>,
    registration: Option<TaskRegistration>,
    skip_when_closed: bool,
    /// An executor polls this as a task, not as a part of other work.
    is_task: bool,
}

impl<F> ScopedFuture<F> {
    fn new(domain: Arc<ProductionDomain>, future: F) -> Self {
        Self {
            domain,
            future: Some(Box::pin(future)),
            registration: None,
            skip_when_closed: false,
            is_task: false,
        }
    }
}

impl<F: Future> Future for ScopedFuture<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if this.skip_when_closed && this.domain.owner.closed.load(Ordering::Acquire) {
            // A dispatcher still publishing the abort handle will cancel this
            // reservation. Never enter the user's future after admission closes.
            return Poll::Pending;
        }
        if this.is_task && crate::turn_relief::hand_worker_back() {
            // A thread of the executor itself polls this task next.
            context.waker().wake_by_ref();
            return Poll::Pending;
        }
        let _scope = DomainScope::enter(this.domain.clone());
        let _task = this.registration.as_ref().map(|_| OwnedTaskScope::enter());
        this.future.as_mut().unwrap().as_mut().poll(context)
    }
}

impl<F> Drop for ScopedFuture<F> {
    fn drop(&mut self) {
        let _scope = DomainScope::enter(self.domain.clone());
        drop(self.future.take());
        // A join must observe resource cleanup, not only the end of polling.
        drop(self.registration.take());
    }
}

/// Instance-owned scheduling and host services on an application-owned Tokio
/// runtime. This is the execution boundary for library hosts; it does not
/// install process signals, logging, listeners or a process-wide runtime.
///
/// Work scheduled through this domain inherits it across polls, blocking work
/// and cancellation cleanup. Raw `tokio::spawn` does not inherit authority.
/// Routing, gates, abort registrations, TCP/TLS transports, loaded applications,
/// facet records and container infrastructure belong to this owner. Closing
/// releases registries and schedules namespace-specific container cleanup.
/// Retained SDK capabilities reject calls once their owner closes.
/// Closing or dropping the owner refuses new work and cancels its tracked
/// async tasks. Rust blocking work that already started must return itself.
/// This boundary supplies task ownership and forced closure. Use
/// [`crate::sdk::Node`] for production startup, supervision and semantic drain.
pub struct ExecutionDomain {
    inner: Arc<ProductionDomain>,
}

impl ExecutionDomain {
    pub fn new(handle: tokio::runtime::Handle) -> Self {
        Self {
            inner: ProductionDomain::new(handle),
        }
    }

    /// Capture a caller-owned wall clock before any domain work starts.
    /// Child tasks, blocking work and cleanup retain this domain's provider.
    pub fn with_wall_clock(handle: tokio::runtime::Handle, clock: Arc<WallClock>) -> Self {
        Self {
            inner: ProductionDomain::with_clock(
                handle,
                Arc::new(HostServices::production()),
                Some(clock),
            ),
        }
    }

    /// Capture caller-owned durability I/O before any work starts. Tasks,
    /// blocking operations and cancellation cleanup retain the same provider.
    /// The filesystem must preserve exclusive creation, locking, atomic rename
    /// and file/directory sync contracts; unsupported operations fail closed.
    pub fn with_filesystem(
        handle: tokio::runtime::Handle,
        filesystem: Arc<dyn cellule_ltx::FileSystem>,
        wall_clock: Option<Arc<WallClock>>,
    ) -> Self {
        Self {
            inner: ProductionDomain::with_filesystem(
                handle,
                Arc::new(HostServices::production()),
                wall_clock,
                filesystem,
            ),
        }
    }

    pub fn services(&self) -> Arc<HostServices> {
        self.inner.services.clone()
    }

    pub fn is_closed(&self) -> bool {
        self.inner.owner.closed.load(Ordering::Acquire)
    }

    /// Poll host work in this domain, returning authority loss if it closes.
    pub async fn run<F: Future>(&self, future: F) -> Result<F::Output, DomainClosed> {
        run_scoped(self.inner.clone(), future).await
    }

    pub fn spawn<T, F>(&self, future: F) -> Result<TaskHandle<T>, DomainClosed>
    where
        T: Send + 'static,
        F: Future<Output = T> + Send + 'static,
    {
        self.inner.owner.spawn(future)
    }

    /// Schedule domain-owned work on an application-supplied executor.
    ///
    /// This permits a dedicated core executor without moving ordinary effects
    /// and blocking work off this domain's host runtime. Both kinds of work
    /// retain this domain's authority and are joined by `shutdown`. The caller
    /// must keep every supplied executor running until shutdown finishes.
    pub fn spawn_on<T, F>(
        &self,
        executor: &tokio::runtime::Handle,
        future: F,
    ) -> Result<TaskHandle<T>, DomainClosed>
    where
        T: Send + 'static,
        F: Future<Output = T> + Send + 'static,
    {
        self.inner.owner.spawn_inner(executor, future, false)
    }

    pub fn close(&self) {
        self.inner.owner.close();
    }

    pub fn blocking<T, F>(&self, operation: F) -> Result<TaskHandle<T>, DomainClosed>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        self.inner.owner.blocking(operation)
    }

    /// Close and wait for entered work, tasks and container cleanup to release
    /// their resources. Invoke this wait from the surrounding application.
    /// Container reaping is bounded and reports infrastructure failures through
    /// tracing. An already running blocking operation must finish; callers may
    /// bound this wait. This forced closure does not flush outstanding cell writes.
    pub async fn shutdown(&self) {
        self.close();
        loop {
            let done = self.inner.owner.tasks_done.notified();
            tokio::pin!(done);
            done.as_mut().enable();
            if self.inner.owner.resources_closed.load(Ordering::Acquire)
                && self.inner.owner.tasks.lock().unwrap().by_id.is_empty()
            {
                return;
            }
            done.await;
        }
    }
}

impl Drop for ExecutionDomain {
    fn drop(&mut self) {
        self.close();
    }
}

/// A cloneable capability for scheduling work on one execution domain.
#[derive(Clone)]
pub(crate) struct DomainToken {
    inner: Weak<ProductionDomainOwner>,
}

/// The execution domain no longer accepts work.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DomainClosed;

impl fmt::Display for DomainClosed {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("execution domain is closed")
    }
}

impl std::error::Error for DomainClosed {}

impl DomainToken {
    fn new(owner: &Arc<ProductionDomainOwner>) -> Self {
        Self {
            inner: Arc::downgrade(owner),
        }
    }

    fn owner(&self) -> Result<Arc<ProductionDomainOwner>, DomainClosed> {
        self.inner
            .upgrade()
            .filter(|owner| !owner.closed.load(Ordering::Acquire))
            .ok_or(DomainClosed)
    }

    /// Enter the captured owner without granting process-global authority.
    pub(crate) async fn run<F: Future>(&self, future: F) -> Result<F::Output, DomainClosed> {
        let owner = self.owner()?;
        let domain = owner
            .domain
            .get()
            .and_then(Weak::upgrade)
            .ok_or(DomainClosed)?;
        run_scoped(domain, future).await
    }

    pub(crate) fn same_owner(&self, other: &Self) -> bool {
        Weak::ptr_eq(&self.inner, &other.inner)
    }

    pub(crate) fn spawn_cleanup<F>(&self, future: F) -> Result<TaskHandle<()>, DomainClosed>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let owner = self.inner.upgrade().ok_or(DomainClosed)?;
        owner.spawn_inner(&owner.handle, future, true)
    }

    /// Wait for application tasks to finish dropping before infrastructure
    /// cleanup. The public shutdown joins application work and cleanup alike.
    pub(crate) async fn wait_for_work(&self) {
        let Some(owner) = self.inner.upgrade() else {
            return;
        };
        loop {
            let done = owner.tasks_done.notified();
            tokio::pin!(done);
            done.as_mut().enable();
            if owner.tasks.lock().unwrap().application == 0 {
                return;
            }
            done.await;
        }
    }

    pub(crate) fn mono_ms(&self) -> Result<u64, DomainClosed> {
        Ok(self.owner()?.started_at.elapsed().as_millis() as u64)
    }

    pub(crate) fn mono_us(&self) -> Result<u64, DomainClosed> {
        Ok(u64::try_from(self.owner()?.started_at.elapsed().as_micros()).unwrap_or(u64::MAX))
    }

    /// Admit file work through the stream's original owner, even when its
    /// consumer polls from another application runtime.
    pub(crate) fn blocking<T, F>(&self, operation: F) -> Result<TaskHandle<T>, DomainClosed>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        self.owner()?.blocking(operation)
    }

    pub(crate) fn sleep_until(&self, deadline_ms: u64) -> Result<Sleep, DomainClosed> {
        let owner = self.owner()?;
        let now_ms = owner.started_at.elapsed().as_millis() as u64;
        let wait = Duration::from_millis(deadline_ms.saturating_sub(now_ms));
        // Tokio binds a sleep to the current timer driver when it constructs
        // the future. Enter this token's runtime so an ambient runtime cannot
        // capture a timer that belongs to another execution domain.
        let _entered = owner.handle.enter();
        Ok(Box::pin(tokio::time::sleep(wait)))
    }

    #[track_caller]
    pub(crate) fn spawn_detached<T, F>(
        &self,
        _root: impl Into<String>,
        future: F,
    ) -> Result<TaskHandle<T>, DomainClosed>
    where
        T: Send + 'static,
        F: Future<Output = T> + Send + 'static,
    {
        // `spawn` refuses closed owners and drops the rejected future under
        // that owner, so resource destructors retain their original domain.
        let owner = self.inner.upgrade().ok_or(DomainClosed)?;
        owner.spawn(future)
    }
}

/// A normalized task failure, including cancellation and closed admission.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskPanic {
    pub message: String,
}

impl fmt::Display for TaskPanic {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for TaskPanic {}

/// A typed join handle for one production task.
pub struct TaskHandle<T> {
    inner: TaskInner<T>,
    cancelled: bool,
}

enum TaskInner<T> {
    Async(tokio::task::JoinHandle<T>),
    Blocking(tokio::task::JoinHandle<Result<T, DomainClosed>>),
}

impl<T> Unpin for TaskHandle<T> {}

impl<T> TaskHandle<T> {
    /// Available after a failed join; cancellation is distinct from a panic.
    /// This is a cleanup observation, never a mutation outcome proof.
    pub(crate) fn was_cancelled(&self) -> bool {
        self.cancelled
    }

    /// Cancel a host task and release its owned resources at its next poll.
    pub fn abort(&self) {
        match &self.inner {
            TaskInner::Async(inner) => inner.abort(),
            TaskInner::Blocking(inner) => inner.abort(),
        }
    }

    /// Detach the task from its join handle.
    pub fn detach(self) {}
}

impl<T> Future for TaskHandle<T> {
    type Output = Result<T, TaskPanic>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match &mut this.inner {
            TaskInner::Async(inner) => Pin::new(inner).poll(context).map(|result| {
                result.map_err(|error| {
                    this.cancelled = error.is_cancelled();
                    TaskPanic {
                        message: error.to_string(),
                    }
                })
            }),
            TaskInner::Blocking(inner) => Pin::new(inner).poll(context).map(|result| {
                result
                    .map_err(|error| {
                        this.cancelled = error.is_cancelled();
                        TaskPanic {
                            message: error.to_string(),
                        }
                    })?
                    .map_err(|error| TaskPanic {
                        message: error.to_string(),
                    })
            }),
        }
    }
}

#[cfg(test)]
#[path = "domain_task_tests.rs"]
mod task_tests;

/// Install the process runtime handle, exactly once. A second call would
/// otherwise be ignored and leave the first runtime in place.
pub fn set_host_handle(handle: tokio::runtime::Handle) {
    // A cancellation can be registered before this CLI host initializes.
    // Adopt those services rather than switching registries under the caller.
    let services = FALLBACK_SERVICES
        .get_or_init(|| Arc::new(HostServices::production()))
        .clone();
    let filesystem = PROCESS_FILESYSTEM
        .get_or_init(|| {
            Arc::new(cellule_ltx::host::RootedFileSystem::new(Arc::new(
                cellule_ltx::DirectFileSystem,
            )))
        })
        .clone();
    assert!(
        PROCESS_DOMAIN
            .set(ProductionDomain::with_filesystem(
                handle, services, None, filesystem
            ))
            .is_ok(),
        "asyncrt::set_host_handle must run exactly once"
    );
}

/// Sync the daemon's canonical data root and every ancestor up to `/` once,
/// so process-domain stores spelled below it stop syncing there.
pub(crate) fn acquire_process_root(root: &std::path::Path) -> std::io::Result<()> {
    PROCESS_FILESYSTEM
        .get()
        .ok_or_else(|| std::io::Error::other("asyncrt::set_host_handle has not run"))?
        .acquire_root(root)
}

/// Return the Tokio handle for cell execution.
pub fn op_handle() -> tokio::runtime::Handle {
    current_domain().owner.handle.clone()
}

pub fn spawn<T, F>(future: F) -> TaskHandle<T>
where
    T: Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    try_spawn(future).expect("execution domain is closed")
}

/// Refuse new work without panicking when closure races the current poll.
pub fn try_spawn<T, F>(future: F) -> Result<TaskHandle<T>, DomainClosed>
where
    T: Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    current_domain().owner.spawn(future)
}

/// Preserve the owning domain when a host adapter uses a Tokio join handle.
/// Standalone adapters without an installed domain retain their caller runtime.
pub(crate) fn try_spawn_on<T, F>(
    handle: &tokio::runtime::Handle,
    future: F,
) -> Result<tokio::task::JoinHandle<T>, DomainClosed>
where
    T: Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    match installed_domain() {
        Some(domain) => {
            let task = domain.owner.spawn(future)?;
            let TaskInner::Async(inner) = task.inner else {
                unreachable!("async dispatch returns an async task handle");
            };
            Ok(inner)
        }
        None => Ok(handle.spawn(future)),
    }
}

/// Schedule work on a dedicated application-supplied executor from inside the
/// current domain, as [`ExecutionDomain::spawn_on`] does from outside it.
///
/// Unlike [`try_spawn_on`], the work runs on `executor`, not on the domain's
/// host runtime. The domain still owns it and joins it at shutdown, so the
/// executor must keep running until that shutdown finishes. Standalone callers
/// without an installed domain run the work directly on `executor`.
pub(crate) fn try_spawn_on_executor<T, F>(
    executor: &tokio::runtime::Handle,
    future: F,
) -> Result<TaskHandle<T>, DomainClosed>
where
    T: Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    match installed_domain() {
        Some(domain) => domain.owner.spawn_inner(executor, future, false),
        None => Ok(TaskHandle {
            inner: TaskInner::Async(executor.spawn(future)),
            cancelled: false,
        }),
    }
}

pub fn blocking<T, F>(operation: F) -> TaskHandle<T>
where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
{
    try_blocking(operation).expect("execution domain is closed")
}

/// Admit blocking work without panicking when cancellation closes its owner.
pub fn try_blocking<T, F>(operation: F) -> Result<TaskHandle<T>, DomainClosed>
where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
{
    current_domain().owner.blocking(operation)
}

/// Run a borrowed synchronous turn without monopolizing a Tokio worker.
///
/// The turn stays on this thread, inside its original domain and task lifetime.
/// Tokio transfers the async worker to a replacement so independent timers,
/// replies and lease renewals can progress during SQLite or application work.
/// This does not detach work, make it cancellable, or extend its deadline.
///
/// Current-thread executors have no replacement worker; caller-owned futures
/// may run inside a LocalSet that prohibits handoff. Preserve their inline
/// contract. Concurrent timer progress requires a domain-owned task on a
/// multi-thread executor (even with one async worker).
pub(crate) fn blocking_region<T>(operation: impl FnOnce() -> T) -> T {
    match handoff_executor() {
        Some(_) => tokio::task::block_in_place(operation),
        None => operation(),
    }
}

/// Run a borrowed synchronous turn that usually ends at once.
///
/// This gives the same guarantees as [`blocking_region`], but the replacement
/// takes the worker over only when the turn lasts for some milliseconds. Waking
/// it for every turn costs more than most turns do.
pub(crate) fn turn_region<T>(turn: impl FnOnce() -> T) -> T {
    match handoff_executor() {
        Some(executor) => crate::turn_relief::run(&executor, turn),
        None => turn(),
    }
}

/// The executor of the current task if another of its threads can take over.
fn handoff_executor() -> Option<tokio::runtime::Handle> {
    let owned_task = OWNED_TASK.get();
    if owned_task.is_none() || owned_task != tokio::task::try_id() {
        return None;
    }
    let executor = tokio::runtime::Handle::try_current().ok()?;
    let flavor = executor.runtime_flavor();
    (flavor == tokio::runtime::RuntimeFlavor::MultiThread).then_some(executor)
}

pub fn block_on<F>(future: F) -> F::Output
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let domain = current_domain();
    domain
        .owner
        .handle
        .block_on(ScopedFuture::new(domain.clone(), future))
}

/// Return the local filesystem for the process.
pub fn fs() -> Arc<dyn cellule_ltx::FileSystem> {
    current_domain().filesystem.clone()
}

/// Return the maximum component length for the filesystem at `path`.
pub fn filesystem_name_max(path: &std::path::Path) -> std::io::Result<Option<i64>> {
    let directory = std::fs::File::open(path)?;
    nix::unistd::fpathconf(&directory, nix::unistd::PathconfVar::NAME_MAX).map_err(Into::into)
}

pub fn wall_ms() -> i64 {
    if let Some(sample) =
        installed_domain().and_then(|domain| domain.wall_clock.as_ref().map(|clock| clock()))
    {
        return sample.max(0);
    }
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

// Copy the time origin while the installed owner is borrowed. A clock
// reading never needs to retain the domain or modify its shared Arc count.
fn monotonic_origin() -> Instant {
    CURRENT_DOMAIN.with(|slot| {
        let current = slot.borrow();
        current
            .as_ref()
            .or_else(|| PROCESS_DOMAIN.get())
            .expect("enter an ExecutionDomain or call set_host_handle before domain access")
            .owner
            .started_at
    })
}

pub fn mono_ms() -> u64 {
    monotonic_origin().elapsed().as_millis() as u64
}

/// Return monotonic process time in microseconds for timing instrumentation.
pub fn mono_us() -> u64 {
    monotonic_origin().elapsed().as_micros() as u64
}

/// The domain's monotonic instant for existing host job timing fields.
pub fn instant() -> Instant {
    let started_at = monotonic_origin();
    started_at + started_at.elapsed()
}

pub fn rng(consumer: &'static str) -> rng::Stream {
    let _ = consumer;
    rng::Stream::production()
}

fn mix_select(mut value: u64) -> u64 {
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

/// Return the first branch index for one unbiased select poll.
pub fn select_start(branches: u32) -> u32 {
    debug_assert!(branches > 0);
    // A select can run before the process installs its Tokio handle. Keep its
    // process-wide state separate, so branch ordering cannot capture a
    // short-lived runtime that another operation later tries to use.
    let state = SELECT_STATE
        .get_or_init(|| AtomicU64::new(rand::rngs::OsRng.next_u64()))
        .fetch_add(0x9e37_79b9_7f4a_7c15, Ordering::Relaxed)
        .wrapping_add(0x9e37_79b9_7f4a_7c15);
    (mix_select(state) % u64::from(branches)) as u32
}

pub fn process_tag() -> u64 {
    current_domain().process_tag
}

pub fn next_core_request() -> u64 {
    current_domain()
        .next_core_request
        .fetch_add(1, Ordering::Relaxed)
}

pub fn services() -> Arc<HostServices> {
    installed_domain()
        .map(|domain| domain.services.clone())
        .unwrap_or_else(|| {
            FALLBACK_SERVICES
                .get_or_init(|| Arc::new(HostServices::production()))
                .clone()
        })
}

/// Return services bound to the current runtime without installing a process domain.
pub(crate) fn runtime_services() -> Arc<HostServices> {
    if let Some(domain) = installed_domain() {
        return domain.services.clone();
    }
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return services();
    };
    let mut runtimes = RUNTIME_SERVICES
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap();
    // The map owns each runtime ID even after its weak service expires. A
    // caller can also retain a service after its runtime anchor closes, which
    // leaves a live Arc with a dead owner token. Prune both states before an ID
    // can resolve to services from an earlier runtime.
    runtimes.retain(|_, services| {
        services.upgrade().is_some_and(|services| {
            services
                .domain_token()
                .is_some_and(|domain| domain.mono_ms().is_ok())
        })
    });
    if let Some(services) = runtimes.get(&handle.id()).and_then(Weak::upgrade) {
        return services;
    }
    let domain = ProductionDomain::new(handle.clone());
    let services = domain.services.clone();
    let anchor_services = services.clone();
    let anchor_owner = domain;
    handle.spawn(async move {
        std::future::pending::<()>().await;
        drop((anchor_services, anchor_owner));
    });
    runtimes.insert(handle.id(), Arc::downgrade(&services));
    services
}

pub type Sleep = Pin<Box<dyn Future<Output = ()> + Send>>;

pub fn sleep_until(deadline_ms: u64) -> Sleep {
    match DomainToken::new(&current_domain().owner).sleep_until(deadline_ms) {
        Ok(sleep) => sleep,
        // Closure can race an owned task's current poll. Park until its
        // pending abort or the entered root's close notice delivers
        // cancellation, preserving cleanup in the originating domain.
        Err(DomainClosed) => Box::pin(std::future::pending()),
    }
}

pub fn sleep(duration: Duration) -> Sleep {
    sleep_until(mono_ms().saturating_add(duration.as_millis() as u64))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Elapsed;

impl fmt::Display for Elapsed {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("deadline elapsed")
    }
}

impl std::error::Error for Elapsed {}

pub async fn timeout_at<F>(deadline_ms: u64, future: F) -> Result<F::Output, Elapsed>
where
    F: Future,
{
    let mut future = Box::pin(future);
    let mut deadline = sleep_until(deadline_ms);
    poll_fn(move |context| {
        if let Poll::Ready(output) = future.as_mut().poll(context) {
            return Poll::Ready(Ok(output));
        }
        if mono_ms() >= deadline_ms {
            return Poll::Ready(Err(Elapsed));
        }
        if deadline.as_mut().poll(context).is_ready() {
            return Poll::Ready(Err(Elapsed));
        }
        Poll::Pending
    })
    .await
}

pub async fn timeout<F>(duration: Duration, future: F) -> Result<F::Output, Elapsed>
where
    F: Future,
{
    timeout_at(
        mono_ms().saturating_add(duration.as_millis() as u64),
        future,
    )
    .await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MissedTickBehavior {
    Burst,
    Delay,
    Skip,
}

pub struct Interval {
    next_ms: u64,
    period_ms: u64,
    behavior: MissedTickBehavior,
}

impl Interval {
    pub fn set_missed_tick_behavior(&mut self, behavior: MissedTickBehavior) {
        self.behavior = behavior;
    }

    pub async fn tick(&mut self) {
        sleep_until(self.next_ms).await;
        let now = mono_ms();
        self.next_ms = match self.behavior {
            MissedTickBehavior::Burst => self.next_ms.saturating_add(self.period_ms),
            MissedTickBehavior::Delay => now.saturating_add(self.period_ms),
            MissedTickBehavior::Skip => {
                let missed = now.saturating_sub(self.next_ms) / self.period_ms.max(1);
                self.next_ms
                    .saturating_add(missed.saturating_add(1).saturating_mul(self.period_ms))
            }
        };
    }
}

pub fn interval(period: Duration) -> Interval {
    Interval {
        next_ms: mono_ms(),
        period_ms: period.as_millis().max(1) as u64,
        behavior: MissedTickBehavior::Burst,
    }
}

pub fn interval_at(start_ms: u64, period: Duration) -> Interval {
    Interval {
        next_ms: start_ms,
        period_ms: period.as_millis().max(1) as u64,
        behavior: MissedTickBehavior::Burst,
    }
}

/// The output of one asynchronous JavaScript operation.
pub enum OpOut {
    Str(String),
    Bytes(Vec<u8>),
}

impl From<String> for OpOut {
    fn from(value: String) -> Self {
        Self::Str(value)
    }
}

impl From<Vec<u8>> for OpOut {
    fn from(value: Vec<u8>) -> Self {
        Self::Bytes(value)
    }
}

pub type OpFuture = Pin<Box<dyn Future<Output = Result<OpOut, String>> + Send>>;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum OpLifetime {
    Handler,
    IoContext,
    Unrefed,
}

/// One enqueued operation, waiting for a driver to take it.
struct Spawn {
    id: u64,
    future: OpFuture,
    lifetime: OpLifetime,
    /// The `IoContext` of the continuation that enqueued it, when the op layer
    /// could read one. `None` for work with no event behind it, which the
    /// running turn owns as it always has.
    owner: Option<u64>,
}

fn enqueue_with_lifetime<T: Into<OpOut>>(
    future: impl Future<Output = Result<T, String>> + Send + 'static,
    lifetime: OpLifetime,
) -> u64 {
    let id = current_domain()
        .next_async_op
        .fetch_add(1, Ordering::Relaxed);
    let future: OpFuture = Box::pin(async move { future.await.map(Into::into) });
    SPAWNS.with(|spawns| {
        spawns.borrow_mut().push(Spawn {
            id,
            future,
            lifetime,
            owner: None,
        })
    });
    id
}

/// How many operations wait for the driver to take them.
///
/// The op layer reads this before and after one JavaScript op call, so it can
/// name the event that enqueued an operation without paying for that lookup on
/// every call that enqueues nothing.
pub fn spawn_count() -> usize {
    SPAWNS.with(|spawns| spawns.borrow().len())
}

/// Name the event that enqueued every operation added since `from`.
///
/// An operation belongs to its continuation's driver (its origin unless a
/// critical section installs another driver), not necessarily the running
/// turn: an event can poll a foreign continuation during another event's
/// checkpoint. Without this the running turn adopts the operation and cancels
/// it when it retires, and the event that is really waiting never settles.
pub fn attribute_spawns(from: usize, owner: u64) {
    SPAWNS.with(|spawns| {
        for spawn in spawns.borrow_mut().iter_mut().skip(from) {
            // A native callback can invoke JS that enqueues under a nested
            // continuation context. Its inner wrapper already named the
            // driver; the outer wrapper must not overwrite that attribution.
            spawn.owner.get_or_insert(owner);
        }
    });
}

/// Register an asynchronous operation. The request driver polls the operation.
pub fn enqueue<T: Into<OpOut>>(
    future: impl Future<Output = Result<T, String>> + Send + 'static,
) -> u64 {
    enqueue_with_lifetime(future, OpLifetime::Handler)
}

/// Register an operation that keeps its `IoContext` alive after the handler ends.
#[allow(dead_code)]
pub(crate) fn enqueue_io_context<T: Into<OpOut>>(
    future: impl Future<Output = Result<T, String>> + Send + 'static,
) -> u64 {
    enqueue_with_lifetime(future, OpLifetime::IoContext)
}

/// Register an operation that runs with its event but cannot keep it alive.
///
/// A listener needs turns while the handler or `waitUntil` work is live, but
/// an idle listener is not pending application work. The request driver drops
/// this operation when no referenced work remains.
#[allow(dead_code)]
pub(crate) fn enqueue_unrefed<T: Into<OpOut>>(
    future: impl Future<Output = Result<T, String>> + Send + 'static,
) -> u64 {
    enqueue_with_lifetime(future, OpLifetime::Unrefed)
}

pub fn drain_spawns() -> Vec<(u64, OpFuture, OpLifetime, Option<u64>)> {
    SPAWNS.with(|spawns| {
        spawns
            .borrow_mut()
            .drain(..)
            .map(|spawn| (spawn.id, spawn.future, spawn.lifetime, spawn.owner))
            .collect()
    })
}

pub use crate::__cellule_domain_select as select;
pub use crate::__cellule_domain_select_biased as select_biased;

pub mod rng {
    use super::*;

    /// A random stream for one production consumer.
    pub struct Stream {
        _private: (),
    }

    impl Stream {
        pub(super) fn production() -> Self {
            Self { _private: () }
        }
    }

    impl RngCore for Stream {
        fn next_u32(&mut self) -> u32 {
            rand::rngs::OsRng.next_u32()
        }

        fn next_u64(&mut self) -> u64 {
            rand::rngs::OsRng.next_u64()
        }

        fn fill_bytes(&mut self, destination: &mut [u8]) {
            rand::rngs::OsRng.fill_bytes(destination);
        }

        fn try_fill_bytes(&mut self, destination: &mut [u8]) -> Result<(), rand::Error> {
            self.fill_bytes(destination);
            Ok(())
        }
    }

    impl CryptoRng for Stream {}
}

/// The CLI invokes this outside any entered root before exiting its process.
pub(crate) async fn shutdown_process_domain() {
    if let Some(inner) = PROCESS_DOMAIN.get() {
        ExecutionDomain {
            inner: inner.clone(),
        }
        .shutdown()
        .await;
    }
}

/// A CLI root on its dedicated core thread must wake and drop on process closure.
pub(crate) async fn run_in_process_domain<F: Future>(future: F) -> Result<F::Output, DomainClosed> {
    let domain = PROCESS_DOMAIN.get().cloned().ok_or(DomainClosed)?;
    run_scoped(domain, future).await
}

async fn run_scoped<F: Future>(
    domain: Arc<ProductionDomain>,
    future: F,
) -> Result<F::Output, DomainClosed> {
    let mut scoped = ScopedFuture::new(domain.clone(), future);
    scoped.registration = Some(domain.owner.register_task(false)?);
    let mut future = Box::pin(scoped);
    let mut closed = Box::pin(domain.owner.closed_notice.notified());
    poll_fn(|context| {
        if domain.owner.closed.load(Ordering::Acquire) || closed.as_mut().poll(context).is_ready() {
            Poll::Ready(Err(DomainClosed))
        } else {
            future.as_mut().poll(context).map(Ok)
        }
    })
    .await
}
