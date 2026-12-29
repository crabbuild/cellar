// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Admitted invocations run in tasks of their own, so none waits for another's
//! turn or for node maintenance. The controller still owns them: they stop
//! where they are once it closes, and it drops them after the SQL and Raft
//! owners that they use have joined.
use super::*;
use crate::asyncrt::{DomainToken, TaskHandle};
use std::collections::HashMap;
use std::future::Future;
use std::sync::{MutexGuard, PoisonError};
use std::task::Poll;
use tokio::sync::{mpsc, watch};

pub(super) enum Request {
    Command(Box<commands::Request>),
    ReceiptSettlement(Box<binding_settlement::Request>),
    Query(Box<queries::Request>),
    Enrollment(Box<enrollments::Request>),
}

pub(super) enum Completed {
    Command(Box<commands::Completed>),
    ReceiptSettlement(Box<binding_settlement::Unresolved>),
    Enrollment(Box<enrollments::Completed>),
    Settled,
}

impl Completed {
    pub fn group(&self) -> Option<cellule_logic::cell_group::GroupHistory> {
        match self {
            Self::Command(done) => done.invocation.as_ref().and_then(|i| i.unresolved_group()),
            Self::ReceiptSettlement(done) => Some(done.group),
            Self::Enrollment(done) => done.invocation.unresolved_group(),
            Self::Settled => None,
        }
    }

    /// The cell of a native callback refused before its claim could commit.
    /// Its installation is unchanged and still due.
    pub fn refused_callback(&self) -> Option<&cellule_logic::cell_group::CellHistory> {
        match self {
            Self::Command(done) if done.error.as_ref().is_some_and(|error| !error.ambiguous) => {
                done.invocation.as_ref()?.native_callback_cell()
            }
            _ => None,
        }
    }

    pub fn failure(&self) -> Option<CellGroupControllerError> {
        match self {
            Self::Command(done) if done.invocation.as_ref().is_some_and(|i| i.unresolved()) => {
                Some(done.error.clone().map_or(
                    CellGroupControllerError::Invalid("unresolved successful command"),
                    CellGroupControllerError::Command,
                ))
            }
            Self::Enrollment(done) if done.invocation.unresolved() => {
                Some(done.error.clone().map_or(
                    CellGroupControllerError::Invalid("unresolved successful enrollment"),
                    CellGroupControllerError::Enrollment,
                ))
            }
            Self::ReceiptSettlement(done) => Some(done.failure.clone()),
            _ => None,
        }
    }
}

/// What an invocation leaves to the controller. One that panicked fails the
/// node, as a panic in the controller's own turn does.
pub(super) type Report = Result<Completed, CellGroupControllerError>;

pub(super) struct Invocations {
    runtime: CellGroupRuntime,
    sql: CellGroupSqlPool,
    transport: RaftTransport,
    progress: watch::Sender<()>,
    /// An undelivered report holds its invocation's admission, which bounds it.
    reports: mpsc::UnboundedSender<Report>,
    tasks: Arc<Tasks>,
}

impl Invocations {
    pub fn new(
        runtime: CellGroupRuntime,
        sql: CellGroupSqlPool,
        transport: RaftTransport,
        progress: watch::Sender<()>,
    ) -> (Self, mpsc::UnboundedReceiver<Report>) {
        let (reports, receiver) = mpsc::unbounded_channel();
        let owner = Self {
            runtime,
            sql,
            transport,
            progress,
            reports,
            tasks: Arc::default(),
        };
        (owner, receiver)
    }

    fn start(&self, shared: &Arc<Shared>, request: Request) -> Result<(), Request> {
        let owner = shared.clone();
        let (runtime, sql) = (self.runtime.clone(), self.sql.clone());
        let (transport, progress) = (self.transport.clone(), self.progress.subscribe());
        let reports = self.reports.clone();
        self.tasks
            .start(&shared.domain, request, move |request| async move {
                // Tasks already pins this enclosing future. Borrow the large
                // invocation in place so report and catch_unwind don't each
                // move it through the worker stack in debug builds.
                let work = std::pin::pin!(drive(request, runtime, sql, owner, progress, transport));
                if let Some(report) = report(work).await {
                    // The controller keeps its receiver until it joins this task.
                    let _ = reports.send(report);
                }
            })
    }

    /// Stop every invocation where it is, and refuse further ones.
    pub fn close(&self) {
        self.tasks.close();
    }

    /// Drop the stopped invocations.
    pub async fn join(&self) {
        self.tasks.join().await;
    }
}

impl Shared {
    /// Run an admitted request, whose own admission bounds these tasks, or
    /// return it if the controller has closed.
    pub(super) fn start(self: &Arc<Self>, request: Request) -> Result<(), Request> {
        match self.invocations.get().and_then(std::sync::Weak::upgrade) {
            Some(invocations) => invocations.start(self, request),
            None => Err(request),
        }
    }
}

async fn drive(
    request: Request,
    runtime: CellGroupRuntime,
    sql: CellGroupSqlPool,
    shared: Arc<Shared>,
    progress: watch::Receiver<()>,
    transport: RaftTransport,
) -> Completed {
    match request {
        Request::Command(request) => {
            match commands::drive(*request, runtime, sql, shared, progress, transport).await {
                Some(done) => Completed::Command(Box::new(done)),
                None => Completed::Settled,
            }
        }
        Request::ReceiptSettlement(request) => request.drive(runtime, sql, &shared, progress).await,
        Request::Enrollment(request) => Completed::Enrollment(Box::new(
            enrollments::drive(*request, runtime, sql, shared, progress, transport).await,
        )),
        Request::Query(request) => {
            queries::drive(*request, runtime, sql, shared, transport).await;
            Completed::Settled
        }
    }
}

/// Run an invocation to its end. The controller hears only of one that it has
/// to act on.
async fn report(work: impl Future<Output = Completed>) -> Option<Report> {
    match std::panic::AssertUnwindSafe(work).catch_unwind().await {
        Ok(done) => {
            (done.failure().is_some() || done.refused_callback().is_some()).then_some(Ok(done))
        }
        Err(_) => Some(Err(CellGroupControllerError::Runtime(
            RuntimeError::Protocol("admitted invocation panicked".into()),
        ))),
    }
}

/// Tasks that one owner stops together and then joins.
#[derive(Default)]
struct Tasks {
    /// Set under the lock of `running`, so that nothing starts after it.
    closed: AtomicBool,
    running: Mutex<Running>,
}

#[derive(Default)]
struct Running {
    next: u64,
    tasks: HashMap<u64, TaskHandle<()>>,
}

impl Tasks {
    /// Run `work` on `input` in a task of its own. A closed owner or domain
    /// returns the input untouched.
    fn start<T, F>(
        self: &Arc<Self>,
        domain: &DomainToken,
        input: T,
        work: impl FnOnce(T) -> F + Send + 'static,
    ) -> Result<(), T>
    where
        T: Send + 'static,
        F: Future<Output = ()> + Send + 'static,
    {
        // Held until the task is listed, so that it cannot leave the list first.
        let mut running = lock(&self.running);
        if self.closed.load(Ordering::Acquire) {
            return Err(input);
        }
        let id = running.next;
        running.next += 1;
        // A domain that is gone drops the task unpolled, so the input waits
        // where this call can take it back.
        let slot = Arc::new(Mutex::new(Some(input)));
        let (input, owner) = (slot.clone(), self.clone());
        let spawned = domain.spawn_cleanup(async move {
            let input = lock(&input).take();
            if let Some(input) = input {
                let mut work = Box::pin(work(input));
                // The owner joins what this work uses one part after another.
                // No task may start anything new between those joins.
                std::future::poll_fn(|context| {
                    if owner.closed.load(Ordering::Acquire) {
                        return Poll::Pending;
                    }
                    work.as_mut().poll(context)
                })
                .await;
            }
            lock(&owner.running).tasks.remove(&id);
        });
        let Ok(task) = spawned else {
            let input = lock(&slot).take();
            return Err(input.expect("the input of an unpolled task"));
        };
        running.tasks.insert(id, task);
        Ok(())
    }

    fn close(&self) {
        let _running = lock(&self.running);
        self.closed.store(true, Ordering::Release);
    }

    async fn join(&self) {
        let tasks = std::mem::take(&mut lock(&self.running).tasks);
        for task in tasks.values() {
            task.abort();
        }
        for task in tasks.into_values() {
            let _ = task.await;
        }
    }
}

fn lock<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
    value.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
#[path = "invocations_tests.rs"]
mod tests;
