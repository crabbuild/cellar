// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Detached child writers owned by one parent command's SQL worker.

use super::{CommandFrame, CURRENT_COMMAND};
use crate::application::{
    consensus::{native_work, CommandFailure},
    rpc::{Lease, LeaseRevocation},
    storage::RaftStorageAuthority,
    HandlerFuture,
};
use crate::storage::raft_facets::{self, Checkpoint, FactoryStartup, PendingEdit};
use anyhow::{ensure, Result};
use rusqlite::Connection;
use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
    sync::{Arc, Weak},
    task::{Context, Poll},
    time::Duration,
};

const MAX_DEPTH: usize = 3;

pub(super) struct Child {
    owner: Weak<()>,
    path: Vec<String>,
    generation: u64,
    resources: Arc<crate::application::storage::Resources>,
    connection: RefCell<Option<Connection>>,
    edit: RefCell<Option<PendingEdit>>,
    work: RefCell<VecDeque<HandlerFuture<()>>>,
    running: Cell<usize>,
}

thread_local! {
    static POLLING: RefCell<Option<Rc<Child>>> = const { RefCell::new(None) };
}

struct Restore(Option<Rc<Child>>);

impl Drop for Restore {
    fn drop(&mut self) {
        POLLING.with(|slot| *slot.borrow_mut() = self.0.take());
    }
}

pub(crate) fn polling() -> bool {
    POLLING.with(|slot| slot.borrow().is_some())
}

pub(crate) fn root_access() -> Result<()> {
    ensure!(
        frame()?.facet_savepoints.get() == 0,
        CommandFailure::UnsupportedCapability
    );
    Ok(())
}

pub(crate) fn available(authority: &RaftStorageAuthority) -> Result<()> {
    admitted(authority).map(drop)
}

pub(crate) fn retain_lease(lease: &Lease) -> Result<()> {
    ensure!(!lease.is_closed(), CommandFailure::Unavailable);
    let frame = frame()?;
    let mut leases = frame.facet_leases.borrow_mut();
    leases.retain(LeaseRevocation::is_live);
    if leases.iter().any(|held| held.owns(lease)) {
        return Ok(());
    }
    ensure!(
        leases.len() < raft_facets::CHILDREN,
        CommandFailure::Overloaded
    );
    leases.push(lease.control().revoke_on_drop());
    Ok(())
}

pub(crate) fn result_limit(authority: &RaftStorageAuthority) -> Result<usize> {
    let frame = admitted(authority)?;
    Ok(frame
        .dispatch
        .get()
        .ok_or(CommandFailure::Unavailable)?
        .result_limit)
}

/// The parent's original dispatch deadline, in the domain's monotonic ms.
/// A child inherits it; reading it grants no dispatch permit.
pub(crate) fn deadline(authority: &RaftStorageAuthority) -> Result<u64> {
    let frame = admitted(authority)?;
    Ok(frame
        .dispatch
        .get()
        .ok_or(CommandFailure::Unavailable)?
        .deadline)
}

pub(crate) fn remaining_timeout(authority: &RaftStorageAuthority) -> Result<Duration> {
    let frame = admitted(authority)?;
    let dispatch = frame.dispatch.get().ok_or(CommandFailure::Unavailable)?;
    let remaining = dispatch.deadline.saturating_sub(dispatch.domain.mono_ms()?);
    Ok(Duration::from_millis(remaining))
}

impl Child {
    fn live(&self) -> bool {
        self.owner.strong_count() != 0
    }
}

pub(super) fn has_live_children(frame: &CommandFrame) -> bool {
    frame.facet_savepoints.get() != 0 || frame.children.borrow().iter().any(|child| child.live())
}

pub(crate) fn sync(authority: &RaftStorageAuthority) -> HandlerFuture<()> {
    // Request the proof when the child actually awaits sync. A dropped or
    // never-polled future publishes nothing.
    let authority = authority.clone();
    Box::pin(async move {
        let receive = request_checkpoint(&authority)?;
        receive
            .await
            .map_err(|_| anyhow::anyhow!("facet checkpoint owner stopped"))?
            .map_err(anyhow::Error::msg)
    })
}

fn request_checkpoint(
    authority: &RaftStorageAuthority,
) -> Result<tokio::sync::oneshot::Receiver<Result<(), String>>> {
    let frame = admitted(authority)?;
    let child = active().ok_or(CommandFailure::Unavailable)?;
    let work = frame.work.borrow();
    ensure!(
        work.limit != 0 && work.active == 0 && work.checkpoint.is_none(),
        CommandFailure::UnsupportedCapability
    );
    drop(work);
    ensure!(
        frame.storage.get().is_some_and(|root| root.raft_can_park()),
        CommandFailure::UnsupportedCapability
    );
    frame.cursors.publishable()?;
    let children = frame.children.borrow();
    ensure!(
        children.len() == frame.facet_savepoints.get()
            && children.last().is_some_and(|leaf| Rc::ptr_eq(leaf, &child))
            && children.iter().all(|child| child.resources.raft_can_park()
                && child.running.get() == 0
                && child.work.borrow().is_empty()),
        CommandFailure::UnsupportedCapability
    );
    drop(children);
    let db = child.connection.try_borrow()?;
    ensure!(
        db.as_ref().is_some_and(|db| !db.is_autocommit()),
        CommandFailure::Unavailable
    );
    let parent = frame.connection()?;
    // A clean root can be suspended by dropping its empty transaction. The
    // child-only image then commits from that exact durable base. A dirty
    // root would require replaying an arbitrary private writer after capture.
    ensure!(
        super::command_marker(&parent)? == frame.continuation_base.get()
            && super::without_application_temps(&parent)?,
        CommandFailure::UnsupportedCapability
    );
    let db = db.as_ref().ok_or(CommandFailure::Unavailable)?;
    let minimum = frame
        .dispatch
        .get()
        .ok_or(CommandFailure::Unavailable)?
        .minimum;
    let image = child
        .edit
        .borrow()
        .as_ref()
        .ok_or(CommandFailure::Unavailable)?
        .checkpoint(db, minimum)
        .inspect_err(|error| {
            if !matches!(
                error.downcast_ref::<CommandFailure>(),
                Some(CommandFailure::UnsupportedCapability)
            ) || db.is_autocommit()
            {
                super::poison(format!("facet checkpoint snapshot failed: {error}"));
            }
        })?;
    let (send, receive) = tokio::sync::oneshot::channel();
    *frame.facet_checkpoint.borrow_mut() = Some(image);
    frame.work.borrow_mut().checkpoint = Some(send);
    frame.s3_read_base.borrow_mut().take();
    Ok(receive)
}

pub(super) fn suspend_for_checkpoint(frame: &CommandFrame, checkpoint: &Checkpoint) -> Result<()> {
    let connection = frame.connection()?;
    ensure!(
        frame.facet_savepoints.get() != 0
            && frame.children.borrow().len() == frame.facet_savepoints.get()
            && super::command_marker(&connection)? == frame.continuation_base.get(),
        CommandFailure::UnsupportedCapability
    );
    transaction(&connection, "ROLLBACK; BEGIN IMMEDIATE")?;
    checkpoint.apply(&connection)
}

pub(super) fn resume_after_checkpoint(
    frame: &CommandFrame,
    db: &Connection,
    checkpoint: Checkpoint,
) -> Result<()> {
    let children = frame.children.borrow();
    ensure!(
        children.len() == frame.facet_savepoints.get(),
        CommandFailure::CorruptState
    );
    let child = children.last().ok_or(CommandFailure::CorruptState)?;
    let connection = child.connection.try_borrow()?;
    child
        .edit
        .borrow_mut()
        .as_mut()
        .ok_or(CommandFailure::CorruptState)?
        .adopt_checkpoint(
            connection.as_ref().ok_or(CommandFailure::CorruptState)?,
            checkpoint,
        )?;
    for depth in 0..children.len() {
        transaction(db, &format!("SAVEPOINT cellule_facet_call_{depth}"))?;
    }
    Ok(())
}

fn frame() -> Result<Rc<CommandFrame>> {
    CURRENT_COMMAND.with(|slot| {
        slot.borrow()
            .clone()
            .ok_or(CommandFailure::Unavailable.into())
    })
}

fn admitted(authority: &RaftStorageAuthority) -> Result<Rc<CommandFrame>> {
    super::require_storage(authority, true)?;
    let frame = frame()?;
    let dispatch = frame
        .dispatch
        .get()
        .ok_or(CommandFailure::UnsupportedCapability)?;
    ensure!(
        dispatch.fence.continuation_current(),
        CommandFailure::Unavailable
    );
    ensure!(
        dispatch.domain.mono_ms()? < dispatch.deadline,
        crate::raft::hosting::RuntimeError::DeadlineExceeded
    );
    Ok(frame)
}

pub(crate) fn generation(authority: &RaftStorageAuthority, path: &[&str]) -> Result<Option<u64>> {
    let frame = admitted(authority)?;
    let connection = frame.connection()?;
    raft_facets::generation(&connection, path)
}

pub(crate) fn enroll(
    authority: &RaftStorageAuthority,
    path: &[&str],
    startup: &FactoryStartup,
    binding: &[u8; 32],
) -> Result<u64> {
    let frame = admitted(authority)?;
    let connection = frame.connection()?;
    raft_facets::bind_factory(&connection, path, startup, binding)
}

pub(crate) fn alarm_path(authority: &RaftStorageAuthority, generation: u64) -> Result<Vec<String>> {
    let frame = admitted(authority)?;
    let connection = frame.connection()?;
    raft_facets::path_for_generation(&connection, generation)
}

pub(crate) fn startup(
    authority: &RaftStorageAuthority,
    path: &[&str],
    generation: u64,
) -> Result<(FactoryStartup, [u8; 32])> {
    let frame = admitted(authority)?;
    let connection = frame.connection()?;
    raft_facets::read_startup(&connection, path, generation)
}

pub(crate) fn alarm_diagnostics(
    authority: &RaftStorageAuthority,
    hide_active: bool,
) -> Result<Option<crate::application::storage::AlarmDiagnostics>> {
    let frame = admitted(authority)?;
    let child = active().ok_or(CommandFailure::Unavailable)?;
    let edit = super::super::as_framework_sql(|| with(raft_facets::alarm_edit))
        .ok_or(CommandFailure::Unavailable)??;
    if let Some(due) = edit {
        return Ok(
            due.map(|due_ms| crate::application::storage::AlarmDiagnostics {
                due_ms,
                attempts: Some(0),
                retry: 0,
                counted_retry: 0,
                claimed: Some(false),
            }),
        );
    }
    let parent = frame.connection()?;
    let alarm =
        super::super::as_framework_sql(|| native_work::facet_alarm(&parent, child.generation))?;
    Ok(alarm.and_then(|(alarm, value)| {
        (!hide_active || frame.facet_alarm.get() != Some((child.generation, alarm)))
            .then_some(value)
    }))
}

pub(crate) fn set_alarm(authority: &RaftStorageAuthority, due: Option<i64>) -> Result<()> {
    let frame = admitted(authority)?;
    ensure!(
        frame.storage.get().is_some_and(|root| root
            .durable_callbacks
            .load(std::sync::atomic::Ordering::Acquire)),
        CommandFailure::UnsupportedCapability
    );
    super::super::with_application_storage_write(super::super::RAFT_FACET_STORAGE_SCOPE, |db| {
        super::super::as_framework_sql(|| raft_facets::stage_alarm(db, due))
    })
}

pub(crate) fn upgrade(
    authority: &RaftStorageAuthority,
    path: &[&str],
    expected: (&str, &[u8], &[u8; 32]),
    replacement: (&str, &[u8], &[u8; 32]),
) -> Result<()> {
    let frame = idle_subtree(authority, path)?;
    let connection = frame.connection()?;
    raft_facets::upgrade(&connection, path, expected, replacement)
}

pub(crate) fn delete(authority: &RaftStorageAuthority, path: &[&str]) -> Result<()> {
    let frame = idle_subtree(authority, path)?;
    let connection = frame.connection()?;
    raft_facets::delete(&connection, path).map(drop)
}

fn idle_subtree(authority: &RaftStorageAuthority, path: &[&str]) -> Result<Rc<CommandFrame>> {
    let frame = admitted(authority)?;
    writable()?;
    ensure!(
        !frame.children.borrow().iter().any(|child| {
            child.live()
                && child.path.len() >= path.len()
                && child
                    .path
                    .iter()
                    .zip(path)
                    .all(|(part, prefix)| part.as_str() == *prefix)
        }),
        CommandFailure::Unavailable
    );
    Ok(frame)
}

pub(crate) struct Savepoint {
    invocation: Arc<()>,
    depth: usize,
    closed: bool,
}

pub(crate) fn savepoint(authority: &RaftStorageAuthority) -> Result<Savepoint> {
    let frame = admitted(authority)?;
    writable()?;
    let mut children = frame.children.borrow_mut();
    children.retain(|child| child.live());
    let depth = children.len();
    ensure!(
        frame.facet_savepoints.get() == depth && authority.facet == (depth != 0),
        CommandFailure::Overloaded
    );
    let name = format!("cellule_facet_call_{depth}");
    let connection = frame.connection()?;
    transaction(&connection, &format!("SAVEPOINT {name}"))?;
    frame.facet_savepoints.set(depth + 1);
    Ok(Savepoint {
        invocation: frame.invocation.clone(),
        depth,
        closed: false,
    })
}

fn transaction(connection: &Connection, statement: &str) -> Result<()> {
    Ok(crate::storage::as_framework_sql(|| {
        crate::storage::as_storage_transaction(|| connection.execute_batch(statement))
    })?)
}

impl Savepoint {
    pub(crate) fn close(mut self, rollback: bool) -> Result<()> {
        let result = self.close_inner(rollback);
        self.closed = true;
        result
    }

    fn close_inner(&self, rollback: bool) -> Result<()> {
        let frame = frame()?;
        ensure!(
            Arc::ptr_eq(&frame.invocation, &self.invocation),
            CommandFailure::Unavailable
        );
        let connection = frame.connection()?;
        let depth = self.depth;
        if frame.facet_savepoints.get() != depth + 1 {
            super::poison("facet invocations ended out of order".into());
            return Err(CommandFailure::CorruptState.into());
        }
        let name = format!("cellule_facet_call_{depth}");
        let statement = if rollback {
            format!("ROLLBACK TO {name}; RELEASE {name}")
        } else {
            format!("RELEASE {name}")
        };
        transaction(&connection, &statement).inspect_err(|_| {
            super::poison("facet invocation could not close its parent savepoint".into());
        })?;
        frame.facet_savepoints.set(depth);
        Ok(())
    }
}

impl Drop for Savepoint {
    fn drop(&mut self) {
        if !self.closed {
            // The SQL owner rolls back the entire command when it drops a
            // suspended future outside an installed turn.
            let _ = self.close_inner(true);
        }
    }
}

pub(crate) fn bind_child(
    parent: &RaftStorageAuthority,
    resources: Arc<crate::application::storage::Resources>,
) -> Result<RaftStorageAuthority> {
    let frame = admitted(parent)?;
    Ok(RaftStorageAuthority {
        resources,
        invocation: Some(frame.invocation.clone()),
        facet: true,
    })
}

pub(crate) struct Permit(Arc<()>);

impl Drop for Permit {
    fn drop(&mut self) {
        if let Ok(frame) = frame() {
            let owner = Arc::downgrade(&self.0);
            frame
                .children
                .borrow_mut()
                .retain(|child| !child.owner.ptr_eq(&owner));
        }
    }
}

pub(crate) fn start(
    parent: &RaftStorageAuthority,
    authority: &RaftStorageAuthority,
    path: &[&str],
    generation: u64,
    binding: &[u8; 32],
) -> Result<Permit> {
    let frame = admitted(parent)?;
    let mut children = frame.children.borrow_mut();
    children.retain(|child| child.live());
    let path: Vec<String> = path.iter().map(|name| (*name).to_owned()).collect();
    // Each live writer may descend one level only. Having two parallel
    // branches would allow an older detached image to overwrite a sibling.
    ensure!(
        children.len() < MAX_DEPTH
            && children.last().is_none_or(
                |child| path.starts_with(&child.path) && path.len() == child.path.len() + 1
            ),
        CommandFailure::Overloaded
    );
    let names: Vec<_> = path.iter().map(String::as_str).collect();
    let (edit, database) = raft_facets::begin(&*frame.connection()?, &names)?;
    ensure!(
        database.generation() == generation,
        CommandFailure::Unavailable
    );
    // An upgrade can change the factory without changing the generation.
    // Never run a cached instance against a rolled-back implementation.
    ensure!(
        database.factory_digest()? == *binding,
        CommandFailure::Unavailable
    );
    let connection = database.into_connection();
    crate::storage::as_framework_sql(|| connection.execute_batch(crate::storage::KV_SCHEMA))?;
    let owner = Arc::new(());
    children.push(Rc::new(Child {
        owner: Arc::downgrade(&owner),
        path,
        generation,
        resources: authority.resources.clone(),
        connection: RefCell::new(Some(connection)),
        edit: RefCell::new(Some(edit)),
        work: RefCell::default(),
        running: Cell::new(0),
    }));
    Ok(Permit(owner))
}

fn child_for(frame: &CommandFrame, permit: &Permit) -> Result<Rc<Child>> {
    frame
        .children
        .borrow()
        .iter()
        .find(|child| child.owner.ptr_eq(&Arc::downgrade(&permit.0)))
        .cloned()
        .ok_or(CommandFailure::Unavailable.into())
}

fn in_child<T>(permit: &Permit, run: impl FnOnce() -> T) -> Result<T> {
    let frame = frame()?;
    let child = child_for(&frame, permit)?;
    let _restore = Restore(POLLING.with(|slot| slot.borrow_mut().replace(child.clone())));
    Ok(run())
}

pub(crate) fn construct<T>(permit: &Permit, run: impl FnOnce() -> Result<T>) -> Result<T> {
    in_child(permit, run)?
}

pub(crate) fn poll<T>(permit: &Permit, run: impl FnOnce() -> Poll<Result<T>>) -> Poll<Result<T>> {
    in_child(permit, run)?
}

/// Join a local stream producer with the child savepoint. The root work
/// queue has no child connection installed when it polls its tasks.
pub(crate) fn schedule_stream(
    authority: &RaftStorageAuthority,
    task: HandlerFuture<()>,
) -> Result<()> {
    super::require_storage(authority, true)?;
    let frame = frame()?;
    ensure!(
        frame.facet_checkpoint.borrow().is_none(),
        CommandFailure::Unavailable
    );
    let child = active().ok_or(CommandFailure::Unavailable)?;
    let mut work = child.work.borrow_mut();
    ensure!(
        work.len() + child.running.get() < frame.work.borrow().limit,
        CommandFailure::Overloaded
    );
    work.push_back(task);
    Ok(())
}

pub(crate) fn poll_streams(cx: &mut Context<'_>) -> Result<bool> {
    let child = active().ok_or(CommandFailure::Unavailable)?;
    let count = child.work.borrow().len();
    let mut remaining = count;
    for _ in 0..count {
        let Some(mut task) = child.work.borrow_mut().pop_front() else {
            break;
        };
        child.running.set(1);
        let polled = task.as_mut().poll(cx);
        child.running.set(0);
        match polled {
            Poll::Pending => child.work.borrow_mut().push_back(task),
            Poll::Ready(result) => {
                remaining -= 1;
                result?;
            }
        }
    }
    let pending = child.work.borrow().len();
    if pending > remaining {
        cx.waker().wake_by_ref();
    }
    Ok(pending != 0)
}

pub(crate) fn finish(permit: &Permit) -> Result<()> {
    writable()?;
    let frame = frame()?;
    let child = child_for(&frame, permit)?;
    {
        let mut children = frame.children.borrow_mut();
        children.retain(|entry| entry.live());
        ensure!(
            children
                .last()
                .is_some_and(|entry| Rc::ptr_eq(entry, &child)),
            CommandFailure::Unavailable
        );
        children.pop();
    }
    let connection = child
        .connection
        .borrow_mut()
        .take()
        .ok_or(CommandFailure::CorruptState)?;
    let edit = child
        .edit
        .borrow_mut()
        .take()
        .ok_or(CommandFailure::CorruptState)?;
    let parent = frame.connection()?;
    let minimum = frame
        .dispatch
        .get()
        .ok_or(CommandFailure::Unavailable)?
        .minimum;
    edit.finish(&parent, connection, Some(minimum)).map(drop)
}

pub(in super::super) fn writable() -> Result<()> {
    ensure!(!checkpoint_pending()?, CommandFailure::Unavailable);
    Ok(())
}

pub(crate) fn checkpoint_pending() -> Result<bool> {
    Ok(frame()?.facet_checkpoint.borrow().is_some())
}

pub(super) fn require(authority: &RaftStorageAuthority, healthy: bool) -> Result<()> {
    let frame = frame()?;
    let child = active().ok_or(CommandFailure::Unavailable)?;
    ensure!(
        child.live()
            && !child
                .resources
                .retired
                .load(std::sync::atomic::Ordering::Acquire)
            && Arc::ptr_eq(&child.resources, &authority.resources)
            && authority
                .invocation
                .as_ref()
                .is_none_or(|id| Arc::ptr_eq(id, &frame.invocation)),
        CommandFailure::Unavailable
    );
    if healthy {
        frame.connection()?;
        ensure!(
            child
                .connection
                .try_borrow()?
                .as_ref()
                .is_some_and(|db| !db.is_autocommit()),
            CommandFailure::Unavailable
        );
    }
    Ok(())
}

fn active() -> Option<Rc<Child>> {
    POLLING.with(|slot| slot.borrow().clone())
}

pub(crate) fn with<T>(read: impl FnOnce(&Connection) -> T) -> Option<T> {
    let child = active()?;
    let connection = child.connection.try_borrow().ok()?;
    Some(read(connection.as_ref()?))
}

pub(crate) fn with_mut<T>(write: impl FnOnce(&mut Connection) -> T) -> Option<T> {
    let child = active()?;
    let mut connection = child.connection.try_borrow_mut().ok()?;
    Some(write(connection.as_mut()?))
}
