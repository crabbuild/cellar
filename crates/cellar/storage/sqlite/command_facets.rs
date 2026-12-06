// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Detached child writers owned by one parent command's SQL worker.

use super::{CommandFrame, CURRENT_COMMAND};
use crate::application::{consensus::CommandFailure, storage::RaftStorageAuthority};
use crate::storage::raft_facets::{self, PendingEdit};
use anyhow::{ensure, Result};
use rusqlite::Connection;
use std::{
    cell::RefCell,
    rc::Rc,
    sync::{Arc, Weak},
    task::Poll,
};

const MAX_DEPTH: usize = 3;

pub(super) struct Child {
    owner: Weak<()>,
    path: Vec<String>,
    resources: Arc<crate::application::storage::Resources>,
    connection: RefCell<Option<Connection>>,
    edit: RefCell<Option<PendingEdit>>,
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

pub(crate) fn result_limit(authority: &RaftStorageAuthority) -> Result<usize> {
    let frame = admitted(authority)?;
    Ok(frame
        .dispatch
        .get()
        .ok_or(CommandFailure::Unavailable)?
        .result_limit)
}

impl Child {
    fn live(&self) -> bool {
        self.owner.strong_count() != 0
    }
}

pub(super) fn has_live_children(frame: &CommandFrame) -> bool {
    frame.facet_savepoints.get() != 0 || frame.children.borrow().iter().any(|child| child.live())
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
        crate::application::consensus::RuntimeError::DeadlineExceeded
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
    binding: &[u8; 32],
) -> Result<u64> {
    let frame = admitted(authority)?;
    let connection = frame.connection()?;
    raft_facets::bind_factory(&connection, path, binding)
}

pub(crate) fn delete(authority: &RaftStorageAuthority, path: &[&str]) -> Result<()> {
    let frame = admitted(authority)?;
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
    let connection = frame.connection()?;
    raft_facets::delete(&connection, path).map(drop)
}

pub(crate) struct Savepoint {
    invocation: Arc<()>,
    depth: usize,
    closed: bool,
}

pub(crate) fn savepoint(authority: &RaftStorageAuthority) -> Result<Savepoint> {
    let frame = admitted(authority)?;
    let depth = authority
        .resources
        .facet_owner
        .get()
        .map_or(0, |owner| owner.depth());
    ensure!(
        frame.facet_savepoints.get() == depth,
        CommandFailure::Overloaded
    );
    let name = format!("cellar_facet_call_{depth}");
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
        let name = format!("cellar_facet_call_{depth}");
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
    let connection = database.into_connection();
    crate::storage::as_framework_sql(|| connection.execute_batch(crate::storage::KV_SCHEMA))?;
    let owner = Arc::new(());
    children.push(Rc::new(Child {
        owner: Arc::downgrade(&owner),
        path,
        resources: authority.resources.clone(),
        connection: RefCell::new(Some(connection)),
        edit: RefCell::new(Some(edit)),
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

pub(crate) fn finish(permit: &Permit) -> Result<()> {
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
    edit.finish(&parent, connection).map(drop)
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
