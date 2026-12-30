// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Restricted SQLite turns for the private Raft command image.

use anyhow::{ensure, Context as _, Result};
use cellule_logic::consensus::{CommandFailure, CommandId};
use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
use rusqlite::{ffi, Connection, OpenFlags, Params, Row};
use std::cell::{Cell, OnceCell, Ref, RefCell};
use std::path::Path;
use std::rc::Rc;
use std::sync::Arc;

use crate::application::storage::{
    RaftDispatch, RaftDispatchContext, RaftStorageAuthority, Resources,
};
use crate::application::{HandlerFuture, Storage};
use std::collections::VecDeque;
use std::task::{Context as TaskContext, Poll};

#[path = "command_capacity.rs"]
mod capacity;
#[path = "command_facets.rs"]
pub(crate) mod facets;

/// Host-captured inputs for one command. Followers apply bytes, never rerun it.
#[derive(Clone, Copy, Debug)]
pub struct CommandInputs {
    pub now_unix_millis: u64,
    pub random: [u8; 32],
}

/// A callback can use SQL and captured inputs, but cannot retain or commit the
/// framework transaction, obtain its connection, or start asynchronous work.
pub struct CommandTransaction<'a> {
    frame: &'a CommandFrame,
    inputs: CommandInputs,
    binding_receipt_pin: Cell<Option<CommandId>>,
}

impl CommandTransaction<'_> {
    /// The callback has staged a recovery reference. Its ordinary command
    /// receipt will take custody of the pin when that receipt is inserted.
    pub(crate) fn pin_binding_receipt(&self, id: CommandId) -> Result<()> {
        ensure!(
            self.binding_receipt_pin.get().is_none(),
            CommandFailure::CorruptState
        );
        self.binding_receipt_pin.set(Some(id));
        Ok(())
    }

    pub(crate) fn binding_receipt_pin(&self) -> Option<CommandId> {
        self.binding_receipt_pin.get()
    }

    pub(crate) fn begin_native_alarm(&self, generation: [u8; 16]) -> Result<()> {
        ensure!(
            self.frame.native_alarm.get().is_none(),
            "nested native alarm"
        );
        self.frame.native_alarm.set(Some(generation));
        Ok(())
    }

    pub(crate) fn begin_facet_alarm(&self, facet: u64, alarm: [u8; 16]) -> Result<()> {
        ensure!(
            self.frame
                .facet_alarm
                .replace(Some((facet, alarm)))
                .is_none(),
            CommandFailure::CorruptState
        );
        Ok(())
    }

    pub(crate) fn rpc_minimum(&self) -> Result<cellule_logic::consensus::Durability> {
        Ok(self
            .frame
            .dispatch
            .get()
            .ok_or(CommandFailure::UnsupportedCapability)?
            .minimum)
    }

    pub(crate) fn framework(&self) -> Result<Ref<'_, Connection>> {
        self.frame.connection()
    }

    /// The host's encoded response bound is available before native Storage
    /// construction. Reading it never mints an asynchronous dispatch permit.
    pub(crate) fn result_limit(&self) -> Result<usize> {
        self.frame
            .dispatch
            .get()
            .map(|context| context.result_limit)
            .ok_or_else(|| {
                crate::application::consensus::CommandFailure::UnsupportedCapability.into()
            })
    }

    pub fn inputs(&self) -> CommandInputs {
        self.inputs
    }

    pub fn execute(&self, sql: &str, params: impl Params) -> Result<usize> {
        super::check_sql_rename(sql).map_err(anyhow::Error::msg)?;
        let connection = self.framework()?;
        super::as_user_sql(|| connection.execute(sql, params)).map_err(Into::into)
    }

    pub fn execute_batch(&self, sql: &str) -> Result<()> {
        super::check_sql_rename(sql).map_err(anyhow::Error::msg)?;
        let connection = self.framework()?;
        super::as_user_sql(|| connection.execute_batch(sql)).map_err(Into::into)
    }

    pub fn query_row<T>(
        &self,
        sql: &str,
        params: impl Params,
        read: impl FnOnce(&Row<'_>) -> rusqlite::Result<T>,
    ) -> Result<T> {
        super::check_sql_rename(sql).map_err(anyhow::Error::msg)?;
        let connection = self.framework()?;
        super::as_user_sql(|| connection.query_row(sql, params, read)).map_err(Into::into)
    }

    /// Create or edit a facet's separate SQLite database. A successful edit
    /// joins this command's parent image and has the same durability as its
    /// receipt. A nested path requires its parent facet to exist first.
    pub fn with_facet_database<T>(
        &self,
        path: &[&str],
        callback: impl FnOnce(&super::FacetDatabase) -> Result<T>,
    ) -> Result<T> {
        super::raft_facets::edit(&*self.framework()?, path, callback)
    }

    /// Delete this facet and its descendants in the parent transaction.
    pub fn delete_facet_subtree(&self, path: &[&str]) -> Result<usize> {
        super::raft_facets::delete(&*self.framework()?, path)
    }

    /// Open an ordinary Storage view within this private transaction. Its
    /// synchronous operations share the command's commit and durability.
    pub fn storage(&self) -> Result<Storage> {
        let connection = self.framework()?;
        if self.frame.storage.get().is_none() {
            super::as_framework_sql(|| connection.execute_batch(super::KV_SCHEMA))?;
        }
        let resources = self.frame.storage.get_or_init(|| {
            self.frame
                .activation
                .clone()
                .unwrap_or_else(|| Arc::new(Resources::default()))
        });
        Ok(Storage::raft_command(RaftStorageAuthority {
            resources: resources.clone(),
            invocation: Some(self.frame.invocation.clone()),
            facet: false,
        }))
    }
}

struct CommandFrame {
    // Drop statements before the connection, including on unwinding paths.
    cursors: super::raft_cursors::RaftCursors,
    connection: RefCell<Option<Connection>>,
    storage: OnceCell<Arc<Resources>>,
    activation: Option<Arc<Resources>>,
    invocation: Arc<()>,
    filesystem_lifetime: Arc<()>,
    failure: RefCell<Option<String>>,
    work: RefCell<Work>,
    dispatch: OnceCell<RaftDispatchContext>,
    binding_serial: Cell<u64>,
    parked_io: Cell<bool>,
    // Entry/read authority does not prove this invocation's unfinished receipt.
    // Only the RPC owner sets this after a checkpoint's required proof succeeds.
    checkpoint_base: Cell<Option<(u64, i64)>>,
    // Minted by the SQL owner at Quorum entry or after an applied Quorum
    // checkpoint. Reads reuse it only while the private image is unchanged.
    quorum_read_base: Cell<Option<(u64, i64)>>,
    s3_read_base: RefCell<Option<S3ReadBase>>,
    // Invocation-local, so cached constructor Storage follows the current
    // callback without hiding another command's or immutable reader's alarm.
    native_alarm: Cell<Option<[u8; 16]>>,
    facet_alarm: Cell<Option<(u64, [u8; 16])>>,
    children: RefCell<Vec<Rc<facets::Child>>>,
    facet_savepoints: Cell<usize>,
    continuation_base: Cell<(u64, i64)>,
    facet_checkpoint: RefCell<Option<super::raft_facets::Checkpoint>>,
    facet_suspended: RefCell<Option<super::raft_facets::Checkpoint>>,
    facet_leases: RefCell<Vec<crate::application::rpc::LeaseRevocation>>,
}

struct S3ReadBase {
    marker: (u64, i64),
    proof: Arc<crate::raft::cell_groups::S3ReadSourceProof>,
}

struct Work {
    tasks: VecDeque<WorkTask>,
    active: usize,
    limit: usize,
    serial: u64,
    checkpoint: Option<tokio::sync::oneshot::Sender<Result<(), String>>>,
    // Polled with the referenced work, including while the writer is parked,
    // but never active: they cannot extend the command or keep its writer.
    // None once the root callback has returned; nothing outlives it.
    unreferenced: Option<Vec<HandlerFuture<()>>>,
    // Resources the invocation owns, such as its sockets. They drop with the
    // command, whether it commits, fails or is cancelled.
    owned: Vec<Box<dyn Send>>,
}

struct WorkTask {
    future: HandlerFuture<()>,
    external: Option<Arc<std::sync::atomic::AtomicBool>>,
    parked_io: Arc<std::sync::atomic::AtomicBool>,
    query_only: bool,
}

thread_local! {
    static CURRENT_COMMAND: RefCell<Option<Rc<CommandFrame>>> = const { RefCell::new(None) };
}

struct InstalledCommand;

impl Drop for InstalledCommand {
    fn drop(&mut self) {
        CURRENT_COMMAND.with(|current| current.borrow_mut().take());
    }
}

impl CommandFrame {
    fn connection(&self) -> Result<Ref<'_, Connection>> {
        let connection = self
            .connection
            .try_borrow()
            .context("private SQLite is busy")?;
        let connection = Ref::filter_map(connection, Option::as_ref)
            .map_err(|_| anyhow::anyhow!("private SQLite is awaiting consensus"))?;
        ensure!(
            !connection.is_autocommit(),
            "private command transaction ended"
        );
        if let Some(error) = self.failure.borrow().as_ref() {
            anyhow::bail!("{error}");
        }
        Ok(connection)
    }
}

/// An open transaction whose connection belongs to one SQL worker. A parked
/// command owns its connection without installing it in that worker's TLS.
pub(crate) struct ActiveCommand {
    frame: Rc<CommandFrame>,
    inputs: CommandInputs,
    baseline: RefCell<(u64, i64)>,
}

impl ActiveCommand {
    pub(crate) fn mark_checkpoint_proven(&self) {
        self.frame
            .checkpoint_base
            .set(Some(*self.baseline.borrow()));
    }

    pub(crate) fn mark_quorum_read_base(&self, proven: bool) {
        self.frame.s3_read_base.borrow_mut().take();
        self.frame
            .quorum_read_base
            .set(proven.then(|| *self.baseline.borrow()));
    }

    pub(crate) fn mark_s3_read_base(
        &self,
        proof: Arc<crate::raft::cell_groups::S3ReadSourceProof>,
    ) {
        *self.frame.s3_read_base.borrow_mut() = Some(S3ReadBase {
            marker: *self.baseline.borrow(),
            proof,
        });
    }

    pub(crate) fn take_s3_read_source(
        &self,
    ) -> Option<Arc<crate::raft::cell_groups::S3ReadSourceProof>> {
        self.frame
            .s3_read_base
            .borrow_mut()
            .take()
            .map(|base| base.proof)
    }

    fn install(&self) -> Result<InstalledCommand> {
        CURRENT_COMMAND.with(|current| {
            let mut current = current.borrow_mut();
            ensure!(current.is_none(), "nested Raft command");
            *current = Some(self.frame.clone());
            Ok(InstalledCommand)
        })
    }

    pub(crate) fn bind_dispatch(&self, context: RaftDispatchContext) -> Result<()> {
        self.frame
            .dispatch
            .set(context)
            .map_err(|_| anyhow::anyhow!("RPC dispatch already bound"))
    }

    pub(crate) fn turn<T>(
        &self,
        callback: impl FnOnce(&CommandTransaction<'_>) -> Result<T>,
    ) -> Result<T> {
        let _installed = self.install()?;
        let _cursors = self.frame.cursors.install();
        self.frame.cursors.prune()?;
        drop(self.frame.connection()?);
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let result = callback(&CommandTransaction {
                frame: &self.frame,
                inputs: self.inputs,
                binding_receipt_pin: Cell::new(None),
            })?;
            drop(self.frame.connection()?);
            Ok(result)
        }))
        .unwrap_or_else(|panic| Err(crate::native_worker::panic_error(panic)))
    }

    pub(crate) fn poll_work(&self, cx: &mut TaskContext<'_>) -> Result<bool> {
        self.poll_owned_work(cx, false)
    }

    pub(crate) fn can_poll_parked_io(&self) -> bool {
        let work = self.frame.work.borrow();
        work.active != 0
            && work.active == work.tasks.len()
            && work.checkpoint.is_none()
            && work.tasks.iter().all(|task| {
                task.parked_io.load(std::sync::atomic::Ordering::Acquire)
                    && task
                        .external
                        .as_ref()
                        .is_some_and(|proven| proven.load(std::sync::atomic::Ordering::Acquire))
            })
    }

    /// Only the host's pure query adapter sets this hint after source proof.
    /// Its target reads an immutable image, so retaining this writer cannot
    /// create a target-write dependency. Contending writers still force a park.
    pub(crate) fn waiting_on_queries(&self) -> bool {
        let work = self.frame.work.borrow();
        work.active != 0
            && work.active == work.tasks.len()
            && work.checkpoint.is_none()
            && work.tasks.iter().all(|task| {
                task.query_only
                    && task
                        .external
                        .as_ref()
                        .is_some_and(|waiting| waiting.load(std::sync::atomic::Ordering::Acquire))
            })
    }

    pub(crate) fn poll_parked_io(&self, cx: &mut TaskContext<'_>) -> Result<bool> {
        ensure!(
            self.can_poll_parked_io(),
            "parked work is not proven external I/O"
        );
        ensure!(
            self.frame.connection.borrow().is_none(),
            "parked I/O retains SQLite"
        );
        self.poll_owned_work(cx, true)
    }

    fn turn_parked_io<T>(&self, callback: impl FnOnce() -> Result<T>) -> Result<T> {
        let _installed = self.install()?;

        struct PollingIo<'a>(&'a Cell<bool>);

        impl Drop for PollingIo<'_> {
            fn drop(&mut self) {
                self.0.set(false);
            }
        }
        self.frame.parked_io.set(true);
        let _polling = PollingIo(&self.frame.parked_io);
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(callback))
            .unwrap_or_else(|panic| Err(crate::native_worker::panic_error(panic)))
    }

    fn poll_owned_work(&self, cx: &mut TaskContext<'_>, parked_io: bool) -> Result<bool> {
        let serial = self.frame.work.borrow().serial;
        // Unreferenced work first: a timer that fires here wakes the owned I/O
        // it aborts, which this same pass then polls to completion.
        self.poll_unreferenced(cx, parked_io)?;
        let count = self.frame.work.borrow().tasks.len();
        for _ in 0..count {
            let Some(mut task) = self.frame.work.borrow_mut().tasks.pop_front() else {
                break;
            };
            let mut poll = || {
                Ok(crate::application::consensus::RaftClass::poll_cell_work(
                    &mut task.future,
                    cx,
                ))
            };
            let polled = if parked_io {
                self.turn_parked_io(poll)
            } else {
                self.turn(|_| poll())
            }?;
            let mut work = self.frame.work.borrow_mut();
            match polled {
                Poll::Pending => work.tasks.push_back(task),
                Poll::Ready(result) => {
                    work.active -= 1;
                    result?;
                }
            }
        }
        let work = self.frame.work.borrow();
        if work.serial != serial {
            cx.waker().wake_by_ref();
        }
        Ok(work.active != 0)
    }

    /// Poll without counting as work. In the parked scope a task runs without
    /// SQLite, so Storage refuses inside it. A failure fails the command, as
    /// with other framework work.
    fn poll_unreferenced(&self, cx: &mut TaskContext<'_>, parked_io: bool) -> Result<()> {
        // Take the list out, so a polled task can schedule another.
        let Some(mut tasks) = self
            .frame
            .work
            .borrow_mut()
            .unreferenced
            .as_mut()
            .map(std::mem::take)
        else {
            return Ok(());
        };
        let mut result = Ok(());
        let mut index = 0;
        while index < tasks.len() {
            let mut poll = || {
                Ok(crate::application::consensus::RaftClass::poll_cell_work(
                    &mut tasks[index],
                    cx,
                ))
            };
            let polled = if parked_io {
                self.turn_parked_io(poll)
            } else {
                self.turn(|_| poll())
            };
            let outcome = match polled {
                Ok(Poll::Pending) => {
                    index += 1;
                    continue;
                }
                Ok(Poll::Ready(outcome)) => outcome,
                Err(error) => Err(error),
            };
            // A finished or failed task is never polled again.
            let dropped = drop_tasks([tasks.swap_remove(index)]);
            if let Err(error) = outcome.and(dropped) {
                result = Err(error);
                break;
            }
        }
        let closed = {
            let mut work = self.frame.work.borrow_mut();
            match work.unreferenced.as_mut() {
                Some(scheduled) => {
                    tasks.append(scheduled);
                    *scheduled = tasks;
                    None
                }
                None => Some(tasks),
            }
        };
        // Drop outside the work borrow; a destructor may reach this frame.
        result.and(closed.map_or(Ok(()), drop_tasks))
    }

    /// The root callback returned. Its unreferenced tasks end with it, and no
    /// later framework work of this command can start another.
    pub(crate) fn close_unreferenced(&self) -> Result<()> {
        let tasks = self.frame.work.borrow_mut().unreferenced.take();
        drop_tasks(tasks.into_iter().flatten())
    }

    pub(crate) fn can_park(&self) -> Result<bool> {
        if !self.frame.cursors.parkable()? {
            return Ok(false);
        }
        let work = self.frame.work.borrow();
        // Only a host-owned SDK task that has already proven its source root
        // can wait without SQLite. Transaction/sync tasks keep their writer.
        let external = work
            .tasks
            .iter()
            .filter(|task| {
                task.external
                    .as_ref()
                    .is_some_and(|waiting| waiting.load(std::sync::atomic::Ordering::Acquire))
            })
            .count();
        if facets::has_live_children(&self.frame)
            || work.active != external
            || work.checkpoint.is_some()
            || self
                .frame
                .storage
                .get()
                .is_some_and(|storage| !storage.raft_can_park())
        {
            return Ok(false);
        }
        let connection = self.frame.connection()?;
        if command_marker(&connection)? != *self.baseline.borrow() {
            return Ok(false);
        }
        // Temporary objects belong to this connection, rather than the durable
        // image. Preserve application objects by keeping their writer installed.
        // The sole exception is our protected dbstat module: open() recreates
        // it before installing the authorizer, and applications cannot alter it.
        without_application_temps(&connection)
    }

    pub(crate) fn close_parked(self) -> Result<()> {
        self.cancel_work()?;
        ensure!(
            self.frame.connection.borrow().is_none(),
            "parked RPC retains SQLite"
        );
        self.frame.cursors.clear()?;
        Ok(())
    }

    pub(crate) fn retain_cursor_image(
        &self,
        database: *mut ffi::sqlite3,
        close: Box<dyn FnOnce() -> Result<()>>,
    ) -> Result<()> {
        self.frame.cursors.retain_image(database, close)
    }

    pub(crate) fn take_checkpoint(
        &self,
    ) -> Option<tokio::sync::oneshot::Sender<Result<(), String>>> {
        self.frame.work.borrow_mut().checkpoint.take()
    }

    pub(crate) fn prepare_checkpoint(&self) -> Result<()> {
        let Some(checkpoint) = self.frame.facet_checkpoint.borrow_mut().take() else {
            return Ok(());
        };
        // The next writes are the framework's unfinished invocation receipt.
        // Publish it with the child image under the original invocation ID.
        self.frame.cursors.publishable()?;
        facets::suspend_for_checkpoint(&self.frame, &checkpoint)?;
        *self.frame.facet_suspended.borrow_mut() = Some(checkpoint);
        Ok(())
    }

    pub(crate) fn has_facet_checkpoint(&self) -> bool {
        self.frame.facet_checkpoint.borrow().is_some()
    }

    pub(crate) fn cancel_work(&self) -> Result<()> {
        self.frame.checkpoint_base.set(None);
        self.frame.s3_read_base.borrow_mut().take();
        let (tasks, unreferenced, owned) = {
            let mut work = self.frame.work.borrow_mut();
            work.active = 0;
            (
                std::mem::take(&mut work.tasks),
                work.unreferenced.take(),
                std::mem::take(&mut work.owned),
            )
        };
        let dropped = drop_tasks(tasks);
        let dropped = dropped.and(drop_tasks(unreferenced.into_iter().flatten()));
        dropped.and(drop_tasks(owned))
    }
}

/// Drop owned tasks one at a time, so a panicking destructor cannot strand the
/// rest. The last panic is returned.
fn drop_tasks<T>(tasks: impl IntoIterator<Item = T>) -> Result<()> {
    let mut result = Ok(());
    for task in tasks {
        if let Err(panic) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(task))) {
            result = Err(crate::native_worker::panic_error(panic));
        }
    }
    result
}

fn command_marker(connection: &Connection) -> Result<(u64, i64)> {
    let schema = super::as_framework_sql(|| {
        connection.query_row("PRAGMA main.schema_version", [], |row| row.get(0))
    })?;
    Ok((connection.total_changes(), schema))
}

fn without_application_temps(connection: &Connection) -> Result<bool> {
    super::as_framework_sql(|| {
        connection.query_row(
            "SELECT NOT EXISTS(SELECT 1 FROM sqlite_temp_master WHERE name!='__sys_raft_capacity')",
            [],
            |row| row.get(0),
        )
    })
    .map_err(Into::into)
}

pub(super) fn with<T>(read: impl FnOnce(&Connection) -> T) -> Option<T> {
    CURRENT_COMMAND.with(|current| {
        let current = current.borrow();
        let connection = current.as_ref()?.connection.try_borrow().ok()?;
        Some(read(connection.as_ref()?))
    })
}

/// Complete a verified child in protected receipt/lane tables. These writes
/// neither change application state nor authorize another mutation. A following
/// pure read may keep an already clean Quorum application-state proof; final
/// output and every later mutation still prove the complete source state.
/// Dirty/S3 frames and failed completions cannot acquire this read watermark.
pub(super) fn with_binding_completion<T>(
    complete: impl FnOnce(&Connection) -> Result<T>,
) -> Option<Result<T>> {
    CURRENT_COMMAND.with(|current| {
        let current = current.borrow();
        let frame = current.as_ref()?;
        let connection = frame.connection.try_borrow().ok()?;
        let connection = connection.as_ref()?;
        Some((|| {
            let clean = match frame.quorum_read_base.get() {
                Some(base) => command_marker(connection)? == base,
                None => false,
            };
            let result = complete(connection)?;
            if clean {
                frame
                    .quorum_read_base
                    .set(Some(command_marker(connection)?));
            }
            Ok(result)
        })())
    })
}

pub(super) fn native_alarm_generation() -> Option<[u8; 16]> {
    CURRENT_COMMAND.with(|current| current.borrow().as_ref()?.native_alarm.get())
}

pub(crate) fn filesystem_lifetime() -> Option<std::sync::Weak<()>> {
    CURRENT_COMMAND.with(|current| {
        Some(Arc::downgrade(
            &current.borrow().as_ref()?.filesystem_lifetime,
        ))
    })
}

/// Capture only a real ordinary RPC frame. Synchronous commands and immutable
/// queries cannot acquire an asynchronous dispatch permit.
pub(crate) fn capture_dispatch() -> Result<Option<RaftDispatch>> {
    ensure!(!facets::polling(), CommandFailure::UnsupportedCapability);
    ensure!(
        !super::immutable::active(),
        crate::application::consensus::CommandFailure::UnsupportedCapability
    );
    CURRENT_COMMAND.with(|current| {
        let current = current.borrow();
        let Some(frame) = current.as_ref() else {
            return Ok(None);
        };
        ensure!(
            frame.facet_savepoints.get() == 0,
            CommandFailure::UnsupportedCapability
        );
        let context = frame
            .dispatch
            .get()
            .cloned()
            .ok_or(crate::application::consensus::CommandFailure::UnsupportedCapability)?;
        ensure!(
            frame.work.borrow().limit != 0,
            crate::application::consensus::CommandFailure::UnsupportedCapability
        );
        let resources = frame
            .storage
            .get()
            .cloned()
            .context("RPC storage is not installed")?;
        Ok(Some(RaftDispatch::new(
            RaftStorageAuthority {
                resources,
                invocation: Some(frame.invocation.clone()),
                facet: false,
            },
            context,
        )))
    })
}

pub(crate) fn binding_ordinal() -> Result<u64> {
    CURRENT_COMMAND.with(|current| {
        let current = current.borrow();
        let frame = current
            .as_ref()
            .context("cell binding is outside its invocation")?;
        let work = frame.work.borrow();
        ensure!(
            work.limit != 0,
            crate::application::consensus::CommandFailure::UnsupportedCapability
        );
        ensure!(
            work.active < work.limit,
            crate::application::consensus::CommandFailure::Overloaded
        );
        let ordinal = frame
            .binding_serial
            .get()
            .checked_add(1)
            .filter(|value| *value <= 4096)
            .ok_or(crate::application::consensus::CommandFailure::Overloaded)?;
        frame.binding_serial.set(ordinal);
        Ok(ordinal)
    })
}

pub(super) fn with_mut<T>(write: impl FnOnce(&mut Connection) -> T) -> Option<T> {
    CURRENT_COMMAND.with(|current| {
        let current = current.borrow();
        let mut connection = current.as_ref()?.connection.try_borrow_mut().ok()?;
        Some(write(connection.as_mut()?))
    })
}

pub(crate) fn require_storage(authority: &RaftStorageAuthority, healthy: bool) -> Result<()> {
    if authority.facet {
        return facets::require(authority, healthy);
    }
    CURRENT_COMMAND.with(|current| {
        let current = current.borrow();
        let frame = current
            .as_ref()
            .context("storage is outside its Raft command")?;
        ensure!(
            frame
                .storage
                .get()
                .is_some_and(|owner| Arc::ptr_eq(owner, &authority.resources))
                && authority
                    .invocation
                    .as_ref()
                    .is_none_or(|invocation| Arc::ptr_eq(invocation, &frame.invocation)),
            "storage belongs to another Raft command"
        );
        if healthy {
            ensure!(
                !authority
                    .resources
                    .retired
                    .load(std::sync::atomic::Ordering::Acquire),
                "Raft cell activation is retired"
            );
            frame.connection()?;
        }
        Ok(())
    })
}

/// A proven external task may poll without SQLite. This grants no Storage
/// access: ordinary handles still require an installed healthy connection.
pub(crate) fn require_dispatch_storage(authority: &RaftStorageAuthority) -> Result<()> {
    let parked_io = CURRENT_COMMAND.with(|current| {
        current
            .borrow()
            .as_ref()
            .is_some_and(|frame| frame.parked_io.get())
    });
    require_storage(authority, !parked_io)?;
    if parked_io {
        ensure!(
            !authority
                .resources
                .retired
                .load(std::sync::atomic::Ordering::Acquire),
            "Raft cell activation is retired"
        );
        CURRENT_COMMAND.with(|current| {
            if let Some(error) = current
                .borrow()
                .as_ref()
                .and_then(|frame| frame.failure.borrow().clone())
            {
                anyhow::bail!("{error}");
            }
            Ok(())
        })?;
    }
    Ok(())
}

/// A framework task may request its writer while it is polling in the parked
/// I/O scope. Validate its original invocation even before the writer exists.
pub(crate) fn dispatch_has_writer(authority: &RaftStorageAuthority) -> Result<bool> {
    require_dispatch_storage(authority)?;
    CURRENT_COMMAND.with(|current| {
        Ok(current
            .borrow()
            .as_ref()
            .is_some_and(|frame| frame.connection.borrow().is_some()))
    })
}

/// Cached constructor Storage may enter subsequent invocations; cursors may not.
pub(crate) fn bind_storage(authority: &RaftStorageAuthority) -> Result<RaftStorageAuthority> {
    require_storage(authority, true)?;
    CURRENT_COMMAND.with(|current| {
        let current = current.borrow();
        let frame = current
            .as_ref()
            .context("storage is outside its Raft command")?;
        Ok(RaftStorageAuthority {
            resources: authority.resources.clone(),
            invocation: Some(frame.invocation.clone()),
            facet: authority.facet,
        })
    })
}

pub(crate) fn schedule_work(
    resources: &RaftStorageAuthority,
    task: HandlerFuture<()>,
) -> Result<()> {
    schedule(
        resources,
        task,
        None,
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
        false,
    )
}

/// Keep `resource` until this invocation's command ends, whether it commits,
/// fails or is cancelled. Its destructor runs on the SQL owner's thread.
pub(crate) fn own_resource(
    resources: &RaftStorageAuthority,
    resource: Box<dyn Send>,
) -> Result<()> {
    require_storage(resources, true)?;
    CURRENT_COMMAND.with(|current| {
        let current = current.borrow();
        let frame = current
            .as_ref()
            .context("storage is outside its Raft command")?;
        frame.work.borrow_mut().owned.push(resource);
        Ok(())
    })
}

/// Schedule a task that the SQL owner polls with this invocation's work,
/// including while its writer is parked, but never counts as work: it cannot
/// extend the command or keep the writer, and it is dropped when the root
/// callback returns. At most the command's work bound may be pending at once.
pub(crate) fn schedule_unreferenced(
    resources: &RaftStorageAuthority,
    task: HandlerFuture<()>,
) -> Result<()> {
    ensure!(!resources.facet, CommandFailure::UnsupportedCapability);
    require_storage(resources, true)?;
    CURRENT_COMMAND.with(|current| {
        let current = current.borrow();
        let frame = current
            .as_ref()
            .context("storage is outside its Raft command")?;
        let mut work = frame.work.borrow_mut();
        let limit = work.limit;
        ensure!(
            limit != 0,
            crate::application::consensus::CommandFailure::UnsupportedCapability
        );
        // After the root returns, nothing could own the task.
        let tasks = work
            .unreferenced
            .as_mut()
            .ok_or(crate::application::consensus::CommandFailure::UnsupportedCapability)?;
        ensure!(
            tasks.len() < limit,
            crate::application::consensus::CommandFailure::Overloaded
        );
        tasks.push(task);
        // Wake the owner if this was scheduled during a work poll.
        work.serial = work
            .serial
            .checked_add(1)
            .context("async work sequence exhausted")?;
        Ok(())
    })
}

/// The flag becomes true only after exact source proof and release of the
/// ordered checkpoint slot. Application callbacks cannot mint this work kind.
pub(crate) fn schedule_dispatch_work(
    resources: &RaftStorageAuthority,
    task: HandlerFuture<()>,
    external: Arc<std::sync::atomic::AtomicBool>,
    parked_io: Arc<std::sync::atomic::AtomicBool>,
    query_only: bool,
) -> Result<()> {
    schedule(resources, task, Some(external), parked_io, query_only)
}

fn schedule(
    resources: &RaftStorageAuthority,
    task: HandlerFuture<()>,
    external: Option<Arc<std::sync::atomic::AtomicBool>>,
    parked_io: Arc<std::sync::atomic::AtomicBool>,
    query_only: bool,
) -> Result<()> {
    ensure!(!resources.facet, CommandFailure::UnsupportedCapability);
    require_storage(resources, true)?;
    CURRENT_COMMAND.with(|current| {
        let current = current.borrow();
        let frame = current
            .as_ref()
            .context("storage is outside its Raft command")?;
        let mut work = frame.work.borrow_mut();
        ensure!(
            work.limit != 0,
            crate::application::consensus::CommandFailure::UnsupportedCapability
        );
        ensure!(
            work.active < work.limit,
            crate::application::consensus::CommandFailure::Overloaded
        );
        work.serial = work
            .serial
            .checked_add(1)
            .context("async work sequence exhausted")?;
        work.active += 1;
        work.tasks.push_back(WorkTask {
            future: task,
            external,
            parked_io,
            query_only,
        });
        Ok(())
    })
}

/// The root callback keeps its ordered slot and result until the SQL owner
/// proves this exact intermediate mutation. No application future commits SQL.
pub(crate) fn commit_work(resources: &RaftStorageAuthority) -> HandlerFuture<()> {
    let queued = (|| -> Result<_> {
        ensure!(!resources.facet, CommandFailure::UnsupportedCapability);
        require_storage(resources, true)?;
        CURRENT_COMMAND.with(|current| {
            let current = current.borrow();
            let frame = current
                .as_ref()
                .context("storage is outside its Raft command")?;
            // A new root must prove its complete state. Do not retain a prior
            // idle verification while its replacement needs the same bank.
            ensure!(
                !facets::has_live_children(frame),
                CommandFailure::UnsupportedCapability
            );
            frame.s3_read_base.borrow_mut().take();
            let mut work = frame.work.borrow_mut();
            ensure!(
                work.checkpoint.is_none(),
                "another RPC checkpoint is pending"
            );
            let (send, receive) = tokio::sync::oneshot::channel();
            work.serial = work
                .serial
                .checked_add(1)
                .context("async work sequence exhausted")?;
            work.checkpoint = Some(send);
            Ok(receive)
        })
    })();
    Box::pin(async move {
        queued?
            .await
            .context("RPC checkpoint owner was stopped")?
            .map_err(anyhow::Error::msg)
    })
}

/// Framework effect gates may reuse an unchanged proof only after this exact
/// invocation has a proven unfinished receipt. A Quorum entry/read watermark
/// alone cannot authorize its first effect or make its writer resumable.
pub(crate) fn confirm_checkpoint_work(resources: &RaftStorageAuthority) -> HandlerFuture<()> {
    let proven = require_storage(resources, true).and_then(|()| {
        CURRENT_COMMAND.with(|current| {
            let current = current.borrow();
            let frame = current
                .as_ref()
                .context("missing checkpoint source command")?;
            let Some(base) = frame.checkpoint_base.get() else {
                return Ok(false);
            };
            // Binding receipt bookkeeping can advance a pure-read watermark.
            // An effect must still prove the complete private checkpoint image.
            let connection = frame.connection()?;
            Ok(base == command_marker(&connection)?)
        })
    });
    match proven {
        Ok(true) => confirm_read_work(resources),
        Ok(false) => commit_work(resources),
        Err(error) => Box::pin(async move { Err(error) }),
    }
}

/// A pure remote query needs proof of preceding application writes, not a new
/// source mutation of its own. New roots, live write cursors and connection-local
/// state retain the ordinary checkpoint path. S3 additionally requires live,
/// physically verified custody of this exact unchanged source and a current
/// birth check. Eviction returns to the ordinary checkpoint path. A verified
/// binding completion may preserve the existing clean Quorum read watermark
/// through its protected bookkeeping; the full source still gates output.
pub(crate) fn confirm_read_work(resources: &RaftStorageAuthority) -> HandlerFuture<()> {
    let confirmed = (|| -> Result<Option<HandlerFuture<()>>> {
        require_storage(resources, true)?;
        CURRENT_COMMAND.with(|current| {
            let current = current.borrow();
            let frame = current.as_ref().context("missing read source command")?;
            let dispatch = frame
                .dispatch
                .get()
                .ok_or(crate::application::consensus::CommandFailure::Unavailable)?;
            ensure!(
                dispatch.fence.continuation_current(),
                crate::application::consensus::CommandFailure::Unavailable
            );
            if !frame.cursors.parkable()?
                || !resources.resources.raft_can_park()
                || frame.work.borrow().checkpoint.is_some()
            {
                return Ok(None);
            }
            let connection = frame.connection()?;
            if !without_application_temps(&connection)? {
                return Ok(None);
            }
            let marker = command_marker(&connection)?;
            if frame.quorum_read_base.get() == Some(marker) {
                let read: HandlerFuture<()> = Box::pin(async { Ok(()) });
                return Ok(Some(read));
            }
            let base = frame.s3_read_base.borrow();
            let Some(base) = base.as_ref().filter(|base| base.marker == marker) else {
                return Ok(None);
            };
            let Some(proof) = base
                .proof
                .confirm(dispatch.domain.clone(), dispatch.deadline)
            else {
                return Ok(None);
            };
            let fence = dispatch.fence.clone();
            let read: HandlerFuture<()> = Box::pin(async move {
                proof.await?;
                ensure!(
                    fence.continuation_current(),
                    crate::application::consensus::CommandFailure::Unavailable
                );
                Ok(())
            });
            Ok(Some(read))
        })
    })();
    match confirmed {
        Ok(Some(proof)) => proof,
        Ok(None) => commit_work(resources),
        Err(error) => Box::pin(async move { Err(error) }),
    }
}

#[cfg(test)]
#[path = "command_tests.rs"]
mod tests;

pub(super) fn failure() -> Option<String> {
    CURRENT_COMMAND.with(|current| current.borrow().as_ref()?.failure.borrow().clone())
}

pub(super) fn poison(error: String) {
    CURRENT_COMMAND.with(|current| {
        if let Some(frame) = current.borrow().as_ref() {
            frame.failure.borrow_mut().get_or_insert(error);
        }
    });
}

pub(crate) struct CommandDatabase {
    connection: Option<Connection>,
}

impl CommandDatabase {
    pub(crate) fn receipt_pressure(connection: &Connection, threshold: u64) -> Result<bool> {
        capacity::receipt_pressure(connection, threshold)
    }

    /// Inspect the current framework-owned transaction before committing its
    /// captured bytes. This never visits application table payloads.
    pub(crate) fn capacity(connection: &Connection, quota: u64) -> Result<capacity::Usage> {
        capacity::measure(connection, quota)
    }

    /// Recheck after capture/checkpoint control writes. The private owner keeps
    /// every writer quiescent, and this read transaction binds all observations
    /// to one SQLite view without modifying the disposable image.
    pub(crate) fn frozen_capacity(&self, quota: u64) -> Result<capacity::Usage> {
        let connection = self.framework();
        ensure!(
            connection.is_autocommit(),
            "capacity inspection requires a quiescent writer"
        );
        super::as_storage_transaction(|| connection.execute_batch("BEGIN"))?;
        let result = capacity::measure(connection, quota);
        super::as_storage_transaction(|| connection.execute_batch("ROLLBACK"))
            .context("private capacity inspection rollback failed; rebuild is required")?;
        result
    }

    pub(crate) fn open(path: &Path, vfs: Option<&str>, max_image_bytes: u64) -> Result<Self> {
        let connection = match vfs {
            Some(vfs) => cellule_ltx::paged_vfs::open_connection(path, OpenFlags::default(), vfs)?,
            None => Connection::open(path)?,
        };
        // This connection only mutates the disposable Raft working image. The
        // captured command and committed image have separate durability barriers;
        // recovery always discards this SQLite database and its sidecars.
        connection.execute_batch("PRAGMA synchronous=OFF; PRAGMA wal_autocheckpoint=0; PRAGMA temp_store=MEMORY; PRAGMA trusted_schema=OFF; PRAGMA cache_size=-64;")?;
        let page_size: u64 = connection.query_row("PRAGMA page_size", [], |r| r.get(0))?;
        ensure!(
            cellule_ltx::ltx::is_valid_page_size(u32::try_from(page_size)?),
            "invalid command page size"
        );
        ensure!(
            max_image_bytes / page_size > 0,
            "command image limit is smaller than one page"
        );
        connection.pragma_update(None, "max_page_count", max_image_bytes / page_size)?;
        limit_command_connection(&connection, None)?;
        super::filesystem::validate_raft_existing(&connection)?;
        super::event_log::validate_existing(&connection)?;
        super::cell_queue::validate_existing(&connection)?;
        super::cell_workflow::validate_existing(&connection)?;
        super::outbox::validate_raft_existing(&connection)?;
        super::event_schema::stream_state(&connection)?;
        super::event_schema::check_version(&connection, "__sys_event_catalog_schema")?;
        capacity::initialize(&connection)?;
        connection.authorizer(Some(authorize_command))?;
        // One command runs more framework statements than the default 16 slots,
        // and a cycle larger than the cache would never hit it.
        connection.set_prepared_statement_cache_capacity(64);
        Ok(Self {
            connection: Some(connection),
        })
    }

    /// Only fixed framework receipt/schema statements receive this connection.
    pub(crate) fn framework(&self) -> &Connection {
        self.connection
            .as_ref()
            .expect("working image owns its connection outside a command")
    }

    /// A frozen-image reader must own the connection and have no transaction,
    /// including a snapshot retained by an unfinished read cursor. The caller
    /// separately binds its captured bytes to fresh consensus authority.
    pub(crate) fn quiescent(&self) -> Option<&Connection> {
        self.settled(ffi::SQLITE_TXN_NONE)
    }

    /// Read exactly what this image's only writer committed last. A handler may
    /// keep a read cursor open across a checkpoint: its snapshot moves with
    /// each commit of its own connection, so it already includes the last one.
    pub(crate) fn committed(&self) -> Option<&Connection> {
        self.settled(ffi::SQLITE_TXN_READ)
    }

    /// The connection, if main's transaction is at most `state`.
    fn settled(&self, state: std::ffi::c_int) -> Option<&Connection> {
        let connection = self.connection.as_ref()?;
        // SAFETY: this live connection stays on its exclusive SQL owner. SQLite
        // only inspects main's transaction state; no statement steps here.
        let current = unsafe { ffi::sqlite3_txn_state(connection.handle(), c"main".as_ptr()) };
        let known = (ffi::SQLITE_TXN_NONE..=state).contains(&current);
        (connection.is_autocommit() && known).then_some(connection)
    }

    /// Lend this quiescent connection to one read-only query. The database has
    /// none until [`Self::restore_query`] returns it, so no command can start
    /// on a writer whose query is running or did not give it back.
    pub(crate) fn lend_query(&mut self) -> Option<super::ImmutableQuery> {
        self.quiescent()?;
        match super::ImmutableQuery::lent(self.connection.take()?) {
            Ok(query) => Some(query),
            Err(connection) => {
                self.connection = Some(*connection);
                None
            }
        }
    }

    pub(crate) fn restore_query(&mut self, query: super::ImmutableQuery) -> Result<()> {
        ensure!(
            self.connection.is_none(),
            "private SQLite was not lent to a query"
        );
        self.connection = query.into_writer()?;
        ensure!(
            self.quiescent().is_some(),
            "query left its private SQLite in use"
        );
        Ok(())
    }

    pub(crate) fn transaction<T>(
        &mut self,
        inputs: CommandInputs,
        callback: impl FnOnce(&CommandTransaction<'_>) -> Result<T>,
    ) -> Result<T> {
        let active = self.begin(inputs, 0)?;
        let result = active.turn(callback);
        self.settle(active, result)
    }

    pub(crate) fn begin(
        &mut self,
        inputs: CommandInputs,
        max_tasks: usize,
    ) -> Result<ActiveCommand> {
        self.begin_with_activation(inputs, max_tasks, None)
    }

    pub(crate) fn begin_with_activation(
        &mut self,
        inputs: CommandInputs,
        max_tasks: usize,
        activation: Option<Arc<Resources>>,
    ) -> Result<ActiveCommand> {
        let connection = self
            .connection
            .as_ref()
            .context("private SQLite is unavailable")?;
        super::as_storage_transaction(|| connection.execute_batch("BEGIN IMMEDIATE"))?;
        let marker = command_marker(connection)?;
        let baseline = RefCell::new(marker);
        Ok(ActiveCommand {
            baseline,
            frame: Rc::new(CommandFrame {
                cursors: super::raft_cursors::RaftCursors::default(),
                connection: RefCell::new(Some(
                    self.connection
                        .take()
                        .context("private SQLite is unavailable")?,
                )),
                storage: OnceCell::new(),
                activation,
                invocation: Arc::new(()),
                filesystem_lifetime: Arc::new(()),
                failure: RefCell::new(None),
                work: RefCell::new(Work {
                    tasks: VecDeque::new(),
                    active: 0,
                    limit: max_tasks,
                    serial: 0,
                    checkpoint: None,
                    unreferenced: Some(Vec::new()),
                    owned: Vec::new(),
                }),
                dispatch: OnceCell::new(),
                binding_serial: Cell::new(0),
                parked_io: Cell::new(false),
                checkpoint_base: Cell::new(None),
                quorum_read_base: Cell::new(None),
                s3_read_base: RefCell::new(None),
                native_alarm: Cell::new(None),
                facet_alarm: Cell::new(None),
                children: RefCell::new(Vec::new()),
                facet_savepoints: Cell::new(0),
                continuation_base: Cell::new(marker),
                facet_checkpoint: RefCell::new(None),
                facet_suspended: RefCell::new(None),
                facet_leases: RefCell::default(),
            }),
            inputs,
        })
    }

    /// Temporarily return the quiescent writer for LTX capture while the
    /// invocation retains its callbacks, Storage identity and transaction slots.
    pub(crate) fn checkpoint(&mut self, active: &ActiveCommand) -> Result<()> {
        ensure!(
            self.connection.is_none(),
            "private SQLite already belongs to capture"
        );
        ensure!(
            !facets::has_live_children(&active.frame)
                || active.frame.facet_suspended.borrow().is_some(),
            CommandFailure::UnsupportedCapability
        );
        active.frame.cursors.publishable()?;
        {
            let connection = active.frame.connection()?;
            super::as_storage_transaction(|| connection.execute_batch("COMMIT"))?;
        }
        self.connection = active.frame.connection.borrow_mut().take();
        ensure!(self.connection.is_some(), "checkpoint writer missing");
        Ok(())
    }

    pub(crate) fn continue_checkpoint(&mut self, active: &ActiveCommand) -> Result<()> {
        active.frame.s3_read_base.borrow_mut().take();
        ensure!(
            active.frame.connection.borrow().is_none(),
            "RPC writer already installed"
        );
        let connection = self
            .connection
            .as_ref()
            .context("checkpoint writer missing")?;
        super::as_storage_transaction(|| connection.execute_batch("BEGIN IMMEDIATE"))?;
        let marker = command_marker(connection)?;
        *active.baseline.borrow_mut() = marker;
        active.frame.continuation_base.set(marker);
        if let Some(checkpoint) = active.frame.facet_suspended.borrow_mut().take() {
            facets::resume_after_checkpoint(&active.frame, connection, checkpoint)?;
        }
        *active.frame.connection.borrow_mut() = self.connection.take();
        Ok(())
    }

    pub(crate) fn park(&mut self, active: &ActiveCommand) -> Result<()> {
        ensure!(
            self.connection.is_none() && active.can_park()?,
            "RPC writer is not quiescent"
        );
        // Preserve the capability, never reuse this connection's marker after
        // rebase. The SQL owner must compare the exact committed cell version
        // before installing a new read baseline on resume.
        // Idle cached statements also refer to this connection. A resumed RPC
        // may use a different working image, so none can cross a park.
        active.frame.cursors.park();
        {
            let connection = active.frame.connection()?;
            super::as_storage_transaction(|| connection.execute_batch("ROLLBACK"))?;
        }
        self.connection = active.frame.connection.borrow_mut().take();
        ensure!(self.connection.is_some(), "parked RPC writer missing");
        Ok(())
    }

    pub(crate) fn settle<T>(&mut self, active: ActiveCommand, result: Result<T>) -> Result<T> {
        let result = result.and_then(|value| {
            ensure!(
                !facets::has_live_children(&active.frame),
                CommandFailure::UnsupportedCapability
            );
            active.frame.cursors.publishable()?;
            active.frame.cursors.clear()?;
            let connection = active.frame.connection()?;
            super::as_storage_transaction(|| connection.execute_batch("COMMIT"))?;
            Ok(value)
        });
        self.restore(active, result.is_err())?;
        result
    }

    pub(crate) fn abort(&mut self, active: ActiveCommand) -> Result<()> {
        self.restore(active, true)
    }

    fn restore(&mut self, active: ActiveCommand, rollback: bool) -> Result<()> {
        // Storage handles retain only their authority, never the connection.
        let frame = Rc::try_unwrap(active.frame)
            .ok()
            .context("private SQLite is still installed")?;
        frame.cursors.clear()?;
        match (self.connection.is_some(), frame.connection.into_inner()) {
            (false, Some(connection)) => self.connection = Some(connection),
            (true, None) => (),
            _ => anyhow::bail!("private SQLite connection ownership differs"),
        }
        let connection = self.framework();
        if rollback && !connection.is_autocommit() {
            super::as_storage_transaction(|| connection.execute_batch("ROLLBACK"))
                .context("private command rollback failed; rebuild is required")?;
        }
        Ok(())
    }

    pub(crate) fn geometry(&self, max_image_bytes: u64) -> Result<(u64, u32)> {
        let connection = self.framework();
        ensure!(
            connection.is_autocommit(),
            "cannot freeze an active command transaction"
        );
        let size: u32 = connection.query_row("PRAGMA page_size", [], |r| r.get(0))?;
        let pages: u64 = connection.query_row("PRAGMA page_count", [], |r| r.get(0))?;
        let length = pages
            .checked_mul(size as u64)
            .context("image length overflow")?;
        ensure!(
            length > 0 && length <= max_image_bytes,
            "private image exceeds its bound"
        );
        Ok((length, size))
    }
}

pub(super) fn limit_command_connection(
    connection: &Connection,
    max_value_bytes: Option<i32>,
) -> Result<()> {
    // SAFETY: these policies are applied to an exclusively owned connection
    // before exposing it to application code.
    unsafe {
        let handle = connection.handle();
        if let Some(limits) = crate::application::limits::current().sql.connection {
            for (category, limit) in super::sqlite_limit_categories(limits) {
                ffi::sqlite3_limit(handle, category, limit);
            }
        }
        if let Some(limit) = max_value_bytes {
            let current = ffi::sqlite3_limit(handle, ffi::SQLITE_LIMIT_LENGTH, -1);
            ffi::sqlite3_limit(handle, ffi::SQLITE_LIMIT_LENGTH, current.min(limit));
        }
        ffi::sqlite3_limit(handle, ffi::SQLITE_LIMIT_ATTACHED, 0);
        ffi::sqlite3_limit(handle, ffi::SQLITE_LIMIT_WORKER_THREADS, 0);
        ensure!(
            ffi::sqlite3_db_config(
                handle,
                ffi::SQLITE_DBCONFIG_DEFENSIVE,
                1,
                std::ptr::null_mut::<i32>()
            ) == ffi::SQLITE_OK,
            "cannot enable defensive command SQLite"
        );
    }
    Ok(())
}

pub(super) fn authorize_command(context: AuthContext<'_>) -> Authorization {
    if super::authorize_sql(context) != Authorization::Allow {
        return Authorization::Deny;
    }
    if !super::USER_SQL.with(std::cell::Cell::get) {
        return Authorization::Allow;
    }
    match context.action {
        AuthAction::Pragma { .. } => Authorization::Deny,
        AuthAction::Function { function_name }
            if matches!(
                function_name.to_ascii_lowercase().as_str(),
                "random"
                    | "randomblob"
                    | "date"
                    | "time"
                    | "datetime"
                    | "julianday"
                    | "strftime"
                    | "unixepoch"
                    | "timediff"
                    | "current_date"
                    | "current_time"
                    | "current_timestamp"
            ) =>
        {
            Authorization::Deny
        }
        _ => Authorization::Allow,
    }
}
