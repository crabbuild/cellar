// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::native_worker::Ready;
use futures_util::FutureExt;
use std::task::Poll;

const ACTIVE: u8 = 0;
const COMMITTED: u8 = 1;
const ROLLED_BACK: u8 = 2;

/// The exact storage view passed to a transaction or savepoint callback.
/// Scoped primitive handles acquired here expire when the boundary closes.
#[derive(Clone)]
pub struct TransactionStorage {
    storage: Storage,
}

impl TransactionStorage {
    /// Access the ordinary storage API through this same transaction view.
    pub fn storage(&self) -> &Storage {
        &self.storage
    }

    /// Access this cell's opted-in KV capability.
    pub fn kv(&self) -> cell_storage::Result<cell_storage::Kv> {
        self.storage.cell_kv()
    }

    /// Access this cell's opted-in SQL capability.
    pub fn sql(&self) -> cell_storage::Result<cell_storage::Sql> {
        self.storage.cell_sql()
    }

    /// Access this cell's opted-in filesystem capability.
    pub fn fs(&self) -> filesystem::Result<filesystem::Filesystem> {
        self.storage.fs()
    }

    /// Access this cell's opted-in workflow capability.
    pub fn workflow(&self) -> cell_workflow::Result<cell_workflow::Workflows> {
        self.storage.cell_workflows()
    }
}

impl std::ops::Deref for TransactionStorage {
    type Target = Storage;

    fn deref(&self) -> &Storage {
        &self.storage
    }
}

/// Reserve slots at the call boundary, rather than when a waiting gate wakes.
/// The completion lives inside the scheduled work and releases on every exit.
#[derive(Default)]
pub(super) struct Queue(Arc<Mutex<std::collections::VecDeque<Queued>>>);

struct Queued {
    id: Arc<()>,
    finished: bool,
    start: Option<tokio::sync::oneshot::Sender<Result<(), String>>>,
    done: tokio::sync::oneshot::Sender<Result<(), String>>,
}

pub(super) struct Slot {
    queue: Arc<Mutex<std::collections::VecDeque<Queued>>>,
    id: Arc<()>,
    pub(super) admission: Ready,
}

impl Queue {
    pub(super) fn reserve(&self) -> (Slot, Ready) {
        let (done, receive) = tokio::sync::oneshot::channel();
        let ready: Ready = async move {
            // Abandoning a slot still advances the queue. The input gate owns
            // retirement/failure, so a slot never transfers that failure to
            // a later transaction by itself.
            let _ = receive.await;
            Ok(())
        }
        .boxed()
        .shared();
        let (start, receive_start) = tokio::sync::oneshot::channel();
        let admission: Ready = async move {
            receive_start
                .await
                .map_err(|_| "native transaction slot was abandoned".to_string())?
        }
        .boxed()
        .shared();
        let id = Arc::new(());
        let mut queue = self.0.lock().unwrap();
        let start = if queue.is_empty() {
            let _ = start.send(Ok(()));
            None
        } else {
            Some(start)
        };
        queue.push_back(Queued {
            id: id.clone(),
            finished: false,
            start,
            done,
        });
        (
            Slot {
                queue: self.0.clone(),
                id,
                admission,
            },
            ready,
        )
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        let mut signals = Vec::new();
        let mut queue = self.queue.lock().unwrap();
        if let Some(slot) = queue
            .iter_mut()
            .find(|slot| Arc::ptr_eq(&slot.id, &self.id))
        {
            slot.finished = true;
        }
        // A cancelled queued slot cannot let a later one skip its active
        // predecessor. Advance completed slots iteratively, avoiding a deep
        // chain of futures after many cancelled reservations.
        while queue.front().is_some_and(|slot| slot.finished) {
            signals.push(queue.pop_front().unwrap().done);
        }
        if let Some(slot) = queue.front_mut() {
            if let Some(start) = slot.start.take() {
                signals.push(start);
            }
        }
        drop(queue);
        for signal in signals {
            let _ = signal.send(Ok(()));
        }
    }
}

pub(crate) struct Transaction {
    status: AtomicU8,
    closed: AtomicBool,
    parent: Option<Arc<Transaction>>,
    savepoint: String,
    nested: bool,
    asynchronous: bool,
    queue: Queue,
    pending: Mutex<Vec<Ready>>,
    filesystem_work: Mutex<(usize, usize)>,
}

impl Transaction {
    /// Charge executed work across savepoint ancestors too. Rolling back a
    /// child does not refund work the isolate already performed.
    pub(crate) fn charge_filesystem(
        &self,
        operations: usize,
        bytes: usize,
        limits: crate::application::filesystem::FilesystemLimits,
    ) -> crate::application::filesystem::Result<()> {
        use crate::application::filesystem::{Errno, Error};
        let mut current = Some(self);
        while let Some(transaction) = current {
            transaction.check_active().map_err(|_| Error::affinity())?;
            let mut used = transaction.filesystem_work.lock().unwrap();
            let total = (
                used.0.saturating_add(operations),
                used.1.saturating_add(bytes),
            );
            if total.0 > limits.max_transaction_operations || total.1 > limits.max_transaction_bytes
            {
                return Err(Error::new(
                    Errno::EDQUOT,
                    "filesystem transaction work budget exhausted",
                )
                .with_code("TransactionWorkLimit"));
            }
            *used = total;
            current = transaction.parent.as_deref();
        }
        Ok(())
    }

    pub(crate) fn check_active(&self) -> Result<()> {
        let mut current = Some(self);
        let mut committed = false;
        while let Some(transaction) = current {
            match transaction.status.load(Ordering::Acquire) {
                ROLLED_BACK => anyhow::bail!("Cannot use a rolled back transaction"),
                COMMITTED => committed = true,
                _ => {}
            }
            current = transaction.parent.as_deref();
        }
        anyhow::ensure!(!committed, "Cannot use a transaction that has already committed; did you move it outside the closure?");
        Ok(())
    }

    pub(crate) fn retain_block(&self, ready: Ready) -> Result<()> {
        self.check_active()?;
        anyhow::ensure!(
            self.asynchronous,
            "asynchronous blocks cannot start inside transaction_sync"
        );
        self.pending.lock().unwrap().push(ready);
        Ok(())
    }

    fn ancestor_closed(&self) -> bool {
        let mut parent = self.parent.as_deref();
        while let Some(transaction) = parent {
            if transaction.closed.load(Ordering::Acquire) {
                return true;
            }
            parent = transaction.parent.as_deref();
        }
        false
    }

    fn control(&self, storage: &Storage, action: &str) -> Result<()> {
        // Cleanup needs its original connection after a failed critical
        // section. It ignores the failure flag, never activation identity.
        let scope = storage.installed_data_scope()?;
        if matches!(&storage.0, Owner::RaftCommand(_)) {
            return crate::storage::transaction_control(scope, action, true, &self.savepoint)
                .map(|_| ())
                .map_err(anyhow::Error::msg);
        }
        crate::native_worker::transaction_control(scope, action, self.nested, &self.savepoint)
    }

    async fn drain(&self) {
        loop {
            let pending = std::mem::take(&mut *self.pending.lock().unwrap());
            if pending.is_empty() {
                break;
            }
            for child in pending {
                let _ = child.await;
            }
        }
    }
}

/// The active helper view is installed only while its callback is polling.
/// Another future belonging to the same event cannot borrow it across awaits.
pub(crate) struct Current {
    owner: Owner,
    previous: Option<Arc<Transaction>>,
}

impl Current {
    pub(crate) fn enter(view: &Storage) -> Self {
        let previous = std::mem::replace(
            &mut *view.resources().transaction.lock().unwrap(),
            view.1.clone(),
        );
        Self {
            owner: view.0.clone(),
            previous,
        }
    }
}

impl Drop for Current {
    fn drop(&mut self) {
        *self.owner.resources().transaction.lock().unwrap() = self.previous.take();
    }
}

struct Guard {
    view: TransactionStorage,
    previous_open: Option<Arc<Transaction>>,
}

impl Guard {
    fn start(
        storage: &Storage,
        parent: Option<Arc<Transaction>>,
        asynchronous: bool,
    ) -> Result<Self> {
        storage.data_activation_scope()?;
        if let Some(parent) = &parent {
            parent.check_active()?;
        }
        let resources = storage.resources();
        let previous_open = resources.open_transaction.lock().unwrap().clone();
        anyhow::ensure!(
            match (&previous_open, &parent) {
                (None, None) => true,
                (Some(open), Some(parent)) => Arc::ptr_eq(open, parent),
                _ => false,
            },
            "native transaction does not own the innermost savepoint"
        );
        let serial = resources.transaction_serial.fetch_add(1, Ordering::Relaxed);
        let transaction = Arc::new(Transaction {
            status: AtomicU8::new(ACTIVE),
            closed: AtomicBool::new(false),
            nested: parent.is_some(),
            parent,
            savepoint: format!("cells_tx_{serial}"),
            asynchronous,
            queue: Queue::default(),
            pending: Mutex::new(Vec::new()),
            filesystem_work: Mutex::new((0, 0)),
        });
        transaction.control(storage, "start")?;
        *resources.open_transaction.lock().unwrap() = Some(transaction.clone());
        Ok(Self {
            view: TransactionStorage {
                storage: Storage(storage.0.clone(), Some(transaction), storage.2),
            },
            previous_open,
        })
    }

    fn finish(self) -> Result<()> {
        let transaction = self.view.1.as_ref().expect("transaction view");
        if transaction.closed.load(Ordering::Acquire) {
            return Ok(());
        }
        let action = if transaction.status.load(Ordering::Acquire) == ROLLED_BACK {
            "rollback"
        } else {
            "commit"
        };
        if action == "commit" {
            self.view.data_activation_scope()?;
        }
        transaction.control(&self.view, action)?;
        transaction.closed.store(true, Ordering::Release);
        if action == "commit" {
            transaction.status.store(COMMITTED, Ordering::Release);
        }
        Ok(())
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        let transaction = self.view.1.as_ref().expect("transaction view");
        if !transaction.closed.load(Ordering::Acquire) {
            // An outer rollback destroys its children's savepoints. A child
            // cancelled afterwards must not roll back the next transaction.
            if !transaction.ancestor_closed()
                && !self.view.resources().retired.load(Ordering::Acquire)
            {
                if let Err(error) = transaction.control(&self.view, "rollback") {
                    let reason = format!("a transaction rollback failed: {error}");
                    if let Ok(scope) = self.view.installed_data_scope() {
                        crate::storage::poison_transaction(scope, reason.clone());
                    }
                    if let Ok(activation) = self.view.native_activation() {
                        activation.fail(reason);
                    }
                }
            }
            transaction.status.store(ROLLED_BACK, Ordering::Release);
            transaction.closed.store(true, Ordering::Release);
        }
        let mut open = self.view.resources().open_transaction.lock().unwrap();
        let mut current = open.as_ref();
        let mut owns = false;
        while let Some(layer) = current {
            if Arc::ptr_eq(layer, transaction) {
                owns = true;
                break;
            }
            current = layer.parent.as_ref();
        }
        if owns {
            *open = self
                .previous_open
                .take()
                .filter(|previous| !previous.closed.load(Ordering::Acquire));
        }
    }
}

async fn callback_result<T, F, Fut>(view: TransactionStorage, callback: F) -> Result<T>
where
    F: FnOnce(TransactionStorage) -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let future = {
        let _current = Current::enter(&view);
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| callback(view.clone())))
            .map_err(crate::native_worker::panic_error)?
    };
    let mut future = std::pin::pin!(future);
    futures_util::future::poll_fn(|cx| {
        let _current = Current::enter(&view);
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| future.as_mut().poll(cx)))
            .unwrap_or_else(|panic| Poll::Ready(Err(crate::native_worker::panic_error(panic))))
    })
    .await
}

async fn run_transaction<T, F, Fut>(
    storage: Storage,
    parent: Option<Arc<Transaction>>,
    slot: Slot,
    callback: F,
) -> Result<T>
where
    F: FnOnce(TransactionStorage) -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let root = parent.is_none();
    let result = async {
        slot.admission.clone().await.map_err(anyhow::Error::msg)?;
        let guard = Guard::start(&storage, parent, true)?;
        let result = callback_result(guard.view.clone(), callback).await;
        guard.view.1.as_ref().unwrap().drain().await;
        match result {
            Ok(value) => {
                guard.finish()?;
                Ok(value)
            }
            Err(error) => {
                drop(guard);
                Err(error)
            }
        }
    }
    .await;
    if root && result.is_ok() {
        if let Owner::RaftCommand(resources) = &storage.0 {
            crate::storage::commit_raft_work(resources).await?;
        }
    }
    drop(slot);
    result
}

impl Storage {
    /// Queue an owned RPC checkpoint after preceding root transactions. The
    /// frame owner supplies the exact durability proof, even if the caller
    /// abandons this result future. Savepoints must remain atomic.
    pub(super) fn raft_sync(&self) -> HandlerFuture<()> {
        if let Owner::RaftCommand(authority) = &self.0 {
            if authority.facet {
                let prepared = self.write_scope().and_then(|_| {
                    anyhow::ensure!(
                        self.1.is_none(),
                        consensus::CommandFailure::UnsupportedCapability
                    );
                    Ok(crate::storage::raft_facet_turn::sync(authority))
                });
                return Box::pin(async move { prepared?.await });
            }
        }
        self.raft_sync_inner(false)
    }

    /// Framework gates can share the exact unchanged checkpoint of the current
    /// invocation. Public sync still requests its own checkpoint. A first gate,
    /// changed image or invalidated proof follows the ordinary proof path.
    pub(in crate::application) fn confirm_checkpoint(&self) -> HandlerFuture<()> {
        if self.is_raft() {
            self.raft_sync_inner(true)
        } else {
            self.sync()
        }
    }

    fn raft_sync_inner(&self, reuse_proven: bool) -> HandlerFuture<()> {
        let prepared = (|| -> Result<_> {
            self.write_scope()?;
            let Owner::RaftCommand(authority) = &self.0 else {
                anyhow::bail!(consensus::CommandFailure::UnsupportedCapability);
            };
            anyhow::ensure!(
                !authority.facet,
                consensus::CommandFailure::UnsupportedCapability
            );
            let resources = &authority.resources;
            anyhow::ensure!(
                self.1.is_none()
                    && resources.transaction.lock().unwrap().is_none()
                    && resources.open_transaction.lock().unwrap().is_none(),
                "storage.sync: open transaction; call sync() after the transaction commits"
            );
            let (slot, _) = resources.transaction_queue.reserve();
            let (send, receive) = tokio::sync::oneshot::channel();
            let storage = self.clone();
            let committer = authority.clone();
            let task = Box::pin(async move {
                let result = async {
                    slot.admission.clone().await.map_err(anyhow::Error::msg)?;
                    storage.write_scope()?;
                    if reuse_proven {
                        crate::storage::confirm_raft_checkpoint_work(&committer).await
                    } else {
                        crate::storage::commit_raft_work(&committer).await
                    }
                }
                .await;
                drop(slot);
                let _ = send.send(result);
                Ok(())
            });
            crate::storage::schedule_raft_work(authority, task)?;
            Ok(receive)
        })();
        Box::pin(async move {
            prepared?
                .await
                .map_err(|_| anyhow!("Raft storage sync was abandoned"))?
        })
    }

    /// Atomically commit synchronous work in this cell. A local commit is
    /// followed by the event's normal discovery and durability output gates.
    pub fn tx<T>(&self, callback: impl FnOnce(&TransactionStorage) -> Result<T>) -> Result<T> {
        self.transaction_sync(callback)
    }

    /// Hold the host input gate through an asynchronous transaction. Ordinary
    /// callback errors and panics roll back without resetting the cell. Root
    /// transactions reserve slots in call order; nested children finish before
    /// this boundary commits or rolls back, even if their futures are dropped.
    /// Within a Raft RPC each root callback waits for its independently applied
    /// checkpoint and required archive proof. Nested callbacks own savepoints
    /// within that root. A later RPC failure preserves already committed roots;
    /// retries of an unfinished invocation cannot reexecute those callbacks.
    /// Between proven roots, an invocation waiting without private SQL changes
    /// can yield to another request for the same cell. Its next poll opens the
    /// latest committed image under its original invocation and leader fence.
    /// An open transaction or private continuation retains exclusive ownership.
    pub fn transaction<T, F, Fut>(&self, context: &Context, callback: F) -> HandlerFuture<T>
    where
        T: Send + 'static,
        F: FnOnce(TransactionStorage) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send + 'static,
    {
        let prepared = (|| -> Result<_> {
            let raft = if let Owner::RaftCommand(resources) = &self.0 {
                anyhow::ensure!(
                    !resources.facet,
                    consensus::CommandFailure::UnsupportedCapability
                );
                let contextual = context
                    .raft_storage
                    .as_ref()
                    .ok_or_else(|| anyhow!("transaction context has no Raft invocation"))?;
                crate::storage::require_raft_command_storage(contextual, true)?;
                anyhow::ensure!(
                    Arc::ptr_eq(&contextual.resources, &resources.resources),
                    "transaction context belongs to another Raft invocation"
                );
                self.data_activation_scope()?;
                Some(resources.clone())
            } else {
                context.check_turn()?;
                self.activation_scope()?;
                let activation = self.native_activation()?;
                anyhow::ensure!(
                    context
                        .io
                        .native_activation
                        .as_ref()
                        .is_some_and(|installed| Arc::ptr_eq(installed, activation)),
                    "native transaction context belongs to another cell"
                );
                None
            };
            if let Some(view) = &self.1 {
                view.check_active()?;
            }
            let parent = self
                .resources()
                .transaction
                .lock()
                .unwrap()
                .clone()
                .or_else(|| self.1.clone());
            if let Some(parent) = &parent {
                parent.check_active()?;
                anyhow::ensure!(
                    parent.asynchronous,
                    "asynchronous transactions cannot start inside transaction_sync"
                );
            }
            let (slot, done) = parent.as_ref().map_or_else(
                || self.resources().transaction_queue.reserve(),
                |parent| parent.queue.reserve(),
            );
            if let Some(parent) = &parent {
                parent.pending.lock().unwrap().push(done);
            }
            Ok((parent, slot, raft))
        })();
        let (parent, slot, raft) = match prepared {
            Ok(prepared) => prepared,
            Err(error) => return Box::pin(async move { Err(error) }),
        };
        let storage = self.clone();
        if let Some(resources) = raft {
            let (send, receive) = tokio::sync::oneshot::channel();
            let task = Box::pin(async move {
                let result = run_transaction(storage, parent, slot, callback).await;
                let _ = send.send(result);
                Ok(())
            });
            if let Err(error) = crate::storage::schedule_raft_work(&resources, task) {
                return Box::pin(async move { Err(error) });
            }
            return Box::pin(async move {
                receive
                    .await
                    .map_err(|_| anyhow!("Raft transaction callback was abandoned"))?
            });
        }
        // Catch a transaction's failure inside the critical section, retaining
        // the original distinction between rollback and actor reset.
        let block = context.block_concurrency_while(move |_| async move {
            Ok(run_transaction(storage, parent, slot, callback).await)
        });
        Box::pin(async move { block.await? })
    }

    /// The callback executes within this poll and commits atomically on
    /// success. Errors and panics roll back; root helpers take the innermost
    /// active layer. An escaped view refuses use after its boundary.
    pub fn transaction_sync<T>(
        &self,
        callback: impl FnOnce(&TransactionStorage) -> Result<T>,
    ) -> Result<T> {
        self.write_scope()?;
        let parent = self
            .resources()
            .transaction
            .lock()
            .unwrap()
            .clone()
            .or_else(|| self.1.clone());
        let guard = Guard::start(self, parent, false)?;
        let result = {
            let _current = Current::enter(&guard.view);
            callback(&guard.view)?
        };
        guard.finish()?;
        Ok(result)
    }

    /// Mark this view terminal immediately. An asynchronous child can still
    /// own a savepoint, so defer the physical rollback until children drain.
    pub fn rollback(&self) -> Result<()> {
        let transaction = self
            .1
            .as_ref()
            .ok_or_else(|| anyhow!("rollback() must be called on a transaction"))?;
        if transaction.status.load(Ordering::Acquire) == ROLLED_BACK {
            return Ok(());
        }
        transaction.check_active()?;
        self.data_activation_scope()?;
        let mut current = self.resources().transaction.lock().unwrap().clone();
        let mut owned = false;
        while let Some(layer) = current {
            if Arc::ptr_eq(&layer, transaction) {
                owned = true;
                break;
            }
            current = layer.parent.clone();
        }
        anyhow::ensure!(
            owned,
            "rollback() is outside the active transaction callback"
        );
        if transaction.pending.lock().unwrap().is_empty() {
            self.check_transaction_authority()?;
            transaction.control(self, "rollback_explicit")?;
            transaction.closed.store(true, Ordering::Release);
        }
        transaction.status.store(ROLLED_BACK, Ordering::Release);
        Ok(())
    }
}
