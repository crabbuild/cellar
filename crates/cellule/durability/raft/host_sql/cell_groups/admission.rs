// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use cellule_logic::{
    cell_group::CellId,
    consensus::{ClusterId, NamespaceId},
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::AtomicUsize;
use std::sync::{Mutex, Weak};

type LogicalCell = (ClusterId, NamespaceId, CellId);

/// A received refusal from one finite admission bank, before SQL enqueue.
/// This pins only bounded admission metadata; it grants no physical credit.
pub(crate) struct SqlCapacityWait {
    bank: Weak<Budget>,
    bytes: usize,
    node_turn: Option<Arc<tokio::sync::Mutex<()>>>,
}

/// Only the node bank can be claimed before renewing authority. Never
/// pin a writer, group or physical workspace while waiting on another bank.
pub(crate) struct SqlStageCredit {
    bank: Weak<Budget>,
    bytes: usize,
    permit: Permit,
}

impl SqlCapacityWait {
    /// Claim returned node credit in strict FIFO order before repeating route
    /// and SQL admission. Equal-size node claimants additionally serialize on
    /// a per-size turn lock so cancellation wakes the next waiter cleanly while
    /// different sizes make independent progress.
    pub(crate) async fn retry(&self, claim_node: bool) -> Option<SqlStageCredit> {
        let Some(turn) = self.node_turn.as_ref().filter(|_| claim_node) else {
            self.released().await;
            return None;
        };
        let _turn = turn.lock().await;
        let bank = self.bank.upgrade()?;
        let permit = bank.acquire_fifo(self.bytes).await?;
        Some(SqlStageCredit {
            bank: self.bank.clone(),
            bytes: self.bytes,
            permit,
        })
    }

    pub(crate) async fn released(&self) {
        let Some(bank) = self.bank.upgrade() else {
            // The old bank has no owner or credit left. The next admission
            // still checks the current bank and authority under their locks.
            return;
        };
        loop {
            let mut changed = std::pin::pin!(bank.wake.notified());
            changed.as_mut().enable();
            // Register before inspecting both dimensions. Another waiter may
            // have consumed a stored notification after this refusal, without
            // consuming all the credit this request can use.
            let (bytes, items) = bank.usage();
            let (max_bytes, max_items) = bank.capacity();
            if items < max_items
                && bytes
                    .checked_add(self.bytes)
                    .is_some_and(|n| n <= max_bytes)
            {
                return;
            }
            changed.await;
        }
    }
}

pub(super) struct Failure {
    pub error: ExecutionError,
    pub wait: Option<SqlCapacityWait>,
}

impl Failure {
    fn terminal(error: ExecutionError) -> Self {
        Self { error, wait: None }
    }

    fn capacity(
        bank: &Arc<Budget>,
        bytes: usize,
        node_turn: Option<Arc<tokio::sync::Mutex<()>>>,
    ) -> Self {
        let (max_bytes, max_items) = bank.capacity();
        Self {
            error: overloaded(),
            // A request that cannot fit by itself must refuse immediately.
            wait: (bytes <= max_bytes && max_items != 0).then(|| SqlCapacityWait {
                bank: Arc::downgrade(bank),
                bytes,
                node_turn,
            }),
        }
    }
}

pub(super) struct Admission {
    lease: Arc<crate::raft::storage::SqlPoolLease>,
    node: Arc<Budget>,
    limits: CellSqlLimits,
    state: Mutex<State>,
    max_retired_groups: usize,
    writers: tokio::sync::watch::Sender<()>,
    performance: Arc<crate::raft::performance::Registry>,
}

#[derive(Default)]
struct State {
    closed: bool,
    retry_turns: BTreeMap<usize, Weak<tokio::sync::Mutex<()>>>,
    cells: BTreeSet<LogicalCell>,
    writers: BTreeMap<LogicalCell, Weak<WriterGate>>,
    groups: BTreeMap<GroupHistory, Weak<Budget>>,
    retired: BTreeSet<GroupHistory>,
}

struct WriterGate {
    semaphore: Arc<tokio::sync::Semaphore>,
    waiting: AtomicUsize,
}

pub(super) struct Waiting(Arc<WriterGate>);

impl Drop for Waiting {
    fn drop(&mut self) {
        self.0.waiting.fetch_sub(1, Ordering::AcqRel);
    }
}

pub(super) struct Bytes {
    _lease: Arc<crate::raft::storage::SqlPoolLease>,
    _node: Permit,
    _group: Permit,
}

/// Queue and physical workspace preparation hold only the request and
/// result allowance. The full capture must fit before the executor opens.
#[cfg(test)]
#[derive(Clone, Copy)]
pub(super) struct CaptureCharge {
    pub queued: usize,
    pub full: usize,
}

impl Bytes {
    #[cfg(test)]
    pub(super) fn grow_capture(
        bytes: &mut Arc<Self>,
        charge: CaptureCharge,
    ) -> Result<(), ExecutionError> {
        let unique =
            Arc::get_mut(bytes).ok_or(ExecutionError::Invalid("shared capture admission"))?;
        if !unique._node.grow_to(charge.full) {
            return Err(overloaded());
        }
        if !unique._group.grow_to(charge.full) {
            if !unique._node.shrink_to(charge.queued) {
                return Err(ExecutionError::Invalid("SQL capture rollback"));
            }
            return Err(overloaded());
        }
        Ok(())
    }

    /// Only a joined, uniquely owned immutable result may refund operation
    /// items. Shared physical owners keep both banks active; all bytes and the
    /// SQL pool lease remain charged in the original allocation until drop.
    pub fn retain_joined(bytes: &mut Arc<Self>) {
        if let Some(unique) = Arc::get_mut(bytes) {
            unique._node.retain_in_place();
            unique._group.retain_in_place();
        }
    }

    pub fn shrink(bytes: &mut Arc<Self>, retained: usize) -> Result<(), ExecutionError> {
        let unique =
            Arc::get_mut(bytes).ok_or(ExecutionError::Invalid("shared capture admission"))?;
        if !unique._node.shrink_to(retained) || !unique._group.shrink_to(retained) {
            return Err(ExecutionError::Invalid("retained SQL output bound"));
        }
        Ok(())
    }

    /// Charge incremental memory growth before allocating capture/preview
    /// buffers. If the group bank refuses, rolls back any node-bank growth.
    pub fn grow_at_least(bytes: &mut Arc<Self>, required: usize) -> Result<(), ExecutionError> {
        let unique =
            Arc::get_mut(bytes).ok_or(ExecutionError::Invalid("shared capture admission"))?;
        let previous = unique._node.bytes();
        if required <= previous {
            return Ok(());
        }
        if !unique._node.grow_at_least(required) {
            return Err(overloaded());
        }
        if !unique._group.grow_at_least(required) {
            let _ = unique._node.shrink_to(previous);
            return Err(overloaded());
        }
        Ok(())
    }

    /// Adjust a uniquely owned reservation up or down to an exact post-capture
    /// retained bound, refunding transient staging capacity when smaller.
    pub fn adjust(bytes: &mut Arc<Self>, target: usize) -> Result<(), ExecutionError> {
        let current = Arc::get_mut(bytes)
            .ok_or(ExecutionError::Invalid("shared capture admission"))?
            ._node
            .bytes();
        if target <= current {
            Self::shrink(bytes, target)
        } else {
            Self::grow_at_least(bytes, target)
        }
    }
}

pub(super) struct CellLease {
    owner: Arc<Admission>,
    cell: LogicalCell,
    group: GroupHistory,
    held: bool,
    gate: Arc<WriterGate>,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
    waiting: Option<
        futures_util::future::BoxFuture<
            'static,
            Result<tokio::sync::OwnedSemaphorePermit, tokio::sync::AcquireError>,
        >,
    >,
}

impl CellLease {
    pub(super) fn park(&mut self) -> Result<(), ExecutionError> {
        let mut state = self.owner.state.lock().map_err(|_| unavailable())?;
        if !self.held || !state.cells.remove(&self.cell) {
            return Err(ExecutionError::Invalid("cell writer lease is not held"));
        }
        self.held = false;
        drop(state);
        self.permit.take();
        self.owner.writers.send_replace(());
        Ok(())
    }

    pub(super) fn contended(&self) -> bool {
        self.gate.waiting.load(Ordering::Acquire) != 0
    }

    pub(super) fn resuming(&self) -> bool {
        self.waiting.is_some()
    }

    pub(super) fn resume(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), ExecutionError>> {
        use std::task::Poll;
        if self.held {
            return Poll::Ready(Ok(()));
        }
        {
            let state = self.owner.state.lock().map_err(|_| unavailable())?;
            if state.closed || state.retired.contains(&self.group) {
                return Poll::Ready(Err(unavailable()));
            }
        }
        if self.waiting.is_none() {
            self.gate.waiting.fetch_add(1, Ordering::AcqRel);
            let waiting = Waiting(self.gate.clone());
            self.waiting = Some(Box::pin(async move {
                let semaphore = waiting.0.semaphore.clone();
                let _waiting = waiting;
                semaphore.acquire_owned().await
            }));
        }
        let permit = match self
            .waiting
            .as_mut()
            .ok_or_else(unavailable)?
            .as_mut()
            .poll(cx)
        {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(result) => result.map_err(|_| unavailable())?,
        };
        self.waiting = None;
        let mut state = self.owner.state.lock().map_err(|_| unavailable())?;
        if state.closed || state.retired.contains(&self.group) {
            return Poll::Ready(Err(unavailable()));
        }
        if !state.cells.insert(self.cell.clone()) {
            return Poll::Ready(Err(ExecutionError::Invalid("writer gate and lease differ")));
        }
        self.permit = Some(permit);
        self.held = true;
        Poll::Ready(Ok(()))
    }
}

impl Drop for CellLease {
    fn drop(&mut self) {
        let released = self.held
            && self
                .owner
                .state
                .lock()
                .is_ok_and(|mut state| state.cells.remove(&self.cell));
        self.waiting.take();
        self.permit.take();
        if let Ok(mut state) = self.owner.state.lock() {
            if state.writers.get(&self.cell).is_some_and(|gate| {
                gate.strong_count() == 1 && gate.ptr_eq(&Arc::downgrade(&self.gate))
            }) {
                state.writers.remove(&self.cell);
            }
        }
        if released {
            self.owner.writers.send_replace(());
        }
    }
}

impl Admission {
    /// A synchronous pre-enqueue refusal can also depend on a parked writer.
    /// Keep that dependency visible until its original waiter retries/cancels;
    /// this schedules yielding and grants no SQL admission or authority.
    pub(super) fn note_writer_wait(
        &self,
        cell: &CellHistory,
    ) -> Result<Option<Waiting>, ExecutionError> {
        let state = self.state.lock().map_err(|_| unavailable())?;
        if state.closed {
            return Err(unavailable());
        }
        let key = (cell.cluster, cell.namespace, cell.cell.clone());
        let Some(gate) = state.writers.get(&key).and_then(Weak::upgrade) else {
            return Ok(None);
        };
        gate.waiting.fetch_add(1, Ordering::AcqRel);
        Ok(Some(Waiting(gate)))
    }

    /// Local writer release need not produce another Raft apply notification.
    pub(super) fn writer_progress(&self) -> tokio::sync::watch::Receiver<()> {
        self.writers.subscribe()
    }

    pub fn limits(&self) -> CellSqlLimits {
        self.limits
    }

    pub fn new(
        limits: CellSqlLimits,
        lease: Arc<crate::raft::storage::SqlPoolLease>,
        max_retired_groups: usize,
        performance: Arc<crate::raft::performance::Registry>,
    ) -> Arc<Self> {
        Arc::new(Self {
            lease,
            max_retired_groups,
            node: Budget::new(limits.node_bytes, limits.max_pending_cells),
            limits,
            state: Mutex::new(State::default()),
            writers: tokio::sync::watch::channel(()).0,
            performance,
        })
    }

    pub fn reserve(
        self: &Arc<Self>,
        cell: &CellHistory,
        group: GroupHistory,
        bytes: usize,
    ) -> Result<(CellLease, Arc<Bytes>), ExecutionError> {
        self.reserve_stage(cell, group, bytes)
            .map_err(|failure| failure.error)
    }

    pub(super) fn reserve_stage(
        self: &Arc<Self>,
        cell: &CellHistory,
        group: GroupHistory,
        bytes: usize,
    ) -> Result<(CellLease, Arc<Bytes>), Failure> {
        self.reserve_retry(cell, group, bytes, None)
    }

    pub(super) fn reserve_retry(
        self: &Arc<Self>,
        cell: &CellHistory,
        group: GroupHistory,
        bytes: usize,
        credit: Option<SqlStageCredit>,
    ) -> Result<(CellLease, Arc<Bytes>), Failure> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| Failure::terminal(unavailable()))?;
        let key = (cell.cluster, cell.namespace, cell.cell.clone());
        let gate = Self::writer(&mut state, &key);
        let permit = gate
            .semaphore
            .clone()
            .try_acquire_owned()
            .map_err(|error| {
                Failure::terminal(match error {
                    tokio::sync::TryAcquireError::NoPermits => ExecutionError::Busy,
                    tokio::sync::TryAcquireError::Closed => unavailable(),
                })
            })?;
        // Reserve only the initial stage estimate. Capture growth charges
        // the observed LTX size against both banks before preparation.
        let bytes = self.reserve_bytes(&mut state, group, bytes, credit)?;
        state.cells.insert(key.clone());
        Ok((
            CellLease {
                owner: self.clone(),
                cell: key,
                group,
                held: true,
                gate,
                permit: Some(permit),
                waiting: None,
            },
            bytes,
        ))
    }

    fn writer(state: &mut State, cell: &LogicalCell) -> Arc<WriterGate> {
        state.writers.retain(|_, gate| gate.strong_count() != 0);
        let gate = state
            .writers
            .get(cell)
            .and_then(Weak::upgrade)
            .unwrap_or_else(|| {
                Arc::new(WriterGate {
                    semaphore: Arc::new(tokio::sync::Semaphore::new(1)),
                    waiting: AtomicUsize::new(0),
                })
            });
        state.writers.insert(cell.clone(), Arc::downgrade(&gate));
        gate
    }

    /// Byte/item admission bounds every queued writer before it waits. Semaphore
    /// cancellation removes its FIFO position; idle cells retain no gate.
    pub async fn reserve_queued(
        self: &Arc<Self>,
        cell: &CellHistory,
        group: GroupHistory,
        bytes: usize,
    ) -> Result<(CellLease, Arc<Bytes>), Failure> {
        let (mut lease, bytes) = {
            let mut state = self
                .state
                .lock()
                .map_err(|_| Failure::terminal(unavailable()))?;
            let bytes = self.reserve_bytes(&mut state, group, bytes, None)?;
            let key = (cell.cluster, cell.namespace, cell.cell.clone());
            let gate = Self::writer(&mut state, &key);
            (
                CellLease {
                    owner: self.clone(),
                    cell: key,
                    group,
                    held: false,
                    gate,
                    permit: None,
                    waiting: None,
                },
                bytes,
            )
        };
        std::future::poll_fn(|cx| lease.resume(cx))
            .await
            .map_err(Failure::terminal)?;
        Ok((lease, bytes))
    }

    pub fn close(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.closed = true;
            for gate in state.writers.values().filter_map(Weak::upgrade) {
                gate.semaphore.close();
            }
        }
    }

    pub fn reserve_read(
        &self,
        group: GroupHistory,
        bytes: usize,
    ) -> Result<Arc<Bytes>, ExecutionError> {
        let mut state = self.state.lock().map_err(|_| unavailable())?;
        self.reserve_bytes(&mut state, group, bytes, None)
            .map_err(|failure| {
                if matches!(
                    failure.error,
                    ExecutionError::Refused(CommandFailure::Overloaded)
                ) {
                    self.performance.increment(
                        crate::raft::performance::Counter::SqlReadAdmissionRefusals,
                        1,
                    );
                }
                failure.error
            })
    }

    // Bound metadata even when every caller asks for a different size.
    // Overflow still competes directly for credit under the existing limits.
    fn retry_turn(&self, state: &mut State, bytes: usize) -> Arc<tokio::sync::Mutex<()>> {
        if let Some(turn) = state.retry_turns.get(&bytes).and_then(Weak::upgrade) {
            return turn;
        }
        let turn = Arc::new(tokio::sync::Mutex::new(()));
        if state.retry_turns.len() >= self.limits.max_pending_cells {
            state.retry_turns.retain(|_, weak| weak.strong_count() != 0);
        }
        if state.retry_turns.len() < self.limits.max_pending_cells {
            state.retry_turns.insert(bytes, Arc::downgrade(&turn));
        }
        turn
    }

    fn reserve_bytes(
        &self,
        state: &mut State,
        group: GroupHistory,
        bytes: usize,
        credit: Option<SqlStageCredit>,
    ) -> Result<Arc<Bytes>, Failure> {
        if state.closed || state.retired.contains(&group) {
            return Err(Failure::terminal(ExecutionError::Refused(
                CommandFailure::Unavailable,
            )));
        }
        let node = if let Some(credit) = credit {
            if credit.bytes != bytes || !credit.bank.ptr_eq(&Arc::downgrade(&self.node)) {
                return Err(Failure::terminal(ExecutionError::Invalid(
                    "SQL retry credit",
                )));
            }
            credit.permit
        } else {
            self.node.acquire(bytes).ok_or_else(|| {
                self.performance.increment(
                    crate::raft::performance::Counter::SqlNodeAdmissionRefusals,
                    1,
                );
                tracing::debug!(
                    target: "cellule::raft::sql_admission",
                    bank = "node",
                    bytes,
                    usage = ?self.node.usage(),
                    capacity = ?self.node.capacity(),
                    "SQL reservation refused"
                );
                Failure::capacity(&self.node, bytes, Some(self.retry_turn(state, bytes)))
            })?
        };
        // Reclaim metadata only, never authority or pending physical ownership.
        state.groups.retain(|_, budget| budget.strong_count() != 0);
        let group_budget = state
            .groups
            .get(&group)
            .and_then(Weak::upgrade)
            .unwrap_or_else(|| {
                Budget::new(self.limits.group_bytes, self.limits.group_pending_cells)
            });
        let group_permit = group_budget.acquire(bytes).ok_or_else(|| {
            self.performance.increment(
                crate::raft::performance::Counter::SqlGroupAdmissionRefusals,
                1,
            );
            tracing::debug!(
                target: "cellule::raft::sql_admission",
                bank = "group",
                bytes,
                usage = ?group_budget.usage(),
                capacity = ?group_budget.capacity(),
                "SQL reservation refused"
            );
            Failure::capacity(&group_budget, bytes, None)
        })?;
        state.groups.insert(group, Arc::downgrade(&group_budget));
        Ok(Arc::new(Bytes {
            _lease: self.lease.clone(),
            _node: node,
            _group: group_permit,
        }))
    }

    pub(super) fn may_prefetch(&self, group: GroupHistory) -> Result<bool, ExecutionError> {
        let state = self.state.lock().map_err(|_| unavailable())?;
        Ok(!state.closed && !state.retired.contains(&group))
    }

    /// Seal this history's admission under the same lock as reservation. A
    /// retained response/producer stays charged after its caller disconnects.
    pub fn retire(&self, group: GroupHistory) -> Result<bool, ExecutionError> {
        let mut state = self.state.lock().map_err(|_| unavailable())?;
        if !state.retired.contains(&group) && state.retired.len() >= self.max_retired_groups {
            return Err(overloaded());
        }
        let newly_retired = state.retired.insert(group);
        let drained = state
            .groups
            .get(&group)
            .is_none_or(|budget| budget.strong_count() == 0);
        drop(state);
        if newly_retired {
            // Waiting invocations must recheck authority and release their
            // metadata pins; retirement does not refund physical credits.
            self.writers.send_replace(());
        }
        Ok(drained)
    }

    pub(super) fn release_reclaimed_group(
        &self,
        group: GroupHistory,
    ) -> Result<(), ExecutionError> {
        let mut state = self.state.lock().map_err(|_| unavailable())?;
        if state
            .groups
            .get(&group)
            .is_some_and(|budget| budget.strong_count() != 0)
        {
            return Err(ExecutionError::Busy);
        }
        state.groups.remove(&group);
        state.retired.remove(&group);
        Ok(())
    }

    pub fn usage(&self) -> Result<(usize, usize, usize), ExecutionError> {
        let cells = self.state.lock().map_err(|_| unavailable())?.cells.len();
        let (bytes, reservations) = self.node.usage();
        Ok((cells, bytes, reservations))
    }
}

#[cfg(all(test, not(cellule_internal_tests)))]
#[path = "admission_tests.rs"]
mod tests;
