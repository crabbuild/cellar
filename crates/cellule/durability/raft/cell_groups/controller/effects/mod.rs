// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One bounded node turn discovers committed work through the manifest index.
//! Cursors are hints per physical group; no cell owns a task, timer or cache.

mod binding_receipts;
mod turn;

use super::*;
use crate::application::consensus::RaftClass;
use crate::raft::budget::Budget;
use crate::raft::cell_groups::{CellGroupDispatcher, CellSqlOptions};
use crate::raft::effects::{scan::RecoveryScanPreference, RaftEffectOptions};
use cellule_logic::{
    cell_group::{CellHistory, CellId, GroupHistory},
    consensus::{ClusterId, LogIndex, NamespaceId},
};
use futures_util::{future::BoxFuture, stream::FuturesUnordered, FutureExt, StreamExt};
use std::collections::BTreeSet;
use std::ops::Bound::{Excluded, Included, Unbounded};

type SqlFactory = Arc<dyn Fn(&CellHistory) -> Result<CellSqlOptions, ExecutionError> + Send + Sync>;

/// A compiled namespace's effect adapter and explicit execution resources.
/// The factory runs on the owning execution domain's blocking service. It must
/// derive private paths from the complete cell history and must not spawn work.
/// Its captured configuration must be bounded independently of cell count.
pub struct CellGroupEffectRegistration {
    dispatcher: CellGroupDispatcher,
    options: RaftEffectOptions,
    sql: SqlFactory,
}

impl CellGroupEffectRegistration {
    pub fn new(
        dispatcher: CellGroupDispatcher,
        options: RaftEffectOptions,
        sql: impl Fn(&CellHistory) -> Result<CellSqlOptions, ExecutionError> + Send + Sync + 'static,
    ) -> Result<Self, CellGroupControllerError> {
        if !(10..=60_000).contains(&options.interval_ms)
            || !(1..=60_000).contains(&options.operation_timeout_ms)
            || !(1..=300_000).contains(&options.callback_timeout_ms)
            || options
                .operation_timeout_ms
                .checked_add(100)
                .is_none_or(|n| n > options.retry_window_ms)
            || options.retry_window_ms > 600_000
            || !(64 * 1024..=8 * 1024 * 1024).contains(&options.metadata_bytes)
        {
            return Err(CellGroupControllerError::Invalid("effect scheduler bounds"));
        }
        Ok(Self {
            dispatcher,
            options,
            sql: Arc::new(sql),
        })
    }
}

struct Registration {
    dispatcher: CellGroupDispatcher,
    class: Arc<RaftClass>,
    schema: [u8; 32],
    options: RaftEffectOptions,
    memory: Arc<Budget>,
    sql: SqlFactory,
}

pub(super) struct Config {
    namespaces: BTreeMap<(ClusterId, NamespaceId), Arc<Registration>>,
}

impl CellGroupController {
    pub(crate) fn require_host_effects(
        &self,
        dispatcher: &CellGroupDispatcher,
    ) -> Result<(), crate::raft::cell_groups::CellDispatchError> {
        use crate::raft::cell_groups::CellDispatchError;
        let (_, class, _) = dispatcher.host_binding()?;
        if !class.has_scheduled_work() {
            return Ok(());
        }
        let effects = self
            .handle
            .0
            .effects
            .lock()
            .map_err(|_| CellDispatchError::runtime(RuntimeError::Closed))?;
        if effects
            .as_ref()
            .and_then(|config| config.namespaces.get(&dispatcher.namespace()))
            .is_none_or(|entry| entry.schema != class.schema_digest())
        {
            return Err(CellDispatchError::execution(ExecutionError::Refused(
                cellule_logic::consensus::CommandFailure::UnsupportedCapability,
            )));
        }
        Ok(())
    }
}

impl CellGroupController {
    /// Install the node's bounded compiled effect registrations once. All local
    /// groups in these namespaces, including later registrations, participate.
    /// Commands retain ordinary admission and S3 settlement. A scan or delivery
    /// waiter cannot retire a pending command's physical SQL producer.
    pub fn configure_effects(
        &self,
        registrations: Vec<CellGroupEffectRegistration>,
    ) -> Result<(), CellGroupControllerError> {
        let shared = &self.handle.0;
        if registrations.is_empty() || registrations.len() > shared.limits.max_groups {
            return Err(CellGroupControllerError::Invalid("effect registrations"));
        }
        let mut namespaces = BTreeMap::new();
        for registration in registrations {
            let (namespace, class) = registration
                .dispatcher
                .effect_binding(&shared.domain)
                .map_err(|_| CellGroupControllerError::Invalid("effect dispatcher owner/class"))?;
            // Alarm discovery retains only Fire{id}; the payload stays on the
            // selected SQLite image until the bounded SQL callback loads it.
            if class.outbox_definition().is_some()
                && registration.options.metadata_bytes < 512 * 1024
            {
                return Err(CellGroupControllerError::Invalid(
                    "effect metadata capacity",
                ));
            }
            let dispatcher = registration
                .dispatcher
                .with_s3(self)
                .map_err(|_| CellGroupControllerError::Invalid("effect archive owner"))?;
            let key = (namespace.cluster, namespace.namespace);
            let registration = Arc::new(Registration {
                dispatcher,
                class,
                schema: namespace.schema_digest,
                options: registration.options,
                memory: Budget::new(registration.options.metadata_bytes, 1),
                sql: registration.sql,
            });
            if namespaces.insert(key, registration).is_some() {
                return Err(CellGroupControllerError::Invalid(
                    "duplicate effect namespace",
                ));
            }
        }
        let mut slot = shared
            .effects
            .lock()
            .map_err(|_| CellGroupControllerError::Closed)?;
        if slot.is_some() || shared.closing.load(Ordering::Acquire) {
            return Err(CellGroupControllerError::Invalid(
                "effect owner already configured/closed",
            ));
        }
        *slot = Some(Arc::new(Config { namespaces }));
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct Manager {
    group: Option<GroupHistory>,
    cells: BTreeMap<GroupHistory, CellId>,
    recovery_preference: BTreeMap<GroupHistory, RecoveryScanPreference>,
    hints: BTreeMap<GroupHistory, (LogIndex, Option<u64>)>,
    waiting: BTreeSet<(u64, GroupHistory)>,
    /// Groups whose last turn found them not ready, and the wall time of their
    /// `waiting` entry, which replaces the one at the hint's due time.
    deferred: BTreeMap<GroupHistory, u64>,
    ready: BTreeSet<GroupHistory>,
    next_at: u64,
    /// After a native callback is refused before its claim, no turn starts
    /// before this monotonic time, whatever slot releases occur meanwhile.
    paused_until: u64,
    jobs: FuturesUnordered<BoxFuture<'static, Completed>>,
}

pub(super) struct Completed {
    pub(super) group: GroupHistory,
    hint_position: LogIndex,
    cell: Option<CellId>,
    recovery_preference: RecoveryScanPreference,
    interval: u64,
    result: Result<bool, turn::Error>,
}

impl Manager {
    pub fn new(
        roster: &BTreeMap<GroupHistory, CellGroupApplier>,
    ) -> Result<Self, CellGroupControllerError> {
        let mut manager = Self::default();
        for applier in roster.values() {
            manager.register(applier)?;
        }
        Ok(manager)
    }

    pub fn register(&mut self, applier: &CellGroupApplier) -> Result<(), CellGroupControllerError> {
        let (position, next) = applier
            .effect_hint()
            .map_err(|error| CellGroupControllerError::Apply(Arc::new(error)))?;
        self.observe(applier.history(), position, next)
    }

    pub fn observe(
        &mut self,
        group: GroupHistory,
        position: LogIndex,
        next: Option<u64>,
    ) -> Result<(), CellGroupControllerError> {
        if let Some((old_position, old_next)) = self.hints.get(&group) {
            if position < *old_position {
                return Ok(());
            }
            if position == *old_position && next != *old_next {
                return Err(CellGroupControllerError::Invalid(
                    "conflicting effect hint at one apply boundary",
                ));
            }
            // Re-registration at the same apply boundary is no publication: a
            // deferred group still waits for its interval or a later entry.
            if position == *old_position && self.deferred.contains_key(&group) {
                return Ok(());
            }
            if let Some(old_next) = old_next {
                self.waiting.remove(&(*old_next, group));
            }
        }
        if let Some(until) = self.deferred.remove(&group) {
            self.waiting.remove(&(until, group));
        }
        self.ready.remove(&group);
        self.hints.insert(group, (position, next));
        if let Some(next) = next {
            self.waiting.insert((next, group));
        }
        Ok(())
    }

    /// Stop rediscovering a group until a later hint observation. The retained
    /// hint lets that observation replace this state as usual.
    fn dequeue(&mut self, group: &GroupHistory) {
        self.ready.remove(group);
        self.waiting.retain(|(_, waiting)| waiting != group);
        self.deferred.remove(group);
    }

    /// Keep a group that was not ready out of discovery until wall time
    /// `until` or its next publication, whichever comes first. Other groups
    /// stay discoverable. A group whose hint is due later keeps that time, and
    /// one with nothing due waits for its next publication.
    fn defer(&mut self, group: GroupHistory, until: u64) {
        self.ready.remove(&group);
        let Some(&(_, Some(next))) = self.hints.get(&group) else {
            return;
        };
        let at = self.deferred.remove(&group).unwrap_or(next);
        self.waiting.remove(&(at, group));
        let until = until.max(next);
        self.waiting.insert((until, group));
        self.deferred.insert(group, until);
    }

    /// Promote groups due at `wall`, including deferred groups whose interval
    /// has passed. Promotion is bounded per node turn.
    fn promote(&mut self, wall: u64) {
        for _ in 0..64 {
            let Some((at, group)) = self.waiting.first().copied() else {
                break;
            };
            if at > wall {
                break;
            }
            self.waiting.remove(&(at, group));
            self.deferred.remove(&group);
            self.ready.insert(group);
        }
    }

    pub fn remove(&mut self, group: &GroupHistory) {
        self.cells.remove(group);
        self.recovery_preference.remove(group);
        self.ready.remove(group);
        if let Some((_, Some(at))) = self.hints.remove(group) {
            self.waiting.remove(&(at, *group));
        }
        if let Some(until) = self.deferred.remove(group) {
            self.waiting.remove(&(until, *group));
        }
    }

    pub fn retiring(&mut self, group: GroupHistory) -> bool {
        self.remove(&group);
        !self.running() || self.group != Some(group)
    }

    pub fn running(&self) -> bool {
        !self.jobs.is_empty()
    }

    pub fn launch(
        &mut self,
        quarantined: &BTreeSet<GroupHistory>,
        shared: &Arc<Shared>,
        now: u64,
    ) -> Result<(), CellGroupControllerError> {
        if self.running() || now < self.start_at() || shared.closing.load(Ordering::Acquire) {
            return Ok(());
        }
        let Some(config) = shared
            .effects
            .lock()
            .map_err(|_| CellGroupControllerError::Closed)?
            .clone()
        else {
            return Ok(());
        };
        let Ok(wall) = u64::try_from(crate::asyncrt::wall_ms()) else {
            return Ok(());
        };
        // Work scales with due groups. Empty and future-only groups incur no
        // runtime RPC or SQLite open.
        self.promote(wall);
        let after = self.group.map_or(Unbounded, Excluded);
        let through = self.group.map_or(Unbounded, Included);
        // Rotate ready groups rather than repeatedly choosing the oldest due
        // timestamp. A hot cell/group cannot starve another due group.
        for group in self
            .ready
            .range((after, Unbounded))
            .chain(self.ready.range((Unbounded, through)))
            .take(4)
        {
            self.group = Some(*group);
            if quarantined.contains(group) || !shared.groups.contains(group)? {
                continue;
            }
            let Some(registration) = config.namespaces.get(&(group.cluster, group.namespace))
            else {
                continue;
            };
            let Some(reservation) = registration
                .memory
                .acquire(registration.options.metadata_bytes)
            else {
                continue;
            };
            // Serialize work visibility with the public maintenance/drain
            // barrier before scheduling a scan or invoking an effect adapter.
            let mut admission = match shared.registration() {
                Ok(admission) => admission,
                // The reversible refusal was captured under the admission
                // barrier. A concurrent resume cannot turn it into a failure.
                Err(RuntimeError::NotReady) => return Ok(()),
                Err(_) if shared.application_paused() || shared.closing.load(Ordering::Acquire) => {
                    return Ok(())
                }
                Err(error) => return Err(error.into()),
            };
            if shared.application_paused() {
                return Ok(());
            }
            let work = admission.work.take();
            let group = *group;
            let &(hint_position, _) =
                self.hints
                    .get(&group)
                    .ok_or(CellGroupControllerError::Invalid(
                        "due effect group has no hint",
                    ))?;
            let after = self.cells.get(&group).cloned();
            let mut recovery_preference = self
                .recovery_preference
                .get(&group)
                .copied()
                .unwrap_or_default();
            let registration = registration.clone();
            drop(admission);
            let shared = shared.clone();
            shared.active_effects.store(1, Ordering::Release);
            self.jobs.push(Box::pin(async move {
                let _work = work;
                let mut cell = None;
                let result = std::panic::AssertUnwindSafe(turn::run(
                    group,
                    after,
                    &registration,
                    &shared,
                    reservation,
                    &mut cell,
                    &mut recovery_preference,
                ))
                .catch_unwind()
                .await
                .unwrap_or(Err(turn::Error::Invalid("effect adapter panicked")));
                Completed {
                    group,
                    hint_position,
                    cell,
                    recovery_preference,
                    interval: registration.options.interval_ms,
                    result,
                }
            }));
            return Ok(());
        }
        self.next_at = now.saturating_add(shared.limits.retry_interval_ms);
        Ok(())
    }

    pub async fn next(&mut self) -> Option<Completed> {
        self.jobs.next().await
    }

    /// A callback slot that a skipped turn waited for was released: start the
    /// next idle turn without waiting for the effect interval. A running turn
    /// sets the next time on completion, so the caller defers this until then.
    /// A pause after a refused callback still holds.
    pub fn callback_released(&mut self, now: u64) {
        if !self.running() {
            self.next_at = self.next_at.min(now);
        }
    }

    /// The earliest monotonic time the next turn may start.
    fn start_at(&self) -> u64 {
        self.next_at.max(self.paused_until)
    }

    /// A native callback that discovery admitted was refused before its claim,
    /// typically because SQL admission is overloaded. Its work stays due and
    /// its release wakes discovery, so the next turn could readmit the same
    /// cell at once, and again after each refusal. Instead no turn starts for
    /// the effect interval of the cell's namespace. The refusal recorded no
    /// attempt, and the pause adds none.
    pub fn callback_refused(&mut self, cell: &CellHistory, shared: &Shared, now: u64) {
        let interval = shared
            .effects
            .lock()
            .ok()
            .and_then(|config| {
                config
                    .as_ref()?
                    .namespaces
                    .get(&(cell.cluster, cell.namespace))
                    .map(|registration| registration.options.interval_ms)
            })
            .unwrap_or(shared.limits.retry_interval_ms);
        self.pause(now, interval);
    }

    fn pause(&mut self, now: u64, interval: u64) {
        self.paused_until = self.paused_until.max(now.saturating_add(interval));
    }

    fn after_completed_turn(&self, completed: &Completed) -> turn::AfterTurn {
        let next = turn::after_turn(&completed.result);
        // A follower result describes the hint at admission. Re-registration
        // can already have observed the new leader's synced apply boundary.
        if next == turn::AfterTurn::Dequeue
            && self
                .hints
                .get(&completed.group)
                .is_some_and(|(position, _)| *position > completed.hint_position)
        {
            turn::AfterTurn::Continue
        } else {
            next
        }
    }

    pub fn complete(&mut self, completed: Completed, shared: &Shared) {
        let now = shared.domain.mono_ms().unwrap_or(u64::MAX);
        let next = self.after_completed_turn(&completed);
        if completed.cell.is_some()
            && next != turn::AfterTurn::Defer
            && self.hints.contains_key(&completed.group)
        {
            if completed.recovery_preference == RecoveryScanPreference::PreviousOperation {
                self.recovery_preference.remove(&completed.group);
            } else {
                self.recovery_preference
                    .insert(completed.group, completed.recovery_preference);
            }
        }
        self.schedule(
            completed.group,
            completed.cell,
            next,
            (now, turn::wall().ok()),
            completed.interval,
        );
        shared.active_effects.store(0, Ordering::Release);
        shared.effect_turns.fetch_add(1, Ordering::Relaxed);
        if let Err(error) = completed.result {
            shared.effect_retries.fetch_add(1, Ordering::Relaxed);
            tracing::debug!(group = ?completed.group, %error, "effect turn requires committed-state reconciliation");
        }
    }

    /// Record a completed turn's cursor and choose the node's next turn time.
    /// Back off only when the turn found no executable work or failed.
    /// Productive turns immediately advance the fair group/cell cursors, so
    /// backlog drains without sleeping between consecutive batches. A follower
    /// group leaves discovery and a group that was not ready waits alone; the
    /// groups this node leads continue. The clock pair is the node's monotonic
    /// time and, if readable, the wall time that discovery due times use.
    fn schedule(
        &mut self,
        group: GroupHistory,
        cell: Option<CellId>,
        next: turn::AfterTurn,
        (now, wall): (u64, Option<u64>),
        interval: u64,
    ) {
        use turn::AfterTurn;
        if let Some(cell) = cell.filter(|_| next != AfterTurn::Defer) {
            if self.hints.contains_key(&group) {
                self.cells.insert(group, cell);
            }
        }
        self.next_at = match (next, wall) {
            (AfterTurn::Continue, _) => now,
            (AfterTurn::Dequeue, _) => {
                self.dequeue(&group);
                now
            }
            (AfterTurn::Defer, Some(wall)) => {
                self.defer(group, wall.saturating_add(interval));
                now
            }
            // Without a wall clock the group cannot wait alone.
            (AfterTurn::Defer, None) | (AfterTurn::Delay, _) => now.saturating_add(interval),
        };
    }

    pub async fn join(&mut self, shared: &Shared) {
        // Closing stops admission; already admitted commands stay owned by the
        // controller. Poll scans/factories/sink waiters to joined completion
        // before the controller closes SQL and releases its physical claims.
        while let Some(completed) = self.next().await {
            self.complete(completed, shared);
        }
    }
}
