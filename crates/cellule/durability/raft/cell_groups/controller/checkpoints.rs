// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Checkpoint the cut before a held apply, or a root that this replica wrote.
//! A cut the archive has not reached waits for it, because newer roots are only
//! further away. One bounded slot spans capture, admission and publication.
use super::*;
use crate::raft::cache::GroupLog;
use crate::raft::cell_groups::{
    checkpoint::Deferred, CellGroupApply, CellGroupCheckpointError, CellGroupCheckpointPool,
    GroupManifest, PreparedGroupManifest, PreparedLocalCellGroupCheckpoint,
};
use crate::raft::performance::{Counter, Registry};
use cellule_logic::cell_group::GroupHistory;
use futures_util::{future::BoxFuture, stream::FuturesUnordered, StreamExt};

#[derive(Clone, Copy, Debug)]
pub struct CellGroupCheckpointPolicy {
    /// Entries since the persisted checkpoint (birth index before the first).
    /// Select before a successor apply, after a root write or when archive
    /// verification catches up. A final suffix shorter than this interval is
    /// retained, unless the log first fills half of its retention bank or of
    /// its reserve for elections.
    pub interval_entries: u64,
    /// Node-wide captures, admissions and pending syncs combined.
    pub max_parallel: usize,
}

pub(super) struct Config {
    policy: CellGroupCheckpointPolicy,
    pool: CellGroupCheckpointPool,
}

impl Config {
    pub fn new(
        limits: CellGroupControllerLimits,
        transport: &RaftTransport,
    ) -> Result<Option<Self>, CellGroupControllerError> {
        let Some(policy) = limits.checkpoints else {
            return Ok(None);
        };
        if policy.interval_entries == 0
            || policy.max_parallel == 0
            || policy.max_parallel > limits.max_groups.min(256)
        {
            return Err(CellGroupControllerError::Invalid("checkpoint policy"));
        }
        Ok(Some(Self {
            policy,
            pool: transport
                .group_checkpoint_pool()
                .map_err(CellGroupControllerError::Transport)?,
        }))
    }
}

/// Part of a log bank, or of the reserve for elections, that makes a checkpoint
/// due before its interval.
const LOG_SHARE: usize = 2;

struct Entry {
    index: u64,
    // A written root owns no successor. Never invent an apply ticket.
    work: Option<Box<CellGroupApply>>,
    admitted: bool,
    published: bool,
}

pub(super) enum Capture {
    Current(PreparedLocalCellGroupCheckpoint),
    Waiting(Deferred),
}

/// What the caller does with a successor offered to [`Manager::start`].
pub(super) enum Start {
    /// The manager owns the successor until its checkpoint finishes.
    Checkpoint,
    Apply,
    /// A checkpoint is due, but its base is not durable yet.
    ApplyUndurable,
}

/// Whether a cut at `index` is worth a checkpoint. An interval longer than the
/// retained log may grow would otherwise never come due: admission refuses the
/// very entries that should reach it. A quiet group would not reach it either,
/// while each leader change uses up more of its reserve for elections.
fn due(
    group: &GroupLog<GroupHistory>,
    policy: CellGroupCheckpointPolicy,
    index: u64,
    previous: u64,
) -> Result<bool, RuntimeError> {
    let released = index.saturating_sub(previous);
    if released == 0 || released >= policy.interval_entries {
        return Ok(released != 0);
    }
    let Some(log) = group.log_retention() else {
        return Ok(false);
    };
    Ok(log.filled(LOG_SHARE)? || log.elections_filled(LOG_SHARE)?)
}

type Captured = (GroupHistory, Result<Capture, CellGroupControllerError>);
type Admitted = (GroupHistory, Result<(), CellGroupControllerError>);

pub(super) enum Completed {
    Captured(Captured),
    Admitted(Admitted),
}

#[derive(Default)]
pub(super) struct Manager {
    entries: BTreeMap<GroupHistory, Entry>,
    /// Cuts that the archive has not reached, at most one per group.
    waiting: BTreeMap<GroupHistory, Deferred>,
    /// Groups whose written root or archive coverage moved, once each.
    moved: std::collections::VecDeque<GroupHistory>,
    retry_at: BTreeMap<GroupHistory, u64>,
    captures: FuturesUnordered<BoxFuture<'static, Captured>>,
    publications: FuturesUnordered<BoxFuture<'static, Admitted>>,
}

impl Manager {
    pub fn contains(&self, group: &GroupHistory) -> bool {
        self.entries.contains_key(group)
    }

    pub fn running(&self) -> bool {
        !self.captures.is_empty() || !self.publications.is_empty()
    }

    pub async fn next(&mut self) -> Completed {
        crate::asyncrt::select! {
            Some(done) = self.captures.next(), if !self.captures.is_empty() => Completed::Captured(done),
            Some(done) = self.publications.next(), if !self.publications.is_empty() => Completed::Admitted(done),
        }
    }

    /// Look at this group's written root and archive coverage again. A hint
    /// never pins an archive proof, a root or a checkpoint source.
    pub fn observe(&mut self, group: GroupHistory) {
        if !self.moved.contains(&group) {
            self.moved.push_back(group);
        }
    }

    pub fn defer(
        &mut self,
        group: GroupHistory,
        cut: Deferred,
        shared: &Shared,
    ) -> Option<Box<CellGroupApply>> {
        self.waiting.insert(group, cut);
        count(shared, Counter::CheckpointCutsHeld);
        self.remove(group, shared)
    }

    pub fn forget(&mut self, group: GroupHistory) {
        self.waiting.remove(&group);
        self.moved.retain(|moved| moved != &group);
        self.retry_at.remove(&group);
    }

    /// Publish, hold or skip one cut for every group that moved. Ordinary
    /// entries apply in memory and hand no successor to [`Manager::start`], so
    /// a busy group releases its log only here.
    pub fn launch_moved(
        &mut self,
        now: u64,
        shared: &Shared,
    ) -> Result<(), CellGroupControllerError> {
        let Some(config) = &shared.checkpoints else {
            self.moved.clear();
            return Ok(());
        };
        for _ in 0..self.moved.len() {
            if self.entries.len() >= config.policy.max_parallel {
                break;
            }
            let Some(history) = self.moved.pop_front() else {
                break;
            };
            match shared.groups.contains(&history) {
                Ok(true) => (),
                Ok(false) | Err(RuntimeError::GroupQuarantined) => continue,
                Err(error) => return Err(error.into()),
            }
            if self.contains(&history) || self.retry_at.get(&history).is_some_and(|at| *at > now) {
                self.moved.push_back(history);
                continue;
            }
            self.launch_written(history, now, config, shared)?;
        }
        Ok(())
    }

    /// Choose the newest cut of `history` that the archive permits to compact:
    /// its written root, else the cut that waits. Without either, hold the
    /// written root, because the archive can only reach a cut that stands still.
    fn launch_written(
        &mut self,
        history: GroupHistory,
        now: u64,
        config: &Config,
        shared: &Shared,
    ) -> Result<(), CellGroupControllerError> {
        let group = shared
            .runtime
            .log()
            .cell_group(&history)
            .map_err(RuntimeError::from)?;
        let previous = group
            .checkpoint_manifest()
            .map_err(RuntimeError::from)?
            .map_or(1, |root| root.position().index.get());
        let Some(root) = group.group_manifest().map_err(RuntimeError::from)? else {
            return Ok(());
        };
        let index = root.position().index.get();
        let permits = |cut: &GroupManifest| {
            group
                .archive_compaction
                .permits(cut)
                .map_err(RuntimeError::from)
        };
        if index <= previous || permits(&root)? {
            self.waiting.remove(&history);
            if index > previous && due(&group, config.policy, index, previous)? {
                let runtime = shared.runtime.clone();
                let pool = config.pool.clone();
                self.track(history, index, None, shared);
                self.publications.push(Box::pin(async move {
                    let result = runtime
                        .checkpoint_covered(history, index, pool)
                        .await
                        .map_err(|error| match error {
                            CellGroupCheckpointError::Authority(error) => {
                                CellGroupControllerError::Runtime(error)
                            }
                            error => CellGroupControllerError::Checkpoint(Arc::new(error)),
                        });
                    (history, result)
                }));
            }
            return Ok(());
        }
        if let Some(held) = self.waiting.get(&history) {
            let keep = match held.marker() {
                None => {
                    count(shared, Counter::CheckpointCutsEvicted);
                    false
                }
                Some(cut) if cut == root => true,
                Some(cut) => {
                    let index = cut.position().index.get();
                    if index <= previous || !cut.is_checkpoint_prefix_of(&root) {
                        false
                    } else if !permits(&cut)? {
                        true
                    } else if due(&group, config.policy, index, previous)? {
                        let Some(checkpoint) = held.resume(&config.pool) else {
                            count(shared, Counter::CheckpointResumesRefused);
                            self.retry_at.insert(
                                history,
                                now.saturating_add(shared.limits.retry_interval_ms),
                            );
                            self.moved.push_back(history);
                            return Ok(());
                        };
                        count(shared, Counter::CheckpointCutsResumed);
                        let runtime = shared.runtime.clone();
                        self.track(history, index, None, shared);
                        self.publications.push(Box::pin(async move {
                            let result = runtime.publish_covered(history, checkpoint).await;
                            (history, result.map_err(Into::into))
                        }));
                        return Ok(());
                    } else {
                        // Too short to be worth a write. Hold a newer one.
                        false
                    }
                }
            };
            if keep {
                return Ok(());
            }
            self.waiting.remove(&history);
        }
        if !root.is_active() || !group.read().map_err(RuntimeError::from)?.archive_required {
            return Ok(());
        }
        let performance = shared.runtime.log().performance();
        let runtime = shared.runtime.clone();
        let domain = shared.domain.clone();
        let pool = config.pool.clone();
        self.track(history, index, None, shared);
        self.captures.push(Box::pin(async move {
            let result = async {
                let root = runtime.written_root(history).await?;
                domain
                    .blocking(move || hold(&pool, &group, &root, &performance))
                    .map_err(|_| CellGroupControllerError::Closed)?
                    .await
                    .map_err(|_| CellGroupControllerError::Closed)?
                    .map_err(|error| CellGroupControllerError::Checkpoint(Arc::new(error)))
            }
            .await;
            (history, result)
        }));
        Ok(())
    }

    pub fn start(
        &mut self,
        work: &CellGroupApply,
        now: u64,
        shared: &Shared,
    ) -> Result<Start, CellGroupControllerError> {
        let Some(config) = &shared.checkpoints else {
            return Ok(Start::Apply);
        };
        // A follower majority can authorize this apply before the leader
        // finishes its Ready. checkpoint_before_apply must wait for that
        // Ready, so holding this ticket would put local sync on the receipt
        // path. RootPersisted revisits the durable cut after catch-up.
        if work.ticket.waits_for_local_append() {
            return Ok(Start::Apply);
        }
        let history = work.base.marker().route().history;
        if self.entries.len() >= config.policy.max_parallel
            || self.retry_at.get(&history).is_some_and(|at| *at > now)
        {
            return Ok(Start::Apply);
        }
        let group = shared
            .runtime
            .log()
            .cell_group(&history)
            .map_err(RuntimeError::from)?;
        let previous = group
            .checkpoint_manifest()
            .map_err(RuntimeError::from)?
            .map_or(1, |root| root.position().index.get());
        let base = work.base.marker();
        let index = base.position().index.get();
        if !due(&group, config.policy, index, previous)? {
            return Ok(Start::Apply);
        }
        let permitted = group
            .archive_compaction
            .permits(base)
            .map_err(RuntimeError::from)?;
        if !permitted {
            // Keep the first due cut stable while the archive lags. Replacing
            // it at each apply would chase the moving tip indefinitely.
            if let Some(pending) = self.waiting.get(&history) {
                if let Some(marker) = pending.marker() {
                    let cut = marker.position().index.get();
                    if &marker == base {
                        return Ok(Start::Apply);
                    }
                    if due(&group, config.policy, cut, previous)?
                        && marker.is_checkpoint_prefix_of(base)
                    {
                        if !group
                            .archive_compaction
                            .permits(&marker)
                            .map_err(RuntimeError::from)?
                        {
                            return Ok(Start::Apply);
                        }
                        let Some(checkpoint) = pending.resume(&config.pool) else {
                            count(shared, Counter::CheckpointResumesRefused);
                            return Ok(Start::Apply);
                        };
                        count(shared, Counter::CheckpointCutsResumed);
                        self.track(history, cut, Some(work), shared);
                        self.publish(history, checkpoint, &shared.runtime)?;
                        return Ok(Start::Checkpoint);
                    }
                } else {
                    count(shared, Counter::CheckpointCutsEvicted);
                }
                self.waiting.remove(&history);
            }
            if !base.is_active() || !group.read().map_err(RuntimeError::from)?.archive_required {
                return Ok(Start::Apply);
            }
        }
        // A capture compacts only a durable cut. A lazy applied base becomes
        // durable within the owner's bounded lag, so a later apply retries.
        if group.group_manifest().map_err(RuntimeError::from)?.as_ref() != Some(work.base.marker())
        {
            return Ok(Start::ApplyUndurable);
        }
        let performance = shared.runtime.log().performance();
        let pool = config.pool.clone();
        let root = work.base.clone();
        let task = shared
            .domain
            .blocking(move || {
                if permitted {
                    pool.capture(&group, &root)?
                        .prepare_publication()
                        .map(Capture::Current)
                } else {
                    hold(&pool, &group, &root, &performance)
                }
            })
            .map_err(|_| CellGroupControllerError::Closed)?;
        self.track(history, index, Some(work), shared);
        self.captures.push(Box::pin(async move {
            (
                history,
                task.await
                    .map_err(|_| CellGroupControllerError::Closed)
                    .and_then(|result| {
                        result
                            .map_err(|error| CellGroupControllerError::Checkpoint(Arc::new(error)))
                    }),
            )
        }));
        Ok(Start::Checkpoint)
    }

    fn track(
        &mut self,
        history: GroupHistory,
        index: u64,
        work: Option<&CellGroupApply>,
        shared: &Shared,
    ) {
        self.entries.insert(
            history,
            Entry {
                index,
                work: work.map(|work| Box::new(work.clone())),
                admitted: false,
                published: false,
            },
        );
        shared
            .active_checkpoints
            .store(self.entries.len(), Ordering::Release);
    }

    pub fn publish(
        &mut self,
        group: GroupHistory,
        checkpoint: PreparedLocalCellGroupCheckpoint,
        runtime: &CellGroupRuntime,
    ) -> Result<(), CellGroupControllerError> {
        let entry = self
            .entries
            .get(&group)
            .ok_or(CellGroupControllerError::Invalid(
                "checkpoint capture ticket",
            ))?;
        let ticket = entry
            .work
            .as_ref()
            .ok_or(CellGroupControllerError::Invalid(
                "missing checkpoint successor",
            ))?
            .ticket
            .clone();
        let runtime = runtime.clone();
        self.publications.push(Box::pin(async move {
            (
                group,
                runtime
                    .checkpoint_before_apply(group, ticket, checkpoint)
                    .await
                    .map_err(Into::into),
            )
        }));
        Ok(())
    }

    pub fn observed(
        &mut self,
        group: GroupHistory,
        index: u64,
        shared: &Shared,
    ) -> Result<Option<Box<CellGroupApply>>, CellGroupControllerError> {
        self.waiting.remove(&group);
        let Some(entry) = self.entries.get_mut(&group) else {
            return Ok(None);
        };
        if entry.index != index {
            return Err(CellGroupControllerError::Invalid(
                "checkpoint publication cut",
            ));
        }
        entry.published = true;
        Ok(if entry.admitted {
            self.remove(group, shared)
        } else {
            None
        })
    }

    pub fn accept(
        &mut self,
        group: GroupHistory,
        shared: &Shared,
    ) -> Result<Option<Box<CellGroupApply>>, CellGroupControllerError> {
        let entry = self
            .entries
            .get_mut(&group)
            .ok_or(CellGroupControllerError::Invalid(
                "checkpoint admission ticket",
            ))?;
        entry.admitted = true;
        Ok(if entry.published {
            self.remove(group, shared)
        } else {
            None
        })
    }

    /// Whether this group's slot holds a cut without a held successor.
    pub fn without_successor(&self, group: &GroupHistory) -> bool {
        self.entries
            .get(group)
            .is_some_and(|entry| entry.work.is_none())
    }

    pub fn retry(
        &mut self,
        group: GroupHistory,
        error: &CellGroupControllerError,
        now: u64,
        shared: &Shared,
    ) -> Option<Box<CellGroupApply>> {
        self.retry_at
            .insert(group, now.saturating_add(shared.limits.retry_interval_ms));
        shared.checkpoint_retries.fetch_add(1, Ordering::Relaxed);
        count(shared, retry_cause(error));
        self.remove(group, shared)
    }

    pub fn remove(&mut self, group: GroupHistory, shared: &Shared) -> Option<Box<CellGroupApply>> {
        let work = self.entries.remove(&group).and_then(|entry| entry.work);
        shared
            .active_checkpoints
            .store(self.entries.len(), Ordering::Release);
        work
    }

    /// A cancelled controller waiter cannot detach a physical capture. Join it
    /// before closing the runtime's engine claim. Admitted writes belong to the
    /// runtime and are joined by runtime.close(). Retain tickets until both joins.
    pub async fn join(&mut self) {
        while self.captures.next().await.is_some() {}
        self.waiting.clear();
        self.publications.clear();
    }
}

/// Keep `root` until the archive reaches it, and tell which limit refused it.
fn hold(
    pool: &CellGroupCheckpointPool,
    group: &GroupLog<GroupHistory>,
    root: &PreparedGroupManifest,
    performance: &Registry,
) -> Result<Capture, CellGroupCheckpointError> {
    let cut = pool.defer(group, root);
    if matches!(cut, Err(CellGroupCheckpointError::Busy)) {
        let limit = if pool.sources_exhausted() {
            Counter::CheckpointCutsRefusedSources
        } else {
            Counter::CheckpointCutsRefusedBytes
        };
        performance.increment(limit, 1);
    }
    cut.map(Capture::Waiting)
}

fn count(shared: &Shared, counter: Counter) {
    shared.runtime.log().performance().increment(counter, 1);
}

/// Pool pressure, runtime pressure and a lost race need different remedies.
fn retry_cause(error: &CellGroupControllerError) -> Counter {
    match error {
        CellGroupControllerError::Checkpoint(error)
            if matches!(error.as_ref(), CellGroupCheckpointError::Busy) =>
        {
            Counter::CheckpointBusyRetries
        }
        CellGroupControllerError::Runtime(RuntimeError::Overloaded) => {
            Counter::CheckpointOverloadedRetries
        }
        _ => Counter::CheckpointNotReadyRetries,
    }
}

pub(super) fn retryable(error: &CellGroupControllerError) -> bool {
    matches!(error, CellGroupControllerError::Checkpoint(error) if matches!(error.as_ref(), CellGroupCheckpointError::Busy | CellGroupCheckpointError::NotReady))
        || matches!(
            error,
            CellGroupControllerError::Runtime(RuntimeError::Overloaded)
        )
}
