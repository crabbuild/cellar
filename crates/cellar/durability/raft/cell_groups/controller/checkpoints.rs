// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Checkpoint the preceding applied cut or an idle, archive-covered root.
//! One bounded slot spans capture, reserved admission and durable publication.
use super::*;
use crate::raft::cell_groups::{
    CellGroupApply, CellGroupCheckpointError, CellGroupCheckpointPool,
    PreparedLocalCellGroupCheckpoint,
};
use cellar_logic::cell_group::GroupHistory;
use futures_util::{future::BoxFuture, stream::FuturesUnordered, StreamExt};

#[derive(Clone, Copy, Debug)]
pub struct CellGroupCheckpointPolicy {
    /// Entries since the persisted checkpoint (birth index before the first).
    /// Select before a successor apply or when archive verification catches up.
    /// A final suffix shorter than this interval is retained.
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

struct Entry {
    index: u64,
    // An archive wake owns no successor. Never invent an apply ticket.
    work: Option<Box<CellGroupApply>>,
    admitted: bool,
    published: bool,
}

type Captured = (
    GroupHistory,
    Result<PreparedLocalCellGroupCheckpoint, CellGroupControllerError>,
);
type Admitted = (GroupHistory, Result<(), CellGroupControllerError>);

pub(super) enum Completed {
    Captured(Captured),
    Admitted(Admitted),
}

#[derive(Default)]
pub(super) struct Manager {
    entries: BTreeMap<GroupHistory, Entry>,
    covered: std::collections::VecDeque<(GroupHistory, u64)>,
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

    /// Coalesce to one numeric hint per registered history. Never pin an
    /// archive proof, manifest or checkpoint source while waiting for a slot.
    pub fn covered(&mut self, group: GroupHistory, index: u64) {
        if let Some((_, cut)) = self.covered.iter_mut().find(|(g, _)| g == &group) {
            *cut = (*cut).max(index);
        } else {
            self.covered.push_back((group, index));
        }
    }

    pub fn forget(&mut self, group: GroupHistory) {
        self.covered.retain(|(g, _)| g != &group);
        self.retry_at.remove(&group);
    }

    pub fn launch_covered(
        &mut self,
        now: u64,
        shared: &Shared,
    ) -> Result<(), CellGroupControllerError> {
        let Some(config) = &shared.checkpoints else {
            return Ok(());
        };
        for _ in 0..self.covered.len() {
            if self.entries.len() >= config.policy.max_parallel {
                break;
            }
            let Some((history, index)) = self.covered.pop_front() else {
                break;
            };
            match shared.groups.contains(&history) {
                Ok(true) => (),
                Ok(false) | Err(RuntimeError::GroupQuarantined) => continue,
                Err(error) => return Err(error.into()),
            }
            if self.contains(&history) || self.retry_at.get(&history).is_some_and(|at| *at > now) {
                self.covered.push_back((history, index));
                continue;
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
            if index.saturating_sub(previous) < config.policy.interval_entries {
                continue;
            }
            let Some(marker) = group.group_manifest().map_err(RuntimeError::from)? else {
                continue;
            };
            if marker.position().index.get() != index
                || !group
                    .archive_compaction
                    .permits(&marker)
                    .map_err(RuntimeError::from)?
            {
                continue;
            }
            let runtime = shared.runtime.clone();
            let pool = config.pool.clone();
            self.entries.insert(
                history,
                Entry {
                    index,
                    work: None,
                    admitted: false,
                    published: false,
                },
            );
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
            shared
                .active_checkpoints
                .store(self.entries.len(), Ordering::Release);
        }
        Ok(())
    }

    pub fn start(
        &mut self,
        work: &CellGroupApply,
        now: u64,
        shared: &Shared,
    ) -> Result<bool, CellGroupControllerError> {
        let Some(config) = &shared.checkpoints else {
            return Ok(false);
        };
        let history = work.base.marker().route().history;
        if self.entries.len() >= config.policy.max_parallel
            || self.retry_at.get(&history).is_some_and(|at| *at > now)
        {
            return Ok(false);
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
        // An archive outage must not turn a due checkpoint into an apply stall.
        // Recheck the exact captured cut again at owner and storage admission.
        if !group
            .archive_compaction
            .permits(work.base.marker())
            .map_err(RuntimeError::from)?
        {
            return Ok(false);
        }
        let index = work.base.marker().position().index.get();
        if index.saturating_sub(previous) < config.policy.interval_entries {
            return Ok(false);
        }
        // A capture compacts only a durable cut. A lazy applied base becomes
        // durable within the owner's bounded lag, so a later apply retries.
        if group.group_manifest().map_err(RuntimeError::from)?.as_ref() != Some(work.base.marker())
        {
            return Ok(false);
        }
        let pool = config.pool.clone();
        let root = work.base.clone();
        let task = shared
            .domain
            .blocking(move || pool.capture(&group, &root)?.prepare_publication())
            .map_err(|_| CellGroupControllerError::Closed)?;
        self.entries.insert(
            history,
            Entry {
                index,
                work: Some(Box::new(work.clone())),
                admitted: false,
                published: false,
            },
        );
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
        shared
            .active_checkpoints
            .store(self.entries.len(), Ordering::Release);
        Ok(true)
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

    pub fn idle_cut(&self, group: &GroupHistory) -> Option<u64> {
        self.entries
            .get(group)
            .filter(|entry| entry.work.is_none())
            .map(|entry| entry.index)
    }

    pub fn retry(
        &mut self,
        group: GroupHistory,
        now: u64,
        shared: &Shared,
    ) -> Option<Box<CellGroupApply>> {
        self.retry_at
            .insert(group, now.saturating_add(shared.limits.retry_interval_ms));
        shared.checkpoint_retries.fetch_add(1, Ordering::Relaxed);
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
        self.publications.clear();
    }
}

pub(super) fn retryable(error: &CellGroupControllerError) -> bool {
    matches!(error, CellGroupControllerError::Checkpoint(error) if matches!(error.as_ref(), CellGroupCheckpointError::Busy | CellGroupCheckpointError::NotReady))
        || matches!(
            error,
            CellGroupControllerError::Runtime(RuntimeError::Overloaded)
        )
}
