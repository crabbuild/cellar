// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A fresh quorum seed owns one journaled upload generation through handoff.
//! Transfer data never publishes a recovery head or supplies S3 output proof.
mod cleanup;

use super::*;
use crate::raft::cell_groups::controller::provision::Config;
use std::sync::{atomic::AtomicBool, Weak};

// One bounded sweep may overlap the transport's single admitted source. Charge
// their journal codec workspace once to immutable provisioning configuration.
pub(super) const JOURNAL_WORKSPACE_BYTES: usize = 8 * journal::LIMIT + 16 * 1024;

#[derive(Clone)]
pub(crate) struct Client(Weak<Shared>);

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Descriptor {
    pub ticket: CellGroupArchiveUploadTicket,
    pub checkpoint: CellGroupArchiveReference,
}

pub(crate) struct Source {
    authority: CellGroupSeedAuthority,
    snapshot: ::raft::prelude::Snapshot,
    descriptor: Descriptor,
    lease: Arc<Lease>,
    jobs: Arc<Jobs>,
}

impl Source {
    pub(crate) fn check(&self) -> Result<()> {
        if self.jobs.stopping.load(Ordering::Acquire) {
            return Err(Error::Stopped);
        }
        self.authority.check().map_err(Error::Runtime)
    }

    pub(crate) fn snapshot(&self) -> &::raft::prelude::Snapshot {
        &self.snapshot
    }

    pub(crate) fn descriptor(&self) -> &Descriptor {
        &self.descriptor
    }

    pub(crate) fn barrier(&self) -> LogIndex {
        self.authority.barrier().index
    }
}

impl Drop for Source {
    fn drop(&mut self) {
        self.lease.released.store(true, Ordering::Release);
        self.lease.changed.notify_waiters();
    }
}

#[derive(Default)]
struct Lease {
    released: AtomicBool,
    changed: Notify,
}

impl Lease {
    async fn wait(&self) {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.released.load(Ordering::Acquire) {
                return;
            }
            changed.await;
        }
    }
}

#[derive(Default)]
struct State {
    active: usize,
    retired: std::collections::BTreeSet<GroupHistory>,
    groups: BTreeMap<GroupHistory, Weak<tokio::sync::Mutex<()>>>,
    cleanup_errors: BTreeMap<GroupHistory, Arc<Error>>,
    cleaning: bool,
    next_cleanup: u64,
    discovery_error: Option<Arc<Error>>,
}

pub(in crate::raft::cell_groups::controller) struct Jobs {
    max_groups: usize,
    stopping: AtomicBool,
    state: Mutex<State>,
    finished: Notify,
}

struct Entered(Arc<Jobs>);

impl Drop for Entered {
    fn drop(&mut self) {
        self.0
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .active -= 1;
        self.0.finished.notify_waiters();
    }
}

impl Jobs {
    pub(in crate::raft::cell_groups::controller) fn new(max_groups: usize) -> Self {
        Self {
            max_groups,
            stopping: AtomicBool::new(false),
            state: Mutex::new(State::default()),
            finished: Notify::new(),
        }
    }

    fn group(
        &self,
        state: &mut State,
        history: GroupHistory,
    ) -> Result<Arc<tokio::sync::Mutex<()>>> {
        // The lock index bounds concurrent owners, not every history ever seen.
        state.groups.retain(|_, group| group.strong_count() != 0);
        if let Some(group) = state.groups.get(&history).and_then(Weak::upgrade) {
            return Ok(group);
        }
        if state.groups.len() >= self.max_groups {
            return Err(Error::Runtime(RuntimeError::Overloaded));
        }
        let group = Arc::new(tokio::sync::Mutex::new(()));
        state.groups.insert(history, Arc::downgrade(&group));
        Ok(group)
    }

    fn enter(
        self: &Arc<Self>,
        history: GroupHistory,
    ) -> Result<(Entered, Arc<tokio::sync::Mutex<()>>)> {
        let mut state = self.state.lock().map_err(|_| Error::Stopped)?;
        if self.stopping.load(Ordering::Acquire) || state.retired.contains(&history) {
            return Err(Error::Stopped);
        }
        let group = self.group(&mut state, history)?;
        state.active += 1;
        Ok((Entered(self.clone()), group))
    }

    pub(in crate::raft::cell_groups::controller) fn retire(
        &self,
        history: GroupHistory,
    ) -> Result<bool> {
        let mut state = self.state.lock().map_err(|_| Error::Stopped)?;
        if !state.retired.contains(&history) && state.retired.len() >= self.max_groups {
            return Err(Error::Runtime(RuntimeError::Overloaded));
        }
        state.retired.insert(history);
        Ok(state
            .groups
            .get(&history)
            .is_none_or(|group| group.strong_count() == 0))
    }

    pub(in crate::raft::cell_groups::controller) fn resume_reclaimed_member(
        &self,
        proof: &crate::raft::storage::MemberReclaimAck,
        log: &crate::raft::storage::ReplicaLog,
    ) -> Result<()> {
        proof
            .check(log)
            .map_err(|error| Error::Runtime(error.into()))?;
        let history = proof
            .record()
            .member
            .scope()
            .map_err(|error| Error::Runtime(error.into()))?;
        if !proof.record().complete
            || !matches!(
                log.cell_group(&history),
                Err(crate::raft::storage::LogError::NotFound)
            )
        {
            return Err(Error::Runtime(RuntimeError::NotReady));
        }
        self.release_reclaimed_group(history)
    }

    pub(in crate::raft::cell_groups::controller) fn release_reclaimed_source(
        &self,
        proof: &crate::raft::storage::SourceReclaimAck,
        log: &crate::raft::storage::ReplicaLog,
    ) -> Result<()> {
        let history = proof
            .reclaimed_history(log)
            .map_err(|error| Error::Runtime(error.into()))?;
        self.release_reclaimed_group(history)
    }

    fn release_reclaimed_group(&self, history: GroupHistory) -> Result<()> {
        let mut state = self.state.lock().map_err(|_| Error::Stopped)?;
        if state
            .groups
            .get(&history)
            .is_some_and(|group| group.strong_count() != 0)
            || state.cleanup_errors.contains_key(&history)
        {
            return Err(Error::Runtime(RuntimeError::NotReady));
        }
        state.groups.remove(&history);
        state.retired.remove(&history);
        Ok(())
    }

    pub(in crate::raft::cell_groups::controller) fn stop(&self) {
        let _gate = self.state.lock().unwrap_or_else(|e| e.into_inner());
        self.stopping.store(true, Ordering::Release);
    }

    pub(in crate::raft::cell_groups::controller) async fn join(&self) {
        loop {
            let finished = self.finished.notified();
            tokio::pin!(finished);
            finished.as_mut().enable();
            let done = {
                let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                state.active == 0 && !state.cleaning
            };
            if done {
                return;
            }
            finished.await;
        }
    }

    pub(in crate::raft::cell_groups::controller) fn usage(&self) -> (usize, usize, usize) {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        (
            state.active,
            usize::from(state.cleaning),
            state.cleanup_errors.len() + usize::from(state.discovery_error.is_some()),
        )
    }
}

impl Client {
    pub(in crate::raft::cell_groups::controller) fn new(shared: &Arc<Shared>) -> Self {
        Self(Arc::downgrade(shared))
    }

    /// The private transport caller retains its already-admitted source lane,
    /// wire workspace and metadata reservation throughout this owned operation.
    pub(crate) async fn prepare(
        &self,
        authority: CellGroupSeedAuthority,
        admitted_transport: Arc<dyn Send + Sync>,
    ) -> std::result::Result<Source, Arc<Error>> {
        let shared = self.0.upgrade().ok_or_else(|| Arc::new(Error::Stopped))?;
        let admitted = (|| -> Result<_> {
            if shared.closing.load(Ordering::Acquire)
                || !authority.belongs_to_engine(&shared.runtime.log().owner())
            {
                return Err(Error::Stopped);
            }
            let history = authority.target().scope;
            if !shared.groups.contains(&history).map_err(Error::Runtime)? {
                return Err(Error::Runtime(RuntimeError::NotFound));
            }
            let config = shared
                .provisioning
                .lock()
                .map_err(|_| Error::Stopped)?
                .clone()
                .ok_or(Error::Invalid("archive seed provisioning unavailable"))?;
            if config.archives.is_none() {
                return Err(Error::Invalid("archive seed resources unavailable"));
            }
            let permit = shared
                .s3
                .acquire(8192)
                .ok_or(Error::Runtime(RuntimeError::Overloaded))?;
            let (entered, group) = shared.archive_seeds.enter(history)?;
            Ok((config, permit, entered, group, history))
        })()
        .map_err(Arc::new)?;
        let (config, permit, entered, group, history) = admitted;
        let runtime = shared.runtime.clone();
        let jobs = shared.archive_seeds.clone();
        let domain = shared.domain.clone();
        let (sender, receiver) = oneshot::channel();
        domain
            .spawn_cleanup(async move {
                let _entered = entered;
                let _permit = permit;
                let _transport = admitted_transport;
                let _group = group.lock_owned().await;
                let execution = ControllerExecution::new(runtime.log().domain());
                let outcome = std::panic::AssertUnwindSafe(async {
                    let result = Box::pin(prepare(
                        &config,
                        &runtime,
                        authority,
                        &execution,
                        &jobs.stopping,
                    ))
                    .await;
                    // A cancelled network waiter cannot release an entered producer or
                    // journal write. Join before reading its final intent for cleanup.
                    execution.join().await;
                    match result {
                        Ok((authority, snapshot, descriptor, journal, registry)) => {
                            let lease = Arc::new(Lease::default());
                            let source = Source {
                                authority,
                                snapshot,
                                descriptor,
                                lease: lease.clone(),
                                jobs: jobs.clone(),
                            };
                            let _ = sender.send(Ok(source));
                            lease.wait().await;
                            let cleanup = retire(&journal, &registry, &execution).await;
                            record_cleanup(&jobs, history, cleanup);
                        }
                        Err(failure) => {
                            let (error, journal) = *failure;
                            let _ = sender.send(Err(Arc::new(error)));
                            if let Some((journal, registry)) = journal {
                                let cleanup = retire(&journal, &registry, &execution).await;
                                record_cleanup(&jobs, history, cleanup);
                            }
                        }
                    }
                })
                .catch_unwind()
                .await;
                execution.join().await;
                if outcome.is_err() {
                    record_cleanup(
                        &jobs,
                        history,
                        Err(Error::Invalid("archive seed worker panicked")),
                    );
                }
            })
            .map_err(|_| Arc::new(Error::Stopped))?
            .detach();
        receiver.await.map_err(|_| Arc::new(Error::Stopped))?
    }
}

fn record_cleanup(jobs: &Jobs, history: GroupHistory, result: Result<()>) -> bool {
    if let Err(error) = &result {
        tracing::warn!(%error, "archive seed cleanup retained its durable intent");
    }
    let mut state = jobs.state.lock().unwrap_or_else(|e| e.into_inner());
    if let Err(error) = result {
        if !state.cleanup_errors.contains_key(&history)
            && state.cleanup_errors.len() >= jobs.max_groups
        {
            state.discovery_error = Some(Arc::new(Error::Invalid("seed cleanup error capacity")));
            return false;
        }
        state.cleanup_errors.insert(history, Arc::new(error));
    } else {
        state.cleanup_errors.remove(&history);
    }
    true
}

type JournalOwner = (Arc<journal::Journal>, CellGroupArchiveRegistry);
type PrepareFailure = Box<(Error, Option<JournalOwner>)>;

fn failed(error: Error, journal: Option<JournalOwner>) -> PrepareFailure {
    Box::new((error, journal))
}

type Prepared = (
    CellGroupSeedAuthority,
    ::raft::prelude::Snapshot,
    Descriptor,
    Arc<journal::Journal>,
    CellGroupArchiveRegistry,
);

// Retry only before the first catalog read or upload. A refused attempt
// releases its ReadIndex permits and image pins before waiting for capacity.
// Bound both wake races and time spent waiting in the per-history lane.
async fn capture_seed(
    runtime: &CellGroupRuntime,
    mut authority: CellGroupSeedAuthority,
    execution: &ControllerExecution,
    pool: &CellGroupCheckpointPool,
    stopping: &AtomicBool,
) -> Result<(
    CellGroupSeedAuthority,
    CellGroupCheckpoint,
    ::raft::prelude::Snapshot,
)> {
    let target = authority.target().clone();
    let route = authority.marker().route().clone();
    let revision = authority.marker().membership_revision();
    let deadline = authority.deadline();
    let domain = runtime.log().domain();
    let retry_until = deadline.min(
        domain
            .mono_ms()
            .map_err(|_| Error::Stopped)?
            .saturating_add(750),
    );
    let mut retries = 3;
    loop {
        if stopping.load(Ordering::Acquire) {
            return Err(Error::Stopped);
        }
        let barrier = authority.barrier();
        let capacity = CapacityCapture::new();
        let mut attempt = pool.clone();
        attempt.capture_capacity(capacity.clone());
        let captured = execution
            .blocking(move || {
                let source = authority.capture_for_archive(&attempt)?;
                let snapshot = source.snapshot()?;
                let (authority, checkpoint) = source.into_archive_parts()?;
                Ok::<_, CellGroupCheckpointError>((authority, checkpoint, snapshot))
            })
            .map_err(|_| Error::Stopped)?
            .await
            .map_err(Error::Worker)?;
        let error = match captured {
            Ok(source) => return Ok(source),
            Err(error) => error,
        };
        if retries == 0 || domain.mono_ms().map_err(|_| Error::Stopped)? >= retry_until {
            return Err(Error::Archive(error.into()));
        }
        match error {
            CellGroupCheckpointError::Busy => {
                let Some(wait) = capacity.take() else {
                    return Err(Error::Archive(error.into()));
                };
                let timer = domain
                    .sleep_until(retry_until)
                    .map_err(|_| Error::Stopped)?;
                crate::asyncrt::select! {
                    _ = timer => return Err(Error::Archive(error.into())),
                    _ = wait.released() => (),
                }
            }
            CellGroupCheckpointError::NotReady => {}
            _ => return Err(Error::Archive(error.into())),
        }
        retries -= 1;
        if stopping.load(Ordering::Acquire) {
            return Err(Error::Stopped);
        }
        authority = runtime
            .seed_authority(target.clone(), deadline)
            .await
            .map_err(Error::Runtime)?;
        if authority.target() != &target
            || authority.marker().route() != &route
            || authority.marker().membership_revision() != revision
            || authority.barrier().term != barrier.term
            || authority.barrier().index < barrier.index
        {
            return Err(Error::Runtime(RuntimeError::NotReady));
        }
    }
}

async fn prepare(
    config: &Config,
    runtime: &CellGroupRuntime,
    authority: CellGroupSeedAuthority,
    execution: &ControllerExecution,
    stopping: &AtomicBool,
) -> std::result::Result<Prepared, PrepareFailure> {
    let archives = config
        .archives
        .as_ref()
        .ok_or_else(|| failed(Error::Stopped, None))?;
    let history = authority.target().scope;
    let deadline = authority.deadline();
    let (authority, checkpoint, snapshot) = capture_seed(
        runtime,
        authority,
        execution,
        &archives.checkpoints,
        stopping,
    )
    .await
    .map_err(|error| failed(error, None))?;
    let profile = archives
        .namespaces
        .iter()
        .find(|p| {
            let n = p.directory.namespace_config();
            n.cluster == history.cluster && n.namespace == history.namespace
        })
        .ok_or_else(|| failed(Error::Invalid("archive seed namespace"), None))?;
    let birth = profile
        .directory
        .materialize_selected_history(history)
        .await
        .map_err(|e| failed(Error::Binding(e.into()), None))?;
    if birth.route() != authority.marker().route() {
        return Err(failed(Error::Invalid("archive seed birth"), None));
    }
    let registry = profile
        .directory
        .open_group_archive(execution, &archives.io, &birth)
        .await
        .map_err(|e| failed(Error::Binding(e), None))?;
    let filesystem = execution
        .run(async { crate::asyncrt::fs() })
        .await
        .map_err(|_| failed(Error::Stopped, None))?;
    let path = runtime
        .log()
        .limits()
        .directory
        .join("cell-group-seed-archives")
        .join(journal::seed_name(history));
    let creation = registry.creation().clone();
    let engine = runtime
        .log()
        .storage_instance()
        .map_err(|e| failed(Error::Runtime(e.into()), None))?
        .bytes();
    let journal = Arc::new(
        execution
            .blocking(move || journal::Journal::open_seed(filesystem, path, engine, creation))
            .map_err(|_| failed(Error::Stopped, None))?
            .await
            .map_err(|e| failed(Error::Worker(e), None))?
            .map_err(|e| failed(e, None))?,
    );
    let owner = (journal.clone(), registry.clone());
    let transfer = async {
        let ticket = Box::pin(reserve_seed(
            &journal, &registry, execution, &authority, stopping,
        ))
        .await?;
        let j = journal.clone();
        execution
            .blocking(move || {
                j.store(&journal::Record {
                    pending: journal::Pending::Upload(ticket),
                    ..Default::default()
                })
            })?
            .await
            .map_err(Error::Worker)??;
        let upload = registry
            .open_upload(execution, &archives.owners, &ticket, &archives.tails)
            .await?;
        let reference = upload.upload_checkpoint(execution, checkpoint).await?;
        authority.check().map_err(Error::Runtime)?;
        upload.require_pending(execution).await?;
        Ok::<_, Error>(Descriptor {
            ticket,
            checkpoint: reference,
        })
    };
    let timer = runtime
        .log()
        .domain()
        .sleep_until(deadline)
        .map_err(|_| failed(Error::Stopped, Some(owner.clone())))?;
    let result = crate::asyncrt::select! {
        _ = timer => Err(Error::Runtime(RuntimeError::DeadlineExceeded)),
        result = transfer => result,
    };
    result
        .map(|descriptor| (authority, snapshot, descriptor, journal, registry))
        .map_err(|e| failed(e, Some(owner)))
}

// A reserve intent owns exactly one registry revision. Another publisher
// can consume it while the intent is being synced. Only a proven expiry
// before upload permits reselection. Retire the exact previous intent first,
// including on restart. Unknown outcomes leave reconciliation to cleanup.
async fn reserve_seed(
    journal: &Arc<journal::Journal>,
    registry: &CellGroupArchiveRegistry,
    execution: &ControllerExecution,
    authority: &CellGroupSeedAuthority,
    stopping: &AtomicBool,
) -> Result<CellGroupArchiveUploadTicket> {
    let mut retries = 2;
    loop {
        retire(journal, registry, execution).await?;
        if stopping.load(Ordering::Acquire) {
            return Err(Error::Stopped);
        }
        authority.check().map_err(Error::Runtime)?;
        let intent = registry.prepare_upload(execution).await?;
        let saved = intent.clone();
        let j = journal.clone();
        execution
            .blocking(move || {
                j.store(&journal::Record {
                    pending: journal::Pending::Reserve(saved),
                    ..Default::default()
                })
            })?
            .await
            .map_err(Error::Worker)??;
        authority.check().map_err(Error::Runtime)?;
        match registry.reserve(execution, &intent).await {
            Ok(ticket) => return Ok(ticket),
            Err(CellGroupArchiveError::Expired) if retries > 0 => retries -= 1,
            Err(error) => return Err(error.into()),
        }
    }
}

async fn retire(
    journal: &Arc<journal::Journal>,
    registry: &CellGroupArchiveRegistry,
    execution: &ControllerExecution,
) -> Result<()> {
    let j = journal.clone();
    let record = execution
        .blocking(move || j.load())?
        .await
        .map_err(Error::Worker)??;
    if record.head.is_some() || record.retire.is_some() {
        return Err(Error::Invalid("archive seed journal purpose"));
    }
    let ticket = match record.pending {
        journal::Pending::None => return Ok(()),
        journal::Pending::Upload(ticket) => Some(ticket),
        journal::Pending::Reserve(intent) => match registry.reserve(execution, &intent).await {
            Ok(ticket) => Some(ticket),
            Err(CellGroupArchiveError::Conflict | CellGroupArchiveError::Expired) => None,
            Err(error) => return Err(error.into()),
        },
        journal::Pending::Acquire(_) | journal::Pending::Publish { .. } => {
            return Err(Error::Invalid("archive seed journal purpose"))
        }
    };
    if let Some(ticket) = ticket {
        registry.abort(execution, &ticket).await?;
    }
    let j = journal.clone();
    execution
        .blocking(move || j.store(&journal::Record::default()))?
        .await
        .map_err(Error::Worker)??;
    Ok(())
}
