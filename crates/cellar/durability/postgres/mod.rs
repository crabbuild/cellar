// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! PostgreSQL owner activations. Admission and cancellation are separate
//! from execution. Once issued, a mutation must finish capture or fence the
//! activation even if its caller has disappeared.

mod admission;
mod cache;
mod capacity;
mod collection;
mod delivery;
mod dispatch;
mod fleet;
mod flushing;
pub(crate) use fleet::{fold, PeerProof};
#[cfg(test)]
pub(crate) use fleet::{unarchived_transaction, verify_takeover};
mod journal;
mod latency;
mod maintenance;
mod operations;
mod physical;
mod pipeline;
mod standby;
mod supervision;

use crate::{asyncrt, cell_runtime::CellRuntime};
use anyhow::{anyhow, bail, ensure, Context, Result};
use cellar_pglite::{limits::StorageLimits, Command, Outcome};
use journal::Journal;
use physical::Working;
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::sync::{mpsc, oneshot, Semaphore};

const MAX_HELPERS: usize = 16;
use admission::{Admission, Permit, CAPACITY, QUEUE_MS};

const CHECKPOINT_BYTES: u64 = 64 * 1024 * 1024;
const ADVANCE_BYTES: u64 = 8 * 1024 * 1024;

type Key = (String, u64);
type Table = HashMap<Key, Resident>;

#[derive(Clone)]
pub(crate) struct Registry {
    entries: Arc<Mutex<Table>>,
    capacity: Arc<Semaphore>,
    cache: cache::Cache,
    disk: capacity::Pool,
}

impl Default for Registry {
    fn default() -> Self {
        Self {
            entries: Arc::default(),
            capacity: Arc::new(Semaphore::new(MAX_HELPERS)),
            cache: Default::default(),
            disk: Default::default(),
        }
    }
}

struct Resident {
    client: Client,
    stop: oneshot::Sender<()>,
    join: asyncrt::TaskHandle<Result<()>>,
}

#[derive(Clone)]
pub(crate) struct Client {
    queue: mpsc::Sender<Work>,
    proof: Arc<Proof>,
}

struct Proof {
    metrics: Arc<operations::Metrics>,
    limits: StorageLimits,
    admission: Arc<Admission>,
    ticket: Arc<AtomicU64>,
    peer: Mutex<Option<fleet::Credit>>,
    changed: tokio::sync::Notify,
    replication: Option<Arc<crate::ltx_repl::LtxRepl>>,
    stopped: AtomicBool,
}

enum Work {
    Control(operations::Control),
    Execute(Job),
    Drain(oneshot::Sender<()>),
}

struct Job {
    issued: bool,
    queued_us: u64,
    permit: Permit,
    command: Command,
    deadline: u64,
    waiting: Arc<AtomicBool>,
    reply: oneshot::Sender<Result<Answer>>,
}

impl Job {
    /// Claim exactly once, before hydration or ordinary execution. A fence
    /// between the client's last check and its send invalidates the permit.
    fn claim(mut self, metrics: &operations::Metrics) -> Option<Self> {
        if self.issued {
            return Some(self);
        }
        if self.reply.is_closed() || !self.waiting.swap(false, Ordering::AcqRel) {
            return None;
        }
        let expired = asyncrt::mono_ms() >= self.deadline;
        if expired || !self.permit.current() {
            if expired {
                metrics.stages.queue_expired.fetch_add(1, Ordering::Relaxed);
            }
            let _ = self
                .reply
                .send(Err(crate::engine_api::CellOverloaded.into()));
            return None;
        }
        self.permit.claimed();
        self.issued = true;
        Some(self)
    }
}

struct Answer {
    result: Outcome,
    write: Option<u64>,
    observed: Option<u64>,
}

impl Client {
    pub(crate) fn covered(&self, position: u64) -> Result<u64> {
        let end = self.proof.ticket.load(Ordering::Acquire);
        ensure!(
            !self.proof.stopped.load(Ordering::Acquire) && end >= position,
            "PGlite durability proof unavailable"
        );
        Ok(end)
    }

    /// Serialize lifecycle barriers with the proof writer, including work
    /// whose original client disconnected after submission.
    pub(crate) async fn drain(&self) -> Result<()> {
        let (send, receive) = oneshot::channel();
        self.queue
            .send(Work::Drain(send))
            .await
            .map_err(|_| anyhow!("PGlite activation unavailable"))?;
        receive
            .await
            .context("PGlite activation lost during durability barrier")?;
        self.covered(0)?;
        Ok(())
    }

    async fn submit(&self, command: Command, deadline: Option<u64>) -> Result<Answer> {
        self.proof.metrics.requests.fetch_add(1, Ordering::Relaxed);
        let before = asyncrt::mono_us();
        let result = self.enqueue(command, deadline).await;
        self.proof.metrics.stages.request.finish(before);
        if result
            .as_ref()
            .is_err_and(|e| e.is::<crate::engine_api::CellOverloaded>())
        {
            self.proof.metrics.rejected.fetch_add(1, Ordering::Relaxed);
        }
        result
    }

    async fn enqueue(&self, command: Command, deadline: Option<u64>) -> Result<Answer> {
        let metrics = &self.proof.metrics;
        let attempt = self.proof.admission.generation();
        self.covered(0)?;
        let start = asyncrt::mono_us();
        let until = asyncrt::mono_ms().saturating_add(QUEUE_MS);
        let deadline = deadline.map_or(until, |d| d.min(until));
        let permit = self.proof.admission.acquire(deadline).await;
        metrics.stages.admission.finish(start);
        let permit = permit.ok_or(crate::engine_api::CellOverloaded)?;
        // Waiting outside the owner queue must not move a request across
        // recovery. Nothing has been sent, so refusal is still definitive.
        self.covered(0)?;
        if attempt != self.proof.admission.generation() {
            return Err(crate::engine_api::CellOverloaded.into());
        }
        let (reply, mut receive) = oneshot::channel();
        let waiting = Arc::new(AtomicBool::new(true));
        let job = Job {
            issued: false,
            queued_us: asyncrt::mono_us(),
            permit,
            command,
            deadline,
            waiting: waiting.clone(),
            reply,
        };
        match self.queue.try_send(Work::Execute(job)) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_)) => {
                metrics.stages.queue_full.fetch_add(1, Ordering::Relaxed);
                return Err(crate::engine_api::CellOverloaded.into());
            }
            Err(mpsc::error::TrySendError::Closed(_)) => bail!("PGlite activation unavailable"),
        }
        // The timer runs independently of a blocked checkpoint or bucket
        // write. It can return overload only by winning the same flag as
        // the worker. Losing that race means SQL may already be executing.
        let answer = match asyncrt::timeout_at(deadline, &mut receive).await {
            Ok(reply) => reply,
            Err(_) if waiting.swap(false, Ordering::AcqRel) => {
                metrics.stages.queue_expired.fetch_add(1, Ordering::Relaxed);
                return Err(crate::engine_api::CellOverloaded.into());
            }
            Err(_) => receive.await,
        };
        answer.context("PGlite activation lost, commit outcome unknown")?
    }
}

impl Registry {
    pub(crate) fn lookup(&self, cell: &str, epoch: u64) -> Option<Client> {
        self.entries
            .lock()
            .expect("PGlite registry poisoned")
            .get(&(cell.to_owned(), epoch))
            .map(|r| r.client.clone())
    }

    pub(crate) async fn restore(
        &self,
        runtime: &CellRuntime,
        cell: &str,
        spec: &cellar_logic::RestoreSpec,
        generation: &crate::generation::Generation,
    ) -> Result<bool> {
        let binary = match &generation.pglite_helper {
            Some(path) => path.clone(),
            None => std::env::current_exe()?.with_file_name("cellar-pglite"),
        };
        let limits = generation.pglite_limits;
        let standby = generation.pglite_standby.clone();
        let lazy = generation.pglite_lazy;
        let key = (cell.to_owned(), spec.epoch);
        let permit = self
            .capacity
            .clone()
            .try_acquire_owned()
            .context("PGlite helper capacity exhausted")?;
        let dir = runtime.data_dir.join(cell);
        // Combining an incremental briefly needs the parent, delta and
        // output. Standalone archives live on the source volume too.
        let copies =
            if standby.is_some() { 3 } else { 1 } + u64::from(runtime.replication.is_none());
        let disk = self.disk.reserve(key.clone(), &dir, limits, copies).await?;
        let secondary = if let Some(options) = &standby {
            let key = (format!("{cell}@standby"), spec.epoch);
            Some(
                self.disk
                    .reserve(key, &options.directory, limits, 3)
                    .await?,
            )
        } else {
            None
        };
        let (store, prefix, timeout, fresh) = match &runtime.replication {
            Some(replication) => {
                let (store, prefix) = replication.ltx().retirement_storage();
                ensure!(
                    crate::cell_runtime::retirement::read(store.as_ref(), &prefix, cell)
                        .await?
                        .is_none(),
                    "retired PGlite identity"
                );
                (
                    store,
                    prefix,
                    replication.options().durability_timeout,
                    spec.fresh,
                )
            }
            None => {
                let file = crate::cell_runtime::sql_engine::local_archive(runtime, cell);
                let fs = asyncrt::fs();
                let parent = dir.clone();
                let (store, fresh) = asyncrt::blocking(
                    move || -> Result<(Arc<dyn object_store::ObjectStore>, bool)> {
                        fs.create_dir_all(&parent)?;
                        let fresh = match fs.metadata(&file) {
                            Ok(_) => false,
                            Err(e) if e.kind() == std::io::ErrorKind::NotFound => true,
                            Err(e) => return Err(e.into()),
                        };
                        Ok((Arc::new(crate::local_store::LocalStore::open(file)?), fresh))
                    },
                )
                .await??;
                (store, String::new(), Duration::from_secs(10), fresh)
            }
        };
        let replication = runtime.replication.as_ref().map(|r| r.ltx());
        if let Some(manager) = replication.as_ref().and_then(|r| r.postgres_manager()) {
            ensure!(
                manager.postgres_covered(Some(cell)),
                "PostgreSQL fleet tail has not been archived"
            );
        }
        let mut journal = Journal::claim(store, &prefix, cell, spec.epoch, fresh).await?;
        let restored = journal.base().is_some();
        let metrics = Arc::new(operations::Metrics::default());
        let work = Working::open(
            binary.clone(),
            dir.clone(),
            &mut journal,
            limits,
            standby.clone(),
            lazy.then(|| (self.cache.clone(), metrics.clone())),
        )
        .await?;
        metrics.last_lsn.store(work.base_end.0, Ordering::Relaxed);
        if work.replica.is_some() {
            metrics.replay_lsn.store(work.base_end.0, Ordering::Relaxed);
        }
        let proof = Arc::new(Proof {
            metrics,
            limits,
            admission: Arc::default(),
            ticket: Arc::new(AtomicU64::new(work.db.position().ticket)),
            replication,
            peer: Mutex::default(),
            changed: Default::default(),
            stopped: AtomicBool::new(false),
        });
        let (queue, rx) = mpsc::channel(CAPACITY);
        let (stop, exit) = oneshot::channel();
        let client = Client {
            queue,
            proof: proof.clone(),
        };
        let owner = supervision::Owner {
            standby,
            binary,
            dir,
            limits,
            journal,
            queue: rx,
            stop: exit,
            proof,
            timeout,
        };
        let join = asyncrt::try_spawn(async move {
            let _reserved = (permit, disk, secondary);
            let result = owner.run(work).await;
            if let Err(cause) = &result {
                tracing::error!(error=%cause,"PGlite owner stopped");
            }
            result
        })?;
        let mut table = self.entries.lock().expect("PGlite registry poisoned");
        ensure!(!table.contains_key(&key), "duplicate PGlite activation");
        table.insert(key, Resident { client, stop, join });
        Ok(restored)
    }

    pub(crate) async fn stop(&self, cell: &str, epoch: u64) -> Result<bool> {
        let resident = self
            .entries
            .lock()
            .expect("PGlite registry poisoned")
            .remove(&(cell.to_owned(), epoch));
        let Some(resident) = resident else {
            return Ok(false);
        };
        let _ = resident.stop.send(());
        resident.join.await??;
        Ok(true)
    }
}

async fn serve(
    mut work: Working,
    owner: &mut supervision::Owner,
    sync: mpsc::Sender<maintenance::Request>,
    pending: &mut Option<standby::Pending>,
    delivery: &mut delivery::Delivery,
) -> Result<()> {
    let journal = &mut owner.journal;
    let queue = &mut owner.queue;
    let stop = &mut owner.stop;
    let proof = &owner.proof;
    let timeout = owner.timeout;
    let mut last_probe = asyncrt::mono_ms();
    let mut retained = work.db.position().flushed;
    let mut checkpoint = retained;
    let mut flushing = flushing::Flushing::default();
    let mut grouping = pipeline::Controller::default();
    loop {
        if let Some(task) = pending.take() {
            (work, *pending) = task.finish(work, journal, &proof.metrics, false).await?;
            if pending.is_none() {
                checkpoint = work.base_end;
                retained = work.base_end;
            }
        }
        let durable = journal
            .end()
            .context("missing PostgreSQL boundary")?
            .flushed;
        if let Some((pages, budget_us)) =
            flushing.offer(durable.0, &proof.admission, asyncrt::mono_ms())
        {
            let (next, result) = work
                .command(Command::FlushBuffers { pages, budget_us })
                .await?;
            let Outcome::Flushed { pages, remaining } = result else {
                bail!("missing PostgreSQL maintenance state")
            };
            proof
                .metrics
                .flushed
                .fetch_add(u64::from(pages), Ordering::Relaxed);
            proof
                .metrics
                .dirty
                .store(u64::from(remaining), Ordering::Relaxed);
            flushing.completed(pages, remaining);
            work = next;
        }
        if let Some(sweep) = work.sweep.take() {
            match sync.try_send(maintenance::Request::Collect(sweep)) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(maintenance::Request::Collect(sweep))) => {
                    work.sweep = Some(sweep)
                }
                Err(_) => bail!("PostgreSQL maintenance stopped"),
            }
        }
        let first = asyncrt::select_biased! {
            "stop PGlite admission before starting another queued transaction";
            _=&mut *stop=>break,
            first=queue.recv()=>match first {Some(job)=>Some(job),None=>break},
            _=asyncrt::sleep(if pending.is_some(){Duration::from_millis(10)}else{flushing.idle_delay()})=>None,
        };
        let Some(first) = first else {
            let now = asyncrt::mono_ms();
            if now.saturating_sub(last_probe) >= 1000 {
                delivery.drain(&mut work).await?;
                work = work.probe(proof.metrics.clone()).await?;
                last_probe = now;
            }
            continue;
        };
        let mut batch = pipeline::Batch::default();
        let under_pressure = || !proof.admission.may_sync(asyncrt::mono_ms());
        batch.ready(first, queue, grouping.limit(under_pressure()));
        let mut jobs = std::mem::take(&mut batch.jobs);
        // A paged activation is read-only until a private complete base
        // exists. Do not let query queue timers expire inside hydration.
        if work.db.is_paged()
            && (batch.control.is_some()
                || jobs.iter().any(|job| {
                    matches!(&job.command, Command::Script { .. })
                        || matches!(&job.command,Command::Query(q) if !q.read_only)
                }))
        {
            let live: Vec<_> = jobs
                .into_iter()
                .filter_map(|job| job.claim(&proof.metrics))
                .collect();
            if !live.is_empty() || batch.control.is_some() {
                (work, _) = work.command(Command::Materialize).await?;
                work = work.rebase(journal).await?;
                checkpoint = work.base_end;
                retained = work.base_end;
                proof.metrics.last_lsn.store(retained.0, Ordering::Relaxed);
            }
            jobs = live;
        }
        let mut executed;
        (work, executed) = pipeline::execute(work, jobs, proof.metrics.clone()).await?;
        let mut depth = 0;
        loop {
            let position = work.db.position();
            let previous = proof.ticket.load(Ordering::Acquire);
            if position.ticket <= previous {
                executed.release();
                if executed.rebuild {
                    bail!("discarding PostgreSQL working files after quota rollback");
                }
                break;
            }
            let deadline = asyncrt::mono_ms()
                .saturating_add(timeout.as_millis().try_into().unwrap_or(u64::MAX));
            let stages = &proof.metrics.stages;
            let start = asyncrt::mono_us();
            let group = asyncrt::timeout_at(deadline, physical::capture_group(journal, &work))
                .await
                .context("PGlite capture timeout, outcome unknown")??;
            stages.capture.finish(start);
            let wal_bytes = group.wal.end.flushed.0 - group.wal.start.0;
            let standby = work.replica.is_some() || delivery.active();
            // Keep the bounded capture until publication succeeds. Large
            // groups contain only piece references and stay pinned on disk.
            let captured = standby.then(|| group.clone());
            let threshold =
                work.limits.recovery_wal_bytes - if standby { work.limits.wal_bytes } else { 0 };
            // Never execute across a lifecycle barrier, frozen snapshot,
            // retention advance, checkpoint, or a quota-induced rebuild.
            let overlap = !batch.bounded()
                && !executed.rebuild
                && pending.is_none()
                && stop.is_empty()
                && depth < CAPACITY
                && !work.db.is_paged()
                && position.flushed.0.saturating_sub(retained.0)
                    < ADVANCE_BYTES.min(work.limits.wal_bytes / 4)
                && position.flushed.0.saturating_sub(checkpoint.0) < CHECKPOINT_BYTES
                && position.flushed.0.saturating_sub(work.base_end.0) < threshold;
            let mut next = pipeline::Batch::default();
            let mut ahead = None;
            let total = executed.len();
            let elapsed = executed.micros;
            let rebuild = executed.rebuild;
            {
                let publish = async {
                    let start = asyncrt::mono_us();
                    asyncrt::timeout_at(
                        deadline,
                        proof.prove(journal, group, deadline, || executed.release()),
                    )
                    .await
                    .context("PGlite proof timeout, outcome unknown")??;
                    executed.release();
                    stages
                        .commits
                        .fetch_add(position.ticket - previous, Ordering::Relaxed);
                    stages.wal_bytes.fetch_add(wal_bytes, Ordering::Relaxed);
                    anyhow::Ok(stages.publish.finish(start))
                };
                let target = grouping.target();
                let mut publish = Box::pin(publish);
                let completed = if overlap {
                    asyncrt::select_biased! {
                        "return a completed proof before collecting more SQL";
                        result=&mut publish=>Some(result?),
                        _=next.gather(queue,target,grouping.limit(under_pressure()))=>None,
                    }
                } else {
                    Some(publish.as_mut().await?)
                };
                let duration = if let Some(duration) = completed {
                    duration
                } else if next.jobs.is_empty() || !stop.is_empty() {
                    publish.await?
                } else {
                    stages.overlap.fetch_add(1, Ordering::Relaxed);
                    let execution = pipeline::execute(
                        work,
                        std::mem::take(&mut next.jobs),
                        proof.metrics.clone(),
                    );
                    // Both futures finish even when either one fails. The next
                    // group is private until the previous archive CAS succeeds.
                    let (published, result) = futures_util::future::join(publish, execution).await;
                    let duration = published?;
                    let (source, result) = result?;
                    work = source;
                    ahead = Some(result);
                    duration
                };
                grouping.sample(elapsed, total, duration, wal_bytes);
            }
            if let Some(group) = captured {
                delivery.enqueue(&mut work, &proof.metrics, group).await?;
            }
            if rebuild {
                bail!("discarding PostgreSQL working files after quota rollback");
            }
            if batch.bounded() {
                break;
            }
            batch = next;
            if let Some(result) = ahead {
                executed = result;
            } else if !batch.jobs.is_empty() && stop.is_empty() {
                (work, executed) =
                    pipeline::execute(work, std::mem::take(&mut batch.jobs), proof.metrics.clone())
                        .await?;
            } else {
                for job in batch.jobs.drain(..) {
                    let _ = job
                        .reply
                        .send(Err(anyhow!("PGlite activation closing before admission")));
                }
                break;
            }
            depth += 1;
        }
        if let Some(barrier) = batch.barrier {
            delivery.drain(&mut work).await?;
            let _ = barrier.send(());
        }
        let control = batch.control;
        let durable = journal.end().context("missing PGlite boundary")?.flushed;
        let action = control.as_ref().map(|c| c.action);
        if work.db.is_paged() {
            continue;
        }
        let mut durable = durable;
        if let Some(task) = pending.as_mut() {
            task.include(journal)?;
        }
        if let Some(task) = pending.take() {
            // While the standby is frozen for an exact cut, keep the slot
            // fixed. Bound both the lag and the metadata needed to catch up.
            let wait = control.is_some()
                || durable.0 - retained.0 >= ADVANCE_BYTES.min(work.limits.wal_bytes / 4)
                || durable.0 - work.base_end.0 >= work.limits.recovery_wal_bytes;
            (work, *pending) = task.finish(work, journal, &proof.metrics, wait).await?;
            if pending.is_some() {
                continue;
            }
            durable = work.base_end;
            retained = durable;
            checkpoint = durable;
        }
        let threshold = if work.replica.is_some() || delivery.active() {
            work.limits.recovery_wal_bytes - work.limits.wal_bytes
        } else {
            work.limits.recovery_wal_bytes
        };
        if durable.0 - work.base_end.0 >= threshold
            || matches!(action, Some(operations::Action::Snapshot))
        {
            delivery.drain(&mut work).await?;
            if work.replica.is_some() {
                let (source, task) = work.start_backup(journal, control).await?;
                work = source;
                *pending = Some(task);
                continue;
            }
            let started = asyncrt::mono_us();
            work = work.rebase(journal).await?;
            proof
                .metrics
                .last_lsn
                .store(work.base_end.0, Ordering::Relaxed);
            proof.metrics.snapshots.fetch_add(1, Ordering::Relaxed);
            proof.metrics.max_snapshot_us.fetch_max(
                asyncrt::mono_us().saturating_sub(started),
                Ordering::Relaxed,
            );
            if let Some(request) = control {
                let _ = request.reply.send(());
            }
            retained = work.base_end;
            checkpoint = retained;
            continue;
        }
        if durable.0 - retained.0 >= ADVANCE_BYTES.min(work.limits.wal_bytes / 4) {
            delivery.drain(&mut work).await?;
            (work, _) = work.command(Command::Advance { through: durable }).await?;
            retained = durable;
            if let Err(mpsc::error::TrySendError::Closed(_)) =
                sync.try_send(maintenance::Request::Flush)
            {
                bail!("PostgreSQL file pre-sync failed")
            }
        }
        let bytes = durable.0 - checkpoint.0;
        if control.is_some()
            || (bytes >= CHECKPOINT_BYTES && (queue.is_empty() || bytes >= 2 * CHECKPOINT_BYTES))
        {
            let started = asyncrt::mono_us();
            (work, _) = work.command(Command::Checkpoint).await?;
            checkpoint = durable;
            proof.metrics.checkpoints.fetch_add(1, Ordering::Relaxed);
            proof.metrics.max_checkpoint_us.fetch_max(
                asyncrt::mono_us().saturating_sub(started),
                Ordering::Relaxed,
            );
            if let Some(request) = control {
                let _ = request.reply.send(());
            }
        }
    }
    queue.close();
    while let Ok(item) = queue.try_recv() {
        let Work::Execute(job) = item else { continue };
        let _ = job
            .reply
            .send(Err(anyhow!("PGlite activation closing before admission")));
    }
    delivery.drain(&mut work).await?;
    asyncrt::blocking(move || {
        drop(work.replica.take());
        let answer = work.db.call(Command::Shutdown);
        drop(work);
        answer
    })
    .await??;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_client() -> (Client, mpsc::Receiver<Work>) {
        let (queue, receiver) = mpsc::channel(CAPACITY);
        let client = Client {
            queue,
            proof: Arc::new(Proof {
                metrics: Arc::default(),
                limits: Default::default(),
                ticket: Arc::default(),
                replication: None,
                peer: Mutex::default(),
                changed: Default::default(),
                admission: Arc::default(),
                stopped: AtomicBool::new(false),
            }),
        };
        (client, receiver)
    }

    #[tokio::test]
    async fn postgres_operator_reports_only_proven_refusals() -> Result<()> {
        use serde_json::{json, Value};

        let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
        let check = domain
            .run(async {
                let (client, mut receiver) = test_client();
                let post =
                    |body: Value| client.operator("POST", body.to_string().into_bytes().into());
                let invalid = post(json!({"engine":"sqlite"})).await?;
                assert_eq!(invalid.status, 400);
                assert!(crate::refusal::proven(&serde_json::from_slice(
                    &invalid.body
                )?));
                assert!(receiver.try_recv().is_err());

                let mut sql = Box::pin(post(
                    json!({"engine":"pglite","exec":{"sql":"INSERT INTO t VALUES (1)"}}),
                ));
                assert!(futures_util::poll!(&mut sql).is_pending());
                let Work::Execute(job) = receiver.try_recv()? else {
                    bail!("expected a PostgreSQL script")
                };
                assert!(job
                    .reply
                    .send(Ok(Answer {
                        result: Outcome::Refused {
                            code: "23505".into(),
                            message: "duplicate key".into(),
                            rebuild: false,
                        },
                        write: None,
                        observed: None,
                    }))
                    .is_ok());
                let rollback = sql.await?;
                assert_eq!(rollback.status, 400);
                assert_eq!(
                    serde_json::from_slice::<Value>(&rollback.body)?,
                    json!({"error":"duplicate key","outcome":"not_committed"})
                );

                let mut snapshot =
                    Box::pin(post(json!({"engine":"pglite","maintenance":"snapshot"})));
                assert!(futures_util::poll!(&mut snapshot).is_pending());
                let Work::Control(control) = receiver.try_recv()? else {
                    bail!("expected a snapshot request")
                };
                drop(control.reply);
                let lost = snapshot.await?;
                assert_eq!(lost.status, 400);
                assert_eq!(
                    serde_json::from_slice::<Value>(&lost.body)?,
                    json!({"error":"PostgreSQL maintenance outcome unknown"})
                );
                anyhow::Ok(())
            })
            .await;
        domain.shutdown().await;
        check?
    }

    #[tokio::test]
    async fn postgres_deadline_only_withdraws_unclaimed_work() -> Result<()> {
        let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
        let check = domain
            .run(async {
                let (client, mut receiver) = test_client();
                let now = asyncrt::mono_ms();
                let held = (0..CAPACITY)
                    .map(|_| client.proof.admission.reserve(now).unwrap())
                    .collect::<Vec<_>>();
                let mut blocked = Box::pin(client.submit(Command::Migrations, None));
                assert!(futures_util::poll!(&mut blocked).is_pending());
                client.proof.admission.fence();
                drop(held);
                assert!(blocked
                    .await
                    .is_err_and(|e| e.is::<crate::engine_api::CellOverloaded>()));
                assert!(receiver.try_recv().is_err());
                let mut sent = Box::pin(client.submit(Command::Migrations, None));
                assert!(futures_util::poll!(&mut sent).is_pending());
                let Some(Work::Execute(stale)) = receiver.recv().await else {
                    bail!("missing request at fence")
                };
                client.proof.admission.fence();
                assert!(stale.claim(&client.proof.metrics).is_none());
                assert!(sent
                    .await
                    .is_err_and(|e| e.is::<crate::engine_api::CellOverloaded>()));
                let refused = client.submit(Command::Migrations, None).await;
                assert!(refused.is_err_and(|e| e.is::<crate::engine_api::CellOverloaded>()));
                let Some(Work::Execute(expired)) = receiver.recv().await else {
                    bail!("missing queued request")
                };
                assert!(!expired.waiting.swap(false, Ordering::AcqRel));
                drop(expired);
                let mut request = Box::pin(client.submit(Command::Migrations, None));
                assert!(futures_util::poll!(&mut request).is_pending());
                let Some(Work::Execute(issued)) = receiver.recv().await else {
                    bail!("missing claimed request")
                };
                assert!(issued.waiting.swap(false, Ordering::AcqRel));
                asyncrt::sleep_until(issued.deadline + 2).await;
                assert!(futures_util::poll!(&mut request).is_pending());
                assert!(issued
                    .reply
                    .send(Ok(Answer {
                        result: Outcome::History(Vec::new()),
                        write: None,
                        observed: None,
                    }))
                    .is_ok());
                assert!(matches!(request.await?.result, Outcome::History(_)));
                anyhow::Ok(())
            })
            .await;
        domain.shutdown().await;
        check?
    }
}

#[cfg(test)]
#[path = "pipeline_failure_tests.rs"]
mod pipeline_failure_tests;
