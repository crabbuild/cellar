// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! PostgreSQL owner activations. Admission and cancellation are separate
//! from execution. Once issued, a mutation must finish capture or fence the
//! activation even if its caller has disappeared.

mod admission;
mod dispatch;
mod journal;
mod maintenance;
mod physical;

use crate::{asyncrt, cell_runtime::CellRuntime};
use anyhow::{anyhow, bail, ensure, Context, Result};
use cellar_pglite::{Command, Outcome};
use journal::Journal;
use physical::Working;
use std::{
    collections::HashMap,
    path::PathBuf,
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
}

impl Default for Registry {
    fn default() -> Self {
        Self {
            entries: Arc::default(),
            capacity: Arc::new(Semaphore::new(MAX_HELPERS)),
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
    admission: Arc<Admission>,
    ticket: AtomicU64,
    stopped: AtomicBool,
}

enum Work {
    Execute(Job),
    Drain(oneshot::Sender<()>),
}

struct Job {
    permit: Permit,
    command: Command,
    deadline: u64,
    waiting: Arc<AtomicBool>,
    reply: oneshot::Sender<Result<Answer>>,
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
        self.covered(0)?;
        let (reply, mut receive) = oneshot::channel();
        let now = asyncrt::mono_ms();
        let permit = self
            .proof
            .admission
            .reserve(now)
            .ok_or(crate::engine_api::CellOverloaded)?;
        let until = now.saturating_add(QUEUE_MS);
        let deadline = deadline.map_or(until, |d| d.min(until));
        let waiting = Arc::new(AtomicBool::new(true));
        let job = Job {
            permit,
            command,
            deadline,
            waiting: waiting.clone(),
            reply,
        };
        match self.queue.try_send(Work::Execute(job)) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_)) => {
                return Err(crate::engine_api::CellOverloaded.into())
            }
            Err(mpsc::error::TrySendError::Closed(_)) => bail!("PGlite activation unavailable"),
        }
        // The timer runs independently of a blocked checkpoint or bucket
        // write. It can return overload only by winning the same flag as
        // the worker. Losing that race means SQL may already be executing.
        let answer = match asyncrt::timeout_at(deadline, &mut receive).await {
            Ok(reply) => reply,
            Err(_) if waiting.swap(false, Ordering::AcqRel) => {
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
        binary: PathBuf,
    ) -> Result<bool> {
        let key = (cell.to_owned(), spec.epoch);
        let permit = self
            .capacity
            .clone()
            .try_acquire_owned()
            .context("PGlite helper capacity exhausted")?;
        let dir = runtime.data_dir.join(cell);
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
        let mut journal = Journal::claim(store, &prefix, cell, spec.epoch, fresh).await?;
        let restored = journal.base().is_some();
        let work = Working::open(binary, dir, &mut journal).await?;
        let proof = Arc::new(Proof {
            admission: Arc::default(),
            ticket: AtomicU64::new(work.db.position().ticket),
            stopped: AtomicBool::new(false),
        });
        let (queue, rx) = mpsc::channel(CAPACITY);
        let (stop, exit) = oneshot::channel();
        let client = Client {
            queue,
            proof: proof.clone(),
        };
        let join = asyncrt::try_spawn(async move {
            let _capacity = permit;
            let (kick, requests) = mpsc::channel(1);
            let sync = asyncrt::try_spawn(maintenance::run(
                work.root.clone(),
                proof.admission.clone(),
                requests,
            ))?;
            let result = serve(work, journal, rx, exit, &proof, timeout, kick).await;
            proof.stopped.store(true, Ordering::Release);
            sync.await??;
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
    mut journal: Journal,
    mut queue: mpsc::Receiver<Work>,
    mut stop: oneshot::Receiver<()>,
    proof: &Proof,
    timeout: Duration,
    sync: mpsc::Sender<()>,
) -> Result<()> {
    let mut retained = work.db.position().flushed;
    let mut checkpoint = retained;
    loop {
        let first = asyncrt::select_biased! {
            "stop PGlite admission before starting another queued transaction";
            _=&mut stop=>break,
            first=queue.recv()=>match first {Some(job)=>job,None=>break},
        };
        // Group only the requests already waiting. A single writer never
        // sleeps to fill a batch. Each query still has its own transaction.
        let mut jobs = Vec::with_capacity(CAPACITY);
        let mut barrier = None;
        let mut item = Some(first);
        while let Some(job) = item {
            match job {
                Work::Execute(job) => jobs.push(job),
                Work::Drain(reply) => {
                    barrier = Some(reply);
                    break;
                }
            }
            if jobs.len() >= CAPACITY {
                break;
            }
            item = queue.try_recv().ok();
        }
        let (next, replies) = asyncrt::blocking(move || -> Result<_> {
            let mut replies = Vec::with_capacity(jobs.len());
            for Job {
                permit,
                command,
                deadline,
                waiting,
                reply,
            } in jobs
            {
                if reply.is_closed() || !waiting.swap(false, Ordering::AcqRel) {
                    continue;
                }
                if asyncrt::mono_ms() >= deadline {
                    let _ = reply.send(Err(crate::engine_api::CellOverloaded.into()));
                    continue;
                }
                let before = work.db.position().ticket;
                let result = work.db.call(command)?;
                let after = work.db.position().ticket;
                let write = (before < after).then_some(after);
                let observed = (write.is_none() && after > 0).then_some(after);
                replies.push((
                    permit,
                    reply,
                    Answer {
                        result,
                        write,
                        observed,
                    },
                ));
            }
            Ok((work, replies))
        })
        .await??;
        work = next;
        let position = work.db.position();
        if position.ticket > proof.ticket.load(Ordering::Acquire) {
            asyncrt::timeout(timeout, physical::prove(&mut journal, &work))
                .await
                .map_err(|_| anyhow!("PGlite proof timeout, outcome unknown"))??;
            proof.ticket.store(position.ticket, Ordering::Release);
        }
        for (permit, reply, answer) in replies {
            drop(permit);
            let _ = reply.send(Ok(answer));
        }
        if let Some(barrier) = barrier {
            let _ = barrier.send(());
        }
        let durable = journal.end().context("missing PGlite boundary")?.flushed;
        if durable.0 - retained.0 >= ADVANCE_BYTES {
            (work, _) = work.command(Command::Advance { through: durable }).await?;
            retained = durable;
            if let Err(mpsc::error::TrySendError::Closed(_)) = sync.try_send(()) {
                bail!("PostgreSQL file pre-sync failed")
            }
        }
        let bytes = durable.0 - checkpoint.0;
        if bytes >= CHECKPOINT_BYTES && (queue.is_empty() || bytes >= 2 * CHECKPOINT_BYTES) {
            (work, _) = work.command(Command::Checkpoint).await?;
            checkpoint = durable;
        }
    }
    queue.close();
    while let Ok(item) = queue.try_recv() {
        let Work::Execute(job) = item else { continue };
        let _ = job
            .reply
            .send(Err(anyhow!("PGlite activation closing before admission")));
    }
    asyncrt::blocking(move || {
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

    #[tokio::test]
    async fn postgres_deadline_only_withdraws_unclaimed_work() -> Result<()> {
        let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
        let check = domain
            .run(async {
                let (queue, mut receiver) = mpsc::channel(CAPACITY);
                let client = Client {
                    queue,
                    proof: Arc::new(Proof {
                        ticket: AtomicU64::new(0),
                        admission: Arc::default(),
                        stopped: AtomicBool::new(false),
                    }),
                };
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
