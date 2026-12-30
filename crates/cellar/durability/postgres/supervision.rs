// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! One activation can have several disposable backends. A replacement may
//! resume its own published version only. It cannot claim a new ownership
//! epoch, repeat a query, or trust the abandoned cluster's local WAL.

use super::{asyncrt, maintenance, serve, Journal, Proof, Work, Working};
use anyhow::{ensure, Context, Result};
use cellar_pglite::limits::StorageLimits;
use std::{
    path::PathBuf,
    sync::{atomic::Ordering, Arc},
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};

const MAX_RESTARTS: usize = 3;
const WINDOW_MS: u64 = 60_000;

pub(super) struct Owner {
    pub binary: PathBuf,
    pub dir: PathBuf,
    pub limits: StorageLimits,
    pub standby: Option<cellar_pglite::standby::StandbyOptions>,
    pub journal: Journal,
    pub queue: mpsc::Receiver<Work>,
    pub stop: oneshot::Receiver<()>,
    pub proof: Arc<Proof>,
    pub timeout: Duration,
}

impl Drop for Owner {
    fn drop(&mut self) {
        self.proof.fence();
    }
}

impl Owner {
    fn refuse_waiters(&mut self) {
        while let Ok(item) = self.queue.try_recv() {
            if let Work::Execute(job) = item {
                let _ = job
                    .reply
                    .send(Err(crate::engine_api::CellOverloaded.into()));
            }
        }
    }

    async fn recover(&mut self) -> Result<Option<Working>> {
        for retry in 0..=2 {
            let fence = asyncrt::select_biased! {
                "stop before an unadmitted replacement claims the previous version";
                _=&mut self.stop=>return Ok(None),
                result=asyncrt::timeout(self.timeout, self.journal.resume())=>result,
            };
            match fence {
                Ok(Ok(())) => break,
                Ok(Err(error)) if retry == 2 || !error.is::<object_store::Error>() => {
                    return Err(error)
                }
                Err(timeout) if retry == 2 => {
                    return Err(timeout).context("PostgreSQL generation fence timed out")
                }
                _ => asyncrt::sleep(Duration::from_millis(100 << retry)).await,
            }
        }
        // The fleet pins follow archive coverage, even if reconstructing
        // the backend fails. Publishing this ticket leaves admission fenced.
        let end = self
            .journal
            .end()
            .context("missing reconciled PostgreSQL boundary")?;
        ensure!(
            end.ticket >= self.proof.ticket.load(Ordering::Acquire),
            "PostgreSQL reconciliation lost a proven ticket"
        );
        self.proof.published(end.ticket);
        self.proof
            .metrics
            .last_lsn
            .store(end.flushed.0, Ordering::Relaxed);
        // Once reconstruction has entered blocking storage or started a
        // helper, finish it under this reservation before observing stop.
        Working::open(
            self.binary.clone(),
            self.dir.clone(),
            &mut self.journal,
            self.limits,
            self.standby.clone(),
            None,
        )
        .await
        .map(Some)
    }

    pub async fn run(mut self, mut work: Working) -> Result<()> {
        let mut window = asyncrt::mono_ms();
        let mut attempts = 0;
        loop {
            let (kick, requests) = mpsc::channel(1);
            let sync = asyncrt::try_spawn(maintenance::run(
                work.root.clone(),
                self.proof.admission.clone(),
                self.proof.metrics.clone(),
                requests,
            ))?;
            let mut pending = None;
            let mut delivery = super::delivery::Delivery::default();
            let result = serve(work, &mut self, kick, &mut pending, &mut delivery).await;
            self.proof.fence();
            if let Err(cause) = &result {
                // Emit the cause before discarding workers. The host
                // can shut down as soon as a caller sees the fence.
                tracing::debug!(error = ?cause, "PostgreSQL owner fenced");
            }
            self.refuse_waiters();
            delivery.discard().await;
            if let Some(task) = pending {
                task.discard().await;
            }
            // The sync task holds a pin on the old cluster. Always join
            // before reusing the reservation for another private directory.
            let maintenance = sync.await?;
            tracing::debug!(stages=%self.proof.metrics.stages.snapshot(), "PostgreSQL owner stage totals");
            let Err(error) = result else {
                return maintenance;
            };
            if let Err(cause) = maintenance {
                tracing::warn!(error=%cause, "PostgreSQL pre-sync stopped");
            }
            if self.queue.is_closed() {
                return Err(error);
            }
            let now = asyncrt::mono_ms();
            if now.saturating_sub(window) >= WINDOW_MS {
                window = now;
                attempts = 0;
            }
            ensure!(
                attempts < MAX_RESTARTS,
                "PostgreSQL restart limit reached: {error:#}"
            );
            attempts += 1;
            tracing::warn!(error=%error, attempts, "fenced PostgreSQL backend, restoring published history");
            let Some(restored) = self.recover().await? else {
                return Ok(());
            };
            let ticket = restored.db.position().ticket;
            ensure!(
                ticket >= self.proof.ticket.load(Ordering::Acquire),
                "PostgreSQL recovery lost a proven ticket"
            );
            self.refuse_waiters();
            self.proof.metrics.restarts.fetch_add(1, Ordering::Relaxed);
            self.proof
                .metrics
                .last_lsn
                .store(restored.base_end.0, Ordering::Relaxed);
            self.proof.published(ticket);
            self.proof.stopped.store(false, Ordering::Release);
            work = restored;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::postgres::{journal::Group, Client};
    use cellar_pglite::{
        archive::{Piece, Wal},
        wal::Lsn,
        Position,
    };
    use object_store::memory::InMemory;
    use std::sync::atomic::{AtomicBool, AtomicU64};

    #[tokio::test]
    async fn reconciled_wal_unpins_the_log_even_when_reopening_fails() -> Result<()> {
        let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
        let run = domain
            .run(async {
                let store = Arc::new(InMemory::new());
                let mut journal = Journal::claim(store.clone(), "", "pg", 1, true).await?;
                journal.begin_snapshot()?;
                // Valid object hash, invalid physical backup. Reconciliation
                // succeeds but the backend cannot start from this descriptor.
                let invalid = journal.put(vec![7]).await?;
                let start = Lsn(8192);
                journal
                    .replace(
                        invalid,
                        Position {
                            ticket: 0,
                            flushed: start,
                        },
                    )
                    .await?;
                let inline = vec![11; 8192];
                let end = Position {
                    ticket: 1,
                    flushed: Lsn(16384),
                };
                journal.pending = Some(journal.record(&Group {
                    wal: Wal {
                        start,
                        end,
                        pieces: vec![Piece::of(&inline)?],
                    },
                    inline,
                })?);
                let ticket = Arc::new(AtomicU64::new(0));
                let proof = Arc::new(Proof {
                    ticket: ticket.clone(),
                    metrics: Default::default(),
                    limits: Default::default(),
                    admission: Default::default(),
                    peer: Default::default(),
                    changed: Default::default(),
                    replication: None,
                    stopped: AtomicBool::new(true),
                });
                let (queue, receiver) = mpsc::channel(1);
                let client = Client {
                    queue,
                    proof: proof.clone(),
                };
                let (_stop, stop) = oneshot::channel();
                let dir = tempfile::tempdir()?;
                let mut owner = Owner {
                    binary: dir.path().join("no-helper"),
                    dir: dir.path().into(),
                    limits: Default::default(),
                    standby: None,
                    journal,
                    queue: receiver,
                    stop,
                    proof,
                    timeout: Duration::from_secs(10),
                };
                assert!(owner.recover().await.is_err());
                assert_eq!(Journal::load(store, "", "pg").await?.end(), Some(end));
                assert_eq!(ticket.load(Ordering::Acquire), 1);
                assert!(client.covered(0).is_err());
                anyhow::Ok(())
            })
            .await;
        domain.shutdown().await;
        run?
    }
}
