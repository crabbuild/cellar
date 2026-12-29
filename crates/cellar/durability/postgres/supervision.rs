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
            let result = serve(
                work,
                &mut self.journal,
                &mut self.queue,
                &mut self.stop,
                &self.proof,
                self.timeout,
                kick,
                &mut pending,
            )
            .await;
            self.proof.fence();
            self.refuse_waiters();
            if let Some(task) = pending {
                task.discard().await;
            }
            // The sync task holds a pin on the old cluster. Always join
            // before reusing the reservation for another private directory.
            let maintenance = sync.await?;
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
