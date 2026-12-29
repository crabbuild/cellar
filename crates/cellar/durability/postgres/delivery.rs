// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! One ordered standby writer. Only archive-confirmed WAL enters this
//! queue. The source slot pins its bytes until a successful drain.

use super::{asyncrt, operations::Metrics, standby::Replica, Working};
use anyhow::{ensure, Context, Result};
use cellar_pglite::archive::Wal;
use std::sync::Arc;
use tokio::sync::mpsc;

#[derive(Default)]
pub(super) struct Delivery(Option<Worker>);

struct Worker {
    queue: mpsc::Sender<Wal>,
    join: asyncrt::TaskHandle<Result<Replica>>,
}

impl Delivery {
    pub fn active(&self) -> bool {
        self.0.is_some()
    }

    pub async fn enqueue(
        &mut self,
        work: &mut Working,
        metrics: &Arc<Metrics>,
        wal: Wal,
    ) -> Result<()> {
        if self.0.is_none() {
            let Some(mut replica) = work.replica.take() else {
                // A frozen backup owns its replica and collects its own suffix.
                return Ok(());
            };
            let root = work.root.clone();
            let timeline = work.db.cluster().timeline;
            let metrics = metrics.clone();
            let (queue, mut receiver) = mpsc::channel::<Wal>(super::CAPACITY);
            let join = asyncrt::try_spawn(async move {
                let mut last_probe = asyncrt::mono_ms();
                while let Some(wal) = receiver.recv().await {
                    let started = asyncrt::mono_us();
                    let pin = root.clone();
                    let sample = asyncrt::mono_ms().saturating_sub(last_probe) >= 1000;
                    let (next, at) = asyncrt::blocking(move || {
                        replica.deliver(&pin.path().join("data"), timeline, &wal)?;
                        let at = sample.then(|| replica.replay_lsn()).transpose()?;
                        anyhow::Ok((replica, at))
                    })
                    .await??;
                    replica = next;
                    if let Some(at) = at {
                        metrics
                            .replay_lsn
                            .store(at.0, std::sync::atomic::Ordering::Relaxed);
                        last_probe = asyncrt::mono_ms();
                    }
                    metrics.stages.delivery.finish(started);
                }
                Ok(replica)
            })?;
            self.0 = Some(Worker { queue, join });
        }
        // Backpressure is bounded by both descriptor count and the source
        // retention window. A closed worker must never silently lose a group.
        self.0
            .as_ref()
            .context("missing standby sender")?
            .queue
            .send(wal)
            .await
            .map_err(|_| anyhow::anyhow!("PostgreSQL standby delivery failed"))
    }

    pub async fn drain(&mut self, work: &mut Working) -> Result<()> {
        if let Some(worker) = self.0.take() {
            drop(worker.queue);
            let replica = worker.join.await??;
            ensure!(
                work.replica.is_none(),
                "multiple PostgreSQL standby writers"
            );
            work.replica = Some(replica);
        }
        Ok(())
    }

    pub async fn discard(self) {
        if let Some(worker) = self.0 {
            drop(worker.queue);
            if let Ok(Ok(replica)) = worker.join.await {
                let _ = asyncrt::blocking(move || drop(replica)).await;
            }
        }
    }
}
