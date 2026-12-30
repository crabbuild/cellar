// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! One ordered standby writer. Only archive-confirmed WAL enters this
//! queue. The source slot pins its bytes until a successful drain.

use super::{asyncrt, journal::Group, operations::Metrics, standby::Replica, Working, CAPACITY};
use anyhow::{ensure, Context, Result};
use std::sync::Arc;
use tokio::sync::mpsc;

#[derive(Default)]
pub(super) struct Delivery(Option<Worker>);

struct Worker {
    queue: mpsc::Sender<Group>,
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
        group: Group,
    ) -> Result<()> {
        if self.0.is_none() {
            let Some(mut replica) = work.replica.take() else {
                // A frozen backup owns its replica and collects its own suffix.
                return Ok(());
            };
            let root = work.root.clone();
            let timeline = work.db.cluster().timeline;
            let metrics = metrics.clone();
            let (queue, mut receiver) = mpsc::channel::<Group>(CAPACITY);
            let join = asyncrt::try_spawn(async move {
                let mut last_probe = asyncrt::mono_ms();
                loop {
                    // Drain only groups already in the queue. The first
                    // confirmed write never waits for a batch to fill.
                    let mut batch = Vec::with_capacity(CAPACITY);
                    let count = receiver.recv_many(&mut batch, CAPACITY).await;
                    if count == 0 {
                        break;
                    }
                    let cached = batch.iter().map(|g| g.inline.len() as u64).sum::<u64>();
                    let started = asyncrt::mono_us();
                    let pin = root.clone();
                    let sample = asyncrt::mono_ms().saturating_sub(last_probe) >= 1000;
                    let (next, at) = asyncrt::blocking(move || {
                        replica.deliver(&pin.path().join("data"), timeline, &batch)?;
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
                    metrics
                        .stages
                        .delivered
                        .fetch_add(count as u64, std::sync::atomic::Ordering::Relaxed);
                    metrics
                        .stages
                        .reused
                        .fetch_add(cached, std::sync::atomic::Ordering::Relaxed);
                    metrics.stages.delivery.finish(started);
                }
                Ok(replica)
            })?;
            self.0 = Some(Worker { queue, join });
        }
        // Each queued group holds at most PEER_BYTES of captured data. The source
        // retention window still bounds lag. A closed worker must surface failure.
        self.0
            .as_ref()
            .context("missing standby sender")?
            .queue
            .send(group)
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
