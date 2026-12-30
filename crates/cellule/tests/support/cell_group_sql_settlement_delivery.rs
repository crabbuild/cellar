// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Observe the actual reply while its sender is paused inside the receiver wake.
use super::*;
use anyhow::Context as _;
use std::future::Future;
use std::sync::{Condvar, Mutex};
use std::task::{Context, Poll, Wake, Waker};

#[derive(Default)]
struct Delivery {
    entered: tokio::sync::Notify,
    released: Mutex<bool>,
    changed: Condvar,
}

impl Delivery {
    fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.changed.notify_all();
    }
}

impl Wake for Delivery {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.entered.notify_one();
        let mut released = self.released.lock().unwrap();
        while !*released {
            released = self.changed.wait(released).unwrap();
        }
    }
}

struct ReleaseQuery(Option<std::sync::mpsc::SyncSender<()>>);

impl ReleaseQuery {
    fn release(mut self) -> Result<()> {
        self.0.take().context("query cut")?.send(())?;
        Ok(())
    }
}

impl Drop for ReleaseQuery {
    fn drop(&mut self) {
        if let Some(release) = self.0.take() {
            let _ = release.send(());
        }
    }
}

pub(super) async fn qualify(rooted: bool, reconcile: bool) -> Result<()> {
    let (mut fixture, route, cell, reader) = enrolled_sql_cells(rooted).await?;
    let pool = CellGroupSqlPool::start(
        &fixture.cluster.voters[0].log,
        CellSqlLimits {
            workers: 1,
            queue_per_worker: 2,
            // One producer plus the known immutable callback blocker.
            max_pending_cells: 2,
            group_pending_cells: 2,
            node_bytes: 512 * 1024 * 1024,
            group_bytes: 256 * 1024 * 1024,
        },
    )?;
    let delivery = Arc::new(Delivery::default());
    let work = async {
        let authority = fixture.runtimes[0]
            .execution_authority(route.history, cell.clone())
            .await?;
        let CellSqlOutcome::Prepared(prepared) = pool
            .stage(
                fixture.cell_options(&cell).await?,
                authority,
                cell_attempt(226)?,
                true,
                |tx| {
                    tx.execute("UPDATE value SET n=n+1", [])?;
                    Ok(b"settled".to_vec())
                },
            )
            .await?
        else {
            anyhow::bail!("prepared settlement");
        };
        pool.mark_submitted(cell.clone(), prepared.proposal())
            .await?;
        let accepted = accepted_sql(&fixture.runtimes[0], &prepared).await?;
        fixture.drive(Some(accepted.position.index)).await?;
        let authority = fixture.runtimes[0]
            .execution_authority(route.history, cell.clone())
            .await?;
        let reconciliation = fixture.runtimes[0]
            .reconciliation_authority(route.history, cell.clone())
            .await?;

        // Register the finish receiver before SQL may send its result. This is
        // a physical callback-worker cut, independent of image-apply scheduling.
        let options = fixture.cell_options(&reader).await?;
        let read = fixture.runtimes[0]
            .read_authority(
                route.history,
                reader,
                CellReadConsistency::Stale,
                reads::deadline(&fixture, 5_000).await?,
            )
            .await?;
        let (entered, started) = tokio::sync::oneshot::channel();
        let (release, hold) = std::sync::mpsc::sync_channel(1);
        let release = ReleaseQuery(Some(release));
        let reader_pool = pool.clone();
        let query = fixture.cluster.domain.spawn(async move {
            reader_pool
                .query(options, read, move |query, _| {
                    let n: i64 = query.query_row("SELECT n FROM value", [], |row| row.get(0))?;
                    anyhow::ensure!(n == 0);
                    let _ = entered.send(());
                    hold.recv_timeout(Duration::from_secs(5))?;
                    Ok(Vec::new())
                })
                .await
        })?;
        tokio::time::timeout(Duration::from_secs(5), started).await??;

        let caller = pool.clone();
        let proposal = prepared.proposal();
        let mut reply = Box::pin(async move {
            if reconcile {
                match caller.reconcile(proposal, reconciliation).await? {
                    CellSqlReconciliation::Committed(receipt) => Ok(*receipt),
                    _ => Err(ExecutionError::Invalid("committed reconciliation")),
                }
            } else {
                caller.finish(authority).await
            }
        });
        let wake = Waker::from(delivery.clone());
        anyhow::ensure!(reply
            .as_mut()
            .poll(&mut Context::from_waker(&wake))
            .is_pending());
        release.release()?;
        drop(query.await??);
        tokio::time::timeout(Duration::from_secs(5), delivery.entered.notified()).await?;
        let Poll::Ready(receipt) = reply.as_mut().poll(&mut Context::from_waker(Waker::noop()))
        else {
            anyhow::bail!("wake cut must expose the actual settlement result");
        };
        let receipt = receipt?;
        anyhow::ensure!(receipt.receipt().receipt.result() == b"settled");
        anyhow::ensure!(receipt.receipt().version.sequence.get() == 2);
        drop(receipt);
        drop(reply);
        drop(prepared);
        // The sender remains held inside wake. It cannot hide a late refund
        // behind another poll, sleep, or a second request's admission retry.
        Ok::<_, anyhow::Error>(pool.usage()?)
    }
    .await;
    delivery.release();
    let close = pool.close().await;
    let joined = fixture.close().await;
    let observed = work?;
    close?;
    joined?;
    anyhow::ensure!(observed.active_cells == 0, "visible settlement retained a writer: rooted={rooted} reconcile={reconcile} usage={observed:?}");
    anyhow::ensure!(
        observed.completion_reservations == 0,
        "visible settlement retained its progress lane: {observed:?}"
    );
    anyhow::ensure!(
        observed.retained_bytes == 0,
        "dropped settlement retained bytes: {observed:?}"
    );
    Ok(())
}
