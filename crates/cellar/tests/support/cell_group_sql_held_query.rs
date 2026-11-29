// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A registered query that occupies its fixed SQL worker until released.
//!
//! Physical apply runs as bounded blocking work outside the SQL worker, so a
//! held apply no longer delays other SQL requests. A registered query runs on
//! its cell's worker, so holding its callback keeps every later request for
//! that worker queued, whether it uses an ordinary slot or the progress lane.
//! The same thread polls physical apply completions between requests, so an
//! apply on this worker also joins only after the query is released.
use super::*;
use std::sync::{Condvar, Mutex};

/// The operation each fixture class registers for its holding query.
pub(super) const HOLD: &str = "Hold";

#[derive(Default)]
pub(super) struct Gate {
    state: Mutex<GateState>,
    wake: Condvar,
}

#[derive(Default)]
struct GateState {
    entered: bool,
    released: bool,
}

impl Gate {
    /// The query callback: report entry, then hold the worker until released.
    pub(super) fn hold(&self) -> Result<Vec<u8>> {
        let mut state = self.state.lock().unwrap();
        state.entered = true;
        self.wake.notify_all();
        let (_state, wait) = self
            .wake
            .wait_timeout_while(state, Duration::from_secs(15), |state| !state.released)
            .unwrap();
        anyhow::ensure!(!wait.timed_out(), "held query was never released");
        Ok(vec![])
    }

    fn entered(&self) -> bool {
        self.state.lock().unwrap().entered
    }

    fn release(&self) {
        self.state.lock().unwrap().released = true;
        self.wake.notify_all();
    }
}

/// Releases the held query on every return path, before workers join.
pub(super) struct Release(pub(super) Arc<Gate>);

impl Drop for Release {
    fn drop(&mut self) {
        self.0.release();
    }
}

/// Starts the class's holding query for `cell` on node 0's `pool` and returns
/// once its callback occupies the SQL worker. The handle completes after the
/// gate is released; the query reply is dropped inside the task.
pub(super) async fn start(
    fixture: &RuntimeCluster,
    pool: &CellGroupSqlPool,
    group: GroupHistory,
    cell: &CellHistory,
    class: &Arc<RaftClass>,
    gate: &Arc<Gate>,
) -> Result<cellar::asyncrt::TaskHandle<Result<()>>> {
    let selected = fixture.runtimes[0]
        .read_authority(
            group,
            cell.clone(),
            CellReadConsistency::Stale,
            reads::deadline(fixture, 30_000).await?,
        )
        .await?;
    let options = fixture.cell_options(cell).await?;
    let contract = class.contract(HOLD).context("holding query contract")?;
    let (pool, class) = (pool.clone(), class.clone());
    let mut holder = fixture.cluster.domain.spawn(async move {
        pool.query_registered(options, selected, class, contract, vec![])
            .await
            .map(drop)
            .map_err(anyhow::Error::from)
    })?;
    let entered = async {
        while !gate.entered() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    };
    cellar::asyncrt::select! {
        result = &mut holder => {
            anyhow::bail!("holding query finished before it entered SQL: {result:?}")
        }
        result = tokio::time::timeout(Duration::from_secs(5), entered) => {
            result.context("holding query entered its SQL worker")?
        }
    }
    Ok(holder)
}

/// Requests that have started SQL queueing but have not been dequeued.
pub(super) fn queued(log: &ReplicaLog) -> Result<u64> {
    let snapshot = log.performance_snapshot();
    anyhow::ensure!(snapshot.available && !snapshot.saturated);
    let queue = snapshot
        .operations
        .iter()
        .find(|operation| operation.name == "sql_queue")
        .context("SQL queue timer")?;
    Ok(queue.started - queue.succeeded - queue.failed - queue.abandoned)
}
