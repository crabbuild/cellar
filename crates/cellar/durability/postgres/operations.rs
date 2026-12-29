// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Authenticated SQL operators can request physical maintenance. Status
//! remains readable while a backend is fenced and includes no SQL or data.

use super::{asyncrt, Client, Proof, Work};
use anyhow::{bail, Context, Result};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::oneshot;

#[derive(Default)]
pub(super) struct Metrics {
    pub stages: super::latency::Stages,
    pub cache_hits: AtomicU64,
    pub page_fetches: AtomicU64,
    pub deferred: AtomicU64,
    pub replay_lsn: AtomicU64,
    pub incremental: AtomicU64,
    pub requests: AtomicU64,
    pub rejected: AtomicU64,
    pub restarts: AtomicU64,
    pub last_lsn: AtomicU64,
    pub peer_wins: AtomicU64,
    pub checkpoints: AtomicU64,
    pub max_checkpoint_us: AtomicU64,
    pub snapshots: AtomicU64,
    pub max_snapshot_us: AtomicU64,
    pub flushed: AtomicU64,
    pub dirty: AtomicU64,
    pub reclaimed: AtomicU64,
}

#[derive(Clone, Copy)]
pub(super) enum Action {
    Checkpoint,
    Snapshot,
}

pub(super) struct Control {
    pub action: Action,
    pub reply: oneshot::Sender<()>,
}

impl Proof {
    pub(super) fn status(&self) -> Value {
        let m = &self.metrics;
        let counter = |v: &AtomicU64| v.load(Ordering::Relaxed);
        json!({
            "engine": "pglite",
            "admission":self.admission.status(),
            "stages":m.stages.snapshot(),
            "cache_hits": counter(&m.cache_hits),
            "fetched_chunks": counter(&m.page_fetches),
            "deferred_at_open": counter(&m.deferred),
            "fenced": self.stopped.load(Ordering::Acquire),
            "archive_ticket": counter(&self.ticket),
            "archive_lsn": cellar_pglite::wal::Lsn(counter(&m.last_lsn)).to_string(),
            "requests": counter(&m.requests),
            "overloaded": counter(&m.rejected),
            "oldest_request_ms": self.admission.oldest_ms(asyncrt::mono_ms()),
            "peer_wins": counter(&m.peer_wins),
            "restarts": counter(&m.restarts),
            "checkpoints": counter(&m.checkpoints),
            "max_checkpoint_us": counter(&m.max_checkpoint_us),
            "snapshots": counter(&m.snapshots),
            "incremental_snapshots": counter(&m.incremental),
            "standby_replay_lsn": (counter(&m.replay_lsn)>0).then(||cellar_pglite::wal::Lsn(counter(&m.replay_lsn)).to_string()),
            "standby_lag_bytes": (counter(&m.replay_lsn)>0).then(||counter(&m.last_lsn).saturating_sub(counter(&m.replay_lsn))),
            "max_snapshot_us": counter(&m.max_snapshot_us),
            "buffers_flushed": counter(&m.flushed),
            "dirty_after_flush": counter(&m.dirty),
            "archive_bytes_reclaimed": counter(&m.reclaimed),
            "limits": self.limits,
        })
    }
}

impl Client {
    pub(super) async fn operate(&self, command: &str) -> Result<Value> {
        let action = match command {
            "status" => return Ok(self.proof.status()),
            "checkpoint" => Action::Checkpoint,
            "snapshot" => Action::Snapshot,
            _ => bail!("unknown PostgreSQL operator action"),
        };
        self.covered(0)?;
        let (reply, result) = oneshot::channel();
        self.queue
            .try_send(Work::Control(Control { action, reply }))
            .map_err(|_| anyhow::anyhow!("PostgreSQL maintenance queue unavailable"))?;
        result
            .await
            .context("PostgreSQL maintenance outcome unknown")?;
        Ok(self.proof.status())
    }
}
