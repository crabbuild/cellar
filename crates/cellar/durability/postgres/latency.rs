// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Activation-local stage times. Separate denominators for individual
//! queries, socket groups and archive publications avoid charging each
//! transaction for the full duration of a shared operation.

use serde_json::{json, Value};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

#[derive(Default)]
pub(super) struct Stage {
    count: AtomicU64,
    micros: AtomicU64,
    max: AtomicU64,
}

impl Stage {
    pub fn record(&self, us: u64) {
        self.micros.fetch_add(us, Relaxed);
        self.max.fetch_max(us, Relaxed);
        self.count.fetch_add(1, Relaxed);
    }

    pub fn finish(&self, start: u64) -> u64 {
        let us = crate::asyncrt::mono_us().saturating_sub(start);
        self.record(us);
        us
    }

    fn snapshot(&self) -> Value {
        json!({"samples":self.count.load(Relaxed),"total_us":self.micros.load(Relaxed),"max_us":self.max.load(Relaxed)})
    }
}

#[derive(Default)]
pub(super) struct Stages {
    pub request: Stage,
    pub admission: Stage,
    pub queue_full: AtomicU64,
    pub queue_expired: AtomicU64,
    pub queue: Stage,
    pub sql: Stage,
    pub commit: Stage,
    pub quota: Stage,
    pub helper: Stage,
    pub exchange: Stage,
    pub capture: Stage,
    pub publish: Stage,
    pub delivery: Stage,
    pub delivered: AtomicU64,
    pub reused: AtomicU64,
    pub sync: Stage,
    pub scans: AtomicU64,
    pub commits: AtomicU64,
    pub wal_bytes: AtomicU64,
    pub overlap: AtomicU64,
    pub issued: AtomicU64,
}

impl Stages {
    pub fn snapshot(&self) -> Value {
        json!({
            "request":self.request.snapshot(),"queue":self.queue.snapshot(),
            "admission":self.admission.snapshot(),
            "queue_full":self.queue_full.load(Relaxed),"queue_expired":self.queue_expired.load(Relaxed),
            "sql":self.sql.snapshot(),"commit":self.commit.snapshot(),
            "quota":self.quota.snapshot(),"helper":self.helper.snapshot(),
            "exchange":self.exchange.snapshot(),"capture":self.capture.snapshot(),
            "publication":self.publish.snapshot(),"delivery":self.delivery.snapshot(),
            "delivery_groups":self.delivered.load(Relaxed),"delivery_reused_bytes":self.reused.load(Relaxed),
            "file_sync":self.sync.snapshot(),"quota_scans":self.scans.load(Relaxed),
            "archived_commits":self.commits.load(Relaxed),"wal_bytes":self.wal_bytes.load(Relaxed),
            "overlapped_groups":self.overlap.load(Relaxed),"issued":self.issued.load(Relaxed),
        })
    }
}
