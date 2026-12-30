// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Observations of real adapter barriers. These are not acknowledgement counts
//! or authority: the serial core still validates position, epoch and ownership.
use crate::node_log::latency::Histogram;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Default)]
pub(super) struct OutputProofs {
    started: AtomicU64,
    bucket: AtomicU64,
    fleet: AtomicU64,
    errors: AtomicU64,
    elapsed_us: AtomicU64,
    max_us: AtomicU64,
    bucket_time: Histogram,
    fleet_time: Histogram,
    error_time: Histogram,
}

impl OutputProofs {
    pub fn start(&self) {
        self.started.fetch_add(1, Ordering::Relaxed);
    }

    pub fn finish(&self, source: Option<cellule_logic::ProofSource>, elapsed_us: u64) {
        let (counter, elapsed) = match source {
            Some(cellule_logic::ProofSource::Bucket) => (&self.bucket, &self.bucket_time),
            Some(cellule_logic::ProofSource::Fleet) => (&self.fleet, &self.fleet_time),
            None => (&self.errors, &self.error_time),
        };
        counter.fetch_add(1, Ordering::Relaxed);
        elapsed.record(elapsed_us);
        self.elapsed_us.fetch_add(elapsed_us, Ordering::Relaxed);
        self.max_us.fetch_max(elapsed_us, Ordering::Relaxed);
    }

    pub(super) fn latency(&self) -> serde_json::Value {
        serde_json::json!({
            "fleet": self.fleet_time.snapshot(),
            "bucket": self.bucket_time.snapshot(),
            "error": self.error_time.snapshot()
        })
    }

    pub fn snapshot(&self) -> serde_json::Value {
        let get = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        serde_json::json!({"started":get(&self.started), "bucket":get(&self.bucket),
            "fleet":get(&self.fleet), "errors":get(&self.errors),
            "elapsed_us":get(&self.elapsed_us), "max_us":get(&self.max_us)})
    }
}

/// The final gate uses one requirement today. Future requirements must
/// retain their own counters when the barrier opens.
pub(super) fn decisions(gate: cellule_logic::GateOutcomes) -> serde_json::Value {
    let row = |c: cellule_logic::BarrierOutcomes| {
        serde_json::json!({
            "accepted": c.accepted, "rejected": c.rejected,
            "released_outputs": c.released_outputs, "refused_outputs": c.refused_outputs
        })
    };
    serde_json::json!({"default": {
        "fleet": row(gate.fleet), "bucket": row(gate.bucket), "unknown": row(gate.unknown)
    }})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_adapter_sources_and_errors_without_inventing_cancelled_proofs() {
        let stats = OutputProofs::default();
        for _ in 0..4 {
            stats.start();
        }
        stats.finish(Some(cellule_logic::ProofSource::Fleet), 7);
        stats.finish(Some(cellule_logic::ProofSource::Bucket), 19);
        stats.finish(None, 3);
        let sample = stats.latency();
        assert_eq!(sample["fleet"]["bins"][4], 1);
        assert_eq!(sample["bucket"]["bins"][6], 1);
        assert_eq!(sample["error"]["bins"][3], 1);
        assert_eq!(
            stats.snapshot(),
            serde_json::json!({"started":4,"fleet":1,
            "bucket":1,"errors":1,"elapsed_us":29,"max_us":19})
        );
    }
}
