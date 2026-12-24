// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Cumulative, process-local observations. No control decision reads these
//! values. Lane completions count jobs and proof samples count ticket waits,
//! which can each cover multiple operations.
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

#[derive(Default)]
struct Timing {
    count: AtomicU64,
    total_ms: AtomicU64,
    max_ms: AtomicU64,
}

impl Timing {
    fn observe(&self, ms: u64) {
        self.count.fetch_add(1, Relaxed);
        self.total_ms.fetch_add(ms, Relaxed);
        self.max_ms.fetch_max(ms, Relaxed);
    }

    fn sample(&self) -> serde_json::Value {
        serde_json::json!({
            "count":self.count.load(Relaxed),
            "total_ms":self.total_ms.load(Relaxed),
            "max_ms":self.max_ms.load(Relaxed)
        })
    }
}

#[derive(Default)]
pub(crate) struct Observations {
    lane_wait: Timing,
    confirmed: Timing,
    unconfirmed: Timing,
    fleet: Timing,
    both_ready: Timing,
    bucket: Timing,
    bucket_required: Timing,
    timeout: Timing,
}

impl Observations {
    pub(super) fn append(&self, queue_ms: u64, rtt_ms: u64, confirmed: bool) {
        self.lane_wait.observe(queue_ms);
        if confirmed {
            &self.confirmed
        } else {
            &self.unconfirmed
        }
        .observe(rtt_ms);
    }

    // These are the readiness samples taken by the wait loop, not claims
    // about physical arrival order or the final output-gate decision.
    pub(crate) fn proof(
        &self,
        elapsed_ms: u64,
        bucket_ready: bool,
        shipped: bool,
        bucket_required: bool,
    ) {
        let category = match (bucket_ready, shipped, bucket_required) {
            (true, true, _) => &self.both_ready,
            (false, true, _) => &self.fleet,
            (true, false, true) => &self.bucket_required,
            (true, false, false) => &self.bucket,
            (false, false, _) => &self.timeout,
        };
        category.observe(elapsed_ms);
    }

    pub(super) fn sample(&self) -> serde_json::Value {
        serde_json::json!({
            "lane_queue":self.lane_wait.sample(),
            "confirmed_rtt":self.confirmed.sample(),
            "unconfirmed_rtt":self.unconfirmed.sample(),
            "ticket_wait":{
                "fleet_ready":self.fleet.sample(),
                "both_ready":self.both_ready.sample(),
                "bucket_ready":self.bucket.sample(),
                "bucket_required":self.bucket_required.sample(),
                "timeout":self.timeout.sample()
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distinguishes_ties_and_required_bucket_from_bucket_ready() {
        let stats = Observations::default();
        stats.append(5, 20, true);
        stats.append(2, 1, false);
        stats.proof(11, true, true, false);
        stats.proof(12, true, false, true);
        stats.proof(13, true, false, false);
        stats.proof(14, false, true, false);
        stats.proof(15, false, false, false);
        let sample = stats.sample();
        assert_eq!(
            sample["lane_queue"],
            serde_json::json!({"count":2,"total_ms":7,"max_ms":5})
        );
        assert_eq!(sample["confirmed_rtt"]["total_ms"], 20);
        assert_eq!(sample["unconfirmed_rtt"]["total_ms"], 1);
        for (name, expected) in [
            ("both_ready", 11),
            ("bucket_required", 12),
            ("bucket_ready", 13),
            ("fleet_ready", 14),
            ("timeout", 15),
        ] {
            assert_eq!(sample["ticket_wait"][name]["count"], 1);
            assert_eq!(sample["ticket_wait"][name]["total_ms"], expected);
        }
    }
}
