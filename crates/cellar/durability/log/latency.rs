// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Node-local observations only. No cell, session or peer identifiers, no
//! allocation on observation, and no counters consulted for admission.
use serde_json::{json, Value};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, OnceLock};

// Zero, then inclusive bounds 1, 2, 4, ... 2^24 µs, then overflow.
const BINS: usize = 27;

#[derive(Default)]
pub(crate) struct Histogram {
    bins: [AtomicU64; BINS],
}

impl Histogram {
    pub(crate) fn record(&self, us: u64) {
        let index = if us == 0 {
            0
        } else {
            1 + (u64::BITS - (us - 1).leading_zeros()) as usize
        };
        self.bins[index.min(BINS - 1)].fetch_add(1, Relaxed);
    }

    pub(crate) fn snapshot(&self) -> Value {
        let counts = self.bins.each_ref().map(|bin| bin.load(Relaxed));
        json!({"count": counts.iter().sum::<u64>(), "bins": counts})
    }
}

#[derive(Default)]
pub(crate) struct Sender {
    pub(crate) capture_queue: Histogram,
    pub(crate) capture: Histogram,
    pub(crate) read: Histogram,
    pub(crate) stalled: Histogram,
    pub(crate) ordered_wait: Histogram,
    pub(crate) apply: Histogram,
    pub(crate) fleet: Histogram,
    pub(crate) bucket: Histogram,
    pub(crate) timeout: Histogram,
    pub(super) oldest: Histogram,
    pub(super) newest: Histogram,
    pub(super) http_rtt: Histogram,
    pub(super) rounds: AtomicU64,
    pub(super) entries: AtomicU64,
    pub(super) deferred: AtomicU64,
    pub(super) follower: OnceLock<Arc<Follower>>,
}

impl Sender {
    pub(crate) fn snapshot(&self) -> Value {
        let mut bounds = vec![Some(0)];
        bounds.extend((0..BINS - 2).map(|i| Some(1_u64 << i)));
        bounds.push(None);
        json!({
            "upper_us": bounds,
            "capture_queue": self.capture_queue.snapshot(),
            "capture": self.capture.snapshot(),
            "read_l0": self.read.snapshot(),
            "capacity_wait": self.stalled.snapshot(),
            "ordered_wait": self.ordered_wait.snapshot(),
            "apply": self.apply.snapshot(),
            "ticket_fleet": self.fleet.snapshot(),
            "ticket_bucket": self.bucket.snapshot(),
            "ticket_timeout": self.timeout.snapshot(),
            "http": {
                "oldest_queue": self.oldest.snapshot(),
                "newest_queue": self.newest.snapshot(),
                "peer_rtt": self.http_rtt.snapshot(),
                "rounds": self.rounds.load(Relaxed),
                "entries": self.entries.load(Relaxed),
                "capture_deferrals": self.deferred.load(Relaxed),
            },
            "follower": self.follower.get().map(|s| s.snapshot())
        })
    }
}

#[derive(Default)]
pub(super) struct Follower {
    pub(super) guard: Histogram,
    pub(super) sync_a: Histogram,
    pub(super) sync_b: Histogram,
    pub(super) rollover: Histogram,
    pub(super) setup: Histogram,
    pub(super) journal: Histogram,
}

impl Follower {
    fn snapshot(&self) -> Value {
        json!({
            "guard": self.guard.snapshot(),
            "sync_a": self.sync_a.snapshot(),
            "sync_b": self.sync_b.snapshot(),
            "rollover": self.rollover.snapshot(),
            "setup": self.setup.snapshot(),
            "journal": self.journal.snapshot()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bins_have_inclusive_edges_and_an_unbounded_last_bucket() {
        let metrics = Sender::default();
        for us in [0, 1, 2, 3, 4, 5, 1 << 24, (1 << 24) + 1, u64::MAX] {
            metrics.capture.record(us);
        }
        let sample = metrics.snapshot();
        let bins = &sample["capture"]["bins"];
        assert_eq!(sample["capture"]["count"], 9);
        assert_eq!(sample["upper_us"].as_array().unwrap().len(), BINS);
        assert_eq!(sample["upper_us"][3], 4);
        assert_eq!(sample["upper_us"][BINS - 2], 1 << 24);
        assert!(sample["upper_us"][BINS - 1].is_null());
        assert_eq!(bins[0], 1);
        assert_eq!(bins[3], 2);
        assert_eq!(bins[4], 1);
        assert_eq!(bins[BINS - 2], 1);
        assert_eq!(bins[BINS - 1], 2);
        assert_eq!(sample["ticket_fleet"]["count"], 0);
    }
}
