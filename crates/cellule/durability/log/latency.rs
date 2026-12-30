// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Node-local observations only. No cell, session or peer identifiers, no
//! allocation on observation, and no counters consulted for admission.
use serde_json::{json, Value};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, OnceLock};

// Zero, then inclusive bounds 1, 2, 4, ... 2^24 µs, then overflow.
const BINS: usize = 27;

// Keep independently updated histograms off each other's cache lines.
#[repr(align(64))]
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

/// A sparse sample of successfully applied rounds, including ordered empty
/// rounds. The response interval ends when the completion future is polled.
#[derive(Clone, Copy, serde::Serialize)]
pub(crate) struct RoundSample {
    pub(crate) entries: usize,
    pub(crate) capture_us: u64,
    pub(crate) pool_wait_us: u64,
    pub(crate) read_us: u64,
    pub(crate) response_us: u64,
    pub(crate) ordered_wait_us: u64,
    pub(crate) apply_us: u64,
}

#[derive(Default)]
pub(crate) struct Sender {
    applied: AtomicU64,
    samples: Mutex<[Option<RoundSample>; 16]>,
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
    pub(super) follower: OnceLock<Arc<Follower>>,
}

impl Sender {
    pub(crate) fn applied(&self, sample: RoundSample) {
        self.apply.record(sample.apply_us);
        let index = self.applied.fetch_add(1, Relaxed);
        if index.is_multiple_of(64) {
            // Never block a sender on a concurrent diagnostic scrape.
            if let Ok(mut samples) = self.samples.try_lock() {
                let slot = (index / 64) as usize % samples.len();
                samples[slot] = Some(sample);
            }
        }
    }

    pub(crate) fn snapshot(&self) -> Value {
        let samples = self.samples.try_lock().ok().map(|s| *s);
        let mut bounds = vec![Some(0)];
        bounds.extend((0..BINS - 2).map(|i| Some(1_u64 << i)));
        bounds.push(None);
        json!({
            "upper_us": bounds,
            "round_samples": samples.map(|s| s.into_iter().flatten().collect::<Vec<_>>()),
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
            },
            "follower": self.follower.get().map(|s| s.snapshot())
        })
    }
}

#[derive(Default)]
pub(super) struct Follower {
    committed_entries: AtomicU64,
    singleton_commits: AtomicU64,
    pub(super) guard: Histogram,
    /// How long appends without room in the open journal waited for upkeep.
    pub(super) upkeep_wait: Histogram,
    pub(super) sync: Histogram,
    pub(super) rollover: Histogram,
    pub(super) setup: Histogram,
    pub(super) journal: Histogram,
    // Upkeep, off the reply path unless an append needs it at once.
    pub(super) retire: Histogram,
    pub(super) refill: Histogram,
    pub(super) last_end: Histogram,
}

impl Follower {
    /// Count accepted entries only after their sync.
    pub(super) fn committed(&self, entries: usize) {
        self.committed_entries.fetch_add(entries as u64, Relaxed);
        if entries == 1 {
            self.singleton_commits.fetch_add(1, Relaxed);
        }
    }

    fn snapshot(&self) -> Value {
        json!({
            "committed_entries": self.committed_entries.load(Relaxed),
            "singleton_commits": self.singleton_commits.load(Relaxed),
            "guard": self.guard.snapshot(),
            "upkeep_wait": self.upkeep_wait.snapshot(),
            "sync": self.sync.snapshot(),
            "rollover": self.rollover.snapshot(),
            "setup": self.setup.snapshot(),
            "journal": self.journal.snapshot(),
            "retire": self.retire.snapshot(),
            "refill": self.refill.snapshot(),
            "last_end": self.last_end.snapshot()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn samples_wrap_and_skip_a_busy_reader_without_losing_counts() {
        let metrics = Sender::default();
        let sample = |apply_us| RoundSample {
            entries: 1,
            capture_us: 2,
            pool_wait_us: 1,
            read_us: 0,
            response_us: 4,
            ordered_wait_us: 0,
            apply_us,
        };
        for us in 0..1088 {
            metrics.applied(sample(us));
        }
        let guard = metrics.samples.lock().unwrap();
        metrics.applied(sample(1088));
        drop(guard);
        let snapshot = metrics.snapshot();
        let rounds = snapshot["round_samples"].as_array().unwrap();
        assert_eq!(rounds.len(), 16);
        assert_eq!(rounds[0]["apply_us"], 1024);
        assert_eq!(rounds[1]["apply_us"], 64);
        assert_eq!(snapshot["apply"]["count"], 1089);
    }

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
