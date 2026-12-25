// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! One HTTP append can carry several already queued rounds. Keep the original
//! jobs alive through the reply, including their transport reservations.
use super::{committed_entry_bytes, LaneJob, SERVE_BATCH_FRAMES, STREAM_FRAME_CAP};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use tokio::sync::mpsc::UnboundedReceiver;

#[cfg(test)]
#[path = "lane_batch_tests.rs"]
mod tests;

pub(super) struct LaneBatch {
    pub first: LaneJob,
    pub following: Vec<LaneJob>,
}

impl From<LaneJob> for LaneBatch {
    fn from(first: LaneJob) -> Self {
        Self {
            first,
            following: Vec::new(),
        }
    }
}

impl LaneBatch {
    /// Never wait for a second job. A job that cannot join must be next on
    /// this lane, even if the sender closes while the current POST is out.
    pub async fn receive(
        jobs: &mut UnboundedReceiver<LaneJob>,
        carry: &mut Option<LaneJob>,
    ) -> Option<Self> {
        let first = match carry.take() {
            Some(job) => job,
            None => jobs.recv().await?,
        };
        Some(Self::drain(first, jobs, carry))
    }

    fn drain(
        first: LaneJob,
        jobs: &mut UnboundedReceiver<LaneJob>,
        carry: &mut Option<LaneJob>,
    ) -> Self {
        let mut batch = Self::from(first);
        if jobs.is_empty() || batch.first.req.entries.is_empty() {
            return batch;
        }
        let Some(mut size) = super::work::frame_size(&batch.first.req) else {
            return batch;
        };
        while batch.following.len() + 1 < SERVE_BATCH_FRAMES {
            let Ok(next) = jobs.try_recv() else { break };
            let Some(total) = batch.extended_size(size, &next) else {
                *carry = Some(next);
                break;
            };
            size = total;
            batch.following.push(next);
        }
        batch
    }

    fn extended_size(&self, size: usize, next: &LaneJob) -> Option<usize> {
        if next.req.leader != self.first.req.leader
            || next.req.epoch != self.first.req.epoch
            || next.req.entries.first()?.seq != self.last_seq().checked_add(1)?
        {
            return None;
        }
        size.checked_add(committed_entry_bytes(&next.req.entries)?)
            .filter(|total| *total <= STREAM_FRAME_CAP)
    }

    pub fn last_seq(&self) -> u64 {
        self.following
            .last()
            .unwrap_or(&self.first)
            .req
            .entries
            .last()
            .map_or(0, |entry| entry.seq)
    }

    pub fn entry_count(&self) -> usize {
        self.first.req.entries.len()
            + self
                .following
                .iter()
                .map(|job| job.req.entries.len())
                .sum::<usize>()
    }

    pub fn jobs(self) -> impl Iterator<Item = LaneJob> {
        std::iter::once(self.first).chain(self.following)
    }
}

/// A batching hint for unwindowed HTTP. These positions never gate capture.
/// A fresh ensemble gets fresh positions. A stale read only changes grouping.
pub(super) struct CaptureFlow {
    started: Vec<AtomicU64>,
    previous_end: AtomicU64,
    adaptive: bool,
    pub(super) metrics: Arc<super::latency::Sender>,
}

impl CaptureFlow {
    pub(super) fn new(width: usize, metrics: Arc<super::latency::Sender>, adaptive: bool) -> Self {
        Self {
            started: (0..width).map(|_| AtomicU64::new(0)).collect(),
            previous_end: AtomicU64::new(0),
            adaptive,
            metrics,
        }
    }

    pub(super) fn dispatched(&self, index: usize, batch: &LaneBatch, now: u64) {
        self.started[index].store(batch.last_seq(), Relaxed);
        let newest = batch.following.last().unwrap_or(&batch.first);
        self.metrics
            .oldest
            .record(now.saturating_sub(batch.first.enqueued));
        self.metrics
            .newest
            .record(now.saturating_sub(newest.enqueued));
        self.metrics
            .rounds
            .fetch_add(1 + batch.following.len() as u64, Relaxed);
        self.metrics
            .entries
            .fetch_add(batch.entry_count() as u64, Relaxed);
    }

    pub(super) fn submitted(&self, first: u64) {
        // The single submitter assigns consecutive, nonempty ranges. Remember
        // the boundary between the two newest rounds, regardless of their size.
        self.previous_end.store(first - 1, Relaxed);
    }

    pub(super) fn should_coalesce(&self) -> bool {
        if !self.adaptive || self.started.is_empty() {
            return false;
        }
        let previous_end = self.previous_end.load(Relaxed);
        // Each lane has started at least one POST and still has work from
        // BOTH of the latest rounds queued. One slow peer or one large cut
        // must not hold up another peer that could start sending now.
        let busy = self.started.iter().all(|seq| {
            let started = seq.load(Relaxed);
            started != 0 && started < previous_end
        });
        if busy {
            self.metrics.yields.fetch_add(1, Relaxed);
        }
        busy
    }
}
