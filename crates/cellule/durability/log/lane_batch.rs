// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One HTTP append can carry several already queued rounds. Keep the original
//! jobs alive through the reply, including their transport reservations.
use super::{committed_entry_bytes, LaneJob, SERVE_BATCH_FRAMES, STREAM_FRAME_CAP};
use std::sync::atomic::Ordering::Relaxed;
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

impl super::latency::Sender {
    pub(super) fn dispatched(&self, batch: &LaneBatch, now: u64) {
        let newest = batch.following.last().unwrap_or(&batch.first);
        self.oldest.record(now.saturating_sub(batch.first.enqueued));
        self.newest.record(now.saturating_sub(newest.enqueued));
        self.rounds
            .fetch_add(1 + batch.following.len() as u64, Relaxed);
        self.entries.fetch_add(batch.entry_count() as u64, Relaxed);
    }
}
