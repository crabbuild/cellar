// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! The only writer of a shared buffer is the PostgreSQL backend. Offer
//! small slices at query boundaries, then yield to the oldest waiting job.
//! This is pacing, never a replacement for a checkpoint or a WAL proof.

use super::admission::Admission;
use std::time::Duration;

const STEP_BYTES: u64 = 128 * 1024;

#[derive(Default)]
pub(super) struct Flushing {
    last: u64,
    backlog: bool,
}

impl Flushing {
    pub fn idle_delay(&self) -> Duration {
        if self.backlog {
            Duration::from_millis(2)
        } else {
            Duration::from_secs(1)
        }
    }

    pub fn offer(&mut self, lsn: u64, queue: &Admission, now: u64) -> Option<(u16, u16)> {
        let last = if self.last == 0 { lsn } else { self.last };
        self.last = last;
        if !self.backlog && lsn.saturating_sub(last) < STEP_BYTES {
            return None;
        }
        let slice = match queue.oldest_ms(now) {
            None => (32, 1500),
            Some(0..=1) => (8, 400),
            Some(2..=4) => (2, 100),
            Some(_) => return None,
        };
        self.last = lsn;
        Some(slice)
    }

    pub fn completed(&mut self, flushed: u16, remaining: u16) {
        // Avoid polling on a set containing only ineligible system buffers.
        self.backlog = flushed > 0 && remaining > 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn queue_age_scales_slices_and_a_stalled_pass_goes_idle() {
        let queue = Arc::new(Admission::default());
        let mut controller = Flushing::default();
        assert_eq!(controller.offer(100, &queue, 100), None);
        let end = 100 + STEP_BYTES;
        let permit = queue.reserve(100).unwrap();
        assert_eq!(controller.offer(end, &queue, 110), None);
        assert_eq!(controller.offer(end, &queue, 104), Some((2, 100)));
        controller.completed(2, 48);
        assert_eq!(controller.offer(end, &queue, 110), None);
        drop(permit);
        assert_eq!(controller.offer(end, &queue, 111), Some((32, 1500)));
        controller.completed(0, 48);
        assert_eq!(controller.offer(end, &queue, 112), None);
        assert_eq!(controller.idle_delay(), Duration::from_secs(1));
    }
}
