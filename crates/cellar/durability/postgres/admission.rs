// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Count active, queued and unproven requests together. Only work that
//! has not entered PostgreSQL can expire.

use std::sync::{Arc, Mutex};

pub(super) const CAPACITY: usize = 8;
pub(super) const QUEUE_MS: u64 = 40;
const MAX_BACKLOG_MS: u64 = 20;
const SYNC_PRESSURE_MS: u64 = 8;

#[derive(Default)]
pub(super) struct Admission(Mutex<[Option<u64>; CAPACITY]>);

pub(super) struct Permit {
    index: usize,
    queue: Arc<Admission>,
}

impl Admission {
    pub fn reserve(self: &Arc<Self>, now: u64) -> Option<Permit> {
        let mut slots = self.0.lock().expect("PGlite admission poisoned");
        if slots
            .iter()
            .flatten()
            .any(|&start| now.saturating_sub(start) >= MAX_BACKLOG_MS)
        {
            return None;
        }
        let index = slots.iter().position(Option::is_none)?;
        slots[index] = Some(now);
        Some(Permit {
            index,
            queue: self.clone(),
        })
    }

    pub fn oldest_ms(&self, now: u64) -> Option<u64> {
        self.0
            .lock()
            .expect("PGlite admission poisoned")
            .iter()
            .flatten()
            .min()
            .map(|at| now.saturating_sub(*at))
    }

    pub fn may_sync(&self, now: u64) -> bool {
        self.0
            .lock()
            .expect("PGlite admission poisoned")
            .iter()
            .flatten()
            .all(|&start| now.saturating_sub(start) < SYNC_PRESSURE_MS)
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.queue.0.lock().expect("PGlite admission poisoned")[self.index] = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maintenance_yields_before_admission_closes() {
        let admission = Arc::new(Admission::default());
        let oldest = admission.reserve(10).unwrap();
        assert!(admission.may_sync(17));
        assert!(!admission.may_sync(18));
        assert!(admission.reserve(29).is_some());
        assert!(admission.reserve(30).is_none());
        drop(oldest);
        let mut batch = (0..CAPACITY)
            .map(|_| admission.reserve(31).unwrap())
            .collect::<Vec<_>>();
        assert!(admission.reserve(32).is_none());
        batch.pop();
        assert!(admission.reserve(32).is_some());
        drop(batch);
        assert!(admission.may_sync(100));
    }
}
