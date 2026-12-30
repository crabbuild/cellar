// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Keep eight active, queued or unproven jobs. A bounded FIFO outside
//! those slots absorbs bursts without submitting any SQL. Both waits
//! spend the same deadline. Only unclaimed work can expire.

use crate::asyncrt;
use std::sync::{
    atomic::{
        AtomicU64,
        Ordering::{Acquire, Relaxed, Release},
    },
    Arc, Mutex,
};
use tokio::sync::{Notify, Semaphore};

pub(super) const CAPACITY: usize = 8;
const WAITERS: usize = 32;
pub(super) const QUEUE_MS: u64 = 80;
const MAX_BACKLOG_MS: u64 = 20;
const SYNC_PRESSURE_MS: u64 = 8;

pub(super) struct Admission {
    slots: Mutex<[Option<Slot>; CAPACITY]>,
    generation: AtomicU64,
    waiting: Semaphore,
    turn: Semaphore,
    released: Notify,
    saturated: AtomicU64,
    delayed: AtomicU64,
    full: AtomicU64,
    expired: AtomicU64,
}

impl Default for Admission {
    fn default() -> Self {
        Self {
            slots: Mutex::default(),
            generation: AtomicU64::default(),
            waiting: Semaphore::new(WAITERS),
            turn: Semaphore::new(1),
            released: Notify::new(),
            saturated: AtomicU64::default(),
            delayed: AtomicU64::default(),
            full: AtomicU64::default(),
            expired: AtomicU64::default(),
        }
    }
}

struct Slot {
    start: u64,
    claimed: bool,
}

pub(super) struct Permit {
    index: usize,
    generation: u64,
    queue: Arc<Admission>,
}

impl Permit {
    /// A claimed job still occupies its slot through proof. Its age
    /// should pace maintenance, but it is no longer an unserved backlog.
    pub fn claimed(&self) {
        let mut slots = self.queue.slots.lock().expect("PGlite admission poisoned");
        let slot = slots[self.index].as_mut().expect("live PGlite permit");
        slot.claimed = true;
        let available = slots.iter().any(Option::is_none);
        drop(slots);
        if available {
            self.queue.released.notify_one();
        }
    }

    pub fn current(&self) -> bool {
        self.generation == self.queue.generation()
    }
}

impl Admission {
    pub fn generation(&self) -> u64 {
        self.generation.load(Acquire)
    }

    pub fn fence(&self) {
        self.generation.fetch_add(1, Release);
        self.released.notify_one();
    }

    pub fn status(&self) -> serde_json::Value {
        serde_json::json!({
            "active_limit": CAPACITY,
            "waiting_limit": WAITERS,
            "waiting": WAITERS - self.waiting.available_permits(),
            "deadline_ms": QUEUE_MS,
            "capacity_waits": self.saturated.load(Relaxed),
            "backlog_waits": self.delayed.load(Relaxed),
            "waiting_full": self.full.load(Relaxed),
            "waiting_expired": self.expired.load(Relaxed),
        })
    }

    pub async fn acquire(self: &Arc<Self>, deadline: u64) -> Option<Permit> {
        let Ok(_place) = self.waiting.try_acquire() else {
            self.full.fetch_add(1, Relaxed);
            return None;
        };
        let wait = async {
            // Only the FIFO head subscribes to releases. A cancelled head
            // drops its turn and the next one checks the slots immediately.
            let _turn = self.turn.acquire().await.ok()?;
            loop {
                let released = self.released.notified();
                let now = asyncrt::mono_ms();
                if now >= deadline {
                    return None;
                }
                if let Some(permit) = self.reserve(now) {
                    return Some(permit);
                }
                released.await;
            }
        };
        let permit = asyncrt::timeout_at(deadline, wait).await.ok().flatten();
        if permit.is_none() {
            self.expired.fetch_add(1, Relaxed);
        }
        permit
    }

    pub fn reserve(self: &Arc<Self>, now: u64) -> Option<Permit> {
        let mut slots = self.slots.lock().expect("PGlite admission poisoned");
        if slots
            .iter()
            .flatten()
            .any(|slot| !slot.claimed && now.saturating_sub(slot.start) >= MAX_BACKLOG_MS)
        {
            self.delayed.fetch_add(1, Relaxed);
            return None;
        }
        let Some(index) = slots.iter().position(Option::is_none) else {
            self.saturated.fetch_add(1, Relaxed);
            return None;
        };
        slots[index] = Some(Slot {
            start: now,
            claimed: false,
        });
        Some(Permit {
            index,
            generation: self.generation(),
            queue: self.clone(),
        })
    }

    pub fn oldest_ms(&self, now: u64) -> Option<u64> {
        self.slots
            .lock()
            .expect("PGlite admission poisoned")
            .iter()
            .flatten()
            .map(|slot| slot.start)
            .min()
            .map(|at| now.saturating_sub(at))
    }

    pub fn may_sync(&self, now: u64) -> bool {
        self.slots
            .lock()
            .expect("PGlite admission poisoned")
            .iter()
            .flatten()
            .all(|slot| now.saturating_sub(slot.start) < SYNC_PRESSURE_MS)
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.queue.slots.lock().expect("PGlite admission poisoned")[self.index] = None;
        self.queue.released.notify_one();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn bounded_fifo_survives_cancellation_and_expiration() -> anyhow::Result<()> {
        let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
        let check = domain
            .run(async {
                let admission = Arc::new(Admission::default());
                let now = asyncrt::mono_ms();
                let held = (0..CAPACITY)
                    .map(|_| admission.reserve(now).unwrap())
                    .collect::<Vec<_>>();
                let mut queue = (0..WAITERS)
                    .map(|_| Box::pin(admission.acquire(now + 5000)))
                    .collect::<Vec<_>>();
                for waiting in &mut queue {
                    assert!(futures_util::poll!(waiting).is_pending());
                }
                assert!(admission.acquire(now + 5000).await.is_none());
                assert_eq!(admission.status()["waiting_full"], 1);
                drop(queue.remove(0));
                drop(queue.remove(1));
                assert!(admission.acquire(asyncrt::mono_ms()).await.is_none());
                assert_eq!(admission.status()["waiting_expired"], 1);
                drop(held);
                assert!(futures_util::poll!(&mut queue[1]).is_pending());
                for waiting in queue {
                    assert!(waiting.await.is_some());
                }
                assert_eq!(admission.status()["waiting"], 0);
                assert_eq!(admission.oldest_ms(asyncrt::mono_ms()), None);
            })
            .await;
        domain.shutdown().await;
        check?;
        Ok(())
    }

    #[test]
    fn a_slow_proof_does_not_block_filling_free_slots() {
        let queue = Arc::new(Admission::default());
        let active = queue.reserve(0).unwrap();
        let pending = queue.reserve(5).unwrap();
        assert!(queue.reserve(25).is_none());
        active.claimed();
        assert!(queue.reserve(25).is_none());
        pending.claimed();
        let held: Vec<_> = (2..CAPACITY).map(|_| queue.reserve(25).unwrap()).collect();
        assert!(queue.reserve(25).is_none());
        assert!(!queue.may_sync(25));
        assert_eq!(queue.oldest_ms(25), Some(25));
        drop(held);
        assert!(queue.reserve(26).is_some());
        queue.fence();
        assert!(!active.current());
    }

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
        let stale = admission.reserve(101).unwrap();
        admission.fence();
        assert!(!stale.current());
        assert!(admission.reserve(102).unwrap().current());
    }
}
