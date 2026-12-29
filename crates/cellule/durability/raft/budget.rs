// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Byte and item admission retained through queued work and event delivery.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::oneshot;

struct Waiter {
    id: u64,
    bytes: usize,
    sender: oneshot::Sender<Permit>,
}

#[derive(Default)]
struct Usage {
    bytes: usize,
    items: usize,
    next_waiter: u64,
    waiters: VecDeque<Waiter>,
}

pub(crate) struct Budget {
    pub wake: tokio::sync::Notify,
    usage: Mutex<Usage>,
    max_bytes: usize,
    max_items: usize,
}

impl Budget {
    pub(crate) fn capacity(&self) -> (usize, usize) {
        (self.max_bytes, self.max_items)
    }

    pub(crate) fn usage(&self) -> (usize, usize) {
        let usage = self.lock();
        (usage.bytes, usage.items)
    }

    fn lock(&self) -> MutexGuard<'_, Usage> {
        self.usage.lock().unwrap_or_else(|error| error.into_inner())
    }

    fn drain_waiters(
        self: &Arc<Self>,
        usage: &mut Usage,
    ) -> Vec<(oneshot::Sender<Permit>, Permit)> {
        let mut granted = Vec::new();
        while let Some(front) = usage.waiters.front() {
            if front.sender.is_closed() {
                usage.waiters.pop_front();
                continue;
            }
            let Some(next_bytes) = usage
                .bytes
                .checked_add(front.bytes)
                .filter(|n| *n <= self.max_bytes)
            else {
                break;
            };
            let Some(next_items) = usage.items.checked_add(1).filter(|n| *n <= self.max_items)
            else {
                break;
            };
            let waiter = usage.waiters.pop_front().expect("checked front waiter");
            usage.bytes = next_bytes;
            usage.items = next_items;
            granted.push((
                waiter.sender,
                Permit {
                    owner: self.clone(),
                    bytes: waiter.bytes,
                    item: true,
                },
            ));
        }
        granted
    }

    fn deliver_and_wake(self: &Arc<Self>, granted: Vec<(oneshot::Sender<Permit>, Permit)>) {
        // Send outside the mutex: if a waiter cancelled concurrently, dropping
        // the returned Permit re-enters Permit::drop and wakes the next waiter.
        for (sender, permit) in granted {
            let _ = sender.send(permit);
        }
        self.released();
    }

    fn released(&self) {
        // Requests have different byte sizes. A waiter that still cannot fit
        // must not consume another request's only opportunity to make progress.
        self.wake.notify_waiters();
        // Workers also inspect capacity before registering their select arm.
        // Keep a stored signal when release precedes that registration.
        self.wake.notify_one();
    }

    pub fn new(max_bytes: usize, max_items: usize) -> Arc<Self> {
        Arc::new(Self {
            wake: tokio::sync::Notify::new(),
            usage: Mutex::new(Usage::default()),
            max_bytes,
            max_items,
        })
    }

    pub fn acquire(self: &Arc<Self>, bytes: usize) -> Option<Permit> {
        // Reserve both dimensions together. A rejected byte request must never
        // temporarily exhaust the item count seen by a fitting caller.
        let mut usage = self.lock();
        let next_bytes = usage
            .bytes
            .checked_add(bytes)
            .filter(|n| *n <= self.max_bytes)?;
        let next_items = usage
            .items
            .checked_add(1)
            .filter(|n| *n <= self.max_items)?;
        usage.bytes = next_bytes;
        usage.items = next_items;
        drop(usage);
        Some(Permit {
            owner: self.clone(),
            bytes,
            item: true,
        })
    }

    /// Admit at once like [`Self::acquire`], but never ahead of a request that
    /// already waits in [`Self::acquire_fifo`].
    pub fn acquire_in_turn(self: &Arc<Self>, bytes: usize) -> Option<Permit> {
        self.admit_in_turn(&mut self.lock(), bytes)
    }

    fn admit_in_turn(self: &Arc<Self>, usage: &mut Usage, bytes: usize) -> Option<Permit> {
        if !usage.waiters.is_empty() {
            return None;
        }
        let next_bytes = usage
            .bytes
            .checked_add(bytes)
            .filter(|n| *n <= self.max_bytes)?;
        let next_items = usage
            .items
            .checked_add(1)
            .filter(|n| *n <= self.max_items)?;
        usage.bytes = next_bytes;
        usage.items = next_items;
        Some(Permit {
            owner: self.clone(),
            bytes,
            item: true,
        })
    }

    /// Wait in strict FIFO order for capacity in this bank. Returns `None` if
    /// the request can never fit within the bank's configured bounds.
    /// Dropping the returned future removes the waiter without leaking credit.
    pub async fn acquire_fifo(self: &Arc<Self>, bytes: usize) -> Option<Permit> {
        if bytes > self.max_bytes || self.max_items == 0 {
            return None;
        }
        let (id, rx) = {
            let mut usage = self.lock();
            if let Some(permit) = self.admit_in_turn(&mut usage, bytes) {
                return Some(permit);
            }
            let id = usage.next_waiter;
            usage.next_waiter = usage.next_waiter.wrapping_add(1);
            let (tx, rx) = oneshot::channel();
            usage.waiters.push_back(Waiter {
                id,
                bytes,
                sender: tx,
            });
            (id, rx)
        };

        struct CancelGuard {
            bank: Arc<Budget>,
            id: u64,
            armed: bool,
        }

        impl Drop for CancelGuard {
            fn drop(&mut self) {
                if !self.armed {
                    return;
                }
                let granted = {
                    let mut usage = self.bank.lock();
                    if let Some(pos) = usage.waiters.iter().position(|w| w.id == self.id) {
                        usage.waiters.remove(pos);
                    }
                    // Removing a head-of-line waiter may unblock a smaller waiter behind it.
                    self.bank.drain_waiters(&mut usage)
                };
                if !granted.is_empty() {
                    self.bank.deliver_and_wake(granted);
                }
            }
        }
        let mut guard = CancelGuard {
            bank: self.clone(),
            id,
            armed: true,
        };
        let permit = rx.await.ok();
        guard.armed = false;
        permit
    }
}

pub(crate) struct Permit {
    owner: Arc<Budget>,
    bytes: usize,
    item: bool,
}

/// Immutable retained output keeps its bytes charged after active work joins.
pub(crate) struct RetainedBytes {
    _permit: Permit,
}

impl RetainedBytes {
    /// Reacquire the original bank's operation admission without changing bytes.
    /// Refusal returns the retained owner unchanged.
    pub(crate) fn try_resume(mut self) -> Result<Permit, Self> {
        let mut usage = self._permit.owner.lock();
        if usage.items >= self._permit.owner.max_items {
            drop(usage);
            return Err(self);
        }
        usage.items += 1;
        self._permit.item = true;
        drop(usage);
        Ok(self._permit)
    }
}

impl Permit {
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    /// Joined work can keep its byte owner in place while refunding its active
    /// operation slot. Repeated retention never refunds another operation.
    pub(crate) fn retain_in_place(&mut self) {
        if self.item {
            let granted = {
                let mut usage = self.owner.lock();
                usage.items -= 1;
                self.item = false;
                self.owner.drain_waiters(&mut usage)
            };
            self.owner.deliver_and_wake(granted);
        }
    }

    /// Joined work may refund its operation slot without refunding any bytes.
    pub(crate) fn retain_all(mut self) -> RetainedBytes {
        self.retain_in_place();
        RetainedBytes { _permit: self }
    }

    /// Convert joined work to immutable output. This refunds only the active
    /// operation slot and transient bytes; retained bytes stay in the same bank.
    pub(crate) fn retain_bytes(mut self, bytes: usize) -> Option<RetainedBytes> {
        if !self.shrink_to(bytes) {
            return None;
        }
        Some(self.retain_all())
    }

    /// Ensure an admitted read can retain its payload before allocating it.
    /// Repeated or smaller requests keep the same bytes and item slot.
    pub(crate) fn grow_at_least(&mut self, bytes: usize) -> bool {
        bytes <= self.bytes || self.grow_to(bytes)
    }

    /// Charge additional work to this active item in its original bank.
    /// Existing bytes remain charged; refusal changes neither dimension.
    pub(crate) fn charge_more_in(&mut self, bank: &Arc<Budget>, bytes: usize) -> bool {
        if !self.item || !Arc::ptr_eq(&self.owner, bank) {
            return false;
        }
        let Some(total) = self.bytes.checked_add(bytes) else {
            return false;
        };
        self.grow_to(total)
    }

    /// Extend an admitted operation without consuming another item slot.
    /// Failure leaves its existing reservation unchanged.
    pub(crate) fn grow_to(&mut self, bytes: usize) -> bool {
        let Some(extra) = bytes.checked_sub(self.bytes) else {
            return false;
        };
        let mut usage = self.owner.lock();
        let Some(next) = usage
            .bytes
            .checked_add(extra)
            .filter(|n| *n <= self.owner.max_bytes)
        else {
            return false;
        };
        usage.bytes = next;
        self.bytes = bytes;
        true
    }

    /// Refund transient capture capacity while keeping the operation slot and
    /// the retained payload charged. A reservation can never grow here.
    pub(crate) fn shrink_to(&mut self, bytes: usize) -> bool {
        if bytes > self.bytes {
            return false;
        }
        let released = self.bytes - bytes;
        let granted = {
            let mut usage = self.owner.lock();
            usage.bytes -= released;
            self.bytes = bytes;
            if released != 0 {
                self.owner.drain_waiters(&mut usage)
            } else {
                Vec::new()
            }
        };
        if released != 0 {
            self.owner.deliver_and_wake(granted);
        }
        true
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        let granted = {
            let mut usage = self.owner.lock();
            usage.bytes -= self.bytes;
            usage.items -= usize::from(self.item);
            self.owner.drain_waiters(&mut usage)
        };
        self.owner.deliver_and_wake(granted);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::FutureExt;

    #[test]
    fn joined_output_keeps_full_byte_charge_after_releasing_operation() {
        let budget = Budget::new(100, 1);
        let output = budget.acquire(60).unwrap().retain_all();
        assert_eq!(budget.usage(), (60, 0));
        assert!(budget.acquire(41).is_none());
        let work = budget.acquire(40).unwrap();
        assert_eq!(budget.usage(), (100, 1));
        assert!(budget.acquire(0).is_none());
        drop(output);
        assert_eq!(budget.usage(), (40, 1));
        drop(work);
        assert_eq!(budget.usage(), (0, 0));
    }

    #[test]
    fn retained_output_cannot_resume_past_the_original_operation_limit() {
        let budget = Budget::new(100, 1);
        let retained = budget.acquire(60).unwrap().retain_all();
        let other = budget.acquire(40).unwrap();
        let retained = retained.try_resume().err().unwrap();
        assert_eq!(budget.usage(), (100, 1));
        drop(other);
        let resumed = retained.try_resume().ok().unwrap();
        assert_eq!(budget.usage(), (60, 1));
        assert!(budget.acquire(0).is_none());
        drop(resumed);
        assert_eq!(budget.usage(), (0, 0));
    }

    #[test]
    fn joined_output_releases_operation_but_keeps_bytes() {
        let budget = Budget::new(100, 1);
        let output = budget.acquire(100).unwrap().retain_bytes(20).unwrap();
        assert_eq!(budget.usage(), (20, 0));
        assert!(budget.acquire(81).is_none());
        let work = budget.acquire(80).unwrap();
        assert_eq!(budget.usage(), (100, 1));
        assert!(budget.acquire(0).is_none());
        drop(output);
        assert_eq!(budget.usage(), (80, 1));
        drop(work);
        assert_eq!(budget.usage(), (0, 0));
        assert!(budget.acquire(20).unwrap().retain_bytes(21).is_none());
        assert_eq!(budget.usage(), (0, 0));
    }

    fn fitting_waiter_after_partial_release(shrink: bool) {
        let budget = Budget::new(100, 3);
        let mut held = budget.acquire(80).unwrap();
        let mut other = Some(budget.acquire(20).unwrap());
        let mut large = std::pin::pin!(budget.wake.notified());
        large.as_mut().enable();
        let mut small = std::pin::pin!(budget.wake.notified());
        small.as_mut().enable();
        assert!(budget.acquire(40).is_none());
        assert!(budget.acquire(20).is_none());
        if shrink {
            assert!(held.shrink_to(60));
        } else {
            drop(other.take());
        }
        assert_eq!(budget.usage().0, 80);
        // The first registered request still cannot use the released bytes.
        // A fitting request must be woken without another capacity change.
        assert!(large.as_mut().now_or_never().is_some());
        assert!(budget.acquire(40).is_none());
        assert!(
            small.as_mut().now_or_never().is_some(),
            "a non-fitting waiter must not consume the fitting request's only wake"
        );
        let admitted = budget.acquire(20).unwrap();
        assert_eq!(budget.usage().0, 100);
        drop(admitted);
        drop(other);
        drop(held);
        assert_eq!(budget.usage(), (0, 0));
    }

    #[test]
    fn release_wakes_fitting_waiter_behind_a_larger_request() {
        fitting_waiter_after_partial_release(false);
    }

    #[test]
    fn shrink_wakes_fitting_waiter_behind_a_larger_request() {
        fitting_waiter_after_partial_release(true);
    }

    #[test]
    fn late_worker_observes_release_without_prior_registration() {
        let budget = Budget::new(100, 1);
        let held = budget.acquire(100).unwrap();
        drop(held);
        assert!(budget.wake.notified().now_or_never().is_some());
        assert_eq!(budget.usage(), (0, 0));
    }

    #[test]
    fn nonfitting_attempts_do_not_consume_available_item_capacity() {
        let budget = Budget::new(100, 2);
        let held = budget.acquire(80).unwrap();
        let start = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| {
                start.wait();
                for _ in 0..100_000 {
                    assert!(budget.acquire(30).is_none());
                }
            });
            start.wait();
            for _ in 0..100_000 {
                let fitting = budget.acquire(20);
                assert!(
                    fitting.is_some(),
                    "a rejected request must not charge an item against a fitting caller"
                );
                drop(fitting);
            }
            worker.join().unwrap();
        });
        drop(held);
        assert_eq!(budget.usage(), (0, 0));
    }

    #[test]
    fn grow_preserves_item_and_refuses_without_changing_accounting() {
        let budget = Budget::new(100, 2);
        let mut pin = budget.acquire(10).unwrap();
        let other = budget.acquire(70).unwrap();
        assert!(pin.grow_to(30));
        assert_eq!(budget.usage(), (100, 2));
        assert!(!pin.grow_to(31));
        assert!(!pin.grow_to(29));
        assert!(pin.grow_at_least(29));
        assert!(pin.grow_at_least(30));
        assert!(!pin.grow_at_least(31));
        assert_eq!(budget.usage(), (100, 2));
        drop(other);
        assert!(pin.grow_to(100));
        drop(pin);
        assert_eq!(budget.usage(), (0, 0));
    }

    #[test]
    fn additional_work_keeps_one_active_item_in_the_same_bank() {
        let budget = Budget::new(100, 1);
        let other = Budget::new(100, 1);
        let mut held = budget.acquire(60).unwrap();
        assert!(!held.charge_more_in(&other, 20));
        assert_eq!(other.usage(), (0, 0));
        assert!(!held.charge_more_in(&budget, 41));
        assert!(!held.charge_more_in(&budget, usize::MAX));
        assert_eq!(budget.usage(), (60, 1));
        assert!(held.charge_more_in(&budget, 40));
        assert_eq!(budget.usage(), (100, 1));
        assert!(budget.acquire(0).is_none());
        let mut retained = held.retain_all();
        assert!(!retained._permit.charge_more_in(&budget, 0));
        assert_eq!(budget.usage(), (100, 0));
        drop(retained);
        assert_eq!(budget.usage(), (0, 0));
    }

    #[test]
    fn shrink_refunds_bytes_but_keeps_the_operation_slot() {
        let budget = Budget::new(100, 2);
        let mut capture = budget.acquire(100).unwrap();
        assert!(budget.acquire(1).is_none());
        assert!(capture.shrink_to(20));
        let next = budget.acquire(80).unwrap();
        assert_eq!(budget.usage(), (100, 2));
        assert!(budget.acquire(0).is_none());
        assert!(!capture.shrink_to(21));
        assert_eq!(budget.usage(), (100, 2));
        drop(capture);
        assert_eq!(budget.usage(), (80, 1));
        drop(next);
        assert_eq!(budget.usage(), (0, 0));
    }

    #[test]
    fn an_immediate_request_never_overtakes_a_waiter() {
        let budget = Budget::new(100, 8);
        let held = budget.acquire_in_turn(60).unwrap();
        let mut large = Box::pin(budget.acquire_fifo(80));
        assert!(large.as_mut().now_or_never().is_none());
        // This fits beside the held bytes, but would starve the larger waiter.
        assert!(budget.acquire_in_turn(20).is_none());
        assert_eq!(budget.usage(), (60, 1));
        drop(held);
        let large = large.as_mut().now_or_never().flatten().unwrap();
        assert_eq!(budget.usage(), (80, 1));
        let small = budget.acquire_in_turn(20).unwrap();
        assert!(budget.acquire_in_turn(1).is_none());
        drop((large, small));
        assert_eq!(budget.usage(), (0, 0));
        assert!(budget.acquire_in_turn(101).is_none());
    }

    #[test]
    fn fifo_waiters_grant_in_order_and_cancel_cleanly() {
        let budget = Budget::new(100, 2);
        let mut held = budget.acquire(100).unwrap();
        let mut first = Box::pin(budget.acquire_fifo(60));
        let mut second = Box::pin(budget.acquire_fifo(40));
        let mut third = Box::pin(budget.acquire_fifo(20));
        assert!(first.as_mut().now_or_never().is_none());
        assert!(second.as_mut().now_or_never().is_none());
        assert!(third.as_mut().now_or_never().is_none());
        // Partial shrink (40 free) cannot skip the 60-byte head-of-line waiter.
        assert!(held.shrink_to(60));
        assert!(first.as_mut().now_or_never().is_none());
        assert!(second.as_mut().now_or_never().is_none());
        // Cancelling the 60-byte head waiter immediately unblocks the 40-byte second waiter.
        drop(first);
        let p2 = second.as_mut().now_or_never().flatten().unwrap();
        assert_eq!(budget.usage(), (100, 2));
        assert!(third.as_mut().now_or_never().is_none());
        drop(held);
        let p3 = third.as_mut().now_or_never().flatten().unwrap();
        assert_eq!(budget.usage(), (60, 2));
        drop(p2);
        drop(p3);
        assert_eq!(budget.usage(), (0, 0));
    }
}
