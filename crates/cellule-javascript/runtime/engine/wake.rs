// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Single-consumer notifications for the dedicated V8 and watchdog threads.
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Condvar, Mutex,
    },
    task::Wake,
    time::Instant,
};

// A notification stays pending across the gap between checking a queue and
// sleeping. Multiple producers can share one wake because the queues own the
// work and each pass can drain their full capacity.
#[derive(Default)]
pub(super) struct Signal {
    pending: Mutex<bool>,
    changed: Condvar,
}

impl Signal {
    pub(super) fn notify(&self) {
        let mut pending = self.pending.lock().unwrap();
        if !*pending {
            *pending = true;
            drop(pending);
            self.changed.notify_one();
        }
    }

    pub(super) fn wait(&self, deadline: Option<Instant>) {
        let mut pending = self.pending.lock().unwrap();
        while !*pending {
            pending = match deadline {
                None => self.changed.wait(pending).unwrap(),
                Some(end) => {
                    let Some(left) = end.checked_duration_since(Instant::now()) else {
                        return;
                    };
                    self.changed.wait_timeout(pending, left).unwrap().0
                }
            };
        }
        *pending = false;
    }
}

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.notify();
    }
}

#[derive(Default)]
pub(crate) struct Signals {
    pub(super) turn: Signal,
    revoked: AtomicBool,
    // A synchronous call blocks inside a turn. It must never consume a wake
    // for queued starts or async replies that only the next turn can service.
    pub(super) synchronous: Arc<Signal>,
    pub(super) watchdog: Signal,
    #[cfg(test)]
    pub(crate) turns: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    pub(crate) background_queries: std::sync::atomic::AtomicU64,
}

impl Signals {
    pub(crate) fn schedule(&self) {
        self.turn.notify();
    }

    pub(super) fn take_revocation(&self) -> bool {
        self.revoked.swap(false, Ordering::Acquire)
    }

    pub(crate) fn revoke(&self) {
        // Publish after clearing the owner flag and before waking the pump.
        // A concurrent revocation either joins this scan or requests another.
        self.revoked.swap(true, Ordering::AcqRel);
        self.schedule();
        self.synchronous.notify();
    }

    pub(crate) fn stop(&self) {
        self.revoke();
        self.watchdog.notify();
    }
}
