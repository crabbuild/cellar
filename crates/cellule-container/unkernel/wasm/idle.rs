// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Only a durably committed VM can be idle. Admission, pressure reclamation
//! and expiry race for one transition under the watch channel's lock.
use cellule::asyncrt;
use std::time::{Duration, Instant};
use tokio::sync::watch;

#[derive(Clone, Copy, PartialEq)]
enum State {
    Busy,
    Idle(Instant),
    Retired,
}

pub(super) struct Idle(watch::Sender<State>);

impl Idle {
    pub(super) fn new() -> Self {
        Self(watch::Sender::new(State::Busy))
    }

    pub(super) fn park(&self, timeout: Duration) {
        self.0
            .send_replace(State::Idle(asyncrt::instant() + timeout));
    }

    pub(super) fn acquire(&self) -> bool {
        self.0.send_if_modified(|state| {
            if matches!(*state, State::Idle(deadline) if deadline > asyncrt::instant()) {
                *state = State::Busy;
                return true;
            }
            false
        })
    }

    pub(super) fn retire(&self) -> bool {
        self.0.send_if_modified(|state| {
            if matches!(state, State::Idle(_)) {
                *state = State::Retired;
                return true;
            }
            false
        })
    }

    pub(super) async fn expired(&self) {
        let mut watch = self.0.subscribe();
        loop {
            let current = *watch.borrow_and_update();
            match current {
                State::Busy => {
                    let _ = watch.changed().await;
                }
                State::Retired => return,
                State::Idle(deadline) => {
                    asyncrt::select_biased! {
                        "re-check the current deadline before retiring a warm guest";
                        _ = watch.changed() => continue,
                        _ = asyncrt::sleep(deadline.saturating_duration_since(asyncrt::instant())) => {},
                    }
                    if self.0.send_if_modified(|state| {
                        if *state != current {
                            return false;
                        }
                        *state = State::Retired;
                        true
                    }) {
                        return;
                    }
                }
            }
        }
    }
}
