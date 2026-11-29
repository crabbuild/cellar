// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Leader-local settle-time estimates for deadline-aware write admission.
//!
//! A write's outcome becomes ambiguous once its entry may reach the log: a
//! deadline that expires while it settles leaves the caller unable to tell
//! whether it committed. These estimates let a write that waits before SQL
//! entry, or is prepared but not yet submitted, refuse definitely when the
//! group's recent settle times show it would most likely miss its deadline.
//! They grant no authority and prove nothing about commit, apply or receipts.

use cellar_logic::cell_group::GroupHistory;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

/// Idle groups beyond this many are forgotten; a forgotten group admits its
/// next write and samples again.
const MAX_GROUPS: usize = 4096;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Window {
    /// Smoothed settle time and mean deviation in milliseconds, as for TCP's
    /// retransmission timer (RFC 6298).
    smoothed_ms: u64,
    deviation_ms: u64,
    sampled: bool,
    /// Submitted writes on this node that have not settled yet.
    in_flight: usize,
}

impl Window {
    fn record(&mut self, elapsed_ms: u64) {
        if self.sampled {
            let difference = self.smoothed_ms.abs_diff(elapsed_ms);
            self.deviation_ms = self
                .deviation_ms
                .saturating_mul(3)
                .saturating_add(difference)
                / 4;
            self.smoothed_ms = self
                .smoothed_ms
                .saturating_mul(7)
                .saturating_add(elapsed_ms)
                / 8;
        } else {
            self.smoothed_ms = elapsed_ms;
            self.deviation_ms = elapsed_ms / 2;
            self.sampled = true;
        }
    }

    fn bound_ms(&self) -> u64 {
        self.smoothed_ms
            .saturating_add(self.deviation_ms.saturating_mul(4))
    }
}

/// How one write's settle ended, for its sample.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::raft::cell_groups) enum Settled {
    /// The write settled with a definite result.
    Completed,
    /// The deadline expired first. The elapsed time is a lower bound on the
    /// true settle time, so it still raises the estimate.
    DeadlineExceeded,
    /// Routing, leadership or shutdown ended the wait; it says nothing about
    /// the group's settle time.
    Other,
}

#[derive(Default)]
pub(in crate::raft::cell_groups) struct Estimates {
    groups: Mutex<BTreeMap<GroupHistory, Window>>,
}

impl Estimates {
    /// Predicted upper bound on a new write's settle time in this group, or
    /// None when no other submitted write is settling here. An idle group's
    /// stale estimate never refuses, so a drained backlog admits again and
    /// the next write samples the current settle time.
    pub fn bound_ms(&self, group: &GroupHistory) -> Option<u64> {
        let groups = self.groups.lock().ok()?;
        groups
            .get(group)
            .filter(|window| window.sampled && window.in_flight > 0)
            .map(Window::bound_ms)
    }

    /// Track one submitted write until it settles. Dropping the guard without
    /// [`Settling::finish`] records no sample.
    pub fn start(self: &Arc<Self>, group: GroupHistory, now_ms: u64) -> Settling {
        if let Ok(mut groups) = self.groups.lock() {
            if !groups.contains_key(&group) && groups.len() >= MAX_GROUPS {
                groups.retain(|_, window| window.in_flight > 0);
            }
            if groups.contains_key(&group) || groups.len() < MAX_GROUPS {
                let window = groups.entry(group).or_default();
                window.in_flight = window.in_flight.saturating_add(1);
                return Settling {
                    estimates: Some(self.clone()),
                    group,
                    started_ms: now_ms,
                };
            }
        }
        Settling {
            estimates: None,
            group,
            started_ms: now_ms,
        }
    }

    fn settle(&self, group: &GroupHistory, sample: Option<u64>) {
        let Ok(mut groups) = self.groups.lock() else {
            return;
        };
        if let Some(window) = groups.get_mut(group) {
            window.in_flight = window.in_flight.saturating_sub(1);
            if let Some(elapsed_ms) = sample {
                window.record(elapsed_ms);
            }
        }
    }
}

/// One submitted write's place in its group's in-flight count.
pub(in crate::raft::cell_groups) struct Settling {
    estimates: Option<Arc<Estimates>>,
    group: GroupHistory,
    started_ms: u64,
}

impl Settling {
    pub fn finish(mut self, outcome: Settled, now_ms: u64) {
        let sample = match outcome {
            Settled::Completed | Settled::DeadlineExceeded => {
                Some(now_ms.saturating_sub(self.started_ms))
            }
            Settled::Other => None,
        };
        if let Some(estimates) = self.estimates.take() {
            estimates.settle(&self.group, sample);
        }
    }
}

impl Drop for Settling {
    fn drop(&mut self) {
        if let Some(estimates) = self.estimates.take() {
            estimates.settle(&self.group, None);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cellar_logic::consensus::{ClusterId, GroupId, IncarnationId, NamespaceId};

    fn group(byte: u8) -> GroupHistory {
        GroupHistory {
            cluster: ClusterId::new([1; 16]).unwrap(),
            namespace: NamespaceId::new([2; 16]).unwrap(),
            group: GroupId::new([byte; 16]).unwrap(),
            incarnation: IncarnationId::new([4; 16]).unwrap(),
        }
    }

    #[test]
    fn idle_or_unsampled_groups_never_refuse() {
        let estimates = Arc::new(Estimates::default());
        let (a, b) = (group(1), group(2));
        assert_eq!(estimates.bound_ms(&a), None);
        // In flight but never sampled: admit.
        let first = estimates.start(a, 0);
        assert_eq!(estimates.bound_ms(&a), None);
        first.finish(Settled::Completed, 400);
        // Sampled but idle: a stale estimate must not refuse.
        assert_eq!(estimates.bound_ms(&a), None);
        let busy = estimates.start(a, 1_000);
        // First sample R: smoothed R, deviation R/2, bound R + 4 * R/2.
        assert_eq!(estimates.bound_ms(&a), Some(1_200));
        assert_eq!(estimates.bound_ms(&b), None);
        drop(busy);
        assert_eq!(estimates.bound_ms(&a), None);
    }

    #[test]
    fn samples_follow_rfc6298_smoothing() {
        let estimates = Arc::new(Estimates::default());
        let a = group(1);
        estimates.start(a, 0).finish(Settled::Completed, 800);
        // deviation = (3*400 + |800-400|) / 4 = 400; smoothed = (7*800 + 400) / 8 = 750.
        estimates.start(a, 0).finish(Settled::Completed, 400);
        let held = estimates.start(a, 0);
        assert_eq!(estimates.bound_ms(&a), Some(750 + 4 * 400));
        drop(held);
    }

    #[test]
    fn deadline_expiry_raises_the_estimate_and_other_endings_do_not() {
        let estimates = Arc::new(Estimates::default());
        let a = group(1);
        estimates.start(a, 0).finish(Settled::Completed, 100);
        estimates.start(a, 0).finish(Settled::Other, 9_000);
        let held = estimates.start(a, 0);
        assert_eq!(estimates.bound_ms(&a), Some(100 + 4 * 50));
        estimates
            .start(a, 0)
            .finish(Settled::DeadlineExceeded, 5_000);
        assert!(estimates.bound_ms(&a).unwrap() > 1_000);
        drop(held);
        // Every guard released its in-flight count.
        assert_eq!(estimates.groups.lock().unwrap()[&a].in_flight, 0);
    }

    #[test]
    fn forgotten_idle_groups_admit_and_capacity_stays_bounded() {
        let estimates = Arc::new(Estimates::default());
        {
            let mut groups = estimates.groups.lock().unwrap();
            for index in 0..MAX_GROUPS {
                let mut bytes = [0; 16];
                bytes[..8].copy_from_slice(&(index as u64 + 1).to_le_bytes());
                let history = GroupHistory {
                    group: GroupId::new(bytes).unwrap(),
                    ..group(1)
                };
                groups.insert(history, Window::default());
            }
        }
        // A new group prunes idle entries instead of growing without bound.
        let fresh = group(0xee);
        let held = estimates.start(fresh, 0);
        assert!(estimates.groups.lock().unwrap().len() <= MAX_GROUPS);
        assert!(estimates.groups.lock().unwrap().contains_key(&fresh));
        drop(held);
    }
}
