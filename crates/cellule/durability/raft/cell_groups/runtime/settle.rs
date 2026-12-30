// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Leader-local settle-time estimates for deadline-aware write admission.
//!
//! A write's outcome becomes ambiguous once its entry may reach the log: a
//! deadline that expires while it settles leaves the caller unable to tell
//! whether it committed. These estimates let a write that waits before SQL
//! entry, or is prepared but not yet submitted, refuse definitely when the
//! group's recent settle times show it would most likely miss its deadline.
//! They grant no authority and prove nothing about commit, apply or receipts.

use cellule_logic::cell_group::GroupHistory;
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
    samples: u8,
    /// Submitted writes on this node that have not settled yet.
    in_flight: usize,
}

impl Window {
    fn record(&mut self, elapsed_ms: u64) {
        if self.samples > 0 {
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
        }
        self.samples = self.samples.saturating_add(1);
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
    windows: Mutex<Windows>,
}

#[derive(Default)]
struct Windows {
    groups: BTreeMap<GroupHistory, Window>,
    node: Window,
    // Submitted writes sharing a clock tick share one ordered entry.
    // Only live guards own counts, including dropped and failed writes.
    starts: BTreeMap<u64, usize>,
}

impl Estimates {
    /// An idle group's stale history never refuses. A sampled group can
    /// still compete for shared storage with other groups. Use the node
    /// estimate only after a full smoothing window and overlapping writes.
    /// Draining the node immediately removes this additional constraint.
    pub fn bound_ms(&self, group: &GroupHistory, now_ms: u64) -> Option<u64> {
        let windows = self.windows.lock().ok()?;
        let local = windows.groups.get(group).filter(|w| w.samples > 0)?;
        let node = &windows.node;
        let own = (local.in_flight > 0).then(|| local.bound_ms());
        let shared = (node.samples >= 8 && node.in_flight >= 2 && node.in_flight > local.in_flight)
            .then(|| {
                // Completion samples alone lag a storage stall. While other
                // groups are settling, reserve at least the time already
                // spent by the oldest active write. Forget it on release.
                let age = windows
                    .starts
                    .first_key_value()
                    .map_or(0, |(start, _)| now_ms.saturating_sub(*start));
                node.bound_ms().max(age)
            });
        own.max(shared)
    }

    /// Track one submitted write until it settles. Dropping the guard without
    /// [`Settling::finish`] records no sample.
    pub fn start(self: &Arc<Self>, group: GroupHistory, now_ms: u64) -> Settling {
        if let Ok(mut windows) = self.windows.lock() {
            let Windows {
                groups,
                node,
                starts,
            } = &mut *windows;
            if !groups.contains_key(&group) && groups.len() >= MAX_GROUPS {
                groups.retain(|_, window| window.in_flight > 0);
            }
            if groups.contains_key(&group) || groups.len() < MAX_GROUPS {
                *starts.entry(now_ms).or_default() += 1;
                node.in_flight = node.in_flight.saturating_add(1);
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

    fn settle(&self, group: &GroupHistory, started_ms: u64, sample: Option<u64>) {
        let Ok(mut windows) = self.windows.lock() else {
            return;
        };
        let Windows {
            groups,
            node,
            starts,
        } = &mut *windows;
        if let Some(window) = groups.get_mut(group) {
            if let std::collections::btree_map::Entry::Occupied(mut count) =
                starts.entry(started_ms)
            {
                if *count.get() == 1 {
                    count.remove();
                } else {
                    *count.get_mut() -= 1;
                }
            }
            for active in [node, window] {
                active.in_flight = active.in_flight.saturating_sub(1);
                if let Some(elapsed_ms) = sample {
                    active.record(elapsed_ms);
                }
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
            estimates.settle(&self.group, self.started_ms, sample);
        }
    }
}

impl Drop for Settling {
    fn drop(&mut self) {
        if let Some(estimates) = self.estimates.take() {
            estimates.settle(&self.group, self.started_ms, None);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cellule_logic::consensus::{ClusterId, GroupId, IncarnationId, NamespaceId};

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
        assert_eq!(estimates.bound_ms(&a, 0), None);
        // In flight but never sampled: admit.
        let first = estimates.start(a, 0);
        assert_eq!(estimates.bound_ms(&a, 0), None);
        first.finish(Settled::Completed, 400);
        // Sampled but idle: a stale estimate must not refuse.
        assert_eq!(estimates.bound_ms(&a, 0), None);
        let busy = estimates.start(a, 1_000);
        // First sample R: smoothed R, deviation R/2, bound R + 4 * R/2.
        assert_eq!(estimates.bound_ms(&a, 0), Some(1_200));
        assert_eq!(estimates.bound_ms(&b, 0), None);
        drop(busy);
        assert_eq!(estimates.bound_ms(&a, 0), None);
    }

    #[test]
    fn overlapping_groups_reserve_time_for_shared_storage_only_while_busy() {
        let estimates = Arc::new(Estimates::default());
        let (a, b, c) = (group(1), group(2), group(3));
        for _ in 0..7 {
            estimates.start(a, 0).finish(Settled::Completed, 200);
        }
        let left = estimates.start(b, 0);
        let right = estimates.start(c, 0);
        assert_eq!(estimates.bound_ms(&a, 0), None);
        estimates
            .start(b, 0)
            .finish(Settled::DeadlineExceeded, 1200);
        assert!(estimates.bound_ms(&a, 0).unwrap() > 1200);
        assert_eq!(estimates.bound_ms(&c, 0), None);
        drop(right);
        assert_eq!(estimates.bound_ms(&a, 0), None);
        left.finish(Settled::Other, 5000);
        assert_eq!(estimates.windows.lock().unwrap().node.in_flight, 0);
    }

    #[test]
    fn shared_stall_tracks_oldest_live_write_until_its_last_guard_drops() {
        let estimates = Arc::new(Estimates::default());
        let (a, b) = (group(1), group(2));
        for _ in 0..8 {
            estimates.start(a, 0).finish(Settled::Completed, 10);
        }
        let first = estimates.start(b, 50);
        let same_tick = estimates.start(b, 50);
        let recent = estimates.start(b, 990);
        let last = estimates.start(b, 995);
        assert_eq!(estimates.bound_ms(&a, 1000), Some(950));
        drop(first);
        assert_eq!(estimates.bound_ms(&a, 1000), Some(950));
        same_tick.finish(Settled::Other, 1000);
        assert_eq!(estimates.bound_ms(&a, 1000), Some(10));
        drop(recent);
        drop(last);
        assert_eq!(estimates.bound_ms(&a, 1000), None);
        assert!(estimates.windows.lock().unwrap().starts.is_empty());
    }

    #[test]
    fn queued_opening_rechecks_drain_and_renewed_pressure_before_entry() {
        let estimates = Arc::new(Estimates::default());
        let group = group(1);
        estimates.start(group, 0).finish(Settled::Completed, 100);
        let forecast = super::super::SettlementForecast {
            estimates: estimates.clone(),
            group,
        };
        let active = estimates.start(group, 100);
        let wake = forecast.latest_entry(100, 500);
        assert_eq!(wake, 200);
        drop(active);
        assert_eq!(forecast.latest_entry(wake, 500), 500);
        let _busy = estimates.start(group, 220);
        assert!(forecast.latest_entry(230, 500) <= 230);
    }

    #[test]
    fn samples_follow_rfc6298_smoothing() {
        let estimates = Arc::new(Estimates::default());
        let a = group(1);
        estimates.start(a, 0).finish(Settled::Completed, 800);
        // deviation = (3*400 + |800-400|) / 4 = 400; smoothed = (7*800 + 400) / 8 = 750.
        estimates.start(a, 0).finish(Settled::Completed, 400);
        let held = estimates.start(a, 0);
        assert_eq!(estimates.bound_ms(&a, 0), Some(750 + 4 * 400));
        drop(held);
    }

    #[test]
    fn deadline_expiry_raises_the_estimate_and_other_endings_do_not() {
        let estimates = Arc::new(Estimates::default());
        let a = group(1);
        estimates.start(a, 0).finish(Settled::Completed, 100);
        estimates.start(a, 0).finish(Settled::Other, 9_000);
        let held = estimates.start(a, 0);
        assert_eq!(estimates.bound_ms(&a, 0), Some(100 + 4 * 50));
        estimates
            .start(a, 0)
            .finish(Settled::DeadlineExceeded, 5_000);
        assert!(estimates.bound_ms(&a, 0).unwrap() > 1_000);
        drop(held);
        // Every guard released its in-flight count.
        assert_eq!(estimates.windows.lock().unwrap().groups[&a].in_flight, 0);
    }

    #[test]
    fn forgotten_idle_groups_admit_and_capacity_stays_bounded() {
        let estimates = Arc::new(Estimates::default());
        {
            let groups = &mut estimates.windows.lock().unwrap().groups;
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
        assert!(estimates.windows.lock().unwrap().groups.len() <= MAX_GROUPS);
        assert!(estimates
            .windows
            .lock()
            .unwrap()
            .groups
            .contains_key(&fresh));
        drop(held);
    }
}
