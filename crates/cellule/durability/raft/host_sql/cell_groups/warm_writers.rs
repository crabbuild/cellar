// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bounded per-worker LRU cache of quiescent per-cell SQLite writers.
//! Warm writers hold no group authority, cell lease, byte permit or log
//! reservation; group retirement tracks their physical pins until cleanup joins.

use crate::raft::execution::WarmCellWriter;
use cellule_logic::cell_group::{CellHistory, GroupHistory};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// Idle warm writers are evicted after 60 seconds without traffic so cold
/// cells release their SQLite file handles and extent root pins promptly.
pub(super) const IDLE_TTL_MS: u64 = 60_000;

/// Shared group-retirement coordination across a SQL pool's worker threads.
pub(in crate::raft::host_sql) struct WarmWriterTracker {
    total_capacity: usize,
    workers: usize,
    retired_epoch: AtomicU64,
    state: Mutex<TrackerState>,
}

#[derive(Default)]
struct TrackerState {
    counts: BTreeMap<GroupHistory, usize>,
    retired: BTreeSet<GroupHistory>,
}

impl WarmWriterTracker {
    pub(in crate::raft::host_sql) fn new(total_capacity: usize, workers: usize) -> Arc<Self> {
        Arc::new(Self {
            total_capacity,
            workers: workers.max(1),
            retired_epoch: AtomicU64::new(0),
            state: Mutex::new(TrackerState::default()),
        })
    }

    pub(in crate::raft::host_sql) fn worker_capacity(&self, worker: usize) -> usize {
        let base = self.total_capacity / self.workers;
        let extra = usize::from(worker < (self.total_capacity % self.workers));
        base + extra
    }

    pub(super) fn pin(self: &Arc<Self>, group: GroupHistory) -> WarmGroupPin {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *state.counts.entry(group).or_insert(0) += 1;
        WarmGroupPin {
            tracker: Arc::clone(self),
            group,
        }
    }

    pub(super) fn mark_retired(&self, group: GroupHistory) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.retired.insert(group);
        self.retired_epoch.fetch_add(1, Ordering::AcqRel);
    }

    pub(super) fn release_reclaimed(&self, group: GroupHistory) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.retired.remove(&group);
    }

    pub(super) fn is_retired(&self, group: GroupHistory) -> bool {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.retired.contains(&group)
    }

    pub(super) fn retired_epoch(&self) -> u64 {
        self.retired_epoch.load(Ordering::Acquire)
    }

    pub(super) fn is_drained(&self, group: GroupHistory) -> bool {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.counts.get(&group).copied().unwrap_or(0) == 0
    }
}

pub(super) struct WarmGroupPin {
    tracker: Arc<WarmWriterTracker>,
    group: GroupHistory,
}

impl Drop for WarmGroupPin {
    fn drop(&mut self) {
        let mut state = self
            .tracker
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(count) = state.counts.get_mut(&self.group) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                state.counts.remove(&self.group);
            }
        }
    }
}

pub(super) struct ParkedWriter {
    pub writer: WarmCellWriter,
    pub group: GroupHistory,
    pub pin: WarmGroupPin,
    last_used_ms: u64,
    seq: u64,
}

impl ParkedWriter {
    pub(super) fn into_parts(self) -> (WarmCellWriter, WarmGroupPin) {
        (self.writer, self.pin)
    }
}

pub(super) struct WarmWriterCache {
    capacity: usize,
    entries: BTreeMap<CellHistory, ParkedWriter>,
    lru: BTreeMap<(u64, CellHistory), ()>,
    next_seq: u64,
    tracker: Arc<WarmWriterTracker>,
}

impl WarmWriterCache {
    pub(super) fn new(capacity: usize, tracker: Arc<WarmWriterTracker>) -> Self {
        Self {
            capacity,
            entries: BTreeMap::new(),
            lru: BTreeMap::new(),
            next_seq: 0,
            tracker,
        }
    }

    pub(super) fn enabled(&self) -> bool {
        self.capacity > 0
    }

    pub(super) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(super) fn tracker(&self) -> &Arc<WarmWriterTracker> {
        &self.tracker
    }

    pub(super) fn contains(&self, cell: &CellHistory) -> bool {
        self.entries.contains_key(cell)
    }

    pub(super) fn take(&mut self, cell: &CellHistory) -> Option<ParkedWriter> {
        let entry = self.entries.remove(cell)?;
        self.lru.remove(&(entry.seq, cell.clone()));
        Some(entry)
    }

    /// Park a quiescent writer, returning at most one displaced or immediately
    /// rejected writer so the caller can close its SQLite handle and join cleanup.
    pub(super) fn put(
        &mut self,
        cell: CellHistory,
        group: GroupHistory,
        writer: WarmCellWriter,
        now: u64,
    ) -> Option<ParkedWriter> {
        let pin = self.tracker.pin(group);
        if self.capacity == 0 || self.tracker.is_retired(group) {
            return Some(ParkedWriter {
                writer,
                group,
                pin,
                last_used_ms: now,
                seq: 0,
            });
        }
        let mut displaced = self.take(&cell);
        if displaced.is_none() && self.entries.len() >= self.capacity {
            if let Some((_, oldest)) = self.lru.keys().next().cloned() {
                displaced = self.take(&oldest);
            }
        }
        self.next_seq = self.next_seq.wrapping_add(1);
        let seq = self.next_seq;
        self.lru.insert((seq, cell.clone()), ());
        self.entries.insert(
            cell,
            ParkedWriter {
                writer,
                group,
                pin,
                last_used_ms: now,
                seq,
            },
        );
        displaced
    }

    /// Lend this cell's parked connection to one read-only query of the image
    /// it captured last. [`Self::restore`] ends the loan.
    pub(super) fn lend(
        &mut self,
        cell: &CellHistory,
        group: GroupHistory,
        image: cellule_logic::cell_group::CellImage,
    ) -> Option<crate::storage::ImmutableQuery> {
        self.entries
            .get_mut(cell)
            .filter(|parked| parked.group == group)?
            .writer
            .lend_query(image)
    }

    /// End a loan and count the read as use. A writer whose query kept its
    /// connection, or left it in use, is returned for the caller to close.
    pub(super) fn restore(
        &mut self,
        cell: &CellHistory,
        query: Option<crate::storage::ImmutableQuery>,
        now: u64,
    ) -> Option<ParkedWriter> {
        let mut parked = self.take(cell)?;
        let restored = query.is_some_and(|query| parked.writer.restore_query(query).is_ok());
        if !restored {
            return Some(parked);
        }
        self.next_seq = self.next_seq.wrapping_add(1);
        parked.seq = self.next_seq;
        parked.last_used_ms = now;
        self.lru.insert((parked.seq, cell.clone()), ());
        self.entries.insert(cell.clone(), parked);
        None
    }

    pub(super) fn drain_expired(&mut self, now: u64, idle_ttl_ms: u64) -> Vec<ParkedWriter> {
        let mut expired = Vec::new();
        // Entries are ordered by last use, so the first live one ends the scan.
        while let Some((_, cell)) = self.lru.keys().next().cloned() {
            let idle = self
                .entries
                .get(&cell)
                .is_none_or(|entry| now.saturating_sub(entry.last_used_ms) >= idle_ttl_ms);
            if !idle {
                break;
            }
            match self.take(&cell) {
                Some(entry) => expired.push(entry),
                None => break,
            }
        }
        expired
    }

    pub(super) fn drain_retired(&mut self) -> Vec<ParkedWriter> {
        let mut retired = Vec::new();
        let keys: Vec<CellHistory> = self
            .entries
            .iter()
            .filter(|(_, entry)| self.tracker.is_retired(entry.group))
            .map(|(cell, _)| cell.clone())
            .collect();
        for cell in keys {
            if let Some(entry) = self.take(&cell) {
                retired.push(entry);
            }
        }
        retired
    }

    pub(super) fn drain_all(&mut self) -> Vec<ParkedWriter> {
        self.lru.clear();
        std::mem::take(&mut self.entries).into_values().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracker_distributes_capacity_and_tracks_group_retirement_drain() {
        let tracker = WarmWriterTracker::new(10, 3);
        assert_eq!(tracker.worker_capacity(0), 4);
        assert_eq!(tracker.worker_capacity(1), 3);
        assert_eq!(tracker.worker_capacity(2), 3);

        let group = GroupHistory {
            cluster: cellule_logic::consensus::ClusterId::new([1; 16]).expect("cluster"),
            namespace: cellule_logic::consensus::NamespaceId::new([2; 16]).expect("namespace"),
            group: cellule_logic::consensus::GroupId::new([7; 16]).expect("group"),
            incarnation: cellule_logic::consensus::IncarnationId::new([7; 16]).expect("inc"),
        };
        assert!(tracker.is_drained(group));
        let pin = tracker.pin(group);
        assert!(!tracker.is_drained(group));
        let before = tracker.retired_epoch();
        tracker.mark_retired(group);
        assert!(tracker.is_retired(group));
        assert!(tracker.retired_epoch() > before);
        assert!(!tracker.is_drained(group));
        drop(pin);
        assert!(tracker.is_drained(group));
        tracker.release_reclaimed(group);
        assert!(!tracker.is_retired(group));
    }
}
