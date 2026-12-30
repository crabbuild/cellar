// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bounded per-worker LRU cache of read-only SQLite connections.
//!
//! A cell query opens a read-only connection over the cell's pinned extent
//! image. With warm readers enabled, the worker keeps that connection after
//! the query returns, keyed by cell. The entry records the group and the exact
//! extent root it reads. A later query reuses it only for the same cell, group
//! and root. A different root means the cell's applied version moved, so the
//! entry is dropped and the query opens the new image.
//!
//! An entry keeps its own root pin, so its extents cannot be reclaimed while
//! it is parked. Parking releases the image's cached extent files and their
//! scratch charges, which apply and active reads share. The entry also holds a
//! group pin on the warm writer tracker. Group retirement therefore waits for
//! parked readers, as it does for parked writers. Entries leave on group
//! retirement, handoff, shutdown, LRU displacement and an idle timeout.

use super::warm_writers::{WarmGroupPin, WarmWriterTracker};
use cellule_logic::cell_group::{CellHistory, GroupHistory};
use cellule_ltx::internal::ExtentRootReference;
use std::collections::BTreeMap;
use std::sync::Arc;

/// Idle readers close after ten seconds. A stale reader pins an older root's
/// extents, so it should not outlive the reads that warmed it by much.
pub(super) const IDLE_TTL_MS: u64 = 10_000;

struct Entry<T> {
    group: GroupHistory,
    root: ExtentRootReference,
    reader: T,
    _pin: WarmGroupPin,
    last_used_ms: u64,
    seq: u64,
}

pub(super) struct WarmReaders<T> {
    capacity: usize,
    entries: BTreeMap<CellHistory, Entry<T>>,
    lru: BTreeMap<u64, CellHistory>,
    next_seq: u64,
    tracker: Arc<WarmWriterTracker>,
}

impl<T> WarmReaders<T> {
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

    #[cfg(test)]
    fn len(&self) -> usize {
        self.entries.len()
    }

    fn remove(&mut self, cell: &CellHistory) -> Option<Entry<T>> {
        let entry = self.entries.remove(cell)?;
        self.lru.remove(&entry.seq);
        Some(entry)
    }

    /// Take the reader parked for exactly this cell, group and root. A reader
    /// for another group or root is dropped.
    pub(super) fn take(
        &mut self,
        cell: &CellHistory,
        group: GroupHistory,
        root: ExtentRootReference,
    ) -> Option<T> {
        let entry = self.remove(cell)?;
        (entry.group == group && entry.root == root).then_some(entry.reader)
    }

    /// Park a reader that finished a query. A disabled cache or a retired
    /// group refuses it, and the caller's value is dropped. Parking displaces
    /// this cell's previous reader or, at capacity, the least recently used.
    pub(super) fn put(
        &mut self,
        cell: CellHistory,
        group: GroupHistory,
        root: ExtentRootReference,
        reader: T,
        now: u64,
    ) -> bool {
        if self.capacity == 0 || self.tracker.is_retired(group) {
            return false;
        }
        drop(self.remove(&cell));
        if self.entries.len() >= self.capacity {
            if let Some((_, oldest)) = self.lru.pop_first() {
                self.entries.remove(&oldest);
            }
        }
        self.next_seq = self.next_seq.wrapping_add(1);
        let seq = self.next_seq;
        self.lru.insert(seq, cell.clone());
        self.entries.insert(
            cell,
            Entry {
                group,
                root,
                reader,
                _pin: self.tracker.pin(group),
                last_used_ms: now,
                seq,
            },
        );
        true
    }

    fn drain(&mut self, mut retire: impl FnMut(&Entry<T>) -> bool) -> usize {
        if self.entries.is_empty() {
            return 0;
        }
        let cells: Vec<CellHistory> = self
            .entries
            .iter()
            .filter(|(_, entry)| retire(entry))
            .map(|(cell, _)| cell.clone())
            .collect();
        for cell in &cells {
            drop(self.remove(cell));
        }
        cells.len()
    }

    pub(super) fn drain_expired(&mut self, now: u64, idle_ttl_ms: u64) -> usize {
        self.drain(|entry| now.saturating_sub(entry.last_used_ms) >= idle_ttl_ms)
    }

    pub(super) fn drain_retired(&mut self) -> usize {
        let tracker = self.tracker.clone();
        self.drain(|entry| tracker.is_retired(entry.group))
    }

    pub(super) fn drain_all(&mut self) -> usize {
        self.lru.clear();
        std::mem::take(&mut self.entries).len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cellule_logic::cell_group::CellId;
    use cellule_logic::consensus::{ClusterId, GroupId, IncarnationId, NamespaceId};
    use cellule_ltx::internal::ImageRoot;

    fn group(byte: u8) -> GroupHistory {
        GroupHistory {
            cluster: ClusterId::new([1; 16]).expect("cluster"),
            namespace: NamespaceId::new([2; 16]).expect("namespace"),
            group: GroupId::new([byte; 16]).expect("group"),
            incarnation: IncarnationId::new([byte; 16]).expect("incarnation"),
        }
    }

    fn cell(byte: u8) -> CellHistory {
        CellHistory {
            cluster: ClusterId::new([1; 16]).expect("cluster"),
            namespace: NamespaceId::new([2; 16]).expect("namespace"),
            cell: CellId::new(format!("cell-{byte}")).expect("cell"),
            incarnation: IncarnationId::new([byte; 16]).expect("incarnation"),
        }
    }

    fn root(byte: u8) -> ExtentRootReference {
        ExtentRootReference::new(ImageRoot::from_bytes([byte; 32]), 144).expect("root")
    }

    #[test]
    fn reuse_requires_the_same_cell_group_and_root() {
        let tracker = WarmWriterTracker::new(0, 1);
        let mut readers = WarmReaders::new(4, tracker.clone());
        assert!(readers.put(cell(1), group(1), root(1), 11, 0));
        assert_eq!(readers.take(&cell(1), group(1), root(1)), Some(11));
        assert_eq!(readers.take(&cell(1), group(1), root(1)), None);

        // A newer root drops the stale reader.
        assert!(readers.put(cell(1), group(1), root(1), 12, 0));
        assert_eq!(readers.take(&cell(1), group(1), root(2)), None);
        assert_eq!(readers.len(), 0);
        assert!(tracker.is_drained(group(1)));

        // So does another group, as after a cell transfer.
        assert!(readers.put(cell(1), group(1), root(1), 13, 0));
        assert_eq!(readers.take(&cell(1), group(2), root(1)), None);
        assert!(tracker.is_drained(group(1)));
    }

    #[test]
    fn parked_readers_hold_their_group_until_retirement_drains_them() {
        let tracker = WarmWriterTracker::new(0, 1);
        let mut readers = WarmReaders::new(4, tracker.clone());
        assert!(readers.put(cell(1), group(1), root(1), 1, 0));
        assert!(readers.put(cell(2), group(2), root(2), 2, 0));
        assert!(!tracker.is_drained(group(1)));
        tracker.mark_retired(group(1));
        // A retired group parks nothing new.
        assert!(!readers.put(cell(3), group(1), root(3), 3, 0));
        assert_eq!(readers.drain_retired(), 1);
        assert!(tracker.is_drained(group(1)));
        assert!(!tracker.is_drained(group(2)));
        assert_eq!(readers.take(&cell(2), group(2), root(2)), Some(2));
        assert!(tracker.is_drained(group(2)));
    }

    #[test]
    fn capacity_and_idle_time_bound_parked_readers() {
        let tracker = WarmWriterTracker::new(0, 1);
        let mut readers = WarmReaders::new(2, tracker.clone());
        assert!(readers.put(cell(1), group(1), root(1), 1, 0));
        assert!(readers.put(cell(2), group(1), root(2), 2, 5));
        // A replacement for the same cell does not displace another cell.
        assert!(readers.put(cell(1), group(1), root(3), 3, 6));
        assert_eq!(readers.len(), 2);
        // At capacity, the least recently parked reader leaves.
        assert!(readers.put(cell(3), group(1), root(4), 4, 7));
        assert_eq!(readers.take(&cell(2), group(1), root(2)), None);
        assert_eq!(readers.len(), 2);
        assert_eq!(readers.drain_expired(6 + IDLE_TTL_MS - 1, IDLE_TTL_MS), 0);
        assert_eq!(readers.drain_expired(6 + IDLE_TTL_MS, IDLE_TTL_MS), 1);
        assert_eq!(readers.take(&cell(3), group(1), root(4)), Some(4));
        assert!(tracker.is_drained(group(1)));

        assert!(readers.put(cell(1), group(1), root(1), 5, 0));
        assert_eq!(readers.drain_all(), 1);
        assert!(tracker.is_drained(group(1)));
        assert!(readers.put(cell(1), group(1), root(1), 6, 0));
    }

    #[test]
    fn a_disabled_cache_parks_nothing() {
        let tracker = WarmWriterTracker::new(0, 1);
        let mut readers = WarmReaders::new(0, tracker.clone());
        assert!(!readers.enabled());
        assert!(!readers.put(cell(1), group(1), root(1), 1, 0));
        assert!(tracker.is_drained(group(1)));
    }
}
