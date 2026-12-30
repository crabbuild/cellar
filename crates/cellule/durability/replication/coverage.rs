// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bounded remembered coverage; eviction never removes durable state.
use std::collections::{BTreeMap, VecDeque};

type Key = (String, u64);

/// The deleted streams that a node remembers. Each one matters only until the
/// bundles with its rows are gone, which takes a few maintenance ticks.
const DELETED_STREAMS: usize = 16_384;

/// The watermarks of the streams that came last.
struct Watermarks {
    entries: BTreeMap<Key, u64>,
    insertion_order: VecDeque<Key>,
    capacity: usize,
}

impl Watermarks {
    fn new(capacity: usize) -> Self {
        Self {
            entries: BTreeMap::new(),
            insertion_order: VecDeque::new(),
            capacity,
        }
    }

    fn raise(&mut self, key: Key, txid: u64) {
        if self.capacity == 0 {
            return;
        }
        if let Some(known) = self.entries.get_mut(&key) {
            *known = (*known).max(txid);
            return;
        }
        // Updating a hot key must not accumulate queue entries. FIFO avoids
        // clocks and keeps both inventories bounded, including repeated hits.
        if self.entries.len() == self.capacity {
            let oldest = self
                .insertion_order
                .pop_front()
                .expect("every cached coverage entry has one eviction key");
            self.entries.remove(&oldest);
        }
        self.insertion_order.push_back(key.clone());
        self.entries.insert(key, txid);
    }

    fn remove(&mut self, key: &Key) {
        if self.entries.remove(key).is_some() {
            self.insertion_order.retain(|queued| queued != key);
        }
    }
}

pub(crate) struct CoverageCache {
    /// What the bucket holds. It can answer again for an evicted entry.
    held: Watermarks,
    /// The streams that a deletion covered through their last row. Their
    /// objects are gone, so nothing else can tell, and no other entry may push
    /// one of these out.
    deleted: Watermarks,
}

impl CoverageCache {
    pub fn new(capacity: usize) -> Self {
        Self {
            held: Watermarks::new(capacity),
            deleted: Watermarks::new(DELETED_STREAMS),
        }
    }

    pub fn get(&self, key: &Key) -> Option<&u64> {
        let deleted = self.deleted.entries.get(key);
        deleted.or_else(|| self.held.entries.get(key))
    }

    pub fn remember(&mut self, cell: &str, epoch: u64, txid: u64) {
        let key = (cell.to_owned(), epoch);
        if !self.deleted.entries.contains_key(&key) {
            self.held.raise(key, txid);
        }
    }

    /// Remember that a deletion took this stream.
    pub fn delete(&mut self, cell: &str, epoch: u64) {
        let key = (cell.to_owned(), epoch);
        self.held.remove(&key);
        self.deleted.raise(key, u64::MAX);
    }

    /// Remember that a deletion took every known stream at and below `cell`.
    pub fn delete_below(&mut self, cell: &str) {
        let below = format!("{cell}/");
        let known: Vec<Key> = self
            .held
            .entries
            .range((cell.to_owned(), 0)..)
            .map(|(key, _)| key)
            .take_while(|(stream, _)| stream.starts_with(cell))
            .filter(|(stream, _)| stream == cell || stream.starts_with(&below))
            .cloned()
            .collect();
        for (stream, epoch) in known {
            self.delete(&stream, epoch);
        }
    }

    /// Forget that a deletion covered this stream. One that opens again has
    /// rows of its own to prove.
    pub fn reopen(&mut self, cell: &str, epoch: u64) {
        self.deleted.remove(&(cell.to_owned(), epoch));
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.held.entries.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn updates_preserve_maximum_without_growing_eviction_metadata() {
        let mut cache = CoverageCache::new(2);
        cache.remember("Counter:a", 1, 8);
        cache.remember("Counter:a", 2, 3);
        for _ in 0..10_000 {
            cache.remember("Counter:a", 1, 4);
            assert_eq!(cache.get(&("Counter:a".into(), 1)), Some(&8));
        }
        assert_eq!(cache.held.insertion_order.len(), 2);
        cache.remember("Counter:b", 1, 0);
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.get(&("Counter:a".into(), 1)), None);
        assert_eq!(cache.get(&("Counter:a".into(), 2)), Some(&3));
        assert_eq!(cache.get(&("Counter:b".into(), 1)), Some(&0));
        cache.remember("Counter:a", 1, 9);
        assert_eq!(cache.get(&("Counter:a".into(), 1)), Some(&9));
        assert_eq!(cache.get(&("Counter:a".into(), 2)), None);
        assert_eq!(cache.held.insertion_order.len(), 2);
    }

    #[test]
    fn a_stream_that_opens_again_keeps_only_a_proved_watermark() {
        let mut cache = CoverageCache::new(2);
        cache.remember("Counter:deleted", 1, 5);
        cache.delete("Counter:deleted", 1);
        // An answer that the bucket gave before the deletion.
        cache.remember("Counter:deleted", 1, 5);
        cache.remember("Counter:reloaded", 1, 8);
        for cell in ["Counter:deleted", "Counter:reloaded", "Counter:new"] {
            cache.reopen(cell, 1);
        }
        assert_eq!(cache.get(&("Counter:deleted".into(), 1)), None);
        assert_eq!(cache.get(&("Counter:reloaded".into(), 1)), Some(&8));
        assert_eq!(cache.get(&("Counter:new".into(), 1)), None);
    }

    #[test]
    fn a_deletion_takes_its_subtree_and_outlives_every_other_entry() {
        for capacity in [0, 4] {
            let mut cache = CoverageCache::new(capacity);
            let (deleted, inner) = ("Account:a/facets/1", "Account:a/facets/1/facets/2");
            let others = ["Account:a", "Account:a/facets/10"];
            for cell in [deleted, inner].into_iter().chain(others) {
                cache.remember(cell, 1, 8);
            }
            cache.delete_below(deleted);
            cache.delete(deleted, 2);
            for cell in others {
                assert_ne!(cache.get(&(cell.into(), 1)), Some(&u64::MAX), "{cell}");
            }
            for epoch in 1..100 {
                cache.remember("Counter:busy", epoch, 8);
            }
            assert!(cache.len() <= capacity);
            assert_eq!(cache.get(&(deleted.into(), 2)), Some(&u64::MAX));
            // Without a cache nobody knew of the streams below.
            let known = (capacity > 0).then_some(&u64::MAX);
            assert_eq!(cache.get(&(deleted.into(), 1)), known);
            assert_eq!(cache.get(&(inner.into(), 1)), known);
        }
    }

    #[test]
    fn deleted_streams_stay_bounded() {
        let mut cache = CoverageCache::new(2);
        for epoch in 0..DELETED_STREAMS as u64 + 10 {
            cache.delete("Counter:a", epoch);
        }
        assert_eq!(cache.deleted.entries.len(), DELETED_STREAMS);
        assert_eq!(cache.deleted.insertion_order.len(), DELETED_STREAMS);
        assert_eq!(cache.get(&("Counter:a".into(), 9)), None);
    }

    #[test]
    fn zero_capacity_disables_remembered_coverage() {
        let mut cache = CoverageCache::new(0);
        cache.remember("Counter:a", 1, 10);
        assert_eq!(cache.get(&("Counter:a".into(), 1)), None);
        assert!(cache.held.entries.is_empty() && cache.held.insertion_order.is_empty());
    }
}
