// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The retained Raft entries of one group: an immutable, contiguous run.
//!
//! Every durable append publishes a new view while readers may keep older
//! ones, so views share their entries in small blocks. An append copies at
//! most one block, and the totals that admission checks each time are kept
//! instead of being summed over the whole log.

use super::cell_groups::log_retention::Charge;
use super::storage::LogError;
use ::raft::prelude::Entry;
use protobuf::Message as _;
use std::sync::Arc;

/// The indices one shared block covers. Appending to a partial block copies it.
const BLOCK: u64 = 16;

/// Fixed bookkeeping counted for each cached entry.
const ENTRY_BYTES: usize = 128;

type Block = Arc<Vec<Entry>>;

/// Indices rise by one and terms never fall: only [`EntryLog::append`] adds
/// entries, and it refuses a gap or an older term.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct EntryLog {
    /// Nonempty blocks for consecutive values of `index / BLOCK`. Only the
    /// first and the last may cover fewer indices than a block can.
    blocks: Arc<Vec<Block>>,
    len: usize,
    bytes: usize,
    charge: Charge,
}

impl EntryLog {
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Cache memory these entries account for.
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    /// Retained-log debt these entries account for.
    pub(crate) fn charge(&self) -> Charge {
        self.charge
    }

    pub(crate) fn first(&self) -> Option<&Entry> {
        self.blocks.first()?.first()
    }

    pub(crate) fn last(&self) -> Option<&Entry> {
        self.blocks.last()?.last()
    }

    pub(crate) fn get(&self, index: &u64) -> Option<&Entry> {
        let first = self.first()?.index / BLOCK;
        let position = (index / BLOCK).checked_sub(first)?;
        let block = self.blocks.get(usize::try_from(position).ok()?)?;
        let offset = index.checked_sub(block.first()?.index)?;
        block.get(usize::try_from(offset).ok()?)
    }

    /// The retained entries whose index is in `low..high`, in order.
    pub(crate) fn range(&self, low: u64, high: u64) -> impl Iterator<Item = &Entry> {
        let first = self.first().map_or(0, |entry| entry.index);
        let skipped = (low.max(first) / BLOCK).saturating_sub(first / BLOCK);
        self.blocks
            .iter()
            .skip(usize::try_from(skipped).unwrap_or(usize::MAX))
            .flat_map(|block| block.iter())
            .skip_while(move |entry| entry.index < low)
            .take_while(move |entry| entry.index < high)
    }

    /// Append `entries`, replacing every retained entry from the first of them.
    pub(crate) fn append(&mut self, entries: &[Entry]) -> Result<(), LogError> {
        let Some(first) = entries.first() else {
            return Ok(());
        };
        self.truncate(first.index)?;
        for entry in entries {
            self.push(entry)?;
        }
        Ok(())
    }

    /// Drop the entries before `index`.
    pub(crate) fn compact(&mut self, index: u64) -> Result<(), LogError> {
        if self.first().is_none_or(|first| first.index >= index) {
            return Ok(());
        }
        let blocks = Arc::make_mut(&mut self.blocks);
        let whole = blocks
            .iter()
            .take_while(|block| block.last().is_some_and(|last| last.index < index))
            .count();
        let mut dropped: Vec<_> = blocks.drain(..whole).collect();
        if let Some(block) = blocks.first_mut() {
            let split = block.iter().take_while(|e| e.index < index).count();
            if split > 0 {
                dropped.push(Arc::new(block[..split].to_vec()));
                *block = Arc::new(block[split..].to_vec());
            }
        }
        self.forget(&dropped)
    }

    /// Drop the entries from `index` on.
    fn truncate(&mut self, index: u64) -> Result<(), LogError> {
        if self.last().is_none_or(|last| last.index < index) {
            return Ok(());
        }
        let blocks = Arc::make_mut(&mut self.blocks);
        let whole = blocks
            .iter()
            .take_while(|block| block.first().is_some_and(|first| first.index < index))
            .count();
        let mut dropped: Vec<_> = blocks.drain(whole..).collect();
        if let Some(block) = blocks.last_mut() {
            let kept = block.iter().take_while(|e| e.index < index).count();
            if kept < block.len() {
                dropped.push(Arc::new(block[kept..].to_vec()));
                *block = Arc::new(block[..kept].to_vec());
            }
        }
        self.forget(&dropped)
    }

    fn push(&mut self, entry: &Entry) -> Result<(), LogError> {
        if entry.index == u64::MAX
            || self.last().is_some_and(|last| {
                last.index.checked_add(1) != Some(entry.index) || entry.term < last.term
            })
        {
            return Err(LogError::Corrupt("noncontiguous Raft log".into()));
        }
        let charge = self.charge.add(Charge::entry(entry)?)?;
        let blocks = Arc::make_mut(&mut self.blocks);
        match blocks.last_mut() {
            Some(block) if !entry.index.is_multiple_of(BLOCK) => {
                if let Some(block) = Arc::get_mut(block) {
                    block.push(entry.clone());
                } else {
                    let mut copy = Vec::with_capacity(BLOCK as usize);
                    copy.extend_from_slice(block);
                    copy.push(entry.clone());
                    *block = Arc::new(copy);
                }
            }
            _ => {
                let mut block = Vec::with_capacity(BLOCK as usize);
                block.push(entry.clone());
                blocks.push(Arc::new(block));
            }
        }
        self.len += 1;
        self.bytes += entry_bytes(entry);
        self.charge = charge;
        Ok(())
    }

    /// Take removed entries out of the totals.
    fn forget(&mut self, blocks: &[Block]) -> Result<(), LogError> {
        for entry in blocks.iter().flat_map(|block| block.iter()) {
            self.len -= 1;
            self.bytes -= entry_bytes(entry);
            self.charge = self.charge.sub(Charge::entry(entry)?)?;
        }
        Ok(())
    }
}

fn entry_bytes(entry: &Entry) -> usize {
    entry.compute_size() as usize + ENTRY_BYTES
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(index: u64, term: u64) -> Entry {
        Entry {
            index,
            term,
            data: vec![index as u8; index as usize % 5].into(),
            ..Default::default()
        }
    }

    fn entries(indices: std::ops::Range<u64>, term: u64) -> Vec<Entry> {
        indices.map(|index| entry(index, term)).collect()
    }

    /// The log must equal one built at once from the same entries, and its
    /// kept totals must equal the sums over them.
    fn check(log: &EntryLog, expected: &[Entry]) {
        let mut fresh = EntryLog::default();
        fresh.append(expected).unwrap();
        assert_eq!(log, &fresh);
        assert_eq!(log.len(), expected.len());
        assert_eq!(log.is_empty(), expected.is_empty());
        assert_eq!(log.first(), expected.first());
        assert_eq!(log.last(), expected.last());
        assert_eq!(log.bytes(), expected.iter().map(entry_bytes).sum::<usize>());
        let charge = expected.iter().fold(Charge::default(), |sum, entry| {
            sum.add(Charge::entry(entry).unwrap()).unwrap()
        });
        assert_eq!(log.charge(), charge);
        let retained: Vec<_> = log.range(0, u64::MAX).cloned().collect();
        assert_eq!(retained, expected);
        for index in 0..100 {
            let found = expected.iter().find(|entry| entry.index == index);
            assert_eq!(log.get(&index), found, "{index}");
        }
    }

    #[test]
    fn every_split_of_a_log_keeps_its_entries_and_totals() {
        for first in [1, 2, 15, 16, 17, 31] {
            let all = entries(first..first + 40, 3);
            for split in 0..=all.len() {
                let index = first + split as u64;
                let mut log = EntryLog::default();
                log.append(&all[..split]).unwrap();
                log.append(&all[split..]).unwrap();
                check(&log, &all);

                let mut tail = log.clone();
                tail.compact(index).unwrap();
                check(&tail, &all[split..]);

                let mut head = log.clone();
                head.truncate(index).unwrap();
                check(&head, &all[..split]);

                // A shorter newer suffix replaces everything after its start.
                let suffix = entries(index..index + 2, 4);
                let mut replaced = log.clone();
                replaced.append(&suffix).unwrap();
                check(&replaced, &[&all[..split], &suffix].concat());

                for high in index..first + 42 {
                    let range: Vec<_> = log.range(index, high).cloned().collect();
                    let end = all.len().min((high - first) as usize);
                    assert_eq!(range, &all[split..end]);
                }
                check(&log, &all);
            }
        }
    }

    #[test]
    fn a_view_keeps_its_entries_and_shares_whole_blocks_with_later_ones() {
        let mut log = EntryLog::default();
        log.append(&entries(2..40, 1)).unwrap();
        let view = log.clone();
        log.append(&entries(40..41, 1)).unwrap();
        check(&view, &entries(2..40, 1));
        check(&log, &entries(2..41, 1));
        for index in 2..32 {
            assert!(std::ptr::eq(
                view.get(&index).unwrap(),
                log.get(&index).unwrap()
            ));
        }
        assert!(!std::ptr::eq(view.get(&39).unwrap(), log.get(&39).unwrap()));
    }

    #[test]
    fn a_gap_or_an_older_term_is_refused() {
        let mut log = EntryLog::default();
        log.append(&entries(2..5, 3)).unwrap();
        for refused in [entry(6, 3), entry(5, 2), entry(u64::MAX, 3)] {
            assert!(matches!(
                log.clone().append(&[refused]),
                Err(LogError::Corrupt(_))
            ));
        }
        // Replacing the suffix is subject to the term of what stays before it.
        assert!(log.clone().append(&[entry(4, 2)]).is_err());
        log.append(&[entry(4, 4), entry(5, 4)]).unwrap();
        assert_eq!(log.last(), Some(&entry(5, 4)));
        check(&log, &[entries(2..4, 3), entries(4..6, 4)].concat());
    }
}
