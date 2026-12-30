// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Physical container release; logical page removal alone earns no quota credit.

use super::*;
use crate::raft::cache::GroupLog;
use cellule_logic::cell_group::GroupHistory;
use std::ops::Bound::{Excluded, Unbounded};

const LIVE_SCAN_PAGES: usize = 256;
pub(super) const LIVE_UNLINKS: usize = 8;
pub(crate) const LIVE_COLLECTION_BYTES: usize = 2 * DIRECTORY_BATCH_BYTES + MAX_PAGE_BYTES;

// Only a bounded container reference and offset survive a maintenance turn.
// Its existing inventory marks record any pins acquired between scan steps.
pub(super) struct Scan {
    source: Arc<Pack>,
    next: usize,
}

impl ManifestPageStore {
    /// Inspect at most `scan_limit` physical page records and relocate at most 96
    /// live records in total. A copy must fit alongside its
    /// source in the existing quotas. Live leases retain their logical identity.
    /// Only completed copy/unlink/directory barriers release physical credit.
    pub fn reclaim(&mut self, scan_limit: usize) -> Result<ManifestReclaimReport, ManifestError> {
        self.reclaim_with_limits(scan_limit, scan_limit, MAX_BATCH_PAGES)
    }

    pub(crate) fn reclaim_with_limits(
        &mut self,
        scan_limit: usize,
        file_limit: usize,
        max_compaction_pages: usize,
    ) -> Result<ManifestReclaimReport, ManifestError> {
        self.require_live()?;
        if !(1..=4096).contains(&scan_limit)
            || !(1..=4096).contains(&file_limit)
            || max_compaction_pages > MAX_BATCH_PAGES
            || self.directory_batch.is_some()
        {
            return Err(ManifestError::Limit);
        }
        self.retention.can_reclaim()?;
        // Relocation and unlink reason only about packs whose barriers completed.
        self.barriers.settle_all()?;
        self.reclaim_packs(scan_limit, file_limit, max_compaction_pages)
    }

    /// The caller owns a recovered, group-exclusive page store and serializes
    /// collection with preparation and pin acquisition. Run ahead of quota
    /// pressure so a replacement pack can fit alongside its source.
    pub(in crate::raft::cell_groups) fn reclaim_live(
        &mut self,
        group: &GroupLog<GroupHistory>,
    ) -> Result<ManifestReclaimReport, ManifestError> {
        self.require_live()?;
        if self.usage.pages < self.max_pages.div_ceil(2)
            && self.usage.bytes < self.max_bytes.div_ceil(2)
        {
            return Ok(ManifestReclaimReport::default());
        }
        if self.directory_batch.is_some() {
            return Ok(ManifestReclaimReport::default());
        }
        let marker = group
            .group_manifest()
            .map_err(|_| ManifestError::Quarantined)?
            .ok_or(ManifestError::Invalid(
                "live collection without selected root",
            ))?;
        match self.retention.require_selected(group, &marker) {
            Ok(()) => (),
            // An engine publication can move the marker between these reads.
            Err(ManifestError::Conflict) => return Ok(ManifestReclaimReport::default()),
            Err(error) => return Err(error),
        }
        // A subsequent engine publication can only select an already pinned
        // closure. With the store exclusively borrowed, no new unpinned page
        // can become reachable while this turn scans, relocates or unlinks.
        self.reclaim_packs(LIVE_SCAN_PAGES, LIVE_UNLINKS, MAX_BATCH_PAGES)
    }

    fn reclaim_packs(
        &mut self,
        scan_limit: usize,
        file_limit: usize,
        max_compaction_pages: usize,
    ) -> Result<ManifestReclaimReport, ManifestError> {
        let mut report = ManifestReclaimReport::default();
        let mut removed_pages = 0;
        let mut removed_bytes = 0;
        while report.files < file_limit {
            let Some((_, discarded)) = self.discarded.pop_first() else {
                break;
            };
            self.quarantined = true;
            self.filesystem.remove_file(&discarded.path)?;
            removed_pages += discarded.pages;
            removed_bytes += discarded.bytes;
            report.pages += discarded.pages;
            report.files += 1;
            report.bytes += discarded.bytes;
        }
        while report.scanned < scan_limit && report.files < file_limit {
            let mut scan = match self.collection_scan.take() {
                Some(scan) => scan,
                None => {
                    let start = self.collection_cursor.map_or(Unbounded, Excluded);
                    let Some(source) = self
                        .packs
                        .range((start, Unbounded))
                        .next()
                        .map(|(_, pack)| pack.clone())
                    else {
                        self.collection_cursor = None;
                        break;
                    };
                    Scan { source, next: 0 }
                }
            };
            let source = scan.source.clone();
            // Leave owed packs to their ordinary root flush. A busy group can
            // still collect older packs on each apply without forcing a sync.
            if source.owed.load(Ordering::Acquire) {
                self.collection_cursor = Some(source.id);
                report.scanned += 1;
                continue;
            }
            while scan.next < source.records.len() && report.scanned < scan_limit {
                let record = source.records[scan.next];
                if let Some(entry) = self
                    .inventory
                    .get(&record.key)
                    .filter(|entry| Arc::ptr_eq(&entry.pack, &source))
                {
                    entry
                        .marked
                        .store(Arc::strong_count(&entry.lease) > 1, Ordering::Release);
                }
                scan.next += 1;
                report.scanned += 1;
            }
            if scan.next != source.records.len() {
                self.collection_scan = Some(scan);
                break;
            }
            let id = source.id;
            self.collection_cursor = Some(id);
            // The complete small record index is already resident. Filesystem
            // reads have a shared record budget and use one page buffer.
            let live: Vec<_> = source
                .records
                .iter()
                .copied()
                .filter(|record| {
                    self.inventory.get(&record.key).is_some_and(|entry| {
                        Arc::ptr_eq(&entry.pack, &source) && entry.marked.load(Ordering::Acquire)
                    })
                })
                .collect();
            if live.len() == source.records.len() {
                continue;
            }
            let mut copied_pages = 0;
            let mut copied_bytes = 0;
            if !live.is_empty() {
                if live.len() > max_compaction_pages.saturating_sub(report.relocated_pages) {
                    continue;
                }
                let records = relocated(&live);
                let end = records.last().unwrap().end();
                let target_id = pack::identity(&records, end);
                let target = if let Some(existing) = self.packs.get(&target_id).cloned() {
                    if existing.owed.load(Ordering::Acquire) {
                        continue;
                    }
                    // An interrupted prior compaction can leave an identical
                    // completed destination. Validate its actual selected bytes
                    // and complete fresh owner barriers before releasing source.
                    if existing.records.as_ref() != records.as_slice() {
                        return Err(ManifestError::Invalid("page pack identity collision"));
                    }
                    for record in &records {
                        self.read_pack(&existing, *record)?;
                    }
                    self.quarantined = true;
                    self.filesystem.open(&existing.path)?.sync_all()?;
                    self.filesystem.sync_all(&self.directory)?;
                    existing.persisted.store(true, Ordering::Release);
                    existing
                } else {
                    let length = end + FOOTER_BYTES;
                    if self.capacity(records.len(), length).is_err() {
                        report.blocked_compactions += 1;
                        continue;
                    }
                    // Charge the copy before creating it; never borrow the old
                    // file's quota until its deletion barrier actually completes.
                    self.charge(records.len(), length, 1)?;
                    self.quarantined = true;
                    let path = self
                        .directory
                        .join(format!("{}.pending", hex::encode(records[0].key)));
                    let mut file = self.filesystem.create_new(&path)?;
                    file.write_all(pack::MAGIC)?;
                    for (old, new) in live.iter().zip(&records) {
                        let bytes = self.read_pack(&source, *old)?;
                        file.write_all(&new.header())?;
                        file.write_all(&bytes)?;
                        self.usage.written_pages += 1;
                    }
                    copied_pages = records.len();
                    copied_bytes = length;
                    let (opened, _) = self.finish_pack(Pending {
                        path,
                        file: Mutex::new(file),
                        records,
                        data_end: end,
                    })?;
                    self.filesystem.sync_all(&self.directory)?;
                    opened.persisted.store(true, Ordering::Release);
                    self.packs.insert(opened.id, opened.clone());
                    opened
                };
                for record in target.records.iter() {
                    let entry = self
                        .inventory
                        .get_mut(&record.key)
                        .ok_or(ManifestError::Invalid("missing relocated page"))?;
                    // Keep the original lease: existing roots/readers continue
                    // to protect exactly this logical page after relocation.
                    entry.pack = target.clone();
                    entry.record = *record;
                }
                report.compactions += 1;
                report.relocated_pages += live.len();
            }
            self.quarantined = true;
            self.filesystem.remove_file(&source.path)?;
            for record in source.records.iter() {
                if self
                    .inventory
                    .get(&record.key)
                    .is_some_and(|entry| Arc::ptr_eq(&entry.pack, &source))
                {
                    self.inventory.remove(&record.key);
                }
            }
            self.packs.remove(&id);
            // Stage only metadata removal. Every old allocation stays charged
            // until the shared final directory barrier, including on unwind.
            removed_pages += source.records.len();
            removed_bytes += source.length;
            report.pages += source.records.len() - copied_pages;
            report.files += 1;
            report.bytes += source.length - copied_bytes;
        }
        if report.files != 0 {
            self.filesystem.sync_all(&self.directory)?;
            self.usage.pages -= removed_pages;
            self.usage.files -= report.files;
            self.usage.bytes -= removed_bytes;
            self.quarantined = false;
        }
        Ok(report)
    }
}

fn relocated(live: &[Record]) -> Vec<Record> {
    let mut end = HEADER_BYTES;
    live.iter()
        .map(|record| {
            let next = Record {
                offset: end,
                ..*record
            };
            end = next.end();
            next
        })
        .collect()
}
