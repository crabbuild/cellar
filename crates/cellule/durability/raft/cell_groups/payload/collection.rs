// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bounded ownership inventory and CAS retirement. Deletion never relies on
//! the possibly stale ownership state observed during listing.

use super::{
    ownership::{reclaims_archive_root, MAX_CONTROL_BYTES},
    *,
};
use futures_util::stream::BoxStream;
use object_store::ObjectMeta;
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug)]
pub struct CellGroupPayloadCollectionLimits {
    /// Maximum ownership records processed in one turn. `collect` requires
    /// the full inventory to fit; a continued scan may span multiple turns.
    pub max_scan_objects: usize,
    /// Maximum allocations processed for retirement or deletion, including an
    /// allocation whose initial reclamation finds no payload bytes.
    pub max_delete_objects: usize,
}

impl Default for CellGroupPayloadCollectionLimits {
    fn default() -> Self {
        Self {
            max_scan_objects: 256,
            max_delete_objects: 64,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CellGroupPayloadCollectionReport {
    pub scanned_objects: usize,
    pub protected_objects: usize,
    pub deleted_objects: usize,
    pub deleted_bytes: u64,
}

/// One registry's exact retirement authority. An unselected old pin cannot
/// become selected again, and allocations above this revision are excluded.
pub(in crate::raft::cell_groups) struct PayloadArchiveCollectionMark {
    pub scope: [u8; 32],
    pub revision: u64,
    pub pending: BTreeSet<u64>,
    pub protected: BTreeSet<(u64, [u8; 32])>,
}

impl PayloadArchiveCollectionMark {
    fn reclaims(&self, root: &PayloadRootOwner) -> bool {
        reclaims_archive_root(
            root,
            self.scope,
            self.revision,
            &self.pending,
            &self.protected,
        )
    }
}

/// A payload namespace inventory and its bounded candidate buffers. While it
/// is paused, the scan retains its memory charge and releases its I/O slot.
#[must_use]
pub struct CellGroupPayloadCollectionScan {
    store: CellGroupPayloadStore,
    limits: CellGroupPayloadCollectionLimits,
    archive: Option<PayloadArchiveCollectionMark>,
    objects: BoxStream<'static, object_store::Result<ObjectMeta>>,
    next_object: Option<ObjectMeta>,
    retire_roots: Vec<CellGroupPayloadReference>,
    candidates: Vec<(CellGroupPayloadReference, bool)>,
    report: CellGroupPayloadCollectionReport,
    retained: Option<RetainedBytes>,
    inventory_bytes: usize,
}

/// The collector returns its continuation until it reaches the list end.
#[must_use]
pub enum CellGroupPayloadCollectionProgress {
    Pending(Box<CellGroupPayloadCollectionScan>),
    Complete(CellGroupPayloadCollectionReport),
}

impl CellGroupPayloadStore {
    async fn payload_size(&self, reference: &CellGroupPayloadReference) -> Result<Option<u64>> {
        match self.store.head(&self.path(reference)).await {
            Ok(object) => Ok(Some(object.size)),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    /// A confirmed pin in the scan requires the exact payload unless a newer
    /// observation proves the allocation was retired before the read.
    pub(super) async fn verify_collection_pin(
        &self,
        reference: &CellGroupPayloadReference,
        deadline: u64,
    ) -> Result<()> {
        if reference.length > self.pool.limits.max_payload_bytes as u64 {
            return Err(CellGroupPayloadError::Invalid("collector payload limit"));
        }
        if self.read(reference, deadline).await?.is_none() {
            let (current, _) = self.load_ownership(reference).await?;
            if !current.retired {
                return Err(CellGroupPayloadError::Missing);
            }
        }
        Ok(())
    }

    /// Bounded collection against persistent upload, root and reader pins.
    /// The complete inventory must fit before this call can retire anything.
    pub async fn collect(
        &self,
        limits: CellGroupPayloadCollectionLimits,
        timeout: Duration,
    ) -> Result<CellGroupPayloadCollectionReport> {
        self.collect_counting_retirements(limits, timeout)
            .await
            .map(|(report, _)| report)
    }

    pub(in crate::raft::cell_groups) async fn collect_counting_retirements(
        &self,
        limits: CellGroupPayloadCollectionLimits,
        timeout: Duration,
    ) -> Result<(CellGroupPayloadCollectionReport, usize)> {
        let (progress, retired) = self
            .begin_collection(limits)?
            .scan_counting_retirements(timeout)
            .await?;
        match progress {
            CellGroupPayloadCollectionProgress::Complete(report) => Ok((report, retired)),
            CellGroupPayloadCollectionProgress::Pending(_) => {
                Err(CellGroupPayloadError::Overloaded)
            }
        }
    }

    /// Start a resumable inventory of this namespace. Each turn has its own
    /// bounded timeout and no retirement starts before the listing ends.
    pub fn begin_collection(
        &self,
        limits: CellGroupPayloadCollectionLimits,
    ) -> Result<Box<CellGroupPayloadCollectionScan>> {
        self.begin_marked_collection(limits, None)
    }

    pub(in crate::raft::cell_groups) fn begin_marked_collection(
        &self,
        limits: CellGroupPayloadCollectionLimits,
        archive: Option<PayloadArchiveCollectionMark>,
    ) -> Result<Box<CellGroupPayloadCollectionScan>> {
        if !(1..=65_536).contains(&limits.max_scan_objects)
            || limits.max_delete_objects > limits.max_scan_objects
        {
            return Err(CellGroupPayloadError::Invalid("payload collection limits"));
        }
        let inventory_bytes = MAX_CONTROL_BYTES * 4 + limits.max_scan_objects * 512;
        let retained = self
            .pool
            .acquire(inventory_bytes)
            .ok_or(CellGroupPayloadError::Overloaded)?
            .retain_all();
        let prefix = self.prefix.child("ownership");
        Ok(Box::new(CellGroupPayloadCollectionScan {
            store: self.clone(),
            limits,
            archive,
            objects: self.store.list(Some(&prefix)),
            next_object: None,
            retire_roots: Vec::new(),
            candidates: Vec::new(),
            report: CellGroupPayloadCollectionReport::default(),
            retained: Some(retained),
            inventory_bytes,
        }))
    }

    /// Return whether this candidate consumes a retirement slot. A completed
    /// tombstone that has lost its late PUT body uses no slot.
    async fn retire_candidate(
        &self,
        reference: &CellGroupPayloadReference,
        collected: bool,
        archive: Option<&PayloadArchiveCollectionMark>,
        report: &mut CellGroupPayloadCollectionReport,
    ) -> Result<bool> {
        if collected && self.payload_size(reference).await?.is_none() {
            return Ok(false);
        }
        self.change_ownership(reference, |state| {
            let before = state.roots.len();
            if let Some(archive) = archive {
                state.roots.retain(|root| !archive.reclaims(root));
            }
            let unpinned = before != state.roots.len();
            if state.upload || !state.roots.is_empty() || !state.readers.is_empty() {
                return Ok(unpinned);
            }
            let changed = !state.retired || unpinned;
            state.retired = true;
            Ok(changed)
        })
        .await?;
        let (state, _) = self.load_ownership(reference).await?;
        if !state.retired {
            report.protected_objects += 1;
            return Ok(true);
        }
        let bytes = self.payload_size(reference).await?;
        match self.store.delete(&self.path(reference)).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => (),
            Err(error) => return Err(error.into()),
        }
        self.change_ownership(reference, |state| {
            if !state.retired {
                return Err(CellGroupPayloadError::Conflict);
            }
            let changed = !state.collected;
            state.collected = true;
            Ok(changed)
        })
        .await?;
        if let Some(bytes) = bytes {
            report.deleted_objects += 1;
            report.deleted_bytes = report
                .deleted_bytes
                .checked_add(bytes)
                .ok_or(CellGroupPayloadError::Overloaded)?;
        }
        Ok(true)
    }
}

impl CellGroupPayloadCollectionScan {
    /// Advance the opaque listing. Errors discard the inventory, and a fresh
    /// scan can reconcile any retirement entered during the final turn.
    pub async fn scan_next(
        self: Box<Self>,
        timeout: Duration,
    ) -> Result<CellGroupPayloadCollectionProgress> {
        self.scan_counting_retirements(timeout)
            .await
            .map(|(progress, _)| progress)
    }

    async fn scan_counting_retirements(
        mut self: Box<Self>,
        timeout: Duration,
    ) -> Result<(CellGroupPayloadCollectionProgress, usize)> {
        let deadline = self.store.deadline(timeout)?;
        let mut permit = self
            .retained
            .take()
            .ok_or(CellGroupPayloadError::Conflict)?
            .try_resume()
            .map_err(|_| CellGroupPayloadError::Overloaded)?;
        let workspace = CellGroupPayloadPool::workspace(self.store.pool.limits.max_payload_bytes)?
            .checked_add(self.limits.max_scan_objects * 512)
            .ok_or(CellGroupPayloadError::Overloaded)?;
        if !permit.grow_at_least(workspace) {
            return Err(CellGroupPayloadError::Overloaded);
        }
        crate::asyncrt::timeout_at(deadline, async move {
            if !self.scan_window(deadline).await? {
                self.retained = Some(
                    permit
                        .retain_bytes(self.inventory_bytes)
                        .ok_or(CellGroupPayloadError::Overloaded)?,
                );
                return Ok((CellGroupPayloadCollectionProgress::Pending(self), 0));
            }
            let _permit = permit;
            if let Some(archive) = &self.archive {
                for reference in self.retire_roots {
                    self.store
                        .change_ownership(&reference, |state| {
                            let before = state.roots.len();
                            state.roots.retain(|root| !archive.reclaims(root));
                            Ok(before != state.roots.len())
                        })
                        .await?;
                }
            }
            let mut processed = 0;
            for (reference, collected) in self.candidates {
                if self
                    .store
                    .retire_candidate(
                        &reference,
                        collected,
                        self.archive.as_ref(),
                        &mut self.report,
                    )
                    .await?
                {
                    processed += 1;
                }
            }
            Ok((
                CellGroupPayloadCollectionProgress::Complete(self.report),
                processed,
            ))
        })
        .await
        .map_err(|_| CellGroupPayloadError::DeadlineExceeded)?
    }

    async fn scan_window(&mut self, deadline: u64) -> Result<bool> {
        for _ in 0..self.limits.max_scan_objects {
            let object = match self.next_object.take() {
                Some(object) => Some(object),
                None => self.objects.try_next().await?,
            };
            let Some(object) = object else {
                return Ok(true);
            };
            self.scan_object(object, deadline).await?;
        }
        self.next_object = self.objects.try_next().await?;
        Ok(self.next_object.is_none())
    }

    async fn scan_object(&mut self, object: ObjectMeta, deadline: u64) -> Result<()> {
        self.report.scanned_objects = self
            .report
            .scanned_objects
            .checked_add(1)
            .ok_or(CellGroupPayloadError::Overloaded)?;
        if object.size > MAX_CONTROL_BYTES as u64 {
            return Err(CellGroupPayloadError::Invalid("ownership object length"));
        }
        let (observed, _) = self.store.load_ownership_at(&object.location).await?;
        let mut protected = observed.upload || !observed.readers.is_empty();
        let mut confirmed = false;
        let mut can_unpin = false;
        for root in &observed.roots {
            if self
                .archive
                .as_ref()
                .is_some_and(|archive| archive.reclaims(root))
            {
                can_unpin = true;
            } else {
                protected = true;
                confirmed |= root.confirmed;
            }
        }
        if confirmed {
            self.store
                .verify_collection_pin(&observed.reference, deadline)
                .await?;
        }
        if protected {
            self.report.protected_objects += 1;
        } else if self.candidates.len() < self.limits.max_delete_objects
            && (!observed.collected
                || self
                    .store
                    .payload_size(&observed.reference)
                    .await?
                    .is_some())
        {
            self.candidates
                .push((observed.reference, observed.collected));
            return Ok(());
        }
        if can_unpin && self.retire_roots.len() < self.limits.max_scan_objects {
            self.retire_roots.push(observed.reference);
        }
        Ok(())
    }
}
