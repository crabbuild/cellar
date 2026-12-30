// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Committed apply in memory, and the write that later makes it recoverable.
//!
//! A replica may serve a committed entry as soon as it has checked it against
//! the state the previous entry left. The log keeps that entry until a stored
//! root covers it, so the root's pages and images need no write of their own at
//! each commit. One write then covers every entry applied since the last one.

use super::super::pending::ImageSealer;
use super::*;
use crate::application::consensus::group_protocol::{CellGroupEntry, GroupCommand};
use cellule_logic::cell_group::{CellVersion, CommitWitness};
use raft::prelude::{Entry, EntryType};

/// Applies one group replica's ordinary committed entries without I/O.
pub(crate) struct DeferredApply {
    applier: CellGroupApplier,
    sealer: Arc<ImageSealer>,
    limits: GroupEntryLimits,
}

impl DeferredApply {
    /// `None` when this replica's images are complete files, which each entry
    /// must still prepare on a worker.
    pub(crate) fn new(applier: &CellGroupApplier) -> Result<Option<Self>, ExecutionError> {
        let storage = applier
            .storage
            .lock()
            .map_err(|_| ExecutionError::Invalid("poisoned group applier"))?;
        Ok(ImageSealer::new(
            &storage.images,
            storage.tree.route().schema_digest,
            storage.max_effect_rows,
        )
        .map(|sealer| Self {
            applier: applier.clone(),
            sealer,
            limits: storage.limits,
        }))
    }

    pub(crate) fn applier(&self) -> &CellGroupApplier {
        &self.applier
    }

    /// Advance `base` over the next committed entry in memory. `None` leaves
    /// the entry to complete apply, which also reports why it cannot apply.
    /// The owner supplies committed entries in order; nothing here proves that.
    pub(crate) fn advance(
        &self,
        base: &PreparedGroupManifest,
        entry: &Entry,
    ) -> Option<PreparedGroupManifest> {
        if entry.get_entry_type() != EntryType::EntryNormal {
            return None;
        }
        let position = entry_position(entry);
        if entry.data.is_empty() {
            return base.succeed_unchanged(position).ok();
        }
        let route = base.marker().route();
        let decoded = CellGroupEntry::decode(&entry.data, route, self.limits).ok()?;
        let GroupCommand::Mutation(mutation) = &decoded.command else {
            return None;
        };
        let (old, pin) = base.pin_cell(&mutation.cell.cell)?;
        mutation.check_base(&old.version).ok()?;
        let image = self
            .sealer
            .select((old, &pin), mutation, &entry.data)
            .ok()??;
        let leaf = CellManifestLeaf {
            enrollment: old.enrollment.clone(),
            version: CellVersion {
                history: mutation.cell.clone(),
                sequence: mutation.sequence,
                image: mutation.result.into(),
            },
            geometry: image.geometry(),
            last_mutation: position,
            witness: CommitWitness {
                group: route.history,
                position,
                proposal: decoded.binding.proposal,
            },
            effects: mutation.effects,
        };
        base.succeed(leaf, CellImagePin::Pending(image)).ok()
    }
}

impl CellGroupApplier {
    /// Write everything `root` selects only in memory, and return it with the
    /// syncs its engine selection still owes. Runs on a blocking owner while
    /// the group keeps committing: later roots share what this one stores.
    pub(crate) fn write(
        &self,
        root: PreparedGroupManifest,
    ) -> Result<PreparedGroupManifest, ExecutionError> {
        if !Arc::ptr_eq(&self.group.owner, &root.engine_owner)
            || root.marker().route().history != self.history()
        {
            return Err(ExecutionError::Invalid("root write identity"));
        }
        // Images belong to the node's shared store. Keep the group's page owner
        // free while they are written.
        let mut images = Vec::new();
        root.images.unsealed(&mut images);
        for image in images {
            image.seal()?;
        }
        let mut owner = self
            .storage
            .lock()
            .map_err(|_| ExecutionError::Invalid("poisoned group applier"))?;
        if !Arc::ptr_eq(&owner.pages.owner, &root.page_owner) {
            return Err(ExecutionError::Invalid("root write page owner"));
        }
        if owner.collect_pages {
            owner.pages.reclaim_live(&self.group).map_err(storage)?;
        }
        owner.live(|owner| {
            let Storage { tree, pages, .. } = owner;
            root.images.store(tree.route(), pages).map_err(storage)
        })?;
        owner.owing(root)
    }
}
