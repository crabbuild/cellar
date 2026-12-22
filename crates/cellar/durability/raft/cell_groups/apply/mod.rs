// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Worker-owned physical preparation; only the Raft owner can publish its result.

mod deferred;
pub(super) mod images;
mod prefetch;
mod recovery;
pub(crate) use deferred::DeferredApply;
pub(crate) use prefetch::{ApplyPreparation, PrefetchedApply};
mod summary;
mod transition;
pub use images::CellGroupApplyImages;
pub(crate) use summary::read as effect_summary;

use super::*;
use crate::application::consensus::group_protocol::GroupEntryLimits;
use crate::raft::{
    cache::GroupLog,
    completion::{entry_digest, entry_position},
    execution::{storage, ExecutionError},
};
use cellar_logic::cell_group::GroupHistory;
use std::sync::{Arc, Mutex};

/// Phase observations never supply an image seal or a publication proof.
#[derive(Clone, Copy, Default)]
pub(super) struct ApplyObservations<'a>(Option<&'a Arc<crate::raft::performance::Registry>>);

impl ApplyObservations<'_> {
    fn measure<T>(
        self,
        operation: crate::raft::performance::Operation,
        work: impl FnOnce() -> Result<T, ExecutionError>,
    ) -> Result<T, ExecutionError> {
        let timer = self.0.map(|registry| registry.timer(operation));
        let result = work();
        if let Some(timer) = timer {
            timer.finish(result.is_ok());
        }
        result
    }
}

pub(super) struct Storage {
    pub(super) tree: ManifestTree,
    pub(super) pages: ManifestPageStore,
    pub(super) images: CellGroupApplyImages,
    limits: GroupEntryLimits,
    max_effect_rows: u32,
    // Only the host's recovered, group-exclusive page directory enables this.
    collect_pages: bool,
    // Within `live`: image and page syncs are deferred to the stores' barriers.
    deferred: bool,
}

impl Storage {
    pub(in crate::raft::cell_groups) fn new(
        route: cellar_logic::cell_group::GroupRoute,
        pages: ManifestPageStore,
        images: CellGroupApplyImages,
        manifest_limits: ManifestLimits,
        limits: GroupEntryLimits,
        max_effect_rows: u32,
    ) -> Result<Self, ExecutionError> {
        limits.validate().map_err(storage)?;
        images.validate()?;
        if !(1..=1_000_000).contains(&max_effect_rows) {
            return Err(ExecutionError::Invalid("apply effect summary limit"));
        }
        let tree = ManifestTree::new(route, manifest_limits).map_err(storage)?;
        Ok(Self {
            tree,
            pages,
            images,
            limits,
            max_effect_rows,
            collect_pages: false,
            deferred: false,
        })
    }

    /// Live committed apply defers its image and page syncs. Every root it
    /// returns must pass through `owing` before the owner may persist it.
    fn live<T>(
        &mut self,
        prepare: impl FnOnce(&mut Self) -> Result<T, ExecutionError>,
    ) -> Result<T, ExecutionError> {
        let pages = self.pages.defer_barriers(true);
        let deferred = std::mem::replace(&mut self.deferred, true);
        let result = prepare(self);
        self.deferred = deferred;
        self.pages.defer_barriers(pages);
        result
    }

    /// Replay owns private roots until the exact cut has been checked. As
    /// on live apply, bind every outstanding image and page sync to the result.
    pub(super) fn replay_entry(
        &mut self,
        prepare: impl FnOnce(&mut Self) -> Result<PreparedGroupManifest, ExecutionError>,
    ) -> Result<PreparedGroupManifest, ExecutionError> {
        let root = self.live(prepare)?;
        self.owing(root)
    }

    /// Bind the syncs deferred so far, which include every file `root`
    /// references, to the root's engine publication.
    fn owing(
        &self,
        mut root: PreparedGroupManifest,
    ) -> Result<PreparedGroupManifest, ExecutionError> {
        root.barriers = super::root::RootBarriers::new(
            self.pages.barrier().map_err(storage)?,
            self.images.barrier()?,
        );
        Ok(root)
    }
}

/// Owns the already opened manifest directory and shared physical image stores.
/// Construction performs no I/O. Opening/recovering the stores belongs on the
/// owning execution domain; transfer the same page owner used for startup.
#[derive(Clone)]
pub struct CellGroupApplier {
    pub(super) group: GroupLog<GroupHistory>,
    pub(super) storage: Arc<Mutex<Storage>>,
}

impl CellGroupApplier {
    pub fn new(
        group: GroupLog<GroupHistory>,
        pages: ManifestPageStore,
        images: CellGroupApplyImages,
        manifest_limits: ManifestLimits,
        limits: GroupEntryLimits,
        max_effect_rows: u32,
    ) -> Result<Self, ExecutionError> {
        limits.validate().map_err(storage)?;
        images.validate()?;
        if !(1..=1_000_000).contains(&max_effect_rows) {
            return Err(ExecutionError::Invalid("apply effect summary limit"));
        }
        let marker = group
            .group_manifest()
            .map_err(storage)?
            .ok_or(ExecutionError::Invalid("group manifest missing"))?;
        let state = Storage::new(
            marker.route().clone(),
            pages,
            images,
            manifest_limits,
            limits,
            max_effect_rows,
        )?;
        Ok(Self {
            group,
            storage: Arc::new(Mutex::new(state)),
        })
    }

    /// Capture on the blocking domain: only the exact retained snapshot from
    /// this applier's engine and page owner may become a network source.
    pub(crate) fn capture_checkpoint(
        &self,
        pool: &CellGroupCheckpointPool,
        snapshot: &::raft::prelude::Snapshot,
    ) -> Result<CellGroupCheckpoint, CellGroupCheckpointError> {
        let root = {
            let storage = self
                .storage
                .lock()
                .map_err(|_| CellGroupCheckpointError::Invalid("source page owner"))?;
            PreparedGroupManifest::checkpoint_from_store(&self.group, &storage.pages)?
        };
        let source = pool.capture_root(&self.group, &root, true)?;
        if source.snapshot()? != *snapshot {
            return Err(CellGroupCheckpointError::Invalid(
                "retained snapshot changed",
            ));
        }
        Ok(source)
    }

    /// Advisory metadata from the already published in-memory marker. No page
    /// or cell database is opened, and no serving authority is granted.
    pub(crate) fn effect_hint(
        &self,
    ) -> Result<(cellar_logic::consensus::LogIndex, Option<u64>), ExecutionError> {
        let cache = self.group.read().map_err(storage)?;
        let marker = cache
            .serving_manifest()
            .ok_or(ExecutionError::Invalid("effect group manifest missing"))?;
        Ok((
            marker.position().index,
            marker.root().next_due_unix_millis(),
        ))
    }

    pub fn history(&self) -> GroupHistory {
        self.group.identity().scope
    }

    pub(crate) fn belongs_to_engine(&self, engine: &Arc<()>) -> bool {
        Arc::ptr_eq(&self.group.owner, engine)
    }

    pub(crate) fn check_startup(&self, root: &PreparedGroupManifest) -> Result<(), ExecutionError> {
        let owner = self.storage.try_lock().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => ExecutionError::Busy,
            std::sync::TryLockError::Poisoned(_) => {
                ExecutionError::Invalid("poisoned registration applier")
            }
        })?;
        if !self.belongs_to_engine(&root.engine_owner)
            || self.history() != root.marker().route().history
            || !Arc::ptr_eq(&owner.pages.owner, &root.page_owner)
            || self.group.group_manifest().map_err(storage)?.as_ref() != Some(root.marker())
        {
            return Err(ExecutionError::Invalid(
                "registration selected root/page owner",
            ));
        }
        root.require_checkpoint(&self.group).map_err(storage)?;
        Ok(())
    }

    pub(crate) fn reservation_bytes(&self, work: &CellGroupApply) -> Result<usize, ExecutionError> {
        self.check(work)?;
        let owner = self.storage.try_lock().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => ExecutionError::Busy,
            std::sync::TryLockError::Poisoned(_) => {
                ExecutionError::Invalid("poisoned group applier")
            }
        })?;
        let image_bound =
            owner
                .images
                .entry_memory_bound(&work.entry, work.base.marker().route(), owner.limits);
        work.base
            .reserved_bytes()
            .checked_add(work.entry.data.len())
            .and_then(|n| n.checked_add(image_bound))
            .and_then(|n| n.checked_add(super::page_store::DIRECTORY_BATCH_BYTES))
            .and_then(|n| {
                n.checked_add(if owner.collect_pages {
                    super::page_store::LIVE_COLLECTION_BYTES
                } else {
                    0
                })
            })
            .and_then(|n| n.checked_add(4096))
            .ok_or(ExecutionError::Invalid("apply reservation overflow"))
    }

    fn check(&self, work: &CellGroupApply) -> Result<(), ExecutionError> {
        if !Arc::ptr_eq(&self.group.owner, &work.base.engine_owner)
            || work.base.marker().route().history != self.history()
            || work.ticket.position() != entry_position(&work.entry)
            || !matches!(
                work.entry.get_entry_type(),
                ::raft::prelude::EntryType::EntryNormal
                    | ::raft::prelude::EntryType::EntryConfChangeV2
            )
        {
            return Err(ExecutionError::Invalid("group apply identity/entry"));
        }
        let cache = self.group.read().map_err(storage)?;
        if cache.serving_manifest() != Some(work.base.marker())
            || !work.ticket.covers_committed_entry(&self.group, &cache)
            || cache.entries.get(&work.entry.index) != Some(&work.entry)
            || !cache.membership.permits_group(self.group.identity())
        {
            return Err(ExecutionError::Invalid("group apply committed base"));
        }
        drop(cache);
        if work.ticket.entry_digest() != entry_digest(&work.entry).map_err(storage)? {
            return Err(ExecutionError::Invalid("group apply entry digest"));
        }
        Ok(())
    }

    /// Called only by the shared blocking SQL worker. The try-lock detects an
    /// invalid concurrent owner instead of blocking one worker behind another.
    fn prepare_single(
        &self,
        work: &CellGroupApply,
        performance: &Arc<crate::raft::performance::Registry>,
    ) -> Result<PreparedGroupManifest, ExecutionError> {
        self.check(work)?;
        let preparation = work.ticket.prepared_image.as_ref();
        if preparation.is_some_and(|image| {
            !image.accepts(
                &self.group.owner,
                self.history(),
                work.ticket.position().term,
                &work.entry.data,
            )
        }) {
            return Err(ExecutionError::Invalid(
                "committed preparation input/owner binding",
            ));
        }
        let prepared_image = preparation.map(Arc::as_ref);
        let mut owner = self.storage.try_lock().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => ExecutionError::Busy,
            std::sync::TryLockError::Poisoned(_) => {
                ExecutionError::Invalid("poisoned group applier")
            }
        })?;
        let next = if work.entry.get_entry_type() == ::raft::prelude::EntryType::EntryConfChangeV2 {
            let cache = self.group.read().map_err(storage)?;
            owner.live(|owner| {
                owner.prepare_entry_with_image(
                    &work.base,
                    &work.entry,
                    Some((&cache.conf_state, &cache.membership)),
                    false,
                    prepared_image,
                    ApplyObservations(Some(performance)),
                )
            })?
        } else {
            owner.live(|owner| {
                owner.prepare_entry_with_image(
                    &work.base,
                    &work.entry,
                    None,
                    false,
                    prepared_image,
                    ApplyObservations(Some(performance)),
                )
            })?
        };
        let next = owner.owing(next)?;
        self.check(work)?;
        Ok(next)
    }
}
