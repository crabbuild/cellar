// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::inventory::{object_name, root_name};
use super::*;

// An unwinding provider must also fail closed and wake waiting collectors.
struct RemovalGuard<'a>(Option<&'a Inner>);

impl Drop for RemovalGuard<'_> {
    fn drop(&mut self) {
        if let Some(inner) = self.0 {
            inner.quarantine();
            inner.idle.notify_all();
        }
    }
}

impl NodeExtentStore {
    /// Metadata-only hint. A reader's last root pin can make progress possible
    /// without another write. Idle, already marked inventories need no file scan.
    /// This grants neither collection authority nor a promise of deletion.
    pub fn needs_reclaim(&self) -> Result<bool, StoreError> {
        let state = self.inner.state()?;
        if state.quarantined {
            return Err(StoreError::Quarantined);
        }
        if !state.references_reconciled {
            return Err(StoreError::Unreconciled);
        }
        Ok(state.reclaim_scan_needed
            || state.roots.iter().any(|(root, entry)| {
                !entry.retained
                    && Arc::strong_count(&entry.token) == 1
                    && !state
                        .references
                        .values()
                        .any(|r| r.active && r.reference.root == *root)
            }))
    }

    /// Conservative temporary-memory admission for one collection turn. Marks
    /// include only objects present in this inventory, even when pinned receive
    /// roots also name objects that have not arrived yet. The host retains this
    /// admission through physical completion; this does not authorize collection.
    pub fn reclaim_working_bytes(&self, max_files: usize) -> Result<usize, StoreError> {
        if !(1..=4096).contains(&max_files) {
            return Err(StoreError::Limit);
        }

        // One encoded/decoded manifest, its persistent tree and unique IDs;
        // Root references and shared data handles; local marks; deletion lists and I/O.
        const _: () =
            assert!(std::mem::size_of::<(ExtentRootReference, Option<Arc<RootData>>)>() <= 64);
        MAX_MANIFEST_BYTES
            .checked_mul(16)
            .and_then(|n| n.checked_add(self.inner.limits.max_roots.checked_mul(64)?))
            .and_then(|n| {
                n.checked_add(
                    self.inner
                        .limits
                        .max_objects
                        .min(self.inner.limits.max_root_extents)
                        .checked_mul(128)?,
                )
            })
            .and_then(|n| n.checked_add(max_files.checked_mul(128)?))
            .and_then(|n| n.checked_add(65536))
            .ok_or(StoreError::Limit)
    }

    /// Retain an already sealed image without I/O or waiting for a physical
    /// mutation. The live exact-owner capability pins its root throughout GC;
    /// native control loops can therefore publish retention using metadata only.
    pub fn retain_image_reference(
        &self,
        key: [u8; 32],
        revision: u64,
        image: &SealedImageRoot,
    ) -> Result<(), StoreError> {
        if !self.owns_image(image) || key == [0; 32] || revision == 0 {
            return Err(StoreError::Layout);
        }
        let reference = image.reference();
        let mut state = self.inner.state()?;
        if state.quarantined {
            return Err(StoreError::Quarantined);
        }
        let root = state
            .roots
            .get(&reference.root)
            .ok_or(StoreError::Missing)?;
        if root.bytes != u64::from(reference.length)
            || !Arc::ptr_eq(&root.token, &image.view()._token)
        {
            return Err(StoreError::Integrity);
        }
        if let Some(before) = state.references.get(&key) {
            if revision < before.revision {
                return Ok(());
            }
            if revision == before.revision {
                return if before.reference == reference && before.active {
                    Ok(())
                } else {
                    Err(StoreError::Integrity)
                };
            }
        } else if state.references.len() >= self.inner.limits.max_references {
            return Err(StoreError::Limit);
        }
        state.references.insert(
            key,
            ReferenceEntry {
                revision,
                reference,
                active: true,
            },
        );
        Ok(())
    }

    /// The host supplies the complete authoritative marker/archive reference
    /// set. Validate every selected root before changing any retention flags.
    pub fn retain_only(&self, references: &[ExtentRootReference]) -> Result<(), StoreError> {
        let operation = self.begin()?;
        self.inner.state()?.reconciling = true;
        let result = (|| {
            if references.len() > self.inner.limits.max_roots {
                return Err(StoreError::Limit);
            }
            let mut selected = BTreeSet::new();
            for reference in references {
                self.load_root(*reference)?;
                selected.insert(reference.root);
            }
            let mut state = self.inner.state()?;
            for (root, entry) in &mut state.roots {
                entry.retained = selected.contains(root);
            }
            state.references_reconciled = true;
            state.reclaim_scan_needed = true;
            Ok(())
        })();
        if let Ok(mut state) = self.inner.state() {
            state.reconciling = false;
        }
        operation.finish()?;
        result
    }

    /// A live preview pin proves this root cannot be reclaimed. A transient
    /// root with no retained reference already satisfies retirement. Observe
    /// that fact under the metadata lock without queuing behind archive I/O.
    /// On serialized stores, a live pin also cannot be reclaimed concurrently,
    /// so clearing its `retained` flag waits only for reconciliation or
    /// same-root staging rather than blocking behind GC.
    pub fn retire_preview(&self, image: &SealedImageRoot) -> Result<(), StoreError> {
        if !self.owns_image(image) {
            return Err(StoreError::Integrity);
        }
        let reference = image.reference();
        {
            let mut state = self.inner.state()?;
            if self.inner.serialized {
                while state.reconciling || state.inflight_roots.contains(&reference.root) {
                    if state.quarantined {
                        return Err(StoreError::Quarantined);
                    }
                    state = self
                        .inner
                        .idle
                        .wait(state)
                        .map_err(|_| StoreError::Quarantined)?;
                }
            }
            if state.quarantined {
                return Err(StoreError::Quarantined);
            }
            let entry = state
                .roots
                .get_mut(&reference.root)
                .ok_or(StoreError::Missing)?;
            if entry.bytes != u64::from(reference.length)
                || !Arc::ptr_eq(&entry.token, &image.view()._token)
            {
                return Err(StoreError::Integrity);
            }
            if !entry.retained {
                return Ok(());
            }
            if self.inner.serialized {
                entry.retained = false;
                return Ok(());
            }
        }
        self.retire_root(reference)
    }

    pub fn retire_root(&self, reference: ExtentRootReference) -> Result<(), StoreError> {
        let operation = self.begin_publication()?;
        let result = (|| {
            let mut state = self.inner.state()?;
            while state.inflight_roots.contains(&reference.root) {
                if state.quarantined {
                    return Err(StoreError::Quarantined);
                }
                state = self
                    .inner
                    .idle
                    .wait(state)
                    .map_err(|_| StoreError::Quarantined)?;
            }
            let entry = state
                .roots
                .get_mut(&reference.root)
                .ok_or(StoreError::Missing)?;
            if entry.bytes != u64::from(reference.length) {
                return Err(StoreError::Integrity);
            }
            entry.retained = false;
            Ok(())
        })();
        operation.finish()?;
        result
    }

    /// Delete at most `limit` files. Remove retired, unpinned root metadata and
    /// sync its deletion before considering unreferenced objects. Closed roots
    /// remain in the reachability set; cache/view closure never frees disk.
    pub fn reclaim(&self, limit: usize) -> Result<usize, StoreError> {
        if limit == 0 {
            return Err(StoreError::Limit);
        }
        self.collect(limit, false)
    }

    /// Live collection only. Finish the observed generation without holding
    /// the publication lane. Later registrations remain charged and are
    /// excluded from deletion until their own barrier completes.
    pub fn reclaim_live(&self, limit: usize) -> Result<usize, StoreError> {
        if limit == 0 {
            return Err(StoreError::Limit);
        }
        if !self.inner.state()?.references_reconciled {
            return Err(StoreError::Unreconciled);
        }
        self.barrier()?.settle()?;
        self.collect(limit, true)
    }

    fn collect(&self, limit: usize, live: bool) -> Result<usize, StoreError> {
        let mut operation = Some(self.start(false, true)?);
        let result = self.reclaim_inner(limit, live, &mut operation);
        if let Some(owner) = operation {
            owner.finish()?;
        }
        result
    }

    // Once unlinked, names can be independently republished. A second
    // collector must wait until the directory barrier completes so it
    // cannot delete objects before their root deletion is durable.
    fn sync_removals(
        &self,
        live: bool,
        operation: &mut Option<Operation>,
    ) -> Result<(), StoreError> {
        let mut guard = RemovalGuard(Some(&self.inner));
        if live {
            operation.take().ok_or(StoreError::Layout)?.finish()?;
        }
        self.inner.filesystem.sync_all(&self.inner.directory)?;
        if live {
            *operation = Some(self.begin()?);
        }
        guard.0 = None;
        Ok(())
    }

    fn reclaim_inner(
        &self,
        limit: usize,
        live_collection: bool,
        operation: &mut Option<Operation>,
    ) -> Result<usize, StoreError> {
        if !self.inner.state()?.references_reconciled {
            return Err(StoreError::Unreconciled);
        }
        // An owed sync releases its file by name; no name it holds may be
        // deleted and recreated before it settles.
        if !live_collection {
            self.settle_owed()?;
        }
        let roots = {
            let state = self.inner.state()?;
            state
                .roots
                .iter()
                .filter(|(root, entry)| {
                    !state.owed.owes_root(root)
                        && !entry.retained
                        && Arc::strong_count(&entry.token) == 1
                        && !state
                            .references
                            .values()
                            .any(|reference| reference.active && reference.reference.root == **root)
                })
                .map(|(root, _)| *root)
                .take(limit)
                .collect::<Vec<_>>()
        };
        if !roots.is_empty() {
            let result = (|| -> io::Result<()> {
                for root in &roots {
                    self.inner
                        .filesystem
                        .remove_file(&self.inner.directory.join(root_name(*root)))?;
                }
                Ok(())
            })();
            if let Err(error) = result {
                self.inner.quarantine();
                return Err(error.into());
            }
            let mut bytes = 0;
            let mut slots = 0;
            let mut state = self.inner.state()?;
            for root in &roots {
                let entry = state.roots.remove(root).ok_or(StoreError::Missing)?;
                bytes += entry.bytes;
                slots += entry.slots;
            }
            state.reclaim_scan_needed = true;
            state.deleting_roots = roots.len();
            drop(state);
            self.sync_removals(live_collection, operation)?;
            let mut state = self.inner.state()?;
            state.deleting_roots = 0;
            state.bytes -= bytes;
            state.root_extents -= slots;
        }
        if roots.len() == limit {
            return Ok(roots.len());
        }
        let mut live = BTreeSet::new();
        let cold = {
            let state = self.inner.state()?;
            let mut cold = Vec::new();
            for (root, entry) in &state.roots {
                match &entry.data {
                    Some(data) => {
                        for id in &data.objects {
                            if state.objects.contains_key(id) {
                                live.insert(*id);
                            }
                        }
                        if live.len() > self.inner.limits.max_root_extents {
                            return Err(StoreError::Limit);
                        }
                    }
                    None => cold.push(ExtentRootReference::new(*root, entry.bytes as u32)?),
                }
            }
            cold
        };
        for reference in cold {
            // The exact immutable root authenticates its dependency set. A
            // mark only prevents deletion and never grants a persistence seal.
            // Read cold manifests one at a time without populating the cache.
            let data = self.read_root_file(reference)?;
            // The physical operation excludes imports/publication throughout
            // this scan. Missing receive dependencies cannot be deleted here;
            // filter them before allocating marks, rather than charging the sum
            // of every remote root's slots to a live node's collector.
            let state = self.inner.state()?;
            live.extend(
                data.objects
                    .iter()
                    .filter(|id| state.objects.contains_key(*id))
                    .copied(),
            );
            if live.len() > self.inner.limits.max_root_extents {
                return Err(StoreError::Limit);
            }
        }
        let (objects, pending) = {
            let state = self.inner.state()?;
            let objects = state
                .objects
                .keys()
                .filter(|id| !live.contains(id) && !state.owed.owes_object(id))
                .copied()
                .take(limit - roots.len())
                .collect::<Vec<_>>();
            (objects, !state.owed.is_empty())
        };
        // Do not clear a new publication's hint during the directory sync.
        self.inner.state()?.reclaim_scan_needed = objects.len() == limit - roots.len() || pending;
        if !objects.is_empty() {
            let result = (|| -> io::Result<()> {
                for id in &objects {
                    self.inner
                        .filesystem
                        .remove_file(&self.inner.directory.join(object_name(*id)))?;
                }
                Ok(())
            })();
            if let Err(error) = result {
                self.inner.quarantine();
                return Err(error.into());
            }
            let mut bytes = 0;
            let mut state = self.inner.state()?;
            for id in &objects {
                let entry = state.objects.remove(id).ok_or(StoreError::Missing)?;
                bytes += entry.bytes;
            }
            state.deleting_objects = objects.len();
            drop(state);
            self.sync_removals(live_collection, operation)?;
            let mut state = self.inner.state()?;
            state.deleting_objects = 0;
            state.bytes -= bytes;
        }
        Ok(roots.len() + objects.len())
    }

    /// Rebuilt from authenticated native markers after opening the node owner.
    /// Scope-derived keys must be unique across groups and reference roles.
    /// Stale/equal revisions cannot reinterpret or resurrect a released key.
    pub fn retain_reference(
        &self,
        key: [u8; 32],
        revision: u64,
        reference: ExtentRootReference,
    ) -> Result<(), StoreError> {
        let operation = self.begin()?;
        let result = (|| {
            if key == [0; 32] || revision == 0 {
                return Err(StoreError::Layout);
            }
            {
                let state = self.inner.state()?;
                if let Some(before) = state.references.get(&key) {
                    if revision < before.revision {
                        return Ok(());
                    }
                    if revision == before.revision {
                        return if before.reference == reference && before.active {
                            Ok(())
                        } else {
                            Err(StoreError::Integrity)
                        };
                    }
                } else if state.references.len() >= self.inner.limits.max_references {
                    return Err(StoreError::Limit);
                }
            }
            self.load_root(reference)?;
            self.inner.state()?.references.insert(
                key,
                ReferenceEntry {
                    revision,
                    reference,
                    active: true,
                },
            );
            Ok(())
        })();
        operation.finish()?;
        result
    }

    pub fn release_reference(&self, key: [u8; 32], revision: u64) -> Result<(), StoreError> {
        if key == [0; 32] || revision == 0 {
            return Err(StoreError::Layout);
        }
        // Releasing metadata cannot add an unpinned root to GC's live set.
        // It needs no physical-operation admission or filesystem work.
        let mut state = self.inner.state()?;
        let entry = state.references.get_mut(&key).ok_or(StoreError::Missing)?;
        if revision < entry.revision {
            return Ok(());
        }
        if revision != entry.revision {
            return Err(StoreError::Integrity);
        }
        entry.active = false;
        Ok(())
    }
}
