// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use super::inventory::{object_name, root_name};
use super::*;
use sha2::Digest;

pub(super) fn read_object(
    inner: &Inner,
    id: ExtentId,
    consume: impl FnMut(u64, &[u8]) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    read_object_with_sync(inner, id, DirectorySync::Immediate, consume)
}

pub(super) fn read_object_with_sync(
    inner: &Inner,
    id: ExtentId,
    sync: DirectorySync,
    consume: impl FnMut(u64, &[u8]) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    {
        let mut state = inner.state()?;
        while state.inflight_objects.contains(&id) {
            if state.quarantined {
                return Err(StoreError::Quarantined);
            }
            state = inner
                .idle
                .wait(state)
                .map_err(|_| StoreError::Quarantined)?;
        }
    }
    read_object_with_sync_locked(inner, id, sync, consume)
}

pub(super) fn read_object_into_with_sync(
    inner: &Inner,
    id: ExtentId,
    sync: DirectorySync,
    output: &mut [u8],
) -> Result<(), StoreError> {
    if output.len() != id.length() as usize {
        return Err(StoreError::Integrity);
    }
    {
        let mut state = inner.state()?;
        while state.inflight_objects.contains(&id) {
            if state.quarantined {
                return Err(StoreError::Quarantined);
            }
            state = inner
                .idle
                .wait(state)
                .map_err(|_| StoreError::Quarantined)?;
        }
    }
    let result = (|| {
        let (persistence, previous_proof) = {
            let state = inner.state()?;
            let entry = state.objects.get(&id).ok_or(StoreError::Missing)?;
            if entry.bytes != u64::from(id.length()) {
                return Err(StoreError::Integrity);
            }
            (entry.persistence, entry.read_proof.clone())
        };
        let mut file = inner.checked_file(
            &inner.directory.join(object_name(id)),
            u64::from(id.length()),
        )?;
        let mut hash = id.stream_hasher();
        let mut blocks =
            Vec::with_capacity((id.length() as usize).div_ceil(VerifiedBlocks::width(id)));
        let mut offset = 0;
        while offset < u64::from(id.length()) {
            let count = (u64::from(id.length()) - offset).min(65536) as usize;
            let start = offset as usize;
            let chunk = &mut output[start..start + count];
            file.read_exact_into_at(offset, chunk)?;
            hash.update(&*chunk);
            if previous_proof.is_none() {
                VerifiedBlocks::record(id, &mut blocks, chunk);
            }
            offset += count as u64;
        }
        if <[u8; 32]>::from(hash.finalize()) != id.bytes()
            || file.file_len()? != u64::from(id.length())
        {
            return Err(StoreError::Integrity);
        }
        let file_sync =
            sync == DirectorySync::Immediate || persistence == ObjectPersistence::Unverified;
        if persistence != ObjectPersistence::Durable {
            if file_sync {
                file.sync_all()?;
            }
            if sync == DirectorySync::Immediate {
                inner.filesystem.sync_all(&inner.directory)?;
            }
        }
        let proof = match previous_proof {
            Some(proof) => proof,
            None => VerifiedBlocks::from_verified(id, blocks)?,
        };
        let observed =
            if persistence == ObjectPersistence::Durable || sync == DirectorySync::Immediate {
                ObjectPersistence::Durable
            } else if file_sync || persistence == ObjectPersistence::FileSynced {
                ObjectPersistence::FileSynced
            } else {
                ObjectPersistence::Written
            };
        let mut state = inner.state()?;
        let entry = state.objects.get_mut(&id).ok_or(StoreError::Missing)?;
        entry.persistence = entry.persistence.max(observed);
        entry.read_proof = Some(proof);
        Ok(())
    })();
    if result.is_err() {
        if let Some(entry) = inner.state()?.objects.get_mut(&id) {
            entry.persistence = ObjectPersistence::Unverified;
            entry.read_proof = None;
        }
    }
    result
}

fn read_object_with_sync_locked(
    inner: &Inner,
    id: ExtentId,
    sync: DirectorySync,
    mut consume: impl FnMut(u64, &[u8]) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    let result = (|| {
        let (persistence, previous_proof) = {
            let state = inner.state()?;
            let entry = state.objects.get(&id).ok_or(StoreError::Missing)?;
            if entry.bytes != u64::from(id.length()) {
                return Err(StoreError::Integrity);
            }
            (entry.persistence, entry.read_proof.clone())
        };
        let mut file = inner.checked_file(
            &inner.directory.join(object_name(id)),
            u64::from(id.length()),
        )?;
        let mut hash = id.stream_hasher();
        let mut blocks =
            Vec::with_capacity((id.length() as usize).div_ceil(VerifiedBlocks::width(id)));
        let mut chunk = [0u8; 65536];
        let mut offset = 0;
        while offset < u64::from(id.length()) {
            let count = (u64::from(id.length()) - offset).min(65536) as usize;
            let bytes = &mut chunk[..count];
            file.read_exact_into_at(offset, bytes)?;
            hash.update(&*bytes);
            if previous_proof.is_none() {
                VerifiedBlocks::record(id, &mut blocks, bytes);
            }
            consume(offset, bytes)?;
            offset += count as u64;
        }
        if <[u8; 32]>::from(hash.finalize()) != id.bytes()
            || file.file_len()? != u64::from(id.length())
        {
            return Err(StoreError::Integrity);
        }
        // An image publication reads its own Written extents without syncing
        // them; its seal owes their file syncs before the directory barrier.
        let file_sync =
            sync == DirectorySync::Immediate || persistence == ObjectPersistence::Unverified;
        if persistence != ObjectPersistence::Durable {
            if file_sync {
                file.sync_all()?;
            }
            if sync == DirectorySync::Immediate {
                inner.filesystem.sync_all(&inner.directory)?;
            }
        }
        let proof = match previous_proof {
            Some(proof) => proof,
            None => VerifiedBlocks::from_verified(id, blocks)?,
        };
        let observed =
            if persistence == ObjectPersistence::Durable || sync == DirectorySync::Immediate {
                ObjectPersistence::Durable
            } else if file_sync || persistence == ObjectPersistence::FileSynced {
                ObjectPersistence::FileSynced
            } else {
                ObjectPersistence::Written
            };
        let mut state = inner.state()?;
        let entry = state.objects.get_mut(&id).ok_or(StoreError::Missing)?;
        entry.persistence = entry.persistence.max(observed);
        entry.read_proof = Some(proof);
        Ok(())
    })();
    if result.is_err() {
        if let Some(entry) = inner.state()?.objects.get_mut(&id) {
            entry.persistence = ObjectPersistence::Unverified;
            entry.read_proof = None;
        }
    }
    result
}

impl State {
    /// A root inventoried at open that recovery retired, and that no view,
    /// reference, write or read of this owner selected since. Reclamation
    /// could already delete it; it may hold an interrupted publication's bytes.
    fn stale_root(&self, root: &ImageRoot) -> bool {
        self.references_reconciled
            && self.roots.get(root).is_some_and(|entry| {
                !entry.retained
                    && !entry.persisted
                    && entry.data.is_none()
                    && Arc::strong_count(&entry.token) == 1
            })
            && !self
                .references
                .values()
                .any(|reference| reference.active && reference.reference.root == *root)
    }
}

impl NodeExtentStore {
    /// Borrow an already admitted complete object without copying source chunks.
    /// Native providers write one at-most-4-MiB window; other providers retain
    /// bounded positional writes. Independent destination verification and both
    /// persistence barriers still precede reuse. Existing local bytes are
    /// independently verified rather than overwritten with the supplied buffer.
    pub fn put_extent_bytes(&self, id: ExtentId, bytes: &[u8]) -> Result<(), StoreError> {
        let operation = self.begin()?;
        let result = self.put_extent_bytes_inner(id, bytes);
        operation.finish()?;
        result
    }

    pub(super) fn put_extent_bytes_inner(
        &self,
        id: ExtentId,
        bytes: &[u8],
    ) -> Result<(), StoreError> {
        self.put_extent_bytes_with_sync(id, bytes, DirectorySync::Immediate, None, true)
    }

    pub(super) fn put_extent_bytes_for_image(
        &self,
        id: ExtentId,
        bytes: &[u8],
        sync: DirectorySync,
        deferred: &mut DeferredSyncs,
    ) -> Result<(), StoreError> {
        // Callers in `image.rs` derive `id` directly via `ExtentId::of(bytes)`
        // immediately prior; `verify_file` still independently hashes the
        // written destination before sealing.
        self.put_extent_bytes_with_sync(id, bytes, sync, Some(deferred), false)
    }

    fn put_extent_bytes_with_sync(
        &self,
        id: ExtentId,
        bytes: &[u8],
        sync: DirectorySync,
        deferred: Option<&mut DeferredSyncs>,
        verify_source_digest: bool,
    ) -> Result<(), StoreError> {
        if bytes.len() != id.length() as usize
            || (verify_source_digest && ExtentId::of(bytes)? != id)
        {
            return Err(StoreError::Integrity);
        }
        self.put_extent_with(id, sync, deferred, |file| {
            // The caller already owns this bounded input. Avoid a second
            // extent allocation and preserve injected providers' fallback.
            file.write_all_at_window(0, bytes)?;
            Ok(())
        })
    }

    /// Import one immutable object. Admission precedes creation/source reads;
    /// source identity, independent destination verification and both persistence
    /// barriers precede reuse. Existing names are verified, never overwritten.
    pub fn put_extent(
        &self,
        id: ExtentId,
        mut read: impl FnMut(u64, usize) -> io::Result<Vec<u8>>,
    ) -> Result<(), StoreError> {
        let operation = self.begin()?;
        let result = self.put_extent_inner(id, &mut read);
        operation.finish()?;
        result
    }

    pub(super) fn put_extent_inner(
        &self,
        id: ExtentId,
        read: &mut impl FnMut(u64, usize) -> io::Result<Vec<u8>>,
    ) -> Result<(), StoreError> {
        self.put_extent_with(id, DirectorySync::Immediate, None, |file| {
            let mut hash = id.stream_hasher();
            let mut offset = 0;
            while offset < u64::from(id.length()) {
                let count = (u64::from(id.length()) - offset).min(65536) as usize;
                let bytes = read(offset, count)?;
                if bytes.len() != count {
                    return Err(StoreError::Integrity);
                }
                hash.update(&bytes);
                file.write_all_at(offset, &bytes)?;
                offset += count as u64;
            }
            if <[u8; 32]>::from(hash.finalize()) != id.bytes() {
                return Err(StoreError::Integrity);
            }
            Ok(())
        })
    }

    /// A supplied deferral set takes the written, verified file instead of
    /// syncing it here when the provider accepts the writeback hint, so the
    /// publication's root sync can commit both files' metadata together.
    fn put_extent_with(
        &self,
        id: ExtentId,
        sync: DirectorySync,
        deferred: Option<&mut DeferredSyncs>,
        write: impl FnOnce(&mut HostFile) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let inflight = self.lock_inflight_object(id)?;
        let exists = self.inner.state()?.objects.contains_key(&id);
        if exists && !self.discard_incomplete_object(id)? {
            return read_object_with_sync_locked(&self.inner, id, sync, |_, _| Ok(()));
        }
        {
            let mut state = self.inner.state()?;
            let bytes = state
                .bytes
                .checked_add(u64::from(id.length()))
                .ok_or(StoreError::Limit)?;
            if bytes > self.inner.limits.max_bytes
                || state.objects.len() + state.deleting_objects >= self.inner.limits.max_objects
            {
                return Err(StoreError::Limit);
            }
            state.bytes = bytes;
            state.objects.insert(
                id,
                ObjectEntry {
                    bytes: u64::from(id.length()),
                    persistence: ObjectPersistence::Unverified,
                    read_proof: None,
                },
            );
            state.reclaim_scan_needed = true;
        }
        let path = self.inner.directory.join(object_name(id));
        let mut file = match self.inner.filesystem.create_read_write(&path) {
            Ok(file) => file,
            Err(error) => {
                self.inner.quarantine();
                return Err(error.into());
            }
        };
        let may_defer = deferred.is_some();
        let result = (|| {
            if file.file_len()? != 0 {
                return Err(StoreError::Integrity);
            }
            write(&mut file)?;
            let defer = may_defer
                && match file.start_writeback() {
                    Ok(()) => true,
                    Err(error) if error.kind() == io::ErrorKind::Unsupported => false,
                    Err(error) => return Err(error.into()),
                };
            if !defer {
                file.sync_all()?;
            }
            let proof = crate::extent::file::verify_file(&mut file, id)?;
            if sync == DirectorySync::Immediate {
                self.inner.filesystem.sync_all(&self.inner.directory)?;
            }
            Ok((proof, defer))
        })();
        let (proof, persistence, owed_file) = match (result, deferred) {
            (Ok((proof, true)), Some(deferred)) => {
                if sync == DirectorySync::Deferred {
                    // Register the open descriptor directly into the shared
                    // owed set under the state lock so concurrent publications
                    // referencing the same content-addressed extent see it as
                    // immediately owed once this in-flight guard drops.
                    (proof, ObjectPersistence::Written, Some(Some(file)))
                } else {
                    // The original descriptor stays open until the seal's sync,
                    // so a writeback error cannot be lost with an evicted inode.
                    deferred.files.push((id, file));
                    (proof, ObjectPersistence::Written, None)
                }
            }
            (Ok((proof, defer)), _) => {
                drop(file);
                if defer {
                    return Err(StoreError::Unverified);
                }
                let persistence = if sync == DirectorySync::Immediate {
                    ObjectPersistence::Durable
                } else {
                    ObjectPersistence::FileSynced
                };
                let owed_file = (sync == DirectorySync::Deferred).then_some(None);
                (proof, persistence, owed_file)
            }
            (Err(error), _) => {
                drop(file);
                let error = self.cleanup_created(&path, error)?;
                let mut state = self.inner.state()?;
                let entry = state.objects.remove(&id).ok_or(StoreError::Missing)?;
                state.bytes -= entry.bytes;
                return Err(error);
            }
        };
        let full = {
            let mut state = self.inner.state()?;
            let entry = state.objects.get_mut(&id).ok_or(StoreError::Missing)?;
            entry.persistence = persistence;
            entry.read_proof = Some(proof);
            match owed_file {
                Some(Some(file)) => state
                    .owed
                    .register(vec![owed::OwedFile::Object(id, Some(file))]),
                Some(None) if !state.owed.owes_object(&id) => {
                    state.owed.register(vec![owed::OwedFile::Object(id, None)])
                }
                _ => false,
            }
        };
        drop(inflight);
        if full {
            self.settle_owed()?;
        }
        Ok(())
    }

    /// Re-establish one local object's proof after reopening; no source caller
    /// can promote an inventory filename directly into a local closure seal.
    pub fn verify_extent(&self, id: ExtentId) -> Result<(), StoreError> {
        let operation = self.begin()?;
        let result = read_object(&self.inner, id, |_, _| Ok(()));
        operation.finish()?;
        result
    }

    pub(super) fn cleanup_created(
        &self,
        path: &Path,
        error: StoreError,
    ) -> Result<StoreError, StoreError> {
        if let Err(cleanup) = self
            .inner
            .filesystem
            .remove_file(path)
            .and_then(|_| self.inner.filesystem.sync_all(&self.inner.directory))
        {
            self.inner.quarantine();
            return Err(StoreError::Cleanup {
                operation: Box::new(error),
                cleanup,
            });
        }
        Ok(error)
    }

    /// A crash between exclusive creation and the file barrier can leave an
    /// object shorter than the length its identity names. No root or reader can
    /// accept those bytes, so delete them behind a directory barrier before
    /// importing the same identity. Every other existing object is verified.
    fn discard_incomplete_object(&self, id: ExtentId) -> Result<bool, StoreError> {
        {
            let state = self.inner.state()?;
            let entry = state.objects.get(&id).ok_or(StoreError::Missing)?;
            if entry.bytes >= u64::from(id.length()) || entry.read_proof.is_some() {
                return Ok(false);
            }
        }
        self.remove_synced(&self.inner.directory.join(object_name(id)))?;
        let mut state = self.inner.state()?;
        let entry = state.objects.remove(&id).ok_or(StoreError::Missing)?;
        state.bytes -= entry.bytes;
        Ok(true)
    }

    /// A crash can likewise leave an incomplete root under its content name.
    /// Delete a stale root behind a directory barrier before staging the same
    /// root, which then counts as newly created; verify every other root.
    fn discard_stale_root(&self, reference: ExtentRootReference) -> Result<bool, StoreError> {
        if !self.inner.state()?.stale_root(&reference.root) {
            return Ok(false);
        }
        self.remove_synced(&self.inner.directory.join(root_name(reference.root)))?;
        let mut state = self.inner.state()?;
        let entry = state
            .roots
            .remove(&reference.root)
            .ok_or(StoreError::Missing)?;
        state.bytes -= entry.bytes;
        state.root_extents -= entry.slots;
        state.reclaim_scan_needed = true;
        Ok(true)
    }

    /// An uncertain deletion barrier keeps the charge and quarantines the owner.
    fn remove_synced(&self, path: &Path) -> Result<(), StoreError> {
        if let Err(error) = self
            .inner
            .filesystem
            .remove_file(path)
            .and_then(|()| self.inner.filesystem.sync_all(&self.inner.directory))
        {
            self.inner.quarantine();
            return Err(error.into());
        }
        Ok(())
    }

    /// Persist authenticated metadata without claiming that missing data is
    /// durable locally. Use the returned view for exact-root reads only.
    pub fn stage_root(&self, manifest: ExtentManifest) -> Result<RootView, StoreError> {
        let operation = self.begin()?;
        let result = self.stage_inner(manifest);
        operation.finish()?;
        result
    }

    /// Pin an authenticated receive closure before importing its objects. A
    /// newly created root is reclaimable after its view closes unless native
    /// marker retention subsequently selects it. Existing retention is kept.
    pub fn stage_transient_root(&self, manifest: ExtentManifest) -> Result<RootView, StoreError> {
        let operation = self.begin()?;
        let result = (|| {
            let existed = {
                let state = self.inner.state()?;
                // Staging deletes a stale root and creates it again.
                state.roots.contains_key(&manifest.root()) && !state.stale_root(&manifest.root())
            };
            let view = self.stage_inner(manifest)?;
            if !existed {
                self.inner
                    .state()?
                    .roots
                    .get_mut(&view.reference.root)
                    .ok_or(StoreError::Missing)?
                    .retained = false;
            }
            Ok(view)
        })();
        operation.finish()?;
        result
    }

    pub fn seal_root(&self, manifest: ExtentManifest) -> Result<SealedRoot, StoreError> {
        let operation = self.begin()?;
        let result = self.seal_root_inner(manifest);
        operation.finish()?;
        result
    }

    pub(super) fn seal_root_inner(
        &self,
        manifest: ExtentManifest,
    ) -> Result<SealedRoot, StoreError> {
        self.settle_closure(&manifest)?;
        let state = self.inner.state()?;
        for index in 0..manifest.geometry().extent_count() {
            let id = manifest.extent(index).ok_or(StoreError::Layout)?;
            if !state.objects.get(&id).is_some_and(|entry| {
                entry.persistence == ObjectPersistence::Durable
                    && entry.bytes == u64::from(id.length())
            }) {
                return Err(StoreError::Unverified);
            }
        }
        drop(state);
        let view = self.stage_inner(manifest)?;
        let state = self.inner.state()?;
        if view.data.objects.iter().any(|id| {
            !state
                .objects
                .get(id)
                .is_some_and(|entry| entry.persistence == ObjectPersistence::Durable)
        }) {
            return Err(StoreError::Unverified);
        }
        Ok(SealedRoot(view))
    }

    fn stage_inner(&self, manifest: ExtentManifest) -> Result<RootView, StoreError> {
        Ok(self
            .stage_with_sync(manifest, DirectorySync::Immediate, true)?
            .0)
    }

    /// One bounded image operation already owns the inventory mutation lane.
    /// No data or root seal escapes before its common directory barrier, or,
    /// when `sync` is `Deferred`, before every owed sync joined the owed set.
    /// The intermediate file observations cannot satisfy seal_root or cached
    /// reads. The root's own sync runs before the deferred extent syncs, so one
    /// journal commit can cover every file this publication created.
    pub(super) fn seal_prepared_image_root(
        &self,
        manifest: ExtentManifest,
        transient: bool,
        deferred: &mut DeferredSyncs,
        sync: DirectorySync,
    ) -> Result<SealedRoot, StoreError> {
        if sync == DirectorySync::Deferred {
            return self.seal_deferred_image_root(manifest, transient, deferred);
        }
        self.settle_closure(&manifest)?;
        let (view, _) =
            self.stage_with_sync(manifest, DirectorySync::ImagePublication, !transient)?;
        deferred.sync(&view.data.objects)?;
        let needs_barrier = {
            let state = self.inner.state()?;
            !state
                .roots
                .get(&view.reference.root)
                .ok_or(StoreError::Missing)?
                .persisted
                || view.data.objects.iter().any(|id| {
                    !state
                        .objects
                        .get(id)
                        .is_some_and(|entry| entry.persistence == ObjectPersistence::Durable)
                })
        };
        if needs_barrier {
            if let Err(error) = self.inner.filesystem.sync_all(&self.inner.directory) {
                // Neither a local closure nor quota credit may escape an
                // uncertain shared barrier. Retain every created file/charge.
                self.inner.quarantine();
                return Err(error.into());
            }
        }
        let mut state = self.inner.state()?;
        if view.data.objects.iter().any(|id| {
            !state.objects.get(id).is_some_and(|entry| {
                matches!(
                    entry.persistence,
                    ObjectPersistence::FileSynced | ObjectPersistence::Durable
                ) && entry.bytes == u64::from(id.length())
            })
        }) {
            return Err(StoreError::Unverified);
        }
        // The mutation lane excludes another writer/collector, while pinned
        // readers can invalidate a failed extent. Recheck all file observations
        // under this guard before publishing completed directory observations.
        for id in &view.data.objects {
            state
                .objects
                .get_mut(id)
                .ok_or(StoreError::Missing)?
                .persistence = ObjectPersistence::Durable;
        }
        state
            .roots
            .get_mut(&view.reference.root)
            .ok_or(StoreError::Missing)?
            .persisted = true;
        Ok(SealedRoot(view))
    }

    /// Pin a transient manifest before importing its objects. A receive
    /// owner must recheck the complete image and settle the inventory barrier
    /// before publishing any proof. Existing retention is unchanged.
    pub fn stage_deferred_transient_root(
        &self,
        manifest: ExtentManifest,
    ) -> Result<RootView, StoreError> {
        let operation = self.begin()?;
        let result = (|| {
            let (view, created) = self.stage_with_sync(manifest, DirectorySync::Deferred, false)?;
            self.register_received(
                &BTreeSet::new(),
                &mut DeferredSyncs::new(self),
                Some((&view, created)),
            )?;
            Ok(view)
        })();
        operation.finish()?;
        result
    }

    /// Verify one incoming extent and transfer its original descriptor into
    /// bounded barrier custody before releasing the mutation lane.
    pub fn put_deferred_extent_bytes(&self, id: ExtentId, bytes: &[u8]) -> Result<(), StoreError> {
        let operation = self.begin()?;
        let result = (|| {
            let mut deferred = DeferredSyncs::new(self);
            // Received bytes are untrusted: authenticate the source digest.
            self.put_extent_bytes_with_sync(
                id,
                bytes,
                DirectorySync::Deferred,
                Some(&mut deferred),
                true,
            )?;
            self.register_received(&BTreeSet::from([id]), &mut deferred, None)
        })();
        operation.finish()?;
        result
    }

    fn register_received(
        &self,
        objects: &BTreeSet<ExtentId>,
        deferred: &mut DeferredSyncs,
        staged: Option<(&RootView, Option<HostFile>)>,
    ) -> Result<(), StoreError> {
        let mut state = self.inner.state()?;
        let mut owed = Vec::new();
        for id in objects {
            let entry = state.objects.get(id).ok_or(StoreError::Missing)?;
            if entry.bytes != u64::from(id.length()) {
                return Err(StoreError::Unverified);
            }
            match entry.persistence {
                ObjectPersistence::Durable => (),
                ObjectPersistence::FileSynced => {
                    if !state.owed.owes_object(id) {
                        owed.push(owed::OwedFile::Object(*id, None));
                    }
                }
                ObjectPersistence::Written if deferred.holds(id) || state.owed.owes_object(id) => {}
                _ => return Err(StoreError::Unverified),
            }
        }
        for (id, file) in deferred.take(objects, &state) {
            owed.push(owed::OwedFile::Object(id, Some(file)));
        }
        if let Some((view, created)) = staged {
            let root = state
                .roots
                .get(&view.reference.root)
                .ok_or(StoreError::Missing)?;
            if !root.persisted && !state.owed.owes_root(&view.reference.root) {
                owed.push(owed::OwedFile::Root(view.reference.root, created));
            }
        }
        let full = !owed.is_empty() && state.owed.register(owed);
        drop(state);
        if full {
            self.settle_owed()?;
        }
        Ok(())
    }

    /// Every closure object is verified: durable, file-synced, or written and
    /// owed by this publication or an earlier deferred one. Their remaining
    /// syncs and the directory barrier join the owed set under one generation.
    fn seal_deferred_image_root(
        &self,
        manifest: ExtentManifest,
        transient: bool,
        deferred: &mut DeferredSyncs,
    ) -> Result<SealedRoot, StoreError> {
        let (view, created) =
            self.stage_with_sync(manifest, DirectorySync::Deferred, !transient)?;
        self.register_received(&view.data.objects, deferred, Some((&view, created)))?;
        Ok(SealedRoot(view))
    }

    /// A root file this call created under `Deferred` returns its unsynced
    /// descriptor, whose writeback has started.
    fn stage_with_sync(
        &self,
        manifest: ExtentManifest,
        sync: DirectorySync,
        retained: bool,
    ) -> Result<(RootView, Option<HostFile>), StoreError> {
        let bytes = manifest.encode()?;
        let reference = ExtentRootReference::new(manifest.root(), bytes.len() as u32)?;
        let path = self.inner.directory.join(root_name(reference.root));
        let inflight = self.lock_inflight_root(reference.root)?;
        let exists = self.inner.state()?.roots.contains_key(&reference.root)
            && !self.discard_stale_root(reference)?;
        if exists {
            let data = match sync {
                DirectorySync::Immediate => self.read_root_synced(reference)?,
                DirectorySync::Deferred if self.inner.state()?.owed.owes_root(&reference.root) => {
                    self.read_root_file(reference)?
                }
                DirectorySync::ImagePublication | DirectorySync::Deferred => {
                    self.read_root_for_image(reference)?
                }
            };
            self.inner
                .state()?
                .roots
                .get_mut(&reference.root)
                .ok_or(StoreError::Missing)?
                .data = Some(data.clone());
            return Ok((self.view(reference, data)?, None));
        }
        let slots = manifest.geometry().extent_count() as usize;
        {
            let mut state = self.inner.state()?;
            let charged = state
                .bytes
                .checked_add(bytes.len() as u64)
                .ok_or(StoreError::Limit)?;
            let refs = state
                .root_extents
                .checked_add(slots)
                .ok_or(StoreError::Limit)?;
            if charged > self.inner.limits.max_bytes
                || state.roots.len() + state.deleting_roots >= self.inner.limits.max_roots
                || refs > self.inner.limits.max_root_extents
            {
                return Err(StoreError::Limit);
            }
            state.bytes = charged;
            state.root_extents = refs;
            state.roots.insert(
                reference.root,
                RootEntry {
                    bytes: bytes.len() as u64,
                    slots,
                    retained,
                    persisted: false,
                    token: Arc::new(()),
                    data: None,
                },
            );
        }
        let mut file = match self.inner.filesystem.create_read_write(&path) {
            Ok(file) => file,
            Err(error) => {
                self.inner.quarantine();
                return Err(error.into());
            }
        };
        let result = (|| {
            if file.file_len()? != 0 {
                return Err(StoreError::Integrity);
            }
            for (index, bytes) in bytes.chunks(65536).enumerate() {
                file.write_all_at(index as u64 * 65536, bytes)?;
            }
            if sync == DirectorySync::Deferred {
                match file.start_writeback() {
                    Err(error) if error.kind() != io::ErrorKind::Unsupported => {
                        return Err(error.into())
                    }
                    _ => (),
                }
            } else {
                file.sync_all()?;
            }
            // Read the owned destination, not a pathname which might replace it.
            let mut observed = vec![0u8; bytes.len()];
            let mut offset = 0usize;
            while offset < bytes.len() {
                let count = (bytes.len() - offset).min(65536);
                file.read_exact_into_at(offset as u64, &mut observed[offset..offset + count])?;
                offset += count;
            }
            if observed != bytes || file.file_len()? != bytes.len() as u64 {
                return Err(StoreError::Integrity);
            }
            ExtentManifest::decode(&observed, reference.root)?;
            if sync == DirectorySync::Immediate {
                self.inner.filesystem.sync_all(&self.inner.directory)?;
            }
            Ok(())
        })();
        let created = (sync == DirectorySync::Deferred && result.is_ok()).then_some(file);
        if let Err(error) = result {
            let error = self.cleanup_created(&path, error)?;
            let mut state = self.inner.state()?;
            let entry = state
                .roots
                .remove(&reference.root)
                .ok_or(StoreError::Missing)?;
            state.bytes -= entry.bytes;
            state.root_extents -= entry.slots;
            return Err(error);
        }
        let objects = (0..manifest.geometry().extent_count())
            .map(|index| manifest.extent(index).ok_or(StoreError::Layout))
            .collect::<Result<BTreeSet<_>, _>>()?;
        let data = Arc::new(RootData { manifest, objects });
        let (view, full) = {
            let mut state = self.inner.state()?;
            let token = {
                let entry = state
                    .roots
                    .get_mut(&reference.root)
                    .ok_or(StoreError::Missing)?;
                entry.persisted = sync == DirectorySync::Immediate;
                entry.data = Some(data.clone());
                entry.token.clone()
            };
            // Register a deferred root descriptor atomically under the state
            // lock before releasing the in-flight root guard, so a concurrent
            // recheck of the same root sees it already owed.
            let full = match created {
                Some(file) => state
                    .owed
                    .register(vec![owed::OwedFile::Root(reference.root, Some(file))]),
                None => false,
            };
            (
                RootView {
                    inner: self.inner.clone(),
                    reference,
                    data,
                    _token: token,
                },
                full,
            )
        };
        drop(inflight);
        if full {
            self.settle_owed()?;
        }
        Ok((view, None))
    }
}

/// Extents written by one image publication whose file syncs its seal owes.
/// Each keeps its original descriptor until that sync. Only the operation that
/// owns the mutation lane holds one. Dropping it returns every extent still
/// awaiting its sync to Unverified, so a later use must verify and sync again.
pub(super) struct DeferredSyncs {
    inner: Arc<Inner>,
    files: Vec<(ExtentId, HostFile)>,
}

impl DeferredSyncs {
    pub(super) fn new(store: &NodeExtentStore) -> Self {
        Self {
            inner: store.inner.clone(),
            files: Vec::new(),
        }
    }

    fn holds(&self, id: &ExtentId) -> bool {
        self.files.iter().any(|(held, _)| held == id)
    }

    /// Release this closure's still-written extents with their descriptors,
    /// for the owed set. The rest return to Unverified when this is dropped.
    fn take(&mut self, objects: &BTreeSet<ExtentId>, state: &State) -> Vec<(ExtentId, HostFile)> {
        let (taken, kept) = std::mem::take(&mut self.files)
            .into_iter()
            .partition(|(id, _)| {
                objects.contains(id)
                    && state
                        .objects
                        .get(id)
                        .is_some_and(|entry| entry.persistence == ObjectPersistence::Written)
            });
        self.files = kept;
        taken
    }

    /// Sync this closure's deferred extents. A failed sync leaves the bytes on
    /// disk uncertain, so it quarantines the inventory like a failed barrier.
    fn sync(&mut self, objects: &BTreeSet<ExtentId>) -> Result<(), StoreError> {
        for (id, file) in &mut self.files {
            let written = objects.contains(id)
                && self
                    .inner
                    .state()?
                    .objects
                    .get(id)
                    .is_some_and(|entry| entry.persistence == ObjectPersistence::Written);
            if !written {
                continue;
            }
            if let Err(error) = file.sync_all() {
                self.inner.quarantine();
                return Err(error.into());
            }
            let mut state = self.inner.state()?;
            let entry = state.objects.get_mut(id).ok_or(StoreError::Missing)?;
            if entry.persistence == ObjectPersistence::Written {
                entry.persistence = ObjectPersistence::FileSynced;
            }
        }
        Ok(())
    }
}

impl Drop for DeferredSyncs {
    fn drop(&mut self) {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        for (id, _) in &self.files {
            if let Some(entry) = state.objects.get_mut(id) {
                if entry.persistence == ObjectPersistence::Written {
                    entry.persistence = ObjectPersistence::Unverified;
                    entry.read_proof = None;
                }
            }
        }
    }
}
