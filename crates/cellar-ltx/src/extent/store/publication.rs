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
        let mut blocks = Vec::with_capacity((id.length() as usize).div_ceil(65536));
        let mut offset = 0;
        while offset < u64::from(id.length()) {
            let count = (u64::from(id.length()) - offset).min(65536) as usize;
            let bytes = file.read_exact_at(offset, count)?;
            if bytes.len() != count {
                return Err(StoreError::Integrity);
            }
            hash.update(&bytes);
            if previous_proof.is_none() {
                blocks.push(sha2::Sha256::digest(&bytes).into());
            }
            consume(offset, &bytes)?;
            offset += count as u64;
        }
        if <[u8; 32]>::from(hash.finalize()) != id.bytes()
            || file.file_len()? != u64::from(id.length())
        {
            return Err(StoreError::Integrity);
        }
        if persistence != ObjectPersistence::Durable {
            if sync == DirectorySync::Immediate || persistence == ObjectPersistence::Unverified {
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
        let mut state = inner.state()?;
        let entry = state.objects.get_mut(&id).ok_or(StoreError::Missing)?;
        entry.persistence =
            if persistence == ObjectPersistence::Durable || sync == DirectorySync::Immediate {
                ObjectPersistence::Durable
            } else {
                ObjectPersistence::FileSynced
            };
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
        self.put_extent_bytes_with_sync(id, bytes, DirectorySync::Immediate)
    }

    pub(super) fn put_extent_bytes_for_image(
        &self,
        id: ExtentId,
        bytes: &[u8],
    ) -> Result<(), StoreError> {
        self.put_extent_bytes_with_sync(id, bytes, DirectorySync::ImagePublication)
    }

    fn put_extent_bytes_with_sync(
        &self,
        id: ExtentId,
        bytes: &[u8],
        sync: DirectorySync,
    ) -> Result<(), StoreError> {
        if bytes.len() != id.length() as usize || ExtentId::of(bytes)? != id {
            return Err(StoreError::Integrity);
        }
        self.put_extent_with(id, sync, |file| {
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
        self.put_extent_with(id, DirectorySync::Immediate, |file| {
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

    fn put_extent_with(
        &self,
        id: ExtentId,
        sync: DirectorySync,
        write: impl FnOnce(&mut HostFile) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let exists = self.inner.state()?.objects.contains_key(&id);
        if exists && !self.discard_incomplete_object(id)? {
            return read_object_with_sync(&self.inner, id, sync, |_, _| Ok(()));
        }
        {
            let mut state = self.inner.state()?;
            let bytes = state
                .bytes
                .checked_add(u64::from(id.length()))
                .ok_or(StoreError::Limit)?;
            if bytes > self.inner.limits.max_bytes
                || state.objects.len() >= self.inner.limits.max_objects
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
        let result = (|| {
            if file.file_len()? != 0 {
                return Err(StoreError::Integrity);
            }
            write(&mut file)?;
            file.sync_all()?;
            let proof = crate::extent::file::verify_file(&mut file, id)?;
            if sync == DirectorySync::Immediate {
                self.inner.filesystem.sync_all(&self.inner.directory)?;
            }
            Ok(proof)
        })();
        drop(file);
        let proof = match result {
            Ok(proof) => proof,
            Err(error) => {
                let error = self.cleanup_created(&path, error)?;
                let mut state = self.inner.state()?;
                let entry = state.objects.remove(&id).ok_or(StoreError::Missing)?;
                state.bytes -= entry.bytes;
                return Err(error);
            }
        };
        let mut state = self.inner.state()?;
        let entry = state.objects.get_mut(&id).ok_or(StoreError::Missing)?;
        entry.persistence = if sync == DirectorySync::Immediate {
            ObjectPersistence::Durable
        } else {
            ObjectPersistence::FileSynced
        };
        entry.read_proof = Some(proof);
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
        self.stage_with_sync(manifest, DirectorySync::Immediate, true)
    }

    /// One bounded image operation already owns the inventory mutation lane.
    /// No data or root seal escapes before its common directory barrier. The
    /// intermediate file observations cannot satisfy seal_root or cached reads.
    pub(super) fn seal_prepared_image_root(
        &self,
        manifest: ExtentManifest,
        transient: bool,
    ) -> Result<SealedRoot, StoreError> {
        let view = self.stage_with_sync(manifest, DirectorySync::ImagePublication, !transient)?;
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
                entry.persistence != ObjectPersistence::Unverified
                    && entry.bytes == u64::from(id.length())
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

    fn stage_with_sync(
        &self,
        manifest: ExtentManifest,
        sync: DirectorySync,
        retained: bool,
    ) -> Result<RootView, StoreError> {
        let bytes = manifest.encode()?;
        let reference = ExtentRootReference::new(manifest.root(), bytes.len() as u32)?;
        let path = self.inner.directory.join(root_name(reference.root));
        let exists = self.inner.state()?.roots.contains_key(&reference.root)
            && !self.discard_stale_root(reference)?;
        if exists {
            let data = match sync {
                DirectorySync::Immediate => self.read_root_synced(reference)?,
                DirectorySync::ImagePublication => self.read_root_for_image(reference)?,
            };
            self.inner
                .state()?
                .roots
                .get_mut(&reference.root)
                .ok_or(StoreError::Missing)?
                .data = Some(data.clone());
            return self.view(reference, data);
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
                || state.roots.len() >= self.inner.limits.max_roots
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
            file.sync_all()?;
            // Read the owned destination, not a pathname which might replace it.
            let mut observed = Vec::with_capacity(bytes.len());
            while observed.len() < bytes.len() {
                let count = (bytes.len() - observed.len()).min(65536);
                let next = file.read_exact_at(observed.len() as u64, count)?;
                if next.len() != count {
                    return Err(StoreError::Integrity);
                }
                observed.extend_from_slice(&next);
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
        drop(file);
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
        {
            let mut state = self.inner.state()?;
            let entry = state
                .roots
                .get_mut(&reference.root)
                .ok_or(StoreError::Missing)?;
            entry.persisted = sync == DirectorySync::Immediate;
            entry.data = Some(data.clone());
        }
        self.view(reference, data)
    }
}
