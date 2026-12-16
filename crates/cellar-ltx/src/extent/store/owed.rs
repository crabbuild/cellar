// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Syncs that deferred image publications owe this inventory. A deferred seal
//! is a verified closure whose files may still be lost with the page cache; the
//! host must settle its barrier before any durable record may select it.

use super::*;
use std::sync::atomic::Ordering;

/// Descriptors held open until their sync. A file whose sync already ran owes
/// only the directory barrier and holds no descriptor.
pub(super) enum OwedFile {
    Object(ExtentId, Option<HostFile>),
    Root(ImageRoot, Option<HostFile>),
}

#[derive(Default)]
pub(super) struct Owed {
    files: Vec<OwedFile>,
    // Registrations whose barrier a settle has not completed, including one in
    // progress. A name recreated after reclaim can be registered twice.
    objects: BTreeMap<ExtentId, usize>,
    roots: BTreeMap<ImageRoot, usize>,
    generation: u64,
}

// Bounds descriptors held between settles. A publication past it settles inline.
const MAX_OWED_FILES: usize = 1024;

fn release<K: Ord>(names: &mut BTreeMap<K, usize>, name: &K) {
    if let Some(count) = names.get_mut(name) {
        *count -= 1;
        if *count == 0 {
            names.remove(name);
        }
    }
}

impl Owed {
    pub(super) fn is_empty(&self) -> bool {
        self.objects.is_empty() && self.roots.is_empty()
    }

    pub(super) fn owes_object(&self, id: &ExtentId) -> bool {
        self.objects.contains_key(id)
    }

    pub(super) fn owes_root(&self, root: &ImageRoot) -> bool {
        self.roots.contains_key(root)
    }

    /// Record one publication's owed files; returns whether the set is full.
    pub(super) fn register(&mut self, files: Vec<OwedFile>) -> bool {
        for file in &files {
            match file {
                OwedFile::Object(id, _) => *self.objects.entry(*id).or_default() += 1,
                OwedFile::Root(root, _) => *self.roots.entry(*root).or_default() += 1,
            }
        }
        self.files.extend(files);
        self.generation += 1;
        self.files.len() >= MAX_OWED_FILES
    }
}

/// The owed syncs of one inventory at an observed generation. Settling covers
/// every publication registered at or before it, including other groups'.
#[derive(Clone)]
pub struct ExtentBarrier {
    inner: Arc<Inner>,
    generation: u64,
}

impl ExtentBarrier {
    pub fn settled(&self) -> bool {
        self.inner.settled.load(Ordering::Acquire) >= self.generation
    }

    /// Sync the owed files and the directory on the caller's blocking owner. A
    /// failed sync quarantines the inventory: no reopened descriptor can
    /// re-establish bytes that may already be lost.
    pub fn settle(&self) -> Result<(), StoreError> {
        settle_through(&self.inner, self.generation)
    }

    pub fn same_inventory(&self, store: &NodeExtentStore) -> bool {
        Arc::ptr_eq(&self.inner, &store.inner)
    }
}

impl NodeExtentStore {
    /// The barrier every deferred publication so far must settle before its
    /// root may become durable. Performs no I/O.
    pub fn barrier(&self) -> Result<ExtentBarrier, StoreError> {
        Ok(ExtentBarrier {
            inner: self.inner.clone(),
            generation: self.inner.state()?.owed.generation,
        })
    }

    /// Settle every owed sync when the closure of `manifest` includes one, so a
    /// seal that promises local durability can follow a deferred publication.
    pub(super) fn settle_closure(&self, manifest: &ExtentManifest) -> Result<(), StoreError> {
        let owed = {
            let state = self.inner.state()?;
            state.owed.owes_root(&manifest.root())
                || (0..manifest.geometry().extent_count()).any(|index| {
                    manifest
                        .extent(index)
                        .is_some_and(|id| state.owed.owes_object(&id))
                })
        };
        if owed {
            self.settle_owed()?;
        }
        Ok(())
    }

    pub(super) fn settle_owed(&self) -> Result<(), StoreError> {
        let generation = self.inner.state()?.owed.generation;
        settle_through(&self.inner, generation)
    }
}

fn settle_through(inner: &Inner, generation: u64) -> Result<(), StoreError> {
    if inner.settled.load(Ordering::Acquire) >= generation {
        return Ok(());
    }
    let _turn = inner.settling.lock().map_err(|_| StoreError::Quarantined)?;
    if inner.settled.load(Ordering::Acquire) >= generation {
        return Ok(());
    }
    let (mut files, through) = {
        let mut state = inner.state()?;
        if state.quarantined {
            return Err(StoreError::Quarantined);
        }
        (std::mem::take(&mut state.owed.files), state.owed.generation)
    };
    let synced = (|| {
        for file in &mut files {
            if let OwedFile::Object(_, Some(file)) | OwedFile::Root(_, Some(file)) = file {
                file.sync_all()?;
            }
        }
        if !files.is_empty() {
            inner.filesystem.sync_all(&inner.directory)?;
        }
        Ok::<_, io::Error>(())
    })();
    if let Err(error) = synced {
        inner.quarantine();
        return Err(error.into());
    }
    let mut state = inner.state()?;
    for file in &files {
        match file {
            OwedFile::Object(id, _) => {
                release(&mut state.owed.objects, id);
                if state.owed.owes_object(id) {
                    continue;
                }
                // A failed reader may have invalidated the object meanwhile;
                // only full verification restores it.
                if let Some(entry) = state.objects.get_mut(id) {
                    if matches!(
                        entry.persistence,
                        ObjectPersistence::Written | ObjectPersistence::FileSynced
                    ) {
                        entry.persistence = ObjectPersistence::Durable;
                    }
                }
            }
            OwedFile::Root(root, _) => {
                release(&mut state.owed.roots, root);
                if state.owed.owes_root(root) {
                    continue;
                }
                if let Some(entry) = state.roots.get_mut(root) {
                    entry.persisted = true;
                }
            }
        }
    }
    drop(state);
    inner.settled.fetch_max(through, Ordering::AcqRel);
    Ok(())
}
