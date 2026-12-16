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
    fn begin_turn(&mut self) -> Turn {
        Turn::Files {
            through: self.generation,
            files: std::mem::take(&mut self.files),
            next: 0,
            active: 0,
        }
    }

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

/// Individual physical syncs performed by this caller inside a shared
/// barrier. A successful file or directory sync alone is not a settled root.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExtentSync {
    File,
    Directory,
    Complete,
    Failed,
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
        self.settle_observed(|_| {})
    }

    /// Report this owner's physical syncs, excluding other helpers' work.
    /// Observers must not block or reenter the inventory.
    pub fn settle_observed(&self, observe: impl FnMut(ExtentSync)) -> Result<(), StoreError> {
        settle_through(&self.inner, self.generation, observe)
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
        settle_through(&self.inner, generation, |_| {})
    }
}

// Already admitted blocking owners can share a generation. Neither new
// threads nor extra descriptors are required. An owner may be the only
// participant and must always be able to finish the entire turn by itself.
// A busy node can have dozens of groups waiting behind one generation.
// Let up to sixteen of their existing blocking owners drain that generation
// in parallel. Single-group traffic still uses only its own admitted owner.
const MAX_SYNC_OWNERS: usize = 16;

pub(super) enum Turn {
    Idle,
    Files {
        through: u64,
        files: Vec<OwedFile>,
        next: usize,
        active: usize,
    },
    Directory,
    Failed,
}

// A failed or unwinding filesystem callback must release every waiter. The
// inventory keeps its charges and cannot certify any part of this generation.
struct SyncGuard<'a>(Option<&'a Inner>);

impl Drop for SyncGuard<'_> {
    fn drop(&mut self) {
        let Some(inner) = self.0 else { return };
        inner.quarantine();
        let pending = {
            let mut turn = inner.settling.lock().unwrap_or_else(|e| e.into_inner());
            std::mem::replace(&mut *turn, Turn::Failed)
        };
        inner.sync_progress.notify_all();
        drop(pending);
    }
}

fn settle_through(
    inner: &Inner,
    generation: u64,
    mut observe: impl FnMut(ExtentSync),
) -> Result<(), StoreError> {
    if inner.settled.load(Ordering::Acquire) >= generation {
        return Ok(());
    }
    let mut turn = inner.settling.lock().map_err(|_| StoreError::Quarantined)?;
    loop {
        if inner.settled.load(Ordering::Acquire) >= generation {
            return Ok(());
        }
        match &mut *turn {
            Turn::Failed => return Err(StoreError::Quarantined),
            Turn::Idle => {
                let mut state = inner.state()?;
                if state.quarantined {
                    return Err(StoreError::Quarantined);
                }
                *turn = state.owed.begin_turn();
            }
            Turn::Files {
                files,
                next,
                active,
                ..
            } if *next < files.len() && *active < MAX_SYNC_OWNERS => {
                // Retain the name until the directory barrier, even when
                // another participant owns its only original descriptor.
                let file = match &mut files[*next] {
                    OwedFile::Object(_, file) | OwedFile::Root(_, file) => file.take(),
                };
                *next += 1;
                let Some(mut file) = file else { continue };
                *active += 1;
                drop(turn);
                let mut guard = SyncGuard(Some(inner));
                observe(ExtentSync::File);
                let result = file.sync_all();
                observe(if result.is_ok() {
                    ExtentSync::Complete
                } else {
                    ExtentSync::Failed
                });
                result?;
                drop(file);
                guard.0 = None;
                turn = inner.settling.lock().map_err(|_| StoreError::Quarantined)?;
                let Turn::Files { active, .. } = &mut *turn else {
                    return Err(StoreError::Quarantined);
                };
                *active -= 1;
            }
            Turn::Files {
                through,
                files,
                active: 0,
                ..
            } => {
                let through = *through;
                let files = std::mem::take(files);
                *turn = Turn::Directory;
                drop(turn);
                let mut guard = SyncGuard(Some(inner));
                observe(ExtentSync::Directory);
                let result = inner.filesystem.sync_all(&inner.directory);
                observe(if result.is_ok() {
                    ExtentSync::Complete
                } else {
                    ExtentSync::Failed
                });
                result?;
                publish(inner, &files, through)?;
                guard.0 = None;
                turn = inner.settling.lock().map_err(|_| StoreError::Quarantined)?;
                *turn = Turn::Idle;
                inner.sync_progress.notify_all();
                // The last helper may own a newer barrier. Only the
                // generation check at the top can release this caller.
                continue;
            }
            Turn::Directory | Turn::Files { .. } => {
                turn = inner
                    .sync_progress
                    .wait(turn)
                    .map_err(|_| StoreError::Quarantined)?;
            }
        }
    }
}

fn publish(inner: &Inner, files: &[OwedFile], through: u64) -> Result<(), StoreError> {
    let mut state = inner.state()?;
    for file in files {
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

#[test]
fn helping_an_earlier_turn_does_not_complete_a_newer_barrier() {
    let dir = tempfile::tempdir().unwrap();
    let store = NodeExtentStore::open_serialized(
        dir.path().join("store"),
        Arc::new(crate::DirectFileSystem),
        NodeExtentLimits::default(),
    )
    .unwrap();
    let register = |byte| {
        let bytes = vec![byte; 4096];
        store
            .put_deferred_extent_bytes(ExtentId::of(&bytes).unwrap(), &bytes)
            .unwrap();
        store.barrier().unwrap()
    };
    let first = register(1);
    // Freeze the first participant immediately after it detached the
    // registered descriptors. Force the later waiter to finish both turns.
    {
        let mut turn = store.inner.settling.lock().unwrap();
        *turn = store.inner.state().unwrap().owed.begin_turn();
    }
    let second = register(2);
    assert!(!first.settled() && !second.settled());
    second.settle().unwrap();
    assert!(first.settled());
    assert!(second.settled());
    assert!(store.inner.state().unwrap().owed.is_empty());
}
