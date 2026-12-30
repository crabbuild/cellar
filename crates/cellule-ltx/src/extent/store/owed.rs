// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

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
    fn begin_turn(&mut self, next: usize, active: usize) -> Turn {
        Turn::Files {
            through: self.generation,
            files: std::mem::take(&mut self.files),
            next,
            active,
            ahead_next: 0,
            ahead_active: 0,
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

    /// Scheduling hint for callers that also owe independent I/O. A busy
    /// generation can change immediately. Always settle this barrier even
    /// when another owner currently holds all remaining work.
    pub fn would_wait(&self) -> bool {
        let Ok(turn) = self.inner.settling.try_lock() else {
            return false;
        };
        if self.settled() {
            return false;
        }
        match &*turn {
            Turn::Files {
                active,
                next,
                files,
                through,
                ahead_active,
                ..
            } => {
                *active + *ahead_active >= MAX_SYNC_OWNERS
                    || (*active != 0 && *next == files.len() && self.generation <= *through)
            }
            Turn::Directory {
                through, active, ..
            } => self.generation <= *through || *active >= MAX_SYNC_OWNERS - 1,
            Turn::Idle | Turn::Failed => false,
        }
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
const MAX_SYNC_OWNERS: usize = 4;

pub(super) enum Turn {
    Idle,
    Files {
        through: u64,
        files: Vec<OwedFile>,
        next: usize,
        active: usize,
        // While the final current files are syncing, spare owners may
        // claim later registrations. Never wait for those to sync this
        // generation's directory, or certify them with its proof.
        ahead_next: usize,
        ahead_active: usize,
    },
    // A helper for a later generation may already sync the prefix
    // of owed.files. Only the directory owner advances the frontier.
    Directory {
        through: u64,
        next: usize,
        active: usize,
    },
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

// Claim an original descriptor exactly once. Keep the name registered
// until its own directory barrier, including while the sync is in flight.
fn claim(files: &mut [OwedFile], next: &mut usize, active: &mut usize) -> Option<HostFile> {
    while let Some(entry) = files.get_mut(*next) {
        *next += 1;
        let file = match entry {
            OwedFile::Object(_, file) | OwedFile::Root(_, file) => file.take(),
        };
        if file.is_some() {
            *active += 1;
            return file;
        }
    }
    None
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
        let mut ahead_of = None;
        let file = match &mut *turn {
            Turn::Failed => return Err(StoreError::Quarantined),
            Turn::Idle => {
                let mut state = inner.state()?;
                if state.quarantined {
                    return Err(StoreError::Quarantined);
                }
                *turn = state.owed.begin_turn(0, 0);
                continue;
            }
            Turn::Files {
                files,
                next,
                active,
                through,
                ahead_next,
                ahead_active,
            } if *active + *ahead_active < MAX_SYNC_OWNERS => {
                let current = claim(files, next, active);
                if current.is_none() && *active > 0 && generation > *through {
                    let mut state = inner.state()?;
                    if state.quarantined {
                        return Err(StoreError::Quarantined);
                    }
                    ahead_of = Some(*through);
                    claim(&mut state.owed.files, ahead_next, ahead_active)
                } else {
                    current
                }
            }
            Turn::Directory {
                through,
                next,
                active,
            } if generation > *through && *active < MAX_SYNC_OWNERS - 1 => {
                // Registrations append under state. The current directory
                // sync can never certify any of these later files.
                let mut state = inner.state()?;
                if state.quarantined {
                    return Err(StoreError::Quarantined);
                }
                claim(&mut state.owed.files, next, active)
            }
            _ => None,
        };
        if let Some(mut file) = file {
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
            match &mut *turn {
                // The directory owner can move this claim into Directory
                // or promote it into the next Files turn during the sync.
                Turn::Files {
                    through,
                    ahead_active,
                    ..
                } if ahead_of == Some(*through) => {
                    *ahead_active -= 1;
                }
                Turn::Files { active, .. } | Turn::Directory { active, .. } => *active -= 1,
                _ => return Err(StoreError::Quarantined),
            }
            continue;
        }
        if let Turn::Files {
            through,
            files,
            active: 0,
            ahead_next,
            ahead_active,
            ..
        } = &mut *turn
        {
            let through = *through;
            let files = std::mem::take(files);
            *turn = Turn::Directory {
                through,
                next: *ahead_next,
                active: *ahead_active,
            };
            inner.sync_progress.notify_all();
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
            // Lock after I/O, before publishing. On any error release
            // the lock before SyncGuard quarantines and wakes waiters.
            let mut locked = inner.settling.lock().map_err(|_| StoreError::Quarantined)?;
            let Turn::Directory { next, active, .. } = *locked else {
                return Err(StoreError::Quarantined);
            };
            publish(inner, &files, through)?;
            *locked = if next == 0 {
                Turn::Idle
            } else {
                // Preserve both claimed offsets and outstanding I/O.
                // New registrations since the first claim join this turn.
                inner.state()?.owed.begin_turn(next, active)
            };
            guard.0 = None;
            turn = locked;
            inner.sync_progress.notify_all();
            continue;
        }
        turn = inner
            .sync_progress
            .wait(turn)
            .map_err(|_| StoreError::Quarantined)?;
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

#[cfg(test)]
#[path = "owed_tests.rs"]
mod tests;
