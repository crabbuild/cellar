// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Admission and physical ownership of disposable SQLite directories. These
//! files supply no image or recovery authority and are discarded on restart.

use super::*;
use std::sync::atomic::{AtomicU64, Ordering};

const WAL_STEP: u64 = 1024 * 1024;

const HOUSEKEEPING_BYTES: u64 = 16 * 1024 * 1024;
/// What an idle workspace keeps beside its owner's count: shared memory for a
/// recycled WAL, the lock file and directory entries.
const IDLE_BYTES: u64 = 1024 * 1024;
const CLEANUP_BATCHES: usize = 32;

enum CreationDurability {
    Durable,
    Disposable,
    Growing,
}

/// File-byte ceilings enforced by the caller's SQLite VFS and bounded capture.
/// SHM/control files have separate conservative headroom; this is not a kernel
/// filesystem quota or a measurement of allocated physical blocks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorkspaceBounds {
    pub image_bytes: u64,
    pub wal_bytes: u64,
    pub capture_bytes: u64,
}

impl WorkspaceBounds {
    /// Reserve all main, capture and housekeeping bytes, plus the first WAL
    /// window. The VFS must acquire each subsequent window before file growth.
    pub fn initial_reservation(self) -> Result<u64, StoreError> {
        Ok(self.reservation()? - self.wal_bytes.saturating_sub(WAL_STEP))
    }

    pub fn reservation(self) -> Result<u64, StoreError> {
        if !(512..=stream_snapshot::MAX_IMAGE_BYTES).contains(&self.image_bytes)
            || !self.image_bytes.is_multiple_of(512)
            || !(32..=512 * 1024 * 1024).contains(&self.wal_bytes)
            || !(1..=16 * 1024 * 1024 * 1024).contains(&self.capture_bytes)
        {
            return Err(StoreError::Limit);
        }
        self.image_bytes
            .checked_add(self.wal_bytes)
            .and_then(|bytes| bytes.checked_add(self.capture_bytes))
            .and_then(|bytes| bytes.checked_add(HOUSEKEEPING_BYTES))
            .ok_or(StoreError::Limit)
    }
}

/// Last-pin events for the blocking owner. A shared sync still covers the
/// caller's own deletion. No event grants admission or durability authority.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkspaceCleanup {
    Removing,
    WaitingForSync,
    Syncing,
    Complete,
    Failed,
}

// Mounted scratch has a separate lock and durability domain. A sync on
// this directory must never satisfy a deletion from the durable inventory.
pub(super) struct Disposable {
    pub(super) directory: PathBuf,
    pub(super) _lock: HostFileLock,
    pub(super) deletions: Deletions,
}

pub(super) struct Deletions {
    removed: AtomicU64,
    // Independent of inventory and publication. A failed or panicking sync
    // must not let another waiter refund an uncertain batch.
    synced: Mutex<Option<u64>>,
}

impl Default for Deletions {
    fn default() -> Self {
        Self {
            removed: AtomicU64::new(0),
            synced: Mutex::new(Some(0)),
        }
    }
}

impl Deletions {
    fn settle(
        &self,
        mut observe: impl FnMut(WorkspaceCleanup),
        sync: impl FnOnce() -> io::Result<()>,
    ) -> Result<(), StoreError> {
        let ticket = self
            .removed
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_add(1))
            .map_err(|_| StoreError::Limit)?
            + 1;
        observe(WorkspaceCleanup::WaitingForSync);
        let mut synced = self.synced.lock().map_err(|_| StoreError::Quarantined)?;
        if ticket <= synced.ok_or(StoreError::Quarantined)? {
            return Ok(());
        }
        // Snapshot BEFORE starting the barrier. A later removal needs a
        // subsequent sync, even if it finishes before this call returns.
        let through = self.removed.load(Ordering::Acquire);
        observe(WorkspaceCleanup::Syncing);
        *synced = None;
        sync()?;
        *synced = Some(through);
        Ok(())
    }
}

struct Directory {
    inner: Arc<Inner>,
    id: [u8; 32],
    path: PathBuf,
    bounds: WorkspaceBounds,
    charge: AtomicU64,
    /// The charge to restore before an idle workspace's files may grow, or zero
    /// while it is active. Changes only under the store's state lock.
    resumes: AtomicU64,
    separate: bool,
    observe: Option<Box<dyn FnMut(WorkspaceCleanup) + Send + Sync>>,
}

struct Cleanup<'a> {
    inner: &'a Inner,
    complete: bool,
}

impl Drop for Cleanup<'_> {
    fn drop(&mut self) {
        if !self.complete {
            self.inner.quarantine();
        }
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let mut cleanup = Cleanup {
            inner: &self.inner,
            complete: false,
        };
        // This is the last physical pin. SQLite/VFS and capture users must
        // retain one until their handles close. No inventory lock spans I/O.
        let result = (|| {
            let mut observe = |event| {
                if let Some(callback) = &mut self.observe {
                    callback(event);
                }
            };
            observe(WorkspaceCleanup::Removing);
            if let Err(error) = discard(self.inner.filesystem.as_ref(), &self.path) {
                observe(WorkspaceCleanup::Failed);
                return Err(error);
            }
            let (parent, deletions) = if self.separate {
                let scratch = self.inner.disposable.as_ref().ok_or(StoreError::Layout)?;
                (&scratch.directory, &scratch.deletions)
            } else {
                (&self.inner.directory, &self.inner.deletions)
            };
            let result = deletions.settle(&mut observe, || self.inner.filesystem.sync_all(parent));
            observe(if result.is_ok() {
                WorkspaceCleanup::Complete
            } else {
                WorkspaceCleanup::Failed
            });
            result?;
            let mut state = self.inner.state()?;
            let charge = self.charge.load(Ordering::Relaxed);
            if state.workspaces.get(&self.id) != Some(&charge) || state.bytes < charge {
                return Err(StoreError::Quarantined);
            }
            state.workspaces.remove(&self.id);
            state.bytes -= charge;
            drop(state);
            self.inner.workspace_released.send_replace(());
            Ok(())
        })();
        if result.is_err() {
            // Keep the complete reservation after partial cleanup or failed
            // directory sync. Reopening under the exclusive store lock owns
            // recovery; another cell cannot speculate that these bytes freed.
            self.inner.quarantine();
        }
        cleanup.complete = result.is_ok();
    }
}

/// A clone retains both the directory's complete reservation and the store's
/// exclusive lock. The last pin removes files, syncs deletion, then refunds.
/// Directory creation follows its creator's persistence contract. The open
/// store retains its exclusive lock and the complete reservation in either case.
/// This owner supplies no image or consensus authority.
/// Call only on the owning blocking domain, including dropping the last pin.
#[derive(Clone)]
pub struct NodeWorkspace(Arc<Directory>);

impl NodeWorkspace {
    /// Install before sharing the first pin. Observers must not reenter the store.
    pub fn observe_cleanup(
        &mut self,
        callback: impl FnMut(WorkspaceCleanup) + Send + Sync + 'static,
    ) -> Result<(), StoreError> {
        Arc::get_mut(&mut self.0).ok_or(StoreError::Busy)?.observe = Some(Box::new(callback));
        Ok(())
    }

    // High-water accounting survives truncation, failed writes and handle
    // recycling. Only final physical deletion refunds the accumulated charge.
    pub(crate) fn reserve_wal(&self, end: u64) -> Result<(), StoreError> {
        let bounds = self.bounds();
        if end > bounds.wal_bytes {
            return Err(StoreError::Limit);
        }
        let required = bounds.reservation()? - bounds.wal_bytes
            + (end.div_ceil(WAL_STEP) * WAL_STEP).min(bounds.wal_bytes);
        if required <= self.0.charge.load(Ordering::Acquire) {
            return Ok(());
        }
        let mut state = self.0.inner.state()?;
        if state.quarantined {
            return Err(StoreError::Quarantined);
        }
        if required <= self.0.charge.load(Ordering::Relaxed) {
            return Ok(());
        }
        if self.0.resumes.load(Ordering::Relaxed) != 0 {
            return Err(StoreError::Busy);
        }
        self.recharge(&mut state, required)
    }

    fn recharge(&self, state: &mut State, charge: u64) -> Result<(), StoreError> {
        let current = self.0.charge.load(Ordering::Relaxed);
        let bytes = state
            .bytes
            .checked_sub(current)
            .and_then(|bytes| bytes.checked_add(charge))
            .filter(|bytes| charge <= current || *bytes <= self.0.inner.limits.max_bytes)
            .ok_or(StoreError::Limit)?;
        let entry = state
            .workspaces
            .get_mut(&self.0.id)
            .filter(|entry| **entry == current)
            .ok_or(StoreError::Integrity)?;
        *entry = charge;
        state.bytes = bytes;
        self.0.charge.store(charge, Ordering::Release);
        Ok(())
    }

    /// Refund the reservation that a quiescent owner's files do not use. `used`
    /// counts the bytes of its main, WAL and capture files. No file may grow
    /// until `resume` succeeds; the VFS refuses WAL growth before then.
    pub fn idle(&self, used: u64) -> Result<(), StoreError> {
        let mut state = self.0.inner.state()?;
        let current = self.0.charge.load(Ordering::Relaxed);
        if self.0.resumes.load(Ordering::Relaxed) != 0 {
            return Err(StoreError::Busy);
        }
        let charge = used
            .checked_add(IDLE_BYTES)
            .ok_or(StoreError::Limit)?
            .min(current);
        self.recharge(&mut state, charge)?;
        self.0.resumes.store(current, Ordering::Relaxed);
        drop(state);
        self.0.inner.workspace_released.send_replace(());
        Ok(())
    }

    /// Reserve an idle workspace's whole charge again before its owner writes.
    /// A refusal leaves it idle and refunds nothing.
    pub fn resume(&self) -> Result<(), StoreError> {
        let mut state = self.0.inner.state()?;
        if state.quarantined {
            return Err(StoreError::Quarantined);
        }
        let charge = self.0.resumes.load(Ordering::Relaxed);
        if charge != 0 {
            self.recharge(&mut state, charge)?;
            self.0.resumes.store(0, Ordering::Relaxed);
        }
        Ok(())
    }

    pub fn directory(&self) -> &Path {
        &self.0.path
    }

    pub fn bounds(&self) -> WorkspaceBounds {
        self.0.bounds
    }

    /// A scheduling hint only. Leave room for an independent full-size
    /// maintenance writer even when ordinary commands grow incrementally.
    pub fn has_headroom(&self) -> bool {
        let inner = &self.0.inner;
        let Ok(charge) = self.bounds().reservation() else {
            return false;
        };
        inner.state().is_ok_and(|s| {
            !s.quarantined
                && s.workspaces.len() < inner.limits.max_workspaces
                && inner.limits.max_bytes.saturating_sub(s.bytes) >= charge
        })
    }

    pub fn filesystem(&self) -> Arc<dyn FileSystem> {
        self.0.inner.filesystem.clone()
    }

    /// Attach to every VFS file owner so closing a cell cannot refund an open
    /// SQLite main/WAL handle. This token grants no mutation or image authority.
    pub fn retention(&self) -> Arc<dyn Send + Sync> {
        self.0.clone()
    }
}

pub(super) fn name(id: &[u8; 32]) -> String {
    format!(
        "w-{}",
        id.iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    )
}

pub(super) fn discard(filesystem: &dyn FileSystem, path: &Path) -> Result<(), StoreError> {
    for _ in 0..CLEANUP_BATCHES {
        if filesystem.remove_dir_batch(path, 256)? {
            return Ok(());
        }
    }
    Err(StoreError::Limit)
}

impl NodeExtentStore {
    /// Reserve the entire working image/WAL/capture bound before creating its
    /// directory. The caller must enforce these ceilings before actual writes.
    /// All directories live inside this exclusively locked node inventory.
    /// Sync the child and owned parent before returning; this inventory's open
    /// already established its complete ancestor barriers.
    pub fn create_workspace(
        &self,
        id: [u8; 32],
        bounds: WorkspaceBounds,
    ) -> Result<NodeWorkspace, StoreError> {
        self.create_workspace_with_durability(id, bounds, CreationDurability::Durable)
    }

    /// Reserve and create disposable scratch without syncing its creation.
    /// The directory and its contents may disappear after a crash and must
    /// never supply recovery or publication authority. Captured bytes must be
    /// durably persisted elsewhere before acknowledgement. Reopen discards
    /// leftover workspaces before admitting new work.
    ///
    /// The complete reservation and exclusive node lock remain pinned through
    /// every physical user. Final release still removes the directory and syncs
    /// its deletion before refunding capacity; failure quarantines the store.
    pub fn create_disposable_workspace(
        &self,
        id: [u8; 32],
        bounds: WorkspaceBounds,
    ) -> Result<NodeWorkspace, StoreError> {
        self.create_workspace_with_durability(id, bounds, CreationDurability::Disposable)
    }

    /// Subscribe before attempting admission to cover a release racing the
    /// refusal. A notification is only a hint. Always recheck admission.
    pub fn workspace_releases(&self) -> tokio::sync::watch::Receiver<()> {
        self.inner.workspace_released.subscribe()
    }

    /// Disposable command scratch for use only with ExtentWorkspace::admitted.
    /// WAL growth beyond the initial window requires VFS admission.
    pub fn create_growing_workspace(
        &self,
        id: [u8; 32],
        bounds: WorkspaceBounds,
    ) -> Result<NodeWorkspace, StoreError> {
        self.create_workspace_with_durability(id, bounds, CreationDurability::Growing)
    }

    fn create_workspace_with_durability(
        &self,
        id: [u8; 32],
        bounds: WorkspaceBounds,
        durability: CreationDurability,
    ) -> Result<NodeWorkspace, StoreError> {
        let charge = if matches!(durability, CreationDurability::Growing) {
            bounds.initial_reservation()?
        } else {
            bounds.reservation()?
        };
        // Restart inventory is exclusive. During service only the final pin
        // and this reservation touch a disposable directory. Its ID and byte
        // charge are inserted atomically under the same lock as image charges.
        // It cannot contribute to the owed durability set. Keep the Busy
        // contract for non-serialized stores and serialize durable creation.
        let operation =
            if self.inner.serialized && !matches!(durability, CreationDurability::Durable) {
                None
            } else {
                Some(self.begin()?)
            };
        let scratch = self
            .inner
            .disposable
            .as_ref()
            .filter(|_| !matches!(durability, CreationDurability::Durable));
        let parent = scratch.map_or(&self.inner.directory, |root| &root.directory);
        let path = parent.join(name(&id));
        let result = (|| {
            {
                let mut state = self.inner.state()?;
                if state.quarantined {
                    return Err(StoreError::Quarantined);
                }
                if state.workspaces.contains_key(&id) {
                    return Err(StoreError::Busy);
                }
                let bytes = state
                    .bytes
                    .checked_add(charge)
                    .filter(|bytes| *bytes <= self.inner.limits.max_bytes)
                    .ok_or(StoreError::Limit)?;
                if state.workspaces.len() >= self.inner.limits.max_workspaces {
                    return Err(StoreError::Limit);
                }
                state.bytes = bytes;
                state.workspaces.insert(id, charge);
            }
            // Also quarantine on an unwinding filesystem callback when this
            // creation does not own the global inventory operation.
            let mut guard = Cleanup {
                inner: &self.inner,
                complete: false,
            };
            let created = (|| {
                match self.inner.filesystem.symlink_metadata(&path) {
                    Err(error) if error.kind() == io::ErrorKind::NotFound => (),
                    Err(error) => return Err(StoreError::Io(error)),
                    Ok(_) => return Err(StoreError::Layout),
                }
                self.inner.filesystem.create_dir_all(&path)?;
                if !self.inner.filesystem.symlink_metadata(&path)?.is_dir {
                    return Err(StoreError::Layout);
                }
                if matches!(durability, CreationDurability::Durable) {
                    self.inner.filesystem.sync_all(&path)?;
                    self.inner.filesystem.sync_all(&self.inner.directory)?;
                }
                Ok(())
            })();
            created?;
            let workspace = NodeWorkspace(Arc::new(Directory {
                inner: self.inner.clone(),
                id,
                path: path.clone(),
                bounds,
                charge: AtomicU64::new(charge),
                resumes: AtomicU64::new(0),
                separate: scratch.is_some(),
                observe: None,
            }));
            guard.complete = true;
            if self.inner.state()?.quarantined {
                return Err(StoreError::Quarantined);
            }
            Ok(workspace)
        })();
        if let Some(operation) = operation {
            operation.finish()?;
        }
        result
    }

    pub fn owns_workspace(&self, workspace: &NodeWorkspace) -> bool {
        Arc::ptr_eq(&self.inner, &workspace.0.inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[allow(clippy::disallowed_methods)]
    fn disposable_allocation_does_not_park_behind_unrelated_publication() {
        let dir = tempfile::tempdir().unwrap();
        let store = NodeExtentStore::open_serialized(
            dir.path().join("store"),
            Arc::new(crate::DirectFileSystem),
            NodeExtentLimits::default(),
        )
        .unwrap();
        let publication = store.begin().unwrap();
        let bounds = WorkspaceBounds {
            image_bytes: 4096,
            wal_bytes: 4096,
            capture_bytes: 4096,
        };
        let (send, receive) = std::sync::mpsc::channel();
        let writer = store.clone();
        let thread = std::thread::spawn(move || {
            let result = writer.create_disposable_workspace([1; 32], bounds);
            let _ = send.send(result);
        });
        let opened = receive.recv_timeout(std::time::Duration::from_secs(5));
        let usage = store.usage().unwrap();
        publication.finish().unwrap();
        thread.join().unwrap();
        let workspace = opened.unwrap().unwrap();
        assert!(usage.busy);
        assert_eq!(usage.workspace_bytes, bounds.reservation().unwrap());
        assert!(matches!(
            store.create_disposable_workspace([1; 32], bounds),
            Err(StoreError::Busy)
        ));
        drop(workspace);
        assert_eq!(store.usage().unwrap().workspace_bytes, 0);
        store.inner.quarantine();
        assert!(matches!(
            store.create_disposable_workspace([2; 32], bounds),
            Err(StoreError::Quarantined)
        ));
    }
}
