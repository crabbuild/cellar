// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One durable extent inventory per node. Cell/root handles share this owner;
//! closing them never refunds files that remain on disk. Root selection and
//! native acknowledgement authority belong to the host, not this inventory.

mod image;
mod inventory;
mod owed;
mod publication;
mod read;
mod reclaim;
mod workspace;

pub use image::{ImageRootUpdate, PreparedImageRoot, RootApplyWork, SealedImageRoot};
pub use owed::{ExtentBarrier, ExtentSync};
pub use workspace::{NodeWorkspace, WorkspaceBounds, WorkspaceCleanup};

use super::{
    file::{ExtentDownload, VerifiedBlocks},
    image::{CacheLimits, ExtentImage, ExtentSource},
    tree::{ExtentId, ExtentManifest, ImageRoot, RootError, MAX_MANIFEST_BYTES},
};
use crate::{
    host::{FileSystem, HostFile, HostFileLock},
    stream_snapshot::{self, ScratchPool},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    path::{Path, PathBuf},
    sync::{Arc, Condvar, Mutex, MutexGuard, Weak},
};

#[derive(Clone, Copy, Debug)]
pub struct NodeExtentLimits {
    pub max_bytes: u64,
    /// Also bounds retained read proofs: at most 2 KiB of block hashes per
    /// object, shared with readers. Reader root pins prevent object reclamation.
    pub max_objects: usize,
    pub max_roots: usize,
    /// Total extent slots described by retained root files, not SQLite pages.
    pub max_root_extents: usize,
    pub max_references: usize,
    /// Live or quarantined disposable SQLite directories sharing this budget.
    pub max_workspaces: usize,
}

impl Default for NodeExtentLimits {
    fn default() -> Self {
        Self {
            max_bytes: 64 * 1024 * 1024 * 1024,
            max_objects: 16384,
            max_roots: 4096,
            max_root_extents: 262144,
            max_references: 16384,
            max_workspaces: 256,
        }
    }
}

impl NodeExtentLimits {
    pub fn validate(self) -> Result<(), StoreError> {
        if self.max_bytes == 0
            || self.max_objects == 0
            || self.max_roots == 0
            || self.max_root_extents == 0
            || self.max_references == 0
            || !(1..=1024).contains(&self.max_workspaces)
        {
            return Err(StoreError::Limit);
        }
        Ok(())
    }
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("node extent capacity is exhausted or invalid")]
    Limit,
    #[error("unrecognized node extent inventory")]
    Layout,
    #[error("extent/root is missing")]
    Missing,
    #[error("extent closure is not independently verified locally")]
    Unverified,
    #[error("complete authoritative root references have not been reconstructed")]
    Unreconciled,
    #[error("node extent mutation is already in progress")]
    Busy,
    #[error("node extent inventory is quarantined; close and recover it")]
    Quarantined,
    #[error("extent/root content differs from its identity")]
    Integrity,
    #[error("extent metadata: {0}")]
    Root(#[from] RootError),
    #[error("extent image apply: {0}")]
    Apply(#[from] crate::apply::ApplyError),
    #[error("extent bytes: {0}")]
    Extent(#[from] stream_snapshot::Error),
    #[error("extent inventory I/O: {0}")]
    Io(#[from] io::Error),
    #[error("extent operation failed ({operation}); cleanup also failed: {cleanup}")]
    Cleanup {
        operation: Box<StoreError>,
        cleanup: io::Error,
    },
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NodeExtentUsage {
    pub bytes: u64,
    pub objects: usize,
    pub roots: usize,
    pub root_extents: usize,
    pub workspace_bytes: u64,
    pub workspaces: usize,
    pub busy: bool,
    pub quarantined: bool,
}

/// Exact metadata reference supplied by an authenticated native marker or
/// archive. It supplies no permission to publish, vote or serve a cell.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExtentRootReference {
    root: ImageRoot,
    length: u32,
}

impl ExtentRootReference {
    pub fn new(root: ImageRoot, length: u32) -> Result<Self, StoreError> {
        if !(112..=MAX_MANIFEST_BYTES as u32).contains(&length)
            || !(length - 112).is_multiple_of(32)
        {
            return Err(StoreError::Layout);
        }
        Ok(Self { root, length })
    }

    pub fn root(self) -> ImageRoot {
        self.root
    }

    pub fn encoded_length(self) -> u32 {
        self.length
    }
}

// Written, FileSynced and Durable all follow full independent identity
// verification. Written still owes its file sync, which an image publication
// defers to its seal, or a deferred seal to the inventory's owed set. Only
// Durable includes the completed directory barrier, and only Durable supplies
// a local closure seal that needs no settle. Reopening or a failed read clears
// observations. Variants are ordered by completed barriers: a settle outside
// the mutation lane may complete them while a verifier reads, so a successful
// read only raises an observation.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ObjectPersistence {
    Unverified,
    Written,
    FileSynced,
    Durable,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DirectorySync {
    Immediate,
    ImagePublication,
    /// An image publication whose file syncs and directory barrier join the
    /// inventory's owed set instead of completing before its seal.
    Deferred,
}

struct ObjectEntry {
    bytes: u64,
    persistence: ObjectPersistence,
    read_proof: Option<Arc<VerifiedBlocks>>,
}

struct RootData {
    manifest: ExtentManifest,
    objects: BTreeSet<ExtentId>,
}

struct RootEntry {
    bytes: u64,
    slots: usize,
    retained: bool,
    // Only this open owner's completed file and directory barriers. Bytes are
    // still read and checked before another seal; restart clears this observation.
    persisted: bool,
    token: Arc<()>,
    data: Option<Arc<RootData>>,
}

struct ReferenceEntry {
    revision: u64,
    reference: ExtentRootReference,
    active: bool,
}

#[derive(Default)]
struct State {
    objects: BTreeMap<ExtentId, ObjectEntry>,
    roots: BTreeMap<ImageRoot, RootEntry>,
    references: BTreeMap<[u8; 32], ReferenceEntry>,
    workspaces: BTreeMap<[u8; 32], u64>,
    bytes: u64,
    root_extents: usize,
    // Unlinked names remain charged through the directory barrier. A new
    // publication at the same name must acquire its own independent charge.
    deleting_roots: usize,
    deleting_objects: usize,
    // Exclusive operations (durable writes, collection, reconciliation) and
    // serialized deferred image publications share one gate. Publications
    // may overlap each other; an exclusive operation drains them first and
    // a waiting exclusive operation blocks new publications.
    exclusive_busy: bool,
    exclusive_waiters: usize,
    active_publications: usize,
    reconciling: bool,
    // Content-addressed names an overlapping publication is creating or
    // rechecking. A second publisher of the same name waits for the first.
    inflight_objects: BTreeSet<ExtentId>,
    inflight_roots: BTreeSet<ImageRoot>,
    quarantined: bool,
    references_reconciled: bool,
    reclaim_scan_needed: bool,
    owed: owed::Owed,
}

const MAX_POOLED_BUFFERS: usize = 16;

struct Inner {
    directory: PathBuf,
    filesystem: Arc<dyn FileSystem>,
    limits: NodeExtentLimits,
    state: Mutex<State>,
    idle: Condvar,
    deletions: workspace::Deletions,
    disposable: Option<workspace::Disposable>,
    workspace_released: tokio::sync::watch::Sender<()>,
    serialized: bool,
    // The newest owed generation whose syncs and directory barrier completed.
    settled: std::sync::atomic::AtomicU64,
    // Coordinates one generation at a time. Taken before the inventory
    // state lock, never inside it or across file I/O.
    settling: Mutex<owed::Turn>,
    sync_progress: Condvar,
    // Bounded reusable 4 MiB extent scratch buffers to avoid per-commit
    // mmap/munmap churn and cross-CPU TLB shootdowns.
    scratch_buffers: Mutex<Vec<Vec<u8>>>,
    _lock: HostFileLock,
}

impl Inner {
    fn state(&self) -> Result<MutexGuard<'_, State>, StoreError> {
        self.state.lock().map_err(|_| StoreError::Quarantined)
    }

    fn quarantine(&self) {
        self.state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .quarantined = true;
        self.workspace_released.send_replace(());
    }

    fn checked_file(&self, path: &Path, length: u64) -> Result<HostFile, StoreError> {
        let metadata = self.filesystem.symlink_metadata(path)?;
        if !metadata.is_file || metadata.len != length {
            return Err(StoreError::Integrity);
        }
        let mut file = self.filesystem.open_immutable_extent(path)?;
        if file.file_len()? != length {
            return Err(StoreError::Integrity);
        }
        Ok(file)
    }
}

/// One owner must be shared by all groups using this node directory/budget.
/// Its complete inventory survives cell/view closure and is rediscovered under
/// an exclusive directory lock at restart. No newest-file selection is used.
#[derive(Clone)]
pub struct NodeExtentStore {
    inner: Arc<Inner>,
}

/// Counter metadata only. Keeping an observer cannot retain the node's files
/// or exclusive inventory lock after all physical owners have exited.
#[derive(Clone)]
pub struct NodeExtentObserver(Weak<Inner>);

impl NodeExtentObserver {
    pub fn capture(&self) -> Option<(NodeExtentUsage, NodeExtentLimits)> {
        let store = NodeExtentStore {
            inner: self.0.upgrade()?,
        };
        Some((store.usage().ok()?, store.inner.limits))
    }
}

impl NodeExtentStore {
    pub fn observer(&self) -> NodeExtentObserver {
        NodeExtentObserver(Arc::downgrade(&self.inner))
    }

    /// Compare exact open inventory owners without granting access or doing I/O.
    pub fn same_inventory(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    /// Check the physical owner of a complete image seal without doing I/O.
    /// A matching root identity in another inventory is not a local seal.
    pub fn owns_image(&self, image: &SealedImageRoot) -> bool {
        Arc::ptr_eq(&self.inner, &image.view().inner)
    }

    /// Borrow a reusable 4 MiB extent workspace buffer from this store's
    /// bounded scratch pool. Returning the guard recycles the virtual mapping
    /// without retaining buffers after the store closes.
    pub fn acquire_buffer(&self) -> ExtentBuffer {
        let bytes = self
            .inner
            .scratch_buffers
            .lock()
            .ok()
            .and_then(|mut pool| pool.pop())
            .unwrap_or_else(|| vec![0u8; super::tree::EXTENT_BYTES as usize]);
        ExtentBuffer {
            inner: self.inner.clone(),
            bytes,
        }
    }
}

/// Reusable 4 MiB extent scratch buffer leased from a [`NodeExtentStore`].
pub struct ExtentBuffer {
    inner: Arc<Inner>,
    bytes: Vec<u8>,
}

impl std::ops::Deref for ExtentBuffer {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.bytes
    }
}

impl std::ops::DerefMut for ExtentBuffer {
    fn deref_mut(&mut self) -> &mut [u8] {
        &mut self.bytes
    }
}

impl Drop for ExtentBuffer {
    fn drop(&mut self) {
        if self.bytes.len() != super::tree::EXTENT_BYTES as usize {
            return;
        }
        if let Ok(mut pool) = self.inner.scratch_buffers.lock() {
            if pool.len() < MAX_POOLED_BUFFERS {
                pool.push(std::mem::take(&mut self.bytes));
            }
        }
    }
}

struct Operation {
    inner: Arc<Inner>,
    exclusive: bool,
    complete: bool,
}

impl Operation {
    fn finish(mut self) -> Result<(), StoreError> {
        let notify = {
            let mut state = self.inner.state()?;
            if self.exclusive {
                state.exclusive_busy = false;
                state.reconciling = false;
                true
            } else {
                state.active_publications -= 1;
                state.active_publications == 0
            }
        };
        self.complete = true;
        if notify {
            self.inner.idle.notify_all();
        }
        Ok(())
    }
}

impl Drop for Operation {
    fn drop(&mut self) {
        if !self.complete {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            state.quarantined = true;
            if self.exclusive {
                state.exclusive_busy = false;
                state.reconciling = false;
            } else {
                state.active_publications = state.active_publications.saturating_sub(1);
            }
            drop(state);
            self.inner.idle.notify_all();
            self.inner.workspace_released.send_replace(());
        }
    }
}

pub(super) struct InflightObject {
    inner: Arc<Inner>,
    id: ExtentId,
}

impl Drop for InflightObject {
    fn drop(&mut self) {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        state.inflight_objects.remove(&self.id);
        drop(state);
        self.inner.idle.notify_all();
    }
}

pub(super) struct InflightRoot {
    inner: Arc<Inner>,
    root: ImageRoot,
}

impl Drop for InflightRoot {
    fn drop(&mut self) {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        state.inflight_roots.remove(&self.root);
        drop(state);
        self.inner.idle.notify_all();
    }
}

impl NodeExtentStore {
    fn begin(&self) -> Result<Operation, StoreError> {
        self.start(false, false)
    }

    fn begin_read(&self) -> Result<Operation, StoreError> {
        self.start(true, false)
    }

    /// Shared publication lane for serialized deferred image publications and
    /// rechecks. Concurrent publications run in parallel with per-key in-flight
    /// deduplication; exclusive operations (collection, durable seals, reference
    /// reconciliation) drain active publications first. Non-serialized stores
    /// preserve the strict single-operation `StoreError::Busy` contract.
    fn begin_publication(&self) -> Result<Operation, StoreError> {
        if !self.inner.serialized {
            return self.start(false, false);
        }
        let mut state = self.inner.state()?;
        loop {
            if state.quarantined {
                return Err(StoreError::Quarantined);
            }
            if !state.exclusive_busy && state.exclusive_waiters == 0 {
                break;
            }
            state = self
                .inner
                .idle
                .wait(state)
                .map_err(|_| StoreError::Quarantined)?;
        }
        state.active_publications += 1;
        Ok(Operation {
            inner: self.inner.clone(),
            exclusive: false,
            complete: false,
        })
    }

    pub(super) fn lock_inflight_object(&self, id: ExtentId) -> Result<InflightObject, StoreError> {
        let mut state = self.inner.state()?;
        loop {
            if state.quarantined {
                return Err(StoreError::Quarantined);
            }
            if !state.inflight_objects.contains(&id) {
                break;
            }
            state = self
                .inner
                .idle
                .wait(state)
                .map_err(|_| StoreError::Quarantined)?;
        }
        state.inflight_objects.insert(id);
        Ok(InflightObject {
            inner: self.inner.clone(),
            id,
        })
    }

    pub(super) fn lock_inflight_root(&self, root: ImageRoot) -> Result<InflightRoot, StoreError> {
        let mut state = self.inner.state()?;
        loop {
            if state.quarantined {
                return Err(StoreError::Quarantined);
            }
            if !state.inflight_roots.contains(&root) {
                break;
            }
            state = self
                .inner
                .idle
                .wait(state)
                .map_err(|_| StoreError::Quarantined)?;
        }
        state.inflight_roots.insert(root);
        Ok(InflightRoot {
            inner: self.inner.clone(),
            root,
        })
    }

    /// Acquire the exclusive lane. A collector also waits until another
    /// collector's unlinked names are durable, so it cannot delete objects
    /// before their root deletion is.
    fn start(&self, allow_quarantine: bool, collector: bool) -> Result<Operation, StoreError> {
        let deleting =
            |state: &State| collector && (state.deleting_roots != 0 || state.deleting_objects != 0);
        let mut state = self.inner.state()?;
        if state.quarantined && !allow_quarantine {
            return Err(StoreError::Quarantined);
        }
        if !self.inner.serialized {
            if state.exclusive_busy || state.active_publications > 0 || deleting(&state) {
                return Err(StoreError::Busy);
            }
            state.exclusive_busy = true;
            return Ok(Operation {
                inner: self.inner.clone(),
                exclusive: true,
                complete: false,
            });
        }
        // Writer priority: new publications wait behind this exclusive caller.
        state.exclusive_waiters += 1;
        loop {
            if state.quarantined && !allow_quarantine {
                state.exclusive_waiters -= 1;
                drop(state);
                self.inner.idle.notify_all();
                return Err(StoreError::Quarantined);
            }
            if !state.exclusive_busy && state.active_publications == 0 && !deleting(&state) {
                break;
            }
            // A bounded native blocking owner may wait for another physical
            // operation. No state mutex remains held during its I/O or wait.
            state = self
                .inner
                .idle
                .wait(state)
                .map_err(|_| StoreError::Quarantined)?;
        }
        state.exclusive_waiters -= 1;
        state.exclusive_busy = true;
        Ok(Operation {
            inner: self.inner.clone(),
            exclusive: true,
            complete: false,
        })
    }

    pub fn usage(&self) -> Result<NodeExtentUsage, StoreError> {
        let state = self.inner.state()?;
        Ok(NodeExtentUsage {
            bytes: state.bytes,
            objects: state.objects.len() + state.deleting_objects,
            roots: state.roots.len() + state.deleting_roots,
            root_extents: state.root_extents,
            workspace_bytes: state.workspaces.values().sum(),
            workspaces: state.workspaces.len(),
            busy: state.exclusive_busy || state.active_publications > 0,
            quarantined: state.quarantined,
        })
    }

    fn view(
        &self,
        reference: ExtentRootReference,
        data: Arc<RootData>,
    ) -> Result<RootView, StoreError> {
        let state = self.inner.state()?;
        let root = state
            .roots
            .get(&reference.root)
            .ok_or(StoreError::Missing)?;
        Ok(RootView {
            inner: self.inner.clone(),
            reference,
            data,
            _token: root.token.clone(),
        })
    }
}

/// Authenticated metadata and a pinned local byte source. Existing objects are
/// verified on demand after restart. This is deliberately not a local closure
/// seal; missing data fails the read and cannot become zero-filled SQLite data.
#[derive(Clone)]
pub struct RootView {
    inner: Arc<Inner>,
    reference: ExtentRootReference,
    data: Arc<RootData>,
    _token: Arc<()>,
}

impl RootView {
    pub fn reference(&self) -> ExtentRootReference {
        self.reference
    }

    pub fn manifest(&self) -> &ExtentManifest {
        &self.data.manifest
    }

    /// Read one complete dependency on the caller's blocking owner. The caller
    /// admits its at-most-4-MiB output before calling. No bytes escape until
    /// their full extent identity has matched; inventory membership alone is
    /// insufficient, including after this view was sealed or reopened.
    pub fn read_extent(&self, id: ExtentId) -> Result<Vec<u8>, StoreError> {
        if !self.data.objects.contains(&id) {
            return Err(StoreError::Missing);
        }
        let mut bytes = Vec::with_capacity(id.length() as usize);
        publication::read_object(&self.inner, id, |offset, chunk| {
            if offset != bytes.len() as u64
                || bytes
                    .len()
                    .checked_add(chunk.len())
                    .is_none_or(|end| end > id.length() as usize)
            {
                return Err(StoreError::Integrity);
            }
            bytes.extend_from_slice(chunk);
            Ok(())
        })?;
        Ok(bytes)
    }

    /// The caller owns this separate cache directory and scratch budget. Keep
    /// cache directories outside the durable inventory's flat namespace.
    pub fn image(
        &self,
        cache_directory: PathBuf,
        scratch: ScratchPool,
        limits: CacheLimits,
    ) -> Result<ExtentImage, StoreError> {
        Ok(ExtentImage::from_local(
            self.clone(),
            self.inner.filesystem.clone(),
            cache_directory,
            scratch,
            limits,
        )?)
    }
}

/// Returned only after the entire local object closure was verified and synced
/// and its exact metadata file/directory barriers completed, or, for a deferred
/// publication, after those syncs joined the owed set that its inventory's
/// barrier settles. Native authority and durable marker publication remain
/// separate host operations.
pub struct SealedRoot(RootView);

impl SealedRoot {
    pub fn view(&self) -> &RootView {
        &self.0
    }
}

impl ExtentSource for RootView {
    fn read_into(
        &self,
        id: ExtentId,
        download: &mut ExtentDownload,
    ) -> Result<(), stream_snapshot::Error> {
        if !self.data.objects.contains(&id) {
            return Err(stream_snapshot::Error::Invalid(
                "extent outside pinned root",
            ));
        }
        let result = publication::read_object(&self.inner, id, |offset, bytes| {
            download.append(offset, bytes).map_err(StoreError::from)
        });
        result.map_err(|error| stream_snapshot::Error::Io(io::Error::other(error)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[allow(clippy::disallowed_methods)]
    fn serialized_publication_gate_overlaps_and_drains_for_exclusive_ops() {
        let dir = tempfile::tempdir().unwrap();
        let store = NodeExtentStore::open_serialized(
            dir.path().join("store"),
            Arc::new(crate::DirectFileSystem),
            NodeExtentLimits::default(),
        )
        .unwrap();

        let pub1 = store.begin_publication().unwrap();
        let pub2 = store.begin_publication().unwrap();
        assert!(store.usage().unwrap().busy);

        // An exclusive operation waits until both active publications finish,
        // and writer priority prevents new publications from starving it.
        let exclusive_store = store.clone();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let exclusive = std::thread::spawn(move || {
            let op = exclusive_store.begin().unwrap();
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            op.finish().unwrap();
        });
        assert!(entered_rx
            .recv_timeout(std::time::Duration::from_millis(50))
            .is_err());

        pub1.finish().unwrap();
        assert!(entered_rx
            .recv_timeout(std::time::Duration::from_millis(50))
            .is_err());

        pub2.finish().unwrap();
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();

        // While exclusive holds the lane, a new publication waits until release.
        let waiting_store = store.clone();
        let (pub3_tx, pub3_rx) = std::sync::mpsc::channel();
        let waiting = std::thread::spawn(move || {
            let op = waiting_store.begin_publication().unwrap();
            pub3_tx.send(()).unwrap();
            op.finish().unwrap();
        });
        assert!(pub3_rx
            .recv_timeout(std::time::Duration::from_millis(50))
            .is_err());

        release_tx.send(()).unwrap();
        exclusive.join().unwrap();
        pub3_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        waiting.join().unwrap();
        assert!(!store.usage().unwrap().busy);
    }
}
