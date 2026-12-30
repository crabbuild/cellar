// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::host::create_dir_all_durable;

pub(super) fn object_name(id: ExtentId) -> String {
    format!("e-{:08x}-{}", id.length(), hex(&id.bytes()))
}

pub(super) fn root_name(root: ImageRoot) -> String {
    format!("r-{}", hex(&root.bytes()))
}

fn hex(bytes: &[u8; 32]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn digest(text: &str) -> Result<[u8; 32], StoreError> {
    if text.len() != 64
        || !text
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(StoreError::Layout);
    }
    let mut bytes = [0; 32];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[index * 2..index * 2 + 2], 16)
            .map_err(|_| StoreError::Layout)?;
    }
    Ok(bytes)
}

fn lock_directory(
    filesystem: &dyn FileSystem,
    directory: &Path,
) -> Result<HostFileLock, StoreError> {
    let lock_path = directory.join("extents.lock");
    match filesystem.symlink_metadata(&lock_path) {
        Ok(m) if !m.is_file || m.len != 0 => return Err(StoreError::Layout),
        Ok(_) => (),
        Err(error) if error.kind() == io::ErrorKind::NotFound => (),
        Err(error) => return Err(error.into()),
    }
    let lock = filesystem.lock_file(&lock_path)?;
    filesystem.sync_all(&lock_path)?;
    filesystem.sync_all(directory)?;
    Ok(lock)
}

fn collect_workspace(
    paths: &mut Vec<PathBuf>,
    parent: &Path,
    name: &str,
    is_dir: bool,
    limit: usize,
) -> Result<(), StoreError> {
    let id = digest(name.strip_prefix("w-").ok_or(StoreError::Layout)?)?;
    if workspace::name(&id) != name || !is_dir {
        return Err(StoreError::Layout);
    }
    if paths.len() >= limit {
        return Err(StoreError::Limit);
    }
    paths.push(parent.join(name));
    Ok(())
}

impl NodeExtentStore {
    /// Inventory names and lengths only. No data extent is scanned at startup,
    /// and no filename chooses an authoritative root. Partial known files stay
    /// charged until explicit reclamation after the host supplies its references.
    pub fn open(
        directory: PathBuf,
        filesystem: Arc<dyn FileSystem>,
        limits: NodeExtentLimits,
    ) -> Result<Self, StoreError> {
        Self::open_with_admission(directory, filesystem, limits, false)
    }

    /// Serialize image operations from bounded blocking owners sharing one
    /// node inventory. Disposable workspace directories have independent IDs
    /// and share the byte ledger without taking the exclusive lane; deferred
    /// image publications share a concurrent publication gate with per-key
    /// in-flight deduplication while exclusive operations (collection, durable
    /// seals, reference reconciliation) drain active publications first.
    /// Waiting operations retain their caller's admission and must be joined
    /// at shutdown. Never call this mode on an async executor.
    ///
    /// An optional pre-provisioned `disposable` child is exclusively locked
    /// and used only for disposable or growing workspaces. It may be volatile.
    /// Durable creation and every published file stay on the main filesystem.
    pub fn open_serialized(
        directory: PathBuf,
        filesystem: Arc<dyn FileSystem>,
        limits: NodeExtentLimits,
    ) -> Result<Self, StoreError> {
        Self::open_with_admission(directory, filesystem, limits, true)
    }

    fn open_with_admission(
        directory: PathBuf,
        filesystem: Arc<dyn FileSystem>,
        limits: NodeExtentLimits,
        serialized: bool,
    ) -> Result<Self, StoreError> {
        limits.validate()?;
        create_dir_all_durable(filesystem.as_ref(), &directory)?;
        let lock = lock_directory(filesystem.as_ref(), &directory)?;
        let mut disposable = None;
        let mut state = State::default();
        let mut workspaces = Vec::new();
        for entry in filesystem.read_dir_iter(&directory)? {
            let entry = entry?;
            if entry.file_name == "extents.lock" {
                continue;
            }
            let name = entry.file_name.to_str().ok_or(StoreError::Layout)?;
            if !name.is_ascii() {
                return Err(StoreError::Layout);
            }
            let metadata = filesystem.symlink_metadata(&directory.join(name))?;
            if name.len() == 66 && name.starts_with("w-") {
                collect_workspace(
                    &mut workspaces,
                    &directory,
                    name,
                    entry.is_dir && metadata.is_dir,
                    limits.max_workspaces,
                )?;
                continue;
            }
            if serialized && name == "disposable" && entry.is_dir && metadata.is_dir {
                let path = directory.join(name);
                let scratch_lock = lock_directory(filesystem.as_ref(), &path)?;
                for child in filesystem.read_dir_iter(&path)? {
                    let child = child?;
                    if child.file_name == "extents.lock" {
                        continue;
                    }
                    let name = child.file_name.to_str().ok_or(StoreError::Layout)?;
                    let metadata = filesystem.symlink_metadata(&path.join(name))?;
                    collect_workspace(
                        &mut workspaces,
                        &path,
                        name,
                        child.is_dir && metadata.is_dir,
                        limits.max_workspaces,
                    )?;
                }
                disposable = Some(workspace::Disposable {
                    directory: path,
                    _lock: scratch_lock,
                    deletions: Default::default(),
                });
                continue;
            }
            if entry.is_dir || !metadata.is_file {
                return Err(StoreError::Layout);
            }
            let next_bytes = state
                .bytes
                .checked_add(metadata.len)
                .ok_or(StoreError::Limit)?;
            if next_bytes > limits.max_bytes {
                return Err(StoreError::Limit);
            }
            if name.len() == 75 && name.starts_with("e-") && &name[10..11] == "-" {
                let length =
                    u32::from_str_radix(&name[2..10], 16).map_err(|_| StoreError::Layout)?;
                let id = ExtentId::from_parts(digest(&name[11..])?, length)?;
                if object_name(id) != name || metadata.len > u64::from(id.length()) {
                    return Err(StoreError::Layout);
                }
                if state.objects.len() >= limits.max_objects {
                    return Err(StoreError::Limit);
                }
                state.objects.insert(
                    id,
                    ObjectEntry {
                        bytes: metadata.len,
                        persistence: ObjectPersistence::Unverified,
                        read_proof: None,
                    },
                );
            } else if name.len() == 66 && name.starts_with("r-") {
                if metadata.len > MAX_MANIFEST_BYTES as u64 {
                    return Err(StoreError::Layout);
                }
                if state.roots.len() >= limits.max_roots {
                    return Err(StoreError::Limit);
                }
                let root = ImageRoot::from_bytes(digest(&name[2..])?);
                let slots = metadata.len.saturating_sub(112).div_ceil(32) as usize;
                state.root_extents = state
                    .root_extents
                    .checked_add(slots)
                    .ok_or(StoreError::Limit)?;
                if state.root_extents > limits.max_root_extents {
                    return Err(StoreError::Limit);
                }
                state.roots.insert(
                    root,
                    RootEntry {
                        bytes: metadata.len,
                        slots,
                        retained: true,
                        persisted: false,
                        token: Arc::new(()),
                        data: None,
                    },
                );
            } else {
                return Err(StoreError::Layout);
            }
            state.bytes = next_bytes;
        }
        // Do not delete while enumerating: changing directory iteration offsets
        // could skip an immutable object and undercount the recovered inventory.
        for path in &workspaces {
            workspace::discard(filesystem.as_ref(), path)?;
        }
        if !workspaces.is_empty() {
            if let Some(scratch) = &disposable {
                filesystem.sync_all(&scratch.directory)?;
            }
            filesystem.sync_all(&directory)?;
        }
        Ok(Self {
            inner: Arc::new(Inner {
                directory,
                filesystem,
                limits,
                state: Mutex::new(state),
                idle: Condvar::new(),
                deletions: Default::default(),
                disposable,
                workspace_released: tokio::sync::watch::channel(()).0,
                serialized,
                settled: std::sync::atomic::AtomicU64::new(0),
                settling: Mutex::new(owed::Turn::Idle),
                sync_progress: Condvar::new(),
                scratch_buffers: Mutex::new(Vec::new()),
                _lock: lock,
            }),
        })
    }

    pub(super) fn read_root_file(
        &self,
        reference: ExtentRootReference,
    ) -> Result<Arc<RootData>, StoreError> {
        self.read_root(reference, None)
    }

    pub(super) fn read_root_synced(
        &self,
        reference: ExtentRootReference,
    ) -> Result<Arc<RootData>, StoreError> {
        self.read_root(reference, Some(DirectorySync::Immediate))
    }

    pub(super) fn read_root_for_image(
        &self,
        reference: ExtentRootReference,
    ) -> Result<Arc<RootData>, StoreError> {
        self.read_root(reference, Some(DirectorySync::ImagePublication))
    }

    fn read_root(
        &self,
        reference: ExtentRootReference,
        sync: Option<DirectorySync>,
    ) -> Result<Arc<RootData>, StoreError> {
        let result = self.read_root_inner(reference, sync);
        if result.is_err() {
            if let Some(entry) = self.inner.state()?.roots.get_mut(&reference.root) {
                entry.persisted = false;
            }
        }
        result
    }

    fn read_root_inner(
        &self,
        reference: ExtentRootReference,
        sync: Option<DirectorySync>,
    ) -> Result<Arc<RootData>, StoreError> {
        let persisted = {
            let state = self.inner.state()?;
            let entry = state
                .roots
                .get(&reference.root)
                .ok_or(StoreError::Missing)?;
            if entry.bytes != u64::from(reference.length) {
                return Err(StoreError::Integrity);
            }
            entry.persisted
        };
        let path = self.inner.directory.join(root_name(reference.root));
        let mut file = self
            .inner
            .checked_file(&path, u64::from(reference.length))?;
        let len = reference.length as usize;
        let mut bytes = vec![0u8; len];
        let mut offset = 0usize;
        while offset < len {
            let count = (len - offset).min(65536);
            file.read_exact_into_at(offset as u64, &mut bytes[offset..offset + count])?;
            offset += count;
        }
        if file.file_len()? != u64::from(reference.length) {
            return Err(StoreError::Integrity);
        }
        let manifest = ExtentManifest::decode(&bytes, reference.root)?;
        if let Some(sync) = sync.filter(|_| !persisted) {
            file.sync_all()?;
            if sync == DirectorySync::Immediate {
                self.inner.filesystem.sync_all(&self.inner.directory)?;
                self.inner
                    .state()?
                    .roots
                    .get_mut(&reference.root)
                    .ok_or(StoreError::Missing)?
                    .persisted = true;
            }
        }
        let mut objects = BTreeSet::new();
        for index in 0..manifest.geometry().extent_count() {
            objects.insert(manifest.extent(index).ok_or(StoreError::Layout)?);
        }
        Ok(Arc::new(RootData { manifest, objects }))
    }

    pub(super) fn load_root(
        &self,
        reference: ExtentRootReference,
    ) -> Result<Arc<RootData>, StoreError> {
        {
            let state = self.inner.state()?;
            let entry = state
                .roots
                .get(&reference.root)
                .ok_or(StoreError::Missing)?;
            if entry.bytes != u64::from(reference.length) {
                return Err(StoreError::Integrity);
            }
            if let Some(data) = &entry.data {
                return Ok(data.clone());
            }
        }
        let data = self.read_root_file(reference)?;
        self.inner
            .state()?
            .roots
            .get_mut(&reference.root)
            .ok_or(StoreError::Missing)?
            .data = Some(data.clone());
        Ok(data)
    }

    pub fn open_root(&self, reference: ExtentRootReference) -> Result<RootView, StoreError> {
        let operation = self.begin_read()?;
        let result = self
            .load_root(reference)
            .and_then(|data| self.view(reference, data));
        operation.finish()?;
        result
    }
}
