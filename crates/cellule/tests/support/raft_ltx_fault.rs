// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Faults and trace points on actual image-file operations.
#![allow(clippy::disallowed_methods)]

use cellule_ltx::{
    DirectFileSystem, FileSystem, HostDirEntry, HostDirIterator, HostFile, HostFileIo,
    HostFileLock, HostMetadata,
};
use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

pub const BEFORE_IMAGE_SYNC: u8 = 1;
pub const AFTER_IMAGE_SYNC: u8 = 2;
pub const AFTER_IMAGE_WRITE: u8 = 10;
pub const AFTER_DIRECTORY_SYNC: u8 = 3;
pub const AFTER_MARKER_SYNC: u8 = 4;
pub const FAIL_IMAGE_SYNC: u8 = 5;
pub const FAIL_DIRECTORY_SYNC: u8 = 6;
pub const FAIL_AFTER_FINAL_CREATE: u8 = 7;
pub const FAIL_REMOVE: u8 = 8;
pub const AFTER_REMOVE: u8 = 9;
pub const FAIL_PACK_RENAME_BEFORE: u8 = 11;
pub const FAIL_PACK_RENAME_AFTER: u8 = 12;
pub const BEFORE_PACK_RENAME: u8 = 13;
pub const AFTER_PACK_RENAME: u8 = 14;
pub const AFTER_PACK_FRAME_WRITE: u8 = 15;
/// Fails the next file creation in the selected directory, before it exists.
pub const FAIL_FILE_CREATE: u8 = 16;

type ReadOpenHook = Arc<dyn Fn(&Path) -> io::Result<()> + Send + Sync>;

pub struct Faults {
    pub directory: PathBuf,
    pub mode: AtomicU8,
    pub fail_reads: AtomicBool,
    pub all_directory_files: AtomicBool,
    pub collision: AtomicBool,
    pub reads: AtomicUsize,
    /// An explicitly bounded set of physical files selected by the fixture.
    /// Ordinary fixtures pay no locking cost while this observation is absent.
    pub watched_reads: OnceLock<Arc<Mutex<BTreeMap<PathBuf, usize>>>>,
    pub image_creates: AtomicUsize,
    pub image_renames: AtomicUsize,
    pub private_ltx_readbacks: AtomicUsize,
    pub private_image_copies: AtomicUsize,
    pub corrupt_next_scratch_read: Arc<AtomicBool>,
    pub scratch_read_corruptions: AtomicUsize,
    pub events: Mutex<Vec<&'static str>>,
    pub image_seals: Mutex<Vec<PathBuf>>,
    pub synced_paths: Mutex<Vec<PathBuf>>,
    pub removed_paths: Mutex<Vec<PathBuf>>,
    pub before_directory_sync: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// The next file creation in the selected directory. Live apply creates its
    /// extents, roots, images and page packs there but defers their syncs.
    pub before_file_create: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    pub before_snapshot_close: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    pub read_open: Mutex<Option<ReadOpenHook>>,
    pub lock_open: Mutex<Option<ReadOpenHook>>,
    /// Selected private directory creation, before the real filesystem call.
    pub directory_create: Mutex<Option<ReadOpenHook>>,
    /// Selected disposable-file removal after its SQLite owner has closed.
    pub private_cleanup: Mutex<Option<ReadOpenHook>>,
    pub signal: Option<PathBuf>,
}

impl Faults {
    pub fn new(directory: PathBuf, signal: Option<PathBuf>) -> Arc<Self> {
        Arc::new(Self {
            directory,
            mode: AtomicU8::new(0),
            fail_reads: AtomicBool::new(false),
            all_directory_files: AtomicBool::new(false),
            collision: AtomicBool::new(false),
            reads: AtomicUsize::new(0),
            watched_reads: OnceLock::new(),
            image_creates: AtomicUsize::new(0),
            image_renames: AtomicUsize::new(0),
            private_ltx_readbacks: AtomicUsize::new(0),
            private_image_copies: AtomicUsize::new(0),
            corrupt_next_scratch_read: Arc::new(AtomicBool::new(false)),
            scratch_read_corruptions: AtomicUsize::new(0),
            events: Mutex::new(Vec::new()),
            image_seals: Mutex::new(Vec::new()),
            synced_paths: Mutex::new(Vec::new()),
            removed_paths: Mutex::new(Vec::new()),
            before_directory_sync: Mutex::new(None),
            before_file_create: Mutex::new(None),
            before_snapshot_close: Mutex::new(None),
            read_open: Mutex::new(None),
            lock_open: Mutex::new(None),
            directory_create: Mutex::new(None),
            private_cleanup: Mutex::new(None),
            signal,
        })
    }

    pub fn take(&self, mode: u8) -> bool {
        self.mode
            .compare_exchange(mode, 0, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    fn opening_read(&self, path: &Path) -> io::Result<()> {
        let hook = self.read_open.lock().unwrap().clone();
        hook.map_or(Ok(()), |hook| hook(path))
    }

    fn creating(&self, path: &Path) -> io::Result<()> {
        if path.parent() != Some(self.directory.as_path())
            || path
                .file_name()
                .is_some_and(|name| name == "LOCK" || name == "images.lock")
        {
            return Ok(());
        }
        let observe = self.before_file_create.lock().unwrap().take();
        if let Some(observe) = observe {
            observe();
        }
        if self.take(FAIL_FILE_CREATE) {
            return Err(io::Error::other("injected file creation failure"));
        }
        Ok(())
    }

    pub fn pause(&self) -> io::Result<()> {
        let signal = self
            .signal
            .as_ref()
            .ok_or_else(|| io::Error::other("missing child signal"))?;
        let mut file = std::fs::File::create(signal)?;
        std::io::Write::write_all(&mut file, b"reached")?;
        file.sync_all()?;
        loop {
            std::thread::park();
        }
    }

    fn event(&self, event: &'static str) {
        let mut events = self.events.lock().unwrap();
        assert!(events.len() < 4096, "fixture trace bound");
        events.push(event);
    }
}

pub struct FaultFileSystem {
    pub faults: Arc<Faults>,
}

struct File {
    inner: HostFile,
    path: PathBuf,
    faults: Arc<Faults>,
    image_output: bool,
}

impl Drop for File {
    fn drop(&mut self) {
        // The index spool is temporary too. Only hold the encoded snapshot's
        // final file close. Unarmed fixtures perform no extra filesystem I/O.
        if !self
            .path
            .extension()
            .is_some_and(|extension| extension == "scratch")
        {
            return;
        }
        let hook = {
            let mut hook = self.faults.before_snapshot_close.lock().unwrap();
            if hook.is_none()
                || !self
                    .inner
                    .read_exact_at(0, 4)
                    .is_ok_and(|bytes| bytes == b"LTX1")
            {
                return;
            }
            hook.take()
        };
        if let Some(hook) = hook {
            hook();
        }
    }
}

impl FaultFileSystem {
    fn wrap(&self, path: &Path, inner: HostFile, image_output: bool) -> HostFile {
        let image_output = image_output
            || (self.faults.all_directory_files.load(Ordering::Acquire)
                && path.parent() == Some(self.faults.directory.as_path())
                && path
                    .file_name()
                    .is_some_and(|name| name != "LOCK" && name != "images.lock"));
        HostFile::from_io(File {
            inner,
            path: path.into(),
            faults: self.faults.clone(),
            image_output,
        })
    }
}

impl HostFileIo for File {
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.inner.write_all(bytes)?;
        if self.path.extension().is_some_and(|s| s == "pending")
            && bytes.starts_with(b"CLRCGM01")
            && self.faults.take(AFTER_PACK_FRAME_WRITE)
        {
            self.faults.pause()?;
        }
        if self.image_output && self.faults.take(AFTER_IMAGE_WRITE) {
            self.faults.pause()?;
        }
        Ok(())
    }

    fn write_all_at(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        self.inner.write_all_at(offset, bytes)?;
        if self.image_output && self.faults.take(AFTER_IMAGE_WRITE) {
            self.faults.pause()?;
        }
        Ok(())
    }

    fn read_exact_at(&mut self, offset: u64, length: usize) -> io::Result<Vec<u8>> {
        self.faults.reads.fetch_add(1, Ordering::AcqRel);
        if let Some(watched) = self.faults.watched_reads.get() {
            if let Some(count) = watched.lock().unwrap().get_mut(&self.path) {
                *count += 1;
            }
        }
        if self
            .path
            .extension()
            .is_some_and(|extension| extension == "ltx")
            && self
                .path
                .components()
                .any(|part| part.as_os_str() == "private")
        {
            self.faults
                .private_ltx_readbacks
                .fetch_add(1, Ordering::AcqRel);
        }
        if self.faults.fail_reads.load(Ordering::Acquire) {
            return Err(io::Error::other("injected image read failure"));
        }
        let mut bytes = self.inner.read_exact_at(offset, length)?;
        if self
            .path
            .extension()
            .is_some_and(|extension| extension == "scratch")
            && !bytes.is_empty()
            && self
                .faults
                .corrupt_next_scratch_read
                .swap(false, Ordering::AcqRel)
        {
            bytes[0] ^= 1;
            self.faults
                .scratch_read_corruptions
                .fetch_add(1, Ordering::AcqRel);
        }
        Ok(bytes)
    }

    fn set_len(&mut self, length: u64) -> io::Result<()> {
        self.inner.set_len(length)
    }

    fn file_len(&mut self) -> io::Result<u64> {
        self.inner.file_len()
    }

    fn sync_all(&mut self) -> io::Result<()> {
        if self.image_output {
            if self.faults.take(BEFORE_IMAGE_SYNC) {
                self.faults.pause()?;
            }
            if self.faults.take(FAIL_IMAGE_SYNC) {
                return Err(io::Error::other("injected image sync failure"));
            }
            self.inner.sync_all()?;
            self.faults.event("image-sync");
            self.faults
                .image_seals
                .lock()
                .unwrap()
                .push(self.path.clone());
            if self.faults.take(AFTER_IMAGE_SYNC) {
                self.faults.pause()?;
            }
            return Ok(());
        }
        self.inner.sync_all()
    }
}

impl FileSystem for FaultFileSystem {
    fn temporary_file(&self, directory: Option<&Path>) -> io::Result<HostFile> {
        Ok(self.wrap(
            &self.faults.directory.join("snapshot.scratch"),
            DirectFileSystem.temporary_file(directory)?,
            false,
        ))
    }

    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        DirectFileSystem.read(path)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<HostDirEntry>> {
        DirectFileSystem.read_dir(path)
    }

    fn read_dir_iter(&self, path: &Path) -> io::Result<HostDirIterator> {
        DirectFileSystem.read_dir_iter(path)
    }

    fn metadata(&self, path: &Path) -> io::Result<HostMetadata> {
        DirectFileSystem.metadata(path)
    }

    fn symlink_metadata(&self, path: &Path) -> io::Result<HostMetadata> {
        DirectFileSystem.symlink_metadata(path)
    }

    fn create_read_write(&self, path: &Path) -> io::Result<HostFile> {
        self.faults.creating(path)?;
        let image_output = path.extension().is_some_and(|p| p == "stage")
            || path.extension().is_some_and(|p| p == "sqlite")
                && path.file_stem().is_some_and(|name| name.len() == 32);
        if image_output {
            self.faults.image_creates.fetch_add(1, Ordering::AcqRel);
            if self.faults.collision.swap(false, Ordering::AcqRel) {
                DirectFileSystem.write(path, b"unowned image")?;
            }
            if self.faults.take(FAIL_AFTER_FINAL_CREATE) {
                drop(DirectFileSystem.create_read_write(path)?);
                return Err(io::Error::other("ambiguous final creation failure"));
            }
        }
        if path
            .file_name()
            .is_some_and(|name| name == "working.sqlite")
            && path
                .parent()
                .and_then(Path::file_name)
                .is_some_and(|name| name == "private")
        {
            self.faults
                .private_image_copies
                .fetch_add(1, Ordering::AcqRel);
        }
        Ok(self.wrap(
            path,
            DirectFileSystem.create_read_write(path)?,
            image_output,
        ))
    }

    fn open_read_write(&self, path: &Path) -> io::Result<HostFile> {
        self.faults.opening_read(path)?;
        Ok(self.wrap(path, DirectFileSystem.open_read_write(path)?, false))
    }

    fn lock_file(&self, path: &Path) -> io::Result<HostFileLock> {
        let hook = self.faults.lock_open.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook(path)?;
        }
        DirectFileSystem.lock_file(path)
    }

    fn create(&self, path: &Path) -> io::Result<HostFile> {
        Ok(self.wrap(path, DirectFileSystem.create(path)?, false))
    }

    fn create_new(&self, path: &Path) -> io::Result<HostFile> {
        self.faults.creating(path)?;
        if path.extension().is_some_and(|p| p == "sqlite") {
            self.faults.image_creates.fetch_add(1, Ordering::AcqRel);
        }
        if path.extension().is_some_and(|p| p == "sqlite")
            && self.faults.collision.swap(false, Ordering::AcqRel)
        {
            DirectFileSystem.write(path, b"unowned image")?;
        }
        if path.extension().is_some_and(|p| p == "sqlite")
            && self.faults.take(FAIL_AFTER_FINAL_CREATE)
        {
            drop(DirectFileSystem.create_new(path)?);
            return Err(io::Error::other("ambiguous final creation failure"));
        }
        Ok(self.wrap(path, DirectFileSystem.create_new(path)?, false))
    }

    fn open(&self, path: &Path) -> io::Result<HostFile> {
        self.faults.opening_read(path)?;
        Ok(self.wrap(path, DirectFileSystem.open(path)?, false))
    }

    fn write(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        DirectFileSystem.write(path, bytes)
    }

    fn sync_all(&self, path: &Path) -> io::Result<()> {
        if path == self.faults.directory {
            let observe = self.faults.before_directory_sync.lock().unwrap().take();
            if let Some(observe) = observe {
                observe();
            }
            if self.faults.take(FAIL_DIRECTORY_SYNC) {
                return Err(io::Error::other("injected directory sync failure"));
            }
            DirectFileSystem.sync_all(path)?;
            self.faults.synced_paths.lock().unwrap().push(path.into());
            self.faults.event("directory-sync");
            if self.faults.take(AFTER_DIRECTORY_SYNC) {
                self.faults.pause()?;
            }
            return Ok(());
        }
        DirectFileSystem.sync_all(path)?;
        self.faults.synced_paths.lock().unwrap().push(path.into());
        Ok(())
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let pack = to.extension().is_some_and(|s| s == "pack");
        if pack && self.faults.take(BEFORE_PACK_RENAME) {
            self.faults.pause()?;
        }
        if pack && self.faults.take(FAIL_PACK_RENAME_BEFORE) {
            return Err(io::Error::other(
                "injected pack rename failure before operation",
            ));
        }
        DirectFileSystem.rename(from, to)?;
        if pack && self.faults.take(AFTER_PACK_RENAME) {
            self.faults.pause()?;
        }
        if pack && self.faults.take(FAIL_PACK_RENAME_AFTER) {
            return Err(io::Error::other(
                "ambiguous pack rename failure after operation",
            ));
        }
        if to.extension().is_some_and(|p| p == "sqlite") {
            self.faults.image_renames.fetch_add(1, Ordering::AcqRel);
            self.faults.event("rename");
        }
        Ok(())
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        if path
            .file_name()
            .is_some_and(|name| name == "working.sqlite")
        {
            let hook = self.faults.private_cleanup.lock().unwrap().clone();
            if let Some(hook) = hook {
                hook(path)?;
            }
        }
        if path.parent() == Some(self.faults.directory.as_path()) && self.faults.take(FAIL_REMOVE) {
            return Err(io::Error::other("injected image removal failure"));
        }
        DirectFileSystem.remove_file(path)?;
        self.faults.removed_paths.lock().unwrap().push(path.into());
        if path.parent() == Some(self.faults.directory.as_path()) && self.faults.take(AFTER_REMOVE)
        {
            self.faults.pause()?;
        }
        Ok(())
    }

    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        DirectFileSystem.remove_dir_all(path)
    }

    fn remove_dir_batch(&self, path: &Path, limit: usize) -> io::Result<bool> {
        let hook = self.faults.private_cleanup.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook(path)?;
        }
        DirectFileSystem.remove_dir_batch(path, limit)
    }

    fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        let hook = self.faults.directory_create.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook(path)?;
        }
        DirectFileSystem.create_dir_all(path)
    }
}
