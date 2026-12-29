// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Every codec I/O fails if it attempts a whole-image allocation or write.
use cellule_ltx::{
    DirectFileSystem, FileSystem, HostDirEntry, HostDirIterator, HostFile, HostFileIo,
    HostFileLock, HostMetadata,
};
use std::{
    io,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
};

#[derive(Default)]
pub struct Metrics {
    pub max_read: AtomicUsize,
    pub read_bytes: AtomicUsize,
    pub before_file_len: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    pub max_write: AtomicUsize,
    pub random_write_calls: AtomicUsize,
    pub random_write_window_calls: AtomicUsize,
    pub native_random_windows: AtomicBool,
    pub file_sync_calls: AtomicUsize,
    pub fail_file_sync_countdown: AtomicUsize,
    pub scratch_sync_calls: AtomicUsize,
    pub reject_scratch_sync: AtomicBool,
    pub dir_sync_calls: AtomicUsize,
    pub before_file_sync: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    pub before_dir_sync: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    pub active_handles: AtomicUsize,
    pub fail_append: AtomicBool,
    pub fail_sync: AtomicBool,
    pub corrupt_output: AtomicBool,
    pub short_read: AtomicBool,
    pub corrupt_read_countdown: AtomicUsize,
    pub create_mode: AtomicUsize,
    pub fail_dir_sync: AtomicBool,
    pub fail_dir_sync_countdown: AtomicUsize,
    pub fail_remove: AtomicBool,
    pub fail_dir_remove_after: AtomicBool,
    pub refuse_dir_remove_with_handles: AtomicBool,
    pub exit_after_root_sync: AtomicBool,
    pub clone_mode: AtomicUsize,
    pub clone_calls: AtomicUsize,
    /// 0: unsupported; 1: accepted; 2: I/O failure; 3: second file fails;
    /// 4: forward to the native provider.
    pub streaming_mode: AtomicUsize,
    pub streaming_calls: AtomicUsize,
    /// 0: unsupported; 1: accepted; 2: I/O failure.
    pub writeback_mode: AtomicUsize,
    pub writeback_calls: AtomicUsize,
    /// `r` for each root-file sync attempt and `e` for each other file.
    pub sync_log: Mutex<String>,
}

struct File {
    inner: HostFile,
    metrics: Arc<Metrics>,
    root_metadata: bool,
    scratch: bool,
}

impl Drop for File {
    fn drop(&mut self) {
        self.metrics.active_handles.fetch_sub(1, Ordering::AcqRel);
    }
}

impl File {
    fn write_bound(&self, count: usize) -> io::Result<()> {
        self.metrics.max_write.fetch_max(count, Ordering::Relaxed);
        if count > 65536 {
            return Err(io::Error::other("unbounded codec write"));
        }
        Ok(())
    }

    fn write_at(&mut self, offset: u64, bytes: &[u8], window: bool) -> io::Result<()> {
        self.metrics
            .max_write
            .fetch_max(bytes.len(), Ordering::Relaxed);
        let bound = if window { 4 * 1024 * 1024 } else { 65536 };
        if bytes.len() > bound {
            return Err(io::Error::other("unbounded positional write"));
        }
        self.metrics
            .random_write_calls
            .fetch_add(1, Ordering::AcqRel);
        let mut write = |bytes: &[u8]| {
            if window {
                self.inner.write_all_at_window(offset, bytes)
            } else {
                self.inner.write_all_at(offset, bytes)
            }
        };
        if self.metrics.fail_append.swap(false, Ordering::AcqRel) {
            write(&bytes[..bytes.len() / 2])?;
            return Err(io::Error::other("uncertain partial random write"));
        }
        if self.metrics.corrupt_output.swap(false, Ordering::AcqRel) {
            let mut corrupt = bytes.to_vec();
            if let Some(byte) = corrupt.last_mut() {
                *byte ^= 1;
            }
            return write(&corrupt);
        }
        write(bytes)
    }
}

impl HostFileIo for File {
    fn advise_streaming(&mut self) -> io::Result<()> {
        let call = self.metrics.streaming_calls.fetch_add(1, Ordering::AcqRel) + 1;
        match self.metrics.streaming_mode.load(Ordering::Acquire) {
            1 => Ok(()),
            2 => Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "injected cache-advice failure",
            )),
            3 if call == 2 => Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "injected index-advice failure",
            )),
            3 => Ok(()),
            4 => self.inner.advise_streaming(),
            _ => Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "fixture has no cache advice",
            )),
        }
    }

    fn start_writeback(&mut self) -> io::Result<()> {
        self.metrics.writeback_calls.fetch_add(1, Ordering::AcqRel);
        match self.metrics.writeback_mode.load(Ordering::Acquire) {
            1 => Ok(()),
            2 => Err(io::Error::other("injected writeback failure")),
            _ => Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "fixture has no writeback hint",
            )),
        }
    }

    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.write_bound(bytes.len())?;
        if self.metrics.fail_append.swap(false, Ordering::AcqRel) {
            self.inner.write_all(&bytes[..bytes.len() / 2])?;
            return Err(io::Error::other("uncertain partial append"));
        }
        self.inner.write_all(bytes)
    }

    fn write_all_at(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        self.write_at(offset, bytes, false)
    }

    fn write_all_at_window(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        self.metrics
            .random_write_window_calls
            .fetch_add(1, Ordering::AcqRel);
        if self.metrics.native_random_windows.load(Ordering::Acquire) {
            self.write_at(offset, bytes, true)
        } else {
            for (index, chunk) in bytes.chunks(65536).enumerate() {
                self.write_all_at(offset + (index * 65536) as u64, chunk)?;
            }
            Ok(())
        }
    }

    fn read_exact_at(&mut self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        self.metrics.max_read.fetch_max(len, Ordering::Relaxed);
        if len > 65536 {
            return Err(io::Error::other("unbounded codec read"));
        }
        let mut bytes = self.inner.read_exact_at(offset, len)?;
        self.metrics
            .read_bytes
            .fetch_add(bytes.len(), Ordering::Relaxed);
        if self.metrics.short_read.swap(false, Ordering::AcqRel) {
            bytes.pop();
        }
        if self
            .metrics
            .corrupt_read_countdown
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |remaining| {
                remaining.checked_sub(1)
            })
            .is_ok_and(|before| before == 1)
        {
            if let Some(byte) = bytes.last_mut() {
                *byte ^= 1;
            }
        }
        Ok(bytes)
    }

    fn sync_all(&mut self) -> io::Result<()> {
        if self.scratch {
            self.metrics
                .scratch_sync_calls
                .fetch_add(1, Ordering::AcqRel);
            if self.metrics.reject_scratch_sync.load(Ordering::Acquire) {
                return Err(io::Error::other("anonymous scratch sync forbidden"));
            }
        }
        self.metrics.file_sync_calls.fetch_add(1, Ordering::AcqRel);
        if !self.scratch {
            let kind = if self.root_metadata { 'r' } else { 'e' };
            self.metrics.sync_log.lock().unwrap().push(kind);
        }
        let hook = self.metrics.before_file_sync.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
        let countdown = self.metrics.fail_file_sync_countdown.fetch_update(
            Ordering::AcqRel,
            Ordering::Acquire,
            |n| n.checked_sub(1),
        );
        if self.metrics.fail_sync.swap(false, Ordering::AcqRel) || countdown == Ok(1) {
            return Err(io::Error::other("uncertain file sync"));
        }
        self.inner.sync_all()?;
        if self.root_metadata && self.metrics.exit_after_root_sync.load(Ordering::Acquire) {
            std::process::exit(77);
        }
        Ok(())
    }

    fn file_len(&mut self) -> io::Result<u64> {
        let hook = self.metrics.before_file_len.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
        self.inner.file_len()
    }

    fn set_len(&mut self, len: u64) -> io::Result<()> {
        self.inner.set_len(len)
    }
}

pub struct BoundedFiles {
    pub directory: PathBuf,
    pub metrics: Arc<Metrics>,
}

impl BoundedFiles {
    fn wrap(&self, file: HostFile) -> HostFile {
        self.metrics.active_handles.fetch_add(1, Ordering::AcqRel);
        HostFile::from_io(File {
            inner: file,
            metrics: self.metrics.clone(),
            root_metadata: false,
            scratch: false,
        })
    }
}

impl FileSystem for BoundedFiles {
    fn clone_read_write(&self, source: &Path, destination: &Path) -> io::Result<Option<HostFile>> {
        let mode = self.metrics.clone_mode.load(Ordering::Acquire);
        if mode == 0 {
            return Ok(None);
        }
        self.metrics.clone_calls.fetch_add(1, Ordering::AcqRel);
        let mut target = self.create_read_write(destination)?;
        if mode == 2 {
            return Err(io::Error::other("uncertain clone after exclusive creation"));
        }
        let mut source = self.open(source)?;
        let length = source.file_len()?;
        let mut offset = 0;
        while offset < length {
            let n = (length - offset).min(65536) as usize;
            target.write_all_at(offset, &source.read_exact_at(offset, n)?)?;
            offset += n as u64;
        }
        Ok(Some(target))
    }

    fn lock_file(&self, path: &Path) -> io::Result<HostFileLock> {
        DirectFileSystem.lock_file(path)
    }

    fn read_dir_iter(&self, path: &Path) -> io::Result<HostDirIterator> {
        DirectFileSystem.read_dir_iter(path)
    }

    fn temporary_file(&self, _: Option<&Path>) -> io::Result<HostFile> {
        let inner = DirectFileSystem.temporary_file(Some(&self.directory))?;
        self.metrics.active_handles.fetch_add(1, Ordering::AcqRel);
        Ok(HostFile::from_io(File {
            inner,
            metrics: self.metrics.clone(),
            root_metadata: false,
            scratch: true,
        }))
    }

    fn create_read_write(&self, path: &Path) -> io::Result<HostFile> {
        let mode = self.metrics.create_mode.load(Ordering::Acquire);
        if mode == 1 {
            return Err(io::Error::other("injected create failure"));
        }
        let inner = DirectFileSystem.create_read_write(path)?;
        self.metrics.active_handles.fetch_add(1, Ordering::AcqRel);
        let file = HostFile::from_io(File {
            inner,
            metrics: self.metrics.clone(),
            scratch: false,
            root_metadata: path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("r-")),
        });
        if mode == 2 {
            return Err(io::Error::other(
                "uncertain create after exclusive creation",
            ));
        }
        Ok(file)
    }

    fn open(&self, path: &Path) -> io::Result<HostFile> {
        Ok(self.wrap(DirectFileSystem.open(path)?))
    }

    fn create(&self, path: &Path) -> io::Result<HostFile> {
        Ok(self.wrap(DirectFileSystem.create(path)?))
    }

    fn read(&self, _: &Path) -> io::Result<Vec<u8>> {
        Err(io::Error::other("whole-file reads forbidden"))
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<HostDirEntry>> {
        DirectFileSystem.read_dir(path)
    }

    fn metadata(&self, path: &Path) -> io::Result<HostMetadata> {
        DirectFileSystem.metadata(path)
    }

    fn symlink_metadata(&self, path: &Path) -> io::Result<HostMetadata> {
        DirectFileSystem.symlink_metadata(path)
    }

    fn write(&self, _: &Path, _: &[u8]) -> io::Result<()> {
        Err(io::Error::other("whole-file writes forbidden"))
    }

    fn sync_all(&self, path: &Path) -> io::Result<()> {
        if DirectFileSystem.metadata(path)?.is_dir {
            self.metrics.dir_sync_calls.fetch_add(1, Ordering::AcqRel);
            let hook = self.metrics.before_dir_sync.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
            let countdown = self.metrics.fail_dir_sync_countdown.fetch_update(
                Ordering::AcqRel,
                Ordering::Acquire,
                |n| n.checked_sub(1),
            );
            if self.metrics.fail_dir_sync.swap(false, Ordering::AcqRel) || countdown == Ok(1) {
                return Err(io::Error::other("injected directory sync failure"));
            }
        }
        DirectFileSystem.sync_all(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        DirectFileSystem.rename(from, to)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        if self.metrics.fail_remove.swap(false, Ordering::AcqRel) {
            return Err(io::Error::other("injected removal failure"));
        }
        DirectFileSystem.remove_file(path)
    }

    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        DirectFileSystem.remove_dir_all(path)
    }

    fn remove_dir_batch(&self, path: &Path, limit: usize) -> io::Result<bool> {
        if self
            .metrics
            .refuse_dir_remove_with_handles
            .load(Ordering::Acquire)
            && self.metrics.active_handles.load(Ordering::Acquire) != 0
        {
            return Err(io::Error::other(
                "directory still has an open injected handle",
            ));
        }
        if self.metrics.fail_remove.swap(false, Ordering::AcqRel) {
            return Err(io::Error::other("injected directory removal failure"));
        }
        let result = DirectFileSystem.remove_dir_batch(path, limit)?;
        if self
            .metrics
            .fail_dir_remove_after
            .swap(false, Ordering::AcqRel)
        {
            return Err(io::Error::other("injected failure after directory removal"));
        }
        Ok(result)
    }

    fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        DirectFileSystem.create_dir_all(path)
    }
}
