// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Writes that claim no durability, for a tree whose owner deletes it before
//! trusting anything in it after a restart.

use super::{
    FileSystem, HostDirEntry, HostDirIterator, HostFile, HostFileIo, HostFileLock, HostMetadata,
};
use std::io;
use std::path::Path;
use std::sync::Arc;

/// Forwards every operation to the wrapped filesystem, except that syncs
/// succeed without any I/O and writeback hints are unsupported.
///
/// A power failure can lose or truncate files written through this value. Use
/// it only for a tree that its owner removes before reading it after a restart,
/// such as the archive verifier's scratch images.
pub struct DisposableFileSystem {
    inner: Arc<dyn FileSystem>,
}

impl DisposableFileSystem {
    pub fn new(inner: Arc<dyn FileSystem>) -> Self {
        Self { inner }
    }
}

/// One open file whose sync does nothing.
struct Unsynced(HostFile);

fn unsynced(file: HostFile) -> HostFile {
    HostFile::from_io(Unsynced(file))
}

// `start_writeback` keeps its default `Unsupported`: early writeback spends disk
// bandwidth on bytes that nothing will sync.
impl HostFileIo for Unsynced {
    fn advise_streaming(&mut self) -> io::Result<()> {
        self.0.advise_streaming()
    }

    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.0.write_all(bytes)
    }

    fn read_exact_at(&mut self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        self.0.read_exact_at(offset, len)
    }

    fn read_exact_into_at(&mut self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        self.0.read_exact_into_at(offset, output)
    }

    fn write_all_window(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.0.write_all_window(bytes)
    }

    fn write_all_at_window(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        self.0.write_all_at_window(offset, bytes)
    }

    fn sync_all(&mut self) -> io::Result<()> {
        Ok(())
    }

    fn file_len(&mut self) -> io::Result<u64> {
        self.0.file_len()
    }

    fn write_all_at(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        self.0.write_all_at(offset, bytes)
    }

    fn set_len(&mut self, length: u64) -> io::Result<()> {
        self.0.set_len(length)
    }
}

impl FileSystem for DisposableFileSystem {
    fn create_read_write(&self, path: &Path) -> io::Result<HostFile> {
        self.inner.create_read_write(path).map(unsynced)
    }

    fn open_read_write(&self, path: &Path) -> io::Result<HostFile> {
        self.inner.open_read_write(path).map(unsynced)
    }

    fn clone_read_write(&self, source: &Path, destination: &Path) -> io::Result<Option<HostFile>> {
        Ok(self
            .inner
            .clone_read_write(source, destination)?
            .map(unsynced))
    }

    fn lock_file(&self, path: &Path) -> io::Result<HostFileLock> {
        self.inner.lock_file(path)
    }

    fn temporary_file(&self, directory: Option<&Path>) -> io::Result<HostFile> {
        self.inner.temporary_file(directory).map(unsynced)
    }

    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        self.inner.read(path)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<HostDirEntry>> {
        self.inner.read_dir(path)
    }

    fn read_dir_iter(&self, path: &Path) -> io::Result<HostDirIterator> {
        self.inner.read_dir_iter(path)
    }

    fn metadata(&self, path: &Path) -> io::Result<HostMetadata> {
        self.inner.metadata(path)
    }

    fn symlink_metadata(&self, path: &Path) -> io::Result<HostMetadata> {
        self.inner.symlink_metadata(path)
    }

    fn create(&self, path: &Path) -> io::Result<HostFile> {
        self.inner.create(path).map(unsynced)
    }

    fn create_new(&self, path: &Path) -> io::Result<HostFile> {
        self.inner.create_new(path).map(unsynced)
    }

    fn open(&self, path: &Path) -> io::Result<HostFile> {
        self.inner.open(path).map(unsynced)
    }

    fn open_immutable_extent(&self, path: &Path) -> io::Result<HostFile> {
        self.inner.open_immutable_extent(path).map(unsynced)
    }

    fn write(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        self.inner.write(path, bytes)
    }

    fn sync_all(&self, _path: &Path) -> io::Result<()> {
        Ok(())
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.inner.rename(from, to)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.inner.remove_file(path)
    }

    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        self.inner.remove_dir_all(path)
    }

    fn remove_dir_batch(&self, path: &Path, limit: usize) -> io::Result<bool> {
        self.inner.remove_dir_batch(path, limit)
    }

    fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        self.inner.create_dir_all(path)
    }

    fn set_modified_unix_millis(&self, path: &Path, millis: i64) -> io::Result<()> {
        self.inner.set_modified_unix_millis(path, millis)
    }

    fn durable_root(&self) -> Option<&Path> {
        self.inner.durable_root()
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
mod tests {
    use super::*;
    use crate::host::DirectFileSystem;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// The host filesystem, counting every sync and writeback request.
    #[derive(Default)]
    struct Counting {
        requests: Arc<AtomicUsize>,
    }

    struct CountingFile {
        file: HostFile,
        requests: Arc<AtomicUsize>,
    }

    impl HostFileIo for CountingFile {
        fn start_writeback(&mut self) -> io::Result<()> {
            self.requests.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
            self.file.write_all(bytes)
        }

        fn read_exact_at(&mut self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
            self.file.read_exact_at(offset, len)
        }

        fn sync_all(&mut self) -> io::Result<()> {
            self.requests.fetch_add(1, Ordering::Relaxed);
            self.file.sync_all()
        }

        fn file_len(&mut self) -> io::Result<u64> {
            self.file.file_len()
        }
    }

    impl FileSystem for Counting {
        fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
            DirectFileSystem.read(path)
        }

        fn read_dir(&self, path: &Path) -> io::Result<Vec<HostDirEntry>> {
            DirectFileSystem.read_dir(path)
        }

        fn metadata(&self, path: &Path) -> io::Result<HostMetadata> {
            DirectFileSystem.metadata(path)
        }

        fn create(&self, path: &Path) -> io::Result<HostFile> {
            Ok(HostFile::from_io(CountingFile {
                file: DirectFileSystem.create(path)?,
                requests: self.requests.clone(),
            }))
        }

        fn open(&self, path: &Path) -> io::Result<HostFile> {
            DirectFileSystem.open(path)
        }

        fn write(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
            DirectFileSystem.write(path, bytes)
        }

        fn sync_all(&self, path: &Path) -> io::Result<()> {
            self.requests.fetch_add(1, Ordering::Relaxed);
            DirectFileSystem.sync_all(path)
        }

        fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
            DirectFileSystem.rename(from, to)
        }

        fn remove_file(&self, path: &Path) -> io::Result<()> {
            DirectFileSystem.remove_file(path)
        }

        fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
            DirectFileSystem.remove_dir_all(path)
        }

        fn create_dir_all(&self, path: &Path) -> io::Result<()> {
            DirectFileSystem.create_dir_all(path)
        }
    }

    #[test]
    fn writes_reach_the_inner_tree_without_any_sync() {
        let directory = tempfile::tempdir().unwrap();
        let counting = Counting::default();
        let requests = counting.requests.clone();
        let disposable = DisposableFileSystem::new(Arc::new(counting));
        let path = directory.path().join("scratch");

        let mut file = disposable.create(&path).unwrap();
        file.write_all(b"scratch bytes").unwrap();
        assert_eq!(
            file.start_writeback().unwrap_err().kind(),
            io::ErrorKind::Unsupported
        );
        file.sync_all().unwrap();
        disposable.sync_all(directory.path()).unwrap();
        drop(file);

        assert_eq!(requests.load(Ordering::Relaxed), 0);
        assert_eq!(std::fs::read(&path).unwrap(), b"scratch bytes");
    }
}
