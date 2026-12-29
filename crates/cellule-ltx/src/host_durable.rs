// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Durable directory creation, bounded by a root its owner made durable once.

use super::{FileSystem, HostDirEntry, HostDirIterator, HostFile, HostFileLock, HostMetadata};
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, OnceLock};

/// Create `path` if needed, then sync each directory from it up to the
/// filesystem's [`durable_root`](FileSystem::durable_root), or up to `/` when
/// that root does not lexically contain `path`. Each directory is synced once;
/// a child fsync alone does not make a newly created ancestor recoverable.
///
/// Fails with `InvalidInput` unless `path` is a bounded absolute path,
/// `NotADirectory` if an ancestor is not a directory, and `NotFound` if the
/// durable root has disappeared.
pub fn create_dir_all_durable(filesystem: &dyn FileSystem, path: &Path) -> io::Result<()> {
    if !path.is_absolute() || path.components().take(129).count() > 128 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "bounded absolute directory required",
        ));
    }
    // A `..` component can name a directory outside the root it starts with.
    let root = filesystem
        .durable_root()
        .filter(|root| {
            path.starts_with(root) && !path.components().any(|part| part == Component::ParentDir)
        })
        .unwrap_or(Path::new("/"));
    let chain: Vec<&Path> = path
        .ancestors()
        .take_while(|directory| directory.starts_with(root))
        .collect();
    let mut missing = false;
    for &directory in &chain {
        match filesystem.metadata(directory) {
            Ok(metadata) if metadata.is_dir => break,
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::NotADirectory,
                    "image ancestor is not a directory",
                ))
            }
            // Recreating a vanished root here would leave its own entry unsynced.
            Err(error) if error.kind() == io::ErrorKind::NotFound && directory != root => {
                missing = true
            }
            Err(error) => return Err(error),
        }
    }
    if missing {
        filesystem.create_dir_all(path)?;
    }
    // A directory may have been created by the caller just before this open.
    // Existence alone is not evidence that any entry up to the root was synced.
    chain
        .into_iter()
        .try_for_each(|directory| filesystem.sync_all(directory))
}

/// Forwards every operation to the wrapped filesystem and reports the root
/// that [`RootedFileSystem::acquire_root`] made durable. Until then it reports
/// the wrapped filesystem's own root, normally none, so directories walk to `/`.
pub struct RootedFileSystem {
    inner: Arc<dyn FileSystem>,
    root: OnceLock<PathBuf>,
}

impl RootedFileSystem {
    pub fn new(inner: Arc<dyn FileSystem>) -> Self {
        Self {
            inner,
            root: OnceLock::new(),
        }
    }

    /// Create `root` if needed, sync it and every ancestor up to `/`, then
    /// report it as the durable root. `root` must be canonical: a symlinked
    /// ancestor would leave the real parent entries unsynced. Fails with
    /// `AlreadyExists` once a root has been acquired.
    pub fn acquire_root(&self, root: &Path) -> io::Result<()> {
        let acquired = || {
            io::Error::new(
                io::ErrorKind::AlreadyExists,
                "durable root already acquired",
            )
        };
        if self.root.get().is_some() {
            return Err(acquired());
        }
        // The only way to set the root, and only after this walk. With no root
        // of its own yet, it goes as far as the wrapped filesystem's would.
        create_dir_all_durable(self, root)?;
        self.root.set(root.to_owned()).map_err(|_| acquired())
    }
}

impl FileSystem for RootedFileSystem {
    fn create_read_write(&self, path: &Path) -> io::Result<HostFile> {
        self.inner.create_read_write(path)
    }

    fn open_read_write(&self, path: &Path) -> io::Result<HostFile> {
        self.inner.open_read_write(path)
    }

    fn clone_read_write(&self, source: &Path, destination: &Path) -> io::Result<Option<HostFile>> {
        self.inner.clone_read_write(source, destination)
    }

    fn lock_file(&self, path: &Path) -> io::Result<HostFileLock> {
        self.inner.lock_file(path)
    }

    fn temporary_file(&self, directory: Option<&Path>) -> io::Result<HostFile> {
        self.inner.temporary_file(directory)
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
        self.inner.create(path)
    }

    fn create_new(&self, path: &Path) -> io::Result<HostFile> {
        self.inner.create_new(path)
    }

    fn open(&self, path: &Path) -> io::Result<HostFile> {
        self.inner.open(path)
    }

    fn open_immutable_extent(&self, path: &Path) -> io::Result<HostFile> {
        self.inner.open_immutable_extent(path)
    }

    fn write(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        self.inner.write(path, bytes)
    }

    fn sync_all(&self, path: &Path) -> io::Result<()> {
        self.inner.sync_all(path)
    }

    fn sync_staged(&self, paths: &[&Path]) -> io::Result<()> {
        self.inner.sync_staged(paths)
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
        self.root
            .get()
            .map(PathBuf::as_path)
            .or_else(|| self.inner.durable_root())
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
mod tests {
    use super::*;
    use crate::host::DirectFileSystem;
    use std::sync::Mutex;

    /// The host filesystem, recording directory syncs and timestamp changes.
    #[derive(Default)]
    struct Recording {
        syncs: Mutex<Vec<PathBuf>>,
        staged: Mutex<Vec<PathBuf>>,
        touched: Mutex<Vec<(PathBuf, i64)>>,
    }

    impl Recording {
        fn take_syncs(&self) -> Vec<PathBuf> {
            std::mem::take(&mut *self.syncs.lock().unwrap())
        }
    }

    impl FileSystem for Recording {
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
            DirectFileSystem.create(path)
        }

        fn open(&self, path: &Path) -> io::Result<HostFile> {
            DirectFileSystem.open(path)
        }

        fn write(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
            DirectFileSystem.write(path, bytes)
        }

        fn sync_all(&self, path: &Path) -> io::Result<()> {
            self.syncs.lock().unwrap().push(path.to_owned());
            DirectFileSystem.sync_all(path)
        }

        fn sync_staged(&self, paths: &[&Path]) -> io::Result<()> {
            let paths = paths.iter().map(|path| path.to_path_buf());
            self.staged.lock().unwrap().extend(paths);
            Ok(())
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

        fn set_modified_unix_millis(&self, path: &Path, millis: i64) -> io::Result<()> {
            self.touched.lock().unwrap().push((path.to_owned(), millis));
            Ok(())
        }
    }

    fn ancestors(path: &Path) -> Vec<PathBuf> {
        path.ancestors().map(Path::to_path_buf).collect()
    }

    /// A canonical scratch directory: acquired roots must be canonical.
    fn scratch() -> (tempfile::TempDir, PathBuf) {
        let disk = tempfile::tempdir().unwrap();
        let base = disk.path().canonicalize().unwrap();
        (disk, base)
    }

    #[test]
    fn durable_directories_without_a_root_sync_every_ancestor_once() {
        let (_disk, base) = scratch();
        let target = base.join("a/b");
        let recording = Recording::default();
        create_dir_all_durable(&recording, &target).unwrap();
        assert_eq!(recording.take_syncs(), ancestors(&target));
    }

    #[test]
    fn acquiring_a_root_syncs_it_and_every_ancestor_once() {
        let (_disk, base) = scratch();
        let root = base.join("node");
        let recording = Arc::new(Recording::default());
        RootedFileSystem::new(recording.clone())
            .acquire_root(&root)
            .unwrap();
        assert_eq!(recording.take_syncs(), ancestors(&root));
    }

    #[test]
    fn durable_directories_stop_at_the_root_only_when_spelled_below_it() {
        let (_disk, base) = scratch();
        let root = base.join("node");
        let recording = Arc::new(Recording::default());
        let rooted = RootedFileSystem::new(recording.clone());
        rooted.acquire_root(&root).unwrap();
        std::os::unix::fs::symlink(&root, base.join("configured")).unwrap();
        recording.take_syncs();
        let inside = root.join("a/b");
        let outside = base.join("other/b");
        let escaping = root.join("../escaping/b");
        let symlinked = base.join("configured/c/d");
        for (target, synced) in [
            (&inside, vec![inside.clone(), root.join("a"), root.clone()]),
            (&outside, ancestors(&outside)),
            (&escaping, ancestors(&escaping)),
            (&symlinked, ancestors(&symlinked)),
        ] {
            create_dir_all_durable(&rooted, target).unwrap();
            assert_eq!(recording.take_syncs(), synced, "{}", target.display());
        }
    }

    #[test]
    fn rooted_filesystems_keep_their_first_root() {
        let (_disk, base) = scratch();
        let first = base.join("first");
        let rooted = RootedFileSystem::new(Arc::new(Recording::default()));
        rooted.acquire_root(&first).unwrap();
        let error = rooted.acquire_root(&base.join("second")).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(rooted.durable_root(), Some(first.as_path()));
    }

    #[test]
    fn durable_directories_refuse_to_recreate_a_vanished_root() {
        let (_disk, base) = scratch();
        let root = base.join("node");
        let rooted = RootedFileSystem::new(Arc::new(Recording::default()));
        rooted.acquire_root(&root).unwrap();
        std::fs::remove_dir(&root).unwrap();
        let error = create_dir_all_durable(&rooted, &root.join("a")).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
        assert!(!root.exists());
    }

    #[test]
    fn rooted_filesystems_forward_defaulted_operations() {
        let recording = Arc::new(Recording::default());
        let rooted = RootedFileSystem::new(recording.clone());
        rooted
            .set_modified_unix_millis(Path::new("/cache/entry"), 7)
            .unwrap();
        assert_eq!(
            *recording.touched.lock().unwrap(),
            [(PathBuf::from("/cache/entry"), 7)]
        );
        let staged = ["/log/batch", "/log/state"].map(Path::new);
        rooted.sync_staged(&staged).unwrap();
        assert_eq!(*recording.staged.lock().unwrap(), staged);
    }
}
