// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// Modified for Cellule from Celld.
//! Host facilities that can affect LTX scheduling or timestamps.

use std::ffi::OsString;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[path = "host_activity.rs"]
mod activity;
pub use activity::IoActivity;
#[path = "host_disposable.rs"]
mod disposable;
pub use disposable::DisposableFileSystem;
#[path = "host_durable.rs"]
mod durable;
pub use durable::{create_dir_all_durable, RootedFileSystem};

type HostFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;
type BlockingJob = Box<dyn FnOnce() + Send>;
type NowUnixMillis = dyn Fn() -> i64 + Send + Sync;
type FileAge = dyn Fn(&Path) -> io::Result<Duration> + Send + Sync;
type ReadFile = dyn Fn(PathBuf) -> HostFuture<io::Result<Vec<u8>>> + Send + Sync;
type RunBlocking = dyn Fn(BlockingJob) -> HostFuture<Result<(), HostTaskError>> + Send + Sync;

/// The filesystem metadata that the LTX engine uses.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostMetadata {
    pub len: u64,
    pub is_dir: bool,
    pub is_file: bool,
    /// The modification time as Unix milliseconds, or zero when it is not
    /// available from the host filesystem.
    pub modified_unix_millis: i64,
}

/// One directory entry returned by the injected filesystem.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostDirEntry {
    pub path: PathBuf,
    pub file_name: OsString,
    pub is_dir: bool,
}

/// A streaming directory observation. Errors remain observable at the entry
/// that failed; implementations must not first materialize the directory.
pub type HostDirIterator = Box<dyn Iterator<Item = io::Result<HostDirEntry>> + Send>;

/// Retains an exclusive OS/virtual-filesystem lock until its owner drops it.
pub type HostFileLock = Box<dyn Send + Sync>;

/// Largest caller-owned read/write window accepted by the file adapter.
/// This is independent of logical image size and grants no data proof.
pub const MAX_IO_WINDOW_BYTES: usize = 4 * 1024 * 1024;
const FALLBACK_IO_BYTES: usize = 64 * 1024;

/// The operations on one open injected file.
pub trait HostFileIo: Send {
    /// Request reduced OS cache retention for a large sequential scratch file.
    /// This supplies no memory, persistence or integrity proof. Providers may
    /// return Unsupported; callers retain their ordinary bounded I/O path.
    fn advise_streaming(&mut self) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "streaming cache advice is unsupported",
        ))
    }

    /// Submit this file's dirty data for writeback without waiting. This is a
    /// scheduling hint that supplies no persistence proof: the caller still
    /// syncs the file. Providers may return Unsupported.
    fn start_writeback(&mut self) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "writeback hint is unsupported",
        ))
    }

    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()>;

    fn read_exact_at(&mut self, offset: u64, len: usize) -> io::Result<Vec<u8>>;

    /// Fill an already admitted caller buffer. Existing providers retain their
    /// 64 KiB operation bound; native providers may override without allocating
    /// another complete window. The caller discards the buffer after any error.
    fn read_exact_into_at(&mut self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        window_range(offset, output.len())?;
        for (index, chunk) in output.chunks_mut(FALLBACK_IO_BYTES).enumerate() {
            let bytes =
                self.read_exact_at(offset + (index * FALLBACK_IO_BYTES) as u64, chunk.len())?;
            if bytes.len() != chunk.len() {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            chunk.copy_from_slice(&bytes);
        }
        Ok(())
    }

    /// Write an already admitted caller buffer. An error may follow a partial
    /// write; it never establishes whether the complete window reached storage.
    fn write_all_window(&mut self, bytes: &[u8]) -> io::Result<()> {
        window_range(0, bytes.len())?;
        for chunk in bytes.chunks(FALLBACK_IO_BYTES) {
            self.write_all(chunk)?;
        }
        Ok(())
    }

    /// Write a caller-owned window at an explicit offset. Providers that do
    /// not override this operation retain 64 KiB random writes; no sequential
    /// cursor behavior is required. An error may follow an uncertain prefix.
    fn write_all_at_window(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        window_range(offset, bytes.len())?;
        for (index, chunk) in bytes.chunks(FALLBACK_IO_BYTES).enumerate() {
            self.write_all_at(offset + (index * FALLBACK_IO_BYTES) as u64, chunk)?;
        }
        Ok(())
    }

    /// Persist overwritten data and all metadata required to recover it.
    /// Callers must have durably initialized the file and its name, and
    /// must stay within the initialized extent. Providers may always use
    /// a full sync. An error leaves durability uncertain.
    fn sync_overwrite(&mut self) -> io::Result<()> {
        self.sync_all()
    }

    fn sync_all(&mut self) -> io::Result<()>;

    /// Persist the file's data and the metadata needed to read it back, such as
    /// its length, without its timestamps. An implementation may use
    /// `fdatasync`; the default is [`Self::sync_all`].
    fn sync_data(&mut self) -> io::Result<()> {
        self.sync_all()
    }

    /// The file's current length, from the open handle (an `fstat`, not a
    /// path walk).
    fn file_len(&mut self) -> io::Result<u64>;

    fn write_all_at(&mut self, _offset: u64, _bytes: &[u8]) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "random writes are unsupported",
        ))
    }

    fn set_len(&mut self, _length: u64) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "file truncation is unsupported",
        ))
    }
}

fn window_range(offset: u64, length: usize) -> io::Result<()> {
    if length > MAX_IO_WINDOW_BYTES || offset.checked_add(length as u64).is_none() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "file I/O window bound",
        ));
    }
    Ok(())
}

/// One open file owned by an injected filesystem.
pub struct HostFile {
    inner: Box<dyn HostFileIo>,
    activity: Option<IoActivity>,
}

impl HostFile {
    /// Attach scheduling observations to this owned handle. Completed I/O
    /// still requires its original integrity and publication checks.
    pub fn set_io_activity(&mut self, activity: Option<IoActivity>) {
        self.activity = activity;
    }

    fn record_activity<T>(&self, result: io::Result<T>) -> io::Result<T> {
        if result.is_ok() {
            if let Some(activity) = &self.activity {
                activity.record();
            }
        }
        result
    }

    /// Request the provider's optional streaming-cache policy. Unsupported
    /// providers retain normal I/O; a successful hint proves no data property.
    pub fn advise_streaming(&mut self) -> io::Result<()> {
        self.inner.advise_streaming()
    }

    /// Request early writeback ahead of a later sync. A successful hint proves
    /// no data property; unsupported providers keep ordinary sync behavior.
    pub fn start_writeback(&mut self) -> io::Result<()> {
        self.inner.start_writeback()
    }

    pub fn write_all_at(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        let result = self.inner.write_all_at(offset, bytes);
        self.record_activity(result)
    }

    pub fn set_len(&mut self, length: u64) -> io::Result<()> {
        let result = self.inner.set_len(length);
        self.record_activity(result)
    }

    pub fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        let result = self.inner.write_all(bytes);
        self.record_activity(result)
    }

    pub fn read_exact_at(&mut self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let result = self.inner.read_exact_at(offset, len);
        self.record_activity(result)
    }

    /// Read into bounded caller-owned storage; discard all output on error.
    pub fn read_exact_into_at(&mut self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        window_range(offset, output.len())?;
        if output.is_empty() {
            return Ok(());
        }
        let result = self.inner.read_exact_into_at(offset, output);
        self.record_activity(result)
    }

    /// The caller retains this bounded window and handles uncertain failures.
    pub fn write_all_window(&mut self, bytes: &[u8]) -> io::Result<()> {
        window_range(0, bytes.len())?;
        if bytes.is_empty() {
            return Ok(());
        }
        let result = self.inner.write_all_window(bytes);
        self.record_activity(result)
    }

    /// Write one bounded positional window without relying on a file cursor.
    /// The caller retains admission and handles uncertain partial failures.
    pub fn write_all_at_window(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        window_range(offset, bytes.len())?;
        if bytes.is_empty() {
            return Ok(());
        }
        let result = self.inner.write_all_at_window(offset, bytes);
        self.record_activity(result)
    }

    /// Persist an in-place update to a durably initialized file.
    /// See [HostFileIo::sync_overwrite] for the required preconditions.
    pub fn sync_overwrite(&mut self) -> io::Result<()> {
        let result = self.inner.sync_overwrite();
        self.record_activity(result)
    }

    pub fn sync_all(&mut self) -> io::Result<()> {
        let result = self.inner.sync_all();
        self.record_activity(result)
    }

    /// See [`HostFileIo::sync_data`].
    pub fn sync_data(&mut self) -> io::Result<()> {
        let result = self.inner.sync_data();
        self.record_activity(result)
    }

    pub fn file_len(&mut self) -> io::Result<u64> {
        self.inner.file_len()
    }

    pub fn from_io(inner: impl HostFileIo + 'static) -> Self {
        Self {
            inner: Box::new(inner),
            activity: None,
        }
    }
}

/// The complete local-file surface used by cellule and the LTX engine.
pub trait FileSystem: Send + Sync {
    /// Create a new read/write file without replacing existing data.
    fn create_read_write(&self, _path: &Path) -> io::Result<HostFile> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "read/write creation is unsupported",
        ))
    }

    fn open_read_write(&self, _path: &Path) -> io::Result<HostFile> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "read/write open is unsupported",
        ))
    }

    /// Try to exclusively create an independent writable COW clone. Shared
    /// physical blocks must split on writes; hard links are never permitted.
    /// `None` requests the caller's bounded copy fallback. That fallback must
    /// still use exclusive creation, since an error may leave an uncertain name.
    /// Success is data material only: callers independently verify and sync it.
    fn clone_read_write(
        &self,
        _source: &Path,
        _destination: &Path,
    ) -> io::Result<Option<HostFile>> {
        Ok(None)
    }

    fn lock_file(&self, _path: &Path) -> io::Result<HostFileLock> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "exclusive file locks are unsupported",
        ))
    }

    /// Opens an anonymous read/write scratch file. The handle owns its storage,
    /// so cancellation and process exit cannot leave a compaction scratch file.
    /// Custom filesystems must implement this to compact oversized sources.
    fn temporary_file(&self, _directory: Option<&Path>) -> io::Result<HostFile> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "the filesystem does not support scratch files",
        ))
    }

    fn read(&self, path: &Path) -> io::Result<Vec<u8>>;

    fn read_dir(&self, path: &Path) -> io::Result<Vec<HostDirEntry>>;

    /// Enumerate without collecting the whole directory. Retained-log recovery
    /// requires this contract; falling back to read_dir would lose its bound.
    fn read_dir_iter(&self, _path: &Path) -> io::Result<HostDirIterator> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "streaming directory enumeration is unsupported",
        ))
    }

    fn metadata(&self, path: &Path) -> io::Result<HostMetadata>;

    /// Inspect the leaf itself, rather than following a symbolic link. Durable
    /// inventories require this contract; unsupported providers must refuse.
    fn symlink_metadata(&self, _path: &Path) -> io::Result<HostMetadata> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "link-aware metadata is unsupported",
        ))
    }

    fn create(&self, path: &Path) -> io::Result<HostFile>;

    /// Create a file without replacing an existing path. Cache publication
    /// requires this atomic contract; an existence check followed by create
    /// cannot implement it safely.
    fn create_new(&self, _path: &Path) -> io::Result<HostFile> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "exclusive creation is unsupported",
        ))
    }

    fn open(&self, path: &Path) -> io::Result<HostFile>;

    /// Open an immutable inventory file for reading. Its access time has no
    /// retention meaning. Providers may suppress access-time updates.
    fn open_immutable_extent(&self, path: &Path) -> io::Result<HostFile> {
        self.open(path)
    }

    fn write(&self, path: &Path, bytes: &[u8]) -> io::Result<()>;

    fn sync_all(&self, path: &Path) -> io::Result<()>;

    /// Make the contents of `paths` durable no later than any change that this
    /// filesystem makes after this call returns.
    ///
    /// Success orders those contents and proves nothing else. They are durable
    /// once a later [`sync_all`](Self::sync_all) succeeds, so a caller that
    /// stages files and publishes them with a rename needs one full sync, of
    /// the directory.
    fn sync_staged(&self, paths: &[&Path]) -> io::Result<()> {
        paths.iter().try_for_each(|path| self.sync_all(path))
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;

    fn remove_file(&self, path: &Path) -> io::Result<()>;

    fn remove_dir_all(&self, path: &Path) -> io::Result<()>;

    /// Remove at most `limit` files/directories from a closed subtree, without
    /// following symlinks or materializing its whole inventory. Return true
    /// only when the root is absent. Interrupted batches must be resumable.
    fn remove_dir_batch(&self, _path: &Path, _limit: usize) -> io::Result<bool> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "bounded directory cleanup is unsupported",
        ))
    }

    fn create_dir_all(&self, path: &Path) -> io::Result<()>;

    /// Best-effort cache recency, in the caller's wall-clock time.
    fn set_modified_unix_millis(&self, _path: &Path, _millis: i64) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "modification time is unsupported",
        ))
    }

    /// A directory that its owner made durable together with every ancestor,
    /// where [`create_dir_all_durable`] may stop syncing. `None` walks to `/`.
    fn durable_root(&self) -> Option<&Path> {
        None
    }
}

/// The telemetry-only microsecond clock for the capture ledger
/// (`db::SyncTiming`). Nothing branches on these values — they exist so
/// the closed-book attribution ledger can sum — so deterministic
/// schedules are unchanged; the host owns the ambient primitive exactly
/// as it owns the filesystem and the wall clock.
#[allow(clippy::disallowed_methods)]
pub(crate) fn telemetry_us() -> u64 {
    use std::sync::OnceLock;

    static EPOCH: OnceLock<std::time::Instant> = OnceLock::new();
    EPOCH
        .get_or_init(std::time::Instant::now)
        .elapsed()
        .as_micros() as u64
}

/// The ordinary direct-filesystem backend.
#[derive(Default)]
pub struct DirectFileSystem;

#[allow(clippy::disallowed_methods)]
fn remove_direct_leaf(path: &Path, kind: std::fs::FileType) -> io::Result<()> {
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileTypeExt;
        if kind.is_symlink_dir() {
            return std::fs::remove_dir(path);
        }
    }
    #[cfg(not(windows))]
    let _ = kind;
    std::fs::remove_file(path)
}

struct DirectFile {
    file: std::fs::File,
}

struct DirectFileLock {
    file: std::fs::File,
    process: u32,
}

// This filesystem-provider check must observe the actual post-fork PID; a
// captured execution-domain process tag would still identify the parent.
#[allow(clippy::disallowed_methods)]
fn lock_process() -> u32 {
    std::process::id()
}

impl Drop for DirectFileLock {
    fn drop(&mut self) {
        // Closing only this descriptor can leave the lock held by a forked
        // child's inherited descriptor until exec/exit. The last actual owner
        // explicitly releases the shared lock before closing its file.
        // An inherited copy must not unlock a still-live parent owner.
        if self.process == lock_process() {
            let _ = self.file.unlock();
        }
    }
}

#[allow(clippy::disallowed_methods)]
impl HostFileIo for DirectFile {
    fn read_exact_into_at(&mut self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        window_range(offset, output.len())?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt as _;
            self.file.read_exact_at(output, offset)
        }
        #[cfg(not(unix))]
        {
            use std::io::{Read as _, Seek as _, SeekFrom};
            self.file.seek(SeekFrom::Start(offset))?;
            self.file.read_exact(output)
        }
    }

    fn write_all_window(&mut self, bytes: &[u8]) -> io::Result<()> {
        window_range(0, bytes.len())?;
        std::io::Write::write_all(&mut self.file, bytes)
    }

    fn write_all_at_window(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        window_range(offset, bytes.len())?;
        self.write_all_at(offset, bytes)
    }

    fn advise_streaming(&mut self) -> io::Result<()> {
        #[cfg(target_os = "macos")]
        {
            use std::os::fd::AsRawFd as _;
            // SAFETY: this live file owns the descriptor for the synchronous
            // call. F_NOCACHE takes an integer flag and no borrowed pointer.
            // It does not change the file's data, alignment or sync contract.
            let result = unsafe { libc::fcntl(self.file.as_raw_fd(), libc::F_NOCACHE, 1) };
            if result == -1 {
                Err(io::Error::last_os_error())
            } else {
                Ok(())
            }
        }
        #[cfg(not(target_os = "macos"))]
        {
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "native streaming cache advice is unsupported",
            ))
        }
    }

    fn start_writeback(&mut self) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsRawFd as _;
            // SAFETY: this live file owns the descriptor for the synchronous
            // call. A zero offset and length cover the whole file, and
            // SYNC_FILE_RANGE_WRITE only submits writeback: it neither waits
            // nor changes file data, and borrows no pointer.
            let result = unsafe {
                libc::sync_file_range(self.file.as_raw_fd(), 0, 0, libc::SYNC_FILE_RANGE_WRITE)
            };
            if result == -1 {
                Err(io::Error::last_os_error())
            } else {
                Ok(())
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "native writeback hint is unsupported",
            ))
        }
    }

    fn write_all_at(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt as _;
            self.file.write_all_at(bytes, offset)
        }
        #[cfg(not(unix))]
        {
            use std::io::{Seek as _, SeekFrom, Write as _};
            self.file.seek(SeekFrom::Start(offset))?;
            self.file.write_all(bytes)
        }
    }

    fn set_len(&mut self, length: u64) -> io::Result<()> {
        self.file.set_len(length)
    }

    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        std::io::Write::write_all(&mut self.file, bytes)
    }

    fn read_exact_at(&mut self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let mut bytes = vec![0; len];
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt as _;
            self.file.read_exact_at(&mut bytes, offset)?;
        }
        #[cfg(not(unix))]
        {
            use std::io::{Read as _, Seek as _, SeekFrom};
            self.file.seek(SeekFrom::Start(offset))?;
            self.file.read_exact(&mut bytes)?;
        }
        Ok(bytes)
    }

    #[cfg(target_os = "linux")]
    fn sync_overwrite(&mut self) -> io::Result<()> {
        self.file.sync_data()
    }

    fn sync_all(&mut self) -> io::Result<()> {
        self.file.sync_all()
    }

    fn sync_data(&mut self) -> io::Result<()> {
        self.file.sync_data()
    }

    fn file_len(&mut self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }
}

// Optional native COW creation. Unsupported filesystems retain the bounded
// copy path. The publisher independently verifies and syncs the output.
#[cfg(any(target_os = "macos", target_os = "linux"))]
#[allow(clippy::disallowed_methods)]
fn clone_source_file(path: &Path) -> io::Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt as _;
    // Do not follow a leaf symlink or block while opening a non-regular inode.
    // Managed directories may themselves live under an ordinary volume symlink.
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "clone source is not a regular file",
        ));
    }
    Ok(file)
}

#[cfg(target_os = "macos")]
#[allow(clippy::disallowed_methods)]
fn clone_read_write_direct(source: &Path, destination: &Path) -> io::Result<Option<HostFile>> {
    use std::os::unix::fs::PermissionsExt as _;
    use std::{
        ffi::CString,
        os::{
            fd::AsRawFd as _,
            unix::{ffi::OsStrExt as _, fs::OpenOptionsExt as _},
        },
    };
    let source = clone_source_file(source)?;
    let destination_c = CString::new(destination.as_os_str().as_bytes()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "clone destination contains NUL",
        )
    })?;
    // SAFETY: source owns a live readable regular-file descriptor; the C path
    // is NUL-terminated and lives through this synchronous call. Darwin creates
    // the destination exclusively and atomically, with independent writable
    // metadata/data semantics. See Apple's clonefile(2) manual in xnu/bsd/man.
    let result = unsafe {
        libc::fclonefileat(
            source.as_raw_fd(),
            libc::AT_FDCWD,
            destination_c.as_ptr(),
            0,
        )
    };
    if result != 0 {
        let error = io::Error::last_os_error();
        return match error.raw_os_error() {
            Some(libc::ENOTSUP | libc::EXDEV | libc::ENOSYS) => Ok(None),
            _ => Err(error),
        };
    }
    // A failed open after creation remains an uncertain owned name to the
    // publisher. It must keep its reservation and quarantine, never overwrite.
    // A read-only template may carry a read-only mode. Its independent clone
    // gets private owner access before opening the writable handle; source
    // permissions and bytes remain untouched.
    let mode_handle = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(destination)?;
    mode_handle.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    drop(mode_handle);
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(destination)?;
    Ok(Some(HostFile::from_io(DirectFile { file })))
}

#[cfg(target_os = "linux")]
#[allow(clippy::disallowed_methods)]
fn clone_read_write_direct(source: &Path, destination: &Path) -> io::Result<Option<HostFile>> {
    use std::os::fd::AsRawFd as _;
    let source = clone_source_file(source)?;
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(destination)?;
    // SAFETY: both descriptors are live regular files, and the destination was
    // just created exclusively for this operation. FICLONE receives an integer
    // source descriptor, not a pointer. The kernel supplies COW isolation.
    // https://man7.org/linux/man-pages/man2/FICLONE.2const.html
    let result = unsafe { libc::ioctl(file.as_raw_fd(), libc::FICLONE, source.as_raw_fd()) };
    if result == 0 {
        return Ok(Some(HostFile::from_io(DirectFile { file })));
    }
    let error = io::Error::last_os_error();
    match error.raw_os_error() {
        Some(
            libc::EOPNOTSUPP
            | libc::ENOTTY
            | libc::EXDEV
            | libc::EINVAL
            | libc::ENOSYS
            | libc::EBADF,
        ) => {
            drop(file);
            // This exact exclusive-create handle established ownership. Refund
            // the transient name only after its removal and directory barrier.
            std::fs::remove_file(destination)?;
            let parent = destination
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            std::fs::File::open(parent)?.sync_all()?;
            Ok(None)
        }
        _ => Err(error),
    }
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn clone_read_write_direct(_source: &Path, _destination: &Path) -> io::Result<Option<HostFile>> {
    Ok(None)
}

/// `sync_all` empties the drive's cache here. A barrier only keeps everything
/// that the drive received so far ahead of later writes, which costs far less.
#[cfg(target_os = "macos")]
#[allow(clippy::disallowed_methods)]
fn sync_staged_direct(paths: &[&Path]) -> io::Result<()> {
    use std::os::fd::AsRawFd as _;

    fn retry(mut call: impl FnMut() -> libc::c_int) -> io::Result<()> {
        loop {
            if call() != -1 {
                return Ok(());
            }
            let error = io::Error::last_os_error();
            if error.kind() != io::ErrorKind::Interrupted {
                return Err(error);
            }
        }
    }

    let Some((last, earlier)) = paths.split_last() else {
        return Ok(());
    };
    for path in earlier {
        let file = std::fs::File::open(path)?;
        // SAFETY: this live file owns the descriptor for each synchronous call.
        retry(|| unsafe { libc::fsync(file.as_raw_fd()) })?;
    }
    let file = std::fs::File::open(last)?;
    // SAFETY: as above. F_BARRIERFSYNC takes no argument.
    let barrier = retry(|| unsafe { libc::fcntl(file.as_raw_fd(), libc::F_BARRIERFSYNC) });
    match barrier.as_ref().map_err(io::Error::raw_os_error) {
        // This volume has no barriers. A full sync also covers the earlier
        // files. No other failure may be retried: a second sync can succeed
        // although the first one lost the data.
        Err(Some(libc::ENOTTY | libc::ENOTSUP | libc::EOPNOTSUPP | libc::EINVAL)) => {
            file.sync_all()
        }
        _ => barrier,
    }
}

/// Sync the files at the same time, so a journal can commit them together.
#[cfg(not(target_os = "macos"))]
#[allow(clippy::disallowed_methods)]
fn sync_staged_direct(paths: &[&Path]) -> io::Result<()> {
    let sync = |path: &Path| std::fs::File::open(path)?.sync_all();
    let Some((last, earlier)) = paths.split_last() else {
        return Ok(());
    };
    std::thread::scope(|scope| {
        let mut running = Vec::with_capacity(earlier.len());
        for path in earlier {
            running.push(std::thread::Builder::new().spawn_scoped(scope, move || sync(path))?);
        }
        sync(last)?;
        for file in running {
            file.join()
                .map_err(|_| io::Error::other("a staged file sync panicked"))??;
        }
        Ok(())
    })
}

fn file_metadata(metadata: std::fs::Metadata) -> HostMetadata {
    let modified_unix_millis = metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0);
    HostMetadata {
        len: metadata.len(),
        is_dir: metadata.is_dir(),
        is_file: metadata.is_file(),
        modified_unix_millis,
    }
}

#[allow(clippy::disallowed_methods)]
impl FileSystem for DirectFileSystem {
    fn create_read_write(&self, path: &Path) -> io::Result<HostFile> {
        Ok(HostFile::from_io(DirectFile {
            file: std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(path)?,
        }))
    }

    fn clone_read_write(&self, source: &Path, destination: &Path) -> io::Result<Option<HostFile>> {
        clone_read_write_direct(source, destination)
    }

    fn open_read_write(&self, path: &Path) -> io::Result<HostFile> {
        Ok(HostFile::from_io(DirectFile {
            file: std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(path)?,
        }))
    }

    fn lock_file(&self, path: &Path) -> io::Result<HostFileLock> {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        file.try_lock().map_err(io::Error::from)?;
        Ok(Box::new(DirectFileLock {
            file,
            process: lock_process(),
        }))
    }

    fn temporary_file(&self, directory: Option<&Path>) -> io::Result<HostFile> {
        let file = match directory {
            Some(directory) => tempfile::tempfile_in(directory)?,
            None => tempfile::tempfile()?,
        };
        Ok(HostFile::from_io(DirectFile { file }))
    }

    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        std::fs::read(path)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<HostDirEntry>> {
        self.read_dir_iter(path)?.collect()
    }

    fn read_dir_iter(&self, path: &Path) -> io::Result<HostDirIterator> {
        Ok(Box::new(std::fs::read_dir(path)?.map(|entry| {
            let entry = entry?;
            let file_type = entry.file_type()?;
            Ok(HostDirEntry {
                path: entry.path(),
                file_name: entry.file_name(),
                is_dir: file_type.is_dir(),
            })
        })))
    }

    fn metadata(&self, path: &Path) -> io::Result<HostMetadata> {
        Ok(file_metadata(std::fs::metadata(path)?))
    }

    fn symlink_metadata(&self, path: &Path) -> io::Result<HostMetadata> {
        Ok(file_metadata(std::fs::symlink_metadata(path)?))
    }

    fn create(&self, path: &Path) -> io::Result<HostFile> {
        Ok(HostFile::from_io(DirectFile {
            file: std::fs::File::create(path)?,
        }))
    }

    fn open(&self, path: &Path) -> io::Result<HostFile> {
        Ok(HostFile::from_io(DirectFile {
            file: std::fs::File::open(path)?,
        }))
    }

    fn open_immutable_extent(&self, path: &Path) -> io::Result<HostFile> {
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            // A first page read can otherwise wait for an unrelated journal
            // commit just to dirty atime. Preserve ordinary access for a
            // readable file owned by another uid or an unsupported filesystem.
            match std::fs::OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NOATIME)
                .open(path)
            {
                Ok(file) => return Ok(HostFile::from_io(DirectFile { file })),
                Err(error)
                    if matches!(
                        error.raw_os_error(),
                        Some(libc::EPERM | libc::EINVAL | libc::EOPNOTSUPP)
                    ) => {}
                Err(error) => return Err(error),
            }
        }
        self.open(path)
    }

    fn create_new(&self, path: &Path) -> io::Result<HostFile> {
        Ok(HostFile::from_io(DirectFile {
            file: std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(path)?,
        }))
    }

    fn set_modified_unix_millis(&self, path: &Path, millis: i64) -> io::Result<()> {
        let millis = u64::try_from(millis)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "negative file timestamp"))?;
        let modified = UNIX_EPOCH
            .checked_add(Duration::from_millis(millis))
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "file timestamp exceeds host clock",
                )
            })?;
        std::fs::File::options()
            .write(true)
            .open(path)?
            .set_times(std::fs::FileTimes::new().set_modified(modified))
    }

    fn write(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        std::fs::write(path, bytes)
    }

    fn sync_all(&self, path: &Path) -> io::Result<()> {
        std::fs::File::open(path)?.sync_all()
    }

    fn sync_staged(&self, paths: &[&Path]) -> io::Result<()> {
        sync_staged_direct(paths)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        std::fs::rename(from, to)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        std::fs::remove_file(path)
    }

    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        std::fs::remove_dir_all(path)
    }

    fn remove_dir_batch(&self, path: &Path, limit: usize) -> io::Result<bool> {
        if limit == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "empty cleanup budget",
            ));
        }
        let metadata = match std::fs::symlink_metadata(path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(true),
            Err(error) => return Err(error),
        };
        if !metadata.is_dir() {
            remove_direct_leaf(path, metadata.file_type())?;
            return Ok(true);
        }
        let mut current = path.to_path_buf();
        let mut removed = 0;
        loop {
            // Keep one path and one entry, releasing each directory iterator
            // before descending. Wide trees consume no inventory-sized memory,
            // and deep trees do not keep a stack of open directory handles.
            let next = std::fs::read_dir(&current)?.next().transpose()?;
            if let Some(entry) = next {
                let kind = entry.file_type()?;
                if kind.is_dir() {
                    current = entry.path();
                    continue;
                }
                remove_direct_leaf(&entry.path(), kind)?;
            } else {
                std::fs::remove_dir(&current)?;
                if current == path {
                    return Ok(true);
                }
                current.pop();
            }
            removed += 1;
            if removed == limit {
                return Ok(false);
            }
        }
    }

    fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        std::fs::create_dir_all(path)
    }
}

/// A failure to dispatch or join one host blocking job.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostTaskError {
    message: String,
}

impl HostTaskError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl std::fmt::Display for HostTaskError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for HostTaskError {}

#[derive(Clone)]
struct Inner {
    now_unix_millis: Arc<NowUnixMillis>,
    file_age: Arc<FileAge>,
    read_file: Arc<ReadFile>,
    run_blocking: Arc<RunBlocking>,
    filesystem: Arc<dyn FileSystem>,
}

/// The clock and executor facilities used by the LTX engine.
///
/// The default uses the host clock, filesystem, and Tokio executor. A caller
/// can inject one object when it needs to own these observations and jobs.
#[derive(Clone)]
pub struct LtxHost {
    inner: Arc<Inner>,
}

impl LtxHost {
    /// Creates an injected host from four cohesive facilities.
    pub fn new<N, A, R, RF, B, BF>(now: N, age: A, read: R, blocking: B) -> Self
    where
        N: Fn() -> i64 + Send + Sync + 'static,
        A: Fn(&Path) -> io::Result<Duration> + Send + Sync + 'static,
        R: Fn(PathBuf) -> RF + Send + Sync + 'static,
        RF: Future<Output = io::Result<Vec<u8>>> + Send + 'static,
        B: Fn(BlockingJob) -> BF + Send + Sync + 'static,
        BF: Future<Output = Result<(), HostTaskError>> + Send + 'static,
    {
        Self {
            inner: Arc::new(Inner {
                now_unix_millis: Arc::new(now),
                file_age: Arc::new(age),
                read_file: Arc::new(move |path| Box::pin(read(path))),
                run_blocking: Arc::new(move |job| Box::pin(blocking(job))),
                filesystem: Arc::new(DirectFileSystem),
            }),
        }
    }

    /// Selects the filesystem used by synchronous local LTX operations.
    /// Cloned hosts retain their previous filesystem and share the injected
    /// clock/executor facilities; selecting an adapter never mutates a peer.
    pub fn with_filesystem(mut self, filesystem: Arc<dyn FileSystem>) -> Self {
        Arc::make_mut(&mut self.inner).filesystem = filesystem;
        self
    }

    pub fn filesystem(&self) -> Arc<dyn FileSystem> {
        self.inner.filesystem.clone()
    }

    pub fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        self.inner.filesystem.read(path)
    }

    pub fn read_dir(&self, path: &Path) -> io::Result<Vec<HostDirEntry>> {
        self.inner.filesystem.read_dir(path)
    }

    pub fn metadata(&self, path: &Path) -> io::Result<HostMetadata> {
        self.inner.filesystem.metadata(path)
    }

    pub fn create(&self, path: &Path) -> io::Result<HostFile> {
        self.inner.filesystem.create(path)
    }

    pub fn open(&self, path: &Path) -> io::Result<HostFile> {
        self.inner.filesystem.open(path)
    }

    pub fn write(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        self.inner.filesystem.write(path, bytes)
    }

    pub fn sync_all(&self, path: &Path) -> io::Result<()> {
        self.inner.filesystem.sync_all(path)
    }

    pub fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.inner.filesystem.rename(from, to)
    }

    pub fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.inner.filesystem.remove_file(path)
    }

    pub fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        self.inner.filesystem.remove_dir_all(path)
    }

    pub fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        self.inner.filesystem.create_dir_all(path)
    }

    /// Returns the current wall time as Unix milliseconds.
    pub fn now_unix_millis(&self) -> i64 {
        (self.inner.now_unix_millis)()
    }

    /// Returns the age of one file according to the host wall-clock view.
    pub fn file_age(&self, path: &Path) -> io::Result<Duration> {
        (self.inner.file_age)(path)
    }

    /// Reads one compactor input through the host executor.
    pub async fn read_file(&self, path: impl Into<PathBuf>) -> io::Result<Vec<u8>> {
        (self.inner.read_file)(path.into()).await
    }

    /// Runs one CPU or filesystem job through the host blocking executor.
    pub async fn run_blocking<T, F>(&self, operation: F) -> Result<T, HostTaskError>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        let (send, receive) = tokio::sync::oneshot::channel();
        let job = Box::new(move || {
            let output = std::panic::catch_unwind(std::panic::AssertUnwindSafe(operation))
                .map_err(|_| HostTaskError::new("the host blocking job panicked"));
            let _ = send.send(output);
        });
        (self.inner.run_blocking)(job).await?;
        receive
            .await
            .map_err(|_| HostTaskError::new("the host blocking job stopped without a result"))?
    }
}

// This is the lower crate's stand-alone production backend. cellule injects an
// execution-domain-backed host on every engine path.
#[allow(clippy::disallowed_methods)]
impl Default for LtxHost {
    fn default() -> Self {
        Self::new(
            || {
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|duration| duration.as_millis() as i64)
                    .unwrap_or(0)
            },
            |path| {
                let modified = std::fs::metadata(path)?.modified()?;
                Ok(SystemTime::now()
                    .duration_since(modified)
                    .unwrap_or(Duration::ZERO))
            },
            |path| async move { tokio::fs::read(path).await },
            |job| async move {
                tokio::task::spawn_blocking(job)
                    .await
                    .map_err(|error| HostTaskError::new(error.to_string()))
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    #[test]
    #[allow(clippy::disallowed_methods)] // The test creates the local file it reads.
    fn immutable_extent_reads_preserve_access_time_on_owned_local_files() {
        use std::time::SystemTime;
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("extent");
        let file = std::fs::File::create(&path).unwrap();
        file.set_len(4096).unwrap();
        file.set_times(std::fs::FileTimes::new().set_accessed(SystemTime::UNIX_EPOCH))
            .unwrap();
        let before = file.metadata().unwrap().accessed().unwrap();
        let mut reader = DirectFileSystem.open_immutable_extent(&path).unwrap();
        assert_eq!(reader.read_exact_at(0, 4096).unwrap(), vec![0; 4096]);
        assert_eq!(file.metadata().unwrap().accessed().unwrap(), before);
    }

    #[test]
    fn cloned_hosts_select_filesystems_without_changing_their_peers() {
        let original = LtxHost::new(
            || 42,
            |_| Ok(Duration::from_secs(3)),
            |_| async { Ok(vec![7]) },
            |job| async move {
                job();
                Ok(())
            },
        );
        let peer = original.clone();
        let before = original.filesystem();
        let replacement: Arc<dyn FileSystem> = Arc::new(DirectFileSystem);
        let selected = original.with_filesystem(replacement.clone());
        assert!(Arc::ptr_eq(&peer.filesystem(), &before));
        assert!(Arc::ptr_eq(&selected.filesystem(), &replacement));
        assert_eq!(selected.now_unix_millis(), 42);
        assert_eq!(
            selected.file_age(Path::new("unused")).unwrap(),
            Duration::from_secs(3)
        );
        assert_eq!(peer.now_unix_millis(), 42);
    }

    #[test]
    fn a_staged_sync_covers_every_file_and_reports_a_missing_one() {
        let root = tempfile::tempdir().unwrap();
        let files = ["first", "second", "third"].map(|name| root.path().join(name));
        for file in &files {
            DirectFileSystem.write(file, b"content").unwrap();
        }
        let absent = root.path().join("absent");
        for count in 0..=files.len() {
            let mut paths = files[..count]
                .iter()
                .map(PathBuf::as_path)
                .collect::<Vec<_>>();
            DirectFileSystem.sync_staged(&paths).unwrap();
            for position in 0..count {
                let staged = std::mem::replace(&mut paths[position], &absent);
                let error = DirectFileSystem.sync_staged(&paths).unwrap_err();
                assert_eq!(error.kind(), io::ErrorKind::NotFound);
                paths[position] = staged;
            }
        }
    }
}
