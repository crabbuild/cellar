// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// Modified for Cellule from Celld.
//! paged_vfs.rs — a SQLite VFS that faults main-db pages in from the bucket.
//!
//! The fault-in model of paged restore. The main db is a real local file
//! that starts sparse, sized to the pinned cut. On a read of a page the
//! local file does not hold yet, the VFS fetches that page's run from the
//! bucket ([`PageSource`]), writes it into the local file, then lets SQLite
//! read it normally. SQLite otherwise runs as usual over the local file —
//! WAL, page-1 writes, checkpoint — and faulting is hydration.
//!
//! It is a thin wrapper over a base VFS (the host's named VFS, or SQLite's
//! default): every method forwards, except the main db's `xRead`, which
//! faults first, `xWrite` and `xTruncate`, which keep the hydration set
//! honest, and `xOpen`, which sizes the sparse file. The invariants:
//!
//! - One registration serves one database. The hydration set is per
//!   registration, shared by every connection to that file, so a checkpoint
//!   or an earlier fault by one connection is never overwritten by another
//!   connection re-faulting the older cut page.
//! - A page is faulted at most once, and only when the local file does not
//!   hold newer bytes: a page a connection wrote (a checkpoint) is marked
//!   hydrated, and a run that arrives with a fault only fills pages not yet
//!   hydrated.
//! - A page absent from the cut past the commit reads as
//!   the sparse file's zeros, and is marked resolved so it never faults again.
//! - Pages truncated away are forgotten, so a later regrowth faults or
//!   writes them afresh rather than trusting stale marks.
//! - A registration serves one file, the cell's database; any other main
//!   database opened by its name is a plain file, so no second sparse view
//!   can mark the cell's hydration set for bytes the cell never received.
//! - The fault runs on the calling thread and touches no runtime; a failure
//!   surfaces to SQLite as `SQLITE_IOERR_READ` on that read.
//! - A registration lives as long as anything can reach it. Its name, each
//!   [`open_connection`] in progress, each file open through it and each
//!   hydrator hold a share, and the last share frees it. Unregistering gives
//!   up the name's share without waiting for the others: SQLite opens nothing
//!   new through the VFS, and a hydration step that is still running stops
//!   before its next fault.
//!
//! The extent working-image adapter shares these base-VFS forwarding and file
//! lifetime rules. It uses one bounded slot per 4 MiB extent, no per-page
//! hydration inventory. Its own serialized main-file operations preserve partial
//! writes, quota and truncate/regrow semantics; advisory file sizing cannot
//! bypass that tracker. The paged-restore hydrator does not accept this adapter.

use crate::extent::working::{MainFile, MainWorkspace};
use crate::ltx::lock_pgno;
use crate::paged::PageSource;
use rusqlite::ffi;
use std::collections::{BTreeMap, HashMap};
use std::ffi::{c_void, CStr, CString};
use std::os::raw::{c_char, c_int};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

/// Allocate one bit per page in populated 64-page ranges. A sparse cut
/// or a high SQLite lock page must not allocate up to the highest page.
/// Track writes beyond the cut too, but never count them toward hydration.
#[derive(Default)]
struct Hydrated {
    words: HashMap<u32, u64>,
    commit: u32,
    count: u32,
}

impl Hydrated {
    fn contains(&self, page: &u32) -> bool {
        self.words
            .get(&(page / 64))
            .is_some_and(|word| word & (1 << (page % 64)) != 0)
    }

    fn insert(&mut self, page: u32) {
        let word = self.words.entry(page / 64).or_default();
        let mask = 1 << (page % 64);
        if *word & mask == 0 {
            *word |= mask;
            self.count += u32::from(page != 0 && page <= self.commit);
        }
    }

    fn truncate(&mut self, keep: u32) {
        // A truncation above the cut leaves the cached count unchanged.
        let last = keep / 64;
        self.words.retain(|&index, word| {
            if index == last {
                *word &= u64::MAX >> (63 - keep % 64);
            }
            index <= last && *word != 0
        });
        if keep < self.commit {
            self.count = self
                .words
                .values()
                .map(|word| word.count_ones())
                .sum::<u32>()
                - u32::from(self.contains(&0));
        }
    }
}

/// Type-erased page reader so one VFS registration can serve any client type.
pub trait PageReader: Send + Sync {
    fn page_size(&self) -> u32;

    fn commit(&self) -> u32;

    /// The cut's bytes for `pgno` and the pages stored right after it that
    /// came along in the same read (first entry is `pgno`); empty if the cut
    /// has no such page.
    fn read_run(&self, pgno: u32) -> crate::error::Result<Vec<(u32, Vec<u8>)>>;

    /// Faults served so far, for the hydration count.
    fn faults(&self) -> u64 {
        0
    }
}

impl PageReader for PageSource {
    fn page_size(&self) -> u32 {
        PageSource::page_size(self)
    }

    fn commit(&self) -> u32 {
        PageSource::commit(self)
    }

    fn read_run(&self, pgno: u32) -> crate::error::Result<Vec<(u32, Vec<u8>)>> {
        self.read_run_blocking(pgno)
    }

    fn faults(&self) -> u64 {
        PageSource::faults(self)
    }
}

#[derive(Clone)]
enum Backing {
    Pages(Arc<dyn PageReader>),
    Extents(Arc<MainWorkspace>),
}

impl Backing {
    fn pages(&self) -> Option<&Arc<dyn PageReader>> {
        match self {
            Self::Pages(reader) => Some(reader),
            Self::Extents(_) => None,
        }
    }

    fn root(&self) -> Option<&Arc<MainWorkspace>> {
        match self {
            Self::Extents(root) => Some(root),
            Self::Pages(_) => None,
        }
    }
}

/// A VFS on SQLite's list, or about to be put there.
struct VfsPtr(*mut ffi::sqlite3_vfs);

// SAFETY: SQLite hands a listed VFS to whichever thread opens a database, so
// its methods already serve every thread. Once listed, only SQLite writes to
// the struct, and only its list link, under SQLite's own mutex.
unsafe impl Send for VfsPtr {}

// SAFETY: as for `Send`. Threads sharing the pointer read only fields that
// are fixed before the listing.
unsafe impl Sync for VfsPtr {}

/// Per-registration state, hung off the VFS `pAppData`.
///
/// SQLite keeps bare pointers to the VFS, and so to this state, until the last
/// file opened through it closes: the pager's close deletes the WAL through
/// `xDelete`, which reads `pAppData`. So everything that can still reach the
/// two holds a share of them: the name, in [`REGISTRATIONS`]; each open in
/// progress, in [`open_connection`]; each open file, in its [`FileState`]; and
/// each [`Hydrator`]. The last share frees both.
struct VfsAppData {
    /// The VFS whose `pAppData` this is.
    vfs: VfsPtr,
    base: VfsPtr,
    /// The cell's database, as the base VFS spells it: the one file the
    /// registration serves.
    path: CString,
    wal_path: CString,
    backing: Backing,
    /// Set once the name is unregistered, which is when the cell closes.
    /// The state itself stays valid for every remaining share.
    retired: AtomicBool,
    /// Pages whose newest bytes the local main-db file already holds, shared
    /// by every connection opened through this registration. Per-connection
    /// sets would let a later connection re-fault the older cut page over a
    /// page another connection already checkpointed — silent data rollback.
    /// One registration serves one database, so registration scope is
    /// database scope.
    hydrated: Arc<Mutex<Hydrated>>,
}

impl Drop for VfsAppData {
    fn drop(&mut self) {
        // SAFETY: `register` leaked both allocations to this state. No share
        // is left, so SQLite no longer lists the VFS and no open file can
        // call through it.
        unsafe {
            drop(CString::from_raw((*self.vfs.0).zName.cast_mut()));
            drop(Box::from_raw(self.vfs.0));
        }
    }
}

/// Our `sqlite3_file` subclass: SQLite reads `methods` (first field); the rest is
/// ours. `base` is the underlying VFS's file; `state` its fault-in bookkeeping.
#[repr(C)]
struct PagedFile {
    methods: *const ffi::sqlite3_io_methods,
    base: *mut ffi::sqlite3_file,
    state: *mut FileState,
}

struct FileState {
    /// The file's share of the registration it was opened through.
    _registration: Arc<VfsAppData>,
    /// `Some` only for the main db; other files (WAL, journal) forward untouched.
    backing: Option<Backing>,
    wal: Option<Arc<MainWorkspace>>,
    /// The registration's shared hydration set (see [`VfsAppData::hydrated`]).
    hydrated: Arc<Mutex<Hydrated>>,
    page_size: u32,
}

unsafe fn base_vfs(vfs: *mut ffi::sqlite3_vfs) -> *mut ffi::sqlite3_vfs {
    (*((*vfs).pAppData as *mut VfsAppData)).base.0
}

unsafe fn base_methods(file: *mut ffi::sqlite3_file) -> *const ffi::sqlite3_io_methods {
    let paged = file as *mut PagedFile;
    (*(*paged).base).pMethods
}

struct MainIo(*mut ffi::sqlite3_file);

impl MainFile for MainIo {
    fn size(&mut self) -> Result<u64, i32> {
        let mut length = 0;
        // SAFETY: SQLite owns this live base file for the complete synchronous
        // wrapper callback. The output is a valid sqlite3_int64 pointer.
        let result = unsafe { ((*(*self.0).pMethods).xFileSize.unwrap())(self.0, &mut length) };
        if result != ffi::SQLITE_OK {
            return Err(result);
        }
        u64::try_from(length).map_err(|_| ffi::SQLITE_IOERR_FSTAT)
    }

    fn read(&mut self, offset: u64, bytes: &mut [u8]) -> Result<(), i32> {
        let length = c_int::try_from(bytes.len()).map_err(|_| ffi::SQLITE_IOERR_READ)?;
        let offset = i64::try_from(offset).map_err(|_| ffi::SQLITE_IOERR_READ)?;
        // SAFETY: the live base file receives this exact writable buffer for
        // the synchronous call; both integer conversions were checked.
        let result = unsafe {
            ((*(*self.0).pMethods).xRead.unwrap())(
                self.0,
                bytes.as_mut_ptr().cast(),
                length,
                offset,
            )
        };
        if result == ffi::SQLITE_OK {
            Ok(())
        } else {
            Err(result)
        }
    }

    fn write(&mut self, offset: u64, bytes: &[u8]) -> Result<(), i32> {
        let length = c_int::try_from(bytes.len()).map_err(|_| ffi::SQLITE_IOERR_WRITE)?;
        let offset = i64::try_from(offset).map_err(|_| ffi::SQLITE_IOERR_WRITE)?;
        // SAFETY: the live base file receives the exact immutable slice for
        // this synchronous call; it cannot outlive the caller's buffer.
        let result = unsafe {
            ((*(*self.0).pMethods).xWrite.unwrap())(self.0, bytes.as_ptr().cast(), length, offset)
        };
        if result == ffi::SQLITE_OK {
            Ok(())
        } else {
            Err(result)
        }
    }

    fn truncate(&mut self, length: u64) -> Result<(), i32> {
        let length = i64::try_from(length).map_err(|_| ffi::SQLITE_IOERR_TRUNCATE)?;
        // SAFETY: this base file stays live throughout the wrapper callback.
        let result = unsafe { ((*(*self.0).pMethods).xTruncate.unwrap())(self.0, length) };
        if result == ffi::SQLITE_OK {
            Ok(())
        } else {
            Err(result)
        }
    }
}

// ── file methods ────────────────────────────────────────────────────────────

/// A panic here would unwind across `extern "C"` and abort the process; the
/// fault path spawns threads and locks a mutex, both of which can panic.
/// It is an I/O error to the query instead.
unsafe extern "C" fn x_read(
    file: *mut ffi::sqlite3_file,
    buf: *mut c_void,
    amt: c_int,
    ofst: ffi::sqlite3_int64,
) -> c_int {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        x_read_inner(file, buf, amt, ofst)
    }))
    .unwrap_or(ffi::SQLITE_IOERR_READ)
}

unsafe fn x_read_inner(
    file: *mut ffi::sqlite3_file,
    buf: *mut c_void,
    amt: c_int,
    ofst: ffi::sqlite3_int64,
) -> c_int {
    let paged = file as *mut PagedFile;
    let state = &*(*paged).state;
    if let Some(root) = state.backing.as_ref().and_then(Backing::root) {
        if ofst < 0 || amt <= 0 {
            return ffi::SQLITE_IOERR_READ;
        }
        // SAFETY: SQLite supplies amt writable bytes for its xRead call. The
        // root and base file are retained by this wrapper's FileState.
        let output = std::slice::from_raw_parts_mut(buf.cast::<u8>(), amt as usize);
        return root
            .read(ofst as u64, output, &mut MainIo((*paged).base))
            .err()
            .unwrap_or(ffi::SQLITE_OK);
    }
    if let Some(reader) = state.backing.as_ref().and_then(Backing::pages) {
        let ps = state.page_size.max(1) as i64;
        let first = (ofst / ps) as u32 + 1;
        let last = ((ofst + amt as i64 - 1) / ps) as u32 + 1;
        for pgno in first..=last {
            if state.hydrated.lock().unwrap().contains(&pgno) {
                continue;
            }
            // The fetch runs without the lock, so a fault by one connection
            // never stalls another's read of a hydrated page, and a
            // background hydration step never stalls a foreground fault.
            // Two faults of one run both fetch; the loser writes nothing.
            let run = match reader.read_run(pgno) {
                Ok(run) => run,
                // The fill can complete while this fetch is in flight, and
                // then the owner's epoch GC may delete the objects the fetch
                // reads. The page is in the local file by then; read it there
                // instead of failing the query.
                Err(_) if state.hydrated.lock().unwrap().contains(&pgno) => continue,
                Err(_) => return ffi::SQLITE_IOERR_READ,
            };
            let mut hydrated = state.hydrated.lock().unwrap();
            if hydrated.contains(&pgno) {
                continue;
            }
            // Absent in the cut. Past the commit (or the lock page) the
            // sparse file's zeros stand; mark resolved so we do not re-fault.
            // Inside it the map is broken — a plan starts with a snapshot,
            // and a snapshot carries every page — and zeros would go out as
            // data (a 2 GB opener two thirds holes, fleet 2026-09-02): fail
            // the read instead.
            if run.is_empty() {
                if pgno <= reader.commit() && pgno != lock_pgno(ps as u32) {
                    return ffi::SQLITE_IOERR_READ;
                }
                hydrated.insert(pgno);
                continue;
            }
            // Hydrate the whole run, except a page that already holds newer
            // bytes (a checkpoint, or an earlier run) — the cut is older.
            for (pgno_, page) in run {
                if pgno_ != pgno && hydrated.contains(&pgno_) {
                    continue;
                }
                let base = (*paged).base;
                let write = (*base_methods(file)).xWrite.unwrap();
                let rc = write(
                    base,
                    page.as_ptr() as *const c_void,
                    page.len() as c_int,
                    (pgno_ as i64 - 1) * ps,
                );
                if rc != ffi::SQLITE_OK {
                    return rc;
                }
                hydrated.insert(pgno_);
            }
        }
    }
    let read = (*base_methods(file)).xRead.unwrap();
    read((*paged).base, buf, amt, ofst)
}

unsafe extern "C" fn x_write(
    file: *mut ffi::sqlite3_file,
    buf: *const c_void,
    amt: c_int,
    ofst: ffi::sqlite3_int64,
) -> c_int {
    // A write (e.g. a checkpoint) establishes the newest bytes for its pages, so
    // mark them hydrated to keep a later read from faulting an older cut page
    // over them.
    let paged = file as *mut PagedFile;
    let state = &*(*paged).state;
    if let Some(root) = &state.wal {
        if ofst < 0 || amt <= 0 {
            return ffi::SQLITE_IOERR_WRITE;
        }
        return std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            // SAFETY: SQLite supplies exactly amt readable bytes for xWrite.
            let bytes = std::slice::from_raw_parts(buf.cast::<u8>(), amt as usize);
            root.write_wal(ofst as u64, bytes, &mut MainIo((*paged).base))
                .err()
                .unwrap_or(ffi::SQLITE_OK)
        }))
        .unwrap_or(ffi::SQLITE_IOERR_WRITE);
    }
    if let Some(root) = state.backing.as_ref().and_then(Backing::root) {
        if ofst < 0 || amt <= 0 {
            return ffi::SQLITE_IOERR_WRITE;
        }
        return std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            // SAFETY: SQLite supplies amt readable bytes for its xWrite call.
            // Panic containment prevents unwinding through SQLite's C frames.
            let bytes = std::slice::from_raw_parts(buf.cast::<u8>(), amt as usize);
            root.write(ofst as u64, bytes, &mut MainIo((*paged).base))
                .err()
                .unwrap_or(ffi::SQLITE_OK)
        }))
        .unwrap_or(ffi::SQLITE_IOERR_WRITE);
    }
    if state.backing.as_ref().and_then(Backing::pages).is_some() {
        let ps = state.page_size.max(1) as i64;
        let first = (ofst / ps) as u32 + 1;
        let last = ((ofst + amt as i64 - 1) / ps) as u32 + 1;
        let mut hydrated = state.hydrated.lock().unwrap();
        let write = (*base_methods(file)).xWrite.unwrap();
        let rc = write((*paged).base, buf, amt, ofst);
        // Only bytes that landed count: a mark on a failed write would turn
        // the page into a hole the fault path never fills.
        if rc == ffi::SQLITE_OK {
            for page in first..=last {
                hydrated.insert(page);
            }
        }
        return rc;
    }
    let write = (*base_methods(file)).xWrite.unwrap();
    write((*paged).base, buf, amt, ofst)
}

unsafe extern "C" fn x_close(file: *mut ffi::sqlite3_file) -> c_int {
    let paged = file as *mut PagedFile;
    let rc = match (*base_methods(file)).xClose {
        Some(close) => close((*paged).base),
        None => ffi::SQLITE_OK,
    };
    ffi::sqlite3_free((*paged).base as *mut c_void);
    // This can be the share that frees the VFS. A pager is done with it before
    // it closes its database file.
    drop(Box::from_raw((*paged).state));
    rc
}

/// Forward an io-method to the base file verbatim.
macro_rules! forward_io {
    ($name:ident ( $($arg:ident : $ty:ty),* ) $(-> $ret:ty)? => $field:ident) => {
        unsafe extern "C" fn $name(file: *mut ffi::sqlite3_file $(, $arg: $ty)*) $(-> $ret)? {
            let paged = file as *mut PagedFile;
            let m = (*base_methods(file)).$field.unwrap();
            m((*paged).base $(, $arg)*)
        }
    };
}

unsafe extern "C" fn x_truncate(file: *mut ffi::sqlite3_file, size: ffi::sqlite3_int64) -> c_int {
    // Pages past the new size are gone from the local file; drop their marks
    // so a later regrowth faults or writes them afresh instead of reading
    // the base file's zeros as hydrated data.
    let paged = file as *mut PagedFile;
    let state = &*(*paged).state;
    if let Some(root) = &state.wal {
        if size < 0 {
            return ffi::SQLITE_IOERR_TRUNCATE;
        }
        return std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            root.truncate_wal(size as u64, &mut MainIo((*paged).base))
                .err()
                .unwrap_or(ffi::SQLITE_OK)
        }))
        .unwrap_or(ffi::SQLITE_IOERR_TRUNCATE);
    }
    if let Some(root) = state.backing.as_ref().and_then(Backing::root) {
        if size < 0 {
            return ffi::SQLITE_IOERR_TRUNCATE;
        }
        return std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            root.truncate(size as u64, &mut MainIo((*paged).base))
                .err()
                .unwrap_or(ffi::SQLITE_OK)
        }))
        .unwrap_or(ffi::SQLITE_IOERR_TRUNCATE);
    }
    if state.backing.as_ref().and_then(Backing::pages).is_some() {
        let ps = state.page_size.max(1) as i64;
        let keep = ((size + ps - 1) / ps).max(0) as u32;
        state.hydrated.lock().unwrap().truncate(keep);
    }
    let truncate = (*base_methods(file)).xTruncate.unwrap();
    truncate((*paged).base, size)
}
forward_io!(x_sync(flags: c_int) -> c_int => xSync);
forward_io!(x_file_size(size: *mut ffi::sqlite3_int64) -> c_int => xFileSize);
forward_io!(x_lock(lock: c_int) -> c_int => xLock);
forward_io!(x_unlock(lock: c_int) -> c_int => xUnlock);
forward_io!(x_check_reserved_lock(out: *mut c_int) -> c_int => xCheckReservedLock);

unsafe extern "C" fn x_file_control(
    file: *mut ffi::sqlite3_file,
    op: c_int,
    arg: *mut c_void,
) -> c_int {
    let paged = file as *mut PagedFile;
    let state = &*(*paged).state;
    if (state.backing.as_ref().and_then(Backing::root).is_some() || state.wal.is_some())
        && matches!(
            op,
            ffi::SQLITE_FCNTL_SIZE_HINT | ffi::SQLITE_FCNTL_CHUNK_SIZE
        )
    {
        // Advisory preallocation must not change the file length outside the
        // root's tracked xWrite/xTruncate boundary. Sparse growth stays bounded.
        return ffi::SQLITE_OK;
    }
    match (*base_methods(file)).xFileControl {
        Some(control) => control((*paged).base, op, arg),
        None => ffi::SQLITE_NOTFOUND,
    }
}
forward_io!(x_sector_size() -> c_int => xSectorSize);
forward_io!(x_device_characteristics() -> c_int => xDeviceCharacteristics);
forward_io!(x_shm_map(pg: c_int, sz: c_int, ext: c_int, out: *mut *mut c_void) -> c_int => xShmMap);
forward_io!(x_shm_lock(ofst: c_int, n: c_int, flags: c_int) -> c_int => xShmLock);
forward_io!(x_shm_unmap(delete: c_int) -> c_int => xShmUnmap);

unsafe extern "C" fn x_shm_barrier(file: *mut ffi::sqlite3_file) {
    if let Some(barrier) = (*base_methods(file)).xShmBarrier {
        let paged = file as *mut PagedFile;
        barrier((*paged).base);
    }
}

static PAGED_IO_METHODS: ffi::sqlite3_io_methods = ffi::sqlite3_io_methods {
    iVersion: 2,
    xClose: Some(x_close),
    xRead: Some(x_read),
    xWrite: Some(x_write),
    xTruncate: Some(x_truncate),
    xSync: Some(x_sync),
    xFileSize: Some(x_file_size),
    xLock: Some(x_lock),
    xUnlock: Some(x_unlock),
    xCheckReservedLock: Some(x_check_reserved_lock),
    xFileControl: Some(x_file_control),
    xSectorSize: Some(x_sector_size),
    xDeviceCharacteristics: Some(x_device_characteristics),
    xShmMap: Some(x_shm_map),
    xShmLock: Some(x_shm_lock),
    xShmBarrier: Some(x_shm_barrier),
    xShmUnmap: Some(x_shm_unmap),
    xFetch: None,
    xUnfetch: None,
};

// ── vfs methods ───────────────────────────────────────────────────────────────

/// The path SQLite hands `xOpen` is the base VFS's full pathname (absolute,
/// symlinks resolved on unix), so the registered path is spelled the same
/// way, by the same VFS, before the comparison.
unsafe fn full_pathname(base: *mut ffi::sqlite3_vfs, path: &Path) -> Option<CString> {
    let raw = CString::new(path.as_os_str().as_encoded_bytes()).ok()?;
    let mut out = vec![0u8; (*base).mxPathname as usize + 1];
    let full = (*base).xFullPathname?;
    let rc = full(
        base,
        raw.as_ptr(),
        out.len() as c_int,
        out.as_mut_ptr().cast(),
    );
    // SQLITE_OK_SYMLINK (OK in the low byte) reports a resolved symlink.
    if rc & 0xff != ffi::SQLITE_OK {
        return None;
    }
    CStr::from_bytes_until_nul(&out).ok().map(CStr::to_owned)
}

unsafe extern "C" fn x_open(
    vfs: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    file: *mut ffi::sqlite3_file,
    flags: c_int,
    out_flags: *mut c_int,
) -> c_int {
    let app = (*vfs).pAppData.cast_const().cast::<VfsAppData>();
    // SAFETY: `pAppData` points into the `Arc` that `register` built. Whoever
    // opens by name has to keep that alive until this takes the file's share,
    // as `open_connection` does.
    Arc::increment_strong_count(app);
    let app = Arc::from_raw(app);
    let base = app.base.0;
    // A separate base file, sized as the base VFS expects.
    let base_file = ffi::sqlite3_malloc((*base).szOsFile) as *mut ffi::sqlite3_file;
    if base_file.is_null() {
        return ffi::SQLITE_NOMEM;
    }
    std::ptr::write_bytes(base_file as *mut u8, 0, (*base).szOsFile as usize);

    let open = (*base).xOpen.unwrap();
    let rc = open(base, name, base_file, flags, out_flags);
    if rc != ffi::SQLITE_OK {
        ffi::sqlite3_free(base_file as *mut c_void);
        return rc;
    }

    // The registration serves one file: the cell's database. Any other
    // main database opened by this VFS name (a backup destination, an
    // inspection copy, a neighbour's file) is a plain file, because a second
    // sparse view of the cut would share the hydration set and mark pages
    // the cell's file never received, so the cell reads holes
    // (CellulePagedVfs.tla, `BreakSecondFileShares`).
    let is_cell = flags & ffi::SQLITE_OPEN_MAIN_DB != 0
        && !name.is_null()
        && CStr::from_ptr(name) == app.path.as_c_str();
    let backing = is_cell.then(|| app.backing.clone());
    let wal = if flags & ffi::SQLITE_OPEN_WAL != 0
        && !name.is_null()
        && CStr::from_ptr(name) == app.wal_path.as_c_str()
    {
        app.backing.root().cloned()
    } else {
        None
    };
    let page_size = backing
        .as_ref()
        .and_then(Backing::pages)
        .map_or(0, |reader| reader.page_size());
    let state = Box::into_raw(Box::new(FileState {
        _registration: app.clone(),
        backing,
        wal,
        hydrated: app.hydrated.clone(),
        page_size,
    }));

    let paged = file as *mut PagedFile;
    (*paged).methods = &PAGED_IO_METHODS;
    (*paged).base = base_file;
    (*paged).state = state;

    // Size an EMPTY local main-db file to the cut so its logical size is
    // right and un-faulted pages read as holes we intercept. A later open
    // (the actor's connection, an alarm read) finds a file a checkpoint may
    // have grown past the cut; sizing it again would cut those pages off
    // while their hydration marks survive (CellulePagedVfs.tla,
    // `BreakOpenTruncates`).
    if is_cell {
        if let Some(root) = app.backing.root() {
            return std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                root.initialize(&mut MainIo(base_file))
                    .err()
                    .unwrap_or(ffi::SQLITE_OK)
            }))
            .unwrap_or(ffi::SQLITE_IOERR);
        }
        let methods = &*base_methods(file);
        let mut size: ffi::sqlite3_int64 = 0;
        let rc = (methods.xFileSize.unwrap())(base_file, &mut size);
        if rc != ffi::SQLITE_OK {
            return rc;
        }
        if size == 0 {
            let Some(reader) = app.backing.pages() else {
                return ffi::SQLITE_IOERR;
            };
            let bytes = i64::from(reader.page_size()) * i64::from(reader.commit());
            let rc = (methods.xTruncate.unwrap())(base_file, bytes);
            if rc != ffi::SQLITE_OK {
                return rc;
            }
        }
    }
    ffi::SQLITE_OK
}

macro_rules! forward_vfs {
    ($name:ident ( $($arg:ident : $ty:ty),* ) $(-> $ret:ty)? => $field:ident) => {
        unsafe extern "C" fn $name(vfs: *mut ffi::sqlite3_vfs $(, $arg: $ty)*) $(-> $ret)? {
            let base = base_vfs(vfs);
            let m = (*base).$field.unwrap();
            m(base $(, $arg)*)
        }
    };
}

forward_vfs!(x_delete(name: *const c_char, sync: c_int) -> c_int => xDelete);
forward_vfs!(x_access(name: *const c_char, flags: c_int, out: *mut c_int) -> c_int => xAccess);
forward_vfs!(x_full_pathname(name: *const c_char, n: c_int, out: *mut c_char) -> c_int => xFullPathname);
forward_vfs!(x_randomness(n: c_int, out: *mut c_char) -> c_int => xRandomness);
forward_vfs!(x_sleep(micros: c_int) -> c_int => xSleep);
forward_vfs!(x_current_time(out: *mut f64) -> c_int => xCurrentTime);
forward_vfs!(x_get_last_error(n: c_int, out: *mut c_char) -> c_int => xGetLastError);

/// A process-unique suffix for each registration, so re-activations never
/// collide on a name: SQLite finds a VFS by name, process-wide, and an
/// unregistered name may still have files open through it.
static REGISTRATION_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// The next registration's name, unique in this process.
pub fn next_registration_name() -> String {
    format!(
        "cellule-paged-{}",
        REGISTRATION_SEQ.fetch_add(1, Ordering::SeqCst)
    )
}

/// The registered names, each with its share of the registration. Lookups come
/// here because `sqlite3_vfs_find` returns a bare pointer, which an unregister
/// on another thread can free before the caller reads through it.
static REGISTRATIONS: Mutex<BTreeMap<String, Arc<VfsAppData>>> = Mutex::new(BTreeMap::new());

/// A share of the registration named `name`, or `None` for an unknown name.
fn registration(name: &str) -> Option<Arc<VfsAppData>> {
    REGISTRATIONS.lock().unwrap().get(name).cloned()
}

/// Registers a paged VFS named `name` that faults the main db's pages in from
/// `reader`. cellule opens the cell's database through this VFS name, with
/// [`open_connection`]. Call [`unregister_paged_vfs`] when the cell closes. A
/// name already in use is an error.
///
/// `base` names the VFS the paged one wraps; `None` is SQLite's default.
/// cellule passes its own named VFS when it runs one, so the local file's I/O
/// stays under that host's control — the deterministic simulation in
/// particular, which cannot judge a crash image written past it.
pub fn register_paged_vfs(
    name: &str,
    base: Option<&str>,
    path: &Path,
    reader: Arc<dyn PageReader>,
) -> crate::error::Result<()> {
    register(name, base, path, Backing::Pages(reader))
}

pub(crate) fn register_extent_workspace(
    name: &str,
    base: Option<&str>,
    path: &Path,
    root: Arc<MainWorkspace>,
) -> crate::Result<()> {
    register(name, base, path, Backing::Extents(root))
}

/// Mint observation evidence only from the live SQLite main file, never from
/// a VFS name, supplied dirty-page list or caller-provided manifest.
pub(crate) fn extent_workspace(
    connection: &rusqlite::Connection,
) -> crate::Result<Option<Arc<MainWorkspace>>> {
    let mut file: *mut ffi::sqlite3_file = std::ptr::null_mut();
    // SAFETY: this connection is owned by the calling Db. FILE_POINTER returns
    // its live main file, retained throughout this synchronous inspection.
    let result = unsafe {
        ffi::sqlite3_file_control(
            connection.handle(),
            c"main".as_ptr(),
            ffi::SQLITE_FCNTL_FILE_POINTER,
            (&mut file as *mut *mut ffi::sqlite3_file).cast(),
        )
    };
    if result != ffi::SQLITE_OK || file.is_null() {
        return Err(crate::Error::Other(
            "no main file for extent observation".into(),
        ));
    }
    // SAFETY: inspect only sqlite3_file's public prefix until its method table
    // proves this is our PagedFile allocation; FileState retains the root Arc.
    unsafe {
        if !std::ptr::eq((*file).pMethods, &PAGED_IO_METHODS) {
            return Ok(None);
        }
        let file = file.cast::<PagedFile>();
        Ok((*(*file).state)
            .backing
            .as_ref()
            .and_then(Backing::root)
            .cloned())
    }
}

fn register(name: &str, base: Option<&str>, path: &Path, backing: Backing) -> crate::Result<()> {
    let cname = CString::new(name).map_err(|_| crate::error::Error::LTXCorrupted)?;
    let base_name = base
        .map(CString::new)
        .transpose()
        .map_err(|_| crate::error::Error::LTXCorrupted)?;
    // SAFETY: a base VFS stays listed for the life of the process, so its
    // fields stay readable. The new VFS is reachable only from here until it
    // is listed below.
    let app = unsafe {
        let base =
            ffi::sqlite3_vfs_find(base_name.as_ref().map_or(std::ptr::null(), |n| n.as_ptr()));
        if base.is_null() {
            return Err(crate::error::Error::Other("no base sqlite VFS".into()));
        }
        let Some(path) = full_pathname(base, path) else {
            return Err(crate::error::Error::Other("paged vfs path".into()));
        };
        let mut wal_name = path.as_bytes().to_vec();
        wal_name.extend_from_slice(b"-wal");
        let wal_path = CString::new(wal_name).map_err(|_| crate::Error::LTXCorrupted)?;
        let vfs = Box::into_raw(Box::new(ffi::sqlite3_vfs {
            iVersion: 2,
            szOsFile: std::mem::size_of::<PagedFile>() as c_int,
            mxPathname: (*base).mxPathname,
            pNext: std::ptr::null_mut(),
            zName: cname.into_raw(),
            pAppData: std::ptr::null_mut(),
            xOpen: Some(x_open),
            xDelete: Some(x_delete),
            xAccess: Some(x_access),
            xFullPathname: Some(x_full_pathname),
            xDlOpen: (*base).xDlOpen,
            xDlError: (*base).xDlError,
            xDlSym: (*base).xDlSym,
            xDlClose: (*base).xDlClose,
            xRandomness: Some(x_randomness),
            xSleep: Some(x_sleep),
            xCurrentTime: Some(x_current_time),
            xGetLastError: Some(x_get_last_error),
            xCurrentTimeInt64: None,
            xSetSystemCall: None,
            xGetSystemCall: None,
            xNextSystemCall: None,
        }));
        let app = Arc::new(VfsAppData {
            vfs: VfsPtr(vfs),
            base: VfsPtr(base),
            path,
            wal_path,
            hydrated: Arc::new(Mutex::new(Hydrated {
                commit: backing.pages().map_or(0, |reader| reader.commit()),
                ..Hydrated::default()
            })),
            backing,
            retired: AtomicBool::new(false),
        });
        (*vfs).pAppData = Arc::as_ptr(&app).cast_mut().cast();
        app
    };
    // Held across both lists, so that a name is on both or on neither.
    let mut registrations = REGISTRATIONS.lock().unwrap();
    if registrations.contains_key(name) {
        // Replacing the entry would free a VFS that SQLite still lists.
        return Err(crate::error::Error::Other(
            format!("register vfs {name}: name in use").into(),
        ));
    }
    // SAFETY: the entry below keeps the VFS allocated until
    // `unregister_paged_vfs` takes it off SQLite's list.
    let rc = unsafe { ffi::sqlite3_vfs_register(app.vfs.0, 0) };
    if rc != ffi::SQLITE_OK {
        return Err(crate::error::Error::Other(
            format!("register vfs {name}: {rc}").into(),
        ));
    }
    registrations.insert(name.to_string(), app);
    Ok(())
}

/// Opens `path` through the VFS named `vfs`. Every connection to a paged cell's
/// file must be opened with this.
///
/// SQLite looks a name up once, and then uses the bare pointer it found until
/// the open returns. A close on another thread can unregister the name in
/// between, and only a share keeps the VFS allocated: this holds one for the
/// whole open. An open that loses that race still returns, with a connection or
/// an error. Any other VFS opens as it does through rusqlite.
pub fn open_connection(
    path: impl AsRef<Path>,
    flags: rusqlite::OpenFlags,
    vfs: &str,
) -> rusqlite::Result<rusqlite::Connection> {
    // The open file takes a share of its own, but a failed open leaves none,
    // and SQLite then still asks the VFS for its last error.
    let _registration = registration(vfs);
    rusqlite::Connection::open_with_flags_and_vfs(path, flags, vfs)
}

/// How much of the cut the cell's file holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Hydration {
    /// Pages of the cut the file holds (the lock page never counts).
    pub hydrated: u32,
    /// Pages the cut has, less the lock page.
    pub total: u32,
    /// Faults the registration served so far, foreground and background.
    pub faults: u64,
}

impl Hydration {
    pub fn complete(&self) -> bool {
        self.hydrated >= self.total
    }
}

impl VfsAppData {
    /// The hydration count, or `None` once the name is unregistered or when
    /// the VFS faults no pages in.
    fn hydration(&self) -> Option<Hydration> {
        if self.retired.load(Ordering::Acquire) {
            return None;
        }
        let reader = self.backing.pages()?;
        let commit = reader.commit();
        let lock = lock_pgno(reader.page_size());
        let hydrated = self.hydrated.lock().unwrap();
        Some(Hydration {
            hydrated: hydrated.count - u32::from(lock <= commit && hydrated.contains(&lock)),
            total: commit - u32::from(lock <= commit),
            faults: reader.faults(),
        })
    }
}

/// The registration's hydration count, or `None` for an unknown name.
pub fn hydration(name: &str) -> Option<Hydration> {
    registration(name)?.hydration()
}

/// Faults the rest of the cut in, a run at a time, through the VFS's own
/// read path: a connection on the cell's file whose reads are issued below
/// the pager, so every page arrives the way a foreground fault brings it and
/// nothing else changes. The caller paces the steps and stops them; a
/// hydrated cell reads only its local file, and its faults are inert.
pub struct Hydrator {
    conn: rusqlite::Connection,
    /// The hydrator's share of the registration. A close unregisters the name
    /// without waiting for a running step, so a step never looks it up again.
    registration: Arc<VfsAppData>,
    cursor: u32,
}

fn vfs_is_gone() -> crate::error::Error {
    crate::error::Error::Other("hydrator: vfs is gone".into())
}

impl Hydrator {
    pub fn open(name: &str, path: &Path) -> crate::error::Result<Self> {
        let registration = registration(name).ok_or_else(vfs_is_gone)?;
        let conn = open_connection(
            path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
            name,
        )
        .map_err(|error| crate::error::Error::Other(format!("hydrator open: {error}").into()))?;
        Ok(Self {
            conn,
            registration,
            cursor: 1,
        })
    }

    /// Faults in the next hole and the holes after it until at least `pages`
    /// pages arrived (a fault brings a run, so one read can bring many) or
    /// the cut is complete; returns the count afterwards. Once the name is
    /// unregistered it starts no further fault and returns an error.
    pub fn step(&mut self, pages: u32) -> crate::error::Result<Hydration> {
        let reader = self
            .registration
            .backing
            .pages()
            .ok_or_else(|| crate::Error::Other("not a paged restore".into()))?;
        let page_size = reader.page_size();
        let commit = reader.commit();
        let lock = lock_pgno(page_size);
        let mut file: *mut ffi::sqlite3_file = std::ptr::null_mut();
        // SAFETY: `conn` is open, and FILE_POINTER hands out its main file.
        let rc = unsafe {
            ffi::sqlite3_file_control(
                self.conn.handle(),
                c"main".as_ptr(),
                ffi::SQLITE_FCNTL_FILE_POINTER,
                (&mut file as *mut *mut ffi::sqlite3_file).cast(),
            )
        };
        if rc != ffi::SQLITE_OK || file.is_null() {
            return Err(crate::error::Error::Other("hydrator: no main file".into()));
        }
        let mut page = vec![0u8; page_size as usize];
        let progress = || self.registration.hydration().ok_or_else(vfs_is_gone);
        let start = progress()?.hydrated;
        // The shared bitset maintains its count as pages land. Neither a
        // mark lookup nor a progress check needs to walk the whole cut.
        while self.cursor <= commit {
            let pgno = self.cursor;
            self.cursor += 1;
            if pgno == lock || self.registration.hydrated.lock().unwrap().contains(&pgno) {
                continue;
            }
            // A close can land anywhere in the step, and a closed cell needs
            // nothing more from the bucket.
            if self.registration.retired.load(Ordering::Acquire) {
                return Err(vfs_is_gone());
            }
            // SAFETY: `file` is the live main file and `page` holds a page.
            let rc = unsafe {
                let read = (*(*file).pMethods).xRead.expect("xRead");
                read(
                    file,
                    page.as_mut_ptr().cast(),
                    page_size as c_int,
                    (i64::from(pgno) - 1) * i64::from(page_size),
                )
            };
            if rc != ffi::SQLITE_OK {
                return Err(crate::error::Error::Other(
                    format!("hydrate page {pgno}: sqlite rc {rc}").into(),
                ));
            }
            if progress()?.hydrated.saturating_sub(start) >= pages {
                break;
            }
        }
        progress()
    }
}

/// Unregisters a paged VFS registered by [`register_paged_vfs`]. It never waits:
/// files still open through the VFS, an [`open_connection`] in progress and a
/// hydration step still running keep it allocated, and the last of them frees
/// it. An open by name that goes around [`open_connection`] does not, so let
/// that return first.
pub fn unregister_paged_vfs(name: &str) -> crate::error::Result<()> {
    let mut registrations = REGISTRATIONS.lock().unwrap();
    let Some(app) = registrations.remove(name) else {
        return Ok(());
    };
    app.retired.store(true, Ordering::Release);
    // SAFETY: `register` listed this VFS, and `app` keeps it allocated.
    unsafe { ffi::sqlite3_vfs_unregister(app.vfs.0) };
    // The last share frees the reader too, which is not work for this lock.
    drop(registrations);
    Ok(())
}
