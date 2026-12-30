// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A replicated writer waits for the disk only when it closes a database that a
//! later process may open again. It leaves the syncs of its checkpoints to a
//! thread that no commit waits for, and stops if one of them fails.
#![allow(clippy::disallowed_methods)]

use cellule_ltx::{
    Db, DirectFileSystem, FileSystem, HostDirEntry, HostFile, HostMetadata, LtxHost,
};
use rusqlite::ffi;
use std::cell::Cell;
use std::collections::VecDeque;
use std::ffi::{c_char, c_int, CStr};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{channel, Receiver};
use std::sync::{Arc, Mutex, Once};
use std::time::Duration;

const COUNTED: &CStr = c"counted-syncs";

thread_local! {
    /// SQLite's syncs, counted on the thread that would wait for them.
    static SYNCS: Cell<usize> = const { Cell::new(0) };
}

unsafe extern "C" fn count_sync(_file: *mut ffi::sqlite3_file, _flags: c_int) -> c_int {
    SYNCS.set(SYNCS.get() + 1);
    ffi::SQLITE_OK
}

/// Opens a file with the default VFS, and counts its syncs from then on.
unsafe extern "C" fn open(
    _vfs: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    file: *mut ffi::sqlite3_file,
    flags: c_int,
    out: *mut c_int,
) -> c_int {
    // SAFETY: the pointers come from SQLite, and the default VFS lives as long as
    // the process. The copied methods are leaked, so they outlive the file.
    unsafe {
        let default = ffi::sqlite3_vfs_find(std::ptr::null());
        let code = ((*default).xOpen.unwrap())(default, name, file, flags, out);
        if code == ffi::SQLITE_OK {
            let mut methods = std::ptr::read((*file).pMethods);
            methods.xSync = Some(count_sync);
            (*file).pMethods = Box::leak(Box::new(methods));
        }
        code
    }
}

fn counted_vfs() -> &'static str {
    static REGISTERED: Once = Once::new();
    REGISTERED.call_once(|| {
        // SAFETY: the copy keeps the default VFS's callbacks and its file size,
        // and it is leaked, so SQLite can hold it as long as the process runs.
        let code = unsafe {
            let mut vfs = std::ptr::read(ffi::sqlite3_vfs_find(std::ptr::null()));
            vfs.pNext = std::ptr::null_mut();
            vfs.zName = COUNTED.as_ptr();
            vfs.xOpen = Some(open);
            ffi::sqlite3_vfs_register(Box::leak(Box::new(vfs)), 0)
        };
        assert_eq!(code, ffi::SQLITE_OK);
    });
    COUNTED.to_str().unwrap()
}

/// The syncs that SQLite asks for while a capture runs one checkpoint.
fn syncs_of_a_checkpoint(replicated: bool) -> usize {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("cell.sqlite");
    let host = LtxHost::default();
    let mut db = if replicated {
        Db::open_replicated_with_host(&path, host, Some(counted_vfs()))
    } else {
        Db::open_with_host_and_vfs(&path, host, counted_vfs())
    }
    .unwrap();
    let writer = rusqlite::Connection::open(&path).unwrap();
    writer
        .execute_batch("CREATE TABLE counter(value); INSERT INTO counter VALUES (1)")
        .unwrap();
    db.capture().unwrap();
    db.min_checkpoint_page_n = 1;
    writer.execute("UPDATE counter SET value = 2", []).unwrap();
    SYNCS.set(0);
    db.capture().unwrap();
    assert_eq!(db.last_sync_timing().checkpoint_runs, 1);
    SYNCS.get()
}

#[test]
fn a_checkpoint_waits_for_the_disk_only_if_the_database_is_the_last_copy() {
    assert_ne!(
        syncs_of_a_checkpoint(false),
        0,
        "a durable database lost its syncs"
    );
    assert_eq!(syncs_of_a_checkpoint(true), 0);
}

type Step = Box<dyn FnOnce() -> io::Result<()> + Send>;

/// Notes each file that a sync covered, with the bytes that it held.
#[derive(Default)]
struct SyncedFiles {
    synced: Mutex<Vec<(PathBuf, Option<Vec<u8>>)>>,
    /// Each sync of the database first runs the next one of these.
    steps: Mutex<VecDeque<Step>>,
}

impl SyncedFiles {
    fn take(&self) -> Vec<(PathBuf, Option<Vec<u8>>)> {
        std::mem::take(&mut *self.synced.lock().unwrap())
    }

    fn next_sync(&self, step: impl FnOnce() -> io::Result<()> + Send + 'static) {
        self.steps.lock().unwrap().push_back(Box::new(step));
    }

    /// Only the next sync of the database fails, because the operating system
    /// reports a lost page once.
    fn lose_a_page(&self) {
        self.next_sync(|| Err(lost()));
    }
}

fn lost() -> io::Error {
    io::Error::other("injected loss of a page")
}

fn wait_for(signal: Receiver<()>) {
    signal.recv_timeout(Duration::from_secs(20)).unwrap();
}

impl FileSystem for SyncedFiles {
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
        let is_database = path.ends_with("cell.sqlite");
        let step = is_database.then(|| self.steps.lock().unwrap().pop_front());
        if let Some(step) = step.flatten() {
            step()?;
        }
        DirectFileSystem.sync_all(path)?;
        let bytes = std::fs::read(path).ok();
        self.synced.lock().unwrap().push((path.to_owned(), bytes));
        Ok(())
    }

    /// As on Linux, the database is synced even if SQLite has removed the WAL.
    fn sync_staged(&self, paths: &[&Path]) -> io::Result<()> {
        paths.iter().rev().try_for_each(|path| self.sync_all(path))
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

/// A replicated writer after one checkpoint, with the application's connection.
fn after_a_checkpoint(folder: &Path, files: &Arc<SyncedFiles>) -> (Db, rusqlite::Connection) {
    let path = folder.join("cell.sqlite");
    let host = LtxHost::default().with_filesystem(files.clone());
    let mut db = Db::open_replicated_with_host(&path, host, None).unwrap();
    let writer = rusqlite::Connection::open(&path).unwrap();
    writer
        .execute_batch("CREATE TABLE counter(value); INSERT INTO counter VALUES (1)")
        .unwrap();
    db.capture().unwrap();
    assert!(db.take_owed_sync().is_none(), "nothing was copied yet");
    db.min_checkpoint_page_n = 1;
    writer.execute("UPDATE counter SET value = 2", []).unwrap();
    db.capture().unwrap();
    assert_eq!(db.last_sync_timing().checkpoint_runs, 1);
    db.min_checkpoint_page_n = u32::MAX;
    (db, writer)
}

#[test]
fn a_checkpoint_leaves_one_sync_of_both_files_to_its_owner() {
    let root = tempfile::tempdir().unwrap();
    let files = Arc::new(SyncedFiles::default());
    let (mut db, _writer) = after_a_checkpoint(root.path(), &files);
    assert!(files.take().is_empty(), "a commit waited for the disk");
    db.take_owed_sync().unwrap().run().unwrap();
    let synced = files.take().into_iter().map(|(path, _)| path);
    let expected = ["cell.sqlite", "cell.sqlite-wal"].map(|name| root.path().join(name));
    assert_eq!(synced.collect::<Vec<_>>(), expected);
    assert!(db.take_owed_sync().is_none());
}

/// SQLite may read the old content of a page that the disk failed to write.
#[test]
fn a_failed_owed_sync_stops_the_writer() {
    let root = tempfile::tempdir().unwrap();
    let files = Arc::new(SyncedFiles::default());
    let (mut db, writer) = after_a_checkpoint(root.path(), &files);
    files.lose_a_page();
    db.take_owed_sync().unwrap().run().unwrap_err();
    writer.execute("UPDATE counter SET value = 3", []).unwrap();
    for error in [
        db.capture().unwrap_err(),
        db.checkpoint(cellule_ltx::CheckpointMode::Passive)
            .unwrap_err(),
        db.snapshot_to_writer(&mut Vec::new()).unwrap_err(),
        db.close_and_sync().unwrap_err(),
    ] {
        assert!(error.to_string().contains("lost a page"), "{error}");
    }
}

#[test]
fn a_whole_image_first_makes_sure_that_no_page_was_lost() {
    let images: [fn(&mut Db) -> cellule_ltx::Result<()>; 2] = [
        |db| db.snapshot_to_writer(&mut Vec::new()).map(drop),
        // Captures the whole database, because the WAL is gone.
        |db| db.checkpoint(cellule_ltx::CheckpointMode::Truncate),
    ];
    for image in images {
        let root = tempfile::tempdir().unwrap();
        let files = Arc::new(SyncedFiles::default());
        let (mut db, _writer) = after_a_checkpoint(root.path(), &files);
        // Another connection can checkpoint too, so this must not matter.
        db.take_owed_sync().unwrap().run().unwrap();
        files.lose_a_page();
        let error = image(&mut db).unwrap_err();
        assert!(error.to_string().contains("injected"), "{error}");
    }
}

/// Once one sync has reported a lost page, another that opens the file later succeeds.
#[test]
fn a_synced_close_hears_of_a_failure_beside_it() {
    let root = tempfile::tempdir().unwrap();
    let files = Arc::new(SyncedFiles::default());
    let (mut db, writer) = after_a_checkpoint(root.path(), &files);
    drop(writer);
    let owed = db.take_owed_sync().unwrap();
    let (start, starts) = channel();
    let (run, runs) = channel();
    let (fail, fails) = channel();
    // The close syncs the database before SQLite's last copy and after it. The
    // owed sync begins beside the second one, and is the only one that fails.
    files.next_sync(|| Ok(()));
    files.next_sync(move || {
        start.send(()).unwrap();
        wait_for(runs);
        Ok(())
    });
    files.next_sync(move || {
        run.send(()).unwrap();
        wait_for(fails);
        Err(lost())
    });
    std::thread::scope(|scope| {
        let owed = scope.spawn(move || {
            wait_for(starts);
            owed.run()
        });
        let closed = scope.spawn(|| db.close_and_sync());
        // The folder comes last. A close that does not wait then ends at once.
        let folder = |(path, _): &(PathBuf, _)| path == root.path();
        while !closed.is_finished() && !files.synced.lock().unwrap().iter().any(folder) {
            std::thread::yield_now();
        }
        std::thread::sleep(Duration::from_millis(50));
        fail.send(()).unwrap();
        owed.join().unwrap().unwrap_err();
        closed.join().unwrap().unwrap_err();
    });
}

#[test]
fn a_synced_close_covers_every_file_as_it_stays() {
    // A connection that stays open keeps SQLite from copying the WAL.
    for stays_open in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("cell.sqlite");
        let files = Arc::new(SyncedFiles::default());
        let host = LtxHost::default().with_filesystem(files.clone());
        let mut db = Db::open_replicated_with_host(&path, host, None).unwrap();
        let writer = rusqlite::Connection::open(&path).unwrap();
        writer
            .execute_batch("CREATE TABLE counter(value); INSERT INTO counter VALUES (1)")
            .unwrap();
        db.capture().unwrap();
        let writer = stays_open.then_some(writer);
        files.take();
        let wal = root.path().join("cell.sqlite-wal");
        let copied = (wal.clone(), std::fs::read(&wal).ok());

        db.close_and_sync().unwrap();

        assert_eq!(wal.exists(), stays_open);
        let mut synced = files.take();
        // SQLite's last copy does not look at the checksums of the WAL.
        let is_checked = synced.drain(..2).any(|file| file == copied);
        assert!(is_checked, "SQLite copied a WAL that nobody synced");
        let mut expected = vec![path.clone(), root.path().to_owned()];
        if stays_open {
            expected.insert(0, wal);
        }
        let stayed = expected
            .into_iter()
            .map(|path| (path.clone(), std::fs::read(path).ok()))
            .collect::<Vec<_>>();
        assert!(synced == stayed, "a file changed after its sync");
        drop(writer);
    }
}
