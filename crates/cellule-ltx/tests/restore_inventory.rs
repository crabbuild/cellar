// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Restore inventories and VFS hydration use the same cut as the full map.
#![cfg(feature = "s3")]
#![allow(clippy::disallowed_methods)]

use cellule_ltx::{
    bundle::BundleRow,
    client::{
        bundle::{BundleFetcher, BundleOverlayClient, LocatedRow},
        epochs::EpochChain,
        object_store::{ObjectStoreClient, ObjectStoreConfig},
        ReplicaClient,
    },
    ltx,
    paged::{build_page_map, PageSource, RangeReader},
    paged_vfs,
    replica::calc_restore_plan,
    FileInfo, TXID,
};
use futures_util::stream::BoxStream;
use object_store::{
    path::Path, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use std::{
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc, Mutex,
    },
};
use tokio::sync::Semaphore;

#[derive(Debug, Default)]
struct Counted {
    inner: object_store::memory::InMemory,
    prefixes: Mutex<Vec<String>>,
}

impl std::fmt::Display for Counted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("restore fixture")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Counted {
    async fn put_opts(
        &self,
        path: &Path,
        body: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(path, body, opts).await
    }

    async fn get_opts(&self, path: &Path, opts: GetOptions) -> object_store::Result<GetResult> {
        self.inner.get_opts(path, opts).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, opts).await
    }

    async fn delete(&self, path: &Path) -> object_store::Result<()> {
        self.inner.delete(path).await
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.prefixes
            .lock()
            .unwrap()
            .push(prefix.unwrap().to_string());
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.inner.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

fn client(store: Arc<Counted>, epoch: u64) -> ObjectStoreClient {
    ObjectStoreClient::with_store(
        ObjectStoreConfig {
            path: format!("restore/e{epoch}"),
            ..Default::default()
        },
        store,
    )
}

struct Rows;

impl BundleFetcher for Rows {
    fn rows<'a>(
        &'a self,
    ) -> Pin<Box<dyn Future<Output = cellule_ltx::Result<Vec<LocatedRow>>> + Send + 'a>> {
        Box::pin(async {
            Ok([3, 4, 4]
                .into_iter()
                .map(|txid| LocatedRow {
                    source: "bundle".into(),
                    row: BundleRow {
                        cell: "test".into(),
                        cell_epoch: 2,
                        txid,
                        offset: 0,
                        len: 99,
                    },
                })
                .collect())
        })
    }

    fn fetch<'a>(
        &'a self,
        _: &'a LocatedRow,
    ) -> Pin<Box<dyn Future<Output = cellule_ltx::Result<Vec<u8>>> + Send + 'a>> {
        panic!("planning must not download a bundle")
    }
}

#[tokio::test]
async fn one_scan_per_epoch_preserves_snapshots_overlays_and_cutoffs() {
    let store = Arc::new(Counted::default());
    let first = client(store.clone(), 1);
    let second = client(store.clone(), 2);
    // The marker that names the epoch before.
    let marker = ltx::Header {
        version: ltx::VERSION,
        flags: ltx::HEADER_FLAG_NO_CHECKSUM,
        page_size: 4096,
        commit: 1,
        min_txid: TXID(3),
        max_txid: TXID(3),
        node_id: 1,
        ..Default::default()
    };
    let marker = ltx::encode_file(&marker, &[], 0).unwrap();
    let marker_size = marker.len() as i64;
    // The inventory reads metadata only, including for bundled rows. A chain also
    // reads markers.
    for (epoch, level, txid, body) in [(1, 9, 1, vec![0]), (1, 1, 2, vec![0]), (2, 0, 3, marker)] {
        let key = format!(
            "restore/e{epoch}/{level:04x}/{}",
            ltx::format_filename(TXID(txid), TXID(txid))
        );
        store.put(&Path::from(key), body.into()).await.unwrap();
    }
    for key in [
        "e2/0000/extra",
        "e2/000a",
        "e2/0001/archive",
        "e2/1",
        "e20/0000",
    ] {
        let path = Path::from(format!(
            "restore/{key}/{}",
            ltx::format_filename(TXID(5), TXID(5))
        ));
        store.put(&path, vec![0].into()).await.unwrap();
    }
    let second = BundleOverlayClient::new(second, Some(Arc::new(Rows)));
    let slots = Semaphore::new(1);
    let inventory = second.ltx_levels(&slots).await.unwrap();
    assert_eq!(
        inventory[0]
            .iter()
            .map(|file| (file.min_txid.0, file.size))
            .collect::<Vec<_>>(),
        vec![(3, marker_size), (4, 99)]
    );
    assert_eq!(inventory.iter().flatten().count(), 2);
    assert_eq!(slots.available_permits(), 1);
    assert_eq!(
        store.prefixes.lock().unwrap().drain(..).collect::<Vec<_>>(),
        ["restore/e2"]
    );
    let chain = EpochChain::build(vec![
        (1, BundleOverlayClient::new(first, None)),
        (2, second),
    ])
    .await
    .unwrap();
    assert_eq!(chain.max_txid(), TXID(4));
    for (target, end) in [(0, 4), (2, 2)] {
        let plan = calc_restore_plan(&chain, TXID(target)).await.unwrap();
        assert_eq!(plan.first().unwrap().level, 9);
        assert_eq!(plan.last().unwrap().max_txid, TXID(end));
    }
    assert_eq!(
        *store.prefixes.lock().unwrap(),
        ["restore/e2", "restore/e1"]
    );
    slots.close();
    assert!(client(store, 1).ltx_levels(&slots).await.is_err());
}

#[derive(Clone)]
struct Ranges(Vec<Vec<u8>>);

impl RangeReader for Ranges {
    fn read_range(&self, info: &FileInfo, offset: u64, len: u64) -> cellule_ltx::Result<Vec<u8>> {
        Ok(self.0[info.min_txid.0 as usize - 1][offset as usize..(offset + len) as usize].to_vec())
    }
}

#[tokio::test]
async fn compact_reader_matches_the_full_map_after_shrink_and_overwrite() {
    let client = client(Arc::new(Counted::default()), 1);
    let mut plan = Vec::new();
    let mut files = Vec::new();
    for (txid, commit, pages) in [
        (1, 131, (1..=131).collect::<Vec<_>>()),
        (2, 130, vec![64, 65, 129]),
    ] {
        let header = ltx::Header {
            version: ltx::VERSION,
            flags: ltx::HEADER_FLAG_NO_CHECKSUM,
            page_size: 4096,
            commit,
            min_txid: TXID(txid),
            max_txid: TXID(txid),
            ..Default::default()
        };
        let pages: Vec<_> = pages
            .into_iter()
            .map(|pg| (pg, vec![txid as u8; 4096]))
            .collect();
        let encoded = ltx::encode_file_v0_5_2(&header, &pages, 0).unwrap();
        plan.push(
            client
                .write_ltx_file(0, TXID(txid), TXID(txid), &encoded)
                .await
                .unwrap(),
        );
        files.push(encoded);
    }
    let reader = Ranges(files);
    let full = build_page_map(&client, &plan).await.unwrap();
    let compact = PageSource::from_plan(&client, &plan, Box::new(reader.clone()))
        .await
        .unwrap();
    assert_eq!(compact.commit(), 130);
    for pgno in [1, 63, 64, 65, 66, 128, 129, 130, 131] {
        let expected = full
            .read_run_sync(&reader, pgno, cellule_ltx::paged::READAHEAD_BYTES)
            .unwrap();
        assert_eq!(compact.read_run_blocking(pgno).unwrap(), expected);
    }
    assert_eq!(compact.read_page_blocking(65).unwrap().unwrap()[0], 2);
    assert!(compact.read_page_blocking(131).unwrap().is_none());
}

struct ZeroPages;

impl paged_vfs::PageReader for ZeroPages {
    fn page_size(&self) -> u32 {
        4096
    }

    fn commit(&self) -> u32 {
        130
    }

    fn read_run(&self, pgno: u32) -> cellule_ltx::Result<Vec<(u32, Vec<u8>)>> {
        Ok(vec![(pgno, vec![0; 4096])])
    }
}

#[test]
fn hydration_marks_survive_reopen_and_clear_across_word_boundaries() {
    use rusqlite::{ffi, Connection, OpenFlags};
    let file = tempfile::NamedTempFile::new().unwrap();
    file.as_file().set_len(130 * 4096).unwrap();
    let name = paged_vfs::next_registration_name();
    paged_vfs::register_paged_vfs(&name, None, file.path(), Arc::new(ZeroPages)).unwrap();
    {
        let mut reader = paged_vfs::Hydrator::open(&name, file.path()).unwrap();
        assert!(reader.step(130).unwrap().complete());
    }
    let conn = Connection::open_with_flags_and_vfs(
        file.path(),
        OpenFlags::SQLITE_OPEN_READ_WRITE,
        name.as_str(),
    )
    .unwrap();
    assert_eq!(paged_vfs::hydration(&name).unwrap().hydrated, 130);
    let mut main: *mut ffi::sqlite3_file = std::ptr::null_mut();
    // SAFETY: The open connection owns the main file throughout these calls.
    // SQLite supplies its methods and each write uses one full page.
    unsafe {
        assert_eq!(
            ffi::sqlite3_file_control(
                conn.handle(),
                c"main".as_ptr(),
                ffi::SQLITE_FCNTL_FILE_POINTER,
                (&mut main as *mut *mut ffi::sqlite3_file).cast()
            ),
            ffi::SQLITE_OK
        );
        assert!(!main.is_null());
        let methods = &*(*main).pMethods;
        assert_eq!(methods.xTruncate.unwrap()(main, 63 * 4096), ffi::SQLITE_OK);
        assert_eq!(paged_vfs::hydration(&name).unwrap().hydrated, 63);
        let page = [1u8; 4096];
        for pgno in [64, 64, 65, 131] {
            assert_eq!(
                methods.xWrite.unwrap()(main, page.as_ptr().cast(), 4096, (pgno - 1) * 4096),
                ffi::SQLITE_OK
            );
        }
        assert_eq!(paged_vfs::hydration(&name).unwrap().hydrated, 65);
        assert_eq!(methods.xTruncate.unwrap()(main, 64 * 4096), ffi::SQLITE_OK);
        assert_eq!(paged_vfs::hydration(&name).unwrap().hydrated, 64);
    }
    drop(conn);
    paged_vfs::unregister_paged_vfs(&name).unwrap();
}

/// Serves one page per fetch, and closes the cell at the point a test arms. That
/// pins an interleaving which a live close reaches only by chance.
#[derive(Default)]
struct ClosingPages {
    close_in_open: Mutex<Option<String>>,
    close_after_fetch: Mutex<Option<String>>,
    fetched: AtomicU32,
}

/// Unregisters an armed name from another thread, as a cell's close does, and
/// returns once the name is gone.
fn close(armed: &Mutex<Option<String>>) {
    let Some(name) = armed.lock().unwrap().take() else {
        return;
    };
    std::thread::spawn(move || paged_vfs::unregister_paged_vfs(&name).unwrap())
        .join()
        .unwrap();
}

impl paged_vfs::PageReader for ClosingPages {
    /// The VFS asks for this while SQLite opens the cell's file.
    fn page_size(&self) -> u32 {
        close(&self.close_in_open);
        4096
    }

    fn commit(&self) -> u32 {
        130
    }

    fn read_run(&self, pgno: u32) -> cellule_ltx::Result<Vec<(u32, Vec<u8>)>> {
        self.fetched.fetch_add(1, Ordering::SeqCst);
        Ok(vec![(pgno, vec![0; 4096])])
    }

    /// A step asks for this between two pages, as it counts its progress.
    fn faults(&self) -> u64 {
        let fetched = self.fetched.load(Ordering::SeqCst);
        if fetched > 0 {
            close(&self.close_after_fetch);
        }
        u64::from(fetched)
    }
}

#[test]
fn a_close_between_two_pages_stops_the_running_hydration_step() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let name = paged_vfs::next_registration_name();
    let reader = Arc::new(ClosingPages::default());
    paged_vfs::register_paged_vfs(&name, None, file.path(), reader.clone()).unwrap();
    let mut hydrator = paged_vfs::Hydrator::open(&name, file.path()).unwrap();
    // SQLite reads the file header as it opens, which faults page 1 in.
    assert_eq!(reader.fetched.swap(0, Ordering::SeqCst), 1);
    *reader.close_after_fetch.lock().unwrap() = Some(name.clone());

    let stopped = hydrator.step(130).unwrap_err();
    assert_eq!(stopped.to_string(), "hydrator: vfs is gone");
    assert!(
        paged_vfs::hydration(&name).is_none(),
        "the close must land inside the step"
    );
    assert!(hydrator.step(130).is_err());
    assert_eq!(
        reader.fetched.load(Ordering::SeqCst),
        1,
        "a closed cell must not fetch another page"
    );
    assert!(
        Arc::strong_count(&reader) > 1,
        "the hydrator must keep the registration it reads"
    );
    drop(hydrator);
    assert_eq!(
        Arc::strong_count(&reader),
        1,
        "the last holder must free the registration"
    );
}

#[test]
fn a_close_while_the_hydrator_opens_frees_the_registration_once() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let name = paged_vfs::next_registration_name();
    let reader = Arc::new(ClosingPages::default());
    paged_vfs::register_paged_vfs(&name, None, file.path(), reader.clone()).unwrap();
    *reader.close_in_open.lock().unwrap() = Some(name.clone());

    let mut hydrator = paged_vfs::Hydrator::open(&name, file.path()).unwrap();
    assert!(
        paged_vfs::hydration(&name).is_none(),
        "the close must land inside the open"
    );
    let opened = reader.fetched.load(Ordering::SeqCst);
    assert!(hydrator.step(130).is_err());
    assert_eq!(
        reader.fetched.load(Ordering::SeqCst),
        opened,
        "a closed cell must not fetch another page"
    );
    assert!(
        Arc::strong_count(&reader) > 1,
        "the hydrator must keep the registration it opened"
    );
    drop(hydrator);
    assert_eq!(
        Arc::strong_count(&reader),
        1,
        "the last holder must free the registration"
    );
}

/// Armed with a name, closes it while SQLite resolves the path it will open.
static CLOSE_IN_PATH: Mutex<Option<String>> = Mutex::new(None);

/// Registers a copy of SQLite's default VFS that closes the armed name at the
/// one moment nothing else can reach: SQLite has looked the paged VFS up by name,
/// and the file that takes a share of it is not open yet.
fn closing_base() -> &'static str {
    use rusqlite::ffi;
    use std::ffi::{c_char, c_int};

    unsafe extern "C" fn full_pathname(
        _: *mut ffi::sqlite3_vfs,
        path: *const c_char,
        size: c_int,
        out: *mut c_char,
    ) -> c_int {
        close(&CLOSE_IN_PATH);
        let default = ffi::sqlite3_vfs_find(std::ptr::null());
        ((*default).xFullPathname.unwrap())(default, path, size, out)
    }

    // SAFETY: the default VFS lives as long as the process. So does this leaked
    // copy, which differs only in its name and in the method above.
    unsafe {
        let mut vfs = std::ptr::read(ffi::sqlite3_vfs_find(std::ptr::null()));
        vfs.pNext = std::ptr::null_mut();
        vfs.zName = c"closing-base".as_ptr();
        vfs.xFullPathname = Some(full_pathname);
        let vfs = Box::into_raw(Box::new(vfs));
        assert_eq!(ffi::sqlite3_vfs_register(vfs, 0), ffi::SQLITE_OK);
    }
    "closing-base"
}

/// The pages of a real database, for an open that reads past the header.
struct Image(Vec<u8>);

impl Image {
    fn new() -> Self {
        let file = tempfile::NamedTempFile::new().unwrap();
        let database = rusqlite::Connection::open(file.path()).unwrap();
        database
            .execute_batch("PRAGMA page_size=4096; CREATE TABLE cell(value)")
            .unwrap();
        drop(database);
        Self(std::fs::read(file.path()).unwrap())
    }
}

impl paged_vfs::PageReader for Image {
    fn page_size(&self) -> u32 {
        4096
    }

    fn commit(&self) -> u32 {
        (self.0.len() / 4096) as u32
    }

    fn read_run(&self, pgno: u32) -> cellule_ltx::Result<Vec<(u32, Vec<u8>)>> {
        let page = self.0.chunks(4096).nth(pgno as usize - 1);
        Ok(page.map(|page| (pgno, page.to_vec())).into_iter().collect())
    }
}

#[test]
fn a_close_while_a_database_opens_by_name_frees_the_registration_once() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let name = paged_vfs::next_registration_name();
    let reader = Arc::new(Image::new());
    paged_vfs::register_paged_vfs(&name, Some(closing_base()), file.path(), reader.clone())
        .unwrap();
    *CLOSE_IN_PATH.lock().unwrap() = Some(name.clone());

    let host = cellule_ltx::LtxHost::default();
    let refused = match cellule_ltx::Db::open_with_host_and_vfs(file.path(), host, &name) {
        Ok(_) => panic!("a closed cell must not open"),
        Err(error) => error.to_string(),
    };
    assert!(
        CLOSE_IN_PATH.lock().unwrap().is_none(),
        "the close must land inside the open"
    );
    // The first of the two connections had the VFS already, and needs it whole.
    // An error from that one would mean SQLite read a VFS that was freed.
    assert_eq!(refused, format!("no such vfs: {name}"));
    assert_eq!(
        Arc::strong_count(&reader),
        1,
        "the last holder must free the registration"
    );
}

#[test]
fn a_name_in_use_is_not_registered_again() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let name = paged_vfs::next_registration_name();
    paged_vfs::register_paged_vfs(&name, None, file.path(), Arc::new(ZeroPages)).unwrap();
    let refused = Arc::new(ClosingPages::default());
    paged_vfs::register_paged_vfs(&name, None, file.path(), refused.clone()).unwrap_err();
    assert_eq!(
        Arc::strong_count(&refused),
        1,
        "a refused registration must free its state"
    );
    let mut hydrator = paged_vfs::Hydrator::open(&name, file.path()).unwrap();
    assert!(
        hydrator.step(130).unwrap().complete(),
        "the first registration must keep serving its file"
    );
    paged_vfs::unregister_paged_vfs(&name).unwrap();
    assert!(paged_vfs::Hydrator::open(&name, file.path()).is_err());
}
