// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Replicated staging and disposable capture retain independently restorable cuts.
#![allow(clippy::disallowed_methods)]

use cellule_ltx::{
    Db, DirectFileSystem, FileReplicaClient, FileSystem, HostDirEntry, HostFile, HostFileIo,
    HostMetadata, LtxHost, ReplicaClient, TXID,
};
use std::io;
use std::path::Path;
use std::sync::Arc;

#[test]
fn incremental_only_capture_permits_bootstrap_and_refuses_durable_owners() {
    let root = tempfile::tempdir().unwrap();
    let mut durable = Db::open(root.path().join("durable.sqlite")).unwrap();
    assert!(durable.require_incremental_capture().is_err());
    durable.close().unwrap();
    let path = root.path().join("private.sqlite");
    let mut db = Db::open_disposable_with_host(&path, Default::default(), None).unwrap();
    db.require_incremental_capture().unwrap();
    db.min_checkpoint_page_n = u32::MAX;
    db.truncate_page_n = 0;
    db.checkpoint_interval = std::time::Duration::ZERO;
    let writer = rusqlite::Connection::open(&path).unwrap();
    writer
        .execute_batch("CREATE TABLE counter(value); INSERT INTO counter VALUES(7)")
        .unwrap();
    let bootstrap = db.capture_with_files(8, 1024 * 1024).unwrap();
    assert_eq!(bootstrap.len(), 1);
    assert_eq!(bootstrap[0].txid, TXID(1));
    writer.execute("UPDATE counter SET value=8", []).unwrap();
    let update = db.capture_with_files(8, 1024 * 1024).unwrap();
    assert_eq!(update.len(), 1);
    assert_eq!(update[0].txid, TXID(2));
    drop(writer);
    db.close().unwrap();
}

#[test]
fn capture_decoded_budget_rejects_compressible_growth_before_page_collection() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("bounded.sqlite");
    let mut db = Db::open_disposable_with_host(&path, Default::default(), None).unwrap();
    let writer = rusqlite::Connection::open(&path).unwrap();
    writer
        .execute_batch(
            "CREATE TABLE padding(value BLOB); INSERT INTO padding VALUES(zeroblob(4194304));",
        )
        .unwrap();
    let limits = cellule_ltx::ltx::DecodeLimits {
        max_encoded_bytes: 1024 * 1024,
        max_decoded_bytes: 8192,
        max_pages: 2,
        ..Default::default()
    };
    assert!(db.capture_with_limits(64, limits).is_err());
    assert_eq!(db.pos().unwrap().txid, TXID(0));
    let cuts = db.capture_with_files(64, 1024 * 1024).unwrap();
    assert!(!cuts.is_empty());
    let decoded =
        cellule_ltx::ltx::decode_file_bounded(&cuts[0].bytes, Default::default()).unwrap();
    assert!(decoded.decoded_bytes() > 4 * 1024 * 1024);
    assert!(cuts[0].bytes.len() < 1024 * 1024);
    assert_eq!(
        writer
            .query_row("SELECT length(value) FROM padding", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        4194304
    );
    drop(writer);
    db.close().unwrap();
}

struct RejectSyncFile(HostFile);

impl HostFileIo for RejectSyncFile {
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.0.write_all(bytes)
    }

    fn read_exact_at(&mut self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        self.0.read_exact_at(offset, len)
    }

    fn sync_all(&mut self) -> io::Result<()> {
        Err(io::Error::other("injected capture sync failure"))
    }

    fn file_len(&mut self) -> io::Result<u64> {
        self.0.file_len()
    }
}

struct RejectCaptureSync;

impl FileSystem for RejectCaptureSync {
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
        Ok(HostFile::from_io(RejectSyncFile(
            DirectFileSystem.create(path)?,
        )))
    }

    fn open(&self, path: &Path) -> io::Result<HostFile> {
        DirectFileSystem.open(path)
    }

    fn write(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        DirectFileSystem.write(path, bytes)
    }

    fn sync_all(&self, _path: &Path) -> io::Result<()> {
        Err(io::Error::other("injected cursor sync failure"))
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

#[tokio::test]
async fn disposable_capture_restores_without_sync_but_default_requires_it() {
    for disposable in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("working.sqlite");
        let host = LtxHost::default().with_filesystem(Arc::new(RejectCaptureSync));
        let mut db = if disposable {
            Db::open_disposable_with_host(&path, host, None)
        } else {
            Db::open_with_host(&path, host)
        }
        .unwrap();
        let writer = rusqlite::Connection::open(&path).unwrap();
        writer
            .execute_batch("CREATE TABLE counter(value INTEGER); INSERT INTO counter VALUES(1)")
            .unwrap();
        if !disposable {
            assert!(
                db.capture().is_err(),
                "durable capture swallowed a sync failure"
            );
            drop(writer);
            db.close().unwrap();
            continue;
        }
        db.capture().unwrap();
        db.min_checkpoint_page_n = 1;
        writer.execute("UPDATE counter SET value=2", []).unwrap();
        db.capture().unwrap();
        assert_eq!(db.last_sync_timing().checkpoint_runs, 1);
        let position = db.pos().unwrap();
        let client = FileReplicaClient::new(directory.path().join("replica").to_str().unwrap());
        for index in 1..=position.txid.0 {
            let txid = TXID(index);
            let bytes = db.read_ltx_file(0, txid, txid).unwrap();
            client.write_ltx_file(0, txid, txid, &bytes).await.unwrap();
        }
        drop(writer);
        db.close().unwrap();
        // The captured bytes must be sufficient after all private state is lost.
        std::fs::remove_file(&path).unwrap();
        std::fs::remove_dir_all(Db::meta_path_for_path(&path)).unwrap();
        let output = directory.path().join("restored.sqlite");
        cellule_ltx::restore(&client, &output, position.txid)
            .await
            .unwrap();
        let restored = rusqlite::Connection::open(output).unwrap();
        assert_eq!(
            restored
                .query_row("SELECT value FROM counter", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            2
        );
    }
}

#[test]
fn a_replicated_capture_syncs_no_cut_and_seals_the_reload_cursor() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("replicated.sqlite");
    let host = LtxHost::default().with_filesystem(Arc::new(RejectCaptureSync));
    let mut db = Db::open_replicated_with_host(&path, host, None).unwrap();
    assert!(db.disable_disposable_close_checkpoint().is_err());
    assert!(db.require_incremental_capture().is_err());
    let writer = rusqlite::Connection::open(&path).unwrap();
    writer
        .execute_batch("CREATE TABLE counter(value); INSERT INTO counter VALUES(1)")
        .unwrap();
    db.capture().unwrap();
    let first = db.pos().unwrap();
    db.min_checkpoint_page_n = 1;
    writer.execute("UPDATE counter SET value=2", []).unwrap();
    db.capture().unwrap();
    assert_eq!(db.last_sync_timing().checkpoint_runs, 1);
    let tip = db.pos().unwrap();
    assert!(tip.txid > first.txid);
    drop(writer);
    let failure = db.sync_replication_cursor().unwrap_err();
    assert!(failure.to_string().contains("injected cursor sync failure"));
    db.close().unwrap();

    let mut reopened = Db::open_replicated_with_host(&path, Default::default(), None).unwrap();
    assert_eq!(reopened.pos().unwrap(), tip);
    reopened.sync_replication_cursor().unwrap();
    std::fs::remove_file(reopened.ltx_path(0, tip.txid, tip.txid)).unwrap();
    assert!(reopened.sync_replication_cursor().is_err());
    reopened.close().unwrap();
}

#[test]
fn disposable_open_refuses_existing_history_before_mutating_the_database() {
    for suffix in ["-wal", "-shm", "-journal", "metadata"] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("working.sqlite");
        let database = rusqlite::Connection::open(&path).unwrap();
        database
            .execute_batch("CREATE TABLE retained(value); INSERT INTO retained VALUES(7)")
            .unwrap();
        drop(database);
        let before = std::fs::read(&path).unwrap();
        if suffix == "metadata" {
            std::fs::create_dir(Db::meta_path_for_path(&path)).unwrap();
        } else {
            std::fs::write(
                directory.path().join(format!("working.sqlite{suffix}")),
                b"untrusted history",
            )
            .unwrap();
        }
        assert!(Db::open_disposable_with_host(&path, LtxHost::default(), None).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }
}

#[tokio::test]
async fn capture_handoff_includes_checkpoint_cuts_and_restores_after_workspace_loss() {
    for disposable in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("working.sqlite");
        let mut db = if disposable {
            Db::open_disposable_with_host(&path, LtxHost::default(), None)
        } else {
            Db::open(&path)
        }
        .unwrap();
        let writer = rusqlite::Connection::open(&path).unwrap();
        writer
            .execute_batch("CREATE TABLE counter(value INTEGER); INSERT INTO counter VALUES(1)")
            .unwrap();
        let mut cuts = db.capture_with_files(8, 4 * 1024 * 1024).unwrap();
        assert!(!cuts.is_empty());
        db.min_checkpoint_page_n = 1;
        writer.execute("UPDATE counter SET value=2", []).unwrap();
        let checkpoint = db.capture_with_files(8, 4 * 1024 * 1024).unwrap();
        assert_eq!(db.last_sync_timing().checkpoint_runs, 1);
        assert!(checkpoint.len() > 1, "checkpoint control cuts were omitted");
        cuts.extend(checkpoint);
        let position = db.pos().unwrap();
        db.min_checkpoint_page_n = u32::MAX;
        assert!(db
            .capture_with_files(8, 4 * 1024 * 1024)
            .unwrap()
            .is_empty());
        let client = FileReplicaClient::new(directory.path().join("replica").to_str().unwrap());
        for (index, cut) in cuts.iter().enumerate() {
            assert_eq!(cut.txid, TXID(index as u64 + 1));
            assert_eq!(
                cut.bytes.as_ref(),
                db.read_ltx_file(0, cut.txid, cut.txid).unwrap(),
                "handoff changed the bytes written by capture"
            );
            client
                .write_ltx_file(0, cut.txid, cut.txid, &cut.bytes)
                .await
                .unwrap();
        }
        assert_eq!(cuts.last().unwrap().txid, position.txid);
        drop(writer);
        db.close().unwrap();
        std::fs::remove_file(&path).unwrap();
        std::fs::remove_dir_all(Db::meta_path_for_path(&path)).unwrap();
        let output = directory.path().join("restored.sqlite");
        cellule_ltx::restore(&client, &output, position.txid)
            .await
            .unwrap();
        let restored = rusqlite::Connection::open(output).unwrap();
        assert_eq!(
            restored
                .query_row("SELECT value FROM counter", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            2
        );
    }
}

#[test]
fn capture_handoff_refuses_limits_and_releases_its_batch_owner() {
    for (files, bytes) in [(0, 4 * 1024 * 1024), (8, 0), (8, 1), (1, 4 * 1024 * 1024)] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("working.sqlite");
        let mut db = Db::open_disposable_with_host(&path, LtxHost::default(), None).unwrap();
        let writer = rusqlite::Connection::open(&path).unwrap();
        writer
            .execute_batch("CREATE TABLE counter(value); INSERT INTO counter VALUES(1)")
            .unwrap();
        db.capture().unwrap();
        db.min_checkpoint_page_n = 1;
        writer.execute("UPDATE counter SET value=2", []).unwrap();
        assert!(
            db.capture_with_files(files, bytes).is_err(),
            "bounded output returned a partial success"
        );
        // A failed batch releases its collector. The ordinary capture state may
        // already have advanced; this call returns only subsequently encoded cuts.
        db.capture_with_files(8, 4 * 1024 * 1024).unwrap();
        drop(writer);
        db.close().unwrap();
    }
}

#[test]
fn capture_handoff_preserves_durable_sync_failures() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("working.sqlite");
    let host = LtxHost::default().with_filesystem(Arc::new(RejectCaptureSync));
    let mut db = Db::open_with_host(&path, host).unwrap();
    let writer = rusqlite::Connection::open(&path).unwrap();
    writer
        .execute_batch("CREATE TABLE counter(value); INSERT INTO counter VALUES(1)")
        .unwrap();
    for _ in 0..2 {
        let error = db.capture_with_files(8, 4 * 1024 * 1024).unwrap_err();
        assert!(error.to_string().contains("injected capture sync failure"));
    }
    drop(writer);
    db.close().unwrap();
}

#[test]
fn measured_l0_read_declines_before_payload_and_preserves_exact_bytes() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("measured.sqlite");
    let mut db = Db::open(&path).unwrap();
    let writer = rusqlite::Connection::open(&path).unwrap();
    writer
        .execute_batch("CREATE TABLE t(a); INSERT INTO t VALUES(42);")
        .unwrap();
    db.capture().unwrap();
    let txid = db.pos().unwrap().txid;
    let original = db.read_ltx_file(0, txid, txid).unwrap();
    let mut observed = None;
    assert!(db
        .read_l0_if(txid, |size| {
            observed = Some(size);
            false
        })
        .unwrap()
        .is_none());
    assert_eq!(observed, Some(original.len() as u64));
    assert_eq!(
        db.read_l0_if(txid, |size| size == original.len() as u64)
            .unwrap(),
        Some(original)
    );
    drop(writer);
    db.close().unwrap();
}

#[tokio::test]
async fn cuts_that_a_merge_covers_can_go_while_capture_continues() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("merged.sqlite");
    let mut db = Db::open_replicated_with_host(&path, Default::default(), None).unwrap();
    let writer = rusqlite::Connection::open(&path).unwrap();
    writer.execute_batch("CREATE TABLE t(a)").unwrap();
    let client = FileReplicaClient::new(root.path().join("replica").to_str().unwrap());
    let staged = db.staged_cuts();
    assert!(staged.redundant(TXID(u64::MAX)).unwrap().is_empty());
    for value in 1..=6 {
        writer
            .execute("INSERT INTO t VALUES (?1)", [value])
            .unwrap();
        db.capture().unwrap();
        let txid = db.pos().unwrap().txid;
        let bytes = staged.read_if(txid, |_| true).unwrap().unwrap();
        client.write_ltx_file(0, txid, txid, &bytes).await.unwrap();
    }

    let last = db.pos().unwrap().txid;
    let names = |covered| -> Vec<_> {
        let files = staged.redundant(TXID(covered)).unwrap();
        files
            .iter()
            .map(|file| file.file_stem().unwrap().to_str().unwrap().to_owned())
            .collect()
    };
    let cut = |txid| format!("{0}-{0}", TXID(txid));
    assert_eq!(names(0), Vec::<String>::new());
    assert_eq!(names(3), [cut(1), cut(2), cut(3)]);
    // The next capture and a reopened database continue from the newest cut.
    let older: Vec<_> = (1..last.0).map(cut).collect();
    assert_eq!(names(last.0), older);
    assert_eq!(names(u64::MAX), older);

    for file in staged.redundant(last).unwrap() {
        std::fs::remove_file(file).unwrap();
    }
    let error = staged.read_if(TXID(1), |_| true).unwrap_err();
    assert!(
        matches!(error, cellule_ltx::Error::Io(error) if error.kind() == io::ErrorKind::NotFound)
    );
    writer.execute("INSERT INTO t VALUES (7)", []).unwrap();
    db.capture().unwrap();
    let next = db.pos().unwrap().txid;
    assert_eq!(next, TXID(last.0 + 1));
    assert!(!db.last_sync_timing().snapshot);
    let bytes = staged.read_if(next, |_| true).unwrap().unwrap();
    client.write_ltx_file(0, next, next, &bytes).await.unwrap();
    db.close().unwrap();
    let mut db = Db::open_replicated_with_host(&path, Default::default(), None).unwrap();
    assert_eq!(db.pos().unwrap().txid, next);
    db.close().unwrap();

    let output = root.path().join("restored.sqlite");
    cellule_ltx::restore(&client, &output, next).await.unwrap();
    let restored = rusqlite::Connection::open(output).unwrap();
    let sum: i64 = restored
        .query_row("SELECT sum(a) FROM t", [], |row| row.get(0))
        .unwrap();
    assert_eq!(sum, 28);
}

/// Run this test alone to compare capture time and process peak memory.
#[test]
#[ignore = "manual LTX capture benchmark"]
fn benchmark_incremental_capture() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("capture.sqlite");
    let mut db = Db::open_disposable_with_host(&path, Default::default(), None).unwrap();
    db.min_checkpoint_page_n = u32::MAX;
    db.truncate_page_n = 0;
    db.checkpoint_interval = std::time::Duration::ZERO;
    let writer = rusqlite::Connection::open(&path).unwrap();
    writer
        .execute_batch("PRAGMA wal_autocheckpoint=0; CREATE TABLE blocks(value BLOB)")
        .unwrap();
    db.capture().unwrap();
    writer
        .execute_batch("INSERT INTO blocks VALUES(zeroblob(8388608))")
        .unwrap();

    let started = std::time::Instant::now();
    let cuts = db.capture_with_files(1, 1024 * 1024).unwrap();
    let elapsed = started.elapsed();
    let timing = db.last_sync_timing();
    assert_eq!(cuts.len(), 1);
    assert!(!timing.snapshot);
    let decoded = cellule_ltx::ltx::decode_file(&cuts[0].bytes).unwrap();
    assert!(decoded.pgnos.len() >= 8388608 / db.page_size() as usize);
    eprintln!(
        "capture_us={} pages={} wal_bytes={} encoded_bytes={}",
        elapsed.as_micros(),
        decoded.pgnos.len(),
        timing.wal_read_bytes,
        cuts[0].bytes.len()
    );
    drop(writer);
    db.close().unwrap();
}

/// Apply one cut to a whole image, as a replica does.
fn replay(image: &mut Vec<u8>, bytes: &[u8]) {
    let cut = cellule_ltx::ltx::decode_file_bounded(bytes, Default::default()).unwrap();
    let size = cut.header().page_size as usize;
    image.resize(cut.header().commit as usize * size, 0);
    for (pgno, page) in cut.pages() {
        image[(*pgno as usize - 1) * size..][..size].copy_from_slice(page);
    }
}

#[test]
fn in_memory_cuts_reach_their_caller_and_leave_no_file() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("memory.sqlite");
    let mut db = Db::open_disposable_with_host(&path, Default::default(), None).unwrap();
    db.keep_cuts_in_memory().unwrap();
    let writer = rusqlite::Connection::open(&path).unwrap();
    writer
        .execute_batch("PRAGMA wal_autocheckpoint=0; CREATE TABLE items(value BLOB)")
        .unwrap();
    let mut image = Vec::new();
    let mut captured = 0;
    let sizes = [16, 4096, 65536, 6 * 1024 * 1024, 16, 4096];
    for size in sizes {
        writer
            .execute("INSERT INTO items VALUES(randomblob(?1))", [size])
            .unwrap();
        // No cut may be lost to a call that returns no bytes.
        assert!(db.capture().is_err());
        assert!(db.sync().is_err());
        assert!(db.capture_with_inline_cut(usize::MAX).is_err());
        assert!(db.checkpoint(cellule_ltx::CheckpointMode::Passive).is_err());
        assert_eq!(db.pos().unwrap().txid, TXID(captured));

        for cut in db.capture_with_files(16, 16 * 1024 * 1024).unwrap() {
            captured += 1;
            assert_eq!(cut.txid, TXID(captured));
            replay(&mut image, &cut.bytes);
        }
        assert_eq!(db.pos().unwrap().txid, TXID(captured));
        assert!(image == *writer.serialize(rusqlite::MAIN_DB).unwrap());
        assert!(!db.meta_path().join("ltx").exists());
    }
    assert!(
        captured > sizes.len() as u64,
        "fixture did not exercise checkpoint capture"
    );
    drop(writer);
    db.close().unwrap();
}

#[test]
fn in_memory_seed_continues_like_a_staged_one() {
    let root = tempfile::tempdir().unwrap();
    let base = root.path().join("base.sqlite");
    let writer = rusqlite::Connection::open(&base).unwrap();
    writer
        .execute_batch(
            "CREATE TABLE items(id INTEGER PRIMARY KEY, value BLOB);
             INSERT INTO items VALUES(1, randomblob(100000)), (2, x'00');",
        )
        .unwrap();
    drop(writer);
    let [staged, memory] = [false, true].map(|in_memory| {
        let path = root.path().join(format!("{in_memory}.sqlite"));
        std::fs::copy(&base, &path).unwrap();
        let mut db = Db::open_disposable_with_host(&path, Default::default(), None).unwrap();
        db.require_incremental_capture().unwrap();
        if in_memory {
            db.keep_cuts_in_memory().unwrap();
        }
        let pages = std::fs::metadata(&base).unwrap().len() / u64::from(db.page_size());
        db.seed_continuation(TXID(7), pages as u32).unwrap();
        assert_eq!(db.pos().unwrap().txid, TXID(7));
        assert_eq!(db.meta_path().join("ltx").exists(), !in_memory);
        let writer = rusqlite::Connection::open(&path).unwrap();
        let mut cuts = Vec::new();
        for size in [1, 20000, 2] {
            writer
                .execute("UPDATE items SET value=zeroblob(?1) WHERE id=2", [size])
                .unwrap();
            for cut in db.capture_with_files(1, 1024 * 1024).unwrap() {
                let cut = cellule_ltx::ltx::decode_file_bounded(&cut.bytes, Default::default());
                let cut = cut.unwrap();
                let header = cut.header();
                cuts.push((
                    (header.min_txid, header.max_txid, header.commit),
                    (header.wal_offset, header.wal_size),
                    cut.pages().to_vec(),
                ));
            }
        }
        drop(writer);
        db.close().unwrap();
        cuts
    });
    assert!(memory == staged);
    let txids: Vec<_> = memory.iter().map(|cut| cut.0 .0).collect();
    assert_eq!(txids, [TXID(8), TXID(9), TXID(10)]);
}

#[test]
fn in_memory_cuts_need_new_disposable_capture() {
    let root = tempfile::tempdir().unwrap();
    let mut durable = Db::open(root.path().join("durable.sqlite")).unwrap();
    assert!(durable.keep_cuts_in_memory().is_err());
    durable.close().unwrap();
    let path = root.path().join("staged.sqlite");
    let mut staged = Db::open_disposable_with_host(&path, Default::default(), None).unwrap();
    staged.capture().unwrap();
    assert!(staged.keep_cuts_in_memory().is_err());
    // The refusal changes nothing: later cuts are still staged.
    let writer = rusqlite::Connection::open(&path).unwrap();
    writer.execute_batch("CREATE TABLE items(value)").unwrap();
    staged.capture().unwrap();
    let txid = staged.pos().unwrap().txid;
    assert!(!staged.read_ltx_file(0, txid, txid).unwrap().is_empty());
    drop(writer);
    staged.close().unwrap();
}

fn assert_capture_bytes(bytes: &[u8], image: &[u8], expected: &[u32]) {
    let decoded = cellule_ltx::ltx::decode_file(bytes).unwrap();
    assert_eq!(decoded.pgnos, expected);
    let size = decoded.header.page_size as usize;
    assert_eq!(decoded.header.commit as usize * size, image.len());
    let pages: Vec<_> = expected
        .iter()
        .map(|&pgno| {
            let end = pgno as usize * size;
            (pgno, image[end - size..end].to_vec())
        })
        .collect();
    let reference =
        cellule_ltx::ltx::encode_file(&decoded.header, &pages, decoded.trailer.post_apply_checksum)
            .unwrap();
    assert_eq!(bytes, reference);
}

#[test]
fn mixed_snapshot_and_multi_window_delta_match_sqlite_and_buffered_encoder() {
    for page_size in [512, 4096, 65536] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("mixed.sqlite");
        // Start with pages only in the main file. Later writes leave some of
        // them untouched, requiring both VFS and WAL reads in each snapshot.
        let writer = rusqlite::Connection::open(&path).unwrap();
        writer.pragma_update(None, "page_size", page_size).unwrap();
        writer
            .execute_batch(
                "CREATE TABLE items(id INTEGER PRIMARY KEY, value BLOB);
                 INSERT INTO items VALUES(1, randomblob(262144)), (2, zeroblob(128));",
            )
            .unwrap();
        drop(writer);
        let mut db = Db::open_disposable_with_host(&path, Default::default(), None).unwrap();
        db.min_checkpoint_page_n = u32::MAX;
        db.truncate_page_n = 0;
        let writer = rusqlite::Connection::open(&path).unwrap();
        writer
            .execute_batch("PRAGMA wal_autocheckpoint=0; UPDATE items SET value=x'01' WHERE id=2")
            .unwrap();
        let first = db.capture_with_files(1, 1024 * 1024).unwrap();
        let initial = writer.serialize(rusqlite::MAIN_DB).unwrap();
        let old_pages = (initial.len() / page_size as usize) as u32;
        assert_capture_bytes(
            &first[0].bytes,
            &initial,
            &(1..=old_pages).collect::<Vec<_>>(),
        );
        drop(initial);

        let start = std::fs::metadata(db.wal_path()).unwrap().len() as usize;
        writer
            .execute_batch(
                "BEGIN; UPDATE items SET value=x'02' WHERE id=2;
                 INSERT INTO items VALUES(3, randomblob(524288)); COMMIT;
                 UPDATE items SET value=x'03' WHERE id=2;",
            )
            .unwrap();
        let delta = db.capture_with_files(1, 1024 * 1024).unwrap();
        let timing = db.last_sync_timing();
        assert_eq!(timing.wal_read_kind, 0);
        assert!(timing.wal_read_bytes < timing.wal_len_bytes);
        let image = writer.serialize(rusqlite::MAIN_DB).unwrap();
        let end_pages = (image.len() / page_size as usize) as u32;
        let wal = std::fs::read(db.wal_path()).unwrap();
        let mut changed: std::collections::BTreeSet<_> = wal[start..]
            .chunks_exact(page_size as usize + cellule_ltx::WAL_FRAME_HEADER_SIZE)
            .map(|frame| u32::from_be_bytes(frame[..4].try_into().unwrap()))
            .collect();
        changed.extend(old_pages + 1..=end_pages);
        assert_capture_bytes(
            &delta[0].bytes,
            &image,
            &changed.into_iter().collect::<Vec<_>>(),
        );

        let mut snapshot = Vec::new();
        let pos = db.snapshot_to_writer(&mut snapshot).unwrap();
        assert_eq!(pos.txid, TXID(2));
        assert_ne!(pos.post_apply_checksum, 0);
        assert_capture_bytes(&snapshot, &image, &(1..=end_pages).collect::<Vec<_>>());
        drop(image);
        drop(writer);
        db.close().unwrap();
    }
}

#[test]
fn invalid_commit_frame_excludes_the_whole_pending_transaction_until_retry() {
    for fault in ["checksum", "salt", "torn"] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("retry.sqlite");
        let mut db = Db::open_disposable_with_host(&path, Default::default(), None).unwrap();
        let writer = rusqlite::Connection::open(&path).unwrap();
        writer
            .execute_batch(
                "PRAGMA wal_autocheckpoint=0; CREATE TABLE items(value BLOB);
                 INSERT INTO items VALUES(x'00');",
            )
            .unwrap();
        db.capture().unwrap();
        writer.execute("UPDATE items SET value=x'01'", []).unwrap();
        let valid_end = std::fs::metadata(db.wal_path()).unwrap().len() as usize;
        let committed = writer.serialize(rusqlite::MAIN_DB).unwrap().to_vec();
        writer
            .execute("UPDATE items SET value=randomblob(131072)", [])
            .unwrap();
        let wal = std::fs::read(db.wal_path()).unwrap();
        let frame_size = db.page_size() as usize + cellule_ltx::WAL_FRAME_HEADER_SIZE;
        let final_frame = wal.len() - frame_size;
        assert!(final_frame > valid_end + 4 * frame_size);
        let mut broken = wal.clone();
        match fault {
            "checksum" => *broken.last_mut().unwrap() ^= 1,
            "salt" => broken[final_frame + 8] ^= 1,
            _ => broken.truncate(wal.len() - 1),
        }
        std::fs::write(db.wal_path(), broken).unwrap();
        let result = db.capture_with_files(1, 1024 * 1024);
        std::fs::write(db.wal_path(), &wal).unwrap();
        let prefix = result.unwrap();
        let header = cellule_ltx::ltx::Header::parse(&prefix[0].bytes).unwrap();
        assert_eq!(header.wal_offset + header.wal_size, valid_end as i64);
        let pgno = u32::from_be_bytes(wal[valid_end - frame_size..][..4].try_into().unwrap());
        assert_capture_bytes(&prefix[0].bytes, &committed, &[pgno]);
        let retry = db.capture_with_files(1, 1024 * 1024).unwrap();
        let decoded = cellule_ltx::ltx::decode_file(&retry[0].bytes).unwrap();
        assert_eq!(decoded.header.wal_offset, valid_end as i64);
        assert_eq!(decoded.header.wal_size, (wal.len() - valid_end) as i64);
        let image = writer.serialize(rusqlite::MAIN_DB).unwrap();
        assert_capture_bytes(&retry[0].bytes, &image, &decoded.pgnos);
        drop(image);
        drop(writer);
        db.close().unwrap();
    }
}

#[test]
fn inline_capture_matches_staging_and_falls_back_for_large_or_multiple_cuts() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("inline.sqlite");
    let mut db = Db::open_replicated_with_host(&path, LtxHost::default(), None).unwrap();
    let writer = rusqlite::Connection::open(&path).unwrap();
    writer
        .execute_batch("CREATE TABLE t(n); INSERT INTO t VALUES(1)")
        .unwrap();
    let (first, cut) = db.capture_with_inline_cut(512 << 10).unwrap();
    let cut = cut.unwrap();
    assert_eq!(first.txid, cut.txid);
    assert_eq!(
        cut.bytes.as_ref(),
        db.read_ltx_file(0, first.txid, first.txid).unwrap()
    );
    let (same, empty) = db.capture_with_inline_cut(512 << 10).unwrap();
    assert_eq!(same.txid, first.txid);
    assert!(empty.is_none());

    writer.execute("UPDATE t SET n=2", []).unwrap();
    let (large, skipped) = db.capture_with_inline_cut(1).unwrap();
    assert_eq!(large.txid.0, first.txid.0 + 1);
    assert!(skipped.is_none());
    db.min_checkpoint_page_n = 1;
    writer.execute("UPDATE t SET n=3", []).unwrap();
    let (end, checkpoint) = db.capture_with_inline_cut(512 << 10).unwrap();
    assert!(end.txid.0 > large.txid.0 + 1);
    assert!(checkpoint.is_none());
    for id in large.txid.0..=end.txid.0 {
        assert!(!db.read_ltx_file(0, TXID(id), TXID(id)).unwrap().is_empty());
    }
}
