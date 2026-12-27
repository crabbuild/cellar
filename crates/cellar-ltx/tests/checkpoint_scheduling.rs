// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Capture and maintenance use the real SQLite WAL and restorable LTX chain.
#![allow(clippy::disallowed_methods)]

use cellar_ltx::{
    internal::db::{self as internal, CheckpointHooks, Hook},
    CheckpointMode, Db, FileReplicaClient, LtxHost, ReplicaClient, TXID,
};
use rusqlite::Connection;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

fn aged_host() -> LtxHost {
    LtxHost::new(
        || 120_000,
        |_| Ok(Duration::from_secs(120)),
        |path| async move { std::fs::read(path) },
        |job| async move {
            job();
            Ok(())
        },
    )
}

async fn assert_restores(db: &mut Db, directory: &std::path::Path, value: i64) {
    let client = FileReplicaClient::new(directory.join("replica").to_str().unwrap());
    let position = db.pos().unwrap();
    for txid in 1..=position.txid.0 {
        let txid = TXID(txid);
        let data = db.read_ltx_file(0, txid, txid).unwrap();
        client.write_ltx_file(0, txid, txid, &data).await.unwrap();
    }
    let output = directory.join(format!("restored-{value}.sqlite"));
    cellar_ltx::restore(&client, &output, position.txid)
        .await
        .unwrap();
    let restored = rusqlite::Connection::open(output).unwrap();
    assert_eq!(
        restored
            .query_row("SELECT value FROM counter", [], |row| row.get::<_, i64>(0))
            .unwrap(),
        value
    );
}

#[tokio::test]
async fn aged_capture_defers_only_time_maintenance_and_preserves_restore() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("counter.sqlite");
    let mut db = Db::open_with_host(&path, aged_host()).unwrap();
    let writer = rusqlite::Connection::open(path).unwrap();
    writer
        .execute_batch("CREATE TABLE counter(value INTEGER); INSERT INTO counter VALUES (1)")
        .unwrap();
    db.capture().unwrap();
    assert_eq!(
        db.last_sync_timing().checkpoint_runs,
        0,
        "database age must not checkpoint in the proof capture path"
    );
    assert_restores(&mut db, directory.path(), 1).await;
    // A commit can arrive after capture, before the maintenance barrier.
    writer.execute("UPDATE counter SET value = 2", []).unwrap();
    assert!(db.checkpoint_if_due().unwrap());
    assert_restores(&mut db, directory.path(), 2).await;
    assert!(
        !db.checkpoint_if_due().unwrap(),
        "idle maintenance must not manufacture checkpoints"
    );
    writer.execute("UPDATE counter SET value = 3", []).unwrap();
    db.capture().unwrap();
    assert_eq!(db.last_sync_timing().checkpoint_runs, 0);
    assert_restores(&mut db, directory.path(), 3).await;
    db.close().unwrap();
}

#[tokio::test]
async fn capture_still_enforces_passive_and_truncate_size_thresholds() {
    for truncate in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("counter.sqlite");
        let mut db = Db::open_with_host(&path, aged_host()).unwrap();
        db.min_checkpoint_page_n = if truncate { u32::MAX } else { 1 };
        db.truncate_page_n = if truncate { 1 } else { 0 };
        let writer = rusqlite::Connection::open(path).unwrap();
        writer
            .execute_batch("CREATE TABLE counter(value INTEGER); INSERT INTO counter VALUES (1)")
            .unwrap();
        db.capture().unwrap();
        // TRUNCATE uses the previous captured WAL size. The second capture
        // exercises it even with no separately scheduled time maintenance.
        if truncate {
            db.capture().unwrap();
        }
        assert_eq!(db.last_sync_timing().checkpoint_runs, 1);
        assert_restores(&mut db, directory.path(), 1).await;
        db.close().unwrap();
    }
}

/// A host's limits for a small database: restart the WAL early, and truncate it
/// only when a read kept it from restarting.
#[tokio::test]
async fn a_small_wal_restarts_without_an_image_until_a_read_pins_it() {
    const LIMIT: u32 = 8;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("counter.sqlite");
    let mut db = Db::open_with_host(&path, aged_host()).unwrap();
    db.min_checkpoint_page_n = LIMIT;
    db.truncate_page_n = 4 * LIMIT;
    let writer = rusqlite::Connection::open(&path).unwrap();
    writer
        .execute_batch("CREATE TABLE counter(value INTEGER); INSERT INTO counter VALUES (0)")
        .unwrap();
    db.capture().unwrap();
    let update = |value: i64| {
        writer
            .execute("UPDATE counter SET value = ?1", [value])
            .unwrap();
    };

    let mut restarts = 0;
    for value in 1..=50 {
        update(value);
        db.capture().unwrap();
        let timing = db.last_sync_timing();
        assert!(!timing.snapshot, "reason {}", timing.snapshot_reason);
        restarts += timing.checkpoint_restarts;
    }
    assert!(restarts >= 4, "{restarts}");
    let wal = std::fs::metadata(directory.path().join("counter.sqlite-wal")).unwrap();
    let frames = wal.len() / (4096 + 24);
    assert!(frames <= u64::from(LIMIT) + 8, "{frames}");

    let reader = rusqlite::Connection::open(&path).unwrap();
    reader.execute_batch("BEGIN").unwrap();
    let read = |sql| reader.query_row(sql, [], |row| row.get::<_, i64>(0));
    assert_eq!(read("SELECT value FROM counter").unwrap(), 50);
    (51..=100).for_each(update);
    db.capture().unwrap();
    let timing = db.last_sync_timing();
    assert_eq!((timing.checkpoint_runs, timing.checkpoint_restarts), (1, 0));
    assert!(!timing.snapshot);
    reader.execute_batch("ROLLBACK").unwrap();
    update(101);
    db.capture().unwrap();
    let timing = db.last_sync_timing();
    assert_eq!((timing.checkpoint_restarts, timing.snapshot), (1, true));
    for value in 102..=104 {
        update(value);
        db.capture().unwrap();
        assert!(!db.last_sync_timing().snapshot);
    }
    assert_restores(&mut db, directory.path(), 104).await;
    db.close().unwrap();
}

#[test]
fn ordinary_sync_keeps_its_existing_checkpoint_policy() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("counter.sqlite");
    let mut db = Db::open_with_host(&path, aged_host()).unwrap();
    let writer = rusqlite::Connection::open(path).unwrap();
    writer
        .execute_batch("CREATE TABLE counter(value INTEGER); INSERT INTO counter VALUES (1)")
        .unwrap();
    db.sync().unwrap();
    assert_eq!(db.last_sync_timing().checkpoint_runs, 1);
    db.close().unwrap();
}

#[tokio::test]
async fn pinned_reader_does_not_make_maintenance_omit_later_commits() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("counter.sqlite");
    let mut db = Db::open_with_host(&path, aged_host()).unwrap();
    let writer = rusqlite::Connection::open(&path).unwrap();
    writer
        .execute_batch("CREATE TABLE counter(value INTEGER); INSERT INTO counter VALUES (1)")
        .unwrap();
    db.capture().unwrap();
    let reader = rusqlite::Connection::open(path).unwrap();
    reader.execute_batch("BEGIN").unwrap();
    assert_eq!(
        reader
            .query_row("SELECT value FROM counter", [], |row| row.get::<_, i64>(0))
            .unwrap(),
        1
    );
    writer.execute("UPDATE counter SET value = 2", []).unwrap();
    db.capture().unwrap();
    assert!(db.checkpoint_if_due().unwrap());
    assert_restores(&mut db, directory.path(), 2).await;
    reader.execute_batch("ROLLBACK").unwrap();
    writer.execute("UPDATE counter SET value = 3", []).unwrap();
    db.capture().unwrap();
    assert!(db.checkpoint_if_due().unwrap());
    assert_restores(&mut db, directory.path(), 3).await;
    db.close().unwrap();
}

#[tokio::test]
async fn competing_checkpoint_before_maintenance_barrier_preserves_the_capture_chain() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("counter.sqlite");
    let mut db = Db::open_with_host(&path, aged_host()).unwrap();
    let writer = rusqlite::Connection::open(&path).unwrap();
    writer
        .execute_batch("CREATE TABLE counter(value INTEGER); INSERT INTO counter VALUES (1)")
        .unwrap();
    db.capture().unwrap();
    // Use the existing checkpoint cut to force another writer to backfill
    // and restart the WAL after maintenance releases its read lock, before
    // maintenance acquires the sealing writer barrier.
    cellar_ltx::internal::db::checkpoint_passive_with_unlocked_hook(
        &mut db,
        Box::new(move || {
            let other = rusqlite::Connection::open(path).unwrap();
            other.execute_batch("UPDATE counter SET value = 2; PRAGMA wal_checkpoint(TRUNCATE); UPDATE counter SET value = 3").unwrap();
        }),
    ).unwrap();
    assert_restores(&mut db, directory.path(), 3).await;
    writer.execute("UPDATE counter SET value = 4", []).unwrap();
    db.capture().unwrap();
    assert_restores(&mut db, directory.path(), 4).await;
    db.close().unwrap();
}

/// A database with two tables, its replicated copy and a second connection that
/// a hook can use and that lives on after it.
struct Contended {
    db: Db,
    writer: Arc<Mutex<Connection>>,
    directory: tempfile::TempDir,
}

impl Contended {
    fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("counter.sqlite");
        let mut db = Db::open_with_host(&path, aged_host()).unwrap();
        let writer = Connection::open(path).unwrap();
        writer
            .execute_batch(
                "CREATE TABLE counter(value INTEGER); INSERT INTO counter VALUES (1);
                 CREATE TABLE other(value INTEGER); INSERT INTO other VALUES (1)",
            )
            .unwrap();
        db.capture().unwrap();
        let writer = Arc::new(Mutex::new(writer));
        Self {
            db,
            writer,
            directory,
        }
    }

    /// Runs `sql` on the second connection when the hook is called.
    fn hook(&self, sql: impl Into<String>) -> Hook {
        let (writer, sql) = (self.writer.clone(), sql.into());
        let hook = move || writer.lock().unwrap().execute_batch(&sql).unwrap();
        Some(Box::new(hook))
    }

    /// Runs a checkpoint that waits in vain for the lock of a writer.
    fn gives_up(&mut self, mode: CheckpointMode, hooks: CheckpointHooks) {
        let busy = internal::checkpoint_with_hooks(&mut self.db, mode, hooks).unwrap_err();
        assert!(internal::is_sqlite_busy_error(&busy), "{busy}");
        self.writer
            .lock()
            .unwrap()
            .execute_batch("ROLLBACK")
            .unwrap();
    }

    /// Captures once more and restores: both tables must hold their last value.
    /// Returns whether the capture was a whole image.
    async fn finish(mut self, counter: i64, other: i64) -> bool {
        self.db.capture().unwrap();
        let image = self.db.last_sync_timing().snapshot;
        assert_restores(&mut self.db, self.directory.path(), counter).await;
        let restored = self
            .directory
            .path()
            .join(format!("restored-{counter}.sqlite"));
        let restored = Connection::open(restored).unwrap();
        let value = restored
            .query_row("SELECT value FROM other", [], |row| row.get::<_, i64>(0))
            .unwrap();
        assert_eq!(value, other);
        self.db.close().unwrap();
        image
    }
}

/// While a passive checkpoint waits for the writer lock, another connection can
/// copy a new commit into the database and restart the WAL. If the checkpoint
/// then gives up, no cut and no WAL frame has that commit.
#[tokio::test]
async fn a_checkpoint_that_gives_up_hides_no_commit_from_the_next_capture() {
    let mut cell = Contended::new();
    let hooks = CheckpointHooks {
        unlocked: cell.hook(
            "UPDATE counter SET value = 2; PRAGMA wal_checkpoint;
             UPDATE other SET value = 2; BEGIN IMMEDIATE",
        ),
        ..Default::default()
    };
    cell.gives_up(CheckpointMode::Passive, hooks);
    assert!(cell.finish(2, 2).await, "only an image has both");

    // Without a restart, the WAL still has each commit.
    let mut cell = Contended::new();
    let hooks = CheckpointHooks {
        unlocked: cell.hook("UPDATE counter SET value = 2; PRAGMA wal_checkpoint; BEGIN IMMEDIATE"),
        ..Default::default()
    };
    cell.gives_up(CheckpointMode::Passive, hooks);
    assert!(!cell.finish(2, 1).await, "nothing calls for an image");
}

/// The WAL can also restart while the next capture looks at it. One commit
/// leaves the frames that the last capture read, and many overwrite them.
#[tokio::test]
async fn a_restart_during_the_next_capture_hides_no_commit_either() {
    for commits in [1, 99] {
        let mut cell = Contended::new();
        let hooks = CheckpointHooks {
            unlocked: cell
                .hook("UPDATE counter SET value = 2; PRAGMA wal_checkpoint; BEGIN IMMEDIATE"),
            ..Default::default()
        };
        cell.gives_up(CheckpointMode::Passive, hooks);
        let restart = cell.hook("UPDATE other SET value = value + 1;".repeat(commits));
        internal::sync_with_verify_hook(&mut cell.db, restart.unwrap()).unwrap();
        let last = 1 + commits as i64;
        assert!(!cell.finish(2, last).await, "that capture has both");
    }
}

/// A truncating checkpoint takes such a commit out of the WAL itself. It must
/// not lose it if it cannot take its image afterwards.
#[tokio::test]
async fn a_truncation_without_its_image_hides_no_commit_from_the_next_capture() {
    let mut cell = Contended::new();
    let hooks = CheckpointHooks {
        unlocked: cell.hook("UPDATE counter SET value = 2"),
        locked: cell.hook("UPDATE other SET value = 2; BEGIN IMMEDIATE"),
        ..Default::default()
    };
    cell.gives_up(CheckpointMode::Truncate, hooks);
    assert!(cell.finish(2, 2).await, "only an image has both");
}

/// Commits can follow the barrier of a passive checkpoint before its owner has
/// the read lock again. A reader keeps other checkpoints away from them.
#[tokio::test]
async fn a_checkpoint_hands_its_wal_over_to_the_read_lock_without_a_gap() {
    let mut cell = Contended::new();
    let hooks = CheckpointHooks {
        released: cell.hook(
            "UPDATE counter SET value = 2; PRAGMA wal_checkpoint;
             UPDATE other SET value = 2",
        ),
        ..Default::default()
    };
    internal::checkpoint_with_hooks(&mut cell.db, CheckpointMode::Passive, hooks).unwrap();
    assert!(!cell.db.last_sync_timing().snapshot);
    assert!(!cell.finish(2, 2).await, "nothing calls for an image");
}

#[test]
fn checkpoint_sealing_write_does_not_rearm_idle_maintenance() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("counter.sqlite");
    let mut db = Db::open_with_host(&path, aged_host()).unwrap();
    let writer = rusqlite::Connection::open(&path).unwrap();
    writer
        .execute_batch("CREATE TABLE counter(value INTEGER); INSERT INTO counter VALUES (1)")
        .unwrap();
    db.capture().unwrap();
    let reader = rusqlite::Connection::open(path).unwrap();
    reader.execute_batch("BEGIN").unwrap();
    reader
        .query_row("SELECT value FROM counter", [], |row| row.get::<_, i64>(0))
        .unwrap();
    assert!(db.checkpoint_if_due().unwrap());
    let after_checkpoint = db.pos().unwrap();
    db.capture().unwrap();
    assert_eq!(
        db.pos().unwrap(),
        after_checkpoint,
        "maintenance must capture its own sealing write instead of handing it to a later proof"
    );
    assert!(
        !db.checkpoint_if_due().unwrap(),
        "capturing checkpoint control writes must not restart the idle checkpoint loop"
    );
    reader.execute_batch("ROLLBACK").unwrap();
    db.close().unwrap();
}
