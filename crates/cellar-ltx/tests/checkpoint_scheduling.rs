// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Capture and maintenance use the real SQLite WAL and restorable LTX chain.
#![allow(clippy::disallowed_methods)]

use cellar_ltx::{
    internal::db::{self as internal, CheckpointHooks, Hook},
    ltx, CheckpointMode, Db, FileReplicaClient, LtxHost, ReplicaClient, TXID,
};
use rusqlite::{Connection, ErrorCode, MAIN_DB};
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

fn aged_host() -> LtxHost {
    host(Duration::from_secs(120))
}

fn host(file_age: Duration) -> LtxHost {
    LtxHost::new(
        || 120_000,
        move |_| Ok(file_age),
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

/// Commit one page at a time until `stop` accepts a capture. Return the last value.
fn commit_until(
    db: &mut Db,
    writer: &rusqlite::Connection,
    mut stop: impl FnMut(&Db, bool) -> bool,
) -> i64 {
    for value in 2..100 {
        writer
            .execute("UPDATE counter SET value = ?1", [value])
            .unwrap();
        let (_, _, is_due) = db.capture_before_checkpoint(usize::MAX).unwrap();
        if stop(db, is_due) {
            return value;
        }
    }
    panic!("the WAL never grew long enough");
}

#[tokio::test]
async fn a_capture_can_leave_its_checkpoint_to_the_caller() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("counter.sqlite");
    let mut db = Db::open_with_host(&path, host(Duration::ZERO)).unwrap();
    db.min_checkpoint_page_n = 32;
    let writer = rusqlite::Connection::open(path).unwrap();
    writer
        .execute_batch("CREATE TABLE counter(value INTEGER); INSERT INTO counter VALUES (1)")
        .unwrap();
    let value = commit_until(&mut db, &writer, |db, is_due| {
        assert_eq!(db.last_sync_timing().checkpoint_runs, 0);
        is_due
    });
    assert!(db.checkpoint_if_due().unwrap());
    assert!(
        !db.checkpoint_if_due().unwrap(),
        "one report must not cause two checkpoints"
    );
    assert_restores(&mut db, directory.path(), value).await;
    db.close().unwrap();
}

#[tokio::test]
async fn a_checkpoint_that_the_caller_leaves_undone_runs_at_twice_the_size() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("counter.sqlite");
    let mut db = Db::open_with_host(&path, host(Duration::ZERO)).unwrap();
    db.min_checkpoint_page_n = 32;
    let writer = rusqlite::Connection::open(path).unwrap();
    writer
        .execute_batch("CREATE TABLE counter(value INTEGER); INSERT INTO counter VALUES (1)")
        .unwrap();
    let mut reports = 0;
    let value = commit_until(&mut db, &writer, |db, is_due| {
        reports += usize::from(is_due);
        db.last_sync_timing().checkpoint_runs == 1
    });
    assert_eq!(
        reports, 32,
        "one for every page from the size to twice the size"
    );
    assert_restores(&mut db, directory.path(), value).await;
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
    // Another writer can commit and checkpoint before maintenance has its writer
    // barrier. The read lock still pins the WAL, so this restarts nothing.
    let hooks = CheckpointHooks {
        unsealed: Some(Box::new(move || {
            let other = rusqlite::Connection::open(path).unwrap();
            other.busy_timeout(Duration::ZERO).unwrap();
            other.execute_batch("UPDATE counter SET value = 2; PRAGMA wal_checkpoint(TRUNCATE); UPDATE counter SET value = 3").unwrap();
        })),
        ..Default::default()
    };
    internal::checkpoint_with_hooks(&mut db, CheckpointMode::Passive, hooks).unwrap();
    assert!(!db.last_sync_timing().snapshot);
    assert_restores(&mut db, directory.path(), 3).await;
    writer.execute("UPDATE counter SET value = 4", []).unwrap();
    db.capture().unwrap();
    assert_restores(&mut db, directory.path(), 4).await;
    db.close().unwrap();
}

#[tokio::test]
async fn commits_beside_checkpoints_continue_the_chain_without_an_image() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("counter.sqlite");
    let mut db = Db::open_with_host(&path, aged_host()).unwrap();
    // Every capture of new frames also runs a passive checkpoint.
    db.min_checkpoint_page_n = 1;
    let writer = rusqlite::Connection::open(&path).unwrap();
    writer
        .execute_batch(
            "CREATE TABLE counter(value INTEGER); INSERT INTO counter VALUES (0);
             CREATE TABLE padding(data BLOB); INSERT INTO padding VALUES (randomblob(1000000));",
        )
        .unwrap();
    db.capture().unwrap();
    let padded = db.pos().unwrap().txid.0;
    let stop = Arc::new(AtomicBool::new(false));
    let commits = std::thread::spawn({
        let stop = stop.clone();
        move || {
            // An ordinary writer checkpoints too, once its WAL is long. The next
            // commit can then restart a WAL that nothing pins.
            writer.pragma_update(None, "wal_autocheckpoint", 1).unwrap();
            let mut value = 0;
            while !stop.load(Ordering::Relaxed) {
                writer
                    .execute("UPDATE counter SET value = value + 1", [])
                    .unwrap();
                value += 1;
            }
            value
        }
    });
    for _ in 0..200 {
        db.capture().unwrap();
    }
    stop.store(true, Ordering::Relaxed);
    let value = commits.join().unwrap();
    db.capture().unwrap();
    for txid in padded + 1..=db.pos().unwrap().txid.0 {
        let cut = db.read_ltx_file(0, TXID(txid), TXID(txid)).unwrap();
        assert!(
            cut.len() < 100_000,
            "cut {txid} holds the whole database in {} bytes",
            cut.len()
        );
    }
    assert_restores(&mut db, directory.path(), value).await;
    db.close().unwrap();
}

/// Connections that act in a random order, which their seed repeats.
struct Others {
    writer: Connection,
    reader: Connection,
    random: u64,
}

impl Others {
    fn open(path: &std::path::Path, seed: u64) -> Self {
        let [writer, reader] = [(); 2].map(|()| {
            let connection = Connection::open(path).unwrap();
            // Nobody else runs while one of them waits.
            connection.busy_timeout(Duration::ZERO).unwrap();
            connection
        });
        let random = seed;
        Self {
            writer,
            reader,
            random,
        }
    }

    /// SplitMix64.
    fn below(&mut self, limit: u64) -> u64 {
        self.random = self.random.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut value = self.random;
        value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (value ^ (value >> 31)) % limit
    }

    fn act(&mut self) {
        const COMMIT: &str = "UPDATE items SET version = version + 1 WHERE id = 1;";
        for _ in 0..self.below(4) {
            let sql = match self.below(8) {
                0 | 1 => COMMIT.to_owned(),
                2 => COMMIT.repeat(30),
                3 => "UPDATE items SET version = version + 1".to_owned(),
                4 => "INSERT INTO items VALUES (NULL, 0, zeroblob(3000))".to_owned(),
                5 => "PRAGMA wal_checkpoint".to_owned(),
                6 => "PRAGMA wal_checkpoint(RESTART)".to_owned(),
                _ => {
                    let sql = if self.reader.is_autocommit() {
                        "BEGIN; SELECT version FROM items"
                    } else {
                        "ROLLBACK"
                    };
                    self.reader.execute_batch(sql).unwrap();
                    continue;
                }
            };
            if let Err(error) = self.writer.execute_batch(&sql) {
                assert_eq!(error.sqlite_error_code(), Some(ErrorCode::DatabaseBusy));
            }
        }
    }
}

/// The cuts make up the database, whatever other connections do between them and
/// in the middle of a checkpoint. Only a truncation needs a whole image.
#[test]
fn cuts_follow_the_database_through_any_order_of_commits_reads_and_checkpoints() {
    for seed in 0..64 {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("items.sqlite");
        let mut db = Db::open_replicated_with_host(&path, aged_host(), None).unwrap();
        db.min_checkpoint_page_n = 16;
        db.truncate_page_n = 0;
        let mut others = Others::open(&path, seed);
        others
            .writer
            .execute_batch(
                "CREATE TABLE items(id INTEGER PRIMARY KEY, version INTEGER, data BLOB);
                 INSERT INTO items VALUES (NULL, 0, zeroblob(3000)), (NULL, 0, zeroblob(3000)),
                                          (NULL, 0, zeroblob(3000)), (NULL, 0, zeroblob(3000))",
            )
            .unwrap();
        db.capture().unwrap();
        assert!(db.last_sync_timing().snapshot, "the first cut is an image");
        let others = Arc::new(Mutex::new(others));
        let hook = || -> Hook {
            let others = others.clone();
            Some(Box::new(move || others.lock().unwrap().act()))
        };

        let mut image = Vec::new();
        let mut followed = 0;
        for step in 0..32 {
            others.lock().unwrap().act();
            let choice = others.lock().unwrap().below(8);
            let is_reading = !others.lock().unwrap().reader.is_autocommit();
            // A truncation would wait for that read.
            let truncates = choice == 0 && !is_reading;
            match choice {
                0 if truncates => db.checkpoint(CheckpointMode::Truncate).unwrap(),
                0..=2 => internal::sync_with_verify_hook(&mut db, hook().unwrap()).unwrap(),
                3..=5 => {
                    let hooks = CheckpointHooks {
                        unsealed: hook(),
                        sealed: hook(),
                        locked: hook(),
                        ..Default::default()
                    };
                    let mode = CheckpointMode::Passive;
                    internal::checkpoint_with_hooks(&mut db, mode, hooks).unwrap();
                }
                _ => db.capture().unwrap(),
            }
            let is_image = db.last_sync_timing().snapshot;
            assert_eq!(is_image, truncates, "seed {seed}, step {step}");
            db.capture().unwrap();
            let is_image = db.last_sync_timing().snapshot;
            assert!(!is_image, "seed {seed}, step {step}");

            for txid in followed + 1..=db.pos().unwrap().txid.0 {
                let cut = db.read_ltx_file(0, TXID(txid), TXID(txid)).unwrap();
                let cut = ltx::decode_file_bounded(&cut, Default::default()).unwrap();
                let size = cut.header().page_size as usize;
                image.resize(cut.header().commit as usize * size, 0);
                for (pgno, page) in cut.pages() {
                    image[(*pgno as usize - 1) * size..][..size].copy_from_slice(page);
                }
                followed = txid;
            }
            let others = others.lock().unwrap();
            let database = others.writer.serialize(MAIN_DB).unwrap();
            assert!(image == *database, "seed {seed}, step {step}");
        }
        drop(others);
        db.close().unwrap();
    }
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

/// While a passive checkpoint waits for the writer lock, other connections can
/// commit and checkpoint. If it then gives up, the WAL still has every commit.
#[tokio::test]
async fn a_checkpoint_that_gives_up_hides_no_commit_from_the_next_capture() {
    let mut cell = Contended::new();
    let hooks = CheckpointHooks {
        unsealed: cell.hook(
            "UPDATE counter SET value = 2; PRAGMA wal_checkpoint;
             UPDATE other SET value = 2; BEGIN IMMEDIATE",
        ),
        ..Default::default()
    };
    cell.gives_up(CheckpointMode::Passive, hooks);
    assert!(!cell.finish(2, 2).await, "nothing calls for an image");
}

/// A truncating checkpoint gives its read lock up before it has the writer lock.
/// Another connection can then copy a new commit into the database and restart
/// the WAL, and no cut and no WAL frame has that commit.
#[tokio::test]
async fn a_truncation_that_gives_up_hides_no_commit_from_the_next_capture() {
    let mut cell = Contended::new();
    let hooks = CheckpointHooks {
        unlocked: cell.hook(
            "UPDATE counter SET value = 2; PRAGMA wal_checkpoint;
             UPDATE other SET value = 2; BEGIN IMMEDIATE",
        ),
        ..Default::default()
    };
    cell.gives_up(CheckpointMode::Truncate, hooks);
    assert!(cell.finish(2, 2).await, "only an image has both");

    // Without a restart, the WAL still has each commit.
    let mut cell = Contended::new();
    let hooks = CheckpointHooks {
        unlocked: cell.hook("UPDATE counter SET value = 2; PRAGMA wal_checkpoint; BEGIN IMMEDIATE"),
        ..Default::default()
    };
    cell.gives_up(CheckpointMode::Truncate, hooks);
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
        cell.gives_up(CheckpointMode::Truncate, hooks);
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

/// Commits can follow the barrier of a passive checkpoint at once. The read lock
/// is back by then and keeps other checkpoints away from them. So the restarted
/// WAL has them all, even if they overwrite the frames that the last capture read
/// or if that capture found a single frame.
#[tokio::test]
async fn a_checkpoint_hands_its_wal_over_to_the_read_lock_without_a_gap() {
    for (earlier_checkpoints, commits) in [(0, 1), (0, 99), (1, 1)] {
        let mut cell = Contended::new();
        for _ in 0..earlier_checkpoints {
            cell.db.checkpoint(CheckpointMode::Passive).unwrap();
        }
        let updates = "UPDATE other SET value = value + 1;".repeat(commits);
        let hooks = CheckpointHooks {
            locked: cell.hook(format!(
                "UPDATE counter SET value = 2; PRAGMA wal_checkpoint; {updates}"
            )),
            ..Default::default()
        };
        internal::checkpoint_with_hooks(&mut cell.db, CheckpointMode::Passive, hooks).unwrap();
        let timing = cell.db.last_sync_timing();
        assert_eq!((timing.checkpoint_restarts, timing.snapshot), (1, false));
        let last = 1 + commits as i64;
        assert!(!cell.finish(2, last).await, "nothing calls for an image");
    }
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
