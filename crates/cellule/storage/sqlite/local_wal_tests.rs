// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::{due, passive, Backfill, Connection};
use crate::{asyncrt::ExecutionDomain, storage};
use std::sync::{Arc, Mutex};

fn writer(path: &str) -> rusqlite::Result<Connection> {
    let connection = Connection::open(path)?;
    connection.execute_batch(
        "PRAGMA page_size=4096; PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;
         CREATE TABLE chunks(data BLOB);",
    )?;
    assert!(!due(&connection));
    Ok(connection)
}

const WRITE: &str = "INSERT INTO chunks VALUES(zeroblob(2700000))";

#[tokio::test]
async fn local_writer_backfills_and_keeps_sqlite_fallback() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("cell.sqlite");
    let path = path.to_str().unwrap();
    let db = writer(path)?;
    db.execute_batch(WRITE)?;
    assert!(due(&db));
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let mut work = Backfill::default();
    let worker = domain
        .run(async { work.request(&db) })
        .await?
        .expect("accepted backfill");
    worker.await?;
    domain.shutdown().await;
    assert!(!due(&db));
    assert_eq!(
        db.query_row("PRAGMA wal_autocheckpoint", [], |r| r.get::<_, i32>(0))?,
        1000
    );
    assert_eq!(
        db.query_row("PRAGMA synchronous", [], |r| r.get::<_, i32>(0))?,
        1
    );
    drop(db);
    assert_eq!(
        Connection::open(path)?.query_row("SELECT length(data) FROM chunks", [], |r| r
            .get::<_, i64>(0))?,
        2700000
    );
    Ok(())
}

#[test]
fn partially_copied_log_still_approaches_the_writer_threshold() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("cell.sqlite");
    let path = path.to_str().unwrap();
    let db = writer(path)?;
    db.execute_batch(WRITE)?;
    let reader = Connection::open(path)?;
    reader.execute_batch("BEGIN; SELECT count(*) FROM chunks;")?;
    db.execute_batch("INSERT INTO chunks VALUES(zeroblob(320000))")?;

    // The reader lets SQLite copy the first large write but pins the
    // start of the log. A small tail can still push the writer over 1000.
    let (frames, copied) = db.query_row("PRAGMA main.wal_checkpoint(PASSIVE)", [], |r| {
        Ok((r.get::<_, i32>(1)?, r.get::<_, i32>(2)?))
    })?;
    assert!((super::START..1000).contains(&frames));
    assert!(copied >= super::START);
    assert!((1..super::START).contains(&(frames - copied)));
    assert!(due(&db));
    assert_eq!(
        reader.query_row("SELECT count(*) FROM chunks", [], |r| r.get::<_, i32>(0))?,
        1
    );
    reader.execute_batch("COMMIT")?;
    assert!(due(&db));
    passive(path)?;
    assert!(!due(&db));
    db.execute_batch("INSERT INTO chunks VALUES(zeroblob(4096))")?;
    assert!(!due(&db));
    Ok(())
}

#[test]
fn reader_and_open_transaction_are_never_forced() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("cell.sqlite");
    let path = path.to_str().unwrap();
    let db = writer(path)?;
    let reader = Connection::open(path)?;
    reader.execute_batch("BEGIN; SELECT * FROM chunks;")?;
    db.execute_batch(WRITE)?;
    assert!(due(&db));
    passive(path)?;
    assert!(due(&db));
    assert_eq!(
        reader.query_row("SELECT count(*) FROM chunks", [], |r| r.get::<_, i64>(0))?,
        0
    );
    reader.execute_batch("COMMIT")?;
    db.execute_batch("BEGIN IMMEDIATE")?;
    assert!(!due(&db));
    db.execute_batch("ROLLBACK")?;
    assert!(due(&db));
    passive(path)?;
    assert!(!due(&db));
    Ok(())
}

#[test]
fn eviction_fences_queued_workers_and_replication_has_no_worker() -> anyhow::Result<()> {
    let cells = storage::Cells::default();
    let _installed = cells.install();
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("cell.sqlite");
    let path = path.to_str().unwrap();
    let active = Arc::new(Mutex::new(true));
    storage::open("local", path)?;
    storage::dbs(|cells| {
        let mut cells = cells.borrow_mut();
        let cell = cells.get_mut("local").unwrap();
        cell.local_wal.as_mut().unwrap().running = Arc::downgrade(&active);
    });
    storage::close("local");
    assert!(!*active.lock().unwrap());
    storage::open_at_epoch("replica", path, 2, false, true, None, false)?;
    storage::dbs(|cells| assert!(cells.borrow()["replica"].local_wal.is_none()));
    storage::close("replica");
    Ok(())
}
