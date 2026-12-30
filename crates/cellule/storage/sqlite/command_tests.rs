// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;

#[test]
fn a_lent_connection_only_reads_and_returns_under_the_command_policy() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut database = CommandDatabase::open(&root.path().join("lent.sqlite"), None, 16 << 20)?;
    let inputs = CommandInputs {
        now_unix_millis: 1000,
        random: [1; 32],
    };

    const CLOCK: &str = "SELECT unixepoch('now')";

    let value = |row: &rusqlite::Row<'_>| row.get::<_, i64>(0);
    database.transaction(inputs, |tx| {
        tx.execute_batch("CREATE TABLE items(value INTEGER); INSERT INTO items VALUES(7)")
    })?;

    let query = database.lend_query().context("quiescent writer")?;
    // No command or second query can start until this one returns it.
    assert!(database.lend_query().is_none());
    assert!(database.begin(inputs, 0).is_err());
    assert_eq!(query.query_row("SELECT value FROM items", [], value)?, 7);
    // A query may read the clock. A command must take time from its inputs.
    query.query_row(CLOCK, [], value)?;
    for write in [
        "INSERT INTO items VALUES(8)",
        "CREATE TEMP TABLE scratch(value)",
        "PRAGMA user_version=3",
        "BEGIN IMMEDIATE",
    ] {
        let refused = super::super::as_user_sql(|| query.connection().execute_batch(write));
        assert!(refused.is_err(), "{write}");
    }
    database.restore_query(query)?;

    database.transaction(inputs, |tx| {
        assert!(tx.query_row(CLOCK, [], value).is_err());
        assert_eq!(tx.execute("INSERT INTO items VALUES(?1)", [8])?, 1);
        Ok(())
    })?;
    let query = database.lend_query().context("returned writer")?;
    assert_eq!(
        query.query_row("SELECT sum(value) FROM items", [], value)?,
        15
    );
    // A query that keeps the connection leaves a database no command can use.
    drop(query);
    assert!(database.quiescent().is_none());
    assert!(database.begin(inputs, 0).is_err());
    Ok(())
}

#[test]
fn an_open_read_cursor_still_shows_the_last_commit() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("cursor.sqlite");
    let mut database = CommandDatabase::open(&path, None, 16 << 20)?;
    let inputs = CommandInputs {
        now_unix_millis: 1000,
        random: [1; 32],
    };
    database.transaction(inputs, |tx| {
        tx.execute_batch("CREATE TABLE items(value INTEGER); INSERT INTO items VALUES(1),(2)")
    })?;

    // Leave a statement on its first row, as a suspended handler's cursor does.
    let mut cursor = std::ptr::null_mut();
    // SAFETY: the connection outlives this statement, which is finalized below.
    let stepped = unsafe {
        let sql = c"SELECT value FROM items ORDER BY rowid";
        let handle = database.framework().handle();
        ffi::sqlite3_prepare_v2(handle, sql.as_ptr(), -1, &mut cursor, std::ptr::null_mut());
        ffi::sqlite3_step(cursor)
    };
    assert_eq!(stepped, ffi::SQLITE_ROW);

    let total = |connection: &rusqlite::Connection| {
        connection.query_row("SELECT sum(value) FROM items", [], |row| {
            row.get::<_, i64>(0)
        })
    };
    for (added, expected) in [(4, 7), (8, 15)] {
        database.transaction(inputs, |tx| {
            tx.execute("INSERT INTO items VALUES(?1)", [added])
        })?;
        // A lent query needs its own snapshots, so the open cursor refuses it.
        assert!(database.quiescent().is_none() && database.lend_query().is_none());
        let committed = database.committed().context("last commit")?;
        assert_eq!(total(committed)?, expected);
        // Any other connection sees the same commit.
        assert_eq!(total(&rusqlite::Connection::open(&path)?)?, expected);
    }

    // An open write transaction has changes that no capture holds.
    let control =
        |sql| super::super::as_storage_transaction(|| database.framework().execute_batch(sql));
    control("BEGIN IMMEDIATE")?;
    assert!(database.committed().is_none());
    control("ROLLBACK")?;

    // SAFETY: the statement came from this connection and is used no further.
    unsafe { ffi::sqlite3_finalize(cursor) };
    assert!(database.quiescent().is_some());
    Ok(())
}

#[test]
fn binding_completion_preserves_only_an_already_clean_read_watermark() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut database = super::super::CommandDatabase::open(
        &root.path().join("completion.sqlite"),
        None,
        16 << 20,
    )?;
    let inputs = super::super::CommandInputs {
        now_unix_millis: 1000,
        random: [1; 32],
    };
    database.transaction(inputs, |tx| {
        tx.storage()?.system_sql(
            "CREATE TABLE __sys_completion_test(value INTEGER NOT NULL)",
            &[],
        )?;
        tx.storage()?
            .system_sql("INSERT INTO __sys_completion_test VALUES(0)", &[])?;
        tx.storage()?.put_json("value", &serde_json::json!(0))
    })?;
    for (quorum, dirty, failed) in [
        (true, false, false),
        (true, true, false),
        (false, false, false),
        (true, false, true),
    ] {
        let active = database.begin(inputs, 1)?;
        let storage = active.turn(|tx| tx.storage())?;
        // This unit tests the marker guard, not quorum or archive authority;
        // the public RF3 regression owns those proofs and final receipts.
        active.mark_quorum_read_base(quorum);
        if quorum {
            // This unit supplies the owner's watermark; public RF3 cases own
            // the actual checkpoint/receipt proof, including a fresh invocation.
            active.mark_checkpoint_proven();
        }
        if dirty {
            active.turn(|_| storage.put_json("value", &serde_json::json!(1)))?;
        }
        active.turn(|_| {
            let result = with_binding_completion(|connection| {
                super::super::as_framework_sql(|| {
                    connection.execute("UPDATE __sys_completion_test SET value=value+1", [])
                })?;
                if failed {
                    anyhow::bail!("completion did not succeed");
                }
                Ok(())
            })
            .ok_or_else(|| anyhow::anyhow!("active command"))?;
            assert_eq!(result.is_err(), failed);
            let connection = active.frame.connection()?;
            assert_eq!(
                active.frame.quorum_read_base.get() == Some(command_marker(&connection)?),
                quorum && !dirty && !failed
            );
            if quorum && !dirty && !failed {
                // The read-only exemption cannot authorize an external effect
                // with unproven receipt/lane bookkeeping in the private image.
                let gate = confirm_checkpoint_work(&storage.raft_command_authority()?);
                let checkpoint = active
                    .take_checkpoint()
                    .context("provider effect reused only the read watermark")?;
                drop(gate);
                drop(checkpoint);
            }
            Ok(())
        })?;
        if quorum && !dirty && !failed {
            active.turn(|_| {
                storage.sql("CREATE TABLE after_completion(value INTEGER)", &[])?;
                assert_ne!(
                    active.frame.quorum_read_base.get(),
                    Some(command_marker(&*active.frame.connection()?)?)
                );
                storage.put_json("value", &serde_json::json!(2))?;
                assert_ne!(
                    active.frame.quorum_read_base.get(),
                    Some(command_marker(&*active.frame.connection()?)?)
                );
                Ok(())
            })?;
        }
        database.settle(active, Ok(()))?;
    }
    Ok(())
}

/// A pending task that counts its polls and records its drop.
struct Unreferenced {
    polls: Arc<std::sync::atomic::AtomicUsize>,
    dropped: Arc<std::sync::atomic::AtomicBool>,
}

impl std::future::Future for Unreferenced {
    type Output = Result<()>;

    fn poll(self: std::pin::Pin<&mut Self>, _: &mut TaskContext<'_>) -> Poll<Result<()>> {
        self.polls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Poll::Pending
    }
}

impl Drop for Unreferenced {
    fn drop(&mut self) {
        self.dropped
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

fn refused(result: Result<()>, failure: crate::application::consensus::CommandFailure) -> bool {
    result
        .err()
        .and_then(|error| error.downcast_ref().cloned())
        .is_some_and(|refusal: crate::application::consensus::CommandFailure| refusal == failure)
}

#[test]
fn unreferenced_work_runs_parked_never_extends_the_command_and_ends_with_its_root() -> Result<()> {
    use crate::application::consensus::CommandFailure;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    let root = tempfile::tempdir()?;
    let mut database =
        CommandDatabase::open(&root.path().join("unreferenced.sqlite"), None, 16 << 20)?;
    let inputs = CommandInputs {
        now_unix_millis: 1000,
        random: [3; 32],
    };
    database.transaction(inputs, |tx| tx.storage().map(drop))?;
    let active = database.begin(inputs, 2)?;
    let authority = active.turn(|tx| tx.storage()?.raft_command_authority())?;
    let polls = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicBool::new(false));
    let task = Unreferenced {
        polls: polls.clone(),
        dropped: dropped.clone(),
    };
    active.turn(|_| schedule_unreferenced(&authority, Box::pin(task)))?;
    let mut cx = TaskContext::from_waker(futures_util::task::noop_waker_ref());
    // Polled with the command's work, but it is not work: nothing is active.
    assert!(!active.poll_work(&mut cx)?);
    assert_eq!(polls.load(Ordering::SeqCst), 1);
    assert!(active.can_park()?, "an unreferenced task kept the writer");

    // Proven external I/O lets the writer park; the task still runs there.
    let (finish, finished) = tokio::sync::oneshot::channel::<()>();
    active.turn(|_| {
        schedule_dispatch_work(
            &authority,
            Box::pin(async move { finished.await.map_err(anyhow::Error::from) }),
            Arc::new(AtomicBool::new(true)),
            Arc::new(AtomicBool::new(true)),
            false,
        )
    })?;
    assert!(active.poll_work(&mut cx)?);
    database.park(&active)?;
    assert!(active.can_poll_parked_io());
    assert!(active.poll_parked_io(&mut cx)?);
    assert_eq!(polls.load(Ordering::SeqCst), 3);
    finish
        .send(())
        .map_err(|_| anyhow::anyhow!("external work closed"))?;
    // Once the I/O ends, the pending task does not keep the command active.
    assert!(!active.poll_parked_io(&mut cx)?);
    assert_eq!(polls.load(Ordering::SeqCst), 4);
    database.continue_checkpoint(&active)?;

    // The command's work bound also bounds pending unreferenced tasks.
    active.turn(|_| schedule_unreferenced(&authority, Box::pin(std::future::pending())))?;
    let overloaded = active.turn(|_| {
        Ok(schedule_unreferenced(
            &authority,
            Box::pin(std::future::pending()),
        ))
    })?;
    assert!(refused(overloaded, CommandFailure::Overloaded));

    // The root returned: its tasks drop, and none can start afterwards.
    active.close_unreferenced()?;
    assert!(dropped.load(Ordering::SeqCst));
    assert!(!active.poll_work(&mut cx)?);
    assert_eq!(polls.load(Ordering::SeqCst), 4);
    let closed = active.turn(|_| {
        Ok(schedule_unreferenced(
            &authority,
            Box::pin(async { Ok(()) }),
        ))
    })?;
    assert!(refused(closed, CommandFailure::UnsupportedCapability));
    database.settle(active, Ok(()))
}

#[test]
fn unreferenced_work_needs_an_asynchronous_command_and_its_failure_fails_it() -> Result<()> {
    use crate::application::consensus::CommandFailure;
    let root = tempfile::tempdir()?;
    let mut database = CommandDatabase::open(
        &root.path().join("unreferenced-fail.sqlite"),
        None,
        16 << 20,
    )?;
    let inputs = CommandInputs {
        now_unix_millis: 1000,
        random: [4; 32],
    };
    database.transaction(inputs, |tx| tx.storage().map(drop))?;
    // A synchronous command cannot own asynchronous work of any kind.
    let synchronous = database.begin(inputs, 0)?;
    let authority = synchronous.turn(|tx| tx.storage()?.raft_command_authority())?;
    let refusal = synchronous.turn(|_| {
        Ok(schedule_unreferenced(
            &authority,
            Box::pin(async { Ok(()) }),
        ))
    })?;
    assert!(refused(refusal, CommandFailure::UnsupportedCapability));
    database.settle(synchronous, Ok(()))?;

    let active = database.begin(inputs, 1)?;
    let authority = active.turn(|tx| tx.storage()?.raft_command_authority())?;
    active.turn(|_| {
        schedule_unreferenced(
            &authority,
            Box::pin(async { Err(anyhow::anyhow!("injected unreferenced failure")) }),
        )
    })?;
    let mut cx = TaskContext::from_waker(futures_util::task::noop_waker_ref());
    let failure = active
        .poll_work(&mut cx)
        .err()
        .ok_or_else(|| anyhow::anyhow!("a failed unreferenced task was ignored"))?;
    assert!(format!("{failure:#}").contains("injected unreferenced failure"));
    // The failed task was removed; cancelling the command drops the rest.
    assert!(!active.poll_work(&mut cx)?);
    active.cancel_work()?;
    database.abort(active)
}

#[test]
fn owned_resources_drop_when_their_command_ends_or_is_cancelled() -> Result<()> {
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Counted(std::sync::Arc<AtomicUsize>);

    impl Drop for Counted {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let root = tempfile::tempdir()?;
    let mut database = CommandDatabase::open(&root.path().join("owned.sqlite"), None, 16 << 20)?;
    let inputs = CommandInputs {
        now_unix_millis: 1000,
        random: [5; 32],
    };
    database.transaction(inputs, |tx| tx.storage().map(drop))?;
    let dropped = std::sync::Arc::new(AtomicUsize::new(0));

    // A committed command keeps its resources until it is settled.
    let committed = database.begin(inputs, 1)?;
    let authority = committed.turn(|tx| tx.storage()?.raft_command_authority())?;
    committed.turn(|_| own_resource(&authority, Box::new(Counted(dropped.clone()))))?;
    assert_eq!(dropped.load(Ordering::SeqCst), 0);
    database.settle(committed, Ok(()))?;
    assert_eq!(dropped.load(Ordering::SeqCst), 1);

    // Cancelling a command drops its resources before it is aborted.
    let cancelled = database.begin(inputs, 1)?;
    let authority = cancelled.turn(|tx| tx.storage()?.raft_command_authority())?;
    cancelled.turn(|_| own_resource(&authority, Box::new(Counted(dropped.clone()))))?;
    cancelled.cancel_work()?;
    assert_eq!(dropped.load(Ordering::SeqCst), 2);
    database.abort(cancelled)?;

    // Another command's storage authority cannot attach a resource here.
    let first = database.begin(inputs, 1)?;
    let stale = first.turn(|tx| tx.storage()?.raft_command_authority())?;
    database.abort(first)?;
    let second = database.begin(inputs, 1)?;
    assert!(second
        .turn(|_| own_resource(&stale, Box::new(Counted(dropped.clone()))))
        .is_err());
    database.abort(second)?;
    assert_eq!(dropped.load(Ordering::SeqCst), 3);
    Ok(())
}
