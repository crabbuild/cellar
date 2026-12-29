// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::sdk::ExecutionDomain;
use anyhow::{ensure, Result};

// Hold admission until every caller has entered the blocking pool and
// joined the same group. No sleeping or reliance on the scheduler's order.
async fn group(
    store: &LocalStore,
    inputs: &[(&'static str, &'static [u8])],
) -> Result<Vec<object_store::Result<PutResult>>> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let jobs = (|| {
        let _held = store.writer.lock();
        let mut jobs = Vec::new();
        for (index, &(key, body)) in inputs.iter().enumerate() {
            let worker = store.clone();
            jobs.push(domain.blocking(move || {
                worker.put_sync(key.into(), Bytes::from_static(body), PutMode::Create.into())
            })?);
            let mut batch = store.puts.gathering.lock();
            store.puts.joined.wait_while_for(
                &mut batch,
                |value| value.as_ref().map(Vec::len) != Some(index),
                Duration::from_secs(5),
            );
            ensure!(
                batch.as_ref().map(Vec::len) == Some(index),
                "PUT {index} did not join"
            );
        }
        Ok::<_, anyhow::Error>(jobs)
    })();
    let mut results = Vec::new();
    let outcome = async {
        for job in jobs? {
            results.push(job.await?);
        }
        Ok::<_, anyhow::Error>(results)
    }
    .await;
    domain.shutdown().await;
    outcome
}

#[tokio::test]
async fn group_checks_creates_in_order_and_reopens_with_distinct_etags() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("store.db");
    let store = LocalStore::open(&path)?;
    let mut results = group(
        &store,
        &[("one", b"first"), ("one", b"conflict"), ("two", b"next")],
    )
    .await?
    .into_iter();
    let first = results.next().unwrap()?;
    assert!(matches!(
        results.next().unwrap(),
        Err(Error::AlreadyExists { .. })
    ));
    let second = results.next().unwrap()?;
    assert_ne!(first.e_tag, second.e_tag);
    drop(store);
    let store = LocalStore::open(path)?;
    assert_eq!(store.read("one")?.body, b"first");
    assert_eq!(store.read("two")?.body, b"next");
    Ok(())
}

#[tokio::test]
async fn group_sqlite_failure_rolls_back_every_put_and_unblocks_all_callers() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let store = LocalStore::open(directory.path().join("store.db"))?;
    store.connect()?.execute_batch(
        "CREATE TRIGGER refuse BEFORE INSERT ON __sys_local_objects
         WHEN NEW.key = 'refuse' BEGIN SELECT RAISE(ABORT, 'injected'); END;",
    )?;
    let results = group(
        &store,
        &[
            ("one", b"first"),
            ("two", b"second"),
            ("refuse", b"third"),
            ("last", b"last"),
        ],
    )
    .await?;
    assert!(results.iter().all(Result::is_err));
    assert!(store.metadata("")?.is_empty());
    let retry = store.put_sync("one".into(), Bytes::new(), PutMode::Create.into())?;
    assert_eq!(retry.e_tag.as_deref(), Some("1"));
    Ok(())
}

#[test]
fn reuse_a_warm_connection_but_never_an_open_transaction() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let store = LocalStore::open(directory.path().join("store.db"))?;
    store.put_sync("old".into(), Bytes::new(), PutOptions::default())?;
    let connection = store.put_connection()?;
    connection.execute_batch("CREATE TEMP TABLE warm(value INTEGER)")?;
    store.recycle_connection(connection);
    store.put_sync("new".into(), Bytes::new(), PutOptions::default())?;
    let connection = store.put_connection()?;
    assert_eq!(
        connection.query_row("PRAGMA synchronous", [], |r| r.get::<_, i64>(0))?,
        2
    );
    connection.execute_batch("INSERT INTO warm VALUES (1); BEGIN IMMEDIATE")?;
    store.recycle_connection(connection);
    assert!(store.puts.idle.lock().is_none());
    Ok(())
}
