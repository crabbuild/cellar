// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
use super::*;

#[tokio::test]
async fn only_partial_followups_wait_and_never_advance_proof() -> anyhow::Result<()> {
    hydration_tests::in_domain(async {
        let stop = StopToken::new();
        let synced = AtomicU64::new(10);
        let requested = AtomicU64::new(10);
        let full = Notify::new();
        let collect = || collect_followup(&requested, &synced, &full, &stop);

        for pending in [0, DIRECT_GROUP, DIRECT_GROUP + 1] {
            requested.store(10 + pending, Ordering::SeqCst);
            assert!(futures_util::poll!(Box::pin(collect())).is_ready());
        }
        requested.store(11, Ordering::SeqCst);
        let mut partial = Box::pin(collect());
        assert!(futures_util::poll!(&mut partial).is_pending());
        requested.store(10 + DIRECT_GROUP, Ordering::SeqCst);
        full.notify_waiters();
        assert!(futures_util::poll!(&mut partial).is_ready());

        requested.store(11 + DIRECT_GROUP, Ordering::SeqCst);
        synced.store(10 + DIRECT_GROUP, Ordering::SeqCst);
        hydration_tests::within_limit("partial group deadline", collect()).await;
        let mut waiting = Box::pin(collect());
        assert!(futures_util::poll!(&mut waiting).is_pending());
        stop.request_stop();
        assert!(futures_util::poll!(&mut waiting).is_ready());
        assert_eq!(synced.load(Ordering::SeqCst), 10 + DIRECT_GROUP);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn direct_upload_replays_a_staged_prefix_before_the_new_cut() -> anyhow::Result<()> {
    let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let directory = tempfile::tempdir()?;
            let storage = ReplicaStorage::new(
                Arc::new(object_store::memory::InMemory::new()),
                Default::default(),
            )?;
            let backend = LtxRepl::start(
                directory.path(),
                storage,
                ReplicationOptions {
                    compaction: None,
                    ..Default::default()
                },
            )?;
            let cell = "Counter:staged-prefix";
            let active = backend
                .activate(ActivationOptions {
                    cell,
                    epoch: 1,
                    fresh: true,
                    took_over: false,
                    resume_local: false,
                    prior: None,
                })
                .await?;
            let handle = backend.cells.lock().unwrap()[&(cell.to_owned(), 1)].clone();
            let staged = handle.clone();
            let host = backend.ltx_host.clone();
            let first = host
                .run_blocking(move || -> anyhow::Result<u64> {
                    let writer = rusqlite::Connection::open(active.path)?;
                    writer.execute_batch("CREATE TABLE t(n); INSERT INTO t VALUES (41)")?;
                    // Model a successful capture followed by an interrupted PUT.
                    let mut replica = staged.replica.lock().unwrap();
                    let db = managed_db_mut(&mut replica).unwrap();
                    db.capture()?;
                    let through = db.pos()?.txid.0;
                    writer.execute("UPDATE t SET n = n + 1", [])?;
                    Ok(through)
                })
                .await??;
            assert!(first > 0);
            assert_eq!(handle.percell_txid.load(Ordering::SeqCst), 0);
            assert!(matches!(
                backend.sync_wait(cell, 1, Duration::from_secs(5)).await,
                SyncWait::Durable
            ));
            let through = handle.percell_txid.load(Ordering::SeqCst);
            assert!(through > first);
            assert_eq!(backend.contiguous_covered_txid(cell, 1).await?, through);
            backend.release(cell, 1).await?;
            let snapshot = backend
                .restore_snapshot(cell)
                .await?
                .expect("uploaded prefix");
            let value = host
                .run_blocking(move || -> anyhow::Result<i64> {
                    let db = rusqlite::Connection::open(snapshot.path())?;
                    Ok(db.query_row("SELECT n FROM t", [], |row| row.get(0))?)
                })
                .await??;
            assert_eq!(value, 42);
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}
