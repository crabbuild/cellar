// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
use super::*;

#[test]
fn inline_fleet_capture_reserves_exact_bytes_and_never_bridges_a_gap() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let db = cellule_ltx::Db::open(directory.path().join("test.sqlite"))?;
    let cut = || {
        Some(cellule_ltx::db::CapturedLtx {
            txid: TXID(42),
            bytes: vec![1, 2, 3].into_boxed_slice(),
        })
    };
    assert_eq!(
        fleet_cut(&db, TXID(42), cut(), |size| size == 3)?,
        Some(vec![1, 2, 3])
    );
    assert_eq!(fleet_cut(&db, TXID(42), cut(), |_| false)?, None);
    assert!(fleet_cut(&db, TXID(41), cut(), |_| true).is_err());
    assert!(fleet_cut(&db, TXID(42), None, |_| true).is_err());
    Ok(())
}

#[test]
fn capture_saturation_skips_oversized_rows_and_rotates_hot_cells() {
    let mut budget = CaptureBudget::default();
    assert!(matches!(
        budget.reserve(10, 8 << 20),
        CaptureResult::Oversized
    ));
    assert!(matches!(
        budget.reserve(10, u64::MAX),
        CaptureResult::Oversized
    ));
    for _ in 0..4096 {
        assert!(matches!(budget.reserve(1, 1), CaptureResult::Reserved));
    }
    assert!(matches!(budget.reserve(1, 1), CaptureResult::Full));
    let mut turn = 0;
    for first in 0..8 {
        let mut page = [0, 1, 2, 3, 4, 5, 6, 7];
        rotate_page(&mut page, &mut turn, false);
        assert_eq!(page[0], first);
        let mut budget = CaptureBudget::default();
        assert!(matches!(
            budget.reserve(1, (8 << 20) - 51),
            CaptureResult::Reserved
        ));
        assert!(matches!(budget.reserve(1, 1), CaptureResult::Full));
        assert_eq!(budget.bytes + 16, 8 << 20);
    }
}

#[test]
fn ordered_empty_requires_the_same_live_prefix_and_grant() {
    use cellule_logic::exposure::{Ledger, Limits, Row};
    let mut ledger = Ledger::new(Limits {
        rows: 2,
        bytes: 100,
        age_ms: 10,
    })
    .unwrap();
    let grant = (7, ledger.grant(0).unwrap());
    assert!(ledger.reserve(
        Row {
            log_epoch: 7,
            cell: "a".into(),
            cell_epoch: 4,
            txid: 11
        },
        1,
        0,
        0
    ));
    let prior = Some((grant, 11));
    assert!(settlement_allowed(
        4,
        0,
        grant,
        ledger.grant(9).map(|g| (7, g))
    ));
    assert!(!peer_prefix_allowed(true, grant, false, None, 11));
    assert!(peer_prefix_allowed(true, grant, true, None, 11));
    assert!(peer_prefix_allowed(true, grant, false, prior, 11));
    assert!(!peer_prefix_allowed(true, grant, false, prior, 12));
    assert!(!peer_prefix_allowed(true, (8, grant.1), false, prior, 11));
    assert!(!peer_prefix_allowed(
        ledger.grant(10).is_some(),
        grant,
        true,
        prior,
        11
    ));
    assert!(!settlement_allowed(
        4,
        0,
        grant,
        ledger.grant(10).map(|g| (7, g))
    ));
    assert!(!settlement_allowed(4, 4, grant, Some(grant)));
    assert!(!settlement_allowed(4, 0, grant, Some((8, grant.1))));
    ledger.refresh(11, |_| 11);
    let next = (7, ledger.grant(11).unwrap());
    assert!(!peer_prefix_allowed(true, next, false, prior, 11));
}

#[tokio::test]
async fn bundle_only_handoff_materializes_a_visible_prefix_and_still_refuses_loss(
) -> anyhow::Result<()> {
    let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let dir = tempfile::tempdir()?;
            let objects = Arc::new(object_store::memory::InMemory::new());
            let backend = LtxRepl::start(
                dir.path(),
                ReplicaStorage::new(objects.clone(), Default::default())?,
                ReplicationOptions {
                    sync_concurrency: 1,
                    compaction: None,
                    ..Default::default()
                },
            )?;
            let cell = "Account:bundle";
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
            let through = backend
                .ltx_host
                .run_blocking(move || -> anyhow::Result<u64> {
                    let writer = rusqlite::Connection::open(active.path)?;
                    writer.execute_batch("CREATE TABLE data(n); INSERT INTO data VALUES (41)")?;
                    let mut replica = staged.replica.lock().unwrap();
                    let db = managed_db_mut(&mut replica).unwrap();
                    db.capture()?;
                    Ok(db.pos()?.txid.0)
                })
                .await??;
            assert!(through > 0);
            assert!(!backend.epoch_replicated(cell, 1).await);
            assert_eq!(backend.options().direct_concurrency(), 1);
            // Settle the requested ticket exactly as bundle_loop does, before
            // yielding to the background direct uploader on this single worker.
            let gate = backend.handoff_gate(cell, 1, true);
            tokio::pin!(gate);
            assert!(futures_util::poll!(&mut gate).is_pending());
            handle.durable_txid.store(through, Ordering::SeqCst);
            handle
                .synced_seq
                .store(handle.req_seq.load(Ordering::SeqCst), Ordering::SeqCst);
            handle.ready.notify_waiters();
            assert_eq!(handle.percell_txid.load(Ordering::SeqCst), 0);
            gate.await?;
            assert!(handle.percell_txid.load(Ordering::SeqCst) >= through);
            assert!(backend.epoch_replicated(cell, 1).await);
            // A once-visible prefix that disappeared is a different case.
            // Neither the old ticket nor a direct sync with no new rows suffices.
            use futures_util::TryStreamExt;
            let files: Vec<_> = objects.list(None).try_collect().await?;
            for file in files {
                objects.delete(&file.location).await?;
            }
            assert!(!backend.epoch_replicated(cell, 1).await);
            assert!(backend.handoff_gate(cell, 1, true).await.is_err());
            backend.close_in_place(cell, 1).await?;
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn a_cell_that_a_cut_reported_gets_its_checkpoint() -> anyhow::Result<()> {
    let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let dir = tempfile::tempdir()?;
            let backend = LtxRepl::start(
                dir.path(),
                ReplicaStorage::new(
                    Arc::new(object_store::memory::InMemory::new()),
                    Default::default(),
                )?,
                ReplicationOptions::default(),
            )?;
            let cell = "Account:reported";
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
            // Without its place in the map, no other loop visits this cell.
            let key = (cell.to_owned(), 1);
            let handle = backend.cells.lock().unwrap().remove(&key).unwrap();
            let pages = {
                let mut replica = handle.replica.lock().unwrap();
                managed_db_mut(&mut replica).unwrap().min_checkpoint_page_n
            };
            let path = active.path.clone();
            backend
                .ltx_host
                .run_blocking(move || {
                    let writer = rusqlite::Connection::open(path)?;
                    writer.execute_batch("CREATE TABLE data(n)")?;
                    writer.execute("INSERT INTO data VALUES (zeroblob(?1))", [pages * 4096])
                })
                .await??;
            let runs = |handle: &CellHandle| {
                let mut replica = handle.replica.lock().unwrap();
                let db = managed_db_mut(&mut replica).unwrap();
                db.last_sync_timing().checkpoint_runs
            };
            {
                let mut replica = handle.replica.lock().unwrap();
                let db = managed_db_mut(&mut replica).unwrap();
                let (_, _, is_due) = db.capture_before_checkpoint(0)?;
                assert!(is_due);
            }
            assert_eq!(runs(&handle), 0);

            let (checkpoints, due) = mpsc::channel(1);
            let stop = StopToken::new();
            let visit = async {
                checkpoints.send(handle.clone()).await?;
                while runs(&handle) == 0 {
                    asyncrt::sleep(Duration::from_millis(1)).await;
                }
                stop.request_stop();
                anyhow::Ok(())
            };
            let visits = maintenance_loop(Arc::default(), due, stop.clone());
            let (visited, ()) = asyncrt::timeout(Duration::from_secs(30), async {
                futures_util::future::join(visit, visits).await
            })
            .await
            .map_err(|_| anyhow!("no checkpoint followed the report"))?;
            visited
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn saturation_keeps_small_uploads_live_and_preserves_cancelled_cuts() -> anyhow::Result<()> {
    use crate::ltx_replication::Replication;
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    let directory = tempfile::tempdir()?;
    let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let store = Arc::new(ThrottledStore::new(
        object_store::memory::InMemory::new(),
        ThrottleConfig::default(),
    ));
    let replica = domain
        .run(async {
            Replication::start(
                directory.path(),
                ReplicaStorage::new(store.clone(), Default::default())?,
                crate::replication_options::ReplicationOptions {
                    sync_concurrency: 3,
                    compaction: None,
                    flush_interval: Duration::ZERO,
                    ..Default::default()
                },
            )
        })
        .await??;
    let ltx = replica.ltx();
    let result = domain
        .run(async {
            let cells = ["Account:large1", "Account:large2", "Account:small"];
            for cell in cells {
                let active = ltx
                    .activate(ActivationOptions {
                        cell,
                        epoch: 1,
                        fresh: true,
                        took_over: false,
                        resume_local: false,
                        prior: None,
                    })
                    .await?;
                let writer = rusqlite::Connection::open(active.path)?;
                writer.execute_batch("CREATE TABLE data(payload BLOB)")?;
                writer.execute(
                    "INSERT INTO data VALUES (randomblob(?1))",
                    [if cell == cells[2] { 128 } else { 9 << 20 }],
                )?;
            }
            store.config_mut(|cfg| cfg.wait_put_per_call = Duration::from_secs(120));
            let wait = |cell| ltx.sync_wait(cell, 1, Duration::from_secs(90));
            let mut held = Box::pin(futures_util::future::join(wait(cells[0]), wait(cells[1])));
            asyncrt::timeout(Duration::from_secs(60), async {
                loop {
                    let tick = Box::pin(asyncrt::sleep(Duration::from_millis(10)));
                    if let futures_util::future::Either::Right(_) =
                        futures_util::future::select(tick, &mut held).await
                    {
                        anyhow::bail!("stalled multipart requests unexpectedly completed")
                    }
                    if ltx.direct.streams.sample()["jobs"] == 2 {
                        break;
                    }
                }
                anyhow::Ok(())
            })
            .await
            .map_err(|_| anyhow!("multipart slots did not fill"))??;
            assert!(ltx.direct.streams.reserve(1).is_none());
            store.config_mut(|cfg| cfg.wait_put_per_call = Duration::ZERO);
            assert!(matches!(wait(cells[2]).await, SyncWait::Durable));
            assert_eq!(ltx.direct.windows.sample()["peak_jobs"], 3);
            drop(held);
            for cell in &cells[..2] {
                let handle = ltx.cells.lock().unwrap()[&(cell.to_string(), 1)].clone();
                assert_eq!(handle.percell_txid.load(Ordering::Acquire), 0);
                assert!(matches!(wait(cell).await, SyncWait::Durable));
                let snapshot = replica
                    .restore_snapshot(cell)
                    .await?
                    .ok_or_else(|| anyhow!("missing snapshot"))?;
                let db = rusqlite::Connection::open(snapshot.path())?;
                assert_eq!(
                    db.query_row("SELECT length(payload) FROM data", [], |row| row
                        .get::<_, i64>(0))?,
                    9 << 20
                );
            }
            for cell in cells {
                ltx.close_in_place(cell, 1).await?;
            }
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result?;
    for pool in [&ltx.direct.streams, &ltx.direct.windows] {
        let sample = pool.sample();
        assert_eq!(sample["jobs"], 0);
        assert_eq!(sample["bytes"], 0);
        assert_eq!(sample["peak"], sample["limit"]);
    }
    Ok(())
}

#[tokio::test]
async fn reordered_replies_and_empty_rounds_cannot_cross_a_failed_head() -> anyhow::Result<()> {
    use futures_util::{FutureExt, StreamExt};
    let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    domain
        .run(async {
            let round = |completion| ShipRound {
                completed_us: asyncrt::mono_us(),
                latency: Default::default(),
                completion,
                credits: vec![],
                permission: None,
                appended: Default::default(),
                #[cfg(all(test, cellule_internal_tests))]
                observer_rounds: vec![],
                covered_seq: 0,
                entries: 0,
                bytes: 0,
                capture_us: 0,
                sync_ms: 0,
                lock_ms: 0,
                gap_ms: 0,
                submitted_us: asyncrt::mono_us(),
                read_us: 0,
                pool_wait_us: 0,
                sync_timing: Default::default(),
                snap_reasons: [0; 9],
                read_kinds: [0; 4],
                read_bytes: 0,
                probe_us: 0,
            };
            let cells = Arc::default();
            for success in [false, true] {
                let mut ledger = cellule_logic::log_tier::ShipLedger::default();
                ledger.observe_epoch(1);
                let mut queue = ShipQueue::new();
                let mut rounds = Rounds::default();
                let (tx, rx) = tokio::sync::oneshot::channel();
                queue.push_back(Box::pin(async move {
                    round(ShipRoundCompletion::Append(ShipCompletion::unreserved(
                        rx.await.unwrap(),
                    )))
                }));
                queue.push_back(Box::pin(std::future::ready(round(
                    ShipRoundCompletion::OrderedEmpty,
                ))));
                queue.push_back(Box::pin(std::future::ready(round(
                    ShipRoundCompletion::Append(ShipCompletion::unreserved(Some(2))),
                ))));
                assert!(queue.next().now_or_never().is_none());
                tx.send(success.then_some(1)).unwrap();
                let head = queue.next().await.unwrap();
                apply_ordered(&mut ledger, &mut queue, &cells, &mut rounds, head);
                assert_eq!(queue.len(), if success { 2 } else { 0 });
                if success {
                    let empty = queue.next().await.unwrap();
                    apply_ordered(&mut ledger, &mut queue, &cells, &mut rounds, empty);
                    ledger.advance(|_| true);
                    assert_eq!(ledger.covered_seq(), 1);
                    let last = queue.next().await.unwrap();
                    apply_ordered(&mut ledger, &mut queue, &cells, &mut rounds, last);
                }
                ledger.advance(|_| true);
                assert_eq!(ledger.covered_seq(), if success { 2 } else { 0 });
                ledger.observe_epoch(2);
                assert_eq!(ledger.covered_seq(), 0);
            }
        })
        .await?;
    domain.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn preserving_scan_checks_all_chunks_and_refuses_an_incomplete_inventory(
) -> anyhow::Result<()> {
    let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let dir = tempfile::tempdir()?;
            let backend = Arc::new(LtxRepl::start(
                dir.path(),
                ReplicaStorage::new(
                    Arc::new(object_store::memory::InMemory::new()),
                    Default::default(),
                )?,
                ReplicationOptions::default(),
            )?);
            let host = backend.ltx_host.clone();
            let root = dir.path().to_path_buf();
            asyncrt::try_blocking(move || -> anyhow::Result<()> {
                for i in 0..260 {
                    let epoch = root.join(format!("Account:{i}/ltx/e1"));
                    host.create_dir_all(&epoch)?;
                    let name = if i == 0 || i == 259 {
                        "db.sqlite"
                    } else {
                        "db.evicted"
                    };
                    host.write(&epoch.join(name), b"fixture")?;
                }
                Ok(())
            })?
            .await??;
            let keep = BTreeSet::from([("Account:0".to_owned(), 1)]);
            let missing = BTreeSet::from([("Account:1".to_owned(), 1)]);
            assert!(backend.prepare_reload_inventory(missing).await.is_err());
            assert_eq!(backend.prepare_reload_inventory(keep.clone()).await?, 1);
            assert_eq!(backend.prepare_reload_inventory(keep.clone()).await?, 0);
            let bad = backend.db_path("Account:1", 1);
            let host = backend.ltx_host.clone();
            asyncrt::try_blocking(move || -> anyhow::Result<()> {
                assert!(host.metadata(&bad.with_extension("evicted"))?.is_file);
                host.create_dir_all(&bad)?;
                Ok(())
            })?
            .await??;
            assert!(backend.prepare_reload_inventory(keep).await.is_err());
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}
