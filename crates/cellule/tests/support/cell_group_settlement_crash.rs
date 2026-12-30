// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Recovery of the durable append suffix across a lazy-root crash.
use super::*;
use cellule_logic::cell_group::CellImageCommitment;
use cellule_ltx::generation::ReadServices;
use raft::Storage as _;
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Serialize, Deserialize)]
struct Oracle {
    disk: String,
    selected: GroupManifest,
    catalog: Vec<(String, Vec<u8>)>,
    receipts: Vec<Receipt>,
    tail_index: u64,
}

#[derive(Serialize, Deserialize)]
struct Receipt {
    index: u64,
    term: u64,
    image: [u8; 32],
    body: Vec<u8>,
}

pub(crate) async fn run() -> Result<()> {
    for cut in [
        "directory-sync",
        "engine-before-sync",
        "engine-after-sync",
        "root-published",
    ] {
        let root = tempfile::tempdir()?;
        let result = async {
            crash_fixture::kill_at(root.path(), "root_settlement_crash_child", false, cut).await?;
            Box::pin(recover(root.path(), cut)).await
        }
        .await;
        if let Err(error) = result {
            return Err(error).with_context(|| {
                format!("same-group append at {cut} on {}", root.keep().display())
            });
        }
    }
    Ok(())
}

pub(crate) async fn child() -> Result<()> {
    let (root, rooted, cut) = crash_fixture::parameters()?;
    anyhow::ensure!(!rooted);
    let disk = tempfile::tempdir_in(&root)?;
    let page_fault = Faults::new(disk.path().join("node-2/pages"), None);
    let fs = Arc::new(FaultFileSystem {
        faults: page_fault.clone(),
    });
    let cluster = Cluster::with_storage(RaftRuntimeOptions::default(), disk, fs.clone()).await?;
    let mut fixture = RuntimeCluster::from_cluster(cluster, 256, 256, 32).await?;
    // Startup must recover the same physical generation identities that the
    // production applier assigned, including every enrollment in the base.
    let template = history(fixture.cluster.birth.route(), "sql-a")?;
    for node in 0..3 {
        apply::install(&mut fixture, &template, node).await?;
    }
    let (mut fixture, route, a, b) = enroll_sql_cells(fixture, false, fs).await?;
    let scope = route.history;
    let follower = fixture.runtimes[1].clone();
    let group = fixture.cluster.voters[1].log.cell_group(&scope)?;
    let selected = group.group_manifest()?.context("follower selected root")?;
    let catalog = crash_fixture::capture_catalog(fixture.cluster.store.as_ref()).await?;
    let first = fixture.private_cell(&a).await?;
    let second = fixture.private_cell(&b).await?;
    let tail = fixture.private_cell(&history(&route, "sql-c")?).await?;
    let (mut first, input_a, mut second, input_b, _tail, tail_input) = fixture
        .cluster
        .domain
        .blocking(move || -> Result<_> {
            let stage = |mut executor: CellPrivateExecutor, tag, body: &'static [u8]| {
                let CellStageOutcome::Prepared(prepared) =
                    executor.stage(cell_attempt(tag)?, true, |tx| {
                        tx.execute("UPDATE value SET n=n+1", [])?;
                        Ok(body.to_vec())
                    })?
                else {
                    anyhow::bail!("new attempt required");
                };
                executor.mark_submitted(prepared.proposal())?;
                Ok::<_, anyhow::Error>((executor, prepared))
            };
            let (first, input_a) = stage(first, 242, b"first acknowledged receipt")?;
            let (second, input_b) = stage(second, 243, b"second acknowledged receipt")?;
            let (tail, tail_input) = stage(tail, 244, b"unacknowledged tail")?;
            Ok((first, input_a, second, input_b, tail, tail_input))
        })?
        .await??;
    let first_proposal = accepted_private(&fixture.runtimes[0], &input_a).await?;
    fixture.drive(Some(first_proposal.position.index)).await?;
    assert_eq!(group.group_manifest()?.as_ref(), Some(&selected));

    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (release, held) = std::sync::mpsc::channel::<()>();
    *page_fault.before_directory_sync.lock().unwrap() = Some(Box::new(move || {
        let _ = entered.send(());
        let _ = held.recv();
    }));
    let flushing = fixture
        .cluster
        .domain
        .spawn(async move { follower.persist_root(scope).await })?;
    tokio::time::timeout(Duration::from_secs(5), waiting).await??;

    let second_proposal = accepted_private(&fixture.runtimes[0], &input_b).await?;
    let mut held_apply = BTreeMap::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while fixture.runtimes[0].status(scope).await?.applied.index
            < second_proposal.position.index
        {
            fixture.pump(&[], &mut held_apply).await?;
            tokio::task::yield_now().await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    let authority_a = fixture.runtimes[0].execution_authority(scope, a).await?;
    let authority_b = fixture.runtimes[0].execution_authority(scope, b).await?;
    let receipts: Vec<Receipt> = fixture
        .cluster
        .domain
        .blocking(move || -> Result<_> {
            let acknowledgements = [first.finish(authority_a)?, second.finish(authority_b)?];
            first.close()?;
            second.close()?;
            acknowledgements
                .into_iter()
                .map(|receipt| {
                    let CellImageCommitment::Materialized(image) = receipt.version.image.commitment
                    else {
                        anyhow::bail!("materialized receipt image required");
                    };
                    Ok(Receipt {
                        index: receipt.position.index.get(),
                        term: receipt.position.term.get(),
                        image,
                        body: receipt.receipt.result().to_vec(),
                    })
                })
                .collect()
        })?
        .await??;
    assert_eq!(receipts[0].index, first_proposal.position.index.get());
    assert_eq!(receipts[1].index, second_proposal.position.index.get());
    assert_eq!(receipts[0].body, b"first acknowledged receipt");
    assert_eq!(receipts[1].body, b"second acknowledged receipt");

    // A third Ready carries the preceding commit through a real log sync
    // while the follower is still pinned to its first applied root.
    let tail = accepted_private(&fixture.runtimes[0], &tail_input).await?;
    tokio::time::timeout(Duration::from_secs(5), async {
        while group.last_index()? < tail.position.index.get()
            || group.initial_state()?.hard_state.commit < receipts[1].index
        {
            fixture.pump(&[], &mut held_apply).await?;
            tokio::task::yield_now().await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    assert_eq!(group.group_manifest()?.as_ref(), Some(&selected));
    assert_eq!(
        fixture.runtimes[1].status(scope).await?.applied.index.get(),
        receipts[0].index
    );
    crash_fixture::save(
        &root.join("oracle"),
        &serde_json::to_vec(&Oracle {
            disk: fixture
                .cluster
                ._root
                .path()
                .file_name()
                .context("disk name")?
                .to_str()
                .context("UTF-8 fixture disk")?
                .into(),
            selected,
            catalog,
            receipts,
            tail_index: tail.position.index.get(),
        })?,
    )?;
    match cut.as_str() {
        "directory-sync" => {
            let result = crash_fixture::stop_at(&root).await;
            drop(release);
            return result;
        }
        "root-published" => {
            release.send(())?;
            tokio::time::timeout(Duration::from_secs(5), flushing).await???;
            assert_eq!(
                group
                    .group_manifest()?
                    .context("published root")?
                    .position(),
                first_proposal.position
            );
            return crash_fixture::stop_at(&root).await;
        }
        _ => (),
    }
    let gate = fixture.cluster.voters[1].gate.clone();
    let _armed = gate.arm(match cut.as_str() {
        "engine-before-sync" => fault::CRASH_BEFORE_SYNC,
        "engine-after-sync" => fault::CRASH_AFTER_SYNC,
        _ => anyhow::bail!("unknown settlement crash cut"),
    });
    release.send(())?;
    tokio::time::timeout(Duration::from_secs(5), gate.entered.notified()).await?;
    crash_fixture::stop_at(&root).await
}

async fn recover(root: &Path, cut: &str) -> Result<()> {
    let oracle: Oracle = serde_json::from_slice(&std::fs::read(root.join("oracle"))?)?;
    let route = oracle.selected.route().clone();
    let base = root.join(&oracle.disk).join("node-2");
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let (directory, birth) = crash_fixture::restore_catalog(
        oracle.catalog,
        &route,
        &domain,
        RaftImageStorage::Materialized,
    )
    .await?;
    let fs = Arc::new(DirectFileSystem);
    let log = domain
        .run(ReplicaLog::open(
            ReplicaLogOptions::new(
                base.join("log"),
                NodeId::new([2; 16])?,
                DiskLineage::new([12; 16])?,
                ProcessGeneration::new([31; 16])?,
                LogOpenMode::Resume,
            ),
            fs.clone(),
        ))
        .await??;
    let permit = domain
        .run(directory.bootstrap_group_member(&birth, &log))
        .await??;
    let group = log.cell_group(&route.history)?;
    let commit = group.initial_state()?.hard_state.commit;
    assert_eq!(group.last_index()?, oracle.tail_index);
    anyhow::ensure!(
        commit >= oracle.receipts[1].index,
        "commit from overlapping append lost"
    );
    let selected = group.group_manifest()?.context("retained manifest")?;
    let first = &oracle.receipts[0];
    let index = selected.position().index.get();
    match cut {
        "directory-sync" => assert_eq!(selected, oracle.selected),
        "engine-before-sync" if selected == oracle.selected => (),
        "engine-before-sync" | "engine-after-sync" | "root-published" => {
            assert_eq!(index, first.index);
            assert_eq!(selected.position().term.get(), first.term);
        }
        _ => anyhow::bail!("unknown settlement crash cut"),
    }
    let recovery = group.clone();
    let (applier, prepared) = domain
        .blocking(move || -> Result<_> {
            let pages = ManifestPageStore::open(
                &base.join("pages"),
                fs.clone(),
                1024,
                16 * 1024 * 1024,
                16,
            )?;
            let images = CellGroupApplyImages::Materialized {
                images: GenerationStore::open(base.join("images"), fs, Default::default())?,
                services: ReadServices {
                    now_unix_millis: Arc::new(|| 10),
                    fill_random: Arc::new(|bytes| bytes.fill(17)),
                },
            };
            Ok(CellGroupApplier::recover(
                recovery,
                pages,
                images,
                Default::default(),
                Default::default(),
                100,
            )?)
        })?
        .await?
        .context("recover the selected root before replay")?;
    assert_eq!(prepared.marker(), &selected);
    let (runtime, mut events) = CellGroupRuntime::start(
        log.clone(),
        RaftRuntimeOptions {
            tick_interval_ms: None,
            ..Default::default()
        },
    )
    .await?;
    runtime.attach(permit, prepared).await?;
    let pool = CellGroupSqlPool::start(
        &log,
        CellSqlLimits {
            workers: 1,
            queue_per_worker: 2,
            max_pending_cells: 2,
            group_pending_cells: 2,
            node_bytes: 512 * 1024 * 1024,
            group_bytes: 512 * 1024 * 1024,
        },
    )?;
    tokio::time::timeout(Duration::from_secs(5), async {
        while runtime.status(route.history).await?.applied.index.get() < commit {
            let event = events.recv().await.context("replay event")?;
            if let Some(work) = event.retain_apply() {
                pool.prepare_apply(&applier, work)
                    .await?
                    .complete(&runtime)
                    .await?;
            }
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    runtime.persist_root(route.history).await?;
    let a = history(&route, "sql-a")?;
    let b = history(&route, "sql-b")?;
    domain
        .blocking(move || -> Result<()> {
            let replayed = applier
                .recover_selected()
                .context("recover the replayed root")?;
            assert_eq!(replayed.marker().position().index.get(), commit);
            for (cell, expected) in [a, b].iter().zip(&oracle.receipts) {
                let (leaf, pin) = replayed.pin_cell(&cell.cell).context("replayed cell")?;
                assert_eq!(leaf.witness.position.index.get(), expected.index);
                assert_eq!(leaf.witness.position.term.get(), expected.term);
                assert_eq!(
                    leaf.version.image.commitment,
                    CellImageCommitment::Materialized(expected.image)
                );
                check_receipt(pin, expected)?;
            }
            Ok(())
        })?
        .await??;
    assert!(!runtime.status(route.history).await?.ready);
    pool.close().await?;
    runtime.close().await?;
    log.close().await?;
    domain.shutdown().await;
    Ok(())
}

fn check_receipt(pin: CellImagePin, expected: &Receipt) -> Result<()> {
    let CellImagePin::Materialized(pin) = pin else {
        anyhow::bail!("materialized replay image required");
    };
    let scratch = tempfile::NamedTempFile::new()?;
    std::fs::write(scratch.path(), images::read(&pin)?)?;
    let db = rusqlite::Connection::open_with_flags(
        scratch.path(),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    let (client, command, body): (Vec<u8>, Vec<u8>, Vec<u8>) = db.query_row(
        "SELECT client_id, sequence, result FROM __sys_raft_receipts",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    assert_eq!(client, [81; 16]);
    assert_eq!(command, 1u64.to_be_bytes());
    assert_eq!(body, expected.body);
    assert_eq!(
        db.query_row("SELECT n FROM value", [], |row| row.get::<_, u64>(0))?,
        1
    );
    assert_eq!(
        db.query_row("SELECT COUNT(*) FROM __sys_raft_receipts", [], |row| row
            .get::<_, u64>(0))?,
        1
    );
    Ok(())
}
