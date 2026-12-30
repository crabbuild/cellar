// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Registered callbacks, logical identity and receipts through real shared Raft.
use super::*;
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicUsize, Ordering};

pub(crate) async fn disposable_directory() -> Result<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let class = Arc::new(RaftClass::new("Counter", 1, [41; 32])?.command(
        "Increment",
        [43; 32],
        move |context, _| {
            observed.fetch_add(1, Ordering::SeqCst);
            context.sql().execute("UPDATE value SET n=n+1", [])?;
            Ok(b"scratch-result".to_vec())
        },
    )?);
    let root = tempfile::tempdir()?;
    let directory = root.path().join("private-0-registered-a");
    let faults = Faults::new(directory.clone(), None);
    let filesystem: Arc<dyn cellule_ltx::FileSystem> = Arc::new(FaultFileSystem {
        faults: faults.clone(),
    });
    let (mut fixture, route, cell, _) =
        Box::pin(setup_in(false, &class, root, filesystem.clone())).await?;
    let pool = fixture.appliers[&(0, route.history)].0.clone();
    let CellSqlOptions::Materialized(mut options) = fixture.cell_options(&cell).await? else {
        anyhow::bail!("materialized scratch fixture");
    };
    assert_eq!(options.directory, directory);
    options.host = options.host.with_filesystem(filesystem.clone());
    let attempt = |tag| -> Result<CommandAttempt> {
        let mut attempt = cell_attempt(tag)?;
        attempt.request.operation = "Increment".into();
        attempt.request.contract_digest = [43; 32];
        attempt.request.request_digest = command_request_digest(&[]);
        Ok(attempt)
    };
    let initial = fixture.runtimes[0]
        .reconciliation_authority(route.history, cell.clone())
        .await?
        .cell()
        .version
        .clone();
    faults.mode.store(
        apply_faults::physical::FAIL_DIRECTORY_SYNC,
        Ordering::Release,
    );
    faults.synced_paths.lock().unwrap().clear();
    let authority = fixture.runtimes[0]
        .execution_authority(route.history, cell.clone())
        .await?;
    let CellSqlOutcome::Prepared(prepared) = pool
        .stage_registered(
            CellSqlOptions::Materialized(options),
            authority,
            attempt(170)?,
            class.clone(),
            vec![],
            true,
        )
        .await
        .context("disposable scratch open must not require directory persistence")?
    else {
        anyhow::bail!("new scratch command preparation");
    };
    assert_eq!(
        faults.mode.load(Ordering::Acquire),
        apply_faults::physical::FAIL_DIRECTORY_SYNC,
        "scratch-directory sync was attempted"
    );
    assert!(faults
        .synced_paths
        .lock()
        .unwrap()
        .iter()
        .all(|path| !directory.starts_with(path)));
    assert_eq!(
        fixture.runtimes[0]
            .reconciliation_authority(route.history, cell.clone())
            .await?
            .cell()
            .version,
        initial,
        "private scratch is not committed state"
    );
    pool.mark_submitted(cell.clone(), prepared.proposal())
        .await?;
    let accepted = accepted_sql(&fixture.runtimes[0], &prepared).await?;
    fixture.drive(Some(accepted.position.index)).await?;
    let authority = fixture.runtimes[0]
        .execution_authority(route.history, cell.clone())
        .await?;
    let receipt = pool.finish(authority).await?;
    assert_eq!(receipt.receipt().receipt.result(), b"scratch-result");
    assert_eq!(receipt.receipt().version.sequence.get(), 2);
    drop(receipt);
    drop(prepared);
    assert_eq!(pool.usage()?.active_cells, 0);
    let discarded = directory.clone();
    fixture
        .cluster
        .domain
        .blocking(move || std::fs::remove_dir_all(discarded))?
        .await??;
    let CellSqlOptions::Materialized(mut options) = fixture.cell_options(&cell).await? else {
        anyhow::bail!("materialized retry fixture");
    };
    options.host = options.host.with_filesystem(filesystem);
    let authority = fixture.runtimes[0]
        .execution_authority(route.history, cell.clone())
        .await?;
    let CellSqlOutcome::Receipt(receipt) = pool
        .stage_registered(
            CellSqlOptions::Materialized(options),
            authority,
            attempt(171)?,
            class,
            vec![],
            false,
        )
        .await?
    else {
        anyhow::bail!("replay after discarded scratch");
    };
    assert_eq!(receipt.receipt().receipt.result(), b"scratch-result");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        faults.mode.load(Ordering::Acquire),
        apply_faults::physical::FAIL_DIRECTORY_SYNC
    );
    drop(receipt);
    drop(pool);
    fixture.close().await
}

pub(crate) async fn commands(rooted: bool) -> Result<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let class = Arc::new(
        RaftClass::new("Counter", 1, [41; 32])?
            .alarm("Wake", [42; 32], |_, _| Ok(()))?
            .command("Increment", [43; 32], move |context, input| {
                observed.fetch_add(1, Ordering::SeqCst);
                assert_eq!(context.command().sequence(), 1);
                assert_eq!(context.inputs().random, [17; 32]);
                assert_eq!(context.identity().incarnation, IncarnationId::new([8; 16])?);
                let delta = i64::from_be_bytes(input.try_into()?);
                context.sql().execute("UPDATE value SET n=n+?1", [delta])?;
                context.set_alarm("Wake", 50, b"wake")?;
                Ok(context.identity().cell.as_str().as_bytes().to_vec())
            })?,
    );
    let (mut fixture, route, a, b) = Box::pin(setup(rooted, &class)).await?;
    let pool = fixture.appliers[&(0, route.history)].0.clone();
    let input = 7_i64.to_be_bytes().to_vec();
    let attempt = |tag| -> Result<CommandAttempt> {
        let mut attempt = cell_attempt(tag)?;
        attempt.request.operation = "Increment".into();
        attempt.request.contract_digest = [43; 32];
        attempt.request.request_digest = command_request_digest(&input);
        Ok(attempt)
    };
    for (n, cell) in [&a, &b].into_iter().enumerate() {
        let authority = fixture.runtimes[0]
            .execution_authority(route.history, cell.clone())
            .await?;
        let CellSqlOutcome::Prepared(prepared) = pool
            .stage_registered(
                fixture.cell_options(cell).await?,
                authority,
                attempt(150 + n as u8)?,
                class.clone(),
                input.clone(),
                true,
            )
            .await?
        else {
            anyhow::bail!("prepared registered command")
        };
        pool.mark_submitted(cell.clone(), prepared.proposal())
            .await?;
        let accepted = accepted_sql(&fixture.runtimes[0], &prepared).await?;
        fixture.drive(Some(accepted.position.index)).await?;
        let authority = fixture.runtimes[0]
            .execution_authority(route.history, cell.clone())
            .await?;
        let receipt = pool.finish(authority).await?;
        assert_eq!(
            receipt.receipt().receipt.result(),
            cell.cell.as_str().as_bytes()
        );
        assert_eq!(receipt.receipt().version.history, *cell);
        assert_eq!(receipt.receipt().version.sequence.get(), 2);
        drop(receipt);
        drop(prepared);
        for runtime in &fixture.runtimes {
            let selected = runtime
                .reconciliation_authority(route.history, cell.clone())
                .await?;
            assert_eq!(selected.cell().effects.next_alarm_unix_millis, Some(50));
            assert_eq!(selected.cell().version.sequence.get(), 2);
        }
    }
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    // A's exact receipt remains valid after B advances the group; no callback reruns.
    let authority = fixture.runtimes[0]
        .execution_authority(route.history, a.clone())
        .await?;
    let CellSqlOutcome::Receipt(receipt) = pool
        .stage_registered(
            fixture.cell_options(&a).await?,
            authority,
            attempt(155)?,
            class.clone(),
            input.clone(),
            false,
        )
        .await?
    else {
        anyhow::bail!("registered duplicate")
    };
    assert_eq!(
        receipt.receipt().receipt.result(),
        a.cell.as_str().as_bytes()
    );
    drop(receipt);
    for fault in 0..4 {
        let mut request = attempt(156 + fault)?;
        let mut supplied = input.clone();
        let mut definition = class.clone();
        match fault {
            0 => request.request.contract_digest = [44; 32],
            1 => supplied[0] ^= 1,
            2 => request.request.operation = "Missing".into(),
            _ => {
                definition = Arc::new(RaftClass::new("Counter", 1, [45; 32])?.command(
                    "Increment",
                    [43; 32],
                    |_, _| panic!("wrong schema callback"),
                )?)
            }
        }
        let authority = fixture.runtimes[0]
            .execution_authority(route.history, a.clone())
            .await?;
        let result = pool
            .stage_registered(
                fixture.cell_options(&a).await?,
                authority,
                request,
                definition,
                supplied,
                false,
            )
            .await;
        match fault {
            0 | 3 => assert!(matches!(
                result,
                Err(ExecutionError::Registration(
                    RegistrationError::ContractMismatch
                ))
            )),
            1 => assert!(matches!(
                result,
                Err(ExecutionError::Refused(CommandFailure::CommandConflict))
            )),
            2 => assert!(matches!(
                result,
                Err(ExecutionError::Registration(
                    RegistrationError::UnknownOperation(_)
                ))
            )),
            _ => unreachable!(),
        }
        assert_eq!(pool.usage()?.active_cells, 0);
    }
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(pool.usage()?.retained_bytes, 0);
    drop(pool);
    fixture.close().await
}

pub(super) async fn setup(
    rooted: bool,
    class: &RaftClass,
) -> Result<(RuntimeCluster, GroupRoute, CellHistory, CellHistory)> {
    setup_in(
        rooted,
        class,
        tempfile::tempdir()?,
        Arc::new(DirectFileSystem),
    )
    .await
}

pub(super) async fn setup_in(
    rooted: bool,
    class: &RaftClass,
    root: tempfile::TempDir,
    filesystem: Arc<dyn cellule_ltx::FileSystem>,
) -> Result<(RuntimeCluster, GroupRoute, CellHistory, CellHistory)> {
    setup_in_with_callback_blocker(rooted, class, root, filesystem, false).await
}

pub(super) async fn setup_in_with_callback_blocker(
    rooted: bool,
    class: &RaftClass,
    root: tempfile::TempDir,
    filesystem: Arc<dyn cellule_ltx::FileSystem>,
    callback_blocker: bool,
) -> Result<(RuntimeCluster, GroupRoute, CellHistory, CellHistory)> {
    setup_in_with_options(
        rooted,
        class,
        root,
        filesystem,
        callback_blocker,
        RaftRuntimeOptions::default(),
    )
    .await
}

/// Every entry's files are written before it serves, so a held file write
/// leaves that entry committed but unapplied in both image modes.
pub(super) fn written_applies() -> RaftRuntimeOptions {
    RaftRuntimeOptions {
        root_seal_interval_ms: Some(0),
        ..Default::default()
    }
}

pub(super) async fn setup_in_with_options(
    rooted: bool,
    class: &RaftClass,
    root: tempfile::TempDir,
    filesystem: Arc<dyn cellule_ltx::FileSystem>,
    callback_blocker: bool,
    options: RaftRuntimeOptions,
) -> Result<(RuntimeCluster, GroupRoute, CellHistory, CellHistory)> {
    let cluster = birth(rooted, class, root, filesystem.clone(), options).await?;
    setup_cluster_named_with_callback_blocker(
        rooted,
        cluster,
        filesystem,
        ["registered-a", "registered-b"],
        callback_blocker,
    )
    .await
}

/// A rooted fixture whose SQL pools park up to `warm_readers` read-only
/// connections per node.
pub(super) async fn setup_with_warm_readers(
    class: &RaftClass,
    warm_readers: usize,
) -> Result<(RuntimeCluster, GroupRoute, CellHistory, CellHistory)> {
    setup_with_pools(true, class, |fixture, node| {
        Ok(CellGroupSqlPool::start_with_warm_readers(
            &fixture.cluster.voters[node].log,
            apply::limits(),
            warm_readers,
        )?)
    })
    .await
}

/// A rooted fixture whose SQL pools park up to `warm_writers` private writers
/// per node, with room for one callback blocker. Its first cell runs on a
/// different SQL worker than the group's apply, so blocking that cell's worker
/// leaves apply running.
pub(super) async fn setup_with_warm_writers(
    class: &RaftClass,
    warm_writers: usize,
) -> Result<(RuntimeCluster, GroupRoute, CellHistory, CellHistory)> {
    const WORKERS: u64 = 2;
    let worker =
        |hash: [u8; 32]| -> Result<u64> { Ok(u64::from_le_bytes(hash[..8].try_into()?) % WORKERS) };
    let filesystem: Arc<dyn cellule_ltx::FileSystem> = Arc::new(DirectFileSystem);
    let cluster = birth(
        true,
        class,
        tempfile::tempdir()?,
        filesystem.clone(),
        RaftRuntimeOptions::default(),
    )
    .await?;
    let route = cluster.birth.route().clone();
    let mut group = Sha256::new();
    for id in [
        route.history.cluster.bytes(),
        route.history.namespace.bytes(),
        route.history.group.bytes(),
        route.history.incarnation.bytes(),
    ] {
        group.update(id);
    }
    let apply_worker = worker(group.finalize().into())?;
    let mut blocked = None;
    for n in 0..64 {
        let name = format!("warm-{n}");
        if worker(cell_image_history_digest(&history(&route, &name)?))? != apply_worker {
            blocked = Some(name);
            break;
        }
    }
    let blocked = blocked.context("a cell away from the apply worker")?;
    setup_cluster_with_pools(
        true,
        cluster,
        filesystem,
        [blocked.as_str(), "registered-b"],
        |fixture, node| {
            Ok(CellGroupSqlPool::start_with_warm_writers(
                &fixture.cluster.voters[node].log,
                CellSqlLimits {
                    workers: WORKERS as usize,
                    queue_per_worker: 2,
                    max_pending_cells: 2,
                    group_pending_cells: 2,
                    ..apply::limits()
                },
                warm_writers,
            )?)
        },
    )
    .await
}

/// A fixture whose nodes each admit `operations` SQL operations at once.
pub(super) async fn setup_with_sql_operations(
    rooted: bool,
    class: &RaftClass,
    operations: usize,
) -> Result<(RuntimeCluster, GroupRoute, CellHistory, CellHistory)> {
    setup_with_pools(rooted, class, |fixture, node| {
        Ok(CellGroupSqlPool::start(
            &fixture.cluster.voters[node].log,
            CellSqlLimits {
                queue_per_worker: operations,
                max_pending_cells: operations,
                group_pending_cells: operations,
                ..apply::limits()
            },
        )?)
    })
    .await
}

async fn setup_with_pools(
    rooted: bool,
    class: &RaftClass,
    start_pool: impl Fn(&RuntimeCluster, usize) -> Result<CellGroupSqlPool>,
) -> Result<(RuntimeCluster, GroupRoute, CellHistory, CellHistory)> {
    let filesystem: Arc<dyn cellule_ltx::FileSystem> = Arc::new(DirectFileSystem);
    let cluster = birth(
        rooted,
        class,
        tempfile::tempdir()?,
        filesystem.clone(),
        RaftRuntimeOptions::default(),
    )
    .await?;
    setup_cluster_with_pools(
        rooted,
        cluster,
        filesystem,
        ["registered-a", "registered-b"],
        start_pool,
    )
    .await
}

async fn birth(
    rooted: bool,
    class: &RaftClass,
    root: tempfile::TempDir,
    filesystem: Arc<dyn cellule_ltx::FileSystem>,
    options: RaftRuntimeOptions,
) -> Result<Cluster> {
    Cluster::with_store_birth(
        options,
        root,
        filesystem,
        class.schema_digest(),
        Arc::new(object_store::memory::InMemory::new()),
        ClusterBirthOptions {
            group: GroupId::new([3; 16])?,
            image_storage: if rooted {
                RaftImageStorage::Extents
            } else {
                RaftImageStorage::Materialized
            },
            minimum: Durability::Quorum,
            log: ClusterLogLimits::default(),
        },
    )
    .await
}

pub(super) async fn setup_store(
    rooted: bool,
    class: &RaftClass,
    store: Arc<dyn object_store::ObjectStore>,
) -> Result<(RuntimeCluster, GroupRoute, CellHistory, CellHistory)> {
    setup_store_minimum(rooted, class, store, Durability::Quorum).await
}

pub(super) async fn setup_store_minimum(
    rooted: bool,
    class: &RaftClass,
    store: Arc<dyn object_store::ObjectStore>,
    minimum: Durability,
) -> Result<(RuntimeCluster, GroupRoute, CellHistory, CellHistory)> {
    let filesystem = Arc::new(DirectFileSystem);
    let cluster = Cluster::with_store_birth(
        RaftRuntimeOptions::default(),
        tempfile::tempdir()?,
        filesystem.clone(),
        class.schema_digest(),
        store,
        ClusterBirthOptions {
            group: GroupId::new([3; 16])?,
            image_storage: if rooted {
                RaftImageStorage::Extents
            } else {
                RaftImageStorage::Materialized
            },
            minimum,
            log: ClusterLogLimits::default(),
        },
    )
    .await?;
    setup_cluster(rooted, cluster, filesystem).await
}

pub(super) async fn setup_cluster(
    rooted: bool,
    cluster: Cluster,
    filesystem: Arc<dyn cellule_ltx::FileSystem>,
) -> Result<(RuntimeCluster, GroupRoute, CellHistory, CellHistory)> {
    setup_cluster_named(
        rooted,
        cluster,
        filesystem,
        ["registered-a", "registered-b"],
    )
    .await
}

pub(super) async fn setup_cluster_named(
    rooted: bool,
    cluster: Cluster,
    filesystem: Arc<dyn cellule_ltx::FileSystem>,
    names: [&str; 2],
) -> Result<(RuntimeCluster, GroupRoute, CellHistory, CellHistory)> {
    setup_cluster_named_with_callback_blocker(rooted, cluster, filesystem, names, false).await
}

async fn setup_cluster_named_with_callback_blocker(
    rooted: bool,
    cluster: Cluster,
    filesystem: Arc<dyn cellule_ltx::FileSystem>,
    names: [&str; 2],
    callback_blocker: bool,
) -> Result<(RuntimeCluster, GroupRoute, CellHistory, CellHistory)> {
    setup_cluster_with_pools(rooted, cluster, filesystem, names, |fixture, node| {
        apply::pool_with_callback_blocker(fixture, node, node == 0 && callback_blocker)
    })
    .await
}

async fn setup_cluster_with_pools(
    rooted: bool,
    cluster: Cluster,
    filesystem: Arc<dyn cellule_ltx::FileSystem>,
    names: [&str; 2],
    start_pool: impl Fn(&RuntimeCluster, usize) -> Result<CellGroupSqlPool>,
) -> Result<(RuntimeCluster, GroupRoute, CellHistory, CellHistory)> {
    assert_eq!(
        cluster.directory.namespace_config().image_storage,
        if rooted {
            RaftImageStorage::Extents
        } else {
            RaftImageStorage::Materialized
        },
        "fixture backend must match its immutable namespace capability",
    );
    let mut fixture = Box::pin(RuntimeCluster::from_cluster(cluster, 256, 256, 1_000_000)).await?;
    let route = fixture.cluster.birth.route().clone();
    if rooted {
        for (n, voter) in fixture.cluster.voters.iter_mut().enumerate() {
            voter.extents = Some(NodeExtentStore::open(
                fixture.cluster._root.path().join(format!("rooted-{n}")),
                filesystem.clone(),
                Default::default(),
            )?);
        }
    }
    let a = history(&route, names[0])?;
    let b = history(&route, names[1])?;
    for node in 0..3 {
        let pool = start_pool(&fixture, node)?;
        apply::install_with_pool(&mut fixture, &a, node, pool).await?;
    }
    fixture.runtimes[0].campaign(route.history).await?;
    fixture.drive(None).await?;
    let bytes = images::image(None, "CREATE TABLE value(n); INSERT INTO value VALUES(0);")?;
    for cell in [&a, &b] {
        let accepted = fixture.runtimes[0]
            .propose(
                route.history,
                apply::enrollment_bytes(&route, cell, &bytes, rooted)?,
            )
            .await?;
        fixture.drive(Some(accepted.position.index)).await?;
    }
    Ok((fixture, route, a, b))
}
