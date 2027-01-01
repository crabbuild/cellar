// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! S3 proof can progress while private retirement keeps continuation fenced.

use super::super::super::fault as files;
use super::*;
use cellule::application::{
    Application, Cell, Context as CellContext, HandlerFuture, Invocation, Output, Registry, Storage,
};
use cellule::engine_api::RpcData;
use cellule::raft::hosting::{VersionKeys, VersionSigningKey};
use futures_util::FutureExt as _;
use std::sync::atomic::{AtomicUsize, Ordering};

struct CheckpointCell(Storage, Arc<AtomicUsize>, Arc<AtomicUsize>);

impl Cell for CheckpointCell {
    fn invoke(self: Arc<Self>, _: CellContext, _: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            self.1.fetch_add(1, Ordering::AcqRel);
            self.0.sql("UPDATE value SET n=n+1", &[])?;
            self.0.sync().await?;
            self.2.fetch_add(1, Ordering::AcqRel);
            self.0.sql("UPDATE value SET n=n+10", &[])?;
            Ok(Output::Rpc(RpcData::Json("11".into())))
        })
    }
}

async fn published(
    controller: &CellGroupController,
    history: GroupHistory,
    index: LogIndex,
) -> Result<()> {
    loop {
        let status = controller
            .archive_status(history)?
            .context("archive status")?;
        if status
            .published
            .is_some_and(|m| m.position().index >= index)
        {
            return Ok(());
        }
        tokio::task::yield_now().await;
    }
}

pub(super) async fn progress(store: Arc<object_store::memory::InMemory>, stop: bool) -> Result<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let resumed = Arc::new(AtomicUsize::new(0));
    let (counted, continued) = (calls.clone(), resumed.clone());
    let app = Registry::new(|_, _| Box::pin(async { Ok(Output::Done) })).raft_cell(
        RaftClass::new("Counter", 1, [224; 32])?.json_cell_rpc("Run", [225; 32])?,
        move |context, _| {
            Ok(Arc::new(CheckpointCell(
                context.storage()?,
                counted.clone(),
                continued.clone(),
            )))
        },
    )?;
    let class = app.resolve_raft_class("Counter")?;
    let gate = files::Gate::new(None);
    let filesystem = Arc::new(files::FaultFileSystem { gate: gate.clone() });
    let cluster = Cluster::with_store_birth(
        RaftRuntimeOptions::default(),
        tempfile::tempdir()?,
        filesystem.clone(),
        class.schema_digest(),
        store,
        ClusterBirthOptions {
            group: GroupId::new([3; 16])?,
            image_storage: RaftImageStorage::Extents,
            minimum: Durability::Quorum,
            log: ClusterLogLimits::default(),
        },
    )
    .await?;

    // With exactly two workers, both cells share the worker opposite
    // apply. Holding the query then fences handoff without blocking proof.
    const WORKERS: usize = 2;
    let route = cluster.birth.route();
    let source_name = cell_away_from_apply(route, "checkpoint", WORKERS)?;
    let other_name = cell_away_from_apply(route, "query", WORKERS)?;
    let initial = RuntimeCluster::from_cluster(cluster, 256, 256, 1_000_000).await?;
    let (mut fixture, route, source, other) =
        enroll_named_sql_cells(initial, true, filesystem, true, [&source_name, &other_name])
            .await?;
    for node in 0..3 {
        let pool = CellGroupSqlPool::start(
            &fixture.cluster.voters[node].log,
            CellSqlLimits {
                workers: WORKERS,
                queue_per_worker: 1,
                max_pending_cells: 2,
                group_pending_cells: 2,
                node_bytes: 1024 * 1024 * 1024,
                group_bytes: 512 * 1024 * 1024,
            },
        )?;
        apply::install_with_pool(&mut fixture, &source, node, pool).await?;
    }
    let pool = fixture.appliers[&(0, route.history)].0.clone();
    let runtime = fixture.runtimes[0].clone();
    let options = fixture.cell_options(&source).await?;
    let other_options = fixture.cell_options(&other).await?;
    let CellSqlOptions::Extents(rooted) = &options else {
        anyhow::bail!("extent checkpoint fixture")
    };
    let inventory = rooted.images.clone();
    let initial = runtime
        .reconciliation_authority(route.history, source.clone())
        .await?;
    let selected = reads::selected(&mut fixture, 0, &other, CellReadConsistency::Stale).await?;
    let held_selected =
        reads::selected(&mut fixture, 0, &other, CellReadConsistency::Stale).await?;
    let (archive, _) = archive_controller::registration(&fixture, &route, true).await?;
    let controllers = controller::start_with_limits(&mut fixture, controller::limits()).await?;
    controllers[0].archive(archive.clone())?.response().await?;
    archive_controller::published(
        &controllers[0],
        route.history,
        initial.cell().last_mutation.index,
    )
    .await?;
    let dispatcher = CellGroupDispatcher::new(
        &fixture.cluster.domain,
        fixture.cluster.directory.clone(),
        class.clone(),
        VersionKeys::new(
            VersionSigningKey::new([226; 32], u64::MAX)?,
            vec![],
            Duration::from_secs(30),
        )?,
        CellDispatchLimits {
            max_cached_routes: 32,
            route_cache_bytes: 256 * 1024,
            max_invocations: 3,
            retained_bytes: 1024 * 1024,
            max_input_bytes: 1024,
        },
    )?
    .with_s3(&controllers[0])?;
    let mut physical = None;
    let work = std::panic::AssertUnwindSafe(async {
        let now = fixture
            .cluster
            .domain
            .run(async { cellule::asyncrt::wall_ms() as u64 })
            .await?;
        let request = CellCommandRequest {
            id: CommandId::new(ClientId::new([227; 16])?, 1)?,
            contract: class.contract("Run").context("Run")?,
            input: b"{}".to_vec(),
            durability: Durability::S3,
            retry_until_ms: now + 60_000,
        };
        let invocation = dispatcher
            .command(
                source.clone(),
                request,
                CellRoutingLimits {
                    timeout: Duration::from_secs(15),
                    max_attempts: 4,
                },
                None,
            )
            .await?;
        let leader = fixture.cluster.voters[0].log.clone();
        let ended = |name| pending::calls(&leader.performance_snapshot(), name);
        let before_proof = ended("cell_checkpoint_proof")?;
        let before_handoff = ended("cell_checkpoint_handoff")?;
        // Hold the leader's own apply while it checks the checkpoint's image.
        // No proof exists before that apply ends, so unrelated SQL can always
        // take the cells' worker first.
        let images = fixture.cluster._root.path().join("rooted-0");
        let applying = leader.clone();
        *gate.read_when.lock().unwrap() = Some(Arc::new(move |path| {
            path.starts_with(&images)
                && pending::running(&applying.performance_snapshot(), "sql_prepare")
                    .is_ok_and(|running| running)
        }));
        let release_apply = gate.arm(files::HOLD_EXTENT_READ);
        let mut call = Box::pin(controllers[0].command(invocation, options.clone())?.response());
        cellule::asyncrt::select! {
            entered = tokio::time::timeout(Duration::from_secs(5), gate.entered.notified()) => {
                entered.with_context(|| format!("checkpoint apply did not enter: callbacks={}", calls.load(Ordering::Acquire)))?;
            }
            outcome = &mut call => anyhow::bail!("command returned before its checkpoint applied: {}", outcome.err().map_or_else(|| "unexpected success".into(), |e| format!("{e:?}"))),
        }
        let (entered, waiting) = tokio::sync::oneshot::channel();
        let (release_sql, wait_sql) = std::sync::mpsc::sync_channel::<()>(0);
        let mut holding = Box::pin(pool.query(other_options.clone(), held_selected, move |db, _| {
            let _ = entered.send(());
            let _ = wait_sql.recv();
            Ok(db
                .query_row("SELECT n FROM value", [], |r| r.get::<_, i64>(0))?
                .to_le_bytes()
                .to_vec())
        }));
        anyhow::ensure!(futures_util::poll!(holding.as_mut()).is_pending());
        tokio::time::timeout(Duration::from_secs(5), waiting)
            .await
            .context("holding query did not enter")??;
        anyhow::ensure!(
            pending::running(&leader.performance_snapshot(), "sql_prepare")?,
            "checkpoint applied before unrelated SQL took its worker"
        );
        drop(release_apply);
        tokio::time::timeout(Duration::from_secs(5), async {
            while ended("cell_checkpoint_proof")? == before_proof {
                tokio::task::yield_now().await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await
        .context("checkpoint proof did not complete while SQL held")??;
        let checkpoint = runtime
            .reconciliation_authority(route.history, source.clone())
            .await?;
        anyhow::ensure!(
            checkpoint.cell().version.sequence.get() == 2 && resumed.load(Ordering::Acquire) == 0
        );
        let handoff_progressed = matches!(
            tokio::time::timeout(Duration::from_secs(2), published(
                &controllers[0], route.history, checkpoint.cell().last_mutation.index,
            )).await,
            Ok(Ok(()))
        );
        let charged = inventory.usage()?;
        // Retiring a preview waits only while the inventory reconciles or stages
        // the same root. Hold a receiver that stages the checkpoint's root again.
        let CellImagePin::Extents(image) = checkpoint.image() else {
            anyhow::bail!("checkpoint extent image")
        };
        let manifest = image.manifest().clone();
        let release = gate.arm(files::HOLD_ROOT_READ);
        let staging = inventory.clone();
        physical = Some(
            fixture
                .cluster
                .domain
                .blocking(move || files::held_root_read(|| staging.stage_transient_root(manifest).map(drop)))?,
        );
        tokio::time::timeout(Duration::from_secs(5), gate.entered.notified())
            .await
            .context("physical staging did not enter")?;
        anyhow::ensure!(
            ended("cell_checkpoint_handoff")? == before_handoff,
            "private retirement could start before staging held it"
        );
        drop(release_sql);
        let read = holding.await?;
        drop(read);
        // The SQL owner now takes the proof and starts the held retirement.
        tokio::time::timeout(Duration::from_secs(5), async {
            while ended("cell_checkpoint_handoff")? == before_handoff {
                tokio::task::yield_now().await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await
        .context("SQL owner did not take the checkpoint")??;
        tokio::time::timeout(
            Duration::from_secs(5),
            pool.query(other_options, selected, |db, _| {
                Ok(db
                    .query_row("SELECT n FROM value", [], |r| r.get::<_, i64>(0))?
                    .to_le_bytes()
                    .to_vec())
            }),
        )
        .await
        .context("unrelated SQL waited for private retirement")??;
        // The command's foreground guard prevents a background cut from
        // satisfying this oracle. This must be the actual S3 input-proof lane.
        let progressed = matches!(
            tokio::time::timeout(Duration::from_secs(2), async {
                published(&controllers[0], route.history, checkpoint.cell().last_mutation.index).await
            })
            .await,
            Ok(Ok(()))
        );
        // Both proofs are complete, so only the retirement can hold it back.
        let withheld = tokio::time::timeout(Duration::from_millis(200), async {
            while resumed.load(Ordering::Acquire) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .is_err();
        let admission = pool.usage()?;
        let charge = inventory.usage()?;
        let mut closing = stop.then(|| Box::pin(controllers[0].close()));
        if let Some(closing) = &mut closing {
            anyhow::ensure!(futures_util::poll!(closing.as_mut()).is_pending(),
                "shutdown returned before physical retirement joined");
            anyhow::ensure!(resumed.load(Ordering::Acquire) == 0);
            anyhow::ensure!(pool.usage()?.active_cells == 1,
                "shutdown refunded command admission before retirement joined");
        }
        // Controller close drains admitted work. Explicit SQL-owner shutdown
        // is the boundary which stops suspended native continuations.
        let mut stopping = stop.then(|| Box::pin(pool.close()));
        if let Some(stopping) = &mut stopping {
            anyhow::ensure!(futures_util::poll!(stopping.as_mut()).is_pending(),
                "SQL shutdown returned before physical retirement joined");
            anyhow::ensure!(pool.usage()?.active_cells == 1,
                "SQL shutdown refunded command admission before retirement joined");
        }
        drop(release);
        physical.take().context("physical inventory staging")?.await??;
        if let Some(closing) = closing {
            stopping.context("SQL-owner shutdown")?.await?;
            closing.await?;
            anyhow::ensure!(call.await.is_err(), "stopped invocation returned success");
            anyhow::ensure!(calls.load(Ordering::Acquire) == 1 && resumed.load(Ordering::Acquire) == 0,
                "stopped checkpoint resumed its callback");
        } else {
            let output = call.await?;
            anyhow::ensure!(output.durability() == Durability::S3);
            let receipt = output.local_receipt().context("final receipt")?;
            anyhow::ensure!(
                receipt.receipt.result() == b"11"
                    && calls.load(Ordering::Acquire) == 1
                    && resumed.load(Ordering::Acquire) == 1
            );
            drop(output);
        }
        anyhow::ensure!(
            withheld,
            "callback continued before private retirement joined"
        );
        anyhow::ensure!(
            admission.active_cells == 1 && admission.retained_bytes > 0,
            "retirement refunded command admission"
        );
        anyhow::ensure!(
            charge.workspaces == charged.workspaces
                && charge.workspace_bytes == charged.workspace_bytes,
            "retirement refunded workspace admission"
        );
        anyhow::ensure!(handoff_progressed,
            "S3 checkpoint proof waited for the SQL owner's handoff");
        anyhow::ensure!(
            progressed,
            "S3 checkpoint proof waited for independent private retirement"
        );
        Ok::<_, anyhow::Error>(())
    })
    .catch_unwind()
    .await;
    let mut close_errors = Vec::new();
    for controller in &controllers {
        if let Err(error) = controller.close().await {
            close_errors.push(error);
        }
    }
    let joined = match physical.take() {
        Some(task) => task
            .await
            .map_err(anyhow::Error::from)
            .and_then(|result| result.map_err(Into::into)),
        None => Ok(()),
    };
    drop(dispatcher);
    drop(archive);
    drop(pool);
    drop(runtime);
    if !matches!(&work, Ok(Ok(()))) {
        fixture.cluster._root.disable_cleanup(true);
        eprintln!(
            "retained S3 checkpoint retirement disk: {}",
            fixture.cluster._root.path().display()
        );
    }
    let closed = fixture.close().await;
    let work = match work {
        Ok(result) => result,
        Err(panic) => std::panic::resume_unwind(panic),
    };
    work?;
    joined?;
    anyhow::ensure!(
        close_errors.is_empty(),
        "controller cleanup: {close_errors:?}"
    );
    closed
}
