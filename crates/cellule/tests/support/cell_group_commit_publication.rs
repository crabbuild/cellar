// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Commit metadata stays deferred through lazy apply and joins the root flush.

use super::*;
use raft::{GetEntriesContext, Storage as _};

pub(crate) async fn run(rooted: bool) -> Result<()> {
    publication(rooted, false).await
}

pub(crate) async fn with_checkpoint(rooted: bool) -> Result<()> {
    publication(rooted, true).await
}

pub(crate) async fn append_during_settlement() -> Result<()> {
    let root = tempfile::tempdir()?;
    let faults = apply_faults::physical::Faults::new(root.path().join("node-2/pages"), None);
    let filesystem = Arc::new(apply_faults::physical::FaultFileSystem {
        faults: faults.clone(),
    });
    let cluster =
        Cluster::with_storage(RaftRuntimeOptions::default(), root, filesystem.clone()).await?;
    let fixture = RuntimeCluster::from_cluster(cluster, 256, 256, 1_000_000).await?;
    let (mut fixture, route, first, second) = enroll_sql_cells(fixture, false, filesystem).await?;
    let work = async {
        for node in 0..3 {
            apply::install(&mut fixture, &first, node).await?;
        }
        let group = fixture.cluster.voters[1].log.cell_group(&route.history)?;
        let before = group.group_manifest()?.context("follower durable root")?;
        let first_executor = fixture.private_cell(&first).await?;
        let second_executor = fixture.private_cell(&second).await?;
        let (mut first_executor, first_prepared, mut second_executor, second_prepared) = fixture
            .cluster
            .domain
            .blocking(move || -> Result<_> {
                let stage = |mut executor: CellPrivateExecutor, tag, result: &'static [u8]| {
                    let CellStageOutcome::Prepared(prepared) =
                        executor.stage(cell_attempt(tag)?, true, |tx| {
                            tx.execute("UPDATE value SET n=n+1", [])?;
                            Ok(result.to_vec())
                        })?
                    else {
                        anyhow::bail!("new attempt receipt required");
                    };
                    executor.mark_submitted(prepared.proposal())?;
                    Ok::<_, anyhow::Error>((executor, prepared))
                };
                let (first, first_prepared) = stage(first_executor, 244, b"first receipt")?;
                let (second, second_prepared) = stage(second_executor, 245, b"second receipt")?;
                Ok((first, first_prepared, second, second_prepared))
            })?
            .await??;
        let first_proposal = accepted_private(&fixture.runtimes[0], &first_prepared).await?;
        fixture.drive(Some(first_proposal.position.index)).await?;
        anyhow::ensure!(group.group_manifest()?.as_ref() == Some(&before));

        let (entered, waiting) = tokio::sync::oneshot::channel();
        let (release, held) = std::sync::mpsc::sync_channel::<()>(0);
        *faults.before_directory_sync.lock().unwrap() = Some(Box::new(move || {
            let _ = entered.send(());
            let _ = held.recv();
        }));
        let follower = fixture.runtimes[1].clone();
        let history = route.history;
        let flushing = fixture
            .cluster
            .domain
            .spawn(async move { follower.persist_root(history).await })?;
        let overlapped = tokio::time::timeout(Duration::from_secs(5), async {
            waiting.await.context("root directory sync entered")?;
            let second = accepted_private(&fixture.runtimes[0], &second_prepared).await?;
            while group.last_index()? < second.position.index.get() {
                fixture.pump(&[], &mut BTreeMap::new()).await?;
                tokio::task::yield_now().await;
            }
            anyhow::ensure!(
                group.group_manifest()?.as_ref() == Some(&before),
                "append selected the root while its directory sync was held"
            );
            anyhow::ensure!(
                fixture.runtimes[1].status(history).await?.applied == first_proposal.position,
                "append replaced the applied root while its barriers were held"
            );
            Ok::<_, anyhow::Error>(second.position)
        })
        .await;
        // Drop cancels the gate even if an assertion or timeout failed.
        drop(release);
        tokio::time::timeout(Duration::from_secs(5), flushing).await???;
        let second_position = overlapped.context("same-group append waited for root sync")??;
        fixture.drive(Some(second_position.index)).await?;
        fixture.persist_roots(history).await?;
        anyhow::ensure!(
            group
                .group_manifest()?
                .context("settled follower root")?
                .position()
                == second_position
        );
        let first_authority = fixture.runtimes[0]
            .execution_authority(history, first)
            .await?;
        let second_authority = fixture.runtimes[0]
            .execution_authority(history, second)
            .await?;
        fixture
            .cluster
            .domain
            .blocking(move || -> Result<()> {
                let first = first_executor.finish(first_authority)?;
                let second = second_executor.finish(second_authority)?;
                assert_eq!(first.receipt.result(), b"first receipt");
                assert_eq!(first.position, first_proposal.position);
                assert_eq!(second.receipt.result(), b"second receipt");
                assert_eq!(second.position, second_position);
                first_executor.close()?;
                second_executor.close()?;
                Ok(())
            })?
            .await??;
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let cleanup = fixture.close().await;
    work?;
    cleanup
}

pub(crate) async fn follower(rooted: bool) -> Result<()> {
    let (mut fixture, route, cell, _) = enrolled_sql_cells(rooted).await?;
    fixture.hold_apply_node = 1;
    let work = tokio::time::timeout(Duration::from_secs(20), async {
        let group = fixture.cluster.voters[1].log.cell_group(&route.history)?;
        let before = group.group_manifest()?.context("selected follower root")?;
        let mut executor = fixture.private_cell(&cell).await?;
        let (mut executor, prepared) = fixture
            .cluster
            .domain
            .blocking(move || -> Result<_> {
                let CellStageOutcome::Prepared(prepared) =
                    executor.stage(cell_attempt(247)?, true, |tx| {
                        tx.execute("UPDATE value SET n=n+1", [])?;
                        Ok(b"follower-committed".to_vec())
                    })?
                else {
                    anyhow::bail!("new proposal required")
                };
                executor.mark_submitted(prepared.proposal())?;
                Ok((executor, prepared))
            })?
            .await??;
        let proposal = accepted_private(&fixture.runtimes[0], &prepared).await?;
        let mut held = BTreeMap::new();
        while !held.contains_key(&route.history) {
            fixture.pump(&[route.history], &mut held).await?;
            tokio::task::yield_now().await;
        }
        let apply = held
            .remove(&route.history)
            .context("committed follower apply")?;
        anyhow::ensure!(apply.ticket.position() == proposal.position);
        anyhow::ensure!(group.last_index()? >= proposal.position.index.get());
        let commit_deferred =
            group.initial_state()?.hard_state.commit == before.position().index.get();
        let root_unpublished = group.group_manifest()?.as_ref() == Some(&before);
        apply::install(&mut fixture, &cell, 1).await?;
        let (pool, applier) = fixture
            .appliers
            .get(&(1, route.history))
            .context("follower applier")?;
        let next = pool.prepare_apply(applier, apply).await?;
        anyhow::ensure!(next.manifest().position() == proposal.position);
        next.complete(&fixture.runtimes[1]).await?;
        tokio::time::timeout(Duration::from_secs(5), async {
            while fixture.runtimes[1].status(route.history).await?.applied != proposal.position {
                tokio::task::yield_now().await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        // The follower serves its applied root while root and commit stay
        // volatile; one later flush publishes both through the same barrier.
        let lazy_root = group.group_manifest()?.as_ref() == Some(&before);
        let lazy_commit = group.initial_state()?.hard_state.commit == before.position().index.get();
        let release = fixture.hold_flush(1).await?;
        let held_root = group.group_manifest()?.as_ref() == Some(&before);
        let held_commit = group.initial_state()?.hard_state.commit == before.position().index.get();
        drop(release);
        fixture.drive(Some(proposal.position.index)).await?;
        fixture.persist_roots(route.history).await?;
        anyhow::ensure!(group.initial_state()?.hard_state.commit == proposal.position.index.get());
        anyhow::ensure!(
            group
                .group_manifest()?
                .context("published follower root")?
                .position()
                == proposal.position
        );
        anyhow::ensure!(
            group.group_manifest()?
                == fixture.cluster.voters[0]
                    .log
                    .cell_group(&route.history)?
                    .group_manifest()?
        );
        let authority = fixture.runtimes[0]
            .execution_authority(route.history, cell)
            .await?;
        fixture
            .cluster
            .domain
            .blocking(move || -> Result<_> {
                let receipt = executor.finish(authority)?;
                anyhow::ensure!(receipt.receipt.result() == b"follower-committed");
                executor.close()?;
                Ok(())
            })?
            .await??;
        // Inspect while held, assert after releasing/joining the physical
        // owner so a failed oracle cannot strand the fixture's sync gate.
        anyhow::ensure!(
            commit_deferred,
            "follower commit metadata forced a separate sync before applied-root preparation"
        );
        anyhow::ensure!(root_unpublished, "preparation published the follower root");
        anyhow::ensure!(
            lazy_root && lazy_commit,
            "follower lazy apply wrote its root or commit"
        );
        anyhow::ensure!(
            held_root && held_commit,
            "held root flush published follower commit or root"
        );
        Ok::<_, anyhow::Error>(())
    })
    .await
    .map_err(anyhow::Error::from)
    .and_then(std::convert::identity);
    if work.is_err() {
        let root = std::mem::replace(&mut fixture.cluster._root, tempfile::tempdir()?);
        eprintln!(
            "retained follower commit metadata disk: {}",
            root.keep().display()
        );
    }
    let cleanup = fixture.close().await;
    work?;
    cleanup
}

async fn publication(rooted: bool, checkpoint_before_apply: bool) -> Result<()> {
    // Two followers can commit an ordinary entry before the leader's own log
    // sync ends, and that early apply defers no commit metadata. Written
    // applies always wait for the sync.
    let fixture = RuntimeCluster::from_cluster_with(
        Cluster::new().await?,
        RaftRuntimeOptions {
            tick_interval_ms: None,
            election_seed: Some([71; 32]),
            ..registered::written_applies()
        },
    )
    .await?;
    let (mut fixture, route, cell, _) =
        enroll_sql_cells(fixture, rooted, Arc::new(DirectFileSystem)).await?;
    let work = tokio::time::timeout(Duration::from_secs(20), async {
        let group = fixture.cluster.voters[0].log.cell_group(&route.history)?;
        let before = group.group_manifest()?.context("selected root")?;
        let prior = fixture.runtimes[0].execution_authority(route.history, cell.clone()).await?;
        let mut executor = fixture.private_cell(&cell).await?;
        let (mut executor, prepared) = fixture.cluster.domain.blocking(move || -> Result<_> {
            let CellStageOutcome::Prepared(prepared) = executor.stage(cell_attempt(249)?, true, |tx| {
                tx.execute("UPDATE value SET n=n+1", [])?;
                Ok(b"committed-result".to_vec())
            })? else { anyhow::bail!("new proposal required") };
            executor.mark_submitted(prepared.proposal())?;
            Ok((executor, prepared))
        })?.await??;
        let proposal = accepted_private(&fixture.runtimes[0], &prepared).await?;
        let mut held = BTreeMap::new();
        tokio::time::timeout(Duration::from_secs(20), async {
            while !held.contains_key(&route.history) {
                fixture.pump(&[route.history], &mut held).await?;
                tokio::task::yield_now().await;
            }
            Ok::<_, anyhow::Error>(())
        }).await??;
        let apply = held.remove(&route.history).context("committed apply")?;
        anyhow::ensure!(apply.ticket.position() == proposal.position);
        anyhow::ensure!(group.last_index()? >= proposal.position.index.get());
        anyhow::ensure!(
            group.initial_state()?.hard_state.commit == before.position().index.get(),
            "commit metadata forced an independent durability barrier before applied-root preparation"
        );
        anyhow::ensure!(group.group_manifest()?.as_ref() == Some(&before));
        anyhow::ensure!(matches!(fixture.runtimes[0].execution_authority(route.history, cell.clone()).await,
            Err(RuntimeError::NotReady)));

        if checkpoint_before_apply {
            // A real retained SQL proposal has committed, but its commit-only
            // hard state still belongs to the later applied-root sync. The
            // controller may checkpoint the held successor's preceding cut.
            let hard = group.initial_state()?.hard_state;
            let last = group.last_index()?;
            let suffix = group.entries(hard.commit + 1, last + 1, None, GetEntriesContext::empty(false))?;
            let pool = CellGroupCheckpointPool::new(checkpoint_fixture::limits())?;
            let checkpoint = pool.capture(&group, &apply.base)?.prepare_publication()?;
            fixture.runtimes[0]
                .checkpoint_before_apply(route.history, apply.ticket.clone(), checkpoint)
                .await?;
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    if let Err(error) = fixture.runtimes[0].status(route.history).await {
                        let completion = fixture.runtimes[0].close().await;
                        anyhow::bail!("checkpoint with deferred commit stopped runtime: {error:?}; {completion:?}");
                    }
                    if group.checkpoint_manifest()?.as_ref() == Some(&before) {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                Ok::<_, anyhow::Error>(())
            }).await??;
            anyhow::ensure!(group.initial_state()?.hard_state == hard,
                "local checkpoint published the successor's deferred commit");
            anyhow::ensure!(group.last_index()? == last,
                "local checkpoint changed the retained suffix");
            anyhow::ensure!(group.first_index()? == before.position().index.get() + 1);
            anyhow::ensure!(group.entries(hard.commit + 1, last + 1, None, GetEntriesContext::empty(false))? == suffix,
                "local checkpoint rewrote the retained suffix");
            anyhow::ensure!(group.group_manifest()?.as_ref() == Some(&before));
            anyhow::ensure!(matches!(fixture.runtimes[0].execution_authority(route.history, cell.clone()).await,
                Err(RuntimeError::NotReady)), "checkpoint granted successor execution authority");
        }

        // Exercise the production applier's sealed commit ticket, not only the
        // fixture's image builder. Preparation alone cannot publish the result.
        apply::install(&mut fixture, &cell, 0).await?;
        let (pool, applier) = fixture.appliers.get(&(0, route.history)).context("SQL applier")?;
        let next = pool.prepare_apply(applier, apply).await?;
        anyhow::ensure!(next.manifest().position() == proposal.position);
        anyhow::ensure!(group.group_manifest()?.as_ref() == Some(&before));
        // An ordinary committed mutation serves from its applied root. Its
        // root and the deferred commit stay volatile until one later flush.
        next.complete(&fixture.runtimes[0]).await?;
        let authority = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match fixture.runtimes[0].execution_authority(route.history, cell.clone()).await {
                    Err(RuntimeError::NotReady) => tokio::task::yield_now().await,
                    result => return result,
                }
            }
        }).await??;
        anyhow::ensure!(group.group_manifest()?.as_ref() == Some(&before),
            "lazy apply wrote its root");
        anyhow::ensure!(group.initial_state()?.hard_state.commit == before.position().index.get(),
            "lazy apply wrote its commit metadata");
        executor = fixture.cluster.domain.blocking(move || -> Result<_> {
            anyhow::ensure!(matches!(executor.finish(prior),
                Err(ExecutionError::Invalid("committed cell proposal/image"))),
                "producer settled with the previous root after its successor applied");
            Ok(executor)
        })?.await??;
        // The flush publishes root and commit through one held engine sync.
        let release = fixture.hold_flush(0).await?;
        let held_root = group.group_manifest()?.as_ref() == Some(&before);
        let held_commit = group.initial_state()?.hard_state.commit == before.position().index.get();
        drop(release);
        anyhow::ensure!(held_root && held_commit, "held root flush published root or commit");
        fixture.drive(Some(proposal.position.index)).await?;
        fixture.persist_roots(route.history).await?;
        anyhow::ensure!(group.initial_state()?.hard_state.commit == proposal.position.index.get());
        anyhow::ensure!(group.group_manifest()?.context("published root")?.position() == proposal.position);
        fixture.cluster.domain.blocking(move || -> Result<_> {
            let receipt = executor.finish(authority)?;
            anyhow::ensure!(receipt.receipt.result() == b"committed-result");
            executor.close()?;
            Ok(())
        })?.await??;
        Ok::<_, anyhow::Error>(())
    }).await.map_err(anyhow::Error::from).and_then(std::convert::identity);
    if work.is_err() {
        let root = std::mem::replace(&mut fixture.cluster._root, tempfile::tempdir()?);
        eprintln!(
            "retained commit metadata cluster disk: {}",
            root.keep().display()
        );
    }
    let cleanup = fixture.close().await;
    work?;
    cleanup
}

pub(crate) async fn foreign_ticket() -> Result<()> {
    let mut cluster = Cluster::new().await?;
    let work = tokio::time::timeout(Duration::from_secs(20), async {
        cluster.elect().await?;
        let route = cluster.birth.route().clone();
        let cell = history(&route, "commit-ticket")?;
        let bytes = images::image(None, "CREATE TABLE value(n); INSERT INTO value VALUES(1);")?;
        let cut = images::Cut::new(&[], &bytes, 0, true, false);
        // Ordinary enrollment retains its existing protocol barrier. The new
        // path applies to this leader's exact retained SQL preparation.
        cluster.voters[0]
            .owner
            .as_mut()
            .context("owner")?
            .propose(request(&route, cell.clone(), 1, &cut)?)?;
        cluster.drive(false).await?;
        let authority = cluster.voters[0]
            .owner
            .as_ref()
            .context("owner")?
            .execution_authority(&cell)?;
        let options = PrivateOptions {
            directory: cluster._root.path().join("private-commit-ticket"),
            host: cellule_ltx::LtxHost::new(
                || 10,
                |_| Ok(Duration::ZERO),
                |path| async move { std::fs::read(path) },
                |job| async move {
                    job();
                    Ok(())
                },
            ),
            sqlite_vfs: None,
            images: cluster.voters[0].images.clone(),
            query_services: cellule_ltx::generation::ReadServices {
                now_unix_millis: Arc::new(|| 10),
                fill_random: Arc::new(|bytes| bytes.fill(17)),
            },
            application_digest: route.schema_digest,
            limits: ExecutionLimits::default(),
        };
        let (executor, prepared) = cluster
            .domain
            .blocking(move || -> Result<_> {
                let mut executor = CellPrivateExecutor::open(options, authority)?;
                let CellStageOutcome::Prepared(prepared) =
                    executor.stage(cell_attempt(250)?, true, |tx| {
                        tx.execute("UPDATE value SET n=n+1", [])?;
                        Ok(b"ticket-result".to_vec())
                    })?
                else {
                    anyhow::bail!("new SQL preparation")
                };
                executor.mark_submitted(prepared.proposal())?;
                Ok((executor, prepared))
            })?
            .await??;
        for voter in &mut cluster.voters {
            voter.paused = true;
        }
        anyhow::ensure!(matches!(
            cluster.voters[0]
                .owner
                .as_mut()
                .context("owner")?
                .submit(prepared)?,
            CellSubmissionOutcome::Accepted(_)
        ));
        cluster.drive(false).await?;
        let original = cluster.voters[0]
            .held
            .as_ref()
            .context("local apply")?
            .clone();
        let mut foreign = original.clone();
        foreign.ticket = cluster.voters[1]
            .held
            .as_ref()
            .context("peer apply")?
            .ticket
            .clone();
        let voter = &mut cluster.voters[0];
        let group = voter.log.cell_group(&route.history)?;
        anyhow::ensure!(
            group.initial_state()?.hard_state.commit < original.entry.index,
            "foreign ticket control did not enter deferred-commit preparation"
        );
        let pool = CellGroupSqlPool::start(
            &voter.log,
            CellSqlLimits {
                workers: 1,
                queue_per_worker: 1,
                max_pending_cells: 1,
                group_pending_cells: 1,
                node_bytes: 1024 * 1024 * 1024,
                group_bytes: 512 * 1024 * 1024,
            },
        )?;
        let applier = CellGroupApplier::new(
            group,
            voter.pages.take().context("pages")?,
            CellGroupApplyImages::Materialized {
                images: voter.images.clone(),
                services: cellule_ltx::generation::ReadServices {
                    now_unix_millis: Arc::new(|| 10),
                    fill_random: Arc::new(|bytes| bytes.fill(17)),
                },
            },
            ManifestLimits::default(),
            GroupEntryLimits::default(),
            100,
        )?;
        let result = async {
            anyhow::ensure!(
                matches!(
                    pool.prepare_apply(&applier, foreign).await,
                    Err(ExecutionError::Invalid("group apply committed base"))
                ),
                "another engine's ticket authorized deferred-commit preparation"
            );
            let prepared = pool.prepare_apply(&applier, original).await?;
            anyhow::ensure!(
                prepared.manifest().position().index.get() > applier_group_commit(voter, &route)?
            );
            drop(prepared);
            Ok::<_, anyhow::Error>(())
        }
        .await;
        let cleanup = pool.close().await;
        drop(applier);
        result?;
        cleanup?;
        cluster.domain.blocking(move || executor.close())?.await??;
        Ok::<_, anyhow::Error>(())
    })
    .await
    .map_err(anyhow::Error::from)
    .and_then(std::convert::identity);
    if work.is_err() {
        let root = std::mem::replace(&mut cluster._root, tempfile::tempdir()?);
        eprintln!(
            "retained foreign commit ticket disk: {}",
            root.keep().display()
        );
    }
    let cleanup = cluster.close().await;
    work?;
    cleanup
}

fn applier_group_commit(voter: &Voter, route: &GroupRoute) -> Result<u64> {
    Ok(voter
        .log
        .cell_group(&route.history)?
        .initial_state()?
        .hard_state
        .commit)
}
