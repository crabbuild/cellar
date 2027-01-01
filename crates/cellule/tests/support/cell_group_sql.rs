// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The actual cell SQL producer on domain workers with three persisted voters.

use super::*;
use cellule_ltx::internal::{
    CacheLimits, ExtentId, ExtentManifest, ExtentRootReference, Geometry, ImageBinding, ImageRoot,
    NodeExtentStore, EXTENT_BYTES,
};
use cellule_ltx::stream_snapshot::{ScratchLimits, ScratchPool};

async fn accepted_sql(
    runtime: &CellGroupRuntime,
    prepared: &CellSqlPrepared,
) -> Result<CellGroupProposal> {
    match prepared.submit(runtime).await? {
        CellSqlSubmission::Accepted(accepted) => Ok(accepted),
        CellSqlSubmission::Rejected(_) => anyhow::bail!("unexpected capacity rejection"),
    }
}

async fn accepted_private(
    runtime: &CellGroupRuntime,
    prepared: &CellPreparedCommand,
) -> Result<CellGroupProposal> {
    match runtime.submit(prepared.clone()).await? {
        CellSubmissionOutcome::Accepted(accepted) => Ok(accepted),
        CellSubmissionOutcome::Rejected(_) => anyhow::bail!("unexpected private rejection"),
    }
}

fn cell_attempt(tag: u8) -> Result<CommandAttempt> {
    Ok(CommandAttempt {
        request: CommandRequest {
            id: CommandId::new(ClientId::new([81; 16])?, 1)?,
            operation: "cell.increment".into(),
            contract_digest: [6; 32],
            request_digest: [9; 32],
            durability: Durability::Quorum,
            retry_until_ms: 1000,
        },
        proposal: ProposalId::new([tag; 16])?,
        preview: ImageId::new([tag; 16])?,
        inputs: cellule::storage::CommandInputs {
            now_unix_millis: 10,
            random: [17; 32],
        },
    })
}

impl RuntimeCluster {
    async fn private_cell(&self, cell: &CellHistory) -> Result<CellPrivateExecutor> {
        let authority = self.runtimes[0]
            .execution_authority(self.cluster.birth.route().history, cell.clone())
            .await?;
        let options = self.cell_options(cell).await?;
        self.cluster
            .domain
            .blocking(move || match options {
                CellSqlOptions::Materialized(o) => CellPrivateExecutor::open(o, authority),
                CellSqlOptions::Extents(o) => {
                    let workspace = o
                        .images
                        .create_workspace(
                            cell_image_history_digest(&authority.cell().version.history),
                            RootPrivateOptions::workspace_bounds(o.limits)?,
                        )
                        .map_err(|e| ExecutionError::Storage(e.into()))?;
                    CellPrivateExecutor::open_rooted(
                        RootPrivateOptions {
                            workspace,
                            host: o.host,
                            sqlite_vfs: o.sqlite_vfs,
                            images: o.images,
                            query_services: o.query_services,
                            application_digest: o.application_digest,
                            limits: o.limits,
                            cache_directory: o.cache_directory,
                            cache_pool: o.cache_pool,
                            cache: o.cache,
                        },
                        authority,
                    )
                }
            })?
            .await?
            .map_err(Into::into)
    }

    async fn cell_options(&self, cell: &CellHistory) -> Result<CellSqlOptions> {
        self.cell_options_at(cell, 0).await
    }

    async fn cell_options_at(&self, cell: &CellHistory, node: usize) -> Result<CellSqlOptions> {
        sql_options(
            &self.cluster.domain,
            self.cluster
                ._root
                .path()
                .join(format!("private-{node}-{}", cell.cell.as_str())),
            self.cluster.voters[node].images.clone(),
            self.cluster.voters[node].extents.clone(),
            self.cluster.birth.route().schema_digest,
        )
        .await
    }
}

/// Fixture SQL options for one node's private execution directory.
async fn sql_options(
    domain: &ExecutionDomain,
    directory: std::path::PathBuf,
    images: GenerationStore,
    extents: Option<NodeExtentStore>,
    application_digest: [u8; 32],
) -> Result<CellSqlOptions> {
    let options = PrivateOptions {
        directory,
        host: cellule_ltx::LtxHost::new(
            || 10,
            |_| Ok(Duration::ZERO),
            |path| async move { std::fs::read(path) },
            |job| async move {
                job();
                Ok(())
            },
        )
        .with_filesystem(Arc::new(DirectFileSystem)),
        sqlite_vfs: None,
        images,
        query_services: cellule_ltx::generation::ReadServices {
            now_unix_millis: Arc::new(|| 10),
            fill_random: Arc::new(|bytes| bytes.fill(17)),
        },
        application_digest,
        limits: ExecutionLimits::default(),
    };
    domain
        .blocking(move || -> Result<_> {
            if let Some(store) = extents {
                let rooted = CellSqlRootOptions {
                    host: options.host,
                    sqlite_vfs: None,
                    images: store,
                    query_services: options.query_services,
                    application_digest: options.application_digest,
                    limits: options.limits,
                    cache_directory: options.directory.with_extension("cache"),
                    cache_pool: ScratchPool::new(ScratchLimits {
                        max_bytes: 2 * EXTENT_BYTES,
                        max_files: 2,
                    })?,
                    cache: CacheLimits {
                        max_cached_bytes: EXTENT_BYTES,
                        max_cached_extents: 1,
                    },
                };
                Ok(CellSqlOptions::Extents(rooted))
            } else {
                Ok(CellSqlOptions::Materialized(options))
            }
        })?
        .await?
}

async fn enrolled_sql_cells(
    rooted: bool,
) -> Result<(RuntimeCluster, GroupRoute, CellHistory, CellHistory)> {
    Box::pin(enroll_sql_cells(
        RuntimeCluster::new().await?,
        rooted,
        Arc::new(DirectFileSystem),
    ))
    .await
}

async fn enroll_sql_cells(
    fixture: RuntimeCluster,
    rooted: bool,
    filesystem: Arc<dyn cellule_ltx::FileSystem>,
) -> Result<(RuntimeCluster, GroupRoute, CellHistory, CellHistory)> {
    enroll_sql_cells_with_admission(fixture, rooted, filesystem, false).await
}

// With two workers, every selected cell shares a worker with the others
// while the group's apply can still finish. Derive placement using the
// same inputs as CellGroupSqlPool rather than relying on fixed names.
const ISOLATED_SQL_WORKERS: usize = 2;

fn cell_away_from_apply(route: &GroupRoute, prefix: &str) -> Result<String> {
    use sha2::{Digest, Sha256};

    let worker = |hash: [u8; 32]| -> Result<u64> {
        Ok(u64::from_le_bytes(hash[..8].try_into()?) % ISOLATED_SQL_WORKERS as u64)
    };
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
    for n in 0..64 {
        let name = format!("{prefix}-{n}");
        if worker(cell_image_history_digest(&history(route, &name)?))? != apply_worker {
            return Ok(name);
        }
    }
    anyhow::bail!("no {prefix} cell away from the apply worker")
}

async fn enroll_sql_cells_with_admission(
    fixture: RuntimeCluster,
    rooted: bool,
    filesystem: Arc<dyn cellule_ltx::FileSystem>,
    serialized: bool,
) -> Result<(RuntimeCluster, GroupRoute, CellHistory, CellHistory)> {
    enroll_named_sql_cells(fixture, rooted, filesystem, serialized, ["sql-a", "sql-b"]).await
}

async fn enroll_named_sql_cells(
    mut fixture: RuntimeCluster,
    rooted: bool,
    filesystem: Arc<dyn cellule_ltx::FileSystem>,
    serialized: bool,
    names: [&str; 2],
) -> Result<(RuntimeCluster, GroupRoute, CellHistory, CellHistory)> {
    let route = fixture.cluster.birth.route().clone();
    if rooted {
        let open = if serialized {
            NodeExtentStore::open_serialized
        } else {
            NodeExtentStore::open
        };
        for (n, voter) in fixture.cluster.voters.iter_mut().enumerate() {
            voter.extents = Some(open(
                fixture.cluster._root.path().join(format!("rooted-{n}")),
                filesystem.clone(),
                Default::default(),
            )?);
        }
    }

    fixture.runtimes[0].campaign(route.history).await?;
    fixture.drive(None).await?;
    let a = history(&route, names[0])?;
    let b = history(&route, names[1])?;
    let c = history(&route, "sql-c")?;
    for cell in [&a, &b, &c] {
        let bytes = images::image(None, "CREATE TABLE value(n); INSERT INTO value VALUES (0);")?;
        let cut = images::Cut::new(&[], &bytes, 0, true, false);
        let bytes = if rooted {
            let manifest = ExtentManifest::new(
                ImageBinding {
                    history: cell_image_history_digest(cell),
                    schema: route.schema_digest,
                    epoch: cut.result.epoch,
                    txid: cut.result.txid.0,
                    checksum: cut.result.checksum,
                },
                Geometry::new(cut.result.page_size, cut.result.length)?,
                &bytes
                    .chunks(EXTENT_BYTES as usize)
                    .map(ExtentId::of)
                    .collect::<std::result::Result<Vec<_>, _>>()?,
            )?;
            let encoded = request(&route, cell.clone(), 1, &cut)?;
            let mut entry = CellGroupEntry::decode(&encoded, &route, GroupEntryLimits::default())?;
            let GroupCommand::Enroll { image, .. } = &mut entry.command else {
                anyhow::bail!("enrollment")
            };
            image.commitment = ImageCommitment::Extents(ExtentRootReference::new(
                manifest.root(),
                manifest.encode()?.len().try_into()?,
            )?);
            entry.encode(&route, GroupEntryLimits::default())?
        } else {
            request(&route, cell.clone(), 1, &cut)?
        };
        let proposed = fixture.runtimes[0].propose(route.history, bytes).await?;
        fixture.drive(Some(proposed.position.index)).await?;
    }
    Ok((fixture, route, a, b))
}

pub(super) async fn cell_receipts(rooted: bool) -> Result<()> {
    let (mut fixture, route, a, b) = enrolled_sql_cells(rooted).await?;
    assert!(matches!(
        fixture.runtimes[1]
            .execution_authority(route.history, a.clone())
            .await,
        Err(RuntimeError::NotLeader)
    ));
    let mut wrong = a.clone();
    wrong.incarnation = IncarnationId::new([99; 16])?;
    assert!(fixture.runtimes[0]
        .execution_authority(route.history, wrong)
        .await
        .is_err());
    let mut ea = fixture.private_cell(&a).await?;
    let mut eb = fixture.private_cell(&b).await?;
    let (ea_out, pa) = fixture
        .cluster
        .domain
        .blocking(move || -> Result<_> {
            let CellStageOutcome::Prepared(prepared) = ea.stage(cell_attempt(82)?, true, |tx| {
                tx.execute("UPDATE value SET n=n+1", [])?;
                Ok(b"a-result".to_vec())
            })?
            else {
                anyhow::bail!("new A receipt")
            };
            ea.mark_submitted(prepared.proposal())?;
            Ok((ea, prepared))
        })?
        .await??;
    ea = ea_out;
    let (eb_out, pb) = fixture
        .cluster
        .domain
        .blocking(move || -> Result<_> {
            let CellStageOutcome::Prepared(prepared) = eb.stage(cell_attempt(83)?, true, |tx| {
                tx.execute("UPDATE value SET n=n+7", [])?;
                Ok(b"b-result".to_vec())
            })?
            else {
                anyhow::bail!("new B receipt")
            };
            eb.mark_submitted(prepared.proposal())?;
            Ok((eb, prepared))
        })?
        .await??;
    eb = eb_out;
    // Both use the same client/sequence, but B's committed image cannot settle A.
    let proposed = accepted_private(&fixture.runtimes[0], &pb).await?;
    fixture.drive(Some(proposed.position.index)).await?;
    let cb = fixture.runtimes[0]
        .execution_authority(route.history, b.clone())
        .await?;
    let (ea_out, eb_out) = fixture
        .cluster
        .domain
        .blocking(move || -> Result<_> {
            assert!(ea.finish(cb).is_err());
            assert!(matches!(
                ea.stage(cell_attempt(84)?, true, |_| panic!("unresolved A callback")),
                Err(ExecutionError::Busy)
            ));
            Ok((ea, eb))
        })?
        .await??;
    ea = ea_out;
    eb = eb_out;
    // A prepared before B committed remains valid because its own base is unchanged.
    let proposed = accepted_private(&fixture.runtimes[0], &pa).await?;
    fixture.drive(Some(proposed.position.index)).await?;
    let ca = fixture.runtimes[0]
        .execution_authority(route.history, a.clone())
        .await?;
    let cb = fixture.runtimes[0]
        .execution_authority(route.history, b.clone())
        .await?;
    fixture
        .cluster
        .domain
        .blocking(move || -> Result<()> {
            let ra = ea.finish(ca)?;
            let rb = eb.finish(cb)?;
            assert_eq!(ra.receipt.result(), b"a-result");
            assert_eq!(rb.receipt.result(), b"b-result");
            assert_eq!(ra.version.sequence.get(), 2);
            assert_eq!(rb.version.sequence.get(), 2);
            assert_ne!(ra.version.history, rb.version.history);
            ea.close()?;
            eb.close()?;
            Ok(())
        })?
        .await??;
    fixture.persist_roots(route.history).await?;
    for (cell, expected, value) in [
        (&a, b"a-result".as_slice(), 1),
        (&b, b"b-result".as_slice(), 7),
    ] {
        let mut executor = fixture.private_cell(cell).await?;
        let expected = expected.to_vec();
        fixture
            .cluster
            .domain
            .blocking(move || -> Result<()> {
                let CellStageOutcome::Duplicate(receipt) =
                    executor.stage(cell_attempt(85)?, false, |_| {
                        panic!("receipt retry must not execute callback")
                    })?
                else {
                    anyhow::bail!("missing duplicate")
                };
                assert_eq!(receipt.receipt.result(), expected);
                executor.close()?;
                Ok(())
            })?
            .await??;
        for voter in &fixture.cluster.voters {
            let marker = voter
                .log
                .cell_group(&route.history)?
                .group_manifest()?
                .context("selected root")?;
            let leaf = voter
                .tree
                .get(
                    voter.pages.as_ref().context("fixture page owner")?,
                    marker.root(),
                    &cell.cell,
                )?
                .context("selected cell")?;
            let query = match leaf.version.image.commitment {
                CellImageCommitment::Materialized(digest) => {
                    let pin = voter.images.adopt(
                        image_id(cell, 2)?,
                        ImageState {
                            epoch: leaf.version.image.epoch,
                            txid: TXID(leaf.version.image.txid),
                            checksum: leaf.version.image.checksum,
                            digest,
                            length: leaf.geometry.length,
                            page_size: leaf.geometry.page_size,
                        },
                    )?;
                    cellule_ltx::generation::open_immutable(
                        pin,
                        cellule_ltx::generation::ReadServices {
                            now_unix_millis: Arc::new(|| 10),
                            fill_random: Arc::new(|b| b.fill(17)),
                        },
                    )?
                }
                CellImageCommitment::Extents {
                    root,
                    manifest_bytes,
                } => {
                    let store = voter.extents.as_ref().context("rooted store")?;
                    let view = store.open_root(ExtentRootReference::new(
                        ImageRoot::from_bytes(root),
                        manifest_bytes,
                    )?)?;
                    let cache = fixture
                        .cluster
                        ._root
                        .path()
                        .join(format!("verify-{}", cell.cell.as_str()));
                    std::fs::create_dir_all(&cache)?;
                    cellule_ltx::internal::open_extent_image(
                        view.image(
                            cache,
                            ScratchPool::new(ScratchLimits {
                                max_bytes: 2 * EXTENT_BYTES,
                                max_files: 2,
                            })?,
                            CacheLimits {
                                max_cached_bytes: EXTENT_BYTES,
                                max_cached_extents: 1,
                            },
                        )?,
                        cellule_ltx::generation::ReadServices {
                            now_unix_millis: Arc::new(|| 10),
                            fill_random: Arc::new(|b| b.fill(17)),
                        },
                    )?
                }
            };
            let observed: i64 = query
                .connection()
                .query_row("SELECT n FROM value", [], |r| r.get(0))?;
            assert_eq!(observed, value);
        }
    }
    let stale = fixture.runtimes[0]
        .execution_authority(route.history, a.clone())
        .await?;
    let mut executor = fixture.private_cell(&a).await?;
    let (entered, started) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::sync_channel(1);
    let physical = fixture.cluster.domain.blocking(move || -> Result<()> {
        let mut attempt = cell_attempt(86)?;
        attempt.request.id = CommandId::new(ClientId::new([81; 16])?, 2)?;
        let result = executor.stage(attempt, true, |tx| {
            tx.execute("UPDATE value SET n=n+100", [])?;
            let _ = entered.send(());
            wait.recv()?;
            Ok(b"must-not-escape".to_vec())
        });
        assert!(matches!(
            result,
            Err(ExecutionError::Refused(
                cellule_logic::consensus::CommandFailure::Unavailable
            ))
        ));
        executor.close()?;
        Ok(())
    })?;
    tokio::time::timeout(Duration::from_secs(5), started).await??;
    fixture.runtimes[0].close().await?;
    assert!(stale.check().is_err());
    release.send(())?;
    physical.await??;
    let marker = fixture.cluster.voters[0]
        .log
        .cell_group(&route.history)?
        .group_manifest()?
        .context("selected root")?;
    let leaf = fixture.cluster.voters[0]
        .tree
        .get(
            fixture.cluster.voters[0]
                .pages
                .as_ref()
                .context("fixture page owner")?,
            marker.root(),
            &a.cell,
        )?
        .context("selected cell")?;
    assert_eq!(leaf.version, stale.cell().version);
    drop(stale);
    fixture.close().await
}

#[path = "cell_group_sql_pool.rs"]
mod pool;

#[path = "cell_group_sql_settlement_delivery.rs"]
mod settlement_delivery;

pub(super) async fn settlement_delivery(rooted: bool, reconcile: bool) -> Result<()> {
    settlement_delivery::qualify(rooted, reconcile).await
}

pub(super) async fn pool_admission(rooted: bool) -> Result<()> {
    pool::admission(rooted).await
}

pub(super) async fn admission_refusal_observations(rooted: bool) -> Result<()> {
    pool::node_and_callback(rooted).await
}

pub(super) async fn workspace_refusal_observations() -> Result<()> {
    pool::private_workspace().await
}

#[path = "cell_group_sql_reconcile.rs"]
mod reconciliation;

#[path = "cell_group_sql_enrollment.rs"]
mod enrollment;

pub(super) async fn initialize_cells(rooted: bool) -> Result<()> {
    enrollment::concurrent(rooted).await
}

pub(super) async fn owned_workspace_barriers() -> Result<()> {
    enrollment::owned_workspace_barriers().await
}

pub(super) async fn materialized_scratch_barriers() -> Result<()> {
    enrollment::materialized_scratch_barriers().await
}

pub(super) async fn recover_initialization(rooted: bool) -> Result<()> {
    enrollment::recovery(rooted).await
}

pub(super) async fn reconcile_producers(rooted: bool) -> Result<()> {
    reconciliation::reconcile(rooted).await
}

pub(super) async fn reconcile_refusals(rooted: bool) -> Result<()> {
    reconciliation::refusals(rooted).await
}

#[path = "cell_group_sql_receipt_reuse.rs"]
mod receipt_reuse;

#[path = "cell_group_sql_retirement.rs"]
mod retirement;

#[path = "cell_group_sql_checkpoint_retirement.rs"]
mod checkpoint_retirement;

#[path = "cell_group_sql_s3_checkpoint_retirement.rs"]
mod s3_checkpoint_retirement;

pub(super) async fn s3_checkpoint_retirement_progress(
    store: Arc<object_store::memory::InMemory>,
    stop: bool,
) -> Result<()> {
    Box::pin(s3_checkpoint_retirement::progress(store, stop)).await
}

pub(super) async fn checkpoint_retirement_progress(
    store: Arc<object_store::memory::InMemory>,
) -> Result<()> {
    Box::pin(checkpoint_retirement::progress(store)).await
}

pub(super) async fn preview_retirement_progress(
    reconcile: bool,
    store: Arc<object_store::memory::InMemory>,
) -> Result<()> {
    Box::pin(retirement::progress(reconcile, store)).await
}

pub(super) async fn warm_writer_reuse() -> Result<()> {
    Box::pin(retirement::warm_writer_reuse()).await
}

pub(super) async fn reconcile_captured_receipt(
    rooted: bool,
    store: Arc<object_store::memory::InMemory>,
) -> Result<()> {
    Box::pin(receipt_reuse::reconcile(rooted, store)).await
}

#[path = "cell_group_sql_submission.rs"]
mod submission;

pub(super) async fn submission_rejections(rooted: bool) -> Result<()> {
    submission::rejections(rooted).await
}

pub(super) async fn queued_submissions(rooted: bool, read_between: bool) -> Result<()> {
    submission::queued(rooted, read_between, 256).await
}

pub(super) async fn bounded_queued_submissions(rooted: bool) -> Result<()> {
    submission::queued(rooted, false, 3).await
}

#[path = "cell_group_sql_reads.rs"]
mod reads;

pub(crate) use reads::{
    authority_during_callback, change_reads, coherent as coherent_reads, cohort_invalidated,
    cohort_reads, follower_linearizable, leader_read_retry, lease_reads,
    lifecycle as query_lifecycle, recent_source_reads, unapplied_cell_reads,
};

#[path = "cell_group_sql_apply.rs"]
pub(super) mod apply;

#[path = "cell_group_sql_prepared_image.rs"]
mod prepared_image;

pub(super) async fn prepared_image_reuse(rooted: bool) -> Result<()> {
    Box::pin(prepared_image::reuse(rooted)).await
}
pub(crate) use apply::apply_images;
#[path = "cell_group_sql_pipeline.rs"]
mod pipeline;
pub(crate) use apply::committed_apply_reuses_verified_preview;
pub(crate) use pipeline::unrelated_mutation as pipeline_unrelated_mutation;

#[path = "cell_group_commit_publication.rs"]
mod commit_publication;
pub(crate) use commit_publication::append_during_settlement;
pub(crate) use commit_publication::follower as follower_commit_metadata_publication;
pub(crate) use commit_publication::foreign_ticket as foreign_commit_ticket;
pub(crate) use commit_publication::run as commit_metadata_publication;
pub(crate) use commit_publication::with_checkpoint as commit_metadata_checkpoint;

#[path = "cell_group_prepared_apply.rs"]
mod prepared_apply;
pub(crate) use prepared_apply::{
    owned_image_recheck_guards, verified_preparation_handoff, PreparationCase,
};

#[path = "cell_group_sql_apply_faults.rs"]
mod apply_faults;
pub(crate) use apply_faults::physical::{FaultFileSystem, Faults};
pub(crate) use apply_faults::{
    cancellation as apply_cancellation, deferred_failure as deferred_apply_failure,
    failure as apply_failure,
};

#[path = "cell_group_sql_apply_recovery.rs"]
mod apply_recovery;
pub(crate) use apply_recovery::recover as recover_apply;

#[path = "cell_group_sql_registered.rs"]
mod registered;
pub(crate) use registered::commands as registered_commands;
pub(crate) use registered::disposable_directory;

#[path = "cell_group_sql_registered_queries.rs"]
mod registered_queries;
pub(crate) use registered_queries::queries as registered_queries;

#[path = "cell_group_sql_warm_readers.rs"]
mod warm_readers;
pub(crate) use warm_readers::reuse as warm_reader_reuse;

#[path = "cell_group_sql_read_capacity.rs"]
mod read_capacity;
pub(crate) use read_capacity::run as joined_query_capacity;

#[path = "cell_group_sql_dispatch.rs"]
mod dispatch;
pub(crate) use dispatch::routed as routed_queries;

#[path = "cell_group_sql_command_dispatch.rs"]
mod command_dispatch;
pub(crate) use command_dispatch::commands as routed_commands;
#[path = "cell_group_sql_callback_gate.rs"]
mod callback_gate;

#[path = "cell_group_sql_pending.rs"]
mod pending;
pub(crate) use pending::{late_submitted_mark, pending_progress, stale_pending_progress};
#[path = "cell_group_sql_rpc_pending.rs"]
mod rpc_pending;
pub(crate) use rpc_pending::rpc_checkpoint_pending_progress;

#[path = "cell_group_controller_archive.rs"]
#[allow(dead_code, unused_imports)]
mod archive_controller;
#[path = "cell_group_s3_commands.rs"]
#[allow(dead_code)]
mod s3_commands;
#[path = "cell_group_s3_response.rs"]
// Selected by the archive-controller target; sibling targets share this SQL fixture.
#[allow(dead_code)]
mod s3_response;
#[allow(unused_imports)]
pub(crate) use s3_commands::{
    archive_dependencies, archive_hot_cell_tail_bound, archive_progress_wakes_commands,
    enrollment_output_during_apply, follower_acquires_published_prefix,
    follower_bootstraps_first_prefix, full_backend_outage, output_during_apply, output_progress,
    peer_connection_idle, quiet_archive_preserves_background_cadence,
    retirement_coalesces_next_archive_intent, s3_background_capacity_cadence, s3_capacity_release,
    s3_commands, s3_deadline, s3_enrollment, s3_enrollment_deadline,
    s3_evicted_receipt_ignores_unarchived_sibling,
    s3_foreground_progresses_during_background_publication,
    s3_foreground_receipt_precedes_queued_background_archive,
    s3_idle_observation_reuses_verification, s3_incremental_cut,
    s3_late_receipt_uses_completed_verification, s3_missing_sibling, s3_namespace_minimum,
    s3_newer_receipt_bypasses_inflight_maintenance, s3_payload_capacity_release,
    s3_receipt_deadline, s3_receipt_failures, s3_receipt_minimums, s3_receipt_observations,
    s3_remote_deadlines, s3_remote_outputs, s3_remote_receipt_reconciliation,
    s3_remote_slow_delivery, s3_replays_from_peer_archive, s3_response_precedes_hold_retirement,
    s3_unrelated_publication_precedes_held_retirement,
};
#[allow(unused_imports)]
pub(crate) use s3_response::unproved_s3_responses;
#[path = "cell_group_controller.rs"]
mod controller;
#[path = "cell_group_idle_cache.rs"]
mod idle_cache;
pub(crate) use idle_cache::{cleanup_failure_retains_outcome, idle_cache_reopens_exact_base};
#[path = "cell_group_effects.rs"]
mod effects;
#[path = "cell_group_outbox_effects.rs"]
mod outbox_effects;
#[allow(unused_imports)]
pub(crate) use archive_controller::{
    archive_checkpoint_frontier, archive_controller_publish, archive_controller_reconcile,
    archive_controller_tail_rollover, archived_groups_reclaim_independently,
    busy_groups_reclaim_from_a_shared_pool, payload_read_failure, PayloadFailure,
};
#[allow(unused_imports)]
pub(crate) use archive_controller::{
    archive_controller_payload_outage, archive_controller_publish_store,
    archive_controller_reconcile_store, archive_controller_reservation_recovery,
    archive_reservation_renews_known_superseded_intent,
    archive_reservation_retries_from_durable_intent, archive_retirement_joins_next_intent,
};
pub(crate) use effects::{alarms_without_clients, hot_and_cold_alarms, shutdown_joins_alarm};
pub(crate) use outbox_effects::{
    identity_across_bindings as effect_identity_across_bindings,
    leader_change as effect_leader_change, lost_reply as effect_lost_reply,
    s3_lost_reply as effect_s3_lost_reply, shutdown as effect_delivery_shutdown,
};
#[path = "cell_group_controller_commands.rs"]
mod controller_commands;
pub(crate) use controller::{
    controller_apply_faults, controller_close, controller_owners, controller_replication,
};
pub(crate) use controller_commands::{
    background_admission, capacity_queue_refusal, capacity_terminal_refusals,
    capacity_wait_shutdown, command_admission_starts_before_poll, command_waits_for_apply,
    command_waits_for_capacity, owned_command_failure, owned_commands, sealed_deadline_refusal,
};

pub(super) async fn commands_over_tcp(rooted: bool) -> Result<()> {
    Box::pin(command_dispatch::commands_with_transport(rooted, true)).await
}

#[path = "cell_group_controller_enrollment.rs"]
mod controller_enrollment;
pub(crate) use controller_enrollment::{
    enrollment_authority_loss_keeps_controller_alive, enrollment_requires_registration,
    owned_enrollment, owned_enrollment_failure,
};

#[path = "cell_group_remote_queries.rs"]
mod remote_queries;
pub(crate) use remote_queries::{
    remote_execution_deadlines, remote_follower_reads, remote_queries, remote_query_lifecycle,
};

#[path = "cell_group_query_origins.rs"]
mod query_origins;
pub(crate) use query_origins::{
    nonmember_controller_queries, nonmember_queries, nonmember_query_revocation,
};

#[path = "cell_group_dispatch_cache_execution.rs"]
mod dispatch_cache_execution;
pub(crate) use dispatch_cache_execution::cached_dispatch_execution;

#[path = "cell_group_remote_commands.rs"]
mod remote_commands;
pub(crate) use remote_commands::{
    remote_command_lifecycle, remote_command_receipt_limits, remote_command_receipt_reconciliation,
    remote_commands,
};

#[path = "cell_group_remote_enrollment.rs"]
mod remote_enrollment;
pub(crate) use remote_enrollment::{
    remote_enrollment, remote_enrollment_lifecycle, remote_enrollment_writer_contention,
};

#[path = "cell_group_receipt_lookup.rs"]
mod receipt_lookup;
pub(crate) use receipt_lookup::{
    receipt_lookup_cancelled, receipt_lookup_ingress, receipt_lookup_pending,
};

#[path = "cell_group_registration.rs"]
mod registration;
pub(crate) use registration::{
    registration_close, registration_live, registration_recovery, registration_refusals,
};

#[path = "cell_group_quarantine.rs"]
mod quarantine;
pub(crate) use quarantine::{
    group_quarantine_retains_producer_and_serves_healthy_group,
    shared_engine_sync_failure_still_stops_all_groups,
};

#[path = "cell_group_provision.rs"]
mod provision;
pub(crate) use provision::{
    provisioning_coalesces_and_serves, provisioning_joins_cancelled_close,
    provisioning_recovers_selected_roots, provisioning_refusals_preserve_healthy_group,
    provisioning_retries_retained_owner,
};

#[path = "cell_group_controller_checkpoints.rs"]
mod controller_checkpoints;
pub(crate) use controller_checkpoints::{
    automatic_checkpoints, checkpoint_during_apply, checkpoints_relieve_a_filling_log,
    checkpoints_relieve_the_election_reserve, controller_checkpoint_shutdown,
};

#[path = "cell_group_completion_pressure.rs"]
mod completion_pressure;
pub(crate) use completion_pressure::checkpoint_completion_pressure;

#[path = "cell_group_repair_load.rs"]
mod repair_load;
pub(crate) use repair_load::repair_budget_under_load;

#[path = "cell_group_checkpoint_fairness.rs"]
mod checkpoint_fairness;
pub(crate) use checkpoint_fairness::concurrent_checkpoints;

#[path = "cell_group_membership.rs"]
mod membership;
pub(crate) use membership::{
    membership_delivery_fence, membership_lifecycle, membership_physical_delivery_fence,
    membership_quorum_floor, membership_quorum_followers,
    membership_read_retries_without_unrelated_work, membership_sync,
    outgoing_handoff_preserves_term, outgoing_voter_cannot_campaign,
};

#[path = "cell_group_seed.rs"]
mod seed;
pub(crate) use seed::{seed_minority, seed_source};

#[path = "cell_group_seed_install.rs"]
mod seed_install;
pub(crate) use seed_install::seed_install;

#[path = "cell_group_seed_receiver.rs"]
mod seed_receiver;
pub(crate) use seed_receiver::seed_receiver_faults;

#[path = "cell_group_seed_persistence.rs"]
mod seed_persistence;
pub(crate) use seed_persistence::{seed_persistence, seed_transfer_revocation};

#[path = "cell_group_seed_crash.rs"]
mod seed_crash;
pub(crate) use seed_crash::{seed_crash, seed_process_fixture};

#[path = "cell_group_crash_fixture.rs"]
mod crash_fixture;
#[path = "cell_group_settlement_crash.rs"]
mod settlement_crash;
pub(crate) use settlement_crash::{
    child as root_settlement_crash_child, run as root_settlement_crash,
};
#[path = "cell_group_membership_crash.rs"]
mod membership_crash;
pub(crate) use membership_crash::{membership_crash, membership_process_fixture};
#[path = "cell_group_enrollment_crash.rs"]
mod enrollment_crash;
#[path = "cell_group_retained_cluster.rs"]
mod retained_cluster;
pub(crate) use enrollment_crash::{enrollment_crash, enrollment_process_fixture};

#[path = "cell_group_node_reclaim.rs"]
mod node_reclaim;
pub(crate) use node_reclaim::shared_inventory;

pub(crate) use seed_crash::seed_retry;

#[path = "cell_group_log_retention.rs"]
mod log_retention;
pub(super) use log_retention::retained_log_admission;

#[allow(unused_imports)]
pub(crate) use archive_controller::physical_log_reclamation;

#[path = "cell_group_host.rs"]
mod namespace_host;
pub(crate) use namespace_host::{
    local_primitives as host_local_primitives, many_cells as host_many_cells,
    query_shutdown as host_query_shutdown,
    registration_and_deadline as host_registration_and_deadline,
};

#[path = "cell_group_query_refresh.rs"]
mod query_refresh;
#[path = "cell_group_query_routing.rs"]
mod query_routing;
pub(crate) use query_refresh::automatic_queries_finish_catalog_refresh;
pub(crate) use query_routing::{
    automatic_queries_keep_first_progress, automatic_queries_leave_blocked_local,
    controller_routed_queries, expired_replica_queries_report_their_deadline,
};

pub(crate) use submission::{prepared_prefetch, PrefetchCheck};

pub(crate) use submission::late_committed_prefetch;

pub(crate) use submission::uncommitted_prefetch;
