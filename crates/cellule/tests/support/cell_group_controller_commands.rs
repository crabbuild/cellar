// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Response lifetimes through real TLS, Raft Engine, SQLite and physical apply.
use super::apply_faults::physical;
use super::*;
use cellule::raft::hosting::{VersionKeys, VersionSigningKey};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Mutex,
};

#[path = "cell_group_background_admission.rs"]
mod background;
pub(crate) use background::run as background_admission;
#[path = "cell_group_command_readiness.rs"]
mod readiness;
pub(crate) use readiness::run as command_waits_for_apply;
#[path = "cell_group_command_capacity.rs"]
mod capacity;
pub(crate) use capacity::run as command_waits_for_capacity;
#[path = "cell_group_deadline_refusal.rs"]
mod deadline_refusal;
pub(crate) use capacity::{
    queue_refusal as capacity_queue_refusal, shutdown as capacity_wait_shutdown,
    terminal_refusals as capacity_terminal_refusals,
};
use cellule::raft::verification::cell_groups::{dispatch_fault, DispatchFault};
pub(crate) use deadline_refusal::run as sealed_deadline_refusal;

async fn wait_for(mut predicate: impl AsyncFnMut() -> Result<bool>) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(15), async {
        while !predicate().await? {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

pub(super) async fn invocation(
    dispatcher: &CellGroupDispatcher,
    class: &RaftClass,
    cell: &CellHistory,
    timeout: Duration,
    retry_until_ms: u64,
) -> Result<CellCommandInvocation> {
    Ok(dispatcher
        .command(
            cell.clone(),
            CellCommandRequest {
                id: CommandId::new(ClientId::new([188; 16])?, 1)?,
                contract: class.contract("Add").context("Add")?,
                input: b"owned".to_vec(),
                durability: Durability::Quorum,
                retry_until_ms,
            },
            CellRoutingLimits {
                timeout,
                max_attempts: 4,
            },
            None,
        )
        .await?)
}

pub(crate) async fn command_admission_starts_before_poll() -> Result<()> {
    for rooted in [false, true] {
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = calls.clone();
        let class = Arc::new(RaftClass::new("Counter", 1, [81; 32])?.command(
            "Add",
            [82; 32],
            move |_, _| {
                counted.fetch_add(1, Ordering::SeqCst);
                Ok(Vec::new())
            },
        )?);
        let (mut fixture, route, cell, _) = Box::pin(registered::setup(rooted, &class)).await?;
        let controllers = controller::start_with_limits(&mut fixture, controller::limits()).await?;
        let pool = fixture.appliers[&(0, route.history)].0.clone();
        let dispatcher = CellGroupDispatcher::new(
            &fixture.cluster.domain,
            fixture.cluster.directory.clone(),
            class.clone(),
            super::remote_queries::keys(89)?,
            CellDispatchLimits {
                max_cached_routes: 1,
                route_cache_bytes: 8192,
                max_invocations: 1,
                retained_bytes: 64 * 1024,
                max_input_bytes: 1024,
            },
        )?;
        let request = CellCommandRequest {
            id: CommandId::new(ClientId::new([188; 16])?, 1)?,
            contract: class.contract("Add").context("Add")?,
            input: b"unpolled".to_vec(),
            durability: Durability::Quorum,
            retry_until_ms: u64::MAX,
        };
        let limits = CellRoutingLimits {
            timeout: Duration::from_millis(40),
            max_attempts: 1,
        };
        let pending = dispatcher.command(cell.clone(), request.clone(), limits, None);
        assert_eq!(
            dispatcher.usage().1,
            1,
            "unpolled construction retains admission"
        );
        let refused = dispatcher
            .command(cell.clone(), request.clone(), limits, None)
            .await
            .err()
            .context("unpolled construction exhausts admission")?;
        assert!(!refused.ambiguous);
        assert!(matches!(
            dispatch_fault(refused.cause.as_ref()),
            Some(DispatchFault::Runtime(RuntimeError::Overloaded))
        ));
        tokio::time::sleep(Duration::from_millis(60)).await;
        let expired = pending
            .await
            .err()
            .context("construction keeps original deadline")?;
        assert!(!expired.ambiguous);
        assert!(matches!(
            dispatch_fault(expired.cause.as_ref()),
            Some(DispatchFault::Routing(CellRoutingError {
                reason: CellRoutingFailure::Deadline,
                ..
            }))
        ));
        assert_eq!(dispatcher.usage().1, 0);
        let cancelled = dispatcher.command(cell, request, limits, None);
        assert_eq!(dispatcher.usage().1, 1);
        drop(cancelled);
        assert_eq!(dispatcher.usage().1, 0);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(pool.usage()?.active_cells, 0);
        for controller in &controllers {
            controller.close().await?;
        }
        drop(controllers);
        fixture.close().await?;
    }
    Ok(())
}

// phase=0 holds callback execution; phase=1 holds the committed manifest write.
// mode=0 disconnects, mode=1 expires the response, mode=2 cancels node close.
pub(crate) async fn owned_commands(phase: u8, mode: u8) -> Result<()> {
    for rooted in [false, true] {
        let root = tempfile::tempdir()?;
        let faults = physical::Faults::new(root.path().join("node-1/pages"), None);
        let filesystem = Arc::new(physical::FaultFileSystem {
            faults: faults.clone(),
        });
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let (entered, started) = tokio::sync::oneshot::channel();
        let entered = Arc::new(Mutex::new(Some(entered)));
        let (release, held) = std::sync::mpsc::sync_channel(1);
        let held = Arc::new(Mutex::new(held));
        let callback_entered = entered.clone();
        let callback_held = held.clone();
        let class = Arc::new(RaftClass::new("Counter", 1, [81; 32])?.command(
            "Add",
            [82; 32],
            move |context, _| {
                if count.fetch_add(1, Ordering::SeqCst) == 0 && phase == 0 {
                    let _ = callback_entered
                        .lock()
                        .unwrap()
                        .take()
                        .context("callback signal")?
                        .send(());
                    callback_held
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(15))?;
                }
                context.sql().execute("UPDATE value SET n=n+1", [])?;
                Ok(b"owned-result".to_vec())
            },
        )?);
        let options = if phase == 1 {
            registered::written_applies()
        } else {
            RaftRuntimeOptions::default()
        };
        let (mut fixture, route, a, b) = Box::pin(registered::setup_in_with_options(
            rooted, &class, root, filesystem, false, options,
        ))
        .await?;
        let bounds = CellGroupControllerLimits {
            max_commands: 1,
            ..controller::limits()
        };
        let controllers = controller::start_with_limits(&mut fixture, bounds).await?;
        assert!(fixture.events.is_empty()); // No fixture pumping below this point.
        let keys = VersionKeys::new(
            VersionSigningKey::new([89; 32], u64::MAX)?,
            vec![],
            Duration::from_secs(30),
        )?;
        let dispatcher = CellGroupDispatcher::new(
            &fixture.cluster.domain,
            fixture.cluster.directory.clone(),
            class.clone(),
            keys.clone(),
            CellDispatchLimits {
                max_cached_routes: 32,
                route_cache_bytes: 256 * 1024,
                max_invocations: 8,
                retained_bytes: 1024 * 1024,
                max_input_bytes: 1024,
            },
        )?;
        if phase == 1 {
            *faults.before_file_create.lock().unwrap() = Some(Box::new(move || {
                let _ = entered
                    .lock()
                    .unwrap()
                    .take()
                    .expect("apply signal")
                    .send(());
                held.lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(15))
                    .expect("apply release");
            }));
        }
        let pool = fixture.appliers[&(0, route.history)].0.clone();
        let retry_until = fixture
            .cluster
            .domain
            .run(async { cellule::asyncrt::wall_ms().max(0) as u64 + 60_000 })
            .await?;
        let mut used = invocation(
            &dispatcher,
            &class,
            &b,
            Duration::from_secs(15),
            retry_until,
        )
        .await?;
        used.begin().await?;
        let original_deadline = used.attempt().context("routed invocation")?.deadline_ms();
        let refused = controllers[0]
            .command(used, fixture.cell_options(&b).await?)
            .err()
            .context("fresh invocation required")?;
        assert!(matches!(
            refused.error.cause.as_ref(),
            CellDispatchError::Invalid(_)
        ));
        assert_eq!(
            refused
                .invocation
                .attempt()
                .context("returned original owner")?
                .deadline_ms(),
            original_deadline
        );
        drop(refused);
        let mut oversized = fixture.cell_options(&b).await?;
        match &mut oversized {
            CellSqlOptions::Materialized(o) => {
                o.directory = std::path::PathBuf::from("x".repeat(4097))
            }
            CellSqlOptions::Extents(o) => {
                o.cache_directory = std::path::PathBuf::from("x".repeat(4097))
            }
        }
        let refused = controllers[0]
            .command(
                invocation(
                    &dispatcher,
                    &class,
                    &b,
                    Duration::from_secs(15),
                    retry_until,
                )
                .await?,
                oversized,
            )
            .err()
            .context("option admission")?;
        assert!(matches!(
            dispatch_fault(refused.error.cause.as_ref()),
            Some(DispatchFault::Runtime(RuntimeError::Invalid(_)))
        ));
        drop(refused);
        assert_eq!(dispatcher.usage().1, 0);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let timeout = if mode == 1 {
            Duration::from_millis(400)
        } else {
            Duration::from_secs(15)
        };
        let publications = || {
            let sample = fixture.cluster.voters[0].log.performance_snapshot();
            assert!(sample.available && !sample.saturated);
            sample
                .operations
                .iter()
                .find(|operation| operation.name == "sql_publish")
                .expect("SQL publication counter")
                .started
        };
        let before_publications = publications();
        let call = controllers[0].dispatch_command(
            &dispatcher,
            a.clone(),
            CellCommandRequest {
                id: CommandId::new(ClientId::new([188; 16])?, 1)?,
                contract: class.contract("Add").context("Add")?,
                input: b"owned".to_vec(),
                durability: Durability::Quorum,
                retry_until_ms: retry_until,
            },
            CellRoutingLimits {
                timeout,
                max_attempts: 4,
            },
            fixture.cell_options(&a).await?,
        )?;
        tokio::time::timeout(Duration::from_secs(5), started).await??;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(pool.usage()?.active_cells, 1);
        assert_eq!(controllers[0].usage().retained_commands, 1);
        assert_eq!(dispatcher.usage().1, 1);
        let premature_publications = if phase == 1 {
            let status = fixture.runtimes[0].status(route.history).await?;
            assert!(status.committed > status.applied.index);
            // Hold actual committed apply across many five-millisecond controller
            // ticks. No SQL receipt can cover this accepted entry yet.
            tokio::time::sleep(Duration::from_millis(100)).await;
            Some(publications() - before_publications)
        } else {
            None
        };
        let rejected = controllers[0]
            .command(
                invocation(
                    &dispatcher,
                    &class,
                    &b,
                    Duration::from_secs(10),
                    retry_until,
                )
                .await?,
                fixture.cell_options(&b).await?,
            )
            .err()
            .context("bounded admission")?;
        assert!(!rejected.error.ambiguous);
        assert!(matches!(
            dispatch_fault(rejected.error.cause.as_ref()),
            Some(DispatchFault::Runtime(RuntimeError::Overloaded))
        ));
        assert!(rejected.invocation.attempt().is_none());
        assert_eq!(dispatcher.usage().1, 2);
        drop(rejected);
        assert_eq!(dispatcher.usage().1, 1);
        if mode == 1 {
            let error = call.response().await.err().context("response deadline")?;
            assert!(error.ambiguous);
            assert!(matches!(
                dispatch_fault(error.cause.as_ref()),
                Some(DispatchFault::Runtime(RuntimeError::DeadlineExceeded))
            ));
        } else {
            drop(call);
        }
        if mode == 2 {
            assert!(
                tokio::time::timeout(Duration::from_millis(30), controllers[0].close())
                    .await
                    .is_err()
            );
            assert!(apply::pool(&fixture, 0).is_err());
            assert!(CellGroupRuntime::start(
                fixture.cluster.voters[0].log.clone(),
                RaftRuntimeOptions::default()
            )
            .await
            .is_err());
        }
        // Neither a lost waiter nor its deadline can free the entered producer.
        assert_eq!(pool.usage()?.active_cells, 1);
        assert_eq!(controllers[0].usage().retained_commands, 1);
        assert_eq!(dispatcher.usage().1, 1);
        release.send(())?;
        if mode == 2 {
            tokio::time::timeout(Duration::from_secs(5), controllers[0].wait()).await??;
            assert_eq!(pool.usage()?.running_workers, 0);
            assert_eq!(pool.usage()?.active_cells, 0);
            assert_eq!(controllers[0].usage().retained_commands, 0);
            assert_eq!(dispatcher.usage().1, 0);
        } else {
            wait_for(async || {
                Ok(controllers[0].usage().retained_commands == 0
                    && pool.usage()?.active_cells == 0
                    && dispatcher.usage().1 == 0)
            })
            .await?;
            let sealed = phase == 0 && mode == 1;
            let state = fixture.runtimes[0]
                .reconciliation_authority(route.history, a.clone())
                .await?;
            assert_eq!(
                state.cell().version.sequence.get(),
                if sealed { 1 } else { 2 }
            );
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            // Retrying the same identity reads a committed receipt, or executes
            // once after the exact untouched preparation was sealed and closed.
            let retry = controllers[0].command(
                invocation(
                    &dispatcher,
                    &class,
                    &a,
                    Duration::from_secs(15),
                    retry_until,
                )
                .await?,
                fixture.cell_options(&a).await?,
            )?;
            let response = retry.response().await?;
            assert_eq!(
                response
                    .local_receipt()
                    .expect("local command receipt")
                    .receipt
                    .result(),
                b"owned-result"
            );
            assert_eq!(
                response
                    .local_receipt()
                    .expect("local command receipt")
                    .version
                    .history,
                a
            );
            assert_eq!(
                response
                    .local_receipt()
                    .expect("local command receipt")
                    .version
                    .sequence
                    .get(),
                2
            );
            assert_eq!(calls.load(Ordering::SeqCst), if sealed { 2 } else { 1 });
            let now = fixture
                .cluster
                .domain
                .run(async { cellule::asyncrt::wall_ms().max(0) as u64 })
                .await?;
            assert_eq!(
                keys.verify_cell(response.token(), &a, route.schema_digest, now)?,
                response
                    .local_receipt()
                    .expect("local command receipt")
                    .observation()
            );
            drop(response);
            wait_for(async || {
                Ok(controllers[0].usage().retained_commands == 0 && dispatcher.usage().1 == 0)
            })
            .await?;
            // Successful, unpolled replies also retain node admission.
            let unpolled = controllers[0].command(
                invocation(
                    &dispatcher,
                    &class,
                    &b,
                    Duration::from_secs(15),
                    retry_until,
                )
                .await?,
                fixture.cell_options(&b).await?,
            )?;
            wait_for(async || Ok(dispatcher.usage().1 == 0 && pool.usage()?.active_cells == 0))
                .await?;
            assert_eq!(controllers[0].usage().retained_commands, 1);
            let refused = controllers[0]
                .command(
                    invocation(
                        &dispatcher,
                        &class,
                        &a,
                        Duration::from_secs(15),
                        retry_until,
                    )
                    .await?,
                    fixture.cell_options(&a).await?,
                )
                .err()
                .context("unpolled result admission")?;
            assert!(matches!(
                dispatch_fault(refused.error.cause.as_ref()),
                Some(DispatchFault::Runtime(RuntimeError::Overloaded))
            ));
            drop(refused);
            assert_eq!(
                unpolled
                    .response()
                    .await?
                    .local_receipt()
                    .expect("local command receipt")
                    .version
                    .history,
                b
            );
            wait_for(async || Ok(controllers[0].usage().retained_commands == 0)).await?;
        }
        for controller in &controllers {
            controller.close().await?;
        }
        drop(controllers);
        fixture.close().await?;
        if let Some(premature) = premature_publications {
            assert_eq!(
                premature, 0,
                "accepted command polled SQL before its committed apply: rooted={rooted}"
            );
        }
    }
    Ok(())
}

pub(crate) async fn owned_command_failure(lost_reply: bool) -> Result<()> {
    for rooted in [false, true] {
        let root = tempfile::tempdir()?;
        let directory = root
            .path()
            .join(if rooted { "rooted-0" } else { "node-1/images" });
        let faults = physical::Faults::new(directory, None);
        let filesystem = Arc::new(physical::FaultFileSystem {
            faults: faults.clone(),
        });
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let class = Arc::new(RaftClass::new("Counter", 1, [81; 32])?.command(
            "Add",
            [82; 32],
            move |context, _| {
                context.sql().execute("UPDATE value SET n=n+1", [])?;
                if count.fetch_add(1, Ordering::SeqCst) == 0 {
                    if lost_reply {
                        // Application panics are contained by the transaction.
                        // Lose the worker reply during subsequent physical capture.
                        *faults.before_file_create.lock().unwrap() = Some(Box::new(|| {
                            panic!("injected lost SQL stage reply during image capture");
                        }));
                    } else {
                        anyhow::bail!("injected callback refusal");
                    }
                }
                Ok(b"retry-result".to_vec())
            },
        )?);
        let (mut fixture, route, a, _) =
            Box::pin(registered::setup_in(rooted, &class, root, filesystem)).await?;
        let controllers = controller::start_with_limits(&mut fixture, controller::limits()).await?;
        let pool = fixture.appliers[&(0, route.history)].0.clone();
        let dispatcher = CellGroupDispatcher::new(
            &fixture.cluster.domain,
            fixture.cluster.directory.clone(),
            class.clone(),
            VersionKeys::new(
                VersionSigningKey::new([89; 32], u64::MAX)?,
                vec![],
                Duration::from_secs(30),
            )?,
            CellDispatchLimits {
                max_cached_routes: 32,
                route_cache_bytes: 256 * 1024,
                max_invocations: 8,
                retained_bytes: 1024 * 1024,
                max_input_bytes: 1024,
            },
        )?;
        let retry_until = fixture
            .cluster
            .domain
            .run(async { cellule::asyncrt::wall_ms().max(0) as u64 + 60_000 })
            .await?;
        let call = controllers[0].command(
            invocation(
                &dispatcher,
                &class,
                &a,
                Duration::from_secs(15),
                retry_until,
            )
            .await?,
            fixture.cell_options(&a).await?,
        )?;
        let error = call.response().await.err().context("failed stage")?;
        assert!(error.ambiguous);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        if lost_reply {
            assert!(
                matches!(
                    dispatch_fault(error.cause.as_ref()),
                    Some(DispatchFault::Execution(ExecutionError::Refused(
                        CommandFailure::Unavailable
                    )))
                ),
                "lost SQL reply returned {error:?}"
            );
            assert!(matches!(
                tokio::time::timeout(Duration::from_secs(5), controllers[0].wait()).await?,
                Err(CellGroupControllerError::Command(_))
            ));
            assert_eq!(pool.usage()?.running_workers, 0);
            assert_eq!(controllers[0].usage().retained_commands, 0);
            assert_eq!(dispatcher.usage().1, 0);
            assert!(pool.close().await.is_err());
            fixture.appliers.remove(&(0, route.history));
        } else {
            assert!(matches!(
                dispatch_fault(error.cause.as_ref()),
                Some(DispatchFault::Execution(ExecutionError::Storage(_)))
            ));
            wait_for(async || {
                Ok(controllers[0].usage().retained_commands == 0 && dispatcher.usage().1 == 0)
            })
            .await?;
            assert!(!controllers[0].usage().closing);
            assert_eq!(pool.usage()?.active_cells, 0);
            let state = fixture.runtimes[0]
                .reconciliation_authority(route.history, a.clone())
                .await?;
            assert_eq!(state.cell().version.sequence.get(), 1);
            let retried = controllers[0]
                .command(
                    invocation(
                        &dispatcher,
                        &class,
                        &a,
                        Duration::from_secs(15),
                        retry_until,
                    )
                    .await?,
                    fixture.cell_options(&a).await?,
                )?
                .response()
                .await?;
            assert_eq!(
                retried
                    .local_receipt()
                    .expect("local command receipt")
                    .receipt
                    .result(),
                b"retry-result"
            );
            assert_eq!(
                retried
                    .local_receipt()
                    .expect("local command receipt")
                    .version
                    .sequence
                    .get(),
                2
            );
            assert_eq!(calls.load(Ordering::SeqCst), 2);
            drop(retried);
            controllers[0].close().await?;
        }
        for controller in &controllers[1..] {
            controller.close().await?;
        }
        drop(controllers);
        drop(pool);
        fixture.close().await?;
    }
    Ok(())
}
