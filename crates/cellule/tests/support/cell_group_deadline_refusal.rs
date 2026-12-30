// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A deadline-predicted refusal is definite only once its exact, untouched
//! preparation is sealed, locally or at a forwarded write's destination, and
//! no root checkpoint of the same cell RPC committed before it. A write that
//! may have been submitted stays unknown. In a group without a leader the
//! refusal names that cause, so its caller looks for one instead of giving up.
use super::*;
use cellule::application::{
    Application, Cell, Context as CellContext, HandlerFuture, Invocation, Output, Registry, Storage,
};
use cellule::engine_api::RpcData;
use cellule::raft::hosting::NamespaceCommandOrigin;
use cellule::raft::verification::cell_groups::{
    dispatch_fault, CellGroupNamespaceStorage, CellRemoteCommandResponse, DispatchFault,
};
use std::collections::BTreeMap;

/// The sampling write's physical apply is held this long. Its settle time
/// is therefore at least this, and the group's first estimate (smoothed time
/// plus four mean deviations) is at least three times it: 1.8 seconds.
const SAMPLE_HOLD: Duration = Duration::from_millis(600);
/// The refused commands' deadline. Their entry check admits any estimate below
/// six seconds; after `PREPARATION` the remaining 1.5 seconds cannot cover
/// an estimate of 1.8 seconds, so the leader must refuse before submission.
const TIMEOUT: Duration = Duration::from_millis(6_000);
const PREPARATION: Duration = Duration::from_millis(4_500);
const LOCAL: &[u8] = b"slow-local";
const FORWARDED: &[u8] = b"slow-forwarded";
/// Cell RPCs, each on a cell of its own. `Checkpointed` commits a root
/// checkpoint before it spends the preparation budget; `Unsynced` commits
/// nothing before its final preparation.
const CHECKPOINTED: &str = "Checkpointed";
const UNSYNCED: &str = "Unsynced";

struct Release(Option<std::sync::mpsc::SyncSender<()>>);

impl Drop for Release {
    fn drop(&mut self) {
        if let Some(sender) = self.0.take() {
            let _ = sender.send(());
        }
    }
}

/// Executions of each slow input. Only the first execution of an input spends
/// its preparation budget, so a retry of the same identity stays fast.
struct Slow {
    executions: Mutex<BTreeMap<Vec<u8>, usize>>,
    entered: tokio::sync::mpsc::UnboundedSender<Vec<u8>>,
}

impl Slow {
    fn execute(&self, input: &[u8]) {
        if input != LOCAL && input != FORWARDED {
            return;
        }
        let first = {
            let mut executions = self.executions.lock().unwrap();
            let count = executions.entry(input.to_vec()).or_default();
            *count += 1;
            *count == 1
        };
        if first {
            let _ = self.entered.send(input.to_vec());
            std::thread::sleep(PREPARATION);
        }
    }

    fn executions(&self, input: &[u8]) -> usize {
        self.executions
            .lock()
            .unwrap()
            .get(input)
            .copied()
            .unwrap_or(0)
    }
}

/// Executions of each RPC method. Only a method's first execution spends the
/// preparation budget, and only the first `Checkpointed` waits for `resume`.
struct Rpcs {
    executions: Mutex<BTreeMap<String, usize>>,
    dispatched: Mutex<BTreeMap<String, std::time::Instant>>,
    checkpointed: tokio::sync::mpsc::UnboundedSender<()>,
    resume: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
}

impl Rpcs {
    fn dispatch(&self, method: &str) {
        self.dispatched
            .lock()
            .unwrap()
            .insert(method.to_owned(), std::time::Instant::now());
    }

    /// Spend the budget from the command's dispatch rather than from callback
    /// entry, so a slow first workspace opening cannot carry the final
    /// preparation past its deadline.
    fn spend_budget(&self, method: &str) {
        let end = self
            .dispatched
            .lock()
            .unwrap()
            .get(method)
            .map(|dispatched| *dispatched + PREPARATION);
        if let Some(end) = end {
            std::thread::sleep(end.saturating_duration_since(std::time::Instant::now()));
        }
    }

    fn first(&self, method: &str) -> bool {
        let mut executions = self.executions.lock().unwrap();
        let count = executions.entry(method.to_owned()).or_default();
        *count += 1;
        *count == 1
    }

    fn executions(&self, method: &str) -> usize {
        self.executions
            .lock()
            .unwrap()
            .get(method)
            .copied()
            .unwrap_or(0)
    }
}

struct RpcCell {
    storage: Storage,
    rpcs: Arc<Rpcs>,
}

impl Cell for RpcCell {
    fn invoke(self: Arc<Self>, _: CellContext, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::CellRpc { method, .. } = invocation else {
                anyhow::bail!("expected a cell RPC");
            };
            let first = self.rpcs.first(&method);
            if method == CHECKPOINTED {
                self.storage.sql("UPDATE value SET n=n+1", &[])?;
                // This write commits as a root checkpoint of the invocation.
                self.storage.sync().await?;
                if first {
                    let _ = self.rpcs.checkpointed.send(());
                    let resume = self.rpcs.resume.lock().unwrap().take();
                    if let Some(resume) = resume {
                        let _ = resume.await;
                    }
                    self.rpcs.spend_budget(&method);
                }
                self.storage.sql("UPDATE value SET n=n+10", &[])?;
            } else {
                anyhow::ensure!(method == UNSYNCED, "unknown RPC {method}");
                if first {
                    self.rpcs.spend_budget(&method);
                }
                self.storage.sql("UPDATE value SET n=n+1", &[])?;
            }
            Ok(Output::Rpc(RpcData::Json("1".into())))
        })
    }
}

/// Hold the next physical page-directory write of node 0 until released.
fn hold_next_apply(faults: &physical::Faults) -> (tokio::sync::oneshot::Receiver<()>, Release) {
    let (entered, started) = tokio::sync::oneshot::channel();
    let (release, held) = std::sync::mpsc::sync_channel(1);
    *faults.before_file_create.lock().unwrap() = Some(Box::new(move || {
        let _ = entered.send(());
        let _ = held.recv_timeout(Duration::from_secs(30));
    }));
    (started, Release(Some(release)))
}

fn counter(log: &ReplicaLog, name: &str) -> Result<u64> {
    Ok(log
        .performance_snapshot()
        .counters
        .iter()
        .find(|counter| counter.name == name)
        .context("command counter")?
        .value)
}

fn sealed_refusal(refused: &CellCommandError, id: CommandId) -> Result<()> {
    anyhow::ensure!(
        refused.command == id,
        "the refusal must keep its command ID: {refused:?}"
    );
    anyhow::ensure!(
        !refused.ambiguous,
        "a sealed refusal must be definite: {refused:?}"
    );
    anyhow::ensure!(
        matches!(
            dispatch_fault(refused.cause.as_ref()),
            Some(DispatchFault::Execution(ExecutionError::Refused(
                CommandFailure::Overloaded
            )))
        ),
        "{refused:?}"
    );
    Ok(())
}

pub(crate) async fn run() -> Result<()> {
    for rooted in [false, true] {
        Box::pin(run_mode(rooted)).await?;
    }
    Ok(())
}

async fn run_mode(rooted: bool) -> Result<()> {
    let root = tempfile::tempdir()?;
    let faults = physical::Faults::new(root.path().join("node-1/pages"), None);
    let filesystem = Arc::new(physical::FaultFileSystem {
        faults: faults.clone(),
    });
    let (entered, mut slow_started) = tokio::sync::mpsc::unbounded_channel();
    let slow = Arc::new(Slow {
        executions: Mutex::new(BTreeMap::new()),
        entered,
    });
    let callback = slow.clone();
    let (checkpointed, mut rpc_checkpointed) = tokio::sync::mpsc::unbounded_channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    let rpcs = Arc::new(Rpcs {
        executions: Mutex::new(BTreeMap::new()),
        dispatched: Mutex::new(BTreeMap::new()),
        checkpointed,
        resume: Mutex::new(Some(resumed)),
    });
    let cells = rpcs.clone();
    let application = Registry::new(|_, _| Box::pin(async { Ok(Output::Done) })).raft_cell(
        RaftClass::new("Counter", 1, [81; 32])?
            .command("Add", [82; 32], move |context, input| {
                callback.execute(input);
                context.sql().execute("UPDATE value SET n=n+1", [])?;
                Ok(input.to_vec())
            })?
            .json_cell_rpc(CHECKPOINTED, [83; 32])?
            .json_cell_rpc(UNSYNCED, [84; 32])?,
        move |context, _| {
            Ok(Arc::new(RpcCell {
                storage: context.storage()?,
                rpcs: cells.clone(),
            }))
        },
    )?;
    let class = application.resolve_raft_class("Counter")?;
    // Node 0 admits two pending cells: the held write and the refused one.
    let (mut fixture, route, a, b) = Box::pin(registered::setup_in_with_options(
        rooted,
        &class,
        root,
        filesystem,
        true,
        registered::written_applies(),
    ))
    .await?;
    // Forwarded writes use the destination's namespace storage, whose private
    // directories differ from the local fixture's, so they get their own cell.
    // Each cell RPC has its own cell too.
    let c = history(&route, "registered-c")?;
    let (d, e) = (history(&route, "rpc-d")?, history(&route, "rpc-e")?);
    let image = images::image(None, "CREATE TABLE value(n); INSERT INTO value VALUES(0);")?;
    for cell in [&c, &d, &e] {
        let enrolled = fixture.runtimes[0]
            .propose(
                route.history,
                apply::enrollment_bytes(&route, cell, &image, rooted)?,
            )
            .await?;
        fixture.drive(Some(enrolled.position.index)).await?;
    }
    let controllers = controller::start_with_limits(
        &mut fixture,
        CellGroupControllerLimits {
            max_commands: 3,
            ..controller::limits()
        },
    )
    .await?;
    let dispatcher = CellGroupDispatcher::new(
        &fixture.cluster.domain,
        fixture.cluster.directory.clone(),
        class.clone(),
        remote_queries::keys(89)?,
        CellDispatchLimits {
            max_cached_routes: 4,
            route_cache_bytes: 64 * 1024,
            max_invocations: 8,
            retained_bytes: 512 * 1024,
            max_input_bytes: 1024,
        },
    )?;
    let retry_until_ms = fixture
        .cluster
        .domain
        .run(async { cellule::asyncrt::wall_ms().max(0) as u64 + 60_000 })
        .await?;
    let command =
        |operation: &str, client: u8, sequence: u64, input: &[u8]| -> Result<CellCommandRequest> {
            Ok(CellCommandRequest {
                id: CommandId::new(ClientId::new([client; 16])?, sequence)?,
                contract: class.contract(operation).context("command contract")?,
                input: input.to_vec(),
                durability: Durability::Quorum,
                retry_until_ms,
            })
        };
    let request = |client: u8, sequence: u64, input: &[u8]| command("Add", client, sequence, input);
    let limits = |timeout| CellRoutingLimits {
        timeout,
        max_attempts: 1,
    };
    let (options_a, options_b) = (
        fixture.cell_options(&a).await?,
        fixture.cell_options(&b).await?,
    );
    let (options_d, options_e) = (
        fixture.cell_options(&d).await?,
        fixture.cell_options(&e).await?,
    );
    // Node 0 also serves a granted forwarding sender on its command ingress.
    let gateway = fixture.transports[0].install_cell_command_gateway(
        dispatcher.clone(),
        controllers[0].clone(),
        CellGroupNamespaceStorage::new(fixture.cell_options(&c).await?)?,
    )?;
    let router = query_origins::Router::start(&fixture).await?;
    router
        .transport
        .install_cell_query_group(fixture.tcp_route(route.history)?)?;
    router.grant(&fixture, 1)?;
    fixture.transports[0].grant_command_origin(NamespaceCommandOrigin {
        cluster: route.history.cluster,
        namespace: route.history.namespace,
        revision: 1,
        peer: router.peer.clone(),
    })?;
    let pool = fixture.appliers[&(0, route.history)].0.clone();
    let refusals = || {
        counter(
            &fixture.cluster.voters[0].log,
            "cell_command_deadline_refusals",
        )
    };
    let sequence = async |cell: &CellHistory| -> Result<u64> {
        Ok(fixture.runtimes[0]
            .reconciliation_authority(route.history, cell.clone())
            .await?
            .cell()
            .version
            .sequence
            .get())
    };

    // One settled write samples the group's settle time on this leader.
    let (sampling, sample_release) = hold_next_apply(&faults);
    let sample = controllers[0].dispatch_command(
        &dispatcher,
        b.clone(),
        request(190, 1, b"sample")?,
        limits(Duration::from_secs(15)),
        options_b.clone(),
    )?;
    tokio::time::timeout(Duration::from_secs(5), sampling)
        .await
        .context("sampling write reached physical apply")??;
    tokio::time::sleep(SAMPLE_HOLD).await;
    drop(sample_release);
    anyhow::ensure!(sample.response().await?.result() == b"sample");

    // A cell RPC commits a root checkpoint, then waits while the next write is
    // held in flight, and spends its budget once it resumes.
    let refused_before = refusals()?;
    let staged = command(CHECKPOINTED, 193, 1, b"{}")?;
    rpcs.dispatch(CHECKPOINTED);
    let staged_call = controllers[0].dispatch_command(
        &dispatcher,
        d.clone(),
        staged.clone(),
        limits(TIMEOUT),
        options_d.clone(),
    )?;
    tokio::time::timeout(TIMEOUT, rpc_checkpointed.recv())
        .await
        .context("the RPC committed its root checkpoint")?
        .context("RPC checkpoint signal")?;
    anyhow::ensure!(
        sequence(&d).await? == 2,
        "the RPC's root checkpoint committed"
    );

    // A second write stays submitted but unsettled, so the estimate applies.
    let (holding, release) = hold_next_apply(&faults);
    let held = controllers[0].dispatch_command(
        &dispatcher,
        b.clone(),
        request(190, 2, b"held")?,
        limits(Duration::from_secs(30)),
        options_b.clone(),
    )?;
    tokio::time::timeout(Duration::from_secs(5), holding)
        .await
        .context("held write reached physical apply")??;
    let status = fixture.runtimes[0].status(route.history).await?;
    anyhow::ensure!(
        status.committed > status.applied.index,
        "the held write must be committed but unapplied"
    );

    // The resumed RPC's final preparation is sealed like any other, but its
    // committed root checkpoint outlives the seal: the refusal stays unknown.
    let _ = resume.send(());
    let refused = staged_call
        .response()
        .await
        .err()
        .context("a predicted deadline miss must refuse the final RPC preparation")?;
    anyhow::ensure!(
        refused.command == staged.id && refused.ambiguous,
        "a refusal after a committed root checkpoint must stay ambiguous: {refused:?}"
    );
    anyhow::ensure!(
        matches!(
            dispatch_fault(refused.cause.as_ref()),
            Some(DispatchFault::Execution(ExecutionError::Refused(
                CommandFailure::Overloaded
            )))
        ),
        "{refused:?}"
    );
    anyhow::ensure!(refusals()? == refused_before + 1);
    anyhow::ensure!(rpcs.executions(CHECKPOINTED) == 1);
    wait_for(async || {
        Ok(controllers[0].usage().retained_commands == 1 && pool.usage()?.active_cells == 1)
    })
    .await?;

    // The slow command passes its entry check, then spends its budget in its
    // callback. Its exact untouched preparation is sealed and refused.
    let local = request(191, 1, LOCAL)?;
    let call = controllers[0].dispatch_command(
        &dispatcher,
        a.clone(),
        local.clone(),
        limits(TIMEOUT),
        options_a.clone(),
    )?;
    let started = tokio::time::timeout(TIMEOUT, slow_started.recv())
        .await
        .context("the local command entered its callback")?;
    anyhow::ensure!(started.as_deref() == Some(LOCAL));
    let refused = call
        .response()
        .await
        .err()
        .context("a predicted deadline miss must refuse before submission")?;
    sealed_refusal(&refused, local.id)?;
    anyhow::ensure!(refusals()? == refused_before + 2);
    anyhow::ensure!(slow.executions(LOCAL) == 1);
    // Only the held write still owns a controller slot and a pending SQL cell.
    wait_for(async || {
        Ok(controllers[0].usage().retained_commands == 1 && pool.usage()?.active_cells == 1)
    })
    .await?;

    // A forwarded write meets the same sealed refusal at its destination. The
    // destination answers with a rejection rather than an unconfirmed reply,
    // so its sender restores this attempt's ambiguity and reports it definite.
    let rejected = counter(&router.log, "cell_command_pre_admission_refusals")?;
    let unconfirmed = counter(&router.log, "cell_command_unconfirmed_replies")?;
    let forwarded = request(192, 1, FORWARDED)?;
    let forward = async |timeout| -> Result<Result<CellRemoteCommandResponse, CellCommandError>> {
        let mut sender = dispatcher
            .command(c.clone(), forwarded.clone(), limits(timeout), None)
            .await?;
        sender.begin().await?;
        Ok(sender
            .execute_remote(&router.transport, MemberId::new(1)?)
            .await)
    };
    let refused = forward(TIMEOUT)
        .await?
        .err()
        .context("a predicted deadline miss at the destination must refuse")?;
    let started = slow_started.try_recv().ok();
    anyhow::ensure!(
        started.as_deref() == Some(FORWARDED),
        "the destination entered the forwarded callback: {started:?}"
    );
    sealed_refusal(&refused, forwarded.id)?;
    anyhow::ensure!(refusals()? == refused_before + 3);
    anyhow::ensure!(slow.executions(FORWARDED) == 1);
    anyhow::ensure!(
        counter(&router.log, "cell_command_pre_admission_refusals")? == rejected + 1
            && counter(&router.log, "cell_command_unconfirmed_replies")? == unconfirmed,
        "the destination must reply with a rejection, not an unconfirmed outcome"
    );
    wait_for(async || {
        Ok(controllers[0].usage().retained_commands == 1 && pool.usage()?.active_cells == 1)
    })
    .await?;

    // A cell RPC that commits nothing before its final preparation is refused
    // as definitely as a registered command.
    let unsynced = command(UNSYNCED, 194, 1, b"{}")?;
    rpcs.dispatch(UNSYNCED);
    let refused = controllers[0]
        .dispatch_command(
            &dispatcher,
            e.clone(),
            unsynced.clone(),
            limits(TIMEOUT),
            options_e.clone(),
        )?
        .response()
        .await
        .err()
        .context("a predicted deadline miss must refuse the unsynced RPC")?;
    sealed_refusal(&refused, unsynced.id)?;
    anyhow::ensure!(refusals()? == refused_before + 4);
    anyhow::ensure!(rpcs.executions(UNSYNCED) == 1);
    wait_for(async || {
        Ok(controllers[0].usage().retained_commands == 1 && pool.usage()?.active_cells == 1)
    })
    .await?;
    drop(release);
    anyhow::ensure!(held.response().await?.result() == b"held");
    for cell in [&a, &c, &e] {
        anyhow::ensure!(
            sequence(cell).await? == 1,
            "a sealed preparation must never commit"
        );
    }
    // Only the sealed final preparation was excluded; the checkpoint remains.
    anyhow::ensure!(sequence(&d).await? == 2);

    // Retrying each identity on its own path executes once more and commits.
    // Had a refused attempt committed, its retry would return the receipt.
    let retried = controllers[0]
        .dispatch_command(
            &dispatcher,
            a.clone(),
            local.clone(),
            limits(Duration::from_secs(15)),
            options_a.clone(),
        )?
        .response()
        .await?;
    anyhow::ensure!(retried.result() == LOCAL && slow.executions(LOCAL) == 2);
    let retried = forward(Duration::from_secs(15)).await??;
    anyhow::ensure!(retried.result() == FORWARDED && slow.executions(FORWARDED) == 2);
    controllers[0]
        .dispatch_command(
            &dispatcher,
            e.clone(),
            unsynced.clone(),
            limits(Duration::from_secs(15)),
            options_e.clone(),
        )?
        .response()
        .await?;
    anyhow::ensure!(rpcs.executions(UNSYNCED) == 2);
    for cell in [&a, &c, &e] {
        anyhow::ensure!(sequence(cell).await? == 2);
    }

    // A write that passes the estimate is submitted; a deadline expiring
    // while it settles stays an unknown outcome, and here it does commit.
    let (late_holding, late_release) = hold_next_apply(&faults);
    let late = request(191, 2, b"late")?;
    let call = controllers[0].dispatch_command(
        &dispatcher,
        a.clone(),
        late.clone(),
        limits(Duration::from_millis(500)),
        options_a.clone(),
    )?;
    tokio::time::timeout(Duration::from_secs(5), late_holding)
        .await
        .context("late write reached physical apply")??;
    let unknown = call
        .response()
        .await
        .err()
        .context("the late write's deadline")?;
    anyhow::ensure!(
        unknown.command == late.id && unknown.ambiguous,
        "a refusal after possible submission must stay ambiguous: {unknown:?}"
    );
    anyhow::ensure!(
        matches!(
            dispatch_fault(unknown.cause.as_ref()),
            Some(DispatchFault::Runtime(RuntimeError::DeadlineExceeded))
        ),
        "{unknown:?}"
    );
    drop(late_release);
    wait_for(async || {
        Ok(controllers[0].usage().retained_commands == 0 && pool.usage()?.active_cells == 0)
    })
    .await?;
    anyhow::ensure!(sequence(&a).await? == 3);
    anyhow::ensure!(refusals()? == refused_before + 4);

    // Lose the leader while one write still settles. The held write above took
    // several preparation budgets, so the estimate now exceeds any `TIMEOUT`.
    let (stranded_holding, stranded_release) = hold_next_apply(&faults);
    let stranded = controllers[0].dispatch_command(
        &dispatcher,
        b.clone(),
        request(190, 3, b"stranded")?,
        limits(Duration::from_secs(30)),
        options_b.clone(),
    )?;
    tokio::time::timeout(Duration::from_secs(5), stranded_holding)
        .await
        .context("stranded write reached physical apply")??;
    for controller in &controllers[1..] {
        controller.close().await?;
    }
    wait_for(async || {
        // This fixture has no automatic clock.
        fixture.runtimes[0].tick().await?;
        let status = fixture.runtimes[0].status(route.history).await?;
        Ok(status.leader.is_none())
    })
    .await?;
    let leaderless = request(192, 2, b"leaderless")?;
    let mut sender = dispatcher
        .command(c.clone(), leaderless.clone(), limits(TIMEOUT), None)
        .await?;
    sender.begin().await?;
    let refused = sender
        .execute_remote(&router.transport, MemberId::new(1)?)
        .await
        .err()
        .context("a group without a leader must refuse a write")?;
    anyhow::ensure!(
        refused.command == leaderless.id && !refused.ambiguous,
        "nothing was prepared, so the refusal must be definite: {refused:?}"
    );
    anyhow::ensure!(
        matches!(
            dispatch_fault(refused.cause.as_ref()),
            Some(DispatchFault::Execution(ExecutionError::Refused(
                CommandFailure::NotLeader { leader: None }
            )))
        ),
        "the refusal must name the missing leader: {refused:?}"
    );
    anyhow::ensure!(refusals()? == refused_before + 4);
    drop(sender);
    drop(stranded_release);
    drop(stranded);
    drop(gateway);
    router.close().await?;
    for controller in &controllers {
        controller.close().await?;
    }
    drop(controllers);
    fixture.close().await
}
