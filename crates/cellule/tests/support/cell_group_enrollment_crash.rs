// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Owned process kills around a registered creation and a registered command
//! on the shared controller. An independent synced ledger counts callback
//! executions across both processes. The frozen catalog must be unchanged at
//! the cut.
use super::apply_faults::physical;
use super::crash_fixture::{save, stop_at};
use super::retained_cluster::{disk_name, owned_disk, RetainedCluster};
use super::*;
use anyhow::ensure;
use cellule::raft::hosting::{VersionKeys, VersionSigningKey};
use serde::{Deserialize, Serialize};
use std::{io::Write as _, path::Path, sync::Mutex};

const CREATION: [u8; 16] = [190; 16];
const CLIENT: [u8; 16] = [191; 16];
const CELL: &str = "crash-enrollment";
const LEDGER: &str = "callbacks";
const TIMEOUT: Duration = Duration::from_secs(15);

/// `callback` holds the private initializer or command before any proposal,
/// `committed` holds the leader's manifest publication after the write commits
/// and `acknowledged` stops after the original caller received its result.
const CUTS: [&str; 6] = [
    "creation-callback",
    "creation-committed",
    "creation-acknowledged",
    "command-callback",
    "command-committed",
    "command-acknowledged",
];

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Oracle {
    rooted: bool,
    image_storage: RaftImageStorage,
    cut: String,
    source_directory: String,
    before: GroupManifest,
    objects: Vec<(String, Vec<u8>)>,
    committed: Option<u64>,
    /// The encoded creation record the original caller received, if any.
    creation: Option<Vec<u8>>,
    /// The exact observation and result the original command caller received.
    command: Option<(String, Vec<u8>)>,
}

type Entered = Arc<Mutex<Option<tokio::sync::oneshot::Sender<()>>>>;

fn enter(entered: &Entered) -> ! {
    if let Some(sender) = entered.lock().unwrap().take() {
        let _ = sender.send(());
    }
    loop {
        std::thread::park();
    }
}

fn record(ledger: &Path, entry: &str) -> std::io::Result<()> {
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(ledger)?;
    writeln!(file, "{entry}")?;
    file.sync_all()
}

fn ledger(root: &Path) -> Result<Vec<String>> {
    Ok(std::fs::read_to_string(root.join(LEDGER))?
        .lines()
        .map(str::to_owned)
        .collect())
}

/// Callbacks record each execution before a held cut, so a lost pre-proposal
/// execution remains visible to the oracle.
fn class(
    root: &Path,
    process: &'static str,
    hold: Option<(&'static str, Entered)>,
) -> Result<Arc<RaftClass>> {
    let initializer = (root.join(LEDGER), hold.clone());
    let command = (root.join(LEDGER), hold);
    Ok(Arc::new(
        RaftClass::new("Counter", 1, [81; 32])?
            .initializer([90; 32], move |_, tx| {
                let (ledger, hold) = &initializer;
                record(ledger, &format!("creation:{process}"))?;
                if let Some(("creation", entered)) = hold {
                    enter(entered);
                }
                tx.execute_batch("CREATE TABLE value(n); INSERT INTO value VALUES(7);")?;
                Ok(())
            })?
            .command("Add", [82; 32], move |context, _| {
                let (ledger, hold) = &command;
                record(ledger, &format!("command:{process}"))?;
                if let Some(("command", entered)) = hold {
                    enter(entered);
                }
                context.sql().execute("UPDATE value SET n=n+1", [])?;
                Ok(b"updated".to_vec())
            })?,
    ))
}

fn dispatcher(
    domain: &ExecutionDomain,
    directory: RangeDirectory,
    class: Arc<RaftClass>,
) -> Result<CellGroupDispatcher> {
    Ok(CellGroupDispatcher::new(
        domain,
        directory,
        class,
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
    )?)
}

async fn creation(
    dispatcher: &CellGroupDispatcher,
    controller: &CellGroupController,
    cell: &CellHistory,
    options: CellSqlOptions,
) -> Result<CellEnrollmentCall> {
    let invocation = dispatcher
        .enroll(
            cell.clone(),
            CellEnrollmentRequest {
                creation: ProposalId::new(CREATION)?,
                durability: Durability::Quorum,
            },
            CellRoutingLimits {
                timeout: TIMEOUT,
                max_attempts: 4,
            },
            None,
        )
        .await?;
    Ok(controller.enroll(invocation, options)?)
}

async fn command(
    domain: &ExecutionDomain,
    dispatcher: &CellGroupDispatcher,
    controller: &CellGroupController,
    class: &RaftClass,
    cell: &CellHistory,
    options: CellSqlOptions,
) -> Result<CellCommandCall> {
    let retry_until = domain
        .run(async { cellule::asyncrt::wall_ms().max(0) as u64 + 60_000 })
        .await?;
    let invocation = dispatcher
        .command(
            cell.clone(),
            CellCommandRequest {
                id: CommandId::new(ClientId::new(CLIENT)?, 1)?,
                contract: class.contract("Add").context("Add")?,
                input: vec![],
                durability: Durability::Quorum,
                retry_until_ms: retry_until,
            },
            CellRoutingLimits {
                timeout: TIMEOUT,
                max_attempts: 4,
            },
            None,
        )
        .await?;
    Ok(controller.command(invocation, options)?)
}

/// The observation and result that identify one command outcome exactly.
/// The creation is version one, so the single Add must be version two.
fn outcome(response: &CellCommandResponse, cell: &CellHistory) -> Result<(String, Vec<u8>)> {
    let observation = response.observation();
    ensure!(
        observation.version.history == *cell
            && observation.version.sequence.get() == 2
            && response.durability() >= Durability::Quorum
            && response.result() == b"updated",
        "command outcome lacks its exact version, durability or result"
    );
    Ok((format!("{observation:?}"), response.result().to_vec()))
}

/// Wait until every voter applied the highest commit and selected one root, so
/// the oracle's prior root is the same on every replica.
async fn settled(fixture: &RuntimeCluster, route: &GroupRoute) -> Result<GroupManifest> {
    let history = route.history;
    let mut committed = fixture.runtimes[0].status(history).await?.committed;
    for runtime in &fixture.runtimes[1..] {
        let status = runtime.status(history).await?;
        if status.committed > committed {
            committed = status.committed;
        }
    }
    controller::wait_for(async || {
        for runtime in &fixture.runtimes {
            if runtime.status(history).await?.applied.index < committed {
                return Ok(false);
            }
        }
        Ok(true)
    })
    .await
    .context("voters apply the prior commit")?;
    for runtime in &fixture.runtimes {
        runtime.persist_root(history).await?;
    }
    let mut roots = Vec::new();
    for voter in &fixture.cluster.voters {
        roots.push(
            voter
                .log
                .cell_group(&history)?
                .group_manifest()?
                .context("selected root before the write")?,
        );
    }
    ensure!(
        roots.iter().all(|root| *root == roots[0]),
        "voters selected different roots before the write"
    );
    Ok(roots.swap_remove(0))
}

pub(crate) async fn enrollment_crash(rooted: bool) -> Result<()> {
    for cut in CUTS {
        let directory = crash_fixture::retained_directory()?;
        let root = directory.path();
        crash_fixture::kill_at(root, "enrollment_process_fixture", rooted, cut).await?;
        Box::pin(recover(root, rooted, cut))
            .await
            .with_context(|| format!("registered write restart rooted={rooted} cut={cut}"))?;
    }
    Ok(())
}

pub(crate) async fn enrollment_process_fixture() -> Result<()> {
    let (root, rooted, cut) = crash_fixture::parameters()?;
    ensure!(
        CUTS.contains(&cut.as_str()),
        "invalid registered write crash cut"
    );
    let (stage, point) = cut.split_once('-').context("staged crash cut")?;
    let stage: &'static str = if stage == "creation" {
        "creation"
    } else {
        "command"
    };
    let disk = tempfile::tempdir_in(&root)?;
    let faults = physical::Faults::new(disk.path().join("node-1/pages"), None);
    let filesystem = Arc::new(physical::FaultFileSystem {
        faults: faults.clone(),
    });
    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    let entered_tx: Entered = Arc::new(Mutex::new(Some(entered_tx)));
    let class = class(
        &root,
        "child",
        (point == "callback").then(|| (stage, entered_tx.clone())),
    )?;
    let (mut fixture, route, _, _) =
        Box::pin(registered::setup_in(rooted, &class, disk, filesystem)).await?;
    let controllers = controller::start_with_limits(&mut fixture, controller::limits()).await?;
    let domain = &fixture.cluster.domain;
    let dispatcher = dispatcher(domain, fixture.cluster.directory.clone(), class.clone())?;
    let cell = history(&route, CELL)?;
    if stage == "command" {
        let created = creation(
            &dispatcher,
            &controllers[0],
            &cell,
            fixture.cell_options(&cell).await?,
        )
        .await?
        .response()
        .await?;
        ensure!(created.record().creation() == ProposalId::new(CREATION)?);
        drop(created);
        controller::wait_for(async || Ok(controllers[0].usage().retained_commands == 0)).await?;
    }
    let before = settled(&fixture, &route).await?;
    let objects = crash_fixture::capture_catalog(fixture.cluster.store.as_ref()).await?;
    if point == "committed" {
        let held = entered_tx.clone();
        *faults.before_directory_sync.lock().unwrap() = Some(Box::new(move || {
            enter(&held);
        }));
    }
    let options = fixture.cell_options(&cell).await?;
    let mut oracle = Oracle {
        rooted,
        image_storage: fixture.cluster.directory.namespace_config().image_storage,
        cut: cut.clone(),
        source_directory: disk_name(&fixture)?,
        before,
        objects: objects.clone(),
        committed: None,
        creation: None,
        command: None,
    };
    // Keep an unacknowledged call admitted until the kill, as a caller would.
    let mut _pending = (None, None);
    if stage == "creation" {
        let call = creation(&dispatcher, &controllers[0], &cell, options).await?;
        if point == "acknowledged" {
            let response = call.response().await?;
            ensure!(
                response.record().creation() == ProposalId::new(CREATION)?
                    && response.record().cell() == &cell,
                "original creation record"
            );
            oracle.creation = Some(response.record().encode()?);
        } else {
            _pending.0 = Some(call);
        }
    } else {
        let call = command(domain, &dispatcher, &controllers[0], &class, &cell, options).await?;
        if point == "acknowledged" {
            oracle.command = Some(outcome(&call.response().await?, &cell)?);
        } else {
            _pending.1 = Some(call);
        }
    }
    // Commands can apply in memory before a root publication is requested.
    // Force that publication if the normal apply path has not reached the gate.
    let mut publication = Box::pin(async {
        controller::wait_for(async || {
            Ok(fixture.runtimes[0]
                .status(route.history)
                .await?
                .applied
                .index
                > oracle.before.position().index)
        })
        .await?;
        fixture.runtimes[0].persist_root(route.history).await?;
        Ok::<_, anyhow::Error>(())
    });
    if point == "committed" {
        tokio::time::timeout(TIMEOUT, async {
            cellule::asyncrt::select! {
                signal = entered => {
                    signal?;
                    Ok::<_, anyhow::Error>(())
                },
                result = &mut publication => {
                    result?;
                    anyhow::bail!("leader root publication completed before the crash gate");
                }
            }
        })
        .await
        .context("waiting for the committed root publication cut")??;
        let status = fixture.runtimes[0].status(route.history).await?;
        let selected = fixture.cluster.voters[0]
            .log
            .cell_group(&route.history)?
            .group_manifest()?;
        ensure!(
            status.committed > oracle.before.position().index
                && selected.as_ref() == Some(&oracle.before),
            "the held leader publication follows commit and preserves the previous durable root"
        );
        oracle.committed = Some(status.committed.get());
    } else if point == "callback" {
        tokio::time::timeout(TIMEOUT, entered)
            .await
            .context("waiting for the registered callback cut")??;
    }
    let expected = if stage == "creation" {
        vec!["creation:child"]
    } else {
        vec!["creation:child", "command:child"]
    };
    ensure!(
        ledger(&root)? == expected,
        "one callback execution before the cut"
    );
    ensure!(
        crash_fixture::capture_catalog(fixture.cluster.store.as_ref()).await? == objects,
        "the write changed the frozen catalog"
    );
    save(&root.join("oracle.json"), &serde_json::to_vec(&oracle)?)?;
    stop_at(&root).await
}

async fn recover(root: &Path, rooted: bool, cut: &str) -> Result<()> {
    let oracle: Oracle = serde_json::from_slice(&std::fs::read(root.join("oracle.json"))?)?;
    ensure!(oracle.rooted == rooted && oracle.cut == cut);
    let (stage, point) = cut.split_once('-').context("staged crash cut")?;
    let route = oracle.before.route().clone();
    let cluster = RetainedCluster::reopen(
        owned_disk(root, &oracle.source_directory)?,
        rooted,
        route.clone(),
        oracle.objects,
        oracle.image_storage,
    )
    .await?;
    let cells = oracle.before.root().cells() + u32::from(stage == "creation");
    for (n, node) in cluster.nodes.iter().enumerate() {
        let selected = &node.reopened.selected;
        ensure!(
            node.reopened.marker == *selected,
            "replica {n} recovered a different root than its selected marker"
        );
        // A selected root either predates the write or contains all of it.
        ensure!(
            *selected == oracle.before
                || (point != "callback"
                    && selected.position().index > oracle.before.position().index
                    && selected.root().cells() == cells),
            "replica {n} selected a partial root"
        );
    }
    if point == "committed" {
        ensure!(
            cluster.nodes[0].reopened.selected == oracle.before,
            "the killed leader never published the held write"
        );
    }
    let leader = cluster.elect().await?;
    let committed = cluster.converge(leader).await?;
    if let Some(original) = oracle.committed {
        ensure!(
            committed.get() > original,
            "fresh term commits after the write"
        );
    }
    let cell = history(&route, CELL)?;
    let mut records = Vec::new();
    for node in &cluster.nodes {
        let state = node
            .runtime
            .enrollment_state(route.history, cell.clone())
            .await?;
        records.push(state.record().map(EnrollmentRecord::encode).transpose()?);
    }
    ensure!(
        records.iter().all(|record| *record == records[0]),
        "replicas disagree about the creation record"
    );
    ensure!(
        records[0].is_some() == (cut != "creation-callback"),
        "the creation record does not match its cut"
    );
    if let Some(acknowledged) = &oracle.creation {
        ensure!(
            records[0].as_ref() == Some(acknowledged),
            "acknowledged creation changed on restart"
        );
    }

    let class = class(root, "parent", None)?;
    let dispatcher = dispatcher(&cluster.domain, cluster.directory.clone(), class.clone())?;
    let controller = &cluster.nodes[leader].controller;
    let retried = creation(
        &dispatcher,
        controller,
        &cell,
        cluster.cell_options(leader, &cell).await?,
    )
    .await?
    .response()
    .await?;
    let record = retried.record().encode()?;
    drop(retried);
    ensure!(
        records[0]
            .as_ref()
            .is_none_or(|original| *original == record),
        "same-identity creation retry returned a different record"
    );
    let mut outcomes = Vec::new();
    for _ in 0..2 {
        let response = command(
            &cluster.domain,
            &dispatcher,
            controller,
            &class,
            &cell,
            cluster.cell_options(leader, &cell).await?,
        )
        .await?
        .response()
        .await?;
        outcomes.push(outcome(&response, &cell)?);
    }
    ensure!(
        outcomes[0] == outcomes[1],
        "same-identity command retry changed its outcome: {outcomes:?}"
    );
    if let Some(acknowledged) = &oracle.command {
        ensure!(
            outcomes[0] == *acknowledged,
            "acknowledged command changed on restart"
        );
    }
    // Only a write killed inside its own callback, before any proposal, may
    // execute that callback again.
    let mut expected = vec!["creation:child"];
    match cut {
        "creation-callback" => expected.extend(["creation:parent", "command:parent"]),
        "creation-committed" | "creation-acknowledged" => expected.push("command:parent"),
        "command-callback" => expected.extend(["command:child", "command:parent"]),
        _ => expected.push("command:child"),
    }
    ensure!(
        ledger(root)? == expected,
        "callback executions {:?}, expected {expected:?}",
        ledger(root)?
    );
    cluster.converge(leader).await?;
    for node in &cluster.nodes {
        let state = node
            .runtime
            .enrollment_state(route.history, cell.clone())
            .await?;
        ensure!(
            state
                .record()
                .map(EnrollmentRecord::encode)
                .transpose()?
                .as_ref()
                == Some(&record),
            "replica lacks the settled creation"
        );
        let selected = node
            .log
            .cell_group(&route.history)?
            .group_manifest()?
            .context("converged root")?;
        ensure!(
            selected.root().cells() == cells,
            "replica lacks the recovered cell"
        );
    }
    eprintln!(
        "registered write crash rooted={rooted} cut={cut} killed=true recovered_replicas=3 callbacks={} final_commit={}",
        expected.len(),
        committed.get()
    );
    cluster.close().await
}
