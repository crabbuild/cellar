// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

#![allow(clippy::disallowed_methods)]
#![recursion_limit = "256"]

use anyhow::{ensure, Context as _, Result};
use cellule::raft::hosting::RaftCellsOperator;
use cellule::sdk::consensus::*;
use cellule_python::{EventKind, Options, PythonRuntime, SharedCell, Source};
use serde_json::{json, Value};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[path = "../../cellule-javascript/tests/support/native.rs"]
mod native;
#[path = "../../cellule/tests/support/cell_group_rustfs.rs"]
#[allow(dead_code)]
mod rustfs;
#[path = "support/shared_cases.rs"]
mod shared_cases;
#[path = "../../cellule-javascript/tests/support/shared_cluster.rs"]
#[allow(dead_code)]
mod shared_cluster;

use shared_cluster::{Cluster, Deployment, Ingress, TIMEOUT};

const DEV: &str = "python_shared_cron_declines_retry_after_leader_stop";
const RUSTFS: &str = "rustfs_python_shared_cron_declines_retry_after_leader_stop";
const CASES: [(&str, bool); 2] = [(DEV, false), (RUSTFS, true)];
const CLASS: &str = "CronProbe";
const CRON: &str = "* * * * *";
const CRON_CLASS: &str = ".cron";
const CRON_DEADLINE: Duration = Duration::from_secs(75);
const MINUTE_MS: u64 = 60_000;

fn now() -> Result<u64> {
    Ok(u64::try_from(
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis(),
    )?)
}

async fn upcoming_occurrence() -> Result<i64> {
    let remaining = MINUTE_MS - now()? % MINUTE_MS;
    // Leave the normal leader readiness window and time to stop the selected
    // voter. Use the real calendar without modifying any node's clock.
    if remaining < 35_000 {
        tokio::time::sleep(Duration::from_millis(remaining + 100)).await;
    }
    Ok(i64::try_from((now()? / MINUTE_MS + 1) * MINUTE_MS)?)
}

async fn owner(cluster: &Cluster, group: GroupHistory) -> Result<(usize, Term)> {
    tokio::time::timeout(TIMEOUT, async {
        loop {
            for (index, cells) in cluster.cells.iter().enumerate() {
                let status = RaftCellsOperator::new(cells).group(group)?.status().await?;
                if status.ready && status.leader == Some(cluster.members[index]) {
                    return Ok((index, status.term));
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .context("cron group did not elect a ready leader")?
}

fn linearizable() -> QueryOptions {
    QueryOptions {
        consistency: QueryConsistency::Linearizable,
        ..Default::default()
    }
}

async fn scope(cells: &RaftCells, group: GroupHistory, id: CellId) -> Result<Option<CellHistory>> {
    Ok(cells
        .resolve_cell_history(group.cluster, group.namespace, id, linearizable())
        .await?)
}

async fn page(cells: &RaftCells, history: &CellHistory) -> Result<Value> {
    let target = cells.cell(history.clone())?;
    let receipt = target
        .query(
            ProposalId::new([92; 16])?,
            &target.contract("__cronHistory")?,
            b"{}".to_vec(),
            linearizable(),
        )
        .await?;
    Ok(serde_json::from_slice(&receipt.result)?)
}

async fn effects(
    client: &reqwest::Client,
    cluster: &Cluster,
    voter: usize,
    method: reqwest::Method,
    path: &str,
) -> Result<Value> {
    let response = client
        .request(method, format!("{}{path}", cluster.urls[voter]))
        .send()
        .await?;
    let status = response.status();
    let body = response.text().await?;
    ensure!(status.is_success(), "{path}: {status}: {body}");
    Ok(serde_json::from_str(&body)?)
}

async fn exercise(cluster: &mut Cluster, original: i64) -> Result<()> {
    let group = shared_cluster::history_at(2)?;
    let id = CellId::new(format!("{CRON_CLASS}:{}", native::SCRIPT))?;
    let (leader, term) = owner(cluster, group).await?;
    let old_member = cluster.members[leader];
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(TIMEOUT)
        .build()?;
    let setup = effects(
        &client,
        cluster,
        (leader + 1) % cluster.members.len(),
        reqwest::Method::POST,
        "/setup",
    )
    .await?;
    ensure!(
        setup == json!([]),
        "unexpected earlier cron effect: {setup}"
    );
    let history = tokio::time::timeout(TIMEOUT, async {
        loop {
            let cells = &cluster.cells[leader];
            if let Some(history) = scope(cells, group, id.clone()).await? {
                let before = page(cells, &history).await?;
                if before["active_alarm"].is_number() {
                    ensure!(
                        before["active_alarm"] == original && before["items"] == json!([]),
                        "cron did not arm the selected occurrence: {before}"
                    );
                    return Ok::<_, anyhow::Error>(history);
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .context("cron occurrence was never armed")??;
    ensure!(
        (leader, term) == owner(cluster, group).await?,
        "cron leader changed before the fault"
    );

    tokio::time::timeout(CRON_DEADLINE, async {
        cluster.stop(leader).await?;
        let (successor, next_term) = owner(cluster, group).await?;
        ensure!(cluster.members[successor] != old_member && next_term > term);
        ensure!(
            i64::try_from(now()?)? < original,
            "successor did not take ownership before the selected occurrence"
        );
        let cells = &cluster.cells[successor];
        let retained = scope(cells, group, id)
            .await?
            .context("successor's cron history")?;
        ensure!(retained == history, "successor changed cron cell history");
        let pending = page(cells, &retained).await?;
        ensure!(
            pending["active_alarm"] == original && pending["items"] == json!([]),
            "successor did not retain the armed occurrence: {pending}"
        );
        eprintln!(
            "cron occurrence {original}: stopped member {old_member} in term {}, successor {} in term {}",
            term.get(), cluster.members[successor], next_term.get(),
        );
        // No application request from the stop until the occurrence settles.
        // These are read-only history queries on the same cron incarnation.
        loop {
            let observed = page(cells, &retained).await?;
            let items = observed["items"].as_array().context("cron history rows")?;
            if let [row] = items.as_slice() {
                ensure!(
                    row["expression"] == CRON
                        && row["scheduled_at"] == original
                        && row["attempt"] == 1,
                    "cron changed occurrence identity: {row}"
                );
                if row["status"] == "failed_no_retry" {
                    ensure!(
                        row["retry_requested"] == false
                            && row["ended_at"].is_number(),
                        "cron did not settle without a retry: {observed}"
                    );
                    // The terminal row can commit while this occurrence's
                    // original installation is still claimed.
                    if let Some(alarm) = observed["active_alarm"]
                        .as_i64()
                        .filter(|at| *at != original)
                    {
                        ensure!(
                            alarm == original + i64::try_from(MINUTE_MS)?,
                            "cron rearmed the wrong occurrence: {observed}"
                        );
                        break;
                    }
                } else {
                    ensure!(row["status"] == "started", "unexpected cron status: {row}");
                }
            } else {
                ensure!(
                    items.is_empty(),
                    "cron repeated the selected attempt: {observed}"
                );
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let committed = effects(
            &client,
            cluster,
            (successor + 1) % cluster.members.len(),
            reqwest::Method::GET,
            "/effects",
        )
        .await?;
        ensure!(
            committed == json!([{"expression": CRON, "occurrence": original}]),
            "scheduled guest effect was lost or duplicated: {committed}"
        );
        Ok::<_, anyhow::Error>(())
    })
    .await
    .context("CPython cron recovery exceeded the normal observation deadline")??;
    Ok(())
}

fn qualify(case: &str) -> Result<()> {
    let real_rustfs = case == RUSTFS;
    let source = Source::new(include_str!("shared_cron.py"), "shared_cron.py")
        .events([EventKind::Fetch, EventKind::Scheduled])
        .cell_events(CLASS, [EventKind::Fetch])
        .shared_cell(
            CLASS,
            SharedCell {
                schema_version: 1,
                schema_digest: [83; 32],
                initializer: String::new(),
            },
        )?;
    // SAFETY: this fixture starts CPython once on the main thread.
    let report = unsafe {
        PythonRuntime::run(Options::default(), source, move |application, _| {
            let store = real_rustfs
                .then(|| rustfs::store("python-forwarded-cron-leader", false))
                .transpose()?;
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(8)
                .enable_all()
                .build()?
                .block_on(async {
                    let occurrence = upcoming_occurrence().await?;
                    let mut cluster = shared_cluster::start_with_bindings(
                        application,
                        Deployment {
                            class: CLASS,
                            binding: "PROBES",
                            vars: vec![],
                            image: RaftImageStorage::Materialized,
                            minimum: Durability::Quorum,
                            ingress: Ingress::Native,
                            store,
                        },
                        &[cellule::deploy::SQL_CLASS, CRON_CLASS],
                        |deployment| {
                            deployment.crons.push(CRON.into());
                            deployment
                                .options
                                .do_classes
                                .push(cellule::deploy::SQL_CLASS.into());
                            deployment
                                .options
                                .sql_bindings
                                .push(("DB".into(), "cron-effects".into()));
                        },
                    )
                    .await?;
                    let result = exercise(&mut cluster, occurrence).await;
                    let closed = cluster.close().await;
                    result?;
                    closed
                })
        })
    }?;
    ensure!(report.complete(), "CPython cron fixture did not join");
    Ok(())
}

fn main() -> Result<()> {
    shared_cases::run_named(&CASES, qualify)
}
