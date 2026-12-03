// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

#![allow(clippy::disallowed_methods)]
#![recursion_limit = "256"]

use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellar::sdk::{consensus::*, filesystem::Policy};
use cellar_python::{EventKind, Options, PythonRuntime, SharedCell, Source};
use serde_json::{json, Value};

#[path = "../../cellar-javascript/tests/support/native.rs"]
mod native;
#[path = "../../cellar/tests/support/cell_group_rustfs.rs"]
#[allow(dead_code)]
mod rustfs;
#[path = "support/shared_cases.rs"]
mod shared_cases;
#[path = "../../cellar-javascript/tests/support/shared_cluster.rs"]
#[allow(dead_code)]
mod shared_cluster;

use shared_cluster::{Cluster, Deployment, Ingress, TIMEOUT};

const DEV: &str = "python_shared_filesystem_recovers_after_leader_stop";
const RUSTFS: &str = "rustfs_python_shared_filesystem_recovers_after_leader_stop";
const CASES: [(&str, bool); 2] = [(DEV, false), (RUSTFS, true)];
const CLASS: &str = "Files";
const MTIME_NS: i64 = 1_700_000_000_123_456_789;

async fn request(
    client: &reqwest::Client,
    url: &str,
    method: reqwest::Method,
    path: &str,
) -> Result<Value> {
    let response = client
        .request(method, format!("{url}{path}"))
        .send()
        .await?;
    let status = response.status();
    let body = response.text().await?;
    ensure!(status.is_success(), "{path}: {status}: {body}");
    Ok(serde_json::from_str(&body)?)
}

async fn history(
    cluster: &Cluster,
    voter: usize,
    group: GroupHistory,
    cell: &CellId,
) -> Result<CellHistory> {
    cluster.cells[voter]
        .resolve_cell_history(
            group.cluster,
            group.namespace,
            cell.clone(),
            QueryOptions {
                consistency: QueryConsistency::Linearizable,
                ..Default::default()
            },
        )
        .await?
        .context("file cell history")
}

async fn exercise(cluster: &mut Cluster) -> Result<()> {
    let group = shared_cluster::history_at(0)?;
    let leader = cluster.leader().await?;
    let original = cluster.cells[leader].group(group)?.status().await?;
    let member = cluster.members[leader];
    ensure!(original.ready && original.leader == Some(member));
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(TIMEOUT)
        .build()?;
    let ingress = &cluster.urls[(leader + 1) % cluster.nodes.len()];
    let published = request(&client, ingress, reqwest::Method::POST, "/publish").await?;
    let before = &published["snapshot"];
    let bytes = (0_u8..=255)
        .cycle()
        .take(8192)
        .chain([0, 255, 128])
        .collect::<Vec<_>>();
    ensure!(before["payload"] == STANDARD.encode(&bytes));
    ensure!(before["business"] == json!({"bytes": bytes.len(), "published": true}));
    let file = &before["file"];
    ensure!(file["inode"] == published["original_inode"]);
    ensure!(file["inode"].as_u64().is_some_and(|inode| inode > 0));
    ensure!(file["version"].as_u64().is_some_and(|version| version > 0));
    ensure!(
        file["kind"] == "File"
            && file["size"] == bytes.len()
            && file["mode"]
                .as_u64()
                .is_some_and(|mode| mode & 0o777 == 0o640)
            && file["nlink"] == 1
            && file["mtime_ns"] == MTIME_NS
    );
    ensure!(before["directory"]["kind"] == "Directory");
    ensure!(before["directory"]["inode"] != file["inode"]);
    let cell = CellId::new(before["scope"].as_str().context("published cell scope")?)?;
    let committed = history(cluster, leader, group, &cell).await?;
    let stopped = cluster.cells[leader].group(group)?.status().await?;
    ensure!(
        stopped.ready && stopped.term == original.term && stopped.leader == Some(member),
        "filesystem owner changed before the fault"
    );

    cluster.stop(leader).await?;
    let successor = cluster.leader().await?;
    let active = cluster.cells[successor].group(group)?.status().await?;
    ensure!(
        active.ready
            && active.leader == Some(cluster.members[successor])
            && active.leader != Some(member)
            && active.term > original.term,
        "the original filesystem owner did not stop"
    );
    ensure!(history(cluster, successor, group, &cell).await? == committed);
    eprintln!(
        "filesystem: stopped member {member} in term {}, successor {} in term {}",
        original.term.get(),
        cluster.members[successor],
        active.term.get(),
    );
    let observer = &cluster.urls[(successor + 1) % cluster.urls.len()];
    let recovered = request(&client, observer, reqwest::Method::GET, "/recover").await?;
    ensure!(
        recovered["retired"]
            == json!({
                "code": "ContextExpired", "outcome": "not_committed",
                "operation": "filesystem.pwrite", "completed_bytes": 0,
            }),
        "old descriptor refusal: {}",
        recovered["retired"]
    );
    ensure!(
        &recovered["snapshot"] == before,
        "filesystem state changed after owner stop"
    );
    let read = request(
        &client,
        &cluster.urls[successor],
        reqwest::Method::GET,
        "/state",
    )
    .await?;
    ensure!(&read == before, "successor and follower ingress disagree");
    Ok(())
}

fn qualify(case: &str) -> Result<()> {
    let real_rustfs = case == RUSTFS;
    let source = Source::new(include_str!("shared_filesystem.py"), "shared_filesystem.py")
        .events([EventKind::Fetch])
        .cell(CLASS)
        .shared_cell(
            CLASS,
            SharedCell {
                schema_version: 1,
                schema_digest: [85; 32],
                initializer: String::new(),
            },
        )?
        .filesystem(CLASS, Policy::default())?;
    // SAFETY: this fixture starts CPython once on its main thread.
    let report = unsafe {
        PythonRuntime::run(Options::default(), source, move |application, _| {
            let store = real_rustfs
                .then(|| rustfs::store("python-filesystem-leader", false))
                .transpose()?;
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(8)
                .enable_all()
                .build()?
                .block_on(async {
                    let mut cluster = shared_cluster::start(
                        application,
                        Deployment {
                            class: CLASS,
                            binding: "FILES",
                            vars: vec![],
                            image: RaftImageStorage::Materialized,
                            minimum: Durability::Quorum,
                            ingress: Ingress::Axum,
                            store,
                        },
                    )
                    .await?;
                    let result = exercise(&mut cluster).await;
                    let closed = cluster.close().await;
                    result?;
                    closed
                })
        })
    }?;
    ensure!(report.complete(), "CPython filesystem fixture did not join");
    Ok(())
}

fn main() -> Result<()> {
    shared_cases::run_named(&CASES, qualify)
}
