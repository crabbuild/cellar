// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Shared hosted filesystem recovery oracle for the portable guest SDKs.

use super::shared_cluster::{self, Cluster, Deployment, Ingress, TIMEOUT};
use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellule::raft::hosting::RaftCellsOperator;
use cellule::sdk::{consensus::*, Application};
use serde_json::{json, Value};
use std::sync::Arc;

pub const CLASS: &str = "Files";
const MTIME_NS: u64 = 1_700_000_000_123_456_789;

fn stat_integer(value: &Value) -> Option<u64> {
    // Python sends JSON integers. JavaScript preserves the public BigInt
    // metadata as decimal text instead of rounding it through Number.
    value.as_u64().or_else(|| value.as_str()?.parse().ok())
}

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

async fn exercise(cluster: &mut Cluster, retired_code: &str) -> Result<()> {
    let group = shared_cluster::history_at(0)?;
    let leader = cluster.leader().await?;
    let original = RaftCellsOperator::new(&cluster.cells[leader])
        .group(group)?
        .status()
        .await?;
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
    ensure!(stat_integer(&file["inode"]).is_some_and(|inode| inode > 0));
    ensure!(stat_integer(&file["version"]).is_some_and(|version| version > 0));
    ensure!(
        file["kind"] == "File"
            && stat_integer(&file["size"]) == Some(bytes.len() as u64)
            && file["mode"]
                .as_u64()
                .is_some_and(|mode| mode & 0o777 == 0o640)
            && stat_integer(&file["nlink"]) == Some(1)
            && stat_integer(&file["mtime_ns"]) == Some(MTIME_NS)
    );
    ensure!(before["directory"]["kind"] == "Directory");
    ensure!(before["directory"]["inode"] != file["inode"]);
    let cell = CellId::new(before["scope"].as_str().context("published cell scope")?)?;
    let committed = history(cluster, leader, group, &cell).await?;
    let stopped = RaftCellsOperator::new(&cluster.cells[leader])
        .group(group)?
        .status()
        .await?;
    ensure!(
        stopped.ready && stopped.term == original.term && stopped.leader == Some(member),
        "filesystem owner changed before the fault"
    );

    cluster.stop(leader).await?;
    let successor = cluster.leader().await?;
    let active = RaftCellsOperator::new(&cluster.cells[successor])
        .group(group)?
        .status()
        .await?;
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
                "code": retired_code, "outcome": "not_committed",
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

pub async fn run(
    application: Arc<dyn Application>,
    store: Option<Arc<dyn object_store::ObjectStore>>,
    retired_code: &str,
) -> Result<()> {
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
    let result = exercise(&mut cluster, retired_code).await;
    let closed = cluster.close().await;
    result?;
    closed
}
