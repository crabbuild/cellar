// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Common native RF3 HTTP and leader-transfer checks for guest storage.

use super::shared_cluster;
use anyhow::{ensure, Context as _, Result};
use cellar::sdk::{
    consensus::{Durability, RaftImageStorage},
    Application,
};
use reqwest::{RequestBuilder, StatusCode};
use serde_json::{json, Value};
use std::sync::Arc;

pub const INITIALIZER: &str =
    include_str!("../../../../examples/primitive-guest-storage/schema.sql");

async fn expect(request: RequestBuilder, status: StatusCode, expected: Value) -> Result<()> {
    let response = request.send().await?;
    let url = response.url().clone();
    let actual_status = response.status();
    let body = response.text().await?;
    ensure!(actual_status == status, "{url}: {actual_status}: {body}");
    let actual: Value = serde_json::from_str(&body).with_context(|| format!("{url}: {body}"))?;
    ensure!(
        actual == expected,
        "{url}: expected {expected}, got {actual}"
    );
    Ok(())
}

async fn exercise_cluster(cluster: &shared_cluster::Cluster) -> Result<()> {
    let initial = cluster.leader().await?;
    let follower = (initial + 1) % cluster.urls.len();
    let url = |voter: usize, cell| format!("{}/cells/{cell}", cluster.urls[voter]);
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(shared_cluster::TIMEOUT)
        .build()?;
    let read = |voter, cell| client.get(url(voter, cell));
    let write = |voter, cell, id, delta| {
        client
            .post(url(voter, cell))
            .json(&json!({"id": id, "delta": delta}))
    };

    let first = json!({"count": 2, "writes": 1});
    let other = json!({"count": 5, "writes": 1});
    expect(
        write(follower, "one", "original", 2),
        StatusCode::OK,
        first.clone(),
    )
    .await?;
    expect(
        write(follower, "two", "original", 5),
        StatusCode::OK,
        other.clone(),
    )
    .await?;

    let successor = cluster.move_leader().await?;
    ensure!(
        successor != initial,
        "the original leader still owns the group"
    );
    let final_state = json!({"count": 6, "writes": 2});
    expect(
        write(initial, "one", "next", 4),
        StatusCode::OK,
        final_state.clone(),
    )
    .await?;
    expect(write(initial, "one", "original", 2), StatusCode::OK, first).await?;
    expect(
        write(initial, "one", "original", 3),
        StatusCode::CONFLICT,
        json!({"error": "operation identity conflict"}),
    )
    .await?;
    expect(read(successor, "one"), StatusCode::OK, final_state).await?;
    expect(read(initial, "two"), StatusCode::OK, other).await
}

pub fn run(application: Arc<dyn Application>) -> Result<()> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()?
        .block_on(async move {
            let deployment = shared_cluster::Deployment {
                class: "StorageProbe",
                binding: "PROBES",
                vars: vec![],
                image: RaftImageStorage::Materialized,
                minimum: Durability::Quorum,
                ingress: shared_cluster::Ingress::Native,
                store: None,
            };
            let cluster = shared_cluster::start(application, deployment).await?;
            let checked = exercise_cluster(&cluster).await;
            let closed = cluster.close().await;
            checked.and(closed)
        })
}
