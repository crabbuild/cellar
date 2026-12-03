// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

#![cfg(any(feature = "embed", feature = "node"))]
#![allow(clippy::disallowed_methods)]

use anyhow::{ensure, Context as _, Result};
use cellar::sdk::consensus::{Durability, RaftImageStorage};
use cellar_javascript::{EventKind, JavaScriptApplication, Options, SharedCell, Source};
use reqwest::{RequestBuilder, StatusCode};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};

#[path = "support/native.rs"]
mod native;
#[path = "support/shared_cluster.rs"]
mod shared_cluster;

fn registration(source: Source) -> Result<Source> {
    const INITIALIZER: &str = "CREATE TABLE updates (id TEXT PRIMARY KEY, delta INTEGER NOT NULL);";
    source
        .events([EventKind::Fetch])
        .cell_events("StorageProbe", [EventKind::Fetch])
        .shared_cell(
            "StorageProbe",
            SharedCell {
                schema_version: 1,
                schema_digest: Sha256::digest(INITIALIZER.as_bytes()).into(),
                initializer: INITIALIZER.into(),
            },
        )
}

fn options() -> Options {
    Options {
        turn_timeout: Duration::from_secs(2),
        ..Options::default()
    }
}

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

fn exercise(application: Arc<JavaScriptApplication>) -> Result<()> {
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

#[cfg(feature = "node")]
#[test]
fn node_packaged_storage_survives_leader_transfer() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let sdk = directory.path().join("node_modules/@cellar/sdk");
    std::fs::create_dir_all(&sdk)?;
    for (path, bytes) in [
        (
            directory.path().join("app.mjs"),
            include_bytes!("../../../examples/primitive-guest-storage/app.mjs").as_slice(),
        ),
        (
            directory.path().join("package.json"),
            include_bytes!("../../../examples/primitive-guest-storage/package.json").as_slice(),
        ),
        (
            sdk.join("package.json"),
            include_bytes!("../../../packages/cellar-sdk/package.json").as_slice(),
        ),
        (
            sdk.join("index.js"),
            include_bytes!("../../../packages/cellar-sdk/index.js").as_slice(),
        ),
    ] {
        std::fs::write(path, bytes)?;
    }
    let mut node = cellar_javascript::NodeOptions::new(directory.path().join("app.mjs"));
    if let Some(executable) = std::env::var_os("CELLAR_TEST_NODE_EXECUTABLE") {
        node.executable = executable.into();
    }
    cellar_javascript::NodeRuntime::run(options(), node, registration(Source::module())?, exercise)
}

#[cfg(feature = "embed")]
#[test]
#[ignore = "requires built guest application bundle"]
fn v8_bundled_storage_survives_leader_transfer() -> Result<()> {
    let bundle = std::env::var_os("CELLAR_PRIMITIVE_JAVASCRIPT_BUNDLE")
        .context("set CELLAR_PRIMITIVE_JAVASCRIPT_BUNDLE to the built app.bundle.js")?;
    let code = std::fs::read_to_string(bundle)?;
    cellar_javascript::JavaScriptRuntime::run(
        options(),
        registration(Source::new(code, "primitive-guest-storage.bundle.js"))?,
        exercise,
    )
}
