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

#[path = "../../../cellar/tests/support/cell_group_primitive_relay.rs"]
mod primitive_relay;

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

fn python_readback(count: Option<u64>, marker: Option<u64>) -> Value {
    let marker = marker.map(|count| json!({"id": "original", "count": count}));
    let snapshots = json!({
        "count": {"present": count.is_some(), "value": count},
        "storage-marker": {"present": marker.is_some(), "value": marker},
    });
    json!({"initial": snapshots, "batch": snapshots, "marker": marker.unwrap_or(json!("absent"))})
}

async fn exercise_cluster(cluster: &shared_cluster::Cluster, python_storage: bool) -> Result<()> {
    let initial = cluster.leader().await?;
    let follower = (initial + 1) % cluster.urls.len();
    let observer = (initial + 2) % cluster.urls.len();
    let url = |voter: usize, route| format!("{}/{route}", cluster.urls[voter]);
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(shared_cluster::TIMEOUT)
        .build()?;
    let read = |voter, route| client.get(url(voter, route));
    let write = |address: String, id, delta| {
        client
            .post(address)
            .json(&json!({"id": id, "delta": delta}))
    };
    let primary = "cells/one";
    let peer = "peer-cells/one";

    let first = json!({"count": 2, "writes": 1});
    let other = json!({"count": 5, "writes": 1});
    if python_storage {
        expect(
            read(observer, "cells/one/storage"),
            StatusCode::OK,
            python_readback(None, None),
        )
        .await?;
    }
    expect(
        write(url(follower, peer), "original", 5),
        StatusCode::OK,
        other.clone(),
    )
    .await?;

    // Drop just the first bytes of a successful upstream reply and confirm
    // the committed guest state through a different voter before replay.
    let upstream = cluster.urls[follower]
        .strip_prefix("http://")
        .context("expected the fixture's loopback HTTP listener")?
        .parse()?;
    let relay = primitive_relay::Relay::start(upstream).await?;
    relay.arm();
    let lost = write(
        format!("http://{}/{primary}", relay.address()),
        "original",
        2,
    )
    .send()
    .await;
    ensure!(lost.is_err(), "the caller received the lost guest reply");
    relay.settled(1)?;
    expect(read(observer, primary), StatusCode::OK, first.clone()).await?;
    if python_storage {
        expect(
            read(observer, "cells/one/storage"),
            StatusCode::OK,
            python_readback(Some(2), Some(2)),
        )
        .await?;
    }

    let successor = cluster.move_leader().await?;
    ensure!(
        successor != initial,
        "the original leader still owns the group"
    );
    let final_state = json!({"count": 6, "writes": 2});
    expect(
        write(url(initial, primary), "next", 4),
        StatusCode::OK,
        final_state.clone(),
    )
    .await?;
    if python_storage {
        expect(
            read(observer, "cells/one/storage"),
            StatusCode::OK,
            python_readback(Some(6), None),
        )
        .await?;
    }
    expect(
        write(url(initial, primary), "original", 2),
        StatusCode::OK,
        first,
    )
    .await?;
    expect(
        write(url(initial, primary), "original", 3),
        StatusCode::CONFLICT,
        json!({"error": "operation identity conflict"}),
    )
    .await?;
    expect(read(successor, primary), StatusCode::OK, final_state).await?;
    expect(read(initial, peer), StatusCode::OK, other).await?;
    if python_storage {
        expect(
            read(successor, "cells/one/storage"),
            StatusCode::OK,
            python_readback(Some(6), None),
        )
        .await?;
        expect(
            read(initial, "peer-cells/one/storage"),
            StatusCode::OK,
            python_readback(Some(5), Some(5)),
        )
        .await?;
    }
    for slot in 0..2 {
        let history = shared_cluster::history_at(slot)?;
        let proof = cluster.cells[observer]
            .group(history)?
            .quorum_membership(shared_cluster::TIMEOUT)
            .await?;
        ensure!(
            proof.replica().scope == history
                && proof.root().route().history == history
                && proof.root().root().cells() == 1
                && proof.configuration().get_voters() == [1, 2, 3],
            "guest storage did not exercise one cell on each RF3 history"
        );
    }
    Ok(())
}

pub fn run(application: Arc<dyn Application>, python_storage: bool) -> Result<()> {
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
            let cluster = shared_cluster::start_with_bindings(
                application,
                deployment,
                &["StoragePeer"],
                |graph| {
                    graph.options.do_classes.push("StoragePeer".into());
                    graph
                        .options
                        .bindings
                        .push(("PEERS".into(), "StoragePeer".into()));
                },
            )
            .await?;
            let checked = exercise_cluster(&cluster, python_storage).await;
            let closed = cluster.close().await;
            checked.and(closed)
        })
}
