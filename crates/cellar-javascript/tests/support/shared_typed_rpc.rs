// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Run the generated Counter caller and provider through shared native ingress.
use super::shared_cluster::{self, Cluster, Deployment, Ingress, TIMEOUT};
use anyhow::{ensure, Result};
use cellar::sdk::{consensus::*, Application};
use serde_json::{json, Value};
use std::sync::Arc;

pub const SERVICE: &str = "example.counter.v1.Counter";
pub const DESCRIPTOR: &[u8] = include_bytes!("../../../../tools/rpc/fixtures/counter.binpb");
const WIDE: &str = "9007199254740993";

async fn request(
    client: &reqwest::Client,
    cluster: &Cluster,
    voter: usize,
    path: &str,
    query: &[(&str, &str)],
    expected: Value,
) -> Result<()> {
    let response = client
        .get(format!("{}/rpc/{path}", cluster.urls[voter]))
        .query(query)
        .send()
        .await?;
    let status = response.status();
    let body = response.text().await?;
    ensure!(
        status.is_success(),
        "{path} via voter {voter}: {status}: {body}"
    );
    let actual: Value = serde_json::from_str(&body)?;
    ensure!(
        actual == expected,
        "{path} via voter {voter}: expected {expected}, got {actual}"
    );
    Ok(())
}

pub async fn run(
    application: Arc<dyn Application>,
    class: &'static str,
    binding: &'static str,
    target: &str,
    image: RaftImageStorage,
    minimum: Durability,
    store: Option<Arc<dyn object_store::ObjectStore>>,
) -> Result<()> {
    let cluster = shared_cluster::start(
        application,
        Deployment {
            class,
            binding,
            vars: vec![],
            image,
            minimum,
            ingress: Ingress::Native,
            store,
        },
    )
    .await?;
    let outcome = async {
        let leader = cluster.leader().await?;
        let caller = (leader + 1) % cluster.urls.len();
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(TIMEOUT)
            .build()?;
        let read = [("target", target)];
        let original = [("target", target), ("delta", WIDE), ("id", "original")];
        request(
            &client,
            &cluster,
            caller,
            "read",
            &read,
            json!({"value": "0"}),
        )
        .await?;
        request(
            &client,
            &cluster,
            caller,
            "increment",
            &original,
            json!({"value": WIDE}),
        )
        .await?;
        let successor = cluster.move_leader().await?;
        ensure!(
            successor != leader,
            "the provider group did not change leaders"
        );
        request(
            &client,
            &cluster,
            leader,
            "increment",
            &original,
            json!({"value": WIDE}),
        )
        .await?;
        let conflict = [("target", target), ("delta", "1"), ("id", "original")];
        request(
            &client,
            &cluster,
            leader,
            "increment",
            &conflict,
            json!({"error": "operation_conflict"}),
        )
        .await?;
        let observer = (successor + 1) % cluster.urls.len();
        request(
            &client,
            &cluster,
            observer,
            "read",
            &read,
            json!({"value": WIDE}),
        )
        .await?;
        let next = [("target", target), ("delta", "7"), ("id", "next")];
        request(
            &client,
            &cluster,
            leader,
            "increment",
            &next,
            json!({"value": "9007199254741000"}),
        )
        .await?;
        request(
            &client,
            &cluster,
            observer,
            "read",
            &read,
            json!({"value": "9007199254741000"}),
        )
        .await?;
        Ok(())
    }
    .await;
    let closed = cluster.close().await;
    outcome.and(closed)
}
