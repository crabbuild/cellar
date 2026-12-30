// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The shared-group counter scenario that every language adapter's `Counter`
//! serves: increments through each node's ingress, the declarative
//! initializer, a typed refusal, and alarms before and after a leader move.
//! Each adapter's `Counter` answers the same routes.
#![allow(clippy::disallowed_methods)]

use super::shared_cluster::{Cluster, Deployment, Ingress, TIMEOUT};
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::consensus::{Durability, RaftImageStorage};
use serde_json::{json, Value};
use std::time::Duration;

/// The scenario's deployment: the `Counter` class behind `COUNTERS`.
pub fn deployment(image: RaftImageStorage, minimum: Durability) -> Deployment {
    Deployment {
        class: "Counter",
        binding: "COUNTERS",
        vars: vec![],
        image,
        minimum,
        ingress: Ingress::Native,
        store: None,
    }
}

async fn send(url: &str, method: reqwest::Method, path: &str) -> Result<Value> {
    let response = reqwest::Client::builder()
        .no_proxy()
        .timeout(TIMEOUT)
        .build()?
        .request(method, format!("{url}{path}"))
        .send()
        .await?;
    let status = response.status();
    let body = response.text().await?;
    ensure!(status.is_success(), "{path}: {status}: {body}");
    serde_json::from_str(&body).with_context(|| format!("{path}: {body}"))
}

async fn post(url: &str, path: &str) -> Result<Value> {
    send(url, reqwest::Method::POST, path).await
}

/// Poll the cell's state until `ready` holds; alarms fire without a client.
async fn state_until(cluster: &Cluster, ready: impl Fn(&Value) -> bool) -> Result<Value> {
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    loop {
        let state = send(&cluster.urls[0], reqwest::Method::GET, "/").await?;
        if ready(&state) {
            return Ok(state);
        }
        ensure!(
            tokio::time::Instant::now() < deadline,
            "cell state never reached its expectation: {state}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub async fn exercise(cluster: &Cluster) -> Result<()> {
    cluster.leader().await?;
    // The first request enrolls the cell; ingress on every node reaches it.
    for (index, url) in cluster.urls.iter().enumerate() {
        let value = post(url, "/increment").await?;
        ensure!(value == json!({"count": index + 1}), "increment: {value}");
    }
    let state = send(&cluster.urls[1], reqwest::Method::GET, "/").await?;
    ensure!(
        state == json!({"count": 3, "alarms": 0, "initialized": true}),
        "state before the move: {state}"
    );
    let refused = post(&cluster.urls[2], "/stream-closed").await?;
    ensure!(
        refused == json!({"code": "UnsupportedCapability", "outcome": "not_committed"}),
        "typed refusal: {refused}"
    );
    post(&cluster.urls[0], "/alarm").await?;
    state_until(cluster, |state| state["alarms"] == 1).await?;
    cluster.move_leader().await?;
    // State, the initializer's schema and durable alarms survive the move.
    let value = post(&cluster.urls[0], "/increment").await?;
    ensure!(
        value == json!({"count": 4}),
        "increment after the move: {value}"
    );
    post(&cluster.urls[1], "/alarm").await?;
    state_until(cluster, |state| {
        *state == json!({"count": 4, "alarms": 2, "initialized": true})
    })
    .await?;
    Ok(())
}
