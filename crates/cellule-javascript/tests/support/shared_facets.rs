// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The shared-group facet scenario that every language adapter's `Parent`
//! serves. The parent opens a `Ledger` facet, which opens a nested `audit`
//! facet. Child writes commit with the parent's command; a failed child rolls
//! back; abort keeps the child's database and refuses the old handle; delete
//! removes it; and the child databases survive a leader move.
#![allow(clippy::disallowed_methods)]

use super::shared_cluster::{Cluster, Deployment, Ingress, TIMEOUT};
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::consensus::{Durability, RaftImageStorage};
use serde_json::{json, Value};

/// The scenario's deployment: the `Parent` class behind `PARENTS`.
pub fn deployment(image: RaftImageStorage, minimum: Durability) -> Deployment {
    Deployment {
        class: "Parent",
        binding: "PARENTS",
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

pub async fn post(url: &str, path: &str) -> Result<Value> {
    send(url, reqwest::Method::POST, path).await
}

pub async fn get(url: &str, path: &str) -> Result<Value> {
    send(url, reqwest::Method::GET, path).await
}

pub async fn exercise(cluster: &Cluster) -> Result<()> {
    cluster.leader().await?;
    // Ingress on every node reaches the parent; each deposit commits the
    // parent's count and both child databases in one command.
    for (index, url) in cluster.urls.iter().enumerate() {
        let value = post(url, "/deposit").await?;
        let n = index as u64 + 1;
        ensure!(
            value == json!({"deposits": n, "balance": n, "notes": n}),
            "deposit {n}: {value}"
        );
    }
    let failed = post(&cluster.urls[1], "/fail").await?;
    ensure!(
        failed["code"].is_string() && failed["balance"] == 3,
        "a failed child was not rolled back: {failed}"
    );
    let aborted = post(&cluster.urls[2], "/abort").await?;
    ensure!(
        aborted == json!({"stale": "FacetAborted", "balance": 3}),
        "abort lost the child database or kept the old handle: {aborted}"
    );
    let deleted = post(&cluster.urls[0], "/delete").await?;
    ensure!(
        deleted == json!({"before": 1, "after": 0}),
        "delete kept the child database: {deleted}"
    );
    let unknown = post(&cluster.urls[0], "/unknown").await?;
    ensure!(
        unknown == json!({"code": "UnsupportedCapability", "outcome": "not_committed"}),
        "an undeclared facet class: {unknown}"
    );
    let before = get(&cluster.urls[1], "/").await?;
    ensure!(
        before == json!({"deposits": 3, "balance": 3, "notes": 3}),
        "state before the move: {before}"
    );
    // The child databases live in the replicated parent image.
    let upgraded = post(&cluster.urls[1], "/upgrade").await?;
    ensure!(
        upgraded
            == json!({"first":37,"value":38,"stale":"FacetAborted","mismatch":"UnsupportedCapability"}),
        "upgrade: {upgraded}"
    );
    cluster.move_leader().await?;
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    loop {
        let state = get(&cluster.urls[2], "/upgraded").await?;
        if state == json!({"value":38, "alarms":1}) {
            break;
        }
        ensure!(
            state == json!({"value":38,"alarms":0}) && tokio::time::Instant::now() < deadline,
            "upgraded facet alarm: {state}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    }
    let after = get(&cluster.urls[2], "/").await?;
    ensure!(after == before, "state after the move: {after}");
    let value = post(&cluster.urls[0], "/deposit").await?;
    ensure!(
        value == json!({"deposits": 4, "balance": 4, "notes": 4}),
        "deposit after the move: {value}"
    );
    Ok(())
}
