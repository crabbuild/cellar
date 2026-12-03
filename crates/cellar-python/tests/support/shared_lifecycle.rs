// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! One native RF3 callback parks after a proof, then loses its guest authority.

use super::shared_cluster::{Cluster, TIMEOUT};
use anyhow::{bail, ensure, Context as _, Result};
use reqwest::{Client, Method};
use serde_json::{json, Value};
use std::time::Duration;

pub(super) async fn exercise(cluster: &Cluster) -> Result<()> {
    tokio::time::timeout(TIMEOUT, parked_writer(cluster))
        .await
        .context("parked Python callback exceeded the shared handler budget")?
}

async fn parked_writer(cluster: &Cluster) -> Result<()> {
    let client = Client::builder().no_proxy().timeout(TIMEOUT).build()?;
    let leader = cluster.leader().await?;
    let owner = &cluster.urls[leader];
    let peer = &cluster.urls[(leader + 1) % cluster.urls.len()];
    let held = client.post(format!("{owner}/lifecycle/hold")).send();
    tokio::pin!(held);

    tokio::select! {
        biased;
        original = &mut held => bail!("held callback finished before the neighbor committed: {original:?}"),
        neighbor = publish_neighbor(&client, peer) => neighbor?,
    }

    let (cancelled, original) = tokio::join!(
        response(&client, Method::POST, peer, "/lifecycle/cancel"),
        &mut held,
    );
    ensure!(cancelled? == true, "the guest callback was not cancelled");
    let status = original?.status();
    ensure!(
        status.is_server_error(),
        "cancelled callback returned {status}"
    );
    check_retired(&client, peer).await
}

pub(super) async fn publish_neighbor(client: &Client, peer: &str) -> Result<()> {
    loop {
        let ready = response(client, Method::GET, peer, "/lifecycle/ready").await?;
        if ready == true {
            break;
        }
        ensure!(ready == false, "invalid guest lifecycle readiness: {ready}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let checkpoint = response(client, Method::POST, peer, "/lifecycle/neighbor").await?;
    ensure!(
        checkpoint == "held",
        "neighbor saw wrong checkpoint: {checkpoint}"
    );
    Ok(())
}

pub(super) async fn check_retired(client: &Client, peer: &str) -> Result<()> {
    let refused = response(client, Method::POST, peer, "/lifecycle/try-retired-write").await?;
    ensure!(
        refused == json!({"code": "ContextExpired", "outcome": "not_committed"}),
        "retired callback's storage authority: {refused}"
    );
    check_checkpoint(client, peer).await
}

pub(super) async fn check_checkpoint(client: &Client, peer: &str) -> Result<()> {
    let state = response(client, Method::GET, peer, "/lifecycle/state").await?;
    ensure!(
        state == json!({"checkpoint": "held", "neighbor": "published", "forbidden_present": false}),
        "retiring the callback changed committed state: {state}"
    );
    Ok(())
}

pub(super) async fn response(
    client: &Client,
    method: Method,
    url: &str,
    path: &str,
) -> Result<Value> {
    let response = client
        .request(method, format!("{url}{path}"))
        .send()
        .await?;
    let status = response.status();
    let body = response.text().await?;
    ensure!(status.is_success(), "{path}: {status}: {body}");
    serde_json::from_str(&body).with_context(|| format!("{path}: {body}"))
}
