// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Guest authority after a durable checkpoint and a change of Raft leadership.

use super::shared_cluster::{history_at, Cluster, TIMEOUT};
use anyhow::{bail, ensure, Context as _, Result};
use cellule::raft::hosting::RaftCellsOperator;
use cellule_javascript::JavaScriptApplication;
use reqwest::{Client, Method};
use serde_json::{json, Value};
use std::time::Duration;

pub(super) async fn exercise(app: &JavaScriptApplication, cluster: &Cluster) -> Result<()> {
    tokio::time::timeout(TIMEOUT, parked_writer(app, cluster))
        .await
        .context("parked JavaScript callback exceeded the shared handler budget")?
}

async fn parked_writer(app: &JavaScriptApplication, cluster: &Cluster) -> Result<()> {
    let client = Client::builder().no_proxy().timeout(TIMEOUT).build()?;
    let leader = cluster.leader().await?;
    let term = RaftCellsOperator::new(&cluster.cells[leader])
        .group(history_at(0)?)?
        .status()
        .await?
        .term;
    let owner = &cluster.urls[leader];
    let peer = &cluster.urls[(leader + 1) % cluster.urls.len()];
    response(&client, Method::GET, owner, "/").await?;
    let held = client.post(format!("{owner}/lifecycle/hold")).send();
    tokio::pin!(held);

    let publish_neighbor = async {
        loop {
            let ready = response(&client, Method::GET, peer, "/lifecycle/ready").await?;
            if ready == true {
                break;
            }
            ensure!(ready == false, "invalid guest lifecycle readiness: {ready}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let checkpoint = response(&client, Method::POST, peer, "/lifecycle/neighbor").await?;
        ensure!(
            checkpoint == "held",
            "neighbor saw wrong checkpoint: {checkpoint}"
        );
        Ok::<(), anyhow::Error>(())
    };
    cellule::asyncrt::select_biased! {
        "reject a completed Fetch before observing the neighbor commit";
        original = &mut held => bail!("held callback finished before the neighbor committed: {original:?}"),
        neighbor = publish_neighbor => neighbor?,
    }

    let (successor, original) = tokio::join!(cluster.move_leader(), &mut held);
    let successor = successor?;
    let status = RaftCellsOperator::new(&cluster.cells[successor])
        .group(history_at(0)?)?
        .status()
        .await?;
    ensure!(
        successor != leader && status.ready && status.term > term,
        "leadership did not move"
    );
    if let Ok(reply) = original {
        ensure!(
            !reply.status().is_success(),
            "retired callback returned success: {}",
            reply.status()
        );
    }
    super::await_active_invocations(app, 0).await?;
    let successor_ingress = &cluster.urls[successor];
    let refused = response(
        &client,
        Method::POST,
        successor_ingress,
        "/lifecycle/try-retired-write",
    )
    .await?;
    ensure!(
        matches!(
            refused["code"].as_str(),
            Some("ContextExpired" | "ContextMismatch")
        ) && refused["outcome"] == "not_committed",
        "retired callback's storage authority: {refused}"
    );
    let state = response(&client, Method::GET, successor_ingress, "/lifecycle/state").await?;
    ensure!(
        state == json!({"checkpoint": "held", "neighbor": "published", "forbidden_present": false}),
        "leadership change altered committed state: {state}"
    );
    Ok(())
}

async fn response(client: &Client, method: Method, url: &str, path: &str) -> Result<Value> {
    let response = client
        .request(method, format!("{url}{path}"))
        .send()
        .await?;
    let status = response.status();
    let body = response.text().await?;
    ensure!(status.is_success(), "{path}: {status}: {body}");
    serde_json::from_str(&body).with_context(|| format!("{path}: {body}"))
}
