// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! One native RF3 callback parks after a proof, then loses its guest authority.

use super::shared_cluster::{Cluster, TIMEOUT};
use anyhow::{bail, ensure, Context as _, Result};
use cellar_python::PythonApplication;
use reqwest::{Client, Method, StatusCode};
use serde_json::{json, Value};
use std::time::{Duration, Instant};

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

#[allow(dead_code)] // Only the packaged test uses the real-store deadline case.
pub(super) async fn exercise_deadline(
    application: &PythonApplication,
    cluster: &Cluster,
) -> Result<()> {
    tokio::time::timeout(TIMEOUT, expired_writer(application, cluster))
        .await
        .context("expired Python callback exceeded the shared handler budget")?
}

async fn expired_writer(application: &PythonApplication, cluster: &Cluster) -> Result<()> {
    let client = Client::builder().no_proxy().timeout(TIMEOUT).build()?;
    let leader = cluster.leader().await?;
    let owner = &cluster.urls[leader];
    let peer = &cluster.urls[(leader + 1) % cluster.urls.len()];
    let group = cluster.cells[leader].group(super::shared_cluster::history_at(0)?)?;
    let member = Some(cluster.members[leader]);
    let original = group.status().await?;
    ensure!(original.ready && original.leader == member);
    ensure!(
        response(&client, Method::GET, peer, "/lifecycle/state").await?
            == json!({"checkpoint": null, "neighbor": null, "forbidden_present": false}),
        "the deadline case requires a newly enrolled cell"
    );

    let started = Instant::now();
    let held = client.post(format!("{owner}/lifecycle/hold")).send();
    tokio::pin!(held);
    tokio::select! {
        biased;
        original = &mut held => bail!("held callback finished before the neighbor committed: {original:?}"),
        neighbor = publish_neighbor(&client, peer) => neighbor?,
    }
    ensure!(
        application.bridge_report().native_invocations > 0,
        "parked callback had released bridge admission"
    );

    // Keep the request alive past ingress expiry. Python's public Fetch hides
    // the underlying submitted host verdict behind its sanitized handler error.
    let expired = held.await?;
    let elapsed = started.elapsed();
    let status = expired.status();
    let body = expired.text().await?;
    ensure!(
        status == StatusCode::INTERNAL_SERVER_ERROR
            && body == "Worker failed: Python handler failed",
        "expired callback returned {status}: {body}"
    );
    let budget = Duration::from_millis(super::native::OPERATION_DEADLINE_MS);
    ensure!(
        elapsed + Duration::from_millis(1) >= budget && elapsed < budget + Duration::from_secs(2),
        "callback answered at {elapsed:?}; expected the {budget:?} ingress deadline"
    );

    // Joining the cancelled task can lag the reply. The outer fixture budget
    // bounds this live check independently of the original request deadline.
    loop {
        let bridge = application.bridge_report();
        if bridge.native_invocations == 0
            && bridge.queued_bytes == 0
            && bridge.pending_reservations == 0
            && bridge.operations.settled()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    check_retired(&client, peer).await?;

    let fresh = client
        .post(format!("{peer}/cells/one"))
        .json(&json!({"id": "after-deadline", "delta": 1}))
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    ensure!(
        fresh == json!({"count": 1, "writes": 1}),
        "fresh call: {fresh}"
    );
    ensure!(response(&client, Method::GET, owner, "/cells/one").await? == fresh);
    check_checkpoint(&client, owner).await?;
    super::storage_fixture::exercise_writer_parking(cluster, &client, leader).await?;
    let after = group.status().await?;
    ensure!(
        after.ready && after.leader == member && after.term == original.term,
        "callback expiry changed its owner or term"
    );
    eprintln!(
        "Python callback expired after {elapsed:?} with voter {} still in term {}",
        cluster.members[leader],
        after.term.get()
    );
    Ok(())
}

async fn publish_neighbor(client: &Client, peer: &str) -> Result<()> {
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

async fn check_retired(client: &Client, peer: &str) -> Result<()> {
    let refused = response(client, Method::POST, peer, "/lifecycle/try-retired-write").await?;
    ensure!(
        refused == json!({"code": "ContextExpired", "outcome": "not_committed"}),
        "retired callback's storage authority: {refused}"
    );
    check_checkpoint(client, peer).await
}

async fn check_checkpoint(client: &Client, peer: &str) -> Result<()> {
    let state = response(client, Method::GET, peer, "/lifecycle/state").await?;
    ensure!(
        state == json!({"checkpoint": "held", "neighbor": "published", "forbidden_present": false}),
        "retiring the callback changed committed state: {state}"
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
