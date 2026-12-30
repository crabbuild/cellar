// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Retire a packaged guest callback at the native ingress deadline.

use super::shared_cluster::{history_at, Cluster, TIMEOUT};
use super::storage_fixture::{self, expect};
use anyhow::{bail, ensure, Context as _, Result};
use cellule::raft::hosting::RaftCellsOperator;
use cellule_javascript::JavaScriptApplication;
use reqwest::{Client, StatusCode};
use serde_json::{json, Value};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

pub(super) fn run(
    app: Arc<JavaScriptApplication>,
    case: &str,
) -> Result<Arc<JavaScriptApplication>> {
    let store = super::rustfs::store(case, false)?;
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()?
        .block_on(async {
            let cluster = storage_fixture::start(app.clone(), Some(store)).await?;
            let checked = tokio::time::timeout(TIMEOUT, exercise(&app, &cluster))
                .await
                .context("deadline regression exceeded the fixture budget")
                .and_then(|result| result);
            let closed = cluster.close().await;
            checked.and(closed)
        })?;
    Ok(app)
}

pub(super) fn check_joined(app: &JavaScriptApplication) -> Result<()> {
    let usage = app.bridge_usage();
    ensure!(
        usage.stopped && usage.active_invocations == 0 && usage.retained_bytes == 0,
        "joined runtime retained bridge resources: {usage:?}"
    );
    Ok(())
}

async fn exercise(app: &JavaScriptApplication, cluster: &Cluster) -> Result<()> {
    let client = Client::builder().no_proxy().timeout(TIMEOUT).build()?;
    let leader = cluster.leader().await?;
    let owner = &cluster.urls[leader];
    let peer = &cluster.urls[(leader + 1) % cluster.urls.len()];
    let group = RaftCellsOperator::new(&cluster.cells[leader]).group(history_at(0)?)?;
    let member = Some(cluster.members[leader]);
    let original = group.status().await?;
    ensure!(original.ready && original.leader == member);
    let state = |ingress: &str| client.get(format!("{ingress}/lifecycle/state"));
    expect(
        state(peer),
        StatusCode::OK,
        json!({
            "checkpoint": null, "neighbor": null, "forbidden_present": false,
        }),
    )
    .await?;

    let started = Instant::now();
    let held = client.post(format!("{owner}/lifecycle/hold")).send();
    tokio::pin!(held);
    cellule::asyncrt::select_biased! {
        "reject a completed Fetch before observing the neighbor commit";
        original = &mut held => bail!("held callback finished before the neighbor committed: {original:?}"),
        neighbor = publish_neighbor(&client, peer) => neighbor?,
    }
    let parked = app.bridge_usage();
    ensure!(
        !parked.stopped && parked.active_invocations > 0,
        "parked bridge usage: {parked:?}"
    );

    // Keep the original request alive. The client watchdog does not fire while
    // the native ingress wait and its guest invocation retire.
    let expired = held.await?;
    let elapsed = started.elapsed();
    let status = expired.status();
    let body = expired.text().await?;
    ensure!(
        status == StatusCode::INTERNAL_SERVER_ERROR
            && body == "Worker failed: JavaScript handler failed",
        "expired callback returned {status}: {body}"
    );
    let budget = Duration::from_millis(super::native::OPERATION_DEADLINE_MS);
    ensure!(
        elapsed + Duration::from_millis(1) >= budget && elapsed < budget + Duration::from_secs(2),
        "callback answered at {elapsed:?}; expected the {budget:?} ingress deadline"
    );
    loop {
        let usage = app.bridge_usage();
        ensure!(
            !usage.stopped,
            "deadline stopped the guest runtime: {usage:?}"
        );
        if usage.active_invocations == 0 && usage.retained_bytes == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    expect(
        client.post(format!("{peer}/lifecycle/try-retired-write")),
        StatusCode::OK,
        json!({"code":"ContextMismatch", "outcome":"not_committed"}),
    )
    .await?;
    let checkpoint =
        json!({"checkpoint":"held", "neighbor":"published", "forbidden_present": false});
    expect(state(peer), StatusCode::OK, checkpoint.clone()).await?;
    let fresh = json!({"count":1, "writes":1});
    expect(
        client
            .post(format!("{peer}/cells/one"))
            .json(&json!({"id":"after-deadline", "delta":1})),
        StatusCode::OK,
        fresh.clone(),
    )
    .await?;
    expect(
        client.get(format!("{owner}/cells/one")),
        StatusCode::OK,
        fresh,
    )
    .await?;
    expect(state(owner), StatusCode::OK, checkpoint).await?;
    storage_fixture::exercise_writer_parking(cluster, &client, leader).await?;
    let after = group.status().await?;
    ensure!(
        after.ready && after.leader == member && after.term == original.term,
        "callback expiry changed its owner or term"
    );
    eprintln!(
        "JavaScript callback expired after {elapsed:?} with voter {} still in term {}: {body}",
        cluster.members[leader],
        after.term.get()
    );
    Ok(())
}

async fn publish_neighbor(client: &Client, peer: &str) -> Result<()> {
    loop {
        let observed = client
            .get(format!("{peer}/lifecycle/ready"))
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        if observed == true {
            break;
        }
        ensure!(
            observed == false,
            "invalid guest lifecycle readiness: {observed}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    expect(
        client.post(format!("{peer}/lifecycle/neighbor")),
        StatusCode::OK,
        json!("held"),
    )
    .await
}
