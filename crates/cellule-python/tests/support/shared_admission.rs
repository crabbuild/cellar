// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! CPython application admission on a native RF3 shared group.

use super::{
    python_control::{call as control, observe},
    shared_cluster::{self, Cluster, TIMEOUT},
    shared_lifecycle::{check_retired, response},
};
use anyhow::{ensure, Context as _, Result};
use cellule::raft::hosting::RaftCellsOperator;
use cellule_python::PythonApplication;
use reqwest::{Client, Method, StatusCode};
use serde_json::{json, Value};
use std::time::Duration;

pub(super) const MAX_INVOCATIONS: usize = 3;

pub(super) async fn exercise(application: &PythonApplication, cluster: Cluster) -> Result<()> {
    let mut parked = None;
    let mut application_hold = None;
    let exercised = tokio::time::timeout(TIMEOUT, async {
        let client = Client::builder().no_proxy().timeout(TIMEOUT).build()?;
        let leader = cluster.leader().await?;
        let owner = &cluster.urls[leader];
        let peer = &cluster.urls[(leader + 1) % cluster.urls.len()];
        let group = RaftCellsOperator::new(&cluster.cells[leader]).group(shared_cluster::history_at(0)?)?;
        let before = group.status().await?;
        ensure!(before.ready && before.leader == Some(cluster.members[leader]));
        for (url, path) in [(owner, "/"), (peer, "/admission-target")] {
            let state = response(&client, Method::GET, url, path).await?;
            ensure!(state["count"] == 0, "unexpected initial state: {state}");
        }

        // A forwarded parent and Alice's parked child retain two of the
        // three permits. Bob can acquire his own cell's writer independently.
        parked = Some(tokio::spawn(
            client.post(format!("{peer}/lifecycle/hold")).send(),
        ));
        loop {
            let ready = response(&client, Method::GET, owner, "/lifecycle/ready").await?;
            if ready == true {
                break;
            }
            ensure!(ready == false, "invalid parked callback readiness: {ready}");
            ensure!(parked.as_ref().is_some_and(|task| !task.is_finished()));
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        await_admission(application, 2).await?;
        let nested = response(&client, Method::POST, peer, "/admission-target").await?;
        ensure!(
            nested == json!({"code":"Overloaded","outcome":"unknown"}),
            "follower-routed target lost its typed admission refusal: {nested}"
        );
        ensure!(control("snapshot")?["target_visits"] == 0, "refused target entered Python");
        await_admission(application, 2).await?;

        application_hold = Some(tokio::spawn(
            client.get(format!("{owner}/hold-application")).send(),
        ));
        observe(|view| view["application_held"] == true).await?;
        await_admission(application, MAX_INVOCATIONS).await?;
        let refused = client.get(format!("{peer}/admission-ready")).send().await?;
        ensure!(
            refused.status() == StatusCode::SERVICE_UNAVAILABLE
                && refused.headers().get("x-cellule-overload")
                    .and_then(|value| value.to_str().ok()) == Some("application"),
            "expected application admission refusal, got {}", refused.status()
        );
        let body = refused.json::<Value>().await?;
        ensure!(
            body == json!({"error":"application admission refused","code":"Overloaded","outcome":"unknown"}),
            "incorrect ingress overload outcome: {body}"
        );
        ensure!(parked.as_ref().is_some_and(|task| !task.is_finished()));
        ensure!(application_hold.as_ref().is_some_and(|task| !task.is_finished()));

        // The supervisor releases only the stateless barrier. The shared
        // invocation is cancelled through the ordinary public route.
        control("release_admission")?;
        let released = application_hold.as_mut().context("missing application hold")?.await??;
        application_hold = None;
        ensure!(released.error_for_status()?.json::<bool>().await?);
        await_admission(application, 2).await?;
        ensure!(response(&client, Method::POST, owner, "/lifecycle/cancel").await? == true);
        let original = parked.as_mut().context("missing parked callback")?.await??;
        parked = None;
        ensure!(original.status().is_server_error(), "cancelled callback returned {}", original.status());
        await_admission(application, 0).await?;

        ensure!(
            response(&client, Method::POST, peer, "/lifecycle/neighbor").await? == "held",
            "the replacement writer could not read the parked callback's checkpoint"
        );
        check_retired(&client, peer).await?;
        ensure!(control("snapshot")?["target_visits"] == 0, "the refused call was rerun");
        let fresh = response(&client, Method::POST, peer, "/admission-target").await?;
        ensure!(
            fresh == json!({"count": 1}) && control("snapshot")?["target_visits"] == 1,
            "new invocation after admission recovery: {fresh}"
        );
        let after = group.status().await?;
        ensure!(
            after.ready && after.term == before.term && after.leader == before.leader,
            "the admission test crossed a change of owner"
        );
        await_admission(application, 0).await
    })
    .await
    .context("CPython admission probe exceeded the fixture budget")
    .and_then(|result| result);

    // Keep pending transports alive until the native owners have joined,
    // including when an earlier assertion reports a failure.
    let closed = cluster.close().await;
    for task in [parked, application_hold].into_iter().flatten() {
        task.abort();
        let _ = task.await;
    }
    exercised.and(closed)
}

async fn await_admission(application: &PythonApplication, expected: usize) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let bridge = application.bridge_report();
            if bridge.native_invocations == expected
                && (expected != 0
                    || (bridge.queued_bytes == 0
                        && bridge.pending_reservations == 0
                        && bridge.operations.settled()))
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .with_context(|| format!("expected {expected} live Python admission permits"))
}
