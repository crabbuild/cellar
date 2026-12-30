// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Run the packaged guest's alarm handlers on the hosted RF3 fixture.

use super::{shared_cluster, storage_fixture};
use anyhow::{ensure, Context as _, Result};
use axum::{extract::State, http::HeaderMap, routing::post, Json, Router};
use cellule::raft::hosting::RaftCellsOperator;
use cellule::sdk::{consensus::*, Application};
use reqwest::StatusCode;
use serde_json::{json, Value};
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
};

const AUTHORIZATION: &str = "Bearer guest-alarm-hosted";
const ACTIVE: &str = "11111111111111111111111111111111";
const DELETED: &str = "22222222222222222222222222222222";

fn now() -> Result<u64> {
    Ok(u64::try_from(
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis(),
    )?)
}

async fn observe(
    State(events): State<mpsc::Sender<Value>>,
    headers: HeaderMap,
    Json(event): Json<Value>,
) -> StatusCode {
    if headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        != Some(AUTHORIZATION)
    {
        return StatusCode::UNAUTHORIZED;
    }
    if events.try_send(event).is_ok() {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

async fn request(request: reqwest::RequestBuilder) -> Result<Value> {
    let response = request.send().await?;
    let status = response.status();
    let body = response.text().await?;
    ensure!(status == StatusCode::OK, "alarm request: {status}: {body}");
    Ok(serde_json::from_str(&body)?)
}

async fn histories(
    cluster: &shared_cluster::Cluster,
    voter: usize,
    one: &str,
    two: &str,
) -> Result<(CellHistory, CellHistory)> {
    let group = shared_cluster::history_at(0)?;
    let resolve = |name| async move {
        cluster.cells[voter]
            .resolve_cell_history(
                group.cluster,
                group.namespace,
                CellId::new(name)?,
                QueryOptions {
                    consistency: QueryConsistency::Linearizable,
                    ..Default::default()
                },
            )
            .await?
            .with_context(|| format!("missing alarm cell history for {name}"))
    };
    tokio::try_join!(resolve(one), resolve(two))
}

async fn exercise(
    cluster: &mut shared_cluster::Cluster,
    events: &mut mpsc::Receiver<Value>,
) -> Result<()> {
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(shared_cluster::TIMEOUT)
        .build()?;
    let group = shared_cluster::history_at(0)?;
    let leader = cluster.leader().await?;
    let original = RaftCellsOperator::new(&cluster.cells[leader])
        .group(group)?
        .status()
        .await?;
    let member = cluster.members[leader];
    let url = cluster.urls[(leader + 1) % cluster.urls.len()].clone();
    let path = |name, action| format!("{url}/alarm-probe/{name}/{action}");
    let (one, two) = tokio::try_join!(
        request(client.get(path("one", "state"))),
        request(client.get(path("two", "state"))),
    )?;
    let one_scope = one["scope"].as_str().context("first alarm scope")?;
    let two_scope = two["scope"].as_str().context("second alarm scope")?;
    ensure!(one_scope != two_scope, "alarm fixtures share a scope");
    for (name, scope, state) in [("one", one_scope, &one), ("two", two_scope, &two)] {
        ensure!(
            *state
                == json!({
                    "name": name, "scope": scope, "attempt": null, "due_ms": null,
                    "alarm_at_ms": null, "fired": [], "completed": null,
                }),
            "unexpected initial alarm state: {state}"
        );
    }
    let before = histories(cluster, leader, one_scope, two_scope).await?;

    tokio::time::timeout(shared_cluster::TIMEOUT, async {
        let due = now()? + 12_000;
        let arm = |name, attempt| {
            request(client.post(path(name, "arm")).json(&json!({
                "attempt": attempt, "due_ms": due,
            })))
        };
        let (one, two) = tokio::try_join!(arm("one", ACTIVE), arm("two", DELETED))?;
        for (name, scope, attempt, state) in [
            ("one", one_scope, ACTIVE, one),
            ("two", two_scope, DELETED, two),
        ] {
            ensure!(
                state
                    == json!({
                        "name": name, "scope": scope, "attempt": attempt, "due_ms": due,
                        "alarm_at_ms": due, "fired": [], "completed": null,
                    }),
                "unexpected armed alarm state: {state}"
            );
        }
        let deleted = json!({
            "name": "two", "scope": two_scope, "attempt": DELETED, "due_ms": due,
            "alarm_at_ms": null, "fired": [], "completed": null,
        });
        let cancelled = request(
            client
                .post(path("two", "delete"))
                .json(&json!({"attempt": DELETED})),
        )
        .await?;
        ensure!(
            cancelled == deleted,
            "unexpected deleted alarm state: {cancelled}"
        );

        let current = RaftCellsOperator::new(&cluster.cells[leader])
            .group(group)?
            .status()
            .await?;
        ensure!(
            current.ready
                && current.leader == Some(member)
                && current.term == original.term
                && now()? < due,
            "the original owner lost leadership before the hosted stop"
        );
        cluster.stop(leader).await?;
        let successor = cluster.leader().await?;
        let ready = RaftCellsOperator::new(&cluster.cells[successor])
            .group(group)?
            .status()
            .await?;
        ensure!(
            ready.term > original.term && ready.leader != Some(member) && now()? < due,
            "the alarm became due before a higher-term owner was ready"
        );

        // The guest must report the callback before any application ingress.
        let event = events
            .recv()
            .await
            .context("hosted alarm observer closed")?;
        ensure!(
            event
                == json!({
                    "name": "one", "scope": one_scope, "attempt": ACTIVE, "scheduled_ms": due,
                }),
            "unexpected hosted alarm delivery: {event}"
        );
        ensure!(
            histories(cluster, successor, one_scope, two_scope).await? == before,
            "alarm history changed"
        );

        let url = &cluster.urls[(successor + 1) % cluster.urls.len()];
        let pending = json!({
            "name": "one", "scope": one_scope, "attempt": ACTIVE, "due_ms": due,
            "alarm_at_ms": null, "fired": [due], "completed": null,
        });
        let mut completed = pending.clone();
        completed["completed"] = json!(due);
        loop {
            let state = request(client.get(format!("{url}/alarm-probe/one/state"))).await?;
            if state == completed {
                break;
            }
            ensure!(state == pending, "unexpected alarm callback state: {state}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let cancelled = request(client.get(format!("{url}/alarm-probe/two/state"))).await?;
        ensure!(
            cancelled == deleted,
            "the deleted alarm changed: {cancelled}"
        );
        Ok::<_, anyhow::Error>(())
    })
    .await
    .context("packaged alarm recovery exceeded the hosted observation window")?
}

pub fn run(application: Arc<dyn Application>) -> Result<()> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()?
        .block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let url = format!("http://{}/alarm", listener.local_addr()?);
            let (send, mut events) = mpsc::channel(4);
            let router = Router::new()
                .route("/alarm", post(observe))
                .with_state(send);
            let (stop, stopped) = oneshot::channel::<()>();
            let server = axum::serve(listener, router).with_graceful_shutdown(async {
                let _ = stopped.await;
            });
            let check = async {
                let mut cluster = storage_fixture::start_with_vars(
                    application,
                    None,
                    vec![
                        ("ALARM_OBSERVER".into(), url),
                        (
                            "ALARM_OBSERVER_TOKEN".into(),
                            AUTHORIZATION.trim_start_matches("Bearer ").into(),
                        ),
                    ],
                )
                .await?;
                let checked = exercise(&mut cluster, &mut events).await;
                let closed = cluster.close().await;
                checked.and(closed)?;
                ensure!(
                    matches!(events.try_recv(), Err(mpsc::error::TryRecvError::Empty)),
                    "an extra alarm callback reached the hosted observer"
                );
                Ok::<_, anyhow::Error>(())
            };
            let (checked, served) = tokio::join!(
                async {
                    let result = check.await;
                    let _ = stop.send(());
                    result
                },
                async { server.await }
            );
            checked?;
            Ok(served?)
        })
}
