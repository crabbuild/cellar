// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

#![allow(clippy::disallowed_methods)]
#![recursion_limit = "256"]

use anyhow::{ensure, Context as _, Result};
use axum::{extract::State, http::StatusCode, routing::post, Json, Router};
use cellule::raft::hosting::RaftCellsOperator;
use cellule::sdk::consensus::*;
use cellule_python::{EventKind, Options, PythonRuntime, SharedCell, Source};
use serde_json::{json, Value};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
};

#[path = "../../cellule-javascript/tests/support/native.rs"]
mod native;
#[path = "../../cellule/tests/support/cell_group_rustfs.rs"]
#[allow(dead_code)]
mod rustfs;
#[path = "support/shared_cases.rs"]
mod shared_cases;
#[path = "../../cellule-javascript/tests/support/shared_cluster.rs"]
#[allow(dead_code)]
mod shared_cluster;

use shared_cluster::{Cluster, Deployment, Ingress, TIMEOUT};

const DEV: &str = "python_shared_alarm_fires_after_its_leader_stops";
const RUSTFS: &str = "rustfs_python_shared_alarm_fires_after_its_leader_stops";
const CASES: [(&str, bool); 2] = [(DEV, false), (RUSTFS, true)];
const CLASS: &str = "AlarmProbe";
const ARM_DELAY_MS: i64 = 12_000;

fn now() -> Result<i64> {
    Ok(i64::try_from(
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis(),
    )?)
}

async fn observe(
    State(events): State<mpsc::Sender<Value>>,
    Json(event): Json<Value>,
) -> StatusCode {
    if events.try_send(event).is_ok() {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

async fn request(
    client: &reqwest::Client,
    url: &str,
    method: reqwest::Method,
    path: &str,
) -> Result<Value> {
    let response = client
        .request(method, format!("{url}{path}"))
        .send()
        .await?;
    let status = response.status();
    let body = response.text().await?;
    ensure!(status.is_success(), "{path}: {status}: {body}");
    Ok(serde_json::from_str(&body)?)
}

async fn history(cluster: &Cluster, voter: usize, id: &str) -> Result<CellHistory> {
    let group = shared_cluster::history_at(0)?;
    cluster.cells[voter]
        .resolve_cell_history(
            group.cluster,
            group.namespace,
            CellId::new(id)?,
            QueryOptions {
                consistency: QueryConsistency::Linearizable,
                ..Default::default()
            },
        )
        .await?
        .context("alarm cell history")
}

async fn exercise(cluster: &mut Cluster, events: &mut mpsc::Receiver<Value>) -> Result<()> {
    let group = shared_cluster::history_at(0)?;
    let leader = cluster.leader().await?;
    let original = RaftCellsOperator::new(&cluster.cells[leader])
        .group(group)?
        .status()
        .await?;
    let member = cluster.members[leader];
    ensure!(original.ready && original.leader == Some(member));
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(TIMEOUT)
        .build()?;
    let ingress = (leader + 1) % cluster.urls.len();
    let url = cluster.urls[ingress].clone();
    let get = reqwest::Method::GET;
    let post = reqwest::Method::POST;
    let (kept, cancelled) = tokio::try_join!(
        request(&client, &url, get.clone(), "/kept/state"),
        request(&client, &url, get.clone(), "/cancelled/state"),
    )?;
    let kept_id = kept["scope"].as_str().context("kept alarm cell scope")?;
    let cancelled_id = cancelled["scope"]
        .as_str()
        .context("cancelled alarm cell scope")?;
    ensure!(kept_id != cancelled_id, "alarm probes use the same cell");
    ensure!(
        kept == json!({"scope": kept_id, "due": null, "alarm": null, "calls": [], "completed": null})
    );
    ensure!(
        cancelled
            == json!({"scope": cancelled_id, "due": null, "alarm": null, "calls": [], "completed": null})
    );
    let (kept_history, cancelled_history) = tokio::try_join!(
        history(cluster, leader, kept_id),
        history(cluster, leader, cancelled_id),
    )?;

    tokio::time::timeout(TIMEOUT, async {
        let due = now()?.checked_add(ARM_DELAY_MS).context("alarm deadline")?;
        let keep = format!("/kept/arm/{due}");
        let cancel = format!("/cancelled/arm/{due}");
        let (kept, cancelled) = tokio::try_join!(
            request(&client, &url, post.clone(), &keep),
            request(&client, &url, post.clone(), &cancel),
        )?;
        ensure!(kept == json!({"scope": kept_id, "due": due, "alarm": due, "calls": [], "completed": null}));
        ensure!(cancelled == json!({"scope": cancelled_id, "due": due, "alarm": due, "calls": [], "completed": null}));
        let deleted = request(&client, &url, post, "/cancelled/delete").await?;
        ensure!(deleted == json!({"scope": cancelled_id, "due": due, "alarm": null, "calls": [], "completed": null}));

        let before = RaftCellsOperator::new(&cluster.cells[leader]).group(group)?.status().await?;
        ensure!(
            before.ready && before.leader == Some(member) && before.term == original.term,
            "alarm leader changed before the fault"
        );
        ensure!(now()? < due, "the alarm became due before owner stop");
        cluster.stop(leader).await?;
        let successor = cluster.leader().await?;
        let ready = RaftCellsOperator::new(&cluster.cells[successor]).group(group)?.status().await?;
        ensure!(ready.ready && ready.leader == Some(cluster.members[successor]));
        ensure!(
            ready.leader != Some(member) && ready.term > original.term && now()? < due,
            "the successor did not acquire leadership before the alarm was due"
        );
        eprintln!(
            "alarm {due}: stopped member {member} in term {}, successor {} in term {}",
            original.term.get(),
            cluster.members[successor],
            ready.term.get(),
        );

        // Application ingress stays idle until the live guest reports its
        // committed callback. Only the independent observer receives a request.
        let event = events.recv().await.context("alarm observer closed")?;
        ensure!(
            event == json!({"name": "kept", "scope": kept_id, "scheduled_ms": due, "calls": [due]}),
            "wrong alarm callback: {event}"
        );
        let (surviving_kept, surviving_cancelled) = tokio::try_join!(
            history(cluster, successor, kept_id),
            history(cluster, successor, cancelled_id),
        )?;
        ensure!(surviving_kept == kept_history && surviving_cancelled == cancelled_history);
        let observer = &cluster.urls[(successor + 1) % cluster.urls.len()];
        let completed = json!({
            "scope": kept_id, "due": due, "alarm": null, "calls": [due], "completed": due,
        });
        loop {
            let kept = request(&client, observer, get.clone(), "/kept/state").await?;
            if kept == completed {
                break;
            }
            ensure!(
                kept == json!({
                    "scope": kept_id, "due": due, "alarm": null, "calls": [due], "completed": null,
                }),
                "unexpected kept alarm state: {kept}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let cancelled = request(&client, observer, get, "/cancelled/state").await?;
        ensure!(cancelled == json!({
            "scope": cancelled_id, "due": due, "alarm": null, "calls": [], "completed": null,
        }), "unexpected deleted alarm state: {cancelled}");
        Ok::<_, anyhow::Error>(())
    })
    .await
    .context("public alarm recovery exceeded the original observation window")??;
    Ok(())
}

fn qualify(case: &str) -> Result<()> {
    let real_rustfs = case == RUSTFS;
    let source = Source::new(include_str!("shared_alarm.py"), "shared_alarm.py")
        .events([EventKind::Fetch])
        .cell_events(CLASS, [EventKind::Fetch, EventKind::Alarm])
        .shared_cell(
            CLASS,
            SharedCell {
                schema_version: 1,
                schema_digest: [84; 32],
                initializer: String::new(),
            },
        )?;
    // SAFETY: this fixture starts CPython once on its main thread.
    let report = unsafe {
        PythonRuntime::run(Options::default(), source, move |application, _| {
            let store = real_rustfs
                .then(|| rustfs::store("python-alarm-leader", false))
                .transpose()?;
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
                    let run = async {
                        let mut cluster = shared_cluster::start(
                            application,
                            Deployment {
                                class: CLASS,
                                binding: "ALARMS",
                                vars: vec![("ALARM_OBSERVER".into(), url)],
                                image: RaftImageStorage::Materialized,
                                minimum: Durability::Quorum,
                                ingress: Ingress::Native,
                                store,
                            },
                        )
                        .await?;
                        let result = exercise(&mut cluster, &mut events).await;
                        let closed = cluster.close().await;
                        result?;
                        closed?;
                        ensure!(
                            matches!(events.try_recv(), Err(mpsc::error::TryRecvError::Empty)),
                            "an extra alarm callback reached the observer"
                        );
                        Ok::<_, anyhow::Error>(())
                    };
                    let (exercise, closed) = tokio::join!(
                        async {
                            let result = run.await;
                            let _ = stop.send(());
                            result
                        },
                        async { server.await }
                    );
                    exercise?;
                    closed?;
                    Ok(())
                })
        })
    }?;
    ensure!(report.complete(), "Python alarm fixture did not join");
    Ok(())
}

fn main() -> Result<()> {
    shared_cases::run_named(&CASES, qualify)
}
