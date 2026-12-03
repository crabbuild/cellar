// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Public binding calls from a guest cell, with forwarded queue and cron handlers.
use super::shared_cluster::{self, Cluster, Deployment, Ingress, TIMEOUT};
use anyhow::{ensure, Context as _, Result};
use cellar::sdk::{consensus::*, Application};
use serde_json::{json, Value};
use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};

const CRON_CLASS: &str = ".cron";
const SERVICES: [&str; 4] = [
    cellar::deploy::SQL_CLASS,
    cellar::deploy::KV_CLASS,
    cellar::deploy::QUEUE_CLASS,
    CRON_CLASS,
];
const CRON: &str = "* * * * *";
const QUEUE: &str = "guest-jobs";

pub fn enable_tracing() -> Result<()> {
    static TRACE: OnceLock<std::result::Result<(), String>> = OnceLock::new();
    if std::env::var_os("RUST_LOG").is_none() {
        return Ok(());
    }
    TRACE
        .get_or_init(|| {
            let filter = tracing_subscriber::EnvFilter::try_from_default_env()
                .map_err(|error| error.to_string())?;
            tracing_subscriber::fmt()
                .with_env_filter(filter)
                .with_ansi(false)
                .with_test_writer()
                .try_init()
                .map_err(|error| error.to_string())
        })
        .clone()
        .map_err(anyhow::Error::msg)
}

fn configure(deployment: &mut cellar::fleet::LoadedDeployment) {
    deployment.crons.push(CRON.into());
    let options = &mut deployment.options;
    // The cron namespace is declared by the schedule, separately from cell classes.
    options.do_classes.extend(
        SERVICES
            .into_iter()
            .filter(|class| *class != CRON_CLASS)
            .map(String::from),
    );
    options.sql_bindings.push(("DB".into(), "guest-db".into()));
    options
        .kv_bindings
        .push(("CACHE".into(), "guest-cache".into()));
    options
        .queue_bindings
        .push(cellar::engine_api::QueueBinding {
            environment: "JOBS".into(),
            queue: QUEUE.into(),
            delivery_delay: 0,
        });
    options
        .queue_consumers
        .push(cellar::protocol::QueueConsumerConfig {
            queue: QUEUE.into(),
            max_batch_size: 1,
            max_batch_timeout: 0,
            max_retries: 2,
            dead_letter_queue: None,
            max_concurrency: Some(1),
            retry_delay: None,
        });
}

async fn send(
    client: &reqwest::Client,
    cluster: &Cluster,
    voter: usize,
    method: reqwest::Method,
    path: &str,
) -> Result<Value> {
    let url = &cluster.urls[voter];
    let response = client
        .request(method, format!("{url}{path}"))
        .send()
        .await?;
    let status = response.status();
    let body = response.text().await?;
    ensure!(
        status.is_success(),
        "{path} via voter {voter}: {status}: {body}"
    );
    serde_json::from_str(&body).with_context(|| format!("{path}: {body}"))
}

async fn inspect_queue(client: &reqwest::Client, cluster: &Cluster, voter: usize) -> Result<Value> {
    let info = cluster.nodes[voter].info();
    let path = format!(
        "/runtime/{}?name={QUEUE}",
        cellar::engine_api::queue_cell_scope(QUEUE)
    );
    let body = serde_json::to_vec(&json!({"op": "peek", "limit": 4}))?;
    let auth = cellar::peer_auth::PeerAuth::new([31; 32], "shared-bindings-diagnostics")?;
    let request = client
        .post(format!("http://{}{path}", info.internal_address))
        .body(body.clone());
    let response = auth
        .sign(request, "POST", &path, &body, &info.node)?
        .send()
        .await?;
    let status = response.status();
    let body = response.text().await?;
    ensure!(status.is_success(), "Queue peek: {status}: {body}");
    Ok(serde_json::from_str(&body)?)
}

async fn round(client: &reqwest::Client, cluster: &Cluster, voter: usize, key: &str) -> Result<()> {
    let child = send(client, cluster, voter, reqwest::Method::GET, "/children").await?;
    ensure!(
        child == json!({"buffered": 7, "streamed": "chunk"}),
        "child results: {child}"
    );

    let written = send(
        client,
        cluster,
        voter,
        reqwest::Method::POST,
        &format!("/write/{key}"),
    )
    .await?;
    ensure!(
        written == json!({"queued": key}),
        "binding result: {written}"
    );
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    let observer = (voter + 1) % cluster.urls.len();
    loop {
        let state = send(
            client,
            cluster,
            observer,
            reqwest::Method::GET,
            &format!("/state/{key}"),
        )
        .await?;
        ensure!(
            state["writes"] == 1 && state["kv"] == json!({"value": key}),
            "binding state: {state}"
        );
        if state["delivered"] == 1 {
            return Ok(());
        }
        if state["delivered"] != 0 || tokio::time::Instant::now() >= deadline {
            let queue = inspect_queue(client, cluster, observer).await;
            anyhow::bail!("queue delivery did not settle once: {state}; broker peek: {queue:?}");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn check_cron(client: &reqwest::Client, cluster: &Cluster, observer: usize) -> Result<()> {
    let cron = shared_cluster::history_at(SERVICES.len())?;
    let owner = &cluster.cells[observer];
    let scope = CellId::new(format!("{CRON_CLASS}:{}", super::native::SCRIPT))?;
    let options = QueryOptions {
        consistency: QueryConsistency::Linearizable,
        ..Default::default()
    };
    // Bootstrap arms the schedule without an application request. Use the real
    // minute boundary and observe completion from a voter outside the callback.
    let occurrence = tokio::time::timeout(Duration::from_secs(75), async {
        loop {
            if let Some(history) = owner
                .resolve_cell_history(cron.cluster, cron.namespace, scope.clone(), options.clone())
                .await?
            {
                let cell = owner.cell(history)?;
                let history = cell
                    .query(
                        ProposalId::new([92; 16])?,
                        &cell.contract("__cronHistory")?,
                        b"{}".to_vec(),
                        options.clone(),
                    )
                    .await?;
                let history: Value = serde_json::from_slice(&history.result)?;
                for row in history["items"].as_array().context("cron history rows")? {
                    ensure!(
                        row["expression"] == CRON && row["attempt"] == 1,
                        "cron history: {row}"
                    );
                    if row["status"] == "completed" {
                        let at = row["scheduled_at"].as_i64().context("cron occurrence")?;
                        ensure!(at > 0 && at % 60_000 == 0, "invalid cron occurrence: {at}");
                        return Ok::<_, anyhow::Error>(at);
                    }
                }
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    })
    .await
    .context("forwarded cron occurrence did not complete")??;
    let state = send(
        client,
        cluster,
        (observer + 1) % cluster.urls.len(),
        reqwest::Method::GET,
        &format!("/cron/{occurrence}"),
    )
    .await?;
    ensure!(
        state == json!({"event": {"expression": CRON, "scheduled_ms": occurrence}}),
        "binding state for cron occurrence {occurrence}: {state}"
    );
    Ok(())
}

pub async fn run(
    application: Arc<dyn Application>,
    image: RaftImageStorage,
    minimum: Durability,
    store: Option<Arc<dyn object_store::ObjectStore>>,
) -> Result<()> {
    let cluster = shared_cluster::start_with_bindings(
        application,
        Deployment {
            class: "BindingProbe",
            binding: "PROBES",
            vars: vec![],
            image,
            minimum,
            ingress: Ingress::Native,
            store,
        },
        &SERVICES,
        configure,
    )
    .await?;
    let outcome = async {
        let leader = cluster.leader().await?;
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(TIMEOUT)
            .build()?;
        let ready = send(&client, &cluster, leader, reqwest::Method::POST, "/setup").await?;
        ensure!(ready == json!({"ready": true}), "binding setup: {ready}");
        round(
            &client,
            &cluster,
            (leader + 1) % cluster.urls.len(),
            "before",
        )
        .await?;
        let successor = cluster.move_leader().await?;
        round(&client, &cluster, leader, "after").await?;
        let retained = send(
            &client,
            &cluster,
            successor,
            reqwest::Method::GET,
            "/state/before",
        )
        .await?;
        ensure!(retained == json!({"writes": 1, "kv": {"value": "before"}, "delivered": 1}));
        check_cron(&client, &cluster, successor).await?;
        Ok(())
    }
    .await;
    let closed = cluster.close().await;
    outcome.and(closed)
}
