// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Public binding calls from a guest cell, with forwarded queue and cron handlers.
use super::shared_cluster::{self, Cluster, Deployment, Ingress, TIMEOUT};
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::{consensus::*, Application};
use serde_json::{json, Value};
use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};

const CRON_CLASS: &str = ".cron";
const SERVICES: [&str; 4] = [
    cellule::deploy::SQL_CLASS,
    cellule::deploy::KV_CLASS,
    cellule::deploy::QUEUE_CLASS,
    CRON_CLASS,
];
const CRON: &str = "* * * * *";
const QUEUE: &str = "guest-jobs";
const DEAD_LETTER_QUEUE: &str = "guest-jobs-dead";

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

fn configure(deployment: &mut cellule::fleet::LoadedDeployment, run_cron: bool) {
    if run_cron {
        deployment.crons.push(CRON.into());
    }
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
    options.queue_bindings.extend([
        cellule::engine_api::QueueBinding {
            environment: "JOBS".into(),
            queue: QUEUE.into(),
            delivery_delay: 0,
        },
        cellule::engine_api::QueueBinding {
            environment: "JOBS_DLQ".into(),
            queue: DEAD_LETTER_QUEUE.into(),
            delivery_delay: 0,
        },
    ]);
    options
        .queue_consumers
        .push(cellule::protocol::QueueConsumerConfig {
            queue: QUEUE.into(),
            max_batch_size: 1,
            max_batch_timeout: 0,
            max_retries: 2,
            dead_letter_queue: Some(DEAD_LETTER_QUEUE.into()),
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

async fn inspect_queue(
    client: &reqwest::Client,
    cluster: &Cluster,
    voter: usize,
    queue: &str,
) -> Result<Value> {
    let info = cluster.nodes[voter].info();
    let path = format!(
        "/runtime/{}?name={queue}",
        cellule::engine_api::queue_cell_scope(queue)
    );
    let body = serde_json::to_vec(&json!({"op": "peek", "limit": 4}))?;
    let auth = cellule::peer_auth::PeerAuth::new([31; 32], "shared-bindings-diagnostics")?;
    let request = client
        .post(format!("http://{}{path}", info.internal_address))
        .body(body.clone());
    let response = auth
        .sign(request, "POST", &path, &body, &info.node)?
        .send()
        .await?;
    let status = response.status();
    let body = response.text().await?;
    ensure!(status.is_success(), "Queue {queue} peek: {status}: {body}");
    Ok(serde_json::from_str(&body)?)
}

async fn delivery_diagnostics(
    client: &reqwest::Client,
    cluster: &Cluster,
    voter: usize,
    deadline: tokio::time::Instant,
) -> String {
    if tokio::time::Instant::now() >= deadline {
        return "Queue and DLQ observations unavailable after the original delivery deadline"
            .into();
    }
    let (queue, dead) = tokio::join!(
        tokio::time::timeout_at(deadline, inspect_queue(client, cluster, voter, QUEUE)),
        tokio::time::timeout_at(
            deadline,
            inspect_queue(client, cluster, voter, DEAD_LETTER_QUEUE),
        ),
    );
    format!("Queue broker peek {queue:?}. DLQ peek {dead:?}")
}

async fn check_children(client: &reqwest::Client, cluster: &Cluster, voter: usize) -> Result<()> {
    let child = send(client, cluster, voter, reqwest::Method::GET, "/children").await?;
    ensure!(
        child == json!({"buffered": 7, "streamed": "chunk"}),
        "child results: {child}"
    );
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum QueueRound {
    Bindings,
    BindingsWarmed,
    Isolated,
}

async fn round(
    client: &reqwest::Client,
    cluster: &Cluster,
    voter: usize,
    key: &str,
    round: QueueRound,
) -> Result<()> {
    let (write_route, state_route) = match round {
        QueueRound::Bindings | QueueRound::BindingsWarmed => ("write", "state"),
        QueueRound::Isolated => ("only-queue", "delivery-count"),
    };
    let written = send(
        client,
        cluster,
        voter,
        reqwest::Method::POST,
        &format!("/{write_route}/{key}"),
    )
    .await?;
    ensure!(
        written == json!({"queued": key}),
        "binding result: {written}"
    );
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    let observer = (voter + 1) % cluster.urls.len();
    let state_path = format!("/{state_route}/{key}");
    if round == QueueRound::Isolated {
        eprintln!("public Queue send returned for {key}");
    }
    loop {
        let state = match send(client, cluster, observer, reqwest::Method::GET, &state_path).await {
            Ok(state) => state,
            Err(error) => {
                let diagnostics = delivery_diagnostics(client, cluster, observer, deadline).await;
                return Err(error.context(diagnostics));
            }
        };
        if round != QueueRound::Isolated {
            ensure!(
                state["writes"] == 1 && state["kv"] == json!({"value": key}),
                "binding state: {state}"
            );
        }
        if state["delivered"] == 1 {
            // The SQL insert commits before the guest asks the broker to ack.
            // Peek includes active leases, so a retained row still owns a retry.
            let queue = inspect_queue(client, cluster, observer, QUEUE).await?;
            let queued = queue["result"]["messages"]
                .as_array()
                .context("missing Queue peek messages")?;
            if queued.is_empty() {
                let dead = inspect_queue(client, cluster, observer, DEAD_LETTER_QUEUE).await?;
                ensure!(
                    dead["result"]["messages"] == json!([]),
                    "Queue transferred the delivery to its dead-letter queue: {dead}"
                );
                // Read SQL again after the Queue row is gone. A retry could
                // have inserted another row after the earlier state read.
                let settled =
                    send(client, cluster, observer, reqwest::Method::GET, &state_path).await?;
                ensure!(
                    settled == state,
                    "binding state after Queue drainage: {settled}"
                );
                ensure!(
                    tokio::time::Instant::now() < deadline,
                    "Queue settlement exceeded the original observation deadline"
                );
                if round == QueueRound::Isolated {
                    eprintln!("public Queue delivery and broker drain confirmed for {key}");
                }
                return Ok(());
            }
        }
        if !matches!(state["delivered"].as_u64(), Some(0 | 1))
            || tokio::time::Instant::now() >= deadline
        {
            let error = anyhow::anyhow!("queue delivery did not settle once: {state}");
            let diagnostics = delivery_diagnostics(client, cluster, observer, deadline).await;
            return Err(error.context(diagnostics));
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
    run_scenario(application, image, minimum, store, None).await
}

/// Run the first delivery and settlement oracle on three hosted voters.
pub async fn run_first_queue_round(
    application: Arc<dyn Application>,
    image: RaftImageStorage,
    minimum: Durability,
    round: QueueRound,
    store: Option<Arc<dyn object_store::ObjectStore>>,
) -> Result<()> {
    run_scenario(application, image, minimum, store, Some(round)).await
}

async fn run_scenario(
    application: Arc<dyn Application>,
    image: RaftImageStorage,
    minimum: Durability,
    store: Option<Arc<dyn object_store::ObjectStore>>,
    first_queue_round: Option<QueueRound>,
) -> Result<()> {
    let run_cron = first_queue_round.is_none();
    // Cron is the final service in the full fixture, with its own namespace.
    let services: &[&str] = if run_cron {
        &SERVICES
    } else {
        &SERVICES[..SERVICES.len() - 1]
    };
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
        services,
        |deployment| configure(deployment, run_cron),
    )
    .await?;
    let outcome = async {
        let leader = cluster.leader().await?;
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(TIMEOUT)
            .build()?;
        let setup_paths: &[&str] = match first_queue_round {
            Some(QueueRound::Bindings | QueueRound::BindingsWarmed) => {
                &["/setup/writes", "/setup/deliveries"]
            }
            Some(QueueRound::Isolated) => &["/setup/deliveries"],
            None => &["/setup"],
        };
        for path in setup_paths {
            let ready = send(&client, &cluster, leader, reqwest::Method::POST, path).await?;
            ensure!(
                ready == json!({"ready": true}),
                "binding setup {path}: {ready}"
            );
        }
        let follower = (leader + 1) % cluster.urls.len();
        if let Some(first) = first_queue_round {
            if first == QueueRound::BindingsWarmed {
                // Enroll the same KV and Queue through normal guest calls
                // before timing the unchanged compound request. Use separate
                // data keys and complete the warmup delivery before measuring.
                let ready = send(
                    &client,
                    &cluster,
                    follower,
                    reqwest::Method::POST,
                    "/setup/warm-kv",
                )
                .await?;
                ensure!(ready == json!({"ready": true}), "KV warmup: {ready}");
                round(&client, &cluster, follower, "warmup", QueueRound::Isolated).await?;
                eprintln!("warm diagnostic finished KV and Queue pre-enrollment");
            }
            return round(&client, &cluster, follower, "before", first).await;
        }
        check_children(&client, &cluster, follower).await?;
        round(&client, &cluster, follower, "before", QueueRound::Bindings).await?;
        let successor = cluster.move_leader().await?;
        check_children(&client, &cluster, leader).await?;
        round(&client, &cluster, leader, "after", QueueRound::Bindings).await?;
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
