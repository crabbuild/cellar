// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Cases 4 and 14 through the public producer and Queue consumer on
//! independent brokers.
#![allow(clippy::disallowed_methods)] // Outer fixture deadlines run outside all voters.

use super::{
    evidence::{Outcome, OutcomeKind},
    primitive_driver::{Deployment, FamilyDriver, Faults, Path, Phase, Record},
    primitive_relay::Relay,
};
use anyhow::{ensure, Context as _, Result};
use base64::Engine as _;
use futures_util::future::BoxFuture;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

#[path = "cell_group_primitive_queue_clock.rs"]
mod clock;
#[path = "cell_group_primitive_queue_crash.rs"]
mod crash;

const SEND: &[&str] = &[
    "cellule::sdk::Context::queue",
    // The deployment resolves the binding's Raft class by its reserved name.
    "cellule::sdk::QUEUE_CLASS",
    "cellule::sdk::queue",
    "cellule::sdk::queue::Producer",
    "cellule::sdk::queue::Producer::name",
    "cellule::sdk::queue::Producer::send",
    "cellule::sdk::queue::SendOptions",
    "cellule::sdk::queue::SendResult",
];
const VALUE: &[&str] = &["cellule::sdk::queue::Producer::send_value"];
const BATCH: &[&str] = &[
    "cellule::sdk::queue::Producer::send_batch",
    "cellule::sdk::queue::BatchEntry",
];
const METRICS: &[&str] = &[
    "cellule::sdk::queue::Producer::metrics",
    "cellule::sdk::queue::QueueMetrics",
    "cellule::sdk::QueueLimits",
    "cellule::sdk::QueueLimits::unrestricted",
    "cellule::sdk::QueueLimits::validate",
    // `QueueLimits::validate` refuses an invalid limit with it.
    "cellule::sdk::QueueConfigError",
];
const DELIVERY: &[&str] = &[
    "cellule::sdk::Invocation::Queue",
    "cellule::sdk::queue::Body",
    "cellule::sdk::queue::dispatch",
    // `dispatch` takes the delivered batch and its messages.
    "cellule::sdk::queue::QueueBatch",
    "cellule::sdk::queue::QueueMessage",
    "cellule::sdk::queue::Event",
    "cellule::sdk::queue::Event::ack_all",
    "cellule::sdk::queue::Event::messages",
    "cellule::sdk::queue::Event::metrics",
    "cellule::sdk::queue::Event::queue",
    "cellule::sdk::queue::Event::retry_all",
    "cellule::sdk::queue::Message",
    "cellule::sdk::queue::Message::ack",
    "cellule::sdk::queue::Message::retry",
    "cellule::sdk::queue::QueueContentType",
    "cellule::sdk::queue::QueueContentType::as_str",
];

#[derive(Default)]
pub struct Queue {
    records: BTreeMap<Path, Vec<Record>>,
    pending: BTreeMap<Path, Operation>,
    held: Option<crash::Held>,
    recovered: Option<crash::Recovered>,
}

/// The transfer a minority must neither acknowledge nor commit.
const MINORITY_TRANSFER: &str = "minority-refused";

fn transfer(id: &str) -> Value {
    json!([{
        "transferId": id, "deadLetterSource": "primitive-q0",
        "entry":{"id":id,"body":[1,2,3],"contentType":"bytes","size":3}
    }])
}

struct Operation {
    path: Path,
    name: &'static str,
    identity: String,
    retry_until: u64,
    body: Value,
}

impl Operation {
    fn new(
        path: Path,
        name: &'static str,
        binding: &str,
        input: Value,
        delay: Option<u32>,
    ) -> Result<Self> {
        let mut client = [0u8; 16];
        getrandom::fill(&mut client)
            .map_err(|error| anyhow::anyhow!("Queue command identity: {error}"))?;
        Ok(Self {
            path,
            name,
            identity: format!("{}:1", hex::encode(client)),
            retry_until: u64::try_from(cellule::asyncrt::wall_ms())? + 120_000,
            body: json!({"path":path.name(),"operation":name,"binding":binding,"input":input,"delay_seconds":delay}),
        })
    }

    fn base<'a>(&self, deployment: &'a Deployment, slot: usize) -> &'a str {
        let slot = &deployment.slots[slot];
        if self.path == Path::Sdk {
            &slot.command
        } else {
            &slot.public
        }
    }

    async fn send(&self, deployment: &Deployment, base: &str) -> Result<Value> {
        let started = Instant::now();
        let request = match self.path {
            Path::Sdk => deployment
                .client
                .post(format!("{base}/sdk/p0/queue-{}", self.name))
                .header("x-command-id", &self.identity)
                .header("x-retry-until-ms", self.retry_until.to_string())
                .header("x-command-timeout-ms", "30000"),
            Path::Native | Path::Axum => {
                deployment
                    .client
                    .post(format!("{base}/{}/queue/{}", self.path.name(), self.name))
            }
            Path::Admin => anyhow::bail!("operator path cannot send a Queue binding request"),
        };
        let request_context = || {
            let elapsed = started.elapsed().as_millis();
            let path = self.path.name();
            let operation = self.name;
            match self.path {
                Path::Sdk => format!(
                    "{path} Queue {operation} at {base} after {elapsed} ms (command {})",
                    self.identity
                ),
                _ => format!("{path} Queue {operation} at {base} after {elapsed} ms"),
            }
        };
        let response = request
            .bearer_auth(&deployment.token)
            .json(&self.body)
            .send()
            .await
            .with_context(request_context)?;
        let status = response.status();
        let value: Value = response
            .json()
            .await
            .with_context(|| format!("{} returned unreadable HTTP {status}", request_context()))?;
        ensure!(
            status == 200,
            "{} returned HTTP {status} {value}",
            request_context()
        );
        let result = if self.path == Path::Sdk {
            ensure!(
                value["durability"] == deployment.configuration.minimum
                    && value["sequence"].as_u64().is_some_and(|value| value > 0),
                "Queue SDK command lacks its durability proof: {value}"
            );
            &value["result"]
        } else {
            &value
        };
        result.get("ok").cloned().context("Queue result")
    }
}

async fn backlog(deployment: &Deployment, slot: usize, binding: &str) -> Result<Value> {
    let request = Operation::new(Path::Native, "metrics", binding, Value::Null, None)?;
    request
        .send(deployment, request.base(deployment, slot))
        .await
}

async fn peek(
    deployment: &Deployment,
    slot: usize,
    queue: &str,
    limit: usize,
) -> Result<Vec<Value>> {
    let reply = deployment
        .operator()?
        .call(
            deployment,
            slot,
            &cellule::engine_api::queue_cell_scope(queue),
            queue,
            &json!({"op":"peek","limit":limit}),
        )
        .await?;
    Ok(reply["messages"]
        .as_array()
        .context("Queue peek rows")?
        .clone())
}

fn message_row<'a>(rows: &'a [Value], body: &str) -> Result<&'a Value> {
    let encoded = base64::engine::general_purpose::STANDARD.encode(body);
    let mut rows = rows.iter().filter(|row| row["bodyBase64"] == encoded);
    let row = rows
        .next()
        .with_context(|| format!("missing Queue body {body}"))?;
    ensure!(rows.next().is_none(), "duplicate Queue body {body}");
    Ok(row)
}

fn count(metrics: &Value) -> Result<f64> {
    metrics["metrics"]["count"]
        .as_f64()
        .context("finite Queue backlog")
}

#[derive(Deserialize)]
struct DeliveredBatch {
    queue: String,
    wall_ms: i64,
    backlog_count: f64,
    messages: Vec<Message>,
    settlement: String,
    stale_refused: bool,
}

#[derive(Deserialize)]
struct Message {
    identity: String,
    body: Value,
    content_type: String,
    timestamp_ms: i64,
    attempts: u16,
}

async fn deliveries(deployment: &Deployment) -> Result<Vec<DeliveredBatch>> {
    let mut batches = Vec::new();
    for slot in &deployment.slots[..3] {
        batches.extend(deliveries_on(deployment, slot.index).await?);
    }
    Ok(batches)
}

async fn deliveries_on(deployment: &Deployment, slot: usize) -> Result<Vec<DeliveredBatch>> {
    let (status, value) = deployment
        .get(&format!("{}/observe-queue", deployment.slots[slot].command))
        .await?;
    ensure!(
        status == 200,
        "voter {slot} Queue observations: {status} {value}"
    );
    Ok(serde_json::from_value(value)?)
}

async fn drain(deployment: &Deployment, observer: usize, dead_count: f64) -> Result<()> {
    let mut source = None;
    let mut dead = None;
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let source_count = count(&backlog(deployment, observer, "Q0").await?)?;
            source = Some(source_count);
            if source_count == 0.0 {
                let observed = count(&backlog(deployment, observer, "D0").await?)?;
                dead = Some(observed);
                if observed == dead_count {
                    return Ok::<_, anyhow::Error>(());
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .with_context(|| {
        format!(
            "Queue drain on voter {observer} timed out. Last observed Q0={source:?} and D0={dead:?}, expected Q0=0 and D0={dead_count}"
        )
    })?
}

fn check_deliveries(batches: &[DeliveredBatch], path: Path) -> Result<()> {
    let tag = path.name();
    let groups = [
        (json!(format!("single/{tag}")), 1, "text"),
        (json!({"value":tag}), 1, "structured"),
        (json!(format!("good/{tag}")), 1, "text"),
        (json!(format!("retry/{tag}")), 2, "text"),
        (json!(format!("dead/{tag}")), 2, "text"),
        (json!(format!("retry-all/{tag}/first")), 2, "text"),
        (json!(format!("retry-all/{tag}/second")), 2, "text"),
    ];
    for (input, expected_attempts, encoding) in &groups {
        let mut matches: Vec<_> = batches
            .iter()
            .filter(|batch| batch.queue == "primitive-q0")
            .flat_map(|batch| batch.messages.iter().map(move |message| (batch, message)))
            .filter(|(_, message)| &message.body == input)
            .collect();
        matches.sort_by_key(|(_, message)| message.attempts);
        ensure!(
            matches.len() == *expected_attempts,
            "{tag} {input} deliveries: {}",
            matches.len()
        );
        let identity = &matches[0].1.identity;
        for (n, (batch, message)) in matches.iter().enumerate() {
            ensure!(
                !identity.is_empty()
                    && &message.identity == identity
                    && message.attempts as usize == n + 1
                    && message.content_type == *encoding
                    && batch.stale_refused
                    && batch.backlog_count >= 0.0,
                "{tag} {input} delivery identity, attempt, encoding, metrics or retired handle"
            );
            if input == &groups[0].0 {
                ensure!(
                    batch.wall_ms - message.timestamp_ms >= 1000,
                    "delayed message dispatched before its due time"
                );
            }
            if *input == groups[3].0 && n == 0 {
                ensure!(
                    batch.settlement == "per-message"
                        && batch
                            .messages
                            .iter()
                            .any(|message| message.body == groups[2].0),
                    "the original partial batch must contain its acknowledged and retried members"
                );
            }
            if input == &groups[5].0 || input == &groups[6].0 {
                ensure!(
                    batch.messages.len() == 2
                        && batch.settlement == if n == 0 { "retry-all" } else { "ack-all" },
                    "batch-wide retry and acknowledgement must settle the same pair"
                );
            }
        }
    }
    Ok(())
}

impl Queue {
    fn record(
        &mut self,
        path: Path,
        symbols: &[&'static str],
        step: &str,
        kind: OutcomeKind,
        (expected, actual): (&Value, &Value),
        proof: &str,
    ) -> Result<()> {
        ensure!(expected == actual, "{} Queue {step}: {actual}", path.name());
        let expected = serde_json::to_vec(expected)?;
        let actual = serde_json::to_vec(actual)?;
        self.records
            .entry(path)
            .or_default()
            .extend(symbols.iter().map(|&symbol| Record {
                symbol,
                identity: format!("{step}/{symbol}"),
                expected: Outcome::new(kind, &expected, &expected, None),
                observed: Outcome::new(kind, &actual, &actual, None),
                proof: proof.into(),
                duplicate_commits: 0,
            }));
        Ok(())
    }

    async fn baseline(&mut self, deployment: &Deployment, slot: usize, path: Path) -> Result<()> {
        let tag = path.name();
        let observer = (slot + 1) % 3;
        let script = [
            ("send", SEND, json!(format!("single/{tag}")), Some(1)),
            ("send-value", VALUE, json!({"value":tag}), None),
            (
                "send-batch",
                BATCH,
                json!([
                    format!("good/{tag}"),
                    format!("retry/{tag}"),
                    format!("dead/{tag}")
                ]),
                None,
            ),
            (
                "send-batch",
                &[][..],
                json!([
                    format!("retry-all/{tag}/first"),
                    format!("retry-all/{tag}/second")
                ]),
                None,
            ),
        ];
        for (name, symbols, input, delay) in script {
            let operation = Operation::new(path, name, "Q0", input, delay)?;
            let reply = operation
                .send(deployment, operation.base(deployment, slot))
                .await?;
            ensure!(count(&reply)? >= 0.0 && reply["limits_validated"] == true);
            self.record(
                path,
                symbols,
                name,
                OutcomeKind::Committed,
                (&json!("primitive-q0"), &reply["queue"]),
                &deployment.configuration.minimum,
            )?;
            let expected_dead = (slot + usize::from(name == "send-batch")) as f64;
            drain(deployment, observer, expected_dead)
                .await
                .with_context(|| format!("{tag} Queue baseline {name} on voter {slot}"))?;
        }
        check_deliveries(&deliveries(deployment).await?, path)?;
        let operation = Operation::new(path, "metrics", "Q0", Value::Null, None)?;
        let observed = operation
            .send(deployment, operation.base(deployment, slot))
            .await?;
        let expected = json!({"queue":"primitive-q0","metrics":{"count":0.0,"bytes":0.0},"limits_validated":true});
        self.record(
            path,
            METRICS,
            "metrics",
            OutcomeKind::Observed,
            (&expected, &observed),
            "none",
        )?;
        self.record(
            path,
            DELIVERY,
            "delivery",
            OutcomeKind::Observed,
            (&expected, &backlog(deployment, observer, "Q0").await?),
            "none",
        )
    }

    async fn lose(
        &mut self,
        deployment: &Deployment,
        slot: usize,
        path: Path,
        faults: &mut Faults,
    ) -> Result<()> {
        let identity = format!("lost-{}", path.name());
        let operation = Operation::new(path, "transfer", "D0", transfer(&identity), None)?;
        let upstream = operation
            .base(deployment, slot)
            .strip_prefix("http://")
            .context("Queue relay upstream")?;
        let relay = Relay::start(upstream.parse()?).await?;
        let observer = (slot + 1) % 3;
        let before = count(&backlog(deployment, observer, "D0").await?)?;
        relay.arm();
        let lost = operation
            .send(deployment, &format!("http://{}", relay.address()))
            .await;
        ensure!(lost.is_err(), "Queue relay returned the reply");
        relay.settled(1)?;
        ensure!(
            count(&backlog(deployment, observer, "D0").await?)? == before + 1.0,
            "destination did not independently observe one accepted transfer"
        );
        faults.push(path, "commit-reply-lost", &identity);
        self.pending.insert(path, operation);
        Ok(())
    }

    /// Replay the lost transfer through `replay` and count the destination
    /// through `observer`. `dead` counts the dead letters the schedule has
    /// already settled besides the three accepted transfers.
    async fn recover(
        &mut self,
        deployment: &Deployment,
        (replay, observer): (usize, usize),
        dead: f64,
        path: Path,
        faults: &mut Faults,
    ) -> Result<()> {
        let pending = self
            .pending
            .remove(&path)
            .context("missing lost Queue transfer")?;
        let identity = pending.body["input"][0]["transferId"]
            .as_str()
            .context("transfer identity")?;
        let before = count(&backlog(deployment, observer, "D0").await?)?;
        ensure!(
            before == dead + 3.0,
            "expected {dead} dead letters and three accepted transfer IDs, observed {before}"
        );
        let reply = pending
            .send(deployment, pending.base(deployment, replay))
            .await?;
        ensure!(reply == json!({"queue":"primitive-dlq0","accepted":true}));
        let after = count(&backlog(deployment, observer, "D0").await?)?;
        ensure!(
            after == before,
            "same transfer identity duplicated the accepted DLQ message"
        );
        faults.push(path, "same-id-reconciled", identity);
        self.record(
            path,
            &["cellule::sdk::queue::Producer::metrics"],
            identity,
            OutcomeKind::Observed,
            (&json!(before), &json!(after)),
            "none",
        )
    }

    /// The joined voter serves the held batch's settlement, and the
    /// minority's transfer never committed.
    async fn joined(&mut self, deployment: &Deployment, joined: usize) -> Result<()> {
        self.recovered
            .take()
            .context("missing the settled crash batch")?
            .retained(deployment, joined)
            .await?;
        let dead = peek(deployment, joined, "primitive-dlq0", 20).await?;
        ensure!(
            dead.len() == 7
                && dead.iter().all(|row| {
                    row["id"] != MINORITY_TRANSFER
                        && row["provenance"]["transferId"] != MINORITY_TRANSFER
                }),
            "the minority Queue transfer survived recovery"
        );
        Ok(())
    }
}

/// With one voter left, neither a DLQ transfer nor a strong backlog read may
/// be acknowledged.
async fn minority(deployment: &Deployment, survivor: usize) -> Result<()> {
    let base = &deployment.slots[survivor].public;
    let write = Operation::new(
        Path::Native,
        "transfer",
        "D0",
        transfer(MINORITY_TRANSFER),
        None,
    )?;
    let read = Operation::new(Path::Native, "metrics", "D0", Value::Null, None)?;
    let write_url = format!("{base}/native/queue/transfer");
    let read_url = format!("{base}/native/queue/metrics");
    let (write, read) = tokio::try_join!(
        deployment.post(&write_url, &write.body),
        deployment.post(&read_url, &read.body),
    )?;
    for (status, reply) in [write, read] {
        ensure!(
            status == 503 && reply["unresolved"].is_string(),
            "minority Queue response: {status} {reply}"
        );
    }
    Ok(())
}

impl FamilyDriver for Queue {
    fn entries(&self) -> &'static [&'static str] {
        &["queue"]
    }

    fn coverage(&self) -> Vec<(&'static str, Vec<Path>)> {
        [SEND, VALUE, BATCH, METRICS, DELIVERY]
            .into_iter()
            .flatten()
            .map(|&symbol| (symbol, Path::APPLICATION.to_vec()))
            .collect()
    }

    fn prepare<'a>(&'a mut self, deployment: &'a Deployment) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            deployment.enroll_probes(Duration::from_secs(30)).await?;
            for cell in 0..deployment.configuration.occupancy {
                for prefix in ["Q", "D"] {
                    let result = backlog(deployment, 0, &format!("{prefix}{cell}")).await?;
                    ensure!(count(&result)? == 0.0, "fresh Queue is not empty: {result}");
                }
            }
            Ok(())
        })
    }

    fn phase<'a>(
        &'a mut self,
        phase: Phase,
        deployment: &'a Deployment,
        faults: &'a mut Faults,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let paths = Path::APPLICATION.into_iter().enumerate();
            match phase {
                Phase::Baseline => {
                    for (slot, path) in paths {
                        self.baseline(deployment, slot, path).await?;
                    }
                }
                Phase::LoseReplies { leader } => {
                    for (slot, path) in paths {
                        self.lose(deployment, leader.unwrap_or(slot), path, faults)
                            .await?;
                    }
                }
                Phase::Minority { survivor } => minority(deployment, survivor).await?,
                Phase::Reconcile { joined: None } => {
                    for (slot, path) in paths {
                        let slots = ((slot + 1) % 3, (slot + 2) % 3);
                        self.recover(deployment, slots, 3.0, path, faults).await?;
                    }
                }
                Phase::Reconcile {
                    joined: Some(joined),
                } => {
                    self.joined(deployment, joined).await?;
                    // The leader schedule dead-lettered the held batch's
                    // retried member before the joined voter replays.
                    for path in Path::APPLICATION {
                        self.recover(deployment, (joined, 0), 4.0, path, faults)
                            .await?;
                    }
                }
            }
            Ok(())
        })
    }

    fn hold_child<'a>(
        &'a mut self,
        deployment: &'a Deployment,
        leader: usize,
        faults: &'a mut Faults,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.held = Some(crash::hold(deployment, leader, faults).await?);
            Ok(())
        })
    }

    fn recover_child<'a>(
        &'a mut self,
        deployment: &'a Deployment,
        _leader: usize,
        faults: &'a mut Faults,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let held = self.held.take().context("missing the held crash batch")?;
            self.recovered = Some(crash::recover(self, deployment, held, faults).await?);
            Ok(())
        })
    }

    fn records(&mut self, path: Path) -> Result<Vec<Record>> {
        self.records
            .remove(&path)
            .context("missing Queue proof records")
    }

    fn verify_retry_recovery<'a>(
        &'a mut self,
        plan: &'a crate::evidence::Plan,
        deployment: &'a Deployment,
        faults: &'a mut Faults,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(crash::exercise(self, plan, deployment, faults))
    }

    fn clock<'a>(
        &'a mut self,
        plan: &'a crate::evidence::Plan,
        deployment: &'a Deployment,
        faults: &'a mut Faults,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(clock::exercise(self, plan, deployment, faults))
    }
}
