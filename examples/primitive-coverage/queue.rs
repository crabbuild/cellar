// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Producer operations and immutable broker deployments for Queue coverage.
use crate::configuration::{Namespace, VERSION};
use anyhow::{ensure, Context as _, Result};
use cellule::{
    engine_api::{QueueBinding, WorkerConfigOptions},
    fleet::LoadedDeployment,
    protocol::QueueConsumerConfig,
    sdk::{
        clone::StructuredValue,
        consensus::RaftClass,
        decode_rpc_result, encode_rpc,
        queue::{self, BatchEntry, Body, Event, QueueMetrics, SendOptions},
        Application, Context, Invocation, Output, QueueLimits, Registry,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

pub const SOURCE_SCRIPT: &str = "primitive-queue-consumer";
pub const DESTINATION_SCRIPT: &str = "primitive-queue-dlq";
const SOURCE: [&str; 2] = ["primitive-q0", "primitive-q1"];
pub const DEAD: [&str; 2] = ["primitive-dlq0", "primitive-dlq1"];
/// Queues a packaged guest consumes. They dead-letter into the native DLQs.
pub const GUEST: [&str; 2] = ["primitive-guest-q0", "primitive-guest-q1"];
const CLOCK_LEASE: &str = "clock-lease";
const CRASH_ACK: &str = "crash-batch/ack";
const CRASH_RETRY: &str = "crash-batch/retry";
pub const OPERATIONS: &[&str] = &[
    "queue-send",
    "queue-send-value",
    "queue-send-batch",
    "queue-metrics",
    "queue-transfer",
];

fn binding(environment: &str, queue: &str) -> QueueBinding {
    QueueBinding {
        environment: environment.into(),
        queue: queue.into(),
        delivery_delay: 0,
    }
}

pub fn producer_bindings() -> Vec<QueueBinding> {
    [
        ("Q0", SOURCE[0]),
        ("Q1", SOURCE[1]),
        ("D0", DEAD[0]),
        ("D1", DEAD[1]),
    ]
    .into_iter()
    .map(|(name, queue)| binding(name, queue))
    .collect()
}

/// The guest producer bindings. The neighbor gives each group a second cell.
pub fn guest_bindings() -> Vec<QueueBinding> {
    vec![
        binding("QUEUE", GUEST[0]),
        binding("QUEUE_NEIGHBOR", GUEST[1]),
    ]
}

/// The guest consumers. A full batch of two dispatches at once, and one retry
/// exhausts a message. The longest batch timeout leaves a lone message a
/// minute for its partner on a loaded host.
pub fn guest_consumers() -> Vec<QueueConsumerConfig> {
    GUEST
        .into_iter()
        .zip(DEAD)
        .map(|(queue, dead)| QueueConsumerConfig {
            queue: queue.into(),
            max_batch_size: 2,
            max_batch_timeout: 60,
            max_retries: 1,
            dead_letter_queue: Some(dead.into()),
            max_concurrency: Some(1),
            retry_delay: Some(0),
        })
        .collect()
}

pub fn deployment(namespace: Namespace) -> LoadedDeployment {
    let primary = namespace == Namespace::Queue;
    let script = if primary {
        SOURCE_SCRIPT
    } else {
        DESTINATION_SCRIPT
    };
    let options = WorkerConfigOptions {
        do_classes: vec![cellule::deploy::QUEUE_CLASS.into()],
        queue_consumers: if primary {
            SOURCE
                .into_iter()
                .zip(DEAD)
                .map(|(queue, dead)| QueueConsumerConfig {
                    queue: queue.into(),
                    max_batch_size: 8,
                    max_batch_timeout: 0,
                    max_retries: 1,
                    dead_letter_queue: Some(dead.into()),
                    max_concurrency: None,
                    retry_delay: Some(1),
                })
                .collect()
        } else {
            vec![]
        },
        queue_bindings: if primary {
            vec![]
        } else {
            vec![binding("D0", DEAD[0]), binding("D1", DEAD[1])]
        },
        ..crate::configuration::worker_options(script)
    };
    LoadedDeployment {
        native: None,
        script_name: script.into(),
        prefix: script.into(),
        version: VERSION.into(),
        options,
        event_streams: vec![],
        asset_binding: None,
        loader_bindings: vec![],
        assets: None,
        services: vec![],
        crons: vec![],
        cron_revision: None,
        containers: vec![],
        fence_image: None,
        container_images: vec![],
    }
}

#[derive(Default)]
pub struct Observations {
    batches: Mutex<Vec<DeliveredBatch>>,
    first_clock_event: Mutex<Option<Event>>,
    release_clock: tokio::sync::Notify,
    release_crash_batch: tokio::sync::Notify,
}

#[derive(Serialize)]
struct DeliveredBatch {
    queue: String,
    wall_ms: i64,
    backlog_count: f64,
    messages: Vec<DeliveredMessage>,
    settlement: &'static str,
    stale_refused: bool,
}

#[derive(Serialize)]
struct DeliveredMessage {
    identity: String,
    body: Value,
    content_type: &'static str,
    timestamp_ms: i64,
    attempts: u16,
}

impl Observations {
    pub fn snapshot(&self) -> Result<Value> {
        let batches = self
            .batches
            .lock()
            .map_err(|_| anyhow::anyhow!("Queue observation lock poisoned"))?;
        Ok(serde_json::to_value(&*batches)?)
    }

    fn record(&self, batch: DeliveredBatch) -> Result<()> {
        let mut batches = self
            .batches
            .lock()
            .map_err(|_| anyhow::anyhow!("Queue observation lock poisoned"))?;
        ensure!(
            batches.len() < 512,
            "Queue fixture exceeded its observation bound"
        );
        batches.push(batch);
        Ok(())
    }

    pub fn action(&self, action: &str) -> Result<Value> {
        match action {
            "check-retired" => {
                let event = self.first_clock_event.lock().unwrap();
                let event = event
                    .as_ref()
                    .context("missing original Clock Queue event")?;
                Ok(json!({"stale_refused":event.ack_all().is_err()}))
            }
            "finish" => {
                self.release_clock.notify_one();
                Ok(json!({"released":true}))
            }
            "finish-crash-batch" => {
                self.release_crash_batch.notify_one();
                Ok(json!({"released":true}))
            }
            _ => anyhow::bail!("unknown Queue observation action"),
        }
    }
}

fn text(body: &Body) -> Option<&str> {
    match body {
        Body::Text(text) => Some(text),
        _ => None,
    }
}

fn settle(event: &Event) -> Result<&'static str> {
    ensure!(SOURCE.contains(&event.queue()) && !event.messages().is_empty());
    if event
        .messages()
        .iter()
        .all(|message| text(&message.body).is_some_and(|body| body.starts_with("retry-all/")))
    {
        if event.messages().iter().any(|message| message.attempts == 1) {
            event.retry_all(Some(1))?;
            return Ok("retry-all");
        }
        event.ack_all()?;
        return Ok("ack-all");
    }
    for message in event.messages() {
        if text(&message.body).is_some_and(|body| {
            body.starts_with("dead/") || (body.starts_with("retry/") && message.attempts == 1)
        }) {
            message.retry(Some(1))?;
        } else {
            message.ack()?;
        }
    }
    Ok("per-message")
}

async fn dispatch(invocation: Invocation, observed: Arc<Observations>) -> Result<Output> {
    let Invocation::Queue(batch) = invocation else {
        anyhow::bail!("expected the broker's Queue callback");
    };
    let types: Vec<_> = batch
        .messages
        .iter()
        .map(|message| message.content_type.as_str())
        .collect();
    let wall_ms = cellule::asyncrt::wall_ms();
    let (report, delivered) = tokio::sync::oneshot::channel();
    let callback = observed.clone();
    let callback_types = types.clone();
    let output = queue::dispatch(batch, move |event| async move {
        if event
            .messages()
            .iter()
            .any(|message| text(&message.body) == Some(CRASH_ACK))
        {
            let [ack, retry] = event.messages() else {
                anyhow::bail!("expected the original two-member crash batch");
            };
            ensure!(
                text(&ack.body) == Some(CRASH_ACK)
                    && text(&retry.body) == Some(CRASH_RETRY)
                    && ack.attempts == retry.attempts
            );
            ack.ack()?;
            retry.retry(Some(1))?;
            record_batch(
                &callback,
                &event,
                callback_types,
                wall_ms,
                "crash-held",
                false,
            )?;
            match ack.attempts {
                1 => return std::future::pending().await,
                2 => callback.release_crash_batch.notified().await,
                other => anyhow::bail!("crash batch reached unexpected attempt {other}"),
            }
            ensure!(
                report.send((event, "per-message")).is_ok(),
                "Queue observation receiver closed"
            );
            return Ok(());
        }
        if let Some(message) = event
            .messages()
            .iter()
            .find(|message| text(&message.body) == Some(CLOCK_LEASE))
        {
            record_batch(
                &callback,
                &event,
                callback_types,
                wall_ms,
                "clock-held",
                false,
            )?;
            match message.attempts {
                1 => {
                    *callback.first_clock_event.lock().unwrap() = Some(event);
                    return std::future::pending().await;
                }
                2 => callback.release_clock.notified().await,
                other => anyhow::bail!("clock lease reached unexpected attempt {other}"),
            }
        }
        let decision = settle(&event)?;
        ensure!(
            report.send((event, decision)).is_ok(),
            "Queue observation receiver closed"
        );
        Ok(())
    })
    .await?;
    let (event, settlement) = delivered.await.context("Queue handler did not settle")?;
    let stale_refused = event.ack_all().is_err();
    record_batch(&observed, &event, types, wall_ms, settlement, stale_refused)?;
    Ok(output)
}

fn record_batch(
    observed: &Observations,
    event: &Event,
    types: Vec<&'static str>,
    wall_ms: i64,
    settlement: &'static str,
    stale_refused: bool,
) -> Result<()> {
    let messages = event
        .messages()
        .iter()
        .zip(types)
        .map(|(message, content_type)| {
            let body = match &message.body {
                Body::Text(value) => json!(value),
                Body::Json(value) => value.clone(),
                Body::Structured(value) | Body::JsonValue(value) => value.to_json()?,
                Body::Bytes(value) => json!(value),
            };
            Ok(DeliveredMessage {
                identity: message.id.clone(),
                body,
                content_type,
                timestamp_ms: message.timestamp_ms,
                attempts: message.attempts,
            })
        })
        .collect::<Result<_>>()?;
    observed.record(DeliveredBatch {
        queue: event.queue().into(),
        wall_ms,
        backlog_count: event.metrics().backlog_count,
        messages,
        settlement,
        stale_refused,
    })
}

pub fn broker(observed: Arc<Observations>) -> Result<Registry> {
    Registry::new(move |context, invocation| {
        let observed = observed.clone();
        Box::pin(async move {
            ensure!(context.identity().is_none() && context.storage().is_err());
            dispatch(invocation, observed).await
        })
    })
    .raft_primitives()
}

pub fn definition(namespace: Namespace) -> Result<Arc<RaftClass>> {
    let broker = broker(Arc::new(Observations::default()))?;
    broker.validate_deployment(&deployment(namespace))?;
    Ok(broker.resolve_raft_class(cellule::deploy::QUEUE_CLASS)?)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub path: String,
    binding: String,
    pub operation: String,
    #[serde(default)]
    delay_seconds: Option<u32>,
    #[serde(default)]
    input: Value,
}

fn metrics(metrics: QueueMetrics) -> Value {
    json!({"count":metrics.backlog_count,"bytes":metrics.backlog_bytes})
}

pub async fn execute(context: &Context, request: Request) -> Result<Value> {
    let producer = context.queue(&request.binding)?;
    let options = SendOptions {
        delay_seconds: request.delay_seconds,
    };
    let result = match request.operation.as_str() {
        "send" => {
            let input = request.input.as_str().context("text body")?;
            producer
                .send(context, Body::Text(input.into()), options)
                .await?
                .metrics
        }
        "send-value" => {
            let input = StructuredValue::from_json(request.input)?;
            producer.send_value(context, input, options).await?.metrics
        }
        "send-batch" => {
            let entries = serde_json::from_value::<Vec<String>>(request.input)?
                .into_iter()
                .map(|text| BatchEntry {
                    body: Body::Text(text),
                    delay_seconds: None,
                });
            producer
                .send_batch(context, entries, options)
                .await?
                .metrics
        }
        "metrics" => producer.metrics(context).await?,
        "transfer" => {
            ensure!(
                DEAD.contains(&producer.name()),
                "fixture transfer route requires a DLQ binding"
            );
            let arguments = StructuredValue::from_json(json!([{"transfers":request.input}]))?;
            let reply = context
                .rpc_cell(
                    cellule::engine_api::queue_cell_scope(producer.name()),
                    Some(producer.name().into()),
                    "__queueDlqAcceptBatch".into(),
                    encode_rpc(&arguments)?,
                )
                .await?;
            let accepted = decode_rpc_result(&reply)?.to_json()?;
            ensure!(
                accepted["backlogCount"].is_number(),
                "DLQ acceptance omitted metrics"
            );
            return Ok(json!({"queue":producer.name(),"accepted":true}));
        }
        _ => anyhow::bail!("unknown Queue operation"),
    };
    let limits = QueueLimits::unrestricted();
    limits.validate()?;
    Ok(json!({"queue":producer.name(),"metrics":metrics(result),"limits_validated":true}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queue_and_dead_letter_brokers_have_distinct_contracts() -> Result<()> {
        let source = definition(Namespace::Queue)?;
        let dead = definition(Namespace::DeadLetter)?;
        assert_eq!(source.name(), dead.name());
        assert_ne!(source.schema_digest(), dead.schema_digest());
        assert_ne!(Namespace::Queue.group()?, Namespace::DeadLetter.group()?);
        Ok(())
    }
}
