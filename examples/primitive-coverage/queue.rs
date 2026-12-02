// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Producer operations and immutable broker deployments for Queue coverage.
use crate::configuration::{Namespace, VERSION};
use anyhow::{ensure, Context as _, Result};
use cellar::{
    engine_api::{QueueBinding, WorkerConfigOptions},
    fleet::LoadedDeployment,
    protocol::QueueConsumerConfig,
    sdk::{
        clone::StructuredValue,
        consensus::RaftClass,
        queue::{self, BatchEntry, Body, QueueMetrics, SendOptions},
        Application, Context, Invocation, Registry,
    },
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;

pub const SOURCE_SCRIPT: &str = "primitive-queue-consumer";
pub const DESTINATION_SCRIPT: &str = "primitive-queue-dlq";
const SOURCE: [&str; 2] = ["primitive-q0", "primitive-q1"];
const DEAD: [&str; 2] = ["primitive-dlq0", "primitive-dlq1"];
pub const OPERATIONS: &[&str] = &[
    "queue-send",
    "queue-send-value",
    "queue-send-batch",
    "queue-metrics",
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

pub fn deployment(namespace: Namespace) -> LoadedDeployment {
    let primary = namespace == Namespace::Queue;
    let script = if primary {
        SOURCE_SCRIPT
    } else {
        DESTINATION_SCRIPT
    };
    let options = WorkerConfigOptions {
        script_name: script.into(),
        do_classes: vec![cellar::deploy::QUEUE_CLASS.into()],
        node: script.into(),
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
        ..Default::default()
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

pub fn broker() -> Result<Registry> {
    Registry::new(|context, invocation| {
        Box::pin(async move {
            ensure!(context.identity().is_none() && context.storage().is_err());
            let Invocation::Queue(batch) = invocation else {
                anyhow::bail!("expected the broker's Queue callback");
            };
            queue::dispatch(batch, |event| async move {
                ensure!(SOURCE.contains(&event.queue()));
                for message in event.messages() {
                    match &message.body {
                        Body::Text(text)
                            if text.starts_with("dead/")
                                || (text.starts_with("retry/") && message.attempts == 1) =>
                        {
                            message.retry(Some(1))?;
                        }
                        _ => message.ack()?,
                    }
                }
                Ok(())
            })
            .await
        })
    })
    .raft_primitives()
}

pub fn definition(namespace: Namespace) -> Result<Arc<RaftClass>> {
    let broker = broker()?;
    broker.validate_deployment(&deployment(namespace))?;
    Ok(broker.resolve_raft_class(cellar::deploy::QUEUE_CLASS)?)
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
        _ => anyhow::bail!("unknown Queue operation"),
    };
    Ok(json!({"queue":producer.name(),"metrics":metrics(result)}))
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
