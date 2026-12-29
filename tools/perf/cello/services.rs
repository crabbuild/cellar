// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Opt-in service workloads. Keep the counter deployment free of background jobs.

use anyhow::{bail, ensure, Context as _, Result};
use cellule::engine_api::{QueueBinding, RequestBody, WorkflowBinding};
use cellule::sdk::http::{Response, Url};
use cellule::sdk::{
    queue, workflow, Application, Cell, Context, DeploymentGraph, HandlerFuture, Invocation,
    Output, Registry, Request,
};
use cellule_native::clone::StructuredValue;
use serde_json::{json, Value};
use std::sync::Arc;

pub(super) fn graph() -> DeploymentGraph {
    let mut graph = super::deployment::graph();
    let options = &mut graph.primary.options;
    options.do_classes.extend([
        cellule::deploy::QUEUE_CLASS.into(),
        cellule::deploy::workflow_class("perf-cells"),
    ]);
    options.queue_bindings.push(QueueBinding {
        environment: "JOBS".into(),
        queue: "jobs".into(),
        delivery_delay: 0,
    });
    options
        .queue_consumers
        .push(cellule::protocol::QueueConsumerConfig {
            queue: "jobs".into(),
            max_batch_size: 8,
            max_batch_timeout: 0,
            max_retries: 1,
            dead_letter_queue: None,
            max_concurrency: Some(2),
            retry_delay: Some(1),
        });
    options.workflow_bindings.push(WorkflowBinding {
        environment: "FLOW".into(),
        workflow: "echo".into(),
        class: "Echo".into(),
        settings: Default::default(),
    });
    graph
}

pub(super) fn application(node: Arc<str>) -> Result<Arc<dyn Application>> {
    let registry = Registry::new(|context, invocation| Box::pin(handle(context, invocation)))
        .cell("Entity", move |_, _| Ok(Arc::new(Records(node.clone()))))?
        .filesystem("Entity", cellule::sdk::filesystem::Policy::default())?
        .workflow("Echo", |_, event, steps| {
            Box::pin(async move {
                steps
                    .run("echo", move |_| async move { Ok(event.payload) })
                    .await
            })
        })?;
    registry.validate_configuration(&graph().primary.options)?;
    Ok(Arc::new(registry))
}

fn response(context: &Context, value: Value) -> Result<Output> {
    Ok(Output::Http(
        Response::from_json(&value)?.into_http(context)?,
    ))
}

async fn values(context: &Context, request: Request) -> Result<Vec<String>> {
    let bytes = request.into_body_reader(context)?.bytes(context).await?;
    let data: Vec<String> = serde_json::from_slice(&bytes)?;
    ensure!(
        (1..=64).contains(&data.len()) && data.iter().all(|s| s.len() <= 320),
        "invalid batch"
    );
    Ok(data)
}

async fn handle(context: Context, invocation: Invocation) -> Result<Output> {
    if let Invocation::Queue(batch) = invocation {
        return queue::dispatch(batch, move |event| async move {
            let mut entries = Vec::new();
            for message in event.messages() {
                let queue::Body::Text(text) = &message.body else {
                    bail!("expected text")
                };
                entries.push(text.clone());
            }
            // A receipt survives the consumer process. Acknowledge only after it commits.
            let receipt = Request {
                url: "http://bench/cells/receipts".into(),
                method: "POST".into(),
                headers: vec![("x-operation".into(), "deliver".into())],
                body: RequestBody::Bytes(serde_json::to_vec(&entries)?.into()),
                entrypoint: None,
            };
            let cell = context.namespace("ENTITIES")?.get_by_name("receipts");
            ensure!(
                cell.fetch(&context, receipt).await?.status == 200,
                "receipt failed"
            );
            for message in event.messages() {
                message.ack()?;
            }
            Ok(())
        })
        .await;
    }
    let Invocation::Fetch(request) = invocation else {
        bail!("expected HTTP")
    };
    let url = Url::new(&request.url, None)?;
    let path = url.pathname();
    if let Some(name) = path.strip_prefix("/cells/") {
        let cell = context.namespace("ENTITIES")?.get_by_name(name);
        return Ok(Output::Http(cell.fetch(&context, request).await?));
    }
    if path == "/queue" && request.method == "POST" {
        let data = values(&context, request).await?;
        ensure!(data.len() == 8, "expected eight messages");
        let entries = data.into_iter().map(|text| queue::BatchEntry {
            body: queue::Body::Text(text),
            delay_seconds: None,
        });
        context
            .queue("JOBS")?
            .send_batch(&context, entries, queue::SendOptions::default())
            .await?;
        return response(&context, json!({"queued":8}));
    }
    let id = path
        .strip_prefix("/workflow/")
        .context("expected workflow instance")?;
    let binding = context.workflow("FLOW")?;
    match request.method.as_str() {
        "POST" => {
            let data = values(&context, request).await?;
            ensure!(data.len() == 1, "one workflow input");
            binding
                .create(
                    &context,
                    workflow::CreateOptions {
                        id: Some(id.into()),
                        params: Some(StructuredValue::from_json(json!({"value":data[0]}))?),
                        ..Default::default()
                    },
                )
                .await?;
            response(&context, json!({"created":id}))
        }
        "GET" => {
            let status = binding.get(&context, id).await?.status(&context).await?;
            let output = status.output.map(|o| o.to_json()).transpose()?;
            response(&context, json!({"state":status.state, "output":output}))
        }
        _ => bail!("invalid method"),
    }
}

struct Records(Arc<str>);

impl Cell for Records {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                bail!("expected fetch")
            };
            let header = |name: &str| {
                request
                    .headers
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case(name))
                    .map(|(_, v)| v.as_str())
            };
            let op = header("x-operation")
                .context("missing operation")?
                .to_owned();
            let count = header("x-count").unwrap_or("1").parse::<usize>()?;
            ensure!((1..=64).contains(&count), "invalid width");
            let store = context.storage()?;
            let result = if request.method == "POST" {
                let data = values(&context, request).await?;
                match op.as_str() {
                    "deliver" => {
                        store.transaction_sync(|tx| {
                            for entry in &data {
                                let (key, _) = entry.split_once(':').context("message identity")?;
                                if let Some(old) = tx.get_json(key)? {
                                    ensure!(old == json!(entry), "message changed on redelivery");
                                } else {
                                    tx.put_json(key, &json!(entry))?;
                                }
                            }
                            Ok(())
                        })?;
                        json!(data.len())
                    }
                    "receipts" => {
                        let rows = data
                            .iter()
                            .map(|key| store.get_json(key))
                            .collect::<Result<Vec<_>>>()?;
                        json!(rows)
                    }
                    "kv" | "sql" | "sql-init" | "fs" => {
                        ensure!(
                            data.len() == count && data.iter().all(|s| s.len() == 256),
                            "value size"
                        );
                        if op == "sql-init" {
                            store.sql(
                                "CREATE TABLE items(id INTEGER PRIMARY KEY, value TEXT NOT NULL)",
                                &[],
                            )?;
                        }
                        store.transaction_sync(|tx| {
                            for (i, value) in data.iter().enumerate() {
                                match op.as_str() {
                                    "kv" => tx.put_json(&format!("k{i}"), &json!(value))?,
                                    "fs" => tx.fs()?.write_file(format!("/f{i}"), value.as_bytes())?,
                                    _ => {
                                        tx.storage().sql(
                                            "INSERT INTO items VALUES(?,?) ON CONFLICT(id) DO UPDATE SET value=excluded.value",
                                            &[json!(i), json!(value)],
                                        )?;
                                    }
                                }
                            }
                            Ok(())
                        })?;
                        json!(count)
                    }
                    _ => bail!("invalid write"),
                }
            } else {
                ensure!(request.method == "GET", "expected GET");
                let mut rows = Vec::with_capacity(count);
                for i in 0..count {
                    rows.push(match op.as_str() {
                        "kv" => store.get_json(&format!("k{i}"))?.context("missing key")?,
                        "fs" => json!(String::from_utf8(store.fs()?.read_file(format!("/f{i}"))?)?),
                        "sql" => {
                            let (_, rows, _) =
                                store.sql("SELECT value FROM items WHERE id=?", &[json!(i)])?;
                            ensure!(rows.len() == 1 && rows[0].len() == 1, "missing row");
                            rows[0][0].clone()
                        }
                        _ => bail!("invalid read"),
                    });
                }
                json!(rows)
            };
            response(
                &context,
                json!({"op":op, "node":self.0.as_ref(), "result":result}),
            )
        })
    }
}

#[test]
fn native_service_bindings_match_registry() -> Result<()> {
    let app = application("n1".into())?;
    assert!(app.filesystem_policy("Entity").is_some());
    assert!(app
        .filesystem_policy(cellule::deploy::QUEUE_CLASS)
        .is_none());
    Ok(())
}
