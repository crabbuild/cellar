// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Identical public SQL, KV, Queue and ordinary cell requests for the
//! constrained-node comparison.
#![allow(clippy::disallowed_methods)]
use anyhow::{ensure, Context as _, Result};
use cellar::engine_api::{Compat, WorkerConfigOptions};
use cellar::fleet::LoadedDeployment;
use cellar::sdk::{consensus::RaftClass, queue, *};
use futures_util::TryStreamExt as _;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

/// The historical constrained comparison population.
pub const DEFAULT_ENTITIES: usize = 24;
/// Upper bound for one service family; Queue adds one dead-letter cell each.
pub const MAX_ENTITIES: usize = 1024;

/// Queue declares two bindings per identity, within the deployment's
/// 1,024-entry binding list, so it reaches the same 1,024-cell population.
pub fn max_entities(family: &str) -> usize {
    if family == "queue" {
        MAX_ENTITIES / 2
    } else {
        MAX_ENTITIES
    }
}

pub const SCRIPT: &str = "perf-cells";
/// Application-owned class: ordinary Storage, cell RPC and durable alarms.
pub const CELL_CLASS: &str = "PrimitiveCell";
pub const FAMILIES: [&str; 4] = ["sql", "kv", "queue", "cell"];
pub const VERSION: &str = "v1";

pub fn family() -> Result<String> {
    let value = std::env::var("CELLAR_PERF_PRIMITIVE")?;
    ensure!(FAMILIES.contains(&value.as_str()), "invalid primitive");
    Ok(value)
}

/// Explicit service population. Unset keeps the historical 24 identities.
pub fn entities() -> Result<usize> {
    let entities = match std::env::var("CELLAR_PERF_ENTITIES") {
        Ok(value) => value.parse().context("CELLAR_PERF_ENTITIES")?,
        Err(std::env::VarError::NotPresent) => DEFAULT_ENTITIES,
        Err(error) => return Err(error).context("CELLAR_PERF_ENTITIES"),
    };
    ensure!(
        (1..=MAX_ENTITIES).contains(&entities),
        "primitive population must contain 1-{MAX_ENTITIES} service identities"
    );
    Ok(entities)
}

pub fn class(family: &str) -> &'static str {
    match family {
        "sql" => cellar::deploy::SQL_CLASS,
        "kv" => cellar::deploy::KV_CLASS,
        "queue" => cellar::deploy::QUEUE_CLASS,
        _ => CELL_CLASS,
    }
}

/// The exported namespace an ordinary handler addresses with `get_by_name`.
fn cell_namespace() -> cellar_native::cell_id::Namespace {
    cellar_native::cell_id::Namespace::new(
        CELL_CLASS,
        format!("cells:v1:{}:{SCRIPT}:{CELL_CLASS}", SCRIPT.len()),
    )
}

fn cell_name(ordinal: usize) -> String {
    format!("c{ordinal}")
}

pub fn identity(family: &str, ordinal: usize, dead: bool) -> String {
    if family == "cell" {
        return cell_namespace().id_from_name(&cell_name(ordinal)).scope();
    }
    if family == "queue" {
        return format!(
            "primitive-queue-{}{ordinal}",
            if dead { "dead-" } else { "" }
        );
    }
    format!(
        "primitive/{family}/{}{ordinal}",
        if dead { "dead/" } else { "" }
    )
}

pub fn options() -> Result<WorkerConfigOptions> {
    options_for(&family()?, entities()?)
}

fn options_for(family: &str, entities: usize) -> Result<WorkerConfigOptions> {
    ensure!(FAMILIES.contains(&family), "invalid primitive");
    ensure!(
        (1..=max_entities(family)).contains(&entities),
        "invalid primitive population"
    );
    let mut options = WorkerConfigOptions {
        src: String::new(),
        script_name: SCRIPT.into(),
        do_classes: vec![class(family).into()],
        bindings: vec![],
        blob_bindings: vec![],
        sql_bindings: vec![],
        kv_bindings: vec![],
        queue_bindings: vec![],
        stream_bindings: vec![],
        queue_consumers: vec![],
        workflow_bindings: vec![],
        vars: vec![],
        node: String::new(),
        modules: vec![],
        compat: Compat::default(),
    };
    for ordinal in 0..entities {
        let name = format!("P{ordinal}");
        let id = identity(family, ordinal, false);
        match family {
            "sql" => options.sql_bindings.push((name, id)),
            "kv" => options.kv_bindings.push((name, id)),
            // Ordinary cells are addressed through their exported class.
            "cell" => {}
            _ => {
                let dead = identity(family, ordinal, true);
                options.queue_bindings.extend([
                    cellar::engine_api::QueueBinding {
                        environment: name,
                        queue: id.clone(),
                        delivery_delay: 0,
                    },
                    cellar::engine_api::QueueBinding {
                        environment: format!("D{ordinal}"),
                        queue: dead.clone(),
                        delivery_delay: 0,
                    },
                ]);
                options
                    .queue_consumers
                    .push(cellar::protocol::QueueConsumerConfig {
                        queue: id,
                        max_batch_size: 8,
                        max_batch_timeout: 0,
                        max_retries: 1,
                        dead_letter_queue: Some(dead),
                        max_concurrency: Some(2),
                        retry_delay: Some(1),
                    });
            }
        }
    }
    Ok(options)
}

pub fn graph() -> Result<DeploymentGraph> {
    Ok(DeploymentGraph::single(LoadedDeployment {
        event_streams: vec![],
        native: None,
        options: options()?,
        script_name: SCRIPT.into(),
        version: VERSION.into(),
        prefix: "primitive-comparison/v1".into(),
        asset_binding: None,
        loader_bindings: vec![],
        assets: None,
        services: vec![],
        crons: vec![],
        cron_revision: None,
        containers: vec![],
        fence_image: None,
        container_images: vec![],
    }))
}

struct Marker;

impl Cell for Marker {
    fn invoke(self: Arc<Self>, _: Context, _: Invocation) -> HandlerFuture<Output> {
        Box::pin(async { anyhow::bail!("the comparison invokes public bindings") })
    }
}

/// Ordinary business cell: keyed Storage values, plus one durable alarm whose
/// firings are counted per label so an independent oracle can detect loss or
/// duplicate completion.
struct PrimitiveCell;

const CELL_METHODS: [&str; 4] = ["Put", "Get", "Arm", "Fired"];

/// Unstable scheduling counters of the installed alarm, for late-firing evidence.
fn alarm_state(alarm: Option<AlarmDiagnostics>) -> Value {
    alarm.map_or(Value::Null, |alarm| {
        json!({
            "due_ms": alarm.due_ms,
            "attempts": alarm.attempts,
            "retry": alarm.retry,
            "counted_retry": alarm.counted_retry,
            "claimed": alarm.claimed,
        })
    })
}

impl Cell for PrimitiveCell {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let storage = context.storage()?;
            match invocation {
                Invocation::Alarm { .. } => {
                    let label = storage.get_json("alarm")?.context("armed alarm label")?;
                    let label = label.as_str().context("text alarm label")?.to_owned();
                    let mut fired = storage.get_json("fired")?.unwrap_or_else(|| json!({}));
                    let count = fired[&label].as_u64().unwrap_or(0) + 1;
                    fired[&label] = json!(count);
                    storage.put_json("fired", &fired)?;
                    // Evidence beside the oracle: the label's original deadline,
                    // when its handler ran, and the claim that ran it.
                    let mut firings = storage.get_json("firings")?.unwrap_or_else(|| json!({}));
                    firings[&label] = json!({
                        "scheduled_ms": storage.get_json("alarm_at")?,
                        "fired_ms": cellar::asyncrt::wall_ms(),
                        "alarm": alarm_state(storage.alarm_diagnostics()?),
                    });
                    storage.put_json("firings", &firings)?;
                    storage.delete("alarm")?;
                    storage.delete("alarm_at")?;
                    Ok(Output::Done)
                }
                Invocation::CellRpc { method, args } => {
                    let cellar::engine_api::RpcData::Json(args) = args else {
                        anyhow::bail!("JSON RPC required")
                    };
                    let args: Value = serde_json::from_str(&args)?;
                    let reply = match method.as_str() {
                        "Put" => {
                            let key = args["key"].as_str().context("key")?;
                            let value = args["value"].as_str().context("value")?;
                            ensure!(key.len() <= 160 && value.len() <= 256, "payload bounds");
                            storage.put_json(&format!("k/{key}"), &json!(value))?;
                            json!(true)
                        }
                        "Get" => {
                            let key = args["key"].as_str().context("key")?;
                            storage
                                .get_json(&format!("k/{key}"))?
                                .unwrap_or(Value::Null)
                        }
                        "Arm" => {
                            let label = args["label"].as_str().context("label")?;
                            let after = args["after_ms"].as_i64().context("after_ms")?;
                            ensure!(
                                label.len() <= 160 && (0..=60_000).contains(&after),
                                "alarm bounds"
                            );
                            ensure!(
                                storage.get_alarm()?.is_none(),
                                "cell already has a pending alarm"
                            );
                            let at = cellar::asyncrt::wall_ms()
                                .checked_add(after)
                                .context("alarm deadline overflow")?;
                            storage.put_json("alarm", &json!(label))?;
                            storage.put_json("alarm_at", &json!(at))?;
                            storage.set_alarm(at)?;
                            json!(true)
                        }
                        "Fired" => {
                            let next_due = storage.get_alarm()?;
                            json!({
                                "fired": storage.get_json("fired")?.unwrap_or_else(|| json!({})),
                                "pending": next_due.is_some(),
                                "now_ms": cellar::asyncrt::wall_ms(),
                                "next_due_ms": next_due,
                                "scheduled_ms": storage.get_json("alarm_at")?,
                                "alarm": alarm_state(storage.alarm_diagnostics()?),
                                "firings": storage.get_json("firings")?.unwrap_or_else(|| json!({})),
                            })
                        }
                        _ => anyhow::bail!("unknown cell method"),
                    };
                    Ok(Output::Rpc(cellar::engine_api::RpcData::Json(
                        reply.to_string(),
                    )))
                }
                _ => anyhow::bail!("cell RPC or alarm required"),
            }
        })
    }
}

async fn cell_call(context: &Context, ordinal: usize, method: &str, args: Value) -> Result<Value> {
    let reply = context
        .exported_namespace(CELL_CLASS)?
        .get_by_name(&cell_name(ordinal))
        .rpc(
            context,
            method,
            cellar::engine_api::RpcData::Json(args.to_string()),
        )
        .await?;
    let cellar::engine_api::RpcData::Json(reply) = reply else {
        anyhow::bail!("JSON cell reply required")
    };
    Ok(serde_json::from_str(&reply)?)
}

type Deliveries = Arc<Mutex<BTreeMap<String, (String, u64)>>>;

async fn handle(
    context: Context,
    invocation: Invocation,
    family: String,
    entities: usize,
    token: String,
    deliveries: Deliveries,
) -> Result<Output> {
    if let Invocation::Queue(batch) = invocation {
        return queue::dispatch(batch, move |event| async move {
            for message in event.messages() {
                let queue::Body::Text(text) = &message.body else {
                    anyhow::bail!("expected text Queue body")
                };
                let body: Value = serde_json::from_str(text)?;
                let id = body["id"].as_str().context("message id")?;
                let value = body["value"].as_str().context("message value")?;
                ensure!(id.len() <= 160 && value.len() == 256, "invalid Queue body");
                {
                    let mut seen = deliveries
                        .lock()
                        .map_err(|_| anyhow::anyhow!("delivery observer poisoned"))?;
                    ensure!(
                        seen.len() < 1_000_000 || seen.contains_key(id),
                        "delivery observer capacity"
                    );
                    let digest = hex::encode(Sha256::digest(value.as_bytes()));
                    let entry = seen.entry(id.into()).or_insert((digest.clone(), 0));
                    ensure!(entry.0 == digest, "Queue body changed for message identity");
                    entry.1 += 1;
                }
                message.ack()?;
            }
            Ok(())
        })
        .await;
    }
    let Invocation::Fetch(request) = invocation else {
        anyhow::bail!("HTTP or Queue invocation required")
    };
    ensure!(
        request.headers.iter().any(
            |(k, v)| k.eq_ignore_ascii_case("authorization") && v == &format!("Bearer {token}")
        ),
        "unauthorized"
    );
    let operation = request
        .url
        .rsplit('/')
        .next()
        .context("operation")?
        .to_owned();
    let bytes = context
        .take_body(request.body)?
        .try_concat()
        .await
        .map_err(anyhow::Error::msg)?;
    ensure!(bytes.len() <= 16 * 1024, "request body limit");
    let input: Value = serde_json::from_slice(&bytes)?;
    let result: Result<Value> = async {
        if operation == "ready" { return Ok(json!({"family":family,"entities":entities})); }
        if operation == "deliveries" {
            let prefix = input["prefix"].as_str().context("prefix")?;
            let seen = deliveries.lock().map_err(|_| anyhow::anyhow!("delivery observer poisoned"))?;
            return Ok(json!(seen.iter().filter(|(id,_)| id.starts_with(prefix)).collect::<BTreeMap<_,_>>()));
        }
        let ordinal = input["entity"].as_u64().context("entity")? as usize;
        ensure!(ordinal < entities, "entity outside population");
        let binding = format!("P{ordinal}");
        let key = input["key"].as_str().unwrap_or("setup");
        let value = input["value"].as_str().unwrap_or("");
        ensure!(key.len() <= 160 && value.len() <= 256, "payload bounds");
        match family.as_str() {
            "sql" => {
                let database = context.sql(&binding)?;
                match operation.as_str() {
                    // Idempotent: an ambiguous setup may be reissued before measurement.
                    "setup" => { database.exec(&context, "CREATE TABLE IF NOT EXISTS perf(id TEXT PRIMARY KEY, value TEXT NOT NULL)").await?; Ok(json!(true)) },
                    "write" => {
                        let result = database.prepare("INSERT INTO perf VALUES(?,?) ON CONFLICT(id) DO UPDATE SET value=excluded.value")
                            .bind_json([json!(key),json!(value)])?.run(&context).await?;
                        ensure!(result.meta.changes == 1, "SQL changed row count"); Ok(json!(true))
                    },
                    "read" => Ok(json!(database.prepare_read_only("SELECT value FROM perf WHERE id=?").bind_json([json!(key)])?.first(&context, Some("value")).await?)),
                    _ => anyhow::bail!("unknown SQL operation"),
                }
            },
            "kv" => {
                let namespace = context.kv(&binding)?;
                match operation.as_str() {
                    "write" => { namespace.put_text(&context, key, value, kv::PutOptions::default()).await?; Ok(json!(true)) },
                    "read" => match namespace.get(&context, key, kv::ReadType::Text).await? {
                        Some(kv::ReadValue::Text(value)) => Ok(json!(value)), None => Ok(Value::Null),
                        _ => anyhow::bail!("non-text KV result"),
                    },
                    _ => anyhow::bail!("unknown KV operation"),
                }
            },
            "cell" => match operation.as_str() {
                "write" => {
                    let reply = cell_call(&context, ordinal, "Put", json!({"key":key,"value":value})).await?;
                    ensure!(reply == json!(true), "cell Put was not acknowledged");
                    Ok(json!(true))
                }
                "read" => cell_call(&context, ordinal, "Get", json!({"key":key})).await,
                "arm" => {
                    let label = input["label"].as_str().context("label")?;
                    let after = input["after_ms"].as_i64().context("after_ms")?;
                    cell_call(&context, ordinal, "Arm", json!({"label":label,"after_ms":after})).await
                }
                "fired" => cell_call(&context, ordinal, "Fired", Value::Null).await,
                _ => anyhow::bail!("unknown cell operation"),
            },
            _ => match operation.as_str() {
                "write" => {
                    let entries = input["messages"].as_array().context("messages")?;
                    ensure!(entries.len() == 8, "Queue batch size must be eight");
                    let entries = entries.iter().map(|entry| queue::BatchEntry { body: queue::Body::Text(entry.to_string()), delay_seconds: None });
                    context.queue(&binding)?.send_batch(&context, entries, queue::SendOptions::default()).await?;
                    Ok(json!(true))
                },
                "metrics" => {
                    let live = context.queue(&binding)?.metrics(&context).await?;
                    let dead = context.queue(&format!("D{ordinal}"))?.metrics(&context).await?;
                    Ok(json!({"backlog":live.backlog_count,"dead":dead.backlog_count}))
                },
                _ => anyhow::bail!("unknown Queue operation"),
            }
        }
    }.await;
    let (status, body) = match result {
        Ok(value) => (200, serde_json::to_vec(&value)?),
        Err(error) => (
            503,
            serde_json::to_vec(
                &json!({"outcome": outcome(&error), "error": format!("{error:#}")}),
            )?,
        ),
    };
    Ok(Output::Http(cellar::engine_api::HttpResponse {
        status,
        headers: vec![],
        body,
        stream: None,
        websocket: None,
        write_position: None,
        observed_position: None,
    }))
}

/// A definite binding call cannot have committed: no SQL worker received it, or
/// the runtime sealed its preparation. The load client may retry the same logical
/// write. Every other failure, including one that wraps an ambiguous call,
/// remains unknown.
fn outcome(error: &anyhow::Error) -> &'static str {
    let mut calls = error
        .chain()
        .filter_map(|cause| cause.downcast_ref::<CellBindingCallError>())
        .peekable();
    let refused = calls.peek().is_some() && calls.all(|call| !call.ambiguous);
    if refused {
        "refused"
    } else {
        "unknown"
    }
}

pub fn application(raft: bool) -> Result<Arc<dyn Application>> {
    application_for(
        &family()?,
        entities()?,
        std::env::var("CELLAR_PERF_TOKEN")?,
        raft,
    )
}

fn application_for(
    family: &str,
    entities: usize,
    token: String,
    raft: bool,
) -> Result<Arc<dyn Application>> {
    // `do_classes` already declares the ordinary cell's exported class.
    let options = options_for(family, entities)?;
    let ordinary = family == "cell";
    let family = family.to_owned();
    let deliveries = Deliveries::default();
    let mut registry = Registry::new(move |context, invocation| {
        Box::pin(handle(
            context,
            invocation,
            family.clone(),
            entities,
            token.clone(),
            deliveries.clone(),
        ))
    });
    if raft && ordinary {
        let mut class = RaftClass::new(CELL_CLASS, 1, [211; 32])?
            .initializer([212; 32], |_, _| Ok(()))?
            .durable_callbacks()?;
        for (index, method) in CELL_METHODS.into_iter().enumerate() {
            class = class.cell_rpc(method, [213 + u8::try_from(index)?; 32])?;
        }
        registry = registry.raft_cell(class, |_, _| Ok(Arc::new(PrimitiveCell)))?;
    } else if raft {
        registry = registry.raft_cell(
            RaftClass::new("PrimitiveMarker", 1, [191; 32])?
                .initializer([203; 32], |_, _| Ok(()))?
                .json_cell_rpc("Unused", [192; 32])?,
            |_, _| Ok(Arc::new(Marker)),
        )?;
    } else if ordinary {
        registry = registry.cell(CELL_CLASS, |_, _| Ok(Arc::new(PrimitiveCell)))?;
    }
    registry.validate_configuration(&options)?;
    Ok(Arc::new(registry))
}

#[cfg(test)]
#[path = "primitive_app_tests.rs"]
mod tests;
