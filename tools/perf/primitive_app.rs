// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Identical public SQL, KV, Queue and ordinary cell requests for the
//! constrained-node comparison. Ordinary cells keep their keyed values in
//! Storage, their transactional filesystem or Blob provider objects.
#![allow(clippy::disallowed_methods)]
use anyhow::{ensure, Context as _, Result};
use cellule::engine_api::{Compat, WorkerConfigOptions};
use cellule::fleet::LoadedDeployment;
use cellule::sdk::{consensus::RaftClass, queue, *};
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
/// The same keyed contract, one file per key in the transactional filesystem.
pub const FILES_CLASS: &str = "PrimitiveFiles";
/// The same keyed contract, one Blob provider object per key.
pub const BLOB_CLASS: &str = "PrimitiveBlobs";
/// Storage values reached through buffered HTTP requests to the cell.
pub const FETCH_CLASS: &str = "PrimitiveFetch";
/// The Workflow family's binding, workflow name and compiled definition.
const WORKFLOW_BINDING: &str = "WF";
const WORKFLOW_NAME: &str = "perf";
const WORKFLOW_DEFINITION: &str = "PerfFlow";
/// Every Workflow instance of this script is a cell of one reserved class.
static WORKFLOW_CLASS: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| cellule::deploy::workflow_class(SCRIPT));
/// The Blob family's binding and its logical bucket in the node's provider.
const BLOB_BINDING: &str = "DATA";
const BLOB_BUCKET: &str = "perf-objects";
pub const FAMILIES: [&str; 8] = [
    "sql", "kv", "queue", "cell", "fs", "blob", "fetch", "workflow",
];
pub const VERSION: &str = "v1";

/// Families served by an application-owned class rather than a binding.
pub fn ordinary(family: &str) -> bool {
    matches!(family, "cell" | "fs" | "blob" | "fetch")
}

pub fn family() -> Result<String> {
    let value = std::env::var("CELLULE_PERF_PRIMITIVE")?;
    ensure!(FAMILIES.contains(&value.as_str()), "invalid primitive");
    Ok(value)
}

/// Explicit service population. Unset keeps the historical 24 identities.
pub fn entities() -> Result<usize> {
    let entities = match std::env::var("CELLULE_PERF_ENTITIES") {
        Ok(value) => value.parse().context("CELLULE_PERF_ENTITIES")?,
        Err(std::env::VarError::NotPresent) => DEFAULT_ENTITIES,
        Err(error) => return Err(error).context("CELLULE_PERF_ENTITIES"),
    };
    ensure!(
        (1..=MAX_ENTITIES).contains(&entities),
        "primitive population must contain 1-{MAX_ENTITIES} service identities"
    );
    Ok(entities)
}

pub fn class(family: &str) -> &'static str {
    match family {
        "sql" => cellule::deploy::SQL_CLASS,
        "kv" => cellule::deploy::KV_CLASS,
        "queue" => cellule::deploy::QUEUE_CLASS,
        "fs" => FILES_CLASS,
        "blob" => BLOB_CLASS,
        "fetch" => FETCH_CLASS,
        "workflow" => WORKFLOW_CLASS.as_str(),
        _ => CELL_CLASS,
    }
}

/// The exported namespace an ordinary handler addresses with `get_by_name`.
fn cell_namespace(class: &str) -> cellule_native::cell_id::Namespace {
    cellule_native::cell_id::Namespace::new(
        class,
        format!("cells:v1:{}:{SCRIPT}:{class}", SCRIPT.len()),
    )
}

fn cell_name(ordinal: usize) -> String {
    format!("c{ordinal}")
}

/// The frozen population's Workflow instances, created during setup.
fn seed_instance(ordinal: usize) -> String {
    format!("seed-{ordinal}")
}

pub fn identity(family: &str, ordinal: usize, dead: bool) -> String {
    if family == "workflow" {
        return cellule::engine_api::workflow_cell_scope(
            SCRIPT,
            WORKFLOW_NAME,
            &seed_instance(ordinal),
        );
    }
    if ordinary(family) {
        return cell_namespace(class(family))
            .id_from_name(&cell_name(ordinal))
            .scope();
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
            "cell" | "fs" | "blob" | "fetch" | "workflow" => {}
            _ => {
                let dead = identity(family, ordinal, true);
                options.queue_bindings.extend([
                    cellule::engine_api::QueueBinding {
                        environment: name,
                        queue: id.clone(),
                        delivery_delay: 0,
                    },
                    cellule::engine_api::QueueBinding {
                        environment: format!("D{ordinal}"),
                        queue: dead.clone(),
                        delivery_delay: 0,
                    },
                ]);
                options
                    .queue_consumers
                    .push(cellule::protocol::QueueConsumerConfig {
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
    if family == "blob" {
        options
            .blob_bindings
            .push((BLOB_BINDING.into(), BLOB_BUCKET.into()));
    }
    if family == "workflow" {
        options
            .workflow_bindings
            .push(cellule::engine_api::WorkflowBinding {
                environment: WORKFLOW_BINDING.into(),
                workflow: WORKFLOW_NAME.into(),
                class: WORKFLOW_DEFINITION.into(),
                settings: Default::default(),
            });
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

/// Where an ordinary cell keeps its keyed values.
#[derive(Clone, Copy)]
enum Values {
    /// Storage keys, beside one durable alarm.
    Storage,
    /// One file per key in the cell's transactional filesystem.
    Files,
    /// One Blob provider object per key.
    Blobs,
}

/// Ordinary business cell: keyed values in its family's store. The Storage
/// cell also owns one durable alarm whose firings are counted per label, so
/// an independent oracle can detect loss or duplicate completion.
struct PrimitiveCell(Values);

const CELL_METHODS: [&str; 4] = ["Put", "Get", "Arm", "Fired"];
const VALUE_METHODS: [&str; 2] = ["Put", "Get"];

/// Each ordinary family declares only what it uses, under its own digests.
/// The Storage class keeps its historical declaration.
fn primitive_class(family: &str) -> Result<RaftClass> {
    let (seed, methods): (u8, &[&str]) = match family {
        "cell" => (211, &CELL_METHODS),
        "fs" => (221, &VALUE_METHODS),
        "blob" => (231, &VALUE_METHODS),
        // Requests enter as `Invocation::Fetch`, not as named cell RPCs.
        "fetch" => (241, &[]),
        _ => anyhow::bail!("{family} has no application-owned class"),
    };
    let base = RaftClass::new(class(family), 1, [seed; 32])?;
    let mut class = match family {
        "cell" => base
            .initializer([seed + 1; 32], |_, _| Ok(()))?
            .durable_callbacks()?,
        "fs" => base
            .filesystem(filesystem::Policy::default())?
            .initializer([seed + 1; 32], |_, _| Ok(()))?,
        "fetch" => base
            .initializer([seed + 1; 32], |_, _| Ok(()))?
            .cell_fetch([seed + 2; 32])?,
        _ => base.initializer([seed + 1; 32], |_, _| Ok(()))?,
    };
    for (index, &method) in methods.iter().enumerate() {
        class = class.cell_rpc(method, [seed + 2 + u8::try_from(index)?; 32])?;
    }
    Ok(class)
}

/// One Blob binding is a bucket shared by every cell of the application, so
/// each cell keeps its keyed values under its own name. Otherwise two cells
/// writing the same key would correctly replace each other's object.
fn object_key(context: &Context, key: &str) -> Result<String> {
    let identity = context.identity().context("Blob cell identity")?;
    let name = identity.name.as_deref().context("named Blob cell")?;
    Ok(format!("{name}/{key}"))
}

/// Every fetch request addresses one Storage key under this prefix.
const FETCH_PREFIX: &str = "https://perf.cells/k/";

/// One file per key directly under the root. The harness's keys are dotted
/// names; anything that could leave or alias that directory is refused.
fn file_path(key: &str) -> Result<String> {
    ensure!(
        !key.is_empty() && key != "." && key != ".." && !key.contains(['/', '\0']),
        "file key"
    );
    Ok(format!("/{key}"))
}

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
                // `PUT /k/{key}` stores the buffered body; `GET /k/{key}` reads it.
                Invocation::Fetch(request) => {
                    let key = request
                        .url
                        .strip_prefix(FETCH_PREFIX)
                        .context("fetch path")?
                        .to_owned();
                    ensure!(!key.is_empty() && key.len() <= 160, "fetch key bounds");
                    let cellule::engine_api::RequestBody::Bytes(body) = &request.body else {
                        anyhow::bail!("buffered fetch body required")
                    };
                    let (status, body) = match request.method.as_str() {
                        "PUT" => {
                            let value = std::str::from_utf8(body)?;
                            ensure!(value.len() <= 256, "payload bounds");
                            storage.put_json(&format!("k/{key}"), &json!(value))?;
                            (204, Vec::new())
                        }
                        "GET" => match storage.get_json(&format!("k/{key}"))? {
                            Some(Value::String(value)) => (200, value.into_bytes()),
                            Some(_) => anyhow::bail!("non-text fetch value"),
                            None => (404, Vec::new()),
                        },
                        _ => (405, Vec::new()),
                    };
                    Ok(Output::Http(
                        cellule::sdk::http::Response::new(status, body, vec![])
                            .into_http(&context)?,
                    ))
                }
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
                        "fired_ms": cellule::asyncrt::wall_ms(),
                        "alarm": alarm_state(storage.alarm_diagnostics()?),
                    });
                    storage.put_json("firings", &firings)?;
                    storage.delete("alarm")?;
                    storage.delete("alarm_at")?;
                    Ok(Output::Done)
                }
                Invocation::CellRpc { method, args } => {
                    let cellule::engine_api::RpcData::Json(args) = args else {
                        anyhow::bail!("JSON RPC required")
                    };
                    let args: Value = serde_json::from_str(&args)?;
                    let reply = match method.as_str() {
                        "Put" => {
                            let key = args["key"].as_str().context("key")?;
                            let value = args["value"].as_str().context("value")?;
                            ensure!(key.len() <= 160 && value.len() <= 256, "payload bounds");
                            match self.0 {
                                Values::Storage => {
                                    storage.put_json(&format!("k/{key}"), &json!(value))?
                                }
                                Values::Files => storage
                                    .fs()?
                                    .write_file(file_path(key)?, value.as_bytes())?,
                                Values::Blobs => {
                                    context
                                        .blob(BLOB_BINDING)?
                                        .put(
                                            &context,
                                            &object_key(&context, key)?,
                                            value.as_bytes().to_vec(),
                                            blob::WriteOptions::default(),
                                        )
                                        .await?
                                        .context("unconditional Blob put was not published")?;
                                }
                            }
                            json!(true)
                        }
                        "Get" => {
                            let key = args["key"].as_str().context("key")?;
                            match self.0 {
                                Values::Storage => storage
                                    .get_json(&format!("k/{key}"))?
                                    .unwrap_or(Value::Null),
                                Values::Files => match storage.fs()?.read_file(file_path(key)?) {
                                    Ok(bytes) => json!(String::from_utf8(bytes)?),
                                    Err(error) if error.errno == filesystem::Errno::ENOENT => {
                                        Value::Null
                                    }
                                    Err(error) => return Err(error.into()),
                                },
                                Values::Blobs => match context
                                    .blob(BLOB_BINDING)?
                                    .get(
                                        &context,
                                        &object_key(&context, key)?,
                                        blob::GetOptions::default(),
                                    )
                                    .await?
                                {
                                    blob::GetResult::Body(mut body) => {
                                        json!(String::from_utf8(body.bytes(&context).await?)?)
                                    }
                                    blob::GetResult::Missing => Value::Null,
                                    blob::GetResult::Unmet(_) => {
                                        anyhow::bail!("an unconditional Blob get was unmet")
                                    }
                                },
                            }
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
                            let at = cellule::asyncrt::wall_ms()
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
                                "now_ms": cellule::asyncrt::wall_ms(),
                                "next_due_ms": next_due,
                                "scheduled_ms": storage.get_json("alarm_at")?,
                                "alarm": alarm_state(storage.alarm_diagnostics()?),
                                "firings": storage.get_json("firings")?.unwrap_or_else(|| json!({})),
                            })
                        }
                        _ => anyhow::bail!("unknown cell method"),
                    };
                    Ok(Output::Rpc(cellule::engine_api::RpcData::Json(
                        reply.to_string(),
                    )))
                }
                _ => anyhow::bail!("cell RPC or alarm required"),
            }
        })
    }
}

/// One durable step echoes the instance's value and records its attempt, so
/// the oracle sees each instance's exact output and any re-executed step.
async fn echo_workflow(
    event: workflow::Event,
    steps: workflow::Step,
) -> Result<cellule_native::clone::StructuredValue> {
    let params = event.payload.to_json()?;
    let value = params["value"]
        .as_str()
        .context("workflow value")?
        .to_owned();
    ensure!(value.len() <= 256, "payload bounds");
    steps
        .run("echo", move |attempt| async move {
            cellule_native::clone::StructuredValue::from_json(
                json!({"value": value, "attempt": attempt.attempt}),
            )
        })
        .await
}

fn workflow_params(value: &str) -> Result<cellule_native::clone::StructuredValue> {
    cellule_native::clone::StructuredValue::from_json(json!({ "value": value }))
}

async fn workflow_status(context: &Context, id: &str) -> Result<Value> {
    let status = context
        .workflow(WORKFLOW_BINDING)?
        .get(context, id)
        .await?
        .status(context)
        .await?;
    Ok(json!({
        "state": status.state,
        "output": status.output.map(|output| output.to_json()).transpose()?,
        "error": status.error.map(|error| error.message_lossy()),
    }))
}

async fn cell_call(
    context: &Context,
    class: &str,
    ordinal: usize,
    method: &str,
    args: Value,
) -> Result<Value> {
    let reply = context
        .exported_namespace(class)?
        .get_by_name(&cell_name(ordinal))
        .rpc(
            context,
            method,
            cellule::engine_api::RpcData::Json(args.to_string()),
        )
        .await?;
    let cellule::engine_api::RpcData::Json(reply) = reply else {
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
            "workflow" => {
                let binding = context.workflow(WORKFLOW_BINDING)?;
                match operation.as_str() {
                    // Idempotent setup: an existing seed instance is skipped.
                    "seed" => {
                        binding.create_batch(&context, vec![workflow::CreateOptions {
                            id: Some(seed_instance(ordinal)),
                            params: Some(workflow_params(value)?),
                            ..Default::default()
                        }]).await?;
                        Ok(json!(true))
                    }
                    // A seed reads as its echoed value once it completes.
                    "read" => {
                        let status = workflow_status(&context, &seed_instance(ordinal)).await?;
                        Ok(if status["state"] == "complete" { status["output"]["value"].clone() } else { Value::Null })
                    }
                    "create" => {
                        let id = input["id"].as_str().context("workflow instance id")?;
                        binding.create(&context, workflow::CreateOptions {
                            id: Some(id.into()),
                            params: Some(workflow_params(value)?),
                            ..Default::default()
                        }).await?;
                        Ok(json!(true))
                    }
                    "status" => workflow_status(&context, input["id"].as_str().context("workflow instance id")?).await,
                    _ => anyhow::bail!("unknown workflow operation"),
                }
            },
            "fetch" => {
                let request = |method: &str, body: &str| Request {
                    url: format!("{FETCH_PREFIX}{key}"),
                    method: method.into(),
                    headers: vec![],
                    body: cellule::engine_api::RequestBody::Bytes(body.to_owned().into_bytes().into()),
                    entrypoint: None,
                };
                let cell = context.exported_namespace(FETCH_CLASS)?.get_by_name(&cell_name(ordinal));
                match operation.as_str() {
                    "write" => {
                        let response = cell.fetch(&context, request("PUT", value)).await?;
                        ensure!(response.status == 204, "cell fetch PUT returned {}", response.status);
                        Ok(json!(true))
                    }
                    "read" => {
                        let response = cell.fetch(&context, request("GET", "")).await?;
                        match response.status {
                            200 => Ok(json!(String::from_utf8(response.body)?)),
                            404 => Ok(Value::Null),
                            status => anyhow::bail!("cell fetch GET returned {status}"),
                        }
                    }
                    _ => anyhow::bail!("unknown fetch operation"),
                }
            },
            "cell" | "fs" | "blob" => {
                let class = class(&family);
                match operation.as_str() {
                    "write" => {
                        let reply = cell_call(&context, class, ordinal, "Put", json!({"key":key,"value":value})).await?;
                        ensure!(reply == json!(true), "cell Put was not acknowledged");
                        Ok(json!(true))
                    }
                    "read" => cell_call(&context, class, ordinal, "Get", json!({"key":key})).await,
                    // Only the Storage class owns a durable alarm.
                    "arm" if family == "cell" => {
                        let label = input["label"].as_str().context("label")?;
                        let after = input["after_ms"].as_i64().context("after_ms")?;
                        cell_call(&context, class, ordinal, "Arm", json!({"label":label,"after_ms":after})).await
                    }
                    "fired" if family == "cell" => cell_call(&context, class, ordinal, "Fired", Value::Null).await,
                    _ => anyhow::bail!("unknown cell operation"),
                }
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
            serde_json::to_vec(&json!({
                "outcome": outcome(&error),
                "command": ambiguous_command(&error),
                "error": format!("{error:#}"),
            }))?,
        ),
    };
    Ok(Output::Http(cellule::engine_api::HttpResponse {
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

/// The first ambiguous binding call's command identity and target, which the
/// load ledger keeps beside the unconfirmed write it may have committed.
fn ambiguous_command(error: &anyhow::Error) -> Value {
    error
        .chain()
        .filter_map(|cause| cause.downcast_ref::<CellBindingCallError>())
        .find(|call| call.ambiguous)
        .map_or(Value::Null, |call| {
            json!({
                "client": hex::encode(call.command.client.bytes()),
                "sequence": call.command.sequence(),
                "target": call.target.as_ref().map(|target| format!("{target:?}")),
            })
        })
}

pub fn application(raft: bool) -> Result<Arc<dyn Application>> {
    application_for(
        &family()?,
        entities()?,
        std::env::var("CELLULE_PERF_TOKEN")?,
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
    let owned = ordinary(family);
    // Every application-owned class except Storage, and Workflow, is measured
    // only on cell groups.
    ensure!(
        raft || family == "cell" || !(owned || family == "workflow"),
        "the {family} family runs only on Raft cell groups"
    );
    let values = match family {
        "fs" => Values::Files,
        "blob" => Values::Blobs,
        _ => Values::Storage,
    };
    let class_name = class(family);
    let declared = if raft && owned {
        Some(primitive_class(family)?)
    } else {
        None
    };
    let family_name = family;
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
    if family_name == "workflow" {
        // A compiled Workflow alone selects the shared-group primitives.
        registry = registry.raft_workflow(WORKFLOW_DEFINITION, [251; 32], |_, event, steps| {
            Box::pin(echo_workflow(event, steps))
        })?;
    } else if let Some(class) = declared {
        registry = registry.raft_cell(class, move |_, _| Ok(Arc::new(PrimitiveCell(values))))?;
    } else if raft {
        registry = registry.raft_cell(
            RaftClass::new("PrimitiveMarker", 1, [191; 32])?
                .initializer([203; 32], |_, _| Ok(()))?
                .json_cell_rpc("Unused", [192; 32])?,
            |_, _| Ok(Arc::new(Marker)),
        )?;
    } else if owned {
        registry = registry.cell(class_name, move |_, _| Ok(Arc::new(PrimitiveCell(values))))?;
    }
    registry.validate_configuration(&options)?;
    Ok(Arc::new(registry))
}

#[cfg(test)]
#[path = "primitive_app_tests.rs"]
mod tests;
