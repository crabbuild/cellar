// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One small application over every data primitive, for the paired comparison
//! with Cello. `cello/primitives/index.js` serves the same routes with the
//! same tables, statements and transactions.

use anyhow::{bail, ensure, Context as _, Result};
use cellule::engine_api::{Compat, QueueBinding, WorkerConfigOptions, WorkflowBinding};
use cellule::fleet::LoadedDeployment;
use cellule::generation::DeploymentGraph;
use cellule::protocol::QueueConsumerConfig;
use cellule::sdk::http::{Response, Url};
use cellule::sdk::primitives::clone::StructuredValue;
use cellule::sdk::{
    blob, kv, queue, workflow, Cell, Context, HandlerFuture, Invocation, Output, Registry, Request,
};
use serde_json::{json, Value};
use std::sync::Arc;

const SCRIPT: &str = "perf-cells";
/// KV namespaces and shared databases. Each is one cell.
const SERVICES: usize = 24;
const QUEUES: usize = 6;

/// The classes this application owns, with the binding that reaches each one.
const CLASSES: [(&str, &str); 5] = [
    ("ENTITIES", "Entity"),
    ("SHELVES", "Shelf"),
    ("LEDGERS", "Ledger"),
    ("TIMERS", "Timer"),
    ("TALLIES", "Tally"),
];

const LEDGER: &str = "CREATE TABLE IF NOT EXISTS orders(id TEXT PRIMARY KEY, account TEXT NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL); \
    CREATE INDEX IF NOT EXISTS orders_account ON orders(account); \
    CREATE TABLE IF NOT EXISTS accounts(account TEXT PRIMARY KEY, orders INTEGER NOT NULL, total INTEGER NOT NULL)";
const ORDER: &str = "INSERT INTO orders VALUES(?,?,?,?)";
const ACCOUNT: &str = "INSERT INTO accounts VALUES(?,1,?) ON CONFLICT(account) DO UPDATE SET orders=orders+1,total=total+excluded.total RETURNING orders,total";
const FIND_ORDER: &str = "SELECT o.account,o.amount,o.note,a.orders,a.total FROM orders o JOIN accounts a ON a.account=o.account WHERE o.id=?";
const ITEMS: &str = "CREATE TABLE IF NOT EXISTS items(id TEXT PRIMARY KEY, value TEXT NOT NULL)";
const PUT_ITEM: &str =
    "INSERT INTO items VALUES(?,?) ON CONFLICT(id) DO UPDATE SET value=excluded.value";
const GET_ITEM: &str = "SELECT value FROM items WHERE id=?";

/// `retry_after` is for runs that break servers: a batch that fails comes back
/// after that many seconds, up to 100 times. With 0 it is gone after four tries
/// in a row, as in the comparison with Cello.
pub fn graph(retry_after: u32) -> DeploymentGraph {
    let named = |prefix: &str, count: usize| -> Vec<(String, String)> {
        (0..count)
            .map(|index| {
                (
                    format!("{prefix}{index}"),
                    format!("perf-{}-{index}", prefix.to_lowercase()),
                )
            })
            .collect()
    };
    let queues = named("Q", QUEUES);
    let mut classes: Vec<String> = CLASSES.iter().map(|(_, class)| (*class).into()).collect();
    classes.extend([
        cellule::deploy::KV_CLASS.into(),
        cellule::deploy::SQL_CLASS.into(),
        cellule::deploy::QUEUE_CLASS.into(),
        cellule::deploy::workflow_class(SCRIPT),
    ]);
    DeploymentGraph::single(LoadedDeployment {
        event_streams: Vec::new(),
        native: None,
        options: WorkerConfigOptions {
            stream_bindings: Vec::new(),
            src: String::new(),
            script_name: SCRIPT.into(),
            do_classes: classes,
            bindings: CLASSES
                .iter()
                .map(|(binding, class)| ((*binding).into(), (*class).into()))
                .collect(),
            blob_bindings: vec![("BLOBS".into(), "perf-objects".into())],
            sql_bindings: named("DB", SERVICES),
            kv_bindings: named("KV", SERVICES),
            queue_consumers: queues
                .iter()
                .map(|(_, queue)| QueueConsumerConfig {
                    queue: queue.clone(),
                    max_batch_size: 10,
                    max_batch_timeout: 0,
                    max_retries: if retry_after == 0 { 3 } else { 100 },
                    dead_letter_queue: None,
                    max_concurrency: Some(2),
                    retry_delay: (retry_after > 0).then_some(retry_after),
                })
                .collect(),
            queue_bindings: queues
                .into_iter()
                .map(|(environment, queue)| QueueBinding {
                    environment,
                    queue,
                    delivery_delay: 0,
                })
                .collect(),
            workflow_bindings: vec![WorkflowBinding {
                environment: "FLOWS".into(),
                workflow: "perf-flow".into(),
                class: "Flow".into(),
                settings: Default::default(),
            }],
            vars: Vec::new(),
            node: String::new(),
            modules: Vec::new(),
            compat: Compat::default(),
        },
        script_name: SCRIPT.into(),
        version: "v1".into(),
        prefix: "perf-cells/v1".into(),
        asset_binding: None,
        loader_bindings: Vec::new(),
        assets: None,
        services: Vec::new(),
        crons: Vec::new(),
        cron_revision: None,
        containers: Vec::new(),
        fence_image: None,
        container_images: Vec::new(),
    })
}

/// The `/{family}/{name}/{key}` parts of a request path.
struct Route {
    family: String,
    name: String,
    key: String,
}

fn route(request: &Request) -> Result<Route> {
    let path = Url::new(&request.url, None)?.pathname();
    let mut parts = path.trim_start_matches('/').splitn(3, '/');
    let mut part = || parts.next().unwrap_or_default().to_owned();
    let route = Route {
        family: part(),
        name: part(),
        key: part(),
    };
    ensure!(!route.name.is_empty(), "expected /FAMILY/NAME");
    Ok(route)
}

async fn text(context: &Context, request: Request) -> Result<String> {
    request.into_body_reader(context)?.text(context).await
}

fn reply(context: &Context, value: &Value) -> Result<Output> {
    Ok(Output::Http(
        Response::from_json(value)?.into_http(context)?,
    ))
}

/// One order as its request carries it.
fn order(body: &str) -> Result<(Value, Value, Value)> {
    let mut order: Value = serde_json::from_str(body)?;
    Ok((
        order["account"].take(),
        order["amount"].take(),
        order["note"].take(),
    ))
}

/// Values by key in the cell's own storage.
struct Shelf;

impl Cell for Shelf {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                bail!("shelves accept HTTP requests");
            };
            let storage = context.storage()?;
            let Route { key, .. } = route(&request)?;
            if request.method == "POST" {
                let value = text(&context, request).await?;
                storage.put_json(&key, &json!(value))?;
                return reply(&context, &json!({"ok": true}));
            }
            reply(&context, &json!({"value": storage.get_json(&key)?}))
        })
    }
}

/// Orders and account totals that change in one transaction.
struct Ledger;

impl Cell for Ledger {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                bail!("ledgers accept HTTP requests");
            };
            let storage = context.storage()?;
            let Route { key, .. } = route(&request)?;
            if request.method == "POST" {
                let (account, amount, note) = order(&text(&context, request).await?)?;
                let (_, rows, _) = storage.transaction_sync(|tx| {
                    let tx = tx.storage();
                    tx.sql(ORDER, &[json!(key), account.clone(), amount.clone(), note])?;
                    tx.sql(ACCOUNT, &[account, amount])
                })?;
                let row = rows.first().context("account row")?;
                return reply(&context, &json!({"orders": row[0], "total": row[1]}));
            }
            let (_, rows, _) = storage.sql(FIND_ORDER, &[json!(key)])?;
            let row = rows.first().context("order row")?;
            reply(
                &context,
                &json!({"account": row[0], "amount": row[1], "note": row[2], "orders": row[3], "total": row[4]}),
            )
        })
    }
}

/// A chain of alarms: each firing records itself and arms the next one.
struct Timer;

impl Cell for Timer {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let storage = context.storage()?;
            match event {
                Invocation::Alarm { .. } => {
                    storage.transaction_sync(|tx| {
                        let state = tx.get_json("state")?.context("armed timer")?;
                        let fired = state["fired"].as_u64().context("fired")? + 1;
                        let left = state["left"].as_u64().context("left")?.saturating_sub(1);
                        tx.put_json("state", &json!({"fired": fired, "left": left}))?;
                        if left > 0 {
                            tx.set_alarm(cellule::asyncrt::wall_ms())?;
                        }
                        Ok(())
                    })?;
                    Ok(Output::Done)
                }
                Invocation::Fetch(request) if request.method == "POST" => {
                    let count: u64 = text(&context, request).await?.parse()?;
                    let state = storage.transaction_sync(|tx| {
                        let state = tx.get_json("state")?.unwrap_or(json!({"fired": 0}));
                        let state = json!({"fired": state["fired"], "left": count});
                        tx.put_json("state", &state)?;
                        tx.set_alarm(cellule::asyncrt::wall_ms())?;
                        Ok(state)
                    })?;
                    reply(&context, &state)
                }
                Invocation::Fetch(_) => {
                    let state = storage.get_json("state")?;
                    reply(&context, &state.unwrap_or(json!({"fired": 0, "left": 0})))
                }
                _ => bail!("timers accept HTTP requests and alarms"),
            }
        })
    }
}

/// The queue consumer's effect: each message counts once.
struct Tally;

impl Cell for Tally {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                bail!("tallies accept HTTP requests");
            };
            let storage = context.storage()?;
            if request.method == "POST" {
                let ids: Vec<Value> = serde_json::from_str(&text(&context, request).await?)?;
                storage.transaction_sync(|tx| {
                    for id in ids {
                        tx.storage()
                            .sql("INSERT OR IGNORE INTO seen VALUES(?)", &[id])?;
                    }
                    Ok(())
                })?;
                return reply(&context, &json!({"ok": true}));
            }
            let (_, rows, _) = storage.sql("SELECT count(*) FROM seen", &[])?;
            reply(&context, &json!({"seen": rows[0][0]}))
        })
    }
}

/// Two durable steps. The second one uses the result of the first.
async fn flow(event: workflow::Event, step: workflow::Step) -> Result<StructuredValue> {
    let value = event.payload.to_json()?["value"].clone();
    let first = step
        .run("reserve", move |_| async move {
            StructuredValue::from_json(json!({"value": value, "reserved": true}))
        })
        .await?
        .to_json()?;
    step.run("confirm", move |_| async move {
        StructuredValue::from_json(json!({"value": first["value"], "confirmed": true}))
    })
    .await
}

async fn consume(context: Context, batch: queue::QueueBatch) -> Result<Output> {
    queue::dispatch(batch, move |event| async move {
        let ids = event
            .messages()
            .iter()
            .map(|message| match &message.body {
                queue::Body::Text(text) => Ok(text.split(' ').next().unwrap_or_default().into()),
                _ => bail!("expected a text message"),
            })
            .collect::<Result<Vec<String>>>()?;
        let request = Request {
            url: "https://tally/tallies/seen".into(),
            method: "POST".into(),
            headers: Vec::new(),
            body: serde_json::to_vec(&ids)?.into(),
            entrypoint: None,
        };
        let tally = context
            .namespace("TALLIES")?
            .get_by_name(event.queue())
            .fetch(&context, request)
            .await?;
        ensure!(tally.status == 200, "tally refused a batch");
        event.ack_all()
    })
    .await
}

/// Serve the stateless routes: shared services, and forwarding to a cell.
async fn fetch(context: Context, request: Request) -> Result<Output> {
    let Route { family, name, key } = route(&request)?;
    let write = request.method == "POST";
    if let Some((binding, _)) = CLASSES
        .iter()
        .find(|(binding, _)| binding.eq_ignore_ascii_case(&family))
    {
        let cell = context.namespace(binding)?.get_by_name(&name);
        return Ok(Output::Http(cell.fetch(&context, request).await?));
    }
    let value = match (family.as_str(), write) {
        ("kv", true) => {
            let value = text(&context, request).await?;
            context
                .kv(&name)?
                .put_text(&context, &key, &value, kv::PutOptions::default())
                .await?;
            json!({"ok": true})
        }
        ("kv", false) => match context
            .kv(&name)?
            .get(&context, &key, kv::ReadType::Text)
            .await?
        {
            Some(kv::ReadValue::Text(value)) => json!({"value": value}),
            Some(_) => bail!("expected a text value"),
            None => json!({"value": null}),
        },
        ("setup", true) => {
            let database = context.sql(&name)?;
            database
                .exec(&context, format!("{ITEMS}; {LEDGER}"))
                .await?;
            json!({"ok": true})
        }
        ("sql", true) => {
            let value = text(&context, request).await?;
            let result = context
                .sql(&name)?
                .prepare(PUT_ITEM)
                .bind_json([json!(key), json!(value)])?
                .run(&context)
                .await?;
            json!({"changes": result.meta.changes})
        }
        ("sql", false) => {
            let statement = context
                .sql(&name)?
                .prepare(GET_ITEM)
                .bind_json([json!(key)])?;
            json!({"value": statement.first(&context, Some("value")).await?})
        }
        ("orders", true) => {
            let (account, amount, note) = order(&text(&context, request).await?)?;
            let database = context.sql(&name)?;
            let results = database
                .batch(
                    &context,
                    &[
                        database.prepare(ORDER).bind_json([
                            json!(key),
                            account.clone(),
                            amount.clone(),
                            note,
                        ])?,
                        database.prepare(ACCOUNT).bind_json([account, amount])?,
                    ],
                )
                .await?;
            let row = results.get(1).and_then(|result| result.results.first());
            let row = row.context("account row")?;
            json!({"orders": row["orders"], "total": row["total"]})
        }
        ("orders", false) => {
            let statement = context
                .sql(&name)?
                .prepare(FIND_ORDER)
                .bind_json([json!(key)])?;
            statement
                .first(&context, None)
                .await?
                .context("order row")?
        }
        ("queues", true) => {
            let body = text(&context, request).await?;
            context
                .queue(&name)?
                .send(&context, queue::Body::Text(body), Default::default())
                .await?;
            json!({"ok": true})
        }
        ("flows", true) => {
            let value = text(&context, request).await?;
            let options = workflow::CreateOptions {
                id: Some(name),
                params: Some(StructuredValue::from_json(json!({"value": value}))?),
                ..Default::default()
            };
            let instance = context.workflow("FLOWS")?.create(&context, options).await?;
            json!({"id": instance.id()})
        }
        ("flows", false) => {
            let instance = context.workflow("FLOWS")?.get(&context, &name).await?;
            let status = instance.status(&context).await?;
            json!({
                "status": status.state,
                "output": status.output.map(|output| output.to_json()).transpose()?,
            })
        }
        ("blobs", true) => {
            let value = text(&context, request).await?;
            context
                .blob("BLOBS")?
                .put(&context, &name, value, blob::WriteOptions::default())
                .await?
                .context("the object was not written")?;
            json!({"ok": true})
        }
        ("blobs", false) => match context
            .blob("BLOBS")?
            .get(&context, &name, blob::GetOptions::default())
            .await?
        {
            blob::GetResult::Body(mut body) => {
                json!({"value": String::from_utf8(body.bytes(&context).await?)?})
            }
            _ => json!({"value": null}),
        },
        _ => bail!("unknown route"),
    };
    reply(&context, &value)
}

/// Serve every route. The caller supplies the counter cell that both perf
/// applications share.
pub fn registry(entity: impl Fn() -> Arc<dyn Cell> + Send + Sync + 'static) -> Result<Registry> {
    let table = |storage: cellule::sdk::Storage, schema: &str| -> Result<()> {
        storage.sql(schema, &[])?;
        Ok(())
    };
    Registry::new(|context, event| {
        Box::pin(async move {
            match event {
                Invocation::Fetch(request) => fetch(context, request).await,
                Invocation::Queue(batch) => consume(context, batch).await,
                _ => bail!("expected HTTP or a queue batch"),
            }
        })
    })
    .cell("Entity", move |_, _| Ok(entity()))?
    .cell("Shelf", |_, _| Ok(Arc::new(Shelf)))?
    .cell("Ledger", move |context, _| {
        table(context.storage()?, LEDGER)?;
        Ok(Arc::new(Ledger))
    })?
    .cell("Timer", |_, _| Ok(Arc::new(Timer)))?
    .cell("Tally", move |context, _| {
        table(
            context.storage()?,
            "CREATE TABLE IF NOT EXISTS seen(id TEXT PRIMARY KEY)",
        )?;
        Ok(Arc::new(Tally))
    })?
    .workflow("Flow", |_, event, step| Box::pin(flow(event, step)))
}
