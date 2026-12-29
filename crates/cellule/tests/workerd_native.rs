// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

#![allow(clippy::disallowed_methods)]
use anyhow::{ensure, Result};
use cellule::engine_api::HttpResponse;
use cellule::sdk::*;
use serde_json::json;
use std::sync::Arc;

#[path = "../../cellule-javascript/tests/support/native.rs"]
mod native;
#[path = "support/workerd.rs"]
mod workerd;

struct Counter;

impl Cell for Counter {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            let storage = context.storage()?;
            let result = match request.url.rsplit('/').next() {
                Some("kv-roundtrip") => {
                    let read = || -> Result<_> {
                        Ok(storage.get_json("probe")?.unwrap_or(json!("missing")))
                    };
                    let before = read()?;
                    storage.put_json(
                        "probe",
                        &json!({"version": 1, "values": [false, null, "雪"]}),
                    )?;
                    let saved = read()?;
                    storage.put_json("probe", &json!(0))?;
                    let replaced = read()?;
                    storage.delete("probe")?;
                    json!([before, saved, replaced, read()?])
                }
                Some("sql-order") => {
                    storage.sql(
                        "CREATE TABLE items (id INTEGER PRIMARY KEY, value TEXT)",
                        &[],
                    )?;
                    for row in [[json!(2), json!(null)], [json!(1), json!("a'b")]] {
                        storage.sql("INSERT INTO items VALUES (?, ?)", &row)?;
                    }
                    json!(
                        storage
                            .sql("SELECT id, value FROM items ORDER BY id", &[])?
                            .1
                    )
                }
                Some("transaction-nesting") => {
                    storage.put_json("state", &json!(1))?;
                    let (before, after) = storage.transaction_sync(|outer| {
                        outer.put_json("state", &json!(2))?;
                        storage.transaction_sync(|inner| inner.put_json("state", &json!(3)))?;
                        let before = outer.get_json("state")?;
                        let failed: Result<()> = storage.transaction_sync(|inner| {
                            inner.put_json("state", &json!(4))?;
                            anyhow::bail!("rollback")
                        });
                        ensure!(failed.is_err_and(|error| error.to_string() == "rollback"));
                        let after = outer.get_json("state")?;
                        outer.put_json("state", &json!(5))?;
                        Ok((before, after))
                    })?;
                    json!([before, after, storage.get_json("state")?])
                }
                _ => anyhow::bail!("unknown scenario"),
            };
            Ok(Output::Http(HttpResponse {
                status: 200,
                body: serde_json::to_vec(&result)?,
                headers: Vec::new(),
                stream: None,
                websocket: None,
                write_position: None,
                observed_position: None,
            }))
        })
    }
}

#[test]
fn native_matches_workerd() -> Result<()> {
    let app = Registry::new(|context, event| {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            let name = request.url.rsplit('/').next().unwrap_or_default();
            let cell = context.namespace("COUNTERS")?.get_by_name(name);
            Ok(Output::Http(cell.fetch(&context, request).await?))
        })
    })
    .cell("Counter", |_, _| Ok(Arc::new(Counter)))?;
    workerd::check(Arc::new(app), "rust", |_| {})
}
