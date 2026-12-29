// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Durable entity write workload for the RustFS performance harness.
//! `CELLULE_PERF_PRIMITIVES=true` adds the routes of `cell_primitives.rs`, and
//! `CELLULE_PERF_QUEUE_RETRY_S` lets its queues outlast a server that breaks.
#![recursion_limit = "256"]

use anyhow::{bail, Result};
use cellule::sdk::http::{Response, Url};
use cellule::sdk::{Application, Cell, Context, HandlerFuture, Invocation, Output, Registry};
use sha2::{Digest, Sha256};
use std::sync::Arc;

mod cell_primitives;
mod deployment;
mod embedded;
mod object_clients;
#[path = "cello/services.rs"]
mod services;

#[global_allocator]
static ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

struct Entity {
    node: Arc<str>,
}

impl Cell for Entity {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                bail!("performance cells accept HTTP requests");
            };
            let storage = context.storage()?;
            let primitive = request
                .headers
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case("x-cellule-primitive"))
                .map(|(_, value)| value.as_str());
            let sql = match primitive {
                None => false,
                Some("sql") => true,
                Some("sql-init") if request.method == "POST" => {
                    storage.sql(
                        "CREATE TABLE counter(id INTEGER PRIMARY KEY, writes INTEGER NOT NULL, payload TEXT NOT NULL)",
                        &[],
                    )?;
                    true
                }
                _ => bail!("invalid performance primitive"),
            };
            let verify_payload = request.method == "GET"
                && request.headers.iter().any(|(key, value)| {
                    key.eq_ignore_ascii_case("x-cellule-verify-payload") && value == "sha256"
                });
            let state = match request.method.as_str() {
                "POST" | "GET" if sql => {
                    let (_, rows, _) = if request.method == "POST" {
                        let body = request.into_body_reader(&context)?.bytes(&context).await?;
                        storage.sql(
                            "INSERT INTO counter VALUES(1,1,?) ON CONFLICT(id) DO UPDATE SET writes=writes+1,payload=excluded.payload RETURNING writes,payload",
                            &[String::from_utf8(body)?.into()],
                        )?
                    } else {
                        storage.sql("SELECT writes,payload FROM counter WHERE id=1", &[])?
                    };
                    let [row] = rows.as_slice() else {
                        bail!("expected one counter row");
                    };
                    let [writes, payload] = row.as_slice() else {
                        bail!("expected writes and payload");
                    };
                    serde_json::json!({"writes": writes, "payload": payload})
                }
                "POST" => {
                    let body = request.into_body_reader(&context)?.bytes(&context).await?;
                    let payload = String::from_utf8(body)?;
                    storage.transaction_sync(|transaction| {
                        let previous = transaction.get_json("state")?;
                        let writes = previous
                            .as_ref()
                            .and_then(|v| v["writes"].as_u64())
                            .unwrap_or(0);
                        let writes = writes
                            .checked_add(1)
                            .ok_or_else(|| anyhow::anyhow!("overflow"))?;
                        let state = serde_json::json!({"writes": writes, "payload": payload});
                        transaction.put_json("state", &state)?;
                        Ok(state)
                    })?
                }
                "GET" => storage
                    .get_json("state")?
                    .unwrap_or(serde_json::json!({"writes": 0, "payload": ""})),
                _ => bail!("expected GET or POST"),
            };
            let payload = state["payload"].as_str().unwrap_or("");
            let mut result = serde_json::json!({
                "writes": state["writes"],
                "payload_bytes": payload.len(),
                "node": self.node.as_ref(),
            });
            if sql {
                result["primitive"] = "sql".into();
            }
            if verify_payload {
                // Recompute from the actual stored payload only for recovery audits.
                result["payload_sha256"] =
                    format!("{:x}", Sha256::digest(payload.as_bytes())).into();
            }
            let mut response = Response::from_json(&result)?.into_http(&context)?;
            response
                .headers
                .push(("x-cellule-owner".into(), self.node.to_string()));
            Ok(Output::Http(response))
        })
    }
}

fn application(node: Arc<str>) -> Result<Arc<dyn Application>> {
    let registry = Registry::new(|context, event| {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                bail!("expected HTTP");
            };
            let url = Url::new(&request.url, None)?;
            let name = url
                .pathname()
                .strip_prefix("/cells/")
                .filter(|name| !name.is_empty())
                .ok_or_else(|| anyhow::anyhow!("expected /cells/NAME"))?
                .to_owned();
            let entity = context.namespace("ENTITIES")?.get_by_name(&name);
            Ok(Output::Http(entity.fetch(&context, request).await?))
        })
    })
    .cell("Entity", move |_, _| {
        Ok(Arc::new(Entity { node: node.clone() }))
    })?;
    Ok(Arc::new(registry))
}

fn primitives(node: Arc<str>) -> Result<Arc<dyn Application>> {
    let registry = cell_primitives::registry(move || {
        Arc::new(Entity { node: node.clone() }) as Arc<dyn Cell>
    })?;
    Ok(Arc::new(registry))
}

fn main() -> Result<()> {
    let services_enabled = embedded::setting("CELLULE_PERF_SERVICES", false)?;
    let primitives_enabled = embedded::setting("CELLULE_PERF_PRIMITIVES", false)?;
    if services_enabled && primitives_enabled {
        bail!("choose either CELLULE_PERF_SERVICES or CELLULE_PERF_PRIMITIVES");
    }
    if services_enabled {
        return embedded::run(services::graph(), services::application);
    }
    if primitives_enabled {
        let retry_after = embedded::setting("CELLULE_PERF_QUEUE_RETRY_S", 0)?;
        return embedded::run(cell_primitives::graph(retry_after), primitives);
    }
    embedded::run(deployment::graph(), application)
}

#[cfg(test)]
#[path = "cells_tests.rs"]
mod tests;
