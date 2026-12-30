// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! JavaScript facets on a shared group: a parent cell opens a `Ledger` child
//! that opens a nested `audit` child, on native RF3 voters across a leader
//! move. See `docs/design/multi-raft/primitives.md`.
#![cfg(any(feature = "embed", feature = "node"))]
#![recursion_limit = "256"]
#![allow(clippy::disallowed_methods)]

use anyhow::Result;
use cellule::sdk::consensus::{Durability, RaftImageStorage};
#[cfg(feature = "embed")]
use cellule_javascript::JavaScriptRuntime;
use cellule_javascript::{EventKind, JavaScriptApplication, Options, SharedCell, Source};
use std::{sync::Arc, time::Duration};

#[path = "support/native.rs"]
mod native;
#[path = "support/shared_cluster.rs"]
mod shared_cluster;
#[path = "support/shared_facets.rs"]
mod shared_facets;

const APP: &str = r#"
const LEDGER = {class: "Ledger", id: "account"};

function reply(ctx, value) {
  return {
    status: 200,
    headers: [["content-type", "application/json"]],
    body: ctx._encode(JSON.stringify(value)),
  };
}

function path(url) {
  return url.replace(/^https?:\/\/[^/]+/, "");
}

async function call(facet, method, route) {
  const response = await facet.fetch({
    url: "http://facet" + route,
    method,
    headers: [],
    body: "",
  });
  if (response.status !== 200) throw new Error("facet status " + response.status);
  return response.json();
}

async function counter(ctx, key) {
  const snapshot = await ctx.storage.read(key);
  const value = (snapshot.present ? snapshot.value : 0) + 1;
  await ctx.storage.apply({checks: {[key]: snapshot}, puts: {[key]: value}});
  return value;
}

async function read(ctx, key) {
  const snapshot = await ctx.storage.read(key);
  return snapshot.present ? snapshot.value : 0;
}

var CelluleApp = {
  fetch: async function (request, ctx) {
    const response = await ctx.cell("PARENTS", "alice").fetch({
      url: "http://parent" + path(request.url),
      method: request.method,
      headers: [],
      body: "",
    });
    return {
      status: response.status,
      headers: response.headers,
      body: ctx._encode(response.body),
    };
  },
  cells: {
    Parent: class {
      async fetch(request, ctx) {
        const route = request.method + " " + path(request.url);
        const ledger = () => ctx.facets.get("ledger", LEDGER);
        if (route === "POST /dynamic") {
          const [first, next] = approvedClasses.map(source => ({class:"DynamicFacet", props:{source}}));
          const bad = {class:"DynamicFacet", props:{source:"class {}"}};
          const old = ctx.facets.get("plugin", first);
          const initial = await old.rpc("add", 6);
          if (await call(old, "GET", "/read") !== initial) throw new Error("dynamic fetch failed");
          let denied, stale;
          try { await ctx.facets.upgrade("plugin", first, bad); }
          catch (e) { denied = e.code; }
          await ctx.facets.upgrade("plugin", first, next);
          try { await old.rpc("add", 1); } catch (e) { stale = e.code; }
          const value = await ctx.facets.get("plugin", next).rpc("add", 2);
          return reply(ctx, {initial, value, denied, stale});
        }
        if (route === "GET /dynamic") {
          const current = ctx.facets.get("plugin", {class:"DynamicFacet", props:{source:approvedClasses[1]}});
          return reply(ctx, await current.rpc("inspect"));
        }
        const upgraded = () => ctx.facets.get("versioned", {class: "Replacement"});
        if (route === "POST /upgrade") {
          const old = ctx.facets.get("versioned", {class: "Ledger"});
          const first = await old.rpc("seed", 37);
          const before = {class: "Ledger"}, after = {class: "Replacement"};
          await ctx.facets.upgrade("versioned", before, after);
          let stale, mismatch;
          try { await old.rpc("seed", 99); } catch (e) { stale = e.code; }
          try { await ctx.facets.upgrade("versioned", before, after); }
          catch (e) { mismatch = e.code; }
          const {value} = await upgraded().rpc("inspect");
          await ctx.facets.abort("versioned");
          return reply(ctx, {first, value, stale, mismatch});
        }
        if (route === "GET /upgraded") return reply(ctx, await upgraded().rpc("inspect"));
        if (route === "POST /deposit") {
          const deposits = await counter(ctx, "deposits");
          const {balance, notes} = await call(ledger(), "POST", "/add");
          return reply(ctx, {deposits, balance, notes});
        }
        if (route === "POST /fail") {
          let code = null;
          try {
            await call(ledger(), "POST", "/fail");
          } catch (error) {
            code = error.code ?? "thrown";
          }
          // The failed child wrote before throwing; its writes rolled back.
          await ctx.facets.abort("ledger", "after failure");
          const {balance} = await call(ledger(), "GET", "/balance");
          return reply(ctx, {code, balance});
        }
        if (route === "POST /abort") {
          const old = ledger();
          await call(old, "GET", "/balance");
          await ctx.facets.abort("ledger", "retired");
          let stale = null;
          try {
            await call(old, "GET", "/balance");
          } catch (error) {
            stale = error.code;
          }
          const {balance} = await call(ledger(), "GET", "/balance");
          return reply(ctx, {stale, balance});
        }
        if (route === "POST /delete") {
          const scratch = () =>
            ctx.facets.get("scratch", () => ({class: "Ledger", id: "scratch"}));
          const before = (await call(scratch(), "POST", "/add")).balance;
          await ctx.facets.delete("scratch");
          const after = (await call(scratch(), "GET", "/balance")).balance;
          await ctx.facets.delete("scratch");
          return reply(ctx, {before, after});
        }
        if (route === "POST /unknown") {
          try {
            await call(ctx.facets.get("unknown", {class: "Undeclared"}), "GET", "/");
          } catch (error) {
            return reply(ctx, {code: error.code, outcome: error.outcome});
          }
          throw new Error("an undeclared facet class opened");
        }
        const {balance, notes} = await call(ledger(), "GET", "/balance");
        return reply(ctx, {deposits: await read(ctx, "deposits"), balance, notes});
      }
    },
    Replacement: class {
      async facet_rpc({method}, ctx) {
        if (method !== "inspect") throw new Error("unknown method");
        return {value: (await read(ctx, "value")) + 1, alarms: await read(ctx, "alarms")};
      }
      async alarm(_, ctx) { await counter(ctx, "alarms"); }
    },
    Ledger: class {
      async facet_rpc({method, args}, ctx) {
        if (method !== "seed") throw new Error("unknown method");
        await ctx.storage.apply({puts: {value: args[0]}, alarm_at_ms: (await ctx.now()) + 2000});
        return await read(ctx, "value");
      }
      async alarm(_, ctx) { await ctx.storage.apply({puts: {alarms: 99}}); }
      async fetch(request, ctx) {
        const route = request.method + " " + path(request.url);
        const audit = () => ctx.facets.get("audit", {class: "Ledger", id: "audit"});
        if (route === "POST /add") {
          const balance = await counter(ctx, "balance");
          const {notes} = await call(audit(), "POST", "/note");
          return reply(ctx, {balance, notes});
        }
        if (route === "POST /note") return reply(ctx, {notes: await counter(ctx, "notes")});
        if (route === "GET /notes") return reply(ctx, {notes: await read(ctx, "notes")});
        if (route === "POST /fail") {
          await ctx.storage.apply({puts: {balance: 1000}});
          throw new Error("facet rollback probe");
        }
        const {notes} = await call(audit(), "GET", "/notes");
        return reply(ctx, {balance: await read(ctx, "balance"), notes});
      }
    },
  },
};
"#;

fn registrations(source: Source) -> Result<Source> {
    source
        .events([EventKind::Fetch])
        .cell_events("Parent", [EventKind::Fetch])
        .cell_events(
            "Ledger",
            [EventKind::Fetch, EventKind::FacetRpc, EventKind::Alarm],
        )
        .cell_events("Replacement", [EventKind::FacetRpc, EventKind::Alarm])
        .shared_cell(
            "Parent",
            SharedCell {
                schema_version: 1,
                schema_digest: [51; 32],
                initializer: String::new(),
            },
        )?
        .shared_facet("Parent", "Replacement", [83; 32])?
        .shared_facet("Parent", "Ledger", [52; 32])
}

fn options() -> Options {
    // Three nodes share one runtime; see shared_cells.rs for the budget.
    Options {
        turn_timeout: Duration::from_secs(2),
        ..Options::default()
    }
}

fn exercise(
    app: Arc<JavaScriptApplication>,
    image: RaftImageStorage,
    minimum: Durability,
) -> Result<()> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()?
        .block_on(async move {
            let deployment = shared_facets::deployment(image, minimum);
            let cluster = shared_cluster::start(app, deployment).await?;
            let exercised = shared_facets::exercise(&cluster).await;
            let closed = cluster.close().await;
            exercised.and(closed)
        })
}

#[cfg(feature = "embed")]
fn embedded(image: RaftImageStorage, minimum: Durability) -> Result<()> {
    let source = registrations(Source::new(APP, "shared-facets.js"))?;
    JavaScriptRuntime::run(options(), source, |app| exercise(app, image, minimum))
}

#[cfg(feature = "embed")]
#[test]
fn javascript_facets_materialized_quorum() -> Result<()> {
    embedded(RaftImageStorage::Materialized, Durability::Quorum)
}

#[cfg(feature = "embed")]
#[test]
fn javascript_facets_extents_s3() -> Result<()> {
    embedded(RaftImageStorage::Extents, Durability::S3)
}

#[cfg(feature = "node")]
#[test]
fn node_facets_materialized_quorum() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let entry = directory.path().join("shared-facets.mjs");
    std::fs::write(&entry, format!("{APP}\nexport default CelluleApp;\n"))?;
    let mut node = cellule_javascript::NodeOptions::new(entry);
    if let Some(executable) = std::env::var_os("CELLULE_TEST_NODE_EXECUTABLE") {
        node.executable = executable.into();
    }
    cellule_javascript::NodeRuntime::run(options(), node, registrations(Source::module())?, |app| {
        exercise(app, RaftImageStorage::Materialized, Durability::Quorum)
    })
}

#[cfg(feature = "embed")]
#[test]
fn dynamic_facet_separates_heaps_and_preserves_data_after_upgrade_and_transfer() -> Result<()> {
    use sha2::{Digest, Sha256};
    let code = r#"class Plugin {
      async fetch(request, ctx) {
        if (globalThis.used) throw new Error("shared heap");
        const {value} = await ctx.storage.read("n");
        return {status:200, headers:[], body:ctx._encode(JSON.stringify(value))};
      }
      async alarm(event, ctx) {
        await ctx.storage.apply({puts:{deliveredBy:FACTOR}});
      }
      async facet_rpc({method, args}, ctx) {
        if (typeof CelluleApp.cells.Parent !== "undefined" || globalThis.used)
          throw new Error("unexpected class or shared heap");
        globalThis.used = true;
        let refused = false;
        try { await ctx.variable("parentOnly"); } catch (e) { refused = e.code === "UnsupportedCapability"; }
        if (!refused) throw new Error("ambient access");
        const old = await ctx.storage.read("n");
        if (method === "inspect") {
          const alarm = await ctx.storage.read("deliveredBy");
          return {value:old.value, deliveredBy:alarm.present ? alarm.value : 0};
        }
        if (method !== "add") throw new Error("unknown method");
        const value = (old.present ? old.value : 0) + args[0] * FACTOR;
        const batch = {puts:{n:value}};
        if (!old.present) batch.alarm_at_ms = (await ctx.now()) + 2000;
        await ctx.storage.apply(batch);
        return value;
      }
    }"#;
    let classes = [code.replace("FACTOR", "1"), code.replace("FACTOR", "2")];
    let app = format!(
        "const approvedClasses = {};\n{APP}",
        serde_json::to_string(&classes)?
    );
    let source = registrations(Source::new(app, "dynamic-parent.js"))?.dynamic_facet(
        "Parent",
        [91; 32],
        classes.iter().map(|s| Sha256::digest(s.as_bytes()).into()),
        [EventKind::Fetch, EventKind::FacetRpc, EventKind::Alarm],
    )?;
    JavaScriptRuntime::run(options(), source, |app| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(8)
            .enable_all()
            .build()?
            .block_on(async move {
                let deployment =
                    shared_facets::deployment(RaftImageStorage::Materialized, Durability::Quorum);
                let cluster = shared_cluster::start(app, deployment).await?;
                let exercised = exercise_dynamic(&cluster).await;
                let closed = cluster.close().await;
                exercised.and(closed)
            })
    })
}

#[cfg(feature = "embed")]
async fn exercise_dynamic(cluster: &shared_cluster::Cluster) -> Result<()> {
    use serde_json::json;
    cluster.leader().await?;
    let value = shared_facets::post(&cluster.urls[0], "/dynamic").await?;
    let expected = json!({
        "initial": 6, "value": 10,
        "denied": "UnsupportedCapability", "stale": "FacetAborted"
    });
    anyhow::ensure!(value == expected, "dynamic upgrade: {value}");
    cluster.move_leader().await?;
    let deadline = tokio::time::Instant::now() + shared_cluster::TIMEOUT;
    loop {
        let state = shared_facets::get(&cluster.urls[1], "/dynamic").await?;
        if state == json!({"value":10, "deliveredBy":2}) {
            return Ok(());
        }
        anyhow::ensure!(
            state == json!({"value":10, "deliveredBy":0}) && tokio::time::Instant::now() < deadline,
            "dynamic state or alarm lost: {state}"
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
}
