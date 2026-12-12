// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! JavaScript facets on a shared group: a parent cell opens a `Ledger` child
//! that opens a nested `audit` child, on native RF3 voters across a leader
//! move. See `docs/design/multi-raft/cell-groups/facets.md`.
#![cfg(any(feature = "embed", feature = "node"))]
#![recursion_limit = "256"]
#![allow(clippy::disallowed_methods)]

use anyhow::Result;
use cellar::sdk::consensus::{Durability, RaftImageStorage};
#[cfg(feature = "embed")]
use cellar_javascript::JavaScriptRuntime;
use cellar_javascript::{EventKind, JavaScriptApplication, Options, SharedCell, Source};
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

var CellarApp = {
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
    Ledger: class {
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
        .cell_events("Ledger", [EventKind::Fetch])
        .shared_cell(
            "Parent",
            SharedCell {
                schema_version: 1,
                schema_digest: [51; 32],
                initializer: String::new(),
            },
        )?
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
    std::fs::write(&entry, format!("{APP}\nexport default CellarApp;\n"))?;
    let mut node = cellar_javascript::NodeOptions::new(entry);
    if let Some(executable) = std::env::var_os("CELLAR_TEST_NODE_EXECUTABLE") {
        node.executable = executable.into();
    }
    cellar_javascript::NodeRuntime::run(options(), node, registrations(Source::module())?, |app| {
        exercise(app, RaftImageStorage::Materialized, Durability::Quorum)
    })
}
