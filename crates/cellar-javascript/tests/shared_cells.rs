// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A JavaScript counter cell on a shared group: native RF3 in both image forms
//! and both durability minima, across a leader move. The state, the declarative
//! initializer, durable alarms and a typed refusal survive the move.
//! See `docs/design/multi-raft/cell-groups/language-adapters.md`, increment 1.
#![cfg(feature = "embed")]
#![allow(clippy::disallowed_methods)]

use anyhow::Result;
use cellar::sdk::consensus::{Durability, RaftImageStorage};
use cellar_javascript::{
    EventKind, JavaScriptApplication, JavaScriptRuntime, Options, SharedCell, Source,
};
use std::{sync::Arc, time::Duration};

#[path = "support/native.rs"]
mod native;
#[path = "support/shared_cluster.rs"]
mod shared_cluster;
#[path = "support/shared_counter.rs"]
mod shared_counter;

const APP: &str = r#"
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

var CellarApp = {
  // Every node's ingress forwards to the one named cell.
  fetch: async function (request, ctx) {
    const response = await ctx.cell("COUNTERS", "alice").fetch({
      url: "http://counter" + path(request.url),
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
    Counter: class {
      async fetch(request, ctx) {
        const route = request.method + " " + path(request.url);
        if (route === "POST /increment") {
          const snapshot = await ctx.storage.read("count");
          const count = (snapshot.present ? snapshot.value : 0) + 1;
          await ctx.storage.apply({checks: {count: snapshot}, puts: {count}});
          await ctx.storage.sync();
          return reply(ctx, {count});
        }
        if (route === "POST /alarm") {
          await ctx.storage.apply({alarm_at_ms: (await ctx.now()) + 100});
          return reply(ctx, {armed: true});
        }
        if (route === "POST /stream") {
          // A shared cell answers through its command receipt, so an early
          // response head refuses before any effect.
          try {
            await ctx._call("response.start", {status: 200, headers: [], body: ""});
            return reply(ctx, {code: null});
          } catch (error) {
            return reply(ctx, {code: error.code, outcome: error.outcome});
          }
        }
        const count = await ctx.storage.read("count");
        const alarms = await ctx.storage.read("alarms");
        // The declarative initializer created this table at enrollment.
        const visits = await ctx.storage.sql("SELECT count(*) AS n FROM visits", []);
        return reply(ctx, {
          count: count.present ? count.value : 0,
          alarms: alarms.present ? alarms.value : 0,
          initialized: visits.rows.length === 1,
        });
      }

      async alarm(event, ctx) {
        const snapshot = await ctx.storage.read("alarms");
        await ctx.storage.apply({
          checks: {alarms: snapshot},
          puts: {alarms: (snapshot.present ? snapshot.value : 0) + 1},
        });
      }
    },
  },
};
"#;

fn source() -> Result<Source> {
    Source::new(APP, "shared-counter.js")
        .events([EventKind::Fetch])
        .cell_events("Counter", [EventKind::Fetch, EventKind::Alarm])
        .shared_cell(
            "Counter",
            SharedCell {
                schema_version: 1,
                schema_digest: [41; 32],
                initializer: "CREATE TABLE visits(id INTEGER PRIMARY KEY);".into(),
            },
        )
}

fn qualify(image: RaftImageStorage, minimum: Durability) -> Result<()> {
    // Three nodes share one isolate. The default 100 ms turn budget reads a
    // host scheduling or paging stall as a runaway turn, so use the sibling
    // native tests' budget; it still stops a runaway turn.
    let options = Options {
        turn_timeout: Duration::from_secs(2),
        ..Options::default()
    };
    JavaScriptRuntime::run(options, source()?, |app| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(8)
            .enable_all()
            .build()?
            .block_on(async move {
                let application: Arc<JavaScriptApplication> = app;
                let deployment = shared_counter::deployment(image, minimum);
                let cluster = shared_cluster::start(application, deployment).await?;
                let exercised = shared_counter::exercise(&cluster).await;
                let closed = cluster.close().await;
                exercised.and(closed)
            })
    })
}

#[test]
fn javascript_counter_moves_leader_materialized_quorum() -> Result<()> {
    qualify(RaftImageStorage::Materialized, Durability::Quorum)
}

#[test]
fn javascript_counter_moves_leader_materialized_s3() -> Result<()> {
    qualify(RaftImageStorage::Materialized, Durability::S3)
}

#[test]
fn javascript_counter_moves_leader_extents_quorum() -> Result<()> {
    qualify(RaftImageStorage::Extents, Durability::Quorum)
}

#[test]
fn javascript_counter_moves_leader_extents_s3() -> Result<()> {
    qualify(RaftImageStorage::Extents, Durability::S3)
}
