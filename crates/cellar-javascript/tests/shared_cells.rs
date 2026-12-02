// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A JavaScript counter cell on a shared group: native RF3 in both image forms
//! and both durability minima, across a leader move. The state, the declarative
//! initializer, durable alarms and a typed refusal survive the move.
//! See `docs/design/multi-raft/cell-groups/language-adapters.md`, increment 1.
#![cfg(feature = "embed")]
#![allow(clippy::disallowed_methods)]

use anyhow::{ensure, Context as _, Result};
use cellar::sdk::consensus::{Durability, RaftImageStorage};
use cellar_javascript::{
    EventKind, JavaScriptApplication, JavaScriptRuntime, Options, SharedCell, Source,
};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};

#[path = "support/native.rs"]
mod native;
#[path = "support/shared_cluster.rs"]
mod shared_cluster;

use shared_cluster::{Cluster, Deployment, Ingress, TIMEOUT};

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

async fn send(url: &str, method: reqwest::Method, path: &str) -> Result<Value> {
    let response = reqwest::Client::builder()
        .no_proxy()
        .timeout(TIMEOUT)
        .build()?
        .request(method, format!("{url}{path}"))
        .send()
        .await?;
    let status = response.status();
    let body = response.text().await?;
    ensure!(status.is_success(), "{path}: {status}: {body}");
    serde_json::from_str(&body).with_context(|| format!("{path}: {body}"))
}

async fn post(url: &str, path: &str) -> Result<Value> {
    send(url, reqwest::Method::POST, path).await
}

/// Poll the cell's state until `ready` holds; alarms fire without a client.
async fn state_until(cluster: &Cluster, ready: impl Fn(&Value) -> bool) -> Result<Value> {
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    loop {
        let state = send(&cluster.urls[0], reqwest::Method::GET, "/").await?;
        if ready(&state) {
            return Ok(state);
        }
        ensure!(
            tokio::time::Instant::now() < deadline,
            "cell state never reached its expectation: {state}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn exercise(cluster: &Cluster) -> Result<()> {
    cluster.leader().await?;
    // The first request enrolls the cell; ingress on every node reaches it.
    for (index, url) in cluster.urls.iter().enumerate() {
        let value = post(url, "/increment").await?;
        ensure!(value == json!({"count": index + 1}), "increment: {value}");
    }
    let state = send(&cluster.urls[1], reqwest::Method::GET, "/").await?;
    ensure!(
        state == json!({"count": 3, "alarms": 0, "initialized": true}),
        "state before the move: {state}"
    );
    let refused = post(&cluster.urls[2], "/stream").await?;
    ensure!(
        refused == json!({"code": "UnsupportedCapability", "outcome": "not_committed"}),
        "typed refusal: {refused}"
    );
    post(&cluster.urls[0], "/alarm").await?;
    state_until(cluster, |state| state["alarms"] == 1).await?;
    cluster.move_leader().await?;
    // State, the initializer's schema and durable alarms survive the move.
    let value = post(&cluster.urls[0], "/increment").await?;
    ensure!(
        value == json!({"count": 4}),
        "increment after the move: {value}"
    );
    post(&cluster.urls[1], "/alarm").await?;
    state_until(cluster, |state| {
        *state == json!({"count": 4, "alarms": 2, "initialized": true})
    })
    .await?;
    Ok(())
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
                let deployment = Deployment {
                    class: "Counter",
                    binding: "COUNTERS",
                    vars: vec![],
                    image,
                    minimum,
                    ingress: Ingress::Native,
                    store: None,
                };
                let cluster = shared_cluster::start(application, deployment).await?;
                let exercised = exercise(&cluster).await;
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
