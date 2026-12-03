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
    if (path(request.url) === "/admission-ready") return reply(ctx, {ready: true});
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
        if (route === "GET /hold") {
          await new Promise(() => {});
        }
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
fn javascript_counter_refuses_overload_and_joins_active_invocations() -> Result<()> {
    let options = Options {
        // The application handler and its forwarded cell borrow one permit each.
        max_invocations: 2,
        turn_timeout: Duration::from_secs(2),
        ..Options::default()
    };
    JavaScriptRuntime::run(options, source()?, |app| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(8)
            .enable_all()
            .build()?
            .block_on(async move {
                let deployment =
                    shared_counter::deployment(RaftImageStorage::Materialized, Durability::Quorum);
                let cluster = shared_cluster::start(app.clone(), deployment).await?;
                admission_and_joined_shutdown(&app, cluster).await
            })
    })
}

async fn admission_and_joined_shutdown(
    app: &JavaScriptApplication,
    cluster: shared_cluster::Cluster,
) -> Result<()> {
    use anyhow::ensure;
    use serde_json::{json, Value};

    let mut held = None;
    let exercised = async {
        let leader = cluster.leader().await?;
        let follower = (leader + 1) % cluster.urls.len();
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(shared_cluster::TIMEOUT)
            .build()?;
        let ingress = &cluster.urls[leader];
        // Enroll the cell before putting its only active turn under a hold.
        let state: Value = client.get(ingress).send().await?.error_for_status()?.json().await?;
        ensure!(state["count"] == 0, "unexpected initial state: {state}");
        let held_url = format!("{}/hold", cluster.urls[follower]);
        let held = held.insert(tokio::spawn({
            let client = client.clone();
            async move { client.get(held_url).send().await }
        }));
        tokio::time::timeout(Duration::from_secs(5), async {
            while app.bridge_usage().active_invocations != 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await?;
        ensure!(
            !held.is_finished(),
            "held request ended before capacity probe"
        );
        let response = client
            .get(format!("{ingress}/admission-ready"))
            .send()
            .await?;
        ensure!(
            response.status() == 503,
            "capacity status: {}",
            response.status()
        );
        ensure!(
            response
                .headers()
                .get("x-cellar-overload")
                .and_then(|value| value.to_str().ok())
                == Some("application"),
            "refusal did not identify application capacity"
        );
        let refusal: Value = response.json().await?;
        ensure!(
            refusal == json!({"error": "application admission refused", "code": "Overloaded", "outcome": "unknown"}),
            "incorrect overload outcome: {refusal}"
        );
        ensure!(
            !held.is_finished(),
            "capacity probe disturbed the admitted request"
        );
        Ok(())
    }
    .await;
    // Keep the transport alive while the host retires the two invocations.
    let closed = cluster.close().await;
    if let Some(held) = held {
        held.abort();
        let _ = held.await;
    }
    closed.and(exercised)?;
    let usage = app.bridge_usage();
    ensure!(
        usage.active_invocations == 0,
        "shared shutdown retained guest invocations: {usage:?}"
    );
    Ok(())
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
