// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A JavaScript counter cell on a shared group: native RF3 in both image forms
//! and both durability minima, across a leader move. The state, the declarative
//! initializer, durable alarms and a typed refusal survive the move.
//! See `docs/design/multi-raft/cell-groups/language-adapters.md`.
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
#[cfg_attr(not(feature = "embed"), allow(dead_code))] // Node shares only the deployment.
#[path = "support/shared_counter.rs"]
mod shared_counter;
#[path = "support/shared_lifecycle.rs"]
mod shared_lifecycle;

const APP: &str = r#"
let heldContext;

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
  // Every node's ingress can forward to the named cells.
  fetch: async function (request, ctx) {
    const route = path(request.url);
    if (route === "/lifecycle/ready") return reply(ctx, heldContext !== undefined);
    if (route === "/lifecycle/try-retired-write") {
      if (!heldContext) throw new Error("missing retired context");
      const retired = heldContext;
      heldContext = undefined;
      try {
        await retired.storage.apply({puts: {forbidden: true}});
      } catch (error) {
        return reply(ctx, {code: error.code, outcome: error.outcome});
      }
      throw new Error("retired context accepted a storage mutation");
    }
    if (route === "/admission-ready") return reply(ctx, {ready: true});
    if (route === "/hold-application") await new Promise(() => {});
    const probe = route === "/admission-target";
    let response;
    try {
      response = await ctx.cell("COUNTERS", probe ? "bob" : "alice").fetch({
        url: "http://counter" + (probe ? "/" : route),
        method: request.method,
        headers: [],
        body: "",
      });
    } catch (error) {
      if (!probe) throw error;
      return reply(ctx, {code: error.code, outcome: error.outcome});
    }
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
        if (route === "POST /lifecycle/hold") {
          if (heldContext) throw new Error("already holding a context");
          await ctx.storage.apply({puts: {checkpoint: "held"}});
          await ctx.storage.sync();
          heldContext = ctx;
          await new Promise(() => {});
        }
        if (route === "POST /lifecycle/neighbor") {
          const checkpoint = await ctx.storage.read("checkpoint");
          if (checkpoint.value !== "held") throw new Error("missing checkpoint");
          await ctx.storage.apply({puts: {neighbor: "published"}});
          await ctx.storage.sync();
          return reply(ctx, checkpoint.value);
        }
        if (route === "GET /lifecycle/state") {
          return reply(ctx, {
            checkpoint: (await ctx.storage.read("checkpoint")).value,
            neighbor: (await ctx.storage.read("neighbor")).value,
            forbidden_present: (await ctx.storage.read("forbidden")).present,
          });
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

fn registrations(source: Source) -> Result<Source> {
    source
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

#[cfg(feature = "embed")]
fn embedded_source() -> Result<Source> {
    registrations(Source::new(APP, "shared-counter.js"))
}

#[cfg(feature = "embed")]
fn qualify(image: RaftImageStorage, minimum: Durability) -> Result<()> {
    // Three nodes share one isolate. The default 100 ms turn budget reads a
    // host scheduling or paging stall as a runaway turn, so use the sibling
    // native tests' budget; it still stops a runaway turn.
    let options = Options {
        turn_timeout: Duration::from_secs(2),
        ..Options::default()
    };
    JavaScriptRuntime::run(options, embedded_source()?, |app| {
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

fn lifecycle_options() -> Options {
    Options {
        turn_timeout: Duration::from_secs(2),
        ..Options::default()
    }
}

#[cfg(feature = "embed")]
#[test]
fn javascript_parked_callback_loses_authority_after_leader_move() -> Result<()> {
    JavaScriptRuntime::run(lifecycle_options(), embedded_source()?, parked_callback)
}

#[cfg(feature = "node")]
#[test]
fn node_parked_callback_loses_authority_after_leader_move() -> Result<()> {
    run_node(lifecycle_options(), parked_callback)
}

#[cfg(feature = "node")]
fn run_node<T>(
    options: Options,
    host: impl FnOnce(Arc<JavaScriptApplication>) -> Result<T>,
) -> Result<T> {
    let directory = tempfile::tempdir()?;
    let entry = directory.path().join("shared-counter.mjs");
    std::fs::write(&entry, format!("{APP}\nexport default CellarApp;\n"))?;
    let mut node = cellar_javascript::NodeOptions::new(entry);
    if let Some(executable) = std::env::var_os("CELLAR_TEST_NODE_EXECUTABLE") {
        node.executable = executable.into();
    }
    cellar_javascript::NodeRuntime::run(options, node, registrations(Source::module())?, host)
}

fn parked_callback(app: Arc<JavaScriptApplication>) -> Result<()> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()?
        .block_on(async move {
            let deployment =
                shared_counter::deployment(RaftImageStorage::Materialized, Durability::Quorum);
            let cluster = shared_cluster::start(app.clone(), deployment).await?;
            let exercised = shared_lifecycle::exercise(&app, &cluster).await;
            let closed = cluster.close().await;
            exercised.and(closed)
        })
}

fn overload_options() -> Options {
    Options {
        // Two permits hold the caller and cell. The third admits another caller
        // but leaves no permit for its target.
        max_invocations: 3,
        ..lifecycle_options()
    }
}

#[cfg(feature = "embed")]
#[test]
fn javascript_counter_refuses_overload_and_joins_active_invocations() -> Result<()> {
    let app = JavaScriptRuntime::run(overload_options(), embedded_source()?, shared_overload)?;
    check_overload_runtime_joined(&app)
}

#[cfg(feature = "node")]
#[test]
fn node_counter_refuses_overload_and_joins_active_invocations() -> Result<()> {
    let app = run_node(overload_options(), shared_overload)?;
    check_overload_runtime_joined(&app)
}

fn shared_overload(app: Arc<JavaScriptApplication>) -> Result<Arc<JavaScriptApplication>> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()?
        .block_on(async {
            let deployment =
                shared_counter::deployment(RaftImageStorage::Materialized, Durability::Quorum);
            let cluster = shared_cluster::start(app.clone(), deployment).await?;
            admission_and_joined_shutdown(&app, cluster).await
        })?;
    Ok(app)
}

fn check_overload_runtime_joined(app: &JavaScriptApplication) -> Result<()> {
    let usage = app.bridge_usage();
    anyhow::ensure!(
        usage.stopped && usage.active_invocations == 0 && usage.retained_bytes == 0,
        "runtime shutdown retained guest work: {usage:?}"
    );
    Ok(())
}

async fn admission_and_joined_shutdown(
    app: &JavaScriptApplication,
    cluster: shared_cluster::Cluster,
) -> Result<()> {
    use anyhow::ensure;
    use serde_json::{json, Value};

    let mut held = Vec::new();
    let exercised = async {
        let leader = cluster.leader().await?;
        let follower = (leader + 1) % cluster.urls.len();
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(shared_cluster::TIMEOUT)
            .build()?;
        let ingress = &cluster.urls[leader];
        let follower_ingress = &cluster.urls[follower];
        let target = format!("{follower_ingress}/admission-target");
        // Enroll both cells before holding Alice's active turn. Bob can enter
        // on the leader without waiting for Alice's cell writer.
        for url in [ingress.as_str(), target.as_str()] {
            let state: Value = client.get(url).send().await?.error_for_status()?.json().await?;
            ensure!(state["count"] == 0, "unexpected initial state: {state}");
        }
        let held_url = format!("{follower_ingress}/hold");
        held.push(tokio::spawn({
            let client = client.clone();
            async move { client.get(held_url).send().await }
        }));
        await_active_invocations(app, 2).await?;
        let refusal: Value = client.get(target).send().await?.error_for_status()?.json().await?;
        ensure!(
            refusal == json!({"code": "Overloaded", "outcome": "unknown"}),
            "incorrect follower-routed target overload outcome: {refusal}"
        );
        ensure!(cluster.leader().await? == leader, "target probe crossed a leader move");
        await_active_invocations(app, 2).await?;
        held.push(tokio::spawn({
            let client = client.clone();
            let held_url = format!("{ingress}/hold-application");
            async move { client.get(held_url).send().await }
        }));
        await_active_invocations(app, 3).await?;
        ensure!(
            held.iter().all(|request| !request.is_finished()),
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
            held.iter().all(|request| !request.is_finished()),
            "capacity probe disturbed the admitted request"
        );
        Ok(())
    }
    .await;
    // Keep both transports alive while the host retires their invocations.
    let closed = cluster.close().await;
    for held in held {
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

async fn await_active_invocations(app: &JavaScriptApplication, active: usize) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        while app.bridge_usage().active_invocations != active {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    Ok(())
}

#[cfg(feature = "embed")]
#[test]
fn javascript_counter_moves_leader_materialized_quorum() -> Result<()> {
    qualify(RaftImageStorage::Materialized, Durability::Quorum)
}

#[cfg(feature = "embed")]
#[test]
fn javascript_counter_moves_leader_materialized_s3() -> Result<()> {
    qualify(RaftImageStorage::Materialized, Durability::S3)
}

#[cfg(feature = "embed")]
#[test]
fn javascript_counter_moves_leader_extents_quorum() -> Result<()> {
    qualify(RaftImageStorage::Extents, Durability::Quorum)
}

#[cfg(feature = "embed")]
#[test]
fn javascript_counter_moves_leader_extents_s3() -> Result<()> {
    qualify(RaftImageStorage::Extents, Durability::S3)
}
