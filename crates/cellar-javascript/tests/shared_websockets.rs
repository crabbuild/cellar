// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! The streaming example's `Room` as a shared-group class. Its stateless
//! handler forwards every room request, upgrades included, with `fetchStream`.
//! WebSocket sessions run on native RF3 in both image forms and both minima,
//! across a leader move, leader loss and owner loss, on V8 and Node, through
//! native ingress and an Axum `CellarService`. The scenario follows
//! `crates/cellar/tests/support/cell_group_websocket.rs`; see
//! `docs/design/multi-raft/cell-groups/language-adapters.md`, increment 2.
#![cfg(any(feature = "embed", feature = "node"))]
#![allow(clippy::disallowed_methods)]
#![recursion_limit = "256"]

use anyhow::Result;
use cellar::sdk::consensus::{Durability, RaftImageStorage};
use cellar_javascript::{EventKind, JavaScriptApplication, Options, SharedCell, Source};
use std::{sync::Arc, time::Duration};

#[path = "support/native.rs"]
mod native;
#[path = "../../cellar/tests/support/cell_group_rustfs.rs"]
#[allow(dead_code)]
mod rustfs;
#[path = "support/shared_cluster.rs"]
mod shared_cluster;
#[path = "support/shared_sessions.rs"]
mod shared_sessions;

use shared_cluster::{Deployment, Ingress};

/// The example's `Room`: hibernating, tagged sessions and a message count that
/// each frame proves before its echo. The scenario adds an attachment, an
/// auto-response, a dialed session and the polled endpoints that refuse.
const APP: &str = r#"
function json(ctx, value) {
  return {
    status: 200,
    headers: [["content-type", "application/json"]],
    body: ctx._encode(JSON.stringify(value)),
  };
}

function route(url) {
  return url.split("?")[0].replace(/^https?:\/\/[^/]+/, "");
}

async function load(ctx, key, fallback) {
  const snapshot = await ctx.storage.read(key);
  return snapshot.present ? snapshot.value : fallback;
}

async function store(ctx, puts) {
  await ctx.storage.apply({ puts });
}

async function refused(attempt) {
  try {
    await attempt();
    return false;
  } catch (error) {
    return error.code === "UnsupportedCapability" && error.outcome === "not_committed";
  }
}

// The example's stateless handler: forward the live native response,
// including its upgrade capability.
async function forward(request, ctx) {
  const room = /^\/rooms\/([\w-]{1,64})\/[\w-]+$/.exec(route(request.url));
  if (!room) {
    return { status: 404, headers: [], body: "" };
  }
  return ctx.cell("ROOMS", room[1]).fetchStream({
    url: request.url,
    method: request.method,
    headers: request.headers,
    body: "",
  });
}

class Room {
  async fetch(request, ctx) {
    const path = route(request.url);
    if (path.endsWith("/sse-open")) {
      const { session, response } = await ctx.openSse(["room"]);
      await store(ctx, { sse: session.id });
      await session.send("welcome");
      return response;
    }
    if (path.endsWith("/sse-send")) {
      const id = await load(ctx, "sse", null);
      const sessions = await ctx.sseSessions("room");
      if (sessions.length !== 1 || sessions[0].id !== id) throw new Error("wrong SSE owner");
      const session = ctx.sseSession(id);
      await session.send("after\nmove");
      await session.close();
      return json(ctx, true);
    }
    if (path.endsWith("/state")) {
      return json(ctx, {
        messages: await load(ctx, "messages", 0),
        upgrades: await load(ctx, "upgrades", 0),
        closes: await load(ctx, "closes", 0),
        closed: await load(ctx, "closed", null),
      });
    }
    if (path.endsWith("/dialed")) {
      return json(ctx, {
        opens: await load(ctx, "opens", 0),
        opened: await load(ctx, "opened", null),
        echoed: await load(ctx, "echoed", []),
      });
    }
    if (path.endsWith("/polled")) {
      // Shared cells use invocation delivery only.
      const socket = await ctx.websocketPair();
      return json(ctx, {
        accept: await refused(() => socket.accept()),
        polled: await refused(() => socket.accept({ polled: true })),
      });
    }
    if (path.endsWith("/dial")) {
      const url = await ctx.variable("ECHO_URL");
      const socket = await ctx.connectWebSocket(url, ["echo.v1"]);
      await store(ctx, { dialed: socket.id });
      // Leaves with the open, after this command's writes are proven.
      await socket.send("cell hello");
      return json(ctx, { dialed: (await socket.info()).protocol });
    }
    if (path.endsWith("/dial-send")) {
      await ctx.websocket(await load(ctx, "dialed", null)).send("after move");
      return json(ctx, { sent: true });
    }
    if (path.endsWith("/sync")) {
      // A durable write orders after every earlier command's proof.
      await store(ctx, { synced: (await load(ctx, "synced", 0)) + 1 });
      await ctx.storage.sync();
      return json(ctx, { synced: true });
    }
    if (path.endsWith("/stamps")) {
      // Each session's auto-response time as the leader knows it.
      const stamps = {};
      for (const socket of await ctx.websockets("room")) {
        stamps[socket.id] = await socket.autoResponseTimestamp();
      }
      return json(ctx, stamps);
    }
    await store(ctx, { upgrades: (await load(ctx, "upgrades", 0)) + 1 });
    const socket = await ctx.websocketPair();
    await socket.accept({ hibernating: true, tags: ["room"] });
    await socket.setAttachment({ seen: 0 });
    // Leaves only after this upgrade's writes are proven.
    await socket.send("welcome");
    return { websocket: socket.id, headers: [] };
  }

  async websocket_open(event, ctx) {
    const info = await ctx.websocket(event.id).info();
    await store(ctx, {
      opens: (await load(ctx, "opens", 0)) + 1,
      opened: info.protocol === event.protocol ? event.protocol : null,
    });
  }

  async websocket_message(event, ctx) {
    const text = event.data;
    if (typeof text !== "string") {
      throw new Error("text frames only");
    }
    if (event.id === (await load(ctx, "dialed", null))) {
      // The echo server's frames are recorded, never answered.
      await store(ctx, { echoed: [...(await load(ctx, "echoed", [])), text] });
      return;
    }
    const socket = ctx.websocket(event.id);
    if (text === "auto") {
      await ctx.setWebSocketAutoResponse(["ping", "pong"]);
      await socket.send("auto-set");
    } else if (text === "count") {
      await socket.send("sockets:" + (await ctx.websockets("room")).length);
    } else if (text === "tags") {
      await socket.send("tags:" + (await socket.tags()).join(","));
    } else if (text === "broadcast") {
      for (const peer of await ctx.websockets("room")) {
        await peer.send("broadcast");
      }
    } else if (text === "seen") {
      const seen = (await socket.getAttachment()).seen + 1;
      await socket.setAttachment({ seen });
      await socket.send("seen:" + seen);
    } else {
      const messages = (await load(ctx, "messages", 0)) + 1;
      await store(ctx, { messages });
      await ctx.storage.sync();
      await socket.send(messages + ":" + text);
    }
  }

  async websocket_close(event, ctx) {
    await store(ctx, {
      closes: (await load(ctx, "closes", 0)) + 1,
      closed: event.code,
    });
  }
}
"#;

#[derive(Clone, Copy, Debug)]
enum Backend {
    #[cfg(feature = "embed")]
    V8,
    #[cfg(feature = "node")]
    Node,
}

fn registrations(source: Source) -> Result<Source> {
    source
        .events([EventKind::Fetch])
        .cell_events(
            "Room",
            [
                EventKind::Fetch,
                EventKind::WebSocketOpen,
                EventKind::WebSocketMessage,
                EventKind::WebSocketClose,
            ],
        )
        .shared_cell(
            "Room",
            SharedCell {
                schema_version: 1,
                schema_digest: [43; 32],
                initializer: String::new(),
            },
        )?
        .shared_cell_sse("Room")
}

fn options() -> Options {
    // Three voters share one runtime. Keep the other native tests' turn budget
    // so that a host scheduling or paging stall is not read as a runaway turn.
    Options {
        turn_timeout: Duration::from_secs(2),
        ..Options::default()
    }
}

fn run(backend: Backend, deployment: Deployment) -> Result<()> {
    let host = move |application: Arc<JavaScriptApplication>| -> Result<()> {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(8)
            .enable_all()
            .build()?
            .block_on(async move {
                let mut cluster = shared_cluster::start(application, deployment).await?;
                let exercised = async {
                    shared_sessions::event_stream(&cluster).await?;
                    shared_sessions::sessions(&mut cluster).await
                }
                .await;
                let closed = cluster.close().await;
                exercised.and(closed)
            })
    };
    match backend {
        #[cfg(feature = "embed")]
        Backend::V8 => cellar_javascript::JavaScriptRuntime::run(
            options(),
            registrations(Source::new(
                format!("{APP}\nvar CellarApp = {{ fetch: forward, cells: {{ Room }} }};\n"),
                "rooms.js",
            ))?,
            host,
        ),
        #[cfg(feature = "node")]
        Backend::Node => {
            let directory = tempfile::tempdir()?;
            let entry = directory.path().join("rooms.mjs");
            std::fs::write(
                &entry,
                format!("{APP}\nexport default {{ fetch: forward, cells: {{ Room }} }};\n"),
            )?;
            let mut node = cellar_javascript::NodeOptions::new(&entry);
            if let Some(executable) = std::env::var_os("CELLAR_TEST_NODE_EXECUTABLE") {
                node.executable = executable.into();
            }
            cellar_javascript::NodeRuntime::run(
                options(),
                node,
                registrations(Source::module())?,
                host,
            )
        }
    }
}

/// Run the existing four profiles, or one materialized Quorum profile for the
/// isolated RustFS Axum probe.
fn qualify(backend: Backend, ingress: Ingress, real_rustfs: bool) -> Result<()> {
    let echo_runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    let echo = echo_runtime.block_on(shared_sessions::echo_server())?;
    let name = format!("shared JavaScript WebSocket {backend:?} {ingress:?}");
    let axum_rustfs = ingress == Ingress::Axum && real_rustfs;
    let exercise = |image, minimum| {
        // Each configuration owns its store prefix: the catalog identities
        // repeat across configurations.
        let case = if axum_rustfs {
            format!("javascript-websockets-axum-{backend:?}-quorum").to_lowercase()
        } else {
            format!("javascript-websockets-{backend:?}-{minimum:?}").to_lowercase()
        };
        let store = real_rustfs
            .then(|| rustfs::store(&case, image == RaftImageStorage::Extents))
            .transpose()?;
        run(
            backend,
            shared_sessions::deployment(image, minimum, ingress, &echo.url, store),
        )
    };
    if axum_rustfs {
        exercise(RaftImageStorage::Materialized, Durability::Quorum)
    } else {
        shared_cluster::qualify(&name, exercise)
    }
}

#[cfg(feature = "embed")]
#[test]
fn javascript_websocket_sessions_survive_leader_moves() -> Result<()> {
    qualify(Backend::V8, Ingress::Native, false)
}

#[cfg(feature = "embed")]
#[test]
fn axum_javascript_websocket_sessions_survive_leader_moves() -> Result<()> {
    qualify(Backend::V8, Ingress::Axum, false)
}

#[cfg(feature = "node")]
#[test]
fn node_websocket_sessions_survive_leader_moves() -> Result<()> {
    qualify(Backend::Node, Ingress::Native, false)
}

#[cfg(feature = "embed")]
#[test]
#[ignore = "requires isolated real RustFS"]
fn rustfs_javascript_websocket_sessions_survive_leader_moves() -> Result<()> {
    qualify(Backend::V8, Ingress::Native, true)
}

#[cfg(feature = "node")]
#[test]
#[ignore = "requires isolated real RustFS"]
fn rustfs_node_websocket_sessions_survive_leader_moves() -> Result<()> {
    qualify(Backend::Node, Ingress::Native, true)
}

#[cfg(feature = "embed")]
#[test]
#[ignore = "requires isolated real RustFS"]
fn rustfs_javascript_axum_websocket_sessions_survive_leader_moves() -> Result<()> {
    qualify(Backend::V8, Ingress::Axum, true)
}

#[cfg(feature = "node")]
#[test]
#[ignore = "requires isolated real RustFS"]
fn rustfs_node_axum_websocket_sessions_survive_leader_moves() -> Result<()> {
    qualify(Backend::Node, Ingress::Axum, true)
}
