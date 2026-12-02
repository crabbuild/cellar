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

use anyhow::{bail, ensure, Context as _, Result};
use cellar::sdk::consensus::{Durability, RaftImageStorage};
use cellar_javascript::{EventKind, JavaScriptApplication, Options, SharedCell, Source};
use fastwebsockets::{Frame, OpCode, Role, WebSocket};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};

#[path = "support/native.rs"]
mod native;
#[path = "../../cellar/tests/support/cell_group_rustfs.rs"]
#[allow(dead_code)]
mod rustfs;
#[path = "support/shared_cluster.rs"]
mod shared_cluster;

use shared_cluster::{Cluster, Deployment, Ingress, TIMEOUT};

const FRAME_TIMEOUT: Duration = Duration::from_secs(20);
/// A failed renewal wakes the lease within 10 seconds; three failed lease
/// probes 10 seconds apart and scheduling slack follow.
const LOSS_TIMEOUT: Duration = Duration::from_secs(90);
/// One 10 second renewal round, plus scheduling slack. Two such reports in a
/// row cannot both come from the 60 second lease command.
const RENEWAL_TIMEOUT: Duration = Duration::from_secs(20);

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
        )
}

/// An external WebSocket server: it greets each connection before reading,
/// then echoes text frames.
struct Echo {
    url: String,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Echo {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn echo_server() -> Result<Echo> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("ws://{}/echo", listener.local_addr()?);
    let task = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let service = hyper::service::service_fn(|mut request| async move {
                    let (mut response, upgrade) = fastwebsockets::upgrade::upgrade(&mut request)?;
                    tokio::spawn(async move {
                        let Ok(mut socket) = upgrade.await else {
                            return;
                        };
                        if socket
                            .write_frame(Frame::text(b"server hello".to_vec().into()))
                            .await
                            .is_err()
                        {
                            return;
                        }
                        while let Ok(frame) = socket.read_frame().await {
                            match frame.opcode {
                                OpCode::Text => {
                                    let echo = Frame::text(frame.payload.to_vec().into());
                                    if socket.write_frame(echo).await.is_err() {
                                        return;
                                    }
                                }
                                OpCode::Close => return,
                                _ => (),
                            }
                        }
                    });
                    response.headers_mut().insert(
                        "sec-websocket-protocol",
                        hyper::header::HeaderValue::from_static("echo.v1"),
                    );
                    Ok::<_, anyhow::Error>(response)
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                    .with_upgrades()
                    .await;
            });
        }
    });
    Ok(Echo { url, task })
}

type Client = WebSocket<reqwest::Upgraded>;

fn http() -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .no_proxy()
        .timeout(TIMEOUT)
        .build()?)
}

/// Upgrade through the ingress of the voter with member id `member`.
async fn connect(cluster: &Cluster, member: u64) -> Result<Client> {
    let response = http()?
        .get(format!(
            "{}/rooms/room/ws",
            cluster.urls[cluster.index(member)?]
        ))
        .header("connection", "upgrade")
        .header("upgrade", "websocket")
        .header("sec-websocket-version", "13")
        .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
        .send()
        .await?;
    let status = response.status().as_u16();
    if status != 101 {
        bail!("upgrade {status}: {}", response.text().await?);
    }
    let mut socket = WebSocket::after_handshake(response.upgrade().await?, Role::Client);
    socket.set_auto_close(false);
    Ok(socket)
}

async fn frame(socket: &mut Client) -> Result<(OpCode, Vec<u8>)> {
    let frame = tokio::time::timeout(FRAME_TIMEOUT, socket.read_frame())
        .await
        .context("no frame arrived")??;
    Ok((frame.opcode, frame.payload.to_vec()))
}

async fn expect(socket: &mut Client, expected: &str) -> Result<()> {
    match frame(socket).await? {
        (OpCode::Text, payload) if payload == expected.as_bytes() => Ok(()),
        (opcode, payload) => bail!(
            "expected {expected:?}, got {opcode:?} {:?}",
            String::from_utf8_lossy(&payload)
        ),
    }
}

async fn send(socket: &mut Client, value: &str) -> Result<()> {
    Ok(socket
        .write_frame(Frame::text(value.as_bytes().to_vec().into()))
        .await?)
}

/// One room route through the ingress of the voter with member id `member`.
async fn get(cluster: &Cluster, member: u64, path: &str) -> Result<Value> {
    let response = http()?
        .get(format!(
            "{}/rooms/room/{path}",
            cluster.urls[cluster.index(member)?]
        ))
        .send()
        .await?;
    let status = response.status();
    let body = response.text().await?;
    ensure!(status.is_success(), "{path}: {status}: {body}");
    serde_json::from_str(&body).with_context(|| format!("{path}: {body}"))
}

/// A callback's effects commit with its command. Poll the room's durable
/// state until `ready` holds.
async fn until(
    cluster: &Cluster,
    member: u64,
    path: &str,
    within: Duration,
    ready: impl Fn(&Value) -> bool,
) -> Result<()> {
    let deadline = tokio::time::Instant::now() + within;
    loop {
        let value = get(cluster, member, path).await?;
        if ready(&value) {
            return Ok(());
        }
        ensure!(
            tokio::time::Instant::now() < deadline,
            "{path} never reached its expectation: {value}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

type Stamps = serde_json::Map<String, Value>;

async fn stamps(cluster: &Cluster, member: u64) -> Result<Stamps> {
    get(cluster, member, "stamps")
        .await?
        .as_object()
        .cloned()
        .context("auto-response stamps")
}

/// Wait until the leader knows a newer auto-response time for every session
/// in `before`.
async fn renewed(cluster: &Cluster, member: u64, before: &Stamps) -> Result<()> {
    let newer = |now: &Stamps| {
        before.iter().all(
            |(id, old)| match (old.as_f64(), now.get(id).and_then(Value::as_f64)) {
                (_, None) => false,
                (None, Some(_)) => true,
                (Some(old), Some(new)) => new > old,
            },
        )
    };
    let deadline = tokio::time::Instant::now() + RENEWAL_TIMEOUT;
    loop {
        let now = stamps(cluster, member).await?;
        if newer(&now) {
            return Ok(());
        }
        ensure!(
            tokio::time::Instant::now() < deadline,
            "auto-response times were not renewed: {before:?} -> {now:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn sessions(cluster: &mut Cluster) -> Result<()> {
    let leader = cluster.members[cluster.leader().await?];
    let position = cluster.index(leader)?;
    let follower = cluster.members[(position + 1) % 3];
    let other = cluster.members[(position + 2) % 3];

    // A follower's ingress owns the transport; the leader runs the handler and
    // delivers the welcome frame to the follower's process.
    let mut a = connect(cluster, follower)
        .await
        .context("follower-owned upgrade")?;
    expect(&mut a, "welcome").await?;
    send(&mut a, "hello").await?;
    expect(&mut a, "1:hello").await?;
    send(&mut a, "seen").await?;
    expect(&mut a, "seen:1")
        .await
        .context("accepted attachment")?;
    send(&mut a, "tags").await?;
    expect(&mut a, "tags:room").await?;

    let mut b = connect(cluster, leader)
        .await
        .context("leader-owned upgrade")?;
    expect(&mut b, "welcome").await?;
    send(&mut b, "count").await?;
    expect(&mut b, "sockets:2").await?;
    send(&mut b, "broadcast").await?;
    expect(&mut a, "broadcast")
        .await
        .context("remote owner delivery")?;
    expect(&mut b, "broadcast")
        .await
        .context("local owner delivery")?;

    send(&mut a, "auto").await?;
    expect(&mut a, "auto-set").await?;
    send(&mut a, "ping").await?;
    expect(&mut a, "pong").await?;
    ensure!(
        get(cluster, other, "state").await?["messages"] == 1,
        "an auto-response invoked the cell"
    );
    ensure!(
        get(cluster, other, "polled").await? == json!({"accept": true, "polled": true}),
        "polled endpoints were not refused"
    );

    // The leader dials an external server; that process owns the session and
    // reports its open before the peer's earlier greeting.
    ensure!(get(cluster, follower, "dial").await? == json!({"dialed": "echo.v1"}));
    until(cluster, follower, "dialed", TIMEOUT, |state| {
        *state == json!({"opens": 1, "opened": "echo.v1", "echoed": ["server hello", "cell hello"]})
    })
    .await
    .context("dialed session")?;
    // A committed event can still await its proof under an S3 minimum. This
    // later durable write returns only after that proof, so no session event
    // is in flight when leadership moves.
    ensure!(get(cluster, follower, "sync").await? == json!({"synced": true}));

    // A leader move moves no session: every transport stays open, and the new
    // leader's output reaches each owner.
    cluster.transfer(cluster.index(other)?).await?;
    send(&mut a, "seen").await?;
    expect(&mut a, "seen:2")
        .await
        .context("the attachment survived the leader move")?;
    send(&mut b, "count").await?;
    expect(&mut b, "sockets:2")
        .await
        .context("a leader move dropped a session")?;
    send(&mut a, "broadcast").await?;
    expect(&mut a, "broadcast").await?;
    expect(&mut b, "broadcast")
        .await
        .context("the former leader's process still owns its session")?;
    send(&mut a, "ping").await?;
    expect(&mut a, "pong")
        .await
        .context("the owner kept the replicated pair")?;

    // Renewals report owners' auto-response times to the new leader without a
    // command: an auto-response invokes nothing.
    for round in 0..2 {
        let before = stamps(cluster, other).await?;
        ensure!(before.len() == 2, "room sessions: {before:?}");
        send(&mut a, "ping").await?;
        expect(&mut a, "pong").await?;
        send(&mut b, "ping").await?;
        expect(&mut b, "pong").await?;
        renewed(cluster, other, &before)
            .await
            .with_context(|| format!("renewal round {round}"))?;
    }

    // The dialing process kept its connection across the move: the new
    // leader's output reaches it, and the peer's echo returns as an event.
    ensure!(get(cluster, follower, "dial-send").await? == json!({"sent": true}));
    until(cluster, follower, "dialed", TIMEOUT, |state| {
        *state
            == json!({
                "opens": 1,
                "opened": "echo.v1",
                "echoed": ["server hello", "cell hello", "after move"],
            })
    })
    .await
    .context("dialed session after the move")?;

    b.write_frame(Frame::close(1000, b"bye")).await?;
    until(cluster, follower, "state", TIMEOUT, |state| {
        state["closes"] == 1 && state["closed"] == 1000
    })
    .await
    .context("the client close callback")?;

    // Leader loss: the current leader also owns a session. Stopping it ends
    // that transport, and the remaining voters elect a new leader.
    let mut c = connect(cluster, other)
        .await
        .context("upgrade through the new leader")?;
    expect(&mut c, "welcome").await?;
    send(&mut c, "count").await?;
    expect(&mut c, "sockets:2").await?;
    cluster.stop(cluster.index(other)?).await?;
    match frame(&mut c).await {
        Ok((OpCode::Close, _)) | Err(_) => (),
        Ok((opcode, payload)) => {
            bail!("a stopped owner's session stayed open: {opcode:?} {payload:?}")
        }
    }
    cluster
        .leader()
        .await
        .context("re-election after leader loss")?;
    send(&mut a, "seen").await?;
    expect(&mut a, "seen:3")
        .await
        .context("frames after leader loss")?;
    // The new leader reports the lost owner's session through its close callback.
    until(cluster, follower, "state", LOSS_TIMEOUT, |state| {
        state["closes"] == 2 && state["closed"] == 1006
    })
    .await
    .context("the lost owner's close callback")?;

    // A reconnect through a surviving voter lists only live sessions.
    let mut d = connect(cluster, leader).await.context("reconnect")?;
    expect(&mut d, "welcome").await?;
    send(&mut d, "count").await?;
    expect(&mut d, "sockets:2")
        .await
        .context("a lost session remained listed")?;
    send(&mut d, "next").await?;
    expect(&mut d, "2:next").await?;
    for socket in [&mut a, &mut d] {
        socket.write_frame(Frame::close(1000, b"done")).await?;
    }
    until(cluster, follower, "state", TIMEOUT, |state| {
        *state == json!({"messages": 2, "upgrades": 4, "closes": 4, "closed": 1000})
    })
    .await
    .context("final room state")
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
                let exercised = sessions(&mut cluster).await;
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

/// All four image-form and durability-minimum configurations, against a
/// local development store or an isolated real RustFS.
fn qualify(backend: Backend, ingress: Ingress, real_rustfs: bool) -> Result<()> {
    let echo_runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    let echo = echo_runtime.block_on(echo_server())?;
    let mut failures = Vec::new();
    for image in [RaftImageStorage::Materialized, RaftImageStorage::Extents] {
        for minimum in [Durability::Quorum, Durability::S3] {
            let label = format!("{backend:?} {ingress:?} image={image:?} minimum={minimum:?}");
            // Each configuration owns its store prefix: the catalog identities
            // repeat across configurations.
            let case = format!("javascript-websockets-{backend:?}-{minimum:?}").to_lowercase();
            let store = real_rustfs
                .then(|| rustfs::store(&case, image == RaftImageStorage::Extents))
                .transpose()?;
            let deployment = Deployment {
                class: "Room",
                binding: "ROOMS",
                vars: vec![("ECHO_URL".into(), echo.url.clone())],
                image,
                minimum,
                ingress,
                store,
            };
            match run(backend, deployment) {
                Ok(()) => eprintln!("shared JavaScript WebSocket {label}: PASS"),
                Err(error) => {
                    eprintln!("shared JavaScript WebSocket {label}: FAILED: {error:?}");
                    failures.push(error);
                }
            }
        }
    }
    drop(echo);
    let count = failures.len();
    match failures.into_iter().next() {
        None => Ok(()),
        Some(error) => Err(error.context(format!(
            "{count} of four shared JavaScript WebSocket configurations failed"
        ))),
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
