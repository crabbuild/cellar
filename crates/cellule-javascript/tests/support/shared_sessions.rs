// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The shared-group WebSocket session scenario that every language adapter's
//! `Room` serves: an external echo server, WebSocket clients and the steps of
//! `crates/cellule/tests/support/cell_group_websocket.rs`. Each adapter's `Room`
//! answers the same routes and frames.
#![allow(clippy::disallowed_methods)]

use super::shared_cluster::{Cluster, Deployment, Ingress, TIMEOUT};
use anyhow::{bail, ensure, Context as _, Result};
use cellule::sdk::consensus::{Durability, RaftImageStorage};
use fastwebsockets::{Frame, OpCode, Role, WebSocket};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};

const FRAME_TIMEOUT: Duration = Duration::from_secs(20);
/// A failed renewal wakes the lease within 10 seconds; three failed lease
/// probes 10 seconds apart and scheduling slack follow.
const LOSS_TIMEOUT: Duration = Duration::from_secs(90);
/// One 10 second renewal round, plus scheduling slack. Two such reports in a
/// row cannot both come from the 60 second lease command.
const RENEWAL_TIMEOUT: Duration = Duration::from_secs(20);

/// The scenario's deployment: the `Room` class behind `ROOMS`, which dials
/// the echo server at `echo`.
pub fn deployment(
    image: RaftImageStorage,
    minimum: Durability,
    ingress: Ingress,
    echo: &str,
    store: Option<Arc<dyn object_store::ObjectStore>>,
) -> Deployment {
    Deployment {
        class: "Room",
        binding: "ROOMS",
        vars: vec![("ECHO_URL".into(), echo.into())],
        image,
        minimum,
        ingress,
        store,
    }
}

/// An external WebSocket server: it greets each connection before reading,
/// then echoes text frames.
pub struct Echo {
    pub url: String,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Echo {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub async fn echo_server() -> Result<Echo> {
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

pub async fn event_stream(cluster: &Cluster) -> Result<()> {
    let leader = cluster.leader().await?;
    let ingress = (leader + 1) % cluster.urls.len();
    let successor = (leader + 2) % cluster.urls.len();
    let mut response = http()?
        .get(format!("{}/rooms/sse-room/sse-open", cluster.urls[ingress]))
        .header("accept", "text/event-stream")
        .send()
        .await?
        .error_for_status()?;
    ensure!(response.headers()["content-type"] == "text/event-stream");
    ensure!(!response.headers().contains_key("content-length"));
    let mut body = Vec::new();
    while !body.ends_with(b"\n\n") {
        body.extend_from_slice(&response.chunk().await?.context("SSE closed at opening")?);
    }
    ensure!(body == b"data: welcome\n\n");
    cluster.transfer(successor).await?;
    let sent = http()?
        .get(format!(
            "{}/rooms/sse-room/sse-send",
            cluster.urls[successor]
        ))
        .send()
        .await?
        .error_for_status()?
        .json::<bool>()
        .await?;
    ensure!(sent);
    body.clear();
    while let Some(chunk) = response.chunk().await? {
        body.extend_from_slice(&chunk);
    }
    ensure!(body == b"data: after\ndata: move\n\n");
    Ok(())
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

pub async fn sessions(cluster: &mut Cluster) -> Result<()> {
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
