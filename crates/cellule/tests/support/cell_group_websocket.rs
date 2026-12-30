// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Shared-group WebSocket sessions through ordinary public native ingress.
//! The ingress process that holds a transport owns its session, so sessions
//! survive leader moves; see
//! `docs/design/multi-raft/primitives.md`.

use super::*;
use cellule::engine_api::RequestBody;
use cellule::raft::hosting::RaftCellsOperator;
use cellule::sdk::websocket::Message;
use cellule::sdk::{NodeOutcome, Request, ShutdownMode};
use cellule_native::clone::StructuredValue;
use fastwebsockets::{Frame, OpCode, Role, WebSocket};

const SCRIPT: &str = "cell-websocket-service";
const FRAME_TIMEOUT: Duration = Duration::from_secs(10);
/// A failed renewal wakes the lease within 10 seconds; three failed lease
/// probes 10 seconds apart and scheduling slack follow.
const LOSS_TIMEOUT: Duration = Duration::from_secs(90);
/// One 10 second renewal round, plus scheduling slack. Two such reports in a
/// row cannot both come from the 60 second lease command.
const RENEWAL_TIMEOUT: Duration = Duration::from_secs(20);

type Client = WebSocket<reqwest::Upgraded>;

#[derive(Default)]
struct Track {
    upgrades: AtomicUsize,
    messages: AtomicUsize,
    closes: AtomicUsize,
    opens: AtomicUsize,
}

struct SocketCell {
    storage: Storage,
    track: Arc<Track>,
    /// An external echo server this cell dials.
    echo: String,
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

// An external peer outside every Cellule execution domain; it owns its tasks.
#[allow(clippy::disallowed_methods)]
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

impl Cell for SocketCell {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            match invocation {
                Invocation::Fetch(request) if request.url.ends_with("/sse/open") => {
                    let (session, response) = context.open_sse(vec!["room".into()])?;
                    session.send(&context, "welcome")?;
                    self.storage.put_json("sse-opening", &json!(session.id()))?;
                    Ok(Output::Http(response))
                }
                Invocation::Fetch(request) if request.url.ends_with("/sse/send") => {
                    let id = self
                        .storage
                        .get_json("sse-opening")?
                        .and_then(|id| id.as_u64())
                        .context("opening receipt did not commit the stream id")?;
                    ensure!(context.websockets(Some("room"))?.is_empty());
                    ensure!(context.sse_sessions(Some("room"))?.len() == 1);
                    let session = context.sse_session(id)?;
                    session.send(&context, "after\nmove")?;
                    session.close(&context)?;
                    Ok(Output::Http(text_response(json!(true))))
                }
                Invocation::Fetch(request) if request.url.ends_with("/dial") => {
                    let socket = context
                        .connect_websocket(self.echo.clone(), vec!["echo.v1".into()])
                        .await?;
                    ensure!(socket.protocol() == "echo.v1");
                    self.storage.put_json("dialed", &json!(socket.id()))?;
                    // Leaves with the open, after this command's writes are proven.
                    socket.send_text(&context, "cell hello")?;
                    Ok(Output::Http(text_response(json!({"dialed": true}))))
                }
                Invocation::Fetch(request) if request.url.ends_with("/polled") => {
                    // Shared cells use invocation delivery only.
                    let refused = |result: Result<()>| {
                        result.is_err_and(|error| {
                            matches!(
                                error.downcast_ref::<CommandFailure>(),
                                Some(CommandFailure::UnsupportedCapability)
                            )
                        })
                    };
                    let pair = context.websocket_pair()?;
                    let regular = refused(pair.server.accept(&context));
                    let polled = refused(pair.server.accept_polled(&context));
                    let mut upgrade = text_response(json!({}));
                    upgrade.status = 101;
                    let consumed = refused(context.accept_websocket(&mut upgrade).await.map(drop));
                    Ok(Output::Http(text_response(json!({
                        "accept": regular,
                        "accept_polled": polled,
                        "accept_websocket": consumed,
                    }))))
                }
                Invocation::Fetch(request) if request.url.ends_with("/dial-send") => {
                    let id = self
                        .storage
                        .get_json("dialed")?
                        .and_then(|id| id.as_u64())
                        .context("dialed session")?;
                    context
                        .websocket(id)
                        .context("dialed session lookup")?
                        .send_text(&context, "after move")?;
                    Ok(Output::Http(text_response(json!({"sent": true}))))
                }
                Invocation::Fetch(request) if request.url.ends_with("/sync") => {
                    // A durable write orders after every earlier command's proof.
                    let synced = self
                        .storage
                        .get_json("synced")?
                        .and_then(|synced| synced.as_u64())
                        .unwrap_or(0)
                        + 1;
                    self.storage.put_json("synced", &json!(synced))?;
                    Ok(Output::Http(text_response(json!({"synced": true}))))
                }
                Invocation::Fetch(request) if request.url.ends_with("/stamps") => {
                    // Each room session's auto-response time as the leader
                    // knows it; remote owners report theirs to the leader.
                    let mut stamps = serde_json::Map::new();
                    for socket in context.websockets(Some("room"))? {
                        stamps.insert(
                            socket.id().to_string(),
                            json!(socket.auto_response_timestamp(&context)?),
                        );
                    }
                    Ok(Output::Http(text_response(serde_json::Value::Object(
                        stamps,
                    ))))
                }
                Invocation::WebSocketOpen { id, protocol } => {
                    self.track.opens.fetch_add(1, Ordering::AcqRel);
                    ensure!(context.websocket(id)?.protocol() == protocol);
                    self.storage.put_json("opened", &json!(protocol))?;
                    Ok(Output::Done)
                }
                Invocation::WebSocketMessage {
                    id,
                    data: Message::Text(text),
                } if self
                    .storage
                    .get_json("dialed")?
                    .and_then(|dialed| dialed.as_u64())
                    == Some(id) =>
                {
                    // The echo server's frames are recorded, never answered.
                    let mut echoed = self
                        .storage
                        .get_json("echoed")?
                        .unwrap_or_else(|| json!([]));
                    echoed
                        .as_array_mut()
                        .context("echoed frames")?
                        .push(json!(text));
                    self.storage.put_json("echoed", &echoed)?;
                    Ok(Output::Done)
                }
                Invocation::Fetch(_) => {
                    self.track.upgrades.fetch_add(1, Ordering::AcqRel);
                    let pair = context.websocket_pair()?;
                    pair.server
                        .accept_hibernating(&context, vec!["room".into()])?;
                    pair.server.serialize_attachment(
                        &context,
                        &StructuredValue::from_json(json!({"seen": 0}))?,
                    )?;
                    // Leaves only after this upgrade's writes are proven.
                    pair.server.send_text(&context, "welcome")?;
                    Ok(Output::Http(pair.client.into_response(&context, vec![])?))
                }
                Invocation::WebSocketMessage { id, data } => {
                    self.track.messages.fetch_add(1, Ordering::AcqRel);
                    let socket = context.websocket(id)?;
                    let Message::Text(text) = data else {
                        anyhow::bail!("text frames only");
                    };
                    match text.as_str() {
                        "auto" => {
                            context.set_websocket_auto_response(Some((
                                "ping".into(),
                                "pong".into(),
                            )))?;
                            socket.send_text(&context, "auto-set")?;
                        }
                        "count" => {
                            let live = context.websockets(Some("room"))?.len();
                            socket.send_text(&context, format!("sockets:{live}"))?;
                        }
                        "broadcast" => {
                            for peer in context.websockets(Some("room"))? {
                                peer.send_text(&context, "broadcast")?;
                            }
                        }
                        "seen" => {
                            let seen = socket
                                .deserialize_attachment(&context)?
                                .context("attachment")?
                                .to_json()?["seen"]
                                .as_u64()
                                .context("seen")?
                                + 1;
                            socket.serialize_attachment(
                                &context,
                                &StructuredValue::from_json(json!({"seen": seen}))?,
                            )?;
                            socket.send_text(&context, format!("seen:{seen}"))?;
                        }
                        _ => {
                            let count = self
                                .storage
                                .get_json("count")?
                                .and_then(|value| value.as_u64())
                                .unwrap_or(0)
                                + 1;
                            self.storage.put_json("count", &json!(count))?;
                            socket.send_text(&context, format!("{count}:{text}"))?;
                        }
                    }
                    Ok(Output::Done)
                }
                Invocation::WebSocketClose { code, .. } => {
                    self.track.closes.fetch_add(1, Ordering::AcqRel);
                    self.storage.put_json("closed", &json!(code))?;
                    Ok(Output::Done)
                }
                _ => anyhow::bail!("unexpected WebSocket cell invocation"),
            }
        })
    }
}

fn text_response(body: serde_json::Value) -> cellule::engine_api::HttpResponse {
    cellule::engine_api::HttpResponse {
        status: 200,
        headers: vec![("content-type".into(), "application/json".into())],
        body: body.to_string().into_bytes(),
        stream: None,
        websocket: None,
        write_position: None,
        observed_position: None,
    }
}

async fn get(cluster: &ManagedCluster, node: usize, path: &str) -> Result<serde_json::Value> {
    let response = reqwest::Client::builder()
        .no_proxy()
        .timeout(TIMEOUT)
        .build()?
        .get(format!(
            "http://{}{path}",
            cluster.nodes[node].info().public_address
        ))
        .send()
        .await?;
    let status = response.status().as_u16();
    let body = response.text().await?;
    ensure!(status == 200, "{path} returned {status}: {body}");
    Ok(serde_json::from_str(&body)?)
}

async fn upgrade(cluster: &ManagedCluster, node: usize) -> Result<reqwest::Response> {
    Ok(reqwest::Client::builder()
        .no_proxy()
        .timeout(TIMEOUT)
        .build()?
        .get(format!(
            "http://{}/ws",
            cluster.nodes[node].info().public_address
        ))
        .header("connection", "upgrade")
        .header("upgrade", "websocket")
        .header("sec-websocket-version", "13")
        .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
        .send()
        .await?)
}

async fn connect(cluster: &ManagedCluster, node: usize, leader: usize) -> Result<Client> {
    // A frame can arrive after proof but before the preceding callback
    // releases its SQL writer. This single-worker fixture tests transport
    // ownership, so settle that work before issuing the one-shot upgrade.
    let owner = RaftCellsOperator::new(&cluster.hosts[leader]);
    eventually("the opening leader's SQL writer to settle", || {
        owner.resource_usage().sql.is_some_and(|sql| {
            sql.active_cells == 0 && sql.retained_operations == 0 && sql.queued_or_running == 0
        })
    })
    .await?;
    let response = upgrade(cluster, node).await?;
    let status = response.status().as_u16();
    if status != 101 {
        anyhow::bail!("upgrade {status}: {}", response.text().await?);
    }
    let mut socket = WebSocket::after_handshake(response.upgrade().await?, Role::Client);
    socket.set_auto_close(false);
    Ok(socket)
}

async fn frame(socket: &mut Client) -> Result<(OpCode, Vec<u8>)> {
    let frame = cellule::asyncrt::timeout(FRAME_TIMEOUT, socket.read_frame()).await??;
    Ok((frame.opcode, frame.payload.to_vec()))
}

async fn text(socket: &mut Client) -> Result<String> {
    match frame(socket).await? {
        (OpCode::Text, payload) => Ok(String::from_utf8(payload)?),
        (opcode, payload) => anyhow::bail!("expected text, got {opcode:?} {payload:?}"),
    }
}

async fn send(socket: &mut Client, value: &str) -> Result<()> {
    Ok(socket
        .write_frame(Frame::text(value.as_bytes().to_vec().into()))
        .await?)
}

/// The current leader's index in `cluster.hosts`. `members` names each host's
/// member id: a stopped voter leaves the host list, so an index alone no
/// longer names its member.
async fn leader(cluster: &ManagedCluster, members: &[u64]) -> Result<usize> {
    managed_fixture::movement::current_leader(&cluster.hosts, members, cluster.history).await
}

/// The leader can be ready with the other voter alone. Before opening a
/// transport through the chosen follower, require it to have applied the
/// leader's term too. An ambiguous upgrade must never be retried.
async fn opening_route(cluster: &ManagedCluster, members: &[u64]) -> Result<(usize, usize)> {
    cellule::asyncrt::timeout(managed_fixture::LEADER_TIMEOUT, async {
        loop {
            let leader = leader(cluster, members).await?;
            let follower = (leader + 1) % members.len();
            let source = RaftCellsOperator::new(&cluster.hosts[leader]).group(cluster.history)?;
            let ingress =
                RaftCellsOperator::new(&cluster.hosts[follower]).group(cluster.history)?;
            let current = source.status().await?;
            let seen = ingress.status().await?;
            if current.ready
                && current.leader == Some(members[leader])
                && seen.leader == current.leader
                && seen.term == current.term
                && seen.applied.term == current.term
            {
                return Ok::<_, anyhow::Error>((leader, follower));
            }
            cellule::asyncrt::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .context("ingress follower did not apply the opening leader's term")?
}

async fn state(cluster: &ManagedCluster, members: &[u64]) -> Result<serde_json::Value> {
    query(cluster, members, "Get").await
}

async fn query(
    cluster: &ManagedCluster,
    members: &[u64],
    contract: &str,
) -> Result<serde_json::Value> {
    let group = cluster.history;
    let leader = leader(cluster, members).await?;
    let history = cluster.hosts[leader]
        .resolve_cell_history(
            group.cluster,
            group.namespace,
            identity("room")?,
            QueryOptions::default(),
        )
        .await?
        .context("WebSocket cell history")?;
    let cell = cluster.hosts[leader].cell(history)?;
    let result = cell
        .query(
            ProposalId::new([216; 16])?,
            &cell.contract(contract)?,
            vec![],
            QueryOptions {
                consistency: QueryConsistency::Linearizable,
                ..Default::default()
            },
        )
        .await?;
    Ok(serde_json::from_slice(&result.result)?)
}

async fn dial_state(cluster: &ManagedCluster, members: &[u64]) -> Result<serde_json::Value> {
    query(cluster, members, "Dial").await
}

fn identity(name: &str) -> Result<CellId> {
    let namespace = cellule_native::cell_id::Namespace::new(
        "SocketCell",
        format!("cells:v1:{}:{SCRIPT}:SocketCell", SCRIPT.len()),
    );
    Ok(CellId::new(namespace.id_from_name(name).scope())?)
}

async fn eventually(what: &str, mut ready: impl FnMut() -> bool) -> Result<()> {
    cellule::asyncrt::timeout(TIMEOUT, async {
        while !ready() {
            cellule::asyncrt::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .with_context(|| format!("timed out waiting for {what}"))
}

/// A callback's in-memory side effect precedes its command's commit. Wait for
/// the durable state itself, which a failed or rolled-back command never reaches.
async fn durable(
    cluster: &ManagedCluster,
    members: &[u64],
    expected: serde_json::Value,
) -> Result<()> {
    durable_within(cluster, members, expected, TIMEOUT).await
}

async fn durable_within(
    cluster: &ManagedCluster,
    members: &[u64],
    expected: serde_json::Value,
    within: Duration,
) -> Result<()> {
    let mut last = serde_json::Value::Null;
    let reached = cellule::asyncrt::timeout(within, async {
        loop {
            last = state(cluster, members).await?;
            if last == expected {
                return Ok::<_, anyhow::Error>(());
            }
            cellule::asyncrt::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    match reached {
        Ok(result) => result,
        Err(_) => anyhow::bail!("durable WebSocket state: {last}"),
    }
}

async fn wait_for_leader(cluster: &ManagedCluster, members: &[u64], expected: usize) -> Result<()> {
    cellule::asyncrt::timeout(TIMEOUT, async {
        while leader(cluster, members).await? != expected {
            cellule::asyncrt::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

async fn transfer(
    cluster: &ManagedCluster,
    members: &[u64],
    leader: usize,
    target: usize,
) -> Result<()> {
    let group = cluster.history;
    let status = RaftCellsOperator::new(&cluster.hosts[leader])
        .group(group)?
        .replication_status(TIMEOUT)
        .await?;
    RaftCellsOperator::new(&cluster.hosts[leader])
        .group(group)?
        .transfer_leadership(
            LeadershipTransfer {
                target: MemberId::new(members[target])?,
                expected_term: status.term,
                expected_revision: status.membership_revision,
            },
            TIMEOUT,
        )
        .await?;
    wait_for_leader(cluster, members, target).await
}

/// Stop one voter. Its process, and every transport it owns, is gone.
async fn stop(cluster: &mut ManagedCluster, members: &mut Vec<u64>, index: usize) -> Result<()> {
    let node = cluster.nodes.remove(index);
    let host = cluster.hosts.remove(index);
    members.remove(index);
    let outcome = node.shutdown(ShutdownMode::Preserve).await?;
    ensure!(
        matches!(outcome, NodeOutcome::Stopped(_)),
        "owner shutdown: {outcome:?}"
    );
    RaftCellsOperator::new(&host).close().await?;
    Ok(())
}

/// Wait until the dial query reports `expected`.
async fn dialed_state(
    cluster: &ManagedCluster,
    members: &[u64],
    expected: serde_json::Value,
) -> Result<()> {
    let mut last = serde_json::Value::Null;
    let reached = cellule::asyncrt::timeout(TIMEOUT, async {
        loop {
            last = dial_state(cluster, members).await?;
            if last == expected {
                return Ok::<_, anyhow::Error>(());
            }
            cellule::asyncrt::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    match reached {
        Ok(result) => result,
        Err(_) => anyhow::bail!("dialed WebSocket state: {last}"),
    }
}

/// The current leader dials an external server through ingress on `via`. Its
/// process owns the session, which reports its open before the peer's earlier
/// greeting. Polled endpoints refuse.
async fn dial(cluster: &ManagedCluster, members: &[u64], track: &Track, via: usize) -> Result<()> {
    ensure!(
        get(cluster, via, "/polled").await?
            == json!({"accept": true, "accept_polled": true, "accept_websocket": true}),
        "polled endpoints were not refused"
    );
    ensure!(get(cluster, via, "/dial").await? == json!({"dialed": true}));
    dialed_state(
        cluster,
        members,
        json!({"opened": "echo.v1", "echoed": ["server hello", "cell hello"]}),
    )
    .await?;
    ensure!(track.opens.load(Ordering::Acquire) == 1);
    // A committed event can still await its proof under an S3 minimum. A
    // later durable write returns only after that proof, so no event of the
    // session is in flight when leadership moves.
    ensure!(get(cluster, via, "/sync").await? == json!({"synced": true}));
    Ok(())
}

/// After a leader move the dialing process still owns its connection: the new
/// leader's output reaches it, and the peer's reply returns as an event.
async fn dialed_after_move(
    cluster: &ManagedCluster,
    members: &[u64],
    track: &Track,
    via: usize,
) -> Result<()> {
    ensure!(get(cluster, via, "/dial-send").await? == json!({"sent": true}));
    dialed_state(
        cluster,
        members,
        json!({
            "opened": "echo.v1",
            "echoed": ["server hello", "cell hello", "after move"],
        }),
    )
    .await
    .context("the dialing process kept its connection across the move")?;
    ensure!(
        track.opens.load(Ordering::Acquire) == 1,
        "a leader move reopened the dialed session"
    );
    Ok(())
}

type Stamps = serde_json::Map<String, serde_json::Value>;

async fn stamps(cluster: &ManagedCluster, via: usize) -> Result<Stamps> {
    get(cluster, via, "/stamps")
        .await?
        .as_object()
        .cloned()
        .context("auto-response stamps")
}

/// Wait until the leader knows a newer auto-response time for every session
/// in `before`.
async fn renewed(cluster: &ManagedCluster, via: usize, before: &Stamps) -> Result<()> {
    let newer = |now: &Stamps| {
        before.iter().all(|(id, old)| {
            match (old.as_f64(), now.get(id).and_then(|time| time.as_f64())) {
                (_, None) => false,
                (None, Some(_)) => true,
                (Some(old), Some(new)) => new > old,
            }
        })
    };
    let mut last = Stamps::new();
    let reached = cellule::asyncrt::timeout(RENEWAL_TIMEOUT, async {
        loop {
            last = stamps(cluster, via).await?;
            if newer(&last) {
                return Ok::<_, anyhow::Error>(());
            }
            cellule::asyncrt::sleep(Duration::from_millis(200)).await;
        }
    })
    .await;
    match reached {
        Ok(result) => result,
        Err(_) => anyhow::bail!("auto-response times were not renewed: {before:?} -> {last:?}"),
    }
}

async fn sessions(cluster: &mut ManagedCluster, track: &Track) -> Result<()> {
    let mut members: Vec<u64> = (1..=cluster.hosts.len() as u64).collect();
    let (leader, follower) = opening_route(cluster, &members).await?;
    let other = (leader + 2) % 3;

    // A follower's ingress owns the transport; the leader runs the handler
    // and delivers the open and its welcome frame to the follower's process.
    let mut a = connect(cluster, follower, leader)
        .await
        .context("follower-owned upgrade")?;
    ensure!(text(&mut a).await? == "welcome");
    send(&mut a, "hello").await?;
    ensure!(text(&mut a).await? == "1:hello");
    send(&mut a, "seen").await?;
    ensure!(text(&mut a).await? == "seen:1", "accepted attachment");

    let mut b = connect(cluster, leader, leader)
        .await
        .context("leader-owned upgrade")?;
    ensure!(text(&mut b).await? == "welcome");
    send(&mut b, "count").await?;
    ensure!(text(&mut b).await? == "sockets:2");
    send(&mut b, "broadcast").await?;
    ensure!(text(&mut a).await? == "broadcast", "remote owner delivery");
    ensure!(text(&mut b).await? == "broadcast", "local owner delivery");

    send(&mut a, "auto").await?;
    ensure!(text(&mut a).await? == "auto-set");
    let messages = track.messages.load(Ordering::Acquire);
    send(&mut a, "ping").await?;
    ensure!(text(&mut a).await? == "pong");
    ensure!(
        track.messages.load(Ordering::Acquire) == messages,
        "an auto-response invoked the cell"
    );

    // The leader dials an external server; that process owns the session.
    dial(cluster, &members, track, follower)
        .await
        .context("dialed session")?;

    // A leader move moves no session: every transport stays open, and the new
    // leader's output reaches each owner with its higher term.
    transfer(cluster, &members, leader, other).await?;
    send(&mut a, "seen").await?;
    ensure!(
        text(&mut a).await? == "seen:2",
        "the attachment survived the leader move"
    );
    send(&mut b, "count").await?;
    ensure!(
        text(&mut b).await? == "sockets:2",
        "a leader move dropped a session"
    );
    send(&mut a, "broadcast").await?;
    ensure!(text(&mut a).await? == "broadcast");
    ensure!(
        text(&mut b).await? == "broadcast",
        "the former leader's process still owns its session"
    );
    send(&mut a, "ping").await?;
    ensure!(
        text(&mut a).await? == "pong",
        "the owner kept the replicated pair"
    );

    // Renewals report owners' auto-response times to the new leader without
    // a command. An auto-response invokes nothing, so only a renewal or a
    // lease probe can carry a remote owner's time.
    let via = self::leader(cluster, &members).await?;
    for round in 0..2 {
        let before = stamps(cluster, via).await?;
        ensure!(before.len() == 2, "room sessions: {before:?}");
        send(&mut a, "ping").await?;
        ensure!(text(&mut a).await? == "pong");
        send(&mut b, "ping").await?;
        ensure!(text(&mut b).await? == "pong");
        renewed(cluster, via, &before)
            .await
            .with_context(|| format!("renewal round {round}"))?;
    }
    dialed_after_move(cluster, &members, track, follower)
        .await
        .context("dialed session after the move")?;

    b.write_frame(Frame::close(1000, b"bye")).await?;
    eventually("the client close callback", || {
        track.closes.load(Ordering::Acquire) == 1
    })
    .await?;
    durable(cluster, &members, json!({"count": 1, "closed": 1000})).await?;

    // Losing the owner process ends its transport. The current leader
    // reports the loss through the session's close callback.
    stop(cluster, &mut members, follower).await?;
    match frame(&mut a).await {
        Ok((OpCode::Close, _)) | Err(_) => (),
        Ok((opcode, payload)) => {
            anyhow::bail!("a stopped owner's session stayed open: {opcode:?} {payload:?}")
        }
    }
    durable_within(
        cluster,
        &members,
        json!({"count": 1, "closed": 1006}),
        LOSS_TIMEOUT,
    )
    .await
    .context("the lost owner's close callback")?;
    ensure!(track.closes.load(Ordering::Acquire) == 2);

    // A linearizable read can see the close before its S3 proof. Order a
    // durable command behind it before issuing the single reconnect.
    let leader = self::leader(cluster, &members).await?;
    ensure!(get(cluster, leader, "/sync").await? == json!({"synced": true}));
    let group = RaftCellsOperator::new(&cluster.hosts[leader]).group(cluster.history)?;
    let before = group.status().await?;
    let mut c = match connect(cluster, leader, leader).await {
        Ok(client) => client,
        // The server refuses an upgrade on purpose if its leader changes.
        Err(error) => {
            let after = group.status().await?;
            return Err(error.context(format!(
                "reconnect through the leader in {:?}; now member {:?} leads in {:?}",
                before.term, after.leader, after.term
            )));
        }
    };
    ensure!(text(&mut c).await? == "welcome");
    send(&mut c, "count").await?;
    ensure!(
        text(&mut c).await? == "sockets:1",
        "a lost session remained listed"
    );
    send(&mut c, "next").await?;
    ensure!(text(&mut c).await? == "2:next");
    c.write_frame(Frame::close(1000, b"done")).await?;
    eventually("the reconnected close callback", || {
        track.closes.load(Ordering::Acquire) == 3
    })
    .await?;
    durable(cluster, &members, json!({"count": 2, "closed": 1000})).await?;
    ensure!(
        track.upgrades.load(Ordering::Acquire) == 3,
        "upgrades ran more than once per accepted session"
    );
    Ok(())
}

/// Public ingress for the scenario: the node's native listener, or the same
/// embedded ingress mounted in an application-owned Axum router.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Ingress {
    Native,
    Axum,
}

async fn event_stream(cluster: &ManagedCluster) -> Result<()> {
    let members = [1, 2, 3];
    let (leader, ingress) = opening_route(cluster, &members).await?;
    let next = (leader + 2) % members.len();
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(TIMEOUT)
        .build()?;
    let mut stream = client
        .get(format!(
            "http://{}/sse/open",
            cluster.nodes[ingress].info().public_address
        ))
        .header("accept", "text/event-stream")
        .send()
        .await?
        .error_for_status()?;
    ensure!(stream.headers()["content-type"] == "text/event-stream");
    ensure!(!stream.headers().contains_key("content-length"));
    let mut data = Vec::new();
    while !data.ends_with(b"\n\n") {
        data.extend_from_slice(&stream.chunk().await?.context("stream ended at opening")?);
    }
    ensure!(data == b"data: welcome\n\n");

    transfer(cluster, &members, leader, next).await?;
    ensure!(get(cluster, next, "/sse/send").await? == json!(true));
    data.clear();
    while let Some(chunk) = stream.chunk().await? {
        data.extend_from_slice(&chunk);
    }
    ensure!(data == b"data: after\ndata: move\n\n");
    Ok(())
}

async fn run(
    rooted: bool,
    minimum: Durability,
    ingress: Ingress,
    store: Arc<catalog_fault::Store>,
    sse: bool,
) -> Result<()> {
    let track = Arc::new(Track::default());
    let echo = echo_server().await?;
    let echo_url = echo.url.clone();
    let class = RaftClass::new("SocketCell", 1, [211; 32])?
        .initializer([212; 32], |_, tx| {
            tx.storage()?.put_json("count", &json!(0))
        })?
        .cell_fetch([214; 32])?
        .durable_callbacks()?
        .cell_websockets()?
        .query("Get", [215; 32], |q, _| {
            Ok(serde_json::to_vec(&json!({
                "count": q.storage().get_json("count")?,
                "closed": q.storage().get_json("closed")?,
            }))?)
        })?
        .query("Dial", [216; 32], |q, _| {
            Ok(serde_json::to_vec(&json!({
                "opened": q.storage().get_json("opened")?,
                "echoed": q.storage().get_json("echoed")?,
            }))?)
        })?;
    let class = if sse { class.cell_sse()? } else { class };
    let cell_track = track.clone();
    let application = Arc::new(
        Registry::new(|context, invocation| {
            Box::pin(async move {
                ensure!(context.identity().is_none());
                let Invocation::Fetch(incoming) = invocation else {
                    anyhow::bail!("public HTTP required")
                };
                // Forward the opening handshake unchanged; the cell's 101 keeps
                // its shared-group session through the ordinary response.
                let path = incoming
                    .url
                    .split_once("://")
                    .map_or(incoming.url.as_str(), |(_, rest)| {
                        rest.find('/').map_or("/", |start| &rest[start..])
                    })
                    .to_owned();
                let response = context
                    .namespace("CELLS")?
                    .get_by_name("room")
                    .fetch(
                        &context,
                        Request {
                            method: incoming.method.clone(),
                            url: format!("https://cellule.test{path}"),
                            headers: incoming.headers.clone(),
                            body: RequestBody::Bytes(Vec::new().into()),
                            entrypoint: None,
                        },
                    )
                    .await?;
                Ok(Output::Http(response))
            })
        })
        .raft_cell(class, move |context, _| {
            Ok(Arc::new(SocketCell {
                storage: context.storage()?,
                track: cell_track.clone(),
                echo: echo_url.clone(),
            }))
        })?,
    );
    let mut declared = configuration::options(SCRIPT);
    declared.do_classes = vec!["SocketCell".into()];
    declared.bindings = vec![("CELLS".into(), "SocketCell".into())];
    application.validate_deployment(&configuration::deployment(declared.clone()))?;
    let mut fixture = Fixture::with_definition_policies(
        rooted,
        vec![(application.resolve_raft_class("SocketCell")?, minimum)],
        application,
        store,
    )
    .await?;
    fixture.configuration = Some(declared);
    fixture.sql_workers = 1;
    let http =
        (ingress == Ingress::Axum).then(|| Arc::new(managed_fixture::http::Owner::default()));
    fixture.external_http = http.clone();
    let mut cluster = Box::pin(ManagedCluster::start_with_applications(
        fixture,
        &[],
        ArchiveSetup::Initialized,
        false,
        None,
        FirstGroupSetup::Normal,
    ))
    .await?;
    let domain = cluster.fixtures[0].domain.clone();
    let work = domain
        .run(async {
            named_service::grant(&cluster).await?;
            if sse {
                event_stream(&cluster).await
            } else {
                sessions(&mut cluster, &track).await
            }
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(std::convert::identity);
    let joined =
        managed_fixture::close_group_nodes(std::mem::take(&mut cluster.nodes), &cluster.hosts)
            .await;
    let closed = match http {
        Some(http) => http.close().await,
        None => Ok(()),
    };
    if work.is_err() || joined.is_err() || closed.is_err() {
        for root in std::mem::take(&mut cluster.roots) {
            eprintln!("retained shared WebSocket disk: {}", root.keep().display());
        }
    }
    domain.shutdown().await;
    drop(echo);
    work?;
    joined?;
    closed
}

/// All four image-mode and durability-minimum configurations through one
/// ingress, against the in-memory store or an isolated real RustFS.
pub(super) async fn qualify(ingress: Ingress, real_rustfs: bool) -> Result<()> {
    qualify_protocol(ingress, real_rustfs, false).await
}

pub(super) async fn qualify_sse(real_rustfs: bool) -> Result<()> {
    qualify_protocol(Ingress::Native, real_rustfs, true).await
}

async fn qualify_protocol(ingress: Ingress, real_rustfs: bool, sse: bool) -> Result<()> {
    let protocol = if sse { "SSE" } else { "WebSocket" };
    let mut failures = Vec::new();
    for rooted in [false, true] {
        for minimum in [Durability::Quorum, Durability::S3] {
            let store = if real_rustfs {
                Arc::new(catalog_fault::Store::around(rustfs::store(
                    if minimum == Durability::S3 {
                        "websocket-sessions-s3"
                    } else {
                        "websocket-sessions-quorum"
                    },
                    rooted,
                )?))
            } else {
                Arc::new(catalog_fault::Store::default())
            };
            match Box::pin(run(rooted, minimum, ingress, store, sse)).await {
                Ok(()) => eprintln!(
                    "shared {protocol} {ingress:?} extents={rooted} minimum={minimum:?}: PASS"
                ),
                Err(error) => {
                    eprintln!(
                        "shared {protocol} {ingress:?} extents={rooted} minimum={minimum:?}: FAILED: {error:?}"
                    );
                    failures.push(error);
                }
            }
        }
    }
    let count = failures.len();
    match failures.into_iter().next() {
        None => Ok(()),
        Some(error) => Err(error.context(format!(
            "{count} of four shared {protocol} configurations failed"
        ))),
    }
}
