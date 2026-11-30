// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Shared-group WebSocket sessions through ordinary public native ingress.
//! The ingress process that holds a transport owns its session, so sessions
//! survive leader moves; see
//! `docs/design/multi-raft/cell-groups/websocket-sessions.md`.

use super::*;
use cellar::engine_api::RequestBody;
use cellar::sdk::websocket::Message;
use cellar::sdk::{NodeOutcome, Request, ShutdownMode};
use cellar_native::clone::StructuredValue;
use fastwebsockets::{Frame, OpCode, Role, WebSocket};

const SCRIPT: &str = "cell-websocket-service";
const FRAME_TIMEOUT: Duration = Duration::from_secs(10);
/// Three failed lease probes at a 10 second interval, plus scheduling slack.
const LOSS_TIMEOUT: Duration = Duration::from_secs(90);

type Client = WebSocket<reqwest::Upgraded>;

#[derive(Default)]
struct Track {
    upgrades: AtomicUsize,
    messages: AtomicUsize,
    closes: AtomicUsize,
}

struct SocketCell {
    storage: Storage,
    track: Arc<Track>,
}

impl Cell for SocketCell {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            match invocation {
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

async fn connect(cluster: &ManagedCluster, node: usize) -> Result<Client> {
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
    let frame = cellar::asyncrt::timeout(FRAME_TIMEOUT, socket.read_frame()).await??;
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

async fn state(cluster: &ManagedCluster) -> Result<serde_json::Value> {
    let group = cluster.history;
    let leader = managed_fixture::leader(&cluster.hosts, group).await?;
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
            &cell.contract("Get")?,
            vec![],
            QueryOptions {
                consistency: QueryConsistency::Linearizable,
                ..Default::default()
            },
        )
        .await?;
    Ok(serde_json::from_slice(&result.result)?)
}

fn identity(name: &str) -> Result<CellId> {
    let namespace = cellar_native::cell_id::Namespace::new(
        "SocketCell",
        format!("cells:v1:{}:{SCRIPT}:SocketCell", SCRIPT.len()),
    );
    Ok(CellId::new(namespace.id_from_name(name).scope())?)
}

async fn eventually(what: &str, mut ready: impl FnMut() -> bool) -> Result<()> {
    cellar::asyncrt::timeout(TIMEOUT, async {
        while !ready() {
            cellar::asyncrt::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .with_context(|| format!("timed out waiting for {what}"))
}

/// A callback's in-memory side effect precedes its command's commit. Wait for
/// the durable state itself, which a failed or rolled-back command never reaches.
async fn durable(cluster: &ManagedCluster, expected: serde_json::Value) -> Result<()> {
    durable_within(cluster, expected, TIMEOUT).await
}

async fn durable_within(
    cluster: &ManagedCluster,
    expected: serde_json::Value,
    within: Duration,
) -> Result<()> {
    let mut last = serde_json::Value::Null;
    let reached = cellar::asyncrt::timeout(within, async {
        loop {
            last = state(cluster).await?;
            if last == expected {
                return Ok::<_, anyhow::Error>(());
            }
            cellar::asyncrt::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    match reached {
        Ok(result) => result,
        Err(_) => anyhow::bail!("durable WebSocket state: {last}"),
    }
}

async fn wait_for_leader(cluster: &ManagedCluster, expected: usize) -> Result<()> {
    let group = cluster.history;
    cellar::asyncrt::timeout(TIMEOUT, async {
        while managed_fixture::leader(&cluster.hosts, group).await? != expected {
            cellar::asyncrt::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

async fn transfer(cluster: &ManagedCluster, leader: usize, target: usize) -> Result<()> {
    let group = cluster.history;
    let status = cluster.hosts[leader]
        .group(group)?
        .replication_status(TIMEOUT)
        .await?;
    cluster.hosts[leader]
        .group(group)?
        .transfer_leadership(
            LeadershipTransfer {
                target: MemberId::new(target as u64 + 1)?,
                expected_term: status.term,
                expected_revision: status.membership_revision,
            },
            TIMEOUT,
        )
        .await?;
    wait_for_leader(cluster, target).await
}

/// Stop one voter. Its process, and every transport it owns, is gone.
async fn stop(cluster: &mut ManagedCluster, index: usize) -> Result<()> {
    let node = cluster.nodes.remove(index);
    let host = cluster.hosts.remove(index);
    let outcome = node.shutdown(ShutdownMode::Preserve).await?;
    ensure!(
        matches!(outcome, NodeOutcome::Stopped(_)),
        "owner shutdown: {outcome:?}"
    );
    host.close().await?;
    Ok(())
}

async fn sessions(cluster: &mut ManagedCluster, track: &Track) -> Result<()> {
    let group = cluster.history;
    let leader = managed_fixture::leader(&cluster.hosts, group).await?;
    let follower = (leader + 1) % 3;
    let other = (leader + 2) % 3;

    // A follower's ingress owns the transport; the leader runs the handler
    // and delivers the open and its welcome frame to the follower's process.
    let mut a = connect(cluster, follower)
        .await
        .context("follower-owned upgrade")?;
    ensure!(text(&mut a).await? == "welcome");
    send(&mut a, "hello").await?;
    ensure!(text(&mut a).await? == "1:hello");
    send(&mut a, "seen").await?;
    ensure!(text(&mut a).await? == "seen:1", "accepted attachment");

    let mut b = connect(cluster, leader)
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

    // A leader move moves no session: both transports stay open, and the new
    // leader's output reaches each owner with its higher term.
    transfer(cluster, leader, other).await?;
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

    b.write_frame(Frame::close(1000, b"bye")).await?;
    eventually("the client close callback", || {
        track.closes.load(Ordering::Acquire) == 1
    })
    .await?;
    durable(cluster, json!({"count": 1, "closed": 1000})).await?;

    // Losing the owner process ends its transport. The current leader
    // reports the loss through the session's close callback.
    stop(cluster, follower).await?;
    match frame(&mut a).await {
        Ok((OpCode::Close, _)) | Err(_) => (),
        Ok((opcode, payload)) => {
            anyhow::bail!("a stopped owner's session stayed open: {opcode:?} {payload:?}")
        }
    }
    durable_within(cluster, json!({"count": 1, "closed": 1006}), LOSS_TIMEOUT)
        .await
        .context("the lost owner's close callback")?;
    ensure!(track.closes.load(Ordering::Acquire) == 2);

    // A reconnect through a surviving node lists only live sessions.
    let leader = managed_fixture::leader(&cluster.hosts, group).await?;
    let mut c = connect(cluster, leader).await.context("reconnect")?;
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
    durable(cluster, json!({"count": 2, "closed": 1000})).await?;
    ensure!(
        track.upgrades.load(Ordering::Acquire) == 3,
        "upgrades ran more than once per accepted session"
    );
    Ok(())
}

async fn run(rooted: bool, minimum: Durability) -> Result<()> {
    let track = Arc::new(Track::default());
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
        })?;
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
                let response = context
                    .namespace("CELLS")?
                    .get_by_name("room")
                    .fetch(
                        &context,
                        Request {
                            method: incoming.method.clone(),
                            url: "https://cellar.test/ws".into(),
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
        Arc::new(catalog_fault::Store::default()),
    )
    .await?;
    fixture.configuration = Some(declared);
    fixture.sql_workers = 1;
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
            sessions(&mut cluster, &track).await
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(std::convert::identity);
    let joined =
        managed_fixture::close_group_nodes(std::mem::take(&mut cluster.nodes), &cluster.hosts)
            .await;
    if work.is_err() || joined.is_err() {
        for root in std::mem::take(&mut cluster.roots) {
            eprintln!("retained shared WebSocket disk: {}", root.keep().display());
        }
    }
    domain.shutdown().await;
    work?;
    joined
}

pub(super) async fn qualify() -> Result<()> {
    let mut failures = Vec::new();
    for rooted in [false, true] {
        for minimum in [Durability::Quorum, Durability::S3] {
            match Box::pin(run(rooted, minimum)).await {
                Ok(()) => eprintln!("shared WebSocket extents={rooted} minimum={minimum:?}: PASS"),
                Err(error) => {
                    eprintln!(
                        "shared WebSocket extents={rooted} minimum={minimum:?}: FAILED: {error:?}"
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
            "{count} of four shared WebSocket configurations failed"
        ))),
    }
}
