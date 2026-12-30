// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Shared-group TCP sockets through the ordinary SDK, auxiliary API
//! increment 4. The invocation owns each transport: sends follow the source
//! proof of its preceding writes, and the transport closes when the invocation
//! ends or its fence changes.
use super::*;
use cellule::raft::hosting::RaftCellsOperator;
use cellule::sdk::sockets::{Socket, SocketOptions};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const SCRIPT: &str = "shared-sockets";
const CLASS: &str = "Sockets";

/// What the TCP peer observed, by connection in accept order.
#[derive(Default)]
struct Peer {
    accepted: AtomicUsize,
    received: Mutex<Vec<(usize, Vec<u8>)>>,
    closed: Mutex<Vec<usize>>,
    /// Lets a `park` exchange answer.
    release: Notify,
    changed: Notify,
}

impl Peer {
    fn received(&self, token: &[u8]) -> Option<usize> {
        self.received
            .lock()
            .unwrap()
            .iter()
            .find(|(_, bytes)| bytes.starts_with(token))
            .map(|(connection, _)| *connection)
    }

    fn closed(&self, connection: usize) -> bool {
        self.closed.lock().unwrap().contains(&connection)
    }

    fn count(&self, token: &[u8]) -> usize {
        self.received
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, bytes)| bytes.starts_with(token))
            .count()
    }

    fn all_closed(&self) -> bool {
        self.closed.lock().unwrap().len() == self.accepted.load(Ordering::Acquire)
    }
}

/// Echo every read back, except that `park` waits for a release first and
/// `hang` is never answered. Each connection's end of stream is recorded.
async fn serve(listener: tokio::net::TcpListener, peer: Arc<Peer>) -> Result<()> {
    loop {
        let (mut stream, _) = listener.accept().await?;
        let connection = peer.accepted.fetch_add(1, Ordering::AcqRel);
        peer.changed.notify_waiters();
        let peer = peer.clone();
        let connection_task = cellule::asyncrt::spawn(async move {
            let mut buffer = [0; 1024];
            loop {
                let count = stream.read(&mut buffer).await.unwrap_or_default();
                if count == 0 {
                    peer.closed.lock().unwrap().push(connection);
                    peer.changed.notify_waiters();
                    return;
                }
                let bytes = buffer[..count].to_vec();
                peer.received
                    .lock()
                    .unwrap()
                    .push((connection, bytes.clone()));
                peer.changed.notify_waiters();
                if bytes.starts_with(b"hang") {
                    continue;
                }
                if bytes.starts_with(b"park") {
                    peer.release.notified().await;
                }
                if stream.write_all(&bytes).await.is_err() {
                    peer.closed.lock().unwrap().push(connection);
                    peer.changed.notify_waiters();
                    return;
                }
            }
        });
        connection_task.detach();
    }
}

/// Wait, within the host bound, until the peer observes `ready`.
async fn eventually(peer: &Peer, ready: impl Fn(&Peer) -> bool) -> Result<()> {
    cellule::asyncrt::timeout(TIMEOUT, async {
        loop {
            let changed = peer.changed.notified();
            if ready(peer) {
                return;
            }
            let _ = cellule::asyncrt::timeout(Duration::from_millis(50), changed).await;
        }
    })
    .await
    .map_err(|_| anyhow::anyhow!("TCP peer observation timed out"))
}

#[derive(Default)]
struct Control {
    probes: AtomicUsize,
}

struct Sockets {
    storage: Storage,
    control: Arc<Control>,
    /// A socket kept past the invocation that opened it.
    held: Mutex<Option<Socket>>,
}

/// Write `token`, then read back as many bytes.
async fn exchange(context: &Context, socket: &Socket, token: &[u8]) -> Result<Vec<u8>> {
    let writer = socket.writable.get_writer()?;
    writer.write(context, token.to_vec()).await?;
    writer.release_lock();
    let reader = socket.readable.get_reader()?;
    let mut echoed = Vec::new();
    while echoed.len() < token.len() {
        let chunk = reader.read(context).await?;
        ensure!(!chunk.is_empty(), "the peer closed before it answered");
        echoed.extend(chunk);
    }
    reader.release_lock();
    Ok(echoed)
}

impl Cell for Sockets {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::CellRpc {
                method,
                args: RpcData::Json(args),
            } = invocation
            else {
                anyhow::bail!("unexpected invocation");
            };
            let args: serde_json::Value = serde_json::from_str(&args)?;
            let address = args["address"].as_str().unwrap_or_default().to_owned();
            let value = match method.as_str() {
                "Echo" => {
                    // The dial and the write follow the proof of this write.
                    self.storage.put_json("before-echo", &json!(true))?;
                    let socket = context.connect(address.as_str(), SocketOptions::default())?;
                    let opened = socket.opened().await?;
                    ensure!(opened.remote_address.is_some(), "no remote address");
                    let echoed = exchange(&context, &socket, b"echo").await?;
                    socket.close(&context).await?;
                    socket.closed().await?;
                    let echoed = String::from_utf8(echoed)?;
                    self.storage.put_json("echoed", &json!(echoed))?;
                    json!(echoed)
                }
                "Hold" => {
                    let socket = context.connect(address.as_str(), SocketOptions::default())?;
                    let echoed = exchange(&context, &socket, b"held").await?;
                    *self.held.lock().unwrap() = Some(socket);
                    json!(String::from_utf8(echoed)?)
                }
                "Reuse" => {
                    let socket = self.held.lock().unwrap().take().context("no held socket")?;
                    let refused = socket
                        .writable
                        .get_writer()?
                        .write(&context, b"late".to_vec())
                        .await
                        .err()
                        .context("a socket wrote after its invocation ended")?;
                    // The end of the invocation that opened it closed it.
                    socket.closed().await?;
                    json!(refused.to_string())
                }
                "Park" => {
                    let socket = context.connect(address.as_str(), SocketOptions::default())?;
                    json!(String::from_utf8(
                        exchange(&context, &socket, b"park").await?
                    )?)
                }
                "Fenced" => {
                    let socket = context.connect(address.as_str(), SocketOptions::default())?;
                    exchange(&context, &socket, b"hang").await?;
                    anyhow::bail!("an unanswered exchange returned")
                }
                "Probe" => {
                    self.control.probes.fetch_add(1, Ordering::AcqRel);
                    json!("probe")
                }
                _ => anyhow::bail!("unknown sockets method {method}"),
            };
            Ok(Output::Rpc(RpcData::Json(value.to_string())))
        })
    }
}

fn identity(name: &str) -> Result<CellId> {
    let namespace = cellule_native::cell_id::Namespace::new(
        CLASS,
        format!("cells:v1:{}:{SCRIPT}:{CLASS}", SCRIPT.len()),
    );
    Ok(CellId::new(namespace.id_from_name(name).scope())?)
}

/// Each call has its own client, so an expected failure leaves no sequence
/// gap for a later call.
async fn call(
    cell: &RaftCellHandle,
    method: &str,
    input: serde_json::Value,
    client: u8,
    timeout: Duration,
    minimum: Durability,
) -> Result<serde_json::Value> {
    let mut options = interleaving::command(client, 1, minimum)?;
    options.timeout = timeout;
    let receipt = cell
        .command(
            &cell.contract(method)?,
            input.to_string().into_bytes(),
            options,
        )
        .await
        .with_context(|| format!("sockets {method}"))?;
    ensure!(receipt.durability >= minimum);
    Ok(serde_json::from_slice(&receipt.result)?)
}

async fn read(cell: &RaftCellHandle, key: &str, id: u8) -> Result<serde_json::Value> {
    let result = cell
        .query(
            ProposalId::new([id; 16])?,
            &cell.contract("Read")?,
            key.as_bytes().to_vec(),
            QueryOptions {
                consistency: QueryConsistency::Linearizable,
                ..Default::default()
            },
        )
        .await?;
    Ok(serde_json::from_slice(&result.result)?)
}

async fn leader(cluster: &ManagedCluster, members: &[u64]) -> Result<usize> {
    managed_fixture::movement::current_leader(&cluster.hosts, members, cluster.history).await
}

async fn transfer(cluster: &ManagedCluster, members: &[u64], from: usize, to: usize) -> Result<()> {
    let group = RaftCellsOperator::new(&cluster.hosts[from]).group(cluster.history)?;
    let status = group.replication_status(TIMEOUT).await?;
    group
        .transfer_leadership(
            LeadershipTransfer {
                target: MemberId::new(members[to])?,
                expected_term: status.term,
                expected_revision: status.membership_revision,
            },
            TIMEOUT,
        )
        .await?;
    cellule::asyncrt::timeout(TIMEOUT, async {
        while leader(cluster, members).await? != to {
            cellule::asyncrt::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

async fn run(rooted: bool, minimum: Durability, store: Arc<catalog_fault::Store>) -> Result<()> {
    let control = Arc::new(Control::default());
    let mut class = RaftClass::new(CLASS, 1, [211; 32])?
        .initializer([212; 32], |_, tx| {
            tx.storage()?.put_json("init", &json!(true))
        })?
        .query("Read", [213; 32], |query, input| {
            let key = std::str::from_utf8(input)?;
            Ok(serde_json::to_vec(
                &query.storage().get_json(key)?.unwrap_or(json!(null)),
            )?)
        })?;
    for (i, method) in ["Echo", "Hold", "Reuse", "Park", "Fenced", "Probe"]
        .iter()
        .enumerate()
    {
        class = class.json_cell_rpc(*method, [214 + i as u8; 32])?;
    }
    let observed = control.clone();
    let application = Arc::new(
        Registry::new(|_, _| Box::pin(async { Ok(Output::Done) })).raft_cell(
            class,
            move |context, _| {
                Ok(Arc::new(Sockets {
                    storage: context.storage()?,
                    control: observed.clone(),
                    held: Mutex::new(None),
                }))
            },
        )?,
    );
    let mut declared = configuration::options(SCRIPT);
    declared.do_classes = vec![CLASS.into()];
    application.validate_deployment(&configuration::deployment(declared.clone()))?;
    let mut fixture = Fixture::with_application(rooted, CLASS, application, store.clone()).await?;
    fixture.configuration = Some(declared);
    fixture.sql_workers = 1;
    let domain = fixture.domain.clone();
    let mut cluster = Box::pin(ManagedCluster::start_with_applications(
        fixture,
        &[],
        ArchiveSetup::Initialized,
        false,
        None,
        FirstGroupSetup::Normal,
    ))
    .await?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = json!({"address": listener.local_addr()?.to_string()});
    let peer = Arc::new(Peer::default());
    let server = domain.spawn(serve(listener, peer.clone()))?;
    let work = domain
        .run(async {
            let members: Vec<u64> = (1..=cluster.hosts.len() as u64).collect();
            let first = leader(&cluster, &members).await?;
            let history = CellHistory {
                cluster: cluster.history.cluster,
                namespace: cluster.history.namespace,
                cell: identity("client")?,
                incarnation: IncarnationId::new([221; 16])?,
            };
            let cell = cluster.hosts[first].cell(history.clone())?;
            cell.enroll(
                CellEnrollmentRequest {
                    creation: ProposalId::new([221; 16])?,
                    durability: minimum,
                },
                TIMEOUT,
            )
            .await?;
            // Bounded by the host, not by these calls' budgets.
            let generous = Duration::from_secs(15);

            // An exchange after a write, then an explicit close.
            let echoed = call(&cell, "Echo", address.clone(), 231, generous, minimum).await?;
            ensure!(echoed == json!("echo"), "echo returned {echoed}");
            ensure!(read(&cell, "echoed", 251).await? == json!("echo"));
            let echo = peer
                .received(b"echo")
                .context("the peer received no echo")?;
            eventually(&peer, |peer| peer.closed(echo))
                .await
                .context("an explicitly closed socket stayed open")?;

            // A socket the cell keeps closes when its invocation ends, and a
            // later invocation cannot use it.
            ensure!(
                call(&cell, "Hold", address.clone(), 232, generous, minimum).await?
                    == json!("held")
            );
            let held = peer
                .received(b"held")
                .context("the peer received nothing held")?;
            eventually(&peer, |peer| peer.closed(held))
                .await
                .context("a socket outlived its invocation")?;
            let refused = call(&cell, "Reuse", address.clone(), 233, generous, minimum).await?;
            ensure!(
                refused
                    .as_str()
                    .is_some_and(|error| error.contains("belongs to another or retired event")),
                "a later invocation used the socket: {refused}"
            );
            ensure!(
                peer.received(b"late").is_none(),
                "a retired invocation's write reached the peer"
            );

            // A pending read parks the writer: another invocation of the
            // same cell runs before the peer answers.
            let probes = control.probes.load(Ordering::Acquire);
            let (parked, probe) = tokio::join!(
                call(&cell, "Park", address.clone(), 234, generous, minimum),
                async {
                    eventually(&peer, |peer| peer.received(b"park").is_some()).await?;
                    let probe = call(&cell, "Probe", json!({}), 235, generous, minimum).await;
                    peer.release.notify_one();
                    probe
                }
            );
            probe.context("an invocation waited for a parked socket read")?;
            ensure!(parked? == json!("park"));
            ensure!(control.probes.load(Ordering::Acquire) == probes + 1);

            // A leader move ends the invocation and closes its socket at the
            // fence change, long before the invocation's deadline. The new
            // leader's invocations connect anew.
            let next = (first + 1) % members.len();
            let (fenced, moved) = tokio::join!(
                call(&cell, "Fenced", address.clone(), 236, generous, minimum),
                async {
                    eventually(&peer, |peer| peer.received(b"hang").is_some()).await?;
                    let hang = peer
                        .received(b"hang")
                        .context("the peer received no hang")?;
                    transfer(&cluster, &members, first, next).await?;
                    eventually(&peer, |peer| peer.closed(hang))
                        .await
                        .context("a socket outlived its fence")
                }
            );
            moved?;
            ensure!(fenced.is_err(), "an invocation survived its leader move");
            // The client may retry the ambiguous call at the new leader; each
            // retry's socket closes with its own invocation.
            eventually(&peer, Peer::all_closed)
                .await
                .context("a retried invocation's socket stayed open")?;
            let moved = cluster.hosts[next].cell(history)?;
            let echoes = peer.count(b"echo");
            ensure!(
                call(&moved, "Echo", address.clone(), 237, generous, minimum).await?
                    == json!("echo")
            );
            ensure!(peer.count(b"echo") == echoes + 1);

            // An unavailable S3 source checkpoint refuses before the dial,
            // although Quorum is healthy: nothing reaches the peer.
            if minimum == Durability::S3 {
                let accepted = peer.accepted.load(Ordering::Acquire);
                store
                    .deny_group_archive_writes
                    .store(true, Ordering::Release);
                let refused = call(
                    &moved,
                    "Echo",
                    address.clone(),
                    238,
                    Duration::from_secs(10),
                    minimum,
                )
                .await;
                store
                    .deny_group_archive_writes
                    .store(false, Ordering::Release);
                ensure!(refused.is_err(), "S3 outage acknowledged a socket exchange");
                ensure!(store.denied_group_archive_writes.load(Ordering::Acquire) > 0);
                ensure!(
                    peer.accepted.load(Ordering::Acquire) == accepted,
                    "a dial left the group before its source proof"
                );
            }
            Ok::<_, anyhow::Error>(())
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(std::convert::identity);
    server.abort();
    let _ = server.await;
    let cleanup =
        managed_fixture::close_group_nodes(std::mem::take(&mut cluster.nodes), &cluster.hosts)
            .await;
    if work.is_err() || cleanup.is_err() {
        for root in std::mem::take(&mut cluster.roots) {
            eprintln!("retained TCP socket disk: {}", root.keep().display());
        }
    }
    domain.shutdown().await;
    work?;
    cleanup
}

pub async fn qualify(real_rustfs: bool) -> Result<()> {
    let mut failures = Vec::new();
    for rooted in [false, true] {
        for minimum in [Durability::Quorum, Durability::S3] {
            let store = Arc::new(if real_rustfs {
                catalog_fault::Store::around(rustfs::store(
                    if minimum == Durability::S3 {
                        "sockets-s3"
                    } else {
                        "sockets-quorum"
                    },
                    rooted,
                )?)
            } else {
                catalog_fault::Store::default()
            });
            match Box::pin(run(rooted, minimum, store)).await {
                Ok(()) => eprintln!("sockets extents={rooted} minimum={minimum:?}: PASSED"),
                Err(error) => {
                    eprintln!("sockets extents={rooted} minimum={minimum:?}: FAILED: {error:?}");
                    failures.push(error.context(format!(
                        "sockets RustFS={real_rustfs} extents={rooted} minimum={minimum:?}"
                    )));
                }
            }
        }
    }
    let count = failures.len();
    match failures.into_iter().next() {
        None => Ok(()),
        Some(error) => Err(error.context(format!("{count} of four sockets configurations failed"))),
    }
}
