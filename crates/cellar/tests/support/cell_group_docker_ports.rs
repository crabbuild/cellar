// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Container ports on shared groups through the real Docker provider's relay;
//! see docs/design/multi-raft/cell-groups/container-sessions.md#ports. The
//! parent module's profile, observer and RF3 driver run normal SDK calls in
//! both image modes and both minima. The scaffold has busybox but no HTTP
//! server, so `nc -lk -e` serves a script that records every request.
use super::*;
use cellar::application::{
    http::{Headers, OutboundRequest},
    sockets::{Socket, SocketOptions},
    websocket::{SocketEvent, UpgradeResponse, WebSocket},
};
use cellar::raft::hosting::RaftCellsOperator;

const HTTP: u16 = 8080;
const CLOSED: u16 = 8099;

/// Each request appends to a file named after its target, then answers:
/// `/dir` with a redirect, anything else with `hello`.
pub(super) const SERVE: &str = r#"set -e
mkdir -p /workspace/bin
cat > /workspace/bin/http <<'EOF'
set -e
CR=$(printf '\r')
read -r method target version
key=''
while read -r line && [ "$line" != "$CR" ] && [ -n "$line" ]; do
  case "$line" in sec-websocket-key:*) key=${line#*: }; key=${key%"$CR"};; esac
done
printf x >> "/workspace/hits$(printf %s "$target" | tr / -)"
case "$target" in
/dir) printf 'HTTP/1.1 302 Found\r\nLocation: /dir/\r\nContent-Length: 0\r\nConnection: close\r\n\r\n' ;;
/tcp) cat >/dev/null; printf 'HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello' ;;
/upgrade|/ws|/lost-ws|/poll|/archive)
  accept=$(printf '%s258EAFA5-E914-47DA-95CA-C5AB0DC85B11' "$key" | sha1sum | cut -d ' ' -f 1 | xxd -r -p | base64)
  printf 'HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: %s\r\nSec-WebSocket-Protocol: cellar.test\r\n\r\n' "$accept"
  case "$target" in
  /upgrade) printf hello; cat ;;
  /ws|/lost-ws) printf '\201\005hello'; cat >/dev/null ;;
  /archive)
    printf '\201\007archive'
    set -- $(dd bs=1 count=11 2>/dev/null | od -An -tu1 -v)
    [ "$#" = 11 ] && [ "$1" = 129 ] && [ "$2" = 133 ] || exit 1
    [ "$(($3 ^ $7))" = 112 ] && [ "$(($4 ^ $8))" = 114 ] && [ "$(($5 ^ $9))" = 111 ] || exit 1
    [ "$(($6 ^ ${10}))" = 111 ] && [ "$(($3 ^ ${11}))" = 102 ] || exit 1
    printf '\201\011confirmed'
    cat >/dev/null ;;
  /poll)
    printf '\211\001p\201\005hello'
    set -- $(dd bs=1 count=7 2>/dev/null | od -An -tu1 -v)
    [ "$#" = 7 ] && [ "$1" = 138 ] && [ "$2" = 129 ] && [ "$(($3 ^ $7))" = 112 ] || exit 1
    set -- $(dd bs=1 count=11 2>/dev/null | od -An -tu1 -v)
    [ "$#" = 11 ] && [ "$1" = 129 ] && [ "$2" = 133 ] || exit 1
    [ "$(($3 ^ $7))" = 119 ] && [ "$(($4 ^ $8))" = 111 ] && [ "$(($5 ^ $9))" = 114 ] || exit 1
    [ "$(($6 ^ ${10}))" = 108 ] && [ "$(($3 ^ ${11}))" = 100 ] || exit 1
    printf '\201\004echo\210\002\003\350'
    dd bs=1 count=8 of=/dev/null 2>/dev/null ;;
  esac ;;
*) printf 'HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello' ;;
esac
EOF
for target in index dir dir- lost lost-ws; do
  [ -e "/workspace/hits-$target" ] || : > "/workspace/hits-$target"
done
setsid nc -lk -p 8080 -e /bin/sh /workspace/bin/http </dev/null >/dev/null 2>&1 &
"#;

const PORTS: Suite = Suite {
    script: "container-ports",
    cell: Some(port_cell),
    exercise: |cluster, profile, minimum| Box::pin(exercise(cluster, profile, minimum)),
};

const PORT_ARCHIVE: Suite = Suite {
    script: "container-port-archive",
    cell: Some(port_cell),
    exercise: |cluster, profile, _| Box::pin(exercise_archive(cluster, profile)),
};

fn port_cell(context: Context, store: Arc<catalog_fault::Store>) -> Result<Arc<dyn Cell>> {
    Ok(Arc::new(Ports {
        storage: context.storage()?,
        container: context.container()?,
        transports: Mutex::new(None),
        store,
    }))
}

struct Ports {
    storage: Storage,
    container: Container,
    transports: Mutex<Option<(Socket, WebSocket)>>,
    store: Arc<catalog_fault::Store>,
}

fn get(target: &str) -> OutboundRequest {
    OutboundRequest::get(format!("http://container{target}"))
}

impl Ports {
    fn archive_frame(&self, context: &Context, id: u64, text: &str) -> Result<()> {
        match text {
            "archive" => {
                ensure!(
                    self.storage.get_json("port-archive-received")?.is_none(),
                    "the original inbound event ran twice"
                );
                self.storage.put_json("port-archive-received", &json!(1))?;
                context.websocket(id)?.send_text(context, "proof")?;
                // Open was proved before this callback. Block the actual
                // archive writes for this new event before it can propose.
                self.store.group_archive_writes.arm();
            }
            "confirmed" => {
                ensure!(self.storage.get_json("port-archive-received")? == Some(json!(1)));
                ensure!(self.storage.get_json("port-archive-confirmed")?.is_none());
                self.storage
                    .put_json("port-archive-confirmed", &json!(true))?;
            }
            _ => anyhow::bail!("unexpected archive fixture frame"),
        }
        Ok(())
    }

    /// Requests the application recorded for `target`; `Serve` creates
    /// every file the suite reads, so an absent file is a failure.
    async fn hits(&self, context: &Context, target: &str) -> Result<usize> {
        let path = FilePath::new(format!("/workspace/hits-{target}"))?;
        Ok(self.container.read_file(context, path, 1024).await?.len())
    }

    async fn serve(&self, context: &Context) -> Result<()> {
        let output = self
            .container
            .exec_output(context, shell(SERVE), 256)
            .await?;
        ensure!(
            output.exit_code == 0,
            "port server did not start: {output:?}"
        );
        self.container
            .port(context, HTTP)?
            .wait_ready(context, Duration::from_secs(3))
            .await
    }

    async fn fetches(&self, context: &Context) -> Result<()> {
        // A port without a listener is observed, never connected, until the
        // timeout.
        let closed = self
            .container
            .port(context, CLOSED)?
            .wait_ready(context, Duration::from_millis(300))
            .await;
        ensure!(closed.is_err(), "a closed port was reported ready");
        let port = self.container.port(context, HTTP)?;
        let hello = port.fetch(context, get("/index")).await?;
        ensure!(
            hello.status == 200 && hello.body == b"hello",
            "port fetch returned {} {:?}",
            hello.status,
            String::from_utf8_lossy(&hello.body)
        );
        // The redirect comes back as the response; following it would reach
        // the application a second time.
        let before = self.hits(context, "dir").await?;
        let redirect = port.fetch(context, get("/dir")).await?;
        let location = redirect
            .headers
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("location"))
            .map(|(_, value)| value.as_str());
        ensure!(
            redirect.status == 302 && location == Some("/dir/"),
            "redirect returned {} {location:?}",
            redirect.status
        );
        ensure!(
            self.hits(context, "dir").await? == before + 1
                && self.hits(context, "dir-").await? == 0,
            "the port fetch followed a redirect"
        );
        Ok(())
    }

    async fn invocation_ports(&self, context: &Context) -> Result<()> {
        let closed = self
            .container
            .port(context, CLOSED)?
            .connect(context, SocketOptions::default())?;
        ensure!(
            closed.closed().await.is_err(),
            "an unopened TCP relay settled as closed successfully"
        );
        ensure!(
            closed.opened().await.is_err(),
            "TCP connected to a closed port"
        );
        let port = self.container.port(context, HTTP)?;
        let socket = port.connect(
            context,
            SocketOptions {
                allow_half_open: true,
                ..Default::default()
            },
        )?;
        socket.opened().await?;
        let writer = socket.writable.get_writer()?;
        writer
            .write(
                context,
                b"GET /tcp HTTP/1.1\r\nHost: container\r\n\r\n".to_vec(),
            )
            .await?;
        writer.close(context).await?;
        writer.release_lock();
        let reader = socket.readable.get_reader()?;
        let mut response = Vec::new();
        loop {
            let chunk = reader.read(context).await?;
            if chunk.is_empty() {
                break;
            }
            response.extend(chunk);
        }
        ensure!(
            response.starts_with(b"HTTP/1.1 200 OK\r\n") && response.ends_with(b"hello"),
            "incorrect TCP exchange"
        );
        reader.closed().await?;
        socket.close(context).await?;
        socket.closed().await?;
        eprintln!("invocation TCP port exchange completed");

        let declined = port
            .connect_websocket(context, "ws://container/dir", Headers::new())
            .await?;
        ensure!(matches!(declined, UpgradeResponse::Declined(response) if response.status == 302));
        eprintln!("invocation WebSocket upgrade declined");
        let headers = Headers::new();
        headers.set("sec-websocket-protocol", "cellar.test")?;
        let UpgradeResponse::Upgraded(websocket) = port
            .connect_websocket(context, "ws://container/poll", headers)
            .await?
        else {
            anyhow::bail!("polled port upgrade declined");
        };
        ensure!(websocket.protocol() == "cellar.test");
        ensure!(
            matches!(websocket.next(context).await?, SocketEvent::Text(message) if message == "hello")
        );
        self.storage.put_json("polled-before-send", &json!(true))?;
        websocket.send_text(context, "world")?;
        ensure!(
            matches!(websocket.next(context).await?, SocketEvent::Text(message) if message == "echo")
        );
        ensure!(
            matches!(websocket.next(context).await?, SocketEvent::Close(1000, reason, true) if reason.is_empty())
        );
        *self.transports.lock().unwrap() = Some((socket, websocket));
        Ok(())
    }
}

impl Cell for Ports {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let args = match invocation {
                Invocation::CellRpc {
                    args: RpcData::Json(args),
                    ..
                } => args,
                Invocation::WebSocketOpen { id, protocol } => {
                    ensure!(
                        protocol == "cellar.test" && context.websocket(id)?.protocol() == protocol
                    );
                    self.storage.put_json("port-open", &json!(id))?;
                    return Ok(Output::Done);
                }
                Invocation::WebSocketMessage {
                    id,
                    data: cellar::application::websocket::Message::Text(text),
                } => {
                    ensure!(self.storage.get_json("port-open")? == Some(json!(id)));
                    if self.storage.get_json("port-archive-dial")? == Some(json!(id)) {
                        self.archive_frame(&context, id, &text)?;
                    } else {
                        self.storage.put_json("port-message", &json!(text))?;
                    }
                    return Ok(Output::Done);
                }
                Invocation::WebSocketClose { .. } => return Ok(Output::Done),
                _ => anyhow::bail!("container port RPC or WebSocket event required"),
            };
            let operation: String = serde_json::from_str(&args)?;
            self.storage.put_json("last", &json!(operation))?;
            match operation.as_str() {
                "Start" => {
                    self.container
                        .start(&context, StartOptions::default())
                        .await?;
                }
                "Serve" => self.serve(&context).await?,
                "Fetches" => self.fetches(&context).await?,
                // The first fetches' retries never reached the application.
                "Once" => {
                    let index = self.hits(&context, "index").await?;
                    let dir = self.hits(&context, "dir").await?;
                    ensure!(
                        index == 1 && dir == 1,
                        "fetch retries reached the application: index {index}, dir {dir}"
                    );
                }
                "Lost" => {
                    self.container
                        .port(&context, HTTP)?
                        .fetch(&context, get("/lost"))
                        .await?;
                }
                "RemoteFetch" => {
                    let response = self
                        .container
                        .port(&context, HTTP)?
                        .fetch(&context, get("/index"))
                        .await?;
                    ensure!(response.status == 200 && response.body == b"hello");
                    let record = BindingJournal::open(&context, "DOCKER")?
                        .load(&context)?
                        .context("confirmed port generation")?
                        .record;
                    ensure!(record.observation == BindingObservation::Confirmed);
                    let value = RemoteFetch {
                        generation: record.generation,
                        resource: record.resource_id.context("port resource")?,
                        hits: self.hits(&context, "index").await?,
                    };
                    return Ok(Output::Rpc(RpcData::Json(serde_json::to_string(&value)?)));
                }
                "Counted" => {
                    let hits = self.hits(&context, "lost").await?;
                    ensure!(
                        hits == 1,
                        "the lost fetch reached the application {hits} times"
                    );
                }
                "UpgradeOnce" => ensure!(self.hits(&context, "upgrade").await? == 1),
                "LostUpgradeOnce" => {
                    let hits = self.hits(&context, "lost-ws").await?;
                    ensure!(hits == 1, "expected one lost WebSocket upgrade, saw {hits}");
                    ensure!(self.storage.get_json("port-dial")?.is_none());
                }
                "InvalidTags" => {
                    let result = self
                        .container
                        .port(&context, HTTP)?
                        .upgrade_websocket_with_tags(
                            &context,
                            "ws://container/ws",
                            Headers::new(),
                            vec![String::new()],
                        )
                        .await;
                    let error = result.err().context("an empty port tag was accepted")?;
                    ensure!(
                        error.to_string().contains("WebSocket tag must contain"),
                        "{error:#}"
                    );
                }
                "InvocationPorts" => self.invocation_ports(&context).await?,
                "RetiredPorts" => {
                    let (socket, websocket) = self
                        .transports
                        .lock()
                        .unwrap()
                        .take()
                        .context("opening invocation did not retain test handles")?;
                    ensure!(socket.close(&context).await.is_err());
                    ensure!(websocket.next(&context).await.is_err());
                    ensure!(websocket.send_text(&context, "retired").is_err());
                }
                "PublicUpgrade" | "LostUpgrade" | "ArchiveUpgrade" => {
                    let headers = cellar::application::http::Headers::new();
                    headers.set("sec-websocket-protocol", "cellar.test")?;
                    let port = self.container.port(&context, HTTP)?;
                    let target = match operation.as_str() {
                        "LostUpgrade" => "ws://container/lost-ws",
                        "ArchiveUpgrade" => "ws://container/archive",
                        _ => "ws://container/ws",
                    };
                    let response = port.upgrade_websocket(&context, target, headers).await?;
                    let cellar::application::websocket::UpgradeResponse::Upgraded(socket) =
                        response
                    else {
                        anyhow::bail!("public port upgrade declined");
                    };
                    ensure!(socket.protocol() == "cellar.test");
                    let key = if operation == "ArchiveUpgrade" {
                        "port-archive-dial"
                    } else {
                        "port-dial"
                    };
                    self.storage.put_json(key, &json!(socket.id()))?;
                }
                "Destroy" => self.container.destroy(&context).await?,
                _ => anyhow::bail!("unknown container port operation"),
            }
            Ok(Output::Rpc(RpcData::Json(
                json!({"operation":operation}).to_string(),
            )))
        })
    }
}

impl Profile {
    async fn port_upgrade(
        &self,
        claim: &ExecutionClaim,
        path: &str,
        id: u8,
    ) -> Result<(ExecutionOperation, Value)> {
        let payload = serde_json::to_vec(
            &json!({"format": 1, "operation": "container.port.connect_websocket", "input": {
                "port": HTTP, "url": format!("ws://example.test/{path}"), "headers": [["sec-websocket-protocol", "cellar.test"]], "custody": "leased",
            }}),
        )?;
        self.domain
            .run(async {
                let operation = ExecutionOperation::new(
                    [id; 16],
                    ExecutionOperationKind::Execute,
                    &payload,
                    u64::try_from(cellar::asyncrt::wall_ms())? + 2500,
                )?;
                let response = self
                    .controller
                    .execute(claim.clone(), operation.clone(), payload.clone())
                    .await?;
                let duplicate = self
                    .controller
                    .execute(claim.clone(), operation.clone(), payload)
                    .await?;
                ensure!(
                    duplicate == response,
                    "the upgrade's duplicate changed its original receipt"
                );
                let ExecutionOutcome::Completed(response) = response else {
                    anyhow::bail!("port upgrade did not complete");
                };
                let response: Value = serde_json::from_slice(&response)?;
                Ok((operation, response["value"].clone()))
            })
            .await?
    }

    async fn relay_call(
        &self,
        claim: &ExecutionClaim,
        opening: [u8; 16],
        token: [u8; 32],
        call: Value,
    ) -> Result<Value> {
        let payload = serde_json::to_vec(&json!({"format": 1, "call": call}))?;
        let bytes = self
            .controller
            .leased_session(claim.clone(), opening, token, payload)
            .await?;
        Ok(serde_json::from_slice::<Value>(&bytes)?["result"].clone())
    }

    /// A trusted host submits a recorded fetch's request again under its old
    /// claim, with a new operation ID: the controller and the backend must
    /// both refuse it with `StaleClaim` before any relay starts.
    async fn stale_fetch(&self, fetched: &Opening, id: u8, what: &str) -> Result<()> {
        let operation = ExecutionOperation::new(
            [id; 16],
            ExecutionOperationKind::Execute,
            &fetched.payload,
            u64::try_from(cellar::asyncrt::wall_ms())? + 10_000,
        )?;
        let claim = fetched.claim.clone();
        let payload = fetched.payload.clone();
        let through_controller = self
            .domain
            .run(async {
                self.controller
                    .execute(claim.clone(), operation.clone(), payload.clone())
                    .await
            })
            .await?;
        let direct = self
            .domain
            .run(self.backend.clone().execute(claim, operation, payload))
            .await?;
        for (path, result) in [("controller", through_controller), ("backend", direct)] {
            let error = result.err().with_context(|| {
                format!("{what}: an old-claim fetch was admitted by the {path}")
            })?;
            ensure!(
                error.downcast_ref::<ExecutionControllerFailure>()
                    == Some(&ExecutionControllerFailure::StaleClaim),
                "{what}: the {path} refused an old-claim fetch without StaleClaim: {error:#}"
            );
        }
        Ok(())
    }
}

async fn exercise(
    cluster: &mut ManagedCluster,
    profile: &Profile,
    minimum: Durability,
) -> Result<()> {
    let history = CellHistory {
        cluster: cluster.history.cluster,
        namespace: cluster.history.namespace,
        cell: CellId::new("Counter:ports")?,
        incarnation: IncarnationId::new([228; 16])?,
    };
    let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
    cluster.hosts[leader]
        .cell(history.clone())?
        .enroll(
            CellEnrollmentRequest {
                creation: ProposalId::new([229; 16])?,
                durability: minimum,
            },
            TIMEOUT,
        )
        .await?;
    let observed = &profile.observed;
    let mut calls = Calls {
        history,
        minimum,
        sequence: 0,
        members: (1..=cluster.hosts.len() as u64).collect(),
    };
    calls.call(cluster, "Start").await?;
    calls.call(cluster, "Serve").await?;
    calls.call(cluster, "Fetches").await?;
    ensure!(
        observed.count("container.port.fetch") == 2,
        "Fetches submitted another count of port fetches"
    );

    // A same-ID retry and a backend receipt lookup return the original
    // response; the application saw each request once.
    let fetched = observed.last_of("container.port.fetch")?;
    let retried = profile
        .domain
        .run(async {
            profile
                .controller
                .execute(
                    fetched.claim.clone(),
                    fetched.operation.clone(),
                    fetched.payload.clone(),
                )
                .await
        })
        .await??;
    ensure!(
        Some(&retried) == fetched.outcome.as_ref(),
        "a retry changed the fetch receipt"
    );
    let duplicate = profile
        .domain
        .run(profile.backend.clone().execute(
            fetched.claim.clone(),
            fetched.operation.clone(),
            fetched.payload.clone(),
        ))
        .await??;
    ensure!(
        Some(&duplicate) == fetched.outcome.as_ref(),
        "a backend duplicate changed the fetch receipt"
    );
    ensure!(
        observed.count("container.port.fetch") == 2,
        "a fetch retry reached the backend"
    );
    calls.call(cluster, "Once").await?;

    let (_, declined) = profile.port_upgrade(&fetched.claim, "dir", 233).await?;
    ensure!(
        declined["upgraded"] == false && declined["response"]["status"] == 302,
        "declined upgrade did not return its redirect: {declined}"
    );
    let (opening, head) = profile.port_upgrade(&fetched.claim, "upgrade", 234).await?;
    ensure!(
        head["upgraded"] == true && head["protocol"] == "cellar.test",
        "relay did not upgrade"
    );
    ensure!(head["id"] == hex::encode(opening.id));
    let token: [u8; 32] = hex::decode(
        head["lease_token"]
            .as_str()
            .context("relay lease token missing")?,
    )?
    .try_into()
    .map_err(|_| anyhow::anyhow!("invalid relay token length"))?;
    let wrong = profile
        .relay_call(
            &fetched.claim,
            opening.id,
            [0; 32],
            json!({"method": "renew"}),
        )
        .await;
    ensure!(
        wrong
            .err()
            .and_then(|error| error.downcast::<ExecutionControllerFailure>().ok())
            == Some(ExecutionControllerFailure::StaleClaim)
    );
    let read = |offset| json!({"method": "read", "stream": "stdout", "offset": offset, "max_bytes": 128, "wait_ms": 1000});
    let hello = profile
        .relay_call(&fetched.claim, opening.id, token, read(0))
        .await?;
    ensure!(
        hello["data"] == STANDARD.encode(b"hello"),
        "relay dropped bytes buffered after 101"
    );
    past(&Opening {
        operation: opening.clone(),
        ..fetched.clone()
    })
    .await?;

    // The successor fetches from the original server under a higher claim.
    let processes = observed.application_processes(&fetched.claim).await?;
    calls.transfer_leadership(cluster).await?;
    let revocations = observed.revocations.load(Ordering::Acquire);
    calls.call(cluster, "Fetches").await?;
    ensure!(
        observed.revocations.load(Ordering::Acquire) > revocations,
        "the new leader's claim never revoked the old one"
    );
    profile.checked_term_move(&fetched, &processes).await?;
    profile.stale_fetch(&fetched, 230, "after transfer").await?;
    let control = json!({"method": "control", "sequence": 1, "control": {"kind": "write", "data": STANDARD.encode(b"across terms")}});
    let first = profile
        .relay_call(&fetched.claim, opening.id, token, control.clone())
        .await?;
    let duplicate = profile
        .relay_call(&fetched.claim, opening.id, token, control)
        .await?;
    ensure!(first == duplicate && first["answer"]["answer"] == "applied");
    let echo = profile
        .relay_call(&fetched.claim, opening.id, token, read(5))
        .await?;
    ensure!(
        echo["data"] == STANDARD.encode(b"across terms"),
        "relay lost or duplicated bytes during the move"
    );
    let transferred = observed.last_of("container.port.fetch")?;
    ensure!(
        transferred.claim.sequence() > fetched.claim.sequence(),
        "the reconnected fetch reused the old claim"
    );

    // Stopping the leader also keeps the server running at the same PID.
    calls.stop_leader(cluster).await?;
    let revocations = observed.revocations.load(Ordering::Acquire);
    calls.call(cluster, "Fetches").await?;
    ensure!(
        observed.revocations.load(Ordering::Acquire) > revocations,
        "the new leader's claim never revoked the stopped leader's"
    );
    profile.checked_term_move(&transferred, &processes).await?;
    ensure!(
        profile
            .relay_call(
                &fetched.claim,
                opening.id,
                token,
                json!({"method": "renew"})
            )
            .await?["result"]
            == "renewed"
    );
    profile
        .stale_fetch(&transferred, 231, "after leader stop")
        .await?;
    ensure!(
        observed.last_of("container.port.fetch")?.claim.sequence() > transferred.claim.sequence(),
        "the reconnected fetch reused the stopped leader's claim"
    );

    // A fetch whose reply is lost is reconciled from its receipt and never
    // sent again: the application saw it exactly once.
    *observed.lose.lock().unwrap() = Some("container.port.fetch");
    let lost = calls
        .call(cluster, "Lost")
        .await
        .err()
        .context("the lost fetch reply cut was not reached")?;
    let ambiguous = lost
        .downcast_ref::<Arc<CellCommandError>>()
        .is_some_and(|error| error.ambiguous);
    ensure!(ambiguous, "a lost fetch reply was not ambiguous: {lost:#}");
    let original = observed.last_of("container.port.fetch")?;
    let fetches = observed.count("container.port.fetch");
    let pending = profile
        .domain
        .run(async { profile.controller.pending(original.claim.clone()).await })
        .await??;
    ensure!(
        pending
            .iter()
            .any(|pending| pending.operation == original.operation),
        "the lost fetch was not left pending"
    );
    calls.call(cluster, "Counted").await?;
    calls.call(cluster, "UpgradeOnce").await?;
    ensure!(
        observed.count("container.port.fetch") == fetches,
        "reconciliation resent the fetch"
    );
    let current = profile
        .domain
        .run(async { profile.controller.pending(original.claim.clone()).await })
        .await?;
    ensure!(
        current.map_or(true, |pending| pending.is_empty()),
        "the lost fetch stayed pending after reconciliation"
    );

    reconcile_lost_upgrade(cluster, profile, &mut calls).await?;
    let upgrades = observed.count("container.port.connect_websocket");
    calls.call(cluster, "InvalidTags").await?;
    ensure!(
        observed.count("container.port.connect_websocket") == upgrades,
        "invalid session tags reached the provider"
    );
    calls.call(cluster, "PublicUpgrade").await?;
    cellar::asyncrt::timeout(TIMEOUT, async {
        let mut sequence = 0u64;
        loop {
            sequence += 1;
            let mut request = [232; 16];
            request[..8].copy_from_slice(&sequence.to_be_bytes());
            let leader = calls.leader(cluster).await?;
            let cell = cluster.hosts[leader].cell(calls.history.clone())?;
            let result = cell
                .query(
                    ProposalId::new(request)?,
                    &cell.contract("PortState")?,
                    Vec::new(),
                    QueryOptions {
                        consistency: QueryConsistency::Linearizable,
                        timeout: TIMEOUT,
                        ..Default::default()
                    },
                )
                .await?;
            if serde_json::from_slice::<bool>(&result.result)? {
                return Ok::<_, anyhow::Error>(());
            }
            cellar::asyncrt::sleep(Duration::from_millis(20)).await;
        }
    })
    .await??;
    profile.checked_term_move(&transferred, &processes).await?;
    calls.call(cluster, "InvocationPorts").await?;
    calls.call(cluster, "RetiredPorts").await?;
    calls.call(cluster, "Destroy").await?;
    let ended = profile
        .relay_call(
            &fetched.claim,
            opening.id,
            token,
            json!({"method": "renew"}),
        )
        .await;
    ensure!(
        ended
            .err()
            .and_then(|error| error.downcast::<ExecutionControllerFailure>().ok())
            == Some(ExecutionControllerFailure::StaleClaim)
    );
    ensure!(
        docker_execution::physical_resources(&profile.domain, &profile.policy).await? == 0,
        "Docker resource survived"
    );
    profile.checked_revocations()?;
    eprintln!(
        "docker_port_configuration {}",
        json!({"fetches":observed.count("container.port.fetch"),
            "revocations":observed.revocations.load(Ordering::Acquire),"callback_ms":CALLBACK_MS})
    );
    Ok(())
}

async fn reconcile_lost_upgrade(
    cluster: &ManagedCluster,
    profile: &Profile,
    calls: &mut Calls,
) -> Result<()> {
    const OPERATION: &str = "container.port.connect_websocket";
    let observed = &profile.observed;
    let openings = observed.count(OPERATION);
    *observed.lose.lock().unwrap() = Some(OPERATION);
    let lost = calls
        .call(cluster, "LostUpgrade")
        .await
        .err()
        .context("the lost upgrade reply cut was not reached")?;
    ensure!(
        lost.downcast_ref::<Arc<CellCommandError>>()
            .is_some_and(|error| error.ambiguous),
        "a lost upgrade reply was not ambiguous: {lost:#}"
    );
    ensure!(observed.count(OPERATION) == openings + 1);
    let original = observed.last_of(OPERATION)?;
    let Some(receipt @ ExecutionOutcome::Completed(bytes)) = original.outcome.as_ref() else {
        anyhow::bail!("the lost upgrade did not leave a completed provider receipt")
    };
    let head: Value = serde_json::from_slice(bytes)?;
    ensure!(head["value"]["upgraded"] == true);
    ensure!(head["value"]["id"] == hex::encode(original.operation.id));

    let pending = profile
        .domain
        .run(profile.controller.pending(original.claim.clone()))
        .await??;
    let pending = pending
        .iter()
        .find(|pending| pending.operation == original.operation)
        .cloned()
        .context("controller did not keep the original upgrade pending")?;
    let recovered = profile
        .domain
        .run(
            profile
                .backend
                .clone()
                .reconcile(original.claim.clone(), pending),
        )
        .await??;
    ensure!(
        recovered.as_ref() == Some(receipt),
        "the backend changed the upgrade receipt"
    );

    calls.transfer_leadership(cluster).await?;
    calls.call(cluster, "LostUpgradeOnce").await?;
    calls.call(cluster, "RemoteFetch").await?;
    let successor = observed.last_of("container.port.fetch")?;
    ensure!(
        successor.claim.sequence() > original.claim.sequence()
            && successor.claim.checkpoint().record == original.claim.checkpoint().record,
        "reconciliation did not reach a higher claim in the same container generation"
    );
    ensure!(
        observed.count(OPERATION) == openings + 1,
        "recovery resubmitted the upgrade"
    );
    let current = profile
        .domain
        .run(profile.controller.pending(successor.claim))
        .await??;
    ensure!(
        current.is_empty(),
        "the original upgrade stayed pending after reconciliation"
    );
    Ok(())
}

/// Both image modes and both durability minima, through normal SDK calls.
pub(crate) async fn qualify(real_rustfs: bool) -> Result<()> {
    qualify_suite(&PORTS, "CG17_CONTAINER_PORT_PASS", real_rustfs).await
}

async fn archive_state(
    cluster: &ManagedCluster,
    calls: &Calls,
    sequence: &mut u64,
    confirmed: bool,
) -> Result<()> {
    cellar::asyncrt::timeout(TIMEOUT, async {
        loop {
            *sequence += 1;
            let mut request = [234; 16];
            request[..8].copy_from_slice(&sequence.to_be_bytes());
            let leader = calls.leader(cluster).await?;
            let cell = cluster.hosts[leader].cell(calls.history.clone())?;
            let receipt = cell
                .query(
                    ProposalId::new(request)?,
                    &cell.contract("PortArchive")?,
                    Vec::new(),
                    QueryOptions {
                        consistency: QueryConsistency::Linearizable,
                        timeout: TIMEOUT,
                        ..Default::default()
                    },
                )
                .await?;
            let state: (Option<u64>, Option<bool>) = serde_json::from_slice(&receipt.result)?;
            if state == (Some(1), confirmed.then_some(true)) {
                return Ok::<_, anyhow::Error>(());
            }
            ensure!(
                state.0.is_none_or(|count| count == 1) && (confirmed || state.1.is_none()),
                "the peer confirmed output before the archive was released: {state:?}"
            );
            cellar::asyncrt::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .context("leased port archive state did not reach the expected event")?
}

async fn exercise_archive(cluster: &mut ManagedCluster, profile: &Profile) -> Result<()> {
    let history = CellHistory {
        cluster: cluster.history.cluster,
        namespace: cluster.history.namespace,
        cell: CellId::new("Counter:archive-port")?,
        incarnation: IncarnationId::new([234; 16])?,
    };
    let mut calls = Calls {
        history,
        minimum: Durability::S3,
        sequence: 0,
        members: (1..=cluster.hosts.len() as u64).collect(),
    };
    let leader = calls.leader(cluster).await?;
    cluster.hosts[leader]
        .cell(calls.history.clone())?
        .enroll(
            CellEnrollmentRequest {
                creation: ProposalId::new([235; 16])?,
                durability: Durability::S3,
            },
            TIMEOUT,
        )
        .await?;
    calls.call(cluster, "Start").await?;
    calls.call(cluster, "Serve").await?;
    let store = cluster.fixtures[0].store.clone();
    let entered = store.group_archive_writes.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    let mut queries = 0;
    let held = async {
        calls.call(cluster, "ArchiveUpgrade").await?;
        let opening = profile
            .observed
            .last_of("container.port.connect_websocket")?;
        cellar::asyncrt::timeout(TIMEOUT, &mut entered)
            .await
            .context("the inbound event did not reach an archive PUT")?;
        archive_state(cluster, &calls, &mut queries, false).await?;
        ensure!(
            !profile
                .observed
                .leased_writes
                .lock()
                .unwrap()
                .contains(&opening.operation.id),
            "the inbound event released a provider write before its S3 proof"
        );
        Ok::<_, anyhow::Error>(opening.operation.id)
    }
    .await;
    store.group_archive_writes.release();
    let opening = held?;
    archive_state(cluster, &calls, &mut queries, true).await?;
    ensure!(
        profile
            .observed
            .leased_writes
            .lock()
            .unwrap()
            .contains(&opening),
        "the original opening had no provider write after its proof"
    );
    calls.call(cluster, "Destroy").await?;
    ensure!(docker_execution::physical_resources(&profile.domain, &profile.policy).await? == 0);
    Ok(())
}

pub(crate) async fn qualify_archive() -> Result<()> {
    for rooted in [false, true] {
        Box::pin(run(rooted, Durability::S3, &PORT_ARCHIVE, true))
            .await
            .with_context(|| format!("leased port event S3 gate, extents={rooted}"))?;
        eprintln!("CG17_CONTAINER_PORT_ARCHIVE_PASS extents={rooted} minimum=S3");
    }
    Ok(())
}

#[derive(serde::Deserialize, serde::Serialize)]
struct RemoteFetch {
    generation: u64,
    resource: String,
    hits: usize,
}

/// Prove the public Port path uses the controller in a separate process. The
/// three Raft voters still use the host-native fixture for the term change.
pub(crate) async fn qualify_remote() -> Result<()> {
    if port_controller::Process::child().await? {
        return Ok(());
    }
    let root = tempfile::tempdir()?;
    let process = port_controller::Process::start(root.path()).await?;
    let result = async {
        let adapter = Arc::new(NativeContainerAdapter::new(
            Arc::new(process.provider.clone()),
            Limits {
                max_body_bytes: 4096,
            },
        )?);
        let minimum = Durability::Quorum;
        let mut cluster = start(false, minimum, adapter, None, &PORTS, true).await?;
        let domain = cluster.fixtures[0].domain.clone();
        let result = domain
            .run(async {
                let history = CellHistory {
                    cluster: cluster.history.cluster,
                    namespace: cluster.history.namespace,
                    cell: CellId::new("Counter:remote-ports")?,
                    incarnation: IncarnationId::new([228; 16])?,
                };
                let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
                cluster.hosts[leader]
                    .cell(history.clone())?
                    .enroll(
                        CellEnrollmentRequest {
                            creation: ProposalId::new([229; 16])?,
                            durability: minimum,
                        },
                        TIMEOUT,
                    )
                    .await?;
                let mut calls = Calls {
                    history,
                    minimum,
                    sequence: 0,
                    members: (1..=cluster.hosts.len() as u64).collect(),
                };
                calls.call(&cluster, "Start").await?;
                calls.call(&cluster, "Serve").await?;
                let initial = calls.call(&cluster, "RemoteFetch").await?;
                let before: RemoteFetch = serde_json::from_slice(&initial.result)?;
                ensure!(before.hits == 1 && before.generation != 0);
                let pids = application_processes(&process.policy.socket, &before.resource).await?;
                ensure!(
                    !pids.is_empty(),
                    "Docker did not report the initial listener"
                );
                ensure!(initial.witness.group == cluster.history);
                let initial_term = initial.witness.position.term;

                calls.stop_leader(&mut cluster).await?;
                let successor = calls.leader(&cluster).await?;
                let final_term = RaftCellsOperator::new(&cluster.hosts[successor])
                    .group(cluster.history)?
                    .replication_status(TIMEOUT)
                    .await?
                    .term;
                ensure!(
                    final_term > initial_term,
                    "the survivor reports term {final_term:?} after {initial_term:?}"
                );
                let latest = calls.call(&cluster, "RemoteFetch").await?;
                ensure!(
                    latest.witness.group == cluster.history
                        && latest.witness.position.term == final_term
                );
                let after: RemoteFetch = serde_json::from_slice(&latest.result)?;
                ensure!(
                    after.hits == 2,
                    "expected two physical fetches after failover, observed {}",
                    after.hits
                );
                ensure!(
                    after.resource == before.resource && after.generation == before.generation,
                    "term change replaced resource {} at generation {} with {} at generation {}",
                    before.resource,
                    before.generation,
                    after.resource,
                    after.generation
                );
                ensure!(
                    application_processes(&process.policy.socket, &after.resource).await? == pids,
                    "the term change replaced the Engine listener"
                );
                calls.call(&cluster, "Destroy").await?;
                ensure!(
                    docker_execution::physical_resources(&domain, &process.policy).await? == 0,
                    "Docker resources survived destroy"
                );
                Ok::<_, anyhow::Error>(())
            })
            .await
            .map_err(anyhow::Error::from)
            .and_then(std::convert::identity);
        let closed =
            managed_fixture::close_group_nodes(std::mem::take(&mut cluster.nodes), &cluster.hosts)
                .await;
        domain.shutdown().await;
        result.and(closed)
    }
    .await;
    result.and(process.join().await)
}
