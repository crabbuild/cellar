// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Container ports on shared groups through the real Docker provider's relay;
//! see docs/design/multi-raft/cell-groups/container-sessions.md#ports. The
//! parent module's profile, observer and RF3 driver run normal SDK calls in
//! both image modes and both minima. The scaffold has busybox but no HTTP
//! server, so `nc -lk -e` serves from scripts that record every request.
use super::*;
use cellar::application::{
    http::OutboundRequest,
    sockets::{Socket, SocketOptions},
};

const HTTP: u16 = 8080;
const TCP: u16 = 9000;
const CLOSED: u16 = 8099;

/// Each request appends to a file named after its target, then answers:
/// `/dir` with a redirect, anything else with `hello`. The TCP peer counts its
/// connection, records four bytes and answers `pong`.
const SERVE: &str = r#"set -e
mkdir -p /workspace/bin
cat > /workspace/bin/http <<'EOF'
CR=$(printf '\r')
read -r method target version
while read -r line && [ "$line" != "$CR" ] && [ -n "$line" ]; do :; done
printf x >> "/workspace/hits$(printf %s "$target" | tr / -)"
case "$target" in
/dir) printf 'HTTP/1.1 302 Found\r\nLocation: /dir/\r\nContent-Length: 0\r\nConnection: close\r\n\r\n' ;;
*) printf 'HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello' ;;
esac
EOF
cat > /workspace/bin/tcp <<'EOF'
printf c >> /workspace/connections
head -c 4 > /workspace/received
printf pong
EOF
rm -f /workspace/received
for file in hits-index hits-dir hits-dir- hits-lost connections; do
  [ -e "/workspace/$file" ] || : > "/workspace/$file"
done
setsid nc -lk -p 8080 -e /bin/sh /workspace/bin/http </dev/null >/dev/null 2>&1 &
setsid nc -lk -p 9000 -e /bin/sh /workspace/bin/tcp </dev/null >/dev/null 2>&1 &
"#;

const PORTS: Suite = Suite {
    script: "container-port-sessions",
    cell: |context| {
        Ok(Arc::new(Ports {
            storage: context.storage()?,
            container: context.container()?,
            held: Mutex::new(None),
        }))
    },
    exercise: |cluster, profile, minimum| Box::pin(exercise(cluster, profile, minimum)),
};

struct Ports {
    storage: Storage,
    container: Container,
    held: Mutex<Option<Socket>>,
}

fn get(target: &str) -> OutboundRequest {
    OutboundRequest::get(format!("http://container{target}"))
}

impl Ports {
    /// Requests the application recorded for `target`; `Serve` creates
    /// every file the suite reads, so an absent file is a failure.
    async fn hits(&self, context: &Context, target: &str) -> Result<usize> {
        self.count(context, &format!("hits-{target}")).await
    }

    async fn count(&self, context: &Context, file: &str) -> Result<usize> {
        let path = FilePath::new(format!("/workspace/{file}"))?;
        Ok(self.container.read_file(context, path, 1024).await?.len())
    }

    async fn serve(&self, context: &Context) -> Result<()> {
        let output = self
            .container
            .exec_output(context, shell(SERVE), 256)
            .await?;
        ensure!(
            output.exit_code == 0,
            "port servers did not start: {output:?}"
        );
        for port in [HTTP, TCP] {
            self.container
                .port(context, port)?
                .wait_ready(context, Duration::from_secs(3))
                .await?;
        }
        Ok(())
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

    async fn tcp(&self, context: &Context) -> Result<()> {
        // Without a listener the opening fails as a refused dial does.
        let refused = self
            .container
            .port(context, CLOSED)?
            .connect(context, SocketOptions::default())?
            .opened()
            .await
            .err()
            .context("a connection to a closed port opened")?;
        ensure!(
            format!("{refused:#}").contains("refused the connection"),
            "a closed port's connection failed otherwise: {refused:#}"
        );
        // A TCP connection: sequenced writes and positional reads.
        let socket = self
            .container
            .port(context, TCP)?
            .connect(context, SocketOptions::default())?;
        socket.opened().await?;
        let writer = socket.writable.get_writer()?;
        writer.write(context, b"ping".to_vec()).await?;
        writer.release_lock();
        let reader = socket.readable.get_reader()?;
        let mut reply = Vec::new();
        loop {
            let chunk = reader.read(context).await?;
            if chunk.is_empty() {
                break;
            }
            reply.extend(chunk);
        }
        ensure!(reply == b"pong", "TCP session read {reply:?}");
        let received = self
            .container
            .read_file(context, FilePath::new("/workspace/received")?, 16)
            .await?;
        ensure!(received == b"ping", "TCP session wrote {received:?}");
        Ok(())
    }

    /// Open a connection the peer holds: it waits for four bytes.
    async fn hold(&self, context: &Context) -> Result<()> {
        let socket = self
            .container
            .port(context, TCP)?
            .connect(context, SocketOptions::default())?;
        socket.opened().await?;
        *self.held.lock().unwrap() = Some(socket);
        Ok(())
    }

    /// A later invocation of the same cached activation must refuse the
    /// held socket before the provider sees any call.
    async fn stale(&self, context: &Context) -> Result<()> {
        let held = self.held.lock().unwrap().take().context("no held socket")?;
        let read = match held.readable.get_reader() {
            Ok(reader) => reader.read(context).await.is_err(),
            Err(_) => true,
        };
        ensure!(
            read && held.close(context).await.is_err(),
            "a later invocation used the opening invocation's socket"
        );
        Ok(())
    }
}

impl Cell for Ports {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::CellRpc {
                args: RpcData::Json(args),
                ..
            } = invocation
            else {
                anyhow::bail!("container port-session RPC required");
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
                "Tcp" => self.tcp(&context).await?,
                "Hold" => self.hold(&context).await?,
                "Stale" => self.stale(&context).await?,
                // Revocation stopped the servers with every other process.
                "Fenced" => {
                    let ready = self
                        .container
                        .port(&context, HTTP)?
                        .wait_ready(&context, Duration::from_millis(300))
                        .await;
                    ensure!(ready.is_err(), "a port server outlived revocation");
                }
                "Lost" => {
                    self.container
                        .port(&context, HTTP)?
                        .fetch(&context, get("/lost"))
                        .await?;
                }
                // The first fetches' retries reached the application never.
                "Once" => {
                    let index = self.hits(&context, "index").await?;
                    let dir = self.hits(&context, "dir").await?;
                    ensure!(
                        index == 1 && dir == 1,
                        "fetch retries reached the application: index {index}, dir {dir}"
                    );
                }
                "Counted" => {
                    let hits = self.hits(&context, "lost").await?;
                    ensure!(
                        hits == 1,
                        "the lost fetch reached the application {hits} times"
                    );
                }
                "Baseline" => {
                    let connections = self.count(&context, "connections").await?;
                    self.storage.put_json("connections", &json!(connections))?;
                }
                "LostConnect" => {
                    self.container
                        .port(&context, TCP)?
                        .connect(&context, SocketOptions::default())?
                        .opened()
                        .await?;
                }
                // The lost opening's connection reached the peer exactly once.
                "Connected" => {
                    let baseline = self
                        .storage
                        .get_json("connections")?
                        .and_then(|value| value.as_u64())
                        .context("connection baseline missing")?;
                    let connections = self.count(&context, "connections").await?;
                    ensure!(
                        connections as u64 == baseline + 1,
                        "the lost opening connected {} times",
                        connections as u64 - baseline.min(connections as u64)
                    );
                }
                "Destroy" => self.container.destroy(&context).await?,
                _ => anyhow::bail!("unknown container port-session operation"),
            }
            Ok(Output::Rpc(RpcData::Json(
                json!({"operation":operation}).to_string(),
            )))
        })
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
        cell: CellId::new("Counter:port-sessions")?,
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
    calls.call(cluster, "Tcp").await?;
    ensure!(
        observed.count("container.port.fetch") == 2
            && observed.count("container.port.connect") == 2,
        "the port calls submitted another count of operations"
    );

    // A same-ID retry and a backend receipt lookup return the original
    // response; the application saw the request once.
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

    // Leader transfer: the successor's first fenced call activates a higher
    // claim, which closes the port session and stops the relay and servers.
    calls.call(cluster, "Hold").await?;
    let held = observed.last_of("container.port.connect")?;
    let live = profile.read(&held, false).await?;
    ensure!(
        live["result"]["result"] == "output",
        "the live port session refused its own claim: {live}"
    );
    let sessions = observed.sessions.load(Ordering::Acquire);
    calls.call(cluster, "Stale").await?;
    ensure!(
        observed.sessions.load(Ordering::Acquire) == sessions,
        "a stale socket reached the provider"
    );
    calls.transfer_leadership(cluster).await?;
    let revocations = observed.revocations.load(Ordering::Acquire);
    calls.call(cluster, "Fenced").await?;
    ensure!(
        observed.revocations.load(Ordering::Acquire) > revocations,
        "the new leader's claim never revoked the old one"
    );
    profile.checked_revocations()?;
    profile.stale(&held, "port session after transfer").await?;
    // Reconnect: serve again and connect under the new claim.
    calls.call(cluster, "Serve").await?;
    calls.call(cluster, "Fetches").await?;
    calls.call(cluster, "Tcp").await?;
    ensure!(
        observed.last_of("container.port.connect")?.claim.sequence() > held.claim.sequence(),
        "the reconnected port session reused the old claim"
    );

    // Custody ends at the opening's original deadline.
    calls.call(cluster, "Hold").await?;
    let expiring = observed.last_of("container.port.connect")?;
    past(&expiring).await?;
    profile
        .stale(&expiring, "port session after the opening deadline")
        .await?;

    // Leader stop: the held session, its relay and the servers stop and join
    // before the successor's claim activates.
    calls.call(cluster, "Hold").await?;
    let killed = observed.last_of("container.port.connect")?;
    calls.stop_leader(cluster).await?;
    let revocations = observed.revocations.load(Ordering::Acquire);
    calls.call(cluster, "Fenced").await?;
    ensure!(
        observed.revocations.load(Ordering::Acquire) > revocations,
        "the new leader's claim never revoked the stopped leader's"
    );
    profile.checked_revocations()?;
    profile
        .stale(&killed, "port session after leader stop")
        .await?;
    calls.call(cluster, "Serve").await?;
    calls.call(cluster, "Fetches").await?;
    calls.call(cluster, "Tcp").await?;
    ensure!(
        observed.last_of("container.port.connect")?.claim.sequence() > killed.claim.sequence(),
        "the reconnected port session reused the stopped leader's claim"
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

    // An unknown connection opening is reconciled from its original receipt
    // and never replayed: the relay connected exactly once.
    calls.call(cluster, "Baseline").await?;
    *observed.lose.lock().unwrap() = Some("container.port.connect");
    let lost = calls
        .call(cluster, "LostConnect")
        .await
        .err()
        .context("the lost connection opening's reply cut was not reached")?;
    let ambiguous = lost
        .downcast_ref::<Arc<CellCommandError>>()
        .is_some_and(|error| error.ambiguous);
    ensure!(
        ambiguous,
        "a lost connection opening reply was not ambiguous: {lost:#}"
    );
    let original = observed.last_of("container.port.connect")?;
    let connections = observed.count("container.port.connect");
    let pending = profile
        .domain
        .run(async { profile.controller.pending(original.claim.clone()).await })
        .await??;
    ensure!(
        pending
            .iter()
            .any(|pending| pending.operation == original.operation),
        "the lost connection opening was not left pending"
    );
    calls.call(cluster, "Connected").await?;
    ensure!(
        observed.count("container.port.connect") == connections,
        "reconciliation replayed the connection opening"
    );
    let current = profile
        .domain
        .run(async { profile.controller.pending(original.claim.clone()).await })
        .await?;
    ensure!(
        current.map_or(true, |pending| pending.is_empty()),
        "the lost connection opening stayed pending after reconciliation"
    );
    // Its session was never handed out and closes at its deadline.
    past(&original).await?;
    profile
        .stale(&original, "reconciled connection after its deadline")
        .await?;

    calls.call(cluster, "Destroy").await?;
    ensure!(
        docker_execution::physical_resources(&profile.domain, &profile.policy).await? == 0,
        "Docker resource survived"
    );
    profile.checked_revocations()?;
    eprintln!(
        "docker_port_session_configuration {}",
        json!({"connections":observed.count("container.port.connect"),
            "fetches":observed.count("container.port.fetch"),
            "revocations":observed.revocations.load(Ordering::Acquire),
            "session_calls":observed.sessions.load(Ordering::Acquire),"callback_ms":CALLBACK_MS})
    );
    Ok(())
}

/// Both image modes and both durability minima, through normal SDK calls.
pub(crate) async fn qualify() -> Result<()> {
    qualify_suite(&PORTS, "CG17_CONTAINER_PORT_SESSION_PASS").await
}
