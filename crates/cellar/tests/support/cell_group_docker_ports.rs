// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Container ports on shared groups through the real Docker provider's relay;
//! see docs/design/multi-raft/cell-groups/container-sessions.md#ports. The
//! parent module's profile, observer and RF3 driver run normal SDK calls in
//! both image modes and both minima. The scaffold has busybox but no HTTP
//! server, so `nc -lk -e` serves a script that records every request.
use super::*;
use cellar::application::http::OutboundRequest;

const HTTP: u16 = 8080;
const CLOSED: u16 = 8099;

/// Each request appends to a file named after its target, then answers:
/// `/dir` with a redirect, anything else with `hello`.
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
for target in index dir dir- lost; do
  [ -e "/workspace/hits-$target" ] || : > "/workspace/hits-$target"
done
setsid nc -lk -p 8080 -e /bin/sh /workspace/bin/http </dev/null >/dev/null 2>&1 &
"#;

const PORTS: Suite = Suite {
    script: "container-ports",
    cell: |context| {
        Ok(Arc::new(Ports {
            storage: context.storage()?,
            container: context.container()?,
        }))
    },
    exercise: |cluster, profile, minimum| Box::pin(exercise(cluster, profile, minimum)),
};

struct Ports {
    storage: Storage,
    container: Container,
}

fn get(target: &str) -> OutboundRequest {
    OutboundRequest::get(format!("http://container{target}"))
}

impl Ports {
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
}

impl Cell for Ports {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::CellRpc {
                args: RpcData::Json(args),
                ..
            } = invocation
            else {
                anyhow::bail!("container port RPC required");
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
                // Revocation stopped the server with every other process.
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
                "Counted" => {
                    let hits = self.hits(&context, "lost").await?;
                    ensure!(
                        hits == 1,
                        "the lost fetch reached the application {hits} times"
                    );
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

    // Leader transfer: the successor's first fenced call activates a higher
    // claim, which stops the server and joins it before activation.
    calls.transfer_leadership(cluster).await?;
    let revocations = observed.revocations.load(Ordering::Acquire);
    calls.call(cluster, "Fenced").await?;
    ensure!(
        observed.revocations.load(Ordering::Acquire) > revocations,
        "the new leader's claim never revoked the old one"
    );
    profile.checked_revocations()?;
    profile.stale_fetch(&fetched, 230, "after transfer").await?;
    // Reconnect: serve again and fetch under the new claim.
    calls.call(cluster, "Serve").await?;
    calls.call(cluster, "Fetches").await?;
    let transferred = observed.last_of("container.port.fetch")?;
    ensure!(
        transferred.claim.sequence() > fetched.claim.sequence(),
        "the reconnected fetch reused the old claim"
    );

    // Leader stop: the server stops and joins before the successor's claim
    // activates.
    calls.stop_leader(cluster).await?;
    let revocations = observed.revocations.load(Ordering::Acquire);
    calls.call(cluster, "Fenced").await?;
    ensure!(
        observed.revocations.load(Ordering::Acquire) > revocations,
        "the new leader's claim never revoked the stopped leader's"
    );
    profile.checked_revocations()?;
    profile
        .stale_fetch(&transferred, 231, "after leader stop")
        .await?;
    calls.call(cluster, "Serve").await?;
    calls.call(cluster, "Fetches").await?;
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

    calls.call(cluster, "Destroy").await?;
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

/// Both image modes and both durability minima, through normal SDK calls.
pub(crate) async fn qualify() -> Result<()> {
    qualify_suite(&PORTS, "CG17_CONTAINER_PORT_PASS").await
}
