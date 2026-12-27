// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Recover via ordinary namespace routing after losing the first node's
//! lease. No checkpoint exports, ownership record edits or shared VM handles.
use super::*;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellar::sdk::linux_sandbox::{Command, Outcome, Reply, Request as Action};
use cellar_container::unkernel::{RuntimeLimits, SandboxManager};

#[path = "managed_load.rs"]
mod load;

fn application(provider: Unkernel) -> Result<Arc<dyn Application>> {
    let app = Registry::new(|context, event| {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            let name = if request.url.ends_with("/other") {
                "neighbor"
            } else {
                "managed"
            };
            let target = context.namespace("COUNTERS")?.get_by_name(name);
            Ok(Output::Http(target.fetch(&context, request).await?))
        })
    })
    .cell("Counter", move |_, _| {
        Ok(Arc::new(SandboxManager::new(provider.clone())))
    })?;
    Ok(Arc::new(app))
}

fn governed(image: Arc<Image>, slots: usize) -> Result<Unkernel> {
    let config = Config::wasmtime("Counter", image, Ownership::LocalChecksAndExpiry)?
        .limits(4, 96, Duration::from_secs(180))?
        .workspace_idle_timeout(Duration::from_secs(90))?
        .checkpoint_key([91; 32])
        .resource_limits(
            RuntimeLimits::default()
                .total_memory_mib(256 + 96 * slots)
                .checkpoint_memory_mib(256)
                .max_vcpus(slots),
        )?;
    Ok(Unkernel::new(config))
}

struct Client {
    url: String,
    http: reqwest::Client,
}

impl Client {
    fn new(url: String) -> Result<Self> {
        Ok(Self {
            url,
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(80))
                .build()?,
        })
    }

    async fn call(
        &self,
        name: &str,
        expected_epoch: Option<u64>,
        command: Command,
    ) -> Result<Reply> {
        let body = Action {
            name: name.into(),
            expected_epoch,
            command,
        };
        let response = self.http.post(&self.url).json(&body).send().await?;
        let status = response.status();
        let bytes = response.bytes().await?;
        ensure!(
            status.is_success(),
            "{status}: {}",
            String::from_utf8_lossy(&bytes)
        );
        Ok(serde_json::from_slice(&bytes)?)
    }
}

fn exec(script: &str) -> Command {
    Command::Exec {
        argv: vec!["sh".into(), "-ec".into(), script.into()],
    }
}

#[test]
#[ignore = "requires the pinned Linux kernel and real fleet leases"]
fn managed_sandbox_recovers_after_fencing_and_reclaims_idle_capacity() -> Result<()> {
    with_runtimes(exercise_fleet)
}

fn with_runtimes(
    exercise: impl AsyncFnOnce(Arc<Image>, tokio::runtime::Handle) -> Result<()>,
) -> Result<()> {
    let core = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    let host = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()?;
    let image = image()?;
    host.block_on(exercise(image, core.handle().clone()))
}

// Observe a real lease publication, including the provider registry and wire
// serialization. Only counters leave the fixture, never lease credentials.
async fn observe_load(bucket: &Bucket, node: &str, guests: u64) -> Result<()> {
    use cellar::sdk::containers::LinuxRuntimeLoad;
    let observer = ExecutionDomain::new(tokio::runtime::Handle::current());
    let sample = observer
        .run(async {
            let key = format!("nodes/{node}.json");
            tokio::time::timeout(Duration::from_secs(30), async {
                loop {
                    if let Some((bytes, _)) = bucket.get(&key).await? {
                        let lease: Value = serde_json::from_slice(&bytes)?;
                        if let Some(value) = lease["load"].get("linux_runtime") {
                            let load: LinuxRuntimeLoad = serde_json::from_value(value.clone())?;
                            if load.guests == guests
                                && load.vcpus == guests
                                && load.commits >= 2
                                && load.forks >= 1
                                && load.bytes_read > 0
                                && (guests != 0
                                    || (load.memory_bytes == 0 && load.checkpoint_bytes == 0))
                            {
                                // The dashboard reads two real lease records from a private
                                // test bucket. Never copy workspace data into that bucket.
                                if let Some(file) = std::env::var_os("CELLAR_LINUX_LEASE_STORE") {
                                    Bucket::open_dev(Path::new(&file))?.put(&key, bytes).await?;
                                }
                                return Ok::<_, anyhow::Error>(load);
                            }
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            })
            .await
            .context("Linux metrics were absent or stale in lease")?
        })
        .await;
    observer.shutdown().await;
    let load = sample??;
    ensure!(load.memory_bytes >= guests * (96 << 20));
    cellar::note!("linux-console-sample {}", serde_json::to_string(&load)?);
    Ok(())
}

async fn exercise_fleet(image: Arc<Image>, core: tokio::runtime::Handle) -> Result<()> {
    let directory = tempfile::tempdir()?;
    let bucket = Bucket::open_dev(&directory.path().join("fleet.sqlite"))?;
    let (isolated, fault) = store_outage::Outage::wrap(&bucket)?;
    let first = governed(image.clone(), 1)?;
    let (node, url) = start_weighted(
        &directory.path().join("old"),
        "sandbox-old",
        application(first.clone())?,
        isolated,
        core.clone(),
        Some((&first, 1)),
    )
    .await?;
    let client = Client::new(url)?;
    let original = client.call("project", None, Command::Create).await?;
    ensure!(original.generation == 0);
    let epoch = Some(original.epoch);
    let data = [0, 255, 1, 10];
    let saved = client
        .call(
            "project",
            epoch,
            Command::Upload {
                path: "/tmp/item".into(),
                base64: STANDARD.encode(data),
            },
        )
        .await?;
    ensure!(saved.resident && saved.generation == 1);
    // Invalid input must not evict the committed guest or advance its head.
    let invalid = client
        .call(
            "project",
            epoch,
            Command::Upload {
                path: "/tmp/item".into(),
                base64: "!!".into(),
            },
        )
        .await
        .unwrap_err();
    ensure!(invalid.to_string().starts_with("400"), "{invalid:#}");
    let untouched = client.call("project", epoch, Command::Inspect).await?;
    ensure!(untouched.resident && untouched.generation == saved.generation);
    let child = client
        .call(
            "project",
            epoch,
            Command::Fork {
                destination: "branch".into(),
            },
        )
        .await?;
    ensure!(child.name == "branch" && !child.resident);
    let result = client
        .call("branch", epoch, exec("echo branch >/tmp/item"))
        .await?;
    ensure!(result.resident && result.generation > child.generation);
    // Four configured guest slots, but just one worker. Booting the fork
    // must reclaim the parked parent without discarding its SQLite head.
    let parent = client.call("project", epoch, Command::Inspect).await?;
    ensure!(!parent.resident && parent.generation == 1);
    let usage = first.resource_usage().unwrap();
    ensure!(
        usage.peak_vcpus == 1 && usage.refusals == 0 && usage.guests == 1,
        "{usage:?}"
    );
    observe_load(&bucket, "sandbox-old", 1).await?;
    let next = governed(image, 2)?;
    let (survivor, url) = start_weighted(
        &directory.path().join("new"),
        "sandbox-new",
        application(next.clone())?,
        bucket.clone(),
        core.clone(),
        Some((&next, 2)),
    )
    .await?;
    let client = Client::new(url)?;
    let check = async {
        fault.isolate();
        let outcome = tokio::time::timeout(
            Duration::from_secs(40),
            node.run_until(std::future::pending()),
        )
        .await??;
        ensure!(
            matches!(
                outcome,
                NodeOutcome::Fenced {
                    reason: FenceReason::NodeLeaseExpired,
                    ..
                }
            ),
            "{outcome:?}"
        );
        ensure!(fault.refused() > 0 && first.active_guests() == 0);
        verify_recovery(&client, &next, original.epoch, &data).await?;
        observe_load(&bucket, "sandbox-new", 0).await
    }
    .await;
    let shutdown = close(survivor).await;
    check?;
    shutdown?;
    ensure!(fault.is_isolated());
    Ok(())
}

async fn verify_recovery(
    client: &Client,
    next: &Unkernel,
    previous: u64,
    data: &[u8],
) -> Result<()> {
    let recovered = client.call("project", None, Command::Inspect).await?;
    ensure!(recovered.epoch > previous && recovered.generation == 1);
    let stale = client
        .call("project", Some(previous), exec("touch /tmp/stale"))
        .await
        .unwrap_err();
    let rejection = stale.to_string();
    ensure!(
        rejection.starts_with("409") && rejection.contains("ownership changed"),
        "{stale:#}"
    );
    ensure!(next.active_guests() == 0);
    let current = Some(recovered.epoch);
    let download = || Command::Download {
        path: "/tmp/item".into(),
    };
    let restored = client.call("project", current, download()).await?;
    ensure!(
        matches!(restored.result, Outcome::File { base64 } if STANDARD.decode(&base64)? == data)
    );
    let tested = client
        .call("project", current, exec("test ! -e /tmp/stale; uname -s"))
        .await?;
    ensure!(tested.generation == 2);
    let Outcome::Executed {
        exit_code,
        stdout_base64,
        ..
    } = tested.result
    else {
        anyhow::bail!("missing execution result");
    };
    ensure!(exit_code == 0 && STANDARD.decode(stdout_base64)? == b"Linux\n");
    let fork = client.call("branch", current, download()).await?;
    ensure!(
        matches!(fork.result, Outcome::File { base64 } if STANDARD.decode(&base64)? == b"branch\n")
    );
    for name in ["project", "branch"] {
        client.call(name, current, Command::Destroy).await?;
        let error = client
            .call(name, current, Command::Inspect)
            .await
            .unwrap_err();
        ensure!(error.to_string().starts_with("409"), "{error:#}");
    }
    ensure!(next.resource_usage().unwrap().memory_bytes == 0);
    Ok(())
}
