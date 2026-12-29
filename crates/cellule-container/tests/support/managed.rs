// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Recover via ordinary namespace routing after losing the first node's
//! lease. No checkpoint exports, ownership record edits or shared VM handles.
use super::*;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellule::sdk::linux_sandbox::{Command, Outcome, Reply, Request as Action};
use cellule_container::unkernel::{Gateway, IsolatedWorker, RuntimeLimits, SandboxManager};

#[path = "managed_load.rs"]
mod load;

fn application(
    provider: Unkernel,
    worker: Option<Arc<IsolatedWorker>>,
    online: bool,
) -> Result<Arc<dyn Application>> {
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
        let manager = match &worker {
            Some(worker) => SandboxManager::isolated(provider.clone(), worker.clone())?,
            None => SandboxManager::new(provider.clone()),
        };
        Ok(Arc::new(if online {
            manager.with_gateway()
        } else {
            manager
        }))
    })?;
    Ok(Arc::new(app))
}

fn governed(image: Arc<Image>, slots: usize, gateway: Option<Gateway>) -> Result<Unkernel> {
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
    let config = if let Some(policy) = gateway {
        let ns = cellule::native::cell_id::Namespace::new(
            "Counter",
            format!(
                "cells:v1:{}:{}:Counter",
                native::SCRIPT.len(),
                native::SCRIPT
            ),
        );
        config.allow_gateway(&ns.id_from_name("managed").scope(), policy)?
    } else {
        config
    };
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
    prepare_worker()?;
    with_runtimes(|image, core| exercise_fleet(image, core, None))
}

#[cfg(unix)]
#[test]
#[ignore = "requires the companion worker, Python 3 and real fleet leases"]
fn managed_sandbox_lost_worker_reply_after_fencing() -> Result<()> {
    use std::os::unix::fs::{symlink, PermissionsExt};
    let worker = std::env::var_os("CELLULE_LINUX_TEST_WORKER").context("missing worker")?;
    prepare_worker()?;
    let dir = tempfile::tempdir()?;
    symlink(worker, dir.path().join("worker"))?;
    let launcher = dir.path().join("drop-reply");
    std::fs::write(&launcher, include_bytes!("drop_worker_reply.py"))?;
    std::fs::set_permissions(&launcher, std::fs::Permissions::from_mode(0o700))?;
    with_runtimes(|image, core| exercise_fleet(image, core, Some(dir.path())))
}

fn prepare_worker() -> Result<()> {
    let Some(worker) = std::env::var_os("CELLULE_LINUX_TEST_WORKER") else {
        return Ok(());
    };
    // The companion can use a different Wasmtime feature set from this
    // process. Compile in that binary before starting either lease clock.
    let cache = std::env::var_os("CELLULE_LINUX_TEST_CACHE").context("missing test cache")?;
    let output = std::process::Command::new(worker)
        .env_clear()
        .arg(kernel_path())
        .arg(cache)
        .args(["600", "--prepare", "1"])
        .output()
        .context("start isolated worker preparation")?;
    ensure!(
        output.status.success(),
        "isolated worker preparation failed ({})",
        output.status
    );
    let result: Value = serde_json::from_slice(&output.stdout)?;
    ensure!(result["prepared"] == true);
    cellule::note!(
        "linux-worker-prepared already_cached={}",
        result["already_cached"]
    );
    Ok(())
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
    let image = if let Some(cache) = std::env::var_os("CELLULE_LINUX_TEST_CACHE") {
        Arc::new(Image::compile_cached(
            &std::fs::read(kernel_path())?,
            Path::new(&cache),
        )?)
    } else {
        image()?
    };
    host.block_on(exercise(image, core.handle().clone()))
}

fn kernel_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tools/qualification/unkernel/unkernel.wasm")
}

// Observe a real lease publication, including the provider registry and wire
// serialization. Only counters leave the fixture, never lease credentials.
async fn observe_load(bucket: &Bucket, node: &str, guests: u64, provider: &Unkernel) -> Result<()> {
    use cellule::sdk::containers::LinuxRuntimeLoad;
    let expected = provider
        .runtime_load()
        .context("missing runtime telemetry")?;
    ensure!(expected.sandbox_finished > 0 && expected.sandbox_in_flight == 0);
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
                            if load.sandbox_finished == expected.sandbox_finished
                                && load.sandbox_in_flight == 0
                                && load.sandbox_fenced == expected.sandbox_fenced
                                && load.sandbox_nonzero == expected.sandbox_nonzero
                                && load.sandbox_errors == expected.sandbox_errors
                                && load.sandbox_elapsed_us == expected.sandbox_elapsed_us
                                && load.guests == guests
                                && load.vcpus == guests
                                && load.commits >= 2
                                && load.forks >= 1
                                && load.bytes_read > 0
                                && (guests != 0
                                    || (load.memory_bytes == 0 && load.checkpoint_bytes == 0))
                            {
                                // The dashboard reads two real lease records from a private
                                // test bucket. Never copy workspace data into that bucket.
                                if let Some(file) = std::env::var_os("CELLULE_LINUX_LEASE_STORE") {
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
    cellule::note!("linux-console-sample {}", serde_json::to_string(&load)?);
    Ok(())
}

async fn exercise_fleet(
    image: Arc<Image>,
    core: tokio::runtime::Handle,
    loss: Option<&Path>,
) -> Result<()> {
    let directory = tempfile::tempdir()?;
    let bucket = Bucket::open_dev(&directory.path().join("fleet.sqlite"))?;
    let (isolated, fault) = store_outage::Outage::wrap(&bucket)?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let std::net::SocketAddr::V4(addr) = listener.local_addr()? else {
        anyhow::bail!("expected loopback v4");
    };
    let policy = Gateway::default().allow_tcp("lease.test", addr)?;
    let first = governed(image.clone(), 1, Some(policy.clone()))?;
    let (node, url) = start_weighted(
        &directory.path().join("old"),
        "sandbox-old",
        application(first.clone(), None, false)?,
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
    observe_load(&bucket, "sandbox-old", 1, &first).await?;
    let next = governed(image, 2, Some(policy))?;
    // The optional one-shot launcher forwards all subsequent calls to the same worker.
    let worker = if let Some(path) = std::env::var_os("CELLULE_LINUX_TEST_WORKER") {
        Some(Arc::new(IsolatedWorker::new(
            "Counter",
            loss.map_or_else(|| path.into(), |dir| dir.join("drop-reply")),
            kernel_path(),
            std::env::var_os("CELLULE_LINUX_TEST_CACHE")
                .context("missing test cache")?
                .into(),
            1,
            Duration::from_secs(60),
        )?))
    } else {
        ensure!(
            std::env::var_os("CELLULE_LINUX_LEASE_STORE").is_none(),
            "dashboard qualification requires a worker"
        );
        None
    };
    let (survivor, url) = start_weighted(
        &directory.path().join("new"),
        "sandbox-new",
        application(next.clone(), worker, true)?,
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
        // Process telemetry aggregates live providers. Release the fenced one
        // so it cannot satisfy any of the successor's publication assertions.
        drop(first);
        let serve = async {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let (mut stream, _) = listener.accept().await?;
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                ensure!(request.len() < 4096);
                request.push(stream.read_u8().await?);
            }
            ensure!(request.starts_with(b"GET /proof HTTP/"));
            stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\nConnection: close\r\n\r\nsuccessor",
                )
                .await?;
            stream.shutdown().await?;
            Ok::<_, anyhow::Error>(())
        };
        tokio::time::timeout(Duration::from_secs(240), async {
            tokio::try_join!(
                verify_recovery(&client, &next, original.epoch, &data, addr.port(), loss),
                serve
            )
        })
        .await??;
        observe_load(&bucket, "sandbox-new", 0, &next).await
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
    port: u16,
    loss: Option<&Path>,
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
    if let Some(directory) = loss {
        let error = client
            .call(
                "project",
                current,
                Command::Upload {
                    path: "/tmp/item".into(),
                    base64: STANDARD.encode(b"unacknowledged"),
                },
            )
            .await
            .unwrap_err();
        let message = error.to_string();
        ensure!(
            message.starts_with("500") && message.contains("worker disconnected"),
            "{error:#}"
        );
        ensure!(
            directory.join("discarded").is_file(),
            "worker never completed the upload"
        );
        let usage = next.resource_usage().unwrap();
        ensure!(
            usage.guests == 0
                && usage.vcpus == 0
                && usage.memory_bytes == 0
                && usage.checkpoint_bytes == 0,
            "{usage:?}"
        );
        let head = client.call("project", current, Command::Inspect).await?;
        ensure!(!head.resident && head.generation == recovered.generation);
    }
    let restored = client
        .call("project", current, download())
        .await
        .context("download committed bytes on the new owner")?;
    ensure!(restored.generation == recovered.generation);
    ensure!(
        matches!(restored.result, Outcome::File { base64 } if STANDARD.decode(&base64)? == data)
    );
    let tested = client
        .call("project", current, exec("test ! -e /tmp/stale; uname -s"))
        .await
        .context("resume the gateway on the new owner")?;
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
    let fork = client
        .call("branch", current, download())
        .await
        .context("read the recovered fork")?;
    ensure!(
        matches!(fork.result, Outcome::File { base64 } if STANDARD.decode(&base64)? == b"branch\n")
    );
    let fork = client
        .call(
            "project",
            current,
            Command::Fork {
                destination: "proof".into(),
            },
        )
        .await?;
    ensure!(fork.generation == 1 && !fork.resident);
    let fetch = format!("wget -T 10 -qO /tmp/item http://lease.test:{port}/proof");
    let fetched = client
        .call("proof", current, exec(&fetch))
        .await
        .context("fetch the successor proof")?;
    ensure!(
        matches!(fetched.result, Outcome::Executed { exit_code: 0, .. })
            && fetched.generation == 2
            && !fetched.resident
    );
    let failed = client
        .call("proof", current, exec("echo lost >/tmp/item; exit 7"))
        .await?;
    ensure!(
        matches!(failed.result, Outcome::Executed { exit_code: 7, .. })
            && failed.generation == 2
            && !failed.resident
    );
    for (name, expected) in [("proof", b"successor".as_slice()), ("project", data)] {
        let read = client.call(name, current, download()).await?;
        ensure!(read.generation == 2);
        if std::env::var_os("CELLULE_LINUX_TEST_WORKER").is_some() {
            ensure!(!read.resident);
        }
        ensure!(
            matches!(read.result, Outcome::File{base64} if STANDARD.decode(&base64)? == expected)
        );
    }
    for name in ["project", "branch", "proof"] {
        client.call(name, current, Command::Destroy).await?;
        let error = client
            .call(name, current, Command::Inspect)
            .await
            .unwrap_err();
        ensure!(error.to_string().starts_with("409"), "{error:#}");
    }
    let usage = next.resource_usage().unwrap();
    ensure!(usage.memory_bytes == 0 && usage.guests == 0 && usage.vcpus == 0);
    let load = next.runtime_load().unwrap();
    ensure!(
        load.commits == 2
            && load.forks == 1
            && load.sandbox_fenced == 4
            && load.sandbox_nonzero == 1
            && load.sandbox_errors == u64::from(loss.is_some())
            && load.sandbox_dropped == 0,
        "{load:?}"
    );
    Ok(())
}
