// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Trusted, one-shot worker executable for IsolatedWorker.
#![recursion_limit = "256"]

mod host;
mod worker_probe;

#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod worker_os;

use anyhow::{ensure, Context as _, Result};
use cellar::sdk::linux_sandbox::{Command, Outcome, Request};
use cellar::sdk::{http::Response, Cell, Context, HandlerFuture, Invocation, Output};
use cellar_container::{
    unkernel::{
        Config, Gateway, Image, IsolatedWorker, Job, RuntimeLimits, SandboxManager, Unkernel,
        WorkspaceFenced,
    },
    Ownership,
};
use host::{Host, CLASS};
use serde_json::json;
use std::{
    io::Write,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

struct Probe(Arc<IsolatedWorker>, Arc<Unkernel>, u16, Arc<Unkernel>);

impl Cell for Probe {
    fn invoke(self: Arc<Self>, ctx: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            if !matches!(event, Invocation::Fetch(_)) {
                return Ok(Output::Done);
            }
            let blocked = Job::new(["true"]).gateway();
            ensure!(self.0.run(&ctx, blocked).await.is_err());
            let job = Job::new(["sh", "-ec", "cat /tmp/input; cat; echo error >&2; exit 7"])
                .file("/tmp/input", b"ok".to_vec())
                .stdin(vec![0, 255]);
            let out = self.0.run(&ctx, job).await?;
            ensure!(out.exit_code == 7 && out.stdout == b"ok\x00\xff" && out.stderr == b"error\n");
            let out = self
                .0
                .run(
                    &ctx,
                    Job::new(["sh", "-ec", "test ! -e /tmp/input; uname -s"]),
                )
                .await?;
            ensure!(out.exit_code == 0 && out.stdout == b"Linux\n");
            // A CPU refusal must not publish the private guest or strand
            // capacity, even if the worker exits before the next sample.
            let mut limited = self.3.create_workspace(&ctx, "limited").await?;
            let refused = limited
                .run_isolated(&ctx, &self.0, Job::new(["true"]))
                .await
                .unwrap_err();
            ensure!(
                refused.downcast_ref() == Some(&cellar_container::unkernel::ResourceLimit::CpuTime),
                "{refused:#}"
            );
            let usage = self.3.resource_usage().context("missing CPU accounting")?;
            ensure!(usage.cpu_interruptions == 1 && usage.sampled_cpu_ns > 0);
            ensure!(usage.guests == 0 && usage.memory_bytes == 0 && limited.generation() == 0);
            limited.delete(&ctx).await?;
            let provider = &self.1;
            let fetch = format!("wget -T 5 -qO- http://worker.test:{}/", self.2);
            let shell = |script: &str| Job::new(["sh", "-ec", script]);
            let out = provider
                .run_isolated(&ctx, &self.0, shell(&fetch).gateway())
                .await?;
            ensure!(out.exit_code == 0 && out.stdout == b"ready", "{out:?}");
            ensure!(
                provider
                    .resource_usage()
                    .context("missing process CPU")?
                    .sampled_cpu_ns
                    > 0
            );
            for (script, code) in [
                ("echo retained >/data/id", 0),
                ("echo discard >/data/id; exit 7", 7),
                ("test $(cat /data/id) = retained", 0),
            ] {
                let out = provider
                    .run_isolated(&ctx, &self.0, shell(script).volume("private"))
                    .await?;
                ensure!(out.exit_code == code, "{out:?}");
            }
            ensure!(
                Unkernel::volume_usage(&ctx, "private")?
                    .context("missing worker volume")?
                    .generation
                    == 2
            );
            let mut ws = provider.create_workspace(&ctx, "session").await?;
            let out = ws
                .run_isolated(&ctx, &self.0, shell("echo parent >/tmp/id"))
                .await?;
            ensure!(out.exit_code == 0 && ws.generation() == 1 && !ws.resident());
            let mut stale = ws;
            let mut ws = provider.workspace(&ctx, "session").await?;
            let err = stale
                .run_isolated(&ctx, &self.0, shell("exit 1"))
                .await
                .unwrap_err();
            ensure!(err.is::<WorkspaceFenced>());
            let out = ws
                .run_isolated(
                    &ctx,
                    &self.0,
                    shell(&format!("cat /tmp/id; {fetch}")).gateway(),
                )
                .await?;
            ensure!(
                out.exit_code == 0 && out.stdout == b"parent\nready",
                "{out:?}"
            );
            let out = ws
                .run_isolated(&ctx, &self.0, shell("echo lost >/tmp/id; exit 7"))
                .await?;
            ensure!(out.exit_code == 7 && ws.generation() == 2);
            let out = ws
                .run_isolated(
                    &ctx,
                    &self.0,
                    shell("test ! -s /etc/resolv.conf; cat /tmp/id"),
                )
                .await?;
            ensure!(out.exit_code == 0 && out.stdout == b"parent\n" && ws.generation() == 3);
            // The server opts in to the current cell's grant. No client
            // field supplies policy or changes the selected backend.
            let managed =
                SandboxManager::isolated(provider.as_ref().clone(), self.0.clone())?.with_gateway();
            let request = |command| Request {
                name: "managed".into(),
                expected_epoch: None,
                command,
            };
            managed.execute(&ctx, request(Command::Create)).await?;
            let exec = request(Command::Exec {
                argv: vec![
                    "sh".into(),
                    "-ec".into(),
                    format!("{fetch} > /tmp/response"),
                ],
            });
            let reply = managed.execute(&ctx, exec.clone()).await?;
            ensure!(
                matches!(reply.result, Outcome::Executed { exit_code: 0, .. })
                    && reply.generation == 1
                    && !reply.resident
            );
            let stats = provider.network_stats(&ctx)?;
            ensure!(
                stats.leases >= 3
                    && stats.dns_queries >= 3
                    && stats.tcp_connections == 3
                    && stats.active_flows == 0,
                "{stats:?}"
            );
            // Wait for DHCP to prove the child booted before revoking access.
            let interrupted = ws.run_isolated(
                &ctx,
                &self.0,
                shell("echo interrupted >/tmp/id; sleep 60").gateway(),
            );
            let revoke = async {
                while provider.network_stats(&ctx)?.leases == stats.leases {
                    cellar::asyncrt::sleep(Duration::from_millis(5)).await;
                }
                ensure!(provider.active_guests() == 1);
                let denied = provider.run(&ctx, shell("true")).await.unwrap_err();
                ensure!(
                    denied.downcast_ref()
                        == Some(&cellar_container::unkernel::ResourceLimit::Guests),
                    "{denied:#}"
                );
                provider.revoke_gateway(&ctx.identity().context("identity")?.scope)
            };
            let (stopped, revoked) = futures_util::future::join(
                interrupted,
                cellar::asyncrt::timeout(Duration::from_secs(45), revoke),
            )
            .await;
            revoked??;
            ensure!(stopped
                .unwrap_err()
                .downcast_ref::<cellar_container::Cancelled>()
                .is_some_and(|e| !e.before_dispatch()));
            ensure!(
                provider.active_guests() == 0 && provider.network_stats(&ctx)?.active_flows == 0
            );

            ensure!(ws
                .run_isolated(&ctx, &self.0, shell(&fetch).gateway())
                .await
                .is_err());
            ensure!(ws.generation() == 3);
            ensure!(managed.execute(&ctx, exec).await.is_err());
            let download = request(Command::Download {
                path: "/tmp/response".into(),
            });
            let reply = managed.execute(&ctx, download).await?;
            ensure!(reply.generation == 1 && !reply.resident);
            ensure!(matches!(reply.result, Outcome::File { base64 } if base64 == "cmVhZHk="));
            managed.execute(&ctx, request(Command::Destroy)).await?;
            let out = ws.run(&ctx, shell("cat /tmp/id")).await?;
            ensure!(out.exit_code == 0 && out.stdout == b"parent\n" && ws.generation() == 4);
            ws.delete(&ctx).await?;
            ensure!(
                provider
                    .resource_usage()
                    .context("missing account")?
                    .memory_bytes
                    == 0
            );
            Ok(Output::Http(
                Response::from_json(&json!("passed"))?.into_http(&ctx)?,
            ))
        })
    }
}

struct Private {
    provider: Arc<Unkernel>,
    input: Mutex<Option<Vec<u8>>>,
    output: Arc<Mutex<Option<Vec<u8>>>>,
}

impl Cell for Private {
    fn invoke(self: Arc<Self>, ctx: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            if !matches!(event, Invocation::Fetch(_)) {
                return Ok(Output::Done);
            }
            let bytes = self
                .input
                .lock()
                .unwrap()
                .take()
                .context("worker already used")?;
            let out = IsolatedWorker::serve(
                &ctx,
                &self.provider,
                bytes,
                tokio::io::stdin(),
                tokio::io::stdout(),
            )
            .await?;
            *self.output.lock().unwrap() = Some(out);
            Ok(Output::Http(
                Response::from_json(&json!("completed"))?.into_http(&ctx)?,
            ))
        })
    }
}

#[cfg(unix)]
fn restrict(seconds: u64) -> Result<()> {
    let core = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    let cpu = libc::rlimit {
        rlim_cur: seconds,
        rlim_max: seconds,
    };
    // SAFETY: both limits are initialized, live and apply only to this process.
    if unsafe {
        libc::setrlimit(libc::RLIMIT_CORE, &core) != 0
            || libc::setrlimit(libc::RLIMIT_CPU, &cpu) != 0
    } {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(())
}

async fn probe(
    worker: Arc<IsolatedWorker>,
    image: Arc<Image>,
    directory: tempfile::TempDir,
    seconds: u64,
    memory: u32,
) -> Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    let scope = cellar::native::cell_id::Namespace::new(
        CLASS,
        format!("cells:v1:{}:{}:{CLASS}", host::NAME.len(), host::NAME),
    )
    .id_from_name("test")
    .scope();
    let policy =
        Gateway::default().allow_tcp("worker.test", format!("127.0.0.1:{port}").parse()?)?;
    let cpus = image.virtual_cpus();
    let limited = Arc::new(Unkernel::new(
        Config::wasmtime(CLASS, image.clone(), Ownership::LocalChecksAndExpiry)?
            .limits(1, memory, Duration::from_secs(seconds))?
            .checkpoint_key([42; 32])
            .resource_limits(
                RuntimeLimits::default().cpu_time_per_guest(Duration::from_nanos(1)),
            )?,
    ));
    let config = Config::wasmtime(CLASS, image, Ownership::LocalChecksAndExpiry)?
        .limits(1, memory, Duration::from_secs(seconds))?
        .allow_gateway(&scope, policy)?
        .checkpoint_key([41; 32])
        .resource_limits(
            RuntimeLimits::default()
                .max_vcpus((cpus as usize).max(2))
                .total_memory_mib((memory as usize * 3).max(1024))
                .cpu_time_per_guest(Duration::from_secs(seconds))
                .cpu_time_per_second(Duration::from_secs(4)),
        )?;
    let provider = Arc::new(Unkernel::new(config));
    let host = Host::start(directory.path().into(), 1, seconds * 10 + 10, move || {
        if cpus > 1 {
            return Arc::new(worker_probe::Parallel {
                worker: worker.clone(),
                provider: provider.clone(),
                cpus,
                memory,
                port,
            }) as Arc<dyn Cell>;
        }
        Arc::new(Probe(
            worker.clone(),
            provider.clone(),
            port,
            limited.clone(),
        ))
    })
    .await?;
    let serve = async {
        for _ in 0..if cpus == 1 { 3 } else { 1 } {
            let (mut socket, _) = listener.accept().await?;
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                ensure!(request.len() < 4096);
                request.push(socket.read_u8().await?);
            }
            ensure!(request.starts_with(b"GET / HTTP/"));
            socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nready",
                )
                .await?;
            socket.shutdown().await?;
        }
        Ok::<_, anyhow::Error>(())
    };
    let domain = cellar::sdk::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(cellar::asyncrt::timeout(
            Duration::from_secs(seconds * 10 + 20),
            async { tokio::try_join!(host.call("test", "POST", Default::default()), serve) },
        ))
        .await;
    domain.shutdown().await;
    host.shutdown().await?;
    ensure!(result???.0 == "passed");
    Ok(())
}

#[allow(clippy::disallowed_methods)] // CLI startup outside an execution domain.
fn main() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    let kernel = PathBuf::from(args.next().context("kernel")?);
    let cache = PathBuf::from(args.next().context("cache")?);
    let seconds: u64 = args.next().context("lifetime")?.to_string_lossy().parse()?;
    ensure!(kernel.is_absolute() && cache.is_absolute() && (1..=86400).contains(&seconds));
    let flag = args.next();
    let mode = flag
        .as_deref()
        .and_then(|value| value.to_str())
        .context("missing mode")?;
    if matches!(
        mode,
        "--self-test" | "--profile-test" | "--confined-test" | "--transfer-test"
    ) {
        let cpus = if mode == "--self-test" {
            1
        } else {
            let cpus = args
                .next()
                .context("missing vCPU count")?
                .to_string_lossy()
                .parse::<u32>()?;
            ensure!((2..=16).contains(&cpus));
            cpus
        };
        ensure!(args.next().is_none());
        let mut executable = std::env::current_exe()?;
        if mode == "--confined-test" {
            executable.set_file_name("unkernel-confined");
        }
        let image = Arc::new(Image::compile_cached_with_cpus(
            &std::fs::read(&kernel)?,
            &cache,
            cpus,
        )?);
        let memory = match mode {
            "--self-test" => 96,
            "--transfer-test" => 1024,
            _ => 256,
        };
        let worker = Arc::new(
            IsolatedWorker::new(
                CLASS,
                executable,
                kernel,
                cache,
                1,
                Duration::from_secs(seconds),
            )?
            .with_profile(cpus, memory)?,
        );
        let directory = tempfile::tempdir()?;
        return tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?
            .block_on(probe(worker, image, directory, seconds, memory));
    }
    let root = args
        .next()
        .map(|path| -> Result<_> {
            let id = args
                .next()
                .context("missing root identity")?
                .into_string()
                .map_err(|_| anyhow::anyhow!("invalid identity"))?;
            Ok((PathBuf::from(path), id))
        })
        .transpose()?;
    ensure!(args.next().is_none());
    if mode == "--confined-session" {
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))]
        worker_os::confine()?;
        #[cfg(not(all(
            target_os = "linux",
            any(target_arch = "x86_64", target_arch = "aarch64")
        )))]
        anyhow::bail!("unsupported worker confinement platform");
    } else {
        ensure!(mode == "--session");
    }
    #[cfg(unix)]
    restrict(seconds)?;
    let (cpus, memory, bytes) = IsolatedWorker::read_session(std::io::stdin().lock())?;
    let image = Image::compile_cached_with_cpus(&std::fs::read(kernel)?, &cache, cpus)?;
    let image = if let Some((path, id)) = root {
        use cellar_container::unkernel::Distro;
        ensure!(
            path.is_absolute()
                && (mode != "--confined-session" || path == std::path::Path::new("/root-image"))
        );
        let bytes = std::fs::read(path)?;
        match id.as_str() {
            "alpine" => image.with_distro(Distro::Alpine, bytes)?,
            "debian" => image.with_distro(Distro::Debian, bytes)?,
            _ => image.with_rootfs(
                bytes,
                id.strip_prefix("kwroot:").context("unknown worker root")?,
            )?,
        }
    } else {
        image
    };
    let config = Config::wasmtime(CLASS, Arc::new(image), Ownership::LocalChecksAndExpiry)?
        .limits(1, memory, Duration::from_secs(seconds))?;
    let runtime = Arc::new(Unkernel::new(config));
    let directory = tempfile::tempdir()?;
    let output = Arc::new(Mutex::new(None));
    let pipe = output.clone();
    let input = Mutex::new(Some(bytes));
    let response = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(async {
            let host = Host::start(directory.path().into(), 1, seconds, move || {
                Arc::new(Private {
                    provider: runtime.clone(),
                    input: Mutex::new(input.lock().unwrap().take()),
                    output: pipe.clone(),
                })
            })
            .await?;
            let outcome = host.call("worker", "POST", Default::default()).await;
            host.shutdown().await?;
            outcome
        })?;
    ensure!(response == "completed");
    let bytes = output
        .lock()
        .unwrap()
        .take()
        .context("missing session output")?;
    std::io::stdout().lock().write_all(&bytes)?;
    Ok(())
}

#[cfg(test)]
mod root_contract {
    use super::*;

    struct Reader(Unkernel, IsolatedWorker);

    impl Cell for Reader {
        fn invoke(self: Arc<Self>, ctx: Context, event: Invocation) -> HandlerFuture<Output> {
            Box::pin(async move {
                if !matches!(event, Invocation::Fetch(_)) {
                    return Ok(Output::Done);
                }
                for _ in 0..2 {
                    let job = Job::new([
                        "sh",
                        "-ec",
                        r#"test ! -e /etc/job-marker; touch /etc/job-marker; . /etc/os-release; printf %s "$ID""#,
                    ]);
                    let result = self.0.run_isolated(&ctx, &self.1, job).await?;
                    ensure!(
                        result.exit_code == 0 && result.stdout == b"alpine",
                        "{result:?}"
                    );
                }
                Ok(Output::Http(
                    Response::from_json(&json!("alpine"))?.into_http(&ctx)?,
                ))
            })
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn private_root_across_workers() -> Result<()> {
        let repo = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .canonicalize()?;
        let artifacts = repo.join("tools/qualification/unkernel");
        let root = artifacts.join("alpine.erofs");
        let kernel = artifacts.join("unkernel.wasm");
        let cache = tempfile::tempdir()?;
        let directory = tempfile::tempdir()?;
        let image = Image::compile_cached(&std::fs::read(&kernel)?, cache.path())?.with_rootfs(
            std::fs::read(&root)?,
            "562fe5903b78ff621cb06ba89c16a07a62eb951fbbad3a2873975a09541c28bc",
        )?;
        let worker = IsolatedWorker::new(
            CLASS,
            repo.join("target/debug/examples/unkernel-worker"),
            kernel,
            cache.path().into(),
            1,
            Duration::from_secs(120),
        )?
        .with_root(root, &image)?;
        let config = Config::wasmtime(CLASS, Arc::new(image), Ownership::LocalChecksAndExpiry)?
            .limits(1, 96, Duration::from_secs(120))?;
        let reader = Arc::new(Reader(Unkernel::new(config), worker));
        let host = Host::start(directory.path().into(), 1, 270, move || reader.clone()).await?;
        let result = host.call("reader", "GET", Default::default()).await;
        host.shutdown().await?;
        ensure!(result? == "alpine");
        Ok(())
    }
}
