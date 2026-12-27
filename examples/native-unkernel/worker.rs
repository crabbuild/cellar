// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Trusted, one-shot worker executable for IsolatedWorker.
mod host;

use anyhow::{ensure, Context as _, Result};
use cellar::sdk::{http::Response, Cell, Context, HandlerFuture, Invocation, Output};
use cellar_container::{
    unkernel::{Config, Image, IsolatedWorker, Job, Unkernel},
    Ownership,
};
use host::{Host, CLASS};
use serde_json::json;
use std::{io::Read, path::PathBuf, sync::Arc, time::Duration};

struct Probe(Arc<IsolatedWorker>);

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
            Ok(Output::Http(
                Response::from_json(&json!("passed"))?.into_http(&ctx)?,
            ))
        })
    }
}

struct Worker(Arc<Unkernel>, Job);

impl Cell for Worker {
    fn invoke(self: Arc<Self>, ctx: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            if !matches!(event, Invocation::Fetch(_)) {
                return Ok(Output::Done);
            }
            let out = self.0.run(&ctx, self.1.clone()).await?;
            let response =
                json!({"exit_code":out.exit_code,"stdout":out.stdout,"stderr":out.stderr});
            Ok(Output::Http(
                Response::from_json(&response)?.into_http(&ctx)?,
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

#[allow(clippy::disallowed_methods)] // CLI startup outside an execution domain.
fn main() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    let kernel = PathBuf::from(args.next().context("kernel")?);
    let cache = PathBuf::from(args.next().context("cache")?);
    let seconds: u64 = args.next().context("lifetime")?.to_string_lossy().parse()?;
    ensure!(kernel.is_absolute() && cache.is_absolute() && (1..=86400).contains(&seconds));
    let flag = args.next();
    if flag.as_deref() == Some(std::ffi::OsStr::new("--self-test")) {
        let mut worker = IsolatedWorker::new(
            CLASS,
            std::env::current_exe()?,
            kernel,
            cache,
            1,
            Duration::from_secs(seconds),
        )?;
        if let Some(launcher) = args.next() {
            worker = worker.confined(launcher.into())?;
        }
        ensure!(args.next().is_none());
        let worker = Arc::new(worker);
        let directory = tempfile::tempdir()?;
        return tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?
            .block_on(async {
                let host = Host::start(directory.path().into(), 1, seconds * 2 + 10, move || {
                    Arc::new(Probe(worker.clone()))
                })
                .await?;
                let result = host.call("test", "POST", Default::default()).await;
                host.shutdown().await?;
                ensure!(result? == "passed");
                Ok(())
            });
    }
    let confined = flag.is_some();
    if let Some(flag) = flag {
        ensure!(flag == "--confined" && args.next().is_none());
        // Check the actual view seen by the process before reading a job.
        ensure!(std::fs::read_link("/proc/self/exe")? == std::path::Path::new("/worker"));
        ensure!(!std::path::Path::new("/etc/passwd").try_exists()?);
        ensure!(std::fs::read_to_string("/proc/net/dev")?
            .lines()
            .skip(2)
            .all(|line| line.trim_start().starts_with("lo:")));
    }
    #[cfg(unix)]
    restrict(seconds)?;
    let mut bytes = Vec::new();
    std::io::stdin()
        .take((5 << 20) + 1)
        .read_to_end(&mut bytes)?;
    let job = IsolatedWorker::decode(&bytes)?;
    let bytes = std::fs::read(kernel)?;
    let image = if confined {
        Image::compile(&bytes)?
    } else {
        Image::compile_cached(&bytes, &cache)?
    };
    let config = Config::wasmtime(CLASS, Arc::new(image), Ownership::LocalChecksAndExpiry)?
        .limits(1, 96, Duration::from_secs(seconds))?;
    let runtime = Arc::new(Unkernel::new(config));
    let directory = tempfile::tempdir()?;
    let response = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(async {
            let host = Host::start(directory.path().into(), 1, seconds, move || {
                Arc::new(Worker(runtime.clone(), job.clone()))
            })
            .await?;
            let outcome = host.call("worker", "POST", Default::default()).await;
            host.shutdown().await?;
            outcome
        })?;
    cellar::cli_output::Output::new(cellar::cli_output::Format::Text)
        .line(format_args!("{response}"))?;
    Ok(())
}
