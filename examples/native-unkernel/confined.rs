// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Opt-in Linux namespace launcher for IsolatedWorker. Install next to
//! the trusted unkernel-worker binary. The parent still owns supervision.
#![recursion_limit = "256"]
#![allow(clippy::disallowed_methods)] // CLI process setup and namespace checks.

mod host;

use anyhow::{ensure, Context as _, Result};
use cellule::sdk::{http::Response, Cell, Context, HandlerFuture, Invocation, Output};
use cellule_container::unkernel::{IsolatedWorker, Job};
use host::{Host, CLASS};
use serde_json::json;
use std::{path::PathBuf, sync::Arc, time::Duration};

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

fn main() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    let kernel = PathBuf::from(args.next().context("kernel")?);
    let cache = PathBuf::from(args.next().context("cache")?);
    let seconds: u64 = args.next().context("lifetime")?.to_string_lossy().parse()?;
    ensure!(kernel.is_absolute() && cache.is_absolute() && (1..=86400).contains(&seconds));
    let flag = args.next();
    if flag.as_deref() == Some(std::ffi::OsStr::new("--self-test")) {
        let worker = IsolatedWorker::new(
            CLASS,
            std::env::current_exe()?,
            kernel,
            cache,
            1,
            Duration::from_secs(seconds),
        )?;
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
    #[cfg(target_os = "linux")]
    {
        use std::{
            os::unix::{
                fs::{DirBuilderExt, FileTypeExt},
                process::CommandExt,
            },
            process::Command,
        };
        if flag.as_deref() == Some(std::ffi::OsStr::new("--inside")) {
            // Verify the companion's view before accepting an input frame.
            ensure!(std::fs::read_link("/proc/self/exe")? == std::path::Path::new("/entry"));
            ensure!(!std::path::Path::new("/etc/passwd").try_exists()?);
            ensure!(std::fs::read_to_string("/proc/net/dev")?
                .lines()
                .skip(2)
                .all(|line| line.trim_start().starts_with("lo:")));
            ensure!(
                kernel == std::path::Path::new("/kernel")
                    && cache == std::path::Path::new("/tmp/cache")
            );
            std::fs::DirBuilder::new().mode(0o700).create(&cache)?;
            let mut worker = Command::new("/worker");
            worker.arg(kernel).arg(cache).arg(seconds.to_string());
            ensure!(args.next().as_deref() == Some(std::ffi::OsStr::new("--session")));
            worker.arg("--confined-session");
            if let Some(id) = args.next() {
                worker.arg("/root-image").arg(id);
            }
            ensure!(args.next().is_none());
            return Err(worker.exec().into());
        }
        ensure!(flag.as_deref() == Some(std::ffi::OsStr::new("--session")));
        let root = args
            .next()
            .map(|path| -> Result<_> {
                let path = PathBuf::from(path);
                ensure!(path.is_absolute() && std::fs::symlink_metadata(&path)?.is_file());
                Ok((path, args.next().context("missing root identity")?))
            })
            .transpose()?;
        ensure!(args.next().is_none());
        let launcher = std::env::current_exe()?;
        let executable = launcher.with_file_name("unkernel-worker");
        let mut command = Command::new("/usr/bin/bwrap");
        // Explicit namespace requests are mandatory. No less restricted fallback.
        command
            .env_clear()
            .args([
                "--unshare-user",
                "--unshare-pid",
                "--unshare-net",
                "--unshare-ipc",
                "--unshare-uts",
                "--die-with-parent",
                "--new-session",
                "--cap-drop",
                "ALL",
                "--clearenv",
                "--setenv",
                "TMPDIR",
                "/tmp",
                // The cache starts empty. Limit Wasmtime compilation fan-out
                // independently of the host's advertised logical CPU count.
                "--setenv",
                "RAYON_NUM_THREADS",
                "2",
                "--ro-bind",
                "/usr/lib",
                "/usr/lib",
                "--ro-bind-try",
                "/usr/lib64",
                "/usr/lib64",
                "--ro-bind-try",
                "/lib",
                "/lib",
                "--ro-bind-try",
                "/lib64",
                "/lib64",
                "--proc",
                "/proc",
                "--dev",
                "/dev",
                "--tmpfs",
                "/tmp",
                "--chdir",
                "/tmp",
                "--ro-bind",
            ])
            .arg(&executable)
            .args(["/worker", "--ro-bind"])
            .arg(&launcher)
            .args(["/entry", "--ro-bind"])
            .arg(kernel)
            .arg("/kernel");
        if let Some((path, _)) = &root {
            command.arg("--ro-bind").arg(path).arg("/root-image");
        }
        // Only the private Ethernet port is visible to the child. No host
        // cache, SQLite directory, environment or host network namespace.
        let port = std::env::current_dir()?.join("port");
        if port.try_exists()? {
            ensure!(std::fs::symlink_metadata(&port)?.is_dir());
            ensure!(std::fs::symlink_metadata(port.join("router"))?
                .file_type()
                .is_socket());
            command.arg("--bind").arg(port).arg("/tmp/port");
        }
        command
            .args(["--", "/entry", "/kernel", "/tmp/cache"])
            .arg(seconds.to_string())
            .args(["--inside", "--session"]);
        if let Some((_, id)) = root {
            command.arg(id);
        }
        Err(command.exec().into())
    }
    #[cfg(not(target_os = "linux"))]
    anyhow::bail!("Linux namespaces required")
}
