// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! One offline command per child process. Never retry an interrupted call.
use super::{command::CommandIo, Job, ResourceLimit};
use crate::{Cancelled, Validation};
use anyhow::{ensure, Context as _, Result};
use cellar::{
    asyncrt,
    sdk::{containers::ExecOutput, Context},
};
use serde::{Deserialize, Serialize};
use std::{
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::{ChildStdin, ChildStdout},
    sync::{OwnedSemaphorePermit, Semaphore},
};

// JSON byte arrays can expand 4x. The regular Job and response limits
// apply separately, including after decoding untrusted worker output.
const FRAME: usize = 5 << 20;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    command: Vec<String>,
    files: Vec<(String, Vec<u8>)>,
    limit: usize,
    io: Box<CommandIo>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reply {
    exit_code: i64,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

/// Run disposable offline jobs in fresh supervised processes. Supply a trusted
/// absolute worker executable, pinned kernel and private compiler cache. The
/// process boundary does not replace OS resource controls or a tenant sandbox.
pub struct IsolatedWorker {
    class: String,
    executable: PathBuf,
    kernel: PathBuf,
    cache: PathBuf,
    slots: Arc<Semaphore>,
    lifetime: Duration,
    launcher: Option<PathBuf>,
}

struct Guard {
    process: Child,
    _slot: OwnedSemaphorePermit,
    _scratch: tempfile::TempDir,
}

impl Drop for Guard {
    fn drop(&mut self) {
        // Last-resort path for cancellation or domain shutdown. Retain the
        // permit until the child has terminated even during unwinding.
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

impl IsolatedWorker {
    /// Capacity is fail-fast. Lifetime includes kernel compilation and boot.
    pub fn new(
        class: impl Into<String>,
        executable: PathBuf,
        kernel: PathBuf,
        cache: PathBuf,
        capacity: usize,
        lifetime: Duration,
    ) -> Result<Self> {
        let class = class.into();
        ensure!(
            !class.is_empty()
                && executable.is_absolute()
                && kernel.is_absolute()
                && cache.is_absolute()
                && (1..=1024).contains(&capacity)
                && !lifetime.is_zero()
                && lifetime <= Duration::from_secs(86400),
            Validation
        );
        Ok(Self {
            class,
            executable,
            kernel,
            cache,
            slots: Arc::new(Semaphore::new(capacity)),
            lifetime,
            launcher: None,
        })
    }

    /// Require Linux user, network, mount and PID namespaces for each job.
    /// Supply a trusted absolute bubblewrap executable. No host cache is
    /// mounted in this mode. Failure to set up isolation fails the job.
    pub fn confined(mut self, bubblewrap: PathBuf) -> Result<Self> {
        ensure!(
            cfg!(target_os = "linux") && bubblewrap.is_absolute(),
            Validation
        );
        self.launcher = Some(bubblewrap);
        Ok(self)
    }

    fn command(&self) -> Command {
        let mut command = if let Some(launcher) = &self.launcher {
            let mut command = Command::new(launcher);
            // Explicit namespace requests are mandatory. In particular,
            // --unshare-all would allow the user namespace to be skipped.
            command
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
                .arg(&self.executable)
                .args(["/worker", "--ro-bind"])
                .arg(&self.kernel)
                .args(["/kernel", "--", "/worker", "/kernel", "/tmp/cache"]);
            command
        } else {
            let mut command = Command::new(&self.executable);
            command.arg(&self.kernel).arg(&self.cache);
            command
        };
        command
            .env_clear()
            .arg(self.lifetime.as_secs().max(1).to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        if self.launcher.is_some() {
            command.arg("--confined");
        }
        command
    }

    /// Execute with bounded stdin, files and buffered output. Network grants,
    /// persistent disks and live streams require the embedded provider.
    pub async fn run(&self, context: &Context, mut job: Job) -> Result<ExecOutput> {
        let authority = context.container_provider_authority()?;
        ensure!(
            context
                .identity()
                .is_some_and(|cell| cell.class == self.class),
            Validation
        );
        let signal = job.signal.take();
        if signal.as_ref().is_some_and(|s| s.aborted()) {
            return Err(Cancelled {
                before_dispatch: true,
            }
            .into());
        }
        job.validate_resume()?;
        ensure!(job.io.buffered(), Validation);
        let limit = job.output_limit();
        let frame = serde_json::to_vec(&Request {
            limit,
            io: job.io,
            files: job.files,
            command: job.command,
        })?;
        ensure!(frame.len() <= FRAME, Validation);
        let slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| ResourceLimit::Guests)?;
        let command = self.command();
        let cancelled = async {
            if let Some(signal) = signal {
                signal.cancelled().await
            } else {
                std::future::pending().await
            }
        };
        authority.before_effect(context).await?;
        let result = asyncrt::select_biased! { "abort and expiry take priority over a late worker reply";
            _ = cancelled => Err(Cancelled{before_dispatch:false}.into()),
            _ = asyncrt::sleep(self.lifetime) => Err(super::CommandTimeout.into()),
            value = exchange(command,slot,frame,limit) => value,
        };
        authority.check(context)?;
        result
    }

    /// Decode the private worker protocol for the companion executable.
    #[doc(hidden)]
    pub fn decode(frame: &[u8]) -> Result<Job> {
        ensure!(frame.len() <= FRAME, Validation);
        let request: Request = serde_json::from_slice(frame)?;
        let mut job = Job::new(request.command).max_output_bytes(request.limit);
        job.files = request.files;
        job.io = request.io;
        job.validate_resume()?;
        Ok(job)
    }
}

async fn exchange(
    mut command: Command,
    slot: OwnedSemaphorePermit,
    frame: Vec<u8>,
    limit: usize,
) -> Result<ExecOutput> {
    let mut child = asyncrt::try_blocking(move || {
        let scratch = tempfile::tempdir()?;
        command
            .current_dir(scratch.path())
            .env("TMPDIR", scratch.path())
            .spawn()
            .map(|process| Guard {
                _scratch: scratch,
                process,
                _slot: slot,
            })
    })?
    .await??;
    let mut stdin =
        ChildStdin::from_std(child.process.stdin.take().context("missing worker input")?)?;
    let stdout = ChildStdout::from_std(
        child
            .process
            .stdout
            .take()
            .context("missing worker output")?,
    )?;
    stdin.write_all(&frame).await?;
    drop(stdin);
    let mut bytes = Vec::new();
    stdout
        .take((FRAME + 1) as u64)
        .read_to_end(&mut bytes)
        .await?;
    ensure!(bytes.len() <= FRAME, "worker reply exceeds limit");
    // Keep waiting cancellable even if a worker closes stdout and hangs.
    loop {
        if let Some(status) = child.process.try_wait()? {
            ensure!(status.success(), "Linux worker failed ({status})");
            break;
        }
        asyncrt::sleep(Duration::from_millis(2)).await;
    }
    let reply: Reply = serde_json::from_slice(&bytes)?;
    ensure!(
        reply.stderr.len() + reply.stdout.len() <= limit,
        "worker output exceeds limit"
    );
    Ok(ExecOutput {
        exit_code: reply.exit_code,
        stdout: reply.stdout,
        stderr: reply.stderr,
    })
}
