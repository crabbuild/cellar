// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A single invocation owns a worker process and its private Ethernet port.
//! The calling cell retains all durable keys and gateway authorization.
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod cpu;
mod link;
mod session;
mod wire;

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

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Reply {
    exit_code: i64,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

/// Run commands in fresh supervised processes. Supply a trusted
/// absolute worker executable, pinned kernel and private compiler cache. The
/// process boundary does not replace OS resource controls or a tenant sandbox.
pub struct IsolatedWorker {
    class: String,
    executable: PathBuf,
    kernel: PathBuf,
    cache: PathBuf,
    slots: Arc<Semaphore>,
    lifetime: Duration,
}

struct Permit {
    _slot: OwnedSemaphorePermit,
    provider: Option<session::Reservation>,
}

struct Guard {
    process: Child,
    reaped: bool,
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    meter: Option<cpu::Meter>,
    _slot: Permit,
    _scratch: tempfile::TempDir,
}

impl Drop for Guard {
    fn drop(&mut self) {
        // Last-resort path for cancellation or domain shutdown. Retain the
        // permit until the child has terminated even during unwinding.
        if self.reaped {
            return;
        }
        let _ = self.process.kill();
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        if self.meter.is_some() {
            let _ = self.poll_metered(true);
        }
        if !self.reaped {
            let _ = self.process.wait();
        }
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
        })
    }

    /// Run a buffered offline command. For policy-controlled networking or
    /// durable state use Unkernel::run_isolated or Workspace::run_isolated.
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
        let (command, slot) = self.command()?;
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
            value = exchange(command,slot,frame,None,FRAME) => value,
        };
        authority.check(context)?;
        let reply: Reply = serde_json::from_slice(&result?)?;
        reply.checked(limit)
    }

    fn command(&self) -> Result<(Command, Permit)> {
        let slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| ResourceLimit::Guests)?;
        let mut command = Command::new(&self.executable);
        command
            .env_clear()
            .arg(&self.kernel)
            .arg(&self.cache)
            .arg(self.lifetime.as_secs().max(1).to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        Ok((
            command,
            Permit {
                _slot: slot,
                provider: None,
            },
        ))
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
    slot: Permit,
    frame: Vec<u8>,
    network: Option<super::Network>,
    limit: usize,
) -> Result<Vec<u8>> {
    let (mut child, socket) = asyncrt::try_blocking(move || {
        let scratch = tempfile::tempdir()?;
        let socket = link::bind_host(network, scratch.path())?;
        let process = command
            .current_dir(scratch.path())
            .env("TMPDIR", scratch.path())
            .spawn()?;
        Ok::<_, anyhow::Error>((
            Guard {
                _scratch: scratch,
                process,
                reaped: false,
                #[cfg(any(target_os = "linux", target_os = "macos"))]
                meter: slot
                    .provider
                    .as_ref()
                    .and_then(|r| r.lease.as_ref())
                    .and_then(cpu::Meter::new),
                _slot: slot,
            },
            socket,
        ))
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
    let transfer = async move {
        stdin.write_all(&frame).await?;
        drop(frame);
        drop(stdin);
        let mut bytes = Vec::new();
        stdout
            .take((limit + 1) as u64)
            .read_to_end(&mut bytes)
            .await?;
        ensure!(bytes.len() <= limit, "worker reply exceeds limit");
        Ok::<_, anyhow::Error>(bytes)
    };
    // Poll concurrently, including while the worker is blocked on a pipe.
    // Never publish a valid-looking frame before the final CPU charge.
    let (bytes, ()) = link::drive(
        socket,
        futures_util::future::try_join(transfer, child.wait()),
    )
    .await?;
    Ok(bytes)
}

impl Guard {
    async fn wait(&mut self) -> Result<()> {
        loop {
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            if self.meter.is_some() {
                if self.poll_metered(false)? {
                    return Ok(());
                }
                asyncrt::sleep(Duration::from_millis(10)).await;
                continue;
            }
            if let Some(status) = self.process.try_wait()? {
                self.reaped = true;
                ensure!(status.success(), "Linux worker failed ({status})");
                return Ok(());
            }
            asyncrt::sleep(Duration::from_millis(2)).await;
        }
    }
}

impl Reply {
    fn checked(self, limit: usize) -> Result<ExecOutput> {
        ensure!(
            self.stderr.len() + self.stdout.len() <= limit,
            "worker output exceeds limit"
        );
        Ok(ExecOutput {
            exit_code: self.exit_code,
            stdout: self.stdout,
            stderr: self.stderr,
        })
    }
}
