// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A single invocation owns a worker process and its private Ethernet port.
//! The calling cell retains all durable keys and gateway authorization.
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod cpu;
mod link;
mod overlay;
mod session;
mod stream;
mod wire;

use super::{command::CommandIo, Job, ResourceLimit};
use crate::Validation;
use anyhow::{ensure, Context as _, Result};
use cellule::{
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
    profile: wire::Profile,
    class: String,
    root: Option<(PathBuf, String)>,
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
            profile: wire::Profile::BASE,
            root: None,
            class,
            executable,
            kernel,
            cache,
            slots: Arc::new(Semaphore::new(capacity)),
            lifetime,
        })
    }

    /// Require the companion to verify the same private root as the parent.
    /// The path is host configuration and is never taken from a job.
    pub fn with_root(mut self, path: PathBuf, image: &super::Image) -> Result<Self> {
        ensure!(
            path.is_absolute() && image.root_id() != "base" && !image.hardware(),
            Validation
        );
        self.root = Some((path, image.root_id().to_owned()));
        Ok(self)
    }

    fn root_id(&self) -> &str {
        self.root.as_ref().map_or("base", |(_, id)| id.as_str())
    }

    /// Select a worker profile matching the provider. Defaults to one CPU
    /// and 96 MiB. Up to 16 CPUs and 1 GiB are supported. Profiles above
    /// eight CPUs need at least 256 MiB. The parent reserves all CPUs before spawn.
    pub fn with_profile(mut self, cpus: u32, memory_mib: u32) -> Result<Self> {
        self.profile = wire::Profile::new(cpus, memory_mib)?;
        Ok(self)
    }

    /// Run an offline job without a provider governor. For policy-controlled
    /// networking or durable state use Unkernel::run_isolated or Workspace::run_isolated.
    pub async fn run(&self, context: &Context, job: Job) -> Result<ExecOutput> {
        Ok(self
            .execute(None, context, job, false, None, || Ok(()))
            .await?
            .0)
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

    /// Read the bounded bootstrap on the companion worker's private pipe.
    /// Remaining stdin bytes belong to the command and are consumed live.
    #[doc(hidden)]
    pub fn read_session(mut input: impl std::io::Read) -> Result<(u32, u32, Vec<u8>)> {
        let mut number = || -> Result<u32> {
            let mut value = [0; 4];
            input.read_exact(&mut value)?;
            Ok(u32::from_le_bytes(value))
        };
        let profile = wire::Profile::new(number()?, number()?)?;
        let size = number()? as usize;
        ensure!((4..=profile.max()).contains(&size), Validation);
        let mut frame = vec![0; size];
        input.read_exact(&mut frame)?;
        Ok((profile.cpus, profile.mib, frame))
    }
}

async fn exchange(
    mut command: Command,
    slot: Permit,
    frame: Vec<u8>,
    pipes: stream::Pipes,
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
    let stdin = ChildStdin::from_std(child.process.stdin.take().context("missing worker input")?)?;
    let stdout = ChildStdout::from_std(
        child
            .process
            .stdout
            .take()
            .context("missing worker output")?,
    )?;
    let transfer = pipes.transfer(stdin, stdout, frame, limit);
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
