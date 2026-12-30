// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bounded native process I/O shared by disposable jobs, templates and workspaces.
use super::{wasm, Job, JobGuest, Run, MAX_BYTES};
use crate::{Cancelled, Session};
use anyhow::{ensure, Context as _, Result};
use cellule::{
    asyncrt,
    sdk::{
        containers::{ExecOutput, FilePath, ProviderAuthority},
        Context,
    },
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};
use tokio::sync::mpsc;

/// A live pipe fragment. Frames need not be whole lines or valid UTF-8.
#[derive(Debug, PartialEq, Eq)]
pub enum OutputChunk {
    Stdout(Vec<u8>),
    Stderr(Vec<u8>),
}

/// The command deadline expired. External effects may have happened.
#[derive(Debug)]
pub struct CommandTimeout;

impl std::fmt::Display for CommandTimeout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Linux command timed out")
    }
}

impl std::error::Error for CommandTimeout {}

const MAX_TRANSFER: usize = 256 << 20;

// One stdin write fills one kwtty batch and waits for admission before
// offering the next bytes. Small interactive writes still go immediately.
pub(super) const STDIN_BATCH: usize = 32 << 10;

// Only a private JobGuest can use binary I/O. Its run is published once
// and cannot be replaced under a command. Retain the event checks across
// backpressure, including while waiting for a user-supplied input chunk.
struct Invocation<'a> {
    run: &'a Run,
    vm: &'a wasm::Guest,
    context: &'a Context,
    authority: &'a ProviderAuthority,
}

impl Invocation<'_> {
    fn check(&self) -> Result<()> {
        self.authority.check(self.context)?;
        self.vm.check_cpu()?;
        // Retirement can race a dispatched command. Never classify this
        // as a pre-dispatch refusal, even if no output has arrived.
        ensure!(
            self.run.running(),
            Cancelled {
                before_dispatch: false
            }
        );
        Ok(())
    }

    async fn deliver<T>(&self, sink: &mpsc::Sender<T>, value: T) -> Result<()> {
        let permit = sink
            .reserve()
            .await
            .map_err(|_| anyhow::anyhow!("output receiver closed"))?;
        self.check()?;
        permit.send(value);
        Ok(())
    }

    async fn before_effect(&self) -> Result<()> {
        self.authority.before_effect(self.context).await?;
        self.check()
    }
}

#[derive(Clone)]
struct Upload {
    expected: usize,
    source: std::sync::Arc<std::sync::Mutex<Option<mpsc::Receiver<Vec<u8>>>>>,
}

#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CommandIo {
    env: BTreeMap<String, String>,
    cwd: Option<String>,
    user: Option<String>,
    stdin: Vec<u8>,
    timeout: Option<Duration>,
    #[serde(skip)]
    upload: Option<Upload>,
    #[serde(skip)]
    pub(super) download: Option<(usize, mpsc::Sender<Vec<u8>>)>,
    #[serde(skip)]
    pub(super) output: Option<mpsc::Sender<OutputChunk>>,
}

impl Job {
    /// Start the command in an existing absolute guest directory.
    pub fn cwd(mut self, path: impl Into<String>) -> Self {
        self.io.cwd = Some(path.into());
        self
    }

    /// Set an environment variable for this invocation only. Last value wins.
    pub fn env(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.io.env.insert(name.into(), value.into());
        self
    }

    /// Select a guest user for this command. Staged files still belong to root.
    pub fn user(mut self, user: impl Into<String>) -> Self {
        self.io.user = Some(user.into());
        self
    }

    /// Feed binary stdin and close it. Stdin shares the 1 MiB staging budget.
    pub fn stdin(mut self, bytes: impl Into<Vec<u8>>) -> Self {
        self.io.stdin = bytes.into();
        self
    }

    /// Feed exactly `length` stdin bytes in nonempty chunks up to 1 MiB.
    /// Send concurrently and drop the sender at EOF. The maximum is 256 MiB.
    /// The channel is consumed once even when the job has been cloned.
    pub fn stdin_stream(mut self, length: usize, source: mpsc::Receiver<Vec<u8>>) -> Result<Self> {
        ensure!(
            self.io.upload.is_none() && self.io.stdin.is_empty(),
            "duplicate stdin"
        );
        self.io.upload(length, source)?;
        Ok(self)
    }

    /// Limit command execution including pipe backpressure, excluding boot,
    /// file staging, checkpoint publication and cleanup. Maximum one day.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.io.timeout = Some(timeout);
        self
    }

    /// Deliver bounded live output instead of accumulating it in ExecOutput.
    /// Drain concurrently. Closing the receiver aborts delivery. The output
    /// budget still applies across both pipes. Unsupported with run_once.
    pub fn stream_to(mut self, channel: mpsc::Sender<OutputChunk>) -> Self {
        self.io.output = Some(channel);
        self
    }
}

impl CommandIo {
    pub(super) fn buffered(&self) -> bool {
        self.output.is_none() && self.upload.is_none() && self.download.is_none()
    }

    pub(super) fn take_upload(&mut self) -> Result<Option<(usize, mpsc::Receiver<Vec<u8>>)>> {
        self.upload
            .take()
            .map(|upload| {
                let rx = upload
                    .source
                    .lock()
                    .unwrap()
                    .take()
                    .context("stream already consumed")?;
                Ok((upload.expected, rx))
            })
            .transpose()
    }

    pub(super) fn upload(
        &mut self,
        expected: usize,
        source: mpsc::Receiver<Vec<u8>>,
    ) -> Result<()> {
        ensure!(self.stdin.is_empty(), "duplicate stdin");
        ensure!(expected <= MAX_TRANSFER, "file exceeds stream limit");
        self.upload = Some(Upload {
            expected,
            source: std::sync::Arc::new(std::sync::Mutex::new(Some(source))),
        });
        Ok(())
    }

    pub(super) fn download(&mut self, maximum: usize, sink: mpsc::Sender<Vec<u8>>) -> Result<()> {
        ensure!(
            (1..=MAX_TRANSFER).contains(&maximum),
            "invalid file stream limit"
        );
        self.download = Some((maximum, sink));
        Ok(())
    }

    #[cfg(feature = "unkernel")]
    pub(super) fn is_default(&self) -> bool {
        self.stdin.is_empty()
            && self.buffered()
            && self.timeout.is_none()
            && self.user.is_none()
            && self.cwd.is_none()
            && self.env.is_empty()
    }

    pub(super) fn configure(&self, input: &mut Value, remaining: usize) -> Result<()> {
        ensure!(
            self.upload.is_none() || self.stdin.is_empty(),
            "duplicate stdin"
        );
        ensure!(self.stdin.len() <= remaining, "job input exceeds 1 MiB");
        if let Some(timeout) = self.timeout {
            ensure!(
                !timeout.is_zero() && timeout <= Duration::from_secs(86400),
                "invalid command timeout"
            );
        }
        let opts = &mut input["options"];
        if let Some(cwd) = &self.cwd {
            FilePath::new(cwd)?;
            opts["cwd"] = json!(cwd);
        }
        if let Some(user) = &self.user {
            opts["user"] = json!(user);
        }
        if !self.env.is_empty() {
            let mut pairs = opts["env"].as_array().cloned().unwrap_or_default();
            for (name, value) in &self.env {
                ensure!(!name.starts_with("UNKERNEL_OCI_"), "reserved OCI variable");
                pairs.push(json!([name, value]));
            }
            opts["env"] = Value::Array(pairs);
        }
        Ok(())
    }

    pub(super) fn receipt(&self, hash: &mut Sha256) -> Result<()> {
        ensure!(self.buffered(), "run_once requires buffered output");
        if !self.stdin.is_empty() || self.timeout.is_some() {
            hash.update(b"\xffio");
            hash.update(self.timeout.map_or(0, |d| d.as_nanos()).to_le_bytes());
            hash.update((self.stdin.len() as u64).to_le_bytes());
            hash.update(&self.stdin);
        }
        Ok(())
    }

    pub(super) async fn execute(
        &self,
        session: &Session,
        context: &Context,
        guest: &JobGuest,
        command: Value,
    ) -> Result<ExecOutput> {
        // Job::prepare validated the same options and limits as the adapter.
        // Each parallel command has its own session and control lock.
        let run = guest.run.get().context("missing command guest")?;
        let candidate = context.container_provider_authority()?;
        let invocation = Invocation {
            run,
            vm: run.wasm()?,
            context,
            authority: session.authority.get_or_init(|| candidate),
        };
        invocation.check()?;
        let limit = usize::try_from(
            command["max_bytes"]
                .as_u64()
                .context("missing output limit")?,
        )?;
        ensure!(limit <= MAX_BYTES, "invalid output limit");
        let execute = async {
            let _control = session.control.lock().await;
            invocation.before_effect().await?;
            let guard = run.command_guard();
            let options = &command["options"];
            let result = if self.stdin.is_empty() && self.buffered() {
                invocation.vm.command_output(options, limit).await
            } else {
                // Keep the four concurrent pipe futures off the worker stack.
                Box::pin(self.pipes(&invocation, options, limit)).await
            };
            invocation.check()?;
            let output = result?;
            guard.disarm();
            Ok(output)
        };
        match self.timeout {
            Some(timeout) => asyncrt::timeout(timeout, execute)
                .await
                .context(CommandTimeout)?,
            None => execute.await,
        }
    }

    async fn pipes(
        &self,
        invocation: &Invocation<'_>,
        options: &Value,
        limit: usize,
    ) -> Result<ExecOutput> {
        let _capacity = invocation.vm.reserve_pipes()?;
        let process = invocation.vm.open_process(options).await?;
        invocation.check()?;
        let remaining = AtomicUsize::new(self.download.as_ref().map_or(limit, |(max, _)| *max));
        // All three pipes must progress together, including while a guest
        // produces output before consuming the rest of its input.
        let send = async {
            let write = async |data: &[u8]| -> Result<()> {
                for bytes in data.chunks(STDIN_BATCH) {
                    invocation.before_effect().await?;
                    process.write(bytes).await?;
                    invocation.check()?;
                }
                Ok(())
            };
            if let Some(upload) = &self.upload {
                let mut rx = upload
                    .source
                    .lock()
                    .unwrap()
                    .take()
                    .context("file stream already consumed")?;
                let mut left = upload.expected;
                while let Some(chunk) = rx.recv().await {
                    ensure!(
                        (1..=MAX_BYTES).contains(&chunk.len()),
                        "invalid upload chunk"
                    );
                    left = left
                        .checked_sub(chunk.len())
                        .context("file longer than declared")?;
                    write(&chunk).await?;
                }
                ensure!(left == 0, "incomplete file upload");
            } else {
                write(&self.stdin).await?;
            }
            invocation.before_effect().await?;
            process.close().await?;
            invocation.check()
        };
        let drain = async |stderr| {
            let mut buffer = Vec::new();
            loop {
                invocation.check()?;
                let bytes = process.read_pipe(stderr, MAX_BYTES).await?;
                invocation.check()?;
                if bytes.is_empty() {
                    return Ok::<_, anyhow::Error>(buffer);
                }
                remaining
                    .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                        n.checked_sub(bytes.len())
                    })
                    .map_err(|_| anyhow::anyhow!("guest output exceeds limit"))?;
                if let Some((_, sink)) = &self.download {
                    ensure!(!stderr, "guest file read failed");
                    invocation.deliver(sink, bytes).await?;
                } else if let Some(sender) = &self.output {
                    let chunk = if stderr {
                        OutputChunk::Stderr(bytes)
                    } else {
                        OutputChunk::Stdout(bytes)
                    };
                    invocation.deliver(sender, chunk).await?;
                } else {
                    buffer.extend(bytes);
                }
            }
        };
        let pipes =
            futures_util::future::try_join4(send, drain(false), drain(true), process.wait());
        // A caller may keep stdin open or stop draining output indefinitely.
        // Neither channel observes the VM being retired by another claim.
        let (_, stdout, stderr, exit_code) = asyncrt::select_biased! {
            "retirement fences pending pipe delivery";
            retired = invocation.run.wait() => {
                retired?;
                return Err(Cancelled { before_dispatch: false }.into());
            },
            result = pipes => result?,
        };
        invocation.before_effect().await?;
        process.release();
        Ok(ExecOutput {
            stdout,
            stderr,
            exit_code,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reject_invalid_sandbox_options_before_execution() {
        for job in [
            Job::new(["true"]).env("A=B", "value"),
            Job::new(["true"]).env("UNKERNEL_OCI_ROUTES", "1"),
            Job::new(["true"]).cwd("/tmp/../bad"),
            Job::new(["true"]).user("a:b"),
            Job::new(["true"]).timeout(Duration::ZERO),
            Job::new(["true"]).timeout(Duration::MAX),
            Job::new(["true"])
                .stdin(vec![1; MAX_BYTES])
                .file("/tmp/x", [1]),
        ] {
            assert!(job.prepare().is_err());
        }
    }
}
