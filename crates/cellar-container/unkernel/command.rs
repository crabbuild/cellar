// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Bounded native process I/O shared by disposable jobs, templates and workspaces.
use super::{job::LIMITS, Job, MAX_BYTES};
use crate::{Operation, Session};
use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellar::{
    asyncrt,
    sdk::{containers::FilePath, Context},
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

#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CommandIo {
    env: BTreeMap<String, String>,
    cwd: Option<String>,
    user: Option<String>,
    stdin: Vec<u8>,
    timeout: Option<Duration>,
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
    #[cfg(feature = "unkernel")]
    pub(super) fn is_default(&self) -> bool {
        self.stdin.is_empty()
            && self.output.is_none()
            && self.timeout.is_none()
            && self.user.is_none()
            && self.cwd.is_none()
            && self.env.is_empty()
    }

    pub(super) fn configure(&self, input: &mut Value, remaining: usize) -> Result<()> {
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
        ensure!(self.output.is_none(), "run_once requires buffered output");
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
        command: Value,
    ) -> Result<Value> {
        // Keep the concurrent pipe futures off the worker stack. Even buffered
        // commands would otherwise reserve space for all four operations.
        let run: futures_util::future::BoxFuture<'_, Result<Value>> =
            if self.stdin.is_empty() && self.output.is_none() {
                Box::pin(session.execute(context, Operation::ExecOutput, command, &LIMITS))
            } else {
                Box::pin(self.pipes(session, context, command))
            };
        match self.timeout {
            Some(timeout) => asyncrt::timeout(timeout, run)
                .await
                .context(CommandTimeout)?,
            None => run.await,
        }
    }

    async fn pipes(&self, session: &Session, context: &Context, command: Value) -> Result<Value> {
        let call = |op, input| Box::pin(session.execute(context, op, input, &LIMITS));
        let limit = command["max_bytes"]
            .as_u64()
            .context("missing output limit")? as usize;
        ensure!(limit <= MAX_BYTES, "invalid output limit");
        let remaining = AtomicUsize::new(limit);
        let id = call(Operation::Exec, json!({"options":command["options"]})).await?;
        let handle = json!({"id":id});
        // All three pipes must progress together, including while a guest
        // produces output before consuming the rest of its input.
        let send = async {
            for bytes in self.stdin.chunks(16384) {
                call(
                    Operation::WriteStdin,
                    json!({"id":id,"data":STANDARD.encode(bytes)}),
                )
                .await?;
            }
            call(Operation::CloseStdin, handle.clone()).await
        };
        let drain = async |op| {
            let mut buffer = Vec::new();
            loop {
                let value = call(op, handle.clone()).await?;
                let bytes = STANDARD.decode(value.as_str().context("invalid pipe data")?)?;
                if bytes.is_empty() {
                    return Ok::<_, anyhow::Error>(buffer);
                }
                remaining
                    .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                        n.checked_sub(bytes.len())
                    })
                    .map_err(|_| anyhow::anyhow!("guest output exceeds limit"))?;
                if let Some(sender) = &self.output {
                    let chunk = if op == Operation::ReadStdout {
                        OutputChunk::Stdout(bytes)
                    } else {
                        OutputChunk::Stderr(bytes)
                    };
                    sender
                        .send(chunk)
                        .await
                        .map_err(|_| anyhow::anyhow!("output receiver closed"))?;
                } else {
                    buffer.extend(bytes);
                }
            }
        };
        let (_, out, err, status) = futures_util::future::try_join4(
            send,
            drain(Operation::ReadStdout),
            drain(Operation::ReadStderr),
            call(Operation::WaitExec, handle.clone()),
        )
        .await?;
        call(Operation::Release, handle).await?;
        Ok(json!({"stdout":STANDARD.encode(out),"stderr":STANDARD.encode(err),"exit_code":status}))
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
