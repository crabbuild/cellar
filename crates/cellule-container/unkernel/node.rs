// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A private, bounded duplex channel to one guest. A lost response never
//! authorizes retransmission. An interrupted write retires the whole guest.
use super::Config;
use anyhow::{ensure, Context as _, Result};
use cellule::asyncrt;
use serde_json::{json, Value};
use std::path::Path;
use std::{
    collections::HashMap,
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{ChildStdin, ChildStdout},
    sync::{mpsc, oneshot, watch},
};
use tokio_util::sync::CancellationToken;

const MAX_FRAME: usize = 2 * 1024 * 1024;
const MAX_PENDING: usize = 64;

type Replies = Mutex<HashMap<String, oneshot::Sender<Result<Value>>>>;

// The domain aborts ordinary tasks on close. Keep a synchronous last-resort
// reaper for that path so shutdown cannot return while a child is still alive.
struct Guest(Child);

impl Guest {
    fn reap(&mut self) -> std::io::Result<()> {
        let _ = self.0.kill();
        self.0.wait().map(|_| ())
    }
}

impl Drop for Guest {
    fn drop(&mut self) {
        let _ = self.reap();
    }
}

pub(super) struct Node {
    tx: mpsc::Sender<Vec<u8>>,
    replies: Arc<Replies>,
    stop: CancellationToken,
}

impl Node {
    pub async fn spawn(
        config: &Config,
        node: &Path,
        package: &Path,
        stop: CancellationToken,
        exit: watch::Sender<Option<i64>>,
    ) -> Result<Self> {
        let mut command = Command::new(node);
        command
            .env_clear()
            .current_dir(package)
            .args(["--input-type=module", "--eval", include_str!("helper.mjs")])
            .arg(package)
            .arg(config.memory_mib.to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        let mut child = asyncrt::try_blocking(move || command.spawn().map(Guest))?
            .await?
            .context("start unkernel helper")?;
        let stdin = ChildStdin::from_std(child.0.stdin.take().context("missing unkernel input")?)?;
        let stdout =
            ChildStdout::from_std(child.0.stdout.take().context("missing unkernel output")?)?;
        let (tx, rx) = mpsc::channel(MAX_PENDING);

        let replies = Arc::new(Replies::default());
        let driver = Self {
            tx,
            replies: replies.clone(),
            stop: stop.clone(),
        };
        let lifetime = config.lifetime;
        asyncrt::try_spawn(async move {
            let code = asyncrt::select_biased! { "retirement and expiry precede further helper traffic";
                _ = stop.cancelled() => 137,
                _ = asyncrt::sleep(lifetime) => 137,
                result = receive(stdout, &replies) => result.unwrap_or(-1),
                _ = write(stdin, rx) => -1,
            };
            stop.cancel();
            // A monitor or replacement cannot settle until the OS has reaped
            // this exact child. Forced domain shutdown drops the guard instead.
            if let Ok(reap) = asyncrt::try_blocking(move || child.reap()) {
                if matches!(reap.await, Ok(Ok(()))) {
                    exit.send_replace(Some(code));
                }
            }
            replies.lock().unwrap().clear();
        })?.detach();
        Ok(driver)
    }

    pub fn retire(&self, session: u64) {
        let frame = format!("{{\"op\":\"retire\",\"session\":\"{session}\"}}\n");
        if self.tx.try_send(frame.into_bytes()).is_err() {
            self.stop.cancel();
        }
    }

    pub async fn call(
        &self,
        id: String,
        op: &str,
        session: u64,
        input: Value,
        limit: usize,
    ) -> Result<Value> {
        let mut frame = serde_json::to_vec(&json!({
            "op":op, "id":id, "session":session.to_string(), "input":input, "limit":limit
        }))?;
        ensure!(frame.len() < MAX_FRAME, "unkernel request too large");
        frame.push(b'\n');
        let (reply, result) = oneshot::channel();
        {
            let mut replies = self.replies.lock().unwrap();
            ensure!(
                !self.stop.is_cancelled() && replies.len() < MAX_PENDING,
                "unkernel unavailable"
            );
            replies.insert(id.clone(), reply);
            if self.tx.try_send(frame).is_err() {
                replies.remove(&id);
                anyhow::bail!("unkernel helper busy");
            }
        }
        result
            .await
            .with_context(|| format!("unkernel lost the reply to {op}"))?
    }
}

async fn write(mut stdin: ChildStdin, mut rx: mpsc::Receiver<Vec<u8>>) -> Result<()> {
    while let Some(frame) = rx.recv().await {
        stdin.write_all(&frame).await?;
    }
    Ok(())
}

async fn receive(stdout: ChildStdout, replies: &Replies) -> Result<i64> {
    let mut stream = BufReader::new(stdout);
    let mut frame = Vec::new();
    loop {
        frame.clear();
        (&mut stream)
            .take(MAX_FRAME as u64)
            .read_until(b'\n', &mut frame)
            .await?;
        ensure!(frame.last() == Some(&b'\n'), "truncated unkernel response");
        let mut message: Value = serde_json::from_slice(&frame)?;
        if let Some(code) = message["exit"].as_i64() {
            return Ok(code);
        }
        let id = message["id"]
            .as_str()
            .context("missing unkernel reply id")?;
        let reply = replies
            .lock()
            .unwrap()
            .remove(id)
            .context("unexpected unkernel reply")?;
        let value = message
            .get_mut("value")
            .map(Value::take)
            .context("unkernel operation failed");
        let _ = reply.send(value);
    }
}
