// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Interactive processes, ports, response streams and snapshots through the
//! Cloudflare gateway. Remote handles live only in the sandbox generation's
//! Durable Object; guests hold invocation-local IDs from [`Handles`].
use crate::{
    gateway::Gateway,
    named_remote::{self, Handle, HandleKind, Handles},
    remote_http::{Reply, CONTROL_BYTES},
    values, Limits, Operation, Validation,
};
use anyhow::{bail, ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellule::sdk::Context;
use serde_json::{json, Value};

/// Largest chunk or body the gateway carries in one reply.
pub(super) const CHUNK_BYTES: usize = 1024 * 1024;
/// Longest server-side wait in one request. Waits longer than this repeat.
const MAX_POLL_MS: u64 = 10_000;

pub(super) struct Session<'a> {
    pub(super) gateway: Gateway<'a>,
    pub(super) handles: &'a Handles,
    pub(super) handle_limit: usize,
}

fn handle_id(value: &Value) -> Result<String> {
    let id = value.as_str().context("gateway handle missing")?;
    ensure!(
        id.len() == 32
            && id
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)),
        "invalid gateway handle"
    );
    Ok(id.into())
}

fn json(reply: &Reply) -> Result<Value> {
    Ok(serde_json::from_slice(&reply.body)?)
}

/// Absent remote handles were reaped after inactivity or ended with the sandbox.
fn expect(reply: &Reply, status: u16, action: &str) -> Result<()> {
    if reply.status == status {
        return Ok(());
    }
    let error = json(reply)
        .ok()
        .and_then(|body| body["error"].as_str().map(str::to_owned));
    match error.as_deref() {
        Some("unknown_handle") => {
            bail!("gateway {action} failed: handle expired or sandbox replaced")
        }
        Some("not_available") => bail!("gateway {action} failed: sandbox is not running"),
        Some("handle_limit") => bail!("gateway {action} failed: sandbox handle limit reached"),
        Some("response_limit") => bail!("gateway {action} failed: response exceeds body limit"),
        _ => bail!(
            "gateway {action} failed: HTTP {}; submitted effects may have occurred",
            reply.status
        ),
    }
}

impl Session<'_> {
    fn chunk(&self, limits: &Limits) -> Result<usize> {
        let chunk = limits.max_body_bytes.min(CHUNK_BYTES);
        ensure!(chunk > 0, "container body limit is zero");
        Ok(chunk)
    }

    fn poll_ms(&self) -> u64 {
        (self.gateway.timeout_ms / 2).min(MAX_POLL_MS)
    }

    fn handle(&self, input: &Value, kind: HandleKind) -> Result<Handle> {
        self.handles.get(
            values::field(input, "id").context(Validation)?,
            kind,
            &self.gateway.name.value,
        )
    }

    async fn post(
        &self,
        context: &Context,
        path: &str,
        body: Value,
        maximum: usize,
    ) -> Result<Reply> {
        self.gateway
            .call(context, "POST", path, Some(body), maximum)
            .await
    }

    /// Read one chunk, repeating bounded waits until bytes or end of stream.
    async fn pull(&self, context: &Context, path: &str, limits: &Limits) -> Result<(String, bool)> {
        let chunk = self.chunk(limits)?;
        let wire = chunk.div_ceil(3).saturating_mul(4) + CONTROL_BYTES;
        loop {
            let reply = self
                .post(
                    context,
                    path,
                    json!({"max_bytes":chunk,"wait_ms":self.poll_ms()}),
                    wire,
                )
                .await?;
            expect(&reply, 200, "stream read")?;
            let frame = json(&reply)?;
            let data = frame["data"]
                .as_str()
                .context("gateway frame data missing")?;
            let eof = frame["eof"]
                .as_bool()
                .context("gateway frame end missing")?;
            let size = STANDARD.decode(data)?.len();
            ensure!(size <= chunk, "gateway chunk exceeds body limit");
            if size > 0 || eof {
                return Ok((data.to_owned(), eof && size == 0));
            }
        }
    }

    pub(super) async fn execute(
        &self,
        context: &Context,
        operation: Operation,
        input: Value,
        limits: &Limits,
    ) -> Result<Value> {
        use Operation::*;
        match operation {
            Exec => self.open_process(context, &input["options"]).await,
            ReadStdout | ReadStderr => {
                let handle = self.handle(&input, HandleKind::Process)?;
                let action = if operation == ReadStdout {
                    "read_stdout"
                } else {
                    "read_stderr"
                };
                let path = format!("/processes/{}/{action}", handle.remote);
                Ok(json!(self.pull(context, &path, limits).await?.0))
            }
            WriteStdin => {
                let handle = self.handle(&input, HandleKind::Process)?;
                let data = values::field(&input, "data")?;
                let path = format!("/processes/{}/write", handle.remote);
                let reply = self
                    .post(context, &path, json!({"data":data}), CONTROL_BYTES)
                    .await?;
                expect(&reply, 200, "stdin write")?;
                Ok(Value::Null)
            }
            CloseStdin | KillExec | ResizeExec => {
                let handle = self.handle(&input, HandleKind::Process)?;
                let (action, body) = match operation {
                    CloseStdin => ("close_stdin", json!({})),
                    KillExec => ("kill", json!({"signal":input["signal"]})),
                    _ => {
                        // Native exec refuses resizing a non-terminal process
                        // before any effect. The local handle records that.
                        ensure!(handle.pty, Validation);
                        ("resize", json!({"cols":input["cols"],"rows":input["rows"]}))
                    }
                };
                let path = format!("/processes/{}/{action}", handle.remote);
                let reply = self.post(context, &path, body, CONTROL_BYTES).await?;
                expect(&reply, 200, action)?;
                Ok(Value::Null)
            }
            WaitExec => {
                let handle = self.handle(&input, HandleKind::Process)?;
                let path = format!("/processes/{}/wait", handle.remote);
                loop {
                    let reply = self
                        .post(
                            context,
                            &path,
                            json!({"wait_ms":self.poll_ms()}),
                            CONTROL_BYTES,
                        )
                        .await?;
                    expect(&reply, 200, "process wait")?;
                    let state = json(&reply)?;
                    if state["exited"] == true {
                        let code = state["exit_code"]
                            .as_i64()
                            .context("gateway exit code missing")?;
                        return Ok(json!(code));
                    }
                    ensure!(state["exited"] == false, "invalid gateway wait reply");
                }
            }
            ExecInfo => {
                let handle = self.handle(&input, HandleKind::Process)?;
                let path = format!("/processes/{}/info", handle.remote);
                let reply = self.post(context, &path, json!({}), CONTROL_BYTES).await?;
                expect(&reply, 200, "process info")?;
                let info = json(&reply)?;
                Ok(json!({"pid":info["pid"],"is_pty":info["is_pty"]}))
            }
            Release => {
                let id = values::field(&input, "id")?;
                let handle = self
                    .handles
                    .remove(id)
                    .context("unknown invocation resource")
                    .context(Validation)?;
                self.release_remote(context, &handle).await?;
                Ok(Value::Null)
            }
            WaitPort => self.wait_port(context, &input).await,
            Fetch | FetchStream => {
                self.fetch(context, &input, limits, operation == FetchStream)
                    .await
            }
            ReadResponse => {
                let id = values::field(&input, "id")?;
                let handle = self.handle(&input, HandleKind::Response)?;
                let path = format!("/responses/{}/read", handle.remote);
                let (body, done) = self.pull(context, &path, limits).await?;
                if done {
                    self.handles.remove(id);
                }
                Ok(json!({"done":done,"body":body}))
            }
            CancelResponse => {
                // Cancellation is idempotent after EOF or an earlier cancel.
                let id = values::field(&input, "id")?;
                if !self.handles.contains(id) {
                    return Ok(Value::Null);
                }
                let handle = self.handle(&input, HandleKind::Response)?;
                self.handles.remove(id);
                self.release_remote(context, &handle).await?;
                Ok(Value::Null)
            }
            Snapshot => {
                let reply = self
                    .post(
                        context,
                        "/snapshots",
                        json!({"name":input["name"]}),
                        CONTROL_BYTES,
                    )
                    .await?;
                expect(&reply, 201, "snapshot")?;
                let snapshot = json(&reply)?;
                Ok(json!({"id":snapshot["id"],"size":snapshot["size"],"name":snapshot["name"]}))
            }
            _ => bail!("unsupported gateway operation"),
        }
    }

    async fn open_process(&self, context: &Context, options: &Value) -> Result<Value> {
        self.handles
            .available(self.handle_limit)
            .context(Validation)?;
        let reply = self
            .post(
                context,
                "/processes",
                json!({
                    "cmd":options["cmd"], "cwd":options["cwd"], "user":options["user"],
                    "env":named_remote::environment(&options["env"])?,
                    "combined":options["combined"] == true, "pty":options["pty"],
                }),
                CONTROL_BYTES,
            )
            .await?;
        expect(&reply, 201, "process start")?;
        let process = json(&reply)?;
        let pty = process["is_pty"]
            .as_bool()
            .context("gateway terminal flag missing")?;
        let handle = Handle {
            kind: HandleKind::Process,
            remote: handle_id(&process["handle"])?,
            resource: self.gateway.name.value.clone(),
            pty,
        };
        Ok(json!(self.handles.insert(handle)))
    }

    async fn release_remote(&self, context: &Context, handle: &Handle) -> Result<()> {
        let path = match handle.kind {
            HandleKind::Process => format!("/processes/{}/release", handle.remote),
            HandleKind::Response => format!("/responses/{}/cancel", handle.remote),
        };
        let reply = self.post(context, &path, json!({}), CONTROL_BYTES).await?;
        // The gateway may already have reaped an idle handle.
        if reply.status == 404 {
            return Ok(());
        }
        expect(&reply, 200, "release")
    }

    async fn wait_port(&self, context: &Context, input: &Value) -> Result<Value> {
        let port = input["port"].as_u64().context(Validation)?;
        let timeout = input["timeout_ms"].as_u64().context(Validation)?;
        let deadline = cellule::asyncrt::mono_ms().saturating_add(timeout);
        loop {
            let remaining = deadline.saturating_sub(cellule::asyncrt::mono_ms());
            let reply = self
                .post(
                    context,
                    &format!("/ports/{port}/wait"),
                    json!({"wait_ms":remaining.min(self.poll_ms())}),
                    CONTROL_BYTES,
                )
                .await?;
            expect(&reply, 200, "port wait")?;
            let state = json(&reply)?;
            if state["ready"] == true {
                return Ok(Value::Null);
            }
            ensure!(state["ready"] == false, "invalid gateway port reply");
            ensure!(
                cellule::asyncrt::mono_ms() < deadline,
                "container port was not ready before the timeout"
            );
        }
    }

    async fn fetch(
        &self,
        context: &Context,
        input: &Value,
        limits: &Limits,
        stream: bool,
    ) -> Result<Value> {
        if stream {
            self.handles
                .available(self.handle_limit)
                .context(Validation)?;
        }
        let chunk = limits.max_body_bytes.min(CHUNK_BYTES);
        let port = input["port"].as_u64().context(Validation)?;
        let reply = self
            .post(
                context,
                &format!("/ports/{port}/fetch"),
                json!({"request":input["request"],"max_bytes":chunk,"stream":stream}),
                chunk.div_ceil(3).saturating_mul(4) + CONTROL_BYTES,
            )
            .await?;
        expect(&reply, 200, "port fetch")?;
        let mut head = json(&reply)?;
        ensure!(
            head["status"]
                .as_u64()
                .is_some_and(|status| (100..=599).contains(&status)),
            "invalid container response status"
        );
        let headers: Vec<(String, String)> = serde_json::from_value(head["headers"].clone())?;
        values::headers(&headers)?;
        let body = head["body"]
            .as_str()
            .context("container response body missing")?
            .to_owned();
        ensure!(
            STANDARD.decode(&body)?.len() <= chunk,
            "container response exceeds body limit"
        );
        let status = head["status"].take();
        if !stream {
            return Ok(json!({"status":status,"headers":headers,"body":body}));
        }
        let stream = match &head["stream"] {
            Value::Null => Value::Null,
            remote => json!(self.handles.insert(Handle {
                kind: HandleKind::Response,
                remote: handle_id(remote)?,
                resource: self.gateway.name.value.clone(),
                pty: false,
            })),
        };
        Ok(json!({"status":status,"headers":headers,"body":body,"stream":stream}))
    }
}
