// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use crate::{
    linux_helper,
    named_remote::{self, CreateRefused, Name, Resource, State},
    remote_http::{self, CONTROL_BYTES},
    Limits, Operation,
};
use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellule::sdk::Context;
use serde_json::{json, Value};
use url::Url;

/// Version 1 HTTP transport shared by the Cloudflare and Modal gateways.
pub(crate) struct Gateway<'a> {
    pub(crate) endpoint: &'a Url,
    pub(crate) token: &'a str,
    pub(crate) profile: &'a str,
    pub(crate) name: &'a Name,
    pub(crate) timeout_ms: u64,
    /// The Modal gateway resolves and revalidates its vendor ID on each request.
    /// Cloudflare uses the Durable Object reservation name as its resource ID.
    pub(crate) modal_id: Option<&'a str>,
    pub(crate) modal: bool,
}

impl Gateway<'_> {
    fn headers(&self) -> Vec<(String, String)> {
        let mut headers = vec![
            ("Authorization".into(), format!("Bearer {}", self.token)),
            ("Content-Type".into(), "application/json".into()),
            ("X-Cellule-Profile".into(), self.profile.into()),
            ("X-Cellule-Proof".into(), self.name.proof.clone()),
        ];
        if let Some(id) = self.modal_id {
            headers.push(("X-Cellule-Resource".into(), id.into()));
        }
        headers
    }

    pub(crate) async fn call(
        &self,
        context: &Context,
        method: &str,
        suffix: &str,
        body: Option<Value>,
        maximum: usize,
    ) -> Result<remote_http::Reply> {
        remote_http::request(
            context,
            self.endpoint
                .join(&format!("v1/sandboxes/{}{suffix}", self.name.value))?
                .into(),
            method,
            self.headers(),
            body.map(|value| serde_json::to_vec(&value)).transpose()?,
            maximum,
            self.timeout_ms,
        )
        .await
    }

    fn resource(&self, body: &[u8]) -> Result<Resource> {
        let reply: Value = serde_json::from_slice(body)?;
        ensure!(
            reply["proof"] == self.name.proof && reply["profile"] == self.profile,
            "gateway identity does not match the durable binding"
        );
        let state = match reply["state"].as_str() {
            Some("pending") => State::Pending,
            Some("running") => State::Running,
            Some("stopped") => State::Stopped,
            Some("deleting") => State::Deleting,
            Some("destroyed") => State::Destroyed,
            _ => anyhow::bail!("unrecognized gateway state"),
        };
        let id = reply["id"]
            .as_str()
            .context("gateway resource ID missing")?;
        if self.modal {
            ensure!(
                id.len() <= 128
                    && id.starts_with("sb-")
                    && id
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
                    && self.modal_id.is_none_or(|known| known == id),
                "invalid Modal sandbox identity"
            );
        } else {
            ensure!(
                id == self.name.value,
                "invalid Cloudflare reservation identity"
            );
        }
        Ok(Resource {
            id: id.into(),
            state,
        })
    }

    pub(crate) async fn create(&self, context: &Context, options: Value) -> Result<Resource> {
        let reply = self
            .call(context, "POST", "", Some(options), CONTROL_BYTES)
            .await?;
        if reply.status == 400
            && serde_json::from_slice::<Value>(&reply.body)
                .is_ok_and(|body| body["error"] == "invalid_input")
        {
            return Err(CreateRefused.into());
        }
        ensure!(
            reply.status == 201,
            "gateway create failed: HTTP {}",
            reply.status
        );
        self.resource(&reply.body)
    }

    pub(crate) async fn inspect(&self, context: &Context) -> Result<Option<Resource>> {
        let reply = self.call(context, "GET", "", None, CONTROL_BYTES).await?;
        if reply.status == 404 {
            let value: Value = serde_json::from_slice(&reply.body)?;
            ensure!(
                value["error"] == "unknown_sandbox",
                "gateway returned an unrecognized absence response"
            );
            return Ok(None);
        }
        ensure!(
            reply.status == 200,
            "gateway inspect failed: HTTP {}",
            reply.status
        );
        Ok(Some(self.resource(&reply.body)?))
    }

    pub(crate) async fn delete(&self, context: &Context) -> Result<()> {
        let reply = self
            .call(context, "DELETE", "", None, CONTROL_BYTES)
            .await?;
        ensure!(
            reply.status == 204,
            "gateway destroy failed: HTTP {}",
            reply.status
        );
        Ok(())
    }

    pub(crate) async fn exec(
        &self,
        context: &Context,
        input: Value,
        maximum: usize,
    ) -> Result<Value> {
        let reply = self
            .call(
                context,
                "POST",
                "/exec",
                Some(input),
                maximum
                    .div_ceil(3)
                    .saturating_mul(4)
                    .saturating_add(CONTROL_BYTES),
            )
            .await?;
        ensure!(
            reply.status == 200,
            "gateway command failed: HTTP {}; submitted effects may have occurred",
            reply.status
        );
        let output: Value = serde_json::from_slice(&reply.body)?;
        crate::results::validate(Operation::ExecOutput, &output, maximum)?;
        Ok(output)
    }

    pub(crate) async fn data(
        &self,
        context: &Context,
        python: &str,
        operation: Operation,
        input: Value,
        limits: &Limits,
    ) -> Result<Value> {
        let maximum = linux_helper::budget(operation, &input, limits);
        let timeout = self.timeout_ms.saturating_sub(250);
        match operation {
            Operation::ExecOutput => {
                let options = &input["options"];
                let mut command = json!({
                    "cmd":options["cmd"], "cwd":options["cwd"], "user":options["user"],
                    "env":crate::named_remote::environment(&options["env"])?,
                    "combined":options["combined"] == true, "max_bytes":maximum, "timeout_ms":timeout
                });
                // Only terminal-capable gateways receive this key; the session
                // refuses a terminal for providers that do not advertise one.
                if !options["pty"].is_null() {
                    command["pty"] = options["pty"].clone();
                }
                self.exec(context, command, maximum).await
            }
            Operation::ReadFile => {
                let output = self.exec(context, json!({
                    "cmd":[python,"-I","-c",linux_helper::READ,input["path"],maximum.to_string()],
                    "max_bytes":maximum,"timeout_ms":timeout
                }), maximum).await?;
                ensure!(
                    output["exit_code"] == 0 && output["stderr"] == "",
                    "gateway file read failed"
                );
                Ok(output["stdout"].clone())
            }
            Operation::WriteFile | Operation::StatFile | Operation::ListFiles => {
                let request = linux_helper::file_request(operation, input);
                let wire_max = linux_helper::wire_budget(maximum);
                let output = self
                    .exec(
                        context,
                        json!({
                            "cmd":[python,"-I","-c",linux_helper::PROGRAM],
                            "stdin":STANDARD.encode(serde_json::to_vec(&request)?),
                            "max_bytes":wire_max,"timeout_ms":timeout
                        }),
                        wire_max,
                    )
                    .await?;
                ensure!(
                    output["exit_code"] == 0 && output["stderr"] == "",
                    "gateway file helper failed"
                );
                let frames = STANDARD.decode(
                    output["stdout"]
                        .as_str()
                        .context("file helper output missing")?,
                )?;
                linux_helper::decode(&frames, operation, maximum, false)
            }
            _ => anyhow::bail!("unsupported gateway operation"),
        }
    }
}

const BODY_BYTES: usize = 1024 * 1024;

pub(crate) fn validate(operation: Operation, input: &Value) -> Result<()> {
    match operation {
        Operation::ExecOutput | Operation::Exec => {
            let options = &input["options"];
            named_remote::environment(&options["env"])?;
            ensure!(
                ["cwd", "user"].into_iter().all(|key| options[key]
                    .as_str()
                    .is_none_or(|value| !value.contains('\0'))),
                "invalid gateway command options"
            );
            ensure!(
                serde_json::to_vec(options)?.len() <= 64 * 1024,
                "gateway exec options exceed limit"
            );
        }
        Operation::WriteFile | Operation::WriteStdin => {
            ensure!(
                STANDARD.decode(input["data"].as_str().unwrap())?.len() <= BODY_BYTES,
                "gateway write exceeds 1 MiB"
            );
        }
        Operation::Fetch | Operation::FetchStream => {
            let request = &input["request"];
            ensure!(
                STANDARD.decode(request["body"].as_str().unwrap())?.len() <= BODY_BYTES,
                "gateway request body exceeds 1 MiB"
            );
            ensure!(
                request["method"].as_str().is_some_and(|method| {
                    (1..=16).contains(&method.len())
                        && method.bytes().all(|b| b.is_ascii_alphabetic())
                }),
                "unsupported gateway request method"
            );
        }
        _ => {}
    }
    if let Some(bytes) = input["max_bytes"].as_u64() {
        ensure!(
            bytes <= BODY_BYTES as u64,
            "gateway operation exceeds 1 MiB"
        );
    }
    Ok(())
}
