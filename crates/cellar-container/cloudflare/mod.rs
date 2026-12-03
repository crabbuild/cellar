// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

#![doc = include_str!("../cloudflare.md")]
mod config;
mod gateway;

pub use crate::Ownership;
use crate::{
    linux_helper,
    named_remote::{self, Backend, Name, Resource, Settings},
    Limits, Operation,
};
use anyhow::{ensure, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellar::sdk::Context;
pub use config::Config;
use serde_json::{json, Value};
use std::sync::Arc;

const BODY_BYTES: usize = 1024 * 1024;

// Read at most the requested limit plus a sentinel, and only from a regular file.
const READ: &str = r#"
import os, stat, sys
fd = os.open(sys.argv[1], os.O_RDONLY | os.O_NONBLOCK)
with os.fdopen(fd, "rb") as source:
    if not stat.S_ISREG(os.fstat(source.fileno()).st_mode):
        raise ValueError("expected regular file")
    remaining = int(sys.argv[2]) + 1
    while remaining:
        data = source.read(min(remaining, 65536))
        if not data:
            break
        sys.stdout.buffer.write(data)
        remaining -= len(data)
"#;

/// Portable operations backed by one hosted Cloudflare Container per binding generation.
#[derive(Clone)]
pub struct Cloudflare(Arc<Config>);

impl Cloudflare {
    pub fn new(config: Config) -> Self {
        Self(Arc::new(config))
    }
}

impl Backend for Cloudflare {
    const NAME: &'static str = "cloudflare";

    fn settings(&self) -> &Settings {
        &self.0.settings
    }

    fn digest(&self) -> String {
        self.0.settings.digest(json!([
            self.0.gateway.as_str(),
            self.0.profile,
            self.0.lifetime_ms,
            self.0.python,
            format!(
                "{:x}",
                <sha2::Sha256 as sha2::Digest>::digest(linux_helper::PROGRAM)
            )
        ]))
    }

    fn start_options(&self, input: &Value) -> Result<Value> {
        let labels = named_remote::pairs(&input["labels"])?;
        ensure!(
            labels.len() <= 9
                && labels.iter().all(|(key, value)| !key.is_empty()
                    && key.len() <= 16
                    && key != "cellar"
                    && value.len() <= 64
                    && !key.chars().any(char::is_control)
                    && !value.chars().any(char::is_control)),
            "invalid Cloudflare container labels"
        );
        let internet = input["enable_internet"] == true;
        ensure!(
            !internet || self.0.settings.allow_internet,
            "Cloudflare internet access is disabled"
        );
        let argv = &input["entrypoint"];
        if !argv.is_null() {
            let argv: Vec<String> = serde_json::from_value(argv.clone())?;
            ensure!(
                argv.first().is_some_and(|cmd| !cmd.is_empty())
                    && argv.iter().all(|arg| !arg.contains('\0')),
                "invalid Cloudflare entrypoint"
            );
        }
        let options = json!({"env":named_remote::environment(&input["env"])?,"labels":labels,
            "internet":internet,"entrypoint":argv,"lifetime_ms":self.0.lifetime_ms});
        ensure!(
            serde_json::to_vec(&options)?.len() <= 60 * 1024,
            "Cloudflare start options exceed limit"
        );
        Ok(options)
    }

    fn validate(&self, operation: Operation, input: &Value) -> Result<()> {
        match operation {
            Operation::ExecOutput => {
                let options = &input["options"];
                named_remote::environment(&options["env"])?;
                ensure!(
                    ["cwd", "user"].into_iter().all(|key| options[key]
                        .as_str()
                        .is_none_or(|value| !value.contains('\0'))),
                    "invalid Cloudflare command options"
                );
                ensure!(
                    serde_json::to_vec(options)?.len() <= 64 * 1024,
                    "Cloudflare exec options exceed limit"
                );
            }
            Operation::WriteFile => {
                ensure!(
                    STANDARD.decode(input["data"].as_str().unwrap())?.len() <= BODY_BYTES,
                    "Cloudflare file write exceeds 1 MiB"
                );
            }
            _ => {}
        }
        if let Some(bytes) = input["max_bytes"].as_u64() {
            ensure!(
                bytes <= BODY_BYTES as u64,
                "Cloudflare operation exceeds 1 MiB"
            );
        }
        Ok(())
    }

    async fn create(&self, context: &Context, name: &Name, options: Value) -> Result<Resource> {
        self.0.create(context, name, options).await
    }

    async fn inspect(
        &self,
        context: &Context,
        name: &Name,
        exact_id: Option<&str>,
    ) -> Result<Option<Resource>> {
        self.0.inspect(context, name, exact_id).await
    }

    async fn delete(&self, context: &Context, name: &Name, _: &str) -> Result<()> {
        self.0.delete(context, name).await
    }

    async fn data(
        &self,
        context: &Context,
        name: &Name,
        _: &str,
        operation: Operation,
        input: Value,
        limits: &Limits,
    ) -> Result<Value> {
        let maximum = linux_helper::budget(operation, &input, limits);
        let timeout = self.0.settings.timeout_ms.saturating_sub(250);
        match operation {
            Operation::ExecOutput => {
                let options = &input["options"];
                self.0.exec(context, name, json!({
                    "cmd":options["cmd"], "cwd":options["cwd"], "user":options["user"],
                    "env":named_remote::environment(&options["env"])?,
                    "combined":options["combined"] == true, "max_bytes":maximum, "timeout_ms":timeout
                }), maximum).await
            }
            Operation::ReadFile => {
                let output = self
                    .0
                    .exec(
                        context,
                        name,
                        json!({
                            "cmd":[self.0.python,"-I","-c",READ,input["path"],maximum.to_string()],
                            "max_bytes":maximum, "timeout_ms":timeout
                        }),
                        maximum,
                    )
                    .await?;
                ensure!(
                    output["exit_code"] == 0 && output["stderr"] == "",
                    "Cloudflare file read failed"
                );
                Ok(output["stdout"].clone())
            }
            Operation::WriteFile | Operation::StatFile | Operation::ListFiles => {
                let request = linux_helper::file_request(operation, input);
                let wire_max = linux_helper::wire_budget(maximum);
                let output = self
                    .0
                    .exec(
                        context,
                        name,
                        json!({
                            "cmd":[self.0.python,"-I","-c",linux_helper::PROGRAM],
                            "stdin":STANDARD.encode(serde_json::to_vec(&request)?),
                            "max_bytes":wire_max, "timeout_ms":timeout
                        }),
                        wire_max,
                    )
                    .await?;
                ensure!(
                    output["exit_code"] == 0 && output["stderr"] == "",
                    "Cloudflare file helper failed"
                );
                let frames = STANDARD.decode(output["stdout"].as_str().unwrap())?;
                linux_helper::decode(&frames, operation, maximum, false)
            }
            _ => anyhow::bail!("unsupported Cloudflare operation"),
        }
    }
}
