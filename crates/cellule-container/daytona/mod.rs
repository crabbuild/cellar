// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

#![doc = include_str!("../daytona.md")]
mod config;
mod data;
mod lifecycle;

pub use crate::Ownership;
use crate::{
    linux_helper,
    named_remote::{self, Backend, Name, Resource, Settings},
    Limits, Operation,
};
use anyhow::{ensure, Result};
use cellule::sdk::Context;
pub use config::Config;
use serde_json::{json, Value};
use std::sync::Arc;

/// Portable bounded execution in a Daytona Linux sandbox.
#[derive(Clone)]
pub struct Daytona(Arc<Config>);

impl Daytona {
    pub fn new(config: Config) -> Self {
        Self(Arc::new(config))
    }
}

fn identifier(value: &str) -> Result<()> {
    ensure!(
        !value.is_empty()
            && value.len() <= 256
            && value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_')),
        "invalid Daytona identifier"
    );
    Ok(())
}

impl Backend for Daytona {
    const NAME: &'static str = "daytona";

    fn settings(&self) -> &Settings {
        &self.0.settings
    }

    fn digest(&self) -> String {
        self.0.settings.digest(json!([
            self.0.api.as_str(),
            self.0.toolbox.as_str(),
            self.0.organization,
            self.0.snapshot,
            self.0.target,
            self.0.ttl_minutes,
            self.0.python,
            format!(
                "{:x}",
                <sha2::Sha256 as sha2::Digest>::digest(linux_helper::PROGRAM)
            )
        ]))
    }

    fn start_options(&self, input: &Value) -> Result<Value> {
        ensure!(
            input["entrypoint"].is_null(),
            "Daytona uses the host-selected snapshot entrypoint"
        );
        let labels = named_remote::pairs(&input["labels"])?;
        ensure!(
            labels
                .keys()
                .all(|key| !(key.starts_with("daytona.io/") || key.starts_with("cellule."))),
            "reserved Daytona label"
        );
        let internet = input["enable_internet"] == true;
        ensure!(
            !internet || self.0.settings.allow_internet,
            "Daytona internet access is disabled"
        );
        let options = json!({"env":named_remote::environment(&input["env"])?,"labels":labels,"internet":internet});
        ensure!(
            serde_json::to_vec(&options)?.len() <= 60 * 1024,
            "Daytona start options exceed limit"
        );
        Ok(options)
    }

    fn validate(&self, operation: Operation, input: &Value) -> Result<()> {
        if operation == Operation::ExecOutput {
            ensure!(
                input["options"]["user"].is_null(),
                "Daytona executes as the snapshot user"
            );
            ensure!(
                input["options"]["cwd"]
                    .as_str()
                    .is_none_or(|cwd| !cwd.contains('\0')),
                "invalid Daytona cwd"
            );
        }
        if operation != Operation::ReadFile {
            linux_helper::shell_command(
                &self.0.python,
                self.0.settings.timeout_ms,
                operation,
                input,
            )?;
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

    async fn delete(&self, context: &Context, _: &Name, id: &str) -> Result<()> {
        self.0.delete(context, id).await
    }

    async fn data(
        &self,
        context: &Context,
        _: &Name,
        id: &str,
        operation: Operation,
        input: Value,
        limits: &Limits,
    ) -> Result<Value> {
        self.0.data(context, id, operation, input, limits).await
    }
}
