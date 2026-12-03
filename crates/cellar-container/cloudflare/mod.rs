// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

#![doc = include_str!("../cloudflare.md")]
mod config;

pub use crate::Ownership;
use crate::{
    gateway::Gateway,
    linux_helper,
    named_remote::{self, Backend, Name, Resource, Settings},
    Limits, Operation,
};
use anyhow::{ensure, Result};
use cellar::sdk::Context;
pub use config::Config;
use serde_json::{json, Value};
use std::sync::Arc;

/// Portable operations backed by one hosted Cloudflare Container per binding generation.
#[derive(Clone)]
pub struct Cloudflare(Arc<Config>);

impl Cloudflare {
    pub fn new(config: Config) -> Self {
        Self(Arc::new(config))
    }
}

impl Config {
    fn gateway<'a>(&'a self, name: &'a Name) -> Gateway<'a> {
        Gateway {
            endpoint: &self.gateway,
            token: &self.token,
            profile: &self.profile,
            name,
            timeout_ms: self.settings.timeout_ms,
            modal: false,
            modal_id: None,
        }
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
        crate::gateway::validate(operation, input)
    }

    async fn create(&self, context: &Context, name: &Name, options: Value) -> Result<Resource> {
        self.0.gateway(name).create(context, options).await
    }

    async fn inspect(
        &self,
        context: &Context,
        name: &Name,
        exact_id: Option<&str>,
    ) -> Result<Option<Resource>> {
        ensure!(
            exact_id.is_none_or(|id| id == name.value),
            "invalid Cloudflare journal resource ID"
        );
        self.0.gateway(name).inspect(context).await
    }

    async fn delete(&self, context: &Context, name: &Name, _: &str) -> Result<()> {
        self.0.gateway(name).delete(context).await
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
        self.0
            .gateway(name)
            .data(context, &self.0.python, operation, input, limits)
            .await
    }
}
