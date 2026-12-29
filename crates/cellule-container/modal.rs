// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

#![doc = include_str!("modal.md")]

pub use crate::Ownership;
use crate::{
    gateway::{self, Gateway},
    linux_helper,
    named_remote::{self, Backend, Name, Resource, Settings},
    Limits, Operation,
};
use anyhow::{ensure, Result};
use cellule::sdk::Context;
use serde_json::{json, Value};
use std::sync::Arc;
use url::Url;

/// Host configuration for a deployed Cellule Modal gateway.
#[derive(Clone)]
pub struct Config {
    endpoint: Url,
    token: String,
    profile: String,
    lifetime_seconds: u32,
    python: String,
    settings: Settings,
}

impl Config {
    /// The profile must match the deployed gateway.
    pub fn new(
        endpoint: &str,
        namespace: impl Into<String>,
        token: impl Into<String>,
        profile: impl Into<String>,
        ownership: Ownership,
    ) -> Result<Self> {
        let token = token.into();
        named_remote::token(&token)?;
        let profile = profile.into();
        ensure!(
            !profile.is_empty()
                && profile.len() <= 128
                && profile
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.')),
            "invalid Modal gateway profile"
        );
        Ok(Self {
            endpoint: named_remote::endpoint(endpoint)?,
            token,
            profile,
            lifetime_seconds: 300,
            python: "/usr/local/bin/python3".into(),
            settings: Settings::new(namespace.into(), ownership)?,
        })
    }

    pub fn binding(mut self, name: impl Into<String>) -> Result<Self> {
        self.settings.binding(name.into())?;
        Ok(self)
    }

    /// Modal stops each sandbox at the requested wall-clock lifetime.
    pub fn lifetime_seconds(mut self, seconds: u32) -> Result<Self> {
        ensure!((1..=86_400).contains(&seconds), "invalid Modal lifetime");
        self.lifetime_seconds = seconds;
        Ok(self)
    }

    pub fn request_timeout_ms(mut self, timeout_ms: u64) -> Result<Self> {
        self.settings.timeout(timeout_ms)?;
        Ok(self)
    }

    /// Both the gateway and the allocation request must also allow internet access.
    pub fn allow_internet(mut self, allow: bool) -> Self {
        self.settings.allow_internet = allow;
        self
    }

    pub fn helper_python(mut self, path: impl Into<String>) -> Result<Self> {
        let path = path.into();
        ensure!(
            path.starts_with('/') && path.len() <= 4096 && !path.contains('\0'),
            "invalid Python path"
        );
        self.python = path;
        Ok(self)
    }

    fn gateway<'a>(&'a self, name: &'a Name, exact_id: Option<&'a str>) -> Gateway<'a> {
        Gateway {
            endpoint: &self.endpoint,
            token: &self.token,
            profile: &self.profile,
            name,
            timeout_ms: self.settings.timeout_ms,
            modal: true,
            modal_id: exact_id,
        }
    }
}

/// Portable operations backed by named Modal Sandboxes.
#[derive(Clone)]
pub struct Modal(Arc<Config>);

impl Modal {
    pub fn new(config: Config) -> Self {
        Self(Arc::new(config))
    }
}

impl Backend for Modal {
    const NAME: &'static str = "modal";

    fn settings(&self) -> &Settings {
        &self.0.settings
    }

    fn digest(&self) -> String {
        self.0.settings.digest(json!([
            self.0.endpoint.as_str(),
            self.0.profile,
            self.0.lifetime_seconds,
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
            labels.len() <= 8
                && labels.iter().all(|(key, value)| !key.is_empty()
                    && key.len() <= 40
                    && !key.starts_with("cellule.")
                    && value.len() <= 256
                    && !key.chars().any(char::is_control)
                    && !value.chars().any(char::is_control)),
            "invalid Modal tags"
        );
        let internet = input["enable_internet"] == true;
        ensure!(
            !internet || self.0.settings.allow_internet,
            "Modal internet access is disabled"
        );
        let argv: Option<Vec<String>> = serde_json::from_value(input["entrypoint"].clone())?;
        ensure!(
            argv.as_ref()
                .is_none_or(|args| args.first().is_some_and(|cmd| !cmd.is_empty())
                    && args.iter().all(|arg| !arg.contains('\0'))),
            "invalid Modal entrypoint"
        );
        let options = json!({"env":named_remote::environment(&input["env"])?,"labels":labels,
            "internet":internet,"entrypoint":argv,"lifetime_seconds":self.0.lifetime_seconds});
        ensure!(
            serde_json::to_vec(&options)?.len() <= 60 * 1024,
            "Modal start options exceed limit"
        );
        Ok(options)
    }

    fn validate(&self, operation: Operation, input: &Value) -> Result<()> {
        if operation == Operation::ExecOutput {
            ensure!(
                input["options"]["user"].is_null(),
                "Modal uses the image's configured user"
            );
            ensure!(
                input["options"]["cwd"]
                    .as_str()
                    .is_none_or(|cwd| cwd.starts_with('/')),
                "Modal command working directory must be absolute"
            );
        }
        gateway::validate(operation, input)
    }

    async fn create(&self, context: &Context, name: &Name, options: Value) -> Result<Resource> {
        self.0.gateway(name, None).create(context, options).await
    }

    async fn inspect(
        &self,
        context: &Context,
        name: &Name,
        exact_id: Option<&str>,
    ) -> Result<Option<Resource>> {
        self.0.gateway(name, exact_id).inspect(context).await
    }

    async fn delete(&self, context: &Context, name: &Name, id: &str) -> Result<()> {
        self.0.gateway(name, Some(id)).delete(context).await
    }

    async fn data(
        &self,
        context: &Context,
        name: &Name,
        id: &str,
        operation: Operation,
        input: Value,
        limits: &Limits,
    ) -> Result<Value> {
        self.0
            .gateway(name, Some(id))
            .data(context, &self.0.python, operation, input, limits)
            .await
    }
}
