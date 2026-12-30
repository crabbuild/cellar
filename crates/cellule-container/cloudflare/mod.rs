// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

#![doc = include_str!("../cloudflare.md")]
mod config;
mod session;

pub use crate::Ownership;
use crate::{
    gateway::Gateway,
    linux_helper,
    named_remote::{self, Backend, Handles, Name, Resource, Settings},
    Limits, Operation,
};
use anyhow::{ensure, Result};
use cellule::sdk::Context;
pub use config::Config;
use serde_json::{json, Value};
use std::sync::Arc;

/// Portable operations backed by one hosted Cloudflare Container per binding generation.
#[derive(Clone)]
pub struct Cloudflare(Arc<Config>);

/// Shared lifecycle, bounded exec and files, plus interactive processes with
/// terminals, port readiness and HTTP, response streams and snapshots.
const OPERATIONS: &[Operation] = &[
    Operation::Running,
    Operation::Reconcile,
    Operation::Start,
    Operation::Destroy,
    Operation::Snapshot,
    Operation::Exec,
    Operation::ExecOutput,
    Operation::ReadFile,
    Operation::WriteFile,
    Operation::StatFile,
    Operation::ListFiles,
    Operation::ReadStdout,
    Operation::ReadStderr,
    Operation::WriteStdin,
    Operation::CloseStdin,
    Operation::WaitExec,
    Operation::KillExec,
    Operation::ExecInfo,
    Operation::ResizeExec,
    Operation::WaitPort,
    Operation::Fetch,
    Operation::FetchStream,
    Operation::ReadResponse,
    Operation::CancelResponse,
    Operation::Release,
];

/// Live process and response handles per invocation. The gateway separately
/// caps live handles per sandbox generation.
const HANDLE_LIMIT: usize = 32;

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
                    && key != "cellule"
                    && value.len() <= 64
                    && !key.chars().any(char::is_control)
                    && !value.chars().any(char::is_control)),
            "invalid Cloudflare container labels"
        );
        let snapshot = &input["snapshot"];
        ensure!(
            snapshot.is_null()
                || snapshot.as_str().is_some_and(|id| {
                    (1..=256).contains(&id.len())
                        && id.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
                }),
            "invalid Cloudflare snapshot ID"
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
            "internet":internet,"entrypoint":argv,"lifetime_ms":self.0.lifetime_ms,
            "snapshot":snapshot});
        ensure!(
            serde_json::to_vec(&options)?.len() <= 60 * 1024,
            "Cloudflare start options exceed limit"
        );
        Ok(options)
    }

    fn validate(&self, operation: Operation, input: &Value) -> Result<()> {
        crate::gateway::validate(operation, input)
    }

    fn advertised_operations(&self) -> &'static [Operation] {
        OPERATIONS
    }

    fn terminal_exec(&self) -> bool {
        true
    }

    fn handle_limit(&self) -> usize {
        HANDLE_LIMIT
    }

    fn body_limit(&self) -> usize {
        session::CHUNK_BYTES
    }

    async fn session(
        &self,
        context: &Context,
        name: &Name,
        operation: Operation,
        input: Value,
        limits: &Limits,
        handles: &Handles,
    ) -> Result<Value> {
        session::Session {
            gateway: self.0.gateway(name),
            handles,
            handle_limit: HANDLE_LIMIT,
        }
        .execute(context, operation, input, limits)
        .await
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
