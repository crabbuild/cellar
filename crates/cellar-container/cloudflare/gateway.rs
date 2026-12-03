// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use super::Config;
use crate::{
    named_remote::{CreateRefused, Name, Resource, State},
    remote_http::{self, CONTROL_BYTES},
    Operation,
};
use anyhow::{ensure, Result};
use cellar::sdk::Context;
use serde_json::Value;

impl Config {
    async fn call(
        &self,
        context: &Context,
        name: &Name,
        method: &str,
        suffix: &str,
        body: Option<Value>,
        maximum: usize,
    ) -> Result<remote_http::Reply> {
        remote_http::request(
            context,
            self.gateway
                .join(&format!("v1/sandboxes/{}{suffix}", name.value))?
                .into(),
            method,
            vec![
                ("Authorization".into(), format!("Bearer {}", self.token)),
                ("Content-Type".into(), "application/json".into()),
                ("X-Cellar-Profile".into(), self.profile.clone()),
                ("X-Cellar-Proof".into(), name.proof.clone()),
            ],
            body.map(|value| serde_json::to_vec(&value)).transpose()?,
            maximum,
            self.settings.timeout_ms,
        )
        .await
    }

    fn resource(&self, name: &Name, body: &[u8]) -> Result<Resource> {
        let reply: Value = serde_json::from_slice(body)?;
        ensure!(
            reply["id"] == name.value
                && reply["proof"] == name.proof
                && reply["profile"] == self.profile,
            "Cloudflare gateway identity does not match the durable binding"
        );
        let state = match reply["state"].as_str() {
            Some("pending") => State::Pending,
            Some("running") => State::Running,
            Some("stopped") => State::Stopped,
            Some("deleting") => State::Deleting,
            Some("destroyed") => State::Destroyed,
            _ => anyhow::bail!("unrecognized Cloudflare gateway state"),
        };
        Ok(Resource {
            id: name.value.clone(),
            state,
        })
    }

    pub(super) async fn create(
        &self,
        context: &Context,
        name: &Name,
        options: Value,
    ) -> Result<Resource> {
        let reply = self
            .call(context, name, "POST", "", Some(options), CONTROL_BYTES)
            .await?;
        if reply.status == 400
            && serde_json::from_slice::<Value>(&reply.body)
                .is_ok_and(|body| body["error"] == "invalid_input")
        {
            return Err(CreateRefused.into());
        }
        ensure!(
            reply.status == 201,
            "Cloudflare create failed: HTTP {}",
            reply.status
        );
        self.resource(name, &reply.body)
    }

    pub(super) async fn inspect(
        &self,
        context: &Context,
        name: &Name,
        exact_id: Option<&str>,
    ) -> Result<Option<Resource>> {
        ensure!(
            exact_id.is_none_or(|id| id == name.value),
            "invalid Cloudflare journal resource ID"
        );
        let reply = self
            .call(context, name, "GET", "", None, CONTROL_BYTES)
            .await?;
        if reply.status == 404 {
            let value: Value = serde_json::from_slice(&reply.body)?;
            ensure!(
                value["error"] == "unknown_sandbox",
                "Cloudflare returned an unrecognized absence response"
            );
            return Ok(None);
        }
        ensure!(
            reply.status == 200,
            "Cloudflare inspect failed: HTTP {}",
            reply.status
        );
        Ok(Some(self.resource(name, &reply.body)?))
    }

    pub(super) async fn delete(&self, context: &Context, name: &Name) -> Result<()> {
        let reply = self
            .call(context, name, "DELETE", "", None, CONTROL_BYTES)
            .await?;
        ensure!(
            reply.status == 204,
            "Cloudflare destroy failed: HTTP {}",
            reply.status
        );
        Ok(())
    }

    pub(super) async fn exec(
        &self,
        context: &Context,
        name: &Name,
        input: Value,
        maximum: usize,
    ) -> Result<Value> {
        let reply = self
            .call(
                context,
                name,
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
            "Cloudflare command failed: HTTP {}; submitted effects may have occurred",
            reply.status
        );
        let output: Value = serde_json::from_slice(&reply.body)?;
        crate::results::validate(Operation::ExecOutput, &output, maximum)?;
        Ok(output)
    }
}
