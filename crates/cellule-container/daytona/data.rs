// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::{identifier, Config};
use crate::{linux_helper, remote_http, Limits, Operation};
use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellule::sdk::Context;
use serde_json::{json, Value};

impl Config {
    pub(super) async fn data(
        &self,
        context: &Context,
        id: &str,
        operation: Operation,
        input: Value,
        limits: &Limits,
    ) -> Result<Value> {
        identifier(id)?;
        let maximum = linux_helper::budget(operation, &input, limits);
        if operation == Operation::ReadFile {
            let mut url = self.toolbox.join(&format!("{id}/files/download"))?;
            url.query_pairs_mut()
                .append_pair("path", input["path"].as_str().unwrap());
            let reply = remote_http::request(
                context,
                url.into(),
                "GET",
                self.headers(),
                None,
                maximum,
                self.settings.timeout_ms,
            )
            .await?;
            ensure!(
                reply.status == 200,
                "Daytona file read failed: HTTP {}",
                reply.status
            );
            Ok(json!(STANDARD.encode(reply.body)))
        } else {
            let response = remote_http::request(
                context,
                self.toolbox.join(&format!("{id}/process/execute"))?.into(),
                "POST",
                self.headers(),
                Some(serde_json::to_vec(&json!({
                    "command":linux_helper::shell_command(&self.python, self.settings.timeout_ms, operation, &input)?,
                    "timeout":self.settings.timeout_ms.div_ceil(1000)
                }))?),
                linux_helper::wire_budget(maximum),
                self.settings.timeout_ms,
            )
            .await?;
            ensure!(
                response.status == 200,
                "Daytona helper failed: HTTP {}; submitted effects may have occurred",
                response.status
            );
            let output: Value = serde_json::from_slice(&response.body)?;
            if let Some(status) = output.get("exitCode") {
                ensure!(status == 0, "Daytona helper returned a failed exit status");
            }
            // Daytona's OpenAPI permits omitted exitCode. The helper completion
            // frame is mandatory in either case and carries the real child code.
            let frames = output["result"]
                .as_str()
                .context("Daytona helper result missing")?;
            linux_helper::decode(
                frames.as_bytes(),
                operation,
                maximum,
                input["options"]["combined"] == true,
            )
        }
    }
}
