// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::{identifier, Config};
use crate::{
    named_remote::{Name, Resource, State},
    remote_http::{self, CONTROL_BYTES},
};
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::Context;
use serde_json::{json, Value};

impl Config {
    pub(super) fn headers(&self) -> Vec<(String, String)> {
        vec![
            ("Authorization".into(), format!("Bearer {}", self.token)),
            ("Content-Type".into(), "application/json".into()),
        ]
    }

    async fn control(
        &self,
        context: &Context,
        method: &str,
        path: &str,
        body: Option<Value>,
    ) -> Result<remote_http::Reply> {
        remote_http::request(
            context,
            self.api.join(path)?.into(),
            method,
            self.headers(),
            body.map(|value| serde_json::to_vec(&value)).transpose()?,
            CONTROL_BYTES,
            self.settings.timeout_ms,
        )
        .await
    }

    fn verify(&self, name: &Name, body: &[u8]) -> Result<Resource> {
        let item: Value = serde_json::from_slice(body)?;
        let id = item["id"].as_str().context("Daytona sandbox ID missing")?;
        identifier(id)?;
        ensure!(
            item["name"] == name.value
                && item["labels"]["cellule.proof"] == name.proof
                && item["organizationId"] == self.organization
                && item["public"] == false,
            "Daytona resource metadata does not match the durable binding"
        );
        let state = match item["state"].as_str() {
            Some(
                "creating" | "starting" | "pending_build" | "building_snapshot"
                | "pulling_snapshot" | "restoring" | "forking",
            ) => State::Pending,
            Some("started") if self.ready(&item) => State::Running,
            // Preserve inspect/delete authority if the account failed to apply
            // the requested profile or returned an unexpected toolbox endpoint.
            Some("started") => State::Stopped,
            Some("destroying") => State::Deleting,
            Some("destroyed") => State::Destroyed,
            Some(
                "stopped" | "stopping" | "archived" | "archiving" | "paused" | "pausing"
                | "resuming" | "resizing" | "snapshotting" | "error" | "build_failed",
            ) => State::Stopped,
            _ => anyhow::bail!("unrecognized Daytona sandbox state"),
        };
        Ok(Resource {
            id: id.into(),
            state,
        })
    }

    fn ready(&self, item: &Value) -> bool {
        let blocked = match item["labels"]["cellule.network"].as_str() {
            Some("blocked") => true,
            Some("enabled") if self.settings.allow_internet => false,
            _ => return false,
        };
        matches!(
            item["sandboxClass"].as_str(),
            Some("linux-vm" | "container")
        ) && item["networkBlockAll"] == blocked
            && item["networkPolicyError"].is_null()
            && item["autoDestroyAt"]
                .as_str()
                .is_some_and(|time| chrono::DateTime::parse_from_rfc3339(time).is_ok())
            && item["toolboxProxyUrl"].as_str().is_some_and(|url| {
                url.trim_end_matches('/') == self.toolbox.as_str().trim_end_matches('/')
            })
    }

    pub(super) async fn create(
        &self,
        context: &Context,
        name: &Name,
        options: Value,
    ) -> Result<Resource> {
        let blocked = options["internet"] != true;
        let mut request = json!({
            "name":name.value, "snapshot":self.snapshot, "env":options["env"],
            "labels":options["labels"], "public":false, "networkBlockAll":blocked,
            "autoStopInterval":0, "autoDeleteInterval":0,
            "ttlMinutes":self.ttl_minutes
        });
        request["labels"]["cellule.proof"] = json!(name.proof);
        request["labels"]["cellule.network"] = json!(if blocked { "blocked" } else { "enabled" });
        if let Some(target) = &self.target {
            request["target"] = json!(target);
        }
        let reply = self
            .control(context, "POST", "sandbox", Some(request))
            .await?;
        ensure!(
            matches!(reply.status, 200 | 201),
            "Daytona create failed: HTTP {}",
            reply.status
        );
        self.verify(name, &reply.body)
    }

    pub(super) async fn inspect(
        &self,
        context: &Context,
        name: &Name,
        exact_id: Option<&str>,
    ) -> Result<Option<Resource>> {
        let id = exact_id.unwrap_or(&name.value);
        identifier(id)?;
        let reply = self
            .control(context, "GET", &format!("sandbox/{id}"), None)
            .await?;
        if reply.status == 404 {
            return Ok(None);
        }
        ensure!(
            reply.status == 200,
            "Daytona inspect failed: HTTP {}",
            reply.status
        );
        Ok(Some(self.verify(name, &reply.body)?))
    }

    pub(super) async fn delete(&self, context: &Context, id: &str) -> Result<()> {
        identifier(id)?;
        let reply = self
            .control(context, "DELETE", &format!("sandbox/{id}"), None)
            .await?;
        ensure!(
            matches!(reply.status, 200 | 202 | 204 | 404),
            "Daytona delete failed: HTTP {}",
            reply.status
        );
        Ok(())
    }
}
