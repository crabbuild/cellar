// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::{identifier, Config};
use crate::{
    named_remote::{CreateRefused, Name, Resource, State},
    remote_http::{self, CONTROL_BYTES},
};
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::Context;
use serde_json::{json, Value};
use std::collections::HashSet;
use url::Url;

impl Config {
    pub(super) async fn request(
        &self,
        context: &Context,
        method: &str,
        url: Url,
        body: Option<Value>,
        limit: usize,
    ) -> Result<remote_http::Reply> {
        remote_http::request(
            context,
            url.into(),
            method,
            vec![
                ("Authorization".into(), format!("Bearer {}", self.token)),
                ("Content-Type".into(), "application/json".into()),
            ],
            body.map(|value| serde_json::to_vec(&value)).transpose()?,
            limit,
            self.settings.timeout_ms,
        )
        .await
    }

    pub(super) async fn check_policy(&self, context: &Context) -> Result<()> {
        let path = format!("v1/network-policies/{}", self.policy);
        let reply = self
            .request(context, "GET", self.api.join(&path)?, None, CONTROL_BYTES)
            .await?;
        ensure!(
            reply.status == 200,
            "Runloop policy lookup failed: HTTP {}",
            reply.status
        );
        let policy: Value = serde_json::from_slice(&reply.body)?;
        let egress = &policy["egress"];
        ensure!(
            policy["id"] == self.policy
                && [
                    "allow_all",
                    "allow_agent_gateway",
                    "allow_devbox_to_devbox",
                    "allow_mcp_gateway",
                    "allow_runloop_mirrors"
                ]
                .iter()
                .all(|key| egress[*key] == false)
                && ["allowed_cidrs", "allowed_hostnames"]
                    .iter()
                    .all(|key| egress[*key].as_array().is_some_and(Vec::is_empty)),
            "Runloop policy must deny all egress"
        );
        Ok(())
    }

    fn verify(&self, name: &Name, item: &Value) -> Result<Resource> {
        let id = item["id"].as_str().context("Runloop devbox ID missing")?;
        identifier(id)?;
        ensure!(
            item["name"] == name.value && item["metadata"]["cellule.proof"] == name.proof,
            "Runloop metadata does not match the durable binding"
        );
        let launch = &item["launch_parameters"];
        let profile_matches = item["blueprint_id"] == self.blueprint
            && launch["network_policy_id"] == self.policy
            && launch["keep_alive_time_seconds"] == self.lifetime_seconds
            && launch["after_idle"].is_null()
            && launch["lifecycle"]["after_idle"].is_null()
            && item["tunnel"].is_null();
        let state = match item["status"].as_str() {
            Some("scheduled" | "queued" | "provisioning" | "initializing") => State::Pending,
            Some("running") if profile_matches => State::Running,
            Some("running" | "suspending" | "suspended" | "resuming" | "failure") => State::Stopped,
            Some("shutdown") => State::Destroyed,
            _ => anyhow::bail!("unrecognized Runloop devbox status"),
        };
        Ok(Resource {
            id: id.into(),
            state,
        })
    }

    pub(super) async fn create(
        &self,
        context: &Context,
        name: &Name,
        options: Value,
    ) -> Result<Resource> {
        // A failed policy observation is a definite refusal: no create was sent.
        self.check_policy(context).await.context(CreateRefused)?;
        let mut request = json!({
            "name":name.value, "metadata":options["metadata"],
            "blueprint_id":self.blueprint, "environment_variables":options["env"],
            "entrypoint":format!("exec /bin/sleep {}", self.lifetime_seconds),
            "launch_parameters":{
                "network_policy_id":self.policy, "keep_alive_time_seconds":self.lifetime_seconds,
                "available_ports":[]
            }
        });
        request["metadata"]["cellule.proof"] = json!(name.proof);
        let reply = self
            .request(
                context,
                "POST",
                self.api.join("v1/devboxes")?,
                Some(request),
                CONTROL_BYTES,
            )
            .await?;
        ensure!(
            matches!(reply.status, 200..=202),
            "Runloop create failed: HTTP {}",
            reply.status
        );
        self.verify(name, &serde_json::from_slice(&reply.body)?)
    }

    pub(super) async fn inspect(
        &self,
        context: &Context,
        name: &Name,
        exact_id: Option<&str>,
    ) -> Result<Option<Resource>> {
        if let Some(id) = exact_id {
            identifier(id)?;
            let url = self.api.join(&format!("v1/devboxes/{id}"))?;
            let reply = self
                .request(context, "GET", url, None, CONTROL_BYTES)
                .await?;
            if reply.status == 404 {
                return Ok(None);
            }
            ensure!(
                reply.status == 200,
                "Runloop inspect failed: HTTP {}",
                reply.status
            );
            return Ok(Some(
                self.verify(name, &serde_json::from_slice(&reply.body)?)?,
            ));
        }
        // Runloop's list API has no name or metadata filter. Search a bounded
        // number of pages, and never redispatch create after a partial scan.
        let mut url = self.api.join("v1/devboxes")?;
        url.query_pairs_mut()
            .append_pair("limit", "16")
            .append_pair("include_total_count", "false");
        let mut next = url.clone();
        let mut cursors = HashSet::new();
        let mut found = None;
        for _ in 0..32 {
            let reply = self
                .request(context, "GET", next, None, 16 * CONTROL_BYTES)
                .await?;
            ensure!(
                reply.status == 200,
                "Runloop reconciliation failed: HTTP {}",
                reply.status
            );
            let page: Value = serde_json::from_slice(&reply.body)?;
            let items = page["devboxes"]
                .as_array()
                .context("Runloop devbox page missing")?;
            ensure!(
                items.len() <= 16,
                "Runloop devbox page exceeds configured limit"
            );
            for item in items.iter().filter(|item| {
                item["name"] == name.value && item["metadata"]["cellule.proof"] == name.proof
            }) {
                ensure!(
                    found.is_none(),
                    "multiple Runloop devboxes match the binding"
                );
                found = Some(self.verify(name, item)?);
            }
            if !page["has_more"]
                .as_bool()
                .context("Runloop pagination status missing")?
            {
                return Ok(found);
            }
            let cursor = items
                .last()
                .and_then(|item| item["id"].as_str())
                .context("Runloop cursor missing")?;
            identifier(cursor)?;
            ensure!(
                cursors.insert(cursor.to_owned()),
                "Runloop cursor did not advance"
            );
            next = url.clone();
            next.query_pairs_mut().append_pair("starting_after", cursor);
        }
        anyhow::bail!("Runloop reconciliation exceeded the page budget")
    }

    pub(super) async fn delete(&self, context: &Context, id: &str) -> Result<()> {
        identifier(id)?;
        let mut url = self.api.join(&format!("v1/devboxes/{id}/shutdown"))?;
        url.query_pairs_mut().append_pair("force", "true");
        let reply = self
            .request(context, "POST", url, None, CONTROL_BYTES)
            .await?;
        ensure!(
            matches!(reply.status, 200 | 202 | 204 | 404),
            "Runloop shutdown failed: HTTP {}",
            reply.status
        );
        Ok(())
    }
}
