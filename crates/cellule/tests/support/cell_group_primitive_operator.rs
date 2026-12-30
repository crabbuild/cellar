// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Use the same signed node entrance that serves the ordinary fleet operator.

use super::{
    evidence::{Plan, SECRETS_ENV},
    primitive_driver::Deployment,
};
use anyhow::{ensure, Context as _, Result};
use cellule::{
    bucket::{Bucket, StaticCredentials},
    peer_auth::{self, PeerAuth},
};
use serde_json::Value;

pub(super) struct Operator {
    auth: PeerAuth,
    addresses: Vec<String>,
}

impl Operator {
    #[allow(clippy::disallowed_methods)] // The runner keeps these test credentials in a private directory.
    pub(super) async fn open(plan: &Plan) -> Result<Self> {
        let secrets = std::env::var_os(SECRETS_ENV).context("primitive secrets directory")?;
        let secret = |name| -> Result<String> {
            Ok(
                std::fs::read_to_string(std::path::Path::new(&secrets).join(name))?
                    .trim()
                    .into(),
            )
        };
        let bucket = Bucket::open(
            &format!("s3://{}/{}/node", plan.rustfs.bucket, plan.rustfs.prefix),
            Some(&plan.rustfs.endpoint),
            "us-east-1",
            Some(StaticCredentials {
                access_key_id: secret("rustfs-access")?,
                secret_access_key: secret("rustfs-secret")?,
                session_token: None,
            }),
            None,
        )?;
        let mut addresses = vec![String::new(); plan.slots.len()];
        for slot in &plan.slots {
            *addresses
                .get_mut(usize::try_from(slot.slot)?)
                .context("operator slot")? = slot.endpoints.peer.clone();
        }
        Ok(Self {
            auth: PeerAuth::new(
                peer_auth::load_existing(&bucket).await?,
                "primitive-operator",
            )?,
            addresses,
        })
    }

    pub(super) fn address(&self, slot: usize) -> Result<&str> {
        self.addresses
            .get(slot)
            .filter(|address| !address.is_empty())
            .map(String::as_str)
            .context("missing peer listener")
    }

    pub(super) async fn call(
        &self,
        deployment: &Deployment,
        slot: usize,
        scope: &str,
        name: &str,
        body: &Value,
    ) -> Result<Value> {
        let (status, reply) = self
            .wire(deployment, slot, self.address(slot)?, scope, name, body)
            .await?;
        ensure!(
            status == 200,
            "operator {} through slot {slot}: {status} {reply}",
            body["op"]
        );
        reply.get("result").cloned().context("operator result")
    }

    pub(super) async fn wire(
        &self,
        deployment: &Deployment,
        slot: usize,
        address: &str,
        scope: &str,
        name: &str,
        body: &Value,
    ) -> Result<(u16, Value)> {
        let name: String = url::form_urlencoded::byte_serialize(name.as_bytes()).collect();
        let path = format!("/runtime/{scope}?name={name}");
        let reply = self.send(deployment, slot, address, &path, body).await?;
        Ok((reply.status().as_u16(), reply.json().await?))
    }

    /// Send `body` to the catalog entrance that `FleetClient`'s EventStream
    /// catalog calls use. The node refuses a malformed command with a plain
    /// text body, so the reply is returned unparsed.
    pub(super) async fn catalog(
        &self,
        deployment: &Deployment,
        slot: usize,
        scope: &str,
        body: &Value,
    ) -> Result<(u16, String)> {
        let path = format!("/catalogs/{scope}");
        let reply = self
            .send(deployment, slot, self.address(slot)?, &path, body)
            .await?;
        Ok((reply.status().as_u16(), reply.text().await?))
    }

    async fn send(
        &self,
        deployment: &Deployment,
        slot: usize,
        address: &str,
        path: &str,
        body: &Value,
    ) -> Result<reqwest::Response> {
        let payload = serde_json::to_vec(body)?;
        let request = deployment
            .client
            .post(format!("http://{address}{path}"))
            .body(payload.clone());
        let node = format!("primitive-{slot}");
        let reply = self
            .auth
            .sign(request, "POST", path, &payload, &node)?
            .send()
            .await?;
        peer_auth::validate_response(reply.headers())?;
        Ok(reply)
    }
}
