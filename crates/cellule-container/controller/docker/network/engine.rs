// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Immutable Engine attachment and cleanup for the provider-side helper.

use super::{
    super::{
        engine::{Engine, GENERATION, KEY, NETWORK, NETWORK_OWNER, OWNER, REQUEST},
        hex, journal,
    },
    *,
};
use cellule::{
    container::{EngineFiles, FilePath},
    sdk::containers::ExecutionClaim,
};
use rand::RngCore as _;
use serde_json::{json, Value};

const CONTROL_BYTES: usize = 1024 * 1024;

impl Engine {
    pub(in crate::controller::docker) fn valid_network_attachment(&self, app: &Value) -> bool {
        let mode = app["HostConfig"]["NetworkMode"].as_str();
        match self.options.outbound {
            None => mode == Some("none") && app["Config"]["Labels"][NETWORK].is_null(),
            Some(_) => app["Config"]["Labels"][NETWORK].as_str().is_some_and(|id| {
                ContainerId::new(id).is_ok() && mode == Some(&format!("container:{id}"))
            }),
        }
    }

    pub(in crate::controller::docker) async fn create_network(
        &self,
        claim: &ExecutionClaim,
        name: &str,
    ) -> Result<Arc<Run>> {
        let options = self
            .options
            .outbound
            .as_ref()
            .context("Docker egress profile is disabled")?;
        ensure!(
            self.network_inventory(None).await?.len() < self.options.max_resources,
            ExecutionControllerFailure::Capacity
        );
        let record = &claim.checkpoint().record;
        let mut token = [0; 32];
        asyncrt::rng("docker-provider-egress-helper").try_fill_bytes(&mut token)?;
        let body = json!({
            "Image":options.helper_image,"Entrypoint":[options.executable],"Cmd":options.command(&hex(&token)),
            "Labels":{NETWORK_OWNER:self.options.owner,KEY:journal::key(claim),GENERATION:record.generation.to_string(),REQUEST:record.request_id},
            "OpenStdin":true,"StdinOnce":false,"AttachStdin":true,"AttachStdout":true,"AttachStderr":true,"Tty":false,
            "HostConfig":{"NetworkMode":"bridge","Dns":["127.0.0.1"],"Runtime":"runc","RestartPolicy":{"Name":"no"},
                "CapDrop":["ALL"],"CapAdd":["NET_ADMIN"],"Privileged":false,"SecurityOpt":["no-new-privileges"],
                "PidsLimit":128,"Memory":268435456,"MemorySwap":268435456,"NanoCpus":62500000,
                "Sysctls":{"net.ipv4.ip_unprivileged_port_start":"0","net.ipv6.conf.all.disable_ipv6":"0","net.ipv6.conf.lo.disable_ipv6":"0"}}
        });
        let reply = self
            .call(
                "POST",
                &format!("/containers/create?name={name}-egress"),
                Some(body),
            )
            .await?;
        let id = ContainerId::new(
            reply["Id"]
                .as_str()
                .context("Docker helper omitted its immutable ID")?,
        )?;
        let helper = self
            .inspect_helper(&id, Some(&journal::key(claim)))
            .await?
            .context("created egress helper disappeared")?;
        self.attach_network(claim, id, helper).await
    }

    async fn attach_network(
        &self,
        claim: &ExecutionClaim,
        id: ContainerId,
        helper: Value,
    ) -> Result<Arc<Run>> {
        self.check_helper_claim(&helper, claim)?;
        ensure!(
            helper["State"]["Running"].as_bool() == Some(false),
            "old Docker helper has not joined"
        );
        let token = helper["Config"]["Cmd"][1]
            .as_str()
            .context("Docker helper session missing")?;
        let token: [u8; 32] = decode_token(token)?;
        let io = self.docker.attach_io(id.as_str()).await?;
        let timeout = Duration::from_millis(self.options.max_operation_ms);
        let run = Run::attach(id.clone(), io, token, self.options.max_body_bytes, timeout)?;
        let registered = {
            let mut networks = self
                .networks
                .lock()
                .map_err(|_| ExecutionControllerFailure::Unavailable)?;
            let key = journal::key(claim);
            match networks.entry(key) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(run.clone());
                    true
                }
                std::collections::btree_map::Entry::Occupied(_) => false,
            }
        };
        if !registered {
            run.shutdown().await?;
            return Err(ExecutionControllerFailure::ConflictingRequest.into());
        }
        self.call("POST", &format!("/containers/{id}/start"), None)
            .await?;
        asyncrt::timeout(timeout, run.ready()).await??;
        Ok(run)
    }

    pub(in crate::controller::docker) async fn activate_network(
        &self,
        app: &ContainerId,
        run: &Run,
    ) -> Result<()> {
        let https = self
            .options
            .outbound
            .as_ref()
            .is_some_and(|options| options.https);
        if let Some(ca) = run.activate(https).await? {
            EngineFiles::new(self.docker.clone(), app.clone())
                .write(FilePath::new(PUBLIC_CA_PATH)?, ca.pem().as_bytes(), 0o444)
                .await?;
        }
        Ok(())
    }

    pub(in crate::controller::docker) async fn resume_network(
        &self,
        claim: &ExecutionClaim,
        app: &ContainerId,
        state: &Value,
        running: bool,
    ) -> Result<()> {
        let id = network_id(state)?;
        let run = match self.network(&journal::key(claim))? {
            Some(run) => {
                ensure!(run.helper == id, ExecutionControllerFailure::StaleClaim);
                run
            }
            None => {
                ensure!(
                    !running,
                    "running Docker application has no owned helper transport"
                );
                let helper = self
                    .inspect_helper(&id, Some(&journal::key(claim)))
                    .await?
                    .context("original egress helper disappeared")?;
                self.attach_network(claim, id, helper).await?
            }
        };
        self.activate_network(app, &run).await
    }

    pub(in crate::controller::docker) async fn require_network(
        &self,
        claim: &ExecutionClaim,
        state: &Value,
    ) -> Result<Arc<Run>> {
        let run = self
            .network(&journal::key(claim))?
            .context(ExecutionControllerFailure::StaleClaim)?;
        ensure!(
            run.helper == network_id(state)?,
            ExecutionControllerFailure::StaleClaim
        );
        run.ready().await?;
        Ok(run)
    }

    pub(in crate::controller::docker) fn network(&self, key: &str) -> Result<Option<Arc<Run>>> {
        Ok(self
            .networks
            .lock()
            .map_err(|_| ExecutionControllerFailure::Unavailable)?
            .get(key)
            .cloned())
    }

    pub(in crate::controller::docker) fn take_networks(
        &self,
        key: Option<&str>,
    ) -> Result<Vec<Arc<Run>>> {
        let mut runs = self
            .networks
            .lock()
            .map_err(|_| ExecutionControllerFailure::Unavailable)?;
        Ok(match key {
            Some(key) => runs.remove(key).into_iter().collect(),
            None => std::mem::take(&mut *runs).into_values().collect(),
        })
    }

    pub(in crate::controller::docker) async fn network_inventory(
        &self,
        key: Option<&str>,
    ) -> Result<Vec<ContainerId>> {
        if self.options.outbound.is_none() {
            return Ok(Vec::new());
        }
        let mut labels = vec![format!("{NETWORK_OWNER}={}", self.options.owner)];
        if let Some(key) = key {
            labels.push(format!("{KEY}={key}"));
        }
        let filters = serde_json::to_string(&json!({"label": labels}))?;
        let query = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("all", "true")
            .append_pair("filters", &filters)
            .finish();
        let result = self
            .call("GET", &format!("/containers/json?{query}"), None)
            .await?;
        let entries = result
            .as_array()
            .context("invalid Docker egress inventory")?;
        ensure!(
            entries.len() <= self.options.max_resources,
            "Docker egress helper inventory exceeds bound"
        );
        entries
            .iter()
            .map(|entry| {
                ensure!(
                    entry["Labels"][NETWORK_OWNER].as_str() == Some(&self.options.owner)
                        && key.is_none_or(|key| entry["Labels"][KEY].as_str() == Some(key)),
                    "Docker egress helper inventory differs"
                );
                ContainerId::new(
                    entry["Id"]
                        .as_str()
                        .context("Docker egress helper lacks identity")?,
                )
            })
            .collect()
    }

    async fn inspect_helper(&self, id: &ContainerId, key: Option<&str>) -> Result<Option<Value>> {
        let options = self
            .options
            .outbound
            .as_ref()
            .context("Docker egress profile is disabled")?;
        self.check_identity().await?;
        let reply = self
            .docker
            .call_bounded(
                "GET",
                &format!("/containers/{id}/json"),
                None,
                CONTROL_BYTES,
            )
            .await?;
        if reply.status.as_u16() == 404 {
            return Ok(None);
        }
        ensure!(
            reply.status.is_success(),
            "Docker egress helper inspect refused"
        );
        let value = reply.json()?;
        let labels = &value["Config"]["Labels"];
        let token = value["Config"]["Cmd"][1]
            .as_str()
            .context("Docker helper session missing")?;
        decode_token(token)?;
        ensure!(
            value["Id"].as_str() == Some(id.as_str())
                && labels[NETWORK_OWNER].as_str() == Some(&self.options.owner)
                && labels[OWNER].is_null()
                && key.is_none_or(|key| labels[KEY].as_str() == Some(key))
                && value["Config"]["Image"].as_str() == Some(&options.helper_image)
                && value["Config"]["Entrypoint"] == json!([options.executable])
                && value["Config"]["Cmd"] == json!(options.command(token))
                && value["HostConfig"]["NetworkMode"].as_str() == Some("bridge")
                && value["HostConfig"]["Dns"] == json!(["127.0.0.1"])
                && value["HostConfig"]["Runtime"].as_str() == Some("runc")
                && value["HostConfig"]["CapDrop"] == json!(["ALL"])
                && value["HostConfig"]["CapAdd"] == json!(["NET_ADMIN"])
                && value["HostConfig"]["Privileged"].as_bool() == Some(false)
                && value["HostConfig"]["RestartPolicy"]["Name"].as_str() == Some("no"),
            "Docker egress helper identity or policy differs"
        );
        Ok(Some(value))
    }

    fn check_helper_claim(&self, helper: &Value, claim: &ExecutionClaim) -> Result<()> {
        let labels = &helper["Config"]["Labels"];
        let record = &claim.checkpoint().record;
        ensure!(
            labels[GENERATION].as_str() == Some(&record.generation.to_string())
                && labels[REQUEST].as_str() == Some(&record.request_id),
            ExecutionControllerFailure::StaleClaim
        );
        Ok(())
    }

    pub(in crate::controller::docker) async fn stop_helper(
        &self,
        id: &ContainerId,
        key: Option<&str>,
    ) -> Result<()> {
        let Some(state) = self.inspect_helper(id, key).await? else {
            return Ok(());
        };
        if state["State"]["Running"].as_bool() == Some(true) {
            let reply = self
                .docker
                .call_bounded(
                    "POST",
                    &format!("/containers/{id}/kill?signal=KILL"),
                    None,
                    CONTROL_BYTES,
                )
                .await?;
            ensure!(
                reply.status.is_success() || matches!(reply.status.as_u16(), 404 | 409),
                "Docker egress helper kill refused"
            );
            let reply = self
                .docker
                .call_bounded(
                    "POST",
                    &format!("/containers/{id}/wait?condition=not-running"),
                    None,
                    CONTROL_BYTES,
                )
                .await?;
            ensure!(
                reply.status.is_success() || reply.status.as_u16() == 404,
                "Docker egress helper join refused"
            );
        }
        if let Some(state) = self.inspect_helper(id, key).await? {
            ensure!(
                state["State"]["Running"].as_bool() == Some(false)
                    && state["State"]["Pid"].as_u64() == Some(0),
                "Docker egress helper did not join"
            );
        }
        Ok(())
    }

    pub(in crate::controller::docker) async fn delete_network(
        &self,
        claim: &ExecutionClaim,
    ) -> Result<()> {
        let key = journal::key(claim);
        for id in self.network_inventory(Some(&key)).await? {
            let Some(helper) = self.inspect_helper(&id, Some(&key)).await? else {
                continue;
            };
            if self.check_helper_claim(&helper, claim).is_err() {
                continue;
            }
            self.stop_helper(&id, Some(&key)).await?;
            self.call("DELETE", &format!("/containers/{id}?force=false"), None)
                .await?;
            ensure!(
                self.inspect_helper(&id, Some(&key)).await?.is_none(),
                "Docker egress helper deletion not confirmed"
            );
        }
        Ok(())
    }
}

fn network_id(app: &Value) -> Result<ContainerId> {
    ContainerId::new(
        app["Config"]["Labels"][NETWORK]
            .as_str()
            .context("Docker scaffold has no egress helper identity")?,
    )
}

fn decode_token(token: &str) -> Result<[u8; 32]> {
    ensure!(
        token.len() == 64 && token.bytes().all(|byte| byte.is_ascii_hexdigit()),
        "invalid Docker egress session"
    );
    let mut bytes = [0; 32];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&token[index * 2..index * 2 + 2], 16)?;
    }
    ensure!(bytes != [0; 32], "invalid Docker egress session");
    Ok(bytes)
}
