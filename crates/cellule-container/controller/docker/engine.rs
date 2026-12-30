// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Physical operations use full immutable IDs and independently checked labels.
use super::{
    journal, network, relay,
    session::{self, Reservation},
    upgrade, DockerBackend, DockerOptions, FencePurpose, Reply, Request,
};
use crate::{controller::volume::CustodyClient, Operation};
use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellule::{
    container::{exec_identity, EngineFiles, FilePath},
    docker::{ContainerId, Docker, Stream},
    sdk::{
        containers::{ExecutionClaim, ExecutionControllerFailure, ExecutionOperation},
        HandlerFuture,
    },
};
use rand::RngCore as _;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, OnceLock, Weak},
};
use tokio::io::AsyncReadExt;

pub(super) const OWNER: &str = "cellule.execution.owner";
pub(super) const KEY: &str = "cellule.execution.resource";
pub(super) const GENERATION: &str = "cellule.execution.generation";
pub(super) const REQUEST: &str = "cellule.execution.request";
const VOLUME: &str = "cellule.execution.volume";
const ENVIRONMENT: &str = "cellule.execution.environment";
pub(super) const NETWORK: &str = "cellule.execution.network";
pub(super) const NETWORK_OWNER: &str = "cellule.execution.network-owner";
const CONTROL_BYTES: usize = 1024 * 1024;
/// A port exchange ends this long before its operation's deadline.
const EXCHANGE_MARGIN_MS: u64 = 500;

pub(super) struct Engine {
    pub(super) docker: Docker,
    pub(super) options: DockerOptions,
    identity: OnceLock<String>,
    pub(super) networks: Mutex<BTreeMap<String, Arc<network::Run>>>,
    /// The pinned custody authority of checkpointed workspace volumes.
    pub(super) custody: Option<CustodyClient>,
    /// The backend journal that records each custody instance.
    pub(super) records: OnceLock<Arc<journal::Journal>>,
}

impl Engine {
    pub fn new(options: &DockerOptions) -> Result<Self> {
        Ok(Self {
            docker: Docker::new(options.socket.clone()),
            options: options.clone(),
            identity: OnceLock::new(),
            networks: Mutex::new(BTreeMap::new()),
            custody: options
                .custody
                .as_ref()
                .map(|custody| custody.client())
                .transpose()?,
            records: OnceLock::new(),
        })
    }

    pub(super) async fn call(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
    ) -> Result<Value> {
        if self.identity.get().is_some() {
            self.check_identity().await?;
        }
        let reply = self
            .docker
            .call_bounded(method, path, body, CONTROL_BYTES)
            .await?;
        ensure!(
            reply.status.is_success(),
            "Docker operation refused: {}",
            reply.message()
        );
        if reply.body.is_empty() {
            Ok(Value::Null)
        } else {
            reply.json()
        }
    }

    pub(super) async fn check_identity(&self) -> Result<()> {
        let expected = self
            .identity
            .get()
            .context("Docker daemon identity not established")?;
        let reply = self
            .docker
            .call_bounded("GET", "/info", None, CONTROL_BYTES)
            .await?;
        ensure!(reply.status.is_success() && reply.json()?["ID"].as_str()==Some(expected),
            "Docker daemon identity changed; original execution cannot be fenced on a replacement engine");
        Ok(())
    }

    pub async fn check(&self) -> Result<String> {
        let engine = self.call("GET", "/info", None).await?;
        ensure!(
            engine["OSType"].as_str() == Some("linux"),
            "Docker execution requires Linux process isolation"
        );
        ensure!(
            engine["MemoryLimit"].as_bool() == Some(true)
                && engine["SwapLimit"].as_bool() == Some(true)
                && engine["CpuCfsQuota"].as_bool() == Some(true)
                && engine["PidsLimit"].as_bool() == Some(true),
            "Docker kernel cannot enforce the selected execution bounds"
        );
        let id = engine["ID"]
            .as_str()
            .context("Docker daemon identity missing")?;
        ensure!(
            !id.is_empty() && id.len() <= 256,
            "invalid Docker daemon identity"
        );
        let image = self
            .call("GET", &format!("/images/{}/json", self.options.image), None)
            .await?;
        ensure!(
            image["Id"].as_str() == Some(&self.options.image),
            "Docker image identity changed"
        );
        ensure!(
            image["Config"]["Volumes"].is_null()
                || image["Config"]["Volumes"]
                    .as_object()
                    .is_some_and(|volumes| volumes.is_empty()),
            "Docker scaffold image declares uncontrolled volumes"
        );
        ensure!(
            image["Config"]["Env"].is_null()
                || image["Config"]["Env"]
                    .as_array()
                    .is_some_and(|env| env.iter().all(|entry| entry
                        .as_str()
                        .is_some_and(|entry| entry.starts_with("PATH=")))),
            "Docker scaffold image has application startup environment"
        );
        self.identity
            .set(id.to_owned())
            .map_err(|_| anyhow::anyhow!("Docker daemon identity already initialized"))?;
        Ok(id.into())
    }

    pub async fn resources(&self, key: Option<&str>) -> Result<Vec<ContainerId>> {
        let mut labels = vec![format!("{OWNER}={}", self.options.owner)];
        if let Some(key) = key {
            labels.push(format!("{KEY}={key}"));
        }
        let filters = serde_json::to_string(&json!({"label":labels}))?;
        let query = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("all", "true")
            .append_pair("filters", &filters)
            .finish();
        let value = self
            .call("GET", &format!("/containers/json?{query}"), None)
            .await?;
        let entries = value
            .as_array()
            .context("invalid Docker resource inventory")?;
        ensure!(
            entries.len() <= self.options.max_resources,
            "Docker resource inventory exceeds bound"
        );
        entries
            .iter()
            .map(|entry| {
                ensure!(
                    entry["Labels"][OWNER].as_str() == Some(&self.options.owner)
                        && key.is_none_or(|key| entry["Labels"][KEY].as_str() == Some(key)),
                    "Docker inventory ownership differs"
                );
                ContainerId::new(entry["Id"].as_str().context("Docker resource ID missing")?)
            })
            .collect()
    }

    pub async fn volumes(&self) -> Result<Vec<String>> {
        let filters =
            serde_json::to_string(&json!({"label":[format!("{OWNER}={}",self.options.owner)]}))?;
        let query = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("filters", &filters)
            .finish();
        let value = self.call("GET", &format!("/volumes?{query}"), None).await?;
        if value["Volumes"].is_null() {
            return Ok(Vec::new());
        }
        let entries = value["Volumes"]
            .as_array()
            .context("invalid Docker volume inventory")?;
        ensure!(
            entries.len() <= self.options.max_resources,
            "Docker volume inventory exceeds bound"
        );
        entries
            .iter()
            .map(|entry| {
                ensure!(
                    entry["Labels"][OWNER].as_str() == Some(&self.options.owner),
                    "Docker volume owner differs"
                );
                Ok(entry["Name"]
                    .as_str()
                    .context("Docker volume name missing")?
                    .to_owned())
            })
            .collect()
    }

    pub(super) fn volume_name(&self, claim: &ExecutionClaim) -> String {
        format!(
            "cellule-{}-{}-{}",
            self.options.owner,
            journal::key(claim),
            claim.checkpoint().record.request_id
        )
    }

    async fn volume(&self, claim: &ExecutionClaim) -> Result<Option<Value>> {
        self.check_identity().await?;
        let name = self.volume_name(claim);
        let reply = self
            .docker
            .call_bounded("GET", &format!("/volumes/{name}"), None, CONTROL_BYTES)
            .await?;
        if reply.status.as_u16() == 404 {
            return Ok(None);
        }
        ensure!(
            reply.status.is_success(),
            "Docker volume inspect refused: {}",
            reply.message()
        );
        let value = reply.json()?;
        let record = &claim.checkpoint().record;
        ensure!(
            value["Name"].as_str() == Some(&name)
                && value["Driver"].as_str() == Some(self.driver())
                && value["Labels"][OWNER].as_str() == Some(&self.options.owner)
                && value["Labels"][KEY].as_str() == Some(journal::key(claim).as_str())
                && value["Labels"][GENERATION].as_str()
                    == Some(record.generation.to_string().as_str())
                && value["Labels"][REQUEST].as_str() == Some(&record.request_id),
            "Docker volume ownership differs"
        );
        self.verify_custody(&name).await?;
        Ok(Some(value))
    }

    async fn inspect(&self, id: &ContainerId, key: Option<&str>) -> Result<Option<Value>> {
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
            "Docker inspect refused: {}",
            reply.message()
        );
        let value = reply.json()?;
        ensure!(
            value["Id"].as_str() == Some(id.as_str())
                && value["Config"]["Labels"][OWNER].as_str() == Some(&self.options.owner)
                && key.is_none_or(|key| value["Config"]["Labels"][KEY].as_str() == Some(key))
                && value["Config"]["Image"].as_str() == Some(&self.options.image)
                && value["HostConfig"]["RestartPolicy"]["Name"].as_str() == Some("no")
                && value["HostConfig"]["ReadonlyRootfs"].as_bool() == Some(true)
                && self.valid_network_attachment(&value)
                && value["HostConfig"]["Privileged"].as_bool() == Some(false)
                && value["HostConfig"]["CapDrop"] == json!(["ALL"])
                && value["Config"]["Entrypoint"] == json!(["/bin/sleep"])
                && value["Config"]["Cmd"] == json!(["2147483647"])
                && value["Config"]["Env"]
                    == json!(["PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"]),
            "Docker resource ownership, scaffold or root policy differs"
        );
        Ok(Some(value))
    }

    pub async fn stop_all(&self, key: Option<&str>) -> Result<()> {
        let detached = async {
            let mut result = Ok(());
            for run in self.take_networks(key)? {
                result = result.and(run.shutdown().await);
            }
            result
        }
        .await;
        let applications = self.stop_applications(key).await;
        let helpers = async {
            let mut result = Ok(());
            for helper in self.network_inventory(key).await? {
                result = result.and(self.stop_helper(&helper, key).await);
            }
            result
        }
        .await;
        detached.and(applications).and(helpers)
    }

    async fn stop_applications(&self, key: Option<&str>) -> Result<()> {
        for id in self.resources(key).await? {
            let Some(value) = self.inspect(&id, key).await? else {
                continue;
            };
            if value["State"]["Running"].as_bool() == Some(true) {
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
                    "Docker process revocation refused: {}",
                    reply.message()
                );
                // Engine wait joins the container's process namespace, including
                // detached exec children; a kill request alone is not a fence.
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
                    "Docker process join refused: {}",
                    reply.message()
                );
            }
            if let Some(value) = self.inspect(&id, key).await? {
                ensure!(
                    value["State"]["Running"].as_bool() == Some(false)
                        && value["State"]["Pid"].as_u64() == Some(0),
                    "Docker old execution is not joined"
                );
            }
        }
        Ok(())
    }

    pub fn validate(&self, request: &Request) -> Result<()> {
        super::validate_parameters(Operation::parse(&request.operation)?, &request.input)
    }

    pub(super) async fn resume_scaffold(
        &self,
        backend: &DockerBackend,
        claim: &ExecutionClaim,
        preserve_running: bool,
        purpose: FencePurpose,
    ) -> Result<()> {
        let record = &claim.checkpoint().record;
        if record.resource_id.is_none()
            || record.intent != cellule::sdk::containers::BindingIntent::Running
        {
            return Ok(());
        }
        let (id, state) = self.resource(claim).await?;
        let running = state["State"]["Running"].as_bool() == Some(true);
        ensure!(
            preserve_running || !running,
            "old Docker process tree remains running"
        );
        // This is a fixed read-only infrastructure process, with no caller
        // entrypoint, command or environment. It restores the execution
        // workspace after fencing; it cannot replay an application callback.
        backend.journal.view(|state| {
            let slot = state
                .slots
                .get(&journal::key(claim))
                .context("Docker fence missing")?;
            ensure!(
                !slot.active && slot.high == *claim,
                "Docker scaffold fence changed"
            );
            Ok(())
        })?;
        // Preserve the verified resource and volume after reopen without
        // restarting its stopped scaffold or opening its network. An actual
        // successor activation may start the fixed scaffold.
        if !running && matches!(purpose, FencePurpose::Restore) {
            return Ok(());
        }
        // A volume checkpoint or unactivated restore keeps the scaffold
        // stopped; the binding's next process operation starts it.
        if !running && self.volume_held(claim)? {
            return Ok(());
        }
        if self.options.outbound.is_some() {
            self.resume_network(claim, &id, &state, running).await?;
        }
        if running {
            return Ok(());
        }
        self.start_container(claim, &id).await
    }

    fn before(
        &self,
        backend: &DockerBackend,
        claim: &ExecutionClaim,
        operation: &ExecutionOperation,
    ) -> Result<()> {
        backend.check_operation(claim, operation)
    }

    pub(super) async fn resource(&self, claim: &ExecutionClaim) -> Result<(ContainerId, Value)> {
        let record = &claim.checkpoint().record;
        let id = ContainerId::new(
            record
                .resource_id
                .as_deref()
                .context("Docker operation lacks immutable resource")?,
        )?;
        let value = self
            .inspect(&id, Some(&journal::key(claim)))
            .await?
            .context("original Docker resource is absent")?;
        let volume = self.volume_name(claim);
        ensure!(
            value["Config"]["Labels"][GENERATION].as_str()
                == Some(record.generation.to_string().as_str())
                && value["Config"]["Labels"][REQUEST].as_str() == Some(&record.request_id)
                && value["Config"]["Labels"][VOLUME].as_str() == Some(&volume)
                && value["Mounts"]
                    .as_array()
                    .is_some_and(|mounts| mounts.len() == 1
                        && mounts[0]["Type"].as_str() == Some("volume")
                        && mounts[0]["Name"].as_str() == Some(&volume)
                        && mounts[0]["Destination"].as_str() == Some("/workspace")),
            "Docker resource belongs to another generation or volume"
        );
        self.volume(claim)
            .await?
            .context("original Docker workspace volume missing")?;
        Ok((id, value))
    }

    async fn start(
        &self,
        backend: &DockerBackend,
        claim: &ExecutionClaim,
        operation: &ExecutionOperation,
        request: &Request,
    ) -> Result<Reply> {
        self.before(backend, claim, operation)?;
        ensure!(
            self.resources(None).await?.len() < self.options.max_resources,
            "Docker resource capacity exhausted"
        );
        let record = &claim.checkpoint().record;
        let volume = self.volume_name(claim);
        let mut labels = json!({ OWNER:self.options.owner, KEY:journal::key(claim), GENERATION:record.generation.to_string(), REQUEST:record.request_id, VOLUME:volume });
        if let Some(extra) = request.input["options"]["labels"].as_array() {
            for pair in extra {
                labels[pair[0].as_str().context("invalid Docker label")?] = pair[1].clone();
            }
        }
        let env = request.input["options"]["env"]
            .as_array()
            .map(|pairs| {
                pairs
                    .iter()
                    .map(|pair| {
                        Ok(format!(
                            "{}={}",
                            pair[0]
                                .as_str()
                                .context("invalid Docker environment name")?,
                            pair[1]
                                .as_str()
                                .context("invalid Docker environment value")?
                        ))
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .transpose()?
            .unwrap_or_default();
        labels[ENVIRONMENT] = json!(serde_json::to_string(&env)?);
        ensure!(
            self.volumes().await?.len() < self.options.max_resources
                && self.volume(claim).await?.is_none(),
            "Docker workspace volume already exists or capacity is exhausted"
        );
        self.before(backend, claim, operation)?;
        self.create_volume(backend, claim, operation, &volume, &labels)
            .await?;
        self.before(backend, claim, operation)?;
        let run = if self.options.outbound.is_some() {
            Some(self.create_network(claim, &volume).await?)
        } else {
            None
        };
        let network_mode = match &run {
            Some(run) => {
                labels[NETWORK] = json!(run.helper.as_str());
                format!("container:{}", run.helper)
            }
            None => "none".into(),
        };
        self.before(backend, claim, operation)?;
        let name = volume.clone();
        let created = self.call("POST", &format!("/containers/create?name={name}"), Some(json!({
            "Image":self.options.image,"Entrypoint":["/bin/sleep"],"Cmd":["2147483647"],"User":"0:0",
            "Env":["PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"],
            "Labels":labels,"HostConfig":{"NetworkMode":network_mode,"RestartPolicy":{"Name":"no"},
            "CapDrop":["ALL"],"SecurityOpt":["no-new-privileges:true"],"Privileged":false,
            "ReadonlyRootfs":true,"Mounts":[{"Type":"volume","Source":volume,"Target":"/workspace","VolumeOptions":{"NoCopy":true}}],
            "Memory":self.options.memory_bytes,"MemorySwap":self.options.memory_bytes,
            "NanoCpus":self.options.nano_cpus,"PidsLimit":self.options.pids,"Init":true}
        }))).await?;
        let id = ContainerId::new(created["Id"].as_str().context("Docker create ID missing")?)?;
        self.inspect(&id, Some(&journal::key(claim)))
            .await?
            .context("created Docker resource missing")?;
        if let Some(run) = run {
            self.before(backend, claim, operation)?;
            self.activate_network(&id, &run).await?;
        }
        self.before(backend, claim, operation)?;
        self.start_container(claim, &id).await?;
        Ok(Reply {
            format: 1,
            resource_id: id.to_string(),
            value: json!(record.generation.to_string()),
        })
    }

    /// Re-enter only the fixed idle scaffold after a joined fence, then create
    /// one exec with the admitted command and the resource's bound environment.
    /// The command is always a new, source-proven operation; neither an
    /// application entrypoint nor an old command is replayed.
    async fn create_exec(
        &self,
        backend: &DockerBackend,
        claim: &ExecutionClaim,
        operation: &ExecutionOperation,
        (id, state): &(ContainerId, Value),
        options: &Value,
        interactive: bool,
    ) -> Result<ContainerId> {
        self.ensure_running(backend, claim, operation, id, state)
            .await?;
        self.before(backend, claim, operation)?;
        let terminal = &options["pty"];
        ensure!(
            interactive || terminal.is_null(),
            "buffered Docker profile has no interactive terminal"
        );
        let mut env: Vec<String> = serde_json::from_str(
            state["Config"]["Labels"][ENVIRONMENT]
                .as_str()
                .context("Docker application environment missing")?,
        )?;
        let overrides = options["env"]
            .as_array()
            .map(|pairs| {
                pairs
                    .iter()
                    .map(|pair| {
                        Ok(format!(
                            "{}={}",
                            pair[0].as_str().context("invalid exec environment name")?,
                            pair[1].as_str().context("invalid exec environment value")?
                        ))
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .transpose()?
            .unwrap_or_default();
        env.extend(overrides);
        if self
            .options
            .outbound
            .as_ref()
            .is_some_and(|options| options.https)
        {
            env.retain(|value| !value.starts_with("CELLULE_EGRESS_CA="));
            env.push(format!("CELLULE_EGRESS_CA={}", network::PUBLIC_CA_PATH));
        }
        let mut body = json!({
            "AttachStdout":true,"AttachStderr":true,"AttachStdin":interactive,"Tty":!terminal.is_null(),
            "Cmd":options["cmd"],"Env":env,"WorkingDir":options["cwd"].as_str().unwrap_or(""),"User":options["user"].as_str().unwrap_or("")
        });
        if !terminal.is_null() {
            body["ConsoleSize"] = json!([terminal["rows"], terminal["cols"]]);
        }
        let created = self
            .call("POST", &format!("/containers/{id}/exec"), Some(body))
            .await?;
        ContainerId::new(created["Id"].as_str().context("Docker exec ID missing")?)
    }

    /// Restart only the fixed idle scaffold of a joined, stopped resource.
    async fn ensure_running(
        &self,
        backend: &DockerBackend,
        claim: &ExecutionClaim,
        operation: &ExecutionOperation,
        id: &ContainerId,
        state: &Value,
    ) -> Result<()> {
        if state["State"]["Running"].as_bool() == Some(true) {
            return Ok(());
        }
        self.before(backend, claim, operation)?;
        if self.options.outbound.is_some() {
            self.require_network(claim, state).await?;
        }
        self.start_container(claim, id).await
    }

    async fn exec(
        &self,
        backend: &DockerBackend,
        claim: &ExecutionClaim,
        operation: &ExecutionOperation,
        resource: &(ContainerId, Value),
        input: &Value,
    ) -> Result<Value> {
        let options = &input["options"];
        let id = &resource.0;
        let exec = self
            .create_exec(backend, claim, operation, resource, options, false)
            .await?;
        self.before(backend, claim, operation)?;
        let mut stream = self
            .docker
            .hijack(
                &format!("/exec/{exec}/start"),
                json!({"Detach":false,"Tty":false}),
            )
            .await?;
        let max = usize::try_from(
            input["max_bytes"]
                .as_u64()
                .context("exec output bound missing")?,
        )?;
        ensure!(
            max <= self.options.max_body_bytes,
            "exec output exceeds backend budget"
        );
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        loop {
            let mut header = [0u8; 8];
            if stream.read(&mut header[..1]).await? == 0 {
                break;
            }
            stream.read_exact(&mut header[1..]).await?;
            ensure!(
                matches!(header[0], 1 | 2) && header[1..4] == [0, 0, 0],
                "invalid Docker exec output frame"
            );
            let length = u32::from_be_bytes(header[4..].try_into()?) as usize;
            ensure!(
                length <= max.saturating_sub(stdout.len() + stderr.len()),
                "Docker exec output exceeds budget"
            );
            let combined = options["combined"].as_bool() == Some(true);
            let target = if header[0] == 2 && !combined {
                &mut stderr
            } else {
                &mut stdout
            };
            let offset = target.len();
            target.resize(offset + length, 0);
            stream.read_exact(&mut target[offset..]).await?;
        }
        let result = self
            .call("GET", &format!("/exec/{exec}/json"), None)
            .await?;
        ensure!(
            result["Running"].as_bool() == Some(false)
                && result["ContainerID"].as_str() == Some(id.as_str()),
            "Docker exec has not joined its original resource"
        );
        Ok(
            json!({"exit_code":result["ExitCode"].as_i64().context("Docker exec exit missing")?,"stdout":STANDARD.encode(stdout),"stderr":STANDARD.encode(stderr)}),
        )
    }

    async fn has_shell(&self, id: &ContainerId) -> Result<bool> {
        self.has_file(id, "/bin/sh").await
    }

    async fn has_file(&self, id: &ContainerId, path: &str) -> Result<bool> {
        self.check_identity().await?;
        let reply = self
            .docker
            .call_bounded(
                "HEAD",
                &format!("/containers/{id}/archive?path={path}"),
                None,
                CONTROL_BYTES,
            )
            .await?;
        if reply.status.is_success() {
            return Ok(true);
        }
        ensure!(
            reply.status.as_u16() == 404,
            "Docker file inspection refused: {}",
            reply.message()
        );
        Ok(false)
    }

    /// Open an interactive exec whose streams the backend keeps in custody
    /// until the opening operation's original deadline. Where the image has
    /// `/bin/sh`, a shell handshake verifies the PID inside the container that
    /// signals use; the scaffold guarantees only `/bin/sleep`.
    async fn open_session(
        &self,
        backend: &Arc<DockerBackend>,
        claim: &ExecutionClaim,
        operation: &ExecutionOperation,
        resource: &(ContainerId, Value),
        input: &Value,
        reservation: Reservation,
    ) -> Result<Value> {
        let deadline = backend.job_deadline(claim, operation)?;
        let id = &resource.0;
        let mut options = input["options"].clone();
        let terminal = !options["pty"].is_null();
        let combined = terminal || options["combined"].as_bool() == Some(true);
        let tracked = self.has_shell(id).await?;
        if tracked {
            let argv: Vec<String> = serde_json::from_value(options["cmd"].clone())?;
            options["cmd"] = json!(exec_identity::command(&argv)?);
        }
        let exec = self
            .create_exec(backend, claim, operation, resource, &options, true)
            .await?;
        self.before(backend, claim, operation)?;
        let mut start = json!({"Detach":false,"Tty":terminal});
        if terminal {
            start["ConsoleSize"] = json!([options["pty"]["rows"], options["pty"]["cols"]]);
        }
        let mut stream = self
            .docker
            .hijack(&format!("/exec/{exec}/start"), start)
            .await?;
        let identity = match (tracked, terminal) {
            (false, _) => None,
            (true, false) => Some(exec_identity::receive(&mut stream).await?),
            (true, true) => Some(exec_identity::receive_terminal(&mut stream).await?),
        };
        let pid = identity
            .as_ref()
            .map(|identity| u32::try_from(identity.pid))
            .transpose()?;
        let (mut stdout, stderr) = match identity {
            Some(identity) => (identity.stdout.to_vec(), identity.stderr.concat()),
            None => (Vec::new(), Vec::new()),
        };
        let stderr = if combined {
            stdout.splice(0..0, stderr);
            Vec::new()
        } else {
            stderr
        };
        let process = Arc::new(ExecProcess {
            backend: Arc::downgrade(backend),
            claim: claim.clone(),
            resource: id.clone(),
            exec,
            relay: None,
        });
        let opened = session::Opened {
            claim: claim.clone(),
            key: journal::key(claim),
            opening: operation.id,
            pid,
            terminal,
            combined,
            custody: session::Custody::Invocation(deadline),
            stdout,
            stderr,
        };
        backend
            .sessions
            .start(&backend.domain, reservation, opened, process, stream)
            .await?;
        let mut session = Sha256::new();
        session.update(b"cellule-docker-session-1");
        session.update(claim.resource_key());
        session.update(operation.id);
        Ok(json!({
            "session": super::hex(&session.finalize()[..16]),
            "pid": pid,
            "terminal": terminal,
        }))
    }

    /// Observe whether the container listens on the port: one observation,
    /// polled until the requested timeout or the operation's deadline. It
    /// reads the socket tables in the container's own network namespace and
    /// never connects to the application.
    async fn wait_port(
        &self,
        backend: &Arc<DockerBackend>,
        claim: &ExecutionClaim,
        operation: &ExecutionOperation,
        resource: &(ContainerId, Value),
        input: &Value,
    ) -> Result<Value> {
        let port = u16::try_from(input["port"].as_u64().context("container port missing")?)?;
        let timeout = input["timeout_ms"]
            .as_u64()
            .context("container port timeout missing")?;
        let until = cellule::asyncrt::mono_ms()
            .saturating_add(timeout)
            .min(backend.job_deadline(claim, operation)?);
        if !self.has_file(&resource.0, relay::RELAY).await? {
            return Ok(relay::failure("relay"));
        }
        // An observation never starts the container; a stopped one has no
        // listener.
        if resource.1["State"]["Running"].as_bool() != Some(true) {
            return Ok(json!(false));
        }
        loop {
            let table = self
                .exec_text(backend, claim, operation, resource, &relay::sockets())
                .await?;
            if relay::listening(&table, port) {
                return Ok(json!(true));
            }
            let now = cellule::asyncrt::mono_ms();
            if now >= until {
                return Ok(json!(false));
            }
            cellule::asyncrt::sleep(std::time::Duration::from_millis((until - now).min(100))).await;
        }
    }

    /// Run a short fixed command and return its bounded stdout as text.
    async fn exec_text(
        &self,
        backend: &DockerBackend,
        claim: &ExecutionClaim,
        operation: &ExecutionOperation,
        resource: &(ContainerId, Value),
        options: &Value,
    ) -> Result<String> {
        let exec = self
            .create_exec(backend, claim, operation, resource, options, false)
            .await?;
        self.before(backend, claim, operation)?;
        let stream = self
            .docker
            .hijack(
                &format!("/exec/{exec}/start"),
                json!({"Detach":false,"Tty":false}),
            )
            .await?;
        let mut text = Vec::new();
        relay::Demux::new(stream)
            .take(CONTROL_BYTES as u64)
            .read_to_end(&mut text)
            .await?;
        Ok(String::from_utf8_lossy(&text).into_owned())
    }

    /// One bounded HTTP exchange with the granted port through a relay inside
    /// the container. The receipt records every exchange outcome; a lost reply
    /// is reconciled from it and the request is never sent again.
    async fn fetch_port(
        &self,
        backend: &DockerBackend,
        claim: &ExecutionClaim,
        operation: &ExecutionOperation,
        resource: &(ContainerId, Value),
        input: &Value,
    ) -> Result<Value> {
        let port = u16::try_from(input["port"].as_u64().context("container port missing")?)?;
        let request = crate::values::input(&input["request"], self.options.max_body_bytes)?;
        if !self.has_file(&resource.0, relay::RELAY).await? {
            return Ok(relay::failure("relay"));
        }
        let exec = self
            .create_exec(
                backend,
                claim,
                operation,
                resource,
                &relay::relay(port),
                true,
            )
            .await?;
        self.before(backend, claim, operation)?;
        let stream = self
            .docker
            .hijack(
                &format!("/exec/{exec}/start"),
                json!({"Detach":false,"Tty":false}),
            )
            .await?;
        // End the exchange before the operation's deadline, so its outcome
        // is recorded instead of left unknown by the deadline's fence.
        let until = backend
            .job_deadline(claim, operation)?
            .saturating_sub(EXCHANGE_MARGIN_MS);
        relay::exchange(stream, port, &request, self.options.max_body_bytes, until).await
    }

    async fn open_port(
        &self,
        backend: &Arc<DockerBackend>,
        claim: &ExecutionClaim,
        operation: &ExecutionOperation,
        resource: &(ContainerId, Value),
        request: &Request,
        reservation: Reservation,
    ) -> Result<Value> {
        let input = &request.input;
        let port = u16::try_from(input["port"].as_u64().context("container port missing")?)?;
        let websocket = Operation::parse(&request.operation)? == Operation::ConnectWebSocket;
        let mut rng = cellule::asyncrt::rng("docker-port-websocket");
        let upgrade = websocket
            .then(|| {
                let mut key_bytes = [0; 16];
                rng.fill_bytes(&mut key_bytes);
                let key = STANDARD.encode(key_bytes);
                let outgoing = upgrade::request(input, &key)?;
                Ok::<_, anyhow::Error>((key, outgoing))
            })
            .transpose()?;
        if !self.has_file(&resource.0, relay::RELAY).await? || !self.has_shell(&resource.0).await? {
            return Ok(relay::failure("relay"));
        }
        let relay_id = super::hex(&operation.id);
        let marker = format!("CELLULE_PORT_RELAY={relay_id}");
        let mut options = if websocket {
            relay::relay(port)
        } else {
            relay::connect(port)
        };
        let argv: Vec<String> = serde_json::from_value(options["cmd"].clone())?;
        options["cmd"] = json!(exec_identity::command(&argv)?);
        options["env"] = json!([["CELLULE_PORT_RELAY", relay_id], ["LC_ALL", "C"]]);
        let exec = self
            .create_exec(backend, claim, operation, resource, &options, true)
            .await?;
        self.before(backend, claim, operation)?;
        let mut stream = self
            .docker
            .hijack(
                &format!("/exec/{exec}/start"),
                json!({"Detach":false,"Tty":false}),
            )
            .await?;
        let identity = exec_identity::receive(&mut stream).await?;
        let process = Arc::new(ExecProcess {
            backend: Arc::downgrade(backend),
            claim: claim.clone(),
            resource: resource.0.clone(),
            exec,
            relay: Some((u32::try_from(identity.pid)?, marker)),
        });
        let deadline = backend.job_deadline(claim, operation)?;
        let until = deadline.saturating_sub(EXCHANGE_MARGIN_MS);
        let mut stdout = identity.stdout.to_vec();
        let (mut head, stream): (_, Box<dyn Stream>) = if let Some((key, outgoing)) = upgrade {
            ensure!(stdout.is_empty(), "relay sent bytes before the upgrade");
            match upgrade::open(stream, outgoing, &key, self.options.max_body_bytes, until).await {
                upgrade::Opened::Ended(result) => {
                    session::join_relay(process.as_ref()).await?;
                    return Ok(result);
                }
                upgrade::Opened::Upgraded { head, stream } => (head, Box::new(stream)),
            }
        } else {
            let connected = cellule::asyncrt::timeout_at(
                until,
                relay::confirm_connect(
                    &mut stream,
                    port,
                    self.options.max_body_bytes,
                    &mut stdout,
                    identity.stderr.concat(),
                ),
            )
            .await;
            if !matches!(connected, Ok(Ok(()))) {
                drop(stream);
                session::join_relay(process.as_ref()).await?;
                return Ok(relay::failure(if connected.is_err() {
                    "timeout"
                } else {
                    "connect"
                }));
            }
            (json!({}), Box::new(relay::Demux::new(stream)))
        };
        let custody = if input["custody"] == "leased" {
            let mut token = [0; 32];
            rng.fill_bytes(&mut token);
            head["lease_token"] = json!(super::hex(&token));
            session::Custody::leased(token)
        } else {
            session::Custody::InvocationRelay(deadline)
        };
        backend
            .sessions
            .start(
                &backend.domain,
                reservation,
                session::Opened {
                    claim: claim.clone(),
                    key: journal::key(claim),
                    opening: operation.id,
                    pid: None,
                    terminal: false,
                    combined: false,
                    custody,
                    stdout,
                    stderr: Vec::new(),
                },
                process,
                stream,
            )
            .await?;
        head["id"] = json!(super::hex(&operation.id));
        Ok(head)
    }

    pub async fn execute(
        &self,
        backend: &Arc<DockerBackend>,
        claim: &ExecutionClaim,
        operation: &ExecutionOperation,
        request: Request,
        session: Option<Reservation>,
    ) -> Result<Reply> {
        let method = Operation::parse(&request.operation)?;
        if method == Operation::Start {
            return self.start(backend, claim, operation, &request).await;
        }
        self.before(backend, claim, operation)?;
        let id = ContainerId::new(
            claim
                .checkpoint()
                .record
                .resource_id
                .as_deref()
                .context("Docker resource missing")?,
        )?;
        if method == Operation::Destroy {
            if self
                .inspect(&id, Some(&journal::key(claim)))
                .await?
                .is_some()
            {
                let (owned, _) = self.resource(claim).await?;
                self.before(backend, claim, operation)?;
                self.call(
                    "DELETE",
                    &format!("/containers/{owned}?force=true&v=true"),
                    None,
                )
                .await?;
            }
            ensure!(
                self.inspect(&id, Some(&journal::key(claim)))
                    .await?
                    .is_none(),
                "Docker deletion not confirmed"
            );
            self.delete_network(claim).await?;
            let volume = self.volume_name(claim);
            if self.volume(claim).await?.is_some() {
                self.before(backend, claim, operation)?;
                // Custody's driver refuses to forget a volume it retains.
                self.remove_custody_volume(&volume).await?;
                self.call("DELETE", &format!("/volumes/{volume}"), None)
                    .await?;
            } else {
                self.remove_custody_volume(&volume).await?;
            }
            ensure!(
                self.volume(claim).await?.is_none(),
                "Docker workspace deletion not confirmed"
            );
            self.forget_volume(backend, &volume).await?;
            return Ok(Reply {
                format: 1,
                resource_id: id.to_string(),
                value: Value::Null,
            });
        }
        let resource = self.resource(claim).await?;
        let (id, state) = &resource;
        if self.custody.is_some()
            && matches!(
                method,
                Operation::ReadFile
                    | Operation::WriteFile
                    | Operation::StatFile
                    | Operation::ListFiles
            )
        {
            // Docker serves a stopped container's archive request through a
            // fresh attachment, which custody admits only by lease.
            self.ensure_running(backend, claim, operation, id, state)
                .await?;
        }
        self.before(backend, claim, operation)?;
        let files = EngineFiles::new(self.docker.clone(), id.clone());
        let input = &request.input;
        let path = || FilePath::new(input["path"].as_str().context("container path missing")?);
        let max = || -> Result<usize> {
            Ok(usize::try_from(
                input["max_bytes"]
                    .as_u64()
                    .context("container byte bound missing")?,
            )?)
        };
        let value = match method {
            Operation::Connect | Operation::ConnectWebSocket => {
                self.open_port(
                    backend,
                    claim,
                    operation,
                    &resource,
                    &request,
                    session.context("Docker relay session reservation missing")?,
                )
                .await?
            }
            Operation::Running => json!(state["State"]["Running"]
                .as_bool()
                .context("Docker running state missing")?),
            Operation::Monitor => self
                .call(
                    "POST",
                    &format!("/containers/{id}/wait?condition=not-running"),
                    None,
                )
                .await?["StatusCode"]
                .clone(),
            Operation::Signal => {
                let signal = input["signal"].as_u64().context("Docker signal missing")?;
                self.call(
                    "POST",
                    &format!("/containers/{id}/kill?signal={signal}"),
                    None,
                )
                .await?;
                Value::Null
            }
            Operation::ExecOutput => {
                self.exec(backend, claim, operation, &resource, input)
                    .await?
            }
            Operation::WaitPort => {
                self.wait_port(backend, claim, operation, &resource, input)
                    .await?
            }
            Operation::Fetch => {
                self.fetch_port(backend, claim, operation, &resource, input)
                    .await?
            }
            Operation::Exec => {
                let reservation = session.context("Docker session reservation missing")?;
                self.open_session(backend, claim, operation, &resource, input, reservation)
                    .await?
            }
            Operation::ReadFile => json!(STANDARD.encode(files.read(path()?, max()?).await?)),
            Operation::WriteFile => {
                let data =
                    STANDARD.decode(input["data"].as_str().context("container data missing")?)?;
                files
                    .write(
                        path()?,
                        &data,
                        u32::try_from(input["mode"].as_u64().context("container mode missing")?)?,
                    )
                    .await?;
                Value::Null
            }
            Operation::StatFile => serde_json::to_value(files.stat(path()?).await?)?,
            Operation::ListFiles => serde_json::to_value(
                files
                    .list(
                        path()?,
                        max()?,
                        usize::try_from(
                            input["max_entries"]
                                .as_u64()
                                .context("container entry bound missing")?,
                        )?,
                    )
                    .await?,
            )?,
            _ => anyhow::bail!("unsupported Docker execution operation"),
        };
        Ok(Reply {
            format: 1,
            resource_id: id.to_string(),
            value,
        })
    }
}

/// Engine access for one session's exec process. Effects recheck the
/// backend's fence first; custody applies them and revocation joins it.
struct ExecProcess {
    backend: Weak<DockerBackend>,
    claim: ExecutionClaim,
    resource: ContainerId,
    exec: ContainerId,
    relay: Option<(u32, String)>,
}

impl ExecProcess {
    fn parts(
        &self,
    ) -> (
        Weak<DockerBackend>,
        ExecutionClaim,
        ContainerId,
        ContainerId,
    ) {
        (
            self.backend.clone(),
            self.claim.clone(),
            self.resource.clone(),
            self.exec.clone(),
        )
    }

    async fn exited(
        backend: &DockerBackend,
        resource: &ContainerId,
        exec: &ContainerId,
    ) -> Result<Option<i64>> {
        let value = backend
            .engine
            .call("GET", &format!("/exec/{exec}/json"), None)
            .await?;
        ensure!(
            value["ContainerID"].as_str() == Some(resource.as_str()),
            "Docker exec belongs to another resource"
        );
        match value["Running"].as_bool() {
            Some(true) => Ok(None),
            Some(false) => Ok(Some(
                value["ExitCode"]
                    .as_i64()
                    .context("Docker exec exit missing")?,
            )),
            None => anyhow::bail!("Docker exec running state missing"),
        }
    }
}

fn upgrade(backend: &Weak<DockerBackend>) -> Result<Arc<DockerBackend>> {
    backend
        .upgrade()
        .ok_or_else(|| ExecutionControllerFailure::Unavailable.into())
}

impl session::Process for ExecProcess {
    fn exit(&self) -> HandlerFuture<Option<i64>> {
        let (backend, _, resource, exec) = self.parts();
        Box::pin(async move {
            let backend = upgrade(&backend)?;
            Self::exited(&backend, &resource, &exec).await
        })
    }

    fn resize(&self, cols: u16, rows: u16) -> HandlerFuture<()> {
        let (backend, claim, _, exec) = self.parts();
        Box::pin(async move {
            let backend = upgrade(&backend)?;
            backend.journal.check(&claim)?;
            backend
                .engine
                .call(
                    "POST",
                    &format!("/exec/{exec}/resize?h={rows}&w={cols}"),
                    None,
                )
                .await?;
            Ok(())
        })
    }

    fn close_relay(&self) -> HandlerFuture<()> {
        let (backend, claim, resource, exec) = self.parts();
        let relay = self.relay.clone();
        Box::pin(async move {
            let (pid, marker) = relay.context("relay process identity missing")?;
            let backend = upgrade(&backend)?;
            if Self::exited(&backend, &resource, &exec).await?.is_some() {
                return Ok(());
            }
            backend.engine.resource(&claim).await?;
            // This is cleanup of the original exec, including after a term
            // change. Check its private environment marker in the namespace
            // so a recycled PID cannot name another process.
            let command = r#"if /bin/busybox tr '\000' '\n' < "/proc/$1/environ" | /bin/busybox grep -Fxq "$2"; then kill -KILL "$1"; fi"#;
            let created = backend.engine.call("POST", &format!("/containers/{resource}/exec"), Some(json!({
                "AttachStdin": false, "AttachStdout": false, "AttachStderr": false,
                "Cmd": ["/bin/sh", "-c", command, "cellule-relay-close", &pid.to_string(), &marker],
            }))).await?;
            let id = ContainerId::new(
                created["Id"]
                    .as_str()
                    .context("Docker cleanup exec ID missing")?,
            )?;
            backend
                .engine
                .call(
                    "POST",
                    &format!("/exec/{id}/start"),
                    Some(json!({"Detach": false})),
                )
                .await?;
            Ok(())
        })
    }

    /// The Engine API has no exec kill; the image's POSIX shell delivers the
    /// signal to the verified PID inside the container's namespace.
    fn signal(&self, pid: u32, signal: u32) -> HandlerFuture<()> {
        let (backend, claim, resource, exec) = self.parts();
        Box::pin(async move {
            let backend = upgrade(&backend)?;
            if Self::exited(&backend, &resource, &exec).await?.is_some() {
                return Ok(());
            }
            backend.journal.check(&claim)?;
            let created = backend
                .engine
                .call(
                    "POST",
                    &format!("/containers/{resource}/exec"),
                    Some(json!({
                        "AttachStdin": false, "AttachStdout": false, "AttachStderr": false,
                        "Cmd": ["/bin/sh", "-c", "kill -\"$1\" \"$2\"", "cellule-exec-signal", signal.to_string(), pid.to_string()],
                    })),
                )
                .await?;
            let id = ContainerId::new(created["Id"].as_str().context("Docker exec ID missing")?)?;
            backend.journal.check(&claim)?;
            backend
                .engine
                .call(
                    "POST",
                    &format!("/exec/{id}/start"),
                    Some(json!({"Detach": false})),
                )
                .await?;
            ensure!(
                Self::exited(&backend, &resource, &id).await?.is_some(),
                "Docker signal command did not exit"
            );
            Ok(())
        })
    }
}
