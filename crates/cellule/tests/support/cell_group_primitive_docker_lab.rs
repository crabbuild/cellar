// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Docker controls for processes the primitive runner allocated to one case.
#![allow(clippy::disallowed_methods)] // The test runs on the Docker host, outside the voters.

use super::evidence::{Plan, Platform, Process, Slot};
use anyhow::{ensure, Context as _, Result};
use serde::Deserialize;
use std::{collections::BTreeMap, net::Ipv4Addr, time::Duration};

const EXECUTION_LABEL: &str = "io.cellule.primitive.run";
const ROLE_LABEL: &str = "io.cellule.primitive.role";
const SLOT_LABEL: &str = "io.cellule.primitive.slot";
const SLOT_ROLE_LABEL: &str = "io.cellule.primitive.slot-role";
const DOCKER_TIMEOUT: Duration = Duration::from_secs(20);

/// The plan owns the process and retained disk identities for every action.
pub(super) struct Lab<'a> {
    plan: &'a Plan,
    network: String,
}

#[derive(Clone, Copy)]
pub(super) enum Action {
    Kill,
    Disconnect,
    Connect,
    Start,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct State {
    running: bool,
    pid: u64,
    exit_code: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Mount {
    #[serde(rename = "Type")]
    kind: String,
    source: String,
    destination: String,
    #[serde(rename = "RW")]
    writable: bool,
}

#[derive(Deserialize)]
struct Attachment {
    #[serde(rename = "NetworkID")]
    network: String,
    #[serde(rename = "IPAddress")]
    address: String,
}

type Labels = BTreeMap<String, String>;
type Attachments = BTreeMap<String, Attachment>;

#[derive(serde::Serialize)]
pub(super) struct CapacityEvidence {
    pub container: String,
    pub disk: String,
    pub cgroup: String,
    pub cpu_millis: u64,
    pub memory_bytes: u64,
    pub memory_swap_disabled: bool,
    pub used_memory_bytes: u64,
    pub used_durable_bytes: u64,
}

impl<'a> Lab<'a> {
    pub(super) fn new(plan: &'a Plan) -> Result<Self> {
        ensure!(
            plan.platform == Platform::Docker,
            "physical faults need the Docker lab"
        );
        Ok(Self {
            plan,
            network: format!("cprim-{}", plan.execution),
        })
    }

    fn voter(&self, index: usize) -> Result<(&Slot, &Process)> {
        let slot = self
            .plan
            .slots
            .iter()
            .find(|slot| slot.slot == index as u64)
            .context("Docker fault names an unplanned slot")?;
        let process = self
            .plan
            .processes
            .iter()
            .find(|process| process.id == slot.process)
            .context("Docker slot has no planned process")?;
        Ok((slot, process))
    }

    pub(super) async fn measure_capacity(&self, index: usize) -> Result<CapacityEvidence> {
        let (slot, process) = self.voter(index)?;
        let (state, _) = self.inspect(slot, process).await?;
        require_limits(process, &state)?;
        let memory =
            std::fs::read_to_string(format!("/sys/fs/cgroup{}/memory.current", process.cgroup))?;
        let mut du = tokio::process::Command::new("du");
        du.args(["--summarize", "--block-size=1", "--", &process.disk])
            .kill_on_drop(true);
        let output = tokio::time::timeout(DOCKER_TIMEOUT, du.output()).await??;
        ensure!(
            output.status.success(),
            "could not measure standby disk allocation"
        );
        let used_durable_bytes = String::from_utf8(output.stdout)?
            .split_whitespace()
            .next()
            .context("disk allocation was empty")?
            .parse()?;
        let (after, _) = self.inspect(slot, process).await?;
        ensure!(
            after.running && state.pid == after.pid,
            "standby process changed during capacity measurement"
        );
        Ok(CapacityEvidence {
            container: process.id.clone(),
            disk: process.disk.clone(),
            cgroup: process.cgroup.clone(),
            cpu_millis: process.cpu_millis,
            memory_bytes: process.memory_bytes,
            memory_swap_disabled: true,
            used_memory_bytes: memory.trim().parse()?,
            used_durable_bytes,
        })
    }

    pub(super) async fn act(&self, index: usize, action: Action) -> Result<()> {
        let (slot, process) = self.voter(index)?;
        let (state, attached) = self.inspect(slot, process).await?;
        let id = process.id.as_str();
        match action {
            Action::Kill => {
                ensure!(state.running, "kill requires a live voter");
                docker(&["kill", "--signal", "KILL", id]).await?;
                ensure!(
                    docker(&["wait", id]).await? == "137",
                    "voter did not exit from SIGKILL"
                );
                let (exited, _) = self.inspect(slot, process).await?;
                ensure!(
                    !exited.running && exited.exit_code == 137,
                    "voter restarted after SIGKILL"
                );
            }
            Action::Disconnect => {
                let network = self.network_id(&self.network).await?;
                ensure!(
                    state.running
                        && attached
                            .get(&self.network)
                            .is_some_and(|a| a.network == network),
                    "disconnect requires a live voter on the execution network"
                );
                let storage = format!("{}-objects", self.network);
                let storage_id = self.network_id(&storage).await?;
                ensure!(
                    attached
                        .get(&storage)
                        .is_some_and(|a| a.network == storage_id),
                    "the voter needs its independent RustFS attachment before the partition"
                );
                docker(&["network", "disconnect", &network, id]).await?;
                let (isolated, attached) = self.inspect(slot, process).await?;
                ensure!(
                    isolated.running
                        && isolated.pid == state.pid
                        && !attached.contains_key(&self.network)
                        && attached
                            .get(&storage)
                            .is_some_and(|a| a.network == storage_id),
                    "partition did not preserve the original voter and its RustFS attachment"
                );
            }
            Action::Connect => {
                let network = self.network_id(&self.network).await?;
                ensure!(
                    state.running && !attached.contains_key(&self.network),
                    "reconnect requires a live voter detached from the execution network"
                );
                let address = reqwest::Url::parse(&slot.endpoints.public)?
                    .host_str()
                    .context("planned voter has no public address")?
                    .parse::<Ipv4Addr>()?;
                docker(&[
                    "network",
                    "connect",
                    "--ip",
                    &address.to_string(),
                    &network,
                    id,
                ])
                .await?;
                let (_, attached) = self.inspect(slot, process).await?;
                ensure!(
                    attached.get(&self.network).is_some_and(|a| {
                        a.network == network && a.address.parse::<Ipv4Addr>().ok() == Some(address)
                    }),
                    "voter did not regain its configured address"
                );
            }
            Action::Start => {
                ensure!(!state.running, "retained start requires a stopped voter");
                docker(&["start", id]).await?;
                let (started, _) = self.inspect(slot, process).await?;
                require_limits(process, &started)?;
            }
        }
        Ok(())
    }

    async fn inspect(&self, slot: &Slot, process: &Process) -> Result<(State, Attachments)> {
        // Read only the fields needed to authorize commands. Container Config
        // also holds the voter credentials and never enters the test output.
        let result = docker(&["container", "inspect", "--format",
            "[{{json .Id}},{{json .Config.Labels}},{{json .Mounts}},{{json .State}},{{json .NetworkSettings.Networks}}]",
            &process.id]).await?;
        let (id, labels, mounts, state, networks): (
            String,
            Labels,
            Vec<Mount>,
            State,
            Attachments,
        ) = serde_json::from_str(&result).context("decode planned Docker voter")?;
        self.authorize(slot, process, &id, &labels, &mounts)?;
        Ok((state, networks))
    }

    fn authorize(
        &self,
        slot: &Slot,
        process: &Process,
        id: &str,
        labels: &Labels,
        mounts: &[Mount],
    ) -> Result<()> {
        let label = |key| labels.get(key).map(String::as_str);
        ensure!(
            id == process.id
                && label(EXECUTION_LABEL) == Some(self.plan.execution.as_str())
                && label(ROLE_LABEL) == Some("voter")
                && label(SLOT_LABEL) == Some(slot.slot.to_string().as_str())
                && matches!(slot.role.as_str(), "voter" | "standby")
                && label(SLOT_ROLE_LABEL) == Some(slot.role.as_str())
                && mounts.iter().any(|mount| mount.kind == "bind"
                    && mount.writable
                    && mount.source == process.disk
                    && mount.destination == process.disk),
            "Docker slot {} does not match the runner's execution, slot or retained disk",
            slot.slot
        );
        Ok(())
    }

    async fn network_id(&self, name: &str) -> Result<String> {
        let result = docker(&[
            "network",
            "inspect",
            "--format",
            "[{{json .Id}},{{json .Labels}}]",
            name,
        ])
        .await?;
        let (id, labels): (String, Labels) =
            serde_json::from_str(&result).context("decode execution network")?;
        ensure!(
            labels.get(EXECUTION_LABEL) == Some(&self.plan.execution),
            "foreign Docker network"
        );
        Ok(id)
    }
}

async fn docker(args: &[&str]) -> Result<String> {
    let mut command = tokio::process::Command::new("docker");
    // The engine's PIDs must describe this Linux host's /proc.
    command
        .env_remove("DOCKER_CONTEXT")
        .env_remove("DOCKER_HOST")
        .args(["--host", "unix:///var/run/docker.sock"])
        .args(args)
        .kill_on_drop(true);
    let output = tokio::time::timeout(DOCKER_TIMEOUT, command.output())
        .await
        .context("Docker fault operation timed out")??;
    ensure!(
        output.status.success(),
        "docker {} failed: {}",
        args[0],
        String::from_utf8_lossy(&output.stderr).trim()
    );
    Ok(String::from_utf8(output.stdout)?.trim().into())
}

fn require_limits(process: &Process, state: &State) -> Result<()> {
    ensure!(state.running && state.pid != 0, "voter did not start");
    let lines = std::fs::read_to_string(format!("/proc/{}/cgroup", state.pid))?;
    let cgroup = lines
        .lines()
        .find_map(|line| line.strip_prefix("0::"))
        .context("voter has no unified cgroup")?;
    ensure!(
        cgroup == process.cgroup
            && cgroup.starts_with('/')
            && cgroup.contains(&process.id)
            && !cgroup
                .split('/')
                .any(|component| matches!(component, "." | "..")),
        "voter cgroup changed on restart"
    );
    let read = |name: &str| std::fs::read_to_string(format!("/sys/fs/cgroup{cgroup}/{name}"));
    let cpu = read("cpu.max")?;
    let (quota, period) = cpu
        .trim()
        .split_once(' ')
        .context("invalid voter CPU limit")?;
    let (quota, period): (u64, u64) = (quota.parse()?, period.parse()?);
    let milli = quota
        .checked_mul(1000)
        .and_then(|quota| quota.checked_div(period));
    ensure!(
        milli == Some(process.cpu_millis)
            && read("memory.max")?.trim().parse::<u64>()? == process.memory_bytes
            && read("memory.swap.max")?.trim() == "0",
        "voter limits changed on restart"
    );
    Ok(())
}
