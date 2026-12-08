// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Boot qualification and exact managed movement from the primitive runner.
#![allow(clippy::disallowed_methods)] // This driver owns Docker and the report filesystem.

use super::{
    evidence,
    primitive_docker_lab::Lab,
    primitive_driver::{Deployment, ObservedGroup, Slot},
};
use anyhow::{ensure, Context as _, Result};
use cellar::raft_hosting::{
    FleetCapacityAttestation, FleetResourceAttestation, FleetResourceBounds,
};
use cellar::sdk::fleet_operations::{RaftFleetNodeCapacity, RaftFleetStatus};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    path::PathBuf,
    time::{Duration, Instant},
};

const API_TIMEOUT: Duration = Duration::from_secs(35);
const BOOT_TIMEOUT: Duration = Duration::from_secs(120);
const MOVEMENT_TIMEOUT: Duration = Duration::from_secs(180);

pub(super) async fn replace(
    deployment: &Deployment,
    lab: &Lab<'_>,
    killed: usize,
    outgoing: usize,
    survivors: &[ObservedGroup],
) -> Result<()> {
    let admin = deployment
        .admin
        .as_deref()
        .context("managed replacement needs the operator listener")?;
    let standby = deployment
        .standby
        .as_ref()
        .context("managed replacement needs a plan standby")?;
    let operator = Operator { admin, deployment };
    lab.act(standby.index, super::primitive_docker_lab::Action::Start)
        .await?;
    let capacity = operator
        .qualify(lab, standby, Instant::now() + BOOT_TIMEOUT)
        .await?;

    // Each namespace has its own reservation and can admit only one repair
    // at a time. Measure the next resource claim after the previous one settles.
    for (occupied, group) in survivors.iter().enumerate() {
        let usage = operator
            .measure(lab, standby, &format!("replacement-{occupied}"))
            .await?;
        let attestation = FleetResourceAttestation {
            boot: capacity.boot.clone(),
            profile_revision: capacity.profile_revision,
            used: FleetResourceBounds {
                engine_slots: u32::try_from(occupied)?,
                durable_bytes: usage.sample.used_durable_bytes,
                memory_bytes: usage.sample.used_memory_bytes,
            },
            evidence_digest: usage.digest,
            evidence_reference: usage.reference,
        };
        operator
            .move_group(
                group,
                outgoing,
                attestation,
                &capacity,
                (occupied == 0).then_some((lab, killed)),
            )
            .await?;
    }
    let active: Vec<_> = deployment
        .slots
        .iter()
        .filter(|slot| slot.index != outgoing && slot.index < 3)
        .chain(std::iter::once(standby))
        .collect();
    let repaired = deployment.caught_up_on(&active).await?;
    let member = standby.index as u64 + 1;
    ensure!(
        survivors.iter().zip(&repaired).all(|(before, after)| {
            before.history == after.history
                && after.membership_revision > before.membership_revision
                && after.members.get(&standby.index) == Some(&member)
                && !after.members.values().any(|id| *id == outgoing as u64 + 1)
        }),
        "replacement did not install the standby in the original groups: {repaired:?}"
    );
    Ok(())
}

struct Operator<'a> {
    admin: &'a str,
    deployment: &'a Deployment,
}

struct Usage {
    sample: super::primitive_docker_lab::CapacityEvidence,
    digest: [u8; 32],
    reference: String,
}

fn identity() -> Result<[u8; 16]> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes)
        .map_err(|error| anyhow::anyhow!("fleet request identity: {error}"))?;
    Ok(bytes)
}

impl Operator<'_> {
    async fn status(&self) -> Result<RaftFleetStatus> {
        let response = self
            .deployment
            .client
            .get(format!("{}/fleets/primitive/raft/status", self.admin))
            .bearer_auth(&self.deployment.token)
            .timeout(API_TIMEOUT)
            .send()
            .await?;
        Ok(response.error_for_status()?.json().await?)
    }

    async fn measure(&self, lab: &Lab<'_>, standby: &Slot, name: &str) -> Result<Usage> {
        let sample = lab.measure_capacity(standby.index).await?;
        let data = serde_json::to_vec(&sample)?;
        let report =
            std::env::var_os(evidence::REPORT_ENV).context("replacement report directory")?;
        let file = format!("slot-{}-{name}.json", standby.index);
        let root = PathBuf::from(report)
            .join("executions")
            .join(&self.deployment.execution);
        std::fs::write(root.join(&file), &data)?;
        let digest = Sha256::digest(&data).into();
        let reference = format!("docker:{}/{file}", standby.process);
        Ok(Usage {
            sample,
            digest,
            reference,
        })
    }

    async fn qualify(
        &self,
        lab: &Lab<'_>,
        standby: &Slot,
        deadline: Instant,
    ) -> Result<FleetCapacityAttestation> {
        let usage = self.measure(lab, standby, "qualification").await?;
        let endpoint = format!("{}/capacity", standby.command);
        let attestation: FleetCapacityAttestation = loop {
            let status = self.status().await?;
            let input = json!({
                "revision": status.observed_revision,
                "cpu_millis": usage.sample.cpu_millis,
                "memory_bytes": usage.sample.memory_bytes,
                "memory_swap_disabled": usage.sample.memory_swap_disabled,
                "used_memory_bytes": usage.sample.used_memory_bytes,
                "used_durable_bytes": usage.sample.used_durable_bytes,
                "evidence_sha256": hex::encode(usage.digest),
                "evidence_reference": usage.reference,
            });
            match self.post_once(&endpoint, &input, deadline).await {
                Ok((200, value)) => break serde_json::from_value(value)?,
                Ok((503, _)) | Err(_) if Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
                Ok((status, value)) => {
                    anyhow::bail!("standby boot qualification returned {status}: {value}")
                }
                Err(error) => return Err(error).context("observe the standby boot"),
            }
        };
        let node = hex::encode(attestation.boot.node);
        for action in ["qualify", "activate"] {
            let status = self.status().await?;
            let input = serde_json::to_value(RaftFleetNodeCapacity {
                catalog_id: status.catalog_id,
                request_id: hex::encode(identity()?),
                expected_revision: status.observed_revision,
                attestation: attestation.clone(),
            })?;
            self.post(
                &format!("{}/fleets/primitive/raft/nodes/{node}/{action}", self.admin),
                &input,
                deadline,
            )
            .await
            .with_context(|| format!("{action} the measured standby"))?;
        }
        Ok(attestation)
    }

    async fn move_group(
        &self,
        group: &ObservedGroup,
        outgoing: usize,
        attestation: FleetResourceAttestation,
        capacity: &FleetCapacityAttestation,
        mut retained_restart: Option<(&Lab<'_>, usize)>,
    ) -> Result<()> {
        let reservation = identity()?;
        let id = hex::encode(reservation);
        let status = self.status().await?;
        let deadline = Instant::now() + MOVEMENT_TIMEOUT;
        // The fixture's declared capacity covers two histories. Each seed has
        // one engine slot and half the target boot's declared byte envelopes.
        ensure!(
            capacity.engine_slots == 2,
            "the replacement fixture expects two engine slots"
        );
        let peak = FleetResourceBounds {
            engine_slots: 1,
            durable_bytes: capacity.durable_bytes / 2,
            memory_bytes: capacity.memory_bytes / 2,
        };
        let request = json!({
            "reservation": reservation,
            "operation": identity()?,
            "source_slot": group.leader_slot,
            "obsolete": outgoing as u64 + 1,
            "expected_membership_revision": group.membership_revision,
            "expected_fleet_revision": status.observed_revision,
            "attestation": attestation,
            "peak": peak,
        });
        let reserve = format!(
            "{}/primitive/replacement/{}/reserve",
            self.admin, group.namespace
        );
        let admitted = self.post(&reserve, &request, deadline).await?;
        ensure!(
            admitted["reservation"] == id,
            "unexpected replacement reservation: {admitted}"
        );

        let reconcile = format!("{}/primitive/replacement/reconcile", self.admin);
        let request = json!({"reservation": reservation, "attestation": attestation});
        let membership = format!(
            "{}/primitive/replacement/{}/membership",
            self.admin, group.namespace
        );
        let stand_in = self
            .deployment
            .standby
            .as_ref()
            .context("replacement standby")?
            .index as u64
            + 1;
        loop {
            if let Some((lab, old_leader)) = retained_restart {
                // Terminal fleet settlement must observe every former seed
                // owner. Restore the killed voter only after the first group
                // has verified the new roster, and before asking for settlement.
                let response = self
                    .deployment
                    .client
                    .get(&membership)
                    .bearer_auth(&self.deployment.token)
                    .timeout(
                        deadline
                            .saturating_duration_since(Instant::now())
                            .min(API_TIMEOUT),
                    )
                    .send()
                    .await?;
                if response.status().is_success() {
                    let roster: Value = response.json().await?;
                    let voters = roster["voters"]
                        .as_array()
                        .context("replacement voter roster")?;
                    let stable = roster["outgoing_voters"]
                        .as_array()
                        .is_some_and(Vec::is_empty);
                    if stable
                        && voters.len() == 3
                        && voters.contains(&json!(stand_in))
                        && !voters.contains(&json!(outgoing as u64 + 1))
                        && roster["membership_revision"]
                            .as_u64()
                            .is_some_and(|n| n > group.membership_revision)
                    {
                        lab.act(old_leader, super::primitive_docker_lab::Action::Start)
                            .await?;
                        let retained = self
                            .deployment
                            .slots
                            .get(old_leader)
                            .context("retained initial voter slot")?;
                        self.qualify(lab, retained, deadline.min(Instant::now() + BOOT_TIMEOUT))
                            .await?;
                        retained_restart = None;
                    }
                } else {
                    ensure!(
                        response.status() == 503,
                        "replacement membership returned {}",
                        response.status()
                    );
                }
            }
            let reply = match self.post_once(&reconcile, &request, deadline).await {
                Ok((200, reply)) => reply,
                Ok((409 | 503, _)) | Err(_) if Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    continue;
                }
                Ok((status, reply)) => anyhow::bail!("replacement progress HTTP {status}: {reply}"),
                Err(error) => return Err(error),
            };
            ensure!(
                reply["reservation"] == id,
                "unexpected replacement progress: {reply}"
            );
            if reply["settled"] == true {
                ensure!(
                    reply["phase"] == "Complete",
                    "replacement settled without membership: {reply}"
                );
                ensure!(
                    retained_restart.is_none(),
                    "settlement omitted the retained voter restart"
                );
                return Ok(());
            }
            ensure!(Instant::now() < deadline, "replacement deadline: {reply}");
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    async fn post_once(&self, url: &str, body: &Value, deadline: Instant) -> Result<(u16, Value)> {
        let remaining = deadline.saturating_duration_since(Instant::now());
        ensure!(!remaining.is_zero(), "operator deadline at {url}");
        let response = self
            .deployment
            .client
            .post(url)
            .bearer_auth(&self.deployment.token)
            .timeout(remaining.min(API_TIMEOUT))
            .json(body)
            .send()
            .await?;
        let status = response.status().as_u16();
        Ok((status, response.json().await?))
    }

    async fn post(&self, url: &str, body: &Value, deadline: Instant) -> Result<Value> {
        loop {
            match self.post_once(url, body, deadline).await {
                Ok((200..=299, reply)) => return Ok(reply),
                Ok((503, _)) | Err(_) if Instant::now() < deadline => (),
                Ok((status, reply)) => anyhow::bail!("{url}: HTTP {status}: {reply}"),
                Err(error) => return Err(error),
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
}
