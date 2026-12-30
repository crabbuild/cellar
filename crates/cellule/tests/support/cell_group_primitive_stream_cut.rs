// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One lost EventStream append reply between two owner voters. The source
//! probe's leader sends the append; the stream group's leader commits it and
//! drops the reply once. Each voter process arms its side once.
#![allow(clippy::disallowed_methods)] // Outer fixture deadlines run outside all voters.

use super::primitive_driver::Deployment;
use anyhow::{ensure, Context as _, Result};
use serde_json::{json, Value};
use sha2::{Digest as _, Sha256};
use std::time::{Duration, Instant};

const APPEND: &str = "__streamAppend";
const SETTLE: Duration = Duration::from_secs(60);

/// The armed owners and plan, and the binding command `client:sequence` they cut.
pub(super) struct Cut {
    source: usize,
    target: usize,
    plan: Value,
    pub subject: String,
}

impl Cut {
    /// Arm the probe and stream leaders for the source's append at binding
    /// `sequence` on lane zero. Both voters must arm the same plan.
    pub async fn arm(deployment: &Deployment, sequence: i64) -> Result<Self> {
        let (source, target) = owners(deployment).await?;
        let mut attempt = [0u8; 16];
        getrandom::fill(&mut attempt)
            .map_err(|error| anyhow::anyhow!("fault attempt identity: {error}"))?;
        let selection =
            json!({"attempt": attempt, "source": source, "target": target, "sequence": sequence});
        let slot = |owner: &Value| {
            owner["slot"]
                .as_u64()
                .and_then(|slot| usize::try_from(slot).ok())
                .context("cut owner slot")
        };
        let (source, target) = (slot(&source)?, slot(&target)?);
        let mut armed = Vec::new();
        for slot in [source, target] {
            let url = format!("{}/event-append-fault", deployment.slots[slot].command);
            let (status, reply) = deployment.post(&url, &selection).await?;
            ensure!(
                status == 200 && reply["slot"] == slot,
                "slot {slot} did not arm the stream append cut: {status} {reply}"
            );
            armed.push(reply);
        }
        ensure!(
            ["attempt", "plan_sha256", "client", "sequence"]
                .iter()
                .all(|field| armed[0][*field] == armed[1][*field])
                && armed[0]["sequence"] == sequence,
            "the owners armed different stream append cuts: {armed:?}"
        );
        let client = armed[0]["client"].as_str().context("armed client")?;
        Ok(Self {
            source,
            target,
            subject: format!("{client}:{sequence}"),
            plan: armed[0]["plan_sha256"].clone(),
        })
    }

    /// Wait until the stream leader committed the append and dropped its reply.
    pub async fn dropped(&self, deployment: &Deployment) -> Result<()> {
        let deadline = Instant::now() + SETTLE;
        while !witness(deployment, self.target).await?["dropped"].is_string() {
            ensure!(
                Instant::now() < deadline,
                "the stream leader never dropped the armed append reply {}",
                self.subject
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        Ok(())
    }

    /// The stream leader committed the append once and the source reconciled
    /// that reply through the retained receipt for the same request. Each
    /// side learned the digest of one `__streamAppend` and refused no other.
    pub async fn reconciled(&self, deployment: &Deployment) -> Result<()> {
        let destination = witness(deployment, self.target).await?;
        let origin = witness(deployment, self.source).await?;
        // An S3 drop is archived at the stream leader, and only the source
        // receives the S3 receipt token.
        let s3 = deployment.configuration.minimum == "s3";
        let method = hex::encode(Sha256::digest(APPEND));
        ensure!(
            destination["dropped"].is_string()
                && destination["matching_committed_replies"] == 1
                && destination["matching_positive_receipts"] == 0
                && destination["reconciled"].is_null()
                && destination["archive_at_drop"].is_null() != s3
                && destination["received_receipt_token_sha256"].is_null()
                && origin["dropped"].is_null()
                && origin["matching_committed_replies"] == 0
                && origin["reconciled"] == destination["dropped"]
                && origin["matching_positive_receipts"].as_u64() >= Some(1)
                && origin["archive_at_drop"].is_null()
                && origin["received_receipt_token_sha256"].is_null() != s3
                && destination["request_sha256"].is_string()
                && origin["request_sha256"] == destination["request_sha256"]
                && [&destination, &origin].iter().all(|witness| {
                    witness["plan_sha256"] == self.plan
                        && witness["method_sha256"] == method
                        && witness["mismatched_requests"] == 0
                }),
            "the source did not reconcile the lost append through its original receipt: \
             destination {destination}, origin {origin}"
        );
        eprintln!(
            "stream append reply proof source_slot={} target_slot={} command={} plan_sha256={} request_sha256={} result_sha256={}",
            self.source,
            self.target,
            self.subject,
            destination["plan_sha256"],
            destination["request_sha256"],
            destination["dropped"],
        );
        Ok(())
    }
}

/// The probe and stream leaders on distinct voters, as the slot, member, term
/// and process the fault route checks. The probe group hands off when one
/// voter leads both.
async fn owners(deployment: &Deployment) -> Result<(Value, Value)> {
    let deadline = Instant::now() + SETTLE;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        ensure!(
            !remaining.is_zero(),
            "the probe and stream groups never led from distinct voters"
        );
        let occupancy = deployment.configuration.occupancy;
        let groups = deployment
            .groups(&["probe", "events", "catalog"], occupancy, remaining)
            .await?;
        let group = |namespace: &str| {
            groups
                .iter()
                .find(|group| group.namespace == namespace)
                .with_context(|| format!("unobserved {namespace} group"))
        };
        let (probe, stream) = (group("probe")?, group("events")?);
        if probe.leader_slot == stream.leader_slot {
            let target = (stream.leader_slot + 1) % 3;
            deployment.handoff(probe, target, remaining).await?;
            tokio::time::sleep(Duration::from_millis(200)).await;
            continue;
        }
        let mut owners = Vec::new();
        for group in [probe, stream] {
            let slot = group.leader_slot;
            let (status, observed) = deployment.get(&deployment.slots[slot].observation).await?;
            ensure!(
                status == 200 && observed["slot"] == slot,
                "slot {slot} observation: {status} {observed}"
            );
            let process = hex::decode(observed["process"].as_str().context("voter process")?)?;
            owners.push(json!({
                "slot": slot,
                "member": group.members.get(&slot).context("leader member")?,
                "term": group.term,
                "process": process,
            }));
        }
        let [source, target] =
            <[Value; 2]>::try_from(owners).map_err(|_| anyhow::anyhow!("two cut owners"))?;
        return Ok((source, target));
    }
}

/// One owner's witness of the armed cut.
async fn witness(deployment: &Deployment, slot: usize) -> Result<Value> {
    let url = format!("{}/event-append-fault", deployment.slots[slot].command);
    let (status, witness) = deployment.get(&url).await?;
    ensure!(
        status == 200,
        "slot {slot} event append witness: {status} {witness}"
    );
    Ok(witness)
}
