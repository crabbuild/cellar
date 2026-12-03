// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Select two physical owners, cut the original SQL child, and prove recovery.
#![allow(clippy::disallowed_methods)]

use super::{evidence, primitive_guest_storage::read_reply};
use anyhow::{ensure, Context as _, Result};
use reqwest::{Client, StatusCode};
use serde::Deserialize;
use serde_json::{json, Value};
use std::time::Duration;

#[derive(Deserialize)]
struct Group {
    member: u64,
    leader: Option<u64>,
    term: u64,
    ready: bool,
}

#[derive(Deserialize)]
struct Topology {
    probe: Group,
    sql: Group,
}

struct Owner {
    slot: usize,
    term: u64,
}

#[derive(Deserialize, PartialEq, Eq)]
struct Arm {
    slot: usize,
    attempt: [u8; 16],
    plan_sha256: String,
    client: String,
    sequence: u64,
}

#[derive(Deserialize)]
struct Witness {
    #[serde(flatten)]
    arm: Arm,
    dropped: Option<String>,
    reconciled: Option<String>,
    matching_committed_replies: u64,
    matching_positive_receipts: u64,
}

pub(super) struct ReplyCut {
    pub observer: usize,
    pub proof: evidence::GuestSqlChildEvidence,
}

struct Probe<'a> {
    client: &'a Client,
    slots: &'a [evidence::Slot],
    token: &'a str,
}

impl Probe<'_> {
    fn address(&self, slot: usize, path: &str) -> String {
        format!("{}/sql-fault{path}", self.slots[slot].endpoints.observation)
    }

    async fn topology(&self, slot: usize) -> Result<Topology> {
        let topology: Topology = self
            .client
            .get(self.address(slot, "/topology"))
            .bearer_auth(self.token)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        ensure!(
            topology.probe.member == self.slots[slot].slot + 1
                && topology.sql.member == topology.probe.member,
            "SQL fault topology reported an unexpected member"
        );
        Ok(topology)
    }

    async fn owners(&self, distinct: bool) -> Result<(Owner, Owner)> {
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let topology =
                    tokio::try_join!(self.topology(0), self.topology(1), self.topology(2))?;
                let samples = [topology.0, topology.1, topology.2];
                let source = consistent_owner(samples.each_ref().map(|sample| &sample.probe));
                let target = consistent_owner(samples.each_ref().map(|sample| &sample.sql));
                if let (Some(source), Some(target)) = (source, target) {
                    if !distinct || source.slot != target.slot {
                        return Ok((source, target));
                    }
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .context("SQL child fault could not establish group ownership")?
    }

    async fn arm(&self, slot: usize, selection: &Value) -> Result<Arm> {
        Ok(self
            .client
            .post(self.address(slot, ""))
            .bearer_auth(self.token)
            .json(selection)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }

    async fn witness(&self, slot: usize) -> Result<Witness> {
        Ok(self
            .client
            .get(self.address(slot, ""))
            .bearer_auth(self.token)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }
}

fn consistent_owner(groups: [&Group; 3]) -> Option<Owner> {
    let (slot, owner) = groups
        .iter()
        .enumerate()
        .find(|(_, group)| group.ready && group.leader == Some(group.member) && group.term != 0)?;
    groups
        .iter()
        .all(|group| group.term == owner.term && group.leader == owner.leader)
        .then_some(Owner {
            slot,
            term: owner.term,
        })
}

pub(super) async fn recover(
    client: &Client,
    slots: &[evidence::Slot],
    token: &str,
    expected: &Value,
) -> Result<ReplyCut> {
    let probe = Probe {
        client,
        slots,
        token,
    };
    // The calling fixture has already proved the source absent and target
    // enrolled. This read establishes the source history without a SQL child.
    read_reply(
        client
            .get(format!("{}/cells/one", slots[0].endpoints.public))
            .send()
            .await?,
        StatusCode::OK,
        &json!({"count":0,"writes":0}),
    )
    .await?;

    let (mut source, mut target) = probe.owners(false).await?;
    if source.slot == target.slot {
        let new_slot = (source.slot + 1) % slots.len();
        let response = client
            .post(probe.address(source.slot, "/transfer"))
            .bearer_auth(token)
            .json(&json!({"target_slot":new_slot,"term":source.term}))
            .send()
            .await?;
        ensure!(
            response.status() == StatusCode::ACCEPTED,
            "could not separate SQL and guest leaders"
        );
        let previous = source;
        (source, target) = probe.owners(true).await?;
        ensure!(
            source.slot == new_slot && source.term > previous.term,
            "source transfer did not take effect"
        );
    }

    let attempt: [u8; 16] = rand::random();
    let selection = json!({
        "attempt":attempt, "source_slot":source.slot, "target_slot":target.slot,
        "source_term":source.term, "target_term":target.term,
    });
    let (source_arm, target_arm) = tokio::try_join!(
        probe.arm(source.slot, &selection),
        probe.arm(target.slot, &selection)
    )?;
    ensure!(
        source_arm.slot == source.slot
            && target_arm.slot == target.slot
            && source_arm.attempt == attempt
            && target_arm.attempt == attempt
            && evidence::is_sha256(&source_arm.plan_sha256)
            && source_arm.plan_sha256 == target_arm.plan_sha256
            && source_arm.client == target_arm.client
            && source_arm.sequence == 1
            && source_arm.sequence == target_arm.sequence,
        "SQL fault voters did not arm the same child request"
    );

    read_reply(
        client
            .post(format!(
                "{}/sql-retry/write",
                slots[source.slot].endpoints.public
            ))
            .json(&json!({"id":"original","delta":2}))
            .send()
            .await?,
        StatusCode::OK,
        expected,
    )
    .await?;
    let (origin, destination) =
        tokio::try_join!(probe.witness(source.slot), probe.witness(target.slot))?;
    let result_sha256 = destination
        .dropped
        .as_ref()
        .context("target never discarded the committed SQL reply")?;
    ensure!(
        origin.arm == source_arm
            && destination.arm == target_arm
            && destination.matching_committed_replies == 1
            && destination.matching_positive_receipts == 0
            && origin.matching_positive_receipts >= 1
            && origin.matching_committed_replies == 0
            && origin.dropped.is_none()
            && destination.reconciled.is_none()
            && evidence::is_sha256(result_sha256)
            && origin.reconciled.as_ref() == Some(result_sha256),
        "the original SQL request did not recover the dropped result through a positive receipt"
    );
    eprintln!("guest SQL child reply proof source_slot={} source_term={} target_slot={} target_term={} plan_sha256={} result_sha256={}",
              source.slot, source.term, target.slot, target.term, source_arm.plan_sha256, result_sha256);
    Ok(ReplyCut {
        observer: 3 - source.slot - target.slot,
        proof: evidence::GuestSqlChildEvidence {
            client: source_arm.client,
            sequence: source_arm.sequence,
            source: slots[source.slot].process.clone(),
            target: slots[target.slot].process.clone(),
            plan_sha256: source_arm.plan_sha256,
            result_sha256: result_sha256.clone(),
        },
    })
}
