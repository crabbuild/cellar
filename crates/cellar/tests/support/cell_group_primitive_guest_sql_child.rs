// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Select two physical owners, cut the original child reply, and prove recovery.
#![allow(clippy::disallowed_methods)]

use super::{
    evidence,
    primitive_guest_storage::{observe_rf3, read_reply, Group as ObservedGroup},
};
use anyhow::{ensure, Context as _, Result};
use reqwest::{Client, RequestBuilder, StatusCode};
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

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Owner {
    pub slot: usize,
    pub term: u64,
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
    pub proof: evidence::GuestBindingChildEvidence,
}

pub(super) struct Probe<'a> {
    client: &'a Client,
    slots: &'a [evidence::Slot],
    token: &'a str,
}

impl<'a> Probe<'a> {
    pub fn new(client: &'a Client, slots: &'a [evidence::Slot], token: &'a str) -> Self {
        Self {
            client,
            slots,
            token,
        }
    }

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
            "child fault topology reported an unexpected member"
        );
        Ok(topology)
    }

    pub async fn owners(&self, distinct: bool) -> Result<(Owner, Owner)> {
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
        .context("child fault could not establish group ownership")?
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

    async fn witness(&self, slot: usize, probe: Option<&str>) -> Result<Witness> {
        let mut request = self
            .client
            .get(self.address(slot, ""))
            .bearer_auth(self.token);
        if let Some(probe) = probe {
            request = request.query(&[("probe", probe)]);
        }
        Ok(request.send().await?.error_for_status()?.json().await?)
    }

    pub async fn separate_owners(&self) -> Result<(Owner, Owner)> {
        let (source, target) = self.owners(false).await?;
        if source.slot != target.slot {
            return Ok((source, target));
        }

        let new_slot = (source.slot + 1) % self.slots.len();
        let response = self
            .client
            .post(self.address(source.slot, "/transfer"))
            .bearer_auth(self.token)
            .json(&json!({"target_slot":new_slot,"term":source.term}))
            .send()
            .await?;
        ensure!(
            response.status() == StatusCode::ACCEPTED,
            "could not separate guest source and target leaders"
        );
        let (next_source, next_target) = self.owners(true).await?;
        ensure!(
            next_source.slot == new_slot && next_source.term > source.term,
            "source transfer did not take effect"
        );
        Ok((next_source, next_target))
    }

    pub async fn recover(
        &self,
        owners: &(Owner, Owner),
        probe: Option<&str>,
        sequence: u64,
        request: RequestBuilder,
        expected: &Value,
    ) -> Result<ReplyCut> {
        let (source, target) = owners;
        ensure!(source.slot != target.slot, "the child cut needs two owners");
        let attempt: [u8; 16] = rand::random();
        let mut selection = json!({
            "attempt":attempt, "source_slot":source.slot, "target_slot":target.slot,
            "source_term":source.term, "target_term":target.term,
        });
        if let Some(probe) = probe {
            selection["probe"] = json!(probe);
        }
        let (source_arm, target_arm) = tokio::try_join!(
            self.arm(source.slot, &selection),
            self.arm(target.slot, &selection)
        )?;
        ensure!(
            source_arm.slot == source.slot
                && target_arm.slot == target.slot
                && source_arm.attempt == attempt
                && target_arm.attempt == attempt
                && evidence::is_sha256(&source_arm.plan_sha256)
                && source_arm.plan_sha256 == target_arm.plan_sha256
                && source_arm.client == target_arm.client
                && source_arm.sequence == sequence
                && source_arm.sequence == target_arm.sequence,
            "guest fault voters did not arm the same child request"
        );

        read_reply(request.send().await?, StatusCode::OK, expected).await?;
        let (origin, destination) = tokio::try_join!(
            self.witness(source.slot, probe),
            self.witness(target.slot, probe)
        )?;
        let result_sha256 = destination
            .dropped
            .as_ref()
            .context("target never discarded the committed child reply")?;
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
            "the original child did not recover the dropped result through a positive receipt"
        );
        let observer = (0..self.slots.len())
            .find(|slot| *slot != source.slot && *slot != target.slot)
            .context("child cut has no independent observer")?;
        Ok(ReplyCut {
            observer,
            proof: evidence::GuestBindingChildEvidence {
                client: source_arm.client,
                sequence,
                source: self.slots[source.slot].process.clone(),
                target: self.slots[target.slot].process.clone(),
                plan_sha256: source_arm.plan_sha256,
                result_sha256: result_sha256.clone(),
            },
        })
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
    config: &evidence::Configuration,
) -> Result<(ReplyCut, Vec<ObservedGroup>)> {
    let probe = Probe::new(client, slots, token);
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
    let owners = probe.separate_owners().await?;
    let groups = observe_rf3(client, slots, token, config).await?;
    let request = client
        .post(format!(
            "{}/sql-retry/write",
            slots[owners.0.slot].endpoints.public
        ))
        .json(&json!({"id":"original","delta":2}));
    let cut = probe.recover(&owners, None, 1, request, expected).await?;
    eprintln!("guest SQL child reply proof source_slot={} source_term={} target_slot={} target_term={} plan_sha256={} result_sha256={}",
              owners.0.slot, owners.0.term, owners.1.slot, owners.1.term, cut.proof.plan_sha256, cut.proof.result_sha256);
    Ok((cut, groups))
}
