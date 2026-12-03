// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Select two physical owners, cut the original child reply, and prove recovery.
#![allow(clippy::disallowed_methods)]

use super::{
    evidence,
    primitive_guest_storage::{observe_rf3, read_reply, Group as ObservedGroup},
};
use anyhow::{ensure, Context as _, Result};
use reqwest::{Client, RequestBuilder, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;

#[derive(Deserialize)]
struct Group {
    member: u64,
    leader: Option<u64>,
    term: u64,
    ready: bool,
    process: [u8; 16],
}

#[derive(Deserialize)]
struct Topology {
    slot: usize,
    probe: Group,
    sql: Group,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub(super) struct Owner {
    pub slot: usize,
    member: u64,
    pub term: u64,
    process: [u8; 16],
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
        Ok(self
            .client
            .get(self.address(slot, "/topology"))
            .bearer_auth(self.token)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }

    pub async fn owners(&self, distinct: bool) -> Result<(Owner, Owner)> {
        Ok(self.settled_topology(distinct).await?.1)
    }

    async fn settled_topology(&self, distinct: bool) -> Result<([Topology; 3], (Owner, Owner))> {
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let topology =
                    tokio::try_join!(self.topology(0), self.topology(1), self.topology(2))?;
                let samples = [topology.0, topology.1, topology.2];
                if let Some(owners) = topology_owners(&samples)? {
                    if !distinct || owners.0.slot != owners.1.slot {
                        return Ok((samples, owners));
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
        let (topology, (source, target)) = self.settled_topology(false).await?;
        if source.slot != target.slot {
            return Ok((source, target));
        }

        let new_slot = (source.slot + 1) % self.slots.len();
        let destination = &topology[new_slot].probe;
        let response = self
            .client
            .post(self.address(source.slot, "/transfer"))
            .bearer_auth(self.token)
            .json(&json!({
                "target_slot": new_slot,
                "target_member": destination.member,
                "term": source.term,
            }))
            .send()
            .await?;
        ensure!(
            response.status() == StatusCode::ACCEPTED,
            "could not separate guest source and target leaders"
        );
        let (next_source, next_target) = self.owners(true).await?;
        ensure!(
            next_source.slot == new_slot
                && next_source.member == destination.member
                && next_source.process == destination.process
                && next_source.term > source.term,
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
            "attempt": attempt,
            "source": source,
            "target": target,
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

fn topology_owners(samples: &[Topology; 3]) -> Result<Option<(Owner, Owner)>> {
    for (slot, sample) in samples.iter().enumerate() {
        ensure!(
            sample.slot == slot
                && sample.probe.process != [0; 16]
                && sample.probe.process == sample.sql.process
                && sample.probe.member != 0
                && sample.sql.member != 0,
            "child fault topology reported an invalid local identity"
        );
        ensure!(
            samples[..slot].iter().all(|previous| {
                previous.probe.process != sample.probe.process
                    && previous.probe.member != sample.probe.member
                    && previous.sql.member != sample.sql.member
            }),
            "child fault topology repeated a process or group member"
        );
    }
    let source = consistent_owner(samples.each_ref().map(|sample| &sample.probe));
    let target = consistent_owner(samples.each_ref().map(|sample| &sample.sql));
    Ok(source.zip(target))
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
            member: owner.member,
            term: owner.term,
            process: owner.process,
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

#[cfg(test)]
mod tests {
    use super::*;

    fn topologies() -> [Topology; 3] {
        std::array::from_fn(|slot| {
            let process = [slot as u8 + 1; 16];
            let source_member = [3, 1, 2][slot];
            let target_member = [2, 3, 1][slot];
            Topology {
                slot,
                probe: Group {
                    member: source_member,
                    leader: Some(2),
                    term: 4,
                    ready: source_member == 2,
                    process,
                },
                sql: Group {
                    member: target_member,
                    leader: Some(2),
                    term: 5,
                    ready: target_member == 2,
                    process,
                },
            }
        })
    }

    #[test]
    fn guest_fault_owners_use_members_per_group() -> Result<()> {
        let (source, target) = topology_owners(&topologies())?.context("missing owners")?;
        assert_eq!(
            source,
            Owner {
                slot: 2,
                member: 2,
                term: 4,
                process: [3; 16],
            }
        );
        assert_eq!(
            target,
            Owner {
                slot: 0,
                member: 2,
                term: 5,
                process: [1; 16],
            }
        );
        Ok(())
    }

    #[test]
    fn guest_fault_owners_refuse_unbound_or_duplicate_identities() {
        let mut samples = topologies();
        samples[0].slot = 1;
        assert!(topology_owners(&samples).is_err());

        let mut samples = topologies();
        samples[1].sql.process = [9; 16];
        assert!(topology_owners(&samples).is_err());

        let mut samples = topologies();
        samples[2].probe.process = samples[1].probe.process;
        samples[2].sql.process = samples[1].sql.process;
        assert!(topology_owners(&samples).is_err());

        let mut samples = topologies();
        samples[1].probe.member = samples[0].probe.member;
        assert!(topology_owners(&samples).is_err());
    }

    #[test]
    fn guest_fault_owners_wait_for_one_agreed_term() -> Result<()> {
        let mut samples = topologies();
        samples[1].probe.term += 1;
        assert!(topology_owners(&samples)?.is_none());
        Ok(())
    }
}
