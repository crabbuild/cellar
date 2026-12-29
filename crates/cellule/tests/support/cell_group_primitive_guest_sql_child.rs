// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Select two physical owners, cut the original child reply, and prove recovery.
#![allow(clippy::disallowed_methods)]

use super::{
    evidence::{self, GuestChildArchiveWitness, GuestChildRestore, GuestChildS3Evidence},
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
    archive_at_drop: Option<GuestChildArchiveWitness>,
    #[serde(default)]
    receipt_archive_writes: Vec<GuestChildArchiveWitness>,
    received_receipt_token_sha256: Option<String>,
}

impl Witness {
    fn has_archive(&self) -> bool {
        self.archive_at_drop.is_some()
            || !self.receipt_archive_writes.is_empty()
            || self.received_receipt_token_sha256.is_some()
    }
}

pub(super) struct RecoveryTarget<'a> {
    pub group: &'a ObservedGroup,
    pub cell_incarnation: &'a str,
}

pub(super) struct ReplyCut {
    pub observer: usize,
    pub proof: evidence::GuestBindingChildEvidence,
}

pub(super) struct Probe<'a> {
    client: &'a Client,
    slots: &'a [evidence::Slot],
    token: &'a str,
    configuration: &'a evidence::Configuration,
}

impl<'a> Probe<'a> {
    pub fn new(
        client: &'a Client,
        slots: &'a [evidence::Slot],
        token: &'a str,
        configuration: &'a evidence::Configuration,
    ) -> Self {
        Self {
            client,
            slots,
            token,
            configuration,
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

    async fn matching_receipt_witness(
        &self,
        slot: usize,
        probe: Option<&str>,
        destination: &Witness,
        received_token: &[u8; 32],
    ) -> Result<GuestChildArchiveWitness> {
        let matching = |witness: &Witness| {
            witness
                .receipt_archive_writes
                .iter()
                .find(|archive| &archive.token_sha256 == received_token)
                .copied()
        };
        if let Some(receipt) = matching(destination) {
            return Ok(receipt);
        }
        // The receiver can process the last bytes before the writer records
        // that its flush completed. Wait for that exact acknowledgement.
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let latest = self.witness(slot, probe).await?;
                ensure!(
                    latest.arm == destination.arm
                        && latest.dropped == destination.dropped
                        && latest.archive_at_drop == destination.archive_at_drop
                        && latest.matching_committed_replies == 1
                        && latest.matching_positive_receipts == 0
                        && latest.received_receipt_token_sha256.is_none(),
                    "the target reply witness changed before the receipt flush"
                );
                if let Some(receipt) = matching(&latest) {
                    return Ok(receipt);
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .context("the target did not record the receipt the origin authenticated")?
    }

    async fn restore(
        &self,
        slot: usize,
        probe: Option<&str>,
        dropped: &GuestChildArchiveWitness,
    ) -> Result<GuestChildRestore> {
        let mut request = json!({"dropped": dropped});
        if let Some(probe) = probe {
            request["probe"] = json!(probe);
        }
        Ok(self
            .client
            .post(self.address(slot, "/archive"))
            .bearer_auth(self.token)
            .json(&request)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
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
        recovery_target: RecoveryTarget<'_>,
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
        let s3 = match self.configuration.minimum.as_str() {
            "quorum" => {
                ensure!(
                    !origin.has_archive() && !destination.has_archive(),
                    "Quorum child returned an unexpected S3 reply witness"
                );
                None
            }
            "s3" => {
                ensure!(
                    origin.archive_at_drop.is_none()
                        && origin.receipt_archive_writes.is_empty()
                        && destination.received_receipt_token_sha256.is_none(),
                    "S3 reply witnesses came from the wrong participants"
                );
                let dropped = destination
                    .archive_at_drop
                    .context("the S3 reply was dropped without held archive evidence")?;
                let encoded = origin
                    .received_receipt_token_sha256
                    .as_deref()
                    .filter(|token| evidence::is_sha256(token))
                    .context("the source did not authenticate the S3 receipt token")?;
                let received_token: [u8; 32] = hex::decode(encoded)?
                    .try_into()
                    .map_err(|_| anyhow::anyhow!("invalid S3 receipt token length"))?;
                let receipt = self
                    .matching_receipt_witness(target.slot, probe, &destination, &received_token)
                    .await?;
                require_s3_replies(&dropped, &receipt, target.term, result_sha256)?;
                let restored = self.restore(observer, probe, &dropped).await?;
                require_s3_restore(
                    &dropped,
                    &restored,
                    &source_arm,
                    &recovery_target,
                    observer,
                    &self.configuration.image,
                )?;
                Some(Box::new(GuestChildS3Evidence {
                    observer: self.slots[observer].process.clone(),
                    origin_token_sha256: received_token,
                    drop: dropped,
                    receipt,
                    restored,
                }))
            }
            _ => anyhow::bail!("unsupported guest binding retry durability"),
        };
        Ok(ReplyCut {
            observer,
            proof: evidence::GuestBindingChildEvidence {
                client: source_arm.client,
                sequence,
                source: self.slots[source.slot].process.clone(),
                target: self.slots[target.slot].process.clone(),
                plan_sha256: source_arm.plan_sha256,
                result_sha256: result_sha256.clone(),
                s3,
            },
        })
    }
}

fn require_s3_replies(
    dropped: &GuestChildArchiveWitness,
    receipt: &GuestChildArchiveWitness,
    target_term: u64,
    result_sha256: &str,
) -> Result<()> {
    for witness in [dropped, receipt] {
        ensure!(
            witness.covered_index > 0
                && witness.covered_term >= target_term
                && witness.cell_sequence > 0
                && witness.cell_proposal != [0; 16]
                && witness.archive_index >= witness.covered_index
                && witness.archive_term >= witness.covered_term
                && (witness.archive_index != witness.covered_index
                    || witness.archive_term == witness.covered_term)
                && witness.membership_revision > 0
                && witness.manifest_sha256 != [0; 32]
                && witness.request_sha256 != [0; 32]
                && witness.target_history_sha256 != [0; 32]
                && witness.token_sha256 != [0; 32]
                && hex::encode(witness.result_sha256) == result_sha256,
            "the S3 archive does not cover the exact child reply"
        );
    }
    ensure!(
        dropped.covered_term == target_term
            && receipt.request_sha256 == dropped.request_sha256
            && receipt.target_history_sha256 == dropped.target_history_sha256
            && receipt.archive_index >= dropped.archive_index
            && receipt.archive_term >= dropped.archive_term
            && receipt.membership_revision >= dropped.membership_revision
            && (receipt.archive_index != dropped.archive_index
                || (receipt.archive_term == dropped.archive_term
                    && receipt.membership_revision == dropped.membership_revision
                    && receipt.manifest_sha256 == dropped.manifest_sha256))
            && receipt.covered_index >= dropped.covered_index
            && receipt.covered_term >= dropped.covered_term
            && receipt.cell_sequence >= dropped.cell_sequence
            && (receipt.cell_sequence != dropped.cell_sequence
                || (receipt.covered_index == dropped.covered_index
                    && receipt.covered_term == dropped.covered_term
                    && receipt.cell_proposal == dropped.cell_proposal)),
        "the S3 receipt reply did not cover the dropped child decision"
    );
    Ok(())
}

fn require_s3_restore(
    dropped: &GuestChildArchiveWitness,
    restored: &GuestChildRestore,
    arm: &Arm,
    target: &RecoveryTarget<'_>,
    observer: usize,
    image: &str,
) -> Result<()> {
    ensure!(
        restored.slot == observer
            && restored.history == target.group.history
            && restored.history.starts_with("sql/")
            && !restored.cell.is_empty()
            && restored.cell_incarnation == target.cell_incarnation
            && restored.image == image
            && restored.cells == target.group.cells
            && restored.client == arm.client
            && restored.sequence == arm.sequence
            && restored.result_sha256 == hex::encode(dropped.result_sha256)
            && restored.request_sha256 == dropped.request_sha256
            && restored.target_history_sha256 == dropped.target_history_sha256
            && restored.index >= dropped.archive_index
            && restored.term >= dropped.archive_term
            && restored.membership_revision >= dropped.membership_revision
            && restored.manifest_sha256 != [0; 32]
            && (restored.index != dropped.archive_index
                || (restored.term == dropped.archive_term
                    && restored.membership_revision == dropped.membership_revision
                    && restored.manifest_sha256 == dropped.manifest_sha256))
            && restored.cell_sequence >= dropped.cell_sequence
            && restored.cell_proposal != [0; 16]
            && (restored.cell_sequence != dropped.cell_sequence
                || restored.cell_proposal == dropped.cell_proposal),
        "the independent archive restore did not prove the original S3 child"
    );
    Ok(())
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
    target_incarnation: &str,
) -> Result<(ReplyCut, Vec<ObservedGroup>)> {
    let probe = Probe::new(client, slots, token, config);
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
    let groups = observe_rf3(client, slots, token, config, &["sql"]).await?;
    let request = client
        .post(format!(
            "{}/sql-retry/write",
            slots[owners.0.slot].endpoints.public
        ))
        .json(&json!({"id":"original","delta":2}));
    let cut = probe
        .recover(
            &owners,
            None,
            1,
            request,
            expected,
            RecoveryTarget {
                group: &groups[1],
                cell_incarnation: target_incarnation,
            },
        )
        .await?;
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
