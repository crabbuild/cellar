// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Arm and observe exact guest child reply loss on two live voters.
use crate::{
    configuration::{Config, Mode, Namespace, Target, INITIAL_VOTERS, TIMEOUT},
    guest_binding_receipt, guest_named_receipt as named, guest_sql_receipt as sql,
};
use anyhow::{ensure, Context as _, Result};
use cellule::raft::hosting::{CellGroupObservation, LeadershipTransfer, RaftCellsOperator};
use cellule::{
    application::consensus::command_request_digest,
    raft::verification::sql_reply_loss_probe::{self, Arm},
    sdk::consensus::{
        CellHistory, CellId, CommandId, GroupHistory, MemberId, NodeIdentity, ProcessGeneration,
        RaftCells,
    },
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Mutex};

#[derive(Default)]
pub(super) struct Fault {
    armed: Mutex<BTreeMap<Probe, Armed>>,
}

#[derive(Serialize)]
pub(super) struct Topology {
    slot: usize,
    probe: Group,
    sql: Group,
}

#[derive(Serialize)]
struct Group {
    member: u64,
    process: [u8; 16],
    leader: Option<u64>,
    term: u64,
    ready: bool,
}

impl From<CellGroupObservation> for Group {
    fn from(observation: CellGroupObservation) -> Self {
        Self {
            member: observation.replica.member.get(),
            process: observation.replica.process.bytes(),
            leader: observation.status.leader,
            term: observation.status.term.get(),
            ready: observation.status.ready,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Transfer {
    target_slot: usize,
    target_member: u64,
    term: u64,
}

#[derive(Clone, Copy, Default, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "kebab-case")]
pub(super) enum Probe {
    #[default]
    #[serde(skip)]
    Sql,
    NamedBuffered,
    NamedStream,
}

impl Probe {
    pub(super) fn child_request(
        self,
        source_history: &CellHistory,
    ) -> Result<(CommandId, Vec<u8>)> {
        match self {
            Self::Sql => Ok((sql::child_id(source_history)?, sql::insert_request(2)?)),
            Self::NamedBuffered | Self::NamedStream => {
                let streamed = self == Self::NamedStream;
                Ok((
                    named::child_id(source_history, streamed)?,
                    named::request(streamed, false)?,
                ))
            }
        }
    }

    pub(super) fn transport(self) -> sql_reply_loss_probe::Probe {
        match self {
            Self::Sql => sql_reply_loss_probe::Probe::Sql,
            Self::NamedBuffered => sql_reply_loss_probe::Probe::NamedBuffered,
            Self::NamedStream => sql_reply_loss_probe::Probe::NamedStream,
        }
    }
}

pub(super) struct Cells<'a> {
    pub(super) source: &'a CellId,
    pub(super) named_target: Option<&'a CellId>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Witness {
    #[serde(default)]
    pub(super) probe: Probe,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Selection {
    #[serde(default)]
    pub(super) probe: Probe,
    attempt: [u8; 16],
    source: SelectedOwner,
    target: SelectedOwner,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SelectedOwner {
    pub(super) slot: usize,
    pub(super) member: u64,
    pub(super) term: u64,
    process: [u8; 16],
}

#[derive(Clone, Serialize)]
pub(super) struct Armed {
    attempt: [u8; 16],
    plan_sha256: String,
    slot: usize,
    client: String,
    sequence: u64,
}

#[derive(Serialize)]
pub(super) struct Evidence {
    #[serde(flatten)]
    armed: Armed,
    dropped: Option<String>,
    reconciled: Option<String>,
    matching_committed_replies: u64,
    matching_positive_receipts: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    archive_at_drop: Option<sql_reply_loss_probe::ArchiveWitness>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    receipt_archive_writes: Vec<sql_reply_loss_probe::ArchiveWitness>,
    #[serde(skip_serializing_if = "Option::is_none")]
    received_receipt_token_sha256: Option<String>,
}

pub(super) fn supported(config: &Config) -> bool {
    config.target == Target::Sql
        && matches!(config.image.as_str(), "materialized" | "extents")
        && matches!(config.minimum.as_str(), "quorum" | "s3")
        && config.voters.len() == INITIAL_VOTERS
        && config.admin.is_some() == (config.mode == Mode::Managed && config.slot == 0)
}

pub(super) fn selected_member(mode: Mode, slot: usize, member: u64) -> Result<MemberId> {
    ensure!(slot < INITIAL_VOTERS, "invalid guest probe voter slot");
    ensure!(
        mode == Mode::Managed || member == slot as u64 + 1,
        "unmanaged fault member does not match its configured voter slot"
    );
    Ok(MemberId::new(member)?)
}

fn configured_node(config: &Config, slot: usize) -> Result<NodeIdentity> {
    ensure!(slot < config.voters.len(), "invalid guest probe voter slot");
    let peer = config.peer(slot)?;
    Ok(NodeIdentity {
        node: peer.node,
        disk: peer.disk,
        process: peer.process,
    })
}

fn verify_local_member(
    config: &Config,
    service: &RaftCells,
    member: MemberId,
    identity: NodeIdentity,
) -> Result<()> {
    let configured = configured_node(config, config.slot)?;
    let local = RaftCellsOperator::new(service).identity();
    ensure!(
        local.node == configured.node
            && local.disk == configured.disk
            && (config.mode == Mode::Managed || local.process == configured.process)
            && identity == local,
        "unexpected guest fault observer identity"
    );
    selected_member(config.mode, config.slot, member.get())?;
    Ok(())
}

async fn remote_voter(
    config: &Config,
    service: &RaftCells,
    slot: usize,
    member: MemberId,
    history: GroupHistory,
) -> Result<NodeIdentity> {
    let configured = configured_node(config, slot)?;
    if config.mode == Mode::Unmanaged {
        return Ok(configured);
    }
    // Managed boot chooses its process, and the fleet can permute the initial
    // member IDs. Check the selected remote voter over authenticated transport.
    let observed = RaftCellsOperator::new(service)
        .inspect_peer_physical_inventory(configured.node, 1, TIMEOUT)
        .await?;
    let actual = observed.view.node.identity;
    let physical = observed
        .inventory
        .as_ref()
        .and_then(|inventory| inventory.group_history(&history))
        .context("managed guest fault voter has no physical group")?;
    ensure!(
        actual.node == configured.node
            && actual.disk == configured.disk
            && physical.member() == member
            && physical.in_configuration()
            && !physical.source_retirement_applied(),
        "managed guest fault voter does not match the selected slot and member"
    );
    Ok(actual)
}

pub(super) async fn selected_node(
    config: &Config,
    service: &RaftCells,
    owner: &SelectedOwner,
    member: MemberId,
    history: GroupHistory,
) -> Result<NodeIdentity> {
    let node = if owner.slot == config.slot {
        RaftCellsOperator::new(service).identity()
    } else {
        remote_voter(config, service, owner.slot, member, history).await?
    };
    ensure!(
        node.process == ProcessGeneration::new(owner.process)?,
        "guest fault voter process changed after topology observation"
    );
    Ok(node)
}

pub(super) async fn observation(
    config: &Config,
    service: &RaftCells,
    namespace: Namespace,
) -> Result<CellGroupObservation> {
    let history = namespace.group()?;
    let observation = RaftCellsOperator::new(service)
        .group(history)?
        .observe(TIMEOUT)
        .await?;
    ensure!(
        observation.replica.scope == history,
        "unexpected guest fault group history"
    );
    verify_local_member(
        config,
        service,
        observation.replica.member,
        observation.replica.node_identity(),
    )?;
    Ok(observation)
}

pub(super) async fn topology(config: &Config, service: &RaftCells) -> Result<Topology> {
    let (probe, sql) = tokio::try_join!(
        observation(config, service, Namespace::Probe),
        observation(config, service, Namespace::Sql),
    )?;
    Ok(Topology {
        slot: config.slot,
        probe: probe.into(),
        sql: sql.into(),
    })
}

impl Fault {
    pub(super) async fn transfer(
        &self,
        config: &Config,
        service: &RaftCells,
        request: Transfer,
    ) -> Result<()> {
        let target = selected_member(config.mode, request.target_slot, request.target_member)?;
        ensure!(request.target_slot != config.slot && request.term != 0);
        ensure!(
            self.armed.lock().unwrap().is_empty(),
            "guest fault already armed"
        );
        let history = Namespace::Probe.group()?;
        let probe = RaftCellsOperator::new(service).group(history)?;
        let membership = async { Ok::<_, anyhow::Error>(probe.quorum_membership(TIMEOUT).await?) };
        let (proof, _) = tokio::try_join!(
            membership,
            remote_voter(config, service, request.target_slot, target, history)
        )?;
        let replica = proof.replica();
        ensure!(
            replica.scope == history,
            "unexpected guest fault group history"
        );
        verify_local_member(config, service, replica.member, replica.node_identity())?;
        let status = proof.status();
        let configuration = proof.configuration();
        ensure!(
            status.ready
                && status.leader == Some(replica.member.get())
                && status.term.get() == request.term
                && target != replica.member
                && configuration.get_voters().contains(&target.get())
                && configuration.get_voters_outgoing().is_empty(),
            "guest fault source term or transfer target changed before transfer"
        );
        let request = LeadershipTransfer {
            target,
            expected_term: status.term,
            expected_revision: proof.membership().revision(),
        };
        drop(proof);
        Ok(probe.transfer_leadership(request, TIMEOUT).await?)
    }

    pub(super) async fn arm(
        &self,
        config: &Config,
        service: &RaftCells,
        cells: Cells<'_>,
        selection: Selection,
    ) -> Result<Armed> {
        let source_member =
            selected_member(config.mode, selection.source.slot, selection.source.member)?;
        let target_member =
            selected_member(config.mode, selection.target.slot, selection.target.member)?;
        let on_source = config.slot == selection.source.slot;
        ensure!(
            selection.attempt != [0; 16]
                && selection.source.slot != selection.target.slot
                && (on_source || config.slot == selection.target.slot),
            "guest fault must select distinct owner voters"
        );
        let target_history = async {
            match cells.named_target {
                Some(target) => named::target_history(service, target.clone()).await,
                None => sql::target_history(service).await,
            }
        };
        let (probe, target, source_history, target_history, source_node, target_node) = tokio::try_join!(
            observation(config, service, Namespace::Probe),
            observation(config, service, Namespace::Sql),
            guest_binding_receipt::source_history(service, cells.source.clone()),
            target_history,
            selected_node(
                config,
                service,
                &selection.source,
                source_member,
                Namespace::Probe.group()?
            ),
            selected_node(
                config,
                service,
                &selection.target,
                target_member,
                Namespace::Sql.group()?
            ),
        )?;
        let (local, local_member, local_node) = if on_source {
            (&probe, source_member, source_node)
        } else {
            (&target, target_member, target_node)
        };
        ensure!(
            probe.status.leader == Some(source_member.get())
                && probe.status.term.get() == selection.source.term
                && target.status.leader == Some(target_member.get())
                && target.status.term.get() == selection.target.term
                && local.status.ready
                && local.replica.member == local_member
                && local.replica.node_identity() == local_node,
            "guest fault owner identity or term changed before arm"
        );
        let mut target_replica = target.replica;
        target_replica.member = target_member;
        target_replica.node = target_node.node;
        target_replica.disk = target_node.disk;
        target_replica.process = target_node.process;
        let source_history = source_history.context("guest fault source is absent")?;
        let probe = selection.probe;
        let (command, input) = probe.child_request(&source_history)?;
        let plan = Arm {
            command,
            source: source_node,
            target: target_replica,
            history: target_history,
            input_digest: Some(command_request_digest(&input)),
            durability: config.durability()?,
        };
        let armed = Armed {
            attempt: selection.attempt,
            plan_sha256: hex::encode(plan.fingerprint_for(probe.transport())),
            slot: config.slot,
            client: hex::encode(plan.command.client.bytes()),
            sequence: plan.command.sequence(),
        };
        let mut state = self.armed.lock().unwrap();
        ensure!(
            !state.contains_key(&probe) && sql_reply_loss_probe::arm_for(probe.transport(), plan),
            "guest fault already armed"
        );
        state.insert(probe, armed.clone());
        Ok(armed)
    }

    pub(super) fn evidence(&self, probe: Probe) -> Result<Evidence> {
        let armed = self
            .armed
            .lock()
            .unwrap()
            .get(&probe)
            .cloned()
            .context("guest fault is not armed")?;
        let snapshot = sql_reply_loss_probe::snapshot_for(probe.transport())
            .context("guest fault probe state was lost")?;
        Ok(Evidence {
            armed,
            dropped: snapshot.dropped.map(hex::encode),
            reconciled: snapshot.reconciled.map(hex::encode),
            matching_committed_replies: snapshot.matching_committed_replies,
            matching_positive_receipts: snapshot.matching_positive_receipts,
            archive_at_drop: snapshot.archive_at_drop,
            receipt_archive_writes: snapshot
                .receipt_archive_writes
                .into_iter()
                .flatten()
                .collect(),
            received_receipt_token_sha256: snapshot.received_receipt_token_sha256.map(hex::encode),
        })
    }
}
