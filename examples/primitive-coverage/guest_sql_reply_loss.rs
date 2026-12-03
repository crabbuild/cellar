// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Arm and observe one exact SQL reply loss on each of two live voters.
use crate::{
    configuration::{Config, Mode, Namespace, Target, INITIAL_VOTERS, TIMEOUT},
    guest_sql_receipt as sql,
};
use anyhow::{ensure, Context as _, Result};
use cellar::{
    application::consensus::command_request_digest,
    sdk::consensus::{
        CellGroupObservation, CellId, LeadershipTransfer, MemberId, NodeIdentity, RaftCells,
    },
    sql_reply_loss_probe::{self, Arm},
};
use serde::{Deserialize, Serialize};
use std::sync::Mutex;

#[derive(Default)]
pub(super) struct Fault {
    armed: Mutex<Option<Armed>>,
}

#[derive(Serialize)]
pub(super) struct Topology {
    probe: Group,
    sql: Group,
}

#[derive(Serialize)]
struct Group {
    member: u64,
    leader: Option<u64>,
    term: u64,
    ready: bool,
}

impl From<CellGroupObservation> for Group {
    fn from(observation: CellGroupObservation) -> Self {
        Self {
            member: observation.replica.member.get(),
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
    term: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Selection {
    attempt: [u8; 16],
    source_slot: usize,
    target_slot: usize,
    source_term: u64,
    target_term: u64,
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
}

pub(super) fn supported(config: &Config) -> bool {
    config.mode == Mode::Unmanaged
        && config.target == Target::Sql
        && config.image == "materialized"
        && config.minimum == "quorum"
        && config.voters.len() == INITIAL_VOTERS
}

fn member(slot: usize) -> Result<MemberId> {
    ensure!(slot < INITIAL_VOTERS, "invalid SQL probe voter slot");
    Ok(MemberId::new(slot as u64 + 1)?)
}

fn node(config: &Config, slot: usize) -> Result<NodeIdentity> {
    let peer = config.peer(slot)?;
    Ok(NodeIdentity {
        node: peer.node,
        disk: peer.disk,
        process: peer.process,
    })
}

async fn observation(
    config: &Config,
    service: &RaftCells,
    namespace: Namespace,
) -> Result<CellGroupObservation> {
    let history = namespace.group()?;
    let observation = service.group(history)?.observe(TIMEOUT).await?;
    ensure!(
        observation.replica.scope == history
            && observation.replica.member == member(config.slot)?
            && observation.replica.node_identity() == node(config, config.slot)?,
        "unexpected SQL fault observer identity"
    );
    Ok(observation)
}

pub(super) async fn topology(config: &Config, service: &RaftCells) -> Result<Topology> {
    let (probe, sql) = tokio::try_join!(
        observation(config, service, Namespace::Probe),
        observation(config, service, Namespace::Sql),
    )?;
    Ok(Topology {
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
        let target = member(request.target_slot)?;
        ensure!(request.target_slot != config.slot && request.term != 0);
        ensure!(
            self.armed.lock().unwrap().is_none(),
            "SQL fault already armed"
        );
        let probe = observation(config, service, Namespace::Probe).await?;
        ensure!(
            probe.status.ready
                && probe.status.leader == Some(probe.replica.member.get())
                && probe.status.term.get() == request.term,
            "SQL fault source leader changed before transfer"
        );
        Ok(service
            .group(probe.replica.scope)?
            .transfer_leadership(
                LeadershipTransfer {
                    target,
                    expected_term: probe.status.term,
                    expected_revision: probe.membership_revision,
                },
                TIMEOUT,
            )
            .await?)
    }

    pub(super) async fn arm(
        &self,
        config: &Config,
        service: &RaftCells,
        source_id: CellId,
        selection: Selection,
    ) -> Result<Armed> {
        let source_member = member(selection.source_slot)?;
        let target_member = member(selection.target_slot)?;
        let on_source = config.slot == selection.source_slot;
        ensure!(
            selection.attempt != [0; 16]
                && selection.source_slot != selection.target_slot
                && (on_source || config.slot == selection.target_slot),
            "SQL fault must select distinct owner voters"
        );
        let (probe, target, source_history, target_history) = tokio::try_join!(
            observation(config, service, Namespace::Probe),
            observation(config, service, Namespace::Sql),
            sql::source_history(service, source_id),
            sql::target_history(service),
        )?;
        ensure!(
            probe.status.leader == Some(source_member.get())
                && probe.status.term.get() == selection.source_term
                && target.status.leader == Some(target_member.get())
                && target.status.term.get() == selection.target_term
                && if on_source {
                    probe.status.ready
                } else {
                    target.status.ready
                },
            "SQL fault owner term changed before arm"
        );
        let destination = node(config, selection.target_slot)?;
        let mut target_replica = target.replica;
        target_replica.member = target_member;
        target_replica.node = destination.node;
        target_replica.disk = destination.disk;
        target_replica.process = destination.process;
        let plan = Arm {
            command: sql::child_id(&source_history.context("SQL fault source is absent")?)?,
            source: node(config, selection.source_slot)?,
            target: target_replica,
            history: target_history,
            input_digest: command_request_digest(&sql::insert_request(2)?),
        };
        let armed = Armed {
            attempt: selection.attempt,
            plan_sha256: hex::encode(plan.fingerprint()),
            slot: config.slot,
            client: hex::encode(plan.command.client.bytes()),
            sequence: plan.command.sequence(),
        };
        let mut state = self.armed.lock().unwrap();
        ensure!(
            state.is_none() && sql_reply_loss_probe::arm(plan),
            "SQL fault already armed"
        );
        *state = Some(armed.clone());
        Ok(armed)
    }

    pub(super) fn evidence(&self) -> Result<Evidence> {
        let armed = self
            .armed
            .lock()
            .unwrap()
            .clone()
            .context("SQL fault is not armed")?;
        let snapshot =
            sql_reply_loss_probe::snapshot().context("SQL fault probe state was lost")?;
        Ok(Evidence {
            armed,
            dropped: snapshot.dropped.map(hex::encode),
            reconciled: snapshot.reconciled.map(hex::encode),
            matching_committed_replies: snapshot.matching_committed_replies,
            matching_positive_receipts: snapshot.matching_positive_receipts,
        })
    }
}
