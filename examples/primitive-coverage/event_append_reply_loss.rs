// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Arm and observe one lost EventStream append reply on its two owners: the
//! source probe's leader, which sends the append, and the stream group's
//! leader, which commits it and drops the reply once.
use crate::{
    configuration::{cluster, Config, Namespace},
    guest_binding_receipt::first_lane,
    guest_sql_reply_loss::{observation, selected_member, selected_node, SelectedOwner},
};
use anyhow::{ensure, Context as _, Result};
use cellule::raft::verification::sql_reply_loss_probe::{self, ArchiveWitness, Arm, Probe};
use cellule::sdk::consensus::{CellHistory, CellId, QueryOptions, RaftCells};
use serde::{Deserialize, Serialize};
use std::sync::Mutex;

/// The owners the driver observed, and the binding sequence of the append
/// it will cause next.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Selection {
    attempt: [u8; 16],
    source: SelectedOwner,
    target: SelectedOwner,
    sequence: u64,
}

#[derive(Clone, Serialize)]
pub struct Armed {
    attempt: [u8; 16],
    plan_sha256: String,
    slot: usize,
    client: String,
    sequence: u64,
}

/// This voter's half of the cut. Each side learns the request digest from the
/// append it saw: the destination from the command, the origin from its
/// receipt lookup.
#[derive(Serialize)]
pub struct Evidence {
    #[serde(flatten)]
    armed: Armed,
    dropped: Option<String>,
    reconciled: Option<String>,
    matching_committed_replies: u64,
    matching_positive_receipts: u64,
    request_sha256: Option<String>,
    method_sha256: Option<String>,
    mismatched_requests: u64,
    archive_at_drop: Option<ArchiveWitness>,
    received_receipt_token_sha256: Option<String>,
}

pub struct Fault {
    config: Config,
    armed: Mutex<Option<Armed>>,
}

impl Fault {
    pub fn new(config: &Config) -> Self {
        Self {
            config: config.clone(),
            armed: Mutex::new(None),
        }
    }

    /// Arm this voter for `source`'s append to the `stream` cell under the
    /// selected binding sequence. Both owners must still lead in the terms
    /// the driver observed, and the process slot arms once.
    pub async fn arm(
        &self,
        service: &RaftCells,
        source: &CellHistory,
        stream: CellId,
        selection: Selection,
    ) -> Result<Armed> {
        let config = &self.config;
        let source_member =
            selected_member(config.mode, selection.source.slot, selection.source.member)?;
        let target_member =
            selected_member(config.mode, selection.target.slot, selection.target.member)?;
        let on_source = config.slot == selection.source.slot;
        ensure!(
            selection.attempt != [0; 16]
                && selection.source.slot != selection.target.slot
                && (on_source || config.slot == selection.target.slot),
            "an event append fault must select distinct owner voters"
        );
        let history = async {
            service
                .resolve_cell_history(
                    cluster()?,
                    Namespace::Events.id()?,
                    stream,
                    QueryOptions::default(),
                )
                .await?
                .context("the event stream cell is absent")
        };
        let (probe, events, history, source_node, target_node) = tokio::try_join!(
            observation(config, service, Namespace::Probe),
            observation(config, service, Namespace::Events),
            history,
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
                Namespace::Events.group()?
            ),
        )?;
        let (local, local_member, local_node) = if on_source {
            (&probe, source_member, source_node)
        } else {
            (&events, target_member, target_node)
        };
        ensure!(
            probe.status.leader == Some(source_member.get())
                && probe.status.term.get() == selection.source.term
                && events.status.leader == Some(target_member.get())
                && events.status.term.get() == selection.target.term
                && local.status.ready
                && local.replica.member == local_member
                && local.replica.node_identity() == local_node,
            "event append fault owner identity or term changed before arm"
        );
        let mut target = events.replica;
        target.member = target_member;
        target.node = target_node.node;
        target.disk = target_node.disk;
        target.process = target_node.process;
        // The append carries emit times the driver cannot predict, so the
        // slot learns its digest from the first append under this identity.
        let plan = Arm {
            command: first_lane(source, selection.sequence)?,
            source: source_node,
            target,
            history,
            input_digest: None,
            durability: config.durability()?,
        };
        let armed = Armed {
            attempt: selection.attempt,
            plan_sha256: hex::encode(plan.fingerprint_for(Probe::EventAppend)),
            slot: config.slot,
            client: hex::encode(plan.command.client.bytes()),
            sequence: plan.command.sequence(),
        };
        let mut state = self
            .armed
            .lock()
            .map_err(|_| anyhow::anyhow!("event append fault poisoned"))?;
        ensure!(
            state.is_none() && sql_reply_loss_probe::arm_for(Probe::EventAppend, plan),
            "event append fault already armed"
        );
        *state = Some(armed.clone());
        Ok(armed)
    }

    pub fn evidence(&self) -> Result<Evidence> {
        let armed = self
            .armed
            .lock()
            .map_err(|_| anyhow::anyhow!("event append fault poisoned"))?
            .clone()
            .context("event append fault is not armed")?;
        let snapshot = sql_reply_loss_probe::snapshot_for(Probe::EventAppend)
            .context("event append probe state was lost")?;
        Ok(Evidence {
            armed,
            dropped: snapshot.dropped.map(hex::encode),
            reconciled: snapshot.reconciled.map(hex::encode),
            matching_committed_replies: snapshot.matching_committed_replies,
            matching_positive_receipts: snapshot.matching_positive_receipts,
            request_sha256: snapshot.request_sha256.map(hex::encode),
            method_sha256: snapshot.method_sha256.map(hex::encode),
            mismatched_requests: snapshot.mismatched_requests,
            archive_at_drop: snapshot.archive_at_drop,
            received_receipt_token_sha256: snapshot.received_receipt_token_sha256.map(hex::encode),
        })
    }
}
