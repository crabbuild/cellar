// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Process-local one-shot faults for qualification voters.
use crate::application::consensus::{command_request_digest, OperationContract, OperationKind};
use crate::raft::cell_groups::{
    cell_image_history_digest, CellCommandRequest, CellCommandResponse, CellReceiptRequest,
};
use cellar_logic::{
    cell_group::{CellHistory, GroupHistory},
    consensus::{CommandId, Durability, NodeIdentity, ReplicaIdentity},
};
use sha2::{Digest, Sha256};
use std::sync::Mutex;

/// The fixed qualification paths with an independent one-shot slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Probe {
    Sql,
    NamedBuffered,
    NamedStream,
}

impl Probe {
    const ALL: [Self; 3] = [Self::Sql, Self::NamedBuffered, Self::NamedStream];

    fn slot(self) -> usize {
        match self {
            Self::Sql => 0,
            Self::NamedBuffered => 1,
            Self::NamedStream => 2,
        }
    }

    fn operation(self) -> &'static str {
        match self {
            Self::Sql => "__sqlQuery",
            Self::NamedBuffered | Self::NamedStream => "__cellar_fetch",
        }
    }

    fn fingerprint_domain(self) -> &'static [u8] {
        match self {
            Self::Sql => b"cellar-qualification-sql-reply-loss-1\0",
            Self::NamedBuffered => b"cellar-qualification-named-buffered-reply-loss-1\0",
            Self::NamedStream => b"cellar-qualification-named-stream-reply-loss-1\0",
        }
    }
}

/// The harness installs this exact plan on the destination and origin voters.
#[derive(Clone, Debug)]
pub struct Arm {
    pub command: CommandId,
    pub source: NodeIdentity,
    pub target: ReplicaIdentity<GroupHistory>,
    pub history: CellHistory,
    pub input_digest: [u8; 32],
}

/// Result hashes and bounded counters from one local probe slot.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Snapshot {
    pub dropped: Option<[u8; 32]>,
    pub reconciled: Option<[u8; 32]>,
    pub matching_committed_replies: u64,
    pub matching_positive_receipts: u64,
}

struct State {
    plan: Arm,
    snapshot: Snapshot,
}

struct Slots([Option<State>; Probe::ALL.len()]);

impl Slots {
    const fn new() -> Self {
        Self([None, None, None])
    }

    fn arm(&mut self, probe: Probe, plan: Arm) -> bool {
        if plan.source == plan.target.node_identity()
            || !plan.target.scope.same_namespace(&plan.history)
            || plan.input_digest == [0; 32]
            || self.0[probe.slot()].is_some()
            || Probe::ALL.iter().copied().any(|other| {
                other.operation() == probe.operation()
                    && self.0[other.slot()].as_ref().is_some_and(|armed| {
                        armed.plan.command == plan.command
                            && armed.plan.source == plan.source
                            && armed.plan.target == plan.target
                            && armed.plan.history == plan.history
                    })
            })
        {
            return false;
        }
        self.0[probe.slot()] = Some(State {
            plan,
            snapshot: Snapshot::default(),
        });
        true
    }

    fn matching(
        &self,
        endpoints: Endpoints<'_>,
        command: CommandId,
        contract: &OperationContract,
        input: &[u8],
        durability: Durability,
    ) -> Option<Probe> {
        if contract.kind != OperationKind::Command || durability != Durability::Quorum {
            return None;
        }
        Probe::ALL.into_iter().find(|probe| {
            contract.operation == probe.operation()
                && self.0[probe.slot()]
                    .as_ref()
                    .is_some_and(|armed| armed.plan.matches(endpoints, command, input))
        })
    }

    fn claim_drop(&mut self, candidate: Candidate) -> bool {
        let Some(state) = self.0[candidate.probe.slot()].as_mut() else {
            return false;
        };
        state.snapshot.matching_committed_replies =
            state.snapshot.matching_committed_replies.saturating_add(1);
        if state.snapshot.dropped.is_some() {
            return false;
        }
        state.snapshot.dropped = Some(candidate.result_hash);
        true
    }

    fn observe_receipt(
        &mut self,
        endpoints: Endpoints<'_>,
        request: &CellReceiptRequest,
        durability: Durability,
        result: &[u8],
    ) {
        if durability != Durability::Quorum {
            return;
        }
        let Some(probe) = self.matching(
            endpoints,
            request.id,
            &request.contract,
            &request.input,
            request.durability,
        ) else {
            return;
        };
        if let Some(state) = self.0[probe.slot()].as_mut() {
            state.snapshot.matching_positive_receipts =
                state.snapshot.matching_positive_receipts.saturating_add(1);
            if state.snapshot.reconciled.is_none() {
                state.snapshot.reconciled = Some(Sha256::digest(result).into());
            }
        }
    }
}

static PROBES: Mutex<Slots> = Mutex::new(Slots::new());

/// Arm the SQL qualification slot.
pub fn arm(plan: Arm) -> bool {
    arm_for(Probe::Sql, plan)
}

/// Each process accepts one plan per slot, with no reset.
pub fn arm_for(probe: Probe, plan: Arm) -> bool {
    PROBES.lock().is_ok_and(|mut slots| slots.arm(probe, plan))
}

/// Snapshot the SQL qualification slot.
pub fn snapshot() -> Option<Snapshot> {
    snapshot_for(Probe::Sql)
}

/// Snapshot the local fault or the authenticated origin-side receipt witness.
pub fn snapshot_for(probe: Probe) -> Option<Snapshot> {
    Some(PROBES.lock().ok()?.0[probe.slot()].as_ref()?.snapshot)
}

type Endpoints<'a> = (
    NodeIdentity,
    &'a ReplicaIdentity<GroupHistory>,
    &'a CellHistory,
);

impl Arm {
    /// Compare exact SQL arm plans across independent voters.
    pub fn fingerprint(&self) -> [u8; 32] {
        self.fingerprint_for(Probe::Sql)
    }

    /// Compare exact arm plans for the selected slot without exposing request bytes.
    pub fn fingerprint_for(&self, probe: Probe) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(probe.fingerprint_domain());
        hash.update(self.command.client.bytes());
        hash.update(self.command.sequence().to_be_bytes());
        for identity in [self.source, self.target.node_identity()] {
            hash.update(identity.node.bytes());
            hash.update(identity.disk.bytes());
            hash.update(identity.process.bytes());
        }
        let group = self.target.scope;
        hash.update(group.cluster.bytes());
        hash.update(group.namespace.bytes());
        hash.update(group.group.bytes());
        hash.update(group.incarnation.bytes());
        hash.update(self.target.member.get().to_be_bytes());
        hash.update(cell_image_history_digest(&self.history));
        hash.update(self.input_digest);
        hash.finalize().into()
    }

    fn matches(
        &self,
        (source, target, history): Endpoints<'_>,
        command: CommandId,
        input: &[u8],
    ) -> bool {
        source == self.source
            && target == &self.target
            && history == &self.history
            && command == self.command
            && command_request_digest(input) == self.input_digest
    }
}

pub(crate) fn matches_command(
    endpoints: Endpoints<'_>,
    request: &CellCommandRequest,
) -> Option<Probe> {
    PROBES.lock().ok()?.matching(
        endpoints,
        request.id,
        &request.contract,
        &request.input,
        request.durability,
    )
}

/// This is kept on the real successful reply until its authenticated writer.
#[derive(Clone, Copy)]
pub(crate) struct Candidate {
    probe: Probe,
    result_hash: [u8; 32],
}

pub(crate) fn completed(
    probe: Probe,
    command: CommandId,
    reply: &CellCommandResponse,
) -> Option<Candidate> {
    let slots = PROBES.lock().ok()?;
    let state = slots.0[probe.slot()].as_ref()?;
    let proof = reply.local_receipt()?;
    if command != state.plan.command
        || reply.durability() != Durability::Quorum
        || proof.version.history != state.plan.history
        || proof.receipt.interruption().is_some()
        || proof.receipt.final_request_identity() != Some((command, state.plan.input_digest))
    {
        return None;
    }
    Some(Candidate {
        probe,
        result_hash: Sha256::digest(reply.result()).into(),
    })
}

/// Called immediately before the first physical write. Only the first match
/// closes its stream, and receipt traffic never receives this candidate.
pub(crate) fn claim_drop(candidate: Candidate) -> bool {
    PROBES
        .lock()
        .is_ok_and(|mut slots| slots.claim_drop(candidate))
}

/// Called only for a retained, authenticated successful receipt at the origin,
/// before delivering that exact result back to the recovery dispatcher.
pub(crate) fn observe_receipt(
    endpoints: Endpoints<'_>,
    request: &CellReceiptRequest,
    durability: Durability,
    result: &[u8],
) {
    if let Ok(mut slots) = PROBES.lock() {
        slots.observe_receipt(endpoints, request, durability, result);
    }
}

#[cfg(test)]
#[path = "sql_reply_loss_probe_tests.rs"]
mod tests;
