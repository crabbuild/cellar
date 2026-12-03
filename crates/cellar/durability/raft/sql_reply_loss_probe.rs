// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A process-local one-shot fault for qualification voters.
use crate::application::consensus::{command_request_digest, OperationContract, OperationKind};
use crate::raft::cell_groups::{
    cell_image_history_digest, CellCommandRequest, CellCommandResponse, CellReceiptRequest,
};
use cellar_logic::{
    cell_group::{CellHistory, GroupHistory},
    consensus::{CommandId, Durability, NodeIdentity, ReplicaIdentity},
};
use sha2::{Digest, Sha256};
use std::sync::{Mutex, OnceLock};

/// The harness installs this exact plan on the destination and origin voters.
#[derive(Clone, Debug)]
pub struct Arm {
    pub command: CommandId,
    pub source: NodeIdentity,
    pub target: ReplicaIdentity<GroupHistory>,
    pub history: CellHistory,
    pub input_digest: [u8; 32],
}

/// Raw SQL result hashes and bounded counters from the local process.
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

static PROBE: OnceLock<Mutex<State>> = OnceLock::new();

/// Each process accepts only one plan, with no reset or network/config entry.
pub fn arm(plan: Arm) -> bool {
    if plan.source == plan.target.node_identity()
        || !plan.target.scope.same_namespace(&plan.history)
        || plan.input_digest == [0; 32]
    {
        return false;
    }
    PROBE
        .set(Mutex::new(State {
            plan,
            snapshot: Snapshot::default(),
        }))
        .is_ok()
}

/// Snapshot the local fault or the authenticated origin-side receipt witness.
pub fn snapshot() -> Option<Snapshot> {
    Some(PROBE.get()?.lock().ok()?.snapshot)
}

type Endpoints<'a> = (
    NodeIdentity,
    &'a ReplicaIdentity<GroupHistory>,
    &'a CellHistory,
);

impl Arm {
    /// Compare exact arm plans across independent voters without exposing request bytes.
    pub fn fingerprint(&self) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(b"cellar-qualification-sql-reply-loss-1\0");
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
        contract: &OperationContract,
        input: &[u8],
        durability: Durability,
    ) -> bool {
        source == self.source
            && target == &self.target
            && history == &self.history
            && command == self.command
            && contract.operation == "__sqlQuery"
            && contract.kind == OperationKind::Command
            && durability == Durability::Quorum
            && command_request_digest(input) == self.input_digest
    }
}

pub(crate) fn matches_command(endpoints: Endpoints<'_>, request: &CellCommandRequest) -> bool {
    PROBE.get().is_some_and(|probe| {
        probe.lock().is_ok_and(|state| {
            state.plan.matches(
                endpoints,
                request.id,
                &request.contract,
                &request.input,
                request.durability,
            )
        })
    })
}

/// This is kept on the real successful reply until its authenticated writer.
#[derive(Clone, Copy)]
pub(crate) struct Candidate {
    result_hash: [u8; 32],
}

pub(crate) fn completed(command: CommandId, reply: &CellCommandResponse) -> Option<Candidate> {
    let state = PROBE.get()?.lock().ok()?;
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
        result_hash: Sha256::digest(reply.result()).into(),
    })
}

/// Called immediately before the first physical write. Only the first match
/// closes its stream, and receipt traffic never receives this candidate.
pub(crate) fn claim_drop(candidate: Candidate) -> bool {
    let Some(mut state) = PROBE.get().and_then(|state| state.lock().ok()) else {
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

/// Called only for a retained, authenticated successful receipt at the origin,
/// before delivering that exact result back to the recovery dispatcher.
pub(crate) fn observe_receipt(
    endpoints: Endpoints<'_>,
    request: &CellReceiptRequest,
    durability: Durability,
    result: &[u8],
) {
    let Some(mut state) = PROBE.get().and_then(|state| state.lock().ok()) else {
        return;
    };
    if durability == Durability::Quorum
        && state.plan.matches(
            endpoints,
            request.id,
            &request.contract,
            &request.input,
            request.durability,
        )
    {
        state.snapshot.matching_positive_receipts =
            state.snapshot.matching_positive_receipts.saturating_add(1);
        if state.snapshot.reconciled.is_none() {
            state.snapshot.reconciled = Some(Sha256::digest(result).into());
        }
    }
}
