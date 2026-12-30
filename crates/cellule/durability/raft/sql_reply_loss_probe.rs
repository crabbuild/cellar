// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Process-local one-shot faults for qualification voters.
use crate::application::consensus::{
    command_request_digest, native_event_rpc, CommandAdmission, OperationContract, OperationKind,
};
use crate::raft::cell_groups::{
    cell_image_history_digest, CellCommandRequest, CellCommandResponse, CellReceiptRequest,
    CellReceiptResponse, GroupManifest,
};
use crate::raft::execution::{CommandRequest, ExecutionError, ExecutionLimits};
use cellule_logic::{
    cell_group::{CellHistory, CommitWitness, GroupHistory},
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
    /// A source cell's event command to an EventStream cell.
    EventAppend,
}

impl Probe {
    const ALL: [Self; 4] = [
        Self::Sql,
        Self::NamedBuffered,
        Self::NamedStream,
        Self::EventAppend,
    ];

    fn slot(self) -> usize {
        match self {
            Self::Sql => 0,
            Self::NamedBuffered => 1,
            Self::NamedStream => 2,
            Self::EventAppend => 3,
        }
    }

    fn operation(self) -> &'static str {
        match self {
            Self::Sql => "__sqlQuery",
            Self::NamedBuffered | Self::NamedStream => "__cellule_fetch",
            Self::EventAppend => native_event_rpc::OPERATION,
        }
    }

    /// The command admission whose requests the slot matches. Receipt
    /// lookups carry no admission; the operation alone separates them.
    fn admission(self) -> CommandAdmission {
        match self {
            Self::Sql | Self::NamedBuffered | Self::NamedStream => CommandAdmission::Binding,
            Self::EventAppend => CommandAdmission::BindingEvent,
        }
    }

    /// An append carries the envelopes' emit times, which the harness cannot
    /// predict, so its slot learns the digest from the first matching request.
    fn learns_digest(self) -> bool {
        self == Self::EventAppend
    }

    fn fingerprint_domain(self) -> &'static [u8] {
        match self {
            Self::Sql => b"cellule-qualification-sql-reply-loss-1\0",
            Self::NamedBuffered => b"cellule-qualification-named-buffered-reply-loss-1\0",
            Self::NamedStream => b"cellule-qualification-named-stream-reply-loss-1\0",
            Self::EventAppend => b"cellule-qualification-event-append-reply-loss-1\0",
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
    /// Required, except for an event append, whose slot learns it.
    pub input_digest: Option<[u8; 32]>,
    pub durability: Durability,
}

/// Result hashes and bounded counters from one local probe slot.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Snapshot {
    pub dropped: Option<[u8; 32]>,
    pub reconciled: Option<[u8; 32]>,
    pub matching_committed_replies: u64,
    pub matching_positive_receipts: u64,
    pub archive_at_drop: Option<ArchiveWitness>,
    pub receipt_archive_writes: [Option<ArchiveWitness>; 8],
    pub received_receipt_token_sha256: Option<[u8; 32]>,
    /// The digest a slot armed without one learned from its first matching
    /// request, and the digest of the event method that request named.
    pub request_sha256: Option<[u8; 32]>,
    pub method_sha256: Option<[u8; 32]>,
    /// Later requests under the armed identity with another digest, and the
    /// first such digest. They are never dropped, matched or learned.
    pub mismatched_requests: u64,
    pub mismatched_sha256: Option<[u8; 32]>,
}

/// A local S3 proof retained at the physical reply boundary.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveWitness {
    pub covered_index: u64,
    pub covered_term: u64,
    pub cell_sequence: u64,
    pub cell_proposal: [u8; 16],
    pub archive_index: u64,
    pub archive_term: u64,
    pub membership_revision: u64,
    pub manifest_sha256: [u8; 32],
    pub result_sha256: [u8; 32],
    pub token_sha256: [u8; 32],
    pub request_sha256: [u8; 32],
    pub target_history_sha256: [u8; 32],
}

impl ArchiveWitness {
    fn new(
        marker: &GroupManifest,
        state: &State,
        decision: CommitWitness,
        cell_sequence: u64,
        result_sha256: [u8; 32],
        token: &str,
    ) -> Option<Self> {
        let (plan, request_sha256) = (&state.plan, state.digest()?);
        let position = marker.position();
        let covered = decision.position;
        if covered.index.get() == 0
            || covered.term.get() == 0
            || cell_sequence == 0
            || decision.group != plan.target.scope
            || marker.route().history != plan.target.scope
            || position.index < covered.index
            || position.term < covered.term
            || (position.index == covered.index && position.term != covered.term)
        {
            return None;
        }
        Some(Self {
            covered_index: covered.index.get(),
            covered_term: covered.term.get(),
            cell_sequence,
            cell_proposal: decision.proposal.bytes(),
            archive_index: position.index.get(),
            archive_term: position.term.get(),
            membership_revision: marker.membership_revision(),
            manifest_sha256: Sha256::digest(serde_json::to_vec(marker).ok()?).into(),
            result_sha256,
            token_sha256: Sha256::digest(token.as_bytes()).into(),
            request_sha256,
            target_history_sha256: cell_image_history_digest(&plan.history),
        })
    }
}

struct State {
    plan: Arm,
    snapshot: Snapshot,
}

impl State {
    /// The request digest the slot matches: armed, or learned.
    fn digest(&self) -> Option<[u8; 32]> {
        self.plan.input_digest.or(self.snapshot.request_sha256)
    }
}

struct Slots([Option<State>; Probe::ALL.len()]);

impl Slots {
    const fn new() -> Self {
        Self([None, None, None, None])
    }

    fn arm(&mut self, probe: Probe, plan: Arm) -> bool {
        if plan.source == plan.target.node_identity()
            || !plan.target.scope.same_namespace(&plan.history)
            || plan.input_digest.is_none() != probe.learns_digest()
            || plan.input_digest == Some([0; 32])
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

    /// Arming refuses a second slot with the same operation and identity, so
    /// at most one slot addresses a request. Its digest then decides.
    fn matching(
        &mut self,
        admission: Option<CommandAdmission>,
        endpoints: Endpoints<'_>,
        command: CommandId,
        contract: &OperationContract,
        input: &[u8],
        durability: Durability,
    ) -> Option<Probe> {
        if contract.kind != OperationKind::Command {
            return None;
        }
        let probe = Probe::ALL.into_iter().find(|probe| {
            contract.operation == probe.operation()
                && admission.is_none_or(|admission| admission == probe.admission())
                && self.0[probe.slot()].as_ref().is_some_and(|armed| {
                    armed.plan.durability == durability && armed.plan.addresses(endpoints, command)
                })
        })?;
        let state = self.0[probe.slot()].as_mut()?;
        let digest = command_request_digest(input);
        match state.digest() {
            Some(matched) if matched == digest => Some(probe),
            Some(_) => {
                let snapshot = &mut state.snapshot;
                snapshot.mismatched_requests = snapshot.mismatched_requests.saturating_add(1);
                snapshot.mismatched_sha256.get_or_insert(digest);
                None
            }
            None => {
                state.snapshot.request_sha256 = Some(digest);
                state.snapshot.method_sha256 = native_event_rpc::method(input)
                    .map(|method| Sha256::digest(method.as_bytes()).into());
                Some(probe)
            }
        }
    }

    fn claim_drop(&mut self, candidate: Candidate) -> bool {
        let Some(state) = self.0[candidate.probe.slot()].as_mut() else {
            return false;
        };
        if candidate.archive.is_some() != (state.plan.durability == Durability::S3) {
            return false;
        }
        state.snapshot.matching_committed_replies =
            state.snapshot.matching_committed_replies.saturating_add(1);
        if state.snapshot.dropped.is_some() {
            return false;
        }
        state.snapshot.dropped = Some(candidate.result_hash);
        state.snapshot.archive_at_drop = candidate.archive;
        true
    }

    fn observe_receipt_write(&mut self, receipt: ReceiptWrite) {
        let Some(state) = self.0[receipt.probe.slot()].as_mut() else {
            return;
        };
        if state.snapshot.dropped != Some(receipt.archive.result_sha256) {
            return;
        }
        // A flushed response can be lost in transit. Keep recent distinct
        // tokens so the origin can identify the response it actually read.
        let writes = &mut state.snapshot.receipt_archive_writes;
        if writes.contains(&Some(receipt.archive)) {
            return;
        }
        if let Some(slot) = writes.iter_mut().find(|slot| slot.is_none()) {
            *slot = Some(receipt.archive);
        } else {
            writes.rotate_left(1);
            let [.., last] = writes;
            *last = Some(receipt.archive);
        }
    }

    fn observe_receipt(
        &mut self,
        endpoints: Endpoints<'_>,
        request: &CellReceiptRequest,
        reply: ReceivedReceipt<'_>,
    ) {
        if reply.durability != request.durability || reply.minimum != Some(request.durability) {
            return;
        }
        let Some(probe) = self.matching(
            None,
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
                state.snapshot.reconciled = Some(Sha256::digest(reply.result).into());
                if reply.durability == Durability::S3 {
                    state.snapshot.received_receipt_token_sha256 =
                        Some(Sha256::digest(reply.token.as_bytes()).into());
                }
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
        if let Some(digest) = self.input_digest {
            hash.update(digest);
        }
        // The pre-existing Quorum fingerprint is also used by pinned reports.
        if self.durability == Durability::S3 {
            hash.update(b"s3");
        }
        hash.finalize().into()
    }

    fn addresses(&self, (source, target, history): Endpoints<'_>, command: CommandId) -> bool {
        source == self.source
            && target == &self.target
            && history == &self.history
            && command == self.command
    }
}

pub(crate) fn matches_command(
    endpoints: Endpoints<'_>,
    admission: CommandAdmission,
    request: &CellCommandRequest,
) -> Option<Probe> {
    PROBES.lock().ok()?.matching(
        Some(admission),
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
    archive: Option<ArchiveWitness>,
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
        || reply.durability() != state.plan.durability
        || proof.receipt.minimum_durability() != state.plan.durability
        || proof.version.history != state.plan.history
        || proof.receipt.interruption().is_some()
        || proof.receipt.final_request_identity() != Some((command, state.digest()?))
    {
        return None;
    }
    let result_hash = Sha256::digest(reply.result()).into();
    let archive = match state.plan.durability {
        Durability::Quorum => None,
        Durability::S3 => Some(ArchiveWitness::new(
            reply.qualification_archive_marker()?,
            state,
            proof.witness,
            proof.version.sequence.get(),
            result_hash,
            reply.token().as_str(),
        )?),
    };
    Some(Candidate {
        probe,
        result_hash,
        archive,
    })
}

/// Called immediately before the first physical write. Only the first match
/// closes its stream, and receipt traffic never receives this candidate.
pub(crate) fn claim_drop(candidate: Candidate) -> bool {
    PROBES
        .lock()
        .is_ok_and(|mut slots| slots.claim_drop(candidate))
}

pub(crate) struct ReceivedReceipt<'a> {
    pub durability: Durability,
    pub minimum: Option<Durability>,
    pub result: &'a [u8],
    pub token: &'a str,
}

/// Called only for a retained, authenticated successful receipt at the origin,
/// before delivering that exact result back to the recovery dispatcher.
pub(crate) fn observe_receipt(
    endpoints: Endpoints<'_>,
    request: &CellReceiptRequest,
    reply: ReceivedReceipt<'_>,
) {
    if let Ok(mut slots) = PROBES.lock() {
        slots.observe_receipt(endpoints, request, reply);
    }
}

pub(crate) fn matches_receipt(
    endpoints: Endpoints<'_>,
    request: &CellReceiptRequest,
) -> Option<Probe> {
    if request.durability != Durability::S3 {
        return None;
    }
    PROBES.lock().ok()?.matching(
        None,
        endpoints,
        request.id,
        &request.contract,
        &request.input,
        request.durability,
    )
}

pub(crate) struct ReceiptWrite {
    probe: Probe,
    archive: ArchiveWitness,
}

pub(crate) fn completed_receipt(probe: Probe, reply: &CellReceiptResponse) -> Option<ReceiptWrite> {
    let slots = PROBES.lock().ok()?;
    let state = slots.0[probe.slot()].as_ref()?;
    let receipt = reply.receipt()?;
    let observation = reply.observation();
    if state.plan.durability != Durability::S3
        || reply.command() != state.plan.command
        || receipt.minimum_durability() != Durability::S3
        || observation.version.history != state.plan.history
        || receipt.interruption().is_some()
        || receipt.final_request_identity() != Some((state.plan.command, state.digest()?))
    {
        return None;
    }
    Some(ReceiptWrite {
        probe,
        archive: ArchiveWitness::new(
            reply.qualification_archive_marker()?,
            state,
            observation.witness,
            observation.version.sequence.get(),
            Sha256::digest(receipt.result()).into(),
            reply.token().as_str(),
        )?,
    })
}

/// Record only flushed replies from the armed target after its one-shot drop.
pub(crate) fn observe_receipt_write(receipt: ReceiptWrite) {
    if let Ok(mut slots) = PROBES.lock() {
        slots.observe_receipt_write(receipt);
    }
}

/// Read the exact final child result from a freshly restored, immutable image.
pub fn verify_archive_receipt(
    connection: &rusqlite::Connection,
    request: CellReceiptRequest,
    cell_sequence: u64,
    expected: &ArchiveWitness,
) -> Result<[u8; 32], ExecutionError> {
    let digest = command_request_digest(&request.input);
    if request.durability != Durability::S3
        || request.contract.kind != OperationKind::Command
        || digest != expected.request_sha256
    {
        return Err(ExecutionError::Invalid(
            "qualification archive receipt request",
        ));
    }
    let lookup = CommandRequest {
        id: request.id,
        operation: request.contract.operation,
        contract_digest: request.contract.digest,
        request_digest: digest,
        durability: request.durability,
        // The immutable lookup uses the stored retry deadline and never
        // allocates a new receipt.
        retry_until_ms: 0,
    };
    let limits = ExecutionLimits {
        max_result_bytes: 64 * 1024,
        ..ExecutionLimits::default()
    };
    let receipt =
        crate::raft::receipts::lookup_cell_identity(connection, &lookup, &limits, cell_sequence)?
            .ok_or(ExecutionError::Invalid(
            "qualification archive receipt missing",
        ))?;
    let result = Sha256::digest(receipt.result()).into();
    if receipt.minimum_durability() != Durability::S3
        || receipt.interruption().is_some()
        || receipt.final_request_identity() != Some((lookup.id, digest))
        || result != expected.result_sha256
    {
        return Err(ExecutionError::Invalid(
            "qualification archive receipt differs",
        ));
    }
    Ok(result)
}

#[cfg(test)]
#[path = "sql_reply_loss_probe_tests.rs"]
mod tests;
