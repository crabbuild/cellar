// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Private sequence reservation and retirement for exact dependent commands.

use super::*;
use crate::raft::cell_groups::cell_image_history_digest;
use crate::storage::raft_binding_recovery::{ClaimOutcome, Pending, ReceiptReference};
use cellule_logic::cell_group::CellHistory;
use serde::{Deserialize, Serialize};

pub(crate) const OPERATION: &str = "__sys_raft_binding_seal";
pub(crate) const RESERVE: &str = "__sys_raft_binding_reserve";
const MAX_INPUT: usize = 4096;
pub(crate) const MAX_PREPARE_READ: usize = 2048;
pub(crate) const MAX_PREPARE_WAIT_MS: u64 = 60_000;

/// Whether a system command only reserves or retires binding sequences. Its
/// rows are framework state that no application code reads.
pub(crate) fn maintains_bindings(operation: &str) -> bool {
    operation == OPERATION || operation == RESERVE
}

pub(crate) fn contract() -> OperationContract {
    OperationContract {
        operation: OPERATION.into(),
        kind: OperationKind::Command,
        digest: Sha256::digest(b"cellule-binding-sequence-retirement-consumed-1").into(),
    }
}

pub(crate) fn reservation_contract() -> OperationContract {
    OperationContract {
        operation: RESERVE.into(),
        kind: OperationKind::Command,
        digest: Sha256::digest(b"cellule-binding-reservation-due-index-1").into(),
    }
}

pub(crate) fn prepare_query_contract() -> OperationContract {
    OperationContract {
        operation: "__sys_raft_binding_prepare_read".into(),
        kind: OperationKind::Query,
        digest: Sha256::digest(b"cellule-binding-source-read-exact-reservation-1").into(),
    }
}

/// A source observation names both the original source intent and the exact
/// target request for which that intent is being read.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PrepareRead {
    pub intent: crate::storage::raft_binding_recovery::Claim,
    pub target: Request,
    pub target_schema: [u8; 32],
    pub deadline_unix_ms: u64,
    pub expected: ExpectedSourceDecision,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) enum ExpectedSourceDecision {
    Prepared,
    Aborted(ReceiptReference),
    Armed([u8; 32]),
    Retiring {
        arm: [u8; 32],
        claim: ReceiptReference,
    },
}

impl PrepareRead {
    pub(crate) fn from_pending(pending: &Pending) -> anyhow::Result<Self> {
        Ok(Self {
            intent: pending.claim_request(),
            target: Request::for_claim(pending, &pending.target_history()?)?,
            target_schema: pending.body.schema,
            deadline_unix_ms: pending.body.deadline_unix_ms,
            expected: ExpectedSourceDecision::Prepared,
        })
    }
}

/// The source authority selected by the target while it owns the reservation
/// turn. The query binds this history and schema to its authenticated route.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PrepareSource {
    pub cluster: [u8; 16],
    pub namespace: [u8; 16],
    pub cell: String,
    pub incarnation: [u8; 16],
    pub schema: [u8; 32],
    pub minimum: u8,
    pub request: PrepareRead,
}

impl PrepareSource {
    pub(crate) fn new(
        history: &CellHistory,
        schema: [u8; 32],
        minimum: u8,
        request: PrepareRead,
    ) -> Self {
        Self {
            cluster: history.cluster.bytes(),
            namespace: history.namespace.bytes(),
            cell: history.cell.as_str().into(),
            incarnation: history.incarnation.bytes(),
            schema,
            minimum,
            request,
        }
    }

    pub(crate) fn history(&self) -> anyhow::Result<CellHistory> {
        use cellule_logic::{
            cell_group::CellId,
            consensus::{ClusterId, IncarnationId, NamespaceId},
        };
        Ok(CellHistory {
            cluster: ClusterId::new(self.cluster)?,
            namespace: NamespaceId::new(self.namespace)?,
            cell: CellId::new(&self.cell)?,
            incarnation: IncarnationId::new(self.incarnation)?,
        })
    }

    pub(crate) fn abort_claim(&self) -> Option<&ReceiptReference> {
        match &self.request.expected {
            ExpectedSourceDecision::Aborted(reference)
                if self.matches_recovery_claim(reference, ClaimOutcome::AbortReservation) =>
            {
                Some(reference)
            }
            _ => None,
        }
    }

    pub(crate) fn retiring_claim(&self) -> Option<([u8; 32], &ReceiptReference)> {
        match &self.request.expected {
            ExpectedSourceDecision::Retiring { arm, claim }
                if *arm != [0; 32]
                    && self.matches_recovery_claim(claim, ClaimOutcome::RetireReservation) =>
            {
                Some((*arm, claim))
            }
            _ => None,
        }
    }

    fn matches_recovery_claim(&self, claim: &ReceiptReference, outcome: ClaimOutcome) -> bool {
        claim.outcome == outcome
            && !claim.candidate_lost
            && (1..=self.minimum).contains(&claim.durability)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum TargetRead {
    Retirement,
    Reservation,
    Abort,
    RetireReservation,
}

impl TargetRead {
    pub(crate) fn accepts_observation(self, outcome: &[u8]) -> bool {
        use crate::raft::receipts::BindingSettlementOutcome;

        match self {
            Self::Retirement => matches!(outcome, [1 | 2]),
            Self::Reservation => outcome == [1],
            Self::Abort => outcome == [BindingSettlementOutcome::AbortedBeforeArm as u8],
            Self::RetireReservation => {
                outcome == [BindingSettlementOutcome::Sealed as u8]
                    || outcome == [BindingSettlementOutcome::OriginalReceipt as u8]
                    || outcome == [BindingSettlementOutcome::Expired as u8]
                    || outcome == [BindingSettlementOutcome::Interrupted as u8]
            }
        }
    }

    pub(crate) fn accepts_command_proof(self) -> bool {
        matches!(self, Self::Retirement | Self::Reservation)
    }
}

/// One exact target operation retained across routing attempts.
#[derive(Clone)]
pub(crate) enum TargetOperation {
    Retire(Request),
    Reserve(Box<PrepareSource>),
    Abort(Box<PrepareSource>),
    RetireReservation(Box<PrepareSource>),
}

impl TargetOperation {
    pub(crate) fn request(&self) -> &Request {
        match self {
            Self::Retire(request) => request,
            Self::Reserve(source) | Self::Abort(source) | Self::RetireReservation(source) => {
                &source.request.target
            }
        }
    }

    pub(crate) fn kind(&self) -> TargetRead {
        match self {
            Self::Retire(_) => TargetRead::Retirement,
            Self::Reserve(_) => TargetRead::Reservation,
            Self::Abort(_) => TargetRead::Abort,
            Self::RetireReservation(_) => TargetRead::RetireReservation,
        }
    }

    /// Bind the reply to the exact action and its authority. A retry changes
    /// only transport metadata, which is outside this digest.
    pub(crate) fn proof_digest(&self) -> anyhow::Result<[u8; 32]> {
        let mut digest = Sha256::new();
        let encoded = match self {
            Self::Retire(request) => serde_json::to_vec(request)?,
            Self::Reserve(source) => serde_json::to_vec(source)?,
            Self::Abort(source) => {
                anyhow::ensure!(
                    source.abort_claim().is_some(),
                    CommandFailure::CommandConflict
                );
                digest.update(b"cellule-binding-abort-proof-1");
                serde_json::to_vec(source)?
            }
            Self::RetireReservation(source) => {
                anyhow::ensure!(
                    source.retiring_claim().is_some(),
                    CommandFailure::CommandConflict
                );
                digest.update(b"cellule-binding-retire-reservation-proof-1");
                serde_json::to_vec(source)?
            }
        };
        digest.update(encoded);
        Ok(digest.finalize().into())
    }
}

/// The proof is returned only after validating the operation, exact target
/// history, and achieved minimum on the local or authenticated peer path.
pub(crate) struct TargetReceipt {
    pub observation: crate::raft::version::CellVersionObservation,
    pub durability: Durability,
    pub kind: TargetRead,
    pub operation_digest: [u8; 32],
}

impl TargetReceipt {
    /// Bind the source arm to the exact authenticated reservation response.
    /// Persist the witness digest without the transport token's expiry time.
    pub(crate) fn arm_digest(&self, prepared: PrepareSource) -> anyhow::Result<[u8; 32]> {
        anyhow::ensure!(
            matches!(prepared.request.expected, ExpectedSourceDecision::Prepared)
                && self.kind == TargetRead::Reservation,
            CommandFailure::CommandConflict
        );
        let target = &prepared.request.target;
        target.check_target(&self.observation.version.history)?;
        anyhow::ensure!(
            self.durability
                >= crate::storage::raft_binding_recovery::durability(target.durability)?,
            CommandFailure::UnsupportedCapability
        );
        let operation_digest = TargetOperation::Reserve(Box::new(prepared)).proof_digest()?;
        anyhow::ensure!(
            self.operation_digest == operation_digest,
            CommandFailure::CommandConflict
        );
        let witness = &self.observation.witness;
        witness.validate(&self.observation.version.history)?;
        Ok(Sha256::new()
            .chain_update(b"cellule-binding-arm-1")
            .chain_update(operation_digest)
            .chain_update(self.observation.version.sequence.get().to_be_bytes())
            .chain_update(witness.group.group.bytes())
            .chain_update(witness.group.incarnation.bytes())
            .chain_update(witness.position.term.get().to_be_bytes())
            .chain_update(witness.position.index.get().to_be_bytes())
            .chain_update(witness.proposal.bytes())
            .chain_update([if self.durability == Durability::S3 {
                2
            } else {
                1
            }])
            .finalize()
            .into())
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ReservationRequest {
    pub target: Request,
    pub deadline_unix_ms: u64,
}

/// The owning binding adapter supplies the immutable original target identity.
/// Its maintenance deadline and retry horizon are independent of business expiry.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    pub format: u8,
    pub target_history: [u8; 32],
    /// Stable digest of the exact source intent and key. The target
    /// authenticates its retirement reply against this whole envelope.
    pub source_claim: [u8; 32],
    pub client: [u8; 16],
    pub sequence: u64,
    pub operation: String,
    pub contract: [u8; 32],
    pub request_digest: [u8; 32],
    pub durability: u8,
    pub retry_until_ms: u64,
}

impl Request {
    pub(crate) fn for_claim(pending: &Pending, target: &CellHistory) -> anyhow::Result<Self> {
        let body = &pending.body;
        anyhow::ensure!(
            body.cluster == target.cluster.bytes()
                && body.namespace == target.namespace.bytes()
                && body.cell == target.cell.as_str()
                && pending.selected.unwrap_or(body.candidate) == target.incarnation.bytes(),
            CommandFailure::WrongIncarnation
        );
        let claim = serde_json::to_vec(&pending.claim_request())?;
        Ok(Self {
            format: 1,
            target_history: cell_image_history_digest(target),
            source_claim: command_request_digest(&claim),
            client: body.child_client,
            sequence: body.child_sequence,
            operation: body.operation.clone(),
            contract: body.contract,
            request_digest: body.request_digest,
            durability: body.durability,
            retry_until_ms: body.retry_until_ms,
        })
    }

    pub(crate) fn check_target(&self, target: &CellHistory) -> Result<(), CommandFailure> {
        if self.target_history != cell_image_history_digest(target) {
            return Err(CommandFailure::WrongIncarnation);
        }
        Ok(())
    }

    pub(crate) fn original(
        &self,
        class: &RaftClass,
        target: &CellHistory,
    ) -> anyhow::Result<CommandRequest> {
        self.check_target(target)?;
        anyhow::ensure!(
            self.format == 1 && self.client.starts_with(b"RCB1") && self.operation.len() <= 128,
            CommandFailure::UnsupportedCapability
        );
        let contract = OperationContract {
            operation: self.operation.clone(),
            kind: OperationKind::Command,
            digest: self.contract,
        };
        if class.event_contract().as_ref() == Some(&contract) {
            class.validate_command_admission(&contract, CommandAdmission::Event)?;
        } else {
            class.validate_operation(&contract)?;
        }
        anyhow::ensure!(
            class.is_cell_rpc(&self.operation),
            CommandFailure::UnsupportedCapability
        );
        Ok(CommandRequest {
            id: CommandId::new(ClientId::new(self.client)?, self.sequence)?,
            operation: self.operation.clone(),
            contract_digest: self.contract,
            request_digest: self.request_digest,
            durability: crate::storage::raft_binding_recovery::durability(self.durability)?,
            retry_until_ms: self.retry_until_ms,
        })
    }
}

fn admitted_original(
    class: &RaftClass,
    target: &CellHistory,
    maintenance: CommandId,
    durability: Durability,
    request: &Request,
) -> anyhow::Result<(CommandRequest, [u8; 32])> {
    let original = request.original(class, target)?;
    anyhow::ensure!(
        durability >= original.durability,
        CommandFailure::UnsupportedCapability
    );
    anyhow::ensure!(
        original.id.client != maintenance.client,
        CommandFailure::CommandConflict
    );
    Ok((original, request.source_claim))
}

/// Stage a reservation under the ordinary system-command transaction. The
/// controller holds the target turn and proves the current source prepare
/// before starting this command. Its outer receipt proves the same commit as
/// the child's reserved slot and client floor.
pub(crate) fn reserve(
    class: &RaftClass,
    target: &CellHistory,
    maintenance: CommandId,
    durability: Durability,
    transaction: &CommandTransaction<'_>,
    input: &[u8],
    limits: ExecutionLimits,
) -> anyhow::Result<Vec<u8>> {
    anyhow::ensure!(input.len() <= MAX_INPUT, CommandFailure::Overloaded);
    let request: ReservationRequest = serde_json::from_slice(input)?;
    let (original, source_claim) =
        admitted_original(class, target, maintenance, durability, &request.target)?;
    let due = request.deadline_unix_ms.min(original.retry_until_ms);
    anyhow::ensure!(
        transaction.inputs().now_unix_millis < due,
        CommandFailure::CommandExpired
    );
    let connection = transaction.framework()?;
    let installed = receipts::reserve_binding_sequence(
        &connection,
        &original,
        source_claim,
        due,
        maintenance.client,
        &limits,
    )?;
    Ok(vec![u8::from(installed)])
}

pub(crate) fn execute(
    class: &RaftClass,
    target: &CellHistory,
    maintenance: CommandId,
    durability: Durability,
    transaction: &CommandTransaction<'_>,
    input: &[u8],
    limits: ExecutionLimits,
) -> anyhow::Result<Vec<u8>> {
    anyhow::ensure!(input.len() <= MAX_INPUT, CommandFailure::Overloaded);
    let request: Request = serde_json::from_slice(input)?;
    let (original, source_claim) =
        admitted_original(class, target, maintenance, durability, &request)?;
    let connection = transaction.framework()?;
    let state = receipts::seal_binding_sequence(
        &connection,
        &original,
        source_claim,
        maintenance.client,
        &limits,
    )?;
    // 1 reports the existing exact receipt. 2 reports only its replicated
    // expired-through floor. Normal lookup of a partial/sealed receipt stays unknown.
    Ok(vec![state as u8])
}

#[cfg(test)]
#[path = "binding_seal_tests.rs"]
mod tests;
