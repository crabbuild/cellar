// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Recovery operates on committed identities, never by replaying a native frame.

use super::{as_framework_sql, raft_bindings::IntentWire};
use crate::application::consensus::{
    command_request_digest, CellHistory, CommandFailure, Durability, GroupHistory,
};
use crate::raft::execution::CommandRequest;
use anyhow::{ensure, Result};
use cellar_logic::{
    cell_group::CellId,
    consensus::{ClusterId, GroupId, IncarnationId, NamespaceId},
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub(crate) const CLAIM: &str = "__sys_raft_binding_claim";
pub(crate) const CLAIM_CONTRACT_DOMAIN: &[u8] = b"cellar-binding-claim-reservation-state-1";
pub(crate) const SETTLE: &str = "__sys_raft_binding_settle";
pub(crate) const SETTLE_ABORT: &str = "__sys_raft_binding_settle_abort";
pub(crate) const SETTLE_ARMED: &str = "__sys_raft_binding_settle_armed";
pub(crate) const CONFIRM: &str = "__sys_raft_binding_confirm";
pub(crate) const MAX_METADATA: usize = 16 * 1024;
pub(super) const RECOVERY_REFERENCE_BYTES: usize = 35;
/// The extra byte pays for SQLite's packed phase 0/1 to phase 4 conversion.
pub(super) const RECOVERY_REFERENCE_SLOT: usize = RECOVERY_REFERENCE_BYTES + 1;

pub(crate) fn uses_reserved_receipt(operation: &str) -> bool {
    matches!(
        operation,
        CLAIM | SETTLE | SETTLE_ABORT | SETTLE_ARMED | CONFIRM
    )
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Key {
    pub client: [u8; 16],
    pub sequence: u64,
    pub ordinal: u64,
    pub fingerprint: [u8; 32],
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Pending {
    pub key: Key,
    pub body: IntentWire,
    pub selected: Option<[u8; 16]>,
    pub digest: [u8; 32],
    pub recovery: Option<RecoveryReceipt>,
    pub reservation_arm: Option<[u8; 32]>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum RecoveryReceipt {
    Claim(ReceiptReference),
    Settlement(ReceiptReference),
}

/// An exact private maintenance receipt, never a target business retry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ReceiptReference {
    pub client: [u8; 16],
    pub sequence: u64,
    pub retry_until_ms: u64,
    pub durability: u8,
    pub candidate_lost: bool,
    pub outcome: ClaimOutcome,
}

impl ReceiptReference {
    fn new(request: &CommandRequest, candidate_lost: bool, outcome: ClaimOutcome) -> Self {
        Self {
            client: request.id.client.bytes(),
            sequence: request.id.sequence(),
            retry_until_ms: request.retry_until_ms,
            durability: match request.durability {
                Durability::Quorum => 1,
                Durability::S3 => 2,
            },
            candidate_lost,
            outcome,
        }
    }

    fn encode_storage(&self) -> [u8; RECOVERY_REFERENCE_SLOT] {
        let mut encoded = [0; RECOVERY_REFERENCE_SLOT];
        encoded[..16].copy_from_slice(&self.client);
        encoded[16..24].copy_from_slice(&self.sequence.to_be_bytes());
        encoded[24..32].copy_from_slice(&self.retry_until_ms.to_be_bytes());
        encoded[32] = self.durability;
        encoded[33] = u8::from(self.candidate_lost);
        encoded[34] = self.outcome as u8;
        encoded
    }

    fn decode_storage(bytes: &[u8]) -> Result<Self> {
        let (packed, pad) = bytes
            .split_first_chunk::<RECOVERY_REFERENCE_BYTES>()
            .ok_or(CommandFailure::CorruptState)?;
        ensure!(matches!(pad, [] | [0]), CommandFailure::CorruptState);
        let candidate_lost = match packed[33] {
            0 => false,
            1 => true,
            _ => anyhow::bail!(CommandFailure::CorruptState),
        };
        let outcome = ClaimOutcome::from_result(&packed[34..])
            .filter(|outcome| *outcome != ClaimOutcome::Gone)
            .ok_or(CommandFailure::CorruptState)?;
        Ok(Self {
            client: packed[..16].try_into()?,
            sequence: u64::from_be_bytes(packed[16..24].try_into()?),
            retry_until_ms: u64::from_be_bytes(packed[24..32].try_into()?),
            durability: packed[32],
            candidate_lost,
            outcome,
        })
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Confirmation {
    pub key: Key,
    pub digest: [u8; 32],
    pub receipt: ReceiptReference,
}

impl Pending {
    pub fn minimum(&self) -> Result<Durability> {
        durability(self.body.source_durability)
    }

    pub(crate) fn claim_request(&self) -> Claim {
        Claim {
            key: self.key.clone(),
            digest: self.digest,
        }
    }

    pub(crate) fn target_history(&self) -> Result<CellHistory> {
        Ok(CellHistory {
            cluster: ClusterId::new(self.body.cluster)?,
            namespace: NamespaceId::new(self.body.namespace)?,
            cell: CellId::new(&self.body.cell)?,
            incarnation: IncarnationId::new(self.selected.unwrap_or(self.body.candidate))?,
        })
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Claim {
    key: Key,
    digest: [u8; 32],
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SourceDecision {
    Prepared,
    ReservationOpen,
    Armed([u8; 32]),
    Claimed(ReceiptReference),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum ClaimOutcome {
    Gone = 0,
    RetireChild = 1,
    /// No authority to reserve or dispatch this child's identity was published.
    BeforeDispatch = 2,
    /// A reservation may exist, but the source claim excluded an arm.
    AbortReservation = 3,
    /// The source advanced the sequence under a verified target reservation.
    RetireReservation = 4,
}

impl ClaimOutcome {
    pub(crate) fn settlement_operation(self) -> &'static str {
        match self {
            Self::AbortReservation => SETTLE_ABORT,
            Self::RetireReservation => SETTLE_ARMED,
            _ => SETTLE,
        }
    }

    pub(crate) fn from_result(result: &[u8]) -> Option<Self> {
        match result {
            [0] => Some(Self::Gone),
            [1] => Some(Self::RetireChild),
            [2] => Some(Self::BeforeDispatch),
            [3] => Some(Self::AbortReservation),
            [4] => Some(Self::RetireReservation),
            _ => None,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Settlement {
    pub key: Key,
    pub digest: [u8; 32],
    /// The target proved a different creation already owns this logical name.
    /// Only an unselected, provisional candidate counter can be discarded.
    pub candidate_lost: bool,
}

#[derive(Clone, Copy)]
pub(crate) struct Origin {
    pub group: GroupHistory,
    pub term: u64,
}

pub(crate) fn durability(value: u8) -> Result<Durability> {
    match value {
        1 => Ok(Durability::Quorum),
        2 => Ok(Durability::S3),
        _ => anyhow::bail!(CommandFailure::CorruptState),
    }
}

fn present(connection: &Connection) -> Result<bool> {
    Ok(connection.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='__sys_raft_binding_intents')", [], |row| row.get(0))?)
}

/// Each unresolved intent reserves its remaining source transitions. A claim
/// or settlement consumes one reservation and pins its own durable receipt.
pub(crate) fn reserved_slots(connection: &Connection) -> Result<usize> {
    as_framework_sql(|| {
        if !present(connection)? {
            return Ok(0);
        }
        Ok(connection.query_row(
            "SELECT coalesce(sum(CASE phase WHEN 4 THEN 2 WHEN 5 THEN 1 ELSE 3 END),0)
             FROM __sys_raft_binding_intents WHERE phase!=3",
            [],
            |row| row.get(0),
        )?)
    })
}

pub(super) fn read(connection: &Connection, key: &Key) -> Result<Option<(Pending, u8)>> {
    let row = connection.query_row(
        "SELECT format,fingerprint,CASE WHEN typeof(body)='blob' AND length(body)<=?4 THEN body ELSE NULL END,phase,selected,CASE WHEN typeof(recovery_receipt)='blob' AND length(recovery_receipt) BETWEEN ?5 AND ?6 THEN recovery_receipt ELSE X'' END,
            CASE WHEN reservation_arm IS NULL THEN NULL WHEN typeof(reservation_arm)='blob' AND length(reservation_arm)=32 THEN reservation_arm ELSE X'' END
         FROM __sys_raft_binding_intents WHERE parent_client=?1 AND parent_sequence=?2 AND ordinal=?3",
        params![key.client.as_slice(),key.sequence.to_be_bytes().as_slice(),key.ordinal.to_be_bytes().as_slice(),MAX_METADATA,RECOVERY_REFERENCE_BYTES,RECOVERY_REFERENCE_SLOT],
        |row| Ok((row.get::<_,u8>(0)?,row.get::<_,Vec<u8>>(1)?,row.get::<_,Vec<u8>>(2)?,row.get::<_,u8>(3)?,row.get::<_,Option<Vec<u8>>>(4)?,row.get::<_,Vec<u8>>(5)?,row.get::<_,Option<Vec<u8>>>(6)?)),
    ).optional()?;
    let Some((format, fingerprint, bytes, phase, selected, recovery, reservation_arm)) = row else {
        return Ok(None);
    };
    ensure!(
        format == 1
            && fingerprint.as_slice() == key.fingerprint
            && phase <= super::raft_bindings::MAX_INTENT_PHASE,
        CommandFailure::CorruptState
    );
    let body: IntentWire = serde_json::from_slice(&bytes)?;
    ensure!(
        body.lane < 64
            && body.serial != 0
            && body.child_sequence != 0
            && body.child_client.starts_with(b"RCB1")
            && body.cell.len() <= 1024
            && body.operation.len() <= 128,
        CommandFailure::CorruptState
    );
    GroupId::new(body.source_group)?;
    IncarnationId::new(body.source_group_incarnation)?;
    IncarnationId::new(body.candidate)?;
    durability(body.durability)?;
    ensure!(
        body.schema != [0; 32] && body.contract != [0; 32],
        CommandFailure::CorruptState
    );
    let selected = selected
        .map(|bytes| {
            bytes
                .try_into()
                .map_err(|_| anyhow::anyhow!(CommandFailure::CorruptState))
        })
        .transpose()?;
    let recovery = match phase {
        4 | 5 => {
            let reference = ReceiptReference::decode_storage(&recovery)?;
            cellar_logic::consensus::ClientId::new(reference.client)?;
            ensure!(
                durability(reference.durability)? >= durability(body.source_durability)?,
                CommandFailure::CorruptState
            );
            ensure!(
                reference.sequence != 0
                    && reference.retry_until_ms != 0
                    && (!reference.candidate_lost
                        || reference.outcome == ClaimOutcome::RetireChild),
                CommandFailure::CorruptState
            );
            Some(if phase == 4 {
                ensure!(!reference.candidate_lost, CommandFailure::CorruptState);
                RecoveryReceipt::Claim(reference)
            } else {
                RecoveryReceipt::Settlement(reference)
            })
        }
        _ if recovery.as_slice() == [0; RECOVERY_REFERENCE_SLOT] => None,
        _ => anyhow::bail!(CommandFailure::CorruptState),
    };
    let outcome = recovery.as_ref().map(|receipt| match receipt {
        RecoveryReceipt::Claim(reference) | RecoveryReceipt::Settlement(reference) => {
            reference.outcome
        }
    });
    let unarmed_reservation = phase == 7 || outcome == Some(ClaimOutcome::AbortReservation);
    let armed = phase == 8 || outcome == Some(ClaimOutcome::RetireReservation);
    let reservation_arm = match (unarmed_reservation, armed, reservation_arm) {
        (true, false, Some(bytes)) if selected.is_some() && bytes.as_slice() == [0; 32] => None,
        (false, true, Some(bytes)) if selected.is_some() && bytes.as_slice() != [0; 32] => Some(
            bytes
                .try_into()
                .map_err(|_| anyhow::anyhow!(CommandFailure::CorruptState))?,
        ),
        (false, false, None) => None,
        _ => anyhow::bail!(CommandFailure::CorruptState),
    };
    let mut hash = Sha256::new();
    hash.update(bytes);
    hash.update([u8::from(selected.is_some())]);
    if let Some(selected) = selected {
        hash.update(selected);
    }
    let pending = Pending {
        key: key.clone(),
        body,
        selected,
        digest: hash.finalize().into(),
        recovery,
        reservation_arm,
    };
    if phase == 7 {
        super::raft_bindings::reserved_destination(
            connection,
            &pending.body,
            &pending.target_history()?,
        )?;
    }
    Ok(Some((pending, phase)))
}

/// One indexed due row. The intent carries the original request digest.
pub(crate) fn due(connection: &Connection, now: u64) -> Result<Option<Pending>> {
    as_framework_sql(|| {
        if !present(connection)? {
            return Ok(None);
        }
        let key=connection.query_row(
            "SELECT parent_client,parent_sequence,ordinal,fingerprint FROM __sys_raft_binding_intents WHERE next_at<=?1 AND phase!=3 ORDER BY next_at,parent_client,parent_sequence,ordinal LIMIT 1",
            [now.min(i64::MAX as u64)], |row| Ok((row.get::<_,Vec<u8>>(0)?,row.get::<_,Vec<u8>>(1)?,row.get::<_,Vec<u8>>(2)?,row.get::<_,Vec<u8>>(3)?)),
        ).optional()?;
        let Some((client, sequence, ordinal, fingerprint)) = key else {
            return Ok(None);
        };
        let key = Key {
            client: client
                .try_into()
                .map_err(|_| anyhow::anyhow!(CommandFailure::CorruptState))?,
            sequence: u64::from_be_bytes(
                sequence
                    .try_into()
                    .map_err(|_| anyhow::anyhow!(CommandFailure::CorruptState))?,
            ),
            ordinal: u64::from_be_bytes(
                ordinal
                    .try_into()
                    .map_err(|_| anyhow::anyhow!(CommandFailure::CorruptState))?,
            ),
            fingerprint: fingerprint
                .try_into()
                .map_err(|_| anyhow::anyhow!(CommandFailure::CorruptState))?,
        };
        Ok(read(connection, &key)?.map(|(pending, _)| pending))
    })
}

pub(crate) fn validate_source(
    pending: &Pending,
    history: &CellHistory,
    origin: Origin,
    policy: Durability,
) -> Result<()> {
    let body = &pending.body;
    ensure!(
        body.epoch == history.incarnation.bytes()
            && body.source_cluster == history.cluster.bytes()
            && body.source_namespace == history.namespace.bytes()
            && origin.group.same_namespace(history),
        CommandFailure::WrongIncarnation
    );
    ensure!(
        body.source_term != 0 && origin.term != 0,
        CommandFailure::CorruptState
    );
    if body.source_group == origin.group.group.bytes()
        && body.source_group_incarnation == origin.group.incarnation.bytes()
    {
        ensure!(origin.term >= body.source_term, CommandFailure::Unavailable);
    }
    ensure!(
        policy >= pending.minimum()?,
        CommandFailure::UnsupportedCapability
    );
    Ok(())
}

/// Inspect an exact intent on the caller's selected source image. A positive
/// decision describes that image. The read owner establishes its freshness,
/// achieved durability, and authority to pass the decision to another group.
pub(crate) fn observe_source_decision(
    connection: &Connection,
    history: &CellHistory,
    origin: Origin,
    now: u64,
    policy: Durability,
    request: &Claim,
) -> Result<Option<SourceDecision>> {
    Ok(
        read_source_decision(connection, history, origin, now, policy, request)?
            .map(|(_, decision)| decision),
    )
}

/// Prove the exact source decision for the original target request. Only a
/// retained pre-arm claim may authorize cancelling a tentative reservation.
pub(crate) fn observe_target_source(
    connection: &Connection,
    history: &CellHistory,
    origin: Origin,
    now: u64,
    policy: Durability,
    request: &crate::raft::execution::binding_seal::PrepareRead,
) -> Result<bool> {
    use crate::raft::execution::binding_seal::ExpectedSourceDecision as Expected;
    let Some((pending, decision)) =
        read_source_decision(connection, history, origin, now, policy, &request.intent)?
    else {
        return Ok(false);
    };
    let original = crate::raft::execution::binding_seal::PrepareRead::from_pending(&pending)?;
    if original.target != request.target
        || original.target_schema != request.target_schema
        || original.deadline_unix_ms != request.deadline_unix_ms
    {
        return Ok(false);
    }
    match (decision, &request.expected) {
        (SourceDecision::ReservationOpen, Expected::Prepared) => Ok(true),
        (SourceDecision::Armed(arm), Expected::Armed(expected)) => Ok(&arm == expected),
        (SourceDecision::Claimed(reference), Expected::Aborted(expected))
            if &reference == expected && reference.outcome == ClaimOutcome::AbortReservation =>
        {
            Ok(policy >= durability(reference.durability)?)
        }
        (SourceDecision::Claimed(reference), Expected::Retiring { arm, claim })
            if &reference == claim
                && reference.outcome == ClaimOutcome::RetireReservation
                && pending.reservation_arm.as_ref() == Some(arm) =>
        {
            Ok(policy >= durability(reference.durability)?)
        }
        _ => Ok(false),
    }
}

fn read_source_decision(
    connection: &Connection,
    history: &CellHistory,
    origin: Origin,
    now: u64,
    policy: Durability,
    request: &Claim,
) -> Result<Option<(Pending, SourceDecision)>> {
    as_framework_sql(|| {
        if !present(connection)? {
            return Ok(None);
        }
        let Some((pending, phase)) = read(connection, &request.key)? else {
            return Ok(None);
        };
        if pending.digest != request.digest {
            return Ok(None);
        }
        validate_source(&pending, history, origin, policy)?;
        let decision = match (phase, &pending.recovery) {
            (0 | 2, None)
                if now < pending.body.deadline_unix_ms && now < pending.body.retry_until_ms =>
            {
                ensure!(
                    (phase == 2) == pending.selected.is_some(),
                    CommandFailure::CorruptState
                );
                SourceDecision::Prepared
            }
            (7, None)
                if now < pending.body.deadline_unix_ms && now < pending.body.retry_until_ms =>
            {
                SourceDecision::ReservationOpen
            }
            (8, None)
                if now < pending.body.deadline_unix_ms && now < pending.body.retry_until_ms =>
            {
                SourceDecision::Armed(
                    pending
                        .reservation_arm
                        .ok_or(CommandFailure::CorruptState)?,
                )
            }
            (4, Some(RecoveryReceipt::Claim(reference))) => {
                SourceDecision::Claimed(reference.clone())
            }
            _ => return Ok(None),
        };
        let body = &pending.body;
        let busy = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM __sys_raft_binding_lanes
             WHERE epoch=?1 AND lane=?2 AND sequence=?3 AND busy=1)",
            params![
                body.epoch.as_slice(),
                body.lane,
                body.serial.to_be_bytes().as_slice()
            ],
            |row| row.get::<_, bool>(0),
        )?;
        ensure!(busy, CommandFailure::CorruptState);
        Ok(Some((pending, decision)))
    })
}

/// Called by a private system command only after the SQL worker has excluded
/// every same-cell live/parked frame. The resulting receipt must be proven at
/// the original source minimum before target retirement can begin.
pub(crate) fn claim(
    connection: &Connection,
    history: &CellHistory,
    origin: Origin,
    now: u64,
    claim: &Claim,
    request: &CommandRequest,
) -> Result<ClaimOutcome> {
    as_framework_sql(|| {
        ensure!(!connection.is_autocommit(), CommandFailure::CorruptState);
        let key = &claim.key;
        let Some((pending, phase)) = read(connection, key)? else {
            return Ok(ClaimOutcome::Gone);
        };
        validate_source(&pending, history, origin, request.durability)?;
        if matches!(phase, 3 | 5) {
            // Only receipt confirmation may retire this row. A stale claim
            // must not erase the durable rediscovery obligation.
            return Ok(ClaimOutcome::Gone);
        }
        ensure!(
            now >= pending.body.deadline_unix_ms,
            CommandFailure::Unavailable
        );
        ensure!(
            matches!(phase, 0 | 1 | 2 | 6 | 7 | 8)
                && request.operation == CLAIM
                && pending.digest == claim.digest,
            CommandFailure::CommandConflict
        );
        let outcome = match phase {
            0 | 2 => ClaimOutcome::BeforeDispatch,
            7 => ClaimOutcome::AbortReservation,
            8 => ClaimOutcome::RetireReservation,
            _ => ClaimOutcome::RetireChild,
        };
        let reference = ReceiptReference::new(request, false, outcome);
        let encoded = reference.encode_storage();
        let width = if matches!(phase, 0 | 1) {
            RECOVERY_REFERENCE_BYTES
        } else {
            RECOVERY_REFERENCE_SLOT
        };
        // The reference absorbs any packed phase growth on this row. Keep an
        // unarmed reservation's zero witness bytes until confirmation.
        let changed=connection.execute(
            "UPDATE __sys_raft_binding_intents SET phase=4,recovery_receipt=?5
             WHERE parent_client=?1 AND parent_sequence=?2 AND ordinal=?3 AND fingerprint=?4 AND format=1 AND phase=?6",
            params![key.client.as_slice(),key.sequence.to_be_bytes().as_slice(),key.ordinal.to_be_bytes().as_slice(),key.fingerprint.as_slice(),&encoded[..width],phase],
        )?;
        ensure!(changed == 1, CommandFailure::CorruptState);
        Ok(outcome)
    })
}

/// A new phase-5 reference needs the pin on its ordinary command receipt.
/// Absent or already settled intents have no new pin to install.
pub(crate) fn settle(
    connection: &Connection,
    history: &CellHistory,
    origin: Origin,
    policy: Durability,
    settlement: &Settlement,
    request: &CommandRequest,
) -> Result<bool> {
    as_framework_sql(|| {
        ensure!(!connection.is_autocommit(), CommandFailure::CorruptState);
        let Some((pending, phase)) = read(connection, &settlement.key)? else {
            return Ok(false);
        };
        validate_source(&pending, history, origin, policy)?;
        ensure!(
            matches!(phase, 4 | 5) && pending.digest == settlement.digest,
            CommandFailure::CommandConflict
        );
        let outcome = match &pending.recovery {
            Some(RecoveryReceipt::Claim(reference) | RecoveryReceipt::Settlement(reference)) => {
                reference.outcome
            }
            None => anyhow::bail!(CommandFailure::CorruptState),
        };
        ensure!(
            request.operation == outcome.settlement_operation()
                && request.durability >= policy
                && (!settlement.candidate_lost || outcome == ClaimOutcome::RetireChild),
            CommandFailure::CommandConflict
        );
        let reference = ReceiptReference::new(request, settlement.candidate_lost, outcome);
        if phase == 5 {
            ensure!(
                pending.recovery == Some(RecoveryReceipt::Settlement(reference)),
                CommandFailure::CommandConflict
            );
            return Ok(false);
        }
        let Some(RecoveryReceipt::Claim(prior)) = &pending.recovery else {
            anyhow::bail!(CommandFailure::CorruptState);
        };
        let body = &pending.body;
        if outcome == ClaimOutcome::AbortReservation {
            super::raft_bindings::reserved_destination(
                connection,
                body,
                &pending.target_history()?,
            )?
            .release_unarmed(connection)?;
        }
        if settlement.candidate_lost {
            ensure!(
                body.enroll && pending.selected.is_none() && body.child_sequence == 1,
                CommandFailure::CommandConflict
            );
            let count=connection.execute("DELETE FROM __sys_raft_binding_sequences WHERE epoch=?1 AND lane=?2 AND cluster=?3 AND namespace=?4 AND cell=?5 AND incarnation=?6 AND sequence=?7",params![body.epoch.as_slice(),body.lane,body.cluster.as_slice(),body.namespace.as_slice(),body.cell,body.candidate.as_slice(),1_u64.to_be_bytes().as_slice()])?;
            ensure!(count == 1, CommandFailure::CorruptState);
        }
        let count=connection.execute("UPDATE __sys_raft_binding_lanes SET busy=0 WHERE epoch=?1 AND lane=?2 AND sequence=?3 AND busy=1",params![body.epoch.as_slice(),body.lane,body.serial.to_be_bytes().as_slice()])?;
        ensure!(count == 1, CommandFailure::CorruptState);
        // Quorum commitment can precede the required S3 response. Retain a
        // bounded, payload-free confirmation obligation across that loss.
        let encoded = reference.encode_storage();
        let count=connection.execute(
            "UPDATE __sys_raft_binding_intents SET phase=5,recovery_receipt=substr(?5,1,length(recovery_receipt))
             WHERE parent_client=?1 AND parent_sequence=?2 AND ordinal=?3 AND fingerprint=?4 AND phase=4",
            params![settlement.key.client.as_slice(),settlement.key.sequence.to_be_bytes().as_slice(),settlement.key.ordinal.to_be_bytes().as_slice(),settlement.key.fingerprint.as_slice(),encoded.as_slice()],
        )?;
        ensure!(count == 1, CommandFailure::CorruptState);
        crate::raft::receipts::release_binding_recovery_pin(
            connection,
            prior,
            CLAIM,
            command_request_digest(&serde_json::to_vec(&pending.claim_request())?),
            prior.outcome as u8,
        )?;
        Ok(true)
    })
}

/// The owning adapter must independently prove the referenced receipt first.
/// Cleanup never changes a lane, which may already have a newer reservation.
pub(crate) fn confirm(
    connection: &Connection,
    history: &CellHistory,
    origin: Origin,
    policy: Durability,
    confirmation: &Confirmation,
) -> Result<()> {
    as_framework_sql(|| {
        ensure!(!connection.is_autocommit(), CommandFailure::CorruptState);
        let Some((pending, phase)) = read(connection, &confirmation.key)? else {
            return Ok(());
        };
        validate_source(&pending, history, origin, policy)?;
        ensure!(
            phase == 5
                && pending.digest == confirmation.digest
                && matches!(pending.recovery, Some(RecoveryReceipt::Settlement(ref receipt)) if receipt == &confirmation.receipt),
            CommandFailure::CommandConflict
        );
        let settlement = Settlement {
            key: confirmation.key.clone(),
            digest: confirmation.digest,
            candidate_lost: confirmation.receipt.candidate_lost,
        };
        crate::raft::receipts::release_binding_recovery_pin(
            connection,
            &confirmation.receipt,
            confirmation.receipt.outcome.settlement_operation(),
            command_request_digest(&serde_json::to_vec(&settlement)?),
            1,
        )?;
        remove(connection, &confirmation.key)
    })
}

fn remove(connection: &Connection, key: &Key) -> Result<()> {
    let count=connection.execute("DELETE FROM __sys_raft_binding_intents WHERE parent_client=?1 AND parent_sequence=?2 AND ordinal=?3 AND fingerprint=?4 AND format=1",params![key.client.as_slice(),key.sequence.to_be_bytes().as_slice(),key.ordinal.to_be_bytes().as_slice(),key.fingerprint.as_slice()])?;
    ensure!(count == 1, CommandFailure::CorruptState);
    Ok(())
}

#[cfg(test)]
#[path = "raft_binding_recovery_tests.rs"]
mod tests;
