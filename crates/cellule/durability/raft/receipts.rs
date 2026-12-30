// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Replicated receipt and non-reusable client-sequence floors.

use super::execution::{
    storage, CommandRequest, ExecutionError, ExecutionLimits, RpcReceiptState, StoredReceipt,
};
use super::source_receipt_bank;
use crate::storage::CachedSql;
use cellule_logic::consensus::{ClientId, CommandFailure, CommandId, Durability};
use rusqlite::{params, Connection, OptionalExtension};

#[cfg(test)]
#[path = "receipts_tests.rs"]
mod tests;

pub(crate) const SETTLE_INVOCATION: &str = "__sys_raft_invocation_settle";

/// Stateless calls share one client and mint their own time-ordered sequences.
/// That stream has gaps: only a retained receipt or the expired floor settles a
/// sequence. Every other client is one caller's contiguous stream.
pub(super) fn stateless(client: ClientId) -> bool {
    client == crate::application::consensus::sql_ingress_identity::client()
}

// Erase the 32-byte tentative claim on entry. In SQLite's current file format,
// changing owner 4 to 1 also frees one packed byte, so replace both with 33
// zero bytes. They survive running checkpoints and interruption.
const ENTERED_BINDING_RESERVATION: [u8; 33] = [0; 33];

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct InvocationSettlement {
    client: [u8; 16],
    sequence: u64,
    step: u64,
    due: u64,
}

impl InvocationSettlement {
    fn command(self) -> anyhow::Result<CommandId> {
        Ok(CommandId::new(ClientId::new(self.client)?, self.sequence)?)
    }

    fn interrupted_checkpoint(self) -> [u8; 16] {
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&self.step.to_be_bytes());
        bytes[8..].copy_from_slice(&self.due.to_be_bytes());
        bytes
    }
}

/// Original receipt identity and state, without loading the business result.
struct ReceiptMetadata {
    request: CommandRequest,
    owner: i64,
    step: Option<Vec<u8>>,
    due: Option<u64>,
    result_size: u64,
    binding_reservation: Option<Vec<u8>>,
}

enum InvocationObservation {
    Retained(Box<ReceiptMetadata>),
    Expired,
    Absent,
}

fn observe_invocation(
    connection: &Connection,
    id: CommandId,
) -> Result<InvocationObservation, ExecutionError> {
    if !has_table(connection, "__sys_raft_receipts").map_err(storage)? {
        return Ok(InvocationObservation::Absent);
    }
    let (last, floor) = client(connection, id.client)?.unwrap_or((0, 0));
    if id.sequence() <= floor {
        return Ok(InvocationObservation::Expired);
    }
    let stateless = stateless(id.client);
    if id.sequence() > last && !stateless {
        return Ok(InvocationObservation::Absent);
    }
    match read_receipt_metadata(connection, id)? {
        Some(receipt) => Ok(InvocationObservation::Retained(Box::new(receipt))),
        None if stateless => Ok(InvocationObservation::Absent),
        None => Err(corrupt()),
    }
}

fn read_receipt_metadata(
    connection: &Connection,
    id: CommandId,
) -> Result<Option<ReceiptMetadata>, ExecutionError> {
    if let Some(receipt) = source_receipt_bank::read(connection, id)? {
        return Ok(Some(ReceiptMetadata {
            request: CommandRequest {
                id,
                operation: receipt.operation.into(),
                contract_digest: receipt.contract_digest,
                request_digest: receipt.request_digest,
                durability: receipt.durability,
                retry_until_ms: receipt.retry_until_ms,
            },
            owner: 0,
            step: None,
            due: None,
            result_size: 1,
            binding_reservation: None,
        }));
    }
    let row = connection.cached_row(
        "SELECT operation,contract_digest,request_digest,minimum_durability,retry_until,rpc_owner,rpc_step,rpc_due,
                CASE WHEN typeof(result)='blob' THEN length(result) ELSE -1 END,binding_reservation
         FROM __sys_raft_receipts WHERE client_id=?1 AND sequence=?2",
        params![id.client.bytes().as_slice(), id.sequence().to_be_bytes().as_slice()],
        |row| Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?, row.get::<_, Vec<u8>>(2)?,
             row.get::<_, i64>(3)?, row.get::<_, Vec<u8>>(4)?, row.get::<_, i64>(5)?,
             row.get::<_, Option<Vec<u8>>>(6)?, row.get::<_, Option<[u8; 8]>>(7)?, row.get::<_, i64>(8)?,
             row.get::<_, Option<Vec<u8>>>(9)?)),
    ).optional().map_err(storage)?;
    let Some((
        operation,
        contract,
        input,
        durability_code,
        retry_until,
        owner,
        step,
        due,
        result_size,
        binding_reservation,
    )) = row
    else {
        return Ok(None);
    };
    if operation.is_empty() || operation.len() > 128 {
        return Err(corrupt());
    }
    Ok(Some(ReceiptMetadata {
        request: CommandRequest {
            id,
            operation,
            contract_digest: digest(contract)?,
            request_digest: digest(input)?,
            durability: durability(durability_code)?,
            retry_until_ms: number(retry_until)?,
        },
        owner,
        step,
        due: due.map(decode_due).transpose()?,
        result_size: u64::try_from(result_size).map_err(|_| corrupt())?,
        binding_reservation,
    }))
}

fn has_table(connection: &Connection, name: &str) -> rusqlite::Result<bool> {
    connection.cached_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)",
        [name],
        |row| row.get(0),
    )
}

pub(super) fn invocation_summary(
    connection: &Connection,
    limit: usize,
) -> Result<(u64, Option<u64>), ExecutionError> {
    if !has_table(connection, "__sys_raft_receipts").map_err(storage)? {
        return Ok((0, None));
    }
    // The schema requires a due key for both unfinished and tentative rows.
    // Only the former count as active owners.
    let (count, due, invalid): (u64, Option<[u8; 8]>, u64) = connection
        .cached_row(
            "SELECT count(*),min(due),count(*)-count(due)
         FROM (SELECT CASE WHEN typeof(rpc_due)='blob' AND length(rpc_due)=8
                           AND rpc_due>X'0000000000000000' AND rpc_due<X'8000000000000000'
                           THEN rpc_due END AS due
               FROM __sys_raft_receipts
               WHERE rpc_owner=1 AND rpc_due IS NOT NULL ORDER BY rpc_due LIMIT +?1)",
            [limit.saturating_add(1)],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .map_err(storage)?;
    if count > limit as u64 || invalid != 0 {
        return Err(ExecutionError::Invalid("unfinished invocation summary"));
    }
    Ok((count, due.map(decode_due).transpose()?))
}

fn durability(value: i64) -> Result<Durability, ExecutionError> {
    match value {
        0 => Ok(Durability::Quorum),
        1 => Ok(Durability::S3),
        _ => Err(corrupt()),
    }
}

pub(super) fn due_invocation(
    connection: &Connection,
    now: u64,
) -> anyhow::Result<Option<(InvocationSettlement, Durability)>> {
    let filter = if has_table(connection, "__sys_raft_binding_intents")? {
        "AND NOT EXISTS (SELECT 1 FROM __sys_raft_binding_intents AS b WHERE
          b.parent_client=r.client_id AND b.parent_sequence=r.sequence AND (b.phase!=3 OR b.format!=1))"
    } else {
        ""
    };
    let sql = format!(
        "SELECT r.client_id,r.sequence,r.rpc_step,r.rpc_due,r.minimum_durability
         FROM __sys_raft_receipts AS r
         WHERE r.rpc_owner=1 AND r.rpc_due<=?1 {filter}
         ORDER BY r.rpc_due,r.client_id,r.sequence LIMIT 1"
    );
    let mut rows = connection.prepare(&sql)?;
    let mut rows = rows.query([now.to_be_bytes().as_slice()])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let client = row
        .get::<_, Vec<u8>>(0)?
        .try_into()
        .map_err(|_| corrupt())?;
    let sequence = number(row.get::<_, [u8; 8]>(1)?)?;
    CommandId::new(ClientId::new(client)?, sequence)?;
    Ok(Some((
        InvocationSettlement {
            client,
            sequence,
            step: number(row.get::<_, [u8; 8]>(2)?)?,
            due: decode_due(row.get::<_, [u8; 8]>(3)?)?,
        },
        durability(row.get(4)?)?,
    )))
}

pub(crate) fn settle_invocation(
    connection: &Connection,
    settlement: InvocationSettlement,
    minimum: Durability,
    now: u64,
) -> anyhow::Result<bool> {
    anyhow::ensure!(!connection.is_autocommit(), CommandFailure::CorruptState);
    let Some(staged) = stage_invocation_expiry(connection, settlement, minimum, now)? else {
        return Ok(false);
    };
    staged.apply(connection, now)
}

/// One observed due checkpoint, bound to its full original receipt identity.
/// A caller must still exclude the live writer before using the mutation.
#[derive(Clone)]
pub(crate) struct StagedInvocationExpiry {
    selection: InvocationSettlement,
    original: CommandRequest,
}

pub(super) fn stage_invocation_expiry(
    connection: &Connection,
    settlement: InvocationSettlement,
    minimum: Durability,
    now: u64,
) -> anyhow::Result<Option<StagedInvocationExpiry>> {
    let parent = settlement.command()?;
    if settlement.due == 0 || settlement.due > now || settlement.step == 0 {
        return Ok(None);
    }
    let InvocationObservation::Retained(observed) = observe_invocation(connection, parent)? else {
        return Ok(None);
    };
    let state = rpc_state(
        observed.owner,
        observed.step,
        observed.due,
        observed.result_size == 0,
    )?;
    if state
        != (RpcReceiptState::Unfinished {
            step: settlement.step,
            due: settlement.due,
        })
    {
        return Ok(None);
    }
    anyhow::ensure!(
        minimum >= observed.request.durability,
        CommandFailure::UnsupportedCapability
    );
    Ok(Some(StagedInvocationExpiry {
        selection: settlement,
        original: observed.request,
    }))
}

impl StagedInvocationExpiry {
    pub(crate) fn original(&self) -> &CommandRequest {
        &self.original
    }

    pub(crate) fn observe(
        &self,
        connection: &Connection,
    ) -> Result<Option<BindingSettlementOutcome>, ExecutionError> {
        use BindingSettlementOutcome as Outcome;

        let row = match observe_invocation(connection, self.original.id)? {
            InvocationObservation::Retained(row) => row,
            InvocationObservation::Expired => return Ok(Some(Outcome::Expired)),
            InvocationObservation::Absent => return Ok(None),
        };
        if !row.matches(&self.original) {
            return Err(ExecutionError::Refused(CommandFailure::CommandConflict));
        }
        let exact_checkpoint =
            row.step.as_deref() == Some(self.selection.interrupted_checkpoint().as_slice());
        Ok(
            match rpc_state(row.owner, row.step, row.due, row.result_size == 0)? {
                RpcReceiptState::Interrupted { .. } if exact_checkpoint => {
                    Some(Outcome::Interrupted)
                }
                RpcReceiptState::Completed => Some(Outcome::OriginalReceipt),
                _ => None,
            },
        )
    }

    pub(super) fn apply(&self, connection: &Connection, now: u64) -> anyhow::Result<bool> {
        anyhow::ensure!(!connection.is_autocommit(), CommandFailure::CorruptState);
        let request = &self.original;
        let selection = self.selection;
        if now < selection.due {
            return Ok(false);
        }
        let step = selection.step.to_be_bytes();
        let sequence = selection.sequence.to_be_bytes();
        if has_table(connection, "__sys_raft_binding_intents")? {
            let unsettled: bool = connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM __sys_raft_binding_intents WHERE
                 parent_client=?1 AND parent_sequence=?2 AND (phase!=3 OR format!=1))",
                params![selection.client.as_slice(), sequence.as_slice()],
                |row| row.get(0),
            )?;
            if unsettled {
                return Ok(false);
            }
        }
        let minimum = i64::from(request.durability == Durability::S3);
        // Exchange the two eight-byte fields for the same sixteen bytes in
        // the terminal checkpoint. SQLite can overwrite the receipt's existing
        // overflow pages while deleting the old due-index key.
        let changed = connection.execute(
            "UPDATE __sys_raft_receipts SET rpc_owner=0,rpc_due=NULL,rpc_step=?10
             WHERE client_id=?1 AND sequence=?2 AND rpc_owner=1 AND rpc_step=?3 AND rpc_due=?4
             AND operation=?5 AND contract_digest=?6 AND request_digest=?7
             AND minimum_durability=?8 AND retry_until=?9 AND length(result)=0",
            params![
                selection.client.as_slice(),
                sequence.as_slice(),
                step.as_slice(),
                selection.due.to_be_bytes().as_slice(),
                request.operation,
                request.contract_digest.as_slice(),
                request.request_digest.as_slice(),
                minimum,
                request.retry_until_ms.to_be_bytes().as_slice(),
                selection.interrupted_checkpoint().as_slice(),
            ],
        )?;
        if changed == 0 {
            return Ok(false);
        }
        anyhow::ensure!(changed == 1, CommandFailure::CorruptState);
        crate::storage::raft_payloads::retire(connection, request.id)?;
        crate::storage::raft_bindings::clear_resolved(connection, request.id)?;
        Ok(true)
    }
}

impl ReceiptMetadata {
    fn matches(&self, expected: &CommandRequest) -> bool {
        self.request.id == expected.id
            && self.request.operation == expected.operation
            && self.request.contract_digest == expected.contract_digest
            && self.request.request_digest == expected.request_digest
            && self.request.durability == expected.durability
            && self.request.retry_until_ms == expected.retry_until_ms
    }
}

pub(crate) fn install(connection: &Connection) -> anyhow::Result<()> {
    connection.execute_batch("CREATE TABLE IF NOT EXISTS __sys_raft_clients (
        client_id BLOB PRIMARY KEY CHECK(typeof(client_id)='blob' AND length(client_id)=16),
        last_sequence BLOB NOT NULL CHECK(typeof(last_sequence)='blob' AND length(last_sequence)=8),
        expired_through BLOB NOT NULL CHECK(typeof(expired_through)='blob' AND length(expired_through)=8),
        owner_reserved INTEGER NOT NULL DEFAULT 0 CHECK(owner_reserved IN (0,1)),
        CHECK((owner_reserved=0 AND last_sequence!=X'0000000000000000')
           OR (last_sequence=X'0000000000000000' AND expired_through=X'0000000000000000'
               AND (owner_reserved=1 OR substr(client_id,1,4)=X'52434231')))
    ) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS __sys_raft_receipts (
        client_id BLOB NOT NULL CHECK(typeof(client_id)='blob' AND length(client_id)=16),
        sequence BLOB NOT NULL CHECK(typeof(sequence)='blob' AND length(sequence)=8),
        operation TEXT NOT NULL CHECK(length(operation) BETWEEN 1 AND 128),
        contract_digest BLOB NOT NULL CHECK(typeof(contract_digest)='blob' AND length(contract_digest)=32),
        request_digest BLOB NOT NULL CHECK(typeof(request_digest)='blob' AND length(request_digest)=32),
        result BLOB NOT NULL CHECK(typeof(result)='blob'),
        minimum_durability INTEGER NOT NULL CHECK(minimum_durability IN (0,1)),
        retry_until BLOB NOT NULL CHECK(typeof(retry_until)='blob' AND length(retry_until)=8),
        rpc_step BLOB CHECK(rpc_step IS NULL OR (typeof(rpc_step)='blob'
           AND length(rpc_step) IN (8,16) AND substr(rpc_step,1,8)>X'0000000000000000')),
        rpc_owner INTEGER NOT NULL DEFAULT 0 CHECK(rpc_owner IN (0,1,3,4)),
        rpc_due BLOB CHECK(rpc_due IS NULL OR (typeof(rpc_due)='blob' AND length(rpc_due)=8
           AND rpc_due>X'0000000000000000' AND rpc_due<X'8000000000000000')),
        binding_reservation BLOB,
        binding_recovery_pin INTEGER NOT NULL DEFAULT 0
            CHECK(binding_recovery_pin IN (0,1)
               AND (binding_recovery_pin=0 OR (rpc_owner=0 AND rpc_step IS NULL))),
        CHECK((rpc_owner NOT IN (3,4) AND binding_reservation IS NULL)
           OR (substr(client_id,1,4)=X'52434231' AND typeof(binding_reservation)='blob'
               AND ((rpc_owner=4 AND length(binding_reservation)=32)
                    OR (rpc_owner=3 AND length(binding_reservation)=40
                        AND substr(binding_reservation,33,8)<X'8000000000000000')
                    OR (rpc_owner IN (0,1) AND rpc_step IS NOT NULL
                        AND binding_reservation=zeroblob(33))))),
        CHECK((rpc_owner=0 AND rpc_due IS NULL AND (rpc_step IS NULL
                   OR (length(rpc_step)=16 AND length(result)=0
                       AND substr(rpc_step,9,8)>X'0000000000000000'
                       AND substr(rpc_step,9,8)<X'8000000000000000')))
           OR (rpc_owner=1 AND rpc_step IS NOT NULL AND length(rpc_step)=8
               AND rpc_due IS NOT NULL AND length(result)=0)
           OR (rpc_owner IN (3,4) AND rpc_step IS NOT NULL AND rpc_step=X'0000000000000001'
               AND (rpc_due IS NOT NULL)=(rpc_owner=4) AND length(result)=0)),
        PRIMARY KEY(client_id,sequence)
    ) WITHOUT ROWID;
    CREATE INDEX IF NOT EXISTS __sys_raft_receipts_due
        ON __sys_raft_receipts(rpc_due,client_id,sequence) WHERE rpc_due IS NOT NULL;")?;
    source_receipt_bank::install(connection)?;
    Ok(())
}

pub(super) fn corrupt() -> ExecutionError {
    ExecutionError::Refused(CommandFailure::CorruptState)
}

fn number(bytes: impl AsRef<[u8]>) -> Result<u64, ExecutionError> {
    Ok(u64::from_be_bytes(
        bytes.as_ref().try_into().map_err(|_| corrupt())?,
    ))
}

fn decode_due(bytes: impl AsRef<[u8]>) -> Result<u64, ExecutionError> {
    let due = number(bytes)?;
    if due == 0 || i64::try_from(due).is_err() {
        return Err(corrupt());
    }
    Ok(due)
}

fn digest(bytes: Vec<u8>) -> Result<[u8; 32], ExecutionError> {
    bytes.try_into().map_err(|_| corrupt())
}

pub(super) fn client(
    connection: &Connection,
    id: ClientId,
) -> Result<Option<(u64, u64)>, ExecutionError> {
    Ok(client_floor(connection, id)?.map(|row| (row.last, row.expired)))
}

struct ClientFloor {
    last: u64,
    expired: u64,
    owner_reserved: i64,
}

fn client_floor(
    connection: &Connection,
    id: ClientId,
) -> Result<Option<ClientFloor>, ExecutionError> {
    let row: Option<(Vec<u8>, Vec<u8>, i64)> = connection
        .cached_row(
            "SELECT last_sequence,expired_through,owner_reserved FROM __sys_raft_clients WHERE client_id=?1",
            [id.bytes().as_slice()],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(storage)?;
    row.map(|(last, expired, owner_reserved)| {
        let row = ClientFloor {
            last: number(last)?,
            expired: number(expired)?,
            owner_reserved,
        };
        validate_client_floor(connection, id, row.last, row.expired, owner_reserved)?;
        Ok(row)
    })
    .transpose()
}

pub(super) fn validate_client_floor(
    connection: &Connection,
    id: ClientId,
    last: u64,
    expired: u64,
    owner_reserved: i64,
) -> Result<(), ExecutionError> {
    let valid = match owner_reserved {
        0 => expired <= last && (last != 0 || has_tentative_binding(connection, id, 1)?),
        1 if last == 0 && expired == 0 => !connection
            .cached_row(
                "SELECT EXISTS(SELECT 1 FROM __sys_raft_receipts WHERE client_id=?1
                  UNION ALL SELECT 1 FROM __sys_raft_recovery_receipts
                  WHERE client_id=?1 AND body!=zeroblob(73))",
                [id.bytes().as_slice()],
                |row| row.get::<_, bool>(0),
            )
            .map_err(storage)?,
        _ => false,
    };
    if !valid {
        return Err(corrupt());
    }
    Ok(())
}

fn has_tentative_binding(
    connection: &Connection,
    id: ClientId,
    sequence: u64,
) -> Result<bool, ExecutionError> {
    if !id.bytes().starts_with(b"RCB1") {
        return Ok(false);
    }
    connection
        .cached_row(
            "SELECT EXISTS(SELECT 1 FROM __sys_raft_receipts
             WHERE client_id=?1 AND sequence=?2 AND rpc_owner=4)",
            params![id.bytes().as_slice(), sequence.to_be_bytes().as_slice()],
            |row| row.get(0),
        )
        .map_err(storage)
}

pub(super) fn retained_count(connection: &Connection) -> Result<usize, ExecutionError> {
    connection
        .query_row(
            "SELECT (SELECT count(*) FROM __sys_raft_receipts) +
                    (SELECT count(*) FROM __sys_raft_recovery_receipts WHERE body!=zeroblob(73))",
            [],
            |row| row.get(0),
        )
        .map_err(storage)
}

/// Tentative children and unfinished invocations each own a settlement slot.
/// The first checkpoint carries it forward from the tentative reservation.
pub(super) fn occupied_slots(connection: &Connection) -> Result<usize, ExecutionError> {
    let binding_slots =
        crate::storage::raft_binding_recovery::reserved_slots(connection).map_err(storage)?;
    occupied_with_bindings(connection, binding_slots)
}

pub(super) fn occupied_with_bindings(
    connection: &Connection,
    binding_slots: usize,
) -> Result<usize, ExecutionError> {
    // The schema gives owners 1 and 4 a due key and every other row none, so
    // the partial due index counts them without reading each receipt.
    let invocation_slots: usize = connection
        .cached_row(
            "SELECT (SELECT count(*) FROM __sys_raft_receipts) +
                    (SELECT count(*) FROM __sys_raft_receipts WHERE rpc_due IS NOT NULL) +
                    (SELECT count(*) FROM __sys_raft_recovery_receipts WHERE body!=zeroblob(73))",
            [],
            |row| row.get(0),
        )
        .map_err(storage)?;
    invocation_slots
        .checked_add(binding_slots)
        .ok_or_else(corrupt)
}

fn client_count(connection: &Connection) -> Result<usize, ExecutionError> {
    connection
        .cached_row("SELECT count(*) FROM __sys_raft_clients", [], |row| {
            row.get(0)
        })
        .map_err(storage)
}

/// Install the exact private client's zero floor in the first checkpoint's
/// transaction. It owns one existing identity slot and has no receipt.
pub(super) fn reserve_owner_identity(
    connection: &Connection,
    owner: ClientId,
    limit: usize,
) -> Result<(), ExecutionError> {
    if connection.is_autocommit() {
        return Err(ExecutionError::Invalid(
            "owner floor reservation requires transaction",
        ));
    }
    if let Some(row) = client_floor(connection, owner)? {
        // An RCB1 tentative floor cannot stand in for a system client.
        if row.last == 0 && row.owner_reserved == 0 {
            return Err(corrupt());
        }
        return Ok(());
    }
    if client_count(connection)? >= limit {
        return Err(ExecutionError::Refused(CommandFailure::Overloaded));
    }
    if !owner_identity_needed(connection)? {
        return Err(corrupt());
    }
    connection
        .execute(
            "INSERT INTO __sys_raft_clients(client_id,last_sequence,expired_through,owner_reserved)
         VALUES(?1,X'0000000000000000',X'0000000000000000',1)",
            [owner.bytes().as_slice()],
        )
        .map_err(reservation_storage)?;
    Ok(())
}

/// Publish the exact remaining source funding before releasing an unused
/// scoped owner floor. These operations belong to the same checkpoint.
pub(crate) fn reconcile_source_recovery(
    connection: &Connection,
    owner: ClientId,
    binding_slots: usize,
) -> Result<(), ExecutionError> {
    source_receipt_bank::reconcile(connection, owner, binding_slots)?;
    release_unused_owner_identity(connection, owner)
}

/// A client that has executed a command owns a permanent floor. A reservation
/// can go away when the last durable obligation is resolved without using it.
pub(super) fn release_unused_owner_identity(
    connection: &Connection,
    owner: ClientId,
) -> Result<(), ExecutionError> {
    if connection.is_autocommit() {
        return Err(ExecutionError::Invalid(
            "owner floor release requires transaction",
        ));
    }
    if let Some(row) = client_floor(connection, owner)? {
        if row.owner_reserved == 1 && !owner_identity_needed(connection)? {
            let removed = connection
                .execute(
                    "DELETE FROM __sys_raft_clients WHERE client_id=?1 AND owner_reserved=1",
                    [owner.bytes().as_slice()],
                )
                .map_err(reservation_storage)?;
            if removed != 1 {
                return Err(corrupt());
            }
        }
    }
    Ok(())
}

fn owner_identity_needed(connection: &Connection) -> Result<bool, ExecutionError> {
    let unfinished = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM __sys_raft_receipts WHERE rpc_owner=1 AND rpc_due IS NOT NULL)",
            [],
            |row| row.get::<_, bool>(0),
        )
        .map_err(storage)?;
    Ok(unfinished
        || crate::storage::raft_binding_recovery::reserved_slots(connection).map_err(storage)? != 0)
}

pub(super) fn preflight(
    connection: &Connection,
    request: &CommandRequest,
    limits: &ExecutionLimits,
) -> Result<Option<StoredReceipt>, ExecutionError> {
    let receipt = preflight_identity(connection, request, limits, None)?;
    if receipt.is_none() && retained_count(connection)? >= limits.max_retained_receipts {
        return Err(ExecutionError::Refused(CommandFailure::Overloaded));
    }
    Ok(receipt)
}

pub(super) fn preflight_identity(
    connection: &Connection,
    request: &CommandRequest,
    limits: &ExecutionLimits,
    owner_to_reserve: Option<ClientId>,
) -> Result<Option<StoredReceipt>, ExecutionError> {
    match inspect_identity(connection, request, limits)? {
        Identity::Retained(receipt) => Ok(Some(receipt)),
        Identity::Vacant { new_client } => {
            if has_tentative_binding(connection, request.id.client, request.id.sequence())? {
                return Err(ExecutionError::Uncertain);
            }
            if new_client {
                let reserved = match owner_to_reserve {
                    Some(owner)
                        if owner != request.id.client && client(connection, owner)?.is_none() =>
                    {
                        owner_identity_needed(connection)?
                    }
                    _ => false,
                };
                let limit = limits
                    .max_client_identities
                    .saturating_sub(usize::from(reserved));
                if client_count(connection)? >= limit {
                    return Err(ExecutionError::Refused(CommandFailure::Overloaded));
                }
            }
            Ok(None)
        }
    }
}

/// Inspect immutable committed state without admitting a new client or receipt.
/// Capacity cannot obscure absence; identity, expiry, sequence and result-size
/// checks still apply. The caller supplies the consensus proof for using absence.
pub(super) fn lookup_identity(
    connection: &Connection,
    request: &CommandRequest,
    limits: &ExecutionLimits,
) -> Result<Option<StoredReceipt>, ExecutionError> {
    match inspect_identity(connection, request, limits)? {
        Identity::Retained(receipt) => Ok(Some(receipt)),
        Identity::Vacant { .. } => Ok(None),
    }
}

/// An initial cell image may precede receipt schema installation. Losing schema
/// after a mutation, or retaining only half of it, is corruption, not absence.
/// A missing receipt never proves that a submitted command cannot still commit.
pub(crate) fn lookup_cell_identity(
    connection: &Connection,
    request: &CommandRequest,
    limits: &ExecutionLimits,
    cell_sequence: u64,
) -> Result<Option<StoredReceipt>, ExecutionError> {
    lookup_cell_identity_admitted(connection, request, limits, cell_sequence, |_| Ok(()))
}

/// Reserve a retained result after inspecting its length, before fetching bytes.
/// Admission failure is not absence and consumes no additional operation slot.
pub(super) fn lookup_cell_identity_admitted(
    connection: &Connection,
    request: &CommandRequest,
    limits: &ExecutionLimits,
    cell_sequence: u64,
    mut reserve_result: impl FnMut(usize) -> Result<(), ExecutionError>,
) -> Result<Option<StoredReceipt>, ExecutionError> {
    if !has_receipt_schema(connection, cell_sequence)? {
        return if request.id.sequence() == 1 || stateless(request.id.client) {
            Ok(None)
        } else {
            Err(ExecutionError::Refused(CommandFailure::SequenceGap {
                next: 1,
            }))
        };
    }
    match inspect_identity_admitted(connection, request, limits, &mut reserve_result)? {
        Identity::Retained(receipt) => Ok(Some(receipt)),
        Identity::Vacant { .. } => Ok(None),
    }
}

fn has_receipt_schema(connection: &Connection, cell_sequence: u64) -> Result<bool, ExecutionError> {
    let tables: u64 = connection.query_row(
        "SELECT count(*) FROM sqlite_schema WHERE type='table' AND name IN ('__sys_raft_clients','__sys_raft_receipts','__sys_raft_recovery_receipts')",
        [], |row| row.get(0),
    ).map_err(storage)?;
    match tables {
        0 if cell_sequence == 1 => Ok(false),
        3 => Ok(true),
        _ => Err(corrupt()),
    }
}

enum Identity {
    Retained(StoredReceipt),
    Vacant { new_client: bool },
}

fn inspect_identity(
    connection: &Connection,
    request: &CommandRequest,
    limits: &ExecutionLimits,
) -> Result<Identity, ExecutionError> {
    inspect_identity_admitted(connection, request, limits, &mut |_| Ok(()))
}

fn inspect_identity_admitted(
    connection: &Connection,
    request: &CommandRequest,
    limits: &ExecutionLimits,
    reserve_result: &mut dyn FnMut(usize) -> Result<(), ExecutionError>,
) -> Result<Identity, ExecutionError> {
    inspect_identity_state(connection, request, limits, reserve_result, false)
}

fn inspect_identity_state(
    connection: &Connection,
    request: &CommandRequest,
    limits: &ExecutionLimits,
    reserve_result: &mut dyn FnMut(usize) -> Result<(), ExecutionError>,
    allow_pending: bool,
) -> Result<Identity, ExecutionError> {
    let state = client(connection, request.id.client)?;
    let (last, floor) = state.unwrap_or((0, 0));
    let sequence = request.id.sequence();
    if sequence <= floor {
        return Err(ExecutionError::Refused(CommandFailure::CommandExpired));
    }
    let stateless = stateless(request.id.client);
    if sequence <= last || stateless {
        let banked = if stateless {
            None
        } else {
            source_receipt_bank::read(connection, request.id)?
        };
        if let Some(receipt) = banked {
            if receipt.operation != request.operation
                || receipt.contract_digest != request.contract_digest
                || receipt.request_digest != request.request_digest
            {
                return Err(ExecutionError::Refused(CommandFailure::CommandConflict));
            }
            if limits.max_result_bytes == 0 {
                return Err(corrupt());
            }
            reserve_result(1)?;
            return Ok(Identity::Retained(StoredReceipt {
                id: request.id,
                operation: receipt.operation.into(),
                contract_digest: receipt.contract_digest,
                request_digest: receipt.request_digest,
                result: vec![receipt.result],
                minimum_durability: receipt.durability,
                retry_until_ms: receipt.retry_until_ms,
                rpc: RpcReceiptState::Completed,
            }));
        }
        // Bound the result allocation before fetching it. Exclusive ownership
        // prevents another writer changing the row between these observations.
        let length: Option<i64> = connection
            .cached_row(
                "SELECT length(result) FROM __sys_raft_receipts WHERE client_id=?1 AND sequence=?2",
                params![
                    request.id.client.bytes().as_slice(),
                    sequence.to_be_bytes().as_slice()
                ],
                |r| r.get(0),
            )
            .optional()
            .map_err(storage)?;
        if length.is_none() && stateless {
            return Ok(Identity::Vacant {
                new_client: state.is_none(),
            });
        }
        if length.is_none_or(|n| n < 0 || n as u64 > limits.max_result_bytes as u64) {
            return Err(corrupt());
        }
        reserve_result(length.ok_or_else(corrupt)? as usize)?;
        let row=connection.cached_row(
            "SELECT operation,contract_digest,request_digest,result,minimum_durability,retry_until,rpc_step,rpc_owner,rpc_due
             FROM __sys_raft_receipts WHERE client_id=?1 AND sequence=?2",
            params![request.id.client.bytes().as_slice(),sequence.to_be_bytes().as_slice()],|r|
                Ok((r.get::<_,String>(0)?,r.get::<_,Vec<u8>>(1)?,r.get::<_,Vec<u8>>(2)?,
                    r.get::<_,Vec<u8>>(3)?,r.get::<_,i64>(4)?,r.get::<_,Vec<u8>>(5)?,
                    r.get::<_,Option<Vec<u8>>>(6)?,r.get::<_,i64>(7)?,r.get::<_,Option<[u8; 8]>>(8)?)))
            .map_err(storage)?;
        let contract = digest(row.1)?;
        let request_digest = digest(row.2)?;
        if row.0 != request.operation
            || contract != request.contract_digest
            || request_digest != request.request_digest
        {
            return Err(ExecutionError::Refused(CommandFailure::CommandConflict));
        }
        let minimum_durability = durability(row.4)?;
        let rpc = rpc_state(
            row.7,
            row.6,
            row.8.map(decode_due).transpose()?,
            row.3.is_empty(),
        )?;
        if matches!(
            rpc,
            RpcReceiptState::Unfinished { .. } | RpcReceiptState::Sealed
        ) && !allow_pending
        {
            return Err(ExecutionError::Uncertain);
        }
        return Ok(Identity::Retained(StoredReceipt {
            id: request.id,
            operation: row.0,
            contract_digest: contract,
            request_digest,
            result: row.3,
            minimum_durability,
            retry_until_ms: number(row.5)?,
            rpc,
        }));
    }
    let next = last.checked_add(1).ok_or_else(corrupt)?;
    if sequence != next {
        return Err(ExecutionError::Refused(CommandFailure::SequenceGap {
            next,
        }));
    }
    Ok(Identity::Vacant {
        new_client: state.is_none(),
    })
}

fn rpc_state(
    owner: i64,
    step: Option<Vec<u8>>,
    due: Option<u64>,
    empty_result: bool,
) -> Result<RpcReceiptState, ExecutionError> {
    if let (0, Some(checkpoint), None, true) = (owner, step.as_deref(), due, empty_result) {
        let (step, due) = checkpoint.split_at_checked(8).ok_or_else(corrupt)?;
        let step = number(step)?;
        if step == 0 {
            return Err(corrupt());
        }
        decode_due(due)?;
        return Ok(RpcReceiptState::Interrupted { step });
    }
    match (owner, step.map(number).transpose()?, due, empty_result) {
        (0, None, None, _) => Ok(RpcReceiptState::Completed),
        (1, Some(step @ 1..), Some(due @ 1..), true) => {
            Ok(RpcReceiptState::Unfinished { step, due })
        }
        (3, Some(1), None, true) => Ok(RpcReceiptState::Sealed),
        _ => Err(corrupt()),
    }
}

/// Host-only inspection of an exact intermediate mutation. Public receipt
/// lookup treats every unfinished invocation as uncertain, never absent.
pub(super) fn rpc_receipt(
    connection: &Connection,
    request: &CommandRequest,
    limits: &ExecutionLimits,
    step: u64,
) -> Result<StoredReceipt, ExecutionError> {
    if step == 0 {
        return Err(corrupt());
    }
    match lookup_rpc_identity(connection, request, limits)? {
        Some(receipt) if receipt.unfinished_step() == Some(step) => Ok(receipt),
        _ => Err(ExecutionError::Uncertain),
    }
}

pub(super) fn lookup_rpc_identity(
    connection: &Connection,
    request: &CommandRequest,
    limits: &ExecutionLimits,
) -> Result<Option<StoredReceipt>, ExecutionError> {
    match inspect_identity_state(connection, request, limits, &mut |_| Ok(()), true)? {
        Identity::Retained(receipt) => Ok(Some(receipt)),
        Identity::Vacant { .. } => Ok(None),
    }
}

/// Commit the original invocation identity with each independently applied
/// transaction. Reuse its one admitted receipt/client slot and retention floor.
pub(super) fn record_rpc_step(
    connection: &Connection,
    request: &CommandRequest,
    limits: &ExecutionLimits,
    step: u64,
    due: u64,
) -> anyhow::Result<()> {
    if step == 1 {
        record(connection, request, Vec::new())?;
    } else {
        let previous = step
            .checked_sub(1)
            .filter(|step| *step != 0)
            .ok_or_else(|| anyhow::anyhow!("invalid RPC checkpoint sequence"))?;
        let receipt = rpc_receipt(connection, request, limits, previous)?;
        anyhow::ensure!(
            receipt.rpc
                == (RpcReceiptState::Unfinished {
                    step: previous,
                    due
                }),
            "RPC checkpoint deadline changed"
        );
    }
    let changed = connection.cached_execute(
        "UPDATE __sys_raft_receipts SET rpc_step=?3,rpc_owner=1,rpc_due=?4 WHERE client_id=?1 AND sequence=?2",
        params![
            request.id.client.bytes().as_slice(),
            request.id.sequence().to_be_bytes().as_slice(),
            step.to_be_bytes().as_slice(),
            due.to_be_bytes().as_slice()
        ],
    )?;
    anyhow::ensure!(changed == 1, "RPC checkpoint receipt missing");
    Ok(())
}

pub(super) fn complete_rpc(
    connection: &Connection,
    request: &CommandRequest,
    limits: &ExecutionLimits,
    step: u64,
    result: Vec<u8>,
) -> anyhow::Result<()> {
    crate::storage::raft_bindings::clear_resolved(connection, request.id)?;
    if step == 0 {
        return record(connection, request, result);
    }
    rpc_receipt(connection, request, limits, step)?;
    let changed = connection.cached_execute(
        "UPDATE __sys_raft_receipts SET result=?3,rpc_step=NULL,rpc_owner=0,rpc_due=NULL,binding_reservation=NULL
         WHERE client_id=?1 AND sequence=?2 AND rpc_owner=1",
        params![
            request.id.client.bytes().as_slice(),
            request.id.sequence().to_be_bytes().as_slice(),
            result
        ],
    )?;
    anyhow::ensure!(changed == 1, "RPC completion receipt missing");
    Ok(())
}

pub(crate) fn record(
    connection: &Connection,
    request: &CommandRequest,
    result: Vec<u8>,
) -> anyhow::Result<()> {
    record_row(connection, request, result, false)
}

/// Insert the ordinary result and its recovery retention bit together. The
/// caller has staged the exact source transition in the same transaction.
pub(crate) fn record_pinned_binding_recovery(
    connection: &Connection,
    request: &CommandRequest,
    result: Vec<u8>,
) -> anyhow::Result<()> {
    use crate::storage::raft_binding_recovery::{
        ClaimOutcome, CLAIM, SETTLE, SETTLE_ABORT, SETTLE_ARMED,
    };
    let pin = match request.operation.as_str() {
        CLAIM => {
            ClaimOutcome::from_result(&result).is_some_and(|outcome| outcome != ClaimOutcome::Gone)
        }
        SETTLE | SETTLE_ABORT | SETTLE_ARMED => result == [1],
        _ => false,
    };
    anyhow::ensure!(
        pin && !connection.is_autocommit(),
        CommandFailure::CorruptState
    );
    record_row(connection, request, result, true)
}

/// Release the exact previously proven ordinary receipt. The source phase
/// transition and this fixed-width change commit in the same transaction.
pub(crate) fn release_binding_recovery_pin(
    connection: &Connection,
    reference: &crate::storage::raft_binding_recovery::ReceiptReference,
    operation: &str,
    request_digest: [u8; 32],
    result: u8,
) -> anyhow::Result<()> {
    anyhow::ensure!(!connection.is_autocommit(), CommandFailure::CorruptState);
    let durability = crate::storage::raft_binding_recovery::durability(reference.durability)?;
    let id = CommandId::new(ClientId::new(reference.client)?, reference.sequence)?;
    if source_receipt_bank::release_pin(
        connection,
        id,
        operation,
        request_digest,
        result,
        reference.retry_until_ms,
        durability,
    )? {
        return Ok(());
    }
    let minimum = i64::from(durability == Durability::S3);
    let changed = connection.execute(
        "UPDATE __sys_raft_receipts SET binding_recovery_pin=0
         WHERE client_id=?1 AND sequence=?2 AND minimum_durability=?3 AND retry_until=?4
         AND operation=?5 AND request_digest=?6 AND result=?7 AND rpc_owner=0 AND rpc_step IS NULL AND binding_recovery_pin=1",
        params![reference.client.as_slice(), reference.sequence.to_be_bytes().as_slice(),
            minimum, reference.retry_until_ms.to_be_bytes().as_slice(), operation,
            request_digest.as_slice(), [result].as_slice()],
    )?;
    anyhow::ensure!(changed == 1, CommandFailure::CorruptState);
    Ok(())
}

fn record_row(
    connection: &Connection,
    request: &CommandRequest,
    result: Vec<u8>,
    binding_recovery_pin: bool,
) -> anyhow::Result<()> {
    let compact = source_receipt_bank::record(connection, request, &result, binding_recovery_pin)?;
    let id = request.id.client.bytes();
    let sequence = request.id.sequence().to_be_bytes();
    // A stateless stream has no successor to track, so its row changes only when
    // the floor moves. Each such call then writes one page fewer.
    let client = if stateless(request.id.client) {
        "INSERT INTO __sys_raft_clients(client_id,last_sequence,expired_through)
        VALUES(?1,?2,?3) ON CONFLICT(client_id) DO NOTHING"
    } else {
        "INSERT INTO __sys_raft_clients(client_id,last_sequence,expired_through)
        VALUES(?1,?2,?3) ON CONFLICT(client_id) DO UPDATE SET
        last_sequence=excluded.last_sequence,owner_reserved=0"
    };
    connection.cached_execute(
        client,
        params![
            id.as_slice(),
            sequence.as_slice(),
            0_u64.to_be_bytes().as_slice()
        ],
    )?;
    if !compact {
        insert_receipt(connection, request, result, None, binding_recovery_pin)?;
    }
    Ok(())
}

fn insert_receipt(
    connection: &Connection,
    request: &CommandRequest,
    result: Vec<u8>,
    binding: Option<([u8; 32], u64)>,
    binding_recovery_pin: bool,
) -> rusqlite::Result<()> {
    let id = request.id.client.bytes();
    let sequence = request.id.sequence().to_be_bytes();
    let (owner, reservation, due) = match &binding {
        None => (0, None, None),
        Some((claim, due)) => (4, Some(claim.as_slice()), Some(due.to_be_bytes())),
    };
    connection.cached_execute("INSERT INTO __sys_raft_receipts
        (client_id,sequence,operation,contract_digest,request_digest,result,minimum_durability,retry_until,rpc_step,rpc_owner,binding_reservation,rpc_due,binding_recovery_pin)
        VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)",params![id.as_slice(),sequence.as_slice(),&request.operation,
        request.contract_digest.as_slice(),request.request_digest.as_slice(),result,
        if request.durability==Durability::S3 {1} else {0},request.retry_until_ms.to_be_bytes().as_slice(),
        reservation.map(|_| 1_u64.to_be_bytes()),owner,reservation,due,binding_recovery_pin])?;
    Ok(())
}

// Sealing removes the due-index entry but keeps its eight bytes in the row.
fn sealed_binding_reservation(claim: &[u8; 32], due: u64) -> [u8; 40] {
    let mut reservation = [0; 40];
    reservation[..32].copy_from_slice(claim);
    reservation[32..].copy_from_slice(&due.to_be_bytes());
    reservation
}

pub(super) fn reservation_storage(error: rusqlite::Error) -> ExecutionError {
    if error.sqlite_error_code() == Some(rusqlite::ErrorCode::DiskFull) {
        ExecutionError::Refused(CommandFailure::StorageFull)
    } else {
        storage(error)
    }
}

pub(super) fn prune(
    connection: &Connection,
    id: ClientId,
    through: u64,
    now: u64,
) -> Result<(), ExecutionError> {
    let (last, floor) =
        client(connection, id)?.ok_or(ExecutionError::Invalid("unknown receipt client"))?;
    let stateless = stateless(id);
    if through < floor || (through > last && !stateless) {
        return Err(ExecutionError::Invalid("receipt expiry floor"));
    }
    let count: u64 = connection
        .query_row(
            "SELECT (SELECT count(*) FROM __sys_raft_receipts WHERE client_id=?1 AND sequence<=?2) +
                    (SELECT count(*) FROM __sys_raft_recovery_receipts WHERE client_id=?1 AND sequence<=?2
                        AND body!=zeroblob(73))",
            params![id.bytes().as_slice(), through.to_be_bytes().as_slice()],
            |r| r.get(0),
        )
        .map_err(storage)?;
    let overlap = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM __sys_raft_recovery_receipts b
         JOIN __sys_raft_receipts r ON r.client_id=b.client_id AND r.sequence=b.sequence
         WHERE b.client_id=?1 AND b.sequence<=?2)",
            params![id.bytes().as_slice(), through.to_be_bytes().as_slice()],
            |row| row.get::<_, bool>(0),
        )
        .map_err(storage)?;
    // Gaps are ordinary in a stateless stream, so its count proves nothing.
    if (count != through - floor && !stateless) || overlap {
        return Err(corrupt());
    }
    let retained: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM __sys_raft_receipts
               WHERE client_id=?1 AND sequence<=?2 AND (retry_until>=?3 OR binding_recovery_pin=1)
             UNION ALL
               SELECT 1 FROM __sys_raft_recovery_receipts WHERE client_id=?1 AND sequence<=?2
                 AND (body=zeroblob(73) OR substr(body,65,8)>=?3 OR substr(body,73,1)>=X'80'))",
            params![
                id.bytes().as_slice(),
                through.to_be_bytes().as_slice(),
                now.to_be_bytes().as_slice()
            ],
            |r| r.get(0),
        )
        .map_err(storage)?;
    if retained || !dependents_prunable(connection, id, through)? {
        return Err(ExecutionError::RetentionNotExpired);
    }
    connection
        .execute(
            "DELETE FROM __sys_raft_receipts WHERE client_id=?1 AND sequence<=?2",
            params![id.bytes().as_slice(), through.to_be_bytes().as_slice()],
        )
        .map_err(storage)?;
    connection
        .execute(
            "DELETE FROM __sys_raft_recovery_receipts WHERE client_id=?1 AND sequence<=?2",
            params![id.bytes().as_slice(), through.to_be_bytes().as_slice()],
        )
        .map_err(storage)?;
    crate::storage::raft_payloads::prune(connection, id, through).map_err(storage)?;
    crate::storage::raft_bindings::prune_resolved(connection, id, through).map_err(storage)?;
    connection
        .execute(
            "UPDATE __sys_raft_clients SET expired_through=?2,last_sequence=max(last_sequence,?2)
             WHERE client_id=?1",
            params![id.bytes().as_slice(), through.to_be_bytes().as_slice()],
        )
        .map_err(storage)?;
    Ok(())
}

/// Whether the oldest stateless receipt expired before `cut`. Sequences follow
/// the clock, so one row at the left edge of the primary key answers this.
pub(super) fn stateless_expired(connection: &Connection, cut: u64) -> Result<bool, ExecutionError> {
    let client = crate::application::consensus::sql_ingress_identity::client();
    let oldest: Option<Vec<u8>> = connection
        .cached_row(
            "SELECT retry_until FROM __sys_raft_receipts WHERE client_id=?1 ORDER BY sequence LIMIT 1",
            [client.bytes().as_slice()],
            |row| row.get(0),
        )
        .optional()
        .map_err(storage)?;
    Ok(oldest
        .map(number)
        .transpose()?
        .is_some_and(|until| until < cut))
}

/// A contiguous prefix is eligible only if its receipts no longer own live
/// payloads. Receipt deadlines and binding pins are checked in the prefix itself.
pub(super) fn dependents_prunable(
    connection: &Connection,
    id: ClientId,
    through: u64,
) -> Result<bool, ExecutionError> {
    crate::storage::raft_payloads::prunable(connection, id, through).map_err(storage)
}

/// Consume an unused outgoing-binding sequence without invoking application
/// code. The caller holds the current cell writer and has excluded live/parked
/// continuations. Both this row and the maintenance receipt publish atomically.
/// A pending receipt is deliberately never exposed as successful business output.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(super) enum BindingSequenceState {
    Retained = 1,
    Expired = 2,
}

enum BindingIdentity {
    Vacant,
    Tentative { due: u64 },
    Unfinished { step: u64, due: u64 },
    Interrupted,
    Terminal,
    Sealed,
    Expired,
}

fn binding_identity(
    connection: &Connection,
    request: &CommandRequest,
    source_claim: [u8; 32],
    limits: &ExecutionLimits,
) -> Result<BindingIdentity, ExecutionError> {
    let state = client_floor(connection, request.id.client)?;
    if state.as_ref().is_some_and(|row| row.owner_reserved == 1) {
        return Err(ExecutionError::Refused(CommandFailure::CommandConflict));
    }
    let (last, floor) = state.map(|row| (row.last, row.expired)).unwrap_or((0, 0));
    let sequence = request.id.sequence();
    if sequence <= floor {
        return Ok(BindingIdentity::Expired);
    }
    let after_last = sequence > last;
    if after_last {
        let next = last.checked_add(1).ok_or_else(corrupt)?;
        if sequence != next {
            return Err(ExecutionError::Refused(CommandFailure::SequenceGap {
                next,
            }));
        }
    }
    // Retirement only proves consumption. In particular it never allocates a
    // child result from the retained image to prove an already consumed ID.
    let Some(row) = read_receipt_metadata(connection, request.id)? else {
        return if after_last {
            Ok(BindingIdentity::Vacant)
        } else {
            Err(corrupt())
        };
    };
    if row.result_size > limits.max_result_bytes as u64 {
        return Err(corrupt());
    }
    if !row.matches(request) {
        return Err(ExecutionError::Refused(CommandFailure::CommandConflict));
    }
    if after_last {
        if row.owner != 4 || row.result_size != 0 || row.step.map(number).transpose()? != Some(1) {
            return Err(corrupt());
        }
        let due = row
            .due
            .filter(|due| *due != 0 && *due <= request.retry_until_ms)
            .ok_or_else(corrupt)?;
        if row
            .binding_reservation
            .map(digest)
            .transpose()?
            .ok_or_else(corrupt)?
            != source_claim
        {
            return Err(ExecutionError::Refused(CommandFailure::CommandConflict));
        }
        return Ok(BindingIdentity::Tentative { due });
    }
    let state = rpc_state(row.owner, row.step, row.due, row.result_size == 0)?;
    let reservation = row.binding_reservation.as_deref();
    let erased = reservation == Some(ENTERED_BINDING_RESERVATION.as_slice())
        && request.id.client.bytes().starts_with(b"RCB1");
    match (state, reservation) {
        (RpcReceiptState::Sealed, Some(reservation)) => {
            let (claim, due) = reservation.split_at_checked(32).ok_or_else(corrupt)?;
            let due = number(due)?;
            if due > request.retry_until_ms || i64::try_from(due).is_err() {
                return Err(corrupt());
            }
            if claim != source_claim {
                return Err(ExecutionError::Refused(CommandFailure::CommandConflict));
            }
            Ok(BindingIdentity::Sealed)
        }
        (RpcReceiptState::Unfinished { step, due }, _) if reservation.is_none() || erased => {
            Ok(BindingIdentity::Unfinished { step, due })
        }
        (RpcReceiptState::Interrupted { .. }, _) if reservation.is_none() || erased => {
            Ok(BindingIdentity::Interrupted)
        }
        (RpcReceiptState::Completed, None) => Ok(BindingIdentity::Terminal),
        _ => Err(corrupt()),
    }
}

/// Admit only the exact tentative child or a retained terminal result.
/// The caller has authenticated the source arm and holds the target writer.
pub(super) fn preflight_binding_rpc(
    connection: &Connection,
    request: &CommandRequest,
    source_claim: [u8; 32],
    limits: &ExecutionLimits,
) -> Result<bool, ExecutionError> {
    if !request.id.client.bytes().starts_with(b"RCB1") {
        return Err(ExecutionError::Invalid("reserved RPC client"));
    }
    match binding_identity(connection, request, source_claim, limits)? {
        BindingIdentity::Tentative { .. } => Ok(false),
        BindingIdentity::Terminal | BindingIdentity::Interrupted => Ok(true),
        BindingIdentity::Unfinished { .. } | BindingIdentity::Sealed => {
            Err(ExecutionError::Uncertain)
        }
        BindingIdentity::Expired => Err(ExecutionError::Refused(CommandFailure::CommandExpired)),
        BindingIdentity::Vacant => Err(ExecutionError::Refused(CommandFailure::CommandConflict)),
    }
}

pub(super) fn record_reserved_rpc_step(
    connection: &Connection,
    request: &CommandRequest,
    source_claim: [u8; 32],
    limits: &ExecutionLimits,
    due: u64,
) -> Result<(), ExecutionError> {
    consume_tentative_binding(
        connection,
        request,
        source_claim,
        limits,
        Vec::new(),
        Some(due),
    )
}

pub(super) fn complete_reserved_rpc(
    connection: &Connection,
    request: &CommandRequest,
    source_claim: [u8; 32],
    limits: &ExecutionLimits,
    result: Vec<u8>,
) -> anyhow::Result<()> {
    consume_tentative_binding(connection, request, source_claim, limits, result, None)?;
    crate::storage::raft_bindings::clear_resolved(connection, request.id)?;
    Ok(())
}

/// Exchange the tentative row for the first durable checkpoint or the final
/// receipt inside the business transaction. A rollback restores the claim.
fn consume_tentative_binding(
    connection: &Connection,
    request: &CommandRequest,
    source_claim: [u8; 32],
    limits: &ExecutionLimits,
    result: Vec<u8>,
    due: Option<u64>,
) -> Result<(), ExecutionError> {
    if connection.is_autocommit() || !request.id.client.bytes().starts_with(b"RCB1") {
        return Err(ExecutionError::Invalid("reserved RPC transaction/client"));
    }
    if result.len() > limits.max_result_bytes {
        return Err(ExecutionError::Refused(CommandFailure::Overloaded));
    }
    let BindingIdentity::Tentative { due: reserved_due } =
        binding_identity(connection, request, source_claim, limits)?
    else {
        return Err(ExecutionError::Refused(CommandFailure::CommandConflict));
    };
    let id = request.id.client.bytes();
    let sequence = request.id.sequence().to_be_bytes();
    let changed = match due {
        Some(due) if due == reserved_due => connection.execute(
            // Leave the indexed columns and predicate untouched.
            "UPDATE __sys_raft_receipts SET rpc_owner=1,binding_reservation=?5
             WHERE client_id=?1 AND sequence=?2 AND rpc_owner=4 AND binding_reservation=?3 AND rpc_due=?4",
            params![id.as_slice(), sequence.as_slice(), source_claim.as_slice(),
                due.to_be_bytes().as_slice(), ENTERED_BINDING_RESERVATION.as_slice()],
        ),
        Some(_) => return Err(ExecutionError::Refused(CommandFailure::CommandConflict)),
        None => connection.execute(
            "UPDATE __sys_raft_receipts SET result=?4,rpc_step=NULL,rpc_owner=0,rpc_due=NULL,binding_reservation=NULL
             WHERE client_id=?1 AND sequence=?2 AND rpc_owner=4 AND binding_reservation=?3",
            params![id.as_slice(), sequence.as_slice(), source_claim.as_slice(), result],
        ),
    }
    .map_err(reservation_storage)?;
    if changed != 1 {
        return Err(corrupt());
    }
    advance_tentative_binding_client(connection, request)
}

fn advance_tentative_binding_client(
    connection: &Connection,
    request: &CommandRequest,
) -> Result<(), ExecutionError> {
    let sequence = request.id.sequence();
    let advanced = connection
        .execute(
            "UPDATE __sys_raft_clients SET last_sequence=?2
         WHERE client_id=?1 AND last_sequence=?3 AND owner_reserved=0",
            params![
                request.id.client.bytes().as_slice(),
                sequence.to_be_bytes().as_slice(),
                (sequence - 1).to_be_bytes().as_slice()
            ],
        )
        .map_err(reservation_storage)?;
    if advanced != 1 {
        return Err(corrupt());
    }
    Ok(())
}

/// A committed terminal receipt excludes future entry without inspecting the
/// writer. An unfinished receipt or an expired floor requires the leader's SQL
/// worker to have joined any previously entered continuation before observing
/// retirement. A floor proves consumption alone after the retained horizon.
pub(super) fn observe_binding_retirement(
    connection: &Connection,
    request: &CommandRequest,
    source_claim: [u8; 32],
    limits: &ExecutionLimits,
    cell_sequence: u64,
    writer_idle: bool,
) -> Result<Option<BindingSequenceState>, ExecutionError> {
    if !has_receipt_schema(connection, cell_sequence)? {
        return Err(ExecutionError::Refused(if request.id.sequence() == 1 {
            CommandFailure::CommandConflict
        } else {
            CommandFailure::SequenceGap { next: 1 }
        }));
    }
    Ok(
        match binding_identity(connection, request, source_claim, limits)? {
            BindingIdentity::Terminal | BindingIdentity::Interrupted | BindingIdentity::Sealed => {
                Some(BindingSequenceState::Retained)
            }
            BindingIdentity::Unfinished { .. } if writer_idle => {
                Some(BindingSequenceState::Retained)
            }
            BindingIdentity::Expired if writer_idle => Some(BindingSequenceState::Expired),
            BindingIdentity::Vacant => {
                return Err(ExecutionError::Refused(CommandFailure::CommandConflict));
            }
            _ => None,
        },
    )
}

/// Recover the identity of an existing tentative reservation without allocating
/// a new maintenance receipt, including when all remaining capacity is used.
pub(super) fn observe_binding_reservation(
    connection: &Connection,
    request: &CommandRequest,
    source_claim: [u8; 32],
    limits: &ExecutionLimits,
    cell_sequence: u64,
) -> Result<bool, ExecutionError> {
    if !has_receipt_schema(connection, cell_sequence)? {
        return Ok(false);
    }
    Ok(matches!(
        binding_identity(connection, request, source_claim, limits)?,
        BindingIdentity::Tentative { .. }
    ))
}

pub(super) fn seal_binding_sequence(
    connection: &Connection,
    request: &CommandRequest,
    source_claim: [u8; 32],
    maintenance: ClientId,
    limits: &ExecutionLimits,
) -> Result<BindingSequenceState, ExecutionError> {
    if connection.is_autocommit()
        || request.id.client == maintenance
        || !request.id.client.bytes().starts_with(b"RCB1")
    {
        return Err(ExecutionError::Invalid("binding seal transaction/client"));
    }
    match binding_identity(connection, request, source_claim, limits)? {
        // The expired floor proves consumption after the original receipt
        // and output have been removed.
        BindingIdentity::Expired => Ok(BindingSequenceState::Expired),
        BindingIdentity::Unfinished { .. }
        | BindingIdentity::Interrupted
        | BindingIdentity::Terminal
        | BindingIdentity::Sealed => Ok(BindingSequenceState::Retained),
        // Only the reservation settlement path can present a source arm.
        BindingIdentity::Tentative { .. } => Err(ExecutionError::Refused(
            CommandFailure::UnsupportedCapability,
        )),
        BindingIdentity::Vacant => Err(ExecutionError::Refused(CommandFailure::CommandConflict)),
    }
}

/// Reserve the final receipt, its unfinished owner slot, the due index key and
/// the client floor.
/// The caller holds the target reservation turn, proves the exact current
/// source prepare, and publishes the outer reservation receipt in the same
/// transaction. The final image check includes the outer receipt.
pub(super) fn reserve_binding_sequence(
    connection: &Connection,
    request: &CommandRequest,
    source_claim: [u8; 32],
    due: u64,
    maintenance: ClientId,
    limits: &ExecutionLimits,
) -> Result<bool, ExecutionError> {
    if connection.is_autocommit()
        || !request.id.client.bytes().starts_with(b"RCB1")
        || request.id.client == maintenance
        || request.operation.is_empty()
        || request.operation.len() > 128
        || due == 0
        || due > request.retry_until_ms
        || i64::try_from(due).is_err()
    {
        return Err(ExecutionError::Invalid(
            "binding reservation transaction/client",
        ));
    }
    match binding_identity(connection, request, source_claim, limits)? {
        BindingIdentity::Tentative { due: reserved_due } if due == reserved_due => {
            return Ok(false)
        }
        BindingIdentity::Vacant => {}
        _ => return Err(ExecutionError::Refused(CommandFailure::CommandConflict)),
    }
    let new_child = client(connection, request.id.client)?.is_none();
    let new_maintenance = client(connection, maintenance)?.is_none();
    if occupied_slots(connection)?
        .checked_add(3)
        .is_none_or(|count| count > limits.max_retained_receipts)
        || client_count(connection)?
            .checked_add(usize::from(new_child) + usize::from(new_maintenance))
            .is_none_or(|count| count > limits.max_client_identities)
    {
        return Err(ExecutionError::Refused(CommandFailure::Overloaded));
    }
    connection
        .execute(
            "INSERT INTO __sys_raft_clients (client_id,last_sequence,expired_through)
         VALUES(?1,X'0000000000000000',X'0000000000000000') ON CONFLICT(client_id) DO NOTHING",
            [request.id.client.bytes().as_slice()],
        )
        .map_err(reservation_storage)?;
    insert_receipt(
        connection,
        request,
        Vec::new(),
        Some((source_claim, due)),
        false,
    )
    .map_err(reservation_storage)?;
    if limits.receipt_reserve_bytes != 0 {
        let usage = crate::storage::CommandDatabase::capacity(connection, limits.max_image_bytes)
            .map_err(storage)?;
        limits
            .check_capacity(
                usage.application_bytes,
                usage.receipt_bytes,
                usage.structural_reserve_bytes,
            )
            .map_err(ExecutionError::Refused)?;
    }
    Ok(true)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BindingReservationDecision {
    Armed,
    AbortedBeforeArm,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BindingSettlementOutcome {
    Sealed = 1,
    OriginalReceipt = 2,
    AbortedBeforeArm = 3,
    Expired = 4,
    Interrupted = 5,
}

impl BindingSettlementOutcome {
    pub(crate) fn accepts_invocation(result: &[u8]) -> bool {
        matches!(result, [state] if [Self::Interrupted as u8, Self::OriginalReceipt as u8, Self::Expired as u8].contains(state))
    }
}

/// Resolve the reserved row in its existing slot. The target turn and the
/// exact source arm or abort are required before invoking this writer.
pub(super) fn settle_binding_reservation(
    connection: &Connection,
    request: &CommandRequest,
    source_claim: [u8; 32],
    decision: BindingReservationDecision,
    limits: &ExecutionLimits,
    now: u64,
) -> Result<bool, ExecutionError> {
    if connection.is_autocommit() || !request.id.client.bytes().starts_with(b"RCB1") {
        return Err(ExecutionError::Invalid(
            "binding reservation transaction/client",
        ));
    }
    let identity = binding_identity(connection, request, source_claim, limits)?;
    let id = request.id.client.bytes();
    let sequence = request.id.sequence().to_be_bytes();
    let predecessor = request.id.sequence() - 1;
    match (decision, identity) {
        (BindingReservationDecision::Armed, BindingIdentity::Tentative { due }) => {
            let reservation = sealed_binding_reservation(&source_claim, due);
            let changed = connection
                .execute(
                    "UPDATE __sys_raft_receipts SET rpc_owner=3,rpc_due=NULL,binding_reservation=?4
                 WHERE client_id=?1 AND sequence=?2 AND rpc_owner=4 AND binding_reservation=?3 AND rpc_due=?5",
                    params![id.as_slice(), sequence.as_slice(), source_claim.as_slice(),
                        reservation.as_slice(), due.to_be_bytes().as_slice()],
                )
                .map_err(storage)?;
            if changed != 1 {
                return Err(corrupt());
            }
            advance_tentative_binding_client(connection, request)?;
            Ok(true)
        }
        (BindingReservationDecision::Armed, BindingIdentity::Unfinished { step, due }) => {
            let selection = InvocationSettlement {
                client: id,
                sequence: request.id.sequence(),
                step,
                due,
            };
            if settle_invocation(connection, selection, request.durability, now)
                .map_err(super::execution::private_failure)?
            {
                Ok(true)
            } else {
                Err(ExecutionError::Busy)
            }
        }
        (BindingReservationDecision::AbortedBeforeArm, BindingIdentity::Tentative { .. }) => {
            let changed = connection
                .execute(
                    "DELETE FROM __sys_raft_receipts
                 WHERE client_id=?1 AND sequence=?2 AND rpc_owner=4 AND binding_reservation=?3",
                    params![id.as_slice(), sequence.as_slice(), source_claim.as_slice()],
                )
                .map_err(storage)?;
            if changed != 1 {
                return Err(corrupt());
            }
            if predecessor == 0 {
                let removed = connection
                    .execute(
                        "DELETE FROM __sys_raft_clients WHERE client_id=?1
                     AND owner_reserved=0 AND last_sequence=X'0000000000000000'
                     AND expired_through=X'0000000000000000'",
                        [id.as_slice()],
                    )
                    .map_err(storage)?;
                if removed != 1 {
                    return Err(corrupt());
                }
            }
            Ok(true)
        }
        (
            BindingReservationDecision::Armed,
            BindingIdentity::Sealed
            | BindingIdentity::Terminal
            | BindingIdentity::Interrupted
            | BindingIdentity::Expired,
        )
        | (BindingReservationDecision::AbortedBeforeArm, BindingIdentity::Vacant) => Ok(false),
        _ => Err(ExecutionError::Refused(CommandFailure::CommandConflict)),
    }
}

/// Inspect the exact result without admitting a receipt or client. The caller
/// supplies target writer exclusion and the proof of the selected version.
pub(super) fn observe_binding_settlement(
    connection: &Connection,
    request: &CommandRequest,
    source_claim: [u8; 32],
    decision: BindingReservationDecision,
    limits: &ExecutionLimits,
    cell_sequence: u64,
) -> Result<Option<BindingSettlementOutcome>, ExecutionError> {
    use BindingReservationDecision::{AbortedBeforeArm, Armed};
    use BindingSettlementOutcome as Outcome;

    if !request.id.client.bytes().starts_with(b"RCB1") {
        return Err(ExecutionError::Invalid("binding settlement client"));
    }
    let identity = if has_receipt_schema(connection, cell_sequence)? {
        binding_identity(connection, request, source_claim, limits)?
    } else if request.id.sequence() == 1 {
        BindingIdentity::Vacant
    } else {
        return Err(ExecutionError::Refused(CommandFailure::SequenceGap {
            next: 1,
        }));
    };
    match (decision, identity) {
        (Armed, BindingIdentity::Sealed) => Ok(Some(Outcome::Sealed)),
        (Armed, BindingIdentity::Terminal) => Ok(Some(Outcome::OriginalReceipt)),
        (Armed, BindingIdentity::Interrupted) => Ok(Some(Outcome::Interrupted)),
        // The source arm proves this sequence was never reusable. Past the
        // receipt horizon the floor proves exclusion for lane cleanup only.
        (Armed, BindingIdentity::Expired) => Ok(Some(Outcome::Expired)),
        (Armed, BindingIdentity::Unfinished { .. }) => Ok(None),
        (AbortedBeforeArm, BindingIdentity::Vacant) => Ok(Some(Outcome::AbortedBeforeArm)),
        (_, BindingIdentity::Tentative { .. }) => Ok(None),
        _ => Err(ExecutionError::Refused(CommandFailure::CommandConflict)),
    }
}
