// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Fixed-width backing for named-binding source recovery receipts.

use super::execution::{storage, CommandRequest, ExecutionError};
use super::receipts::{self, corrupt, reservation_storage};
use crate::storage::raft_binding_recovery::{CLAIM, CONFIRM, SETTLE, SETTLE_ABORT, SETTLE_ARMED};
use crate::storage::CachedSql;
use cellule_logic::consensus::{ClientId, CommandFailure, CommandId, Durability};
use rusqlite::{params, Connection, OptionalExtension};

const OPERATIONS: [&str; 5] = [CLAIM, SETTLE, SETTLE_ABORT, SETTLE_ARMED, CONFIRM];
const EMPTY: [u8; 73] = [0; 73];

pub(super) fn install(connection: &Connection) -> rusqlite::Result<()> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS __sys_raft_recovery_receipts (
            client_id BLOB NOT NULL CHECK(typeof(client_id)='blob' AND length(client_id)=16),
            sequence BLOB NOT NULL CHECK(typeof(sequence)='blob' AND length(sequence)=8
                AND sequence>X'0000000000000000'),
            body BLOB NOT NULL CHECK(typeof(body)='blob' AND length(body)=73),
            PRIMARY KEY(client_id,sequence)
        ) WITHOUT ROWID;",
    )
}

pub(super) struct Receipt {
    pub(super) operation: &'static str,
    pub(super) contract_digest: [u8; 32],
    pub(super) request_digest: [u8; 32],
    pub(super) result: u8,
    pub(super) durability: Durability,
    pub(super) retry_until_ms: u64,
    pub(super) pinned: bool,
}

impl Receipt {
    fn decode(body: [u8; 73]) -> Result<Self, ExecutionError> {
        // The final byte contains the operation, one-byte result, durability
        // and pin. A reserved slot has an entirely zero payload.
        let flags = body[72];
        let operation = usize::from(flags & 7)
            .checked_sub(1)
            .and_then(|index| OPERATIONS.get(index))
            .ok_or_else(corrupt)?;
        let result = (flags >> 3) & 7;
        let pinned = flags & 128 != 0;
        if !valid_result(operation, result, pinned) {
            return Err(corrupt());
        }
        Ok(Self {
            operation,
            contract_digest: body[..32].try_into().map_err(|_| corrupt())?,
            request_digest: body[32..64].try_into().map_err(|_| corrupt())?,
            result,
            durability: if flags & 64 == 0 {
                Durability::Quorum
            } else {
                Durability::S3
            },
            retry_until_ms: u64::from_be_bytes(body[64..72].try_into().map_err(|_| corrupt())?),
            pinned,
        })
    }
}

fn valid_result(operation: &str, result: u8, pinned: bool) -> bool {
    match operation {
        CLAIM => result <= 4 && (result != 0 || !pinned),
        CONFIRM => result == 1 && !pinned,
        _ => result == 1,
    }
}

fn body(connection: &Connection, id: CommandId) -> Result<Option<[u8; 73]>, ExecutionError> {
    connection
        .cached_row(
            "SELECT body FROM __sys_raft_recovery_receipts WHERE client_id=?1 AND sequence=?2",
            params![
                id.client.bytes().as_slice(),
                id.sequence().to_be_bytes().as_slice(),
            ],
            |row| row.get(0),
        )
        .optional()
        .map_err(storage)
}

pub(super) fn read(
    connection: &Connection,
    id: CommandId,
) -> Result<Option<Receipt>, ExecutionError> {
    let Some(body) = body(connection, id)? else {
        return Ok(None);
    };
    ensure_exclusive(connection, id)?;
    Receipt::decode(body).map(Some)
}

fn ensure_exclusive(connection: &Connection, id: CommandId) -> Result<(), ExecutionError> {
    let ordinary = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM __sys_raft_receipts WHERE client_id=?1 AND sequence=?2)",
            params![
                id.client.bytes().as_slice(),
                id.sequence().to_be_bytes().as_slice()
            ],
            |row| row.get::<_, bool>(0),
        )
        .map_err(storage)?;
    if ordinary {
        return Err(corrupt());
    }
    Ok(())
}

pub(super) fn latest_operation(
    connection: &Connection,
    owner: ClientId,
) -> Result<Option<&'static str>, ExecutionError> {
    let body = connection
        .query_row(
            "SELECT r.body FROM __sys_raft_clients c JOIN __sys_raft_recovery_receipts r
          ON r.client_id=c.client_id AND r.sequence=c.last_sequence WHERE c.client_id=?1",
            [owner.bytes().as_slice()],
            |row| row.get::<_, [u8; 73]>(0),
        )
        .optional()
        .map_err(storage)?;
    Ok(body
        .map(Receipt::decode)
        .transpose()?
        .map(|receipt| receipt.operation))
}

pub(super) fn funded(connection: &Connection, id: CommandId) -> Result<bool, ExecutionError> {
    match body(connection, id)? {
        Some(EMPTY) => Ok(true),
        None => Ok(false),
        Some(_) => Err(corrupt()),
    }
}

/// Update a funded identity in place. An unrelated system command releases
/// that head slot to write its ordinary receipt. The enclosing transaction
/// must restore the remaining funding before it can commit.
pub(super) fn record(
    connection: &Connection,
    request: &CommandRequest,
    result: &[u8],
    pinned: bool,
) -> Result<bool, ExecutionError> {
    if !funded(connection, request.id)? {
        return Ok(false);
    }
    let id = request.id.client;
    let sequence = request.id.sequence();
    let (last, _) = receipts::client(connection, id)?.ok_or_else(corrupt)?;
    if connection.is_autocommit() || last.checked_add(1) != Some(sequence) {
        return Err(corrupt());
    }
    ensure_exclusive(connection, request.id)?;
    let operation = OPERATIONS
        .iter()
        .position(|known| *known == request.operation);
    let changed = match operation {
        Some(operation) => {
            let [result] = *result else {
                return Err(corrupt());
            };
            if !valid_result(&request.operation, result, pinned) {
                return Err(corrupt());
            }
            let mut payload = EMPTY;
            payload[..32].copy_from_slice(&request.contract_digest);
            payload[32..64].copy_from_slice(&request.request_digest);
            payload[64..72].copy_from_slice(&request.retry_until_ms.to_be_bytes());
            payload[72] = (operation as u8 + 1)
                | (result << 3)
                | (u8::from(request.durability == Durability::S3) << 6)
                | (u8::from(pinned) << 7);
            connection.execute(
                "UPDATE __sys_raft_recovery_receipts SET body=?3
                 WHERE client_id=?1 AND sequence=?2 AND body=zeroblob(73)",
                params![
                    id.bytes().as_slice(),
                    sequence.to_be_bytes().as_slice(),
                    payload.as_slice()
                ],
            )
        }
        None => connection.execute(
            "DELETE FROM __sys_raft_recovery_receipts
             WHERE client_id=?1 AND sequence=?2 AND body=zeroblob(73)",
            params![id.bytes().as_slice(), sequence.to_be_bytes().as_slice()],
        ),
    }
    .map_err(reservation_storage)?;
    if changed != 1 {
        return Err(corrupt());
    }
    Ok(operation.is_some())
}

pub(super) fn release_pin(
    connection: &Connection,
    id: CommandId,
    operation: &str,
    request_digest: [u8; 32],
    result: u8,
    retry_until_ms: u64,
    durability: Durability,
) -> Result<bool, ExecutionError> {
    let Some(old) = body(connection, id)? else {
        return Ok(false);
    };
    ensure_exclusive(connection, id)?;
    let receipt = Receipt::decode(old)?;
    if receipt.operation != operation
        || receipt.request_digest != request_digest
        || receipt.result != result
        || receipt.retry_until_ms != retry_until_ms
        || receipt.durability != durability
        || !receipt.pinned
    {
        return Err(corrupt());
    }
    let mut new = old;
    new[72] &= 127;
    let changed = connection
        .execute(
            "UPDATE __sys_raft_recovery_receipts SET body=?3
         WHERE client_id=?1 AND sequence=?2 AND body=?4",
            params![
                id.client.bytes().as_slice(),
                id.sequence().to_be_bytes().as_slice(),
                new.as_slice(),
                old.as_slice()
            ],
        )
        .map_err(reservation_storage)?;
    if changed != 1 {
        return Err(corrupt());
    }
    Ok(true)
}

/// Keep one contiguous suffix over the scoped owner's consumed floor. All
/// rows in this tree have the same packed width, including retired receipts.
/// Releasing unused suffix entries never promotes a larger interior record.
pub(super) fn reconcile(
    connection: &Connection,
    owner: ClientId,
    owed: usize,
) -> Result<(), ExecutionError> {
    let floor = receipts::client(connection, owner)?;
    if connection.is_autocommit() || (floor.is_none() && owed != 0) {
        return Err(corrupt());
    }
    let last = floor.map_or(0, |(last, _)| last);
    let owner = owner.bytes();
    let (count, first, tail, occupied): (u64, Option<[u8; 8]>, Option<[u8; 8]>, u64) = connection
        .cached_row(
            "SELECT count(*),min(sequence),max(sequence),coalesce(sum(body!=zeroblob(73)),0)
             FROM __sys_raft_recovery_receipts WHERE client_id=?1 AND sequence>?2",
            params![owner.as_slice(), last.to_be_bytes().as_slice()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .map_err(storage)?;
    if floor.is_none() && count != 0 {
        return Err(corrupt());
    }
    let exhausted = || ExecutionError::Refused(CommandFailure::Overloaded);
    let old_tail = last.checked_add(count).ok_or_else(corrupt)?;
    let new_tail = last.checked_add(owed as u64).ok_or_else(exhausted)?;
    match (first, tail) {
        (None, None) if count == 0 => {}
        (Some(first), Some(tail))
            if Some(u64::from_be_bytes(first)) == last.checked_add(1)
                && u64::from_be_bytes(tail) == old_tail
                && occupied == 0 => {}
        _ => return Err(corrupt()),
    }
    let maximum_tail = old_tail.max(new_tail);
    if maximum_tail > last {
        let collision = connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM __sys_raft_receipts
             WHERE client_id=?1 AND sequence>?2 AND sequence<=?3)",
                params![
                    owner.as_slice(),
                    last.to_be_bytes().as_slice(),
                    new_tail.to_be_bytes().as_slice()
                ],
                |row| row.get::<_, bool>(0),
            )
            .map_err(storage)?;
        if collision {
            return Err(corrupt());
        }
    }
    if new_tail > old_tail {
        let mut insert = connection.prepare(
            "INSERT INTO __sys_raft_recovery_receipts(client_id,sequence,body) VALUES(?1,?2,zeroblob(73))",
        ).map_err(storage)?;
        for sequence in old_tail + 1..=new_tail {
            insert
                .execute(params![owner.as_slice(), sequence.to_be_bytes().as_slice()])
                .map_err(reservation_storage)?;
        }
    } else if old_tail > new_tail {
        let removed = connection.execute(
            "DELETE FROM __sys_raft_recovery_receipts WHERE client_id=?1 AND sequence>?2 AND body=zeroblob(73)",
            params![owner.as_slice(), new_tail.to_be_bytes().as_slice()],
        ).map_err(reservation_storage)?;
        if removed as u64 != old_tail - new_tail {
            return Err(corrupt());
        }
    }
    Ok(())
}
