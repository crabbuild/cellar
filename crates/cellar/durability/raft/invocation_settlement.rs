// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! The shared effect owner settles an expired RPC without reopening its callback.

use super::execution::{storage, ExecutionError};
use anyhow::{ensure, Result};
use cellar_logic::consensus::{ClientId, CommandFailure, CommandId, Durability};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

pub(crate) const OPERATION: &str = "__sys_raft_invocation_settle";
pub(crate) const MAX_KEY_BYTES: usize = 192;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Key {
    client: [u8; 16],
    sequence: u64,
    step: u64,
    deadline: u64,
}

fn has_table(connection: &Connection, table: &str) -> rusqlite::Result<bool> {
    let kind: Option<String> = connection
        .query_row(
            "SELECT type FROM sqlite_schema WHERE name=?1",
            [table],
            |row| row.get(0),
        )
        .optional()?;
    match kind.as_deref() {
        None => Ok(false),
        Some("table") => Ok(true),
        _ => Err(rusqlite::Error::InvalidQuery),
    }
}

pub(super) fn count(connection: &Connection, limit: usize) -> Result<usize, ExecutionError> {
    connection.query_row(
        "SELECT count(*) FROM (SELECT 1 FROM __sys_raft_receipts WHERE rpc_due_at IS NOT NULL LIMIT ?1)",
        [limit], |row| row.get(0),
    ).map_err(storage)
}

pub(super) fn summarize(
    connection: &Connection,
    limit: u32,
) -> Result<Option<u64>, ExecutionError> {
    if !has_table(connection, "__sys_raft_receipts").map_err(storage)? {
        return Ok(None);
    }
    let (count, earliest): (u64, Option<u64>) = connection
        .query_row(
            "SELECT count(*), min(rpc_due_at) FROM
         (SELECT rpc_due_at FROM __sys_raft_receipts WHERE rpc_due_at IS NOT NULL LIMIT ?1)",
            [u64::from(limit) + 1],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(storage)?;
    if count > u64::from(limit) || earliest == Some(0) {
        return Err(ExecutionError::Invalid("invocation effect summary"));
    }
    Ok(earliest)
}

fn decode(bytes: Vec<u8>) -> Result<u64> {
    Ok(u64::from_be_bytes(
        bytes.try_into().map_err(|_| CommandFailure::CorruptState)?,
    ))
}

fn minimum(value: u8) -> Result<Durability> {
    match value {
        0 => Ok(Durability::Quorum),
        1 => Ok(Durability::S3),
        _ => Err(CommandFailure::CorruptState.into()),
    }
}

pub(super) fn due(connection: &Connection, now: u64) -> Result<Option<(Key, Durability)>> {
    let children = has_table(connection, "__sys_raft_binding_intents")?;
    let sql = if children {
        "SELECT client_id,sequence,rpc_step,rpc_due_at,minimum_durability
         FROM __sys_raft_receipts r WHERE rpc_due_at<=?1 AND NOT EXISTS (
             SELECT 1 FROM __sys_raft_binding_intents b
             WHERE b.parent_client=r.client_id AND b.parent_sequence=r.sequence
             AND (b.phase!=3 OR b.format!=1)
         ) ORDER BY rpc_due_at,client_id,sequence LIMIT 1"
    } else {
        "SELECT client_id,sequence,rpc_step,rpc_due_at,minimum_durability
         FROM __sys_raft_receipts WHERE rpc_due_at<=?1 ORDER BY rpc_due_at,client_id,sequence LIMIT 1"
    };
    let row = connection
        .query_row(sql, [now.min(i64::MAX as u64)], |row| {
            Ok((
                row.get::<_, Vec<u8>>(0)?,
                row.get::<_, Vec<u8>>(1)?,
                row.get::<_, Vec<u8>>(2)?,
                row.get::<_, u64>(3)?,
                row.get::<_, u8>(4)?,
            ))
        })
        .optional()?;
    row.map(|(client, sequence, step, deadline, policy)| {
        let client = client
            .try_into()
            .map_err(|_| CommandFailure::CorruptState)?;
        let sequence = decode(sequence)?;
        let step = decode(step)?;
        CommandId::new(ClientId::new(client)?, sequence)?;
        ensure!(step > 0 && deadline > 0, CommandFailure::CorruptState);
        Ok((
            Key {
                client,
                sequence,
                step,
                deadline,
            },
            minimum(policy)?,
        ))
    })
    .transpose()
}

pub(crate) fn settle(
    connection: &Connection,
    key: &Key,
    now: u64,
    durability: Durability,
) -> Result<bool> {
    ensure!(!connection.is_autocommit(), CommandFailure::CorruptState);
    let command = CommandId::new(ClientId::new(key.client)?, key.sequence)?;
    ensure!(
        key.step > 0 && key.deadline > 0,
        CommandFailure::CorruptState
    );
    if now < key.deadline {
        return Ok(false);
    }
    let client = key.client.as_slice();
    let sequence = key.sequence.to_be_bytes();
    let step = key.step.to_be_bytes();
    let policy: Option<u8> = connection
        .query_row(
            "SELECT minimum_durability FROM __sys_raft_receipts
         WHERE client_id=?1 AND sequence=?2 AND rpc_step=?3 AND rpc_due_at=?4",
            params![client, sequence.as_slice(), step.as_slice(), key.deadline],
            |row| row.get(0),
        )
        .optional()?;
    let Some(policy) = policy else {
        return Ok(false);
    };
    ensure!(
        durability >= minimum(policy)?,
        CommandFailure::UnsupportedCapability
    );
    if has_table(connection, "__sys_raft_binding_intents")? {
        let pending = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM __sys_raft_binding_intents
             WHERE parent_client=?1 AND parent_sequence=?2 AND (phase!=3 OR format!=1))",
            params![client, sequence.as_slice()],
            |row| row.get::<_, bool>(0),
        )?;
        if pending {
            return Ok(false);
        }
    }
    crate::storage::raft_payloads::retire(connection, command)?;
    crate::storage::raft_bindings::clear_resolved(connection, command)?;
    let changed = connection.execute(
        "UPDATE __sys_raft_receipts SET rpc_due_at=NULL,rpc_interrupted=1
         WHERE client_id=?1 AND sequence=?2 AND rpc_step=?3 AND rpc_due_at=?4",
        params![client, sequence.as_slice(), step.as_slice(), key.deadline],
    )?;
    ensure!(changed == 1, CommandFailure::CorruptState);
    Ok(true)
}
