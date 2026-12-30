// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::error;
use crate::application::storage::{SqlRow, SqlValue};
use anyhow::Result;

pub(super) const ACTIVE_BATCHES: &str = "SELECT COUNT(DISTINCT lease_id) AS count
    FROM __sys_queue_messages INDEXED BY __sys_queue_messages_lease
    WHERE lease_id IS NOT NULL AND leased_until>?";

// Read payloads only for the rows that actually receive the new lease.
// Expired and purged rows must stay in this ordering for reclamation.
pub(super) const CANDIDATES: &str = "SELECT seq,enqueued_at,visible_at,attempts,
        lease_id,lease_generation,leased_until,purge_on_settle
    FROM __sys_queue_messages
    WHERE dlq_target IS NULL AND (
        (purge_on_settle=1 AND (lease_id IS NULL OR leased_until<=?1))
        OR (purge_on_settle=0 AND visible_at<=?1 AND (lease_id IS NULL OR leased_until<=?1)))
    ORDER BY visible_at,seq LIMIT ?2";

pub(super) const NEXT_CONSUMER_LEASE: &str = "SELECT leased_until
    FROM __sys_queue_messages INDEXED BY __sys_queue_messages_lease
    WHERE lease_id IS NOT NULL AND leased_until>?
    ORDER BY leased_until,seq LIMIT 1";

pub(super) const NEXT_PURGE_LEASE: &str = "SELECT leased_until
    FROM __sys_queue_messages INDEXED BY __sys_queue_messages_purge_due
    WHERE purge_on_settle=1 AND lease_id IS NOT NULL AND leased_until IS NOT NULL
    ORDER BY leased_until,seq LIMIT 1";

pub(super) const SETTLEMENT_MEMBERS: &str = "SELECT seq,id,attempts,lease_generation,
    purge_on_settle,CASE WHEN leased_until>? THEN 1 ELSE 0 END AS lease_live
    FROM __sys_queue_messages WHERE lease_id=? ORDER BY seq";

pub(super) fn text(row: &SqlRow, key: &str) -> Result<String> {
    match row.get(key) {
        Some(SqlValue::Text(value)) => Ok(value.clone()),
        _ => Err(error(format!("invalid stored {key}"))),
    }
}

pub(super) fn number(row: &SqlRow, key: &str) -> Result<i64> {
    match row.get(key) {
        Some(SqlValue::Integer(value)) => Ok(*value),
        _ => Err(error(format!("invalid stored {key}"))),
    }
}

pub(super) fn optional_number(row: &SqlRow, key: &str) -> Result<Option<i64>> {
    match row.get(key) {
        Some(SqlValue::Null) => Ok(None),
        _ => number(row, key).map(Some),
    }
}

pub(super) fn optional_text(row: &SqlRow, key: &str) -> Result<Option<String>> {
    match row.get(key) {
        Some(SqlValue::Null) => Ok(None),
        _ => text(row, key).map(Some),
    }
}

pub(super) fn blob(row: &SqlRow, key: &str) -> Result<Vec<u8>> {
    match row.get(key) {
        Some(SqlValue::Blob(value)) => Ok(value.clone()),
        _ => Err(error(format!("invalid stored {key}"))),
    }
}

pub(super) fn sql_text(value: Option<String>) -> SqlValue {
    value.map(SqlValue::Text).unwrap_or(SqlValue::Null)
}
