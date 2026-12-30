// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use crate::application::Storage;
use anyhow::{ensure, Result};

use super::sql::text;

fn committed(storage: &Storage) -> Result<i64> {
    let rows = storage.system_sql_read(
        "SELECT value FROM __sys_queue_meta WHERE name='logical_ms'",
        &[],
    )?;
    let Some(row) = rows.first() else {
        return Ok(0);
    };
    let at: i64 = text(row, "value")?.parse()?;
    ensure!(at >= 0, "invalid persisted Queue clock");
    Ok(at)
}

/// Derive an observation from a pinned image without writing through it.
pub(super) fn observe(storage: &Storage, sampled: i64) -> Result<i64> {
    if !storage.is_raft() {
        return Ok(sampled);
    }
    Ok(sampled.max(committed(storage)?))
}

/// Capture time in the owning broker turn, before deciding a deadline or
/// returning a stale settlement. The floor survives a later owner's rewind.
pub(super) fn capture(storage: &Storage, sampled: i64) -> Result<i64> {
    if !storage.is_raft() {
        return Ok(sampled);
    }
    let prior = committed(storage)?;
    if sampled <= prior {
        return Ok(prior);
    }
    storage.system_sql(
        "INSERT INTO __sys_queue_meta(name,value) VALUES ('logical_ms',?)
         ON CONFLICT(name) DO UPDATE SET value=excluded.value",
        &[sampled.to_string().into()],
    )?;
    Ok(sampled)
}

#[cfg(test)]
#[path = "clock_tests.rs"]
mod tests;
