// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Fixed framework SQL for one cell-local event log. Deleting all cell storage
//! drops both tables in the existing erasure transaction.

use super::{as_framework_sql, with, with_application_storage_write, with_storage_batch};
use crate::application::event_log::{Cursor, Error, Page, Policy, Record, MAX_RETAINED_RECORDS};
use anyhow::{Context as _, Result};
use rand::RngCore;
use rusqlite::{params, Connection, OptionalExtension};

const SCHEMA: &str = include_str!("event_log.sql");

fn table_exists(connection: &Connection, name: &str) -> Result<bool> {
    Ok(connection
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM main.sqlite_schema WHERE type='table' AND name=?1)",
        )?
        .query_row([name], |row| row.get(0))?)
}

fn incarnation(connection: &Connection) -> Result<Option<[u8; 16]>> {
    if !table_exists(connection, "__sys_cell_event_log")? {
        return Ok(None);
    }
    let (format, id): (i64, Vec<u8>) = connection
        .prepare_cached(
            "SELECT format,incarnation FROM main.__sys_cell_event_log WHERE singleton=1",
        )?
        .query_row([], |row| Ok((row.get(0)?, row.get(1)?)))?;
    anyhow::ensure!(format == 1, "unsupported cell event log format");
    Ok(Some(id.try_into().map_err(|_| {
        anyhow::anyhow!("invalid cell event log incarnation")
    })?))
}

pub(super) fn validate_existing(connection: &Connection) -> Result<()> {
    let exists = incarnation(connection)?.is_some();
    anyhow::ensure!(
        exists == table_exists(connection, "__sys_cell_event_log_records")?,
        "incomplete cell event log schema"
    );
    if exists {
        let (count, first, last): (i64, Option<i64>, Option<i64>) = connection.query_row(
            "SELECT count(*), min(sequence), max(sequence) FROM \
             (SELECT sequence FROM main.__sys_cell_event_log_records LIMIT ?1)",
            [i64::from(MAX_RETAINED_RECORDS) + 1],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;
        anyhow::ensure!(
            (1..=i64::from(MAX_RETAINED_RECORDS)).contains(&count)
                && first.zip(last).is_some_and(
                    |(first, last)| first > 0 && last.checked_sub(first) == Some(count - 1)
                ),
            "invalid cell event log sequence window"
        );
    }
    Ok(())
}

pub(crate) fn append(scope: &str, policy: Policy, payload: &[u8]) -> Result<i64> {
    with_application_storage_write(scope, |connection| {
        as_framework_sql(|| {
            with_storage_batch(connection, |connection| {
                append_record(connection, policy, payload)
            })
        })
    })
}

fn append_record(connection: &Connection, policy: Policy, payload: &[u8]) -> Result<i64> {
    if incarnation(connection)?.is_none() {
        connection.execute_batch(SCHEMA)?;
        let mut id = [0u8; 16];
        crate::asyncrt::rng("cell-event-log-incarnation").fill_bytes(&mut id);
        connection.execute(
            "INSERT INTO main.__sys_cell_event_log VALUES(1,1,?1)",
            [id.as_slice()],
        )?;
    }
    let last: Option<i64> = connection
        .prepare_cached(
            "SELECT sequence FROM main.__sys_cell_event_log_records ORDER BY sequence DESC LIMIT 1",
        )?
        .query_row([], |row| row.get(0))
        .optional()?;
    let sequence = last
        .unwrap_or(0)
        .checked_add(1)
        .ok_or(Error::SequenceExhausted)?;
    connection
        .prepare_cached(
            "INSERT INTO main.__sys_cell_event_log_records(sequence,payload) VALUES(?1,?2)",
        )?
        .execute(params![sequence, payload])?;
    let expired = sequence - i64::from(policy.retained_records);
    if expired > 0 {
        connection
            .prepare_cached("DELETE FROM main.__sys_cell_event_log_records WHERE sequence<=?1")?
            .execute([expired])?;
    }
    Ok(sequence)
}

pub(crate) fn read(scope: &str, after: Option<&Cursor>, limit: usize) -> Result<Page> {
    // Keep the connection borrowed for the entire observation. Native and
    // Raft writes use this same owning connection or publish a new image.
    with(scope, |connection| {
        as_framework_sql(|| read_page(connection, after, limit))
    })
    .context("cell event log storage is not active")?
}

fn read_page(connection: &Connection, after: Option<&Cursor>, limit: usize) -> Result<Page> {
    let Some(incarnation) = incarnation(connection)? else {
        anyhow::ensure!(after.is_none(), Error::InvalidCursor);
        return Ok(Page::default());
    };
    let mut statement = connection.prepare_cached(
        "SELECT sequence,payload FROM main.__sys_cell_event_log_records WHERE sequence>?1 ORDER BY sequence LIMIT ?2",
    )?;
    let position = after.map_or(0, |cursor| cursor.after);
    if let Some(cursor) = after {
        anyhow::ensure!(cursor.incarnation == incarnation, Error::InvalidCursor);
        let last: i64 = connection.prepare_cached(
            "SELECT sequence FROM main.__sys_cell_event_log_records ORDER BY sequence DESC LIMIT 1",
        )?.query_row([], |row| row.get(0))?;
        anyhow::ensure!(position <= last, Error::InvalidCursor);
    }
    let mut rows = statement.query(params![position, limit as i64 + 1])?;
    let mut records = Vec::new();
    while records.len() < limit {
        let Some(row) = rows.next()? else { break };
        let sequence: i64 = row.get(0)?;
        if records.is_empty() && after.is_some() && position < sequence - 1 {
            return Err(Error::CursorExpired {
                first_available: sequence,
            }
            .into());
        }
        records.push(Record {
            sequence,
            payload: row.get(1)?,
        });
    }
    let has_more = rows.next()?.is_some();
    let next = records
        .last()
        .map(|record| Cursor {
            incarnation,
            after: record.sequence,
        })
        .or_else(|| after.cloned());
    Ok(Page {
        records,
        next,
        has_more,
    })
}
