// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::{as_framework_sql, with, with_application_storage_write, with_storage_batch};
use crate::application::cell_workflow::{Error, Instance, Policy, Revision, Status, MAX_INSTANCES};
use anyhow::{Context as _, Result};
use rand::RngCore;
use rusqlite::{params, Connection, OptionalExtension, Row};

const SCHEMA: &str = include_str!("cell_workflow.sql");

fn exists(db: &Connection) -> rusqlite::Result<bool> {
    db.prepare_cached("SELECT EXISTS(SELECT 1 FROM main.sqlite_schema WHERE type='table' AND name='__sys_cell_workflows')")?
        .query_row([], |row| row.get(0))
}

pub(super) fn validate_existing(db: &Connection) -> Result<()> {
    if exists(db)? {
        let count: u32 = db.query_row(
            "SELECT count(*) FROM (SELECT id FROM main.__sys_cell_workflows LIMIT ?1)",
            [MAX_INSTANCES + 1],
            |row| row.get(0),
        )?;
        anyhow::ensure!(
            count <= MAX_INSTANCES,
            "cell workflow table exceeds supported bounds"
        );
        db.prepare("SELECT generation,revision,status,deadline,payload FROM main.__sys_cell_workflows INDEXED BY __sys_cell_workflows_due WHERE deadline IS NOT NULL LIMIT 0")?;
    }
    Ok(())
}

fn read<T: Default>(scope: &str, query: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
    with(scope, |db| {
        as_framework_sql(|| {
            if exists(db)? {
                query(db)
            } else {
                Ok(T::default())
            }
        })
    })
    .context("cell workflow storage is not active")?
}

fn write<T>(scope: &str, operation: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
    with_application_storage_write(scope, |db| {
        as_framework_sql(|| with_storage_batch(db, operation))
    })
}

fn decode_revision(row: &Row<'_>) -> rusqlite::Result<Revision> {
    Ok(Revision {
        generation: row.get(1)?,
        number: row.get(2)?,
    })
}

fn decode_instance(row: &Row<'_>) -> rusqlite::Result<Instance> {
    let status = match row.get(3)? {
        0 => Status::Active {
            deadline_ms: row.get(4)?,
        },
        1 => Status::Completed,
        2 => Status::Failed,
        3 => Status::Cancelled,
        value => return Err(rusqlite::Error::IntegralValueOutOfRange(3, value)),
    };
    Ok(Instance {
        id: row.get(0)?,
        revision: decode_revision(row)?,
        status,
        payload: row.get(5)?,
    })
}

pub(crate) fn get(scope: &str, id: &str) -> Result<Option<Instance>> {
    read(scope, |db| {
        Ok(db.prepare_cached(
        "SELECT id,generation,revision,status,deadline,payload FROM main.__sys_cell_workflows WHERE id=?1",
    )?.query_row([id], decode_instance).optional()?)
    })
}

pub(crate) fn next_deadline(scope: &str) -> Result<Option<i64>> {
    read(scope, |db| {
        Ok(db.prepare_cached(
        "SELECT deadline FROM main.__sys_cell_workflows WHERE deadline IS NOT NULL ORDER BY deadline,id LIMIT 1",
    )?.query_row([], |row| row.get(0)).optional()?)
    })
}

pub(crate) fn due(scope: &str, now: i64, limit: usize) -> Result<Vec<Instance>> {
    read(scope, |db| {
        let mut statement = db.prepare_cached(
            "SELECT id,generation,revision,status,deadline,payload FROM main.__sys_cell_workflows WHERE deadline<=?1 ORDER BY deadline,id LIMIT ?2",
        )?;
        let instances = statement.query_map(params![now, limit as i64], decode_instance)?;
        Ok(instances.collect::<rusqlite::Result<_>>()?)
    })
}

pub(crate) fn create(
    scope: &str,
    id: &str,
    payload: &[u8],
    deadline: Option<i64>,
    policy: Policy,
) -> Result<Revision> {
    write(scope, |db| {
        if !exists(db)? {
            db.execute_batch(SCHEMA)?;
        }
        let already_exists: bool = db
            .prepare_cached("SELECT EXISTS(SELECT 1 FROM main.__sys_cell_workflows WHERE id=?1)")?
            .query_row([id], |row| row.get(0))?;
        anyhow::ensure!(!already_exists, Error::AlreadyExists);
        let at_capacity: bool = db
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM main.__sys_cell_workflows LIMIT 1 OFFSET ?1)",
            )?
            .query_row([policy.max_instances - 1], |row| row.get(0))?;
        anyhow::ensure!(
            !at_capacity,
            Error::Capacity {
                limit: policy.max_instances
            }
        );
        let mut generation = [0; 16];
        crate::asyncrt::rng("cell-workflow-generation").fill_bytes(&mut generation);
        db.prepare_cached("INSERT INTO main.__sys_cell_workflows VALUES(?1,?2,1,0,?3,?4)")?
            .execute(params![id, generation.as_slice(), deadline, payload])?;
        Ok(Revision {
            generation,
            number: 1,
        })
    })
}

fn check_revision(db: &Connection, id: &str, expected: Revision) -> Result<bool> {
    anyhow::ensure!(exists(db)?, Error::NotFound);
    let (current, status): (Revision, i64) = db
        .prepare_cached(
            "SELECT id,generation,revision,status FROM main.__sys_cell_workflows WHERE id=?1",
        )?
        .query_row([id], |row| Ok((decode_revision(row)?, row.get(3)?)))
        .optional()?
        .ok_or(Error::NotFound)?;
    anyhow::ensure!(current == expected, Error::RevisionConflict { current });
    Ok(status != 0)
}

pub(crate) fn transition(
    scope: &str,
    id: &str,
    expected: Revision,
    status: Status,
    payload: &[u8],
) -> Result<Revision> {
    write(scope, |db| {
        anyhow::ensure!(!check_revision(db, id, expected)?, Error::Terminal);
        let number = expected
            .number
            .checked_add(1)
            .ok_or(Error::RevisionExhausted)?;
        let (status, deadline) = match status {
            Status::Active { deadline_ms } => (0, deadline_ms),
            Status::Completed => (1, None),
            Status::Failed => (2, None),
            Status::Cancelled => (3, None),
        };
        db.prepare_cached(
            "UPDATE main.__sys_cell_workflows SET revision=?2,status=?3,deadline=?4,payload=?5 WHERE id=?1",
        )?.execute(params![id, number, status, deadline, payload])?;
        Ok(Revision { number, ..expected })
    })
}

pub(crate) fn remove(scope: &str, id: &str, expected: Revision) -> Result<()> {
    write(scope, |db| {
        anyhow::ensure!(check_revision(db, id, expected)?, Error::StillActive);
        db.prepare_cached("DELETE FROM main.__sys_cell_workflows WHERE id=?1")?
            .execute([id])?;
        Ok(())
    })
}
