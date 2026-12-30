// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Protected queue rows. All mutations run inside the caller's savepoint.
use super::{as_framework_sql, with, with_application_storage_write};
use crate::application::cell_queue::{Delivery, Error, Message, MessageId, Policy, Receipt, Stats};
use anyhow::{ensure, Context as _, Result};
use rand::RngCore;
use rusqlite::{params, Connection, OptionalExtension, Row};

const SCHEMA: &str = include_str!("cell_queue.sql");

fn exists(db: &Connection) -> rusqlite::Result<bool> {
    db.prepare_cached("SELECT EXISTS(SELECT 1 FROM main.sqlite_schema WHERE type='table' AND name='__sys_cell_queue')")?
        .query_row([], |row| row.get(0))
}

pub(super) fn validate_existing(db: &Connection) -> Result<()> {
    if exists(db)? {
        db.prepare("SELECT queue,seq,id,body,due,attempts,lease FROM main.__sys_cell_queue INDEXED BY __sys_cell_queue_due WHERE automatic=1 AND due IS NOT NULL LIMIT 0")?;
        db.prepare(
            "SELECT queue FROM main.__sys_cell_queue INDEXED BY __sys_cell_queue_named LIMIT 0",
        )?;
    }
    Ok(())
}

/// Business state must not disappear underneath an outstanding delivery.
pub(super) fn check_clear(db: &Connection) -> Result<()> {
    if exists(db)? {
        let pending: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM main.__sys_cell_queue)",
            [],
            |row| row.get(0),
        )?;
        ensure!(
            !pending,
            "PendingDelivery: drain cell queues before clearing storage"
        );
    }
    Ok(())
}

fn read<T: Default>(scope: &str, op: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
    with(scope, |db| {
        as_framework_sql(|| {
            if exists(db)? {
                op(db)
            } else {
                Ok(T::default())
            }
        })
    })
    .context("cell queue storage is not active")?
}

fn write<T>(scope: &str, op: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
    with_application_storage_write(scope, |db| {
        as_framework_sql(|| {
            ensure!(
                !db.is_autocommit(),
                "cell queue requires an active transaction"
            );
            if !exists(db)? {
                db.execute_batch(SCHEMA)?;
            }
            op(db)
        })
    })
}

fn nonce() -> [u8; 16] {
    let mut bytes = [0; 16];
    crate::asyncrt::rng("cell-queue").fill_bytes(&mut bytes);
    bytes
}

pub(crate) fn enqueue(
    scope: &str,
    name: &str,
    policy: Policy,
    body: &[u8],
    at: i64,
) -> Result<MessageId> {
    write(scope, |db| {
        let (count, mode): (u32, Option<bool>) = db
            .prepare_cached(
                "SELECT count(*),min(automatic) FROM main.__sys_cell_queue WHERE queue=?1",
            )?
            .query_row([name], |r| Ok((r.get(0)?, r.get(1)?)))?;
        ensure!(mode.is_none_or(|v| v == policy.automatic), Error::WrongMode);
        ensure!(count < policy.max_messages, Error::Capacity);
        let id = nonce();
        db.prepare_cached(
            "INSERT INTO main.__sys_cell_queue(queue,automatic,id,body,due) VALUES(?1,?2,?3,?4,?5)",
        )?
        .execute(params![name, policy.automatic, id, body, at])?;
        Ok(id)
    })
}

fn message(r: &Row<'_>) -> rusqlite::Result<Message> {
    Ok(Message {
        id: r.get(0)?,
        body: r.get(1)?,
    })
}

pub(crate) fn pop(scope: &str, name: &str, now: i64) -> Result<Option<Message>> {
    write(scope, |db| {
        Ok(db
            .prepare_cached(
                "DELETE FROM main.__sys_cell_queue WHERE seq=(
            SELECT seq FROM main.__sys_cell_queue WHERE queue=?1 AND automatic=0 AND due<=?2
            ORDER BY due,seq LIMIT 1) RETURNING id,body",
            )?
            .query_row(params![name, now], message)
            .optional()?)
    })
}

pub(crate) fn next(scope: &str) -> Result<Option<(String, i64)>> {
    read(scope, |db| {
        let mut statement = db.prepare_cached(
            "SELECT queue,due FROM main.__sys_cell_queue WHERE automatic=1
             AND due IS NOT NULL ORDER BY due,seq LIMIT 1",
        )?;
        Ok(statement
            .query_row([], |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()?)
    })
}

pub(crate) fn claim(
    scope: &str,
    name: String,
    policy: Policy,
    now: i64,
) -> Result<Option<Delivery>> {
    write(scope, |db| {
        let mut statement = db.prepare_cached(
            "SELECT id,body,attempts FROM main.__sys_cell_queue
             WHERE queue=?1 AND automatic=1 AND due<=?2 ORDER BY due,seq LIMIT 1",
        )?;
        let (message, attempts): (Message, u32) =
            statement.query_row(params![name, now], |r| Ok((message(r)?, r.get(2)?)))?;
        if attempts >= policy.max_attempts {
            db.prepare_cached("UPDATE main.__sys_cell_queue SET due=NULL,lease=NULL WHERE id=?1")?
                .execute([message.id])?;
            return Ok(None);
        }
        let lease = nonce();
        let until = now
            .checked_add(i64::from(policy.visibility_timeout_ms))
            .context("cell queue lease overflow")?;
        db.prepare_cached(
            "UPDATE main.__sys_cell_queue SET attempts=attempts+1,lease=?2,due=?3 WHERE id=?1",
        )?
        .execute(params![message.id, lease, until])?;
        Ok(Some(Delivery {
            queue: name,
            receipt: Receipt {
                id: message.id,
                lease,
            },
            message,
            attempt: attempts + 1,
            leased_until_ms: until,
        }))
    })
}

pub(crate) enum Settlement {
    Ack,
    Retry(u32),
    Dead,
}

pub(crate) fn settle(
    scope: &str,
    name: &str,
    policy: Policy,
    receipt: &Receipt,
    action: Settlement,
    now: i64,
) -> Result<()> {
    write(scope, |db| {
        let changed = match action {
            Settlement::Ack => {
                let mut delete = db.prepare_cached(
                    "DELETE FROM main.__sys_cell_queue WHERE queue=?1 AND id=?2 AND lease=?3 AND due>?4",
                )?;
                delete.execute(params![name, receipt.id, receipt.lease, now])?
            }
            other => {
                let due = match other {
                    Settlement::Retry(delay) => Some(
                        now.checked_add(i64::from(delay))
                            .context("cell queue retry overflow")?,
                    ),
                    _ => None,
                };
                let mut update = db.prepare_cached(
                    "UPDATE main.__sys_cell_queue SET lease=NULL,due=CASE WHEN attempts<?5 THEN ?6 END
                     WHERE queue=?1 AND id=?2 AND lease=?3 AND due>?4",
                )?;
                update.execute(params![
                    name,
                    receipt.id,
                    receipt.lease,
                    now,
                    policy.max_attempts,
                    due
                ])?
            }
        };
        ensure!(changed == 1, Error::StaleReceipt);
        Ok(())
    })
}

pub(crate) fn stats(scope: &str, name: &str) -> Result<Stats> {
    read(scope, |db| {
        let mut statement = db.prepare_cached(
            "SELECT count(due)-count(lease),count(lease),count(*)-count(due)
             FROM main.__sys_cell_queue WHERE queue=?1",
        )?;
        Ok(statement.query_row([name], |r| {
            Ok(Stats {
                pending: r.get(0)?,
                leased: r.get(1)?,
                dead: r.get(2)?,
            })
        })?)
    })
}

pub(crate) fn oldest_dead_letter(scope: &str, name: &str) -> Result<Option<Message>> {
    read(scope, |db| {
        Ok(db.prepare_cached(
        "SELECT id,body FROM main.__sys_cell_queue WHERE queue=?1 AND due IS NULL ORDER BY seq LIMIT 1")?
        .query_row([name], message).optional()?)
    })
}

pub(crate) fn redrive(scope: &str, name: &str, id: MessageId, now: i64) -> Result<()> {
    write(scope, |db| {
        let mut statement = db.prepare_cached(
            "UPDATE main.__sys_cell_queue SET attempts=0,due=?3 WHERE queue=?1 AND id=?2 AND due IS NULL",
        )?;
        ensure!(
            statement.execute(params![name, id, now])? == 1,
            Error::NoDeadLetter
        );
        Ok(())
    })
}

pub(crate) fn discard(scope: &str, name: &str, id: MessageId) -> Result<()> {
    write(scope, |db| {
        ensure!(
            db.prepare_cached(
                "DELETE FROM main.__sys_cell_queue WHERE queue=?1 AND id=?2 AND due IS NULL"
            )?
            .execute(params![name, id])?
                == 1,
            Error::NoDeadLetter
        );
        Ok(())
    })
}
