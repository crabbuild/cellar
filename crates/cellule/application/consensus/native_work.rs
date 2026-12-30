// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Committed, generation-fenced ordinary callbacks. The manifest projects the
//! earliest deadline; only a command against the selected image claims work.

use crate::storage::CachedSql;
use anyhow::{ensure, Result};
use cellule_logic::consensus::{CommandFailure, Durability};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

pub(crate) const OPERATION: &str = "__sys_raft_native_work";

// Each claim carries the admitted callback budget. The extra second prevents a
// fresh claim from racing the former owner before its execution deadline.
const LEASE_MS: u64 = 61_000;
const MAX_REASONS: usize = 16;
const FACET_PREFIX: &str = "facet-alarm:";
const ORDINARY: &str = "__sys_raft_native_work";
pub(crate) const FACET_ALARMS: &str = "__sys_raft_facet_alarms";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Work {
    pub reason: String,
    pub generation: [u8; 16],
    /// Discovery deadline, including a claim's lease expiry.
    pub due: u64,
    /// Deadline passed to ordinary alarm handlers. A known failure can rearm it.
    pub scheduled_ms: u64,
    /// Original deadline of the installed generation, used by the cron service.
    pub installed_ms: u64,
    pub attempts: u32,
    pub lease_ms: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub facet_s3: bool,
}

impl Work {
    pub(crate) fn facet_generation(&self) -> Option<u64> {
        facet_generation(&self.reason)
    }

    pub(crate) fn minimum(&self) -> Durability {
        if self.facet_s3 {
            Durability::S3
        } else {
            Durability::Quorum
        }
    }
}

fn facet_generation(reason: &str) -> Option<u64> {
    let suffix = reason.strip_prefix(FACET_PREFIX)?;
    let generation = suffix.parse::<i64>().ok()?;
    (generation > 0 && generation.to_string() == suffix).then_some(generation as u64)
}

fn table(reason: &str) -> Result<&'static str> {
    if facet_generation(reason).is_some() {
        return Ok(FACET_ALARMS);
    }
    validate(reason)?;
    Ok(ORDINARY)
}

/// Provider cleanup cannot make progress while a foreground lifecycle owner
/// retains the cell writer. Refuse before enqueue instead of forcing that owner
/// to park and publishing another waiting receipt. Discovery retains the same
/// durable installation. EventCatalog resource work can satisfy another RPC's
/// dependency and must retain queued admission. The class is host-selected.
pub(crate) fn is_provider_reconciliation(
    admission: super::CommandAdmission,
    class: &str,
    operation: &str,
    input: &[u8],
) -> bool {
    admission.is_system()
        && class != crate::deploy::EVENT_CATALOG_CLASS
        && operation == OPERATION
        && serde_json::from_slice::<Work>(input).is_ok_and(|work| {
            matches!(
                work.reason.as_str(),
                "resource-reconciliation" | "sandbox-cleanup"
            )
        })
}

fn exists(db: &Connection) -> Result<bool> {
    table_exists(db, ORDINARY)
}

fn table_exists(db: &Connection, table: &str) -> Result<bool> {
    Ok(db.cached_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)",
        [table],
        |r| r.get(0),
    )?)
}

fn install(db: &Connection) -> Result<()> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS __sys_raft_native_work (
        reason TEXT PRIMARY KEY CHECK(reason IN ('alarm','queue','cell-queue','filesystem','outbox','stream-maintenance','resource-reconciliation','sandbox-cleanup','websocket-lease')),
        generation BLOB NOT NULL CHECK(typeof(generation)='blob' AND length(generation)=16),
        due INTEGER NOT NULL CHECK(typeof(due)='integer' AND due>=0),
        scheduled_ms INTEGER NOT NULL CHECK(typeof(scheduled_ms)='integer' AND scheduled_ms>=0),
        installed_ms INTEGER NOT NULL CHECK(typeof(installed_ms)='integer' AND installed_ms>=0),
        attempts INTEGER NOT NULL CHECK(typeof(attempts)='integer' AND attempts BETWEEN 0 AND 4294967295),
        retry INTEGER NOT NULL CHECK(typeof(retry)='integer' AND retry BETWEEN 0 AND 4294967295),
        counted_retry INTEGER NOT NULL CHECK(typeof(counted_retry)='integer' AND counted_retry BETWEEN 0 AND 4294967295),
        claimed INTEGER NOT NULL CHECK(typeof(claimed)='integer' AND claimed IN (0,1))
    ) WITHOUT ROWID; CREATE INDEX IF NOT EXISTS __sys_raft_native_work_due ON __sys_raft_native_work(due,reason);")?;
    Ok(())
}

fn validate(reason: &str) -> Result<()> {
    ensure!(
        matches!(
            reason,
            "alarm"
                | "queue"
                | "cell-queue"
                | "filesystem"
                | "outbox"
                | "stream-maintenance"
                | "resource-reconciliation"
                | "sandbox-cleanup"
                | "websocket-lease"
        ),
        CommandFailure::UnsupportedCapability
    );
    Ok(())
}

pub(crate) fn arm(db: &Connection, reason: &str, due: i64) -> Result<()> {
    validate(reason)?;
    ensure!(due >= 0, CommandFailure::UnsupportedCapability);
    install(db)?;
    let mut generation = [0; 16];
    cellule_native::crypto::random_values(&mut generation)?;
    db.execute(
        "INSERT INTO __sys_raft_native_work(reason,generation,due,scheduled_ms,installed_ms,attempts,retry,counted_retry,claimed)
         VALUES(?1,?2,?3,?3,?3,0,0,0,0) ON CONFLICT(reason) DO UPDATE SET
         generation=excluded.generation,due=excluded.due,scheduled_ms=excluded.scheduled_ms,
         installed_ms=excluded.installed_ms,attempts=0,retry=0,counted_retry=0,claimed=0",
        params![reason, generation.as_slice(), due],
    )?;
    Ok(())
}

pub(crate) fn set_facet_alarm(
    db: &Connection,
    facet: u64,
    due: Option<i64>,
    minimum: Durability,
) -> Result<()> {
    let reason = format!("{FACET_PREFIX}{facet}");
    let Some(due) = due else {
        return cancel(db, &reason);
    };
    ensure!(due >= 0, CommandFailure::UnsupportedCapability);
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS __sys_raft_facet_alarms (
        reason TEXT PRIMARY KEY,
        facet INTEGER NOT NULL UNIQUE CHECK(facet>0),
        generation BLOB NOT NULL CHECK(typeof(generation)='blob' AND length(generation)=16),
        due INTEGER NOT NULL CHECK(due>=0),
        scheduled_ms INTEGER NOT NULL CHECK(scheduled_ms>=0),
        installed_ms INTEGER NOT NULL CHECK(installed_ms>=0),
        attempts INTEGER NOT NULL CHECK(attempts BETWEEN 0 AND 4294967295),
        retry INTEGER NOT NULL CHECK(retry BETWEEN 0 AND 4294967295),
        counted_retry INTEGER NOT NULL CHECK(counted_retry BETWEEN 0 AND 4294967295),
        claimed INTEGER NOT NULL CHECK(claimed IN (0,1)),
        s3 INTEGER NOT NULL CHECK(s3 IN (0,1))
    ) STRICT, WITHOUT ROWID;
    CREATE INDEX IF NOT EXISTS __sys_raft_facet_alarms_due ON __sys_raft_facet_alarms(due,reason);",
    )?;
    let mut generation = [0; 16];
    cellule_native::crypto::random_values(&mut generation)?;
    db.execute(
        "INSERT INTO __sys_raft_facet_alarms VALUES(?1,?2,?3,?4,?4,?4,0,0,0,0,?5)
         ON CONFLICT(reason) DO UPDATE SET generation=excluded.generation,due=excluded.due,
         scheduled_ms=excluded.scheduled_ms,installed_ms=excluded.installed_ms,
         attempts=0,retry=0,counted_retry=0,claimed=0,s3=excluded.s3",
        params![
            reason,
            facet,
            generation.as_slice(),
            due,
            minimum == Durability::S3
        ],
    )?;
    Ok(())
}

pub(crate) fn remove_facet_alarms(db: &Connection, path: &[u8]) -> Result<()> {
    if table_exists(db, FACET_ALARMS)? {
        db.execute(
            "DELETE FROM __sys_raft_facet_alarms WHERE facet IN (
            SELECT generation FROM __sys_raft_facet_databases WHERE substr(path,1,length(?1))=?1
        )",
            [path],
        )?;
    }
    Ok(())
}

pub(crate) fn verify_facet_alarms(db: &Connection) -> Result<()> {
    if table_exists(db, FACET_ALARMS)? {
        let invalid: bool = db.cached_row(
            "SELECT EXISTS(SELECT 1 FROM __sys_raft_facet_alarms a
            LEFT JOIN __sys_raft_facet_databases f ON a.facet=f.generation
            WHERE f.generation IS NULL OR a.reason!=('facet-alarm:' || a.facet))",
            [],
            |r| r.get(0),
        )?;
        ensure!(!invalid, CommandFailure::CorruptState);
    }
    Ok(())
}

/// Queue deadlines are discovery hints over the current broker image. Keep an
/// earlier pending wake valid across producer commits. A claimed installation
/// must always get a replacement, even at the same/later deadline, so its old
/// completion cannot remove a newly installed retry or delayed delivery.
pub(crate) fn arm_queue(db: &Connection, due: i64) -> Result<()> {
    arm_maintenance(db, "queue", due)
}

/// Preserve an earlier unclaimed wake; replace claimed work so its completion
/// cannot erase a new obligation installed by the callback.
pub(crate) fn arm_maintenance(db: &Connection, reason: &str, due: i64) -> Result<()> {
    validate(reason)?;
    ensure!(due >= 0, CommandFailure::UnsupportedCapability);
    if exists(db)? {
        let pending: Option<(i64, u32)> = db
            .query_row(
                "SELECT due,attempts FROM __sys_raft_native_work WHERE reason=?1",
                [reason],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        if pending.is_some_and(|(installed, attempts)| attempts == 0 && installed <= due) {
            return Ok(());
        }
    }
    arm(db, reason, due)
}

pub(crate) fn get(db: &Connection, reason: &str) -> Result<Option<i64>> {
    validate(reason)?;
    if !exists(db)? {
        return Ok(None);
    }
    Ok(db
        .query_row(
            "SELECT due FROM __sys_raft_native_work WHERE reason=?1",
            [reason],
            |r| r.get(0),
        )
        .optional()?)
}

/// Hide only this invocation's claimed installation. A replacement, including
/// one with the same deadline, remains visible and survives old completion.
pub(crate) fn visible_alarm(db: &Connection, active: Option<[u8; 16]>) -> Result<Option<i64>> {
    let Some(active) = active else {
        return get(db, "alarm");
    };
    if !exists(db)? {
        return Ok(None);
    }
    Ok(db
        .query_row(
            "SELECT due FROM __sys_raft_native_work WHERE reason='alarm' AND generation!=?1",
            [active.as_slice()],
            |row| row.get(0),
        )
        .optional()?)
}

/// Report the armed calendar or retry time independently of the claim lease.
pub(crate) fn cron_alarm_time(db: &Connection) -> Result<Option<i64>> {
    if !exists(db)? {
        return Ok(None);
    }
    Ok(db
        .query_row(
            "SELECT scheduled_ms FROM __sys_raft_native_work WHERE reason='alarm'",
            [],
            |row| row.get(0),
        )
        .optional()?)
}

pub(crate) fn facet_alarm(
    db: &Connection,
    facet: u64,
) -> Result<Option<([u8; 16], crate::application::storage::AlarmDiagnostics)>> {
    if !table_exists(db, FACET_ALARMS)? {
        return Ok(None);
    }
    let alarm = db.query_row(
        "SELECT generation,due,attempts,retry,counted_retry,claimed FROM __sys_raft_facet_alarms WHERE facet=?1",
        [facet],
        |row| Ok((row.get::<_, Vec<u8>>(0)?, crate::application::storage::AlarmDiagnostics {
            due_ms: row.get(1)?, attempts: Some(row.get(2)?), retry: row.get(3)?,
            counted_retry: row.get(4)?, claimed: Some(row.get(5)?),
        })),
    ).optional()?;
    alarm
        .map(|(generation, diagnostics)| {
            Ok((
                generation
                    .try_into()
                    .map_err(|_| CommandFailure::CorruptState)?,
                diagnostics,
            ))
        })
        .transpose()
}

/// The installed ordinary alarm with its counters, including a claim the
/// running handler holds. Diagnostic only; scheduling reads `due` and claims
/// through `claim`.
pub(crate) fn alarm_counters(
    db: &Connection,
) -> Result<Option<crate::application::storage::AlarmDiagnostics>> {
    if !exists(db)? {
        return Ok(None);
    }
    Ok(db
        .query_row(
            "SELECT due,attempts,retry,counted_retry,claimed FROM __sys_raft_native_work WHERE reason='alarm'",
            [],
            |row| {
                Ok(crate::application::storage::AlarmDiagnostics {
                    due_ms: row.get(0)?,
                    attempts: Some(row.get(1)?),
                    retry: row.get(2)?,
                    counted_retry: row.get(3)?,
                    claimed: Some(row.get(4)?),
                })
            },
        )
        .optional()?)
}

pub(crate) fn cancel(db: &Connection, reason: &str) -> Result<()> {
    let table = table(reason)?;
    if table_exists(db, table)? {
        db.execute(&format!("DELETE FROM {table} WHERE reason=?1"), [reason])?;
    }
    Ok(())
}

pub(crate) fn due(db: &Connection, now: u64) -> Result<Option<Work>> {
    let ordinary = first_due(db, now, ORDINARY, MAX_REASONS, "0")?;
    let facet = first_due(
        db,
        now,
        FACET_ALARMS,
        crate::storage::raft_facets::CHILDREN,
        "s3",
    )?;
    Ok(ordinary
        .into_iter()
        .chain(facet)
        .min_by_key(|work| work.due))
}

fn first_due(
    db: &Connection,
    now: u64,
    source: &str,
    limit: usize,
    minimum: &str,
) -> Result<Option<Work>> {
    if !table_exists(db, source)? {
        return Ok(None);
    }
    let count: usize = db.query_row(&format!("SELECT count(*) FROM {source}"), [], |r| r.get(0))?;
    ensure!(count <= limit, CommandFailure::CorruptState);
    let row = db
        .query_row(
            &format!(
                "SELECT reason,generation,due,scheduled_ms,installed_ms,attempts,{minimum}
         FROM {source} WHERE due<=?1 ORDER BY due,reason LIMIT 1"
            ),
            [i64::try_from(now)?],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Vec<u8>>(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                ))
            },
        )
        .optional()?;
    row.map(
        |(reason, generation, due, scheduled_ms, installed_ms, attempts, facet_s3)| {
            ensure!(table(&reason)? == source, CommandFailure::CorruptState);
            Ok(Work {
                reason,
                generation: generation
                    .try_into()
                    .map_err(|_| CommandFailure::CorruptState)?,
                due,
                scheduled_ms,
                installed_ms,
                attempts,
                lease_ms: LEASE_MS,
                facet_s3,
            })
        },
    )
    .transpose()
}

/// Compare the full observed installation. A delayed command cannot claim a
/// replacement, nor a lease already renewed by another callback attempt.
pub(crate) fn claim(db: &Connection, work: &Work, now: u64) -> Result<bool> {
    let table = table(&work.reason)?;
    ensure!(
        (1001..=301_000).contains(&work.lease_ms),
        CommandFailure::UnsupportedCapability
    );
    if !table_exists(db, table)? || work.due > now {
        return Ok(false);
    }
    let minimum = if table == FACET_ALARMS { "s3" } else { "0" };
    let next = i64::try_from(
        now.checked_add(work.lease_ms)
            .ok_or(CommandFailure::Overloaded)?,
    )?;
    let attempts = work
        .attempts
        .checked_add(1)
        .ok_or(CommandFailure::Overloaded)?;
    Ok(db.execute(
        &format!(
            "UPDATE {table} SET due=?5,attempts=?6,claimed=1
         WHERE reason=?1 AND generation=?2 AND due=?3 AND attempts=?4
         AND scheduled_ms=?7 AND installed_ms=?8 AND {minimum}=?9"
        ),
        params![
            work.reason,
            work.generation.as_slice(),
            work.due,
            work.attempts,
            next,
            attempts,
            work.scheduled_ms,
            work.installed_ms,
            work.facet_s3,
        ],
    )? == 1)
}

pub(crate) fn complete(db: &Connection, work: &Work, leased_until: u64) -> Result<()> {
    let table = table(&work.reason)?;
    db.execute(
        &format!("DELETE FROM {table} WHERE reason=?1 AND generation=?2 AND attempts=?3 AND due=?4 AND claimed=1"),
        params![
            work.reason,
            work.generation.as_slice(),
            u64::from(work.attempts) + 1,
            leased_until
        ],
    )?;
    Ok(())
}

/// Validate the exact current claim before installing a successor obligation.
/// Its lease bounds retry scheduling; observing a due time alone grants nothing.
pub(crate) fn require_claim(
    db: &Connection,
    work: &Work,
    leased_until: u64,
    now: u64,
) -> Result<()> {
    validate(&work.reason)?;
    ensure!(
        now < leased_until && exists(db)?,
        CommandFailure::Unavailable
    );
    let current: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM __sys_raft_native_work WHERE reason=?1 AND generation=?2 AND attempts=?3 AND due=?4 AND claimed=1)",
        params![work.reason,work.generation.as_slice(),u64::from(work.attempts)+1,i64::try_from(leased_until)?],
        |row| row.get(0),
    )?;
    ensure!(current, CommandFailure::Unavailable);
    Ok(())
}

/// Only a known application error/panic after the claim proof creates this tag.
/// Kernel cancellation, failed claim sync and unknown physical outcomes do not.
#[derive(Debug)]
pub(crate) struct Failure {
    pub work: Work,
    pub leased_until: u64,
    pub at_ms: i64,
    pub cause: anyhow::Error,
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ordinary alarm callback failed")
    }
}

impl std::error::Error for Failure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.cause.as_ref())
    }
}

/// Persist only after rolling back this attempt's unsynced application writes.
/// The full claim prevents duplicate failure and late completion from changing
/// a replacement, a newer attempt or an already persisted backoff.
pub(crate) fn retry_failed(
    db: &Connection,
    work: &Work,
    leased_until: u64,
    now: i64,
    counts_against_limit: bool,
) -> Result<bool> {
    ensure!(
        (work.reason == "alarm" || work.facet_generation().is_some()) && now >= 0,
        CommandFailure::UnsupportedCapability
    );
    let table = table(&work.reason)?;
    let attempt = u64::from(work.attempts) + 1;
    let counters: Option<(u32, u32)> = db.query_row(
        &format!("SELECT retry,counted_retry FROM {table} WHERE reason=?1 AND generation=?2 AND attempts=?3 AND due=?4 AND claimed=1"),
        params![work.reason, work.generation.as_slice(), attempt, leased_until],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ).optional()?;
    let Some((retry, counted)) = counters else {
        return Ok(false);
    };
    // A callback can return after its owner's wall clock moved backwards.
    let backoff_from = now.max(i64::try_from(work.due)?);
    let next = cellule_logic::alarm::alarm_retry(
        backoff_from,
        retry.into(),
        counted.into(),
        counts_against_limit,
    );
    let changed = if let Some(next) = next {
        let next_retry = retry.checked_add(1).ok_or(CommandFailure::Overloaded)?;
        let next_counted = counted
            .checked_add(u32::from(counts_against_limit))
            .ok_or(CommandFailure::Overloaded)?;
        db.execute(
            &format!("UPDATE {table} SET due=?5,scheduled_ms=?5,retry=?6,counted_retry=?7,claimed=0 WHERE reason=?1 AND generation=?2 AND attempts=?3 AND due=?4 AND claimed=1 AND retry=?8 AND counted_retry=?9"),
            params![work.reason, work.generation.as_slice(), attempt, leased_until, next, next_retry, next_counted, retry, counted],
        )?
    } else {
        db.execute(
            &format!("DELETE FROM {table} WHERE reason=?1 AND generation=?2 AND attempts=?3 AND due=?4 AND claimed=1 AND retry=?5 AND counted_retry=?6"),
            params![work.reason, work.generation.as_slice(), attempt, leased_until, retry, counted],
        )?
    };
    Ok(changed == 1)
}

#[cfg(test)]
#[path = "native_work_tests.rs"]
mod tests;
