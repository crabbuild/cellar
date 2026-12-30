// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// The management service owns its audit file and wall clock outside node execution.
#![allow(clippy::disallowed_methods)]

//! The console owns this SQLite file, separate from every cell's state.
//! Persist intent before dispatch; interrupted calls remain outcome_unknown.

use anyhow::{ensure, Context, Result};
use cellule::fleet::management::{FailedChange, Page};
use rusqlite::{
    params, params_from_iter, types::Value, Connection, OpenFlags, OptionalExtension, Transaction,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Mutex,
};

pub struct AuditStore {
    connection: Mutex<Connection>,
    path: PathBuf,
}

#[derive(Clone, Debug, Serialize)]
pub struct Operation {
    pub id: String,
    pub fleet: String,
    pub actor: String,
    pub target: String,
    pub action: String,
    pub status: String,
    pub started_at: u64,
    pub finished_at: Option<u64>,
}

pub enum Begin {
    Started(Operation),
    Existing(Operation),
}

/// The status of a change whose call failed. It is definite only when the error
/// proves that nothing changed.
pub(crate) fn failed(error: &anyhow::Error) -> &'static str {
    match FailedChange::of(error) {
        FailedChange::NotSubmitted => "not_submitted",
        FailedChange::Refused => "rejected",
        FailedChange::Unknown => "outcome_unknown",
    }
}

/// Which records of a fleet to read, newest first.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OperationQuery {
    /// From 1 to 100 records. The default is 100.
    limit: Option<usize>,
    /// The `next_cursor` of the page before.
    cursor: Option<String>,
    /// Statuses to keep, separated by commas.
    status: Option<String>,
    /// Text in the target, action, actor or operation ID, in any letter case.
    search: Option<String>,
    /// Keeps the records that started at most this many milliseconds ago.
    within_ms: Option<u64>,
}

#[derive(Debug, Serialize)]
pub(crate) struct OperationPage {
    #[serde(flatten)]
    page: Page<Operation>,
    /// The whole log of the fleet by status, whatever the query keeps.
    counts: BTreeMap<String, u64>,
}

#[derive(Debug)]
pub(crate) struct AuditPayloadConflict;

impl std::fmt::Display for AuditPayloadConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("operation ID was already used for a different request")
    }
}

impl std::error::Error for AuditPayloadConflict {}

impl AuditStore {
    pub fn open(path: &Path) -> Result<Self> {
        let connection = Connection::open(path)?;
        connection.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS operations (
                id TEXT NOT NULL, fleet TEXT NOT NULL, actor TEXT NOT NULL,
                target TEXT NOT NULL, action TEXT NOT NULL, fingerprint TEXT NOT NULL,
                status TEXT NOT NULL, started_at INTEGER NOT NULL, finished_at INTEGER,
                PRIMARY KEY (fleet, actor, id)
            );
            CREATE INDEX IF NOT EXISTS operations_by_start ON operations(fleet,started_at,id,actor,status);
            CREATE TABLE IF NOT EXISTS event_intents (fleet TEXT NOT NULL, actor TEXT NOT NULL, id TEXT NOT NULL, body TEXT NOT NULL, PRIMARY KEY(fleet,actor,id));",
        )?;
        Ok(Self {
            connection: Mutex::new(connection),
            path: path.into(),
        })
    }

    pub fn begin(
        &self,
        id: &str,
        fleet: &str,
        actor: &str,
        target: &str,
        action: &str,
        fingerprint: &str,
    ) -> Result<Begin> {
        let mut connection = self
            .connection
            .lock()
            .map_err(|_| anyhow::anyhow!("audit store unavailable"))?;
        let tx = connection.transaction()?;
        let begin = begin_in(&tx, id, fleet, actor, target, action, fingerprint)?;
        tx.commit()?;
        Ok(begin)
    }

    /// Like `begin`, for an event change. It also keeps the whole request, because a
    /// continuation and a receipt are compared with it later. One transaction writes
    /// both, so a record never goes with the request of another change.
    pub(crate) fn begin_event(
        &self,
        id: &str,
        fleet: &str,
        actor: &str,
        target: &str,
        action: &str,
        request: &impl Serialize,
    ) -> Result<Begin> {
        let body = serde_json::to_string(request)?;
        ensure!(body.len() <= 16 << 10, "event intent exceeds bounds");
        let fingerprint = fingerprint(request)?;
        let mut connection = self
            .connection
            .lock()
            .map_err(|_| anyhow::anyhow!("audit store unavailable"))?;
        let tx = connection.transaction()?;
        let begin = begin_in(&tx, id, fleet, actor, target, action, &fingerprint)?;
        tx.execute(
            "INSERT OR IGNORE INTO event_intents(fleet,actor,id,body) VALUES(?,?,?,?)",
            params![fleet, actor, id, body],
        )?;
        let kept: String = tx.query_row(
            "SELECT body FROM event_intents WHERE fleet=? AND actor=? AND id=?",
            params![fleet, actor, id],
            |row| row.get(0),
        )?;
        if kept != body {
            return Err(AuditPayloadConflict.into());
        }
        tx.commit()?;
        Ok(begin)
    }

    /// Like `begin`, for a change that goes out again when it is repeated, because its
    /// receiver knows it by its ID.
    pub(crate) fn begin_attempt(
        &self,
        id: &str,
        fleet: &str,
        actor: &str,
        target: &str,
        action: &str,
        fingerprint: &str,
    ) -> Result<Begin> {
        let begin = self.begin(id, fleet, actor, target, action, fingerprint)?;
        if let Begin::Existing(operation) = &begin {
            self.begin_again(operation)?;
        }
        Ok(begin)
    }

    /// Another attempt of a recorded change begins.
    ///
    /// After a refusal the record opens again, because this attempt decides alone what
    /// becomes of the change. Otherwise an earlier attempt can have gone through, or can
    /// still be under way, and then no refusal may close the record.
    pub(crate) fn begin_again(&self, operation: &Operation) -> Result<()> {
        self.connection
            .lock()
            .map_err(|_| anyhow::anyhow!("audit store unavailable"))?
            .execute(
                "UPDATE operations SET status='outcome_unknown',finished_at=CASE WHEN finished_at IS NULL THEN ? END WHERE fleet=? AND actor=? AND id=? AND (finished_at IS NULL OR status IN ('rejected','not_submitted'))",
                params![now(), operation.fleet, operation.actor, operation.id],
            )?;
        Ok(())
    }

    /// Records what became of one attempt. A refusal says nothing about the other
    /// attempts, so it never replaces what one of them left. A Raft change records
    /// the stage that the fleet confirmed, and a retry that got no answer says
    /// nothing against that stage either.
    pub fn finish(&self, operation: &mut Operation, status: &str) -> Result<()> {
        let finished = now();
        let connection = self
            .connection
            .lock()
            .map_err(|_| anyhow::anyhow!("audit store unavailable"))?;
        connection.execute(
                "UPDATE operations SET status=?1,finished_at=?2 WHERE fleet=?3 AND actor=?4 AND id=?5 AND (finished_at IS NULL OR ?1 NOT IN ('rejected','not_submitted')) AND (action NOT IN ('stop','outbox_retry','subscription_change','outbox_destroy','outbox_recreate','stream_retire') OR status NOT IN ('succeeded','incomplete','failed')) AND NOT (substr(action,1,5)='raft_' AND (status='accepted' OR (?1='outcome_unknown' AND status NOT IN ('outcome_unknown','rejected','not_submitted'))))",
                params![
                    status,
                    finished,
                    operation.fleet,
                    operation.actor,
                    operation.id
                ],
            )?;
        // A receipt may have reconciled while the request acknowledgment was
        // in flight. Return the persisted result as well as retaining it on disk.
        *operation = connection.query_row(
            "SELECT id,fleet,actor,target,action,status,started_at,finished_at FROM operations WHERE fleet=? AND actor=? AND id=?",
            params![operation.fleet, operation.actor, operation.id], decode,
        )?;
        Ok(())
    }

    /// Records what became of a change that was already sent, and passes its result on.
    ///
    /// A log that cannot be written must not read as a refusal, because the change may
    /// have happened. The result then becomes a failure that says so, and the record
    /// stays at `outcome_unknown`.
    pub(crate) fn record<T>(
        &self,
        operation: &mut Operation,
        status: &str,
        result: Result<T>,
    ) -> Result<T> {
        match (self.finish(operation, status), result) {
            (Ok(()), result) => result,
            (Err(log), Ok(_)) => Err(anyhow::anyhow!(
                "The change was sent, but its result could not be recorded: {log:#}"
            )),
            (Err(log), Err(error)) => {
                let both = format!("{error}; its result could not be recorded either: {log:#}");
                Err(error.context(both))
            }
        }
    }

    /// A wake says what became of the park that it ended. That settles the
    /// record of a park whose own answer was lost.
    pub(crate) fn reconcile_park(
        &self,
        fleet: &str,
        actor: &str,
        id: &str,
        status: &str,
    ) -> Result<()> {
        self.connection.lock().map_err(|_| anyhow::anyhow!("audit store unavailable"))?.execute(
            "UPDATE operations SET status=?,finished_at=COALESCE(finished_at,?) WHERE fleet=? AND actor=? AND id=? AND action='raft_group_park' AND status='outcome_unknown'",
            params![status, now(), fleet, actor, id],
        )?;
        Ok(())
    }

    pub(crate) fn reconcile_stop(
        &self,
        fleet: &str,
        actor: &str,
        operation: &str,
        receipt: &cellule::fleet::management::StopReceipt,
    ) -> Result<()> {
        if !receipt.domain_joined {
            return Ok(());
        }
        let status = if receipt
            .proof
            .as_ref()
            .is_some_and(|proof| proof.complete(receipt.requested_mode))
        {
            "succeeded"
        } else if receipt.proof.is_some() {
            "incomplete"
        } else {
            "failed"
        };
        self.connection.lock().map_err(|_| anyhow::anyhow!("audit store unavailable"))?.execute(
            "UPDATE operations SET status=?,finished_at=? WHERE fleet=? AND actor=? AND id=? AND target=? AND action='stop'",
            params![status,receipt.observed_at,fleet,actor,operation,format!("node/{}@{}",receipt.node,receipt.generation)],
        )?;
        Ok(())
    }

    pub(crate) fn reconcile_event(
        &self,
        fleet: &str,
        actor: &str,
        id: &str,
        target: &str,
        action: &str,
        fingerprint: &str,
    ) -> Result<bool> {
        self.reconcile_event_state(fleet, actor, id, target, (action, fingerprint), "succeeded")
    }

    pub(crate) fn reconcile_event_state(
        &self,
        fleet: &str,
        actor: &str,
        id: &str,
        target: &str,
        expected: (&str, &str),
        status: &str,
    ) -> Result<bool> {
        let (action, fingerprint) = expected;
        ensure!(
            matches!(status, "succeeded" | "accepted"),
            "invalid event receipt state"
        );
        ensure!(
            matches!(
                action,
                "outbox_retry"
                    | "subscription_change"
                    | "outbox_destroy"
                    | "outbox_recreate"
                    | "stream_retire"
            ),
            "invalid event audit action"
        );
        let changed = self.connection.lock().map_err(|_| anyhow::anyhow!("audit store unavailable"))?.execute(
            "UPDATE operations SET status=?,finished_at=? WHERE fleet=? AND actor=? AND id=? AND target=? AND action=? AND fingerprint=? AND (status!='succeeded' OR ?='succeeded')",
            params![status,now(),fleet,actor,id,target,action,fingerprint,status],
        )?;
        Ok(changed == 1)
    }

    pub(crate) fn event_intent(
        &self,
        fleet: &str,
        actor: &str,
        id: &str,
    ) -> Result<Option<serde_json::Value>> {
        let body: Option<String> = self
            .connection
            .lock()
            .map_err(|_| anyhow::anyhow!("audit store unavailable"))?
            .query_row(
                "SELECT body FROM event_intents WHERE fleet=? AND actor=? AND id=?",
                params![fleet, actor, id],
                |row| row.get(0),
            )
            .optional()?;
        body.map(|body| serde_json::from_str(&body).map_err(Into::into))
            .transpose()
    }

    pub fn list(&self, fleet: &str) -> Result<Vec<Operation>> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| anyhow::anyhow!("audit store unavailable"))?;
        let mut statement = connection.prepare("SELECT id,fleet,actor,target,action,status,started_at,finished_at FROM operations WHERE fleet=? ORDER BY started_at DESC, id DESC LIMIT 100")?;
        let values = statement
            .query_map([fleet], decode)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .context("read operations")?;
        Ok(values)
    }

    /// One page of a fleet's log. It reads on a connection of its own, so a long
    /// search never makes a change wait to be recorded.
    pub(crate) fn page(&self, fleet: &str, query: &OperationQuery) -> Result<OperationPage> {
        let limit = query.limit.unwrap_or(100);
        ensure!(
            (1..=100).contains(&limit),
            "limit must be between 1 and 100"
        );
        ensure!(
            [&query.cursor, &query.status, &query.search]
                .into_iter()
                .flatten()
                .all(|text| text.len() <= 512),
            "cursor, status and search take at most 512 bytes each"
        );
        let observed_at = now();
        let mut sql = String::from("SELECT id,fleet,actor,target,action,status,started_at,finished_at FROM operations WHERE fleet=?");
        let mut values: Vec<Value> = vec![fleet.to_string().into()];
        if let Some(span) = query.within_ms {
            sql.push_str(" AND started_at>=?");
            values.push(i64::try_from(observed_at.saturating_sub(span))?.into());
        }
        if let Some(cursor) = &query.cursor {
            let (started_at, id, actor) = parse_cursor(cursor).context("invalid cursor")?;
            sql.push_str(" AND (started_at,id,actor)<(?,?,?)");
            values.push(started_at.into());
            values.push(id.to_string().into());
            values.push(actor.to_string().into());
        }
        if let Some(statuses) = &query.status {
            sql.push_str(" AND status IN (SELECT value FROM json_each(?))");
            let statuses: Vec<_> = statuses.split(',').collect();
            values.push(serde_json::to_string(&statuses)?.into());
        }
        if let Some(text) = &query.search {
            // The console shows `queue_purge` as "Queue purge", so both forms match.
            sql.push_str(" AND instr(lower(target||char(10)||actor||char(10)||id||char(10)||action||char(10)||replace(action,'_',' ')),?)>0");
            values.push(text.to_ascii_lowercase().into());
        }
        sql.push_str(" ORDER BY started_at DESC,id DESC,actor DESC LIMIT ?");
        values.push(i64::try_from(limit + 1)?.into());

        let connection = Connection::open_with_flags(
            &self.path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        let mut items = connection
            .prepare(&sql)?
            .query_map(params_from_iter(values), decode)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .context("read operations")?;
        let more = items.len() > limit;
        items.truncate(limit);
        let next_cursor = items.last().filter(|_| more).map(cursor_after);
        let counts = connection
            .prepare("SELECT status,COUNT(*) FROM operations WHERE fleet=? GROUP BY status")?
            .query_map([fleet], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<rusqlite::Result<_>>()
            .context("count operations")?;
        Ok(OperationPage {
            page: Page {
                items,
                coverage: if more { "partial" } else { "complete" },
                next_cursor,
                observed_at,
                warnings: Vec::new(),
            },
            counts,
        })
    }
}

/// Tells two requests under one ID apart.
pub(crate) fn fingerprint(request: &impl Serialize) -> Result<String> {
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(request)?)
    ))
}

/// Finds the record of a change, or writes a new one.
fn begin_in(
    tx: &Transaction<'_>,
    id: &str,
    fleet: &str,
    actor: &str,
    target: &str,
    action: &str,
    fingerprint: &str,
) -> Result<Begin> {
    ensure!(crate::valid_id(id), "invalid operation ID");
    let existing = tx
        .query_row(
            "SELECT fingerprint,target,action FROM operations WHERE fleet=? AND actor=? AND id=?",
            params![fleet, actor, id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            },
        )
        .optional()?;
    if let Some(existing) = existing {
        if existing
            != (
                fingerprint.to_string(),
                target.to_string(),
                action.to_string(),
            )
        {
            return Err(AuditPayloadConflict.into());
        }
        let record = tx.query_row("SELECT id,fleet,actor,target,action,status,started_at,finished_at FROM operations WHERE fleet=? AND actor=? AND id=?", params![fleet, actor, id], decode)?;
        return Ok(Begin::Existing(record));
    }
    let started_at = now();
    tx.execute(
        "INSERT INTO operations VALUES (?,?,?,?,?,?, 'outcome_unknown', ?,NULL)",
        params![id, fleet, actor, target, action, fingerprint, started_at],
    )?;
    Ok(Begin::Started(Operation {
        id: id.into(),
        fleet: fleet.into(),
        actor: actor.into(),
        target: target.into(),
        action: action.into(),
        status: "outcome_unknown".into(),
        started_at,
        finished_at: None,
    }))
}

/// Names the last record of a page, so that newer records never shift the next one.
fn cursor_after(last: &Operation) -> String {
    format!("{}.{}.{}", last.started_at, last.id, last.actor)
}

fn parse_cursor(cursor: &str) -> Option<(i64, &str, &str)> {
    let (started_at, record) = cursor.split_once('.')?;
    let (id, actor) = record.split_once('.')?;
    Some((started_at.parse().ok()?, id, actor))
}

fn decode(row: &rusqlite::Row<'_>) -> rusqlite::Result<Operation> {
    Ok(Operation {
        id: row.get(0)?,
        fleet: row.get(1)?,
        actor: row.get(2)?,
        target: row.get(3)?,
        action: row.get(4)?,
        status: row.get(5)?,
        started_at: row.get(6)?,
        finished_at: row.get(7)?,
    })
}

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn event_receipts_reconcile_exact_actor_target_and_survive_late_errors() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let audit = AuditStore::open(&directory.path().join("audit.sqlite"))?;
        let Begin::Started(mut operation) = audit.begin(
            "event-one",
            "fleet",
            "alice",
            "outbox/Order:one",
            "outbox_retry",
            "request",
        )?
        else {
            anyhow::bail!("new intent expected")
        };
        audit.reconcile_event(
            "fleet",
            "bob",
            "event-one",
            "outbox/Order:one",
            "outbox_retry",
            "request",
        )?;
        audit.reconcile_event(
            "fleet",
            "alice",
            "event-one",
            "outbox/Order:other",
            "outbox_retry",
            "request",
        )?;
        assert!(!audit.reconcile_event(
            "fleet",
            "alice",
            "event-one",
            "outbox/Order:one",
            "outbox_retry",
            "different-request"
        )?);
        assert_eq!(audit.list("fleet")?[0].status, "outcome_unknown");
        audit.reconcile_event(
            "fleet",
            "alice",
            "event-one",
            "outbox/Order:one",
            "outbox_retry",
            "request",
        )?;
        audit.finish(&mut operation, "outcome_unknown")?;
        assert_eq!(operation.status, "succeeded");
        Ok(())
    }
}

#[cfg(test)]
mod page_tests {
    use super::*;

    const MINUTE: u64 = 60_000;

    fn record(
        audit: &AuditStore,
        id: &str,
        actor: &str,
        (action, target): (&str, &str),
        status: &str,
        started_at: u64,
    ) -> Result<()> {
        let Begin::Started(mut operation) =
            audit.begin(id, "fleet", actor, target, action, "request")?
        else {
            anyhow::bail!("new intent expected")
        };
        audit.finish(&mut operation, status)?;
        audit.connection.lock().unwrap().execute(
            "UPDATE operations SET started_at=? WHERE id=?",
            params![started_at, id],
        )?;
        Ok(())
    }

    fn ids(page: &OperationPage) -> Vec<&str> {
        page.page
            .items
            .iter()
            .map(|item| item.id.as_str())
            .collect()
    }

    #[test]
    fn pages_visit_every_record_once_while_the_log_grows() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let audit = AuditStore::open(&directory.path().join("audit.sqlite"))?;
        let start = now() - 10 * MINUTE;
        // Records of one millisecond, and one ID of two people, still have an order.
        for (id, actor, started_at) in [
            ("old", "alice", start - MINUTE),
            ("shared", "alice", start),
            ("shared", "bob", start),
            ("a", "alice", start + MINUTE),
            ("b", "alice", start + MINUTE),
            ("c", "alice", start + MINUTE),
        ] {
            record(
                &audit,
                id,
                actor,
                ("sql", "shop/DB"),
                "succeeded",
                started_at,
            )?;
        }
        audit.begin("elsewhere", "other", "alice", "shop/DB", "sql", "request")?;

        let mut query = OperationQuery {
            limit: Some(2),
            ..Default::default()
        };
        let mut seen = Vec::new();
        loop {
            let page = audit.page("fleet", &query)?;
            for item in &page.page.items {
                seen.push(format!("{}/{}", item.id, item.actor));
            }
            // A change that is made while somebody pages stays out of later pages.
            audit.begin(
                &format!("new-{}", seen.len()),
                "fleet",
                "alice",
                "shop/DB",
                "sql",
                "request",
            )?;
            query.cursor = page.page.next_cursor.clone();
            assert_eq!(
                page.page.coverage,
                if query.cursor.is_some() {
                    "partial"
                } else {
                    "complete"
                }
            );
            if query.cursor.is_none() {
                break;
            }
        }
        assert_eq!(
            seen,
            [
                "c/alice",
                "b/alice",
                "a/alice",
                "shared/bob",
                "shared/alice",
                "old/alice"
            ]
        );
        Ok(())
    }

    #[test]
    fn filters_narrow_the_page_and_never_the_counts() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let audit = AuditStore::open(&directory.path().join("audit.sqlite"))?;
        let ago = |minutes| now() - minutes * MINUTE;
        let purge = ("queue_purge", "shop/EMAILS");
        let end = ("workflow_terminate", "shop/CHECKOUT/Order_42");
        record(&audit, "purge", "alice", purge, "succeeded", ago(90))?;
        record(&audit, "end", "bob", end, "failed", ago(30))?;
        record(&audit, "end-again", "alice", end, "outcome_unknown", ago(5))?;

        let find = |status: Option<&str>, search: Option<&str>, within_ms| {
            audit.page(
                "fleet",
                &OperationQuery {
                    status: status.map(Into::into),
                    search: search.map(Into::into),
                    within_ms,
                    ..Default::default()
                },
            )
        };
        for (status, search, within_ms, expected) in [
            (None, None, None, vec!["end-again", "end", "purge"]),
            (
                Some("failed,outcome_unknown"),
                None,
                None,
                vec!["end-again", "end"],
            ),
            (Some("accepted"), None, None, vec![]),
            (None, None, Some(60 * MINUTE), vec!["end-again", "end"]),
            // The action as it is stored and as the console shows it.
            (None, Some("queue_purge"), None, vec!["purge"]),
            (None, Some("Queue purge"), None, vec!["purge"]),
            (None, Some("order_42"), None, vec!["end-again", "end"]),
            (None, Some("BOB"), None, vec!["end"]),
            (None, Some("again"), None, vec!["end-again"]),
            // The text is not a pattern, so nothing in it is special.
            (None, Some("%"), None, vec![]),
            (Some("failed"), Some("alice"), None, vec![]),
        ] {
            let page = find(status, search, within_ms)?;
            assert_eq!(ids(&page), expected, "{status:?} {search:?} {within_ms:?}");
            assert_eq!(
                page.counts,
                BTreeMap::from([
                    ("failed".into(), 1),
                    ("outcome_unknown".into(), 1),
                    ("succeeded".into(), 1),
                ])
            );
        }
        Ok(())
    }

    #[test]
    fn queries_outside_the_limits_are_refused() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let audit = AuditStore::open(&directory.path().join("audit.sqlite"))?;
        let cursor = |text: &str| OperationQuery {
            cursor: Some(text.into()),
            ..Default::default()
        };
        for query in [
            OperationQuery {
                limit: Some(0),
                ..Default::default()
            },
            OperationQuery {
                limit: Some(101),
                ..Default::default()
            },
            OperationQuery {
                search: Some("x".repeat(513)),
                ..Default::default()
            },
            cursor(""),
            cursor("12"),
            cursor("12.id"),
            cursor("soon.id.actor"),
        ] {
            assert!(audit.page("fleet", &query).is_err(), "{query:?}");
        }
        Ok(())
    }
}

#[cfg(test)]
mod lifecycle_tests {
    use super::*;

    #[test]
    fn lifecycle_intents_are_actor_scoped_and_terminal_proofs_survive_late_acceptance() -> Result<()>
    {
        let dir = tempfile::tempdir()?;
        let store = AuditStore::open(&dir.path().join("audit.sqlite"))?;
        let body = serde_json::json!({"operation_id":"a".repeat(32),"action":{"kind":"destroy","reason":"retire source"}});
        let digest = fingerprint(&body)?;
        let Begin::Started(mut operation) = store.begin_event(
            "operation",
            "fleet",
            "alice",
            "outbox/Order:one",
            "outbox_destroy",
            &body,
        )?
        else {
            panic!("new operation")
        };
        assert_eq!(
            store.event_intent("fleet", "alice", "operation")?,
            Some(body)
        );
        assert_eq!(store.event_intent("fleet", "bob", "operation")?, None);
        assert!(!store.reconcile_event_state(
            "fleet",
            "alice",
            "operation",
            "outbox/Order:one",
            ("outbox_destroy", "wrong"),
            "succeeded"
        )?);
        assert!(store.reconcile_event_state(
            "fleet",
            "alice",
            "operation",
            "outbox/Order:one",
            ("outbox_destroy", &digest),
            "succeeded"
        )?);
        store.finish(&mut operation, "accepted")?;
        assert_eq!(operation.status, "succeeded");
        assert!(!store.reconcile_event_state(
            "fleet",
            "alice",
            "operation",
            "outbox/Order:one",
            ("outbox_destroy", &digest),
            "accepted"
        )?);
        Ok(())
    }

    #[test]
    fn an_event_request_and_its_record_are_kept_together_or_not_at_all() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("audit.sqlite");
        let store = AuditStore::open(&path)?;
        let database = Connection::open(&path)?;
        let request = |reason: &str| serde_json::json!({ "reason": reason });
        let begin = |reason: &str| {
            let (target, action) = ("outbox/Order:one", "outbox_destroy");
            store.begin_event("one", "fleet", "alice", target, action, &request(reason))
        };
        let kept = || store.event_intent("fleet", "alice", "one");
        let refused = |reason: &str| match begin(reason) {
            Ok(_) => false,
            Err(error) => error.downcast_ref::<AuditPayloadConflict>().is_some(),
        };

        // Without a record there is no request either, so the ID is still free.
        database.execute_batch(
            "CREATE TRIGGER full BEFORE INSERT ON operations
            BEGIN SELECT RAISE(ABORT,'the disk is full'); END",
        )?;
        assert!(begin("first").is_err());
        assert_eq!(kept()?, None);
        database.execute_batch("DROP TRIGGER full")?;
        assert!(matches!(begin("second")?, Begin::Started(_)));
        assert_eq!(kept()?, Some(request("second")));

        // Another request under the same ID replaces neither.
        assert!(refused("third"));
        assert_eq!(kept()?, Some(request("second")));

        // A console that stopped between the two writes left a record without its request.
        database.execute("DELETE FROM event_intents", [])?;
        assert!(matches!(begin("second")?, Begin::Existing(_)));
        assert_eq!(kept()?, Some(request("second")));

        // A request that lost its record does not go with the record of another one.
        database.execute("DELETE FROM operations", [])?;
        assert!(refused("third"));
        assert_eq!(store.list("fleet")?.len(), 0);
        Ok(())
    }

    #[test]
    fn a_refusal_speaks_for_one_attempt_and_not_for_the_change() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let store = AuditStore::open(&dir.path().join("audit.sqlite"))?;
        let (target, action) = ("outbox/Order:one", "outbox_destroy");
        let begin = |id: &str| store.begin_attempt(id, "fleet", "alice", target, action, "digest");
        let first = |id: &str| match begin(id)? {
            Begin::Started(operation) => Ok(operation),
            Begin::Existing(_) => anyhow::bail!("new change expected"),
        };
        let again = |id: &str| match begin(id)? {
            Begin::Existing(operation) => Ok(operation),
            Begin::Started(_) => anyhow::bail!("recorded change expected"),
        };
        for (left, result, status) in [
            ("outcome_unknown", "rejected", "outcome_unknown"),
            ("accepted", "not_submitted", "accepted"),
            ("rejected", "rejected", "rejected"),
            ("not_submitted", "accepted", "accepted"),
            ("rejected", "outcome_unknown", "outcome_unknown"),
        ] {
            let id = format!("{left}-{result}");
            store.finish(&mut first(&id)?, left)?;
            let mut operation = again(&id)?;
            store.finish(&mut operation, result)?;
            assert_eq!(operation.status, status, "{id}");
        }
        // The first attempt ends after the second one began.
        for (result, status) in [
            ("accepted", "accepted"),
            ("outcome_unknown", "outcome_unknown"),
            ("rejected", "outcome_unknown"),
        ] {
            let mut late = first(result)?;
            store.finish(&mut again(result)?, result)?;
            store.finish(&mut late, "rejected")?;
            assert_eq!(late.status, status, "{result}");
        }
        // The console stops in the middle of the second attempt.
        store.finish(&mut first("stopped")?, "rejected")?;
        again("stopped")?;
        let Begin::Existing(operation) =
            store.begin("stopped", "fleet", "alice", target, action, "digest")?
        else {
            anyhow::bail!("recorded change expected")
        };
        assert_eq!(operation.status, "outcome_unknown");
        Ok(())
    }

    #[test]
    fn a_wake_settles_only_a_park_whose_answer_was_lost() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let store = AuditStore::open(&dir.path().join("raft.sqlite"))?;
        for (id, action, left) in [
            ("lost", "raft_group_park", "outcome_unknown"),
            ("refused", "raft_group_park", "not_submitted"),
            ("wake", "raft_group_wake", "outcome_unknown"),
        ] {
            let Begin::Started(mut operation) =
                store.begin(id, "fleet", "alice", "catalog/park", action, "digest")?
            else {
                anyhow::bail!("new change expected")
            };
            store.finish(&mut operation, left)?;
        }
        // Someone else's wake, or another fleet's, says nothing about this one.
        store.reconcile_park("fleet", "bob", "lost", "superseded")?;
        store.reconcile_park("other", "alice", "lost", "superseded")?;
        for id in ["lost", "refused", "wake"] {
            store.reconcile_park("fleet", "alice", id, "superseded")?;
        }
        let status = |id: &str| -> Result<String> {
            Ok(store
                .list("fleet")?
                .into_iter()
                .find(|operation| operation.id == id)
                .ok_or_else(|| anyhow::anyhow!("missing record"))?
                .status)
        };
        assert_eq!(status("lost")?, "superseded");
        assert_eq!(status("refused")?, "not_submitted");
        assert_eq!(status("wake")?, "outcome_unknown");
        Ok(())
    }

    #[test]
    fn fleet_confirmed_admission_survives_late_unknown_retry() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let store = AuditStore::open(&dir.path().join("raft.sqlite"))?;
        for action in ["raft_topology", "raft_topology_cancel"] {
            let Begin::Started(mut first) =
                store.begin(action, "fleet", "alice", "catalog/op", action, "digest")?
            else {
                panic!("new request")
            };
            let Begin::Existing(mut late) =
                store.begin(action, "fleet", "alice", "catalog/op", action, "digest")?
            else {
                panic!("existing request")
            };
            store.finish(&mut first, "accepted")?;
            for status in ["outcome_unknown", "not_submitted", "accepted"] {
                store.finish(&mut late, status)?;
                assert_eq!(late.status, "accepted");
                assert_eq!(late.finished_at, first.finished_at);
            }
            let error = match store.begin(action, "fleet", "alice", "catalog/op", action, "changed")
            {
                Err(error) => error,
                Ok(_) => panic!("payload conflict"),
            };
            assert!(error.downcast_ref::<AuditPayloadConflict>().is_some());
        }
        Ok(())
    }
}
