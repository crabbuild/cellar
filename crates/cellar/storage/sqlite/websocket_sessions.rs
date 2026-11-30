// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Replicated shared-group WebSocket session rows in the private Raft image.
//! Rows describe hibernatable sessions; process-local transports never enter
//! the image. An owner digest binds each row to the leader term that accepted it.
use super::*;
use anyhow::{ensure, Result};

/// Live sessions one shared-group cell may retain in its replicated image.
pub(crate) const MAX_SESSIONS: usize = 1024;
pub(crate) const MAX_TAGS: usize = 10;
pub(crate) const MAX_TAG_BYTES: usize = 256;
pub(crate) const MAX_PROTOCOL_BYTES: usize = 256;
pub(crate) const MAX_ATTACHMENT_BYTES: usize = 16 * 1024;
/// The existing public auto-response bound, retained for replicated pairs.
pub(crate) const MAX_AUTO_RESPONSE_BYTES: usize = 2048;

const SCHEMA: event_schema::Schema = event_schema::Schema {
    marker: "__sys_raft_ws_schema",
    ddl: "CREATE TABLE __sys_raft_ws_sessions(id INTEGER PRIMARY KEY CHECK(typeof(id)='integer' AND id!=0),owner BLOB NOT NULL CHECK(typeof(owner)='blob' AND length(owner)=32),protocol TEXT NOT NULL CHECK(typeof(protocol)='text' AND length(CAST(protocol AS BLOB))<=256),tags TEXT NOT NULL CHECK(typeof(tags)='text' AND json_valid(tags) AND json_type(tags)='array'),attachment BLOB CHECK(attachment IS NULL OR (typeof(attachment)='blob' AND length(attachment)<=16384)),opened_ms INTEGER NOT NULL CHECK(typeof(opened_ms)='integer'));CREATE TABLE __sys_raft_ws_auto_response(singleton INTEGER PRIMARY KEY CHECK(singleton=1),request TEXT NOT NULL CHECK(typeof(request)='text' AND length(CAST(request AS BLOB))<=2048),response TEXT NOT NULL CHECK(typeof(response)='text' AND length(CAST(response AS BLOB))<=2048));",
    required: &[
        (
            "__sys_raft_ws_sessions",
            "id,owner,protocol,tags,attachment,opened_ms",
        ),
        ("__sys_raft_ws_auto_response", "singleton,request,response"),
    ],
};

/// One replicated hibernatable session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SessionRow {
    pub id: u64,
    pub owner: [u8; 32],
    pub protocol: String,
    pub tags: Vec<String>,
    pub attachment: Option<Vec<u8>>,
    pub opened_ms: i64,
}

impl SessionRow {
    pub(crate) fn validate(&self) -> Result<()> {
        ensure!(self.id != 0, "invalid WebSocket session id");
        validate_protocol(&self.protocol)?;
        validate_tags(&self.tags)?;
        if let Some(attachment) = &self.attachment {
            validate_attachment(attachment)?;
        }
        Ok(())
    }
}

pub(crate) fn validate_tags(tags: &[String]) -> Result<()> {
    ensure!(
        tags.len() <= MAX_TAGS,
        "a shared-group WebSocket accepts at most {MAX_TAGS} tags"
    );
    for tag in tags {
        ensure!(
            !tag.is_empty() && tag.len() <= MAX_TAG_BYTES,
            "a shared-group WebSocket tag must contain 1 to {MAX_TAG_BYTES} bytes"
        );
    }
    Ok(())
}

pub(crate) fn validate_protocol(protocol: &str) -> Result<()> {
    ensure!(
        protocol.len() <= MAX_PROTOCOL_BYTES,
        "a shared-group WebSocket protocol cannot exceed {MAX_PROTOCOL_BYTES} bytes"
    );
    Ok(())
}

pub(crate) fn validate_attachment(attachment: &[u8]) -> Result<()> {
    ensure!(
        attachment.len() <= MAX_ATTACHMENT_BYTES,
        "a shared-group WebSocket attachment cannot exceed {MAX_ATTACHMENT_BYTES} bytes"
    );
    Ok(())
}

fn validate_auto_response(request: &str, response: &str) -> Result<()> {
    ensure!(
        request.len() <= MAX_AUTO_RESPONSE_BYTES && response.len() <= MAX_AUTO_RESPONSE_BYTES,
        "a WebSocket auto-response pair cannot exceed {MAX_AUTO_RESPONSE_BYTES} bytes per side"
    );
    Ok(())
}

pub(super) fn check_schema(db: &Connection) -> Result<()> {
    if SCHEMA.check(db)? {
        let count: u64 =
            db.query_row("SELECT count(*) FROM __sys_raft_ws_sessions", [], |row| {
                row.get(0)
            })?;
        ensure!(
            count <= MAX_SESSIONS as u64,
            "shared WebSocket session inventory exceeds its bound"
        );
    }
    Ok(())
}

type RawRow = (i64, Vec<u8>, String, String, Option<Vec<u8>>, i64);

const SELECT: &str =
    "SELECT id,owner,protocol,tags,attachment,opened_ms FROM __sys_raft_ws_sessions";

fn raw(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawRow> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
    ))
}

fn decode((id, owner, protocol, tags, attachment, opened_ms): RawRow) -> Result<SessionRow> {
    let row = SessionRow {
        id: id as u64,
        owner: owner
            .try_into()
            .map_err(|_| anyhow::anyhow!("invalid shared WebSocket owner"))?,
        protocol,
        tags: serde_json::from_str(&tags)?,
        attachment,
        opened_ms,
    };
    row.validate()?;
    Ok(row)
}

/// Writers own a transaction or savepoint, so schema creation follows its rollback.
fn installed_for_write(db: &Connection) -> Result<()> {
    if !SCHEMA.check(db)? {
        SCHEMA.open(db)?;
    }
    Ok(())
}

pub(super) fn open_in(db: &Connection, row: &SessionRow) -> Result<()> {
    row.validate()?;
    installed_for_write(db)?;
    let (count, present): (u64, bool) = db.query_row(
        "SELECT count(*),coalesce(max(id=?1),0) FROM __sys_raft_ws_sessions",
        [row.id as i64],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    ensure!(!present, "WebSocket session id is already in use");
    ensure!(
        count < MAX_SESSIONS as u64,
        crate::application::consensus::CommandFailure::Overloaded
    );
    db.execute(
        "INSERT INTO __sys_raft_ws_sessions VALUES(?1,?2,?3,?4,?5,?6)",
        rusqlite::params![
            row.id as i64,
            row.owner.as_slice(),
            row.protocol,
            serde_json::to_string(&row.tags)?,
            row.attachment,
            row.opened_ms
        ],
    )?;
    Ok(())
}

pub(super) fn load_in(db: &Connection, id: u64) -> Result<Option<SessionRow>> {
    if !SCHEMA.check(db)? {
        return Ok(None);
    }
    db.query_row(&format!("{SELECT} WHERE id=?1"), [id as i64], raw)
        .optional()?
        .map(decode)
        .transpose()
}

pub(super) fn list_in(
    db: &Connection,
    owner: &[u8; 32],
    tag: Option<&str>,
) -> Result<Vec<SessionRow>> {
    if !SCHEMA.check(db)? {
        return Ok(Vec::new());
    }
    let mut statement = db.prepare(&format!("{SELECT} WHERE owner=?1 ORDER BY id"))?;
    let rows = statement
        .query_map([owner.as_slice()], raw)?
        .map(|row| decode(row?))
        .collect::<Result<Vec<_>>>()?;
    Ok(rows
        .into_iter()
        .filter(|row| tag.is_none_or(|tag| row.tags.iter().any(|value| value == tag)))
        .collect())
}

pub(super) fn set_attachment_in(
    db: &Connection,
    id: u64,
    owner: &[u8; 32],
    attachment: Option<&[u8]>,
) -> Result<()> {
    if let Some(attachment) = attachment {
        validate_attachment(attachment)?;
    }
    installed_for_write(db)?;
    let changed = db.execute(
        "UPDATE __sys_raft_ws_sessions SET attachment=?3 WHERE id=?1 AND owner=?2",
        rusqlite::params![id as i64, owner.as_slice(), attachment],
    )?;
    ensure!(
        changed == 1,
        "WebSocket session is not open in this leader term"
    );
    Ok(())
}

pub(super) fn set_protocol_in(
    db: &Connection,
    id: u64,
    owner: &[u8; 32],
    protocol: &str,
) -> Result<()> {
    validate_protocol(protocol)?;
    installed_for_write(db)?;
    let changed = db.execute(
        "UPDATE __sys_raft_ws_sessions SET protocol=?3 WHERE id=?1 AND owner=?2",
        rusqlite::params![id as i64, owner.as_slice(), protocol],
    )?;
    ensure!(
        changed == 1,
        "WebSocket session is not open in this leader term"
    );
    Ok(())
}

pub(super) fn remove_in(db: &Connection, id: u64) -> Result<bool> {
    if !SCHEMA.check(db)? {
        return Ok(false);
    }
    Ok(db.execute(
        "DELETE FROM __sys_raft_ws_sessions WHERE id=?1",
        [id as i64],
    )? == 1)
}

pub(super) fn stale_in(db: &Connection, owner: &[u8; 32]) -> Result<bool> {
    if !SCHEMA.check(db)? {
        return Ok(false);
    }
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM __sys_raft_ws_sessions WHERE owner!=?1)",
        [owner.as_slice()],
        |row| row.get(0),
    )?)
}

pub(super) fn purge_stale_in(db: &Connection, owner: &[u8; 32]) -> Result<usize> {
    if !SCHEMA.check(db)? {
        return Ok(0);
    }
    Ok(db.execute(
        "DELETE FROM __sys_raft_ws_sessions WHERE owner!=?1",
        [owner.as_slice()],
    )?)
}

/// Delete rows of `owner` whose transports this node no longer holds.
pub(super) fn purge_lost_in(
    db: &Connection,
    owner: &[u8; 32],
    live: &std::collections::HashSet<u64>,
) -> Result<usize> {
    if !SCHEMA.check(db)? {
        return Ok(0);
    }
    let ids = db
        .prepare("SELECT id FROM __sys_raft_ws_sessions WHERE owner=?1")?
        .query_map([owner.as_slice()], |row| row.get::<_, i64>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut removed = 0;
    for id in ids.into_iter().filter(|id| !live.contains(&(*id as u64))) {
        removed += db.execute("DELETE FROM __sys_raft_ws_sessions WHERE id=?1", [id])?;
    }
    Ok(removed)
}

pub(super) fn lost_in(
    db: &Connection,
    owner: &[u8; 32],
    live: &std::collections::HashSet<u64>,
) -> Result<bool> {
    if !SCHEMA.check(db)? {
        return Ok(false);
    }
    let mut statement = db.prepare("SELECT id FROM __sys_raft_ws_sessions WHERE owner=?1")?;
    let mut rows = statement.query([owner.as_slice()])?;
    while let Some(row) = rows.next()? {
        if !live.contains(&(row.get::<_, i64>(0)? as u64)) {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn auto_response_in(db: &Connection) -> Result<Option<(String, String)>> {
    if !SCHEMA.check(db)? {
        return Ok(None);
    }
    Ok(db
        .query_row(
            "SELECT request,response FROM __sys_raft_ws_auto_response WHERE singleton=1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?)
}

pub(super) fn set_auto_response_in(db: &Connection, pair: Option<(&str, &str)>) -> Result<()> {
    match pair {
        Some((request, response)) => {
            validate_auto_response(request, response)?;
            installed_for_write(db)?;
            db.execute(
                "INSERT INTO __sys_raft_ws_auto_response VALUES(1,?1,?2) ON CONFLICT(singleton) DO UPDATE SET request=excluded.request,response=excluded.response",
                [request, response],
            )?;
        }
        None => {
            if SCHEMA.check(db)? {
                db.execute("DELETE FROM __sys_raft_ws_auto_response", [])?;
            }
        }
    }
    Ok(())
}

fn read<T>(query: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
    require_sql_healthy(RAFT_STORAGE_SCOPE).map_err(anyhow::Error::msg)?;
    with(RAFT_STORAGE_SCOPE, |db| as_framework_sql(|| query(db)))
        .ok_or_else(|| anyhow::anyhow!("shared WebSocket image is not active"))?
}

fn change<T>(write: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
    with_application_storage_write(RAFT_STORAGE_SCOPE, |db| {
        as_framework_sql(|| {
            as_storage_transaction(|| db.execute_batch("SAVEPOINT cellar_ws_sessions;"))?;
            let result = write(db);
            let cleanup = if result.is_err() && db.is_autocommit() {
                Ok(())
            } else {
                as_storage_transaction(|| {
                    if result.is_err() {
                        db.execute_batch("ROLLBACK TO cellar_ws_sessions;")?;
                    }
                    db.execute_batch("RELEASE cellar_ws_sessions;")
                })
            };
            match (result, cleanup) {
                (Ok(value), Ok(())) => Ok(value),
                (Ok(_), Err(cleanup)) => Err(cleanup.into()),
                (Err(original), Ok(())) => Err(original),
                (Err(original), Err(cleanup)) => Err(original.context(format!(
                    "WebSocket session savepoint cleanup failed: {cleanup}"
                ))),
            }
        })
    })
}

/// Stage a newly accepted session in the current private transaction.
pub(crate) fn open(row: &SessionRow) -> Result<()> {
    change(|db| open_in(db, row))
}

pub(crate) fn load(id: u64) -> Result<Option<SessionRow>> {
    read(|db| load_in(db, id))
}

/// Live rows of `owner`, in id order. Rows of an earlier term are skipped.
pub(crate) fn list(owner: &[u8; 32], tag: Option<&str>) -> Result<Vec<SessionRow>> {
    read(|db| list_in(db, owner, tag))
}

pub(crate) fn set_attachment(id: u64, owner: &[u8; 32], attachment: Option<&[u8]>) -> Result<()> {
    change(|db| set_attachment_in(db, id, owner, attachment))
}

pub(crate) fn set_protocol(id: u64, owner: &[u8; 32], protocol: &str) -> Result<()> {
    change(|db| set_protocol_in(db, id, owner, protocol))
}

/// Remove one session row. Returns whether the row existed.
pub(crate) fn remove(id: u64) -> Result<bool> {
    change(|db| remove_in(db, id))
}

/// Delete sessions accepted under any other owner. Their transports closed
/// when that leader term ended; the current leader replicates the deletion.
pub(crate) fn purge_stale(owner: &[u8; 32]) -> Result<usize> {
    if !read(|db| stale_in(db, owner))? {
        return Ok(0);
    }
    change(|db| purge_stale_in(db, owner))
}

/// Delete this term's rows whose transports the node no longer holds. In
/// increment 1 the leader node is the only owner, so such a row is dead.
pub(crate) fn purge_lost(owner: &[u8; 32], live: &std::collections::HashSet<u64>) -> Result<usize> {
    if !read(|db| lost_in(db, owner, live))? {
        return Ok(0);
    }
    change(|db| purge_lost_in(db, owner, live))
}

pub(crate) fn auto_response() -> Result<Option<(String, String)>> {
    read(auto_response_in)
}

pub(crate) fn set_auto_response(pair: Option<(&str, &str)>) -> Result<()> {
    change(|db| set_auto_response_in(db, pair))
}

#[cfg(test)]
#[path = "websocket_sessions_tests.rs"]
mod tests;
