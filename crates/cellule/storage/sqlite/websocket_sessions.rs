// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Replicated shared-group WebSocket session rows in the private Raft image.
//! Rows describe hibernatable sessions; process-local transports never enter
//! the image. Each row names the ingress process that holds its transport, so
//! a session survives leader moves; a lost row awaits its close callback.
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
    ddl: "CREATE TABLE __sys_raft_ws_sessions(id INTEGER PRIMARY KEY CHECK(typeof(id)='integer' AND id!=0),owner BLOB NOT NULL CHECK(typeof(owner)='blob' AND length(owner)=48),token BLOB NOT NULL CHECK(typeof(token)='blob' AND length(token)=32),protocol TEXT NOT NULL CHECK(typeof(protocol)='text' AND length(CAST(protocol AS BLOB))<=256),tags TEXT NOT NULL CHECK(typeof(tags)='text' AND json_valid(tags) AND json_type(tags)='array'),attachment BLOB CHECK(attachment IS NULL OR (typeof(attachment)='blob' AND length(attachment)<=16384)),opened_ms INTEGER NOT NULL CHECK(typeof(opened_ms)='integer'),lost INTEGER NOT NULL CHECK(typeof(lost)='integer' AND lost IN (0,1)));CREATE TABLE __sys_raft_ws_owners(owner BLOB PRIMARY KEY CHECK(typeof(owner)='blob' AND length(owner)=48),failures INTEGER NOT NULL CHECK(typeof(failures)='integer' AND failures BETWEEN 1 AND 1000000)) WITHOUT ROWID;CREATE TABLE __sys_raft_ws_auto_response(singleton INTEGER PRIMARY KEY CHECK(singleton=1),request TEXT NOT NULL CHECK(typeof(request)='text' AND length(CAST(request AS BLOB))<=2048),response TEXT NOT NULL CHECK(typeof(response)='text' AND length(CAST(response AS BLOB))<=2048));",
    required: &[
        (
            "__sys_raft_ws_sessions",
            "id,owner,token,protocol,tags,attachment,opened_ms,lost",
        ),
        ("__sys_raft_ws_owners", "owner,failures"),
        ("__sys_raft_ws_auto_response", "singleton,request,response"),
    ],
};

/// The ingress process that holds a session's transport: node id, disk
/// lineage and process generation. A restarted node is a different owner.
pub(crate) type Owner = [u8; 48];

/// One replicated hibernatable session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SessionRow {
    pub id: u64,
    pub owner: Owner,
    /// SHA-256 of the session's event token; the token itself never commits.
    pub token: [u8; 32],
    pub protocol: String,
    pub tags: Vec<String>,
    pub attachment: Option<Vec<u8>>,
    pub opened_ms: i64,
    /// The owner no longer holds the transport; a close callback is due.
    pub lost: bool,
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

pub(crate) fn validate_auto_response(request: &str, response: &str) -> Result<()> {
    ensure!(
        request.len() <= MAX_AUTO_RESPONSE_BYTES && response.len() <= MAX_AUTO_RESPONSE_BYTES,
        "a WebSocket auto-response pair cannot exceed {MAX_AUTO_RESPONSE_BYTES} bytes per side"
    );
    Ok(())
}

pub(super) fn check_schema(db: &Connection) -> Result<()> {
    if SCHEMA.check(db)? {
        let (sessions, owners): (u64, u64) = db.query_row(
            "SELECT (SELECT count(*) FROM __sys_raft_ws_sessions),(SELECT count(*) FROM __sys_raft_ws_owners)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        ensure!(
            sessions <= MAX_SESSIONS as u64 && owners <= MAX_SESSIONS as u64,
            "shared WebSocket session inventory exceeds its bound"
        );
    }
    Ok(())
}

type RawRow = (
    i64,
    Vec<u8>,
    Vec<u8>,
    String,
    String,
    Option<Vec<u8>>,
    i64,
    i64,
);

const SELECT: &str =
    "SELECT id,owner,token,protocol,tags,attachment,opened_ms,lost FROM __sys_raft_ws_sessions";

fn raw(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawRow> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
        row.get(6)?,
        row.get(7)?,
    ))
}

fn decode(
    (id, owner, token, protocol, tags, attachment, opened_ms, lost): RawRow,
) -> Result<SessionRow> {
    let row = SessionRow {
        id: id as u64,
        owner: owner
            .try_into()
            .map_err(|_| anyhow::anyhow!("invalid shared WebSocket owner"))?,
        token: token
            .try_into()
            .map_err(|_| anyhow::anyhow!("invalid shared WebSocket token"))?,
        protocol,
        tags: serde_json::from_str(&tags)?,
        attachment,
        opened_ms,
        lost: lost != 0,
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
    ensure!(!row.lost, "a new WebSocket session cannot be lost");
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
        "INSERT INTO __sys_raft_ws_sessions VALUES(?1,?2,?3,?4,?5,?6,?7,0)",
        rusqlite::params![
            row.id as i64,
            row.owner.as_slice(),
            row.token.as_slice(),
            row.protocol,
            serde_json::to_string(&row.tags)?,
            row.attachment,
            row.opened_ms
        ],
    )?;
    Ok(())
}

/// One row, live or lost.
pub(super) fn load_in(db: &Connection, id: u64) -> Result<Option<SessionRow>> {
    if !SCHEMA.check(db)? {
        return Ok(None);
    }
    db.query_row(&format!("{SELECT} WHERE id=?1"), [id as i64], raw)
        .optional()?
        .map(decode)
        .transpose()
}

/// Sessions one operator page may list.
pub(crate) const MAX_OPERATOR_PAGE: usize = 100;

/// One operator page of live and lost rows in stored id order, after the
/// stored id `after`. Token digests and attachment bytes stay in the image.
pub(crate) fn operator_page(
    db: &Connection,
    after: Option<i64>,
    limit: usize,
) -> Result<serde_json::Value> {
    ensure!(
        (1..=MAX_OPERATOR_PAGE).contains(&limit),
        "WebSocket session page limit must be 1 to {MAX_OPERATOR_PAGE}"
    );
    as_framework_sql(|| {
        if !SCHEMA.check(db)? {
            return Ok(serde_json::json!({
                "sessions": [], "live": 0, "lost": 0, "auto_response": null, "next": null,
            }));
        }
        let (live, lost): (u64, u64) = db.query_row(
            "SELECT count(*) FILTER (WHERE lost=0),count(*) FILTER (WHERE lost=1) FROM __sys_raft_ws_sessions",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let mut statement = db.prepare(&format!("{SELECT} WHERE id>?1 ORDER BY id LIMIT ?2"))?;
        let rows = statement
            .query_map(
                rusqlite::params![after.unwrap_or(i64::MIN), i64::try_from(limit + 1)?],
                raw,
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let next = (rows.len() > limit).then(|| rows[limit - 1].0.to_string());
        let sessions = rows
            .into_iter()
            .take(limit)
            .map(|raw| {
                let row = decode(raw)?;
                Ok(serde_json::json!({
                    "id": row.id.to_string(),
                    "owner_node": hex::encode(&row.owner[..16]),
                    "protocol": row.protocol,
                    "tags": row.tags,
                    "opened_ms": row.opened_ms,
                    "attachment_bytes": row.attachment.as_ref().map_or(0, Vec::len),
                    "lost": row.lost,
                }))
            })
            .collect::<Result<Vec<_>>>()?;
        let auto_response = auto_response_in(db)?.map(
            |(request, response)| serde_json::json!({"request": request, "response": response}),
        );
        Ok(serde_json::json!({
            "sessions": sessions, "live": live, "lost": lost,
            "auto_response": auto_response, "next": next,
        }))
    })
}

/// Live rows of every owner in id order, optionally with one tag.
pub(super) fn list_in(db: &Connection, tag: Option<&str>) -> Result<Vec<SessionRow>> {
    if !SCHEMA.check(db)? {
        return Ok(Vec::new());
    }
    let mut statement = db.prepare(&format!("{SELECT} WHERE lost=0 ORDER BY id"))?;
    let rows = statement
        .query_map([], raw)?
        .map(|row| decode(row?))
        .collect::<Result<Vec<_>>>()?;
    Ok(rows
        .into_iter()
        .filter(|row| tag.is_none_or(|tag| row.tags.iter().any(|value| value == tag)))
        .collect())
}

/// Live session ids grouped by owner, for lease probes.
pub(super) fn owners_in(db: &Connection) -> Result<Vec<(Owner, Vec<u64>)>> {
    if !SCHEMA.check(db)? {
        return Ok(Vec::new());
    }
    let mut owners: Vec<(Owner, Vec<u64>)> = Vec::new();
    let mut statement =
        db.prepare("SELECT owner,id FROM __sys_raft_ws_sessions WHERE lost=0 ORDER BY owner,id")?;
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        let owner: Owner = row
            .get::<_, Vec<u8>>(0)?
            .try_into()
            .map_err(|_| anyhow::anyhow!("invalid shared WebSocket owner"))?;
        let id = row.get::<_, i64>(1)? as u64;
        match owners.last_mut() {
            Some((last, ids)) if *last == owner => ids.push(id),
            _ => owners.push((owner, vec![id])),
        }
    }
    Ok(owners)
}

pub(super) fn set_attachment_in(db: &Connection, id: u64, attachment: Option<&[u8]>) -> Result<()> {
    if let Some(attachment) = attachment {
        validate_attachment(attachment)?;
    }
    installed_for_write(db)?;
    let changed = db.execute(
        "UPDATE __sys_raft_ws_sessions SET attachment=?2 WHERE id=?1 AND lost=0",
        rusqlite::params![id as i64, attachment],
    )?;
    ensure!(changed == 1, "WebSocket session is not open");
    Ok(())
}

pub(super) fn set_protocol_in(db: &Connection, id: u64, protocol: &str) -> Result<()> {
    validate_protocol(protocol)?;
    installed_for_write(db)?;
    let changed = db.execute(
        "UPDATE __sys_raft_ws_sessions SET protocol=?2 WHERE id=?1 AND lost=0",
        rusqlite::params![id as i64, protocol],
    )?;
    ensure!(changed == 1, "WebSocket session is not open");
    Ok(())
}

pub(super) fn remove_in(db: &Connection, id: u64) -> Result<bool> {
    if !SCHEMA.check(db)? {
        return Ok(false);
    }
    let removed = db.execute(
        "DELETE FROM __sys_raft_ws_sessions WHERE id=?1",
        [id as i64],
    )? == 1;
    // An owner without sessions keeps no probe history.
    db.execute(
        "DELETE FROM __sys_raft_ws_owners WHERE owner NOT IN (SELECT owner FROM __sys_raft_ws_sessions)",
        [],
    )?;
    Ok(removed)
}

/// Mark live sessions lost. Returns how many changed.
pub(super) fn mark_lost_in(db: &Connection, ids: &[u64]) -> Result<usize> {
    if !SCHEMA.check(db)? {
        return Ok(0);
    }
    let mut changed = 0;
    for id in ids {
        changed += db.execute(
            "UPDATE __sys_raft_ws_sessions SET lost=1 WHERE id=?1 AND lost=0",
            [*id as i64],
        )?;
    }
    Ok(changed)
}

/// Mark every live session of `owner` lost. Returns how many changed.
pub(super) fn mark_owner_lost_in(db: &Connection, owner: &Owner) -> Result<usize> {
    if !SCHEMA.check(db)? {
        return Ok(0);
    }
    Ok(db.execute(
        "UPDATE __sys_raft_ws_sessions SET lost=1 WHERE owner=?1 AND lost=0",
        [owner.as_slice()],
    )?)
}

/// The lowest lost session awaiting its close callback.
pub(super) fn next_lost_in(db: &Connection) -> Result<Option<u64>> {
    if !SCHEMA.check(db)? {
        return Ok(None);
    }
    Ok(db
        .query_row(
            "SELECT min(id) FROM __sys_raft_ws_sessions WHERE lost=1",
            [],
            |row| row.get::<_, Option<i64>>(0),
        )?
        .map(|id| id as u64))
}

/// Whether the cell retains any session row, live or lost.
pub(super) fn any_in(db: &Connection) -> Result<bool> {
    if !SCHEMA.check(db)? {
        return Ok(false);
    }
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM __sys_raft_ws_sessions)",
        [],
        |row| row.get(0),
    )?)
}

/// Record one lease probe of `owner`. A success clears its history; a failure
/// returns the consecutive failure count, including this one.
pub(super) fn record_probe_in(db: &Connection, owner: &Owner, reachable: bool) -> Result<u32> {
    if reachable {
        if SCHEMA.check(db)? {
            db.execute(
                "DELETE FROM __sys_raft_ws_owners WHERE owner=?1",
                [owner.as_slice()],
            )?;
        }
        return Ok(0);
    }
    installed_for_write(db)?;
    Ok(db.query_row(
        "INSERT INTO __sys_raft_ws_owners VALUES(?1,1) ON CONFLICT(owner) DO UPDATE SET failures=min(failures+1,1000000) RETURNING failures",
        [owner.as_slice()],
        |row| row.get(0),
    )?)
}

/// Whether `owner` has a recorded failed probe.
pub(super) fn failing_in(db: &Connection, owner: &Owner) -> Result<bool> {
    if !SCHEMA.check(db)? {
        return Ok(false);
    }
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM __sys_raft_ws_owners WHERE owner=?1)",
        [owner.as_slice()],
        |row| row.get(0),
    )?)
}

/// Whether any owner has a recorded failed probe. Removing an owner's last
/// row clears its record, so only owners that still hold rows count.
pub(super) fn any_failing_in(db: &Connection) -> Result<bool> {
    if !SCHEMA.check(db)? {
        return Ok(false);
    }
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM __sys_raft_ws_owners)",
        [],
        |row| row.get(0),
    )?)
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
            as_storage_transaction(|| db.execute_batch("SAVEPOINT cellule_ws_sessions;"))?;
            let result = write(db);
            let cleanup = if result.is_err() && db.is_autocommit() {
                Ok(())
            } else {
                as_storage_transaction(|| {
                    if result.is_err() {
                        db.execute_batch("ROLLBACK TO cellule_ws_sessions;")?;
                    }
                    db.execute_batch("RELEASE cellule_ws_sessions;")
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

/// One row, live or lost.
pub(crate) fn load(id: u64) -> Result<Option<SessionRow>> {
    read(|db| load_in(db, id))
}

/// Live rows of every owner, in id order.
pub(crate) fn list(tag: Option<&str>) -> Result<Vec<SessionRow>> {
    read(|db| list_in(db, tag))
}

pub(crate) fn owners() -> Result<Vec<(Owner, Vec<u64>)>> {
    read(owners_in)
}

pub(crate) fn set_attachment(id: u64, attachment: Option<&[u8]>) -> Result<()> {
    change(|db| set_attachment_in(db, id, attachment))
}

pub(crate) fn set_protocol(id: u64, protocol: &str) -> Result<()> {
    change(|db| set_protocol_in(db, id, protocol))
}

/// Remove one session row. Returns whether the row existed.
pub(crate) fn remove(id: u64) -> Result<bool> {
    change(|db| remove_in(db, id))
}

pub(crate) fn mark_lost(ids: &[u64]) -> Result<usize> {
    if ids.is_empty() {
        return Ok(0);
    }
    change(|db| mark_lost_in(db, ids))
}

pub(crate) fn mark_owner_lost(owner: &Owner) -> Result<usize> {
    change(|db| mark_owner_lost_in(db, owner))
}

pub(crate) fn next_lost() -> Result<Option<u64>> {
    read(next_lost_in)
}

pub(crate) fn any() -> Result<bool> {
    read(any_in)
}

pub(crate) fn any_failing() -> Result<bool> {
    read(any_failing_in)
}

/// Record a lease probe. A success writes only when it clears a failure.
pub(crate) fn record_probe(owner: &Owner, reachable: bool) -> Result<u32> {
    if reachable && !read(|db| failing_in(db, owner))? {
        return Ok(0);
    }
    change(|db| record_probe_in(db, owner, reachable))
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
