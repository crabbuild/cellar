// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Inline observations of an already initialized, quorum-pinned KV image.
use super::*;
use crate::application::consensus::{native_rpc, CellHistory, CommandFailure};

pub(crate) const OPERATION: &str = "__cellule_kv_inline_read";
pub(crate) const LIST_OPERATION: &str = "__cellule_kv_inline_list";

#[derive(Clone, Copy)]
pub(crate) enum InlineQuery {
    Get,
    List,
}

/// Null is private eligibility metadata, never a missing-key answer. The
/// existing command handles cold schema, external values and larger replies.
fn fallback() -> Result<RpcData> {
    encode_rpc(&StructuredValue::from_json(Value::Null)?)
}

pub(crate) fn is_fallback(response: &RpcData) -> Result<bool> {
    Ok(matches!(
        decode_rpc_result(response)?.root,
        CloneValue::Null
    ))
}

pub(crate) fn query(
    storage: &Storage,
    history: &CellHistory,
    args: RpcData,
    result_limit: usize,
    operation: InlineQuery,
) -> Result<Vec<u8>> {
    let reply = match inline(storage, history, args, result_limit, operation)? {
        Some(value) => encode_rpc(&value)?,
        None => fallback()?,
    };
    let encoded = native_rpc::encode_response(&reply)?;
    if encoded.len() <= result_limit {
        return Ok(encoded);
    }
    let encoded = native_rpc::encode_response(&fallback()?)?;
    ensure!(encoded.len() <= result_limit, CommandFailure::Overloaded);
    Ok(encoded)
}

fn inline(
    storage: &Storage,
    history: &CellHistory,
    args: RpcData,
    result_limit: usize,
    operation: InlineQuery,
) -> Result<Option<StructuredValue>> {
    // JSON callers retain their original response shaping and command path.
    if !matches!(&args, RpcData::Structured(_)) {
        return Ok(None);
    }
    let request = decode_rpc(&args)?;
    let arguments = wire::array(&request, &request.root)?;
    let body = arguments
        .first()
        .ok_or_else(|| error("RPC has no arguments"))?;
    let field = |name| wire::field(&request, body, name);
    match operation {
        InlineQuery::Get => inline_get(
            storage,
            history,
            names(&request, field("keys"))?,
            matches!(field("withMetadata"), CloneValue::Boolean(true)),
            matches!(field("withExpiration"), CloneValue::Boolean(true)),
            result_limit,
        ),
        InlineQuery::List => inline_list(
            storage,
            wire::string(field("prefix"))?,
            wire::number(field("limit"))?,
            wire::string(field("after"))?,
            result_limit,
        ),
    }
}

fn initialized(storage: &Storage) -> Result<bool> {
    let schema = storage.system_sql_read(
        "SELECT COUNT(*) AS count FROM sqlite_schema WHERE type='table' AND name IN ('__sys_kv','__sys_kv_meta')", &[])?;
    let installed = schema.first().ok_or(CommandFailure::CorruptState)?;
    Ok(integer(installed, "count")? == 2)
}

fn inline_get(
    storage: &Storage,
    history: &CellHistory,
    keys: Vec<String>,
    metadata: bool,
    expiration: bool,
    result_limit: usize,
) -> Result<Option<StructuredValue>> {
    check_bulk(&keys)?;
    if !initialized(storage)? {
        return Ok(None);
    }
    let at = super::raft_expiry::observe(storage, now())?;
    let mut remaining = result_limit.saturating_sub(256);
    let mut rows = Vec::new();
    let mut values = Vec::new();
    for key in keys {
        // Inspect lengths before loading value buffers. Both reads use the
        // same immutable image. Conservative codec headroom bounds accumulated
        // rows within the existing result reservation; the final frame is
        // checked exactly. This changes eligibility, never the public limit.
        let row = storage.system_sql_read(
            "SELECT blob_id IS NOT NULL AS external,length(value) AS value_bytes,length(CAST(tag AS BLOB)) AS tag_bytes,length(CAST(metadata AS BLOB)) AS metadata_bytes FROM __sys_kv WHERE name=? AND (expires_at IS NULL OR expires_at>?)",
            &[key.clone().into(), at.into()])?.into_iter().next();
        let cost = key.len().saturating_mul(6).saturating_add(1024);
        let Some(next) = remaining.checked_sub(cost) else {
            return Ok(None);
        };
        remaining = next;
        let Some(row) = row else {
            rows.push(json!({"key":key,"found":false}));
            values.push(None);
            continue;
        };
        // An immutable object locator requires its original publication/pin
        // protocol. This callback neither exposes it nor performs external I/O.
        if integer(&row, "external")? != 0 {
            return Ok(None);
        }
        let length = usize::try_from(integer(&row, "value_bytes")?)?;
        let tag_bytes = usize::try_from(integer(&row, "tag_bytes")?)?;
        let metadata_bytes =
            usize::try_from(optional_integer(&row, "metadata_bytes")?.unwrap_or(0))?;
        let cost = length
            .saturating_mul(4)
            .saturating_add(tag_bytes.saturating_mul(6))
            .saturating_add(metadata_bytes.saturating_mul(6));
        let Some(next) = remaining.checked_sub(cost) else {
            return Ok(None);
        };
        remaining = next;
        let value = storage
            .system_sql_read(
                "SELECT value,tag,metadata,expires_at,revision FROM __sys_kv WHERE name=?",
                &[key.clone().into()],
            )?
            .into_iter()
            .next()
            .ok_or(CommandFailure::CorruptState)?;
        let Some(SqlValue::Blob(bytes)) = value.get("value") else {
            bail!(CommandFailure::CorruptState)
        };
        ensure!(
            bytes.len() == length
                && text(&value, "tag")?.len() == tag_bytes
                && optional_text(&value, "metadata")?.map_or(0, |metadata| metadata.len())
                    == metadata_bytes,
            CommandFailure::CorruptState
        );
        let revision = super::inspection::raft_revision(history, integer(&value, "revision")?);
        rows.push(entry(&key, &value, revision, metadata, expiration)?);
        values.push(Some((bytes.clone(), true)));
    }
    Ok(Some(graph(rows, values)?))
}

fn inline_list(
    storage: &Storage,
    prefix: String,
    limit: i64,
    after: String,
    result_limit: usize,
) -> Result<Option<StructuredValue>> {
    if !initialized(storage)? {
        return Ok(None);
    }
    let at = raft_expiry::observe(storage, now())?;
    let (query, params) = list_statement(prefix, limit, after, at)?;
    // Estimate the encoded result before copying names or metadata out of
    // SQLite. The page and its estimate select the same immutable image.
    let budget = result_limit.saturating_sub(256);
    let size_query = format!(
        concat!(
            "SELECT COALESCE(SUM(512 + 6 * (length(CAST(name AS BLOB)) + ",
            "COALESCE(length(CAST(metadata AS BLOB)), 0))), 0) AS bytes ",
            "FROM (SELECT name,metadata FROM ({}) LIMIT ?)"
        ),
        query
    );
    // Any further rows would already exceed the reservation at 512 bytes
    // per row. Stop the preflight there even for a very large configured page.
    let mut size_params = params.clone();
    size_params.push(i64::try_from(budget / 512 + 1)?.into());
    let sizes = storage.system_sql_read(&size_query, &size_params)?;
    let bytes = usize::try_from(integer(
        sizes.first().ok_or(CommandFailure::CorruptState)?,
        "bytes",
    )?)?;
    if bytes > budget {
        return Ok(None);
    }
    let rows = storage.system_sql_read(&query, &params)?;
    Ok(Some(StructuredValue::from_json(list_page(rows, limit)?)?))
}

pub(super) fn list_statement(
    prefix: String,
    limit: i64,
    after: String,
    at: i64,
) -> Result<(String, Vec<SqlValue>)> {
    ensure!(
        (0..i64::MAX).contains(&limit)
            && limit as usize <= crate::application::limits::current().kv.max_list_limit,
        "KV_ERROR: invalid list limit"
    );
    let upper = prefix_upper(&prefix);
    let mut query = String::from("SELECT name,metadata,expires_at FROM __sys_kv WHERE ");
    query.push_str(if after.is_empty() {
        "name>=?"
    } else {
        "name>?"
    });
    let mut params = vec![if after.is_empty() {
        prefix.clone()
    } else {
        after
    }
    .into()];
    if let Some(upper) = upper {
        query.push_str(" AND name<?");
        params.push(upper.into());
    }
    if !prefix.is_empty() {
        query.push_str(" AND substr(name,1,?)=?");
        params.push((prefix.chars().count() as i64).into());
        params.push(prefix.into());
    }
    query.push_str(" AND (expires_at IS NULL OR expires_at>?) ORDER BY name LIMIT ?");
    params.push(at.into());
    params.push((limit + 1).into());
    Ok((query, params))
}

pub(super) fn list_page(rows: Vec<SqlRow>, limit: i64) -> Result<Value> {
    let complete = rows.len() <= limit as usize;
    let keys = rows
        .into_iter()
        .take(limit as usize)
        .map(|row| {
            Ok(json!({
                "name": text(&row, "name")?,
                "metadata": optional_text(&row, "metadata")?,
                "expiration": optional_integer(&row, "expires_at")?,
            }))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(json!({"keys": keys, "complete": complete}))
}

pub(super) fn entry(
    key: &str,
    row: &SqlRow,
    revision: String,
    metadata: bool,
    expiration: bool,
) -> Result<Value> {
    let mut entry =
        json!({"key":key,"found":true,"tag":text(row,"tag")?,"value":null,"revision":revision});
    if metadata {
        entry["metadata"] = json!(optional_text(row, "metadata")?);
    }
    if expiration {
        entry["expiration"] = json!(optional_integer(row, "expires_at")?);
    }
    Ok(entry)
}

pub(super) fn graph(
    rows: Vec<Value>,
    values: Vec<Option<(Vec<u8>, bool)>>,
) -> Result<StructuredValue> {
    let mut graph = StructuredValue::from_json(Value::Array(rows))?;
    let rows = wire::array(&graph, &graph.root)?.to_vec();
    for (row, bytes) in rows.iter().zip(values) {
        if let Some((bytes, inline)) = bytes {
            if inline {
                wire::set_buffer(&mut graph, row, "value", bytes)?;
            } else {
                wire::set_bytes(&mut graph, row, "value", bytes)?;
            }
        }
    }
    Ok(graph)
}
