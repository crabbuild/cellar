// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A two-record activity window with a KV and SQL business transaction.
//! The business rows outlive pruning, exposing a second application.
use crate::application::digest;
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::{
    cell_storage::{self, Capabilities, Kv, Sql},
    consensus::{CommandContext, QueryContext, RaftClass},
    event_log::{self, Cursor, Error, EventLog, Policy},
    Context, ListOptions,
};
use cellule_native::clone::StructuredValue;
use serde_json::{json, Value};

pub const SEED: &str = "events-log-seed";
pub const APPEND: &str = "log-append";
pub const STATE: &str = "log-state";
const PATHS: [&str; 3] = ["sdk", "native", "axum"];
const CREATE: &str = "CREATE TABLE IF NOT EXISTS activity (
    command TEXT PRIMARY KEY, sequence INTEGER UNIQUE NOT NULL, payload TEXT NOT NULL)";
const INSERT: &str =
    "INSERT INTO activity VALUES (?1, ?2, ?3) RETURNING command, sequence, payload";
const SELECT: &str = "SELECT command, sequence, payload FROM activity ORDER BY sequence";
const POLICY: Policy = Policy {
    retained_records: 2,
    max_record_bytes: 64,
};

pub fn register(class: RaftClass) -> Result<RaftClass> {
    Ok(class
        .cell_storage(Capabilities {
            kv: true,
            sql: true,
            workflow: None,
        })?
        .event_log(POLICY)?
        .json_cell_rpc(SEED, digest(SEED))?
        .command(APPEND, digest(APPEND), append)?
        .query(STATE, digest(STATE), state)?)
}

/// Save each path's cursor for a later cross-invocation expiry check.
pub fn seed(context: &Context, path: &str) -> Result<Value> {
    ensure!(PATHS.contains(&path));
    let log: EventLog = context.event_log()?;
    ensure!(matches!(
        log.read(None, event_log::MAX_PAGE_RECORDS + 1),
        Err(Error::InvalidLimit)
    ));
    ensure!(matches!(
        log.append(&[0; 65]),
        Err(Error::PayloadTooLarge { limit: 64 })
    ));
    let kv = context.cell_kv()?;
    let sql = context.cell_sql()?;
    sql.execute(CREATE, vec![])?;
    ensure!(sql.query(SELECT, vec![])?.rows.is_empty());
    ensure!(matches!(
        kv.list(&ListOptions {
            limit: Some(cell_storage::MAX_PAGE_ROWS + 1),
            ..Default::default()
        }),
        Err(cell_storage::Error::InvalidLimit)
    ));
    let sequence = log.append(format!("seed-{path}").as_bytes())?;
    let page = log.read(None, event_log::MAX_PAGE_RECORDS)?;
    ensure!(
        !page.has_more
            && page
                .records
                .last()
                .is_some_and(|record| record.sequence == sequence)
    );
    let cursor = page.next.context("missing initial log cursor")?;
    let encoded = cursor.encode();
    ensure!(Cursor::decode(&encoded)? == cursor);
    kv.put_json(&format!("cursor/{path}"), &json!(encoded))?;
    Ok(json!([
        path,
        sequence,
        event_log::MAX_RETAINED_RECORDS,
        event_log::MAX_RECORD_BYTES,
        event_log::MAX_PAGE_RECORDS
    ]))
}

fn append(ctx: &CommandContext<'_>, input: &[u8]) -> Result<Vec<u8>> {
    let payload = std::str::from_utf8(input)?;
    let path = payload.strip_prefix("lost-").context("missing path")?;
    ensure!(PATHS.contains(&path));
    let storage = ctx.storage()?;
    let original = storage.event_log()?;
    let kv = storage.cell_kv()?;
    let sql = storage.cell_sql()?;
    // An unseeded sibling can receive the same command ID independently.
    sql.execute(CREATE, vec![])?;
    let discarded = storage.tx(|tx| -> Result<()> {
        ensure!(matches!(
            original.read(None, 1),
            Err(Error::WrongTransaction)
        ));
        ensure!(matches!(
            kv.get_json("discarded"),
            Err(cell_storage::Error::WrongTransaction)
        ));
        ensure!(matches!(
            sql.query(SELECT, vec![]),
            Err(cell_storage::Error::WrongTransaction)
        ));
        ensure!(matches!(tx.fs(), Err(error) if error.code == "CapabilityMissing"));
        tx.storage().put_json("discarded", &json!(true))?;
        tx.sql()?.execute(
            INSERT,
            vec![json!("discarded"), json!(0), json!("discarded")],
        )?;
        tx.event_log()?.append(b"discarded")?;
        anyhow::bail!("abort activity savepoint")
    });
    ensure!(
        matches!(discarded, Err(ref error) if error.to_string() == "abort activity savepoint"),
        "expected the activity savepoint to abort, got {discarded:?}"
    );
    let result = storage.tx(|tx| {
        let sequence = tx.event_log()?.append(input)?;
        let values = vec![
            json!(crate::events::command_text(ctx.command())),
            json!(sequence),
            json!(payload)
        ];
        let sql = tx.sql()?;
        let inserted = sql.execute(INSERT, values.clone())?;
        ensure!(inserted.rows.as_slice() == std::slice::from_ref(&values));
        let stale = sql.execute("UPDATE activity SET payload='stale' WHERE command=?1 AND sequence=?2 RETURNING payload",
            vec![values[0].clone(), json!(sequence-1)])?;
        ensure!(stale.rows.is_empty());
        let result = Value::Array(values);
        crate::storage_retry::write(tx.storage(), path, &result)?;
        let kv = tx.kv()?;
        kv.put_json(&format!("business/{path}"), &result)?;
        kv.put_clone(&format!("index/{path}"), &StructuredValue::from_json(result.clone())?)?;
        kv.put_json("temporary", &json!(true))?;
        ensure!(kv.delete("temporary")? && !kv.delete("temporary")?);
        Ok(result)
    })?;
    Ok(serde_json::to_vec(&result)?)
}

fn business_rows(kv: &Kv, sql: &Sql) -> Result<(Value, Value)> {
    ensure!(matches!(
        kv.delete("temporary"),
        Err(cell_storage::Error::ReadOnly)
    ));
    ensure!(matches!(
        sql.execute("DELETE FROM activity", vec![]),
        Err(cell_storage::Error::ReadOnly)
    ));
    ensure!(kv.get_json("temporary")?.is_none());
    let mut business = json!({});
    let mut after = None;
    for _ in 0..=PATHS.len() {
        let rows = kv.list(&ListOptions {
            prefix: Some("index/".into()),
            start_after: after.take(),
            limit: Some(1),
            ..Default::default()
        })?;
        if rows.is_empty() {
            break;
        }
        let [(key, listed)] = rows.as_slice() else {
            anyhow::bail!("unbounded index page")
        };
        let path = key.strip_prefix("index/").context("wrong KV prefix")?;
        ensure!(PATHS.contains(&path) && business.get(path).is_none());
        let clone = kv.get_clone(key)?.context("missing index entry")?;
        let marker = kv
            .get_json(&format!("business/{path}"))?
            .context("missing business row")?;
        ensure!(listed.value.to_json()? == marker && clone.value.to_json()? == marker);
        business[path] = marker;
        after = Some(key.clone());
    }
    let rows = sql.query(SELECT, vec![])?;
    ensure!(rows.columns == ["command", "sequence", "payload"]);
    Ok((business, json!(rows.rows)))
}

fn state(ctx: &QueryContext<'_>, _: &[u8]) -> Result<Vec<u8>> {
    let storage = ctx.storage();
    let log = storage.event_log()?;
    ensure!(matches!(log.append(b"forbidden"), Err(Error::ReadOnly)));
    let mut records = Vec::new();
    let mut cursor = None;
    // Every observed phase has filled the two-record window.
    for index in 0..POLICY.retained_records {
        let page = log.read(cursor.as_ref(), 1)?;
        ensure!(page.records.len() == 1 && page.has_more == (index + 1 < POLICY.retained_records));
        let record = &page.records[0];
        records.push(json!([
            record.sequence,
            std::str::from_utf8(&record.payload)?
        ]));
        cursor = Some(Cursor::decode(
            &page.next.context("missing page cursor")?.encode(),
        )?);
    }
    let end = log.read(cursor.as_ref(), 1)?;
    ensure!(end.records.is_empty() && !end.has_more);
    let (business, rows) = business_rows(&storage.cell_kv()?, &storage.cell_sql()?)?;
    let mut expired = json!({});
    for path in PATHS {
        if let Some(encoded) = storage.get_json(&format!("cursor/{path}"))? {
            let saved = Cursor::decode(encoded.as_str().context("invalid persisted cursor")?)?;
            match log.read(Some(&saved), 1) {
                Err(Error::CursorExpired { first_available }) => {
                    expired[path] = json!(first_available)
                }
                Ok(_) => {}
                Err(error) => return Err(error.into()),
            }
        }
    }
    let mut observed = json!({
        "records": records, "business": business, "rows": rows, "expired": expired,
        "discarded": storage.get_json("discarded")?,
    });
    let copies = crate::storage_retry::state(&storage)?;
    if !copies.is_null() {
        crate::storage_retry::check_limits(&storage)?;
        observed["copies"] = copies;
    }
    Ok(serde_json::to_vec(&observed)?)
}
