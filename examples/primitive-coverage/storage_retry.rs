// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Exercise the native Storage API against the activity fixture. A separate
//! checkpoint precedes each seed. The lost command must atomically publish
//! its receipt, raw KV copies and SQL row alongside the scoped writes.
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::{
    storage::{KvCursor, SqlCursorRefusal, SqlValue, StoredValue},
    Context, ListOptions, SqlLimits, Storage,
};
use cellule_native::clone::StructuredValue;
use serde_json::{json, Value};

const ACTIVE: &str = "storage-retry";
const READ: &str = "SELECT path, receipt FROM raw_rows ORDER BY path";

pub async fn checkpoint(context: &Context, path: &str) -> Result<()> {
    let storage = context.storage()?;
    let name = path.to_owned();
    storage
        .transaction(context, move |tx| async move {
            tx.storage().sql(
                "CREATE TABLE IF NOT EXISTS raw_rows(path TEXT PRIMARY KEY, receipt TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS checkpoints(path TEXT PRIMARY KEY);",
                &[],
            )?;
            tx.put_json(ACTIVE, &json!(true))?;
            tx.transaction_sync(|child| {
                child.delete_all()?;
                ensure!(child.get(ACTIVE)?.is_none());
                child.rollback()
            })?;
            ensure!(tx.get_json(ACTIVE)? == Some(json!(true)));
            // Only an admitted path may supply the literal in this split import.
            let suffix = match name.as_str() {
                "sdk" => "'sdk');",
                "native" => "'native');",
                "axum" => "'axum');",
                _ => anyhow::bail!("unknown storage path"),
            };
            let (rest, writes, count) = tx.sql_ingest(
                "INSERT INTO raw_rows VALUES ('discarded','null'); INSERT INTO checkpoints VALUES (",
            )?;
            ensure!((writes, count) == (1, 1) && rest.contains("INSERT INTO checkpoints"));
            let (rest, writes, count) = tx.sql_ingest(&format!("{rest}{suffix}"))?;
            ensure!(rest.is_empty() && (writes, count) == (1, 1));
            tx.storage().sql("DELETE FROM raw_rows WHERE path='discarded'", &[])?;
            Ok(())
        })
        .await?;
    storage.sync().await?;
    let row = storage
        .sql_cursor(
            "SELECT path FROM checkpoints WHERE path=?1",
            &[SqlValue::Text(path.to_owned())],
        )?
        .one()?;
    ensure!(row["path"] == SqlValue::Text(path.to_owned()));
    Ok(())
}

pub fn write(storage: &Storage, path: &str, receipt: &Value) -> Result<()> {
    if storage.get_json(ACTIVE)?.is_none() {
        return Ok(());
    }
    let key = |name: &str| format!("raw/{path}/{name}");
    storage.sql(
        "INSERT INTO raw_rows VALUES (?1,?2)",
        &[json!(path), json!(receipt.to_string())],
    )?;
    storage.put_many_json(&[(key("a"), receipt.clone()), (key("tmp"), json!(0))])?;
    let value = StructuredValue::from_json(receipt.clone())?;
    storage.put_clone(&key("b"), &value)?;
    storage.put_many_clone(&[(key("c"), value.clone()), (key("tmp2"), value)])?;
    let stored = storage.get_clone(&key("b"))?.context("missing clone")?;
    storage.put_stored_clone(&key("d"), &stored)?;
    let copies = storage.get_many_clone(&[key("c"), key("d")])?;
    ensure!(copies.len() == 2);
    storage.put_many_stored_clone(&[
        (key("e"), copies[0].1.clone()),
        (key("tmp3"), copies[1].1.clone()),
    ])?;
    ensure!(storage.delete(&key("tmp"))? && !storage.delete(&key("tmp"))?);
    ensure!(storage.delete_many(&[key("tmp2"), key("tmp3"), key("absent")])? == 2);
    Ok(())
}

fn read_copies(storage: &Storage, path: &str, receipt: &Value) -> Result<()> {
    let prefix = format!("raw/{path}/");
    let options = ListOptions {
        prefix: Some(prefix.clone()),
        ..Default::default()
    };
    let keys: Vec<_> = ["a", "b", "c", "d", "e"]
        .map(|suffix| format!("{prefix}{suffix}"))
        .into();
    let cursor: KvCursor = storage.list_cursor(&options)?;
    for rows in [
        cursor.collect::<Result<Vec<_>>>()?,
        storage.list(&options)?,
        storage.get_many(&keys)?,
    ] {
        ensure!(rows.len() == keys.len());
        for ((key, value), expected) in rows.into_iter().zip(&keys) {
            ensure!(key == *expected);
            ensure!(matches!(&value, StoredValue::Json(_)) == (key == keys[0]));
            ensure!(
                cellule::sdk::StoredClone::try_from(value)?
                    .value
                    .to_json()?
                    == *receipt
            );
        }
    }
    let clones = storage.list_clone(&options)?;
    ensure!(clones.len() == keys.len());
    for ((key, clone), expected) in clones.into_iter().zip(&keys) {
        ensure!(key == *expected && clone.value.to_json()? == *receipt);
    }
    Ok(())
}

pub fn state(storage: &Storage) -> Result<Value> {
    if storage.get_json(ACTIVE)?.is_none() {
        return Ok(Value::Null);
    }
    ensure!(storage.sql_database_size()? > 0);
    let checkpoints = storage
        .sql_cursor("SELECT path FROM checkpoints ORDER BY path", &[])?
        .to_raw_array()?;
    ensure!(checkpoints == ["axum", "native", "sdk"].map(|s| vec![SqlValue::Text(s.into())]));
    let mut rows = storage.sql_cursor(READ, &[])?;
    ensure!(rows.column_names() == ["path", "receipt"] && rows.buffered_bytes() > 0);
    let mut copies = json!({});
    let mut seen = 0;
    while let Some(row) = rows.next_raw()? {
        let [SqlValue::Text(path), SqlValue::Text(encoded)] = row.as_slice() else {
            anyhow::bail!("malformed raw SQL receipt")
        };
        let receipt = serde_json::from_str(encoded)?;
        read_copies(storage, path, &receipt)?;
        copies[path] = receipt;
        seen += 1;
    }
    ensure!(rows.rows_read() == seen && rows.rows_written() == 0);
    rows.close()?;
    let all = storage.list(&ListOptions {
        prefix: Some("raw/".into()),
        ..Default::default()
    })?;
    ensure!(all.len() == 5 * usize::try_from(seen)?);
    Ok(copies)
}

/// Hold live, nonempty cursors until the public count bound is reached.
/// Closing a cursor must make exactly that slot available again.
pub fn check_limits(storage: &Storage) -> Result<()> {
    let query = "SELECT path FROM checkpoints UNION ALL SELECT 'extra'";
    let mut held = Vec::new();
    for _ in 0..SqlLimits::default().max_open_cursors {
        held.push(storage.sql_cursor(query, &[])?);
    }
    let error = storage
        .sql_cursor(query, &[])
        .err()
        .context("unbounded SQL cursors")?;
    ensure!(error.downcast_ref::<SqlCursorRefusal>() == Some(&SqlCursorRefusal::CountLimit));
    held.pop().context("no cursor to close")?.close()?;
    let rows = storage.sql_cursor(query, &[])?.to_array()?;
    ensure!(rows.len() == 4 && rows[3]["path"] == SqlValue::Text("extra".into()));
    Ok(())
}
