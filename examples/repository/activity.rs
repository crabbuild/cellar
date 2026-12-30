// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use crate::support;
use anyhow::{Context as _, Result};
use cellule::sdk::{Context, Output, Storage};
use serde::Serialize;
use serde_json::{json, Value};

const RETAINED_EVENTS: i64 = 128;
const PAGE_SIZE: usize = 50;

#[derive(Serialize)]
struct Event {
    sequence: i64,
    command_id: String,
    kind: String,
    result: Value,
}

pub(super) fn append(tx: &Storage, id: &str, kind: &str, result: &Value) -> Result<()> {
    let (_, rows, _) = tx.sql(
        "INSERT INTO activity_events (command_id, kind, result_json) VALUES (?, ?, ?) \
         RETURNING sequence",
        &[
            json!(id),
            json!(kind),
            json!(serde_json::to_string(result)?),
        ],
    )?;
    let sequence = rows
        .first()
        .and_then(|row| row.first())
        .and_then(Value::as_i64)
        .context("activity append did not return a sequence")?;
    if sequence > RETAINED_EVENTS {
        // Pruning keeps the newest row, so SQLite always allocates the next number.
        tx.sql(
            "DELETE FROM activity_events WHERE sequence <= ?",
            &[json!(sequence - RETAINED_EVENTS)],
        )?;
    }
    Ok(())
}

pub(super) fn read(
    context: &Context,
    storage: &Storage,
    after: Option<i64>,
    initialized: bool,
) -> Result<Output> {
    let mut rows = if initialized {
        storage
            .sql(
                "SELECT sequence, command_id, kind, result_json FROM activity_events \
             WHERE sequence > ? ORDER BY sequence LIMIT ?",
                &[json!(after.unwrap_or(0)), json!(PAGE_SIZE + 1)],
            )?
            .1
    } else {
        Vec::new()
    };
    let first_available = rows
        .first()
        .and_then(|row| row.first())
        .and_then(Value::as_i64);
    if let (Some(after), Some(first_available)) = (after, first_available) {
        // Append and retention preserve a contiguous suffix. A gap now means
        // the caller missed records. This test uses the same read as the page.
        if after < first_available - 1 {
            return support::json_status(
                context,
                410,
                json!({
                    "error": "cursor_expired", "first_available": first_available,
                }),
            );
        }
    }
    let has_more = rows.len() > PAGE_SIZE;
    rows.truncate(PAGE_SIZE);
    let events: Vec<Event> = rows
        .into_iter()
        .map(|row| {
            let (sequence, command_id, kind, result): (i64, String, String, String) =
                serde_json::from_value(Value::Array(row))?;
            Ok(Event {
                sequence,
                command_id,
                kind,
                result: serde_json::from_str(&result)?,
            })
        })
        .collect::<Result<_>>()?;
    let next_after = events.last().map(|event| event.sequence).or(after);
    support::json(
        context,
        json!({"events": events, "next_after": next_after, "has_more": has_more}),
    )
}
