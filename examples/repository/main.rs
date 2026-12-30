// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One named cell and one SQLite database per repository.

use crate::support;
use anyhow::{Context as _, Result};
use cellule::sdk::{Cell, Context, HandlerFuture, Invocation, Output, Storage};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::sync::Arc;

#[path = "activity.rs"]
mod activity;

const SCHEMA_VERSION: &str = "schema-version";
const CURRENT_SCHEMA_VERSION: u64 = 2;
const PAGE_SIZE: usize = 50;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    id: String,
    command: Command,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum Command {
    CreateIssue {
        title: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        project: Option<i64>,
    },
    OpenPullRequest {
        title: String,
        head: String,
        base: String,
    },
    CreateProject {
        title: String,
    },
    SetProjectCard {
        project: i64,
        item: i64,
        column: Column,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Column {
    Todo,
    Doing,
    Done,
}

#[derive(Deserialize, Serialize)]
struct Receipt {
    digest: String,
    result: Value,
}

fn validate_text(text: &str) -> Result<()> {
    if text.trim().is_empty() || text.len() > 256 {
        return Err(support::reject(400, "text must contain 1..256 UTF-8 bytes"));
    }
    Ok(())
}

fn positive_number(value: &str) -> Result<i64> {
    value
        .parse::<i64>()
        .ok()
        .filter(|number| *number > 0)
        .ok_or_else(|| support::reject(400, "expected a positive number"))
}

fn created_number(storage: &Storage, sql: &str, bindings: &[Value]) -> Result<i64> {
    let (_, rows, _) = storage.sql(sql, bindings)?;
    rows.first()
        .and_then(|row| row.first())
        .and_then(Value::as_i64)
        .context("insert did not return a number")
}

fn schema_version(storage: &Storage) -> Result<u64> {
    let version = storage.get_json(SCHEMA_VERSION)?;
    let version = match version {
        None => 0,
        Some(value) => value
            .as_u64()
            .context("invalid repository schema version")?,
    };
    anyhow::ensure!(
        version <= CURRENT_SCHEMA_VERSION,
        "unsupported repository schema version"
    );
    Ok(version)
}

fn set_project_card(tx: &Storage, project: i64, item: i64, column: Column) -> Result<Value> {
    let column = serde_json::to_value(column)?;
    let (_, rows, _) = tx.sql(
        "INSERT INTO project_cards (project_number, item_number, column_name) \
         SELECT p.number, i.number, ? FROM projects p CROSS JOIN work_items i \
         WHERE p.number = ? AND i.number = ? \
         ON CONFLICT (project_number, item_number) DO UPDATE \
         SET column_name = excluded.column_name RETURNING item_number",
        &[column.clone(), json!(project), json!(item)],
    )?;
    if rows.is_empty() {
        return Err(support::reject(
            404,
            "project or work item does not exist in this repository",
        ));
    }
    Ok(json!({ "project": project, "item": item, "column": column }))
}

impl Command {
    fn kind(&self) -> &'static str {
        match self {
            Self::CreateIssue { .. } => "issue_created",
            Self::OpenPullRequest { .. } => "pull_request_opened",
            Self::CreateProject { .. } => "project_created",
            Self::SetProjectCard { .. } => "project_card_set",
        }
    }

    fn apply(self, tx: &Storage) -> Result<Value> {
        match self {
            Self::CreateIssue { title, project } => {
                validate_text(&title)?;
                let number = created_number(
                    tx,
                    "INSERT INTO work_items (kind, title) VALUES ('issue', ?) RETURNING number",
                    &[json!(title)],
                )?;
                if let Some(project) = project {
                    set_project_card(tx, project, number, Column::Todo)?;
                }
                Ok(json!({ "number": number }))
            }
            Self::OpenPullRequest { title, head, base } => {
                for text in [&title, &head, &base] {
                    validate_text(text)?;
                }
                let number = created_number(
                    tx,
                    "INSERT INTO work_items (kind, title, head, base) \
                     VALUES ('pull_request', ?, ?, ?) RETURNING number",
                    &[json!(title), json!(head), json!(base)],
                )?;
                Ok(json!({ "number": number }))
            }
            Self::CreateProject { title } => {
                validate_text(&title)?;
                let number = created_number(
                    tx,
                    "INSERT INTO projects (title) VALUES (?) RETURNING number",
                    &[json!(title)],
                )?;
                Ok(json!({ "number": number }))
            }
            Self::SetProjectCard {
                project,
                item,
                column,
            } => set_project_card(tx, project, item, column),
        }
    }
}

async fn execute(
    context: &Context,
    storage: &Storage,
    request: cellule::sdk::Request,
) -> Result<Output> {
    let Request { id, command } = serde_json::from_value(support::payload(context, request).await?)
        .map_err(|_| support::reject(400, "expected an id and a valid command"))?;
    support::name(&id)?;
    let key = format!("command:{id}");
    let digest = hex::encode(Sha256::digest(serde_json::to_vec(&command)?));
    let kind = command.kind();
    let result = storage.tx(|tx| {
        if let Some(receipt) = tx.get_json(&key)? {
            let receipt: Receipt = serde_json::from_value(receipt)?;
            if receipt.digest != digest {
                return Err(support::reject(
                    409,
                    "command id already belongs to a different command",
                ));
            }
            return Ok(receipt.result);
        }
        let version = schema_version(tx)?;
        if version == 0 {
            tx.storage().sql(include_str!("schema.sql"), &[])?;
        }
        if version < CURRENT_SCHEMA_VERSION {
            tx.storage().sql(include_str!("activity.sql"), &[])?;
            tx.put_json(SCHEMA_VERSION, &json!(CURRENT_SCHEMA_VERSION))?;
        }
        let result = command.apply(tx)?;
        activity::append(tx, &id, kind, &result)?;
        tx.put_json(
            &key,
            &serde_json::to_value(Receipt {
                digest,
                result: result.clone(),
            })?,
        )?;
        Ok(result)
    })?;
    storage.sync().await?;
    support::json(context, result)
}

fn page(storage: &Storage, query: &str, bindings: &[Value]) -> Result<Value> {
    let (columns, mut rows, _) = storage.sql(query, bindings)?;
    let next_after = if rows.len() > PAGE_SIZE {
        rows.truncate(PAGE_SIZE);
        rows.last()
            .and_then(|row| row.first())
            .and_then(Value::as_i64)
    } else {
        None
    };
    let items: Vec<Map<String, Value>> = rows
        .into_iter()
        .map(|row| columns.iter().cloned().zip(row).collect())
        .collect();
    Ok(json!({ "items": items, "next_after": next_after }))
}

pub struct Repository;

impl Cell for Repository {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            let url = url::Url::parse(&request.url)?;
            let route: Vec<_> = url.path().split('/').skip(3).collect();
            let storage = context.storage()?;
            if route == ["commands"] {
                support::method(&request, &["POST"])?;
                return execute(&context, &storage, request).await;
            }
            support::method(&request, &["GET"])?;
            let after = url
                .query_pairs()
                .find(|(key, _)| key == "after")
                .map(|(_, value)| positive_number(&value))
                .transpose()?;
            let version = schema_version(&storage)?;
            if route == ["activity"] {
                return activity::read(
                    &context,
                    &storage,
                    after,
                    version >= CURRENT_SCHEMA_VERSION,
                );
            }
            let after = after.unwrap_or(0);
            let initialized = version > 0;
            let result = match route.as_slice() {
                ["items"] if initialized => page(
                    &storage,
                    "SELECT number, kind, title, head, base FROM work_items \
                     WHERE number > ? ORDER BY number LIMIT ?",
                    &[json!(after), json!(PAGE_SIZE + 1)],
                )?,
                ["projects"] if initialized => page(
                    &storage,
                    "SELECT number, title FROM projects WHERE number > ? ORDER BY number LIMIT ?",
                    &[json!(after), json!(PAGE_SIZE + 1)],
                )?,
                ["items" | "projects"] => json!({ "items": [], "next_after": null }),
                ["projects", project, "cards"] => {
                    let project = positive_number(project)?;
                    if !initialized
                        || storage
                            .sql("SELECT 1 FROM projects WHERE number = ?", &[json!(project)])?
                            .1
                            .is_empty()
                    {
                        return Err(support::reject(
                            404,
                            "project does not exist in this repository",
                        ));
                    }
                    page(
                        &storage,
                        "SELECT i.number, i.kind, i.title, c.column_name AS 'column' \
                         FROM project_cards c JOIN work_items i ON i.number = c.item_number \
                         WHERE c.project_number = ? AND c.item_number > ? \
                         ORDER BY c.item_number LIMIT ?",
                        &[json!(project), json!(after), json!(PAGE_SIZE + 1)],
                    )?
                }
                _ => return Err(support::reject(404, "unknown repository route")),
            };
            support::json(&context, result)
        })
    }
}
