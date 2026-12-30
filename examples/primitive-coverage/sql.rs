// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The scripted SQL binding operations. The `sdk` cell handler, the native
//! fetch handler and the Axum handler all call [`execute`], so every public
//! path exercises the same `cellule::sdk::sql` symbols.
//!
//! Results keep only values the caller can predict: row contents, change
//! counts, bookmarks and typed error families. Timing and placement metadata
//! never appear in a result.
use cellule::raft::hosting::RuntimeError;
use cellule::sdk::{
    consensus::{CellCommandError, CellDispatchError, CommandFailure},
    sql::{self, BindValue, Database, ExecResult, ReadMeta, ReadResultSet, ResultSet},
    CellBindingCallError, CellBindingEnrollmentError, Context, SqlResult,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;

/// One operation request. `path` names the public path, so each path owns its
/// own tables and migration ledger in the shared database.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub path: String,
    pub database: String,
    pub operation: String,
    /// The application operation key a stateless write records with its effect.
    #[serde(default)]
    pub key: Option<String>,
    #[serde(default)]
    pub input: Value,
}

type Result<T> = std::result::Result<T, sql::Error>;

fn invalid(message: impl Into<String>) -> sql::Error {
    sql::Error::new("SQL_TYPE_ERROR", message)
}

/// A mutation's result. `changes` belongs to the statement that just ran.
fn written(results: &ResultSet) -> Value {
    json!({"success": results.success, "changes": results.meta.changes, "results": results.results})
}

/// A query's rows. SQLite's change count is connection-wide, so a read
/// reports none.
fn rows(results: &ResultSet) -> Value {
    json!({"success": results.success, "results": results.results})
}

fn read_rows(results: &ReadResultSet) -> Value {
    json!({"success": results.success, "results": results.results})
}

fn changed(results: &[ResultSet], expected: usize) -> Result<()> {
    if results.len() == expected && results.iter().all(|result| result.meta.changes == 1) {
        Ok(())
    } else {
        Err(sql::Error::new("SQL_ERROR", "unexpected batch changes"))
    }
}

impl Request {
    fn tables(&self) -> Result<(String, String, String)> {
        if !matches!(self.path.as_str(), "sdk" | "native" | "axum") {
            return Err(invalid("unknown public path"));
        }
        Ok((
            format!("items_{}", self.path),
            format!("ops_{}", self.path),
            format!("__sys_sql_migrations_{}", self.path),
        ))
    }

    fn binding(&self) -> Result<&'static str> {
        match self.database.as_str() {
            "d0" => Ok("DB0"),
            "d1" => Ok("DB1"),
            _ => Err(invalid("unknown database")),
        }
    }

    fn integer(&self, name: &str) -> Result<i64> {
        self.input[name]
            .as_i64()
            .ok_or_else(|| invalid(format!("integer {name} required")))
    }

    fn text(&self, name: &str) -> Result<String> {
        self.input[name]
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| invalid(format!("text {name} required")))
    }
}

/// Run one scripted operation through the public SQL binding.
pub async fn execute(context: &Context, request: &Request) -> Result<Value> {
    let (items, ops, ledger) = request.tables()?;
    let database: Database = context
        .sql(request.binding()?)
        .map_err(sql::Error::from_error)?;
    match request.operation.as_str() {
        "migrate" => {
            let schema = format!(
                "CREATE TABLE {items}(id INTEGER PRIMARY KEY, v TEXT NOT NULL, \
                 n INTEGER NOT NULL DEFAULT 0, b BLOB); \
                 CREATE TABLE {ops}(key TEXT PRIMARY KEY, result TEXT NOT NULL);"
            );
            let result: ExecResult = database.migrate(context, "init", &schema, &ledger).await?;
            Ok(json!({"count": result.count}))
        }
        "migrations" => Ok(json!(database.migrations(context, &ledger).await?)),
        "prepare-held-child" => {
            database
                .exec(
                    context,
                    "CREATE TABLE held_child(id INTEGER PRIMARY KEY, commits INTEGER NOT NULL); \
                     INSERT INTO held_child VALUES(1, 0);",
                )
                .await?;
            Ok(Value::Null)
        }
        "held-child-state" => database
            .prepare_read_only("SELECT commits FROM held_child WHERE id = 1")
            .first(context, Some("commits"))
            .await?
            .ok_or_else(|| invalid("held child counter missing")),
        "hold-child" => {
            if request.path != "sdk" {
                return Err(invalid("holding a child requires the probe cell"));
            }
            let storage = context.storage().map_err(sql::Error::from_error)?;
            storage
                .put_json("held-child-parent", &json!(request.key))
                .map_err(sql::Error::from_error)?;
            // The dependent binding's first source checkpoint admits the
            // intent and the private parent write before it sends the child.
            let committed = database
                .prepare("UPDATE held_child SET commits = commits + 1 WHERE id = 1")
                .run(context)
                .await?;
            if committed.meta.changes != 1 {
                return Err(invalid("held child failed to commit once"));
            }
            // The fixture kills the parent leader after an independent read
            // sees the dependent commit. This handler never returns a result.
            std::future::pending().await
        }
        "write" => {
            // The key and the effect commit in one batch, so a retry with the
            // same key returns the recorded result and never repeats the effect.
            let key = request
                .key
                .clone()
                .ok_or_else(|| invalid("operation key required"))?;
            let (id, value) = (request.integer("id")?, request.text("v")?);
            let result = json!({"id": id, "v": value});
            let receipt = format!("SELECT result FROM {ops} WHERE key = ?1");
            if let Some(recorded) = database
                .prepare_read_only(&receipt)
                .bind([BindValue::from(key.as_str())])
                .first(context, Some("result"))
                .await?
            {
                return check_receipt(&recorded, &result);
            }
            // A concurrent retry can see the key absent in its pinned read.
            // Recheck in the write transaction before applying the effect.
            let applied = database
                .batch(
                    context,
                    &[
                        database
                            .prepare(format!(
                                "INSERT INTO {items}(id, v) SELECT ?1, ?2
                                 WHERE NOT EXISTS (SELECT 1 FROM {ops} WHERE key = ?3)"
                            ))
                            .bind_json([json!(id), json!(value), json!(key)])?,
                        database
                            .prepare(format!(
                                "INSERT INTO {ops}(key, result) VALUES(?1, ?2)
                                 ON CONFLICT(key) DO NOTHING"
                            ))
                            .bind([
                                BindValue::from(key.as_str()),
                                BindValue::from(result.to_string()),
                            ]),
                        database.prepare(receipt).bind([BindValue::from(key)]),
                    ],
                )
                .await?;
            let recorded = applied
                .get(2)
                .and_then(|result| result.results.first())
                .and_then(|row| row.get("result"))
                .ok_or_else(|| invalid("committed batch returned no operation receipt"))?;
            check_receipt(recorded, &result)
        }
        "run" => {
            let result = database
                .prepare(format!("UPDATE {items} SET n = n + ?1 WHERE id = ?2"))
                .bind([
                    BindValue::from(1i64),
                    BindValue::from(request.integer("id")?),
                ])
                .run(context)
                .await?;
            Ok(written(&result))
        }
        "exec" => {
            let result: ExecResult = database
                .exec(
                    context,
                    format!(
                        "INSERT INTO {items}(id, v) VALUES(10, 'ten'); \
                         INSERT INTO {items}(id, v) VALUES(11, 'eleven');"
                    ),
                )
                .await?;
            Ok(json!({"count": result.count}))
        }
        "batch_refused" => {
            // The second statement conflicts, so the whole batch refuses.
            database
                .batch(
                    context,
                    &[
                        database
                            .prepare(format!("INSERT INTO {items}(id, v) VALUES(20, 'twenty')")),
                        database.prepare(format!(
                            "INSERT INTO {items}(id, v) VALUES(10, 'duplicate')"
                        )),
                    ],
                )
                .await
                .map(|results| json!(results.len()))
        }
        "session" => {
            let session = database.with_session(Some("first-primary"))?;
            let before = session.get_bookmark();
            let updated = session
                .batch(
                    context,
                    &[session.prepare(format!("UPDATE {items} SET n = n + 1 WHERE id = 10"))],
                )
                .await?;
            changed(&updated, 1)?;
            let rows = session
                .prepare(format!("SELECT id, v, n FROM {items} ORDER BY id"))
                .all(context)
                .await?;
            Ok(json!({"before": before, "rows": rows.results, "bookmark": session.get_bookmark()}))
        }
        "session_resume" => {
            let bookmark = request.text("bookmark")?;
            let session = database.with_session(Some(&bookmark))?;
            let before = session.get_bookmark();
            let rows = session
                .prepare(format!("SELECT id, v, n FROM {items} ORDER BY id"))
                .all(context)
                .await?;
            Ok(json!({"before": before, "rows": rows.results, "bookmark": session.get_bookmark()}))
        }
        "session_rollback" => {
            let session = database.with_session(Some("first-unconstrained"))?;
            let failure = session
                .batch(
                    context,
                    &[
                        session.prepare(format!("UPDATE {items} SET n = n + 1 WHERE id = 10")),
                        session.prepare(format!(
                            "INSERT INTO {items}(id, v) VALUES(10, 'duplicate')"
                        )),
                    ],
                )
                .await
                .err()
                .ok_or_else(|| invalid("session batch accepted a duplicate key"))?;
            if unresolved(&failure) {
                return Err(failure);
            }
            Ok(json!({
                "family": failure.family,
                "duplicate": failure.cause().contains("UNIQUE constraint failed"),
                "bookmark": session.get_bookmark(),
            }))
        }
        "foreign_batch" => {
            let foreign_binding = if request.database == "d0" {
                "DB1"
            } else {
                "DB0"
            };
            let foreign = context
                .sql(foreign_binding)
                .map_err(sql::Error::from_error)?;
            let statements = [
                database.prepare(format!("UPDATE {items} SET n = n + 1 WHERE id = 10")),
                foreign.prepare(format!("UPDATE {items} SET n = n + 1 WHERE id = 11")),
            ];
            let direct = database
                .batch(context, &statements)
                .await
                .err()
                .ok_or_else(|| invalid("database accepted a foreign statement"))?;
            if unresolved(&direct) {
                return Err(direct);
            }
            let session = database.with_session(Some("first-primary"))?;
            let bound = session
                .batch(context, &statements)
                .await
                .err()
                .ok_or_else(|| invalid("session accepted a foreign statement"))?;
            if unresolved(&bound) {
                return Err(bound);
            }
            Ok(json!({
                "database": direct.family,
                "session": bound.family,
                "bookmark": session.get_bookmark(),
            }))
        }
        "database_isolation" => database
            .prepare_read_only(
                "SELECT count(*) AS n FROM sqlite_master WHERE type = 'table' AND name IN (?1, ?2)",
            )
            .bind([BindValue::from(items), BindValue::from(ops)])
            .first(context, Some("n"))
            .await
            .map(|count| json!({"matching_tables": count})),
        "reads" => {
            let statement = database.prepare(format!("SELECT id, v, n FROM {items} ORDER BY id"));
            let all = statement.all(context).await?;
            let first = statement.first(context, Some("v")).await?;
            let raw = statement.raw(context, true).await?;
            Ok(json!({"all": rows(&all), "first": first, "raw": raw}))
        }
        "read_only" => {
            let statement = database.prepare_read_only(format!(
                "SELECT id, v FROM {items} WHERE id >= ?1 ORDER BY id"
            ));
            let all = statement
                .bind([BindValue::from(10i64)])
                .all(context)
                .await?;
            // The image's timing and size vary; report which metadata it carries.
            let meta: &ReadMeta = &all.meta;
            let fields = serde_json::to_value(meta)
                .map_err(|error| invalid(error.to_string()))?
                .as_object()
                .map(|fields| {
                    fields
                        .keys()
                        .cloned()
                        .collect::<std::collections::BTreeSet<_>>()
                })
                .unwrap_or_default();
            let first = statement
                .bind_json([json!(11)])?
                .first(context, Some("v"))
                .await?;
            let raw = statement
                .bind([BindValue::from(10i64)])
                .raw(context, false)
                .await?;
            Ok(json!({"all": read_rows(&all), "meta_fields": fields, "first": first, "raw": raw}))
        }
        "dump" => database.dump().await.map(|bytes| json!(bytes.len())),
        "errors" => {
            let failure = database
                .prepare(format!("SELECT * FROM missing_{}", request.path))
                .all(context)
                .await
                .err()
                .ok_or_else(|| sql::Error::new("SQL_ERROR", "missing table was readable"))?;
            // Only the database's typed answer is the failure under test; a
            // failed dispatch is returned unresolved, never observed as data.
            if unresolved(&failure) {
                return Err(failure);
            }
            let constructed = sql::Error::new("SQL_TYPE_ERROR", "constructed");
            let parsed = sql::Error::from_message("SQL_EXEC_ERROR: parsed");
            let wrapped = sql::Error::from_error(anyhow::anyhow!("wrapped"));
            Ok(json!({
                "failure": [failure.family, failure.cause().contains("no such table")],
                "new": [constructed.family, constructed.cause()],
                "from_message": [parsed.family, parsed.cause()],
                "from_error": [wrapped.family, wrapped.cause()],
            }))
        }
        "bind_values" => {
            let inserted = database
                .prepare(format!(
                    "INSERT INTO {items}(id, v, n, b) VALUES(30, ?1, ?2, ?3)"
                ))
                .bind([
                    BindValue::from_json(json!("bound"))?,
                    BindValue::from_json(json!(42))?,
                    BindValue::typed_elements([1.0, 256.0, -1.0]),
                ])
                .run(context)
                .await?;
            let bound_null = database
                .prepare("SELECT ?1 IS NULL AS null_bound")
                .bind([BindValue::null()])
                .first(context, Some("null_bound"))
                .await?;
            let row = database
                .prepare(format!(
                    "SELECT id, v, n, hex(b) AS b FROM {items} WHERE id = 30"
                ))
                .raw(context, false)
                .await?;
            Ok(json!({
                "changes": inserted.meta.changes,
                "null_bound": bound_null,
                "into_json": BindValue::from_json(json!(7))?.into_json(),
                "row": row,
            }))
        }
        "limits" => {
            let sql: cellule::sdk::SqlLimits = cellule::sdk::limits::SqlLimits::default();
            let sqlite: cellule::sdk::SqliteLimits = cellule::sdk::limits::SqliteLimits::default();
            let raw = database
                .prepare("SELECT 1 AS one")
                .raw(context, true)
                .await?;
            let (columns, rows) = raw
                .split_first()
                .map(|(columns, rows)| (columns.clone(), rows.to_vec()))
                .ok_or_else(|| sql::Error::new("SQL_ERROR", "missing column names"))?;
            let names = columns
                .iter()
                .map(|name| {
                    name.as_str()
                        .map(str::to_owned)
                        .ok_or_else(|| invalid("column name"))
                })
                .collect::<Result<Vec<_>>>()?;
            let count = rows.len() as u64;
            let result: SqlResult = (names, rows, count);
            Ok(json!({
                "sql_max_rows": sql::SQL_MAX_ROWS,
                "sql_max_result_bytes": sql::SQL_MAX_RESULT_BYTES,
                "configured": {
                    "max_rows": sql.max_rows,
                    "max_result_bytes": sql.max_result_bytes,
                    "max_compound_selects": sqlite.max_compound_selects,
                    "max_bind_parameters": sqlite.max_bind_parameters,
                },
                "sql_result": [result.0, result.1, result.2],
            }))
        }
        // An independent observation: linearizable read-only queries of the
        // path's rows and keys, and its migration ledger.
        "state" => {
            let rows = database
                .prepare_read_only(format!("SELECT id, v, n, hex(b) FROM {items} ORDER BY id"))
                .raw(context, false)
                .await?;
            let keys = database
                .prepare_read_only(format!("SELECT key, result FROM {ops} ORDER BY key"))
                .raw(context, false)
                .await?;
            let migrations = database.migrations(context, &ledger).await?;
            Ok(json!({"items": rows, "ops": keys, "migrations": migrations}))
        }
        _ => Err(invalid("unknown operation")),
    }
}

fn check_receipt(recorded: &Value, expected: &Value) -> Result<Value> {
    let recorded = recorded
        .as_str()
        .ok_or_else(|| invalid("invalid operation receipt"))?;
    let recorded =
        serde_json::from_str::<Value>(recorded).map_err(|error| invalid(error.to_string()))?;
    if recorded != *expected {
        return Err(invalid(
            "operation key was already used with different input",
        ));
    }
    Ok(recorded)
}

/// Every operation the probe class registers for the `sdk` path.
pub const OPERATIONS: [&str; 19] = [
    "migrate",
    "migrations",
    "write",
    "run",
    "exec",
    "batch_refused",
    "session",
    "session_resume",
    "session_rollback",
    "foreign_batch",
    "database_isolation",
    "reads",
    "read_only",
    "dump",
    "errors",
    "bind_values",
    "limits",
    "state",
    "hold-child",
];

/// How a failed operation ended.
pub enum Failure {
    /// The database or the binding refused with a typed SQL error.
    Refused(Value),
    /// Dispatch failed, so whether a mutation committed is unknown. The
    /// caller must reconcile with the original identity, never as a refusal.
    Unresolved(String),
}

/// Only an answer from the database is a typed refusal. Consensus and
/// dispatch failures in the error's source chain leave the outcome unknown.
pub fn classify(error: sql::Error) -> Failure {
    if unresolved(&error) {
        return Failure::Unresolved(format!("{error}"));
    }
    Failure::Refused(
        json!({"family": error.family, "message": error.message, "cause": error.cause()}),
    )
}

/// Whether a consensus or dispatch failure in the error's source chain left
/// the call unresolved. A failed binding call can wrap a command error, while
/// a pinned read can return a shared dispatch error directly. The shared
/// error's source does not expose the wrapped error as a separate chain item.
fn unresolved(error: &sql::Error) -> bool {
    let mut source = std::error::Error::source(error);
    while let Some(cause) = source {
        if cause.is::<CellBindingCallError>()
            || cause.is::<CellBindingEnrollmentError>()
            || cause.is::<RuntimeError>()
            || cause.is::<CommandFailure>()
            || cause.is::<CellDispatchError>()
            || cause.is::<Arc<CellDispatchError>>()
            || cause.is::<CellCommandError>()
            || cause.is::<Arc<CellCommandError>>()
        {
            return true;
        }
        source = cause.source();
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use cellule::raft::verification::cell_groups::{dispatch_error, DispatchFault};
    use cellule::sdk::consensus::{ClientId, CommandId};

    /// A binding call that lost its leader after submitting the command, so
    /// the command may have committed, in the shape the host returns it.
    fn lost_reply() -> anyhow::Result<sql::Error> {
        let command = CommandId::new(ClientId::new([1; 16])?, 1)?;
        let committed = CellCommandError {
            command,
            ambiguous: true,
            cause: Box::new(dispatch_error(DispatchFault::Runtime(
                RuntimeError::NotLeader,
            ))),
        };
        let call = CellBindingCallError {
            command,
            target: None,
            ambiguous: true,
            cause: anyhow::Error::new(Arc::new(committed)),
        };
        Ok(sql::Error::from_error(call.into()))
    }

    #[test]
    fn only_host_failures_leave_a_call_unresolved() -> anyhow::Result<()> {
        let answer = anyhow::anyhow!("SQL_ERROR: no such table: missing");
        for (error, expected) in [
            (lost_reply()?, true),
            (sql::Error::from_error(answer), false),
        ] {
            anyhow::ensure!(unresolved(&error) == expected, "{error}");
        }
        Ok(())
    }

    #[test]
    fn pinned_read_deadline_is_not_a_sql_refusal() {
        let deadline = dispatch_error(DispatchFault::Runtime(RuntimeError::DeadlineExceeded));
        let failure = sql::Error::from_error(anyhow::Error::new(Arc::new(deadline)));
        assert!(matches!(classify(failure), Failure::Unresolved(_)));
    }

    #[test]
    fn receipt_replay_requires_the_original_write_input() -> anyhow::Result<()> {
        let original = json!({"id": 1, "v": "one"});
        let recorded = Value::String(original.to_string());
        assert_eq!(check_receipt(&recorded, &original)?, original);
        let failure = check_receipt(&recorded, &json!({"id": 2, "v": "two"})).unwrap_err();
        assert_eq!(failure.family, "SQL_TYPE_ERROR");
        assert!(failure.cause().contains("different input"));
        Ok(())
    }
}
