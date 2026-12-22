// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Eager application queries share the activation's byte-bounded user statement
//! cache with lazy cursors. Never look up user SQL in the framework cache.
use super::*;
use rusqlite::ffi;
use serde_json::Value;

pub(super) fn eligible(scope: &str, query: &str) -> bool {
    // Raft borrows different connections across turns. Leave batches, pragmas
    // (some act at prepare time), DDL and restricted reads on the fresh path.
    if matches!(scope, RAFT_STORAGE_SCOPE | RAFT_FACET_STORAGE_SCOPE)
        || READ_ONLY_SQL.with(std::cell::Cell::get)
        || query.len() > SQL_STATEMENT_CACHE_MAX_SIZE
        || query.contains([';', '\0'])
    {
        return false;
    }
    let Some(keyword) = query.split_ascii_whitespace().next() else {
        return false;
    };
    ["SELECT", "INSERT", "UPDATE", "DELETE", "REPLACE"]
        .iter()
        .any(|verb| keyword.eq_ignore_ascii_case(verb))
}

// A synchronous checkout never escapes the connection borrow. On any error
// discard the program, including a VM whose bindings were only partly set.
struct Checkout<'a> {
    scope: &'a str,
    key: Option<Arc<str>>,
    statement: *mut ffi::sqlite3_stmt,
}

impl Drop for Checkout<'_> {
    fn drop(&mut self) {
        discard_in_use_sql_statement(self.scope, self.key.as_deref(), self.statement);
    }
}

pub(super) fn execute(
    scope: &str,
    connection: &Connection,
    query: &str,
    binds: &[Value],
) -> Result<SqlExec, String> {
    let before = total_changes(connection);
    let started = !connection.is_autocommit();
    // SAFETY: with(scope) holds the resident connection for this entire
    // operation. A cache hit transfers exclusive ownership from this same
    // connection. On a miss SQLite copies the SQL and all binds are transient.
    unsafe {
        let db = connection.handle();
        let error = |rc| sql_sqlite_failure(scope, db, started, rc);
        let (statement, key) = match take_cached_sql_statement(scope, query) {
            SqlStatementCacheLookup::Hit {
                statement, query, ..
            } => (statement, Some(query)),
            lookup => {
                let sql = CString::new(query).map_err(|e| e.to_string())?;
                let mut statement = std::ptr::null_mut();
                let rc = ffi::sqlite3_prepare_v2(
                    db,
                    sql.as_ptr(),
                    -1,
                    &mut statement,
                    std::ptr::null_mut(),
                );
                if rc != ffi::SQLITE_OK {
                    return Err(error(rc));
                }
                if statement.is_null() {
                    return Err("SQL code did not contain a statement".into());
                }
                // A live cursor can be stepping this exact query. Give the
                // eager call a one-off VM without replacing the cursor's slot.
                let key = match lookup {
                    SqlStatementCacheLookup::Busy => None,
                    _ => register_cached_sql_statement(scope, query, statement),
                };
                (statement, key)
            }
        };
        let mut checkout = Checkout {
            scope,
            key,
            statement,
        };
        let expected = ffi::sqlite3_bind_parameter_count(statement) as usize;
        if expected != binds.len() {
            return Err(rusqlite::Error::InvalidParameterCount(
                binds.len().min(expected + 1),
                expected,
            )
            .to_string());
        }
        for (index, value) in binds.iter().enumerate() {
            bind_cursor_value(statement, index as i32 + 1, &json_to_sql(value)).map_err(error)?;
        }
        // Step before reading metadata. SQLite may have recompiled a cached
        // SELECT * after a schema change. Drain RETURNING through DONE before
        // observing changes or allowing the host to sample a write position.
        let mut step = ffi::sqlite3_step(statement);
        if !matches!(step, ffi::SQLITE_ROW | ffi::SQLITE_DONE) {
            return Err(error(step));
        }
        let columns = sql_cursor_columns(statement);
        let mut rows = Vec::new();
        while step == ffi::SQLITE_ROW {
            rows.push(map_sql_row(statement, json_value));
            step = ffi::sqlite3_step(statement);
        }
        if step != ffi::SQLITE_DONE {
            return Err(error(step));
        }
        if let Some(key) = checkout.key.take() {
            checkout.statement = std::ptr::null_mut();
            recycle_sql_statement(scope, &key, statement);
        }
        Ok((
            columns,
            rows,
            total_changes(connection).saturating_sub(before),
        ))
    }
}

fn json_value(value: SqlValue) -> Value {
    match value {
        SqlValue::Null => Value::Null,
        SqlValue::Integer(n) => n.into(),
        SqlValue::Real(n) => n.into(),
        SqlValue::Text(s) => Value::String(s),
        SqlValue::Blob(bytes) => serde_json::json!({ "__cellar_bytes": bytes }),
    }
}
