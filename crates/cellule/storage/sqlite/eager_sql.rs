// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Eager application queries and shared SQL requests use the activation's
//! byte-bounded user statement cache together with lazy cursors. Never look up
//! user SQL in the framework cache.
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

/// Why a query has no program to run.
pub(super) enum Refusal {
    /// The text holds a NUL byte.
    Text(std::ffi::NulError),
    /// SQLite's result code. The connection still holds its message.
    Sqlite(i32),
    /// Only whitespace and comments.
    Empty,
    /// More than one statement.
    Batch,
}

/// One compiled statement for one synchronous call. It never escapes the
/// connection borrow. Dropping it discards the program, including a VM whose
/// bindings were only partly set; `recycle` returns a completed one.
pub(super) struct Checkout<'a> {
    scope: &'a str,
    key: Option<Arc<str>>,
    statement: *mut ffi::sqlite3_stmt,
}

impl<'a> Checkout<'a> {
    /// Take this cell's cached program for `query`, or compile one.
    ///
    /// # Safety
    /// `db` is the live connection of `scope` and outlives the checkout.
    pub(super) unsafe fn take(
        scope: &'a str,
        db: *mut ffi::sqlite3,
        query: &str,
    ) -> Result<Self, Refusal> {
        let cacheable = eligible(scope, query);
        let lookup = if cacheable {
            take_cached_sql_statement(scope, query)
        } else {
            SqlStatementCacheLookup::Busy
        };
        if let SqlStatementCacheLookup::Hit {
            statement, query, ..
        } = lookup
        {
            return Ok(Self {
                scope,
                key: Some(query),
                statement,
            });
        }
        let sql = CString::new(query).map_err(Refusal::Text)?;
        let mut statement = std::ptr::null_mut();
        let mut tail = std::ptr::null();
        let rc = ffi::sqlite3_prepare_v2(db, sql.as_ptr(), -1, &mut statement, &mut tail);
        let mut checkout = Self {
            scope,
            key: None,
            statement,
        };
        if rc != ffi::SQLITE_OK {
            return Err(Refusal::Sqlite(rc));
        }
        if statement.is_null() {
            return Err(Refusal::Empty);
        }
        // A cacheable text has no semicolon, so it cannot hold a second one.
        if !cacheable && sql_tail_has_statement(db, tail) {
            return Err(Refusal::Batch);
        }
        // A live cursor can be stepping this exact query. Give this call a
        // one-off VM without replacing the cursor's slot.
        if matches!(lookup, SqlStatementCacheLookup::Miss) {
            checkout.key = register_cached_sql_statement(scope, query, statement);
        }
        Ok(checkout)
    }

    pub(super) fn statement(&self) -> *mut ffi::sqlite3_stmt {
        self.statement
    }

    /// Return a program that ran to completion to the cache.
    pub(super) fn recycle(mut self) {
        if let Some(key) = self.key.take() {
            let statement = std::mem::replace(&mut self.statement, std::ptr::null_mut());
            recycle_sql_statement(self.scope, &key, statement);
        }
    }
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
        let checkout = Checkout::take(scope, db, query).map_err(|refusal| match refusal {
            Refusal::Text(error) => error.to_string(),
            Refusal::Sqlite(rc) => error(rc),
            Refusal::Empty => "SQL code did not contain a statement".into(),
            Refusal::Batch => unreachable!("an eligible query is one statement"),
        })?;
        let statement = checkout.statement();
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
        checkout.recycle();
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
        SqlValue::Blob(bytes) => serde_json::json!({ "__cellule_bytes": bytes }),
    }
}
