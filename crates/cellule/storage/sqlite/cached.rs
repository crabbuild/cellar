// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Framework statements that run on every write go through the connection's
//! statement cache, so a warm writer compiles each fixed text once. Use these
//! for reads and row changes only: a definition moves SQLite's schema cookie,
//! which output gating detects by counting compilations.
//!
//! SQLite reads a bound `LIMIT` while it plans, so each new binding expires the
//! statement and compiles it again. Write `LIMIT +?N`, which hides the value.

use rusqlite::{Connection, Params, Row};

pub(crate) trait CachedSql {
    fn cached_row<T>(
        &self,
        sql: &str,
        params: impl Params,
        read: impl FnOnce(&Row<'_>) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<T>;

    fn cached_execute(&self, sql: &str, params: impl Params) -> rusqlite::Result<usize>;
}

impl CachedSql for Connection {
    fn cached_row<T>(
        &self,
        sql: &str,
        params: impl Params,
        read: impl FnOnce(&Row<'_>) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<T> {
        self.prepare_cached(sql)?.query_row(params, read)
    }

    fn cached_execute(&self, sql: &str, params: impl Params) -> rusqlite::Result<usize> {
        self.prepare_cached(sql)?.execute(params)
    }
}

/// Counts the authorizer calls SQLite makes while it compiles, including the
/// recompilations it does on its own for an expired statement.
#[cfg(test)]
pub(crate) fn watch_compilations(
    connection: &Connection,
) -> std::sync::Arc<std::sync::atomic::AtomicUsize> {
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = calls.clone();
    connection
        .authorizer(Some(move |_: rusqlite::hooks::AuthContext<'_>| {
            counted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            rusqlite::hooks::Authorization::Allow
        }))
        .unwrap();
    calls
}
