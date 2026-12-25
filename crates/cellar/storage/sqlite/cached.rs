// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Framework statements that run on every write go through the connection's
//! statement cache, so a warm writer compiles each fixed text once. Use these
//! for reads and row changes only: a definition moves SQLite's schema cookie,
//! which output gating detects by counting compilations.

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
