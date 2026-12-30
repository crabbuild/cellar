// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! PostgreSQL statements for a named PGlite database. All operations route
//! to its current owner. Only an explicitly read-only request skips the
//! write transaction and its physical replication barrier.

use super::{error, Context, Database, Engine, Error, Result};
#[cfg(unix)]
pub use cellar_pglite::{limits::StorageLimits, standby::StandbyOptions};
pub use cellar_pglite::{Column, DataType, ResultSet, Value};
use cellar_pglite::{Query, Statement};
use serde_json::json;

pub(crate) const METHOD: &str = "__sqlPostgres";

#[derive(Clone, Debug)]
pub struct Postgres(Database);

#[derive(Clone, Debug)]
pub struct PreparedStatement {
    target: Postgres,
    statement: Statement,
    read_only: bool,
}

impl Database {
    /// Resolve a PostgreSQL binding without implicitly switching dialects.
    pub fn postgres(&self) -> Result<Postgres> {
        if self.engine != Engine::Pglite {
            return Err(Error::new(
                "SQL_ERROR",
                "PostgreSQL statements require a pglite binding",
            ));
        }
        Ok(Postgres(self.clone()))
    }
}

impl Postgres {
    /// A single statement with positional parameters ($1, $2, ...).
    pub fn prepare(&self, sql: impl Into<String>) -> PreparedStatement {
        PreparedStatement {
            target: self.clone(),
            statement: Statement::new(sql),
            read_only: false,
        }
    }

    pub fn prepare_read_only(&self, sql: impl Into<String>) -> PreparedStatement {
        PreparedStatement {
            read_only: true,
            ..self.prepare(sql)
        }
    }

    /// Execute the statements in one transaction. Read-only and writable
    /// statements cannot be mixed. Use RETURNING for generated values.
    pub async fn batch(
        &self,
        context: &Context,
        statements: &[PreparedStatement],
    ) -> Result<Vec<ResultSet>> {
        let first = statements
            .first()
            .ok_or_else(|| Error::new("SQL_ERROR", "empty PostgreSQL batch"))?;
        if statements.len() > cellar_pglite::MAX_STATEMENTS
            || statements
                .iter()
                .any(|s| s.target.0.identity != self.0.identity || s.read_only != first.read_only)
        {
            return Err(Error::new(
                "SQL_ERROR",
                "invalid PostgreSQL batch size, identity or access mode",
            ));
        }
        let query = Query {
            read_only: first.read_only,
            statements: statements.iter().map(|s| s.statement.clone()).collect(),
        };
        let body = serde_json::to_string(&query).map_err(error)?;
        if body.len() > cellar_pglite::MAX_FRAME - 4096 {
            return Err(Error::new("SQL_ERROR", "PostgreSQL request too large"));
        }
        // Carry one bounded string. The structured clone codec must never
        // coerce a PostgreSQL integer, float or binary field through JS.
        let reply: String = self.0.dispatch(context, METHOD, json!([body])).await?;
        let results: Vec<ResultSet> = serde_json::from_str(&reply).map_err(error)?;
        if results.len() != statements.len() {
            return Err(Error::new("SQL_ERROR", "wrong PostgreSQL result count"));
        }
        Ok(results)
    }
}

impl PreparedStatement {
    pub fn bind(&self, params: impl IntoIterator<Item = Value>) -> Self {
        let mut next = self.clone();
        next.statement.params = params.into_iter().collect();
        next
    }

    pub async fn all(&self, context: &Context) -> Result<ResultSet> {
        self.target
            .batch(context, std::slice::from_ref(self))
            .await?
            .pop()
            .ok_or_else(|| Error::new("SQL_ERROR", "missing PostgreSQL result"))
    }

    /// None means no row. Null values preserve the column's type.
    pub async fn first(&self, context: &Context) -> Result<Option<Vec<Value>>> {
        let mut next = self.clone();
        next.statement.first = true;
        Ok(next.all(context).await?.rows.into_iter().next())
    }
}

/// Fixed, ordered set of independently owned PostgreSQL databases. Callers
/// must keep binding order and count stable until they migrate existing data.
/// Transactions and read-after-write guarantees apply within one shard.
#[derive(Clone, Debug)]
pub struct PostgresShards {
    databases: Vec<Postgres>,
}

impl PostgresShards {
    /// Resolve each binding eagerly. Aliases of the same database are rejected.
    pub fn new(context: &Context, bindings: &[&str]) -> Result<Self> {
        let databases = bindings
            .iter()
            .map(|name| context.sql(name).map_err(error)?.postgres())
            .collect::<Result<Vec<_>>>()?;
        Self::from_databases(databases)
    }

    fn from_databases(databases: Vec<Postgres>) -> Result<Self> {
        let mut seen = std::collections::BTreeSet::new();
        if databases.is_empty() || databases.iter().any(|db| !seen.insert(db.0.identity())) {
            return Err(Error::new(
                "SQL_ERROR",
                "PostgreSQL shards require distinct database identities",
            ));
        }
        Ok(Self { databases })
    }

    /// Route every operation for this key to the same database by key modulo
    /// shard count. Choose a well-distributed tenant or partition key.
    pub fn for_key(&self, key: u64) -> &Postgres {
        &self.databases[(key % self.databases.len() as u64) as usize]
    }

    /// Visit each independently owned database in configuration order.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = &Postgres> {
        self.databases.iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shard_keys_are_stable_and_aliases_are_refused() {
        let named = |id: &str| {
            Postgres(Database {
                engine: Engine::Pglite,
                identity: id.into(),
            })
        };
        assert!(PostgresShards::from_databases(vec![]).is_err());
        assert!(PostgresShards::from_databases(vec![named("a"), named("a")]).is_err());
        let shards = PostgresShards::from_databases(vec![named("a"), named("b")]).unwrap();
        assert_eq!(shards.for_key(0).0.identity(), "a");
        assert_eq!(shards.for_key(2).0.identity(), "a");
        assert_eq!(shards.for_key(u64::MAX).0.identity(), "b");
        assert_eq!(shards.iter().len(), 2);
    }
}
