// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Opt-in Rust SDK handles for a root cell's own database.

use super::{cell_workflow, Context, ListOptions, Storage, StoredClone};
use cellule_native::sql::{SqlRequest, SqlResponse};
use serde_json::Value;
use std::{
    fmt,
    sync::{Arc, Weak},
};

pub use cellule_native::sql::{SqlPreparedResult, SqlReadResult};

/// Capabilities of one root cell class. KV and SQL reuse the cell's existing
/// data, authorization and host limits. Enable filesystem separately with its
/// own policy.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Capabilities {
    pub kv: bool,
    pub sql: bool,
    pub workflow: Option<cell_workflow::Policy>,
}

impl Capabilities {
    pub(crate) fn validate(self) -> Result<()> {
        if !self.kv && !self.sql && self.workflow.is_none() {
            return Err(Error::InvalidPolicy);
        }
        if let Some(policy) = self.workflow {
            policy.validate()?;
        }
        Ok(())
    }
}

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    CapabilityMissing(&'static str),
    UnsupportedScope,
    WrongInvocation,
    WrongTransaction,
    TransactionRequired,
    ReadOnly,
    InvalidPolicy,
    InvalidLimit,
    Storage(anyhow::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CapabilityMissing(name) => write!(out, "cell class has no {name} capability"),
            Self::UnsupportedScope => {
                out.write_str("cell storage capabilities require a root cell")
            }
            Self::WrongInvocation => {
                out.write_str("cell storage handle belongs to another invocation")
            }
            Self::WrongTransaction => {
                out.write_str("cell storage handle requires the exact active transaction view")
            }
            Self::TransactionRequired => {
                out.write_str("this operation requires an explicit cell storage transaction")
            }
            Self::ReadOnly => out.write_str("cannot mutate cell storage from a committed query"),
            Self::InvalidPolicy => out.write_str("invalid cell storage policy"),
            Self::InvalidLimit => {
                write!(out, "cell storage page limit must be 1..={MAX_PAGE_ROWS}")
            }
            Self::Storage(error) => error.fmt(out),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Storage(error) => Some(error.as_ref()),
            _ => None,
        }
    }
}

impl From<anyhow::Error> for Error {
    fn from(error: anyhow::Error) -> Self {
        Self::Storage(error)
    }
}

/// Maximum records returned by a KV or workflow page.
pub const MAX_PAGE_ROWS: usize = 256;

#[derive(Clone)]
pub(crate) struct View {
    pub(super) storage: Storage,
    native_invocation: Option<Weak<crate::host_io::IoContext>>,
}

fn root_scope(storage: &Storage) -> Result<&str> {
    if storage.is_raft_facet() {
        return Err(Error::UnsupportedScope);
    }
    if !storage.is_exact_transaction() {
        return Err(Error::WrongTransaction);
    }
    let scope = storage.data_scope()?;
    if crate::storage::facet_opening(scope).is_some() {
        return Err(Error::UnsupportedScope);
    }
    Ok(scope)
}

impl View {
    pub(crate) fn acquire(storage: &Storage) -> Result<(Self, Capabilities)> {
        root_scope(storage)?;
        let (policy, native_invocation) = if storage.is_raft() {
            (storage.resources().cell_storage.get().copied(), None)
        } else {
            let activation = storage.native_activation()?;
            let class = activation
                .scope
                .split_once(':')
                .map_or(activation.scope.as_str(), |(class, _)| class);
            let policy = activation
                .worker_config
                .native_application
                .as_ref()
                .and_then(|application| application.cell_storage_capabilities(class));
            let invocation = crate::host_io::installed_context().ok_or(Error::WrongInvocation)?;
            (policy, Some(Arc::downgrade(&invocation)))
        };
        let policy = policy.unwrap_or_default();
        Ok((
            Self {
                storage: storage.invocation_view()?,
                native_invocation,
            },
            policy,
        ))
    }

    pub(crate) fn scope(&self) -> Result<&str> {
        if let Some(original) = &self.native_invocation {
            let current = crate::host_io::installed_context().ok_or(Error::WrongInvocation)?;
            if !Weak::ptr_eq(original, &Arc::downgrade(&current)) {
                return Err(Error::WrongInvocation);
            }
        }
        root_scope(&self.storage)
    }

    pub(crate) fn write_scope(&self, transaction_required: bool) -> Result<&str> {
        let scope = self.scope()?;
        if self.storage.is_raft_query() {
            return Err(Error::ReadOnly);
        }
        if transaction_required && !self.storage.is_transaction_view() {
            return Err(Error::TransactionRequired);
        }
        Ok(scope)
    }
}

impl Context {
    pub(crate) fn root_cell_storage(&self) -> Result<Storage> {
        if self.identity().is_none() || self.facet().is_some() {
            return Err(Error::UnsupportedScope);
        }
        Ok(self.storage()?)
    }

    /// Access the current root cell's declared KV capability.
    pub fn cell_kv(&self) -> Result<Kv> {
        self.root_cell_storage()?.cell_kv()
    }

    /// Access the current root cell's declared SQL capability.
    pub fn cell_sql(&self) -> Result<Sql> {
        self.root_cell_storage()?.cell_sql()
    }
}

impl Storage {
    /// Acquire KV from this invocation or the exact transaction view.
    pub fn cell_kv(&self) -> Result<Kv> {
        let (view, capabilities) = View::acquire(self)?;
        if !capabilities.kv {
            return Err(Error::CapabilityMissing("cell KV"));
        }
        Ok(Kv(view))
    }

    /// Acquire SQL from this invocation or the exact transaction view.
    pub fn cell_sql(&self) -> Result<Sql> {
        let (view, capabilities) = View::acquire(self)?;
        if !capabilities.sql {
            return Err(Error::CapabilityMissing("cell SQL"));
        }
        Ok(Sql(view))
    }
}

/// KV in the current cell's existing protected KV table.
#[derive(Clone)]
pub struct Kv(View);

impl Kv {
    pub fn get_json(&self, key: &str) -> Result<Option<Value>> {
        self.0.scope()?;
        Ok(self.0.storage.get_json(key)?)
    }

    pub fn put_json(&self, key: &str, value: &Value) -> Result<()> {
        self.0.write_scope(false)?;
        Ok(self.0.storage.put_json(key, value)?)
    }

    pub fn get_clone(&self, key: &str) -> Result<Option<StoredClone>> {
        self.0.scope()?;
        Ok(self.0.storage.get_clone(key)?)
    }

    pub fn put_clone(
        &self,
        key: &str,
        value: &cellule_native::clone::StructuredValue,
    ) -> Result<()> {
        self.0.write_scope(false)?;
        Ok(self.0.storage.put_clone(key, value)?)
    }

    pub fn delete(&self, key: &str) -> Result<bool> {
        self.0.write_scope(false)?;
        Ok(self.0.storage.delete(key)?)
    }

    /// List a bounded page using the ordinary cell KV key range options.
    pub fn list(&self, options: &ListOptions) -> Result<Vec<(String, StoredClone)>> {
        self.0.scope()?;
        let mut options = options.clone();
        let limit = options.limit.unwrap_or(MAX_PAGE_ROWS);
        if !(1..=MAX_PAGE_ROWS).contains(&limit) {
            return Err(Error::InvalidLimit);
        }
        options.limit = Some(limit);
        Ok(self.0.storage.list_clone(&options)?)
    }
}

/// Application SQL in the cell's SQLite database. Result values are owned and
/// no live SQL cursor can outlast this view's savepoint.
#[derive(Clone)]
pub struct Sql(View);

impl Sql {
    /// Run one statement under the application SQL authorizer and result limit.
    /// A statement failure rolls back its changes, including errors while
    /// collecting `RETURNING` rows.
    pub fn execute(&self, sql: impl Into<String>, params: Vec<Value>) -> Result<SqlPreparedResult> {
        self.0.write_scope(false)?;
        let request = SqlRequest::Prepared {
            sql: sql.into(),
            params,
            first: false,
        };
        Ok(self.0.storage.tx(|tx| {
            let SqlResponse::Prepared(result) =
                crate::storage::sql_run(tx.data_scope()?, &request)?
            else {
                anyhow::bail!("unexpected prepared SQL response");
            };
            Ok(result)
        })?)
    }

    /// Run exactly one read-only SQL statement, including on a committed image.
    pub fn query(&self, sql: impl Into<String>, params: Vec<Value>) -> Result<SqlReadResult> {
        self.0.scope()?;
        Ok(self.0.storage.sql_read_request(sql.into(), params, false)?)
    }
}
