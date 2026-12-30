// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Owned protocol shared by the Cellar host and the private PostgreSQL helper.

mod frame;
#[cfg(unix)]
pub mod limits;
mod value;
pub mod wal;

pub use frame::{receive, send, MAX_FRAME};
use serde::{Deserialize, Serialize};
pub use value::{Column, DataType, ResultSet, Value};
use wal::{Cluster, Lsn};

/// Handshake revision for this private process boundary.
pub const PROTOCOL: u32 = 1;
/// Independent transactions in one private socket request.
pub const MAX_GROUP: usize = 8;
pub const MAX_STATEMENTS: usize = 128;
pub const MAX_SQL_BYTES: usize = 256 * 1024;
pub const MAX_PARAMS: usize = 1024;
pub const MAX_ROWS: usize = 16_384;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Statement {
    pub sql: String,
    pub params: Vec<Value>,
    pub first: bool,
}

impl Statement {
    pub fn new(sql: impl Into<String>) -> Self {
        Self {
            sql: sql.into(),
            params: Vec::new(),
            first: false,
        }
    }
}

/// The only request type available to ordinary application code.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Query {
    pub statements: Vec<Statement>,
    pub read_only: bool,
}

/// Trusted operations. These must never be deserialized from an application RPC.
#[derive(Debug, Serialize, Deserialize)]
pub enum Command {
    Query(Query),
    Script {
        migration: Option<String>,
        sql: String,
    },
    Migrations,
    StartBackup,
    FinishBackup,
    Advance {
        through: Lsn,
    },
    FlushBuffers {
        pages: u16,
        budget_us: u16,
    },
    Materialize,
    Checkpoint,
    Shutdown,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub sequence: u64,
    pub command: Command,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reply {
    pub sequence: u64,
    pub result: Outcome,
    pub timing: Timing,
}

/// Per-command helper time. The host measures queueing and replication separately.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Timing {
    pub helper_us: u64,
    pub sql_us: u64,
    pub quota_us: u64,
    pub commit_us: u64,
    pub full_scan: bool,
}

/// A position identifies a validated transaction boundary, not proof of replication.
#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
pub struct Position {
    pub ticket: u64,
    pub flushed: Lsn,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum Outcome {
    Ready {
        protocol: u32,
        cluster: Cluster,
        position: Position,
    },
    Applied {
        position: Position,
        results: Vec<ResultSet>,
    },
    History(Vec<String>),
    BackupStarted {
        start: Lsn,
    },
    BackupFinished {
        label: String,
        stop: Lsn,
        position: Position,
    },
    Advanced {
        through: Lsn,
    },
    Flushed {
        pages: u16,
        remaining: u16,
    },
    Page {
        index: u32,
    },
    Materialized,
    Checkpointed,
    Closed,
    /// Nothing was dispatched or rollback was positively established.
    Refused {
        code: String,
        message: String,
        /// The transaction rolled back but its physical WAL or relation
        /// growth requires rebuilding from the last published prefix.
        rebuild: bool,
    },
}

#[cfg(unix)]
pub mod process;

#[cfg(unix)]
pub mod paging;

#[cfg(unix)]
pub mod standby;

#[cfg(unix)]
pub mod archive;
