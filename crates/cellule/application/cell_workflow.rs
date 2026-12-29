// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Transactional state machines hosted inside a root cell's database.

use super::{cell_storage, Context, Storage};
use std::fmt;

pub(crate) const MAX_INSTANCES: u32 = 1024;
pub(crate) const MAX_PAYLOAD_BYTES: u32 = 16 * 1024;

/// Capacity for active and terminal instances held by one cell.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Policy {
    pub max_instances: u32,
    pub max_payload_bytes: u32,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            max_instances: 128,
            max_payload_bytes: 4096,
        }
    }
}

impl Policy {
    pub(crate) fn validate(self) -> cell_storage::Result<()> {
        if !(1..=MAX_INSTANCES).contains(&self.max_instances)
            || !(1..=MAX_PAYLOAD_BYTES).contains(&self.max_payload_bytes)
        {
            return Err(cell_storage::Error::InvalidPolicy);
        }
        Ok(())
    }
}

/// Checkpoint identity scoped to this incarnation of an instance. Store it
/// with a command receipt or external intent to reject a stale retry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Revision {
    pub(crate) generation: [u8; 16],
    pub(crate) number: i64,
}

/// A persisted application checkpoint and its scheduling state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    /// Active with an optional absolute Unix millisecond deadline.
    Active {
        deadline_ms: Option<i64>,
    },
    Completed,
    Failed,
    Cancelled,
}

impl Status {
    pub fn is_terminal(self) -> bool {
        !matches!(self, Self::Active { .. })
    }

    fn validate(self) -> Result<()> {
        if matches!(self, Self::Active { deadline_ms: Some(at) } if at < 0) {
            return Err(Error::InvalidDeadline);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Instance {
    pub id: String,
    pub revision: Revision,
    pub status: Status,
    pub payload: Vec<u8>,
}

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    Access(cell_storage::Error),
    InvalidId,
    InvalidDeadline,
    PayloadTooLarge { limit: u32 },
    Capacity { limit: u32 },
    AlreadyExists,
    NotFound,
    RevisionConflict { current: Revision },
    RevisionExhausted,
    Terminal,
    StillActive,
    Storage(anyhow::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Access(error) => error.fmt(out),
            Self::InvalidId => out.write_str("workflow ID must contain 1..=128 bytes without NUL"),
            Self::InvalidDeadline => out.write_str("workflow deadline must be nonnegative"),
            Self::PayloadTooLarge { limit } => {
                write!(out, "workflow payload exceeds {limit} bytes")
            }
            Self::Capacity { limit } => {
                write!(out, "cell workflow instance limit of {limit} reached")
            }
            Self::AlreadyExists => out.write_str("workflow instance already exists"),
            Self::NotFound => out.write_str("workflow instance does not exist"),
            Self::RevisionConflict { .. } => out.write_str("workflow checkpoint has changed"),
            Self::RevisionExhausted => out.write_str("workflow revision is exhausted"),
            Self::Terminal => out.write_str("workflow instance is terminal"),
            Self::StillActive => out.write_str("active workflow instances cannot be removed"),
            Self::Storage(error) => error.fmt(out),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Access(error) => Some(error),
            Self::Storage(error) => Some(error.as_ref()),
            _ => None,
        }
    }
}

impl From<cell_storage::Error> for Error {
    fn from(error: cell_storage::Error) -> Self {
        Self::Access(error)
    }
}

impl From<anyhow::Error> for Error {
    fn from(error: anyhow::Error) -> Self {
        error.downcast::<Self>().unwrap_or_else(Self::Storage)
    }
}

/// Multiple application-driven state machines in the current cell. The
/// application handles transitions and uses its ordinary alarm to wake them.
#[derive(Clone)]
pub struct Workflows {
    view: cell_storage::View,
    policy: Policy,
}

impl Context {
    pub fn cell_workflows(&self) -> Result<Workflows> {
        self.root_cell_storage()?.cell_workflows()
    }
}

impl Storage {
    pub fn cell_workflows(&self) -> Result<Workflows> {
        let (view, capabilities) = cell_storage::View::acquire(self)?;
        let policy = capabilities
            .workflow
            .ok_or(cell_storage::Error::CapabilityMissing("cell workflow"))?;
        policy.validate()?;
        Ok(Workflows { view, policy })
    }
}

impl Workflows {
    fn validate_id(id: &str) -> Result<()> {
        if id.is_empty() || id.len() > 128 || id.as_bytes().contains(&0) {
            return Err(Error::InvalidId);
        }
        Ok(())
    }

    fn validate_payload(&self, payload: &[u8]) -> Result<()> {
        if payload.len() > self.policy.max_payload_bytes as usize {
            return Err(Error::PayloadTooLarge {
                limit: self.policy.max_payload_bytes,
            });
        }
        Ok(())
    }

    pub fn get(&self, id: &str) -> Result<Option<Instance>> {
        Self::validate_id(id)?;
        Ok(crate::storage::cell_workflow::get(self.view.scope()?, id)?)
    }

    /// Create an active instance as part of the exact transaction. If needed,
    /// set the cell alarm in that transaction before committing.
    pub fn create(&self, id: &str, payload: &[u8], deadline_ms: Option<i64>) -> Result<Revision> {
        let scope = self.view.write_scope(true)?;
        Self::validate_id(id)?;
        self.validate_payload(payload)?;
        let status = Status::Active { deadline_ms };
        status.validate()?;
        Ok(crate::storage::cell_workflow::create(
            scope,
            id,
            payload,
            deadline_ms,
            self.policy,
        )?)
    }

    /// Advance an active instance only if its exact checkpoint still matches.
    /// A terminal transition clears the deadline. The application may return a
    /// receipt or enqueue an outbox event in the same transaction.
    pub fn transition(
        &self,
        id: &str,
        expected: Revision,
        status: Status,
        payload: &[u8],
    ) -> Result<Revision> {
        let scope = self.view.write_scope(true)?;
        Self::validate_id(id)?;
        self.validate_payload(payload)?;
        status.validate()?;
        Ok(crate::storage::cell_workflow::transition(
            scope, id, expected, status, payload,
        )?)
    }

    /// Reclaim a terminal instance after its application's replay window.
    pub fn remove(&self, id: &str, expected: Revision) -> Result<()> {
        let scope = self.view.write_scope(true)?;
        Self::validate_id(id)?;
        Ok(crate::storage::cell_workflow::remove(scope, id, expected)?)
    }

    /// Read the earliest persisted deadline to arm or rearm the cell alarm.
    pub fn next_deadline(&self) -> Result<Option<i64>> {
        Ok(crate::storage::cell_workflow::next_deadline(
            self.view.scope()?,
        )?)
    }

    /// Read a bounded batch ordered by deadline and ID. Advance or reschedule
    /// the returned revisions before rearming; a read alone claims no work.
    pub fn due(&self, now_ms: i64, limit: usize) -> Result<Vec<Instance>> {
        let scope = self.view.scope()?;
        if now_ms < 0 {
            return Err(Error::InvalidDeadline);
        }
        if !(1..=cell_storage::MAX_PAGE_ROWS).contains(&limit) {
            return Err(cell_storage::Error::InvalidLimit.into());
        }
        Ok(crate::storage::cell_workflow::due(scope, now_ms, limit)?)
    }
}
