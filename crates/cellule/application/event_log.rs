// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bounded, pull-based activity history in the current root cell's SQLite database.

use super::{Context, Storage};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use std::{
    fmt,
    sync::{Arc, Weak},
};

/// Maximum number of retained records in one cell.
pub const MAX_RETAINED_RECORDS: u32 = 4096;
/// Maximum size in bytes of one opaque record payload.
pub const MAX_RECORD_BYTES: u32 = 4096;
/// Maximum number of records returned by one read.
pub const MAX_PAGE_RECORDS: usize = 256;

/// Class-level limits. New appends prune oldest records to `retained_records`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Policy {
    pub retained_records: u32,
    pub max_record_bytes: u32,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            retained_records: 128,
            max_record_bytes: MAX_RECORD_BYTES,
        }
    }
}

impl Policy {
    pub(crate) fn validate(self) -> Result<()> {
        if !(1..=MAX_RETAINED_RECORDS).contains(&self.retained_records)
            || !(1..=MAX_RECORD_BYTES).contains(&self.max_record_bytes)
        {
            return Err(Error::InvalidPolicy);
        }
        Ok(())
    }
}

/// A position in one incarnation of one cell's log. Use [`Cursor::encode`]
/// and [`Cursor::decode`] to carry it across invocations.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cursor {
    pub(crate) incarnation: [u8; 16],
    pub(crate) after: i64,
}

impl Cursor {
    pub fn encode(&self) -> String {
        let mut bytes = [0; 24];
        bytes[..16].copy_from_slice(&self.incarnation);
        bytes[16..].copy_from_slice(&self.after.to_be_bytes());
        format!("v1.{}", URL_SAFE_NO_PAD.encode(bytes))
    }

    pub fn decode(encoded: &str) -> Result<Self> {
        let encoded = encoded
            .strip_prefix("v1.")
            .filter(|value| value.len() == 32)
            .ok_or(Error::InvalidCursor)?;
        let mut bytes = [0; 24];
        URL_SAFE_NO_PAD
            .decode_slice(encoded, &mut bytes)
            .map_err(|_| Error::InvalidCursor)?;
        let (incarnation, sequence) = bytes.split_at(16);
        let after = i64::from_be_bytes(sequence.try_into().map_err(|_| Error::InvalidCursor)?);
        if after <= 0 {
            return Err(Error::InvalidCursor);
        }
        Ok(Self {
            incarnation: incarnation.try_into().map_err(|_| Error::InvalidCursor)?,
            after,
        })
    }
}

/// One retained record, ordered by its positive sequence within this log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    pub sequence: i64,
    pub payload: Vec<u8>,
}

/// A bounded, owned page. Keep `next` to resume, including when `has_more` is false.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Page {
    pub records: Vec<Record>,
    pub next: Option<Cursor>,
    pub has_more: bool,
}

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    CapabilityMissing,
    UnsupportedScope,
    WrongInvocation,
    WrongTransaction,
    ReadOnly,
    InvalidPolicy,
    InvalidLimit,
    PayloadTooLarge { limit: u32 },
    InvalidCursor,
    CursorExpired { first_available: i64 },
    SequenceExhausted,
    Storage(anyhow::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CapabilityMissing => out.write_str("cell class has no event log capability"),
            Self::UnsupportedScope => out.write_str("event logs require a root cell"),
            Self::WrongInvocation => out.write_str("event log belongs to another invocation"),
            Self::WrongTransaction => {
                out.write_str("event log requires the exact active transaction view")
            }
            Self::ReadOnly => out.write_str("cannot append to an event log from a committed query"),
            Self::InvalidPolicy => out.write_str("event log policy exceeds supported limits"),
            Self::InvalidLimit => {
                write!(out, "event log page limit must be 1..={MAX_PAGE_RECORDS}")
            }
            Self::PayloadTooLarge { limit } => {
                write!(out, "event log payload exceeds {limit} bytes")
            }
            Self::InvalidCursor => out.write_str("invalid cursor for this event log"),
            Self::CursorExpired { first_available } => write!(
                out,
                "event log cursor expired, first available sequence is {first_available}"
            ),
            Self::SequenceExhausted => out.write_str("event log sequence is exhausted"),
            Self::Storage(error) => write!(out, "event log storage: {error}"),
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
        error.downcast::<Self>().unwrap_or_else(Self::Storage)
    }
}

/// The declared log of the current root cell. The handle expires with its
/// invocation and can only be used in the transaction view that acquired it.
#[derive(Clone)]
pub struct EventLog {
    storage: Storage,
    policy: Policy,
    native_invocation: Option<Weak<crate::host_io::IoContext>>,
}

impl Context {
    /// Access this root cell's event log outside an explicit storage transaction.
    pub fn event_log(&self) -> Result<EventLog> {
        if self.identity().is_none() || self.facet().is_some() {
            return Err(Error::UnsupportedScope);
        }
        self.storage()?.event_log()
    }
}

impl Storage {
    /// Access this root cell's event log. In a transaction, acquire it through
    /// the exact transaction or savepoint passed to the callback.
    pub fn event_log(&self) -> Result<EventLog> {
        let scope = event_log_scope(self)?;
        let (policy, native_invocation) = if self.is_raft() {
            (self.resources().event_log_policy.get().copied(), None)
        } else {
            let activation = self.native_activation()?;
            let class = scope.split_once(':').map_or(scope, |(class, _)| class);
            let policy = activation
                .worker_config
                .native_application
                .as_ref()
                .and_then(|application| application.event_log_policy(class));
            let invocation = crate::host_io::installed_context().ok_or(Error::WrongInvocation)?;
            (policy, Some(Arc::downgrade(&invocation)))
        };
        let policy = policy.ok_or(Error::CapabilityMissing)?;
        policy.validate()?;
        Ok(EventLog {
            storage: self.invocation_view()?,
            policy,
            native_invocation,
        })
    }
}

fn event_log_scope(storage: &Storage) -> Result<&str> {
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

impl EventLog {
    fn scope(&self) -> Result<&str> {
        if let Some(invocation) = &self.native_invocation {
            let current = crate::host_io::installed_context().ok_or(Error::WrongInvocation)?;
            if !Weak::ptr_eq(invocation, &Arc::downgrade(&current)) {
                return Err(Error::WrongInvocation);
            }
        }
        event_log_scope(&self.storage)
    }

    /// Append opaque bytes and return their provisional sequence. Appends and
    /// pruning participate in the caller's transaction and its durability proof.
    pub fn append(&self, payload: &[u8]) -> Result<i64> {
        let scope = self.scope()?;
        if self.storage.is_raft_query() {
            return Err(Error::ReadOnly);
        }
        if payload.len() > self.policy.max_record_bytes as usize {
            return Err(Error::PayloadTooLarge {
                limit: self.policy.max_record_bytes,
            });
        }
        Ok(crate::storage::event_log::append(
            scope,
            self.policy,
            payload,
        )?)
    }

    /// Read up to `limit` records after the supplied cursor. With no cursor the
    /// page starts at the oldest retained record. A retired or replaced log
    /// refuses its previous cursors.
    pub fn read(&self, after: Option<&Cursor>, limit: usize) -> Result<Page> {
        let scope = self.scope()?;
        if !(1..=MAX_PAGE_RECORDS).contains(&limit) {
            return Err(Error::InvalidLimit);
        }
        Ok(crate::storage::event_log::read(scope, after, limit)?)
    }
}
