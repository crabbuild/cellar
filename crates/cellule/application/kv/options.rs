// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! KV options, conditional edit validation and structured-value codec.
use super::error;
use crate::application::consensus::{CellHistory, ClientId, CommandId};
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, Default)]
pub struct PutOptions {
    /// Unix seconds, as in the original binding. TTL takes precedence.
    pub expiration: Option<f64>,
    pub expiration_ttl: Option<f64>,
    pub metadata: Option<Value>,
}

/// Identifies an inline stateless Raft write at one exact KV incarnation.
/// Persist the target, client, sequence, input and retry horizon together.
#[derive(Clone, Debug)]
pub struct PutIdentity {
    pub(crate) target: CellHistory,
    pub(crate) command: CommandId,
    pub(crate) retry_until_ms: u64,
}

impl PutIdentity {
    /// Use one stable, application-unique client and consecutive sequences for
    /// each target. The horizon is Unix milliseconds.
    pub fn new(
        target: CellHistory,
        client: [u8; 12],
        sequence: u64,
        retry_until_ms: u64,
    ) -> Result<Self> {
        let mut bytes = [0; 16];
        bytes[..4].copy_from_slice(super::PUT_IDENTITY_PREFIX);
        bytes[4..].copy_from_slice(&client);
        Ok(Self {
            target,
            command: CommandId::new(ClientId::new(bytes)?, sequence)?,
            retry_until_ms,
        })
    }

    pub fn command(&self) -> CommandId {
        self.command
    }
}

/// Identifies a signed conditional edit within one KV cell history.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EditIdentity {
    pub history: [u8; 32],
    pub client: [u8; 12],
    pub sequence: u64,
    pub retry_until_ms: u64,
}

impl EditIdentity {
    pub(crate) fn bind(&self, target: CellHistory) -> Result<PutIdentity> {
        ensure!(
            crate::raft::cell_groups::cell_image_history_digest(&target) == self.history,
            crate::application::consensus::CommandFailure::WrongIncarnation
        );
        let mut bytes = [0; 16];
        bytes[..4].copy_from_slice(super::EDIT_IDENTITY_PREFIX);
        bytes[4..].copy_from_slice(&self.client);
        Ok(PutIdentity {
            target,
            command: CommandId::new(ClientId::new(bytes)?, self.sequence)?,
            retry_until_ms: self.retry_until_ms,
        })
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub enum ReadType {
    #[default]
    Text,
    Json,
    Bytes,
    Stream,
}

#[derive(Clone, Debug, Default)]
pub struct ListOptions {
    pub prefix: String,
    pub limit: Option<i64>,
    pub cursor: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ListedKey {
    pub name: String,
    pub metadata: Option<Value>,
    pub expiration: Option<i64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ListResult {
    pub keys: Vec<ListedKey>,
    pub list_complete: bool,
    pub cursor: Option<String>,
    pub cache_status: Option<String>,
}

/// Copy the exact observed token. Raft tokens bind the complete logical cell
/// history, including its incarnation. Another cell or a post-disaster history
/// cannot reuse the same counter for a conditional edit. Fleet tokens
/// remain canonical decimal integers. `None` requires an absent/live-expired key.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RevisionCondition {
    pub revision: Option<String>,
}

impl RevisionCondition {
    pub fn validate(&self) -> Result<()> {
        if let Some(revision) = &self.revision {
            let sequence = if let Some(qualified) = revision.strip_prefix("cg1:") {
                let (history, sequence) = qualified
                    .split_once(':')
                    .ok_or_else(|| error("invalid revision"))?;
                ensure!(
                    history.len() == 64
                        && history
                            .bytes()
                            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
                        && history.bytes().any(|byte| byte != b'0'),
                    "KV_ERROR: invalid revision history"
                );
                sequence
            } else {
                revision.as_str()
            };
            let number = sequence
                .parse::<i64>()
                .map_err(|_| error("revision must be a nonnegative decimal integer"))?;
            ensure!(
                number >= 0 && number.to_string() == sequence,
                "KV_ERROR: invalid revision"
            );
        }
        Ok(())
    }
}

/// Absolute expiration is milliseconds since the Unix epoch, matching inspection.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum EditExpiration {
    Preserve,
    Never,
    At { timestamp_ms: u64 },
}
