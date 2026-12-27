// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Bounded messages shared by a trusted Linux sandbox endpoint and the CLI.
//! The application chooses and authorizes the owning cell before dispatch.
use serde::{Deserialize, Serialize};

/// Raw file or combined output bytes per operation, before base64.
pub const MAX_PAYLOAD: usize = 512 * 1024;
/// Maximum serialized request or response size.
pub const MAX_MESSAGE: usize = 1024 * 1024;

/// An operation on a named workspace inside the addressed cell.
/// An epoch precondition is useful when acting on a previous inspection.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub name: String,
    pub expected_epoch: Option<u64>,
    pub command: Command,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Command {
    Create,
    Inspect,
    Exec { argv: Vec<String> },
    Upload { path: String, base64: String },
    Download { path: String },
    Fork { destination: String },
    Hibernate,
    Destroy,
}

/// An acknowledgement names the affected head (the destination for a fork).
/// A missing acknowledgement never authorizes replay.
#[derive(Debug, Serialize, Deserialize)]
pub struct Reply {
    pub name: String,
    pub epoch: u64,
    pub generation: i64,
    pub resident: bool,
    pub result: Outcome,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Outcome {
    Ready,
    Executed {
        exit_code: i64,
        stdout_base64: String,
        stderr_base64: String,
    },
    File {
        base64: String,
    },
    Destroyed,
}
