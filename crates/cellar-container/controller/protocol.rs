// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use crate::{native, values, Limits, Operation};
use anyhow::{ensure, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellar::sdk::containers::{
    BindingIntent, BindingObservation, ExecutionClaim, ExecutionOperation, ExecutionOperationKind,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Version-1 native container request carried by an execution controller.
/// The backend independently checks the claim, immutable resource and operation
/// classification on every request. Payloads carry no caller-selected provider.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub format: u8,
    pub operation: String,
    pub input: Value,
}

impl Request {
    pub(super) fn new(operation: Operation, mut input: Value) -> Self {
        input.sort_all_objects();
        Self {
            format: 1,
            operation: operation.name().into(),
            input,
        }
    }

    /// Validate the exact, bounded wire request before backend I/O. Controller
    /// authentication/fencing remains the backend's separate responsibility.
    pub fn decode(
        claim: &ExecutionClaim,
        operation: &ExecutionOperation,
        payload: &[u8],
        limits: &Limits,
    ) -> Result<Self> {
        ensure!(
            payload.len() <= 1024 * 1024,
            "controller request exceeds bound"
        );
        let request: Self = serde_json::from_slice(payload)?;
        let method = Operation::parse(&request.operation)?;
        ensure!(
            request.format == 1
                && (super::OPERATIONS.contains(&method) || session(method))
                && kind(method)? == operation.kind,
            "invalid controller request contract"
        );
        values::check_depth(&request.input)?;
        native::validate(method.name(), &request.input, limits)?;
        let record = &claim.checkpoint().record;
        match method {
            Operation::Start => ensure!(
                record.intent == BindingIntent::Running
                    && record.observation == BindingObservation::Pending
                    && record.resource_id.is_none()
                    && request.parameters()? == record.parameters_digest,
                "create differs from durable intent"
            ),
            Operation::Destroy => ensure!(
                record.intent == BindingIntent::Deleted
                    && record.observation == BindingObservation::Pending
                    && record.resource_id.is_some(),
                "delete lacks exact durable intent"
            ),
            Operation::Running | Operation::Monitor => ensure!(
                record.resource_id.is_some(),
                "observation lacks exact resource"
            ),
            _ => ensure!(
                record.intent == BindingIntent::Running
                    && record.observation == BindingObservation::Confirmed
                    && record.resource_id.is_some(),
                "operation lacks confirmed running generation"
            ),
        }
        Ok(request)
    }

    pub(super) fn parameters(&self) -> Result<String> {
        Ok(hex_digest(
            &ExecutionOperation::new(
                [1; 16],
                ExecutionOperationKind::Create,
                &serde_json::to_vec(self)?,
                1,
            )?
            .payload_digest,
        ))
    }
}

/// The resource is an immutable provider ID, never a reusable container name.
/// Start's value is the original decimal generation. Other values follow the
/// ordinary container bridge protocol; errors must not become successful replies.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reply {
    pub format: u8,
    pub resource_id: String,
    pub value: Value,
}

impl Reply {
    pub(super) fn decode(
        bytes: &[u8],
        claim: &ExecutionClaim,
        operation: Operation,
    ) -> Result<Self> {
        let reply: Self = serde_json::from_slice(bytes)?;
        ensure!(
            reply.format == 1
                && !reply.resource_id.is_empty()
                && reply.resource_id.len() <= 4096
                && !reply.resource_id.contains('\0'),
            "invalid controller reply resource"
        );
        if operation == Operation::Start {
            ensure!(
                reply.value.as_str()
                    == Some(claim.checkpoint().record.generation.to_string().as_str()),
                "create returned another generation"
            );
        } else {
            ensure!(
                claim.checkpoint().record.resource_id.as_deref()
                    == Some(reply.resource_id.as_str()),
                "controller returned another resource"
            );
        }
        values::check_depth(&reply.value)?;
        Ok(reply)
    }
}

pub(super) fn kind(operation: Operation) -> Result<ExecutionOperationKind> {
    Ok(match operation {
        Operation::Start => ExecutionOperationKind::Create,
        Operation::Destroy => ExecutionOperationKind::Delete,
        Operation::Running
        | Operation::Monitor
        | Operation::ReadFile
        | Operation::StatFile
        | Operation::ListFiles => ExecutionOperationKind::Inspect,
        Operation::ExecOutput
        | Operation::Exec
        | Operation::Fetch
        | Operation::Connect
        | Operation::ConnectWebSocket => ExecutionOperationKind::Execute,
        Operation::WaitPort => ExecutionOperationKind::Inspect,
        Operation::Signal => ExecutionOperationKind::Signal,
        Operation::WriteFile => ExecutionOperationKind::Write,
        Operation::SetInactivityTimeout => ExecutionOperationKind::Configure,
        _ => anyhow::bail!("unsupported controller operation"),
    })
}

/// Operations the native adapter sends only to a provider declaring sessions.
/// Named provider sessions do not advertise them: an exec needs session
/// calls, and port calls come as a family with connections.
pub(super) fn session(operation: Operation) -> bool {
    matches!(
        operation,
        Operation::Exec
            | Operation::WaitPort
            | Operation::Fetch
            | Operation::Connect
            | Operation::ConnectWebSocket
    )
}

pub(super) fn hex_digest(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Version-1 receipt-free call on a provider process session. The controller
/// carries it opaquely; offsets and sequences belong to the provider.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SessionRequest {
    pub format: u8,
    pub call: SessionCall,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "method", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum SessionCall {
    /// Bytes from `offset`. Reading at an offset releases the bytes below it;
    /// the same offset returns the same bytes while they remain retained.
    Read {
        stream: OutputStream,
        offset: u64,
        max_bytes: u32,
        wait_ms: u32,
    },
    /// Applied at most once; a duplicate receives the original answer.
    Control { sequence: u64, control: Control },
    /// Observe the exit status, waiting at most `wait_ms`.
    Wait { wait_ms: u32 },
    /// Keep an otherwise idle relay alive.
    Renew,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum OutputStream {
    Stdout,
    Stderr,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Control {
    /// Base64 stdin bytes, at most the provider's body limit.
    Write {
        data: String,
    },
    CloseStdin,
    Close,
    Resize {
        cols: u16,
        rows: u16,
    },
    Signal {
        signal: u32,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SessionReply {
    pub format: u8,
    pub result: SessionResult,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum SessionResult {
    Renewed,
    /// Base64 bytes at the requested offset. Empty without `eof` means none
    /// arrived within the wait; empty with `eof` is the end of the stream.
    Output {
        data: String,
        eof: bool,
    },
    /// The offset is below the retained window, which starts at `base`.
    /// Released bytes are never read again from any other source.
    Released {
        base: u64,
    },
    /// The provider lost the stream's framing; later bytes are unknown.
    Failed,
    Answer {
        answer: Answer,
    },
    /// None while the process is still running.
    Exit {
        code: Option<i64>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "answer", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Answer {
    Applied,
    /// Proven not applied. The sequence is still consumed.
    Refused {
        reason: Refusal,
    },
    /// Possibly partly applied: the stream failed or the session closed
    /// while the provider applied it.
    Uncertain,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Refusal {
    StdinClosed,
    NoTerminal,
    NoVerifiedPid,
    Exited,
}

impl Refusal {
    pub(super) fn message(self) -> &'static str {
        match self {
            Self::StdinClosed => "exec stdin is closed",
            Self::NoTerminal => "exec process has no pseudo-terminal",
            Self::NoVerifiedPid => "exec signalling requires /bin/sh and a verified container PID",
            Self::Exited => "exec process has exited",
        }
    }
}

impl SessionRequest {
    pub(super) fn encode(call: SessionCall) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(&Self { format: 1, call })?)
    }

    /// Decode a bounded call before any session effect.
    pub(super) fn decode(
        payload: &[u8],
        max_body_bytes: usize,
        max_wait_ms: u64,
    ) -> Result<SessionCall> {
        ensure!(
            payload.len() <= max_body_bytes.div_ceil(3) * 4 + 1024,
            "session call exceeds bound"
        );
        let request: Self = serde_json::from_slice(payload)?;
        ensure!(request.format == 1, "invalid session call format");
        match &request.call {
            SessionCall::Read {
                max_bytes, wait_ms, ..
            } => ensure!(
                (1..=max_body_bytes as u64).contains(&u64::from(*max_bytes))
                    && u64::from(*wait_ms) <= max_wait_ms,
                "session read exceeds bound"
            ),
            SessionCall::Wait { wait_ms } => ensure!(
                u64::from(*wait_ms) <= max_wait_ms,
                "session wait exceeds bound"
            ),
            SessionCall::Control { sequence, control } => {
                ensure!(*sequence != 0, "session sequences start at one");
                match control {
                    Control::Write { data } => ensure!(
                        !data.is_empty()
                            && data.len() <= max_body_bytes.div_ceil(3) * 4
                            && STANDARD.decode(data)?.len() <= max_body_bytes,
                        "session write exceeds bound"
                    ),
                    Control::Resize { cols, rows } => {
                        cellar::sdk::containers::TerminalSize::new(*cols, *rows)?;
                    }
                    Control::Signal { signal } => {
                        ensure!((1..=64).contains(signal), "invalid exec signal")
                    }
                    Control::CloseStdin | Control::Close => {}
                }
            }
            SessionCall::Renew => {}
        }
        Ok(request.call)
    }
}

impl SessionReply {
    pub(super) fn encode(result: SessionResult) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(&Self { format: 1, result })?)
    }

    pub(super) fn decode(bytes: &[u8]) -> Result<SessionResult> {
        let reply: Self = serde_json::from_slice(bytes)?;
        ensure!(reply.format == 1, "invalid session reply format");
        Ok(reply.result)
    }
}
