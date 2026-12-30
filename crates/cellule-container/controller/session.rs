// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Host handle for one provider process session. The provider owns the
//! streams; this handle keeps the read offsets and the control sequence, and
//! retries a lost reply only with the same offset or sequence.
use super::{
    protocol::{
        Answer, Control, OutputStream, SessionCall, SessionReply, SessionRequest, SessionResult,
    },
    ControllerEndpoint,
};
use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellule::sdk::{consensus::CommandFailure, containers::*, Context};
use serde_json::Value;
use std::{sync::Arc, time::Duration};
use tokio::sync::Mutex;

/// Longest single provider wait, well inside the controller and transport
/// budgets. A handle repeats waits until its opening deadline.
const POLL_MS: u64 = 1000;
const RETRY_MS: u64 = 50;

/// A typed session failure that no retry can resolve.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionFailure {
    /// The provider released the requested output from its bounded window.
    Released,
    /// The provider lost the stream; its later bytes are unknown.
    Failed,
    /// A control call's delivery is unknown and its session can no longer
    /// answer. The handle refuses later control calls; nothing is resent.
    Ambiguous,
}

impl std::fmt::Display for SessionFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Released => "provider session output was released from its window",
            Self::Failed => "provider session lost its output stream",
            Self::Ambiguous => {
                "provider session call outcome is unknown; the handle refuses further controls"
            }
        })
    }
}

impl std::error::Error for SessionFailure {}

#[derive(Default)]
struct Cursor {
    offset: u64,
    eof: bool,
}

struct Sequence {
    next: u64,
    ambiguous: bool,
}

pub(super) struct ControllerSession {
    controller: Arc<dyn ControllerEndpoint>,
    grant: ExecutionGrant,
    opening: ExecutionOperation,
    info: ExecInfo,
    read_bytes: usize,
    write_bytes: usize,
    wait_ms: u64,
    stdout: Arc<Mutex<Cursor>>,
    stderr: Arc<Mutex<Cursor>>,
    control: Arc<Mutex<Sequence>>,
}

impl ControllerSession {
    /// `grant` must already have released lifecycle admission: a session
    /// must not hold the binding's lifecycle while the application uses it.
    pub(super) fn new(
        controller: Arc<dyn ControllerEndpoint>,
        grant: ExecutionGrant,
        opening: ExecutionOperation,
        value: &Value,
        max_bytes: usize,
    ) -> Result<Self> {
        ensure!(
            value["session"]
                .as_str()
                .is_some_and(|id| id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit())),
            "invalid provider session identity"
        );
        let pid = match &value["pid"] {
            Value::Null => None,
            pid => Some(
                pid.as_u64()
                    .and_then(|pid| u32::try_from(pid).ok())
                    .filter(|pid| (2..=i32::MAX as u32).contains(pid))
                    .context("invalid process namespace PID")?,
            ),
        };
        let is_pty = value["terminal"]
            .as_bool()
            .context("invalid provider session terminal")?;
        // Encoded calls and replies must fit the controller's own bounds.
        let limits = controller.limits();
        let fits = |bound: usize| bound.saturating_sub(256) / 4 * 3;
        let read_bytes = max_bytes.min(fits(limits.max_result_bytes));
        let write_bytes = max_bytes.min(fits(limits.max_payload_bytes));
        ensure!(
            read_bytes > 0 && write_bytes > 0,
            "controller bounds cannot carry provider session bytes"
        );
        let wait_ms = POLL_MS.min(limits.operation_timeout_ms / 2).max(1);
        Ok(Self {
            controller,
            grant,
            opening,
            info: ExecInfo { pid, is_pty },
            read_bytes,
            write_bytes,
            wait_ms,
            stdout: Arc::default(),
            stderr: Arc::default(),
            control: Arc::new(Mutex::new(Sequence {
                next: 1,
                ambiguous: false,
            })),
        })
    }

    fn read<'a>(&'a self, context: &'a Context, stream: OutputStream) -> PreparedContainerCall<'a> {
        let cursor = match stream {
            OutputStream::Stdout => self.stdout.clone(),
            OutputStream::Stderr => self.stderr.clone(),
        };
        Box::new(move || {
            Box::pin(async move {
                // One reader per stream: each read starts at the previous end.
                let mut cursor = cursor.lock_owned().await;
                if cursor.eof {
                    return Ok(ContainerReply::Bytes(Vec::new()));
                }
                let call = SessionCall::Read {
                    stream,
                    offset: cursor.offset,
                    max_bytes: u32::try_from(self.read_bytes)?,
                    wait_ms: u32::try_from(self.wait_ms)?,
                };
                let controller = self.controller.clone();
                let opening = self.opening.clone();
                let max_bytes = self.read_bytes;
                let (data, eof) = self
                    .grant
                    .observe(context, move |claim| async move {
                        let payload = SessionRequest::encode(call)?;
                        loop {
                            match observe(&controller, &claim, &opening, &payload).await? {
                                SessionResult::Output { data, eof } => {
                                    let data = STANDARD.decode(data)?;
                                    ensure!(
                                        data.len() <= max_bytes && (data.is_empty() || !eof),
                                        "invalid provider session output"
                                    );
                                    if !data.is_empty() || eof {
                                        return Ok((data, eof));
                                    }
                                }
                                SessionResult::Released { .. } => {
                                    anyhow::bail!(SessionFailure::Released)
                                }
                                SessionResult::Failed => anyhow::bail!(SessionFailure::Failed),
                                _ => anyhow::bail!("invalid provider session output"),
                            }
                        }
                    })
                    .await?;
                cursor.offset = cursor
                    .offset
                    .checked_add(u64::try_from(data.len())?)
                    .context("session offset overflow")?;
                cursor.eof = eof;
                Ok(ContainerReply::Bytes(data))
            })
        })
    }

    fn wait<'a>(&'a self, context: &'a Context) -> PreparedContainerCall<'a> {
        Box::new(move || {
            Box::pin(async move {
                let controller = self.controller.clone();
                let opening = self.opening.clone();
                let payload = SessionRequest::encode(SessionCall::Wait {
                    wait_ms: u32::try_from(self.wait_ms)?,
                })?;
                let code = self
                    .grant
                    .observe(context, move |claim| async move {
                        loop {
                            match observe(&controller, &claim, &opening, &payload).await? {
                                SessionResult::Exit { code: Some(code) } => return Ok(code),
                                SessionResult::Exit { code: None } => {}
                                _ => anyhow::bail!("invalid provider session exit"),
                            }
                        }
                    })
                    .await?;
                Ok(ContainerReply::Exited(code))
            })
        })
    }

    /// Apply controls in order, one sequence each. A write larger than one
    /// call is split; a failure mid-way leaves the earlier chunks applied.
    fn control<'a>(
        &'a self,
        context: &'a Context,
        controls: Vec<Control>,
    ) -> PreparedContainerCall<'a> {
        let sequence = self.control.clone();
        Box::new(move || {
            Box::pin(async move {
                let mut sequence = sequence.lock_owned().await;
                ensure!(!sequence.ambiguous, SessionFailure::Ambiguous);
                let controller = self.controller.clone();
                let opening = self.opening.clone();
                // The sequence state moves into the provider I/O, so each
                // answer is recorded before any later local check can fail.
                self.grant
                    .dispatch(context, move |claim| async move {
                        for control in controls {
                            let number = sequence.next;
                            // Stays set if this future is dropped mid-call:
                            // delivery is then unknown, and no later call may
                            // reuse or skip this sequence.
                            sequence.ambiguous = true;
                            let answer = apply(&controller, &claim, &opening, number, control)
                                .await
                                .inspect_err(|error| {
                                    // A definite refusal precedes application:
                                    // the sequence remains available.
                                    if error.downcast_ref::<SessionFailure>().is_none() {
                                        sequence.ambiguous = false;
                                    }
                                })?;
                            sequence.next = number
                                .checked_add(1)
                                .context("session sequence exhausted")?;
                            match answer {
                                Answer::Applied => sequence.ambiguous = false,
                                Answer::Refused { reason } => {
                                    sequence.ambiguous = false;
                                    anyhow::bail!(reason.message());
                                }
                                Answer::Uncertain => anyhow::bail!(SessionFailure::Ambiguous),
                            }
                        }
                        Ok(ContainerReply::Done)
                    })
                    .await
            })
        })
    }
}

/// Unknown outcomes and Busy are retried; every other failure is definite.
fn retryable(error: &anyhow::Error) -> Option<bool> {
    match error.downcast_ref::<ExecutionControllerFailure>() {
        Some(ExecutionControllerFailure::Busy) => Some(false),
        Some(ExecutionControllerFailure::UnknownOperation) => Some(true),
        Some(_) => None,
        None if error.downcast_ref::<CommandFailure>().is_some() => None,
        None => Some(true),
    }
}

fn expired(opening: &ExecutionOperation) -> Result<bool> {
    Ok(u64::try_from(cellule::asyncrt::wall_ms())? >= opening.expires_unix_ms)
}

/// Observations are free to repeat with the same offset until custody ends.
async fn observe(
    controller: &Arc<dyn ControllerEndpoint>,
    claim: &ExecutionClaim,
    opening: &ExecutionOperation,
    payload: &[u8],
) -> Result<SessionResult> {
    loop {
        ensure!(!expired(opening)?, ExecutionControllerFailure::StaleClaim);
        match controller
            .clone()
            .session(claim.clone(), opening.id, payload.to_vec())
            .await
        {
            Ok(bytes) => return SessionReply::decode(&bytes),
            Err(error) if retryable(&error).is_some() => {
                cellule::asyncrt::sleep(Duration::from_millis(RETRY_MS)).await
            }
            Err(error) => return Err(error),
        }
    }
}

/// Retry only with the same sequence. Once any attempt's outcome is unknown,
/// losing the session makes the call ambiguous rather than refused.
async fn apply(
    controller: &Arc<dyn ControllerEndpoint>,
    claim: &ExecutionClaim,
    opening: &ExecutionOperation,
    sequence: u64,
    control: Control,
) -> Result<Answer> {
    let payload = SessionRequest::encode(SessionCall::Control { sequence, control })?;
    let mut uncertain = false;
    loop {
        if expired(opening)? {
            anyhow::bail!(if uncertain {
                SessionFailure::Ambiguous.into()
            } else {
                anyhow::Error::from(ExecutionControllerFailure::StaleClaim)
            });
        }
        match controller
            .clone()
            .session(claim.clone(), opening.id, payload.clone())
            .await
        {
            Ok(bytes) => {
                return match SessionReply::decode(&bytes)? {
                    SessionResult::Answer { answer } => Ok(answer),
                    _ => Err(SessionFailure::Ambiguous.into()),
                }
            }
            Err(error) => match retryable(&error) {
                Some(unknown) => {
                    uncertain |= unknown;
                    cellule::asyncrt::sleep(Duration::from_millis(RETRY_MS)).await
                }
                None if uncertain => return Err(SessionFailure::Ambiguous.into()),
                None => return Err(error),
            },
        }
    }
}

impl ContainerSession for ControllerSession {
    fn info(&self) -> ExecInfo {
        self.info.clone()
    }

    fn prepare<'a>(
        &'a self,
        context: &'a Context,
        request: ContainerSessionRequest,
    ) -> Result<PreparedContainerCall<'a>> {
        // The exact opening invocation, its unchanged binding checkpoint and
        // current claim row; the provider separately checks the claim.
        self.grant.check(context)?;
        Ok(match request {
            ContainerSessionRequest::ReadStdout => self.read(context, OutputStream::Stdout),
            ContainerSessionRequest::ReadStderr => self.read(context, OutputStream::Stderr),
            ContainerSessionRequest::Wait => self.wait(context),
            ContainerSessionRequest::Write(bytes) => self.control(
                context,
                bytes
                    .chunks(self.write_bytes)
                    .map(|chunk| Control::Write {
                        data: STANDARD.encode(chunk),
                    })
                    .collect(),
            ),
            ContainerSessionRequest::CloseStdin => self.control(context, vec![Control::CloseStdin]),
            ContainerSessionRequest::Resize(size) => self.control(
                context,
                vec![Control::Resize {
                    cols: size.cols(),
                    rows: size.rows(),
                }],
            ),
            ContainerSessionRequest::Kill(signal) => {
                ensure!(
                    self.info.pid.is_some(),
                    CommandFailure::UnsupportedCapability
                );
                self.control(context, vec![Control::Signal { signal }])
            }
        })
    }
}
