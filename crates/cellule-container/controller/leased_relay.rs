// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The released WebSocket owner's byte transport over a leased provider relay.
use super::{
    protocol::{
        Answer, Control, OutputStream, SessionCall, SessionReply, SessionRequest, SessionResult,
    },
    ControllerEndpoint, SessionFailure,
};
use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellule::sdk::{
    containers::{ContainerPortRelay, ExecutionClaim, ExecutionControllerFailure},
    HandlerFuture,
};
use serde_json::Value;
use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, DuplexStream};

const RETRY: Duration = Duration::from_millis(50);
const RENEW: Duration = Duration::from_secs(10);

#[derive(Clone)]
pub(super) struct Endpoint {
    controller: Arc<dyn ControllerEndpoint>,
    claim: ExecutionClaim,
    opening: [u8; 16],
    token: Option<[u8; 32]>,
}

impl Endpoint {
    pub(super) fn invocation(
        controller: Arc<dyn ControllerEndpoint>,
        claim: ExecutionClaim,
        opening: [u8; 16],
    ) -> Self {
        Self {
            controller,
            claim,
            opening,
            token: None,
        }
    }

    pub(super) async fn call(&self, call: SessionCall) -> Result<SessionResult> {
        let payload = SessionRequest::encode(call)?;
        cellule::asyncrt::timeout(RENEW, async {
            loop {
                let controller = self.controller.clone();
                let claim = self.claim.clone();
                let reply = match self.token {
                    Some(token) => {
                        controller.leased_session(claim, self.opening, token, payload.clone())
                    }
                    None => controller.session(claim, self.opening, payload.clone()),
                };
                match reply.await {
                    Ok(bytes) => return SessionReply::decode(&bytes),
                    Err(error)
                        if matches!(
                            error.downcast_ref::<ExecutionControllerFailure>(),
                            Some(
                                ExecutionControllerFailure::Busy
                                    | ExecutionControllerFailure::UnknownOperation
                                    | ExecutionControllerFailure::RecoveryPending
                            )
                        ) =>
                    {
                        cellule::asyncrt::sleep(RETRY).await;
                    }
                    Err(error) => return Err(error),
                }
            }
        })
        .await
        .context(SessionFailure::Ambiguous)?
    }

    pub(super) async fn control(&self, sequence: u64, control: Control) -> Result<()> {
        let result = self
            .call(SessionCall::Control { sequence, control })
            .await?;
        match result {
            SessionResult::Answer {
                answer: Answer::Applied,
            } => Ok(()),
            SessionResult::Answer {
                answer: Answer::Refused { reason },
            } => anyhow::bail!(reason.message()),
            _ => anyhow::bail!(SessionFailure::Ambiguous),
        }
    }
}

pub(super) struct RelayLimits {
    pub read_max: u32,
    pub write_max: usize,
    pub wait_ms: u32,
}

impl RelayLimits {
    pub(super) fn new(controller: &dyn ControllerEndpoint, max_bytes: usize) -> Result<Self> {
        let limits = controller.limits();
        let fits = |bound: usize| bound.saturating_sub(256) / 4 * 3;
        let read_max = u32::try_from(max_bytes.min(fits(limits.max_result_bytes)))?;
        let write_max = max_bytes.min(fits(limits.max_payload_bytes));
        ensure!(
            read_max != 0 && write_max != 0,
            "controller cannot carry relay bytes"
        );
        Ok(Self {
            read_max,
            write_max,
            wait_ms: u32::try_from((limits.operation_timeout_ms / 2).clamp(1, 1000))?,
        })
    }
}

pub(super) struct Relay {
    endpoint: Endpoint,
    read_max: u32,
    write_max: usize,
    wait_ms: u32,
    /// Zero while a write can still be in flight. Such a relay falls back to
    /// lease expiry instead of sending a close with an unproven sequence.
    next: AtomicU64,
}

impl Relay {
    pub fn new(
        controller: Arc<dyn ControllerEndpoint>,
        claim: ExecutionClaim,
        opening: [u8; 16],
        head: &Value,
        max_bytes: usize,
    ) -> Result<Self> {
        ensure!(
            head["id"] == super::protocol::hex_digest(&opening),
            "invalid relay opening identity"
        );
        let mut token = [0; 32];
        let encoded = crate::values::field(head, "lease_token")?.as_bytes();
        ensure!(
            encoded.len() == token.len() * 2,
            "invalid relay token length"
        );
        let (pairs, _) = encoded.as_chunks::<2>();
        for (byte, pair) in token.iter_mut().zip(pairs) {
            *byte = u8::from_str_radix(std::str::from_utf8(pair)?, 16)
                .context("invalid relay token")?;
        }
        let limits = RelayLimits::new(controller.as_ref(), max_bytes)?;
        Ok(Self {
            endpoint: Endpoint {
                controller,
                claim,
                opening,
                token: Some(token),
            },
            read_max: limits.read_max,
            write_max: limits.write_max,
            wait_ms: limits.wait_ms,
            next: AtomicU64::new(1),
        })
    }

    async fn bridge(&self, pipe: DuplexStream) -> Result<()> {
        let (mut reader, mut writer) = tokio::io::split(pipe);
        let outgoing = async {
            let mut buf = vec![0; self.write_max];
            loop {
                let size = reader.read(&mut buf).await?;
                if size == 0 {
                    return Ok::<_, anyhow::Error>(());
                }
                let sequence = self.next.swap(0, Ordering::AcqRel);
                self.endpoint
                    .control(
                        sequence,
                        Control::Write {
                            data: STANDARD.encode(&buf[..size]),
                        },
                    )
                    .await?;
                self.next.store(
                    sequence
                        .checked_add(1)
                        .context("relay sequence exhausted")?,
                    Ordering::Release,
                );
            }
        };
        let incoming = async {
            let mut offset = 0u64;
            loop {
                match self
                    .endpoint
                    .call(SessionCall::Read {
                        stream: OutputStream::Stdout,
                        offset,
                        max_bytes: self.read_max,
                        wait_ms: self.wait_ms,
                    })
                    .await?
                {
                    SessionResult::Output { data, eof } => {
                        let bytes = STANDARD.decode(data)?;
                        ensure!(
                            bytes.len() <= self.read_max as usize && (!eof || bytes.is_empty()),
                            "invalid relay read result"
                        );
                        writer.write_all(&bytes).await?;
                        if eof {
                            writer.shutdown().await?;
                            return Ok(());
                        }
                        offset = offset
                            .checked_add(bytes.len() as u64)
                            .context("relay offset exhausted")?;
                    }
                    SessionResult::Released { .. } => anyhow::bail!(SessionFailure::Released),
                    _ => anyhow::bail!(SessionFailure::Failed),
                }
            }
        };
        let renew = async {
            loop {
                cellule::asyncrt::sleep(RENEW).await;
                ensure!(
                    matches!(
                        self.endpoint.call(SessionCall::Renew).await?,
                        SessionResult::Renewed
                    ),
                    "invalid relay renewal result"
                );
            }
        };
        cellule::asyncrt::select! {
            result = incoming => result,
            result = outgoing => result,
            result = renew => result,
        }
    }
}

impl ContainerPortRelay for Relay {
    fn run(self: Box<Self>, pipe: DuplexStream) -> HandlerFuture<()> {
        Box::pin(async move { self.bridge(pipe).await })
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        let sequence = self.next.load(Ordering::Acquire);
        if sequence != 0 {
            let endpoint = self.endpoint.clone();
            let _ = cellule::asyncrt::try_spawn(async move {
                endpoint.control(sequence, Control::Close).await
            });
        }
    }
}
