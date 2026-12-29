// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Byte transport for the invocation that opened a provider relay. A write
//! completes after the provider acknowledges its sequence, so the invocation
//! owns the actual send instead of handing off bytes to a background pump.
use super::{
    leased_relay::{Endpoint, RelayLimits},
    protocol::{self, Control, OutputStream, SessionCall, SessionResult},
    ControllerEndpoint, SessionFailure,
};
use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use bytes::Bytes;
use cellule::sdk::{containers::ExecutionClaim, HandlerFuture};
use serde_json::Value;
use std::{
    io,
    pin::Pin,
    sync::Arc,
    task::{ready, Context, Poll},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

pub(super) struct PortStream {
    endpoint: Endpoint,
    limits: RelayLimits,
    offset: u64,
    readable: Bytes,
    reading: Option<HandlerFuture<SessionResult>>,
    eof: bool,
    sequence: Option<u64>,
    writing: Option<PendingWrite>,
    half_closed: bool,
}

struct PendingWrite {
    control: Control,
    sequence: u64,
    reply: HandlerFuture<()>,
}

impl PortStream {
    pub(super) fn new(
        controller: Arc<dyn ControllerEndpoint>,
        claim: ExecutionClaim,
        opening: [u8; 16],
        head: &Value,
        max_bytes: usize,
    ) -> Result<Self> {
        ensure!(
            head["id"] == protocol::hex_digest(&opening) && head.get("lease_token").is_none(),
            "invalid invocation relay identity"
        );
        let limits = RelayLimits::new(controller.as_ref(), max_bytes)?;
        Ok(Self {
            endpoint: Endpoint::invocation(controller, claim, opening),
            limits,
            offset: 0,
            readable: Bytes::new(),
            reading: None,
            eof: false,
            sequence: Some(1),
            writing: None,
            half_closed: false,
        })
    }

    fn poll_control(&mut self, cx: &mut Context<'_>, control: Control) -> Poll<io::Result<()>> {
        if self.writing.is_none() {
            // Until this exact request settles the sequence cannot be used
            // for anything else, including a close from Drop.
            let sequence = self
                .sequence
                .take()
                .ok_or_else(|| io::Error::other("relay write outcome unknown"))?;
            let endpoint = self.endpoint.clone();
            let request = control.clone();
            self.writing = Some(PendingWrite {
                control: control.clone(),
                sequence,
                reply: Box::pin(async move { endpoint.control(sequence, request).await }),
            });
        }
        let pending = self.writing.as_mut().expect("pending relay write");
        if pending.control != control {
            return Poll::Ready(Err(io::Error::other("relay write changed while pending")));
        }
        let result = ready!(pending.reply.as_mut().poll(cx));
        let sequence = pending.sequence;
        self.writing = None;
        result.map_err(io::Error::other)?;
        self.sequence = sequence.checked_add(1);
        Poll::Ready(Ok(()))
    }
}

impl AsyncRead for PortStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let stream = self.get_mut();
        if stream.eof || buffer.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if stream.readable.is_empty() {
            let pending = stream.reading.get_or_insert_with(|| {
                let endpoint = stream.endpoint.clone();
                let request = SessionCall::Read {
                    stream: OutputStream::Stdout,
                    offset: stream.offset,
                    max_bytes: stream.limits.read_max,
                    wait_ms: stream.limits.wait_ms,
                };
                Box::pin(async move { endpoint.call(request).await })
            });
            let result = ready!(pending.as_mut().poll(cx));
            stream.reading = None;
            let (data, eof) = match result.map_err(io::Error::other)? {
                SessionResult::Output { data, eof } => (data, eof),
                SessionResult::Released { .. } => {
                    return Poll::Ready(Err(io::Error::other(SessionFailure::Released)))
                }
                _ => return Poll::Ready(Err(io::Error::other(SessionFailure::Failed))),
            };
            let bytes = STANDARD.decode(data).map_err(io::Error::other)?;
            if bytes.len() > stream.limits.read_max as usize || (eof && !bytes.is_empty()) {
                return Poll::Ready(Err(io::Error::other("invalid relay read result")));
            }
            if bytes.is_empty() {
                stream.eof = eof;
                if eof {
                    return Poll::Ready(Ok(()));
                }
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            stream.offset = stream
                .offset
                .checked_add(bytes.len() as u64)
                .context("relay offset exhausted")
                .map_err(io::Error::other)?;
            stream.readable = bytes.into();
        }
        let length = stream.readable.len().min(buffer.remaining());
        buffer.put_slice(&stream.readable.split_to(length));
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for PortStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let stream = self.get_mut();
        if stream.half_closed {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "relay write half is closed",
            )));
        }
        let length = bytes.len().min(stream.limits.write_max);
        if length != 0 {
            ready!(stream.poll_control(
                cx,
                Control::Write {
                    data: STANDARD.encode(&bytes[..length])
                }
            ))?;
        }
        Poll::Ready(Ok(length))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        // A completed provider write already includes its flush. A write
        // abandoned mid-poll cannot be acknowledged here.
        if self.sequence.is_none() {
            return Poll::Ready(Err(io::Error::other("relay write outcome unknown")));
        }
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let stream = self.get_mut();
        if !stream.half_closed {
            ready!(stream.poll_control(cx, Control::CloseStdin))?;
            stream.half_closed = true;
        }
        Poll::Ready(Ok(()))
    }
}

impl Drop for PortStream {
    fn drop(&mut self) {
        if let Some(sequence) = self.sequence {
            let endpoint = self.endpoint.clone();
            let _ = cellule::asyncrt::try_spawn(async move {
                endpoint.control(sequence, Control::Close).await
            });
        }
    }
}
