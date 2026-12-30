// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Server-sent events delivered by the ingress node's shared-session owner.

use crate::application::{consensus::CommandFailure, websocket_shared, Context};
use crate::engine_api::{HttpChunkStream, HttpResponse, HttpResponseWebSocket, SharedWebSocket};
use crate::ws_registry::WsOut;
use anyhow::{ensure, Result};

// The replicated session metadata distinguishes an SSE response from a
// WebSocket. A WebSocket subprotocol cannot negotiate this reserved value.
pub(crate) const PROTOCOL: &str = "text/event-stream";
const LEASE_POLL_MS: u64 = 1_000;

/// A shared cell's one-way HTTP session. Sending requires the cell's current
/// invocation context. Every event is delivered behind that invocation's
/// durability proof, including events from invocations after the opening.
pub struct SseSession {
    id: u64,
    cell: [u8; 32],
}

impl SseSession {
    pub fn id(&self) -> u64 {
        self.id
    }

    /// Send one UTF-8 message event. Each input line becomes a data field.
    pub fn send(&self, context: &Context, data: &str) -> Result<()> {
        self.check(context)?;
        websocket_shared::stage(context, self.id, WsOut::Text(encode(data)?))
    }

    /// End the stream after the current invocation proves its writes.
    pub fn close(&self, context: &Context) -> Result<()> {
        self.check(context)?;
        websocket_shared::stage(context, self.id, WsOut::Close(1000, String::new()))
    }

    fn check(&self, context: &Context) -> Result<()> {
        ensure!(
            websocket_shared::scope(context)?.cell == self.cell,
            CommandFailure::UnsupportedCapability
        );
        ensure!(
            websocket_shared::load(context, self.id)?.is_some_and(|row| row.protocol == PROTOCOL),
            CommandFailure::Unavailable
        );
        Ok(())
    }
}

impl Context {
    /// Open a long-lived event stream from a shared cell enabled with
    /// `RaftClass::cell_sse`. Return the response from a GET with an
    /// explicit `Accept: text/event-stream` media type. The opening receipt
    /// retains only the session identity and headers. The ingress process owns
    /// the bounded transport once that receipt is proven.
    pub fn open_sse(&self, tags: Vec<String>) -> Result<(SseSession, HttpResponse)> {
        let cell = websocket_shared::scope(self)?.cell;
        let id = websocket_shared::new_id(self)?;
        websocket_shared::accept_sse(self, id, tags)?;
        let response = HttpResponse {
            status: 200,
            body: Vec::new(),
            stream: None,
            headers: vec![
                ("content-type".into(), PROTOCOL.into()),
                ("cache-control".into(), "no-cache, no-transform".into()),
            ],
            websocket: Some(HttpResponseWebSocket::Shared(Box::new(
                SharedWebSocket::accepted(id),
            ))),
            write_position: None,
            observed_position: None,
        };
        Ok((SseSession { id, cell }, response))
    }

    /// Recover an existing stream handle in a later invocation of this cell.
    pub fn sse_session(&self, id: u64) -> Result<SseSession> {
        let session = SseSession {
            id,
            cell: websocket_shared::scope(self)?.cell,
        };
        session.check(self)?;
        Ok(session)
    }

    /// List the cell's live SSE sessions, optionally matching a tag.
    pub fn sse_sessions(&self, tag: Option<&str>) -> Result<Vec<SseSession>> {
        let cell = websocket_shared::scope(self)?.cell;
        Ok(websocket_shared::list(self, tag)?
            .into_iter()
            .filter(|row| row.protocol == PROTOCOL)
            .map(|row| SseSession { id: row.id, cell })
            .collect())
    }
}

fn encode(data: &str) -> Result<String> {
    let limit = crate::ws_shared::MAX_BATCH_BYTES;
    ensure!(data.len() < limit, CommandFailure::Overloaded);
    let normalized = data.replace("\r\n", "\n").replace('\r', "\n");
    let mut frame = String::new();
    for line in normalized.split('\n') {
        ensure!(
            frame.len() + line.len() + b"data: \n\n".len() <= limit,
            CommandFailure::Overloaded
        );
        frame.push_str("data: ");
        frame.push_str(line);
        frame.push('\n');
    }
    frame.push('\n');
    Ok(frame)
}

pub(crate) fn body(
    transport: crate::ws_shared::Claimed,
    domain: crate::asyncrt::DomainToken,
) -> HttpChunkStream {
    Box::pin(futures_util::stream::unfold(
        (transport, domain),
        |(mut transport, domain)| async move {
            let sessions = transport.sessions();
            loop {
                let now = domain.mono_ms().ok()?;
                if sessions.sse_draining.is_cancelled() || sessions.lapsed_at(&transport.key, now) {
                    return None;
                }
                let poll = domain.sleep_until(now.checked_add(LEASE_POLL_MS)?).ok()?;
                let frame = crate::asyncrt::select! {
                    frame = transport.frames.recv() => frame,
                    _ = sessions.sse_draining.cancelled() => return None,
                    _ = poll => continue,
                };
                return match frame {
                    Some(WsOut::Text(frame)) => Some((Ok(frame.into_bytes()), (transport, domain))),
                    _ => None,
                };
            }
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn data_cannot_insert_event_fields_or_terminate_an_event() -> Result<()> {
        assert_eq!(
            encode("intro\r\nid: forged\r\n\rretry: 0\n")?,
            "data: intro\ndata: id: forged\ndata: \ndata: retry: 0\ndata: \n\n"
        );
        assert!(encode(&"\n".repeat(crate::ws_shared::MAX_BATCH_BYTES / 2)).is_err());
        Ok(())
    }
}
