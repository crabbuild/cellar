// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Inbound events of shared-group WebSocket sessions. Each frame or close is
//! one framework command for the cell's leader. Its token proves that the
//! session's owner process, not application code, submitted the event. A
//! lease event names no session: it only runs the cell's lease work early.

use super::CommandFailure;
use crate::engine_api::RpcData;
use crate::ws_registry::WsIn;
use anyhow::{ensure, Context as _, Result};
use sha2::{Digest as _, Sha256};
use std::sync::Arc;

pub(crate) const OPERATION: &str = "__cellar_websocket";
const EVENT: &[u8] = b"CWSE\x01\x02";
/// The handler received the event.
pub(crate) const DELIVERED: u8 = 1;
/// The session is not live or the token does not match; nothing ran.
pub(crate) const REVOKED: u8 = 0;

const TEXT: u8 = 1;
const BINARY: u8 = 2;
const CLOSE: u8 = 3;
const OPEN: u8 = 4;
const LEASE: u8 = 5;

pub(crate) enum Event {
    /// A dialed session's open, with the negotiated subprotocol.
    Open {
        protocol: String,
    },
    Message(WsIn),
    Close {
        code: u16,
        reason: String,
        clean: bool,
    },
    /// The cell's leader process saw a possible owner loss: run the cell's
    /// lease work now. A forged lease event can only run a lease early.
    Lease,
}

/// A decoded event. Its ingress nonce only makes each submitted input unique.
pub(crate) struct Request {
    pub session: u64,
    pub token: [u8; 32],
    /// The owner's latest auto-response time for this session.
    pub auto_response_at: Option<f64>,
    pub event: Event,
}

impl Request {
    /// The session-free event that wakes a cell's lease work.
    pub(crate) fn lease() -> Self {
        Self {
            session: 0,
            token: [0; 32],
            auto_response_at: None,
            event: Event::Lease,
        }
    }

    /// Whether this event's identity fields fit its kind: a lease names no
    /// session, token or time, and every other event names a session.
    fn well_formed(&self) -> bool {
        match self.event {
            Event::Lease => {
                self.session == 0 && self.token == [0; 32] && self.auto_response_at.is_none()
            }
            _ => self.session != 0,
        }
    }
}

/// Submit one event to the cell that `route` addresses, as one framework
/// command under the original operation deadline. A session's events share
/// its ingress cursor, so consecutive frames reuse the previous receipt's
/// sequence hint.
pub(crate) async fn submit(
    route: &crate::ws_shared::Route,
    cursor: Option<Arc<super::ingress_cursor::Cursor>>,
    request: Request,
) -> Result<u8> {
    let services = crate::asyncrt::services();
    let deadline = crate::asyncrt::mono_ms()
        .checked_add(services.operation_deadline_ms()?)
        .ok_or(CommandFailure::Unavailable)?;
    let owner = services.raft_lifecycle().application_service()?;
    // Admission charges the event's own bytes; the bounded copy is released
    // with the reservation when the command completes.
    let charged = match &request.event {
        Event::Message(WsIn::Text(text)) => bytes::Bytes::copy_from_slice(text.as_bytes()),
        Event::Message(WsIn::Binary(data)) => bytes::Bytes::copy_from_slice(data),
        Event::Close { reason, .. } => bytes::Bytes::copy_from_slice(reason.as_bytes()),
        Event::Open { protocol } => bytes::Bytes::copy_from_slice(protocol.as_bytes()),
        Event::Lease => bytes::Bytes::new(),
    };
    let admitted = services
        .admit_outbound_rpc(
            &route.scope,
            route.name.as_deref(),
            OPERATION,
            &RpcData::Structured(charged),
        )
        .ok_or_else(|| {
            if services.accepts_work() {
                CommandFailure::Overloaded
            } else {
                CommandFailure::Unavailable
            }
        })?;
    let mut call_scope = crate::host_rpc::CallScope::default();
    call_scope.ingress_cursor = cursor;
    owner
        .websocket_event(
            admitted,
            call_scope.with_deadline(deadline),
            deadline,
            route.configuration,
            request,
        )
        .await
}

/// The buffered refusal for an upgrade whose transport was never installed,
/// because its open was not released to this ingress.
pub(crate) fn upgrade_unavailable() -> crate::engine_api::HttpResponse {
    crate::engine_api::HttpResponse {
        status: 503,
        headers: vec![
            ("content-type".into(), "text/plain; charset=utf-8".into()),
            ("retry-after".into(), "1".into()),
        ],
        body: b"WebSocket upgrade could not be completed; retry".to_vec(),
        stream: None,
        websocket: None,
        write_position: None,
        observed_position: None,
    }
}

/// The framework-owned contract digest of the event command.
pub(crate) fn digest() -> [u8; 32] {
    Sha256::digest(b"cellar-shared-websocket-events-1").into()
}

pub(crate) fn encode(nonce: [u8; 16], request: &Request, limit: usize) -> Result<Vec<u8>> {
    ensure!(request.well_formed(), "invalid shared WebSocket session");
    let Request {
        session,
        token,
        auto_response_at,
        event,
    } = request;
    let mut output = Vec::with_capacity(EVENT.len() + 66);
    output.extend_from_slice(EVENT);
    output.extend_from_slice(&nonce);
    output.extend_from_slice(&session.to_be_bytes());
    output.extend_from_slice(token);
    match auto_response_at {
        Some(at) => {
            ensure!(at.is_finite(), "invalid WebSocket auto-response time");
            output.push(1);
            output.extend_from_slice(&at.to_bits().to_be_bytes());
        }
        None => output.push(0),
    }
    match event {
        Event::Open { protocol } => {
            crate::storage::websocket_sessions::validate_protocol(protocol)?;
            output.push(OPEN);
            output.extend_from_slice(protocol.as_bytes());
        }
        Event::Message(WsIn::Text(text)) => {
            output.push(TEXT);
            output.extend_from_slice(text.as_bytes());
        }
        Event::Message(WsIn::Binary(bytes)) => {
            output.push(BINARY);
            output.extend_from_slice(bytes);
        }
        Event::Close {
            code,
            reason,
            clean,
        } => {
            ensure!(
                reason.len() <= 123,
                "WebSocket close reason must not exceed 123 bytes"
            );
            output.push(CLOSE);
            output.extend_from_slice(&code.to_be_bytes());
            output.push(u8::from(*clean));
            output.extend_from_slice(reason.as_bytes());
        }
        Event::Lease => output.push(LEASE),
    }
    ensure!(output.len() <= limit, CommandFailure::Overloaded);
    Ok(output)
}

pub(crate) fn decode(input: &[u8]) -> Result<Request> {
    let body = input
        .strip_prefix(EVENT)
        .context("invalid shared WebSocket event")?;
    let (_nonce, body) = body.split_at_checked(16).context("truncated event")?;
    let (session, body) = body.split_at_checked(8).context("truncated event")?;
    let (token, body) = body.split_at_checked(32).context("truncated event")?;
    let (&timed, body) = body.split_first().context("truncated event")?;
    let (auto_response_at, body) = match timed {
        0 => (None, body),
        1 => {
            let (at, body) = body.split_at_checked(8).context("truncated event")?;
            let at = f64::from_bits(u64::from_be_bytes(at.try_into()?));
            ensure!(at.is_finite(), "invalid WebSocket auto-response time");
            (Some(at), body)
        }
        _ => anyhow::bail!("invalid WebSocket auto-response marker"),
    };
    let (&kind, payload) = body.split_first().context("truncated event")?;
    let session = u64::from_be_bytes(session.try_into()?);
    let event = match kind {
        LEASE => {
            ensure!(payload.is_empty(), "invalid shared WebSocket lease event");
            Event::Lease
        }
        OPEN => {
            let protocol = std::str::from_utf8(payload)?.to_owned();
            crate::storage::websocket_sessions::validate_protocol(&protocol)?;
            Event::Open { protocol }
        }
        TEXT => Event::Message(WsIn::Text(std::str::from_utf8(payload)?.to_owned())),
        BINARY => Event::Message(WsIn::Binary(payload.to_vec())),
        CLOSE => {
            let (code, rest) = payload.split_at_checked(2).context("truncated close")?;
            let (&clean, reason) = rest.split_first().context("truncated close")?;
            ensure!(clean <= 1, "invalid WebSocket close flag");
            ensure!(
                reason.len() <= 123,
                "WebSocket close reason exceeds 123 bytes"
            );
            Event::Close {
                code: u16::from_be_bytes(code.try_into()?),
                reason: std::str::from_utf8(reason)?.to_owned(),
                clean: clean == 1,
            }
        }
        _ => anyhow::bail!("invalid shared WebSocket event kind"),
    };
    let request = Request {
        session,
        token: token.try_into()?,
        auto_response_at,
        event,
    };
    ensure!(request.well_formed(), "invalid shared WebSocket session");
    Ok(request)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wire(event: Event, limit: usize) -> Result<Vec<u8>> {
        encode(
            [4; 16],
            &Request {
                session: 77,
                token: [5; 32],
                auto_response_at: None,
                event,
            },
            limit,
        )
    }

    #[test]
    fn events_round_trip_with_their_session_token() -> Result<()> {
        for event in [
            Event::Open {
                protocol: "chat.v1".into(),
            },
            Event::Message(WsIn::Text("hello".into())),
            Event::Message(WsIn::Binary(vec![0, 1, 2])),
            Event::Close {
                code: 1000,
                reason: "done".into(),
                clean: true,
            },
        ] {
            let encoded = wire(event, 4096)?;
            let decoded = decode(&encoded)?;
            assert_eq!((decoded.session, decoded.token), (77, [5; 32]));
            assert!(
                decode(&encoded[..EVENT.len() + 57]).is_err(),
                "missing kind"
            );
        }
        let close = decode(&wire(
            Event::Close {
                code: 1006,
                reason: String::new(),
                clean: false,
            },
            4096,
        )?)?;
        assert!(matches!(
            close.event,
            Event::Close {
                code: 1006,
                clean: false,
                ..
            }
        ));
        Ok(())
    }

    #[test]
    fn lease_events_name_no_session() -> Result<()> {
        let encoded = encode([6; 16], &Request::lease(), 4096)?;
        let decoded = decode(&encoded)?;
        assert!(matches!(decoded.event, Event::Lease));
        assert_eq!(
            (decoded.session, decoded.token, decoded.auto_response_at),
            (0, [0; 32], None)
        );
        let mut named = Request::lease();
        named.session = 9;
        assert!(encode([6; 16], &named, 4096).is_err());
        let mut forged = encoded.clone();
        forged[EVENT.len() + 16..EVENT.len() + 24].copy_from_slice(&9u64.to_be_bytes());
        assert!(decode(&forged).is_err(), "a lease names no session");
        let mut tokened = encoded.clone();
        tokened[EVENT.len() + 24] = 1;
        assert!(decode(&tokened).is_err(), "a lease carries no token");
        let mut payload = encoded;
        payload.push(0);
        assert!(decode(&payload).is_err(), "a lease has no payload");
        Ok(())
    }

    #[test]
    fn owners_report_their_auto_response_time_with_each_event() -> Result<()> {
        let request = Request {
            session: 3,
            token: [1; 32],
            auto_response_at: Some(1234.5),
            event: Event::Message(WsIn::Text("hi".into())),
        };
        let encoded = encode([2; 16], &request, 4096)?;
        let decoded = decode(&encoded)?;
        assert_eq!(decoded.auto_response_at, Some(1234.5));
        let mut marker = encoded.clone();
        marker[EVENT.len() + 56] = 2;
        assert!(decode(&marker).is_err(), "invalid timestamp marker");
        let mut infinite = encoded;
        infinite[EVENT.len() + 57..EVENT.len() + 65]
            .copy_from_slice(&f64::INFINITY.to_bits().to_be_bytes());
        assert!(decode(&infinite).is_err(), "times are finite");
        Ok(())
    }

    #[test]
    fn sessions_require_buffered_fetch_and_bind_the_class_schema() -> Result<()> {
        use crate::application::consensus::RaftClass;
        assert!(RaftClass::new("SocketCell", 1, [1; 32])?
            .cell_websockets()
            .is_err());
        assert!(
            RaftClass::new("SocketCell", 1, [1; 32])?
                .cell_fetch([2; 32])?
                .cell_websockets()
                .is_err(),
            "session leases need the durable callback scheduler"
        );
        let fetch = RaftClass::new("SocketCell", 1, [1; 32])?
            .cell_fetch([2; 32])?
            .durable_callbacks()?;
        let fetch_schema = fetch.schema_digest();
        assert!(!fetch.has_websockets());
        let sessions = fetch.cell_websockets()?;
        assert!(sessions.has_websockets());
        assert_ne!(
            sessions.schema_digest(),
            fetch_schema,
            "accepting sessions is part of the namespace contract"
        );
        let websocket_schema = sessions.schema_digest();
        let sse = RaftClass::new("SocketCell", 1, [1; 32])?
            .cell_fetch([2; 32])?
            .durable_callbacks()?
            .cell_websockets()?
            .cell_sse()?;
        assert_ne!(sse.schema_digest(), websocket_schema);
        assert!(sse.cell_sse().is_err(), "duplicate SSE declaration");
        assert!(sessions.cell_websockets().is_err(), "duplicate declaration");
        Ok(())
    }

    #[test]
    fn malformed_or_oversized_events_refuse() -> Result<()> {
        let text = wire(Event::Message(WsIn::Text("x".repeat(64))), 4096)?;
        assert!(wire(Event::Message(WsIn::Text("x".repeat(64))), 64)
            .unwrap_err()
            .is::<CommandFailure>());
        assert!(
            decode(&text[..EVENT.len() + 20]).is_err(),
            "truncated header"
        );
        let mut kind = text.clone();
        kind[EVENT.len() + 57] = 9;
        assert!(decode(&kind).is_err());
        let mut zero = text.clone();
        zero[EVENT.len() + 16..EVENT.len() + 24].fill(0);
        assert!(decode(&zero).is_err());
        let mut invalid_utf8 = text;
        invalid_utf8.push(0xff);
        assert!(decode(&invalid_utf8).is_err());
        assert!(wire(
            Event::Close {
                code: 1000,
                reason: "r".repeat(124),
                clean: true
            },
            4096
        )
        .is_err());
        Ok(())
    }
}
