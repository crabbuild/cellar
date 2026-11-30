// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Inbound events of shared-group WebSocket sessions. Each frame or close is
//! one framework command for the cell's leader. Its token proves that the
//! session's owner process, not application code, submitted the event.

use super::CommandFailure;
use crate::ws_registry::WsIn;
use anyhow::{ensure, Context as _, Result};
use sha2::{Digest as _, Sha256};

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
}

/// A decoded event. Its ingress nonce only makes each submitted input unique.
pub(crate) struct Request {
    pub session: u64,
    pub token: [u8; 32],
    /// The owner's latest auto-response time for this session.
    pub auto_response_at: Option<f64>,
    pub event: Event,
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
    let Request {
        session,
        token,
        auto_response_at,
        event,
    } = request;
    ensure!(*session != 0, "invalid shared WebSocket session");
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
    ensure!(session != 0, "invalid shared WebSocket session");
    let event = match kind {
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
    Ok(Request {
        session,
        token: token.try_into()?,
        auto_response_at,
        event,
    })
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
