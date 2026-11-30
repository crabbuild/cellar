// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Inbound events of shared-group WebSocket sessions. Each frame or close is
//! one framework command for the cell's leader. Its token proves that this
//! node's session owner, not application code, submitted the event.

use super::CommandFailure;
use crate::ws_registry::WsIn;
use anyhow::{ensure, Context as _, Result};
use sha2::{Digest as _, Sha256};

pub(crate) const OPERATION: &str = "__cellar_websocket";
const EVENT: &[u8] = b"CWSE\x01\x01";
/// The handler received the event.
pub(crate) const DELIVERED: u8 = 1;
/// The session is not live in the executing leader term; nothing ran.
pub(crate) const REVOKED: u8 = 0;

const TEXT: u8 = 1;
const BINARY: u8 = 2;
const CLOSE: u8 = 3;

pub(crate) enum Event {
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
    pub event: Event,
}

/// The buffered refusal for an upgrade whose leader is on another node, or
/// whose transport could not be claimed. Increment 1 sessions are co-located.
pub(crate) fn leader_required() -> crate::engine_api::HttpResponse {
    crate::engine_api::HttpResponse {
        status: 503,
        headers: vec![
            ("content-type".into(), "text/plain; charset=utf-8".into()),
            ("retry-after".into(), "1".into()),
        ],
        body: b"WebSocket upgrades must reach the cell's current leader node".to_vec(),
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

pub(crate) fn encode(
    nonce: [u8; 16],
    session: u64,
    token: &[u8; 32],
    event: &Event,
    limit: usize,
) -> Result<Vec<u8>> {
    ensure!(session != 0, "invalid shared WebSocket session");
    let mut output = Vec::with_capacity(EVENT.len() + 57);
    output.extend_from_slice(EVENT);
    output.extend_from_slice(&nonce);
    output.extend_from_slice(&session.to_be_bytes());
    output.extend_from_slice(token);
    match event {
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
    let (&kind, payload) = body.split_first().context("truncated event")?;
    let session = u64::from_be_bytes(session.try_into()?);
    ensure!(session != 0, "invalid shared WebSocket session");
    let event = match kind {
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
        event,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wire(event: &Event, limit: usize) -> Result<Vec<u8>> {
        encode([4; 16], 77, &[5; 32], event, limit)
    }

    #[test]
    fn events_round_trip_with_their_session_token() -> Result<()> {
        for event in [
            Event::Message(WsIn::Text("hello".into())),
            Event::Message(WsIn::Binary(vec![0, 1, 2])),
            Event::Close {
                code: 1000,
                reason: "done".into(),
                clean: true,
            },
        ] {
            let encoded = wire(&event, 4096)?;
            let decoded = decode(&encoded)?;
            assert_eq!((decoded.session, decoded.token), (77, [5; 32]));
            assert!(
                decode(&encoded[..EVENT.len() + 56]).is_err(),
                "missing kind"
            );
        }
        let close = decode(&wire(
            &Event::Close {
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
    fn sessions_require_buffered_fetch_and_bind_the_class_schema() -> Result<()> {
        use crate::application::consensus::RaftClass;
        assert!(RaftClass::new("SocketCell", 1, [1; 32])?
            .cell_websockets()
            .is_err());
        let fetch = RaftClass::new("SocketCell", 1, [1; 32])?.cell_fetch([2; 32])?;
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
        let text = wire(&Event::Message(WsIn::Text("x".repeat(64))), 4096)?;
        assert!(wire(&Event::Message(WsIn::Text("x".repeat(64))), 64)
            .unwrap_err()
            .is::<CommandFailure>());
        assert!(
            decode(&text[..EVENT.len() + 20]).is_err(),
            "truncated header"
        );
        let mut kind = text.clone();
        kind[EVENT.len() + 56] = 9;
        assert!(decode(&kind).is_err());
        let mut zero = text.clone();
        zero[EVENT.len() + 16..EVENT.len() + 24].fill(0);
        assert!(decode(&zero).is_err());
        let mut invalid_utf8 = text;
        invalid_utf8.push(0xff);
        assert!(decode(&invalid_utf8).is_err());
        assert!(wire(
            &Event::Close {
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
