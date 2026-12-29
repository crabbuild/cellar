// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Buffered HTTP values retained in ordinary cell command receipts. Process-local
//! streams, transports and Fleet positions never cross this wire. A shared
//! WebSocket or SSE opening records only its session id and headers.

use super::CommandFailure;
use crate::application::Request;
use crate::engine_api::{HttpResponse, HttpResponseWebSocket, RequestBody, SharedWebSocket};
use anyhow::{ensure, Context as _, Result};

pub(crate) const OPERATION: &str = "__cellule_fetch";
const REQUEST: &[u8] = b"CHTP\x01\x01";
const INGRESS: &[u8] = b"CHTP\x01\x03";
const RESPONSE: &[u8] = b"CHTP\x01\x02";
const UPGRADE: &[u8] = b"CHTP\x01\x04";
/// An ingress upgrade: the nonce, then the session owner's process and the hash
/// of its event token. Only framework code reads this descriptor.
const SESSION: &[u8] = b"CHTP\x01\x05";
const EVENT_STREAM: &[u8] = b"CHTP\x01\x06";
const DESCRIPTOR_BYTES: usize = 48 + 32;

/// The ingress process that will hold an upgrade's transport, and the hash of
/// the token that authenticates its inbound events.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct UpgradeDescriptor {
    pub owner: [u8; 48],
    pub token: [u8; 32],
}

pub(crate) fn encode_request(
    name: Option<&str>,
    request: &Request,
    limit: usize,
) -> Result<Vec<u8>> {
    ensure!(
        request.entrypoint.is_none(),
        CommandFailure::UnsupportedCapability
    );
    let RequestBody::Bytes(body) = &request.body else {
        anyhow::bail!(CommandFailure::UnsupportedCapability);
    };
    let mut writer = Writer::new(REQUEST, limit)?;
    match name {
        Some(name) => {
            ensure!(name.len() <= 1024, "cell routing name exceeds its bound");
            writer.append(&[1])?;
            writer.bytes(name.as_bytes())?;
        }
        None => writer.append(&[0])?,
    }
    hyper::Method::from_bytes(request.method.as_bytes())?;
    writer.bytes(request.method.as_bytes())?;
    writer.bytes(request.url.as_bytes())?;
    writer.headers(&request.headers)?;
    writer.bytes(body)?;
    Ok(writer.output)
}

pub(crate) fn has_ingress_nonce(input: &[u8]) -> bool {
    input.starts_with(INGRESS) || input.starts_with(SESSION)
}

/// The stateless ingress nonce that names this command's original request.
pub(crate) fn ingress_nonce(input: &[u8]) -> Option<[u8; 16]> {
    input
        .strip_prefix(INGRESS)
        .or_else(|| input.strip_prefix(SESSION))?
        .get(..16)?
        .try_into()
        .ok()
}

/// The upgrade descriptor of an ingress WebSocket upgrade, if any.
pub(crate) fn upgrade_descriptor(input: &[u8]) -> Option<UpgradeDescriptor> {
    let descriptor = input
        .strip_prefix(SESSION)?
        .get(16..16 + DESCRIPTOR_BYTES)?;
    Some(UpgradeDescriptor {
        owner: descriptor[..48].try_into().ok()?,
        token: descriptor[48..].try_into().ok()?,
    })
}

/// An ordinary WebSocket opening handshake.
pub(crate) fn is_upgrade(request: &Request) -> bool {
    request.method.eq_ignore_ascii_case("GET")
        && request.headers.iter().any(|(name, value)| {
            name.eq_ignore_ascii_case("upgrade") && value.eq_ignore_ascii_case("websocket")
        })
}

pub(crate) fn accepts_sse(request: &Request) -> bool {
    request.method.eq_ignore_ascii_case("GET")
        && !is_upgrade(request)
        && request.headers.iter().any(|(name, value)| {
            name.eq_ignore_ascii_case("accept")
                && value.split(',').any(|item| {
                    let mut parameters = item.split(';');
                    parameters
                        .next()
                        .is_some_and(|media| media.trim().eq_ignore_ascii_case("text/event-stream"))
                        && parameters.all(|parameter| {
                            parameter.split_once('=').is_some_and(|(key, value)| {
                                !key.trim().eq_ignore_ascii_case("q")
                                    || value
                                        .trim()
                                        .parse::<f32>()
                                        .is_ok_and(|q| q > 0.0 && q <= 1.0)
                            })
                        })
                })
        })
}

pub(super) fn encode_ingress_request(
    name: Option<&str>,
    request: &Request,
    limit: usize,
    nonce: [u8; 16],
    upgrade: Option<&UpgradeDescriptor>,
) -> Result<Vec<u8>> {
    let extra = 16
        + if upgrade.is_some() {
            DESCRIPTOR_BYTES
        } else {
            0
        };
    let limit = limit.checked_sub(extra).ok_or(CommandFailure::Overloaded)?;
    ensure!(
        upgrade.is_none() || is_upgrade(request) || accepts_sse(request),
        CommandFailure::UnsupportedCapability
    );
    let request = encode_request(name, request, limit)?;
    let mut output = Vec::with_capacity(request.len() + extra);
    match upgrade {
        Some(upgrade) => {
            output.extend_from_slice(SESSION);
            output.extend_from_slice(&nonce);
            output.extend_from_slice(&upgrade.owner);
            output.extend_from_slice(&upgrade.token);
        }
        None => {
            output.extend_from_slice(INGRESS);
            output.extend_from_slice(&nonce);
        }
    }
    output.extend_from_slice(&request[REQUEST.len()..]);
    Ok(output)
}

pub(super) fn decode_request(input: &[u8]) -> Result<(Option<String>, Request)> {
    let mut reader = if input.starts_with(SESSION) {
        let mut reader = Reader::new(input, SESSION)?;
        reader.take(16 + DESCRIPTOR_BYTES)?;
        reader
    } else if has_ingress_nonce(input) {
        let mut reader = Reader::new(input, INGRESS)?;
        reader.take(16)?;
        reader
    } else {
        Reader::new(input, REQUEST)?
    };
    let name = match reader.take(1)?[0] {
        0 => None,
        1 => {
            let name = reader.text()?;
            ensure!(name.len() <= 1024, "cell routing name exceeds its bound");
            Some(name)
        }
        _ => anyhow::bail!("invalid cell routing name marker"),
    };
    let method = reader.text()?;
    hyper::Method::from_bytes(method.as_bytes())?;
    let url = reader.text()?;
    let headers = reader.headers()?;
    let body = RequestBody::Bytes(bytes::Bytes::copy_from_slice(reader.bytes()?));
    reader.finish()?;
    Ok((
        name,
        Request {
            method,
            url,
            headers,
            body,
            entrypoint: None,
        },
    ))
}

pub(super) fn decode_buffered_request(input: &[u8]) -> Result<Request> {
    ensure!(
        input.starts_with(REQUEST),
        CommandFailure::UnsupportedCapability
    );
    let (name, request) = decode_request(input)?;
    ensure!(name.is_none(), CommandFailure::UnsupportedCapability);
    Ok(request)
}

pub(super) fn encode_response(response: &HttpResponse, limit: usize) -> Result<Vec<u8>> {
    if let Some(HttpResponseWebSocket::Shared(shared)) = &response.websocket {
        ensure!(
            matches!(response.status, 101 | 200)
                && shared.transport.is_none()
                && response.body.is_empty()
                && response.stream.is_none()
                && response.write_position.is_none()
                && response.observed_position.is_none(),
            CommandFailure::UnsupportedCapability
        );
        let kind = if response.status == 101 {
            UPGRADE
        } else {
            EVENT_STREAM
        };
        if kind == EVENT_STREAM {
            validate_sse_headers(&response.headers)?;
        }
        let mut writer = Writer::new(kind, limit)?;
        writer.append(&shared.session.to_be_bytes())?;
        writer.headers(&response.headers)?;
        return Ok(writer.output);
    }
    ensure!(
        response.stream.is_none()
            && response.websocket.is_none()
            && response.write_position.is_none()
            && response.observed_position.is_none(),
        CommandFailure::UnsupportedCapability
    );
    validate_status(response.status)?;
    let mut writer = Writer::new(RESPONSE, limit)?;
    writer.append(&response.status.to_be_bytes())?;
    writer.headers(&response.headers)?;
    writer.bytes(&response.body)?;
    Ok(writer.output)
}

pub(crate) fn decode_response(input: &[u8]) -> Result<HttpResponse> {
    let session = if input.starts_with(UPGRADE) {
        Some((UPGRADE, 101))
    } else if input.starts_with(EVENT_STREAM) {
        Some((EVENT_STREAM, 200))
    } else {
        None
    };
    if let Some((marker, status)) = session {
        let mut reader = Reader::new(input, marker)?;
        let session = u64::from_be_bytes(reader.take(8)?.try_into()?);
        ensure!(session != 0, "invalid shared HTTP session");
        let headers = reader.headers()?;
        if status == 200 {
            validate_sse_headers(&headers)?;
        }
        reader.finish()?;
        return Ok(HttpResponse {
            status,
            headers,
            body: Vec::new(),
            stream: None,
            websocket: Some(HttpResponseWebSocket::Shared(Box::new(
                SharedWebSocket::accepted(session),
            ))),
            write_position: None,
            observed_position: None,
        });
    }
    let mut reader = Reader::new(input, RESPONSE)?;
    let status = u16::from_be_bytes(reader.take(2)?.try_into()?);
    validate_status(status)?;
    let headers = reader.headers()?;
    let body = reader.bytes()?.to_vec();
    reader.finish()?;
    Ok(HttpResponse {
        status,
        headers,
        body,
        stream: None,
        websocket: None,
        write_position: None,
        observed_position: None,
    })
}

fn validate_status(status: u16) -> Result<()> {
    ensure!(
        (200..=599).contains(&status),
        "invalid buffered HTTP response status"
    );
    Ok(())
}

fn validate_sse_headers(headers: &[(String, String)]) -> Result<()> {
    ensure!(
        headers
            .iter()
            .filter(|(name, _)| name.eq_ignore_ascii_case("content-type"))
            .map(|(_, value)| value.as_str())
            .eq([crate::application::http::sse::PROTOCOL])
            && !headers
                .iter()
                .any(|(name, _)| name.eq_ignore_ascii_case("content-length")),
        CommandFailure::UnsupportedCapability
    );
    Ok(())
}

pub(super) fn session_unavailable(sse: bool) -> HttpResponse {
    let mut response = super::native_websocket::upgrade_unavailable();
    if sse {
        response.body = b"Event stream could not be opened; retry".to_vec();
    }
    response
}

fn validate_header(name: &str, value: &str) -> Result<()> {
    hyper::header::HeaderName::from_bytes(name.as_bytes())?;
    hyper::header::HeaderValue::from_str(value)?;
    Ok(())
}

struct Writer {
    output: Vec<u8>,
    limit: usize,
}

impl Writer {
    fn new(magic: &[u8], limit: usize) -> Result<Self> {
        let mut writer = Self {
            output: Vec::new(),
            limit,
        };
        writer.append(magic)?;
        Ok(writer)
    }

    fn append(&mut self, bytes: &[u8]) -> Result<()> {
        ensure!(
            self.output
                .len()
                .checked_add(bytes.len())
                .is_some_and(|n| n <= self.limit),
            CommandFailure::Overloaded
        );
        self.output.extend_from_slice(bytes);
        Ok(())
    }

    fn bytes(&mut self, bytes: &[u8]) -> Result<()> {
        let length = u32::try_from(bytes.len()).map_err(|_| CommandFailure::Overloaded)?;
        self.append(&length.to_be_bytes())?;
        self.append(bytes)
    }

    fn headers(&mut self, headers: &[(String, String)]) -> Result<()> {
        let count = u32::try_from(headers.len()).map_err(|_| CommandFailure::Overloaded)?;
        self.append(&count.to_be_bytes())?;
        for (name, value) in headers {
            validate_header(name, value)?;
            self.bytes(name.as_bytes())?;
            self.bytes(value.as_bytes())?;
        }
        Ok(())
    }
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn new(input: &'a [u8], magic: &[u8]) -> Result<Self> {
        ensure!(input.starts_with(magic), "invalid native HTTP wire format");
        Ok(Self(&input[magic.len()..]))
    }

    fn take(&mut self, length: usize) -> Result<&'a [u8]> {
        let bytes = self
            .0
            .get(..length)
            .context("truncated native HTTP value")?;
        self.0 = &self.0[length..];
        Ok(bytes)
    }

    fn length(&mut self) -> Result<usize> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into()?) as usize)
    }

    fn bytes(&mut self) -> Result<&'a [u8]> {
        let length = self.length()?;
        self.take(length)
    }

    fn text(&mut self) -> Result<String> {
        Ok(std::str::from_utf8(self.bytes()?)?.to_owned())
    }

    fn headers(&mut self) -> Result<Vec<(String, String)>> {
        let count = self.length()?;
        // Validate physical framing before reserving from an untrusted count.
        ensure!(count <= self.0.len() / 8, "truncated native HTTP headers");
        let mut headers = Vec::new();
        for _ in 0..count {
            let name = self.text()?;
            let value = self.text()?;
            validate_header(&name, &value)?;
            headers.push((name, value));
        }
        Ok(headers)
    }

    fn finish(self) -> Result<()> {
        ensure!(self.0.is_empty(), "trailing native HTTP bytes");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request() -> Request {
        Request {
            method: "PATCH".into(),
            url: "https://example.test/owned".into(),
            headers: vec![
                ("x-test".into(), "one".into()),
                ("x-test".into(), "two".into()),
            ],
            body: RequestBody::Bytes(bytes::Bytes::from_static(&[0, 255, 128])),
            entrypoint: None,
        }
    }

    fn response() -> HttpResponse {
        HttpResponse {
            status: 201,
            body: vec![0, 255, 128],
            headers: vec![
                ("set-cookie".into(), "a=1".into()),
                ("set-cookie".into(), "b=2".into()),
            ],
            stream: None,
            websocket: None,
            write_position: None,
            observed_position: None,
        }
    }

    #[test]
    fn ingress_nonce_distinguishes_identical_calls_and_stays_bounded() -> Result<()> {
        let request = request();
        let first = encode_ingress_request(Some("target"), &request, 4096, [1; 16], None)?;
        let second = encode_ingress_request(Some("target"), &request, 4096, [2; 16], None)?;
        assert_ne!(first, second);
        assert!(has_ingress_nonce(&first));
        assert!(!has_ingress_nonce(&encode_request(None, &request, 4096)?));
        assert!(
            encode_ingress_request(Some("target"), &request, first.len() - 1, [1; 16], None)
                .is_err()
        );
        assert_eq!(
            encode_ingress_request(Some("target"), &request, first.len(), [1; 16], None)?,
            first
        );
        let (name, decoded) = decode_request(&first)?;
        assert_eq!(name.as_deref(), Some("target"));
        assert_eq!(decoded.headers, request.headers);
        for end in 0..first.len() {
            assert!(decode_request(&first[..end]).is_err());
        }
        Ok(())
    }

    #[test]
    fn bounded_wire_preserves_owned_http_and_duplicate_headers() -> Result<()> {
        let request = request();
        let wire = encode_request(Some("target"), &request, 4096)?;
        assert!(encode_request(Some("target"), &request, wire.len() - 1)
            .unwrap_err()
            .is::<CommandFailure>());
        assert_eq!(encode_request(Some("target"), &request, wire.len())?, wire);
        let (name, decoded) = decode_request(&wire)?;
        assert_eq!(name.as_deref(), Some("target"));
        assert_eq!(decoded.url, request.url);
        assert_eq!(decoded.method, request.method);
        assert_eq!(decoded.headers, request.headers);
        let RequestBody::Bytes(body) = decoded.body else {
            anyhow::bail!("owned body required")
        };
        assert_eq!(body.as_ref(), &[0, 255, 128]);
        let response = response();
        let wire = encode_response(&response, 4096)?;
        assert!(encode_response(&response, wire.len() - 1).is_err());
        let decoded = decode_response(&wire)?;
        assert_eq!(decoded.status, response.status);
        assert_eq!(decoded.headers, response.headers);
        assert_eq!(decoded.body, response.body);
        assert!(decoded.write_position.is_none() && decoded.observed_position.is_none());
        Ok(())
    }

    #[test]
    fn truncated_and_untrusted_lengths_never_create_partial_values() -> Result<()> {
        let wire = encode_request(None, &request(), 4096)?;
        for end in 0..wire.len() {
            assert!(decode_request(&wire[..end]).is_err());
        }
        let mut trailing = wire;
        trailing.push(0);
        assert!(decode_request(&trailing).is_err());
        let wire = encode_response(&response(), 4096)?;
        for end in 0..wire.len() {
            assert!(decode_response(&wire[..end]).is_err());
        }
        let mut invalid = RESPONSE.to_vec();
        invalid.extend_from_slice(&201u16.to_be_bytes());
        invalid.extend_from_slice(&u32::MAX.to_be_bytes());
        assert!(decode_response(&invalid).is_err());
        Ok(())
    }

    #[test]
    fn sessions_and_fleet_positions_cannot_enter_a_retained_receipt() {
        let mut request = request();
        request.body = RequestBody::Stream(1);
        assert!(encode_request(None, &request, 4096)
            .unwrap_err()
            .is::<CommandFailure>());
        let mut response = response();
        response.write_position = Some(1);
        assert!(encode_response(&response, 4096)
            .unwrap_err()
            .is::<CommandFailure>());
        response.write_position = None;
        response.observed_position = Some(1);
        assert!(encode_response(&response, 4096).is_err());
        response.observed_position = None;
        response.stream = Some(Box::pin(futures_util::stream::empty()));
        assert!(encode_response(&response, 4096).is_err());
    }

    #[test]
    fn shared_upgrades_retain_only_their_session_and_headers() -> Result<()> {
        let mut upgrade = response();
        upgrade.status = 101;
        upgrade.body.clear();
        upgrade.headers = vec![("sec-websocket-protocol".into(), "chat".into())];
        upgrade.websocket = Some(HttpResponseWebSocket::Shared(Box::new(
            SharedWebSocket::accepted(7),
        )));
        let encoded = encode_response(&upgrade, 4096)?;
        let decoded = decode_response(&encoded)?;
        assert_eq!(
            (decoded.status, decoded.headers),
            (101, upgrade.headers.clone())
        );
        assert!(matches!(
            decoded.websocket,
            Some(HttpResponseWebSocket::Shared(shared)) if shared.session == 7 && shared.transport.is_none()
        ));
        // A body, ordinary status or zero session never travels as an upgrade.
        upgrade.body = b"x".to_vec();
        assert!(encode_response(&upgrade, 4096).is_err());
        let mut zero = encoded.clone();
        zero[UPGRADE.len()..UPGRADE.len() + 8].fill(0);
        assert!(decode_response(&zero).is_err());
        let mut truncated = encoded;
        truncated.pop();
        assert!(decode_response(&truncated).is_err());
        let mut request = request();
        assert!(!is_upgrade(&request));
        request.method = "GET".into();
        request.headers.push(("Upgrade".into(), "WebSocket".into()));
        assert!(is_upgrade(&request));
        let ingress = encode_ingress_request(None, &request, 4096, [9; 16], None)?;
        assert_eq!(ingress_nonce(&ingress), Some([9; 16]));
        assert_eq!(upgrade_descriptor(&ingress), None);
        assert_eq!(ingress_nonce(&encode_request(None, &request, 4096)?), None);
        Ok(())
    }

    #[test]
    fn upgrade_descriptors_travel_only_with_upgrades() -> Result<()> {
        let mut request = request();
        request.method = "GET".into();
        request.headers.push(("upgrade".into(), "websocket".into()));
        let descriptor = UpgradeDescriptor {
            owner: [3; 48],
            token: [4; 32],
        };
        let wire =
            encode_ingress_request(Some("room"), &request, 4096, [9; 16], Some(&descriptor))?;
        assert!(has_ingress_nonce(&wire));
        assert_eq!(ingress_nonce(&wire), Some([9; 16]));
        assert_eq!(upgrade_descriptor(&wire), Some(descriptor));
        let (name, decoded) = decode_request(&wire)?;
        assert_eq!(name.as_deref(), Some("room"));
        assert_eq!(decoded.headers, request.headers);
        assert!(
            encode_ingress_request(
                Some("room"),
                &request,
                wire.len() - 1,
                [9; 16],
                Some(&descriptor)
            )
            .is_err(),
            "the descriptor counts against the input bound"
        );
        assert_eq!(
            encode_ingress_request(
                Some("room"),
                &request,
                wire.len(),
                [9; 16],
                Some(&descriptor)
            )?,
            wire
        );
        for end in 0..wire.len() {
            assert!(decode_request(&wire[..end]).is_err());
        }
        let plain = self::request();
        assert!(
            encode_ingress_request(None, &plain, 4096, [9; 16], Some(&descriptor)).is_err(),
            "only an opening handshake carries a session descriptor"
        );
        Ok(())
    }

    #[test]
    fn sse_receipt_names_one_session_and_requires_streaming_framing() -> Result<()> {
        let mut response = response();
        response.status = 200;
        response.body.clear();
        response.headers = vec![("content-type".into(), "text/event-stream".into())];
        response.websocket = Some(HttpResponseWebSocket::Shared(Box::new(
            SharedWebSocket::accepted(7),
        )));
        let decoded = decode_response(&encode_response(&response, 4096)?)?;
        assert_eq!(decoded.status, 200);
        assert!(matches!(
            decoded.websocket,
            Some(HttpResponseWebSocket::Shared(session))
                if session.session == 7 && session.transport.is_none()
        ));
        response.headers.push(("Content-Length".into(), "0".into()));
        assert!(encode_response(&response, 4096).is_err());

        let mut request = request();
        request.method = "GET".into();
        request.headers = vec![("Accept".into(), "text/event-stream;q=0".into())];
        assert!(!accepts_sse(&request));
        request.headers[0].1 = "application/json, text/event-stream;q=0.5".into();
        assert!(accepts_sse(&request));
        assert!(!is_upgrade(&request));
        Ok(())
    }

    #[test]
    fn invalid_http_framing_is_refused() {
        let mut request = request();
        request.method = "GET\r\nx".into();
        assert!(encode_request(None, &request, 4096).is_err());
        request.method = "GET".into();
        request.headers.push(("x-bad".into(), "one\r\ntwo".into()));
        assert!(encode_request(None, &request, 4096).is_err());
        let mut response = response();
        response.status = 101;
        assert!(encode_response(&response, 4096).is_err());
    }
}
