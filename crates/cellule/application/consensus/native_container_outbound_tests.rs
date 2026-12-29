// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::engine_api::RequestBody;

fn request(url: &str) -> Request {
    Request {
        url: url.into(),
        method: "POST".into(),
        headers: vec![("content-type".into(), "text/plain".into())],
        body: RequestBody::Bytes(bytes::Bytes::from_static(b"body")),
        entrypoint: None,
    }
}

#[test]
fn outbound_wire_is_bounded_and_distinguishes_identical_http_requests() -> Result<()> {
    let call = Call {
        id: [1; 16],
        binding: "sandbox".into(),
        destination: "[2001:db8::1]:443".parse()?,
        request: request("https://app.example.test/path?q=value"),
    };
    let encoded = call.encode([2; 16], 1024)?;
    assert_eq!(call.encode([2; 16], encoded.len())?, encoded);
    assert!(call.encode([2; 16], encoded.len() - 1).is_err());
    assert_ne!(call.encode([3; 16], 1024)?, encoded);
    for len in 0..encoded.len() {
        assert!(
            Call::decode(&encoded[..len]).is_err(),
            "accepted prefix of length {len}"
        );
    }
    let decoded = Call::decode(&encoded)?;
    assert_eq!(decoded.id, call.id);
    assert_eq!(decoded.binding, call.binding);
    assert_eq!(decoded.destination, call.destination);
    assert_eq!(decoded.request.url, call.request.url);
    assert_eq!(decoded.request.method, call.request.method);
    assert_eq!(decoded.request.headers, call.request.headers);
    assert!(matches!(decoded.request.body, RequestBody::Bytes(bytes) if bytes.as_ref() == b"body"));
    Ok(())
}

#[test]
fn outbound_target_binds_protocol_socket_and_host() -> Result<()> {
    let target = HttpTarget::https("*.example.test")?;
    let destination = "192.0.2.42:443".parse()?;
    let mut approved = request("https://app.example.test/path");
    check_destination(&target, destination, &approved)?;
    assert!(check_destination(&target, "192.0.2.42:80".parse()?, &approved).is_err());
    for url in [
        "http://app.example.test:443/path",
        "https://other.test/path",
        "https://app.example.test:8443/path",
    ] {
        assert!(check_destination(&target, destination, &request(url)).is_err());
    }
    approved.method = "CONNECT".into();
    assert!(check_destination(&target, destination, &approved).is_err());
    approved.method = "GET".into();
    approved
        .headers
        .push(("Upgrade".into(), "websocket".into()));
    assert!(check_destination(&target, destination, &approved).is_err());
    let target = HttpTarget::parse("192.0.2.0/24")?;
    let approved = request("http://192.0.2.42/path");
    check_destination(&target, "192.0.2.42:80".parse()?, &approved)?;
    assert!(check_destination(&target, "192.0.3.42:80".parse()?, &approved).is_err());
    Ok(())
}
