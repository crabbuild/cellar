// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Relay framing and HTTP exchange over an in-memory Engine stream. These
//! qualify parsing, bounds and receipts, not the busybox relay itself.
use super::*;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

fn frame(stream: u8, payload: &[u8]) -> Vec<u8> {
    let mut frame = vec![stream, 0, 0, 0];
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(payload);
    frame
}

#[tokio::test]
async fn tcp_open_waits_for_confirmation_and_retains_early_bytes() -> Result<()> {
    let mut wire = frame(1, b"llo");
    wire.extend(frame(2, b" (127.0.0.1:8080) open\n"));
    wire.extend(frame(1, b" world"));
    let mut stream = wire.as_slice();
    let mut early = b"he".to_vec();
    confirm_connect(&mut stream, 8080, 8, &mut early, b"127.0.0.1".to_vec()).await?;
    assert_eq!(early, b"hello");
    Demux::new(stream).read_to_end(&mut early).await?;
    assert_eq!(early, b"hello world");

    for (wire, bound) in [
        (frame(2, b"connection refused\n"), 8),
        (frame(1, b"oversized"), 8),
    ] {
        assert!(confirm_connect(
            &mut wire.as_slice(),
            8080,
            bound,
            &mut Vec::new(),
            Vec::new()
        )
        .await
        .is_err());
    }
    Ok(())
}

#[test]
fn listeners_match_only_listening_sockets_on_the_port() {
    let table = "  sl  local_address rem_address   st tx_queue rx_queue
   0: 00000000:1F90 00000000:0000 0A 00000000:00000000 00:00000000 00000000
   1: 0100007F:1F91 0100007F:9C40 01 00000000:00000000 00:00000000 00000000
   0: 00000000000000000000000000000000:1F92 00000000000000000000000000000000:0000 0A 0";
    assert!(listening(table, 8080));
    assert!(
        !listening(table, 8081),
        "an established socket is no listener"
    );
    assert!(listening(table, 8082), "IPv6 listeners count");
    assert!(!listening(table, 9090));
    assert!(!listening("garbage", 8080));
}

#[tokio::test]
async fn demux_keeps_stdout_order_and_drops_stderr() -> Result<()> {
    let mut wire = frame(1, b"he");
    wire.extend(frame(2, b"relay noise"));
    wire.extend(frame(1, b"llo"));
    let mut text = Vec::new();
    Demux::new(wire.as_slice()).read_to_end(&mut text).await?;
    assert_eq!(text, b"hello");
    let mut truncated = frame(1, b"abc");
    truncated.truncate(9);
    assert!(Demux::new(truncated.as_slice())
        .read_to_end(&mut Vec::new())
        .await
        .is_err());
    assert!(Demux::new([3u8, 0, 0, 0, 0, 0, 0, 1, 0].as_slice())
        .read_to_end(&mut Vec::new())
        .await
        .is_err());
    Ok(())
}

fn request(target: &str) -> cellule::sdk::Request {
    cellule::sdk::Request {
        url: target.into(),
        method: "GET".into(),
        headers: vec![("x-probe".into(), "1".into())],
        body: cellule::engine_api::RequestBody::Bytes(bytes::Bytes::new()),
        entrypoint: None,
    }
}

/// Serve one canned response, framed as Engine stdout, after reading the
/// request head from the relay's stdin.
async fn serve(mut engine: DuplexStream, response: Vec<u8>, close: bool) -> Result<Vec<u8>> {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        let mut byte = [0u8; 1];
        if engine.read(&mut byte).await? == 0 {
            break;
        }
        head.push(byte[0]);
    }
    if !response.is_empty() {
        engine.write_all(&frame(1, &response)).await?;
    }
    if close {
        drop(engine);
    } else {
        cellule::asyncrt::sleep(Duration::from_secs(1)).await;
    }
    Ok(head)
}

async fn run(
    response: &[u8],
    close: bool,
    limit: usize,
    timeout_ms: u64,
) -> Result<(Value, Vec<u8>)> {
    let domain = cellule::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let response = response.to_vec();
    let result = domain
        .run(async move {
            let (relay, engine) = tokio::io::duplex(64 * 1024);
            let server = cellule::asyncrt::spawn(serve(engine, response, close));
            let until = cellule::asyncrt::mono_ms() + timeout_ms;
            let value = exchange(relay, 8080, &request("/path?q=1"), limit, until).await?;
            let head = server.await.map_err(|panic| anyhow::anyhow!("{panic}"))??;
            Ok::<_, anyhow::Error>((value, head))
        })
        .await;
    domain.shutdown().await;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exchange_returns_responses_and_redirects_without_following() -> Result<()> {
    let (value, head) = run(
        b"HTTP/1.1 200 OK\r\ncontent-length: 5\r\nx-reply: yes\r\n\r\nhello",
        true,
        4096,
        5000,
    )
    .await?;
    assert_eq!(value["status"], 200);
    assert_eq!(
        STANDARD.decode(value["body"].as_str().unwrap_or_default())?,
        b"hello"
    );
    let head = String::from_utf8(head)?;
    assert!(head.starts_with("GET /path?q=1 HTTP/1.1\r\n"), "{head}");
    assert!(head.contains("host: 127.0.0.1:8080") && head.contains("connection: close"));
    assert!(head.contains("x-probe: 1"));
    let (redirect, _) = run(
        b"HTTP/1.1 302 Found\r\nlocation: /elsewhere\r\ncontent-length: 0\r\n\r\n",
        true,
        4096,
        5000,
    )
    .await?;
    assert_eq!(redirect["status"], 302, "the redirect was followed");
    assert!(redirect["headers"].as_array().is_some_and(|headers| headers
        .iter()
        .any(|pair| pair[0] == "location" && pair[1] == "/elsewhere")));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exchange_records_failures_as_receipts() -> Result<()> {
    let (oversized, _) = run(
        b"HTTP/1.1 200 OK\r\ncontent-length: 64\r\n\r\n0123456789012345678901234567890123456789012345678901234567890123",
        true,
        32,
        5000,
    )
    .await?;
    assert_eq!(oversized, failure("oversized"));
    let (closed, _) = run(b"", true, 4096, 5000).await?;
    assert_eq!(closed, failure("transport"));
    let (stalled, _) = run(b"", false, 4096, 300).await?;
    assert_eq!(stalled, failure("timeout"));
    Ok(())
}
