// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::unkernel::Gateway;
use base64::Engine as _;
use fastwebsockets::{Role, WebSocket};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

#[test]
fn policies_reject_plaintext_remote_relays_and_userinfo() -> Result<()> {
    let address = "192.0.2.8:9000".parse()?;
    for url in [
        "ws://example.test/wisp/",
        "wss://name@relay.test/wisp/",
        "wss://relay.test/?secret",
    ] {
        assert!(Gateway::default()
            .allow_wisp_tcp("app.test", address, url)
            .is_err());
    }
    Gateway::default()
        .allow_wisp_tcp("app.test", address, "wss://relay.test/wisp/")?
        .allow_wisp_udp("app.test", address, "ws://127.0.0.1:9001/wisp/")?;
    Ok(())
}

async fn echo(listener: TcpListener, target: SocketAddr, protocol: Protocol) -> Result<()> {
    let (mut stream, _) = listener.accept().await?;
    let mut raw = Vec::new();
    while !raw.ends_with(b"\r\n\r\n") {
        ensure!(raw.len() < 16384);
        raw.push(stream.read_u8().await?);
    }
    let key = std::str::from_utf8(&raw)?
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("sec-websocket-key")
                .then(|| value.trim())
        })
        .ok_or_else(|| anyhow::anyhow!("missing WebSocket key"))?;
    let digest = ring::digest::digest(
        &ring::digest::SHA1_FOR_LEGACY_USE_ONLY,
        format!("{key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11").as_bytes(),
    );
    let proof = base64::engine::general_purpose::STANDARD.encode(digest);
    stream.write_all(format!("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {proof}\r\n\r\n").as_bytes()).await?;
    let mut ws = WebSocket::after_handshake(stream, Role::Server);
    ws.write_frame(Frame::binary(vec![3, 0, 0, 0, 0, 1, 0, 0, 0].into()))
        .await?;
    ensure!(&*ws.read_frame().await?.payload == connect(protocol, target));
    for payload in [b"one", b"two"] {
        let data = packet(2, payload);
        ensure!(&*ws.read_frame().await?.payload == data);
        if protocol == Protocol::Tcp {
            ws.write_frame(Frame::binary(packet(3, &1u32.to_le_bytes()).into()))
                .await?;
        }
        ws.write_frame(Frame::binary(data.into())).await?;
    }
    ws.write_frame(Frame::binary(packet(4, &[2]).into()))
        .await?;
    Ok(())
}

async fn exchange(protocol: Protocol) -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("ws://{}/wisp/", listener.local_addr()?);
    let target = "192.0.2.8:9000".parse()?;
    let client = async {
        let mut stream = Tunnel::open(url, target, protocol).await?;
        ensure!(stream.write(b"one")? == 3);
        ensure!(stream.write(b"two")? == 3);
        let mut received = Vec::new();
        while received.len() < 6 {
            let mut buf = [0; 3];
            match stream.read(&mut buf) {
                Ok(3) => received.extend_from_slice(&buf),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => tokio::task::yield_now().await,
                other => anyhow::bail!("unexpected Wisp reply {other:?}"),
            }
        }
        ensure!(received == b"onetwo");
        Ok::<_, anyhow::Error>(())
    };
    tokio::try_join!(echo(listener, target, protocol), client)?;
    Ok(())
}

#[tokio::test]
async fn loopback_websocket_credit_and_datagram_boundaries() -> Result<()> {
    let domain = cellar::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            for protocol in [Protocol::Tcp, Protocol::Udp] {
                cellar::asyncrt::timeout(Duration::from_secs(5), exchange(protocol))
                    .await
                    .map_err(|_| anyhow::anyhow!("relay timed out"))??;
            }
            Ok(())
        })
        .await;
    domain.shutdown().await;
    result?
}
