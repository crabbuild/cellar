// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::unkernel::Gateway;
use tokio::net::TcpListener;
#[path = "../../tests/support/wisp_handshake.rs"]
mod handshake;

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

async fn echo(
    listener: TcpListener,
    target: SocketAddr,
    protocol: Protocol,
    fragmented: bool,
) -> Result<()> {
    let mut ws = handshake::accept(&listener, fragmented).await?;
    ensure!(&*ws.read_frame().await?.payload == connect(protocol, target));
    for payload in [b"one", b"two"] {
        let data = packet(2, payload);
        ensure!(&*ws.read_frame().await?.payload == data);
        if protocol == Protocol::Tcp {
            handshake::send(&mut ws, &packet(3, &1u32.to_le_bytes()), fragmented).await?;
        }
        handshake::send(&mut ws, &data, fragmented).await?;
    }
    handshake::send(&mut ws, &packet(4, &[2]), fragmented).await?;
    Ok(())
}

async fn exchange(protocol: Protocol, fragmented: bool) -> Result<()> {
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
    tokio::try_join!(echo(listener, target, protocol, fragmented), client)?;
    Ok(())
}

#[tokio::test]
async fn loopback_websocket_credit_and_datagram_boundaries() -> Result<()> {
    let domain = cellule::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            for protocol in [Protocol::Tcp, Protocol::Udp] {
                for fragmented in [false, true] {
                    cellule::asyncrt::timeout(
                        Duration::from_secs(5),
                        exchange(protocol, fragmented),
                    )
                    .await
                    .map_err(|_| anyhow::anyhow!("relay timed out"))??;
                }
            }
            Ok(())
        })
        .await;
    domain.shutdown().await;
    result?
}

#[test]
fn message_limits_cover_every_fragment_including_credit() -> Result<()> {
    for limit in [9, MAX_PACKET] {
        let mut fragments = Fragments::default();
        let data = vec![7; limit];
        for split in [0, 1, 4, 5, limit - 1, limit] {
            let head = Frame::new(false, OpCode::Binary, None, (&data[..split]).into());
            let tail = Frame::new(true, OpCode::Continuation, None, (&data[split..]).into());
            assert!(fragments.push(head, limit)?.is_none());
            assert_eq!(
                fragments.push(tail, limit)?.as_deref(),
                Some(data.as_slice())
            );
        }
        let full = Frame::new(false, OpCode::Binary, None, data.as_slice().into());
        assert!(fragments.push(full, limit)?.is_none());
        let tail = Frame::new(true, OpCode::Continuation, None, vec![0].into());
        assert!(fragments.push(tail, limit).is_err());
        let over = Frame::binary(vec![0; limit + 1].into());
        assert!(Fragments::default().push(over, limit).is_err());
    }
    Ok(())
}

#[test]
fn incomplete_messages_cannot_be_replaced_or_mistaken_for_close() -> Result<()> {
    let mut fragments = Fragments::default();
    let orphan = Frame::new(true, OpCode::Continuation, None, vec![1].into());
    assert!(fragments.push(orphan, MAX_PACKET).is_err());
    for opcode in [OpCode::Text, OpCode::Binary, OpCode::Close] {
        let mut fragments = Fragments::default();
        let head = Frame::new(false, OpCode::Binary, None, packet(4, &[2]).into());
        assert!(fragments.push(head, MAX_PACKET)?.is_none());
        let other = Frame::new(true, opcode, None, vec![0].into());
        assert!(fragments.push(other, MAX_PACKET).is_err());
    }
    Ok(())
}
