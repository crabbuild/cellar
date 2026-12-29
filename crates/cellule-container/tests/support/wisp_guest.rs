// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Run the normal DHCP, DNS, HTTP, datagram, accounting and receipt checks
//! through a local relay that independently validates both pinned endpoints.
use anyhow::{ensure, Result};
use cellule_container::{
    unkernel::{Config, Gateway, Image},
    Ownership,
};
use fastwebsockets::{Frame, OpCode};
use std::{sync::Arc, time::Duration};
use tokio::net::TcpListener;

#[path = "wisp_handshake.rs"]
mod handshake;

async fn relay(listener: &TcpListener, kind: u8, port: u16) -> Result<()> {
    let mut ws = handshake::accept(listener).await?;
    let mut connect = vec![1, 1, 0, 0, 0, kind];
    connect.extend_from_slice(&port.to_le_bytes());
    connect.extend_from_slice(b"192.0.2.8");
    ensure!(&*ws.read_frame().await?.payload == connect);
    let mut request = Vec::new();
    loop {
        let frame = ws.read_frame().await?;
        ensure!(frame.opcode == OpCode::Binary && frame.payload.starts_with(&[2, 1, 0, 0, 0]));
        request.extend_from_slice(&frame.payload[5..]);
        ensure!(request.len() <= 4096);
        if kind == 2 || request.ends_with(b"\r\n\r\n") {
            break;
        }
        ws.write_frame(Frame::binary(vec![3, 1, 0, 0, 0, 1, 0, 0, 0].into()))
            .await?;
    }
    let body = if kind == 1 {
        ensure!(request.starts_with(b"GET / HTTP/1."));
        let mut response =
            b"HTTP/1.1 200 OK\r\nContent-Length: 70000\r\nConnection: close\r\n\r\n".to_vec();
        response.extend_from_slice(&vec![b'x'; 70000]);
        response
    } else {
        ensure!(request == b"question");
        b"answer".to_vec()
    };
    for chunk in body.chunks(8192) {
        let mut packet = vec![2, 1, 0, 0, 0];
        packet.extend_from_slice(chunk);
        ws.write_frame(Frame::binary(packet.into())).await?;
    }
    ws.write_frame(Frame::binary(vec![4, 1, 0, 0, 0, 2].into()))
        .await?;
    Ok(())
}

pub(super) async fn check(
    image: Arc<Image>,
    scope: &str,
    step: &str,
    tcp: u16,
    udp: u16,
) -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("ws://{}/wisp/", listener.local_addr()?);
    let policy = Gateway::default()
        .allow_wisp_tcp("web.test", format!("192.0.2.8:{tcp}").parse()?, &url)?
        .allow_wisp_udp("echo.test", format!("192.0.2.8:{udp}").parse()?, &url)?;
    let config = Config::wasmtime("Counter", image, Ownership::LocalChecksAndExpiry)?
        .allow_network("private", Default::default())?
        .allow_gateway(scope, policy)?;
    let serve = async {
        relay(&listener, 1, tcp).await?;
        relay(&listener, 2, udp).await
    };
    let directory = tempfile::tempdir()?;
    let steps = [(step, 0)];
    tokio::time::timeout(Duration::from_secs(40), async {
        tokio::try_join!(serve, super::exercise(&directory, config, 1, 60, &steps))
    })
    .await??;
    Ok(())
}
