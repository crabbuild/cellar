// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use anyhow::{ensure, Result};
use base64::Engine as _;
use fastwebsockets::{Frame, OpCode, Role, WebSocket};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

pub async fn accept(listener: &TcpListener, fragmented: bool) -> Result<WebSocket<TcpStream>> {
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
    let credit = [3, 0, 0, 0, 0, 1, 0, 0, 0];
    if fragmented {
        ws.write_frame(Frame::new(
            false,
            OpCode::Binary,
            None,
            (&credit[..2]).into(),
        ))
        .await?;
        ws.write_frame(Frame::new(
            true,
            OpCode::Ping,
            None,
            b"ready".as_slice().into(),
        ))
        .await?;
        let frame = ws.read_frame().await?;
        ensure!(frame.opcode == OpCode::Pong && &*frame.payload == b"ready");
        ws.write_frame(Frame::new(
            true,
            OpCode::Continuation,
            None,
            (&credit[2..]).into(),
        ))
        .await?;
    } else {
        ws.write_frame(Frame::binary(credit.as_slice().into()))
            .await?;
    }
    Ok(ws)
}

pub async fn send(ws: &mut WebSocket<TcpStream>, packet: &[u8], fragmented: bool) -> Result<()> {
    if fragmented {
        let mid = 5 + (packet.len() - 5) / 2;
        ws.write_frame(Frame::new(
            false,
            OpCode::Binary,
            None,
            (&packet[..3]).into(),
        ))
        .await?;
        ws.write_frame(Frame::new(
            false,
            OpCode::Continuation,
            None,
            (&packet[3..mid]).into(),
        ))
        .await?;
        ws.write_frame(Frame::pong(b"alive".as_slice().into()))
            .await?;
        ws.write_frame(Frame::new(
            true,
            OpCode::Continuation,
            None,
            (&packet[mid..]).into(),
        ))
        .await?;
    } else {
        ws.write_frame(Frame::binary(packet.into())).await?;
    }
    Ok(())
}
