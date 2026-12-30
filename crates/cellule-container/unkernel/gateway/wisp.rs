// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A private Wisp v1 connection per flow. The gateway owns and polls the
//! transport future. Dropping a flow also drops all buffered relay traffic.
use super::policy::Protocol;
use anyhow::{ensure, Result};
use bytes::Bytes;
use fastwebsockets::{Frame, OpCode, Payload};
use futures_util::{future::BoxFuture, FutureExt};
use std::{io, net::SocketAddr, time::Duration};
use tokio::sync::mpsc;

const LIMIT: usize = 64 * 1024;
const MAX_PACKET: usize = LIMIT + 5;
const ID: u32 = 1; // Each WebSocket carries just one stream.

fn packet(op: u8, payload: &[u8]) -> Vec<u8> {
    let mut data = Vec::with_capacity(5 + payload.len());
    data.push(op);
    data.extend_from_slice(&ID.to_le_bytes());
    data.extend_from_slice(payload);
    data
}

fn connect(protocol: Protocol, target: SocketAddr) -> Vec<u8> {
    let mut data = vec![match protocol {
        Protocol::Tcp => 1,
        Protocol::Udp => 2,
    }];
    data.extend_from_slice(&target.port().to_le_bytes());
    data.extend_from_slice(target.ip().to_string().as_bytes());
    packet(1, &data)
}

fn credit(data: &[u8], id: u32) -> Result<u32> {
    ensure!(
        data.len() == 9 && data[0] == 3 && data[1..5] == id.to_le_bytes(),
        "invalid Wisp credit"
    );
    Ok(u32::from_le_bytes(data[5..].try_into()?))
}

// WebSocket frames may split the Wisp header itself. Only complete messages
// can advance credit, deliver a datagram or signal a successful close.
#[derive(Default)]
struct Fragments {
    pending: Option<Vec<u8>>,
}

impl Fragments {
    fn push(&mut self, frame: Frame<'_>, limit: usize) -> Result<Option<Bytes>> {
        match frame.opcode {
            OpCode::Binary if self.pending.is_none() => {
                ensure!(frame.payload.len() <= limit, "oversized Wisp message");
                if frame.fin {
                    return Ok(Some(match frame.payload {
                        Payload::Bytes(bytes) => bytes.freeze(),
                        Payload::Owned(bytes) => bytes.into(),
                        borrowed => Bytes::copy_from_slice(&borrowed),
                    }));
                }
                self.pending = Some(frame.payload.into());
                Ok(None)
            }
            OpCode::Continuation => {
                let Some(bytes) = &mut self.pending else {
                    anyhow::bail!("unexpected Wisp continuation");
                };
                ensure!(
                    frame.payload.len() <= limit.saturating_sub(bytes.len()),
                    "oversized Wisp message"
                );
                bytes.extend_from_slice(&frame.payload);
                if frame.fin {
                    Ok(self.pending.take().map(Bytes::from))
                } else {
                    Ok(None)
                }
            }
            _ => anyhow::bail!("invalid Wisp frame sequence"),
        }
    }
}

pub(super) struct Tunnel {
    outbound: Option<mpsc::Sender<Vec<u8>>>,
    inbound: mpsc::Receiver<Bytes>,
    remaining: Bytes,
    driver: Option<BoxFuture<'static, Result<()>>>,
    failed: bool,
    datagram: bool,
}

impl Tunnel {
    pub async fn open(relay: String, target: SocketAddr, protocol: Protocol) -> io::Result<Self> {
        cellule::asyncrt::timeout(Duration::from_secs(5), Self::start(relay, target, protocol))
            .await
            .map_err(|_| io::ErrorKind::TimedOut)?
            .map_err(io::Error::other)
    }

    async fn start(relay: String, target: SocketAddr, protocol: Protocol) -> Result<Self> {
        let mut ws = cellule::ws_client::connect(&relay, Default::default())
            .await
            .map_err(|_| anyhow::anyhow!("Wisp handshake failed"))?
            .socket;
        // fastwebsockets uses an exclusive bound on each frame. Also
        // bound the aggregate, with room for control frames at startup.
        ws.set_max_message_size(126);
        ws.set_auto_pong(false);
        let mut fragments = Fragments::default();
        let mut available = loop {
            let frame = ws.read_frame().await?;
            match frame.opcode {
                OpCode::Ping => ws.write_frame(Frame::pong(frame.payload)).await?,
                OpCode::Pong => {}
                _ => {
                    if let Some(data) = fragments.push(frame, 9)? {
                        break credit(&data, 0)?;
                    }
                }
            }
            tokio::task::yield_now().await;
        };
        ensure!(available > 0, "Wisp refused credit");
        let request = connect(protocol, target);
        ws.write_frame(Frame::binary(request.into())).await?;
        ws.set_auto_close(false);
        ws.set_max_message_size(MAX_PACKET + 1);
        let (mut reader, mut writer) = ws.split(tokio::io::split);
        let (outbound, mut send) = mpsc::channel::<Vec<u8>>(2);
        let (receive, inbound) = mpsc::channel(2);
        let datagram = protocol == Protocol::Udp;
        let driver = async move {
            // Preserve the read future across writes, even on partial headers.
            let mut no_reply = |_| std::future::ready(Ok::<_, io::Error>(()));
            loop {
                let read = reader.read_frame(&mut no_reply);
                tokio::pin!(read);
                let frame = loop {
                    cellule::asyncrt::select! {
                        frame = &mut read => break frame?,
                        data = send.recv(), if datagram || available > 0 => {
                            let Some(data) = data else {
                                writer.write_frame(Frame::binary(packet(4, &[2]).into())).await?;
                                return Ok(());
                            };
                            writer.write_frame(Frame::binary(data.into())).await?;
                            if !datagram { available -= 1; }
                        }
                    }
                };
                match frame.opcode {
                    OpCode::Ping => writer.write_frame(Frame::pong(frame.payload)).await?,
                    OpCode::Pong => {}
                    _ => {
                        if let Some(data) = fragments.push(frame, MAX_PACKET)? {
                            ensure!(
                                data.len() >= 5 && data[1..5] == ID.to_le_bytes(),
                                "invalid Wisp stream"
                            );
                            match data[0] {
                                2 if datagram || data.len() > 5 => {
                                    if receive.send(data.slice(5..)).await.is_err() {
                                        return Ok(());
                                    }
                                }
                                3 if !datagram => available = credit(&data, ID)?,
                                4 if data.len() == 6 && matches!(data[5], 1 | 2) => return Ok(()),
                                _ => anyhow::bail!("Wisp stream error"),
                            }
                        }
                    }
                }
                tokio::task::yield_now().await;
            }
        }
        .boxed();
        Ok(Self {
            outbound: Some(outbound),
            inbound,
            remaining: Bytes::new(),
            driver: Some(driver),
            failed: false,
            datagram,
        })
    }

    fn poll(&mut self) {
        if let Some(done) = self
            .driver
            .as_mut()
            .and_then(|driver| driver.as_mut().now_or_never())
        {
            self.failed = done.is_err();
            self.driver = None;
        }
    }

    pub fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.poll();
        let tx = self.outbound.as_ref().ok_or(io::ErrorKind::BrokenPipe)?;
        let slot = tx.try_reserve().map_err(|e| match e {
            mpsc::error::TrySendError::Closed(_) => io::ErrorKind::BrokenPipe,
            mpsc::error::TrySendError::Full(_) => io::ErrorKind::WouldBlock,
        })?;
        slot.send(packet(2, data));
        self.poll();
        Ok(data.len())
    }

    pub fn read(&mut self, data: &mut [u8]) -> io::Result<usize> {
        self.poll();
        if self.remaining.is_empty() {
            self.remaining = match self.inbound.try_recv() {
                Ok(data) => data,
                Err(mpsc::error::TryRecvError::Empty) => {
                    return Err(io::ErrorKind::WouldBlock.into())
                }
                Err(_) if self.failed || self.datagram => {
                    return Err(io::ErrorKind::ConnectionReset.into())
                }
                Err(_) => return Ok(0),
            };
        }
        let n = data.len().min(self.remaining.len());
        data[..n].copy_from_slice(&self.remaining.split_to(n));
        if self.datagram {
            self.remaining = Bytes::new();
        }
        Ok(n)
    }

    pub fn finish(&mut self) {
        self.outbound.take();
        self.poll();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relay_uses_pinned_ip_and_checks_credit_stream() -> Result<()> {
        let target = "192.0.2.42:443".parse()?;
        assert_eq!(
            connect(Protocol::Tcp, target),
            b"\x01\x01\0\0\0\x01\xbb\x01192.0.2.42"
        );
        assert_eq!(connect(Protocol::Udp, target)[5], 2);
        let frame = packet(3, &64u32.to_le_bytes());
        assert_eq!(credit(&frame, 1)?, 64);
        assert!(credit(&frame, 0).is_err());
        assert!(credit(&frame[..8], 1).is_err());
        Ok(())
    }
}

#[cfg(test)]
#[path = "wisp_tests.rs"]
mod exchange;
