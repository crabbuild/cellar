// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! An in-process HTTP relay that loses one committed reply.
//!
//! The relay forwards a whole request to its upstream. When armed, it closes
//! the client connection at the first bytes of a successful (`200`) response
//! instead of forwarding them, so the server committed the operation but its
//! caller never learns the outcome. Any other response passes through and the
//! relay stays armed. Callers must reconcile through independent state and a
//! retry with the original identity.
// A test-process proxy, outside every node's execution domain.
#![allow(clippy::disallowed_methods)]
use anyhow::{ensure, Result};
use std::{
    net::SocketAddr,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};

const SUCCESS: &[u8] = b"HTTP/1.1 200";

pub struct Relay {
    address: SocketAddr,
    armed: Arc<AtomicUsize>,
    dropped: Arc<AtomicUsize>,
    task: JoinHandle<()>,
}

impl Relay {
    /// Listen on loopback and forward each connection to `upstream`.
    pub async fn start(upstream: SocketAddr) -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let armed = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicUsize::new(0));
        let (arming, counting) = (armed.clone(), dropped.clone());
        let task = tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let (armed, dropped) = (arming.clone(), counting.clone());
                tokio::spawn(async move {
                    let _ = relay(client, upstream, armed, dropped).await;
                });
            }
        });
        Ok(Self {
            address,
            armed,
            dropped,
            task,
        })
    }

    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// Lose the next successful reply.
    pub fn arm(&self) {
        self.armed.fetch_add(1, Ordering::SeqCst);
    }

    /// Replies this relay has lost.
    pub fn dropped(&self) -> usize {
        self.dropped.load(Ordering::SeqCst)
    }

    /// Check that exactly `expected` replies were lost and no arm is pending.
    pub fn settled(&self, expected: usize) -> Result<()> {
        ensure!(
            self.dropped() == expected && self.armed.load(Ordering::SeqCst) == 0,
            "relay lost {} replies with {} armed; expected {expected}",
            self.dropped(),
            self.armed.load(Ordering::SeqCst)
        );
        Ok(())
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn relay(
    client: TcpStream,
    upstream: SocketAddr,
    armed: Arc<AtomicUsize>,
    dropped: Arc<AtomicUsize>,
) -> Result<()> {
    let server = TcpStream::connect(upstream).await?;
    let (mut client_read, mut client_write) = client.into_split();
    let (mut server_read, mut server_write) = server.into_split();
    let requests = tokio::spawn(async move {
        let _ = tokio::io::copy(&mut client_read, &mut server_write).await;
        let _ = server_write.shutdown().await;
    });
    let mut buffer = vec![0; 16 * 1024];
    let mut first = 0;
    while first < SUCCESS.len() {
        let read = server_read.read(&mut buffer[first..]).await?;
        if read == 0 {
            break;
        }
        first += read;
    }
    // A successful status line means the server finished and committed.
    let lose = buffer[..first].starts_with(SUCCESS)
        && armed
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |armed| {
                armed.checked_sub(1)
            })
            .is_ok();
    if lose {
        dropped.fetch_add(1, Ordering::SeqCst);
        requests.abort();
        return Ok(());
    }
    client_write.write_all(&buffer[..first]).await?;
    tokio::io::copy(&mut server_read, &mut client_write).await?;
    client_write.shutdown().await?;
    requests.abort();
    Ok(())
}
