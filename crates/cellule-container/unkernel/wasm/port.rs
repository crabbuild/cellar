// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::{tty, vsock::Client};
use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use bytes::Bytes;
use cellule::asyncrt;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{client::conn::http1, Request};
use hyper_util::rt::TokioIo;
use serde_json::{json, Value};
use std::{io, time::Duration};

pub(super) async fn wait(client: &Client, port: u16, ms: u64) -> Result<()> {
    connect(client, port, ms).await.map(drop)
}

async fn connect(client: &Client, port: u16, ms: u64) -> Result<super::vsock::Stream> {
    let timeout = Duration::from_millis(ms);
    let start = asyncrt::instant();
    asyncrt::timeout(timeout, async {
        loop {
            match tty::connect(client, port).await {
                Ok(socket) => return Ok(socket),
                Err(e)
                    if e.downcast_ref::<io::Error>()
                        .is_some_and(|e| e.kind() == io::ErrorKind::ConnectionRefused) =>
                {
                    // A probe consumes one accept on a listening socket. Do
                    // not launch another handshake at the timeout boundary.
                    asyncrt::sleep(Duration::from_millis(50)).await;
                    ensure!(start.elapsed() < timeout, "guest port readiness timeout");
                }
                Err(e) => return Err(e),
            }
        }
    })
    .await
    .context("guest port readiness timeout")?
}

impl super::Guest {
    pub(in crate::unkernel) async fn open_tcp(&self, port: u16) -> Result<super::TcpStream> {
        connect(&self.client, port, 5000).await
    }

    /// The readiness handshake is the data socket. Probing separately
    /// would consume the sole accept of a one-shot server.
    pub(in crate::unkernel) async fn exchange(
        &self,
        port: u16,
        request: Vec<u8>,
        length: usize,
    ) -> Result<Vec<u8>> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        asyncrt::timeout(Duration::from_secs(15), async {
            let mut stream = connect(&self.client, port, 5000).await?;
            let (mut read, mut write) = tokio::io::split(&mut stream);
            let mut reply = vec![0; length];
            futures_util::future::try_join(write.write_all(&request), read.read_exact(&mut reply))
                .await?;
            Ok::<_, anyhow::Error>(reply)
        })
        .await
        .context("guest TCP exchange timeout")?
    }
}

pub(super) async fn fetch(
    client: &Client,
    port: u16,
    input: &Value,
    limit: usize,
) -> Result<Value> {
    let request = crate::values::input(&input["request"], limit)?;
    let url = url::Url::parse(&request.url)?;
    let path = &url[url::Position::BeforePath..url::Position::AfterQuery];
    let mut builder = Request::builder()
        .method(request.method.as_str())
        .uri(path)
        .header("host", format!("127.0.0.1:{port}"))
        .header("connection", "close");
    for (name, value) in request.headers {
        if !matches!(
            name.to_ascii_lowercase().as_str(),
            "host" | "connection" | "content-length" | "transfer-encoding" | "upgrade"
        ) {
            builder = builder.header(name, value);
        }
    }
    let req = builder.body(Full::new(Bytes::copy_from_slice(request.body.bytes())))?;
    let socket = tty::connect(client, port).await?;
    let (mut tx, conn) = http1::handshake(TokioIo::new(socket)).await?;
    let response = async move {
        let reply = tx.send_request(req).await?;
        let status = reply.status().as_u16();
        ensure!((200..600).contains(&status), "unsupported response status");
        let mut headers = Vec::new();
        for (name, value) in reply.headers() {
            headers.push((name.to_string(), value.to_str()?.to_owned()));
        }
        let data = Limited::new(reply.into_body(), limit)
            .collect()
            .await
            .map_err(|e| anyhow::anyhow!("guest response: {e}"))?
            .to_bytes();
        Ok::<_, anyhow::Error>(
            json!({"status":status,"headers":headers,"body":STANDARD.encode(data),"stream":null}),
        )
    };
    tokio::pin!(response);
    asyncrt::select_biased! {
        "accept a complete guest response before observing connection closure";
        result = &mut response => result,
        closed = conn => {
            closed?;
            response.await
        },
    }
}
