// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The fenced path to a container port. `NetworkMode: none` leaves the
//! container only its loopback interface, so the backend reaches a port
//! through a relay it starts inside the container's own network namespace:
//! the image's busybox `nc`, connected to 127.0.0.1 on the granted port, with
//! its stdin and stdout carried by the backend's own Engine exec stream.
//! Nothing is exposed on any network. A leased relay survives owner-term
//! changes and closes when custody ends or the binding is revoked.
use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::header::{CONNECTION, HOST};
use serde_json::{json, Value};
use std::{
    io,
    pin::Pin,
    task::{ready, Context, Poll},
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadBuf};

/// The relay binary. The scaffold guarantees only `/bin/sleep`; an image
/// without busybox has no relay, and port calls refuse.
pub(super) const RELAY: &str = "/bin/busybox";

/// Exec options for a relay to the granted loopback port only.
pub(super) fn relay(port: u16) -> Value {
    json!({"cmd": [RELAY, "nc", "127.0.0.1", port.to_string()]})
}

/// A single TCP connect, with BusyBox's connection confirmation on stderr.
pub(super) fn connect(port: u16) -> Value {
    json!({"cmd": [RELAY, "nc", "-v", "127.0.0.1", port.to_string()]})
}

/// Consume only through the relay's connect confirmation. Docker may deliver
/// stdout first. Preserve those bytes within the same session window.
pub(super) async fn confirm_connect(
    stream: &mut (impl AsyncRead + Unpin),
    port: u16,
    limit: usize,
    stdout: &mut Vec<u8>,
    mut stderr: Vec<u8>,
) -> Result<()> {
    let ready = format!("127.0.0.1 (127.0.0.1:{port}) open\n");
    ensure!(stdout.len() <= limit, "TCP relay opening window exceeded");
    loop {
        ensure!(
            ready.as_bytes().starts_with(&stderr),
            "TCP relay refused the connection"
        );
        if stderr == ready.as_bytes() {
            return Ok(());
        }
        let mut header = [0; 8];
        stream.read_exact(&mut header).await?;
        ensure!(header[1..4] == [0, 0, 0], "invalid TCP relay frame");
        let length = u32::from_be_bytes(header[4..].try_into()?) as usize;
        let (destination, bound) = match header[0] {
            1 => (&mut *stdout, limit),
            2 => (&mut stderr, ready.len()),
            _ => anyhow::bail!("unexpected TCP relay stream"),
        };
        ensure!(
            length <= bound.saturating_sub(destination.len()),
            "TCP relay opening window exceeded"
        );
        let start = destination.len();
        destination.resize(start + length, 0);
        stream.read_exact(&mut destination[start..]).await?;
    }
}

/// Exec options that list the container's TCP sockets. Reading the tables
/// observes listeners without connecting to the application. A kernel
/// without IPv6 lacks the second table; the relay's error goes to stderr.
pub(super) fn sockets() -> Value {
    json!({"cmd": [RELAY, "cat", "/proc/net/tcp", "/proc/net/tcp6"]})
}

/// Whether `/proc/net/tcp` or `tcp6` text lists a listener on `port`.
pub(super) fn listening(table: &str, port: u16) -> bool {
    table.lines().any(|line| {
        let mut fields = line.split_whitespace();
        let (Some(_), Some(local), Some(_), Some(state)) =
            (fields.next(), fields.next(), fields.next(), fields.next())
        else {
            return false;
        };
        state == "0A"
            && local
                .rsplit_once(':')
                .and_then(|(_, hex)| u16::from_str_radix(hex, 16).ok())
                == Some(port)
    })
}

/// A port call that ended without its result, recorded as the receipt: an
/// image without the relay, or an exchange whose request may have reached
/// the application and is never resent.
pub(super) fn failure(reason: &str) -> Value {
    json!({ "failure": reason })
}

/// Engine exec output as one byte stream: stdout frames in order. Stderr
/// frames, the relay's own diagnostics, are discarded. Writes are stdin.
pub(super) struct Demux<S> {
    inner: S,
    header: [u8; 8],
    filled: usize,
    remaining: usize,
    stdout: bool,
}

impl<S> Demux<S> {
    pub(super) fn new(inner: S) -> Self {
        Self {
            inner,
            header: [0; 8],
            filled: 0,
            remaining: 0,
            stdout: false,
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Demux<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        loop {
            if this.remaining == 0 {
                while this.filled < this.header.len() {
                    let mut header = ReadBuf::new(&mut this.header[this.filled..]);
                    ready!(Pin::new(&mut this.inner).poll_read(cx, &mut header))?;
                    let read = header.filled().len();
                    if read == 0 {
                        return Poll::Ready(if this.filled == 0 {
                            Ok(())
                        } else {
                            Err(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "truncated Docker exec frame header",
                            ))
                        });
                    }
                    this.filled += read;
                }
                this.filled = 0;
                if !matches!(this.header[0], 1 | 2) || this.header[1..4] != [0, 0, 0] {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid Docker exec output frame",
                    )));
                }
                this.stdout = this.header[0] == 1;
                this.remaining = u32::from_be_bytes([
                    this.header[4],
                    this.header[5],
                    this.header[6],
                    this.header[7],
                ]) as usize;
                continue;
            }
            let mut scratch = [0u8; 8192];
            let wanted = if this.stdout {
                this.remaining.min(buf.remaining())
            } else {
                this.remaining
            }
            .min(scratch.len());
            if wanted == 0 {
                return Poll::Ready(Ok(()));
            }
            let mut chunk = ReadBuf::new(&mut scratch[..wanted]);
            ready!(Pin::new(&mut this.inner).poll_read(cx, &mut chunk))?;
            let read = chunk.filled().len();
            if read == 0 {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "truncated Docker exec frame",
                )));
            }
            this.remaining -= read;
            if this.stdout {
                buf.put_slice(&scratch[..read]);
                return Poll::Ready(Ok(()));
            }
        }
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Demux<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

/// One HTTP/1.1 exchange over a relay stream, bounded by `until` (monotonic
/// milliseconds) and by `limit` bytes of response headers and body together.
/// Redirects are returned, never followed. Every outcome is a value: the
/// provider records it as the operation's receipt.
pub(super) async fn exchange<S>(
    stream: S,
    port: u16,
    request: &cellule::sdk::Request,
    limit: usize,
    until: u64,
) -> Result<Value>
where
    S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
{
    let mut builder = hyper::Request::builder()
        .method(request.method.as_str())
        .uri(request.url.as_str())
        .header(HOST, format!("127.0.0.1:{port}"))
        // The relay exits once the application closes the connection.
        .header(CONNECTION, "close");
    for (name, value) in &request.headers {
        if !name.eq_ignore_ascii_case("host") && !name.eq_ignore_ascii_case("connection") {
            builder = builder.header(name.as_str(), value.as_str());
        }
    }
    let outgoing = builder
        .body(Full::new(Bytes::copy_from_slice(request.body.bytes())))
        .context("invalid container port request")?;
    let exchanged = cellule::asyncrt::timeout_at(until, async move {
        let (mut sender, connection) =
            hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(Demux::new(stream)))
                .await?;
        let operation = async move {
            let response = sender.send_request(outgoing).await?;
            let status = response.status().as_u16();
            let mut size = 0usize;
            let mut headers = Vec::new();
            for (name, value) in response.headers() {
                let value = String::from_utf8_lossy(value.as_bytes()).into_owned();
                size = size.saturating_add(name.as_str().len() + value.len());
                headers.push((name.as_str().to_owned(), value));
            }
            let budget = limit.saturating_sub(size);
            let body = match Limited::new(response.into_body(), budget).collect().await {
                Ok(body) => body.to_bytes(),
                Err(_) if size > limit => return Ok::<_, anyhow::Error>(failure("oversized")),
                Err(error)
                    if error
                        .downcast_ref::<http_body_util::LengthLimitError>()
                        .is_some() =>
                {
                    return Ok(failure("oversized"))
                }
                Err(_) => return Ok(failure("transport")),
            };
            if size > limit {
                return Ok(failure("oversized"));
            }
            Ok(json!({"status": status, "headers": headers, "body": STANDARD.encode(&body)}))
        };
        tokio::pin!(operation);
        tokio::pin!(connection);
        cellule::asyncrt::select! {
            result = &mut operation => result,
            closed = &mut connection => match closed {
                // The application may answer and close before the body is
                // taken; the response is still complete.
                Ok(()) => operation.await,
                Err(_) => Ok(failure("transport")),
            },
        }
    })
    .await;
    Ok(match exchanged {
        Ok(Ok(value)) => value,
        Ok(Err(_)) => failure("transport"),
        Err(_) => failure("timeout"),
    })
}

#[cfg(test)]
#[path = "relay_tests.rs"]
mod tests;
