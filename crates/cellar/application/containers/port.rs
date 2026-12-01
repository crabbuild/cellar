// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Shared-group container ports reached through the provider's fenced relay;
//! see `docs/design/multi-raft/cell-groups/container-sessions.md#ports`.
use super::{
    backend::{ContainerReply, ContainerRequest, Handle},
    session,
};
use crate::application::{
    consensus::CommandFailure,
    http,
    sockets::{Socket, SocketAddress, SocketOptions},
    Context, HandlerFuture,
};
use crate::engine_api::{HttpResponse, RequestBody};
use anyhow::{anyhow, ensure, Result};
use futures_util::future::BoxFuture;
use std::{
    io,
    pin::Pin,
    sync::Arc,
    task::{ready, Poll},
    time::Duration,
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// A port capability bound to the container handle. It holds no connection:
/// each call is one provider operation under the calling invocation.
#[derive(Clone)]
pub(super) struct Port {
    container: Handle,
    port: u16,
}

pub(super) fn refused<T: Send + 'static>(error: anyhow::Error) -> HandlerFuture<T> {
    Box::pin(async move { Err(error) })
}

impl Port {
    pub(super) fn new(context: &Context, container: Handle, port: u16) -> Result<Self> {
        container.check(context)?;
        ensure!(port != 0, "container port must be nonzero");
        Ok(Self { container, port })
    }

    /// WebSockets need a provider session transport in the WebSocket host,
    /// which no adapter supplies yet. The ownership check runs first; the
    /// refusal precedes any provider I/O.
    pub(super) fn unsupported(&self, context: &Context) -> anyhow::Error {
        match self.container.check(context) {
            Ok(()) => CommandFailure::UnsupportedCapability.into(),
            Err(error) => error,
        }
    }

    /// A TCP connection through the provider's relay. The socket opens as a
    /// dial does, without an explicit wait: its opening is one provider
    /// mutation under this invocation, and only this invocation can use it.
    /// A lost opening reply is reconciled, never replayed.
    pub(super) fn connect(&self, context: &Context, options: SocketOptions) -> Result<Socket> {
        self.container.check(context)?;
        let opening = self
            .container
            .call(context, ContainerRequest::Connect { port: self.port });
        let container = self.container.clone();
        let owner = context.clone();
        let stream = async move {
            let ContainerReply::Session(opened) = opening.await? else {
                anyhow::bail!("invalid container port connection");
            };
            let exec = Arc::new(session::Exec::new(&owner, container, opened)?);
            Ok(Box::new(Relayed {
                exec,
                context: owner,
                unread: Vec::new(),
                eof: false,
                reading: None,
                writing: None,
                closing: None,
            }) as crate::host_tcp::Duplex)
        };
        context.connect_relayed(
            SocketAddress::new("127.0.0.1", self.port)?,
            options,
            Box::pin(stream),
        )
    }

    /// One observation: the provider polls whether the port listens, without
    /// connecting to it, until the timeout or the invocation's deadline.
    pub(super) fn wait_ready(&self, context: &Context, timeout: Duration) -> HandlerFuture<()> {
        let call = self.container.call(
            context,
            ContainerRequest::WaitPort {
                port: self.port,
                timeout,
            },
        );
        Box::pin(async move {
            match call.await? {
                ContainerReply::Running(true) => Ok(()),
                ContainerReply::Running(false) => {
                    Err(anyhow!("container port did not accept connections in time"))
                }
                _ => Err(anyhow!("invalid container port observation")),
            }
        })
    }

    /// One provider mutation with a receipt. The body must already be in
    /// hand; a request stream refuses before any effect.
    pub(super) fn fetch(
        &self,
        context: &Context,
        request: http::OutboundRequest,
    ) -> HandlerFuture<HttpResponse> {
        let prepared = (|| -> Result<ContainerRequest> {
            self.container.check(context)?;
            let url = url::Url::parse(&request.url)?;
            ensure!(
                matches!(url.scheme(), "http" | "https" | "ws" | "wss"),
                "invalid container port URL scheme"
            );
            let mut target = url.path().to_owned();
            if let Some(query) = url.query() {
                target.push('?');
                target.push_str(query);
            }
            let body = match request.body {
                None => Vec::new(),
                Some(RequestBody::Bytes(bytes)) => bytes.to_vec(),
                Some(RequestBody::Stream(_)) => {
                    anyhow::bail!(CommandFailure::UnsupportedCapability)
                }
            };
            let method = http::normalize_method(&request.method)?;
            context.io.charge_subrequest().map_err(anyhow::Error::msg)?;
            Ok(ContainerRequest::FetchPort {
                port: self.port,
                method,
                target,
                headers: request.headers,
                body,
            })
        })();
        let request = match prepared {
            Ok(request) => request,
            Err(error) => return refused(error),
        };
        let call = self.container.call(context, request);
        Box::pin(async move {
            match call.await? {
                ContainerReply::Response {
                    status,
                    headers,
                    body,
                } => Ok(HttpResponse {
                    status,
                    body,
                    stream: None,
                    headers,
                    websocket: None,
                    write_position: None,
                    observed_position: None,
                }),
                _ => Err(anyhow!("invalid container port response")),
            }
        })
    }
}

type Pending<T> = BoxFuture<'static, Result<T>>;

/// A provider port session as the byte stream of an ordinary socket: reads
/// are positional session reads, writes sequenced controls and shutdown
/// closes the relay's stdin. Each passes the opening invocation's checks, so
/// the socket fails once that invocation ends. Dropping it releases nothing;
/// the provider ends the session at the opening deadline or revocation.
struct Relayed {
    exec: Arc<session::Exec>,
    context: Context,
    unread: Vec<u8>,
    eof: bool,
    reading: Option<Pending<Vec<u8>>>,
    writing: Option<(Pending<()>, usize)>,
    closing: Option<Pending<()>>,
}

fn failed(error: anyhow::Error) -> io::Error {
    io::Error::other(format!("{error:#}"))
}

impl AsyncRead for Relayed {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        while this.unread.is_empty() && !this.eof {
            let reading = this.reading.get_or_insert_with(|| {
                let (exec, context) = (this.exec.clone(), this.context.clone());
                Box::pin(async move { exec.read_stdout(&context).await })
            });
            let bytes = ready!(reading.as_mut().poll(cx));
            this.reading = None;
            this.unread = bytes.map_err(failed)?;
            this.eof = this.unread.is_empty();
        }
        let count = this.unread.len().min(buf.remaining());
        buf.put_slice(&this.unread[..count]);
        this.unread.drain(..count);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for Relayed {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        // A pending write keeps the bytes it started with; callers repeat
        // the same buffer until it completes.
        let (writing, count) = this.writing.get_or_insert_with(|| {
            let (exec, context, bytes) = (this.exec.clone(), this.context.clone(), buf.to_vec());
            let write: Pending<()> = Box::pin(async move { exec.write(&context, &bytes).await });
            (write, buf.len())
        });
        let count = *count;
        let written = ready!(writing.as_mut().poll(cx));
        this.writing = None;
        Poll::Ready(written.map(|()| count).map_err(failed))
    }

    /// A write completes only once the provider applied it.
    fn poll_flush(self: Pin<&mut Self>, _: &mut std::task::Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let closing = this.closing.get_or_insert_with(|| {
            let (exec, context) = (this.exec.clone(), this.context.clone());
            Box::pin(async move { exec.close_stdin(&context).await })
        });
        let closed = ready!(closing.as_mut().poll(cx));
        this.closing = None;
        Poll::Ready(closed.map_err(failed))
    }
}
