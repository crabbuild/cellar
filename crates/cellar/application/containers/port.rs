// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Shared-group container ports reached through the provider's fenced relay;
//! see `docs/design/multi-raft/cell-groups/container-sessions.md#ports`.
use super::backend::{ContainerReply, ContainerRequest, Handle};
use crate::application::{consensus::CommandFailure, http, Context, HandlerFuture};
use crate::application::{websocket, websocket_shared};
use crate::engine_api::{HttpResponse, RequestBody};
use anyhow::{anyhow, ensure, Result};
use std::time::Duration;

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
    pub(super) fn connect(
        &self,
        context: &Context,
        options: super::sockets::SocketOptions,
    ) -> Result<super::sockets::Socket> {
        self.container.connect_port(context, self.port, options)
    }

    pub(super) fn upgrade_websocket(
        &self,
        context: &Context,
        url: &str,
        headers: http::Headers,
        tags: Vec<String>,
    ) -> HandlerFuture<websocket::UpgradeResponse> {
        self.websocket(context, url, headers, Some(tags))
    }

    pub(super) fn connect_websocket(
        &self,
        context: &Context,
        url: &str,
        headers: http::Headers,
    ) -> HandlerFuture<websocket::UpgradeResponse> {
        self.websocket(context, url, headers, None)
    }

    fn websocket(
        &self,
        context: &Context,
        url: &str,
        headers: http::Headers,
        leased_tags: Option<Vec<String>>,
    ) -> HandlerFuture<websocket::UpgradeResponse> {
        let prepared = (|| -> Result<_> {
            self.container.check(context)?;
            if let Some(tags) = &leased_tags {
                websocket_shared::check_port_dial(context, tags)?;
            }
            let mut url = url::Url::parse(url)?;
            ensure!(
                matches!(url.scheme(), "http" | "https" | "ws" | "wss"),
                "invalid container port URL scheme"
            );
            url.set_scheme("http")
                .map_err(|_| anyhow!("invalid container port URL"))?;
            context.io.charge_subrequest().map_err(anyhow::Error::msg)?;
            let headers = headers.entries().collect();
            let port = self.port;
            let url = url.into();
            Ok(if leased_tags.is_some() {
                ContainerRequest::UpgradePort { port, url, headers }
            } else {
                ContainerRequest::ConnectPortWebSocket { port, url, headers }
            })
        })();
        let call = match prepared {
            Ok(request) => self.container.call(context, request),
            Err(error) => return refused(error),
        };
        let context = context.clone();
        let url = url.to_owned();
        Box::pin(async move {
            match (call.await?, leased_tags) {
                (
                    ContainerReply::PortUpgrade {
                        protocol,
                        headers,
                        relay,
                    },
                    Some(tags),
                ) => websocket_shared::stage_port_dial(&context, protocol, headers, relay, tags),
                (
                    ContainerReply::PolledPortUpgrade {
                        protocol,
                        headers,
                        stream,
                    },
                    None,
                ) => {
                    let socket = websocket::WebSocket::dialed_port(
                        &context, protocol, headers, url, stream,
                    )?;
                    Ok(websocket::UpgradeResponse::Upgraded(socket))
                }
                (
                    ContainerReply::Response {
                        status,
                        headers,
                        body,
                    },
                    _,
                ) => Ok(websocket::UpgradeResponse::Declined(HttpResponse {
                    status,
                    headers,
                    body,
                    stream: None,
                    websocket: None,
                    write_position: None,
                    observed_position: None,
                })),
                _ => Err(anyhow!("invalid container port upgrade")),
            }
        })
    }

    pub(super) fn new(context: &Context, container: Handle, port: u16) -> Result<Self> {
        container.check(context)?;
        ensure!(port != 0, "container port must be nonzero");
        Ok(Self { container, port })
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
