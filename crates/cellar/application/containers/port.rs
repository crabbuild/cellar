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
    pub(super) fn upgrade_websocket(
        &self,
        context: &Context,
        url: &str,
        headers: http::Headers,
    ) -> HandlerFuture<websocket::UpgradeResponse> {
        let prepared = (|| -> Result<_> {
            self.container.check(context)?;
            websocket_shared::check_dial(context)?;
            let mut url = url::Url::parse(url)?;
            ensure!(
                matches!(url.scheme(), "http" | "https" | "ws" | "wss"),
                "invalid container port URL scheme"
            );
            url.set_scheme("http")
                .map_err(|_| anyhow!("invalid container port URL"))?;
            context.io.charge_subrequest().map_err(anyhow::Error::msg)?;
            Ok(ContainerRequest::UpgradePort {
                port: self.port,
                url: url.into(),
                headers: headers.entries().collect(),
            })
        })();
        let call = match prepared {
            Ok(request) => self.container.call(context, request),
            Err(error) => return refused(error),
        };
        let context = context.clone();
        Box::pin(async move {
            match call.await? {
                ContainerReply::PortUpgrade {
                    protocol,
                    headers,
                    relay,
                } => websocket_shared::stage_port_dial(&context, protocol, headers, relay),
                ContainerReply::Response {
                    status,
                    headers,
                    body,
                } => Ok(websocket::UpgradeResponse::Declined(HttpResponse {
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

    /// Invocation-scoped port connects still require a transport adapter.
    /// The ownership check runs before the typed capability refusal.
    pub(super) fn unsupported(&self, context: &Context) -> anyhow::Error {
        match self.container.check(context) {
            Ok(()) => CommandFailure::UnsupportedCapability.into(),
            Err(error) => error,
        }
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
