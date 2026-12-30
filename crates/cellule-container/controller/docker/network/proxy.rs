// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use bytes::Bytes;
use cellule::{engine_api::RequestBody, sdk::Request};
use cellule_egress::{wire, Destination, Host, Protocol};
use futures_util::{stream::FuturesUnordered, StreamExt};
use http_body_util::{BodyExt, Full};
use hyper::{body::Incoming, header, HeaderMap, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, BufReader};

const MAX_HEADERS: usize = 128;
const MAX_HEAD_BYTES: usize = 64 * 1024;
const MAX_URL_BYTES: usize = 8192;

pub(super) async fn serve(
    mut incoming: transport::Incoming,
    routes: control::Routes<Arc<OutboundMailbox>>,
    epoch: Arc<Mutex<Option<Arc<Epoch>>>>,
    max_body: usize,
    timeout: Duration,
) -> Result<()> {
    let mut connections = FuturesUnordered::new();
    loop {
        cellule::asyncrt::select_biased! { "join completed proxy connections and accept the helper's bounded streams";
            _ = connections.next(), if !connections.is_empty() => {},
            stream = incoming.next() => {
                let Some(stream) = stream else { return Ok(()); };
                let active = epoch.lock().map_err(|_| ExecutionControllerFailure::Unavailable)?.clone();
                if let Some(active) = active {
                    let routes = routes.clone();
                    connections.push(async move {
                        let _custody = active.custody.read().await;
                        cellule::asyncrt::select_biased! { "claim revocation ends this HTTP connection before further proxy work";
                            _ = active.stop.cancelled() => Ok(()),
                            result = connection(stream, &active, routes, max_body, timeout) => result,
                        }
                    });
                }
            }
        }
    }
}

async fn connection(
    mut stream: transport::Stream,
    epoch: &Epoch,
    routes: control::Routes<Arc<OutboundMailbox>>,
    max_body: usize,
    timeout: Duration,
) -> Result<()> {
    let WireTarget {
        destination,
        stream,
        tls,
    } = asyncrt::timeout(timeout, async {
        let open = wire::read_open(&mut stream).await?;
        let wire::Open::Intercept { destination } = open else {
            anyhow::bail!("wrong Docker egress stream direction");
        };
        let mut stream = BufReader::new(stream);
        let first = stream
            .fill_buf()
            .await?
            .first()
            .copied()
            .context("empty intercepted stream")?;
        Ok::<_, anyhow::Error>(WireTarget {
            destination,
            stream,
            tls: first == 22,
        })
    })
    .await??;
    if tls {
        let ca = epoch
            .ca
            .as_ref()
            .context("Docker HTTPS interception is disabled")?;
        let (stream, identity) = asyncrt::timeout(timeout, async {
            let hello =
                tokio_rustls::LazyConfigAcceptor::new(rustls::server::Acceptor::default(), stream)
                    .await?;
            let identity = match hello.client_hello().server_name() {
                Some(name) => Host::parse(name)?.as_str().to_owned(),
                None => destination.ip().to_string(),
            };
            let config = ca.server(identity.clone()).await?;
            let mut stream = hello.into_stream(config).await?;
            stream.get_mut().1.set_buffer_limit(Some(MAX_HEAD_BYTES));
            Ok::<_, anyhow::Error>((stream, identity))
        })
        .await??;
        serve_http(
            stream,
            destination,
            Protocol::Https,
            Some(identity),
            routes,
            max_body,
            timeout,
        )
        .await
    } else {
        serve_http(
            stream,
            destination,
            Protocol::Http,
            None,
            routes,
            max_body,
            timeout,
        )
        .await
    }
}

struct WireTarget {
    destination: SocketAddr,
    stream: BufReader<transport::Stream>,
    tls: bool,
}

async fn serve_http(
    stream: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
    destination: SocketAddr,
    protocol: Protocol,
    tls_identity: Option<String>,
    routes: control::Routes<Arc<OutboundMailbox>>,
    max_body: usize,
    timeout: Duration,
) -> Result<()> {
    let service = hyper::service::service_fn(move |request| {
        let routes = routes.clone();
        let tls_identity = tls_identity.clone();
        async move {
            let result = asyncrt::timeout(
                timeout,
                forward(
                    request,
                    destination,
                    protocol,
                    tls_identity.as_deref(),
                    &routes,
                    max_body,
                    timeout,
                ),
            )
            .await;
            let response = match result {
                Ok(Ok(response)) => response,
                _ => {
                    let mut response = Response::new(Full::new(Bytes::new()));
                    *response.status_mut() = StatusCode::BAD_GATEWAY;
                    response
                }
            };
            Ok::<_, std::convert::Infallible>(response)
        }
    });
    hyper::server::conn::http1::Builder::new()
        .max_headers(MAX_HEADERS)
        .max_buf_size(MAX_HEAD_BYTES)
        .timer(TokioTimer::new())
        .header_read_timeout(timeout)
        .serve_connection(TokioIo::new(stream), service)
        .await?;
    Ok(())
}

async fn forward(
    request: hyper::Request<Incoming>,
    destination: SocketAddr,
    protocol: Protocol,
    tls_identity: Option<&str>,
    routes: &control::Routes<Arc<OutboundMailbox>>,
    max_body: usize,
    timeout: Duration,
) -> Result<Response<Full<Bytes>>> {
    let started = asyncrt::mono_ms();
    ensure!(
        request.method() != hyper::Method::CONNECT
            && request.uri().scheme().is_none()
            && request.uri().authority().is_none()
            && request.uri().path().starts_with('/')
            && !request.headers().contains_key(header::UPGRADE)
            && !request.headers().contains_key(header::TRAILER)
            && request.headers().get_all(header::HOST).iter().count() <= 1,
        "invalid intercepted HTTP head"
    );
    let authority = request
        .headers()
        .get(header::HOST)
        .map(|value| value.to_str())
        .transpose()?
        .map(str::to_owned)
        .unwrap_or_else(|| destination.to_string());
    let authority: hyper::http::uri::Authority = authority.parse()?;
    ensure!(
        !authority.as_str().contains('@')
            && authority.port_u16().unwrap_or(protocol.default_port()) == destination.port(),
        "intercepted authority differs from original socket"
    );
    let name = authority.host().trim_matches(['[', ']']);
    let ip = name.parse::<std::net::IpAddr>().ok();
    let host = if ip.is_none() {
        Some(Host::parse(name)?)
    } else {
        None
    };
    if let Some(identity) = tls_identity {
        let actual = host
            .as_ref()
            .map(|host| host.as_str().to_owned())
            .or_else(|| ip.map(|ip| ip.to_string()));
        ensure!(
            actual.as_deref() == Some(identity),
            "intercepted Host differs from TLS identity"
        );
    }
    let selected = routes
        .resolve(&Destination {
            socket: destination,
            host: host.as_ref(),
            protocol,
        })
        .context("no configured rule for intercepted destination")?;
    let scheme = match protocol {
        Protocol::Http => "http",
        Protocol::Https => "https",
    };
    let url = format!("{scheme}://{authority}{}", request.uri());
    ensure!(url.len() <= MAX_URL_BYTES, "intercepted URL exceeds bound");
    let (head, body) = request.into_parts();
    let headers = filtered_headers(&head.headers)?;
    let body = http_body_util::Limited::new(body, max_body)
        .collect()
        .await
        .map_err(anyhow::Error::from_boxed)?;
    ensure!(
        body.trailers().is_none(),
        "intercepted HTTP request has trailers"
    );
    let remaining = timeout.saturating_sub(Duration::from_millis(
        asyncrt::mono_ms().saturating_sub(started),
    ));
    let response = selected
        .request(
            destination,
            Request {
                method: head.method.to_string(),
                url,
                headers,
                body: RequestBody::Bytes(body.to_bytes()),
                entrypoint: None,
            },
            remaining,
        )
        .await?;
    let mut head = HeaderMap::new();
    for (name, value) in response.headers {
        head.append(
            header::HeaderName::from_bytes(name.as_bytes())?,
            value.parse()?,
        );
    }
    let mut http = Response::new(Full::new(Bytes::from(response.body)));
    *http.status_mut() = StatusCode::from_u16(response.status)?;
    for (name, value) in filtered_headers(&head)? {
        http.headers_mut().append(
            header::HeaderName::from_bytes(name.as_bytes())?,
            value.parse()?,
        );
    }
    Ok(http)
}

fn filtered_headers(headers: &HeaderMap) -> Result<Vec<(String, String)>> {
    ensure!(
        headers.len() <= MAX_HEADERS,
        "too many intercepted HTTP headers"
    );
    let mut bytes = 0usize;
    let mut hop = Vec::new();
    for value in headers.get_all(header::CONNECTION) {
        hop.extend(
            value
                .to_str()?
                .split(',')
                .map(|name| name.trim().to_ascii_lowercase()),
        );
    }
    let mut output = Vec::new();
    for (name, value) in headers {
        bytes = bytes
            .saturating_add(name.as_str().len())
            .saturating_add(value.len());
        ensure!(
            bytes <= MAX_HEAD_BYTES,
            "intercepted HTTP headers exceed bound"
        );
        if matches!(
            name.as_str(),
            "connection"
                | "content-length"
                | "keep-alive"
                | "proxy-authenticate"
                | "proxy-authorization"
                | "te"
                | "trailer"
                | "transfer-encoding"
                | "upgrade"
        ) || hop.iter().any(|hop| hop == name.as_str())
        {
            continue;
        }
        output.push((name.as_str().into(), value.to_str()?.into()));
    }
    Ok(output)
}
