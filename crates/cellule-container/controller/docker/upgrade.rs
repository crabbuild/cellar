// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One receipted HTTP upgrade over a private container relay. The provider
//! keeps the raw upgraded stream and any bytes Hyper read past the head.
use super::relay::{self, Demux};
use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use bytes::Bytes;
use http_body_util::{BodyExt, Empty, Limited};
use hyper::{header::*, Request, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{json, Value};
use sha1::{Digest as _, Sha1};
use tokio::io::{AsyncRead, AsyncWrite};

pub(super) fn request(input: &Value, key: &str) -> Result<Request<Empty<Bytes>>> {
    let port = u16::try_from(input["port"].as_u64().context("container port missing")?)?;
    let url = url::Url::parse(crate::values::field(input, "url")?)?;
    ensure!(
        matches!(url.scheme(), "http" | "ws"),
        "container port requires a plain WebSocket URL"
    );
    let target = &url[url::Position::BeforePath..url::Position::AfterQuery];
    let mut builder = Request::builder()
        .method("GET")
        .uri(target)
        .header(HOST, format!("127.0.0.1:{port}"))
        .header(CONNECTION, "Upgrade")
        .header(UPGRADE, "websocket")
        .header(SEC_WEBSOCKET_KEY, key)
        .header(SEC_WEBSOCKET_VERSION, "13");
    let headers: Vec<(String, String)> = serde_json::from_value(input["headers"].clone())?;
    for (name, value) in headers {
        let name = HeaderName::from_bytes(name.as_bytes())?;
        if ![
            HOST,
            CONNECTION,
            UPGRADE,
            SEC_WEBSOCKET_KEY,
            SEC_WEBSOCKET_VERSION,
            CONTENT_LENGTH,
            TRANSFER_ENCODING,
        ]
        .contains(&name)
        {
            ensure!(
                name != SEC_WEBSOCKET_EXTENSIONS,
                "container WebSocket extensions are unsupported"
            );
            builder = builder.header(name, value);
        }
    }
    Ok(builder.body(Empty::new())?)
}

pub(super) enum Opened {
    Ended(Value),
    Upgraded {
        head: Value,
        stream: TokioIo<hyper::upgrade::Upgraded>,
    },
}

fn has_token(headers: &HeaderMap, name: HeaderName, token: &str) -> bool {
    headers
        .get_all(name)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .any(|value| {
            value
                .split(',')
                .any(|part| part.trim().eq_ignore_ascii_case(token))
        })
}

pub(super) async fn open<S>(
    stream: S,
    outgoing: Request<Empty<Bytes>>,
    key: &str,
    limit: usize,
    until: u64,
) -> Opened
where
    S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
{
    let exchange = cellule::asyncrt::timeout_at(until, async {
        let protocols: Vec<_> = outgoing
            .headers()
            .get_all(SEC_WEBSOCKET_PROTOCOL)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .flat_map(|value| value.split(',').map(str::trim).map(str::to_owned))
            .collect();
        let (mut sender, connection) =
            hyper::client::conn::http1::handshake(TokioIo::new(Demux::new(stream))).await?;
        let operation = async {
            let mut response = sender.send_request(outgoing).await?;
            let status = response.status();
            let mut size = 0usize;
            let mut headers = Vec::new();
            for (name, value) in response.headers() {
                let value = value.to_str()?;
                size = size.saturating_add(name.as_str().len() + value.len());
                headers.push((name.as_str(), value));
            }
            if size > limit {
                return Ok(Opened::Ended(relay::failure("oversized")));
            }
            if status != StatusCode::SWITCHING_PROTOCOLS {
                let headers: Vec<_> = headers
                    .into_iter()
                    .map(|(name, value)| (name.to_owned(), value.to_owned()))
                    .collect();
                let body = match Limited::new(response.into_body(), limit - size)
                    .collect()
                    .await
                {
                    Ok(body) => STANDARD.encode(body.to_bytes()),
                    Err(error) if error.is::<http_body_util::LengthLimitError>() => {
                        return Ok(Opened::Ended(relay::failure("oversized")));
                    }
                    Err(error) => return Err(anyhow::Error::from_boxed(error)),
                };
                return Ok(Opened::Ended(json!({"upgraded": false, "response": {
                    "status": status.as_u16(), "headers": headers, "body": body,
                }})));
            }
            let mut hash = Sha1::new();
            hash.update(key);
            hash.update(b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
            let accept = STANDARD.encode(hash.finalize());
            let head = response.headers();
            ensure!(
                has_token(head, CONNECTION, "upgrade")
                    && has_token(head, UPGRADE, "websocket")
                    && head.get(SEC_WEBSOCKET_ACCEPT).map(HeaderValue::as_bytes)
                        == Some(accept.as_bytes())
                    && !head.contains_key(SEC_WEBSOCKET_EXTENSIONS),
                "invalid container WebSocket response"
            );
            let mut selected = head.get_all(SEC_WEBSOCKET_PROTOCOL).iter();
            let protocol = match selected.next() {
                Some(value) => {
                    let name = value.to_str()?;
                    ensure!(
                        selected.next().is_none()
                            && protocols.iter().any(|offered| offered == name),
                        "unoffered container WebSocket protocol"
                    );
                    name
                }
                None => "",
            };
            let head = json!({"upgraded": true, "protocol": protocol, "headers": headers});
            let stream = TokioIo::new(hyper::upgrade::on(&mut response).await?);
            Ok::<_, anyhow::Error>(Opened::Upgraded { head, stream })
        };
        let connection = connection.with_upgrades();
        tokio::pin!(operation, connection);
        cellule::asyncrt::select! {
            result = &mut operation => result,
            closed = &mut connection => { closed?; operation.await },
        }
    })
    .await;
    match exchange {
        Ok(Ok(opened)) => opened,
        Ok(Err(_)) => Opened::Ended(relay::failure("transport")),
        Err(_) => Opened::Ended(relay::failure("timeout")),
    }
}
