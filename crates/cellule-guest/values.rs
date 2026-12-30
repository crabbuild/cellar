// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellule::sdk::{http::Response, Context, Request};
use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::{json, Value};

/// An incoming body exceeded the configured limit. Adapters can preserve their
/// public diagnostic without inspecting or rewriting arbitrary error strings.
#[derive(Debug)]
pub struct RequestBodyLimit;

impl std::fmt::Display for RequestBodyLimit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("guest request body exceeds limit")
    }
}

impl std::error::Error for RequestBodyLimit {}

pub async fn request(context: &Context, request: Request, limit: usize) -> Result<Value> {
    let (mut metadata, bytes) = request_parts(context, request, limit).await?;
    if !bytes.is_empty() {
        metadata["body"] = Value::String(STANDARD.encode(bytes));
    }
    Ok(metadata)
}

/// Preserve raw HTTP bytes for adapters with a separate binary transport.
/// The metadata has an empty body field; both transports share ingress limits.
pub async fn request_parts(
    context: &Context,
    request: Request,
    limit: usize,
) -> Result<(Value, Vec<u8>)> {
    headers(&request.headers)?;
    let mut stream = context.take_body(request.body)?;
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(anyhow::Error::msg)?;
        ensure!(
            bytes.len().saturating_add(chunk.len()) <= limit,
            RequestBodyLimit
        );
        bytes.extend(chunk);
    }
    Ok((
        Value::Object(serde_json::Map::from_iter([
            ("url".into(), Value::String(request.url)),
            ("method".into(), Value::String(request.method)),
            ("headers".into(), header_values(request.headers)),
            ("body".into(), Value::String(String::new())),
        ])),
        bytes,
    ))
}

fn header_values(headers: Vec<(String, String)>) -> Value {
    Value::Array(
        headers
            .into_iter()
            .map(|(name, value)| Value::Array(vec![Value::String(name), Value::String(value)]))
            .collect(),
    )
}

pub fn input(value: &Value, limit: usize) -> Result<Request> {
    let bytes = STANDARD.decode(field(value, "body")?)?;
    input_body(value, bytes, limit)
}

/// Apply the shared request limits to already decoded, owned body bytes.
pub fn input_body(value: &Value, bytes: Vec<u8>, limit: usize) -> Result<Request> {
    ensure!(bytes.len() <= limit, RequestBodyLimit);
    let request_headers: Vec<(String, String)> = Vec::deserialize(&value["headers"])?;
    headers(&request_headers)?;
    Ok(Request {
        url: field(value, "url")?.into(),
        method: field(value, "method")?.into(),
        headers: request_headers,
        body: bytes.into(),
        entrypoint: None,
    })
}

pub fn output(
    context: &Context,
    value: &Value,
    limit: usize,
) -> Result<cellule::engine_api::HttpResponse> {
    let bytes = STANDARD.decode(field(value, "body")?)?;
    output_body(context, value, bytes, limit)
}

/// Apply the shared status, body and header limits to already decoded bytes.
pub fn output_body(
    context: &Context,
    value: &Value,
    bytes: Vec<u8>,
    limit: usize,
) -> Result<cellule::engine_api::HttpResponse> {
    let status = value["status"]
        .as_u64()
        .context("guest response needs an integer status")?;
    ensure!(
        (200..=599).contains(&status),
        "guest response status must be 200..599"
    );
    ensure!(bytes.len() <= limit, "guest response body exceeds limit");
    let response_headers: Vec<(String, String)> = Vec::deserialize(&value["headers"])?;
    headers(&response_headers)?;
    Response::new(status as u16, bytes, response_headers).into_http(context)
}

pub async fn response(response: cellule::engine_api::HttpResponse, limit: usize) -> Result<Value> {
    let (mut metadata, bytes) = response_parts(response, limit).await?;
    if !bytes.is_empty() {
        metadata["body"] = Value::String(STANDARD.encode(bytes));
    }
    Ok(metadata)
}

/// Collect a bounded response while preserving raw bytes for binary transports.
pub async fn response_parts(
    mut response: cellule::engine_api::HttpResponse,
    limit: usize,
) -> Result<(Value, Vec<u8>)> {
    // Refuse known-invalid replies before polling a potentially pending stream.
    // These are response failures: the underlying mutation may have committed.
    ensure!(
        response.websocket.is_none(),
        "guest adapter does not support WebSocket upgrades"
    );
    ensure!(
        response.body.len() <= limit,
        "guest bridged response exceeds limit"
    );
    headers(&response.headers)?;
    if let Some(mut stream) = response.stream.take() {
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(anyhow::Error::msg)?;
            ensure!(
                response.body.len().saturating_add(chunk.len()) <= limit,
                "guest bridged response exceeds limit"
            );
            response.body.extend(chunk);
        }
    }
    Ok((
        Value::Object(serde_json::Map::from_iter([
            ("status".into(), Value::from(response.status)),
            ("headers".into(), header_values(response.headers)),
            ("body".into(), Value::String(String::new())),
        ])),
        response.body,
    ))
}

/// Charge a separate byte body exactly as its base64 field in the JSON envelope.
pub fn envelope_size(metadata: usize, body: usize) -> Result<usize> {
    body.checked_add(2)
        .map(|rounded| rounded / 3)
        .and_then(|groups| groups.checked_mul(4))
        .and_then(|encoded| metadata.checked_add(encoded))
        .context("guest HTTP envelope size overflow")
}

pub(crate) fn headers(headers: &[(String, String)]) -> Result<()> {
    ensure!(headers.len() <= 128, "too many guest HTTP headers");
    let bytes = headers.iter().fold(0usize, |bytes, (key, value)| {
        bytes.saturating_add(key.len()).saturating_add(value.len())
    });
    ensure!(bytes <= 32768, "guest HTTP headers exceed byte budget");
    Ok(())
}

pub fn field<'a>(value: &'a Value, name: &str) -> Result<&'a str> {
    value[name]
        .as_str()
        .with_context(|| format!("{name} must be a string"))
}

/// Match the facade's depth limit at the native effect boundary too. The JSON
/// parser's own recursion bound is deliberately not this SDK value contract.
pub fn check_depth(value: &Value) -> Result<()> {
    fn visit(value: &Value, depth: usize) -> Result<()> {
        ensure!(depth <= 64, "guest SDK value exceeds nesting limit");
        match value {
            Value::Array(values) => {
                for value in values {
                    visit(value, depth + 1)?;
                }
            }
            Value::Object(values) => {
                for value in values.values() {
                    visit(value, depth + 1)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    visit(value, 0)
}

/// JSON messages retain their shape; binary queue messages use an explicit tag.
pub fn queue_body(body: &cellule::sdk::queue::Body) -> Result<Value> {
    use cellule::sdk::queue::Body;
    Ok(match body {
        Body::Json(value) => value.clone(),
        Body::Text(value) => json!(value),
        Body::Bytes(value) => json!({"$bytes":STANDARD.encode(value)}),
        Body::JsonValue(value) | Body::Structured(value) => value.to_json()?,
    })
}

#[cfg(test)]
#[path = "values_tests.rs"]
mod tests;
