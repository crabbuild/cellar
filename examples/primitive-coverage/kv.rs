// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Ordinary KV operations shared by the SDK, native and Axum fixtures.
use anyhow::{ensure, Context as _, Result};
use cellar::engine_api::HttpChunkStream;
use cellar::sdk::{
    kv::{ListOptions, ListedKey, PutOptions, ReadType, ReadValue, WithMetadata},
    Context,
};
use futures_util::TryStreamExt as _;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

/// The final chunk crosses the KV inline-value limit.
const CHUNK_BYTES: usize = 64 * 1024;
const STREAM_CHUNKS: u8 = 17;

pub const OPERATIONS: &[&str] = &[
    "warm",
    "put_text",
    "put_bytes",
    "put_stream",
    "get_text",
    "get_bulk",
    "get_stream",
    "list",
    "delete",
    "delete_many",
    "absent",
];

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    path: String,
    namespace: String,
    operation: String,
    cursor: Option<String>,
}

impl Request {
    pub fn validate(&self, path: &str, operation: &str) -> Result<()> {
        ensure!(
            matches!(path, "sdk" | "native" | "axum") && self.path == path,
            "KV request names another public path"
        );
        ensure!(
            self.operation == operation && OPERATIONS.contains(&operation),
            "KV request names another operation"
        );
        ensure!(
            matches!(self.namespace.as_str(), "k0" | "k1"),
            "unknown KV namespace"
        );
        ensure!(
            self.cursor.is_none() || operation == "list",
            "unexpected KV cursor"
        );
        Ok(())
    }

    fn key(&self, key: &str) -> String {
        format!("{}/{key}", self.path)
    }
}

fn text(value: Option<ReadValue>) -> Result<String> {
    match value {
        Some(ReadValue::Text(value)) => Ok(value),
        _ => anyhow::bail!("expected a text KV value"),
    }
}

async fn stream_receipt(value: Option<ReadValue>) -> Result<Value> {
    let Some(ReadValue::Stream(mut input)) = value else {
        anyhow::bail!("expected a streamed KV value");
    };
    let mut sha = Sha256::new();
    let mut bytes = 0usize;
    while let Some(chunk) = input.try_next().await.map_err(anyhow::Error::msg)? {
        sha.update(&chunk);
        bytes = bytes
            .checked_add(chunk.len())
            .context("stream length overflow")?;
    }
    Ok(json!({"length": bytes, "sha256": hex::encode(sha.finalize())}))
}

pub async fn execute(context: &Context, request: &Request) -> Result<Value> {
    let namespace = context.kv(match request.namespace.as_str() {
        "k0" => "CACHE0",
        "k1" => "CACHE1",
        _ => anyhow::bail!("unknown KV namespace"),
    })?;
    let text_key = request.key("text");
    let bytes_key = request.key("bytes");
    let stream_key = request.key("stream");
    let missing = request.key("missing");
    match request.operation.as_str() {
        "warm" => {
            namespace
                .put_text(
                    context,
                    &request.key("warm"),
                    "ready",
                    PutOptions::default(),
                )
                .await?
        }
        "put_text" => {
            namespace
                .put_text(
                    context,
                    &text_key,
                    "one",
                    PutOptions {
                        expiration_ttl: Some(600.0),
                        metadata: Some(json!({"value": "metadata"})),
                        ..Default::default()
                    },
                )
                .await?
        }
        "put_bytes" => {
            namespace
                .put_bytes(context, &bytes_key, vec![0, 255, 1], PutOptions::default())
                .await?
        }
        "put_stream" => {
            let stream: HttpChunkStream = Box::pin(futures_util::stream::iter(
                (0..STREAM_CHUNKS).map(|byte| Ok(vec![byte; CHUNK_BYTES])),
            ));
            namespace
                .put_stream(context, &stream_key, stream, PutOptions::default())
                .await?;
        }
        "get_text" => {
            let WithMetadata {
                value,
                metadata,
                cache_status,
            } = namespace
                .get_with_metadata(context, &text_key, ReadType::Text)
                .await?;
            return Ok(
                json!({"value": text(value)?, "metadata": metadata, "cache_status": cache_status}),
            );
        }
        "get_bulk" => {
            let mut values = namespace
                .get_many(
                    context,
                    &[bytes_key.clone(), missing.clone(), bytes_key.clone()],
                    ReadType::Bytes,
                )
                .await?;
            let keys = values.keys().cloned().collect::<Vec<_>>();
            let Some(Some(ReadValue::Bytes(bytes))) = values.shift_remove(&bytes_key) else {
                anyhow::bail!("no bytes in bulk KV response");
            };
            ensure!(
                matches!(values.shift_remove(&missing), Some(None)),
                "bulk KV read inserted a missing key"
            );
            let mut metadata = namespace
                .get_many_with_metadata(
                    context,
                    &[text_key.clone(), missing.clone()],
                    ReadType::Text,
                )
                .await?;
            let value = metadata
                .shift_remove(&text_key)
                .context("no text in bulk KV response")?;
            let missing = metadata
                .shift_remove(&missing)
                .context("bulk KV omitted missing key metadata")?;
            ensure!(
                missing.value.is_none() && missing.metadata.is_none(),
                "missing KV key retained a value or metadata"
            );
            return Ok(
                json!({"keys": keys, "bytes": bytes, "text": text(value.value)?, "metadata": value.metadata}),
            );
        }
        "get_stream" => {
            return stream_receipt(
                namespace
                    .get(context, &stream_key, ReadType::Stream)
                    .await?,
            )
            .await
        }
        "list" => {
            let page = namespace
                .list(
                    context,
                    ListOptions {
                        prefix: request.key(""),
                        limit: Some(2),
                        cursor: request.cursor.clone(),
                    },
                )
                .await?;
            let keys: Vec<_> = page
                .keys
                .into_iter()
                .map(
                    |ListedKey {
                         name,
                         metadata,
                         expiration,
                     }| {
                        json!({"name": name, "metadata": metadata, "expiration": expiration})
                    },
                )
                .collect();
            return Ok(
                json!({"keys": keys, "complete": page.list_complete, "cursor": page.cursor, "cache_status": page.cache_status}),
            );
        }
        "delete" => namespace.delete(context, &bytes_key).await?,
        "delete_many" => {
            namespace
                .delete_many(context, &[text_key, stream_key])
                .await?
        }
        "absent" => {
            let keys = [bytes_key, text_key, stream_key];
            let values = namespace.get_many(context, &keys, ReadType::Bytes).await?;
            ensure!(
                values.len() == keys.len() && values.values().all(Option::is_none),
                "KV deletions left a visible value"
            );
            return Ok(json!({"absent": keys}));
        }
        _ => anyhow::bail!("unknown KV operation"),
    }
    Ok(json!({"applied": true}))
}
