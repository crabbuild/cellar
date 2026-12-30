// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Scripted KV operations shared by the primitive voter application's SDK,
//! native HTTP and Axum paths.
use anyhow::{ensure, Result};
use cellule::sdk::consensus::{
    CellCommandError, CellHistory, CellId, ClusterId, CommandFailure, IncarnationId, NamespaceId,
};
use cellule::sdk::kv::{
    ListOptions, ListedKey, PutIdentity, PutOptions, ReadType, ReadValue, WithMetadata,
};
use cellule::sdk::Context;
use futures_util::{stream, TryStreamExt as _};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::sync::Arc;

const CHUNK_BYTES: usize = 32 * 1024;
const STREAM_LIMIT: usize = 64 * 1024 * 1024;

pub const OPERATIONS: [&str; 10] = [
    "kv-get",
    "kv-get-with-metadata",
    "kv-get-many",
    "kv-get-many-with-metadata",
    "kv-put-text",
    "kv-put-bytes",
    "kv-put-stream",
    "kv-delete",
    "kv-delete-many",
    "kv-list",
];

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub path: String,
    binding: Binding,
    operation: Operation,
}

#[derive(Deserialize)]
enum Binding {
    #[serde(rename = "KV0")]
    Primary,
    #[serde(rename = "KV1")]
    Other,
}

impl Binding {
    fn name(&self) -> &'static str {
        match self {
            Self::Primary => "KV0",
            Self::Other => "KV1",
        }
    }
}

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Kind {
    #[default]
    Text,
    Json,
    Bytes,
    Stream,
}

impl From<Kind> for ReadType {
    fn from(kind: Kind) -> Self {
        match kind {
            Kind::Text => Self::Text,
            Kind::Json => Self::Json,
            Kind::Bytes => Self::Bytes,
            Kind::Stream => Self::Stream,
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Options {
    expiration: Option<f64>,
    expiration_ttl: Option<f64>,
    metadata: Option<Value>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct History {
    cluster: [u8; 16],
    namespace: [u8; 16],
    cell: String,
    incarnation: [u8; 16],
}

impl From<CellHistory> for History {
    fn from(history: CellHistory) -> Self {
        Self {
            cluster: history.cluster.bytes(),
            namespace: history.namespace.bytes(),
            cell: history.cell.as_str().into(),
            incarnation: history.incarnation.bytes(),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Identity {
    target: History,
    client: [u8; 12],
    sequence: u64,
    retry_until_ms: u64,
}

impl TryFrom<Identity> for PutIdentity {
    type Error = anyhow::Error;

    fn try_from(identity: Identity) -> Result<Self> {
        let target = identity.target;
        Self::new(
            CellHistory {
                cluster: ClusterId::new(target.cluster)?,
                namespace: NamespaceId::new(target.namespace)?,
                cell: CellId::new(&target.cell)?,
                incarnation: IncarnationId::new(target.incarnation)?,
            },
            identity.client,
            identity.sequence,
            identity.retry_until_ms,
        )
    }
}

impl From<Options> for PutOptions {
    fn from(options: Options) -> Self {
        Self {
            expiration: options.expiration,
            expiration_ttl: options.expiration_ttl,
            metadata: options.metadata,
        }
    }
}

#[derive(Deserialize)]
#[serde(tag = "name", rename_all = "kebab-case", deny_unknown_fields)]
enum Operation {
    RaftHistory,
    Get {
        key: String,
        #[serde(default)]
        kind: Kind,
    },
    GetWithMetadata {
        key: String,
        #[serde(default)]
        kind: Kind,
    },
    GetMany {
        keys: Vec<String>,
        #[serde(default)]
        kind: Kind,
    },
    GetManyWithMetadata {
        keys: Vec<String>,
        #[serde(default)]
        kind: Kind,
    },
    PutText {
        key: String,
        text: String,
        #[serde(default)]
        options: Options,
        identity: Option<Identity>,
    },
    PutBytes {
        key: String,
        bytes: Vec<u8>,
        #[serde(default)]
        options: Options,
    },
    PutStream {
        key: String,
        bytes: usize,
        fill: u8,
        #[serde(default)]
        options: Options,
    },
    Delete {
        key: String,
    },
    DeleteMany {
        keys: Vec<String>,
    },
    List {
        prefix: String,
        limit: Option<i64>,
        cursor: Option<String>,
    },
}

impl Request {
    pub fn operation(&self) -> &'static str {
        match self.operation {
            Operation::RaftHistory => "raft-history",
            Operation::Get { .. } => "get",
            Operation::GetWithMetadata { .. } => "get-with-metadata",
            Operation::GetMany { .. } => "get-many",
            Operation::GetManyWithMetadata { .. } => "get-many-with-metadata",
            Operation::PutText { .. } => "put-text",
            Operation::PutBytes { .. } => "put-bytes",
            Operation::PutStream { .. } => "put-stream",
            Operation::Delete { .. } => "delete",
            Operation::DeleteMany { .. } => "delete-many",
            Operation::List { .. } => "list",
        }
    }
}

async fn value(result: Option<ReadValue>) -> Result<Value> {
    Ok(match result {
        None => Value::Null,
        Some(ReadValue::Text(text)) => json!({"text": text}),
        Some(ReadValue::Json(value)) => json!({"json": value}),
        Some(ReadValue::Bytes(bytes)) => {
            json!({"sha256": hex::encode(Sha256::digest(&bytes)), "bytes": bytes.len()})
        }
        Some(ReadValue::Stream(bytes)) => {
            let (len, digest) = bytes
                .try_fold(
                    (0usize, Sha256::new()),
                    |(len, mut digest), chunk| async move {
                        digest.update(&chunk);
                        Ok((len + chunk.len(), digest))
                    },
                )
                .await
                .map_err(anyhow::Error::msg)?;
            json!({"sha256": hex::encode(digest.finalize()), "bytes": len})
        }
    })
}

async fn with_metadata(result: WithMetadata) -> Result<Value> {
    Ok(json!({
        "value": value(result.value).await?,
        "metadata": result.metadata,
        "cache_status": result.cache_status,
    }))
}

pub async fn execute(context: &Context, request: Request) -> Result<Value> {
    let namespace = context.kv(request.binding.name())?;
    match request.operation {
        Operation::RaftHistory => Ok(serde_json::to_value(
            namespace.raft_history(context).await?.map(History::from),
        )?),
        Operation::Get { key, kind } => {
            value(namespace.get(context, &key, kind.into()).await?).await
        }
        Operation::GetWithMetadata { key, kind } => {
            with_metadata(
                namespace
                    .get_with_metadata(context, &key, kind.into())
                    .await?,
            )
            .await
        }
        Operation::GetMany { keys, kind } => {
            let values = namespace.get_many(context, &keys, kind.into()).await?;
            let mut rows = Vec::with_capacity(values.len());
            for (key, entry) in values {
                rows.push(json!([key, value(entry).await?]));
            }
            Ok(json!(rows))
        }
        Operation::GetManyWithMetadata { keys, kind } => {
            let values = namespace
                .get_many_with_metadata(context, &keys, kind.into())
                .await?;
            let mut rows = Vec::with_capacity(values.len());
            for (key, entry) in values {
                rows.push(json!([key, with_metadata(entry).await?]));
            }
            Ok(json!(rows))
        }
        Operation::PutText {
            key,
            text,
            options,
            identity,
        } => {
            if let Some(identity) = identity {
                let identity = PutIdentity::try_from(identity)?;
                let command = identity.command();
                namespace
                    .put_text_with_identity(context, &key, &text, options.into(), identity)
                    .await?;
                return Ok(
                    json!({"command": format!("{}:{}", hex::encode(command.client.bytes()), command.sequence())}),
                );
            } else {
                namespace
                    .put_text(context, &key, &text, options.into())
                    .await?;
            }
            Ok(Value::Null)
        }
        Operation::PutBytes {
            key,
            bytes,
            options,
        } => {
            namespace
                .put_bytes(context, &key, bytes, options.into())
                .await?;
            Ok(Value::Null)
        }
        Operation::PutStream {
            key,
            bytes,
            fill,
            options,
        } => {
            ensure!(
                bytes <= STREAM_LIMIT,
                "scripted KV stream exceeds {STREAM_LIMIT} bytes"
            );
            let source = stream::unfold(bytes, move |remaining| async move {
                let len = remaining.min(CHUNK_BYTES);
                (len > 0).then(|| (Ok(vec![fill; len]), remaining - len))
            });
            namespace
                .put_stream(context, &key, Box::pin(source), options.into())
                .await?;
            Ok(Value::Null)
        }
        Operation::Delete { key } => {
            namespace.delete(context, &key).await?;
            Ok(Value::Null)
        }
        Operation::DeleteMany { keys } => {
            namespace.delete_many(context, &keys).await?;
            Ok(Value::Null)
        }
        Operation::List {
            prefix,
            limit,
            cursor,
        } => {
            let result = namespace
                .list(
                    context,
                    ListOptions {
                        prefix,
                        limit,
                        cursor,
                    },
                )
                .await?;
            let keys: Vec<_> = result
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
            Ok(json!({
                "keys": keys,
                "list_complete": result.list_complete,
                "cursor": result.cursor,
                "cache_status": result.cache_status,
            }))
        }
    }
}

pub fn refusal(error: &anyhow::Error) -> Option<&'static str> {
    let failure = error.downcast_ref::<CommandFailure>().or_else(|| {
        let call = error.downcast_ref::<cellule::sdk::cells::CallError>()?;
        if call.ambiguous {
            return None;
        }
        call.cause
            .downcast_ref::<Arc<CellCommandError>>()?
            .cause
            .refusal()
    })?;
    match failure {
        CommandFailure::CommandConflict => Some("CommandConflict"),
        CommandFailure::CommandExpired => Some("CommandExpired"),
        CommandFailure::WrongIncarnation => Some("WrongIncarnation"),
        CommandFailure::SequenceGap { .. } => Some("SequenceGap"),
        _ => None,
    }
}
