// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Rust KV bindings and the runtime-supplied namespace cell. Identity, schema,
//! RPC, expiry and blob commit order match the existing service. Fleet routing,
//! ownership and durability still belong to the production host.

mod inspection;
mod options;
pub(crate) mod raft_blob;
pub(crate) mod raft_expiry;
mod raft_value;
pub(crate) mod raft_wire;
pub(crate) mod read;
mod validation;
mod wire;
pub use options::{
    EditExpiration, EditIdentity, ListOptions, ListResult, ListedKey, PutIdentity, PutOptions,
    ReadType, RevisionCondition,
};

use super::storage::{SqlRow, SqlValue};
use super::{
    decode_rpc, decode_rpc_result, encode_rpc, Cell, Context, HandlerFuture, Invocation, Output,
    Storage,
};
use crate::engine_api::{HttpChunkStream, HttpResponse, RpcData};
use anyhow::{anyhow, bail, ensure, Result};
use base64::Engine;
use cellar_logic::kv as policy;
use cellar_native::clone::{StructuredValue, Value as CloneValue};
use futures_util::TryStreamExt;
use indexmap::IndexMap;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::future::Future;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

pub(crate) const OPERATOR: &str = "__kvOperator";
pub(crate) const PUT_IDENTIFIED: &str = "__kvPutIdentified";
pub(crate) const PUT_IDENTITY_PREFIX: &[u8; 4] = b"KVI1";
pub(crate) const EDIT_IDENTITY_PREFIX: &[u8; 4] = b"KVE1";

#[derive(Clone, Debug)]
pub struct Namespace {
    identity: Arc<str>,
}

pub enum ReadValue {
    Text(String),
    Json(Value),
    Bytes(Vec<u8>),
    Stream(HttpChunkStream),
}

pub struct WithMetadata {
    pub value: Option<ReadValue>,
    pub metadata: Option<Value>,
    /// The service currently reads strongly and has no read cache.
    pub cache_status: Option<String>,
}

fn now() -> i64 {
    crate::ownership_store::now_ms() as i64
}

fn error(message: impl std::fmt::Display) -> anyhow::Error {
    anyhow!("KV_ERROR: {message}")
}

fn list_limit(requested: Option<i64>) -> usize {
    validation::list_limit(requested, crate::application::limits::current().kv)
}

fn check_key(key: &str) -> Result<()> {
    validation::check_key(key, crate::application::limits::current().kv)
}

fn check_value(size: usize) -> Result<()> {
    validation::check_value(size, crate::application::limits::current().kv)
}

fn check_metadata(metadata: &str) -> Result<()> {
    validation::check_metadata(metadata, crate::application::limits::current().kv)
}

fn check_bulk(keys: &[String]) -> Result<()> {
    validation::check_bulk(keys, crate::application::limits::current().kv)
}

fn expiry(now: i64, expiration: Option<f64>, ttl: Option<f64>) -> Result<Option<i64>> {
    let floor = crate::kv_blob::limits()["minExpirationTtlMs"]
        .as_i64()
        .expect("KV limits");
    validation::expiry(now, expiration, ttl, floor)
}

fn cursor_encode(key: &str) -> String {
    hex_encode(key.as_bytes())
}

fn hex_encode(bytes: &[u8]) -> String {
    const DIGITS: &[u8] = b"0123456789abcdef";
    bytes
        .iter()
        .flat_map(|byte| {
            [
                DIGITS[(byte >> 4) as usize] as char,
                DIGITS[(byte & 15) as usize] as char,
            ]
        })
        .collect()
}

fn cursor_decode(cursor: &str) -> Result<String> {
    ensure!(
        cursor.len().is_multiple_of(2)
            && cursor
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)),
        "KV_ERROR: the list cursor is malformed"
    );
    let bytes = cursor
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| {
            let digit = |byte: u8| {
                if byte <= b'9' {
                    byte - b'0'
                } else {
                    byte - b'a' + 10
                }
            };
            (digit(pair[0]) << 4) | digit(pair[1])
        })
        .collect::<Vec<_>>();
    decode_text(&bytes)
}

fn decode_text(bytes: &[u8]) -> Result<String> {
    Ok(
        cellar_native::encoding::TextDecoder::new("utf-8", Default::default())?
            .decode(bytes, false)?,
    )
}

fn decode_value(bytes: Vec<u8>, kind: ReadType) -> Result<ReadValue> {
    Ok(match kind {
        ReadType::Text => ReadValue::Text(decode_text(&bytes)?),
        ReadType::Json => ReadValue::Json(serde_json::from_str(&decode_text(&bytes)?)?),
        ReadType::Bytes => ReadValue::Bytes(bytes),
        ReadType::Stream => {
            ReadValue::Stream(Box::pin(futures_util::stream::once(
                async move { Ok(bytes) },
            )))
        }
    })
}

fn inline_put_request(
    entry: Entry,
    ttl: Option<i64>,
    retry_until_ms: Option<u64>,
) -> Result<StructuredValue> {
    let mut request = json!({
        "entries":[{
            "key": entry.key,
            "value": null,
            "tag": entry.tag,
            "metadata": entry.metadata,
            "expiresAt": entry.expires,
            "expirationTtlMs": ttl,
        }]
    });
    if let Some(retry_until_ms) = retry_until_ms {
        request["retryUntilMs"] = json!(retry_until_ms.to_string());
    }
    let mut graph = StructuredValue::from_json(json!([request]))?;
    let body = wire::array(&graph, &graph.root)?[0].clone();
    let target = wire::array(&graph, wire::field(&graph, &body, "entries"))?[0].clone();
    wire::set_bytes(&mut graph, &target, "value", entry.value)?;
    Ok(graph)
}

impl Namespace {
    pub(crate) fn new(identity: String) -> Self {
        Self {
            identity: identity.into(),
        }
    }

    async fn call(
        &self,
        context: &Context,
        method: &str,
        args: StructuredValue,
    ) -> Result<raft_wire::Reply> {
        let deadline = Self::operation_deadline(context)?;
        let encoded = encode_rpc(&args)?;
        drop(args);
        if let Some(deadline) = deadline {
            return raft_wire::call_at(context, &self.identity, method, encoded, deadline).await;
        }
        let reply = context
            .rpc_cell(
                policy_scope(&self.identity),
                Some(policy::cell_name(&self.identity, 0)),
                method.into(),
                encoded,
            )
            .await?;
        Ok(raft_wire::Reply::inline(decode_rpc_result(&reply)?))
    }

    async fn read(
        &self,
        context: &Context,
        keys: &[String],
        kind: ReadType,
        metadata: bool,
    ) -> Result<Vec<(String, WithMetadata)>> {
        for key in keys {
            check_key(key)?;
        }
        let reply = self
            .call(
                context,
                "__kvGet",
                StructuredValue::from_json(
                    json!([{ "keys":keys, "withMetadata":metadata, "now":now(), "externalValues":raft_wire::enabled(context) }]),
                )?,
            )
            .await?;
        let rows = wire::array(&reply, &reply.root)?;
        ensure!(
            rows.len() == keys.len(),
            "KV_ERROR: namespace returned an invalid result count"
        );
        let mut result = Vec::with_capacity(keys.len());
        raft_value::check_rows(&reply, &rows)?;
        for (row, key) in rows.iter().zip(keys) {
            ensure!(
                wire::string(wire::field(&reply, row, "key"))? == *key,
                "KV_ERROR: namespace returned a different key"
            );
            let value = raft_value::read(context, &self.identity, &reply, row, kind).await?;
            let metadata = wire::optional_string(wire::field(&reply, row, "metadata"))?
                .map(|text| serde_json::from_str(&text))
                .transpose()?;
            result.push((
                key.clone(),
                WithMetadata {
                    value,
                    metadata,
                    cache_status: None,
                },
            ));
        }
        reply.check(context)?;
        Ok(result)
    }

    pub async fn get(
        &self,
        context: &Context,
        key: &str,
        kind: ReadType,
    ) -> Result<Option<ReadValue>> {
        Ok(self
            .read(context, &[key.into()], kind, false)
            .await?
            .remove(0)
            .1
            .value)
    }

    pub async fn get_with_metadata(
        &self,
        context: &Context,
        key: &str,
        kind: ReadType,
    ) -> Result<WithMetadata> {
        Ok(self
            .read(context, &[key.into()], kind, true)
            .await?
            .remove(0)
            .1)
    }

    pub async fn get_many(
        &self,
        context: &Context,
        keys: &[String],
        kind: ReadType,
    ) -> Result<IndexMap<String, Option<ReadValue>>> {
        check_bulk(keys)?;
        Ok(self
            .read(context, keys, kind, false)
            .await?
            .into_iter()
            .map(|(key, value)| (key, value.value))
            .collect())
    }

    pub async fn get_many_with_metadata(
        &self,
        context: &Context,
        keys: &[String],
        kind: ReadType,
    ) -> Result<IndexMap<String, WithMetadata>> {
        check_bulk(keys)?;
        Ok(self
            .read(context, keys, kind, true)
            .await?
            .into_iter()
            .collect())
    }

    fn operation_deadline(context: &Context) -> Result<Option<u64>> {
        if raft_wire::enabled(context) {
            Ok(Some(raft_wire::deadline(context)?))
        } else {
            Ok(None)
        }
    }

    /// Resolve the enrolled target for an identified stateless Raft write.
    /// Keep this history with the request through all retries.
    pub async fn raft_history(
        &self,
        context: &Context,
    ) -> Result<Option<super::consensus::CellHistory>> {
        self.check_stateless_raft_binding(context)?;
        let deadline = raft_wire::deadline(context)?;
        context.io.charge_subrequest().map_err(anyhow::Error::msg)?;
        let history = crate::asyncrt::services()
            .raft_lifecycle()
            .application_service()?
            .resolve_kv_history(
                &policy_scope(&self.identity),
                raft_wire::remaining(deadline)?,
            )
            .await?;
        raft_wire::remaining(deadline)?;
        context.check_binding_turn()?;
        Ok(history)
    }

    fn check_stateless_raft_binding(&self, context: &Context) -> Result<()> {
        context.check_binding_turn()?;
        ensure!(
            context.identity().is_none()
                && context.raft_storage.is_none()
                && context.state.raft_kv
                && context
                    .kv_bindings
                    .values()
                    .any(|identity| identity == self.identity.as_ref()),
            super::consensus::CommandFailure::UnsupportedCapability
        );
        Ok(())
    }

    async fn put_at(
        &self,
        context: &Context,
        key: &str,
        bytes: Vec<u8>,
        tag: &str,
        options: PutOptions,
        deadline: Option<u64>,
    ) -> Result<()> {
        check_key(key)?;
        check_value(bytes.len())?;
        let metadata = options
            .metadata
            .map(|value| serde_json::to_string(&value))
            .transpose()?;
        if let Some(metadata) = &metadata {
            check_metadata(metadata)?;
        }
        let at = now();
        let expires = expiry(at, options.expiration, options.expiration_ttl)?;
        let ttl = options
            .expiration_ttl
            .and_then(|_| expires.and_then(|expires| expires.checked_sub(at)));
        if let Some(deadline) = deadline {
            if bytes.len() > policy::MAX_INLINE_VALUE_BYTES {
                return raft_value::put(
                    context,
                    &self.identity,
                    Entry {
                        key: key.into(),
                        value: bytes,
                        reference: None,
                        tag: tag.into(),
                        metadata,
                        expires,
                    },
                    ttl,
                    deadline,
                )
                .await;
            }
        }
        let args = inline_put_request(
            Entry {
                key: key.into(),
                value: bytes,
                reference: None,
                tag: tag.into(),
                metadata,
                expires,
            },
            ttl,
            None,
        )?;
        if let Some(deadline) = deadline {
            raft_wire::call_at(
                context,
                &self.identity,
                "__kvPut",
                encode_rpc(&args)?,
                deadline,
            )
            .await?;
        } else {
            self.call(context, "__kvPut", args).await?;
        }
        Ok(())
    }

    pub async fn put_text(
        &self,
        context: &Context,
        key: &str,
        text: &str,
        options: PutOptions,
    ) -> Result<()> {
        let deadline = Self::operation_deadline(context)?;
        self.put_at(
            context,
            key,
            text.as_bytes().to_vec(),
            "text",
            options,
            deadline,
        )
        .await
    }

    /// Write inline text through a stateless Raft binding using its original
    /// target, command identity and retry horizon. A resend uses the retained
    /// command receipt and preserves the original revision and expiry.
    pub async fn put_text_with_identity(
        &self,
        context: &Context,
        key: &str,
        text: &str,
        options: PutOptions,
        identity: PutIdentity,
    ) -> Result<()> {
        self.check_stateless_raft_binding(context)?;
        let deadline = raft_wire::deadline(context)?;
        check_key(key)?;
        check_value(text.len())?;
        ensure!(
            text.len() <= policy::MAX_INLINE_VALUE_BYTES,
            super::consensus::CommandFailure::UnsupportedCapability
        );
        let metadata = options
            .metadata
            .as_ref()
            .map(serde_json::to_string)
            .transpose()?;
        if let Some(metadata) = &metadata {
            check_metadata(metadata)?;
        }
        // Keep the request bytes stable across callers and clocks. The target
        // checks absolute expiry on first execution and samples relative TTL.
        let expiry = expiry(0, options.expiration, options.expiration_ttl)?;
        let (expires, ttl) = if options.expiration_ttl.is_some() {
            (None, expiry)
        } else {
            (expiry, None)
        };
        let request = inline_put_request(
            Entry {
                key: key.into(),
                value: text.as_bytes().to_vec(),
                reference: None,
                tag: "text".into(),
                metadata,
                expires,
            },
            ttl,
            Some(identity.retry_until_ms),
        )?;
        let mut scope = crate::host_rpc::CallScope::in_context(context, Some(deadline), None);
        scope.kv_put_identity = Some(identity);
        let reply = super::consensus::native_ingress::rpc(
            context,
            policy_scope(&self.identity),
            Some(policy::cell_name(&self.identity, 0)),
            PUT_IDENTIFIED.into(),
            encode_rpc(&request)?,
            scope,
        )
        .await?;
        decode_rpc_result(&reply)?;
        raft_wire::remaining(deadline)?;
        context.check_binding_turn()
    }

    pub async fn put_bytes(
        &self,
        context: &Context,
        key: &str,
        bytes: Vec<u8>,
        options: PutOptions,
    ) -> Result<()> {
        let deadline = Self::operation_deadline(context)?;
        self.put_at(context, key, bytes, "bytes", options, deadline)
            .await
    }

    /// Own and drain the source with a bound checked on every chunk. Dropping
    /// the source on refusal propagates cancellation through its host claim.
    /// Raft intake, publication and commit share one operation deadline.
    pub async fn put_stream(
        &self,
        context: &Context,
        key: &str,
        mut stream: HttpChunkStream,
        options: PutOptions,
    ) -> Result<()> {
        check_key(key)?;
        let deadline = Self::operation_deadline(context)?;
        let mut input = Box::pin(async move {
            let mut bytes = Vec::new();
            while let Some(chunk) = stream.try_next().await.map_err(anyhow::Error::msg)? {
                if let Some(deadline) = deadline {
                    context.check_binding_turn()?;
                    raft_wire::remaining(deadline)?;
                }
                ensure!(
                    chunk.len()
                        <= crate::application::limits::current()
                            .kv
                            .max_value_bytes
                            .saturating_sub(bytes.len()),
                    "KV_ERROR: a value is at most {} bytes, and the stream is larger",
                    crate::application::limits::current().kv.max_value_bytes
                );
                bytes.extend(chunk);
            }
            Ok::<_, anyhow::Error>(bytes)
        });
        let bytes = if let Some(deadline) = deadline {
            crate::asyncrt::timeout_at(
                deadline,
                futures_util::future::poll_fn(|cx| {
                    if let Err(error) = context
                        .check_binding_turn()
                        .and_then(|()| raft_wire::remaining(deadline).map(|_| ()))
                    {
                        return std::task::Poll::Ready(Err(error));
                    }
                    input.as_mut().poll(cx)
                }),
            )
            .await
            .map_err(|_| super::consensus::RuntimeError::DeadlineExceeded)??
        } else {
            input.as_mut().await?
        };
        // Release the input claim before publication acquires another owner.
        drop(input);
        self.put_at(context, key, bytes, "bytes", options, deadline)
            .await
    }

    pub async fn delete(&self, context: &Context, key: &str) -> Result<()> {
        check_key(key)?;
        self.call(
            context,
            "__kvDelete",
            StructuredValue::from_json(json!([{ "keys":[key] }]))?,
        )
        .await?;
        Ok(())
    }

    pub async fn delete_many(&self, context: &Context, keys: &[String]) -> Result<()> {
        check_bulk(keys)?;
        self.call(
            context,
            "__kvDelete",
            StructuredValue::from_json(json!([{ "keys":keys }]))?,
        )
        .await?;
        Ok(())
    }

    pub async fn list(&self, context: &Context, options: ListOptions) -> Result<ListResult> {
        let after = options
            .cursor
            .as_deref()
            .map(cursor_decode)
            .transpose()?
            .unwrap_or_default();
        let reply = self.call(context, "__kvList", StructuredValue::from_json(json!([{ "prefix":options.prefix, "limit":list_limit(options.limit), "after":after, "now":now() }]))?).await?.to_json()?;
        let complete = reply["complete"]
            .as_bool()
            .ok_or_else(|| error("invalid list response"))?;
        let keys = reply["keys"]
            .as_array()
            .ok_or_else(|| error("invalid list response"))?
            .iter()
            .map(|row| {
                Ok(ListedKey {
                    name: row["name"]
                        .as_str()
                        .ok_or_else(|| error("invalid listed key"))?
                        .into(),
                    metadata: row["metadata"]
                        .as_str()
                        .map(serde_json::from_str)
                        .transpose()?,
                    expiration: row["expiration"].as_i64().map(|ms| ms.div_euclid(1000)),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let cursor = if complete {
            None
        } else {
            Some(cursor_encode(
                &keys
                    .last()
                    .ok_or_else(|| error("incomplete list returned no keys"))?
                    .name,
            ))
        };
        Ok(ListResult {
            keys,
            list_complete: complete,
            cursor,
            cache_status: None,
        })
    }
}

fn policy_scope(identity: &str) -> String {
    crate::engine_api::kv_cell_scope(identity, 0)
}

struct Entry {
    key: String,
    value: Vec<u8>,
    reference: Option<String>,
    tag: String,
    metadata: Option<String>,
    expires: Option<i64>,
}

impl Entry {
    fn size(&self) -> Result<usize> {
        self.reference
            .as_deref()
            .map_or_else(|| Ok(self.value.len()), raft_wire::value_length)
    }
}

struct ReadOptions {
    metadata: bool,
    expiration: bool,
    references: bool,
}

struct Stored {
    size: usize,
    entry: Entry,
    value: Option<Vec<u8>>,
    reference: Option<String>,
}

struct NamespaceCell {
    storage: Storage,
    ready: AtomicBool,
    protocol: tokio::sync::Mutex<()>,
    test_sweep_marked: AtomicBool,
    test_sweep_finished: AtomicBool,
    test_put_attempted: tokio::sync::Notify,
}

pub(crate) fn create_cell(context: &Context) -> Result<Arc<dyn Cell>> {
    Ok(namespace_cell(context.storage()?))
}

fn namespace_cell(storage: Storage) -> Arc<NamespaceCell> {
    Arc::new(NamespaceCell {
        storage,
        ready: AtomicBool::new(false),
        protocol: tokio::sync::Mutex::new(()),
        test_sweep_marked: AtomicBool::new(false),
        test_sweep_finished: AtomicBool::new(false),
        test_put_attempted: tokio::sync::Notify::new(),
    })
}

fn text(row: &SqlRow, key: &str) -> Result<String> {
    match row.get(key) {
        Some(SqlValue::Text(value)) => Ok(value.clone()),
        _ => Err(error(format!("invalid stored {key}"))),
    }
}

fn optional_text(row: &SqlRow, key: &str) -> Result<Option<String>> {
    match row.get(key) {
        Some(SqlValue::Null) => Ok(None),
        _ => text(row, key).map(Some),
    }
}

fn integer(row: &SqlRow, key: &str) -> Result<i64> {
    match row.get(key) {
        Some(SqlValue::Integer(value)) => Ok(*value),
        _ => Err(error(format!("invalid stored {key}"))),
    }
}

fn optional_integer(row: &SqlRow, key: &str) -> Result<Option<i64>> {
    match row.get(key) {
        Some(SqlValue::Null) => Ok(None),
        _ => integer(row, key).map(Some),
    }
}

fn sql_text(value: Option<String>) -> SqlValue {
    value.map(SqlValue::Text).unwrap_or(SqlValue::Null)
}

fn sql_integer(value: Option<i64>) -> SqlValue {
    value.map(SqlValue::Integer).unwrap_or(SqlValue::Null)
}

impl NamespaceCell {
    fn exec(&self, query: &str, params: &[SqlValue]) -> Result<Vec<SqlRow>> {
        self.storage.system_sql(query, params)
    }

    fn open(&self) -> Result<()> {
        if !self.storage.is_raft() && self.ready.load(Ordering::Acquire) {
            return Ok(());
        }
        self.storage.system_sql_schema(
            "CREATE TABLE IF NOT EXISTS __sys_kv (name TEXT PRIMARY KEY,value BLOB,blob_id TEXT,size INTEGER NOT NULL,tag TEXT NOT NULL,metadata TEXT,expires_at INTEGER,revision INTEGER NOT NULL DEFAULT 0) WITHOUT ROWID;
             CREATE INDEX IF NOT EXISTS __sys_kv_expires ON __sys_kv(expires_at) WHERE expires_at IS NOT NULL;
             CREATE TABLE IF NOT EXISTS __sys_kv_meta(name TEXT PRIMARY KEY,value INTEGER NOT NULL) WITHOUT ROWID;"
        )?;
        if !self
            .exec("PRAGMA table_info(__sys_kv)", &[])?
            .iter()
            .any(|row| matches!(row.get("name"), Some(SqlValue::Text(name)) if name == "revision"))
        {
            ensure!(
                !self.storage.is_raft(),
                super::consensus::CommandFailure::CorruptState
            );
            self.storage.system_sql_schema(
                "ALTER TABLE __sys_kv ADD COLUMN revision INTEGER NOT NULL DEFAULT 0;",
            )?;
        }
        self.ready.store(true, Ordering::Release);
        Ok(())
    }

    fn expiration_base(&self, sampled: i64) -> Result<i64> {
        self.open()?;
        raft_expiry::observe(&self.storage, sampled)
    }

    fn blob_due(&self) -> Result<bool> {
        Ok(!self
            .exec(
                "SELECT 1 FROM __sys_kv_meta WHERE name='blob-sweep-due' AND value=1",
                &[],
            )?
            .is_empty())
    }

    fn arm_blob(&self) -> Result<()> {
        // Immutable Raft payloads remain retained until a collector proves the
        // complete row/image/archive/reader closure. Never run Fleet's sweep.
        if self.storage.is_raft() {
            return Ok(());
        }
        self.open()?;
        self.exec("INSERT INTO __sys_kv_meta(name,value) VALUES ('blob-sweep-due',1) ON CONFLICT(name) DO UPDATE SET value=excluded.value", &[])?;
        self.arm_before(
            now().saturating_add(
                crate::kv_blob::limits()["blobSweepMs"]
                    .as_i64()
                    .expect("KV limits"),
            ),
        )
    }

    fn arm_before(&self, deadline: i64) -> Result<()> {
        self.arm_before_at(deadline, now())
    }

    fn arm_before_at(&self, deadline: i64, at_ms: i64) -> Result<()> {
        let at = self.storage.get_alarm()?;
        if at.is_none_or(|at| at <= at_ms || at > deadline) {
            self.storage.set_alarm(deadline)?;
        }
        Ok(())
    }

    fn rearm(&self) -> Result<()> {
        self.rearm_at(now())
    }

    fn rearm_at(&self, current: i64) -> Result<()> {
        if crate::kv_blob::limits()["sweepDisabled"] == true {
            return Ok(());
        }
        let row = self
            .exec(
                "SELECT MIN(expires_at) AS next FROM __sys_kv WHERE expires_at IS NOT NULL",
                &[],
            )?
            .remove(0);
        let next = optional_integer(&row, "next")?;
        let due = self.blob_due()?;
        if next.is_none() && !due {
            return self.storage.delete_alarm();
        }
        let mut deadline = next
            .map(|at| at.max(current.saturating_add(1)))
            .unwrap_or(i64::MAX);
        if due {
            deadline = deadline.min(
                current.saturating_add(
                    crate::kv_blob::limits()["blobSweepMs"]
                        .as_i64()
                        .expect("KV limits"),
                ),
            );
        }
        self.arm_before_at(deadline, current)
    }

    async fn get(
        &self,
        context: &Context,
        keys: &[String],
        options: ReadOptions,
        at: i64,
        payloads: &mut Vec<crate::raft::cell_groups::CellGroupPayloadBytes>,
    ) -> Result<StructuredValue> {
        check_bulk(keys)?;
        self.open()?;
        let at = raft_expiry::observe(&self.storage, at)?;
        let mut rows = Vec::with_capacity(keys.len());
        let mut bytes = Vec::with_capacity(keys.len());
        for key in keys {
            let row = self.exec("SELECT value,blob_id,size,tag,metadata,expires_at,revision FROM __sys_kv WHERE name=? AND (expires_at IS NULL OR expires_at>?)", &[key.clone().into(), at.into()])?.into_iter().next();
            let Some(row) = row else {
                rows.push(json!({ "key":key,"found":false }));
                bytes.push(None);
                continue;
            };
            let reference = optional_text(&row, "blob_id")?;
            let inline = reference.is_none();
            let mut entry = read::entry(
                key,
                &row,
                self.revision(integer(&row, "revision")?)?,
                options.metadata,
                options.expiration,
            )?;
            if options.references && self.storage.is_raft() {
                if let Some(reference) = reference.as_deref() {
                    let (reference, length) = raft_wire::published_value(reference).await?;
                    ensure!(
                        u64::try_from(integer(&row, "size")?)? == length as u64,
                        super::consensus::CommandFailure::CorruptState
                    );
                    entry["externalValue"] = json!(reference);
                    rows.push(entry);
                    bytes.push(None);
                    continue;
                }
            }
            let value = if let Some(reference) = reference {
                match crate::native_worker::kv_blob(
                    context,
                    json!({"mode":"get","reference":reference}),
                    None,
                )
                .await?
                {
                    crate::kv_blob::BlobReply::Bytes(bytes) => bytes,
                    crate::kv_blob::BlobReply::GroupBytes(held) => {
                        let bytes = held.as_ref().to_vec();
                        payloads.push(held);
                        bytes
                    }
                    crate::kv_blob::BlobReply::Json(_) => {
                        return Err(error(format!(
                            "the value for {} is missing from the fleet bucket (blob {reference})",
                            serde_json::to_string(key)?
                        )))
                    }
                }
            } else {
                match row.get("value") {
                    Some(SqlValue::Blob(bytes)) => bytes.clone(),
                    _ => return Err(error("stored inline value is not bytes")),
                }
            };
            rows.push(entry);
            bytes.push(Some((value, inline)));
        }
        read::graph(rows, bytes)
    }

    async fn put(&self, context: &Context, entries: Vec<Entry>) -> Result<()> {
        self.put_checked(context, entries, None).await.map(|_| ())
    }

    async fn put_checked(
        &self,
        context: &Context,
        mut entries: Vec<Entry>,
        condition: Option<(RevisionCondition, EditExpiration)>,
    ) -> Result<bool> {
        for entry in &entries {
            check_key(&entry.key)?;
            check_value(entry.size()?)?;
            if let Some(metadata) = &entry.metadata {
                check_metadata(metadata)?;
            }
        }
        if crate::kv_blob::limits()["raceSweepPut"] == true
            && entries
                .iter()
                .any(|entry| entry.value.len() > policy::MAX_INLINE_VALUE_BYTES)
        {
            ensure!(
                self.test_sweep_marked.load(Ordering::Acquire)
                    && !self.test_sweep_finished.load(Ordering::Acquire),
                "KV_ERROR: the test blob sweep did not reach its mark snapshot"
            );
            self.test_put_attempted.notify_one();
        }
        let _protocol = self.protocol.lock().await;
        self.open()?;
        if let Some((condition, expiration)) = condition.as_ref() {
            condition.validate()?;
            ensure!(
                entries.len() == 1,
                "KV_ERROR: conditional edit requires one key"
            );
            let at = raft_expiry::observe(&self.storage, now())?;
            let (revision, expires) = self.observed_revision(&entries[0].key, at)?;
            if condition.revision != revision {
                return Ok(false);
            }
            entries[0].expires = match expiration {
                EditExpiration::Preserve => expires,
                EditExpiration::Never => None,
                EditExpiration::At { timestamp_ms } => {
                    let timestamp = i64::try_from(*timestamp_ms)
                        .map_err(|_| error("expiration is outside timestamp range"))?;
                    ensure!(timestamp > at, "KV_ERROR: expiration is in the past");
                    Some(timestamp)
                }
            };
        }
        for entry in &entries {
            if !self
                .exec(
                    "SELECT 1 FROM __sys_kv WHERE name=? AND blob_id IS NOT NULL",
                    &[entry.key.clone().into()],
                )?
                .is_empty()
            {
                self.arm_blob()?;
                break;
            }
        }
        let mut stored = Vec::with_capacity(entries.len());
        for entry in entries {
            let size = entry.size()?;
            if let Some(reference) = entry.reference.as_deref() {
                ensure!(
                    self.storage.is_raft() && entry.value.is_empty(),
                    "KV_ERROR: unexpected external value"
                );
                let (reference, verified_size) =
                    raft_wire::verify_value(context, reference).await?;
                ensure!(
                    size == verified_size,
                    super::consensus::CommandFailure::CorruptState
                );
                stored.push(Stored {
                    size,
                    entry,
                    value: None,
                    reference: Some(reference),
                });
            } else if entry.value.len() <= policy::MAX_INLINE_VALUE_BYTES {
                stored.push(Stored {
                    size,
                    value: Some(entry.value.clone()),
                    reference: None,
                    entry,
                });
            } else {
                let digest = hex_encode(&cellar_native::crypto::digest(
                    cellar_native::crypto::DigestAlgorithm::Hash(
                        cellar_native::crypto::HashAlgorithm::Sha256,
                    ),
                    &entry.value,
                ));
                self.arm_blob()?;
                let crate::kv_blob::BlobReply::Json(reply) = crate::native_worker::kv_blob(
                    context,
                    json!({"mode":"prepare","digest":digest,"length":entry.value.len()}),
                    None,
                )
                .await?
                else {
                    bail!("KV_ERROR: invalid prepared blob reply")
                };
                let reference = reply["reference"]
                    .as_str()
                    .ok_or_else(|| error("invalid prepared blob reply"))?
                    .to_string();
                crate::native_worker::kv_blob(
                    context,
                    json!({"mode":"put","reference":reference}),
                    Some(entry.value.clone()),
                )
                .await?;
                if crate::kv_blob::limits()["failAfterBlobWrite"] == true {
                    bail!("KV_ERROR: CELLAR_TEST_KV_FAIL_AFTER_BLOB_WRITE");
                }
                stored.push(Stored {
                    size,
                    entry,
                    value: None,
                    reference: Some(reference),
                });
            }
        }
        let applied = self.storage.transaction_sync(|_| {
            // Blob publication can suspend until the original key expires.
            // Recheck inside the same transaction that applies the new value.
            if let Some((condition, expiration)) = condition.as_ref() {
                let at = raft_expiry::observe(&self.storage, now())?;
                if self.observed_revision(&stored[0].entry.key, at)?.0 != condition.revision {
                    return Ok(false);
                }
                if matches!(expiration, EditExpiration::At { .. }) {
                    ensure!(stored[0].entry.expires.is_some_and(|expires| expires > at), "KV_ERROR: expiration is in the past");
                }
            }
            for item in &stored {
                let revision = self.next_revision()?;
                self.exec("INSERT INTO __sys_kv(name,value,blob_id,size,tag,metadata,expires_at,revision) VALUES (?,?,?,?,?,?,?,?) ON CONFLICT(name) DO UPDATE SET value=excluded.value,blob_id=excluded.blob_id,size=excluded.size,tag=excluded.tag,metadata=excluded.metadata,expires_at=excluded.expires_at,revision=excluded.revision", &[
                    item.entry.key.clone().into(), item.value.clone().map(SqlValue::Blob).unwrap_or(SqlValue::Null), sql_text(item.reference.clone()), (item.size as i64).into(), item.entry.tag.clone().into(), sql_text(item.entry.metadata.clone()), sql_integer(item.entry.expires), revision.into()
                ])?;
            }
            Ok(true)
        })?;
        if stored.iter().any(|item| item.entry.expires.is_some()) {
            self.rearm()?;
        }
        Ok(applied)
    }

    async fn delete(&self, keys: Vec<String>) -> Result<()> {
        self.delete_checked(keys, None).await.map(|_| ())
    }

    async fn delete_checked(
        &self,
        keys: Vec<String>,
        condition: Option<RevisionCondition>,
    ) -> Result<bool> {
        let _protocol = self.protocol.lock().await;
        self.open()?;
        if let Some(condition) = condition.as_ref() {
            condition.validate()?;
            ensure!(
                keys.len() == 1,
                "KV_ERROR: conditional delete requires one key"
            );
            let at = raft_expiry::observe(&self.storage, now())?;
            if self.observed_revision(&keys[0], at)?.0 != condition.revision {
                return Ok(false);
            }
        }
        for key in &keys {
            if !self
                .exec(
                    "SELECT 1 FROM __sys_kv WHERE name=? AND blob_id IS NOT NULL",
                    &[key.clone().into()],
                )?
                .is_empty()
            {
                self.arm_blob()?;
                break;
            }
        }
        self.storage.transaction_sync(|_| {
            if let Some(condition) = condition.as_ref() {
                let at = raft_expiry::observe(&self.storage, now())?;
                if self.observed_revision(&keys[0], at)?.0 != condition.revision {
                    return Ok(false);
                }
            }
            for key in &keys {
                self.exec("DELETE FROM __sys_kv WHERE name=?", &[key.clone().into()])?;
            }
            Ok(true)
        })
    }

    fn list(&self, prefix: String, limit: i64, after: String, at: i64) -> Result<Value> {
        self.open()?;
        ensure!(
            (0..i64::MAX).contains(&limit)
                && limit as usize <= crate::application::limits::current().kv.max_list_limit,
            "KV_ERROR: invalid list limit"
        );
        let upper = prefix_upper(&prefix);
        let mut query = String::from("SELECT name,metadata,expires_at FROM __sys_kv WHERE ");
        query.push_str(if after.is_empty() {
            "name>=?"
        } else {
            "name>?"
        });
        let mut params = vec![if after.is_empty() {
            prefix.clone()
        } else {
            after
        }
        .into()];
        if let Some(upper) = upper {
            query.push_str(" AND name<?");
            params.push(upper.into());
        }
        if !prefix.is_empty() {
            query.push_str(" AND substr(name,1,?)=?");
            params.push((prefix.chars().count() as i64).into());
            params.push(prefix.into());
        }
        query.push_str(" AND (expires_at IS NULL OR expires_at>?) ORDER BY name LIMIT ?");
        params.push(raft_expiry::observe(&self.storage, at)?.into());
        params.push((limit + 1).into());
        let rows = self.exec(&query, &params)?;
        let complete = rows.len() <= limit as usize;
        let keys = rows.into_iter().take(limit as usize).map(|row| Ok(json!({"name":text(&row,"name")?,"metadata":optional_text(&row,"metadata")?,"expiration":optional_integer(&row,"expires_at")?}))).collect::<Result<Vec<_>>>()?;
        Ok(json!({"keys":keys,"complete":complete}))
    }

    fn metrics(&self, at: i64) -> Result<Value> {
        self.open()?;
        let at = raft_expiry::observe(&self.storage, at)?;
        let row = self.exec("SELECT COUNT(*) AS count,COALESCE(SUM(size),0) AS bytes FROM __sys_kv WHERE expires_at IS NULL OR expires_at>?", &[at.into()])?.remove(0);
        Ok(json!({"count":integer(&row,"count")?,"bytes":integer(&row,"bytes")?}))
    }

    fn sweep(&self, at: i64, limit: i64) -> Result<usize> {
        self.open()?;
        ensure!(limit >= 0, "KV_ERROR: invalid sweep bound");
        self.storage.transaction_sync(|_| {
            let cutoff = raft_expiry::observe(&self.storage, at)?;
            let rows = self.exec(
                "SELECT name FROM __sys_kv WHERE expires_at IS NOT NULL AND expires_at<=? ORDER BY expires_at LIMIT ?",
                &[cutoff.into(), limit.into()],
            )?;
            for row in &rows {
                self.exec(
                    "DELETE FROM __sys_kv WHERE name=?",
                    &[text(row, "name")?.into()],
                )?;
            }
            if !rows.is_empty() {
                raft_expiry::record(&self.storage, cutoff)?;
            }
            Ok(rows.len())
        })
    }

    async fn alarm(&self, context: &Context) -> Result<()> {
        let removed = {
            let _protocol = self.protocol.lock().await;
            self.open()?;
            let at = now();
            if !self.exec("SELECT 1 FROM __sys_kv WHERE expires_at IS NOT NULL AND expires_at<=? AND blob_id IS NOT NULL LIMIT ?", &[at.into(),(cellar_logic::sweep::BATCH_ROWS as i64).into()])?.is_empty() { self.arm_blob()?; }
            let removed = self.sweep(at, cellar_logic::sweep::BATCH_ROWS as i64)?;
            let test_race = crate::kv_blob::limits()["raceSweepPut"] == true;
            if self.blob_due()? || test_race {
                let live = self
                    .exec(
                        "SELECT blob_id FROM __sys_kv WHERE blob_id IS NOT NULL",
                        &[],
                    )?
                    .iter()
                    .map(|row| text(row, "blob_id"))
                    .collect::<Result<HashSet<_>>>()?;
                if test_race && !self.test_sweep_finished.load(Ordering::Acquire) {
                    self.test_sweep_marked.store(true, Ordering::Release);
                    self.test_put_attempted.notified().await;
                    crate::asyncrt::sleep(std::time::Duration::from_millis(100)).await;
                }
                match crate::native_worker::kv_blob(
                    context,
                    json!({"mode":"sweep","live":live}),
                    None,
                )
                .await
                {
                    Ok(_) => {
                        self.exec("DELETE FROM __sys_kv_meta WHERE name='blob-sweep-due'", &[])?;
                    }
                    Err(error) => tracing::error!(%error,"kv blob sweep failed"),
                }
                if test_race {
                    self.test_sweep_finished.store(true, Ordering::Release);
                }
            }
            removed
        };
        if removed >= cellar_logic::sweep::BATCH_ROWS {
            self.storage.set_alarm(now().saturating_add(1))
        } else {
            self.rearm()
        }
    }

    async fn rpc(&self, context: &Context, method: &str, args: &RpcData) -> Result<RpcData> {
        let mut retained = Vec::new();
        if !self.storage.is_raft() {
            return self.rpc_inner(context, method, args, &mut retained).await;
        }
        if method == raft_wire::PREPARE {
            return raft_wire::prepare_input(context, args).await;
        }
        let (method, args, held_input) = raft_wire::unwrap_input(context, method, args).await?;
        let result = self
            .rpc_inner(context, &method, &args, &mut retained)
            .await?;
        let result = raft_wire::wrap_reply(context, result).await;
        drop(held_input);
        drop(retained);
        result
    }

    async fn rpc_inner(
        &self,
        context: &Context,
        method: &str,
        args: &RpcData,
        retained: &mut Vec<crate::raft::cell_groups::CellGroupPayloadBytes>,
    ) -> Result<RpcData> {
        let graph = decode_rpc(args)?;
        let arguments = wire::array(&graph, &graph.root)?;
        let body = arguments
            .first()
            .ok_or_else(|| error("RPC has no arguments"))?;
        let field = |name| wire::field(&graph, body, name);
        let observed_at = || {
            if self.storage.is_raft() {
                Ok(now())
            } else {
                wire::number(field("now"))
            }
        };
        let result = match method {
            OPERATOR => StructuredValue::from_json(
                self.operator(
                    context,
                    graph
                        .to_json()?
                        .as_array()
                        .and_then(|args| args.first())
                        .cloned()
                        .ok_or_else(|| error("operator body"))?,
                    retained,
                )
                .await?,
            )?,
            "__kvGet" => {
                self.get(
                    context,
                    &names(&graph, field("keys"))?,
                    ReadOptions {
                        metadata: matches!(field("withMetadata"), CloneValue::Boolean(true)),
                        expiration: matches!(field("withExpiration"), CloneValue::Boolean(true)),
                        references: matches!(field("externalValues"), CloneValue::Boolean(true)),
                    },
                    observed_at()?,
                    retained,
                )
                .await?
            }
            "__kvPut" | PUT_IDENTIFIED => {
                let identified = method == PUT_IDENTIFIED;
                let entries = wire::array(&graph, field("entries"))?;
                ensure!(
                    !identified || (self.storage.is_raft() && entries.len() == 1),
                    super::consensus::CommandFailure::UnsupportedCapability
                );
                let sampled = now();
                let mut expiry_base = None;
                let entries = entries
                    .iter()
                    .map(|entry| {
                        let field = |name| wire::field(&graph, entry, name);
                        let ttl = wire::optional_number(field("expirationTtlMs"))?;
                        let expires = if let Some(ttl) = ttl.filter(|_| self.storage.is_raft()) {
                            let floor = crate::kv_blob::limits()["minExpirationTtlMs"]
                                .as_i64()
                                .expect("KV limits");
                            ensure!(ttl >= floor, "KV_ERROR: expiration TTL is below its floor");
                            let at = match expiry_base {
                                Some(at) => at,
                                None => {
                                    let at = self.expiration_base(sampled)?;
                                    expiry_base = Some(at);
                                    at
                                }
                            };
                            Some(
                                at.checked_add(ttl)
                                    .ok_or_else(|| error("expiration overflow"))?,
                            )
                        } else {
                            let expires = wire::optional_number(field("expiresAt"))?;
                            if let Some(deadline) = expires.filter(|_| identified) {
                                ensure!(
                                    deadline > self.expiration_base(sampled)?,
                                    "KV_ERROR: expiration is in the past"
                                );
                            }
                            expires
                        };
                        let reference = wire::optional_string(field("externalValue"))?;
                        let value = if reference.is_some() {
                            ensure!(
                                self.storage.is_raft()
                                    && matches!(
                                        field("value"),
                                        CloneValue::Null | CloneValue::Undefined
                                    ),
                                "KV_ERROR: unexpected external value"
                            );
                            Vec::new()
                        } else {
                            wire::bytes(&graph, field("value"))?
                        };
                        let tag = wire::string(field("tag"))?;
                        ensure!(
                            !identified
                                || (reference.is_none()
                                    && tag == "text"
                                    && value.len() <= policy::MAX_INLINE_VALUE_BYTES),
                            super::consensus::CommandFailure::UnsupportedCapability
                        );
                        Ok(Entry {
                            key: wire::string(field("key"))?,
                            value,
                            reference,
                            tag,
                            metadata: wire::optional_string(field("metadata"))?,
                            expires,
                        })
                    })
                    .collect::<Result<_>>()?;
                self.put(context, entries).await?;
                StructuredValue {
                    root: CloneValue::Undefined,
                    objects: Vec::new(),
                }
            }
            "__kvDelete" => {
                self.delete(names(&graph, field("keys"))?).await?;
                StructuredValue {
                    root: CloneValue::Undefined,
                    objects: Vec::new(),
                }
            }
            "__kvList" => StructuredValue::from_json(self.list(
                wire::string(field("prefix"))?,
                wire::number(field("limit"))?,
                wire::string(field("after"))?,
                observed_at()?,
            )?)?,
            "__kvMetrics" => StructuredValue::from_json(self.metrics(observed_at()?)?)?,
            "__kvSweep" => StructuredValue::from_json(
                json!({"removed":self.sweep(observed_at()?,wire::number(field("limit"))?)?}),
            )?,
            _ => return Err(error(format!("namespace has no RPC method {method}"))),
        };
        match args {
            RpcData::Leased { .. } => {
                anyhow::bail!("leased RPC arguments are not supported by this value-only service")
            }
            RpcData::Structured(_) => encode_rpc(&result),
            RpcData::Json(_) if matches!(result.root, CloneValue::Undefined) => {
                Ok(RpcData::Json("null".into()))
            }
            RpcData::Json(_) if method == "__kvGet" => Ok(RpcData::Json(wire::json_get(&result)?)),
            RpcData::Json(_) => Ok(RpcData::Json(serde_json::to_string(&result.to_json()?)?)),
        }
    }

    async fn operator(
        &self,
        context: &Context,
        body: Value,
        retained: &mut Vec<crate::raft::cell_groups::CellGroupPayloadBytes>,
    ) -> Result<Value> {
        let at = now();
        match body["op"].as_str() {
            Some("get") => {
                let _protocol = self.protocol.lock().await;
                let at = now();
                let key = js_string(body.get("key"));
                check_key(&key)?;
                if let Some(limit) = body.get("max_bytes") {
                    let limit = limit
                        .as_u64()
                        .ok_or_else(|| error("invalid inspection byte limit"))?;
                    let at = self.expiration_base(at)?;
                    let row = self.exec("SELECT size,tag,metadata,expires_at,revision FROM __sys_kv WHERE name=? AND (expires_at IS NULL OR expires_at>?)", &[key.clone().into(), at.into()])?.into_iter().next();
                    if let Some(row) = row {
                        let size = integer(&row, "size")?;
                        if size > i64::try_from(limit).unwrap_or(i64::MAX) {
                            return Ok(
                                json!({"found":true,"valueOmitted":true,"size":size,"tag":text(&row,"tag")?,"revision":self.revision(integer(&row,"revision")?)?,"metadata":optional_text(&row,"metadata")?,"expiration":optional_integer(&row,"expires_at")?}),
                            );
                        }
                    }
                }
                let graph = self
                    .get(
                        context,
                        &[key],
                        ReadOptions {
                            metadata: true,
                            expiration: true,
                            references: self.storage.is_raft(),
                        },
                        at,
                        retained,
                    )
                    .await?;
                let row = &wire::array(&graph, &graph.root)?[0];
                if !matches!(wire::field(&graph, row, "found"), CloneValue::Boolean(true)) {
                    return Ok(json!({"found":false,"revision":null}));
                }
                let reference = wire::optional_string(wire::field(&graph, row, "externalValue"))?;
                let mut value = json!({"found":true,"tag":wire::string(wire::field(&graph,row,"tag"))?,"revision":wire::string(wire::field(&graph,row,"revision"))?,"metadata":wire::optional_string(wire::field(&graph,row,"metadata"))?,"expiration":wire::optional_number(wire::field(&graph,row,"expiration"))?});
                if let Some(reference) = reference {
                    value["valueReference"] = json!(reference);
                    return Ok(value);
                }
                let bytes = wire::bytes(&graph, wire::field(&graph, row, "value"))?;
                if bytes.len() > policy::MAX_INLINE_VALUE_BYTES {
                    value["value"] = json!(base64::engine::general_purpose::STANDARD.encode(bytes));
                    value["valueEncoding"] = json!("base64");
                } else {
                    value["value"] = json!(bytes);
                }
                Ok(value)
            }
            Some(op @ ("put" | "put-base64" | "edit")) => {
                let key = js_string(body.get("key"));
                check_key(&key)?;
                let reference = body
                    .get("externalValue")
                    .filter(|value| !value.is_null())
                    .map(|value| {
                        value
                            .as_str()
                            .map(str::to_string)
                            .ok_or_else(|| error("invalid external value"))
                    })
                    .transpose()?;
                let bytes = if reference.is_some() {
                    ensure!(
                        self.storage.is_raft() && body["value"].is_null(),
                        "KV_ERROR: unexpected external value"
                    );
                    Vec::new()
                } else if op == "put-base64" || op == "edit" {
                    base64::engine::general_purpose::STANDARD
                        .decode(js_string(body.get("value")))
                        .map_err(error)?
                } else {
                    body["value"]
                        .as_array()
                        .ok_or_else(|| error("expected an array of bytes"))?
                        .iter()
                        .map(|value| value.as_f64().unwrap_or(0.0) as i64 as u8)
                        .collect()
                };
                check_value(bytes.len())?;
                let metadata = body
                    .get("metadata")
                    .filter(|value| !value.is_null())
                    .map(|value| {
                        value
                            .as_str()
                            .map(str::to_string)
                            .ok_or_else(|| error("operator metadata must be JSON text"))
                    })
                    .transpose()?;
                if let Some(metadata) = &metadata {
                    check_metadata(metadata)?;
                }
                let expiration = body["expiration"].as_f64();
                let ttl = body["expirationTtl"].as_f64();
                let at = if self.storage.is_raft() && (expiration.is_some() || ttl.is_some()) {
                    self.expiration_base(at)?
                } else {
                    at
                };
                let expires = expiry(at, expiration, ttl)?;
                let condition = if op == "edit" {
                    Some((
                        serde_json::from_value::<RevisionCondition>(body["condition"].clone())
                            .map_err(error)?,
                        serde_json::from_value::<EditExpiration>(body["expiration_mode"].clone())
                            .map_err(error)?,
                    ))
                } else {
                    None
                };
                let applied = self
                    .put_checked(
                        context,
                        vec![Entry {
                            key,
                            value: bytes,
                            reference,
                            tag: body
                                .get("tag")
                                .filter(|value| !value.is_null())
                                .map(|value| js_string(Some(value)))
                                .unwrap_or_else(|| "bytes".into()),
                            metadata,
                            expires,
                        }],
                        condition,
                    )
                    .await?;
                Ok(json!({"ok":applied,"conflict":!applied}))
            }
            Some("delete") => {
                let keys = body["keys"]
                    .as_array()
                    .ok_or_else(|| error("keys must be an array"))?
                    .iter()
                    .map(|value| js_string(Some(value)))
                    .collect::<Vec<_>>();
                for key in &keys {
                    check_key(key)?;
                }
                let condition = body
                    .get("condition")
                    .map(|value| {
                        serde_json::from_value::<RevisionCondition>(value.clone()).map_err(error)
                    })
                    .transpose()?;
                let applied = self.delete_checked(keys, condition).await?;
                Ok(json!({"ok":applied,"conflict":!applied}))
            }
            Some("list") => self.list(
                body["prefix"].as_str().unwrap_or_default().into(),
                body["limit"]
                    .as_i64()
                    .ok_or_else(|| error("invalid list limit"))?,
                body["after"].as_str().unwrap_or_default().into(),
                at,
            ),
            Some("info") => {
                let live = self.metrics(at)?;
                let total = self
                    .exec("SELECT COUNT(*) AS count FROM __sys_kv", &[])?
                    .remove(0);
                Ok(
                    json!({"live":live["count"],"bytes":live["bytes"],"stored":integer(&total,"count")?}),
                )
            }
            _ => Err(error(format!(
                "unknown operation {}",
                body.get("op")
                    .map(Value::to_string)
                    .unwrap_or_else(|| "undefined".into())
            ))),
        }
    }

    async fn fetch(&self, context: &Context, body: crate::engine_api::RequestBody) -> HttpResponse {
        let body = async {
            let mut stream = context.take_body(body)?;
            let mut bytes = Vec::new();
            while let Some(chunk) = stream.try_next().await.map_err(anyhow::Error::msg)? {
                bytes.extend(chunk);
            }
            serde_json::from_slice::<Value>(&bytes).map_err(anyhow::Error::from)
        }
        .await;
        let mut retained = Vec::new();
        let result = match body {
            Ok(body) => self.operator(context, body, &mut retained).await,
            Err(_) => Err(error("invalid request body")),
        };
        let (status, body) = match result {
            Ok(result) => (200, json!({"result":result})),
            Err(error) => (400, json!({"error":error.to_string()})),
        };
        HttpResponse {
            status,
            body: serde_json::to_vec(&body).expect("KV operator JSON"),
            stream: None,
            headers: vec![("content-type".into(), "application/json".into())],
            websocket: None,
            write_position: None,
            observed_position: None,
        }
    }
}

fn names(graph: &StructuredValue, value: &CloneValue) -> Result<Vec<String>> {
    wire::array(graph, value)?
        .iter()
        .map(wire::string)
        .collect()
}

fn prefix_upper(prefix: &str) -> Option<String> {
    let mut points = prefix.chars().collect::<Vec<_>>();
    while let Some(point) = points.pop() {
        if point == '\u{10ffff}' {
            continue;
        }
        let next = if point == '\u{d7ff}' {
            '\u{e000}'
        } else {
            char::from_u32(point as u32 + 1)?
        };
        points.push(next);
        return Some(points.into_iter().collect());
    }
    None
}

fn js_string(value: Option<&Value>) -> String {
    match value {
        None => "undefined".into(),
        Some(Value::Null) => "null".into(),
        Some(Value::String(value)) => value.clone(),
        Some(Value::Object(_)) => "[object Object]".into(),
        Some(Value::Array(values)) => values
            .iter()
            .map(|value| {
                if value.is_null() {
                    String::new()
                } else {
                    js_string(Some(value))
                }
            })
            .collect::<Vec<_>>()
            .join(","),
        Some(value) => value.to_string(),
    }
}

impl Cell for NamespaceCell {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            match invocation {
                Invocation::Fetch(request) => {
                    Ok(Output::Http(self.fetch(&context, request.body).await))
                }
                Invocation::Alarm { .. } => {
                    self.alarm(&context).await?;
                    Ok(Output::Done)
                }
                Invocation::CellRpc { method, args } => match self
                    .rpc(&context, &method, &args)
                    .await
                {
                    Ok(reply) => Ok(Output::Rpc(reply)),
                    Err(error) if matches!(args, RpcData::Structured(_)) => {
                        Ok(Output::Rpc(RpcData::Structured(
                            cellar_native::rpc::encode_error(&error.to_string(), "Error", None)?
                                .into(),
                        )))
                    }
                    Err(error) => Err(error),
                },
                _ => bail!("KV namespace received an unsupported event"),
            }
        })
    }
}
