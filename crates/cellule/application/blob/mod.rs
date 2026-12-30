// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Native object storage over the fleet bucket and shared Blob host registries.

use super::Context;
use crate::blob_store::{self as store, multipart, streaming};
use crate::bucket::{BlobConditions, BlobRange, BlobRead};
use crate::engine_api::{HttpChunkStream, HttpResponse};
use anyhow::{ensure, Result};
use futures_util::{Stream, StreamExt};
use serde::Deserialize;
use std::sync::Arc;

pub(crate) mod part;
mod raft;
mod resumable;
mod types;
pub use part::{PartRefused, ResumablePart};
pub use resumable::ResumableMultipart;
pub use types::{
    Algorithm, Checksum, Conditional, GetOptions, HttpMetadata, ListOptions, Object, ObjectRange,
    Page, Range, StorageClass, UploadedPart, WriteOptions,
};

pub enum GetResult {
    Missing,
    Unmet(Object),
    Body(ObjectBody),
}

pub struct ObjectBody {
    pub object: Object,
    body: Option<HttpChunkStream>,
    used: bool,
    authority: Option<crate::application::storage::RaftStorageAuthority>,
}

impl ObjectBody {
    fn check(&self, context: &Context) -> Result<()> {
        context.check_binding_turn()?;
        if let Some(authority) = &self.authority {
            crate::application::Storage::raft_command(authority.clone()).check_raft_turn()?;
        }
        Ok(())
    }

    pub fn body_used(&self) -> bool {
        self.used
    }

    pub async fn next(&mut self, context: &Context) -> Result<Option<Vec<u8>>> {
        self.check(context)?;
        self.used = true;
        if self.authority.is_some() {
            let Some(mut body) = self.body.take() else {
                return Ok(None);
            };
            let (body, result) = raft::read(context, async move {
                let result = body.next().await.transpose().map_err(anyhow::Error::msg);
                Ok((body, result))
            })
            .await?;
            if result.as_ref().is_ok_and(Option::is_some) {
                self.body = Some(body);
            }
            return result;
        }
        let Some(body) = &mut self.body else {
            return Ok(None);
        };
        let result = body.next().await.transpose().map_err(anyhow::Error::msg);
        self.check(context)?;
        if result.as_ref().is_ok_and(Option::is_none) || result.is_err() {
            self.body = None;
        }
        result
    }

    pub async fn bytes(&mut self, context: &Context) -> Result<Vec<u8>> {
        self.check(context)?;
        ensure!(!self.used, "Blob body was already consumed");
        let mut bytes = Vec::new();
        while let Some(chunk) = self.next(context).await? {
            bytes.extend(chunk);
        }
        Ok(bytes)
    }

    pub async fn text(&mut self, context: &Context) -> Result<String> {
        let bytes = self.bytes(context).await?;
        let mut decoder = cellule_native::encoding::TextDecoder::new(
            "utf-8",
            cellule_native::encoding::DecoderOptions::default(),
        )?;
        Ok(decoder.decode(&bytes, false)?)
    }

    pub async fn json(
        &mut self,
        context: &Context,
    ) -> Result<cellule_native::clone::StructuredValue> {
        cellule_native::json::parse_utf8(&self.text(context).await?)
    }

    pub fn cancel(&mut self, context: &Context) -> Result<()> {
        self.check(context)?;
        self.used = true;
        self.body = None;
        Ok(())
    }

    pub fn into_response(
        mut self,
        context: &Context,
        status: u16,
        mut headers: Vec<(String, String)>,
    ) -> Result<HttpResponse> {
        context.check_turn()?;
        ensure!(self.body.is_some(), "Blob body was already consumed");
        self.object.write_http_metadata(&mut headers);
        Ok(HttpResponse {
            status,
            body: Vec::new(),
            stream: self.body.take(),
            headers,
            websocket: None,
            write_position: None,
            observed_position: None,
        })
    }
}

#[derive(Clone, Debug)]
pub struct Bucket {
    binding: Arc<str>,
    name: Arc<str>,
}

impl Bucket {
    pub(crate) fn new(binding: &str, name: &str) -> Self {
        Self {
            binding: binding.into(),
            name: name.into(),
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// Whether this binding can resume backend uploads with Blob metadata.
    /// This performs no remote allocation and exposes no provider credentials.
    pub fn supports_resumable_multipart(&self) -> Result<bool> {
        Ok(store::store()
            .map_err(anyhow::Error::msg)?
            .supports_resumable_multipart(true))
    }

    /// Create an upload whose backend identity outlives the creating process.
    /// Parts remain independently replaceable until explicit completion/abort.
    pub async fn create_resumable_multipart(
        &self,
        context: &Context,
        key: &str,
        options: WriteOptions,
    ) -> Result<ResumableMultipart> {
        raft::check(context, &self.binding, &self.name)?;
        self.key("createResumableMultipart", key)?;
        ensure!(
            options.conditional().is_none() && options.checksums.is_empty(),
            "resumable multipart takes metadata but no conditions or object checksums"
        );
        let backend = store::store().map_err(anyhow::Error::msg)?;
        ensure!(
            backend.supports_resumable_multipart(true),
            "resumable multipart metadata is unsupported by this backend"
        );
        let request: store::PutRequest = serde_json::from_value(options.wire())?;
        let attributes = store::Envelope {
            custom: request.custom,
            http: request.http,
            checksums: Default::default(),
            storage_class: request.storage_class,
        }
        .write();
        if context.raft_storage.is_none() {
            crate::native_worker::blob_gate(context).await?;
        }
        let object_key = store::blob_key(&self.name, key);
        let id = raft::io(context, async move {
            backend
                .create_resumable_multipart(&object_key, &attributes)
                .await
        })
        .await?;
        self.resume_resumable_multipart(key, &id)
    }

    /// Construct a route without checking whether the upload still exists.
    /// Each operation re-enters the current host's configured bucket backend.
    pub fn resume_resumable_multipart(&self, key: &str, id: &str) -> Result<ResumableMultipart> {
        self.key("resumeResumableMultipart", key)?;
        ensure!(
            !id.is_empty() && id.len() <= 16_384 && !id.contains('\0'),
            "invalid resumable multipart identity"
        );
        Ok(ResumableMultipart::new(self.clone(), key, id))
    }

    fn key(&self, method: &str, key: &str) -> Result<()> {
        ensure!(
            !key.is_empty() && key.len() <= 1024,
            "Blob {method} (binding {}): a key is 1 to 1024 bytes, not {}",
            self.binding,
            key.len()
        );
        Ok(())
    }

    pub async fn head(&self, context: &Context, key: &str) -> Result<Option<Object>> {
        raft::check(context, &self.binding, &self.name)?;
        self.key("head", key)?;
        let name = self.name.to_string();
        let owned_key = key.to_string();
        raft::read(context, async move {
            store::head(&name, &owned_key)
                .await
                .map_err(anyhow::Error::msg)
        })
        .await?
        .map(|meta| Object::from_record(store::object_json(key, &meta, None)))
        .transpose()
    }

    pub async fn get(
        &self,
        context: &Context,
        key: &str,
        options: GetOptions,
    ) -> Result<GetResult> {
        raft::check(context, &self.binding, &self.name)?;
        self.key("get", key)?;
        let range = options
            .range
            .map(BlobRange::from)
            .unwrap_or(BlobRange::Whole);
        let conditions = BlobConditions::from(options.only_if.unwrap_or_default());
        let name = self.name.to_string();
        let owned_key = key.to_string();
        let read = raft::read(context, async move {
            store::read(&name, &owned_key, range, &conditions)
                .await
                .map_err(anyhow::Error::msg)
        })
        .await?;
        Ok(match read {
            BlobRead::Missing => GetResult::Missing,
            BlobRead::Unmet(meta) => {
                GetResult::Unmet(Object::from_record(store::object_json(key, &meta, None))?)
            }
            BlobRead::Hit(blob) => GetResult::Body(ObjectBody {
                object: Object::from_record(store::object_json(key, &blob.meta, Some(blob.range)))?,
                body: Some(blob.body),
                used: false,
                authority: context.raft_storage.clone(),
            }),
        })
    }

    pub async fn put(
        &self,
        context: &Context,
        key: &str,
        bytes: impl Into<Vec<u8>>,
        options: WriteOptions,
    ) -> Result<Option<Object>> {
        raft::check(context, &self.binding, &self.name)?;
        self.key("put", key)?;
        let request: store::PutRequest = serde_json::from_value(options.wire())?;
        if context.raft_storage.is_none() {
            crate::native_worker::blob_gate(context).await?;
        }
        let name = self.name.to_string();
        let key = key.to_string();
        let bytes = bytes.into();
        stored(
            raft::io(context, async move {
                store::put_once(name, key, bytes, request)
                    .await
                    .map_err(anyhow::Error::msg)
            })
            .await?,
        )
    }

    pub async fn put_stream<S>(
        &self,
        context: &Context,
        key: &str,
        stream: S,
        options: WriteOptions,
    ) -> Result<Option<Object>>
    where
        S: Stream<Item = Result<Vec<u8>, String>> + Send,
    {
        raft::check(context, &self.binding, &self.name)?;
        self.key("put", key)?;
        let name = self.name.to_string();
        let key = key.to_string();
        let options = options.json()?;
        let id = raft::io(context, async move {
            streaming::begin(name, key, options)
                .await
                .map_err(anyhow::Error::msg)
        })
        .await?
        .parse::<u64>()?;
        let mut cleanup = StreamCleanup(Some(id), crate::asyncrt::services().domain_token());
        let mut stream = std::pin::pin!(stream);
        while let Some(chunk) = stream.next().await {
            raft::check(context, &self.binding, &self.name)?;
            let chunk = chunk.map_err(anyhow::Error::msg)?;
            if context.raft_storage.is_none() {
                crate::native_worker::blob_gate(context).await?;
            }
            raft::io(context, async move {
                streaming::chunk(id, chunk)
                    .await
                    .map_err(anyhow::Error::msg)
            })
            .await?;
        }
        if context.raft_storage.is_none() {
            crate::native_worker::blob_gate(context).await?;
        }
        let result = raft::io(context, async move {
            streaming::end(id, false).await.map_err(anyhow::Error::msg)
        })
        .await?;
        cleanup.0 = None;
        stored(result)
    }

    pub async fn delete(&self, context: &Context, keys: &[String]) -> Result<()> {
        raft::check(context, &self.binding, &self.name)?;
        ensure!(keys.len() <= 1000, "Blob delete accepts at most 1000 keys");
        for key in keys {
            self.key("delete", key)?;
        }
        if context.raft_storage.is_none() {
            crate::native_worker::blob_gate(context).await?;
        }
        let name = self.name.to_string();
        let keys = keys.to_vec();
        raft::io(context, async move {
            store::delete(&name, &keys)
                .await
                .map_err(anyhow::Error::msg)
        })
        .await
    }

    pub async fn list(&self, context: &Context, options: ListOptions) -> Result<Page> {
        raft::check(context, &self.binding, &self.name)?;
        let request = serde_json::to_string(
            &serde_json::json!({"prefix":options.prefix,"cursor":options.cursor,"startAfter":options.start_after,
            "limit":options.limit,"delimiter":options.delimiter,"include":options.include_http_metadata||options.include_custom_metadata}),
        )?;

        #[derive(Deserialize)]
        struct Listing {
            objects: Vec<serde_json::Value>,
            truncated: bool,
            cursor: Option<String>,
            prefixes: Vec<String>,
        }
        let name = self.name.to_string();
        let listing: Listing = serde_json::from_value(
            raft::read(context, async move {
                store::list(&name, &request)
                    .await
                    .map_err(anyhow::Error::msg)
            })
            .await?,
        )?;
        let objects = listing
            .objects
            .into_iter()
            .map(|object| {
                let mut object = Object::from_record(object)?;
                if !options.include_http_metadata {
                    object.http_metadata = HttpMetadata::default();
                }
                if !options.include_custom_metadata {
                    object.custom_metadata.clear();
                }
                Ok(object)
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Page {
            objects,
            truncated: listing.truncated,
            cursor: listing
                .cursor
                .filter(|cursor| listing.truncated && !cursor.is_empty()),
            delimited_prefixes: listing.prefixes,
        })
    }

    pub async fn create_multipart(
        &self,
        context: &Context,
        key: &str,
        options: WriteOptions,
    ) -> Result<Multipart> {
        raft::check(context, &self.binding, &self.name)?;
        self.key("createMultipartUpload", key)?;
        ensure!(
            options.conditional().is_none(),
            "Blob multipart completion takes no precondition"
        );
        ensure!(
            options.checksums.is_empty(),
            "Blob takes a checksum on put, not createMultipartUpload"
        );
        let request: store::PutRequest = serde_json::from_value(options.wire())?;
        if context.raft_storage.is_none() {
            crate::native_worker::blob_gate(context).await?;
        }
        let name = self.name.to_string();
        let owned_key = key.to_string();
        let id = raft::io(context, async move {
            multipart::begin(name, owned_key, request)
                .await
                .map_err(anyhow::Error::msg)
        })
        .await?;
        let handle = self.resume_multipart(key, &id)?;
        let _ = handle.host.set(Ok(id.parse::<u64>()?));
        Ok(handle)
    }

    pub fn resume_multipart(&self, key: &str, id: &str) -> Result<Multipart> {
        self.key("resumeMultipartUpload", key)?;
        Ok(Multipart {
            bucket: self.clone(),
            key: key.into(),
            id: id.into(),
            host: Arc::new(tokio::sync::OnceCell::new()),
        })
    }
}

fn stored(result: String) -> Result<Option<Object>> {
    let result: serde_json::Value = serde_json::from_str(&result)?;
    if result["stored"] == true {
        Ok(Some(Object::from_record(result["object"].clone())?))
    } else {
        Ok(None)
    }
}

struct StreamCleanup(Option<u64>, Option<crate::asyncrt::DomainToken>);

impl Drop for StreamCleanup {
    fn drop(&mut self) {
        if let Some(id) = self.0.take() {
            if let Some(domain) = &self.1 {
                let _ = domain.spawn_cleanup(async move {
                    let _ = streaming::end(id, true).await;
                });
            }
        }
    }
}

#[derive(Clone)]
pub struct Multipart {
    bucket: Bucket,
    key: Arc<str>,
    id: Arc<str>,
    host: Arc<tokio::sync::OnceCell<std::result::Result<u64, String>>>,
}

impl Multipart {
    pub fn key(&self) -> &str {
        &self.key
    }

    pub fn upload_id(&self) -> &str {
        &self.id
    }

    async fn id(&self, context: &Context) -> Result<u64> {
        raft::check(context, &self.bucket.binding, &self.bucket.name)?;
        self.host
            .get_or_init(|| async {
                let name = self.bucket.name.to_string();
                let key = self.key.to_string();
                let id = self.id.to_string();
                raft::io(context, async move {
                    multipart::resume(name, key, id)
                        .await
                        .map_err(anyhow::Error::msg)
                })
                .await
                .map_err(|error| error.to_string())?
                .parse::<u64>()
                .map_err(|error| error.to_string())
            })
            .await
            .clone()
            .map_err(anyhow::Error::msg)
    }

    pub async fn upload_part(
        &self,
        context: &Context,
        number: u32,
        bytes: impl Into<Vec<u8>>,
    ) -> Result<UploadedPart> {
        let id = self.id(context).await?;
        if context.raft_storage.is_none() {
            crate::native_worker::blob_gate(context).await?;
        }
        let bytes = bytes.into();
        raft::io(context, async move {
            multipart::part(id, number, bytes)
                .await
                .map_err(anyhow::Error::msg)
        })
        .await?;
        Ok(UploadedPart {
            part_number: number,
            etag: String::new(),
        })
    }

    pub async fn complete(&self, context: &Context, parts: &[UploadedPart]) -> Result<Object> {
        let id = self.id(context).await?;
        if context.raft_storage.is_none() {
            crate::native_worker::blob_gate(context).await?;
        }
        let parts = parts.iter().map(|part| part.part_number).collect();
        let result = raft::io(context, async move {
            multipart::finish(id, parts)
                .await
                .map_err(anyhow::Error::msg)
        })
        .await?;
        Object::from_record(serde_json::from_str(&result)?)
    }

    pub async fn abort(&self, context: &Context) -> Result<()> {
        let id = self.id(context).await?;
        if multipart::is_open(id) && context.raft_storage.is_none() {
            crate::native_worker::blob_gate(context).await?;
        }
        raft::io(context, async move {
            multipart::abort(id).await.map_err(anyhow::Error::msg)
        })
        .await?;
        Ok(())
    }
}
