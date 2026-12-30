// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Blob bucket objects live directly in the fleet bucket under a binding's
//! key space. Management reads them with the same scoping as Worker bindings.
use super::*;
use crate::bucket::{BlobConditions, BlobRange, BlobRead};
use futures_util::StreamExt;

/// The most object bytes one management download returns.
pub const MAX_BLOB_DOWNLOAD_BYTES: u64 = 4 << 20;

fn checked_key(key: &str) -> Result<()> {
    ensure!(
        !key.is_empty() && key.len() <= 1024,
        "Blob key must contain 1–1024 bytes"
    );
    Ok(())
}

impl FleetClient {
    /// One listing page of `bucket_name`, in the Blob binding's shape.
    pub async fn blob_list(
        &self,
        bucket_name: &str,
        prefix: &str,
        cursor: Option<&str>,
        delimiter: Option<&str>,
    ) -> Result<Value> {
        ensure!(prefix.len() <= 1024, "Blob prefix exceeds 1024 bytes");
        let request = json!({
            "prefix": prefix,
            "cursor": cursor,
            "delimiter": delimiter,
            "limit": 100,
            "include": true,
        });
        crate::blob_store::list_in(&self.bucket, bucket_name, &request.to_string())
            .await
            .map_err(anyhow::Error::msg)
    }

    /// The object's record, or `null` when the key does not exist.
    pub async fn blob_head(&self, bucket_name: &str, key: &str) -> Result<Value> {
        checked_key(key)?;
        let key_path = crate::blob_store::blob_key(bucket_name, key);
        Ok(self
            .bucket
            .head_blob(&key_path)
            .await?
            .map_or(Value::Null, |meta| {
                crate::blob_store::object_json(key, &meta, None)
            }))
    }

    /// The object's record and up to [`MAX_BLOB_DOWNLOAD_BYTES`] of its
    /// bytes, base64-encoded. `truncated` reports a longer object.
    pub async fn blob_download(&self, bucket_name: &str, key: &str) -> Result<Value> {
        use base64::Engine as _;
        checked_key(key)?;
        let key_path = crate::blob_store::blob_key(bucket_name, key);
        let read = self
            .bucket
            .get_blob(
                &key_path,
                BlobRange::Bounded {
                    offset: 0,
                    length: MAX_BLOB_DOWNLOAD_BYTES,
                },
                &BlobConditions::default(),
            )
            .await?;
        let BlobRead::Hit(mut blob) = read else {
            return Ok(Value::Null);
        };
        let mut bytes = Vec::with_capacity(blob.range.1.min(MAX_BLOB_DOWNLOAD_BYTES) as usize);
        while let Some(chunk) = blob.body.next().await {
            bytes.extend_from_slice(&chunk.map_err(anyhow::Error::msg)?);
            ensure!(
                bytes.len() as u64 <= MAX_BLOB_DOWNLOAD_BYTES,
                "Blob download exceeded its bound"
            );
        }
        let mut object = crate::blob_store::object_json(key, &blob.meta, Some(blob.range));
        object["truncated"] = json!(blob.meta.size > bytes.len() as u64);
        object["data_base64"] = json!(base64::engine::general_purpose::STANDARD.encode(bytes));
        Ok(object)
    }

    /// Removes one object. Deleting a missing key succeeds, as in Blob.
    pub async fn blob_delete(&self, bucket_name: &str, key: &str) -> Result<Value> {
        checked_key(key).map_err(unsent)?;
        let key_path = crate::blob_store::blob_key(bucket_name, key);
        let gone = self.bucket.delete_blobs(&[key_path]).await;
        ensure!(gone == 1, "Blob delete failed; the object may remain");
        Ok(json!({"deleted": key}))
    }
}
