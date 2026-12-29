// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! client — the `ReplicaClient` trait.
//!
//! Ported from litestream@v0.5.11 `replica_client.go`. The trait is the storage
//! abstraction that every backend implements.
//!
//! # I/O
//! Go's `ReplicaClient` uses `io.Reader`/`io.ReadCloser`. We take/return owned
//! byte buffers (`&[u8]` / `Vec<u8>`) for ordinary replication. Oversized
//! compaction uses ranged reads and uploads a scratch file in bounded chunks.
//! A merge of a cell's history uploads its output while it writes it.

use crate::error::Result;
use crate::ltx::FileInfo;
use crate::TXID;
use async_trait::async_trait;
use futures_util::{StreamExt, TryStreamExt};
use tokio::sync::Semaphore;

/// Files indexed by compaction level, including the snapshot level.
pub type LtxLevels = [Vec<FileInfo>; crate::compaction_level::SNAPSHOT_LEVEL as usize + 1];

pub mod bundle;
pub mod epochs;
pub mod file;
pub mod object_store;
mod parts;
pub use parts::{FileParts, FilePartsWriter};

/// One bounded read from a scratch file, dispatched through its host.
pub(crate) async fn read_upload_chunk(
    mut file: crate::host::HostFile,
    host: &crate::LtxHost,
    offset: u64,
    limit: usize,
    retention: impl Send + 'static,
) -> Result<(crate::host::HostFile, Vec<u8>, u64)> {
    host.run_blocking(move || {
        let _retention = retention;
        let size = file.file_len()?;
        let len = size.saturating_sub(offset).min(limit as u64) as usize;
        let bytes = file.read_exact_at(offset, len)?;
        Ok((file, bytes, size))
    })
    .await
    .map_err(|error| crate::error::Error::Other(error.to_string().into()))?
}

/// Client for reading and writing LTX files on a replica backend.
///
/// Ported from the `ReplicaClient` interface (replica_client.go:19-51). Methods
/// take a compaction `level` (0 = L0, the only level in the one-shot scope).
#[async_trait]
pub trait ReplicaClient: Send + Sync {
    /// Returns all LTX files for `level`, sorted ascending by `min_txid`, that
    /// start at or after `seek`.
    async fn ltx_files(&self, level: i32, seek: TXID) -> Result<Vec<FileInfo>>;

    /// Restore inventory, sorted by transaction range within each level.
    /// Hold one shared request permit per concurrent listing. Backends with
    /// hierarchical object names can fill every level in one paginated scan.
    async fn ltx_levels(&self, slots: &Semaphore) -> Result<LtxLevels> {
        let mut levels = LtxLevels::default();
        let count = levels.len();
        let mut listings = futures_util::stream::iter(0..count)
            .map(|level| async move {
                let _permit = slots
                    .acquire()
                    .await
                    .map_err(|e| crate::error::Error::Other(e.into()))?;
                let files = self.ltx_files(level as i32, TXID(0)).await?;
                Ok::<_, crate::error::Error>((level, files))
            })
            .buffer_unordered(count);
        while let Some((level, files)) = listings.try_next().await? {
            levels[level] = files;
        }
        Ok(levels)
    }

    /// Returns at most `limit` LTX files at or after `seek`.
    ///
    /// Remote clients can stop their object listing after they collect the
    /// requested prefix. The default keeps compatibility with local and custom
    /// clients.
    async fn ltx_files_bounded(
        &self,
        level: i32,
        seek: TXID,
        limit: usize,
    ) -> Result<Vec<FileInfo>> {
        let mut files = self.ltx_files(level, seek).await?;
        files.truncate(limit);
        Ok(files)
    }

    /// Reads an LTX file. Returns an `io::ErrorKind::NotFound` error (wrapped)
    /// if the file does not exist.
    async fn open_ltx_file(&self, level: i32, min_txid: TXID, max_txid: TXID) -> Result<Vec<u8>>;

    /// Reads bytes `[offset, offset+len)` of an LTX file. Paged restore fetches
    /// an object's trailing page index and then single page frames this way,
    /// without downloading the whole object. `offset` and `len` must lie within
    /// the object (the caller knows its size from the [`FileInfo`] listing); a
    /// short object yields the available bytes.
    ///
    /// The default reads the whole object and slices it, so a backend without a
    /// native ranged read still works; a remote backend overrides this with a
    /// ranged GET so the read cost is proportional to the range, not the object.
    async fn read_range(
        &self,
        level: i32,
        min_txid: TXID,
        max_txid: TXID,
        offset: u64,
        len: u64,
    ) -> Result<Vec<u8>> {
        let bytes = self.open_ltx_file(level, min_txid, max_txid).await?;
        let start = (offset as usize).min(bytes.len());
        let end = start.saturating_add(len as usize).min(bytes.len());
        Ok(bytes[start..end].to_vec())
    }

    /// Writes an LTX file to the replica and returns its metadata.
    async fn write_ltx_file(
        &self,
        level: i32,
        min_txid: TXID,
        max_txid: TXID,
        data: &[u8],
    ) -> Result<FileInfo>;

    /// Uploads a validated scratch file without buffering its complete body.
    /// Backends that support oversized compaction must implement this method.
    async fn write_ltx_file_from_file(
        &self,
        _level: i32,
        _min_txid: TXID,
        _max_txid: TXID,
        _file: crate::host::HostFile,
        _host: crate::LtxHost,
    ) -> Result<FileInfo> {
        Err(crate::error::Error::Io(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "the replica does not support file uploads",
        )))
    }

    /// Uploads a file while [`FilePartsWriter`] still writes it. A file whose
    /// writer stops early is an error and publishes nothing.
    ///
    /// The default collects the whole file, so a backend without a native
    /// streamed upload still works.
    async fn write_ltx_file_from_parts(
        &self,
        level: i32,
        min_txid: TXID,
        max_txid: TXID,
        mut parts: FileParts,
    ) -> Result<FileInfo> {
        let data = parts.next(usize::MAX).await?;
        self.write_ltx_file(level, min_txid, max_txid, &data).await
    }

    /// Deletes the given LTX files.
    async fn delete_ltx_files(&self, files: &[FileInfo]) -> Result<()>;

    /// Deletes all files on the replica.
    async fn delete_all(&self) -> Result<()>;
}
