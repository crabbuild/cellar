// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use futures_util::TryStreamExt;
use object_store::{PutMode, PutOptions};
use std::time::Duration;
use tracing::Instrument as _;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Object {
    pub registry: [u8; 32],
    pub generation: u64,
    pub digest: [u8; 32],
    pub length: u64,
}

impl Object {
    pub fn of(registry: [u8; 32], generation: u64, bytes: &[u8]) -> Self {
        Self {
            registry,
            generation,
            digest: Sha256::digest(bytes).into(),
            length: bytes.len() as u64,
        }
    }

    fn validate(&self, limit: usize) -> Result<()> {
        if self.registry == [0; 32]
            || self.generation < 2
            || self.generation == u64::MAX
            || self.length == 0
            || self.length > limit as u64
        {
            return Err(CellGroupArchiveError::Limit);
        }
        Ok(())
    }

    pub fn verify(&self, bytes: &[u8]) -> Result<()> {
        if bytes.len() as u64 != self.length
            || <[u8; 32]>::from(Sha256::digest(bytes)) != self.digest
        {
            return Err(CellGroupArchiveError::Invalid("object digest/length"));
        }
        Ok(())
    }
}

/// The exact bytes read from the store after an immutable create attempt.
pub(super) struct ConfirmedObject {
    object: Object,
    bytes: Vec<u8>,
}

impl ConfirmedObject {
    pub(super) fn into_parts(self) -> (Object, Vec<u8>) {
        (self.object, self.bytes)
    }
}

impl CellGroupArchive {
    pub(super) fn object_path(&self, kind: &str, object: &Object) -> Path {
        self.prefix
            .child("registries")
            .child(hex::encode(object.registry))
            .child("generations")
            .child(object.generation.to_string())
            .child(kind)
            .child(format!("{}-{}", object.length, hex::encode(object.digest)))
    }

    pub(super) async fn io<T>(
        &self,
        future: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        crate::asyncrt::timeout(Duration::from_millis(self.limits.io_timeout_ms), future)
            .await
            .map_err(|_| CellGroupArchiveError::Timeout)?
    }

    // One deadline includes headers, every body chunk and EOF. Never allocate
    // from unbounded remote metadata or accept a partial/ranged object response.
    async fn read(&self, kind: &str, object: &Object, limit: usize) -> Result<Option<Vec<u8>>> {
        object.validate(limit)?;
        let path = self.object_path(kind, object);
        let span = tracing::trace_span!(
            target: "cellule::raft::archive_store", "immutable_get",
            group = ?self.history.group,
            kind,
            generation = object.generation,
            bytes = object.length,
        );
        self.io(async {
            let result = match self.store.get(&path).await {
                Ok(result) => result,
                Err(object_store::Error::NotFound { .. }) => return Ok(None),
                Err(error) => return Err(CellGroupArchiveError::Storage(error)),
            };
            if result.meta.size != object.length
                || result.range.start != 0
                || result.range.end != object.length
            {
                return Err(CellGroupArchiveError::Invalid(
                    "object response length/range",
                ));
            }
            let mut bytes = Vec::with_capacity(object.length as usize);
            let mut stream = result.into_stream();
            let mut chunks = 0;
            while let Some(chunk) = stream
                .try_next()
                .await
                .map_err(CellGroupArchiveError::Storage)?
            {
                chunks += 1;
                if chunks > 16_384
                    || bytes
                        .len()
                        .checked_add(chunk.len())
                        .is_none_or(|n| n > object.length as usize)
                {
                    return Err(CellGroupArchiveError::Limit);
                }
                bytes.extend_from_slice(&chunk);
            }
            object.verify(&bytes)?;
            Ok(Some(bytes))
        })
        .instrument(span)
        .await
    }

    pub(super) async fn get(&self, kind: &str, object: &Object, limit: usize) -> Result<Vec<u8>> {
        self.read(kind, object, limit)
            .await?
            .ok_or(CellGroupArchiveError::Invalid("missing archive object"))
    }

    /// One object of a closure being independently verified. A reuse attempt
    /// may supply this node's retained copy of exactly this object, which it
    /// re-hashes first; every other object is an ordinary verified GET, whose
    /// bytes the attempt may retain if the verification completes.
    pub(super) async fn read_verified(
        &self,
        kind: super::graph::Kind,
        object: &Object,
        limit: usize,
        reuse: Option<&super::object_reuse::ReuseAttempt>,
    ) -> Result<bytes::Bytes> {
        object.validate(limit)?;
        if let Some(bytes) = reuse.and_then(|attempt| attempt.substitute(kind, object)) {
            return Ok(bytes);
        }
        let bytes = bytes::Bytes::from(
            crate::raft::object_attribution::ReadPurpose::Verification
                .during(self.get(kind.name(), object, limit))
                .await?,
        );
        if let Some(attempt) = reuse {
            attempt.record(kind, object, &bytes);
        }
        Ok(bytes)
    }

    /// Create one dependency of a cut that is not selected yet. A successful
    /// conditional create stored these exact bytes, and the verification that
    /// precedes every selection reads each object of the closure back.
    pub(super) async fn put_generation(
        &self,
        registry: [u8; 32],
        generation: u64,
        kind: &str,
        bytes: Vec<u8>,
        limit: usize,
    ) -> Result<Object> {
        let (object, created) = self
            .create_generation(registry, generation, kind, bytes, limit)
            .await?;
        if created.is_err() {
            self.confirm_generation(kind, &object, limit, created)
                .await?;
        }
        Ok(object)
    }

    pub(super) async fn put_generation_readback(
        &self,
        registry: [u8; 32],
        generation: u64,
        kind: &str,
        bytes: Vec<u8>,
        limit: usize,
    ) -> Result<ConfirmedObject> {
        let (object, created) = self
            .create_generation(registry, generation, kind, bytes, limit)
            .await?;
        let bytes = self
            .confirm_generation(kind, &object, limit, created)
            .await?;
        Ok(ConfirmedObject { object, bytes })
    }

    async fn create_generation(
        &self,
        registry: [u8; 32],
        generation: u64,
        kind: &str,
        bytes: Vec<u8>,
        limit: usize,
    ) -> Result<(Object, Result<()>)> {
        if bytes.is_empty() || bytes.len() > limit {
            return Err(CellGroupArchiveError::Limit);
        }
        let object = Object::of(registry, generation, &bytes);
        object.validate(limit)?;
        // The persisted owner reserves a never-reused generation. Create
        // conditionally first instead of probing each new content address.
        // A retry cannot overwrite existing bytes.
        let path = self.object_path(kind, &object);
        let span = tracing::trace_span!(
            target: "cellule::raft::archive_store", "immutable_create",
            group = ?self.history.group,
            kind,
            generation,
            bytes = object.length,
        );
        let created = self
            .io(async {
                self.store
                    .put_opts(&path, bytes.into(), PutOptions::from(PutMode::Create))
                    .await
                    .map(|_| ())
                    .map_err(CellGroupArchiveError::Storage)
            })
            .instrument(span)
            .await;
        Ok((object, created))
    }

    // Lost/failed PUT responses are ambiguous. Only an exact GET confirms
    // publication, including a concurrent conditional-create winner.
    async fn confirm_generation(
        &self,
        kind: &str,
        object: &Object,
        limit: usize,
        created: Result<()>,
    ) -> Result<Vec<u8>> {
        match crate::raft::object_attribution::ReadPurpose::Confirmation
            .during(self.read(kind, object, limit))
            .await?
        {
            Some(bytes) => Ok(bytes),
            None => Err(created
                .err()
                .unwrap_or(CellGroupArchiveError::Invalid("unconfirmed archive object"))),
        }
    }

    pub(super) async fn read_versioned(
        &self,
        path: &Path,
        limit: usize,
    ) -> Result<Option<(Vec<u8>, object_store::UpdateVersion)>> {
        let span = tracing::trace_span!(
            target: "cellule::raft::archive_store", "control_get",
            group = ?self.history.group,
            kind = path.filename().unwrap_or_default(),
        );
        self.io(async {
            let result = match self.store.get(path).await {
                Ok(result) => result,
                Err(object_store::Error::NotFound { .. }) => return Ok(None),
                Err(error) => return Err(CellGroupArchiveError::Storage(error)),
            };
            let length = result.meta.size;
            if length == 0
                || length > limit as u64
                || result.range.start != 0
                || result.range.end != length
            {
                return Err(CellGroupArchiveError::Invalid(
                    "control response length/range",
                ));
            }
            let version = object_store::UpdateVersion {
                e_tag: result.meta.e_tag.clone(),
                version: result.meta.version.clone(),
            };
            let mut bytes = Vec::with_capacity(length as usize);
            let mut stream = result.into_stream();
            let mut chunks = 0;
            while let Some(chunk) = stream
                .try_next()
                .await
                .map_err(CellGroupArchiveError::Storage)?
            {
                chunks += 1;
                if chunks > 16_384
                    || bytes
                        .len()
                        .checked_add(chunk.len())
                        .is_none_or(|n| n > length as usize)
                {
                    return Err(CellGroupArchiveError::Limit);
                }
                bytes.extend_from_slice(&chunk);
            }
            if bytes.len() != length as usize {
                return Err(CellGroupArchiveError::Invalid("control body length"));
            }
            Ok(Some((bytes, version)))
        })
        .instrument(span)
        .await
    }
}
