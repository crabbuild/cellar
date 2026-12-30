// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Complete marks precede deletion. Revision watermarks, protected parents and
//! never-reused generation keys make concurrent publication/delayed DELETE safe.
use super::{
    graph::{Graph, Key, Kind},
    ownership::Protection,
    *,
};
use futures_util::{stream::BoxStream, TryStreamExt};
use object_store::ObjectMeta;

#[derive(Clone, Copy, Debug)]
pub struct CellGroupArchiveCollectionLimits {
    /// Maximum objects processed in one scan turn. `collect` requires the
    /// entire inventory to fit. A continued scan can span multiple turns.
    pub max_scan_objects: usize,
    pub max_delete_objects: usize,
}

impl Default for CellGroupArchiveCollectionLimits {
    fn default() -> Self {
        Self {
            max_scan_objects: 4096,
            max_delete_objects: 256,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CellGroupArchiveCollectionReport {
    pub revision: u64,
    pub protected_objects: usize,
    pub scanned_objects: usize,
    pub deleted_objects: usize,
    pub deleted_bytes: u64,
}

/// One admitted inventory of an exact registry. The opaque store listing and
/// verified mark stay live between turns. Drop this value to abandon the scan
/// and release admission. A new process restarts with a fresh inventory.
#[must_use]
pub struct CellGroupArchiveCollectionScan {
    registry: CellGroupArchiveRegistry,
    limits: CellGroupArchiveCollectionLimits,
    prefix: Path,
    objects: BoxStream<'static, object_store::Result<ObjectMeta>>,
    next_object: Option<ObjectMeta>,
    protection: Protection,
    marked: Graph,
    candidates: Vec<(Key, u64)>,
    report: CellGroupArchiveCollectionReport,
    _retained: Arc<Permit>,
}

/// A bounded turn either returns the live inventory or completes the sweep.
#[must_use]
pub enum CellGroupArchiveCollectionProgress {
    Pending(Box<CellGroupArchiveCollectionScan>),
    Complete(CellGroupArchiveCollectionReport),
}

fn parse(path: &str, prefix: &Path, registry: [u8; 32]) -> Result<Key> {
    let suffix = path
        .strip_prefix(prefix.as_ref())
        .and_then(|s| s.strip_prefix('/'))
        .ok_or(CellGroupArchiveError::Invalid(
            "collection object namespace",
        ))?;
    let mut parts = suffix.split('/');
    let generation = parts
        .next()
        .ok_or(CellGroupArchiveError::Invalid("collection generation"))?;
    let parsed: u64 = generation
        .parse()
        .map_err(|_| CellGroupArchiveError::Invalid("collection generation"))?;
    if parsed < 2 || parsed == u64::MAX || parsed.to_string() != generation {
        return Err(CellGroupArchiveError::Invalid("collection generation"));
    }
    let kind = parts
        .next()
        .and_then(Kind::parse)
        .ok_or(CellGroupArchiveError::Invalid("collection object kind"))?;
    let (length, digest) = parts
        .next()
        .and_then(|p| p.split_once('-'))
        .ok_or(CellGroupArchiveError::Invalid("collection object identity"))?;
    let bytes: u64 = length
        .parse()
        .map_err(|_| CellGroupArchiveError::Invalid("collection object length"))?;
    if bytes == 0 || bytes.to_string() != length || digest.len() != 64 || parts.next().is_some() {
        return Err(CellGroupArchiveError::Invalid("collection object identity"));
    }
    let mut hash = [0; 32];
    hex::decode_to_slice(digest, &mut hash)
        .map_err(|_| CellGroupArchiveError::Invalid("collection digest"))?;
    if hex::encode(hash) != digest {
        return Err(CellGroupArchiveError::Invalid("collection digest encoding"));
    }
    Ok(Key {
        kind,
        object: super::objects::Object {
            registry,
            generation: parsed,
            length: bytes,
            digest: hash,
        },
    })
}

impl CellGroupArchiveRegistry {
    /// Mark selected roots, explicit holds and pending parents; retain entire
    /// pending/new generations. Verify every marked object and scan the complete
    /// bounded inventory before any DELETE.
    /// No unknown owner expires by time. Cancellation may leave partial garbage,
    /// but cannot permit a deleted key to be rebound by a later allocation.
    pub async fn collect(
        &self,
        domain: &impl CellGroupArchiveExecution,
        owners: &CellGroupArchiveUploadPool,
        tails: &CellGroupArchiveTailPool,
        limits: CellGroupArchiveCollectionLimits,
    ) -> Result<CellGroupArchiveCollectionReport> {
        let scan = self.begin_collection(domain, owners, tails, limits).await?;
        match scan.scan_next(domain).await? {
            CellGroupArchiveCollectionProgress::Complete(report) => Ok(report),
            CellGroupArchiveCollectionProgress::Pending(_) => Err(CellGroupArchiveError::Limit),
        }
    }

    /// Start a continued inventory. The verified mark fixes the revision
    /// watermark for the scan. New allocations have higher generations and
    /// can inherit older keys only from roots protected by this mark.
    pub async fn begin_collection(
        &self,
        domain: &impl CellGroupArchiveExecution,
        owners: &CellGroupArchiveUploadPool,
        tails: &CellGroupArchiveTailPool,
        limits: CellGroupArchiveCollectionLimits,
    ) -> Result<Box<CellGroupArchiveCollectionScan>> {
        if !(1..=65_536).contains(&limits.max_scan_objects)
            || limits.max_delete_objects == 0
            || limits.max_delete_objects > limits.max_scan_objects
            || limits.max_delete_objects > owners.limits.max_objects
        {
            return Err(CellGroupArchiveError::Limit);
        }
        let purpose = crate::raft::object_attribution::ReadPurpose::Collection;
        domain
            .run(purpose.during(async {
                let retained = owners.admit()?;
                // Hashing entry objects needs the same bounded byte windows as tail
                // verification. This lease does not construct a physical replay.
                let _tail = tails.admit()?;
                let io = self.archive.admit()?;
                let protection = self.protection().await?;
                let mut marked = Graph::new(owners.limits.max_objects);
                for root in &protection.roots {
                    let closure = Graph::load(
                        &self.archive,
                        domain,
                        root,
                        tails.limits,
                        io.clone(),
                        retained.clone(),
                        owners.limits.max_objects,
                    )
                    .await?;
                    for key in closure.objects {
                        marked.insert(key.kind, key.object, u64::MAX - 1)?;
                    }
                }
                // Every key in this mark came from Graph::load in this turn.
                // It fetched, hashed and decoded each root and both indexes
                // with reuse disabled. Only the referenced leaves still need
                // a verified GET. Shared leaves occur once in the union.
                for key in &marked.objects {
                    match key.kind {
                        Kind::Roots | Kind::Tails | Kind::Indexes => continue,
                        Kind::Chunks | Kind::Entries => {
                            self.archive
                                .get(
                                    key.kind.name(),
                                    &key.object,
                                    key.kind.limit(&self.archive, tails.limits),
                                )
                                .await?;
                        }
                    }
                }
                let report = CellGroupArchiveCollectionReport {
                    revision: protection.revision,
                    protected_objects: marked.objects.len(),
                    ..Default::default()
                };
                let prefix = self
                    .archive
                    .prefix
                    .child("registries")
                    .child(hex::encode(self.id()))
                    .child("generations");
                Ok(Box::new(CellGroupArchiveCollectionScan {
                    registry: self.clone(),
                    limits,
                    objects: self.archive.store.list(Some(&prefix)),
                    prefix,
                    next_object: None,
                    protection,
                    marked,
                    candidates: Vec::new(),
                    report,
                    _retained: retained,
                }))
            }))
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }
}

impl CellGroupArchiveCollectionScan {
    /// Advance the provider's listing by one bounded turn. No deletion occurs
    /// until the listing ends. A listing error or cancellation discards the
    /// continuation. If deletion has started, a fresh scan can reconcile it.
    pub async fn scan_next(
        mut self: Box<Self>,
        domain: &impl CellGroupArchiveExecution,
    ) -> Result<CellGroupArchiveCollectionProgress> {
        domain
            .run(async move {
                let archive = &self.registry.archive;
                let _io = archive.admit()?;
                let exhausted = archive
                    .io(async {
                        for _ in 0..self.limits.max_scan_objects {
                            let object = match self.next_object.take() {
                                Some(object) => Some(object),
                                None => self
                                    .objects
                                    .try_next()
                                    .await
                                    .map_err(CellGroupArchiveError::Storage)?,
                            };
                            let Some(object) = object else {
                                return Ok(true);
                            };
                            let key =
                                parse(object.location.as_ref(), &self.prefix, self.registry.id())?;
                            self.report.scanned_objects = self
                                .report
                                .scanned_objects
                                .checked_add(1)
                                .ok_or(CellGroupArchiveError::Limit)?;
                            if key.object.generation <= self.protection.revision
                                && !self
                                    .protection
                                    .pending_generations
                                    .contains(&key.object.generation)
                                && !self.marked.objects.contains(&key)
                                && self.candidates.len() < self.limits.max_delete_objects
                            {
                                self.candidates.push((key, object.size));
                            }
                        }
                        // Keep the first object in the next window without
                        // assuming that the provider lists keys in any order.
                        self.next_object = self
                            .objects
                            .try_next()
                            .await
                            .map_err(CellGroupArchiveError::Storage)?;
                        Ok(self.next_object.is_none())
                    })
                    .await?;
                if !exhausted {
                    return Ok(CellGroupArchiveCollectionProgress::Pending(self));
                }
                // Delete only after the listing ends. Deleting entries while
                // the provider paginates could skip keys in later pages.
                for (key, bytes) in self.candidates {
                    let path = archive.object_path(key.kind.name(), &key.object);
                    archive
                        .io(async {
                            match archive.store.delete(&path).await {
                                Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
                                Err(error) => Err(CellGroupArchiveError::Storage(error)),
                            }
                        })
                        .await?;
                    self.report.deleted_objects += 1;
                    self.report.deleted_bytes = self
                        .report
                        .deleted_bytes
                        .checked_add(bytes)
                        .ok_or(CellGroupArchiveError::Limit)?;
                }
                Ok(CellGroupArchiveCollectionProgress::Complete(self.report))
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }
}
