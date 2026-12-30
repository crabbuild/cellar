// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::application::consensus::group_protocol::GroupLtx;
use crate::raft::hosting::{ImageCommitment, LtxImage};
use cellule_logic::cell_group::CellHistory;
use cellule_ltx::{
    apply::{ApplyLimits, ImageState, ImageUpdate, LtxSegment},
    generation::{GenerationStore, ImageId, ReadServices},
    internal::{
        CacheLimits, ExtentManifest, ExtentRootReference, Geometry, ImageBinding, ImageRootUpdate,
        NodeExtentStore, EXTENT_BYTES,
    },
    stream_snapshot::ScratchPool,
    TXID,
};
use sha2::{Digest, Sha256};
use std::path::PathBuf;

#[derive(Clone)]
pub enum CellGroupApplyImages {
    Materialized {
        images: GenerationStore,
        services: ReadServices,
    },
    Extents {
        images: NodeExtentStore,
        limits: ApplyLimits,
        services: ReadServices,
        cache_directory: PathBuf,
        cache_pool: ScratchPool,
        cache: CacheLimits,
    },
}

pub(in crate::raft::cell_groups) struct ImageApply<'a> {
    pub cell: &'a CellHistory,
    pub sequence: u64,
    pub schema: [u8; 32],
    pub base: Option<&'a CellImagePin>,
    pub image: LtxImage,
    pub files: &'a [GroupLtx<'a>],
    pub max_effect_rows: u32,
    pub observations: ApplyObservations<'a>,
    /// Extent syncs join the store's owed set; the prepared root owes them.
    pub deferred: bool,
}

impl CellGroupApplyImages {
    /// The extent barrier a root prepared now owes; materialized images sync
    /// before their root returns.
    pub(super) fn barrier(
        &self,
    ) -> Result<Option<cellule_ltx::internal::ExtentBarrier>, ExecutionError> {
        match self {
            Self::Materialized { .. } => Ok(None),
            Self::Extents { images, .. } => images.barrier().map(Some).map_err(storage),
        }
    }

    pub(in crate::raft::cell_groups) fn verify_facet_images(
        &self,
        pin: &CellImagePin,
    ) -> Result<(), ExecutionError> {
        if let Some(database) = self.open_image(pin)? {
            crate::storage::raft_facets::verify(database.connection()).map_err(storage)?;
        }
        Ok(())
    }

    fn open_image(
        &self,
        pin: &CellImagePin,
    ) -> Result<Option<crate::storage::ImmutableQuery>, ExecutionError> {
        let database = match (self, pin) {
            (_, CellImagePin::Empty) => return Ok(None),
            (Self::Materialized { services, .. }, CellImagePin::Materialized(pin)) => {
                crate::storage::open_immutable_generation(
                    pin.clone(),
                    crate::storage::ImmutableQueryOptions {
                        services: services.clone(),
                        sqlite_vec: false,
                    },
                )
            }
            (
                Self::Extents {
                    services,
                    cache_directory,
                    cache_pool,
                    cache,
                    ..
                },
                CellImagePin::Extents(pin),
            ) => {
                let image = pin
                    .view()
                    .image(cache_directory.clone(), cache_pool.clone(), *cache)
                    .map_err(storage)?;
                crate::storage::open_immutable_extent_image(
                    image,
                    crate::storage::ImmutableQueryOptions {
                        services: services.clone(),
                        sqlite_vec: false,
                    },
                )
            }
            _ => return Err(ExecutionError::Invalid("cell image representation")),
        };
        database.map(Some).map_err(storage)
    }

    pub(crate) fn memory_bound(&self) -> usize {
        let limits = match self {
            Self::Materialized { images, .. } => images.apply_limits(),
            Self::Extents { limits, .. } => *limits,
        };
        // Limits validate decoded bytes to at most 256 MiB. Include one extent
        // scratch buffer even for materialized mode to keep admission uniform.
        limits.max_total_decoded_bytes as usize + EXTENT_BYTES as usize
    }

    /// Charge the apply decode workspace from the entry's declared LTX decoded
    /// bytes rather than the 64 MiB worst-case ceiling. LTX application still
    /// verifies every segment's actual decoded size against `ApplyLimits`.
    pub(crate) fn entry_memory_bound(
        &self,
        entry: &raft::prelude::Entry,
        route: &cellule_logic::cell_group::GroupRoute,
        entry_limits: crate::application::consensus::group_protocol::GroupEntryLimits,
    ) -> usize {
        use crate::application::consensus::group_protocol::{CellGroupEntry, GroupCommand};
        if entry.get_entry_type() != raft::prelude::EntryType::EntryNormal || entry.data.is_empty()
        {
            return 0;
        }
        let max_bound = self.memory_bound();
        let Ok(decoded) = CellGroupEntry::decode(&entry.data, route, entry_limits) else {
            return max_bound;
        };
        let files = match &decoded.command {
            GroupCommand::Mutation(mutation) => mutation.files.as_slice(),
            GroupCommand::Enroll { files, .. } if !files.is_empty() => files.as_slice(),
            _ => return 0,
        };
        let decoded_bytes = files
            .iter()
            .try_fold(0u64, |acc, file| acc.checked_add(file.decoded_bytes))
            .and_then(|bytes| usize::try_from(bytes).ok());
        match decoded_bytes {
            Some(bytes) => bytes
                .max(1024 * 1024)
                .saturating_add(EXTENT_BYTES as usize)
                .min(max_bound),
            None => max_bound,
        }
    }

    pub(crate) fn validate(&self) -> Result<(), ExecutionError> {
        match self {
            Self::Materialized { images, .. } => images.apply_limits().validate().map_err(storage),
            Self::Extents {
                limits,
                cache_directory,
                ..
            } => {
                limits.validate().map_err(storage)?;
                if cache_directory.as_os_str().is_empty() {
                    return Err(ExecutionError::Invalid("apply cache directory"));
                }
                Ok(())
            }
        }
    }

    pub(in crate::raft::cell_groups) fn prepare_with_image(
        &self,
        request: ImageApply<'_>,
        verify_existing: bool,
        prepared_image: Option<&crate::raft::execution::CellPreparedImage>,
    ) -> Result<EnrollmentImage, ExecutionError> {
        let limits = match self {
            Self::Materialized { images, .. } => images.apply_limits(),
            Self::Extents { limits, .. } => *limits,
        };
        let prepared_image = prepared_image.and_then(|image| image.image(limits));
        let ImageApply {
            cell,
            sequence,
            schema,
            base,
            image,
            files,
            max_effect_rows,
            observations,
            deferred,
        } = request;
        if image.txid == 0 {
            if base.is_some()
                || !files.is_empty()
                || image.checksum != 0
                || image.commitment != ImageCommitment::Sha256(Sha256::digest([]).into())
            {
                return Err(ExecutionError::Invalid("noncanonical empty cell image"));
            }
            return Ok(EnrollmentImage {
                geometry: CellImageGeometry {
                    length: 0,
                    page_size: 512,
                },
                effects: EffectSummary::default(),
                pin: CellImagePin::Empty,
            });
        }
        let header = cellule_ltx::ltx::Header::parse(
            files
                .last()
                .ok_or(ExecutionError::Invalid("apply LTX missing"))?
                .bytes,
        )
        .map_err(storage)?;
        let geometry = CellImageGeometry {
            page_size: header.page_size,
            length: u64::from(header.page_size) * u64::from(header.commit),
        };
        let segments = files
            .iter()
            .map(|file| {
                Ok(LtxSegment {
                    bytes: file.bytes,
                    min_txid: TXID(file.min_txid),
                    max_txid: TXID(file.max_txid),
                    page_count: usize::try_from(file.page_count)
                        .map_err(|_| ExecutionError::Invalid("apply page count"))?,
                    decoded_bytes: file.decoded_bytes,
                })
            })
            .collect::<Result<Vec<_>, ExecutionError>>()?;
        let pin =
            observations.measure(crate::raft::performance::Operation::SqlImagePrepare, || {
                let pin = match (self, image.commitment) {
                    (Self::Materialized { images, .. }, ImageCommitment::Sha256(digest)) => {
                        let base = match base {
                            Some(CellImagePin::Materialized(pin)) => Some(pin),
                            Some(CellImagePin::Empty) | None => None,
                            _ => return Err(ExecutionError::Invalid("materialized apply base")),
                        };
                        let update = ImageUpdate {
                            base: match base {
                                Some(pin) => pin.state(),
                                None => ImageState::empty(image.epoch).map_err(storage)?,
                            },
                            result: ImageState {
                                epoch: image.epoch,
                                txid: TXID(image.txid),
                                checksum: image.checksum,
                                digest,
                                page_size: geometry.page_size,
                                length: geometry.length,
                            },
                            segments,
                        };
                        let id = image_id(cell, sequence, update.result)?;
                        let local = match prepared_image {
                            Some(CellImagePin::Materialized(pin)) if images.owns(pin) => Some(pin),
                            _ => None,
                        };
                        if let Some(pin) = local {
                            if pin.id() != id || pin.state() != update.result {
                                return Err(ExecutionError::Invalid(
                                    "prepared materialized image result",
                                ));
                            }
                            // The ticket binds the exact already replayed input. Read
                            // the complete destination again so a warm pin never hides
                            // missing or corrupt bytes. This exact inventory already
                            // completed the immutable image's persistence barriers;
                            // root publication retains its separate mandatory sync.
                            images.recheck_owned(pin).map_err(storage)?;
                            CellImagePin::Materialized(pin.clone())
                        } else if verify_existing {
                            CellImagePin::Materialized(
                                images
                                    .prepare_verified(id, base, &update)
                                    .map_err(storage)?,
                            )
                        } else {
                            CellImagePin::Materialized(match images.prepare(id, base, &update) {
                                Ok(pin) => {
                                    // A fresh result has no earlier durable selector.
                                    // This pin transfers into the complete prepared tree;
                                    // RootRetentions keeps current, checkpoint and
                                    // uncertain publication closures pinned. Do not add
                                    // an independent, permanent host reference per entry.
                                    // Existing files preserve their prior retention below.
                                    images.retire(pin.id()).map_err(storage)?;
                                    pin
                                }
                                Err(cellule_ltx::generation::GenerationError::Exists) => {
                                    // A leader may already hold the independently
                                    // prepared preview under this exact image name.
                                    // Still replay this committed entry's supplied LTX;
                                    // a cached destination alone is not delta proof.
                                    images
                                        .prepare_verified(id, base, &update)
                                        .map_err(storage)?
                                }
                                Err(error) => return Err(storage(error)),
                            })
                        }
                    }
                    (Self::Extents { images, limits, .. }, ImageCommitment::Extents(result)) => {
                        let base = match base {
                            Some(CellImagePin::Extents(pin)) => Some(pin.as_ref()),
                            Some(CellImagePin::Empty) | None => None,
                            _ => return Err(ExecutionError::Invalid("extent apply base")),
                        };
                        let binding = ImageBinding {
                            history: cell_image_history_digest(cell),
                            schema,
                            epoch: image.epoch,
                            txid: image.txid,
                            checksum: image.checksum,
                        };
                        let empty = ExtentManifest::new(
                            ImageBinding {
                                txid: 0,
                                checksum: 0,
                                ..binding
                            },
                            Geometry::new(0, 0).map_err(storage)?,
                            &[],
                        )
                        .map_err(storage)?;
                        let before = match base {
                            Some(pin) => pin.reference(),
                            None => ExtentRootReference::new(
                                empty.root(),
                                empty
                                    .encode()
                                    .map_err(storage)?
                                    .len()
                                    .try_into()
                                    .map_err(storage)?,
                            )
                            .map_err(storage)?,
                        };
                        let update = ImageRootUpdate {
                            base: before,
                            result,
                            binding,
                            geometry: Geometry::new(geometry.page_size, geometry.length)
                                .map_err(storage)?,
                            segments,
                        };
                        let local = match prepared_image {
                            Some(CellImagePin::Extents(pin)) if images.owns_image(pin) => Some(pin),
                            _ => None,
                        };
                        let prepared = if let Some(pin) = local {
                            if pin.reference() != update.result
                                || pin.manifest().binding() != update.binding
                                || pin.manifest().geometry() != update.geometry
                            {
                                return Err(ExecutionError::Invalid(
                                    "prepared extent image result",
                                ));
                            }
                            // Recheck actual root and extent bytes on this same live
                            // inventory. The original input proof supplies the exact
                            // delta relation, never current serving/commit authority.
                            let manifest = pin.manifest().clone();
                            let mut buffer = images.acquire_buffer();
                            if deferred {
                                images.recheck_image_root(manifest, &mut buffer)
                            } else {
                                images.seal_image_root(manifest, &mut buffer)
                            }
                            .map_err(storage)?
                        } else {
                            let mut buffer = images.acquire_buffer();
                            if deferred {
                                images.prepare_deferred_transient_image_root(
                                    base,
                                    &update,
                                    limits,
                                    &mut buffer,
                                )
                            } else {
                                images.prepare_transient_image_root(
                                    base,
                                    &update,
                                    limits,
                                    &mut buffer,
                                )
                            }
                            .map_err(storage)?
                            .image
                        };
                        CellImagePin::Extents(Arc::new(prepared))
                    }
                    _ => return Err(ExecutionError::Invalid("apply image representation")),
                };
                Ok(pin)
            })?;
        let effects =
            observations.measure(crate::raft::performance::Operation::SqlImageInspect, || {
                let database = self
                    .open_image(&pin)?
                    .ok_or(ExecutionError::Invalid("apply image query"))?;
                crate::storage::raft_facets::verify(database.connection()).map_err(storage)?;
                summary::read(database.connection(), max_effect_rows)
            })?;
        Ok(EnrollmentImage {
            pin,
            geometry,
            effects,
        })
    }
}

#[cfg(test)]
#[path = "images_tests.rs"]
mod tests;

// Names are physical lookup hints. The selected manifest and exact image state
// still have to verify; a filename never supplies publication authority.
pub(crate) fn image_id(
    cell: &CellHistory,
    sequence: u64,
    image: ImageState,
) -> Result<ImageId, ExecutionError> {
    let mut id = Sha256::new();
    id.update(b"cellule-cell-apply-image-1\0");
    id.update(cell_image_history_digest(cell));
    for value in [sequence, image.epoch, image.txid.0, image.checksum] {
        id.update(value.to_be_bytes());
    }
    id.update(image.digest);
    let bytes: [u8; 32] = id.finalize().into();
    ImageId::new(bytes[..16].try_into().map_err(storage)?).map_err(storage)
}
