// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Committed cell images that a replica selects before it writes them.
//!
//! The replicated log already holds these changes, synced on a quorum, and a
//! restart replays them. A cell that commits repeatedly therefore writes only
//! the image a stored root needs, instead of one image for each commit. The
//! exact result commitment is known from the entry and is verified before any
//! reader or stored root can use the image.

use super::{
    apply::{images::ImageApply, ApplyObservations, CellGroupApplyImages},
    CellImageGeometry, CellImagePin, CellManifestLeaf, EffectSummary,
};
use crate::application::consensus::group_protocol::{GroupLtx, GroupMutation};
use crate::raft::{
    execution::{storage, ExecutionError},
    hosting::{ImageCommitment, LtxImage},
};
use bytes::Bytes;
use cellule_logic::cell_group::{CellHistory, CellImage};
use cellule_ltx::{apply::ApplyLimits, ltx::Header};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// The image store and bounds shared by one group replica's pending images.
pub(super) struct ImageSealer {
    images: CellGroupApplyImages,
    limits: ApplyLimits,
    schema: [u8; 32],
    max_effect_rows: u32,
}

/// One committed change file, sharing its log entry's allocation.
#[derive(Clone)]
struct PendingFile {
    min_txid: u64,
    max_txid: u64,
    page_count: u64,
    decoded_bytes: u64,
    bytes: Bytes,
}

enum State {
    /// The image this one changes, itself possibly pending, and the changes.
    Pending {
        base: CellImagePin,
        files: Vec<PendingFile>,
    },
    Sealed(CellImagePin),
}

pub struct PendingImage {
    sealer: Arc<ImageSealer>,
    cell: CellHistory,
    sequence: u64,
    image: LtxImage,
    geometry: CellImageGeometry,
    effects: EffectSummary,
    state: Mutex<State>,
}

/// Work one image update may contain, checked before any file is decoded.
#[derive(Clone, Copy, Default)]
struct Work {
    files: usize,
    encoded: usize,
    decoded: u64,
    pages: u64,
}

impl Work {
    fn with(mut self, files: &[PendingFile]) -> Option<Self> {
        self.files = self.files.checked_add(files.len())?;
        for file in files {
            self.encoded = self.encoded.checked_add(file.bytes.len())?;
            self.decoded = self.decoded.checked_add(file.decoded_bytes)?;
            self.pages = self.pages.checked_add(file.page_count)?;
        }
        Some(self)
    }

    fn fits(&self, limits: &ApplyLimits) -> bool {
        self.files <= limits.max_files
            && self.encoded <= limits.max_total_encoded_bytes
            && self.decoded <= limits.max_total_decoded_bytes
            && self.pages <= limits.max_total_pages as u64
    }
}

impl ImageSealer {
    /// Only extent images defer their writes. A materialized image is one whole
    /// file whose replicas already share the leader's preparation.
    pub(super) fn new(
        images: &CellGroupApplyImages,
        schema: [u8; 32],
        max_effect_rows: u32,
    ) -> Option<Arc<Self>> {
        let CellGroupApplyImages::Extents { limits, .. } = images else {
            return None;
        };
        Some(Arc::new(Self {
            limits: *limits,
            images: images.clone(),
            schema,
            max_effect_rows,
        }))
    }

    /// Select the image a committed mutation produces without writing it. `None`
    /// leaves a change that cannot be merged with others to complete apply. The
    /// caller has matched the mutation to `base`.
    pub(super) fn select(
        self: &Arc<Self>,
        base: (&CellManifestLeaf, &CellImagePin),
        mutation: &GroupMutation<'_>,
        data: &Bytes,
    ) -> Result<Option<Arc<PendingImage>>, ExecutionError> {
        let (leaf, pin) = base;
        if !matches!(pin, CellImagePin::Extents(_) | CellImagePin::Pending(_))
            || !matches!(mutation.result.commitment, ImageCommitment::Extents(_))
            || mutation.result.checksum != 0
        {
            return Ok(None);
        }
        let mut geometry = leaf.geometry;
        let mut files = Vec::with_capacity(mutation.files.len());
        for file in &mutation.files {
            let header = Header::parse(file.bytes).map_err(storage)?;
            header.validate().map_err(storage)?;
            if !header.no_checksum()
                || header.is_snapshot()
                || header.page_size != geometry.page_size
                || header.min_txid.0 != file.min_txid
                || header.max_txid.0 != file.max_txid
                || file.bytes.len() > self.limits.decode.max_encoded_bytes
                || file.decoded_bytes > self.limits.decode.max_decoded_bytes
                || file.page_count > self.limits.decode.max_pages as u64
            {
                return Ok(None);
            }
            geometry.length = u64::from(header.page_size) * u64::from(header.commit);
            if geometry.length == 0 || geometry.length > self.limits.decode.max_image_bytes {
                return Ok(None);
            }
            files.push(PendingFile {
                min_txid: file.min_txid,
                max_txid: file.max_txid,
                page_count: file.page_count,
                decoded_bytes: file.decoded_bytes,
                bytes: data.slice_ref(file.bytes),
            });
        }
        if files.is_empty()
            || !Work::default()
                .with(&files)
                .is_some_and(|work| work.fits(&self.limits))
        {
            return Ok(None);
        }
        Ok(Some(Arc::new(PendingImage {
            sealer: self.clone(),
            cell: mutation.cell.clone(),
            sequence: mutation.sequence.get(),
            image: mutation.result,
            geometry,
            effects: mutation.effects,
            state: Mutex::new(State::Pending {
                base: pin.settled(),
                files,
            }),
        })))
    }

    fn apply(
        &self,
        image: &PendingImage,
        base: &CellImagePin,
        files: &[PendingFile],
    ) -> Result<CellImagePin, ExecutionError> {
        let files = files
            .iter()
            .map(|file| GroupLtx {
                min_txid: file.min_txid,
                max_txid: file.max_txid,
                page_count: file.page_count,
                decoded_bytes: file.decoded_bytes,
                bytes: &file.bytes,
            })
            .collect::<Vec<_>>();
        let prepared = self.images.prepare_with_image(
            ImageApply {
                cell: &image.cell,
                sequence: image.sequence,
                schema: self.schema,
                base: Some(base),
                image: image.image,
                files: &files,
                max_effect_rows: self.max_effect_rows,
                observations: ApplyObservations::default(),
                deferred: true,
            },
            false,
            None,
        )?;
        if prepared.geometry != image.geometry || prepared.effects != image.effects {
            return Err(ExecutionError::Invalid("pending image result"));
        }
        Ok(prepared.pin)
    }
}

impl PendingImage {
    fn state(&self) -> MutexGuard<'_, State> {
        // Every transition replaces the whole state after its work succeeded.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn matches(&self, leaf: &CellManifestLeaf, schema: [u8; 32]) -> bool {
        self.sealer.schema == schema
            && self.cell == leaf.version.history
            && self.sequence == leaf.version.sequence.get()
            && CellImage::from(self.image) == leaf.version.image
            && self.geometry == leaf.geometry
            && self.effects == leaf.effects
    }

    pub(crate) fn image(&self) -> LtxImage {
        self.image
    }

    pub(crate) fn geometry(&self) -> CellImageGeometry {
        self.geometry
    }

    pub(super) fn sealed(&self) -> Option<CellImagePin> {
        match &*self.state() {
            State::Sealed(pin) => Some(pin.clone()),
            State::Pending { .. } => None,
        }
    }

    /// The closest image in this chain that is already written.
    pub(super) fn written(self: &Arc<Self>) -> CellImagePin {
        let mut cursor = self.clone();
        loop {
            let base = match &*cursor.state() {
                State::Sealed(pin) => return pin.clone(),
                State::Pending { base, .. } => base.clone(),
            };
            match base {
                CellImagePin::Pending(previous) => cursor = previous,
                pin => return pin,
            }
        }
    }

    /// Write and verify this image on the caller's blocking owner. Its syncs
    /// join the store's owed set: a stored root still needs a later barrier.
    /// Concurrent callers may repeat content-addressed work, never change it.
    pub(crate) fn seal(self: &Arc<Self>) -> Result<CellImagePin, ExecutionError> {
        // Newest first, back to the closest image that is already written.
        let mut chain = Vec::new();
        let mut cursor = self.clone();
        let mut sealed = loop {
            let base = match &*cursor.state() {
                State::Sealed(pin) => break pin.clone(),
                State::Pending { base, files } => {
                    chain.push((cursor.clone(), files.clone()));
                    base.clone()
                }
            };
            match base {
                CellImagePin::Pending(previous) => cursor = previous,
                pin => break pin,
            }
        };
        while let Some((mut image, mut files)) = chain.pop() {
            // One entry's files stay together: only its last result is known.
            let mut work = Work::default().with(&files);
            while let Some((_, next)) = chain.last() {
                let combined = work.and_then(|work| work.with(next));
                if !combined.is_some_and(|work| work.fits(&self.sealer.limits)) {
                    break;
                }
                work = combined;
                if let Some((later, next)) = chain.pop() {
                    files.extend(next);
                    image = later;
                }
            }
            sealed = self.sealer.apply(&image, &sealed, &files)?;
            let written = std::mem::replace(&mut *image.state(), State::Sealed(sealed.clone()));
            drop(written);
        }
        Ok(sealed)
    }

    fn take_base(&mut self) -> Option<CellImagePin> {
        match self.state.get_mut().unwrap_or_else(PoisonError::into_inner) {
            State::Pending { base, .. } => Some(std::mem::replace(base, CellImagePin::Empty)),
            State::Sealed(_) => None,
        }
    }
}

impl Drop for PendingImage {
    fn drop(&mut self) {
        // A cell may commit many times before its next stored root. Release the
        // chain in a loop, because a nested drop would follow it down the stack.
        let mut next = self.take_base();
        while let Some(CellImagePin::Pending(image)) = next {
            next = Arc::into_inner(image).and_then(|mut image| image.take_base());
        }
    }
}
