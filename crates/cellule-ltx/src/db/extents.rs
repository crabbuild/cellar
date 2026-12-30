// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Incremental physical observations, independent of proposed LTX data.

use super::{
    overlay::{CommittedOverlay, CommittedWal},
    Db, Error, Result,
};
use crate::{
    extent::{
        tree::{
            chunk_digest, ChunkDigest, ExtentId, ExtentManifest, Geometry, ImageBinding, ImageRoot,
            CHUNK_BYTES, EXTENT_BYTES,
        },
        working::{MainCut, MainWorkspace},
    },
    ltx::BoundedLtx,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

/// Extents whose chunk digests one observation keeps, at most 32 KiB each. The
/// next change to any other observed extent rereads that extent.
const MAX_RETAINED_EXTENTS: usize = 64;

/// Largest single read while hashing.
const READ_BYTES: u64 = 65536;

/// Work performed by this physical observation, not a recovery-time guarantee.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObservationWork {
    pub reused_base: bool,
    pub image_bytes_read: u64,
    pub extents_hashed: u32,
}

/// An immutable observation bound to one live private Db owner. A reopened or
/// rebuilt workspace cannot reuse it. It grants no sealing or Raft authority.
pub struct ExtentObservation {
    manifest: ExtentManifest,
    owner: Arc<()>,
    wal: CommittedWal,
    main: Option<(Arc<MainWorkspace>, u64)>,
    /// Chunk digests of each extent observed to change since this owner opened,
    /// or none for one that must be reread before it changes again.
    chunks: BTreeMap<u32, Option<Arc<[ChunkDigest]>>>,
    /// Bytes of the opened image that no later commit has cut off.
    floor: u64,
    advance: Option<Advance>,
    work: ObservationWork,
}

/// The exact image an observation changed, and every chunk that may differ.
struct Advance {
    base: ImageRoot,
    txid: u64,
    pages: u32,
    chunks: BTreeMap<u64, ChunkDigest>,
}

impl ExtentObservation {
    pub fn manifest(&self) -> &ExtentManifest {
        &self.manifest
    }

    pub fn work(&self) -> ObservationWork {
        self.work
    }

    /// Whether these complete files, applied in order to the image with root
    /// `base`, give exactly the observed image. `false` proves nothing either
    /// way: the caller then replays the files to find out.
    ///
    /// The observed root commits to the base's own digests except for chunks
    /// that this observation read back from SQLite. The files give the same
    /// image when they supply every such chunk and nothing that differs.
    pub fn proves(&self, base: ImageRoot, files: Vec<BoundedLtx>) -> bool {
        let Some(advance) = self.advance.as_ref().filter(|advance| advance.base == base) else {
            return false;
        };
        let geometry = self.manifest.geometry();
        let binding = self.manifest.binding();
        let page_size = geometry.page_size() as usize;
        if page_size < CHUNK_BYTES {
            return false;
        }
        // The same rules, and the same merged change, as applying these files.
        let Some(change) = BoundedLtx::merge(files, advance.pages) else {
            return false;
        };
        let header = change.header();
        if header.page_size != geometry.page_size()
            || u64::from(header.commit) * u64::from(header.page_size) != geometry.length()
            || Some(header.min_txid.0) != advance.txid.checked_add(1)
            || header.max_txid.0 != binding.txid
            || change.trailer().post_apply_checksum != binding.checksum
        {
            return false;
        }
        let mut unexplained = advance.chunks.len();
        for (page, bytes) in change.pages() {
            let Some(first) = u64::from(*page)
                .checked_sub(1)
                .map(|page| page * (page_size / CHUNK_BYTES) as u64)
            else {
                return false;
            };
            if bytes.len() != page_size {
                return false;
            }
            for (chunk, bytes) in (first..).zip(bytes.chunks(CHUNK_BYTES)) {
                let changed = advance.chunks.get(&chunk);
                let Some(observed) = changed.or_else(|| self.chunk(chunk)) else {
                    return false;
                };
                if chunk_digest(bytes) != *observed {
                    return false;
                }
                unexplained -= usize::from(changed.is_some());
            }
        }
        unexplained == 0
    }

    fn chunk(&self, chunk: u64) -> Option<&ChunkDigest> {
        let extent = u32::try_from(chunk / CHUNKS_PER_EXTENT).ok()?;
        let digests = self.chunks.get(&extent)?.as_ref()?;
        digests.get((chunk % CHUNKS_PER_EXTENT) as usize)
    }
}

const CHUNKS_PER_EXTENT: u64 = EXTENT_BYTES / CHUNK_BYTES as u64;

/// Independently read committed main/WAL bytes into typed extent identities.
/// The caller must exclude all writers and checkpoints throughout this call.
/// No proposed LTX bytes, caller-supplied dirty pages or flat image digests are
/// used. Existing observations remain immutable if inspection fails.
///
/// Reuse requires the same live Db, history/schema/epoch, page size and an
/// unbroken chain of committed WAL frames. Only pages in frames that the
/// previous observation had not verified are then read and hashed; every other
/// digest comes from bytes this owner verified before. A tracked extent working
/// VFS can additionally retain the exact base manifest and actual main-file writes
/// across checkpoints. On WAL reset, both prior and current WAL extents are
/// reread, so missing old frames cannot silently reuse an old logical image.
/// Other VFS providers fall back to full inspection. Every WAL frame is checksum verified within
/// the independent WAL budget; image reads/hash buffers remain at most 64 KiB.
/// The owner must still independently seal destination extents and authenticate
/// the new manifest through its exact generation/consensus publication gates.
pub fn observe_extents(
    db: &Db,
    previous: Option<&ExtentObservation>,
    binding: ImageBinding,
    length: u64,
    max_wal_bytes: u64,
) -> Result<ExtentObservation> {
    let geometry = Geometry::new(db.page_size(), length).map_err(root_error)?;
    binding.validate(geometry).map_err(root_error)?;
    let owner = db.extent_observer.get_or_init(|| Arc::new(()));
    if let Some(previous) = previous {
        let before = previous.manifest.binding();
        if !Arc::ptr_eq(&previous.owner, owner)
            || before.history != binding.history
            || before.schema != binding.schema
            || before.epoch != binding.epoch
            || before.txid > binding.txid
            || previous.manifest.geometry().page_size() != geometry.page_size()
        {
            return Err(Error::Other(
                "extent observation owner or history differs".into(),
            ));
        }
    }
    let main = crate::paged_vfs::extent_workspace(&db.conn)?;
    let main_cut = main
        .as_ref()
        .map(|main| {
            let since = match previous.and_then(|before| before.main.as_ref()) {
                Some((owner, sequence)) if Arc::ptr_eq(owner, main) => *sequence,
                Some(_) => return Err(Error::Other("extent main owner differs".into())),
                None => 0,
            };
            main.cut(since)
                .map_err(|_| Error::Other("extent main observation failed".into()))
        })
        .transpose()?;
    if main.is_none() && previous.is_some_and(|before| before.main.is_some()) {
        return Err(Error::Other("extent main owner disappeared".into()));
    }
    if let Some(cut) = &main_cut {
        let before = cut.baseline.binding();
        if before.history != binding.history
            || before.schema != binding.schema
            || before.epoch != binding.epoch
            || before.txid > binding.txid
            || (cut.baseline.geometry().length() != 0
                && cut.baseline.geometry().page_size() != geometry.page_size())
        {
            return Err(Error::Other("extent main baseline history differs".into()));
        }
    }
    let mut overlay = CommittedOverlay::open(
        db,
        length,
        db.page_size(),
        max_wal_bytes,
        previous.map(|previous| &previous.wal),
    )?;
    let continuous = previous.filter(|_| overlay.since().is_some());
    let baseline = if main_cut.is_some() {
        previous
            .map(|before| &before.manifest)
            .or_else(|| main_cut.as_ref().map(|cut| &cut.baseline))
    } else {
        continuous.map(|before| &before.manifest)
    };
    let page_bytes = u64::from(geometry.page_size());
    let dirty = overlay
        .committed()
        .pages(overlay.since().unwrap_or(0))
        .map(|page| (u64::from(page) - 1) * page_bytes)
        .collect::<BTreeSet<_>>();
    let extent = |offset: u64| (offset / EXTENT_BYTES) as u32;
    let mut changed = BTreeSet::new();
    if let Some(baseline) = baseline {
        changed.extend(dirty.iter().map(|offset| extent(*offset)));
        if let Some(cut) = &main_cut {
            changed.extend(&cut.changed);
        }
        if let Some(before) = previous.filter(|_| continuous.is_none()) {
            changed.extend(
                before
                    .wal
                    .pages(0)
                    .map(|page| extent((u64::from(page) - 1) * page_bytes)),
            );
        }
        changed.retain(|index| geometry.extent_length(*index).is_some());
        let before = baseline.geometry();
        changed.extend(before.extent_count()..geometry.extent_count());
        if let Some(boundary) = before
            .extent_count()
            .min(geometry.extent_count())
            .checked_sub(1)
        {
            if before.extent_length(boundary) != geometry.extent_length(boundary) {
                changed.insert(boundary);
            }
        }
    } else {
        changed.extend(0..geometry.extent_count());
    }
    let floor = previous
        .map_or(u64::MAX, |before| before.floor)
        .min(overlay.floor())
        .min(length);
    let retained = Retained {
        previous,
        // Without an unbroken log, an old frame may have changed any extent.
        reusable: previous.is_none() || continuous.is_some(),
        main: main.as_deref().zip(main_cut.as_ref()),
        cut_at: overlay.floor(),
        floor,
    };
    let mut chunks = previous.map_or_else(BTreeMap::new, |before| before.chunks.clone());
    chunks.split_off(&geometry.extent_count());
    let mut advance = baseline.map(|baseline| Advance {
        base: baseline.root(),
        txid: baseline.binding().txid,
        pages: match baseline.geometry().page_size() {
            0 => 0,
            page_size => (baseline.geometry().length() / u64::from(page_size)) as u32,
        },
        chunks: BTreeMap::new(),
    });
    let mut updates = Vec::with_capacity(changed.len());
    let mut image_bytes_read = 0;
    for index in changed.iter().copied() {
        let length = geometry
            .extent_length(index)
            .ok_or_else(|| Error::Other("extent observation coverage".into()))?;
        let known = retained.digests(index);
        if known.is_none() {
            advance = None;
        }
        let known = known.unwrap_or_default();
        let start = u64::from(index) * EXTENT_BYTES;
        // Read whole pages and whole chunks, whichever is larger.
        let unit = page_bytes.max(CHUNK_BYTES as u64);
        let reusable = |offset: u64| {
            let end = (offset + unit).min(u64::from(length));
            known.covers(offset, end) && dirty.range(start + offset..start + end).next().is_none()
        };
        let mut digests = Vec::with_capacity((length as usize).div_ceil(CHUNK_BYTES));
        let mut offset = 0;
        while offset < u64::from(length) {
            let first = offset;
            let reuse = reusable(first);
            while offset < u64::from(length)
                && offset - first + unit <= READ_BYTES
                && reusable(offset) == reuse
            {
                offset = (offset + unit).min(u64::from(length));
            }
            if reuse {
                digests.extend_from_slice(known.range(first, offset));
                continue;
            }
            let bytes = overlay.read(db, start + first, (offset - first) as usize)?;
            image_bytes_read += offset - first;
            for bytes in bytes.chunks(CHUNK_BYTES) {
                let digest = chunk_digest(bytes);
                if let Some(advance) = &mut advance {
                    let chunk = u64::from(index) * CHUNKS_PER_EXTENT + digests.len() as u64;
                    advance.chunks.insert(chunk, digest);
                }
                digests.push(digest);
            }
        }
        updates.push((
            index,
            ExtentId::from_chunks(length, &digests).map_err(root_error)?,
        ));
        chunks.insert(index, Some(digests.into()));
    }
    let mut excess = chunks
        .values()
        .filter(|digests| digests.is_some())
        .count()
        .saturating_sub(MAX_RETAINED_EXTENTS);
    // Forget extents this observation left alone before any it changed.
    for recent in [false, true] {
        for (index, digests) in &mut chunks {
            if excess == 0 {
                break;
            }
            if changed.contains(index) == recent && digests.take().is_some() {
                excess -= 1;
            }
        }
    }
    overlay.unchanged(db)?;
    if let (Some(main), Some(cut)) = (&main, &main_cut) {
        main.unchanged(cut.sequence)
            .map_err(|_| Error::Other("main file changed during extent observation".into()))?;
    }
    let reused_base = baseline.is_some();
    let manifest = if let Some(baseline) = baseline {
        baseline.with_updates(binding, geometry, &updates)
    } else {
        ExtentManifest::new(
            binding,
            geometry,
            &updates.iter().map(|(_, id)| *id).collect::<Vec<_>>(),
        )
    }
    .map_err(root_error)?;
    Ok(ExtentObservation {
        manifest,
        owner: owner.clone(),
        wal: overlay.into_committed(),
        main: main.zip(main_cut.map(|cut| cut.sequence)),
        chunks,
        floor,
        advance,
        work: ObservationWork {
            reused_base,
            image_bytes_read,
            extents_hashed: updates.len() as u32,
        },
    })
}

/// Digests this owner may use again without rereading the bytes under them.
struct Retained<'a> {
    previous: Option<&'a ExtentObservation>,
    reusable: bool,
    main: Option<(&'a MainWorkspace, &'a MainCut)>,
    /// Database bytes that no commit since `previous` has cut off.
    cut_at: u64,
    /// The same, since the owner opened.
    floor: u64,
}

#[derive(Default)]
struct Digests {
    chunks: Option<Arc<[ChunkDigest]>>,
    /// Extent bytes under `chunks`, and how many of them still apply.
    length: u64,
    valid: u64,
}

impl Digests {
    fn covers(&self, offset: u64, end: u64) -> bool {
        // A shorter final chunk has a digest of its own.
        let whole = (offset..end)
            .step_by(CHUNK_BYTES)
            .last()
            .is_some_and(|last| (last + CHUNK_BYTES as u64).min(self.length) == end);
        self.chunks.is_some() && whole && end <= self.valid
    }

    fn range(&self, offset: u64, end: u64) -> &[ChunkDigest] {
        let range = (offset as usize / CHUNK_BYTES)..(end as usize).div_ceil(CHUNK_BYTES);
        self.chunks
            .as_ref()
            .and_then(|chunks| chunks.get(range))
            .unwrap_or_default()
    }
}

impl Retained<'_> {
    /// `None` when nothing is known of this extent's earlier content.
    fn digests(&self, index: u32) -> Option<Digests> {
        if !self.reusable
            || self
                .main
                .is_some_and(|(_, cut)| cut.changed.contains(&index))
        {
            // The main file was written without a frame this overlay can see.
            return None;
        }
        let start = u64::from(index) * EXTENT_BYTES;
        if let Some(previous) = self.previous {
            if let Some(chunks) = previous.chunks.get(&index) {
                let length = previous.manifest.geometry().extent_length(index)?;
                return Some(Digests {
                    chunks: Some(chunks.clone()?),
                    length: u64::from(length),
                    valid: u64::from(length).min(self.cut_at.saturating_sub(start)),
                });
            }
            if previous.manifest.geometry().extent_length(index).is_none() {
                // The image did not reach this extent, so all of it is new.
                return Some(Digests::default());
            }
        }
        let (main, cut) = self.main?;
        let Some(length) = cut.baseline.geometry().extent_length(index) else {
            return self.previous.is_none().then(Digests::default);
        };
        Some(Digests {
            chunks: Some(main.base_chunks(index)?),
            length: u64::from(length),
            valid: u64::from(length).min(self.floor.saturating_sub(start)),
        })
    }
}

fn root_error(error: crate::extent::tree::RootError) -> Error {
    Error::Other(Box::new(error))
}
