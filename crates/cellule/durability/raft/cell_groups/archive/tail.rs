// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::super::PreparedGroupManifest;
use super::{objects::Object, *};
use crate::raft::{cache::GroupLog, member_state::GroupMembership};
use futures_util::{stream::FuturesOrdered, StreamExt};
use raft::prelude::ConfState;
use std::sync::atomic::{AtomicBool, Ordering};

const TAIL_DOMAIN: &str = "cellule-cell-group-archive-tail-1";
const TAIL_READ_WINDOW: usize = 2;
/// Entries of one cut share objects up to this size; a larger one is alone.
const SEGMENT_BYTES: usize = 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
/// An untrusted immutable-tail locator; recovery must verify its entire closure.
pub struct CellGroupArchiveTailReference {
    registry: [u8; 32],
    generation: u64,
    digest: [u8; 32],
    length: u64,
}

impl CellGroupArchiveTailReference {
    pub fn registry(&self) -> [u8; 32] {
        self.registry
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub(super) fn object(&self) -> Object {
        Object {
            registry: self.registry,
            generation: self.generation,
            digest: self.digest,
            length: self.length,
        }
    }

    pub fn digest(&self) -> [u8; 32] {
        self.digest
    }

    pub fn length(&self) -> u64 {
        self.length
    }
}

/// An upload's exact committed-source witness, captured before asynchronous I/O.
/// This value cannot be deserialized. Persist its untrusted reference separately;
/// publication needs this witness or reconciliation of an existing publication.
#[derive(Clone)]
pub struct CellGroupArchiveUploadedTail {
    reference: CellGroupArchiveTailReference,
    pub(super) source: Arc<super::publication::SourceCut>,
}

impl CellGroupArchiveUploadedTail {
    pub fn reference(&self) -> &CellGroupArchiveTailReference {
        &self.reference
    }

    pub fn into_reference(self) -> CellGroupArchiveTailReference {
        self.reference
    }
}

impl std::ops::Deref for CellGroupArchiveUploadedTail {
    type Target = CellGroupArchiveTailReference;

    fn deref(&self) -> &Self::Target {
        &self.reference
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Cut {
    pub marker: GroupManifest,
    pub conf: Vec<u8>,
    pub membership: GroupMembership,
}

impl Cut {
    pub(super) fn configuration(&self) -> Result<ConfState> {
        crate::raft::manifest::decode_conf(&self.conf)
            .map_err(|_| CellGroupArchiveError::Invalid("tail configuration"))
    }

    fn validate(&self, history: GroupHistory, limits: CellGroupArchiveTailLimits) -> Result<()> {
        self.marker
            .check()
            .map_err(CellGroupCheckpointError::from)?;
        if self.marker.route().history != history
            || self.marker.root().cells() > limits.max_cells
            || self.conf.len() > 64 * 1024
            || self.membership.revision().get() != self.marker.membership_revision()
        {
            return Err(CellGroupArchiveError::Invalid("tail cut binding/bounds"));
        }
        self.membership
            .validate(&self.configuration()?, self.marker.position().index.get())
            .map_err(CellGroupCheckpointError::from)?;
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Tail {
    domain: String,
    pub checkpoint: CellGroupArchiveReference,
    pub base: GroupManifest,
    pub cut: Cut,
    bytes: u64,
    pub entries: Vec<EntryObject>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct EntryObject {
    index: u64,
    term: u64,
    /// The encoded length. Consecutive entries that name one object follow
    /// each other in it, and together they are all of it.
    bytes: u64,
    pub object: Object,
}

/// Consecutive entries with their encodings joined into one object body.
struct Segment {
    entries: Vec<(u64, u64, u64)>,
    bytes: Vec<u8>,
}

impl Segment {
    fn pack(entries: Vec<(u64, u64, Vec<u8>)>) -> Vec<Self> {
        let mut segments: Vec<Self> = Vec::new();
        for (index, term, bytes) in entries {
            let descriptor = (index, term, bytes.len() as u64);
            match segments
                .last_mut()
                .filter(|segment| segment.bytes.len() + bytes.len() <= SEGMENT_BYTES)
            {
                Some(segment) => {
                    segment.entries.push(descriptor);
                    segment.bytes.extend_from_slice(&bytes);
                }
                None => segments.push(Self {
                    entries: vec![descriptor],
                    bytes,
                }),
            }
        }
        segments
    }

    fn describe(
        entries: Vec<(u64, u64, u64)>,
        object: &Object,
    ) -> impl Iterator<Item = EntryObject> + '_ {
        entries.into_iter().map(|(index, term, bytes)| EntryObject {
            index,
            term,
            bytes,
            object: object.clone(),
        })
    }

    /// The runs of entries that share one object, in log order.
    fn runs(entries: &[EntryObject]) -> impl Iterator<Item = &[EntryObject]> {
        entries.chunk_by(|a, b| a.object == b.object)
    }

    /// Split the verified body of each run at its entry lengths.
    fn split(
        entries: &[EntryObject],
        bodies: Vec<bytes::Bytes>,
        limit: usize,
    ) -> Result<Vec<raft::prelude::Entry>> {
        let mut decoded = Vec::with_capacity(entries.len());
        for (mut body, run) in bodies.into_iter().zip(Self::runs(entries)) {
            for expected in run {
                let length = usize::try_from(expected.bytes)
                    .ok()
                    .filter(|length| *length <= body.len())
                    .ok_or(CellGroupArchiveError::Invalid("tail segment length"))?;
                let entry = tail_codec::decode(&body.split_to(length), limit)?;
                if entry.index != expected.index || entry.term != expected.term {
                    return Err(CellGroupArchiveError::Invalid("tail entry descriptor"));
                }
                decoded.push(entry);
            }
        }
        Ok(decoded)
    }
}

impl Tail {
    fn validate(
        &self,
        archive: &CellGroupArchive,
        limits: CellGroupArchiveTailLimits,
    ) -> Result<()> {
        self.base.check().map_err(CellGroupCheckpointError::from)?;
        self.cut.validate(archive.history, limits)?;
        if self.domain != TAIL_DOMAIN
            || self.base.route() != self.cut.marker.route()
            || self.checkpoint.length == 0
            || self.checkpoint.length > archive.limits.max_index_bytes as u64
            || self.entries.len() > limits.max_entries
            || self.bytes > limits.max_tail_bytes as u64
            || self
                .cut
                .marker
                .position()
                .index
                .get()
                .checked_sub(self.base.position().index.get())
                != Some(self.entries.len() as u64)
        {
            return Err(CellGroupArchiveError::Invalid("tail domain/cuts/limits"));
        }
        let mut index = self.base.position().index.get();
        let mut term = self.base.position().term.get();
        let mut bytes = 0u64;
        for segment in Segment::runs(&self.entries) {
            let start = bytes;
            for entry in segment {
                index = index.checked_add(1).ok_or(CellGroupArchiveError::Limit)?;
                if entry.index != index || entry.term < term || entry.bytes == 0 {
                    return Err(CellGroupArchiveError::Invalid("tail continuity"));
                }
                term = entry.term;
                bytes = bytes
                    .checked_add(entry.bytes)
                    .ok_or(CellGroupArchiveError::Limit)?;
            }
            let object = &segment[0].object;
            if object.length != bytes - start || object.length > limits.max_tail_bytes as u64 {
                return Err(CellGroupArchiveError::Invalid("tail segment length"));
            }
        }
        if bytes != self.bytes || term != self.cut.marker.position().term.get() {
            return Err(CellGroupArchiveError::Invalid("tail total/final term"));
        }
        Ok(())
    }
}

struct Capture {
    pub cut: Cut,
    entries: Vec<(u64, u64, Vec<u8>)>,
    authority: Arc<super::publication::SourceCut>,
}

/// A local checkpoint seals the complete source cut, including membership.
/// Copy its suffix before object I/O; later apply cannot relabel this cut.
/// An actually compacted prefix cannot supply a successor; the caller may also
/// select a fresh checkpoint to bound replay work.
fn capture_successor(
    source: (
        GroupLog<GroupHistory>,
        PreparedGroupManifest,
        ConfState,
        GroupMembership,
    ),
    base: &GroupManifest,
    limits: CellGroupArchiveTailLimits,
    source_budget: Arc<Budget>,
) -> Result<Option<Capture>> {
    let (group, root, configuration, membership) = source;
    if !Arc::ptr_eq(&group.owner, &root.engine_owner)
        || base.route() != root.marker().route()
        || base.position().index >= root.marker().position().index
    {
        return Err(CellGroupArchiveError::Invalid(
            "successor source owner/cuts",
        ));
    }
    let cache = group.read().map_err(CellGroupCheckpointError::from)?;
    let target = root.marker().position();
    if base.position().index.get().saturating_add(1) < cache.first_index() {
        return Ok(None);
    }
    if cache
        .group_manifest
        .as_ref()
        .is_none_or(|current| current.route() != root.marker().route())
        || cache.applied.position.index < target.index
        || cache.applied.image.is_some()
        || cache.hard_state.commit < target.index.get()
        || cache.term(target.index.get()) != Some(target.term.get())
        || cache.term(base.position().index.get()) != Some(base.position().term.get())
    {
        return Err(CellGroupArchiveError::Invalid("successor committed source"));
    }
    let count = target.index.get() - base.position().index.get();
    if count > limits.max_entries as u64 || count > u64::from(root.marker().root().cells().max(1)) {
        return Err(CellGroupArchiveError::Limit);
    }
    let mut entries = Vec::with_capacity(count as usize);
    let mut bytes = 0usize;
    for index in base.position().index.get() + 1..=target.index.get() {
        let entry = cache
            .entries
            .get(&index)
            .ok_or(CellGroupArchiveError::Invalid("successor source log hole"))?;
        bytes = bytes
            .checked_add(tail_codec::length(entry)?)
            .filter(|n| *n <= limits.max_tail_bytes)
            .ok_or(CellGroupArchiveError::Limit)?;
        entries.push(entry.clone());
    }
    drop(cache);
    let cut = Cut {
        marker: root.marker().clone(),
        conf: crate::raft::manifest::encode_conf(&configuration)
            .map_err(|_| CellGroupArchiveError::Invalid("successor configuration"))?,
        membership: membership.clone(),
    };
    cut.validate(group.identity().scope, limits)?;
    let entries = entries
        .iter()
        .map(|entry| {
            Ok((
                entry.index,
                entry.term,
                tail_codec::encode(entry, limits.max_tail_bytes)?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Some(Capture {
        cut,
        entries,
        authority: Arc::new(super::publication::SourceCut::from_capture(
            group,
            root,
            configuration,
            membership,
            source_budget,
        )?),
    }))
}

fn capture(
    group: GroupLog<GroupHistory>,
    base: &GroupManifest,
    current: PreparedGroupManifest,
    limits: CellGroupArchiveTailLimits,
    source_budget: Arc<Budget>,
) -> Result<Capture> {
    if !Arc::ptr_eq(&group.owner, &current.engine_owner)
        || base.route() != current.marker().route()
        || current.marker().root().cells() > limits.max_cells
    {
        return Err(CellGroupArchiveError::Invalid("tail source owner/route"));
    }
    let cache = group.read().map_err(CellGroupCheckpointError::from)?;
    let target = current.marker().position();
    let count = target
        .index
        .get()
        .checked_sub(base.position().index.get())
        .filter(|n| *n <= limits.max_entries as u64)
        .ok_or(CellGroupArchiveError::Limit)?;
    if cache.group_manifest.as_ref() != Some(current.marker())
        || cache.applied.position != target
        || cache.applied.image.is_some()
        || cache.hard_state.commit < target.index.get()
        || cache.term(target.index.get()) != Some(target.term.get())
        || cache.term(base.position().index.get()) != Some(base.position().term.get())
    {
        return Err(CellGroupArchiveError::Invalid("tail source committed cut"));
    }
    let mut entries = Vec::with_capacity(count as usize);
    let mut bytes = 0usize;
    let mut index = base.position().index.get();
    for _ in 0..count {
        index += 1;
        let entry = cache
            .entries
            .get(&index)
            .ok_or(CellGroupArchiveError::Invalid(
                "tail source log hole/compaction",
            ))?;
        bytes = bytes
            .checked_add(tail_codec::length(entry)?)
            .filter(|n| *n <= limits.max_tail_bytes)
            .ok_or(CellGroupArchiveError::Limit)?;
        entries.push(entry.clone());
    }
    let cut = Cut {
        marker: current.marker().clone(),
        conf: crate::raft::manifest::encode_conf(&cache.conf_state)
            .map_err(|_| CellGroupArchiveError::Invalid("tail configuration encoding"))?,
        membership: cache.membership.clone(),
    };
    let configuration = cache.conf_state.clone();
    let membership = cache.membership.clone();
    drop(cache); // No engine/cache lock across encoding or physical/S3 work.
    cut.validate(group.identity().scope, limits)?;
    let entries = entries
        .iter()
        .map(|entry| {
            Ok((
                entry.index,
                entry.term,
                tail_codec::encode(entry, limits.max_tail_bytes)?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Capture {
        cut,
        entries,
        authority: Arc::new(super::publication::SourceCut::from_capture(
            group,
            current,
            configuration,
            membership,
            source_budget,
        )?),
    })
}

enum Origin<'a> {
    Checkpoint(&'a CellGroupArchiveReference),
    Tail(&'a CellGroupArchiveTailReference),
}

struct Stop(Arc<AtomicBool>);

impl Drop for Stop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

impl CellGroupArchiveUpload {
    /// Extend only the journal-owned head protected by this upload's parent.
    /// Another publisher's parent, a compacted source or a tail representation
    /// limit rolls a complete checkpoint under the same upload ticket.
    /// Integrity, ownership and I/O errors never select that fallback.
    pub(crate) async fn upload_next_cut(
        &self,
        domain: &impl CellGroupArchiveExecution,
        pool: &CellGroupArchiveTailPool,
        previous: Option<&CellGroupArchiveHold>,
        checkpoint: CellGroupCheckpoint,
        foreground: bool,
    ) -> Result<CellGroupArchiveUploadedTail> {
        if let Some(previous) = previous {
            match self
                .try_successor(domain, pool, previous, &checkpoint, foreground)
                .await
            {
                Ok(Some(uploaded)) => return Ok(uploaded),
                Ok(None) | Err(CellGroupArchiveError::Limit) => (),
                Err(error) => return Err(error),
            }
        }
        self.upload_cut(domain, pool, checkpoint).await
    }

    async fn try_successor(
        &self,
        domain: &impl CellGroupArchiveExecution,
        pool: &CellGroupArchiveTailPool,
        previous: &CellGroupArchiveHold,
        checkpoint: &CellGroupCheckpoint,
        foreground: bool,
    ) -> Result<Option<CellGroupArchiveUploadedTail>> {
        domain
            .run(async {
                let retention = pool.admit()?;
                let captured_source = checkpoint.archive_source()?;
                let base = previous.marker().clone();
                // Bound capture before copying log entries. Also bound the
                // cumulative suffix, since a receipt replays it in full.
                let mut limits = pool.limits;
                if foreground {
                    limits.max_entries = limits.max_entries.min(2);
                    limits.max_tail_bytes = limits.max_tail_bytes.min(1024 * 1024);
                }
                let retained = retention.clone();
                let source_budget = self.source_budget();
                let captured = self
                    .physical(domain, move || {
                        let _retained = retained;
                        capture_successor(captured_source, &base, limits, source_budget)
                    })
                    .await
                    .map_err(|_| CellGroupArchiveError::Stopped)?
                    .await
                    .map_err(CellGroupArchiveError::Worker)??;
                let Some(captured) = captured else {
                    return Ok(None);
                };

                let io = self.admit()?;
                self.registry().pending(&self.ticket()).await?;
                let descriptor = self.registry().referenced(previous).await?;
                if !self.inherits_root(&descriptor) {
                    return Ok(None);
                }
                let bytes = self.get("roots", &descriptor.object, 8192).await?;
                let root: super::graph::Root = serde_json::from_slice(&bytes)
                    .map_err(|_| CellGroupArchiveError::Invalid("successor root encoding"))?;
                if root.domain != super::graph::ROOT_DOMAIN || root.marker != descriptor.marker {
                    return Err(CellGroupArchiveError::Invalid("successor held root"));
                }
                let tail = self
                    .read_tail_index(
                        domain,
                        &root.tail,
                        pool.limits,
                        io.clone(),
                        retention.clone(),
                    )
                    .await?;
                if tail.cut.marker != root.marker {
                    return Err(CellGroupArchiveError::Invalid("successor root/tail cut"));
                }
                let entries = tail
                    .entries
                    .len()
                    .checked_add(captured.entries.len())
                    .ok_or(CellGroupArchiveError::Limit)?;
                // Verification replays the complete tail on every publication.
                // Bound that work by the current group size so repeated writes
                // to a small hot group cannot accumulate a long replay chain.
                // This chooses an encoding, never supplies durability authority.
                if entries > captured.cut.marker.root().cells().max(1) as usize
                    || entries > limits.max_entries
                    || foreground
                        && captured
                            .entries
                            .iter()
                            .try_fold(tail.bytes, |sum, (_, _, bytes)| {
                                sum.checked_add(bytes.len() as u64)
                                    .filter(|n| *n <= limits.max_tail_bytes as u64)
                            })
                            .is_none()
                {
                    return Ok(None);
                }
                self.registry().referenced(previous).await?;
                self.append_tail(domain, pool, io, retention, tail, captured)
                    .await
                    .map(Some)
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }

    /// Upload one complete captured cut without recapturing the live engine
    /// after object-store I/O. Quorum may continue applying throughout upload.
    /// The checkpoint pool must admit the source before this call; its slot is
    /// released before the caller starts independent recovery verification.
    pub async fn upload_cut(
        &self,
        domain: &impl CellGroupArchiveExecution,
        pool: &CellGroupArchiveTailPool,
        checkpoint: CellGroupCheckpoint,
    ) -> Result<CellGroupArchiveUploadedTail> {
        domain
            .run(async {
                let _retained = pool.admit()?;
                let (group, root, configuration, membership) = checkpoint.archive_source()?;
                let cut = Cut {
                    marker: root.marker().clone(),
                    conf: crate::raft::manifest::encode_conf(&configuration).map_err(|_| {
                        CellGroupArchiveError::Invalid("tail configuration encoding")
                    })?,
                    membership: membership.clone(),
                };
                cut.validate(self.history, pool.limits)?;
                let source = Arc::new(super::publication::SourceCut::from_capture(
                    group,
                    root,
                    configuration,
                    membership,
                    self.source_budget(),
                )?);
                let (_io, index) = self.prepare_checkpoint(domain, checkpoint).await?;
                let reference = CellGroupArchiveReference::from(index.object().clone());
                self.registry().pending(&self.ticket()).await?;
                let tail = Tail {
                    domain: TAIL_DOMAIN.into(),
                    checkpoint: reference,
                    base: cut.marker.clone(),
                    cut,
                    bytes: 0,
                    entries: Vec::new(),
                };
                tail.validate(self, pool.limits)?;
                let mut output = checkpoint::Bounded {
                    bytes: Vec::new(),
                    limit: self.limits.max_index_bytes,
                };
                serde_json::to_writer(&mut output, &tail)
                    .map_err(|_| CellGroupArchiveError::Limit)?;
                // Both names are fixed by the same pending generation or its
                // protected parent. Neither immutable write selects a root.
                // Drain both confirmations even on failure, then recheck the
                // ticket after index I/O before returning the source witness.
                let (checkpoint, tail) = futures_util::future::join(
                    index.confirm(),
                    self.put("tails", output.bytes, self.limits.max_index_bytes),
                )
                .await;
                checkpoint?;
                let object = tail?;
                self.registry().pending(&self.ticket()).await?;
                Ok(CellGroupArchiveUploadedTail {
                    reference: CellGroupArchiveTailReference {
                        registry: object.registry,
                        generation: object.generation,
                        digest: object.digest,
                        length: object.length,
                    },
                    source,
                })
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }

    /// Copy an exact contiguous committed suffix under the engine cache lock,
    /// then upload immutable entry objects without holding that lock. This
    /// returns an untrusted locator; all base bytes and replay must still verify.
    pub async fn upload_tail(
        &self,
        domain: &impl CellGroupArchiveExecution,
        pool: &CellGroupArchiveTailPool,
        checkpoint: &CellGroupArchiveReference,
        group: &GroupLog<GroupHistory>,
        current: &PreparedGroupManifest,
    ) -> Result<CellGroupArchiveUploadedTail> {
        self.upload_from(domain, pool, Origin::Checkpoint(checkpoint), group, current)
            .await
    }

    /// Extend an immutable archived prefix while copying only the local suffix
    /// after its last cut. This works after local prefix compaction; references
    /// to prior entry objects are reused. Full closure verification is still
    /// required, and the caller's publication owner must protect the base/prefix.
    pub async fn extend_tail(
        &self,
        domain: &impl CellGroupArchiveExecution,
        pool: &CellGroupArchiveTailPool,
        previous: &CellGroupArchiveTailReference,
        group: &GroupLog<GroupHistory>,
        current: &PreparedGroupManifest,
    ) -> Result<CellGroupArchiveUploadedTail> {
        self.upload_from(domain, pool, Origin::Tail(previous), group, current)
            .await
    }

    async fn upload_from(
        &self,
        domain: &impl CellGroupArchiveExecution,
        pool: &CellGroupArchiveTailPool,
        origin: Origin<'_>,
        group: &GroupLog<GroupHistory>,
        current: &PreparedGroupManifest,
    ) -> Result<CellGroupArchiveUploadedTail> {
        domain
            .run(async {
                let io = self.admit()?;
                self.registry().pending(&self.ticket()).await?;
                let retention = pool.admit()?;
                let limits = pool.limits;
                let (checkpoint, base, worker_base, prefix, prefix_bytes) = match origin {
                    Origin::Checkpoint(checkpoint) => {
                        let marker = self
                            .checkpoint_marker(domain, checkpoint, io.clone())
                            .await?;
                        (checkpoint.clone(), marker.clone(), marker, Vec::new(), 0)
                    }
                    Origin::Tail(previous) => {
                        let tail = self
                            .read_tail_index(
                                domain,
                                previous,
                                limits,
                                io.clone(),
                                retention.clone(),
                            )
                            .await?;
                        (
                            tail.checkpoint,
                            tail.base,
                            tail.cut.marker,
                            tail.entries,
                            tail.bytes,
                        )
                    }
                };
                let group = group.clone();
                let root = current.clone();
                let retained = retention.clone();
                let retained_io = io.clone();
                let source_budget = self.source_budget();
                let captured = self
                    .physical(domain, move || {
                        let (_retained, _io) = (retained, retained_io);
                        capture(group, &worker_base, root, limits, source_budget)
                    })
                    .await
                    .map_err(|_| CellGroupArchiveError::Stopped)?
                    .await
                    .map_err(CellGroupArchiveError::Worker)??;
                let tail = Tail {
                    domain: TAIL_DOMAIN.into(),
                    checkpoint,
                    base,
                    cut: captured.cut.clone(),
                    bytes: prefix_bytes,
                    entries: prefix,
                };
                self.append_tail(domain, pool, io, retention, tail, captured)
                    .await
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }

    async fn append_tail(
        &self,
        domain: &impl CellGroupArchiveExecution,
        pool: &CellGroupArchiveTailPool,
        io: Arc<Permit>,
        retention: Arc<Permit>,
        mut tail: Tail,
        captured: Capture,
    ) -> Result<CellGroupArchiveUploadedTail> {
        let limits = pool.limits;
        tail.cut = captured.cut;
        let total_entries = tail
            .entries
            .len()
            .checked_add(captured.entries.len())
            .ok_or(CellGroupArchiveError::Limit)?;
        let total_bytes = captured
            .entries
            .iter()
            .try_fold(tail.bytes, |sum, (_, _, bytes)| {
                sum.checked_add(bytes.len() as u64)
            })
            .ok_or(CellGroupArchiveError::Limit)?;
        if total_entries > limits.max_entries || total_bytes > limits.max_tail_bytes as u64 {
            return Err(CellGroupArchiveError::Limit);
        }
        // The complete encoded suffix is already charged to the four-copy
        // tail workspace. Upload pairs under that admission. Join both PUTs
        // and their confirmations even on failure, then append in log order.
        // A failed pair must not start another pair or publish a partial index.
        let upload = async |segment: Segment| {
            let object = self
                .put("entries", segment.bytes, limits.max_tail_bytes)
                .await?;
            Ok::<_, CellGroupArchiveError>((segment.entries, object))
        };
        let mut segments = Segment::pack(captured.entries).into_iter();
        let mut pending = None;
        while let Some(first) = segments.next() {
            let Some(second) = segments.next() else {
                // The final unpaired segment (usually the only one) can
                // share the two-write window with its immutable tail index.
                // Bind the exact generation before encoding the descriptors.
                let plan = self.plan_put(
                    super::graph::Kind::Entries,
                    first.bytes,
                    limits.max_tail_bytes,
                )?;
                tail.entries
                    .extend(Segment::describe(first.entries, plan.object()));
                pending = Some(plan);
                break;
            };
            let (a, b) = futures_util::future::join(upload(first), upload(second)).await;
            for (entries, object) in [a?, b?] {
                tail.entries.extend(Segment::describe(entries, &object));
            }
        }
        tail.bytes = total_bytes;
        tail.validate(self, limits)?;
        let archive = self.clone();
        let retained = retention.clone();
        let retained_io = io.clone();
        let encoded = self
            .physical(domain, move || {
                let (_retained, _io) = (retained, retained_io);
                let mut output = checkpoint::Bounded {
                    bytes: Vec::new(),
                    limit: archive.limits.max_index_bytes,
                };
                serde_json::to_writer(&mut output, &tail)
                    .map_err(|_| CellGroupArchiveError::Limit)?;
                Ok::<_, CellGroupArchiveError>(output.bytes)
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
            .await
            .map_err(CellGroupArchiveError::Worker)??;
        let index = self.put("tails", encoded, self.limits.max_index_bytes);
        let object = if let Some(segment) = pending {
            // Neither object selects a head. Join both confirmations on every
            // outcome before returning a witness or releasing the admission.
            let (segment, index) = futures_util::future::join(segment.confirm(), index).await;
            segment?;
            index?
        } else {
            index.await?
        };
        Ok(CellGroupArchiveUploadedTail {
            reference: CellGroupArchiveTailReference {
                registry: object.registry,
                generation: object.generation,
                digest: object.digest,
                length: object.length,
            },
            source: captured.authority,
        })
    }
}

impl CellGroupArchive {
    pub(super) async fn read_tail_index(
        &self,
        domain: &impl CellGroupArchiveExecution,
        reference: &CellGroupArchiveTailReference,
        limits: CellGroupArchiveTailLimits,
        io: Arc<Permit>,
        retention: Arc<Permit>,
    ) -> Result<Tail> {
        self.read_tail_index_with(domain, reference, limits, io, retention, None)
            .await
    }

    async fn read_tail_index_with(
        &self,
        domain: &impl CellGroupArchiveExecution,
        reference: &CellGroupArchiveTailReference,
        limits: CellGroupArchiveTailLimits,
        io: Arc<Permit>,
        retention: Arc<Permit>,
        reuse: Option<&super::object_reuse::ReuseAttempt>,
    ) -> Result<Tail> {
        let bytes = self
            .read_verified(
                super::graph::Kind::Tails,
                &reference.object(),
                self.limits.max_index_bytes,
                reuse,
            )
            .await?;
        let archive = self.clone();
        let retained = retention.clone();
        let retained_io = io.clone();
        self.physical(domain, move || {
            let (_retained, _io) = (retained, retained_io);
            let tail: Tail = serde_json::from_slice(&bytes)
                .map_err(|_| CellGroupArchiveError::Invalid("tail index"))?;
            tail.validate(&archive, limits)?;
            Ok::<_, CellGroupArchiveError>(tail)
        })
        .await
        .map_err(|_| CellGroupArchiveError::Stopped)?
        .await
        .map_err(CellGroupArchiveError::Worker)?
    }

    /// Independently recover the base and replay every cell/control entry.
    /// Retains replay admission with the returned physical closure. No archive
    /// head/GC protection, serving permission or S3 settlement is supplied here.
    pub async fn verify_tail(
        &self,
        domain: &impl CellGroupArchiveExecution,
        pool: &CellGroupArchiveTailPool,
        reference: &CellGroupArchiveTailReference,
        receiver: CellGroupArchiveCheckpointReceiver,
    ) -> Result<VerifiedCellGroupArchiveRecovery> {
        self.verify_tail_recorded(domain, pool, reference, receiver, None, None)
            .await
    }

    /// Record only descriptors read by this physical verification. The caller's
    /// upload reservation bounds the graph; it cannot be published on failure.
    /// A reuse attempt changes only where bytes of exact objects come from:
    /// the base is still received and every entry replayed.
    pub(super) async fn verify_tail_recorded(
        &self,
        domain: &impl CellGroupArchiveExecution,
        pool: &CellGroupArchiveTailPool,
        reference: &CellGroupArchiveTailReference,
        receiver: CellGroupArchiveCheckpointReceiver,
        mut graph: Option<&mut super::graph::Graph>,
        reuse: Option<&super::object_reuse::ReuseAttempt>,
    ) -> Result<VerifiedCellGroupArchiveRecovery> {
        // Execution-domain wrappers carry their future by value. Keep the full
        // verifier on the heap so nested transition replay fits default stacks.
        domain
            .run(Box::pin(async {
                let io = self.admit()?;
                let retention = pool.admit()?;
                let limits = pool.limits;
                let tail = self
                    .read_tail_index_with(
                        domain,
                        reference,
                        limits,
                        io.clone(),
                        retention.clone(),
                        reuse,
                    )
                    .await?;
                if let Some(graph) = graph.as_deref_mut() {
                    graph.insert(
                        super::graph::Kind::Tails,
                        reference.object(),
                        reference.generation(),
                    )?;
                    for segment in Segment::runs(&tail.entries) {
                        graph.insert(
                            super::graph::Kind::Entries,
                            segment[0].object.clone(),
                            reference.generation(),
                        )?;
                    }
                }
                let mut encoded = Vec::new();
                // The validated sum of all encoded entries is charged to the
                // tail pool's existing four-copy workspace. Overlap two body
                // downloads without tasks, retaining descriptor order for the
                // independent decode/replay below. On error, stop extending
                // the window and join its remaining reads before releasing I/O
                // or replay admission, including their owned response buffers.
                let mut remaining = Segment::runs(&tail.entries);
                let mut reads = FuturesOrdered::new();
                let mut failure = None;
                loop {
                    while failure.is_none() && reads.len() < TAIL_READ_WINDOW {
                        let Some(segment) = remaining.next() else {
                            break;
                        };
                        reads.push_back(self.read_verified(
                            super::graph::Kind::Entries,
                            &segment[0].object,
                            limits.max_tail_bytes,
                            reuse,
                        ));
                    }
                    let Some(result) = reads.next().await else {
                        break;
                    };
                    match result {
                        Ok(bytes) if failure.is_none() => encoded.push(bytes),
                        Err(error) if failure.is_none() => failure = Some(error),
                        _ => (),
                    }
                }
                drop((reads, remaining));
                if let Some(error) = failure {
                    return Err(error);
                }
                let retained = retention.clone();
                let retained_io = io.clone();
                let (tail, entries) = self
                    .physical(domain, move || {
                        let (_retained, _io) = (retained, retained_io);
                        let entries =
                            Segment::split(&tail.entries, encoded, limits.max_tail_bytes)?;
                        Ok::<_, CellGroupArchiveError>((tail, entries))
                    })
                    .await
                    .map_err(|_| CellGroupArchiveError::Stopped)?
                    .await
                    .map_err(CellGroupArchiveError::Worker)??;
                let base = self
                    .verify_admitted(
                        domain,
                        &tail.checkpoint,
                        receiver,
                        io.clone(),
                        graph.map(|graph| (graph, reference.generation())),
                        reuse,
                    )
                    .await?;
                if base.checkpoint().marker() != &tail.base {
                    return Err(CellGroupArchiveError::Invalid("tail checkpoint binding"));
                }
                let stop = Stop(Arc::new(AtomicBool::new(false)));
                let cancelled = stop.0.clone();
                let reference = reference.clone();
                let retained_io = io.clone();
                let mut recovered = self
                    .physical(domain, move || {
                        let _io = retained_io;
                        replay::replay(
                            reference, base, tail.cut, entries, limits, retention, cancelled,
                        )
                    })
                    .await
                    .map_err(|_| CellGroupArchiveError::Stopped)?
                    .await
                    .map_err(CellGroupArchiveError::Worker)??;
                self.verify_payloads(domain, &mut recovered, limits.max_apply_bytes / 2)
                    .await?;
                Ok(recovered)
            }))
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use raft::prelude::Entry;

    const LIMIT: usize = 4 * SEGMENT_BYTES;

    /// Entries 5 to 11, with data of these sizes.
    fn log() -> Vec<Entry> {
        let half = SEGMENT_BYTES / 2;
        (5..)
            .zip([10, 20, SEGMENT_BYTES, 30, half, half, 40])
            .map(|(index, size)| Entry {
                index,
                term: 3,
                data: vec![index as u8; size].into(),
                ..Default::default()
            })
            .collect()
    }

    fn uploaded() -> (Vec<EntryObject>, Vec<bytes::Bytes>) {
        let encoded = log()
            .iter()
            .map(|entry| {
                let bytes = tail_codec::encode(entry, LIMIT).unwrap();
                (entry.index, entry.term, bytes)
            })
            .collect();
        let mut entries = Vec::new();
        let mut bodies = Vec::new();
        for segment in Segment::pack(encoded) {
            let object = Object::of([1; 32], 1, &segment.bytes);
            entries.extend(Segment::describe(segment.entries, &object));
            bodies.push(segment.bytes.into());
        }
        (entries, bodies)
    }

    #[test]
    fn entries_share_objects_and_split_back_into_themselves() {
        let (entries, bodies) = uploaded();
        // A large entry is alone, and no other object exceeds the size limit.
        let runs: Vec<_> = Segment::runs(&entries).map(<[_]>::len).collect();
        assert_eq!(runs, [2, 1, 2, 2]);
        for (run, body) in runs.iter().zip(&bodies) {
            assert!(*run == 1 || body.len() <= SEGMENT_BYTES);
        }
        assert_eq!(Segment::split(&entries, bodies, LIMIT).unwrap(), log());
    }

    #[test]
    fn a_descriptor_must_match_the_entry_it_names() {
        let changes: [fn(&mut EntryObject); 4] = [
            |entry| entry.index += 1,
            |entry| entry.term += 1,
            |entry| entry.bytes += 1,
            |entry| entry.bytes -= 1,
        ];
        for change in changes {
            for position in 0..log().len() {
                let (mut entries, bodies) = uploaded();
                change(&mut entries[position]);
                assert!(Segment::split(&entries, bodies, LIMIT).is_err());
            }
        }
    }
}
