// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::{checkpoint_packing as packing, objects::Object, *};
use futures_util::{stream::FuturesOrdered, StreamExt};
use std::{future::Future, io::Write};

// Keep room for one more maximum-sized container before admitting a read
// or polling the producer. Completed out-of-order results remain charged
// until the ordered window retires them.
struct Window {
    maximum: usize,
    sizes: std::collections::VecDeque<u64>,
    bytes: u64,
}

impl Window {
    fn new(dense: bool) -> Self {
        Self {
            maximum: if dense { 8 } else { 2 },
            sizes: std::collections::VecDeque::new(),
            bytes: 0,
        }
    }

    fn full(&self) -> bool {
        self.sizes.len() >= self.maximum || self.bytes > CONTAINER_BYTES as u64
    }

    fn enter(&mut self, bytes: u64) {
        debug_assert!(!self.full() && bytes <= CONTAINER_BYTES as u64);
        self.bytes += bytes;
        self.sizes.push_back(bytes);
    }

    fn retire(&mut self) {
        self.bytes -= self.sizes.pop_front().expect("entered checkpoint object");
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Index {
    domain: String,
    pub marker: GroupManifest,
    bytes: u64,
    pub chunks: Vec<Chunk>,
    // Nonempty: the final object holds these metadata fragments. Each
    // position is the number of preceding data fragments in wire order.
    metadata_before: Vec<usize>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Chunk {
    parts: Vec<packing::Fragment>,
    pub object: Object,
}

struct ReadPlan {
    data: Vec<Chunk>,
    metadata: packing::Merge,
}

impl ReadPlan {
    // Stage only verified, whole containers. Retire in wire order so a
    // timed-out GET can resume at its own boundary without retransmitting
    // any fragment already accepted by the physical receiver.
    async fn stream_seed<Get, Check, SendPart>(
        self,
        mut window: Window,
        read: impl Fn(Object) -> Get,
        check: impl Fn() -> Check,
        mut sink: impl FnMut(wire::Chunk) -> SendPart,
    ) -> Result<()>
    where
        Get: Future<Output = Result<bytes::Bytes>>,
        Check: Future<Output = Result<()>>,
        SendPart: Future<Output = Result<()>>,
    {
        // A packed object never substitutes for the live upload hold.
        // Fence every physical fragment, including metadata.
        let mut deliver = async |part| {
            check().await?;
            sink(part).await
        };
        let mut metadata = self.metadata;
        while let Some(page) = metadata.due() {
            deliver(page).await?;
        }
        let mut remaining = self.data.into_iter();
        let mut pending = FuturesOrdered::new();
        let read = &read;
        let result = async {
            loop {
                while !window.full() {
                    let Some(chunk) = remaining.next() else { break };
                    window.enter(chunk.object.length);
                    pending.push_back(async move {
                        // Only an immutable read is repeatable. Recheck the
                        // upload fence on retry under the same seed deadline.
                        let body = match read(chunk.object.clone()).await {
                            Err(CellGroupArchiveError::Timeout) => read(chunk.object).await?,
                            result => result?,
                        };
                        packing::unpack(chunk.parts, body).map_err(CellGroupArchiveError::from)
                    });
                }
                let Some(parts) = pending.next().await else {
                    return Ok(());
                };
                for part in parts? {
                    deliver(part).await?;
                    metadata.delivered();
                    while let Some(page) = metadata.due() {
                        deliver(page).await?;
                    }
                }
                window.retire();
            }
        }
        .await;
        // Stop admission on any failure. Join the bounded reads already
        // entered before releasing the operation's buffer reservation.
        while pending.next().await.is_some() {}
        result
    }
}

impl Index {
    fn metadata(&self) -> Option<&Chunk> {
        self.chunks
            .last()
            .filter(|_| !self.metadata_before.is_empty())
    }

    fn reads(mut self, metadata: Option<bytes::Bytes>) -> Result<ReadPlan> {
        let pages = match metadata {
            None if self.metadata_before.is_empty() => None,
            Some(bytes) if !self.metadata_before.is_empty() => {
                let chunk = self
                    .chunks
                    .pop()
                    .ok_or(CellGroupArchiveError::Invalid("checkpoint metadata"))?;
                Some(packing::unpack(chunk.parts, bytes)?)
            }
            _ => {
                return Err(CellGroupArchiveError::Invalid(
                    "checkpoint metadata binding",
                ))
            }
        };
        Ok(ReadPlan {
            data: self.chunks,
            metadata: packing::Merge::new(self.metadata_before, pages),
        })
    }

    fn validate(&self, archive: &CellGroupArchive) -> Result<()> {
        self.marker
            .check()
            .map_err(CellGroupCheckpointError::from)?;
        if self.domain != DOMAIN || self.marker.route().history != archive.history {
            return Err(CellGroupArchiveError::Invalid("checkpoint domain/history"));
        }
        if self.chunks.is_empty()
            || self.chunks.len() > archive.limits.max_chunks
            || self.bytes > archive.limits.max_checkpoint_bytes
        {
            return Err(CellGroupArchiveError::Limit);
        }
        let mut total = 0u64;
        let mut count = 0usize;

        for chunk in &self.chunks {
            if chunk.object.length == 0
                || chunk.object.length > CONTAINER_BYTES as u64
                || chunk.parts.is_empty()
            {
                return Err(CellGroupArchiveError::Limit);
            }
            count = count
                .checked_add(chunk.parts.len())
                .filter(|n| *n <= archive.limits.max_chunks)
                .ok_or(CellGroupArchiveError::Limit)?;
            let mut object_bytes = 0u64;
            for part in &chunk.parts {
                if part.bytes == 0
                    || part.bytes > CHUNK_BYTES as u64
                    || part.length == 0
                    || part.length > archive.limits.max_checkpoint_bytes
                {
                    return Err(CellGroupArchiveError::Limit);
                }
                part.offset
                    .checked_add(part.bytes)
                    .filter(|n| *n <= part.length)
                    .ok_or(CellGroupArchiveError::Invalid("chunk bounds"))?;
                object_bytes = object_bytes
                    .checked_add(part.bytes)
                    .filter(|n| *n <= chunk.object.length)
                    .ok_or(CellGroupArchiveError::Invalid("packed object bounds"))?;
            }
            if object_bytes != chunk.object.length {
                return Err(CellGroupArchiveError::Invalid("packed object length"));
            }
            total = total
                .checked_add(object_bytes)
                .ok_or(CellGroupArchiveError::Limit)?;
        }
        let metadata = self.metadata();
        let data = &self.chunks[..self.chunks.len() - usize::from(metadata.is_some())];
        let payload_count = data.iter().map(|chunk| chunk.parts.len()).sum();
        let pages = metadata.map_or(&[][..], |chunk| chunk.parts.as_slice());
        if pages.len() != self.metadata_before.len()
            || self
                .metadata_before
                .windows(2)
                .any(|pair| pair[0] > pair[1])
            || self
                .metadata_before
                .last()
                .is_some_and(|n| *n > payload_count)
            || pages.iter().any(|part| !packing::is_metadata(&part.part))
        {
            return Err(CellGroupArchiveError::Invalid(
                "checkpoint metadata positions",
            ));
        }
        let ordered = packing::ordered(
            data.iter().flat_map(|chunk| &chunk.parts),
            pages.iter(),
            self.metadata_before.iter().copied(),
        );
        let mut previous: Option<&packing::Fragment> = None;
        for part in ordered {
            if let Some(before) = previous {
                let before_end = before.offset + before.bytes;
                if before_end < before.length {
                    if part.part != before.part
                        || part.length != before.length
                        || part.offset != before_end
                    {
                        return Err(CellGroupArchiveError::Invalid("chunk continuity"));
                    }
                } else if part.offset != 0 {
                    return Err(CellGroupArchiveError::Invalid("part offset"));
                }
            } else if part.part != wire::Part::Header || part.offset != 0 {
                return Err(CellGroupArchiveError::Invalid("first archive part"));
            }
            previous = Some(part);
        }
        let last = previous.ok_or(CellGroupArchiveError::Invalid("empty archive"))?;
        if total != self.bytes || last.offset + last.bytes != last.length {
            return Err(CellGroupArchiveError::Invalid("incomplete archive index"));
        }
        Ok(())
    }
}

pub(super) struct Bounded {
    pub(super) bytes: Vec<u8>,
    pub(super) limit: usize,
}

impl Write for Bounded {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self
            .bytes
            .len()
            .checked_add(bytes.len())
            .is_none_or(|n| n > self.limit)
        {
            return Err(std::io::Error::other("archive index limit"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl CellGroupArchiveUpload {
    /// Fetch the exact checkpoint protected by this still-pending upload and
    /// its inherited parent graph. This streams data only: the caller must use
    /// a physical receiver and a separately authenticated live install grant.
    pub(crate) async fn download_seed_checkpoint<F, Fut>(
        &self,
        domain: &impl CellGroupArchiveExecution,
        reference: &CellGroupArchiveReference,
        sink: F,
    ) -> Result<()>
    where
        F: FnMut(wire::Chunk) -> Fut + Send,
        Fut: std::future::Future<Output = Result<()>> + Send,
    {
        let purpose = crate::raft::object_attribution::ReadPurpose::Restore;
        domain
            .run(purpose.during(async {
                let permit = self.admit()?;
                self.registry().pending(&self.ticket()).await?;
                self.allows_object(super::graph::Kind::Indexes, &reference.object())?;
                let index = self
                    .checkpoint_index(domain, reference, permit.clone())
                    .await?;
                let metadata = if let Some(chunk) = index.metadata() {
                    Some(self.seed_container(&chunk.object).await?)
                } else {
                    None
                };
                let window = Window::new(packing::bundle_metadata(index.marker.root().cells()));
                index
                    .reads(metadata)?
                    .stream_seed(
                        window,
                        |object| async move { self.seed_container(&object).await },
                        || async {
                            self.registry().pending(&self.ticket()).await?;
                            Ok(())
                        },
                        sink,
                    )
                    .await?;
                self.registry().pending(&self.ticket()).await?;
                Ok(())
            }))
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }

    async fn seed_container(&self, object: &Object) -> Result<bytes::Bytes> {
        self.registry().pending(&self.ticket()).await?;
        self.allows_object(super::graph::Kind::Chunks, object)?;
        Ok(self.get("chunks", object, CONTAINER_BYTES).await?.into())
    }

    /// Capture is supplied by the caller's node checkpoint pool. The bounded
    /// producer keeps the full source pinned through physical reads. Losing the
    /// async caller closes its channel; domain shutdown joins the physical owner.
    /// Success confirms immutable bytes, without granting group coverage.
    pub async fn upload_checkpoint(
        &self,
        domain: &impl CellGroupArchiveExecution,
        source: CellGroupCheckpoint,
    ) -> Result<CellGroupArchiveReference> {
        domain
            .run(async {
                let (_permit, index) = self.prepare_checkpoint(domain, source).await?;
                Ok(CellGroupArchiveReference::from(index.confirm().await?))
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }

    pub(super) async fn prepare_checkpoint(
        &self,
        domain: &impl CellGroupArchiveExecution,
        mut source: CellGroupCheckpoint,
    ) -> Result<(Arc<Permit>, super::upload::PlannedPut<'_>)> {
        if source.marker().route().history != self.history {
            return Err(CellGroupArchiveError::Invalid("source history"));
        }
        // Reject impossible cuts before remote admission, ticket reads or
        // starting a physical producer. Even a fully shared checkpoint needs
        // a chunk and an index. Dedupe, actual page sizes and serialized index
        // size still require all existing exact checks during upload and replay.
        let minimum = &source.minimum;
        if minimum.bytes > self.limits.max_checkpoint_bytes
            || minimum.fragments > self.limits.max_chunks as u64
            || minimum.fragments
                > (self.limits.max_index_bytes / packing::MIN_FRAGMENT_BYTES) as u64
            || self.max_objects() < 2
        {
            return Err(CellGroupArchiveError::Limit);
        }
        let permit = self.admit()?;
        self.registry().pending(&self.ticket()).await?;
        let retained = permit.clone();
        let mut index = Index {
            domain: DOMAIN.into(),
            marker: source.marker().clone(),
            bytes: 0,
            chunks: Vec::new(),
            metadata_before: Vec::new(),
        };
        let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
        let limits = self.limits;
        let cells = index.marker.root().cells();
        let producer = self
            .physical(domain, move || -> Result<Vec<usize>> {
                let _retained = retained;
                let mut packer =
                    packing::Packer::new(limits.max_chunks, limits.max_checkpoint_bytes, cells);
                let mut emit = |packed| {
                    sender.blocking_send(packed).map_err(|_| {
                        CellGroupCheckpointError::Sink(std::io::Error::other("archive stopped"))
                    })
                };
                let mut packing_limit = false;
                let produced = source.stream(|chunk| {
                    let result = packer.push(wire::Chunk::copy(chunk), &mut emit);
                    packing_limit |= matches!(&result, Err(CellGroupCheckpointError::Limit));
                    result
                });
                if packing_limit {
                    return Err(CellGroupArchiveError::Limit);
                }
                produced?;
                Ok(packer.finish(&mut emit)?)
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?;
        let upload: Result<()> = async {
            enum UploadEvent {
                Source(Option<packing::Packed>),
                Confirmed(Option<Result<Chunk>>),
            }

            // Poll writes while waiting for more physical bytes;
            // a slow producer must not stall an already admitted upload.
            let mut writes = FuturesOrdered::new();
            let mut window = Window::new(packing::bundle_metadata(cells));
            let mut source_done = false;
            let mut failure = None;
            loop {
                let event = if writes.is_empty() {
                    if source_done || failure.is_some() {
                        break;
                    }
                    UploadEvent::Source(receiver.recv().await)
                } else if source_done
                    || failure.is_some()
                    || window.full()
                {
                    UploadEvent::Confirmed(writes.next().await)
                } else {
                    crate::asyncrt::select_biased! { "completed confirmations retire buffers before more source admission";
                        result = writes.next() => UploadEvent::Confirmed(result),
                        chunk = receiver.recv() => UploadEvent::Source(chunk),
                    }
                };
                if matches!(event, UploadEvent::Confirmed(Some(_))) { window.retire(); }
                match event {
                    UploadEvent::Source(Some(chunk)) => {
                        let bytes = index
                            .bytes
                            .checked_add(chunk.bytes.len() as u64)
                            .filter(|n| *n <= self.limits.max_checkpoint_bytes);
                        if bytes.is_none()
                            || index.chunks.len() + writes.len() >= self.limits.max_chunks
                        {
                            failure = Some(CellGroupArchiveError::Limit);
                            continue;
                        }
                        index.bytes = bytes.ok_or(CellGroupArchiveError::Limit)?;
                        window.enter(chunk.bytes.len() as u64);
                        writes.push_back(async move {
                            let object = self.put("chunks", chunk.bytes, CONTAINER_BYTES).await?;
                            Ok(Chunk {
                                parts: chunk.parts,
                                object,
                            })
                        });
                    }
                    UploadEvent::Source(None) => source_done = true,
                    UploadEvent::Confirmed(Some(Ok(chunk))) if failure.is_none() => {
                        index.chunks.push(chunk);
                    }
                    UploadEvent::Confirmed(Some(Err(error))) if failure.is_none() => {
                        failure = Some(error);
                    }
                    UploadEvent::Confirmed(Some(_)) => (),
                    UploadEvent::Confirmed(None) => break,
                }
            }
            // Keep the producer and archive admission until entered writes
            // finish, including ambiguous PUTs and their confirmation reads.
            drop(writes);
            failure.map_or(Ok(()), Err)
        }
        .await;
        drop(receiver); // Release a blocked producer before joining any error.
        let produced = producer.await.map_err(CellGroupArchiveError::Worker)?;
        upload?;
        index.metadata_before = produced?;
        let archive = self.clone();
        let retained = permit.clone();
        let bytes = self
            .physical(domain, move || {
                let _retained = retained;
                index.validate(&archive)?;
                let mut output = Bounded {
                    bytes: Vec::new(),
                    limit: archive.limits.max_index_bytes,
                };
                serde_json::to_writer(&mut output, &index)
                    .map_err(|_| CellGroupArchiveError::Limit)?;
                Ok::<_, CellGroupArchiveError>(output.bytes)
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
            .await
            .map_err(CellGroupArchiveError::Worker)??;
        let plan = self.plan_put(
            super::graph::Kind::Indexes,
            bytes,
            self.limits.max_index_bytes,
        )?;
        Ok((permit, plan))
    }
}

impl From<Object> for CellGroupArchiveReference {
    fn from(object: Object) -> Self {
        Self {
            registry: object.registry,
            generation: object.generation,
            digest: object.digest,
            length: object.length,
        }
    }
}

impl CellGroupArchive {
    /// Independently GET every object into the ordinary physical receiver. No
    /// source pin or upload receipt substitutes for dependency verification.
    /// A missing/corrupt cell refuses the whole cut. Ordinary errors join the
    /// receiver; cancellation retains its permits until physical work finishes.
    pub async fn verify_checkpoint(
        &self,
        domain: &impl CellGroupArchiveExecution,
        reference: &CellGroupArchiveReference,
        receiver: CellGroupArchiveCheckpointReceiver,
    ) -> Result<VerifiedCellGroupArchiveCheckpoint> {
        domain
            .run(self.verify(domain, reference, receiver))
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }

    async fn verify(
        &self,
        domain: &impl CellGroupArchiveExecution,
        reference: &CellGroupArchiveReference,
        receiver: CellGroupArchiveCheckpointReceiver,
    ) -> Result<VerifiedCellGroupArchiveCheckpoint> {
        let permit = self.admit()?;
        self.verify_admitted(domain, reference, receiver, permit, None, None)
            .await
    }

    pub(super) async fn checkpoint_marker(
        &self,
        domain: &impl CellGroupArchiveExecution,
        reference: &CellGroupArchiveReference,
        permit: Arc<Permit>,
    ) -> Result<GroupManifest> {
        Ok(self
            .checkpoint_index(domain, reference, permit)
            .await?
            .marker)
    }

    pub(super) async fn checkpoint_index(
        &self,
        domain: &impl CellGroupArchiveExecution,
        reference: &CellGroupArchiveReference,
        permit: Arc<Permit>,
    ) -> Result<Index> {
        self.checkpoint_index_with(domain, reference, permit, None)
            .await
    }

    async fn checkpoint_index_with(
        &self,
        domain: &impl CellGroupArchiveExecution,
        reference: &CellGroupArchiveReference,
        permit: Arc<Permit>,
        reuse: Option<&super::object_reuse::ReuseAttempt>,
    ) -> Result<Index> {
        let bytes = self
            .read_verified(
                super::graph::Kind::Indexes,
                &reference.object(),
                self.limits.max_index_bytes,
                reuse,
            )
            .await?;
        let archive = self.clone();
        self.physical(domain, move || {
            let _permit = permit;
            let index: Index = serde_json::from_slice(&bytes)
                .map_err(|_| CellGroupArchiveError::Invalid("checkpoint index"))?;
            index.validate(&archive)?;
            Ok::<_, CellGroupArchiveError>(index)
        })
        .await
        .map_err(|_| CellGroupArchiveError::Stopped)?
        .await
        .map_err(CellGroupArchiveError::Worker)?
    }

    pub(super) async fn verify_admitted(
        &self,
        domain: &impl CellGroupArchiveExecution,
        reference: &CellGroupArchiveReference,
        mut receiver: CellGroupArchiveCheckpointReceiver,
        permit: Arc<Permit>,
        graph: Option<(&mut super::graph::Graph, u64)>,
        reuse: Option<&super::object_reuse::ReuseAttempt>,
    ) -> Result<VerifiedCellGroupArchiveCheckpoint> {
        let index = self
            .checkpoint_index_with(domain, reference, permit.clone(), reuse)
            .await?;
        if let Some((graph, generation)) = graph {
            graph.insert(super::graph::Kind::Indexes, reference.object(), generation)?;
            for chunk in &index.chunks {
                graph.insert(super::graph::Kind::Chunks, chunk.object.clone(), generation)?;
            }
        }
        let marker = index.marker.clone();
        let metadata = if let Some(chunk) = index.metadata() {
            Some(
                self.read_verified(
                    super::graph::Kind::Chunks,
                    &chunk.object,
                    CONTAINER_BYTES,
                    reuse,
                )
                .await?,
            )
        } else {
            None
        };
        let ReadPlan { data, mut metadata } = index.reads(metadata)?;
        let mut remaining = data.into_iter();
        let (sender, mut incoming) = tokio::sync::mpsc::channel::<packing::Fragments>(1);
        let retained = permit.clone();
        let consumer = self
            .physical(domain, move || {
                let _retained = retained;
                // Only remote payloads cross the channel. Merge the authenticated
                // metadata here, so local pages consume neither download
                // slots nor async-to-blocking handoffs.
                while let Some(page) = metadata.due() {
                    page.append(&mut receiver)?;
                }
                while let Some(chunks) = incoming.blocking_recv() {
                    for chunk in chunks {
                        chunk.append(&mut receiver)?;
                        metadata.delivered();
                        while let Some(page) = metadata.due() {
                            page.append(&mut receiver)?;
                        }
                    }
                }
                receiver.finish()
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?;
        let download: Result<()> = async {
            let mut window = Window::new(packing::bundle_metadata(marker.root().cells()));

            let mut reads = FuturesOrdered::new();
            let mut failure = None;
            let mut receiving = true;
            loop {
                while failure.is_none() && receiving && !window.full() {
                    let Some(chunk) = remaining.next() else {
                        break;
                    };
                    window.enter(chunk.object.length);
                    reads.push_back(async move {
                        let bytes = self
                            .read_verified(
                                super::graph::Kind::Chunks,
                                &chunk.object,
                                CONTAINER_BYTES,
                                reuse,
                            )
                            .await?;
                        packing::unpack(chunk.parts, bytes).map_err(CellGroupArchiveError::from)
                    });
                }
                let Some(result) = reads.next().await else {
                    break;
                };
                window.retire();
                match result {
                    Ok(chunk) if failure.is_none() && receiving => {
                        // Preserve the consumer's typed checkpoint failure.
                        receiving = sender.send(chunk).await.is_ok();
                    }
                    Err(error) if failure.is_none() && receiving => failure = Some(error),
                    _ => (),
                }
            }
            // A download or consumer failure stops admission, but already
            // entered reads must finish before their buffers/permits are freed.
            drop(reads);
            failure.map_or(Ok(()), Err)
        }
        .await;
        drop(sender);
        let received = consumer.await.map_err(CellGroupArchiveError::Worker)?;
        download?;
        let checkpoint = received?;
        if checkpoint.marker() != &marker {
            return Err(CellGroupArchiveError::Invalid("archive checkpoint binding"));
        }
        Ok(VerifiedCellGroupArchiveCheckpoint {
            reference: reference.clone(),
            checkpoint,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn seed_plan() -> ReadPlan {
        let fragment = |offset| packing::Fragment {
            part: wire::Part::Header,
            offset,
            length: 4,
            bytes: 1,
        };
        ReadPlan {
            data: [0u8, 2, 3]
                .into_iter()
                .map(|n| Chunk {
                    parts: vec![fragment(n.into())],
                    object: Object::of([1; 32], 2 + u64::from(n), &[n]),
                })
                .collect(),
            metadata: packing::Merge::new(
                vec![1],
                Some(packing::unpack(vec![fragment(1)], bytes::Bytes::from_static(&[1])).unwrap()),
            ),
        }
    }

    #[tokio::test]
    async fn seed_resumes_only_the_timed_out_container_in_wire_order() {
        let attempts = std::cell::RefCell::new([0; 4]);
        let mut delivered = Vec::new();
        let second_started = tokio::sync::Notify::new();
        seed_plan()
            .stream_seed(
                Window::new(false),
                |object| {
                    let attempts = &attempts;
                    let second_started = &second_started;
                    async move {
                        let n = (object.generation - 2) as usize;
                        attempts.borrow_mut()[n] += 1;
                        if n == 0 {
                            second_started.notified().await;
                        }
                        if n == 2 && attempts.borrow()[n] == 1 {
                            second_started.notify_one();
                            return Err(CellGroupArchiveError::Timeout);
                        }
                        Ok(bytes::Bytes::from(vec![n as u8]))
                    }
                },
                || std::future::ready(Ok(())),
                |part| {
                    delivered.push((part.offset, part.bytes[0]));
                    std::future::ready(Ok(()))
                },
            )
            .await
            .unwrap();
        assert_eq!(attempts.into_inner(), [1, 0, 2, 1]);
        assert_eq!(delivered, [(0, 0), (1, 1), (2, 2), (3, 3)]);
    }

    #[tokio::test]
    async fn seed_never_retries_invalid_data_or_a_receiver_failure() {
        for receiver in [false, true] {
            let attempts = std::cell::Cell::new(0);
            let mut delivered = 0;
            let result = seed_plan()
                .stream_seed(
                    Window::new(false),
                    |object| {
                        let attempts = &attempts;
                        async move {
                            attempts.set(attempts.get() + 1);
                            if !receiver && object.generation == 2 {
                                return Err(CellGroupArchiveError::Invalid("object digest/length"));
                            }
                            Ok(bytes::Bytes::from_static(&[0]))
                        }
                    },
                    || std::future::ready(Ok(())),
                    |_| {
                        delivered += 1;
                        std::future::ready(Err(CellGroupArchiveError::Timeout))
                    },
                )
                .await;
            assert_eq!(attempts.get(), 2);
            if receiver {
                assert!(matches!(result, Err(CellGroupArchiveError::Timeout)));
                assert_eq!(delivered, 1);
            } else {
                assert!(matches!(result, Err(CellGroupArchiveError::Invalid(_))));
                assert_eq!(delivered, 0);
            }
        }
    }

    #[test]
    fn ordered_window_reserves_space_before_entering_another_request() {
        for dense in [false, true] {
            let mut window = Window::new(dense);
            for _ in 0..if dense { 8 } else { 2 } {
                assert!(!window.full());
                window.enter(CHUNK_BYTES as u64);
            }
            assert!(window.full());
            window.retire();
            window.enter(CONTAINER_BYTES as u64);
            assert!(window.full());
        }
        let mut large = Window::new(true);
        large.enter(CONTAINER_BYTES as u64);
        large.enter(CONTAINER_BYTES as u64);
        assert!(large.full());
        large.retire();
        assert!(!large.full());
    }
}
