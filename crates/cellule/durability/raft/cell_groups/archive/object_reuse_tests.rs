// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Pin when a retained copy may stand in for a verification download: only an
//! exact object that this node's own completed verification read, while the hold
//! of that coverage stays registered, for a bounded number of verifications.
//! Everything else is read from the store, so missing or corrupt objects refuse.
use super::super::ownership::{Allocation, Descriptor};
use super::*;
use async_trait::async_trait;
use cellule_logic::cell_group::{CellRange, GroupRoute, RouteEpoch};
use cellule_logic::consensus::{ClusterId, GroupId, IncarnationId, NamespaceId};
use futures_util::stream::BoxStream;
use object_store::{
    memory::InMemory, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};

/// Counts GETs per path; every other call goes straight to memory.
#[derive(Debug, Default)]
struct Counted {
    inner: InMemory,
    gets: Mutex<BTreeMap<Path, usize>>,
    pause_registry_update: AtomicBool,
    registry_update_ready: tokio::sync::Notify,
    resume_registry_update: tokio::sync::Notify,
}

impl Counted {
    fn gets(&self, path: &Path) -> usize {
        self.gets.lock().unwrap().get(path).copied().unwrap_or(0)
    }
}

impl fmt::Display for Counted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CountedArchiveStore")
    }
}

#[async_trait]
impl ObjectStore for Counted {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        if location.filename() == Some("registry")
            && matches!(options.mode, object_store::PutMode::Update(_))
            && self.pause_registry_update.swap(false, Ordering::AcqRel)
        {
            self.registry_update_ready.notify_one();
            self.resume_registry_update.notified().await;
        }
        self.inner.put_opts(location, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, options).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        *self
            .gets
            .lock()
            .unwrap()
            .entry(location.clone())
            .or_default() += 1;
        self.inner.get_opts(location, options).await
    }

    async fn delete(&self, location: &Path) -> object_store::Result<()> {
        self.inner.delete(location).await
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.inner.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

struct Fixture {
    domain: crate::sdk::ExecutionDomain,
    store: Arc<Counted>,
    pool: CellGroupArchivePool,
    registry: CellGroupArchiveRegistry,
    route: GroupRoute,
}

impl Fixture {
    async fn new(limits: CellGroupArchiveLimits) -> anyhow::Result<Self> {
        let domain = crate::sdk::ExecutionDomain::new(tokio::runtime::Handle::current());
        let history = GroupHistory {
            cluster: ClusterId::new([71; 16])?,
            namespace: NamespaceId::new([72; 16])?,
            group: GroupId::new([73; 16])?,
            incarnation: IncarnationId::new([74; 16])?,
        };
        let route = GroupRoute {
            history,
            range: CellRange::all(),
            epoch: RouteEpoch::new(1)?,
            birth_digest: [75; 32],
            schema_digest: [76; 32],
        };
        let store = Arc::new(Counted::default());
        let pool = CellGroupArchivePool::new(limits)?;
        let archive = pool.for_group(store.clone(), Path::from("object-reuse"), history)?;
        let registry = archive
            .prepare_registry_creation(&domain, route.clone())
            .await?
            .commit(&domain)
            .await?;
        Ok(Self {
            domain,
            store,
            pool,
            registry,
            route,
        })
    }

    fn archive(&self) -> &CellGroupArchive {
        self.registry.archive()
    }

    /// Archive I/O runs on its owning execution domain, as in production.
    async fn within<T: Send>(&self, future: impl std::future::Future<Output = T> + Send) -> T {
        self.domain.run(future).await.expect("archive test domain")
    }

    /// Publish a root through a real reservation, returning the publisher's hold
    /// and the reservation generation that protected the objects it wrote.
    async fn publish(&self, objects: &[(Kind, &[u8])]) -> anyhow::Result<Published> {
        let intent = self.registry.prepare_upload(&self.domain).await?;
        let ticket = self.registry.reserve(&self.domain, &intent).await?;
        let mut written = Vec::new();
        for (kind, bytes) in objects {
            written.push(self.write(*kind, ticket.generation(), bytes).await?);
        }
        let marker = GroupManifest::genesis(self.route.clone())?;
        let hold = self
            .within(async {
                let root = self
                    .archive()
                    .put_generation(
                        self.registry.id(),
                        ticket.generation(),
                        "roots",
                        format!("root-{}", ticket.generation()).into_bytes(),
                        8192,
                    )
                    .await?;
                let descriptor = Descriptor {
                    object: root,
                    marker,
                };
                let intent = self.registry.prepare_publish(ticket, descriptor).await?;
                match self.registry.commit(&intent).await? {
                    Allocation::Hold(hold) => Ok(*hold),
                    _ => Err(CellGroupArchiveError::Invalid("publication purpose")),
                }
            })
            .await?;
        Ok(Published {
            hold,
            objects: written,
        })
    }

    /// A follower's own hold on the currently selected root.
    async fn acquire(&self) -> anyhow::Result<CellGroupArchiveHold> {
        let intent = self.registry.prepare_acquire(&self.domain).await?;
        Ok(self.registry.acquire(&self.domain, &intent).await?)
    }

    async fn write(&self, kind: Kind, generation: u64, bytes: &[u8]) -> anyhow::Result<Object> {
        Ok(self
            .within(self.archive().put_generation(
                self.registry.id(),
                generation,
                kind.name(),
                bytes.to_vec(),
                limit(kind),
            ))
            .await?)
    }

    fn path(&self, kind: Kind, object: &Object) -> Path {
        self.archive().object_path(kind.name(), object)
    }

    fn gets(&self, kind: Kind, object: &Object) -> usize {
        self.store.gets(&self.path(kind, object))
    }

    async fn read(
        &self,
        kind: Kind,
        object: &Object,
        attempt: Option<&ReuseAttempt>,
    ) -> Result<Bytes> {
        self.within(
            self.archive()
                .read_verified(kind, object, limit(kind), attempt),
        )
        .await
    }

    /// One registry observation: whether `anchor` is held beside `target`.
    async fn held(
        &self,
        target: &CellGroupArchiveHold,
        anchor: Option<&CellGroupArchiveHold>,
    ) -> Result<bool> {
        Ok(self
            .within(self.registry.referenced_anchored(target, anchor))
            .await?
            .1)
    }

    /// Open an attempt with the registry observation that production makes
    /// before its first read: the target hold's root and the anchor's presence.
    async fn open(&self, reuse: &ObjectReuse, target: &CellGroupArchiveHold) -> ReuseAttempt {
        let mut attempt = reuse.attempt().expect("reuse enabled");
        let held = self
            .held(target, attempt.anchor())
            .await
            .expect("target hold");
        attempt.open(held);
        attempt
    }

    /// The closing observation, made after every read of the attempt.
    async fn close(&self, attempt: &ReuseAttempt, target: &CellGroupArchiveHold) -> Result<()> {
        let held = self.held(target, attempt.anchor()).await?;
        attempt.close(held)
    }

    async fn finish(self) {
        self.domain.shutdown().await;
    }
}

#[tokio::test]
async fn recovery_freeze_wins_against_a_registry_cas_already_in_flight() -> anyhow::Result<()> {
    let fixture = Fixture::new(CellGroupArchiveLimits::default()).await?;
    let before = fixture.publish(&[]).await?;

    // Prepare a publication before arming the pause for its final registry write.
    let intent = fixture.registry.prepare_upload(&fixture.domain).await?;
    let ticket = fixture.registry.reserve(&fixture.domain, &intent).await?;
    let object = fixture
        .write(Kind::Roots, ticket.generation(), b"late root")
        .await?;
    let descriptor = Descriptor {
        object,
        marker: before.hold.marker().clone(),
    };
    let publish = fixture
        .within(fixture.registry.prepare_publish(ticket, descriptor))
        .await?;
    fixture
        .store
        .pause_registry_update
        .store(true, Ordering::Release);

    let owner = [29; 32];
    let (publication, freeze) = fixture
        .within(crate::asyncrt::timeout(
            std::time::Duration::from_secs(5),
            async {
                tokio::join!(fixture.registry.commit(&publish), async {
                    fixture.store.registry_update_ready.notified().await;
                    let result = fixture
                        .registry
                        .freeze_recovery(&fixture.domain, owner)
                        .await;
                    fixture.store.resume_registry_update.notify_one();
                    result
                })
            },
        ))
        .await?;
    let frozen = freeze?;
    assert!(matches!(publication, Err(CellGroupArchiveError::Conflict)));
    assert_eq!(frozen.marker(), before.hold.marker());
    assert!(fixture.held(&frozen, Some(&before.hold)).await?);
    fixture
        .registry
        .require_recovery_hold(&fixture.domain, owner, &frozen)
        .await?;
    fixture.finish().await;
    Ok(())
}

struct Published {
    hold: CellGroupArchiveHold,
    objects: Vec<Object>,
}

fn limit(kind: Kind) -> usize {
    match kind {
        Kind::Chunks => CONTAINER_BYTES,
        Kind::Roots => 8192,
        _ => 1024 * 1024,
    }
}

fn enabled() -> CellGroupArchiveLimits {
    CellGroupArchiveLimits::default()
}

fn missing(result: Result<Bytes>) -> bool {
    matches!(
        result,
        Err(CellGroupArchiveError::Invalid("missing archive object"))
    )
}

fn corrupt(result: Result<Bytes>) -> bool {
    matches!(
        result,
        Err(CellGroupArchiveError::Invalid("object digest/length"))
    )
}

/// Verify `objects` once from the store and retain them under `anchor`.
async fn retain(
    f: &Fixture,
    reuse: &ObjectReuse,
    anchor: &CellGroupArchiveHold,
    objects: &[(Kind, &Object)],
) -> anyhow::Result<()> {
    let attempt = f.open(reuse, anchor).await;
    for (kind, object) in objects {
        f.read(*kind, object, Some(&attempt)).await?;
    }
    f.close(&attempt, anchor).await?;
    attempt.commit(anchor);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn archive_allocation_uses_one_exact_registry_observation() -> anyhow::Result<()> {
    let f = Fixture::new(enabled()).await?;
    let ownership = f.archive().prefix.child("ownership");
    let gets = || ["identity", "registry"].map(|name| f.store.gets(&ownership.child(name)));
    let after_one = |before: [usize; 2]| before.map(|count| count + 1);

    let before = gets();
    let (bootstrap, start) = f
        .registry
        .prepare_archive_allocation(&f.domain, false, |_| false)
        .await?;
    // One observation reads the immutable identity and conditional registry.
    assert_eq!(gets(), after_one(before));
    let CellGroupArchiveAllocationPlan::Upload(bootstrap) = bootstrap else {
        anyhow::bail!("an empty registry must allow follower bootstrap");
    };

    let parent = f.publish(&[]).await?;
    // A writer won the journal-to-CAS race. The stale candidate cannot be
    // mistaken for a successful reservation, even if its version was valid.
    assert!(matches!(
        f.registry
            .reserve_from(&f.domain, &bootstrap, Some(start))
            .await,
        Err(CellGroupArchiveError::Conflict)
    ));
    assert!(matches!(
        f.registry.reserve(&f.domain, &bootstrap).await,
        Err(CellGroupArchiveError::Expired)
    ));

    let before = gets();
    assert!(matches!(
        f.registry
            .prepare_archive_allocation(&f.domain, false, |_| false)
            .await,
        Err(CellGroupArchiveError::Busy)
    ));
    assert_eq!(gets(), after_one(before));

    let before = gets();
    let (acquisition, start) = f
        .registry
        .prepare_archive_allocation(&f.domain, true, |marker| marker == parent.hold.marker())
        .await?;
    assert_eq!(gets(), after_one(before));
    let CellGroupArchiveAllocationPlan::Acquire(acquisition) = acquisition else {
        anyhow::bail!("a covered marker must select its existing archive hold");
    };
    let acquired = f
        .registry
        .acquire_from(&f.domain, &acquisition, Some(start))
        .await?;
    assert_eq!(gets(), after_one(before));
    assert_eq!(acquired.marker(), parent.hold.marker());

    let before = gets();
    let (replacement, start) = f
        .registry
        .prepare_archive_allocation(&f.domain, true, |_| false)
        .await?;
    assert_eq!(gets(), after_one(before));
    let CellGroupArchiveAllocationPlan::Upload(replacement) = replacement else {
        anyhow::bail!("a publisher with an uncovered marker must select an upload");
    };
    let ticket = f
        .registry
        .reserve_from(&f.domain, &replacement, Some(start))
        .await?;
    assert_eq!(gets(), after_one(before));
    f.registry.abort(&f.domain, &ticket).await?;

    f.finish().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_completed_verifications_under_a_held_anchor_stand_in_for_downloads(
) -> anyhow::Result<()> {
    let f = Fixture::new(enabled()).await?;
    let published = f
        .publish(&[(Kind::Chunks, b"chunk"), (Kind::Entries, b"entry")])
        .await?;
    let (chunk, entry) = (&published.objects[0], &published.objects[1]);
    let hold = published.hold;
    let reuse = f.registry.object_reuse();
    // Creating an object reads nothing back, so there is nothing to retain.
    assert_eq!(
        (f.gets(Kind::Chunks, chunk), f.gets(Kind::Entries, entry)),
        (0, 0)
    );
    assert_eq!(reuse.retained_objects(), 0);

    // An attempt that does not complete retains nothing.
    let abandoned = f.open(&reuse, &hold).await;
    f.read(Kind::Chunks, chunk, Some(&abandoned)).await?;
    f.read(Kind::Entries, entry, Some(&abandoned)).await?;
    drop(abandoned);
    assert_eq!(reuse.retained_objects(), 0);
    assert_eq!(f.pool.reused_bytes(), 0);
    assert_eq!(
        (f.gets(Kind::Chunks, chunk), f.gets(Kind::Entries, entry)),
        (1, 1)
    );

    // A completed one is retained under the coverage's hold.
    retain(
        &f,
        &reuse,
        &hold,
        &[(Kind::Chunks, chunk), (Kind::Entries, entry)],
    )
    .await?;
    assert_eq!(
        (f.gets(Kind::Chunks, chunk), f.gets(Kind::Entries, entry)),
        (2, 2)
    );
    assert_eq!(reuse.anchor().as_ref(), Some(&hold));
    assert_eq!(reuse.retained_objects(), 2);

    // The next verification of a successor uses both copies, reads only the
    // new object, and re-anchors the closure on the successor's hold.
    let successor = f.publish(&[(Kind::Entries, b"next entry")]).await?;
    let next = &successor.objects[0];
    let attempt = f.open(&reuse, &successor.hold).await;
    assert_eq!(attempt.anchor(), Some(&hold));
    assert_eq!(
        &f.read(Kind::Chunks, chunk, Some(&attempt)).await?[..],
        b"chunk"
    );
    assert_eq!(
        &f.read(Kind::Entries, entry, Some(&attempt)).await?[..],
        b"entry"
    );
    assert_eq!(
        &f.read(Kind::Entries, next, Some(&attempt)).await?[..],
        b"next entry"
    );
    // One verification consumes an object referenced twice with one read.
    f.read(Kind::Entries, next, Some(&attempt)).await?;
    f.close(&attempt, &successor.hold).await?;
    attempt.commit(&successor.hold);
    assert_eq!(
        (f.gets(Kind::Chunks, chunk), f.gets(Kind::Entries, entry)),
        (2, 2)
    );
    assert_eq!(f.gets(Kind::Entries, next), 1);
    assert_eq!(reuse.anchor().as_ref(), Some(&successor.hold));
    assert_eq!(reuse.retained_objects(), 3);

    // Retirement of the predecessor's hold no longer matters.
    f.registry.release(&f.domain, &hold).await?;
    let attempt = f.open(&reuse, &successor.hold).await;
    f.read(Kind::Chunks, chunk, Some(&attempt)).await?;
    f.close(&attempt, &successor.hold).await?;
    assert_eq!(f.gets(Kind::Chunks, chunk), 2);
    drop(attempt);
    drop(reuse);
    assert_eq!(f.pool.reused_bytes(), 0);
    f.finish().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_released_anchor_rereads_every_object_so_missing_objects_refuse() -> anyhow::Result<()> {
    let f = Fixture::new(enabled()).await?;
    let published = f.publish(&[(Kind::Chunks, b"chunk")]).await?;
    let chunk = &published.objects[0];
    let reuse = f.registry.object_reuse();
    retain(&f, &reuse, &published.hold, &[(Kind::Chunks, chunk)]).await?;
    let follower = f.acquire().await?;
    f.registry.release(&f.domain, &published.hold).await?;

    // The opening observation no longer finds the anchor: no copy is offered,
    // and the retained closure is forgotten.
    let attempt = f.open(&reuse, &follower).await;
    assert!(attempt.anchor().is_none());
    assert_eq!(reuse.retained_objects(), 0);
    let before = f.gets(Kind::Chunks, chunk);
    f.read(Kind::Chunks, chunk, Some(&attempt)).await?;
    assert_eq!(f.gets(Kind::Chunks, chunk), before + 1);
    f.close(&attempt, &follower).await?;
    attempt.commit(&follower);

    // Without a held anchor the store decides: a missing object refuses.
    f.registry.release(&f.domain, &follower).await?;
    let target = f.acquire().await?;
    f.store.inner.delete(&f.path(Kind::Chunks, chunk)).await?;
    let attempt = f.open(&reuse, &target).await;
    assert!(missing(f.read(Kind::Chunks, chunk, Some(&attempt)).await));
    f.finish().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_anchor_released_during_verification_refuses_its_substitutions() -> anyhow::Result<()> {
    let f = Fixture::new(enabled()).await?;
    let published = f.publish(&[(Kind::Chunks, b"chunk")]).await?;
    let chunk = &published.objects[0];
    let reuse = f.registry.object_reuse();
    retain(&f, &reuse, &published.hold, &[(Kind::Chunks, chunk)]).await?;
    let target = f.acquire().await?;

    let attempt = f.open(&reuse, &target).await;
    let gets = f.gets(Kind::Chunks, chunk);
    f.read(Kind::Chunks, chunk, Some(&attempt)).await?;
    assert_eq!(
        f.gets(Kind::Chunks, chunk),
        gets,
        "copy stood in for the download"
    );
    // The anchor retires before the closing observation. The substituted copy
    // was not continuously protected, so the verification must not complete.
    f.registry.release(&f.domain, &published.hold).await?;
    assert!(matches!(
        f.close(&attempt, &target).await,
        Err(CellGroupArchiveError::Expired)
    ));
    assert_eq!(reuse.retained_objects(), 0);

    // The retry downloads the object, which is gone from the store.
    f.store.inner.delete(&f.path(Kind::Chunks, chunk)).await?;
    let retry = f.open(&reuse, &target).await;
    assert!(missing(f.read(Kind::Chunks, chunk, Some(&retry)).await));
    drop(retry);

    // An attempt that substituted nothing does not depend on its anchor.
    let successor = f.publish(&[(Kind::Entries, b"fresh")]).await?;
    retain(
        &f,
        &reuse,
        &target,
        &[(Kind::Entries, &successor.objects[0])],
    )
    .await?;
    let later = f.acquire().await?;
    let unrelated = f.open(&reuse, &later).await;
    assert_eq!(unrelated.anchor(), Some(&target));
    let other = f
        .write(Kind::Entries, successor.objects[0].generation, b"other")
        .await?;
    f.read(Kind::Entries, &other, Some(&unrelated)).await?;
    f.registry.release(&f.domain, &target).await?;
    assert!(f.close(&unrelated, &later).await.is_ok());
    f.finish().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reuse_is_exact_to_kind_registry_generation_digest_and_length() -> anyhow::Result<()> {
    let f = Fixture::new(enabled()).await?;
    let published = f.publish(&[(Kind::Chunks, b"same bytes")]).await?;
    let chunk = &published.objects[0];
    let reuse = f.registry.object_reuse();
    retain(&f, &reuse, &published.hold, &[(Kind::Chunks, chunk)]).await?;
    let successor = f.publish(&[(Kind::Chunks, b"same bytes")]).await?;

    // The same content under a newer generation is a different object.
    let renamed = &successor.objects[0];
    assert_eq!(renamed.digest, chunk.digest);
    assert_ne!(renamed.generation, chunk.generation);
    // The same identity read as another kind is a different object too.
    let entry = f
        .write(Kind::Entries, chunk.generation, b"same bytes")
        .await?;
    assert_eq!(&entry, chunk);
    let attempt = f.open(&reuse, &successor.hold).await;
    for (kind, object) in [(Kind::Chunks, renamed), (Kind::Entries, &entry)] {
        let before = f.gets(kind, object);
        f.read(kind, object, Some(&attempt)).await?;
        assert_eq!(f.gets(kind, object), before + 1, "{kind:?} was downloaded");
    }
    // A key with another length or digest names no retained copy, and the
    // store has no such object.
    let mut longer = chunk.clone();
    longer.length += 1;
    let mut other = chunk.clone();
    other.digest[0] ^= 1;
    for object in [&longer, &other] {
        assert!(missing(f.read(Kind::Chunks, object, Some(&attempt)).await));
    }
    f.finish().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn damaged_copies_are_read_again_and_corrupt_objects_refuse() -> anyhow::Result<()> {
    let f = Fixture::new(enabled()).await?;
    let published = f.publish(&[(Kind::Chunks, b"chunk")]).await?;
    let chunk = &published.objects[0];
    let reuse = f.registry.object_reuse();
    retain(&f, &reuse, &published.hold, &[(Kind::Chunks, chunk)]).await?;

    // A retained copy must still hash to the object's digest before use.
    reuse.damage(Kind::Chunks, chunk, b"chunK".to_vec());
    let attempt = f.open(&reuse, &published.hold).await;
    let gets = f.gets(Kind::Chunks, chunk);
    assert_eq!(
        &f.read(Kind::Chunks, chunk, Some(&attempt)).await?[..],
        b"chunk"
    );
    assert_eq!(f.gets(Kind::Chunks, chunk), gets + 1);
    f.close(&attempt, &published.hold).await?;
    attempt.commit(&published.hold);

    // When the copy cannot stand in, corrupt stored bytes refuse as before.
    reuse.damage(Kind::Chunks, chunk, b"chunK".to_vec());
    let path = f.path(Kind::Chunks, chunk);
    f.store
        .inner
        .put(&path, Bytes::from_static(b"chunX").into())
        .await?;
    let attempt = f.open(&reuse, &published.hold).await;
    assert!(corrupt(f.read(Kind::Chunks, chunk, Some(&attempt)).await));
    // An integrity refusal forgets the whole closure; transient errors do not.
    attempt.fail(&CellGroupArchiveError::Invalid("object digest/length"));
    assert_eq!(reuse.retained_objects(), 0);
    f.finish().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transient_failures_keep_and_integrity_failures_discard_the_closure() -> anyhow::Result<()>
{
    let f = Fixture::new(enabled()).await?;
    let published = f.publish(&[(Kind::Entries, b"entry")]).await?;
    let entry = &published.objects[0];
    let reuse = f.registry.object_reuse();
    for (error, kept) in [
        (CellGroupArchiveError::Busy, true),
        (CellGroupArchiveError::Timeout, true),
        (CellGroupArchiveError::Expired, true),
        (CellGroupArchiveError::Invalid("tail continuity"), false),
        (CellGroupArchiveError::Limit, false),
    ] {
        retain(&f, &reuse, &published.hold, &[(Kind::Entries, entry)]).await?;
        let attempt = f.open(&reuse, &published.hold).await;
        attempt.fail(&error);
        assert_eq!(reuse.retained_objects() == 1, kept, "{error:?}");
    }
    f.finish().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copies_are_read_from_the_store_again_after_max_object_reuses() -> anyhow::Result<()> {
    let f = Fixture::new(CellGroupArchiveLimits {
        max_object_reuses: 2,
        ..enabled()
    })
    .await?;
    let published = f.publish(&[(Kind::Chunks, b"chunk")]).await?;
    let chunk = &published.objects[0];
    let hold = published.hold;
    let reuse = f.registry.object_reuse();
    retain(&f, &reuse, &hold, &[(Kind::Chunks, chunk)]).await?;
    let downloaded = f.gets(Kind::Chunks, chunk);
    for _ in 0..2 {
        retain(&f, &reuse, &hold, &[(Kind::Chunks, chunk)]).await?;
        assert_eq!(f.gets(Kind::Chunks, chunk), downloaded);
    }
    // The third use reads the store, which no longer has the object.
    f.store.inner.delete(&f.path(Kind::Chunks, chunk)).await?;
    let attempt = f.open(&reuse, &hold).await;
    assert!(missing(f.read(Kind::Chunks, chunk, Some(&attempt)).await));
    f.finish().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_node_bank_bounds_staged_and_retained_copies() -> anyhow::Result<()> {
    let object = 1024;
    let charged = object + OBJECT_OVERHEAD;
    let f = Fixture::new(CellGroupArchiveLimits {
        max_reused_bytes: 2 * charged,
        ..enabled()
    })
    .await?;
    let bodies = [[1u8; 1024], [2; 1024], [3; 1024]];
    let published = f
        .publish(&[
            (Kind::Entries, &bodies[0]),
            (Kind::Entries, &bodies[1]),
            (Kind::Entries, &bodies[2]),
        ])
        .await?;
    let reuse = f.registry.object_reuse();
    let attempt = f.open(&reuse, &published.hold).await;
    for entry in &published.objects {
        f.read(Kind::Entries, entry, Some(&attempt)).await?;
    }
    // The third copy did not fit; verification still read it.
    assert_eq!(f.pool.reused_bytes(), 2 * charged);
    f.close(&attempt, &published.hold).await?;
    attempt.commit(&published.hold);
    assert_eq!(reuse.retained_objects(), 2);
    assert_eq!(f.pool.reused_bytes(), 2 * charged);

    // Another group's closure cannot exceed the shared bank.
    let other = f.registry.object_reuse();
    let attempt = f.open(&other, &published.hold).await;
    f.read(Kind::Entries, &published.objects[2], Some(&attempt))
        .await?;
    attempt.commit(&published.hold);
    assert_eq!(other.retained_objects(), 0);
    assert_eq!(f.pool.reused_bytes(), 2 * charged);
    drop(reuse);
    assert_eq!(f.pool.reused_bytes(), 0);
    f.finish().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disabled_reuse_downloads_every_object() -> anyhow::Result<()> {
    for limits in [
        CellGroupArchiveLimits {
            max_object_reuses: 0,
            ..enabled()
        },
        CellGroupArchiveLimits {
            max_reused_bytes: 0,
            ..enabled()
        },
    ] {
        let f = Fixture::new(limits).await?;
        let published = f.publish(&[(Kind::Chunks, b"chunk")]).await?;
        let chunk = &published.objects[0];
        let reuse = f.registry.object_reuse();
        assert!(reuse.attempt().is_none());
        for expected in 1..3 {
            f.read(Kind::Chunks, chunk, None).await?;
            assert_eq!(f.gets(Kind::Chunks, chunk), expected);
        }
        f.finish().await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parentless_upload_observes_its_pending_ticket_once() -> anyhow::Result<()> {
    let f = Fixture::new(enabled()).await?;
    let intent = f.registry.prepare_upload(&f.domain).await?;
    let ticket = f.registry.reserve(&f.domain, &intent).await?;
    let owners = CellGroupArchiveUploadPool::new(Default::default())?;
    let tails = CellGroupArchiveTailPool::new(Default::default())?;
    let control = f.archive().prefix.child("ownership");
    let paths = [control.child("identity"), control.child("registry")];
    let before = paths.each_ref().map(|path| f.store.gets(path));

    let upload = f
        .registry
        .open_upload(&f.domain, &owners, &ticket, &tails)
        .await?;
    // The registry's identity never changes and was checked when it was opened.
    let [identity, registry] = before;
    assert_eq!(
        paths.each_ref().map(|path| f.store.gets(path)),
        [identity, registry + 1]
    );
    assert_eq!(upload.ticket(), ticket);
    drop(upload);

    f.registry.abort(&f.domain, &ticket).await?;
    assert!(matches!(
        f.registry
            .open_upload(&f.domain, &owners, &ticket, &tails)
            .await,
        Err(CellGroupArchiveError::Expired)
    ));
    f.finish().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn registry_observations_report_the_anchor_exactly() -> anyhow::Result<()> {
    let f = Fixture::new(enabled()).await?;
    let first = f.publish(&[]).await?.hold;
    let follower = f.acquire().await?;
    for anchor in [&first, &follower] {
        assert!(f.held(&first, Some(anchor)).await?);
        assert!(f.held(&follower, Some(anchor)).await?);
    }
    assert!(!f.held(&first, None).await?);
    // A newer selected root does not retire older holds; only release does.
    let newer = f.publish(&[]).await?.hold;
    assert!(f.held(&newer, Some(&first)).await?);
    // A hold from another registry is never this registry's anchor.
    let foreign = Fixture::new(enabled()).await?;
    let elsewhere = foreign.publish(&[]).await?.hold;
    assert!(!f.held(&first, Some(&elsewhere)).await?);
    f.registry.release(&f.domain, &follower).await?;
    assert!(!f.held(&first, Some(&follower)).await?);
    assert!(f.held(&newer, Some(&first)).await?);
    foreign.finish().await;
    f.finish().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn verifications_without_reuse_read_every_object_and_retain_nothing() -> anyhow::Result<()> {
    let f = Fixture::new(enabled()).await?;
    let published = f.publish(&[(Kind::Chunks, b"chunk")]).await?;
    let chunk = &published.objects[0];
    let reuse = f.registry.object_reuse();
    retain(&f, &reuse, &published.hold, &[(Kind::Chunks, chunk)]).await?;

    // Output proofs, publications and every verifier outside the controller's
    // adoption read without an attempt: a usable retained copy is ignored, so
    // damage after the earlier read refuses.
    let gets = f.gets(Kind::Chunks, chunk);
    assert_eq!(&f.read(Kind::Chunks, chunk, None).await?[..], b"chunk");
    assert_eq!(f.gets(Kind::Chunks, chunk), gets + 1);
    f.store
        .inner
        .put(
            &f.path(Kind::Chunks, chunk),
            Bytes::from_static(b"chunX").into(),
        )
        .await?;
    assert!(corrupt(f.read(Kind::Chunks, chunk, None).await));

    // Such reads neither consume nor replace the retained closure, which
    // adoption still uses while its anchor is held.
    assert_eq!(reuse.retained_objects(), 1);
    let adoption = f.open(&reuse, &published.hold).await;
    assert_eq!(
        &f.read(Kind::Chunks, chunk, Some(&adoption)).await?[..],
        b"chunk"
    );
    assert!(adoption.substituted());
    f.finish().await;
    Ok(())
}
