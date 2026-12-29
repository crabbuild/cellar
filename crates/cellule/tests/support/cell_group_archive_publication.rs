// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Actual conditional object-store operations, three-voter engines and physical
//! SQLite/LTX verification. Publication is historical coverage, never serving.
use super::*;
use std::collections::BTreeMap;

#[path = "cell_group_archive_registry_window.rs"]
mod registry_window;
pub(super) use registry_window::registry_reads_overlap_and_preserve_validation;

pub(super) async fn dependency_reads_once(
    rooted: bool,
    remote: Arc<dyn ObjectStore>,
) -> Result<()> {
    let s = Scenario::with_store(
        rooted,
        Default::default(),
        archive_store::Store::around(remote),
    )
    .await?;
    let checkpoint = s.checkpoint(&s.upload).await?;
    let uploaded = s.tail(&s.upload, &checkpoint).await?;
    s.remote.object_gets.lock().unwrap().clear();
    // This publication's only immutable create is its root. Lose the
    // actual response so success requires the exact remote GET.
    s.remote
        .lose_immutable_put_response
        .store(true, Ordering::Release);
    let coverage = s.publish(&s.upload, &uploaded).await?;
    anyhow::ensure!(
        !s.remote.lose_immutable_put_response.load(Ordering::Acquire),
        "publication did not exercise the lost root create response"
    );
    tail_fixture::check_images(&s.cluster, coverage.recovery().manifest(), &s.expected).await?;
    {
        let reads = s.remote.object_gets.lock().unwrap();
        for kind in ["tails", "indexes", "chunks"] {
            let selected = reads
                .iter()
                .filter(|(path, _)| path.as_ref().contains(&format!("/{kind}/")))
                .collect::<Vec<_>>();
            anyhow::ensure!(!selected.is_empty(), "physical verification skipped {kind}");
            anyhow::ensure!(
                selected.iter().all(|(_, count)| **count == 1),
                "publication reread verified {kind} dependencies: {selected:?}"
            );
        }
        let root_reads = reads
            .iter()
            .filter(|(path, _)| path.as_ref().contains("/roots/"))
            .map(|(_, count)| *count)
            .sum::<usize>();
        anyhow::ensure!(
            root_reads == 1,
            "publication must read back its exact new root once, got {root_reads}"
        );
    }
    drop(coverage);
    s.finish().await
}

/// An accepted conditional create is not read back by the upload. Nothing may
/// be selected on its strength alone: publication reads every object first.
pub(super) async fn create_then_confirm(rooted: bool, remote: Arc<dyn ObjectStore>) -> Result<()> {
    for verification_denied in [false, true] {
        let store = archive_store::Store::around(Arc::new(object_store::prefix::PrefixStore::new(
            remote.clone(),
            Path::from(if verification_denied {
                "verification"
            } else {
                "fresh"
            }),
        )));
        let mut s = Scenario::with_store(rooted, Default::default(), store).await?;
        s.remote
            .lose_immutable_put_response
            .store(!verification_denied, Ordering::Release);
        s.remote
            .deny_chunk_reads
            .store(verification_denied, Ordering::Release);
        let created = s.remote.immutable_creates.load(Ordering::Acquire);
        s.remote.object_gets.lock().unwrap().clear();
        let checkpoint = s.checkpoint(&s.upload).await?;
        anyhow::ensure!(s.remote.immutable_creates.load(Ordering::Acquire) > created + 1);
        anyhow::ensure!(
            s.remote.immutable_missing_gets.load(Ordering::Acquire) == 0,
            "fresh immutable upload issued a speculative missing GET"
        );
        anyhow::ensure!(
            !s.remote.lose_immutable_put_response.load(Ordering::Acquire),
            "lost immutable create response was not exercised"
        );
        let reads: usize = s.remote.object_gets.lock().unwrap().values().sum();
        anyhow::ensure!(
            reads == usize::from(!verification_denied),
            "only an ambiguous create needs a read, got {reads}"
        );
        if verification_denied {
            let tail = s.tail(&s.upload, &checkpoint).await?;
            anyhow::ensure!(
                s.publish(&s.upload, &tail).await.is_err(),
                "publication selected objects that it could not read"
            );
            anyhow::ensure!(
                s.remote.denied_chunk_reads.load(Ordering::Acquire) > 0,
                "created bytes were not independently read"
            );
            anyhow::ensure!(
                matches!(
                    s.registry.prepare_acquire(&s.cluster.domain).await,
                    Err(CellGroupArchiveError::Unconfirmed)
                ),
                "a refused publication left a selected root"
            );
            s.remote.deny_chunk_reads.store(false, Ordering::Release);
        }
        let puts = s.remote.puts.load(Ordering::Acquire);
        anyhow::ensure!(s.checkpoint(&s.upload).await? == checkpoint);
        anyhow::ensure!(
            s.remote.puts.load(Ordering::Acquire) == puts,
            "confirmed same-owner retry issued another PUT"
        );
        // Reopen the same persisted pending ticket after the previous operation
        // has joined. The cold owner has no volatile confirmation cache and
        // must still reconcile actual conditional-create conflicts.
        let reopened = s
            .registry
            .open_upload(&s.archive_domain, &s.owners, &s.upload.ticket(), &s.tails)
            .await?;
        s.upload = reopened;
        let conflicts = s.remote.immutable_create_conflicts.load(Ordering::Acquire);
        let retried = s.checkpoint(&s.upload).await?;
        anyhow::ensure!(
            retried == checkpoint,
            "identical checkpoint retry changed immutable reference"
        );
        anyhow::ensure!(
            s.remote.immutable_create_conflicts.load(Ordering::Acquire) > conflicts,
            "retry did not verify a conditional-create conflict"
        );
        let (path, metadata) = index(s.remote.as_ref(), &checkpoint).await?;
        let selected = &cell_objects(&path, &metadata, "alpha")[0];
        let original = s.remote.inner.get(selected).await?.bytes().await?;
        let mut damaged = original.to_vec();
        damaged[0] ^= 0x80;
        s.remote.inner.put(selected, damaged.clone().into()).await?;
        // An owner that did not create the object compares its bytes. The one
        // that did relies on publication, which refuses them as well.
        let cold = s
            .registry
            .open_upload(&s.archive_domain, &s.owners, &s.upload.ticket(), &s.tails)
            .await?;
        let tail = s.tail(&s.upload, &checkpoint).await?;
        for (step, refused) in [
            ("upload", s.checkpoint(&cold).await.err()),
            ("publication", s.publish(&s.upload, &tail).await.err()),
        ] {
            anyhow::ensure!(
                refused.as_ref().is_some_and(|error| matches!(
                    error.downcast_ref::<CellGroupArchiveError>(),
                    Some(CellGroupArchiveError::Invalid("object digest/length"))
                )),
                "{step} accepted a corrupt immutable object: {refused:?}"
            );
        }
        drop(cold);
        anyhow::ensure!(
            s.remote.inner.get(selected).await?.bytes().await?.as_ref() == damaged,
            "conditional retry overwrote corruption evidence"
        );
        // Restore only this deliberately injected fault, after proving that
        // both refused it and preserved the damaged bytes.
        s.remote.inner.put(selected, original.into()).await?;
        let coverage = s.publish(&s.upload, &tail).await?;
        tail_fixture::check_images(&s.cluster, coverage.recovery().manifest(), &s.expected).await?;
        let hold = coverage.hold().clone();
        drop(coverage);
        drop(tail);
        s.registry.release(&s.cluster.domain, &hold).await?;
        s.finish().await?;
    }
    Ok(())
}

pub(super) async fn paired_cut_confirmations(rooted: bool) -> Result<()> {
    let s = Scenario::new(rooted).await?;
    let sources = CellGroupCheckpointPool::new(checkpoint_fixture::limits())?;
    let checkpoint = s.checkpoint(&s.upload).await?;
    let (index_path, _) = index(s.remote.as_ref(), &checkpoint).await?;
    let first = s
        .upload
        .upload_cut(&s.archive_domain, &s.tails, source(&sources, &s.cluster)?)
        .await?;
    let (tail_path, _) = tail_fixture::tail_index(s.remote.as_ref(), &first).await?;
    drop(first);
    let paths = vec![index_path, tail_path];
    // Reopen without volatile confirmations to exercise conditional creates
    // and their readbacks. Neither failed read may cancel the other one.
    for failed in 0..2 {
        let upload = s
            .registry
            .open_upload(&s.archive_domain, &s.owners, &s.upload.ticket(), &s.tails)
            .await?;
        let hold = s.remote.hold_object_reads(paths.clone());
        let mut pending =
            Box::pin(upload.upload_cut(&s.archive_domain, &s.tails, source(&sources, &s.cluster)?));
        cellule::asyncrt::select! {
            result = &mut pending => {
                result?;
                anyhow::bail!("cut upload ended before both confirmations");
            }
            result = tokio::time::timeout(Duration::from_secs(5), hold.0.until_started(3)) => result?,
        }
        let original = s.remote.inner.get(&paths[failed]).await?.bytes().await?;
        let mut damaged = original.to_vec();
        damaged[0] ^= 1;
        s.remote.inner.put(&paths[failed], damaged.into()).await?;
        hold.0.release(failed);
        assert!(
            tokio::time::timeout(Duration::from_millis(40), &mut pending)
                .await
                .is_err()
        );
        assert_eq!(upload.usage().operations, 1);
        drop(hold);
        assert!(matches!(
            pending.await,
            Err(CellGroupArchiveError::Invalid("object digest/length"))
        ));
        assert_eq!(upload.usage().operations, 0);
        assert_eq!(s.tails.usage().operations, 0);
        s.remote.inner.put(&paths[failed], original.into()).await?;
    }
    // A concurrent abort during a retry invalidates the pair.
    let upload = s
        .registry
        .open_upload(&s.archive_domain, &s.owners, &s.upload.ticket(), &s.tails)
        .await?;
    let hold = s.remote.hold_object_reads(paths);
    let mut pending =
        Box::pin(upload.upload_cut(&s.archive_domain, &s.tails, source(&sources, &s.cluster)?));
    cellule::asyncrt::select! {
        result = &mut pending => {
            result?;
            anyhow::bail!("retry skipped a confirmation");
        }
        result = tokio::time::timeout(Duration::from_secs(5), hold.0.until_started(3)) => result?,
    }
    s.gc_registry
        .abort(&s.gc_domain, &s.upload.ticket())
        .await?;
    drop(hold);
    assert!(matches!(pending.await, Err(CellGroupArchiveError::Expired)));
    s.finish().await
}

pub(super) async fn moving_upload_cut(rooted: bool) -> Result<()> {
    let mut s = Scenario::with_images(
        rooted,
        Default::default(),
        archive_store::Store::new(),
        2,
        131072,
    )
    .await?;
    let checkpoint = s.checkpoint(&s.upload).await?;
    let (path, index) = index(s.remote.as_ref(), &checkpoint).await?;
    let sources = CellGroupCheckpointPool::new(checkpoint_fixture::limits())?;
    let captured = source(&sources, &s.cluster)?;
    let original = captured.marker().clone();
    // The producer releases the source once it has read every chunk, even
    // while writes are pending. This reopened upload does not know the chunks
    // of the checkpoint above, so each create conflicts and is confirmed with
    // a read. Holding the first two reads fills the upload's two-write window;
    // with two more chunks behind them the producer blocks mid-read and the
    // source stays pinned while quorum moves.
    let upload = s
        .registry
        .open_upload(&s.archive_domain, &s.owners, &s.upload.ticket(), &s.tails)
        .await?;
    let objects = chunk_objects(&path, &index, |_| true);
    anyhow::ensure!(
        objects.len() >= 4,
        "cut has too few chunks to block its producer"
    );
    let hold = s.remote.hold_object_reads(objects[..2].to_vec());
    let mut pending = Box::pin(upload.upload_cut(&s.archive_domain, &s.tails, captured));
    let entered = Box::pin(tokio::time::timeout(
        Duration::from_secs(5),
        hold.0.until_started(3),
    ));
    match futures_util::future::select(entered, pending.as_mut()).await {
        futures_util::future::Either::Left((result, _)) => result?,
        futures_util::future::Either::Right(_) => {
            anyhow::bail!("cut upload ended before both held chunk reads")
        }
    }
    assert_eq!(sources.usage().sources, 1);
    checkpoint_fixture::advance_partition(
        &mut s.cluster,
        "alpha",
        &s.expected["alpha"],
        rooted,
        Some(2),
    )
    .await?;
    assert!(
        s.cluster.voters[0]
            .owner
            .as_ref()
            .unwrap()
            .manifest()
            .marker()
            .position()
            .index
            > original.position().index
    );
    drop(hold);
    let uploaded = pending.await?;
    assert_eq!(sources.usage().sources, 0);
    // The same single-source pool must admit the independent receiver. Upload
    // cannot retain its source slot while waiting for physical verification.
    let prepared = upload
        .prepare_publication(
            &s.archive_domain,
            &s.tails,
            &uploaded,
            receiver(&sources, &s.destination, &s.cluster)?,
        )
        .await?;
    let intent = persist_archive_intent(&s.cluster, prepared.intent()).await?;
    assert_eq!(&intent, prepared.intent());
    let coverage = prepared.commit(&s.archive_domain).await?;
    assert_eq!(coverage.marker(), &original);
    tail_fixture::check_images(&s.cluster, coverage.recovery().manifest(), &s.expected).await?;
    let hold = coverage.hold().clone();
    drop(coverage);
    drop(uploaded);
    assert_eq!(sources.usage().sources, 0);
    s.registry.release(&s.cluster.domain, &hold).await?;
    s.finish().await
}

struct Scenario {
    cluster: Cluster,
    expected: BTreeMap<String, Vec<u8>>,
    remote: Arc<archive_store::Store>,
    registry: CellGroupArchiveRegistry,
    upload: CellGroupArchiveUpload,
    owners: CellGroupArchiveUploadPool,
    tails: CellGroupArchiveTailPool,
    destination: ArchiveDestination,
    receivers: CellGroupCheckpointPool,
    archive_domain: ExecutionDomain,
    gc_domain: ExecutionDomain,
    gc_registry: CellGroupArchiveRegistry,
    gc_owners: CellGroupArchiveUploadPool,
    gc_tails: CellGroupArchiveTailPool,
}

impl Scenario {
    async fn new(rooted: bool) -> Result<Self> {
        Self::with_owner_limits(rooted, Default::default()).await
    }

    async fn with_owner_limits(rooted: bool, limits: CellGroupArchiveUploadLimits) -> Result<Self> {
        Self::with_store(rooted, limits, archive_store::Store::new()).await
    }

    async fn with_store(
        rooted: bool,
        limits: CellGroupArchiveUploadLimits,
        remote: Arc<archive_store::Store>,
    ) -> Result<Self> {
        Self::with_images(rooted, limits, remote, 1, 8192).await
    }

    async fn with_images(
        rooted: bool,
        limits: CellGroupArchiveUploadLimits,
        remote: Arc<archive_store::Store>,
        additional: usize,
        padding: usize,
    ) -> Result<Self> {
        let (cluster, expected) =
            checkpoint_fixture::populate_images(rooted, true, false, additional, padding).await?;
        let archive = CellGroupArchivePool::new(Default::default())?.for_group(
            remote.clone(),
            Path::from("protected-head"),
            cluster.birth.route().history,
        )?;
        let creation = archive
            .prepare_registry_creation(&cluster.domain, cluster.birth.route().clone())
            .await?;
        let saved = persist_archive_intent(&cluster, creation.intent()).await?;
        assert_eq!(creation.intent(), &saved);
        let registry = creation.commit(&cluster.domain).await?;
        let owners = CellGroupArchiveUploadPool::new(limits)?;
        let tails = CellGroupArchiveTailPool::new(Default::default())?;
        let upload = next_upload(&cluster, &registry, &owners, &tails).await?;
        let destination = destination(&cluster).await?;
        let receivers = CellGroupCheckpointPool::new(checkpoint_fixture::limits())?;
        let archive_domain = ExecutionDomain::new(tokio::runtime::Handle::current());
        // The collector is a separate node/domain with its own admission pools.
        // Both nodes coordinate exclusively through real conditional registry I/O.
        let gc_domain = ExecutionDomain::new(tokio::runtime::Handle::current());
        let gc_archive = CellGroupArchivePool::new(Default::default())?.for_group(
            remote.clone(),
            Path::from("protected-head"),
            cluster.birth.route().history,
        )?;
        let gc_registry = gc_archive.open_registry(&gc_domain, &saved).await?;
        Ok(Self {
            cluster,
            expected,
            remote,
            registry,
            upload,
            owners,
            tails,
            destination,
            receivers,
            archive_domain,
            gc_domain,
            gc_registry,
            gc_owners: CellGroupArchiveUploadPool::new(Default::default())?,
            gc_tails: CellGroupArchiveTailPool::new(Default::default())?,
        })
    }

    async fn checkpoint(
        &self,
        upload: &CellGroupArchiveUpload,
    ) -> Result<CellGroupArchiveReference> {
        let sources = CellGroupCheckpointPool::new(checkpoint_fixture::limits())?;
        Ok(upload
            .upload_checkpoint(&self.archive_domain, source(&sources, &self.cluster)?)
            .await?)
    }

    async fn tail(
        &self,
        upload: &CellGroupArchiveUpload,
        checkpoint: &CellGroupArchiveReference,
    ) -> Result<CellGroupArchiveUploadedTail> {
        let group = self.cluster.voters[0]
            .log
            .cell_group(&self.cluster.birth.route().history)?;
        let root = self.cluster.voters[0].owner.as_ref().unwrap().manifest();
        Ok(upload
            .upload_tail(&self.archive_domain, &self.tails, checkpoint, &group, root)
            .await?)
    }

    async fn publish(
        &self,
        upload: &CellGroupArchiveUpload,
        uploaded: &CellGroupArchiveUploadedTail,
    ) -> Result<CellGroupArchiveCoverage> {
        let prepared = upload
            .prepare_publication(
                &self.archive_domain,
                &self.tails,
                uploaded,
                receiver(&self.receivers, &self.destination, &self.cluster)?,
            )
            .await?;
        let saved = persist_archive_intent(&self.cluster, prepared.intent()).await?;
        assert_eq!(prepared.intent(), &saved);
        Ok(prepared.commit(&self.archive_domain).await?)
    }

    async fn collect(&self) -> Result<CellGroupArchiveCollectionReport> {
        Ok(self
            .gc_registry
            .collect(
                &self.gc_domain,
                &self.gc_owners,
                &self.gc_tails,
                Default::default(),
            )
            .await?)
    }

    async fn finish(self) -> Result<()> {
        self.archive_domain.shutdown().await;
        self.gc_domain.shutdown().await;
        self.cluster.close().await
    }
}

async fn next_upload(
    cluster: &Cluster,
    registry: &CellGroupArchiveRegistry,
    owners: &CellGroupArchiveUploadPool,
    tails: &CellGroupArchiveTailPool,
) -> Result<CellGroupArchiveUpload> {
    let intent = registry.prepare_upload(&cluster.domain).await?;
    let saved = persist_archive_intent(cluster, &intent).await?;
    let ticket = registry.reserve(&cluster.domain, &saved).await?;
    Ok(registry
        .open_upload(&cluster.domain, owners, &ticket, tails)
        .await?)
}

async fn control_path(remote: &dyn ObjectStore) -> Result<Path> {
    Ok(remote
        .list(None)
        .try_collect::<Vec<_>>()
        .await?
        .into_iter()
        .find(|m| m.location.as_ref().ends_with("/ownership/registry"))
        .context("registry path")?
        .location)
}

fn object_path(prefix: &str, kind: &str, object: &serde_json::Value) -> Result<Path> {
    let digest: Vec<u8> = serde_json::from_value(object["digest"].clone())?;
    Ok(Path::from(format!(
        "{prefix}/registries/{}/generations/{}/{kind}/{}-{}",
        hex::encode(serde_json::from_value::<Vec<u8>>(
            object["registry"].clone()
        )?),
        object["generation"],
        object["length"],
        hex::encode(digest)
    )))
}

async fn held_root_path(remote: &dyn ObjectStore, hold: &CellGroupArchiveHold) -> Result<Path> {
    let path = control_path(remote).await?;
    let prefix = path
        .as_ref()
        .strip_suffix("/ownership/registry")
        .context("registry namespace")?;
    object_path(
        prefix,
        "roots",
        &serde_json::to_value(hold)?["root"]["object"],
    )
}

pub(super) async fn complete_source_cut(rooted: bool) -> Result<()> {
    let mut s = Scenario::new(rooted).await?;
    let checkpoint = s.checkpoint(&s.upload).await?;
    let (_, original) = index(s.remote.as_ref(), &checkpoint).await?;
    checkpoint_fixture::advance_partition(
        &mut s.cluster,
        "alpha",
        &s.expected["alpha"],
        rooted,
        Some(2),
    )
    .await?;
    s.expected.insert(
        "alpha".into(),
        images::image(Some(&s.expected["alpha"]), "UPDATE value SET n=n+1")?,
    );
    let uploaded = s.tail(&s.upload, &checkpoint).await?;
    let (cp_path, _) = index(s.remote.as_ref(), &checkpoint).await?;
    let dependency = cell_objects(&cp_path, &original, "beta")[0].clone();
    // A reservation protects the whole in-progress generation before any head
    // exists. It cannot justify publishing a missing dependency.
    assert_eq!(s.collect().await?.deleted_objects, 0);
    let gate = s.remote.hold(dependency.clone());
    let mut pending = Box::pin(s.upload.prepare_publication(
        &s.archive_domain,
        &s.tails,
        &uploaded,
        receiver(&s.receivers, &s.destination, &s.cluster)?,
    ));
    let entered = Box::pin(tokio::time::timeout(
        Duration::from_secs(5),
        gate.entered.notified(),
    ));
    match futures_util::future::select(entered, pending.as_mut()).await {
        futures_util::future::Either::Left((result, _)) => result?,
        futures_util::future::Either::Right(_) => {
            anyhow::bail!("publication ended before delayed B")
        }
    }
    assert!(matches!(
        s.registry.prepare_acquire(&s.cluster.domain).await,
        Err(CellGroupArchiveError::Unconfirmed)
    ));
    // Source authority was captured with the tail, before the source advanced.
    // Another cell can commit without invalidating that immutable committed cut.
    checkpoint_fixture::advance_partition(
        &mut s.cluster,
        "beta",
        &s.expected["beta"],
        rooted,
        Some(2),
    )
    .await?;
    let later = s.cluster.voters[0]
        .owner
        .as_ref()
        .unwrap()
        .manifest()
        .marker()
        .clone();
    s.remote.clear();
    gate.release.notify_one();
    let prepared = pending.await?;
    let intent = persist_archive_intent(&s.cluster, prepared.intent()).await?;
    assert_eq!(prepared.intent(), &intent);
    let coverage = prepared.commit(&s.archive_domain).await?;
    assert!(coverage.marker().position().index < later.position().index);
    tail_fixture::check_images(&s.cluster, coverage.recovery().manifest(), &s.expected).await?;
    let hold = coverage.hold().clone();
    drop(coverage);
    // A later A cut still includes unchanged B. Corrupt B on the actual store,
    // and no new head or remote reference may be created.
    let next = next_upload(&s.cluster, &s.registry, &s.owners, &s.tails).await?;
    let extended = next
        .extend_tail(
            &s.archive_domain,
            &s.tails,
            uploaded.reference(),
            &s.cluster.voters[0]
                .log
                .cell_group(&s.cluster.birth.route().history)?,
            s.cluster.voters[0].owner.as_ref().unwrap().manifest(),
        )
        .await?;
    let before = s
        .remote
        .get(&control_path(s.remote.as_ref()).await?)
        .await?
        .bytes()
        .await?;
    let bytes = s.remote.inner.get(&dependency).await?.bytes().await?;
    let mut corrupt = bytes.to_vec();
    corrupt[0] ^= 0x80;
    s.remote.inner.put(&dependency, corrupt.into()).await?;
    assert!(next
        .prepare_publication(
            &s.archive_domain,
            &s.tails,
            &extended,
            receiver(&s.receivers, &s.destination, &s.cluster)?
        )
        .await
        .is_err());
    let after = s
        .remote
        .get(&control_path(s.remote.as_ref()).await?)
        .await?
        .bytes()
        .await?;
    assert_eq!(before, after);
    let deletes = s.remote.deletes.load(Ordering::Acquire);
    assert!(s.collect().await.is_err());
    assert_eq!(
        s.remote.deletes.load(Ordering::Acquire),
        deletes,
        "a partial mark must issue no DELETE"
    );
    s.remote.inner.put(&dependency, bytes.into()).await?;
    let restored = s
        .registry
        .verify_hold(
            &s.archive_domain,
            &hold,
            &s.tails,
            receiver(&s.receivers, &s.destination, &s.cluster)?,
        )
        .await?;
    tail_fixture::check_images(&s.cluster, restored.recovery().manifest(), &s.expected).await?;
    drop(restored);
    s.registry.abort(&s.archive_domain, &next.ticket()).await?;
    s.finish().await
}

pub(super) async fn holds_and_pending_parents(rooted: bool) -> Result<()> {
    let mut s = Scenario::new(rooted).await?;
    let first = s.checkpoint(&s.upload).await?;
    let first_tail = s.tail(&s.upload, &first).await?;
    let first_coverage = s.publish(&s.upload, &first_tail).await?;
    let first_hold = first_coverage.hold().clone();
    let first_root = held_root_path(s.remote.as_ref(), &first_hold).await?;
    drop(first_coverage);
    let intent = s.registry.prepare_acquire(&s.archive_domain).await?;
    let intent = persist_archive_intent(&s.cluster, &intent).await?;
    let reader = s.registry.acquire(&s.archive_domain, &intent).await?;
    // Keep a child reservation on the old head while a different publisher wins.
    let pending = next_upload(&s.cluster, &s.registry, &s.owners, &s.tails).await?;
    let newer = next_upload(&s.cluster, &s.registry, &s.owners, &s.tails).await?;
    checkpoint_fixture::advance_partition(
        &mut s.cluster,
        "alpha",
        &s.expected["alpha"],
        rooted,
        Some(2),
    )
    .await?;
    s.expected.insert(
        "alpha".into(),
        images::image(Some(&s.expected["alpha"]), "UPDATE value SET n=n+1")?,
    );
    let second = s.checkpoint(&newer).await?;
    let second_tail = s.tail(&newer, &second).await?;
    let second_coverage = s.publish(&newer, &second_tail).await?;
    let second_hold = second_coverage.hold().clone();
    drop(second_coverage);
    s.registry.release(&s.archive_domain, &first_hold).await?;
    s.collect().await?;
    assert!(
        s.remote.get(&first_root).await.is_ok(),
        "an independent reader hold protects the old root"
    );
    s.registry.release(&s.archive_domain, &reader).await?;
    let limits = CellGroupArchiveCollectionLimits {
        max_scan_objects: 1,
        max_delete_objects: 1,
    };
    // The prior inventory cannot supply metadata to the next one. Damage
    // the pending parent's root between scans, then restore its exact bytes.
    let bytes = s.remote.inner.get(&first_root).await?.bytes().await?;
    let mut corrupt = bytes.to_vec();
    corrupt[0] ^= 0x80;
    let deletes = s.remote.deletes.load(Ordering::Acquire);
    s.remote.inner.put(&first_root, corrupt.into()).await?;
    assert!(s.collect().await.is_err());
    assert_eq!(s.remote.deletes.load(Ordering::Acquire), deletes);
    s.remote.inner.put(&first_root, bytes.into()).await?;

    s.remote.object_gets.lock().unwrap().clear();
    let start = s.remote.gets.load(Ordering::Acquire);
    let scan = s
        .gc_registry
        .begin_collection(&s.gc_domain, &s.gc_owners, &s.gc_tails, limits)
        .await?;
    let verified = {
        let reads = s.remote.object_gets.lock().unwrap();
        let total = s.remote.gets.load(Ordering::Acquire) - start;
        let immutable: usize = reads.values().sum();
        let mut metadata = 0;
        for kind in ["/roots/", "/tails/", "/indexes/"] {
            let calls: usize = reads
                .iter()
                .filter(|(key, _)| key.as_ref().contains(kind))
                .map(|(_, count)| count)
                .sum();
            assert!(calls >= 2, "missing protected {kind}");
            metadata += calls;
        }
        eprintln!(
            "archive mark rooted={rooted} gets={total} immutable={immutable} metadata={metadata} unique={}",
            reads.len()
        );
        assert_eq!(
            immutable,
            reads.len(),
            "redundant immutable GET during mark"
        );
        assert_eq!(total - immutable, 2, "identity and registry reads");
        reads.len()
    };
    let CellGroupArchiveCollectionProgress::Pending(mut scan) =
        scan.scan_next(&s.gc_domain).await?
    else {
        anyhow::bail!("the archive inventory must span multiple turns");
    };
    assert!(s.remote.get(&first_root).await.is_ok());
    s.registry
        .abort(&s.archive_domain, &pending.ticket())
        .await?;
    // Release the parent between turns. This inventory must still protect
    // the entire cut captured by its original verified mark.
    let pinned = loop {
        match scan.scan_next(&s.gc_domain).await? {
            CellGroupArchiveCollectionProgress::Pending(next) => scan = next,
            CellGroupArchiveCollectionProgress::Complete(report) => break report,
        }
    };
    assert_eq!(verified, pinned.protected_objects);
    assert!(pinned.scanned_objects > 1);
    assert!(
        s.remote.get(&first_root).await.is_ok(),
        "the scan lost the pending child's parent from its captured mark"
    );
    // All old bytes still exist, but the current head's complete checkpoint
    // no longer owns the old checkpoint index. A new publisher cannot resurrect
    // that arbitrary old reference, even after successful physical replay.
    let unprotected = next_upload(&s.cluster, &s.registry, &s.owners, &s.tails).await?;
    let candidate = unprotected
        .extend_tail(
            &s.archive_domain,
            &s.tails,
            first_tail.reference(),
            &s.cluster.voters[0]
                .log
                .cell_group(&s.cluster.birth.route().history)?,
            s.cluster.voters[0].owner.as_ref().unwrap().manifest(),
        )
        .await?;
    let control = control_path(s.remote.as_ref()).await?;
    let before = s.remote.inner.get(&control).await?.bytes().await?;
    assert!(matches!(
        unprotected
            .prepare_publication(
                &s.archive_domain,
                &s.tails,
                &candidate,
                receiver(&s.receivers, &s.destination, &s.cluster)?
            )
            .await,
        Err(CellGroupArchiveError::Invalid(
            "unprotected inherited archive object"
        ))
    ));
    assert_eq!(s.remote.inner.get(&control).await?.bytes().await?, before);
    s.registry
        .abort(&s.archive_domain, &unprotected.ticket())
        .await?;
    drop(candidate);
    drop(unprotected);
    let deletes = s.remote.deletes.load(Ordering::Acquire);
    assert!(matches!(
        s.gc_registry
            .collect(&s.gc_domain, &s.gc_owners, &s.gc_tails, limits,)
            .await,
        Err(CellGroupArchiveError::Limit)
    ));
    assert_eq!(s.remote.deletes.load(Ordering::Acquire), deletes);
    assert!(s.remote.get(&first_root).await.is_ok());
    let mut scan = s
        .gc_registry
        .begin_collection(&s.gc_domain, &s.gc_owners, &s.gc_tails, limits)
        .await?;
    let reclaimed = loop {
        match scan.scan_next(&s.gc_domain).await? {
            CellGroupArchiveCollectionProgress::Pending(next) => {
                assert_eq!(s.remote.deletes.load(Ordering::Acquire), deletes);
                scan = next;
            }
            CellGroupArchiveCollectionProgress::Complete(report) => break report,
        }
    };
    assert!(reclaimed.revision > pinned.revision);
    assert!(reclaimed.scanned_objects > 1);
    assert_eq!(reclaimed.deleted_objects, 1);
    s.collect().await?;
    assert!(matches!(
        s.remote.get(&first_root).await,
        Err(object_store::Error::NotFound { .. })
    ));
    let recovered = s
        .registry
        .verify_hold(
            &s.archive_domain,
            &second_hold,
            &s.tails,
            receiver(&s.receivers, &s.destination, &s.cluster)?,
        )
        .await?;
    tail_fixture::check_images(&s.cluster, recovered.recovery().manifest(), &s.expected).await?;
    drop(recovered);
    // Retired tokens and allocations do not resurrect an owner on retry.
    assert!(s
        .registry
        .acquire(&s.archive_domain, &intent)
        .await
        .is_err());
    assert!(s
        .registry
        .open_upload(&s.archive_domain, &s.owners, &pending.ticket(), &s.tails)
        .await
        .is_err());
    s.finish().await
}

pub(super) async fn competing_publication_cas(
    rooted: bool,
    store: Arc<dyn ObjectStore>,
) -> Result<()> {
    let s = Scenario::with_store(
        rooted,
        Default::default(),
        archive_store::Store::around(store),
    )
    .await?;
    let checkpoint = s.checkpoint(&s.upload).await?;
    let uploaded = s.tail(&s.upload, &checkpoint).await?;
    let prepared = s
        .upload
        .prepare_publication(
            &s.archive_domain,
            &s.tails,
            &uploaded,
            receiver(&s.receivers, &s.destination, &s.cluster)?,
        )
        .await?;
    let saved = persist_archive_intent(&s.cluster, prepared.intent()).await?;
    let gate = s.remote.hold_publication();
    let mut publishing = Box::pin(prepared.commit(&s.archive_domain));
    let entered = Box::pin(tokio::time::timeout(
        Duration::from_secs(5),
        gate.entered.notified(),
    ));
    match futures_util::future::select(entered, publishing.as_mut()).await {
        futures_util::future::Either::Left((result, _)) => result?,
        futures_util::future::Either::Right(_) => anyhow::bail!("publication missed the CAS gate"),
    }
    // A second owner takes the version used by the already-entered CAS.
    let competing = s.gc_registry.prepare_upload(&s.gc_domain).await?;
    let competing = persist_archive_intent(&s.cluster, &competing).await?;
    let ticket = s.gc_registry.reserve(&s.gc_domain, &competing).await?;
    s.remote
        .deny_generation_writes
        .store(true, Ordering::Release);
    // The first CAS loses. The successful retry also loses its provider reply.
    s.remote.lose_put_response.store(true, Ordering::Release);
    gate.release.notify_one();
    let coverage = publishing
        .await
        .context("publish verified cut after competing reservation")?;
    tail_fixture::check_images(&s.cluster, coverage.recovery().manifest(), &s.expected).await?;
    let hold = coverage.hold().clone();
    drop(coverage);
    drop(uploaded);

    s.gc_registry.abort(&s.gc_domain, &ticket).await?;
    let recovered = s
        .registry
        .reconcile_publication(
            &s.archive_domain,
            &saved,
            &s.tails,
            receiver(&s.receivers, &s.destination, &s.cluster)?,
        )
        .await?;
    assert_eq!(recovered.hold(), &hold);
    drop(recovered);
    s.registry.release(&s.archive_domain, &hold).await?;
    s.finish().await
}

pub(super) async fn uncertain_publication(rooted: bool) -> Result<()> {
    let mut s = Scenario::new(rooted).await?;
    let checkpoint = s.checkpoint(&s.upload).await?;
    let uploaded = s.tail(&s.upload, &checkpoint).await?;
    let prepared = s
        .upload
        .prepare_publication(
            &s.archive_domain,
            &s.tails,
            &uploaded,
            receiver(&s.receivers, &s.destination, &s.cluster)?,
        )
        .await?;
    let saved = persist_archive_intent(&s.cluster, prepared.intent()).await?;
    let path = control_path(s.remote.as_ref()).await?;
    let gate = s
        .remote
        .hold_after(path, s.remote.puts.load(Ordering::Acquire) + 1);
    s.remote.lose_put_response.store(true, Ordering::Release);
    let mut pending = Box::pin(prepared.commit(&s.archive_domain));
    let entered = Box::pin(tokio::time::timeout(
        Duration::from_secs(5),
        gate.entered.notified(),
    ));
    match futures_util::future::select(entered, pending.as_mut()).await {
        futures_util::future::Either::Left((result, _)) => result?,
        futures_util::future::Either::Right(_) => anyhow::bail!("commit ended before readback cut"),
    }
    drop(pending); // The conditional write landed, but the producer has no reply.
    s.remote.clear();
    gate.release.notify_one();
    assert_eq!(s.tails.usage().operations, 0);
    assert_eq!(s.receivers.usage().sources, 0);
    for voter in &mut s.cluster.voters {
        drop(voter.owner.take());
        drop(voter.held.take());
        voter.log.close().await?;
    }
    let puts = s.remote.puts.load(Ordering::Acquire);
    let coverage = s
        .registry
        .reconcile_publication(
            &s.archive_domain,
            &saved,
            &s.tails,
            receiver(&s.receivers, &s.destination, &s.cluster)?,
        )
        .await?;
    tail_fixture::check_images(&s.cluster, coverage.recovery().manifest(), &s.expected).await?;
    assert_eq!(
        s.remote.puts.load(Ordering::Acquire),
        puts,
        "reconciliation must not reallocate or republish"
    );
    assert!(
        s.registry.reserve(&s.archive_domain, &saved).await.is_err(),
        "serialized publication intents are not publishing authority"
    );
    let hold = coverage.hold().clone();
    drop(coverage);
    s.registry.release(&s.archive_domain, &hold).await?;
    assert!(s
        .registry
        .reconcile_publication(
            &s.archive_domain,
            &saved,
            &s.tails,
            receiver(&s.receivers, &s.destination, &s.cluster)?
        )
        .await
        .is_err());
    s.finish().await
}

pub(super) async fn delayed_delete(rooted: bool) -> Result<()> {
    let s = Scenario::new(rooted).await?;
    let first = s.checkpoint(&s.upload).await?;
    let (old_index, old_metadata) = index(s.remote.as_ref(), &first).await?;
    s.registry
        .abort(&s.archive_domain, &s.upload.ticket())
        .await?;
    let gate = s.remote.hold_delete(old_index.clone());
    let mut collection = Box::pin(s.gc_registry.collect(
        &s.gc_domain,
        &s.gc_owners,
        &s.gc_tails,
        Default::default(),
    ));
    let entered = Box::pin(tokio::time::timeout(
        Duration::from_secs(5),
        gate.entered.notified(),
    ));
    match futures_util::future::select(entered, collection.as_mut()).await {
        futures_util::future::Either::Left((result, _)) => result?,
        futures_util::future::Either::Right(_) => {
            anyhow::bail!("collector ended before held DELETE")
        }
    }
    let next = next_upload(&s.cluster, &s.registry, &s.owners, &s.tails).await?;
    let second = s.checkpoint(&next).await?;
    let (new_index, new_metadata) = index(s.remote.as_ref(), &second).await?;
    assert_ne!(first.generation(), second.generation());
    assert_ne!(old_index, new_index);
    assert_eq!(
        old_metadata["chunks"][0]["object"]["digest"],
        new_metadata["chunks"][0]["object"]["digest"]
    );
    assert_ne!(
        old_metadata["chunks"][0]["object"]["generation"],
        new_metadata["chunks"][0]["object"]["generation"]
    );
    let uploaded = s.tail(&next, &second).await?;
    let coverage = s.publish(&next, &uploaded).await?;
    let hold = coverage.hold().clone();
    drop(coverage);
    gate.release.notify_one();
    assert!(collection.await?.deleted_objects > 0);
    assert!(s.remote.get(&old_index).await.is_err());
    assert!(s.remote.get(&new_index).await.is_ok());
    let recovered = s
        .registry
        .verify_hold(
            &s.archive_domain,
            &hold,
            &s.tails,
            receiver(&s.receivers, &s.destination, &s.cluster)?,
        )
        .await?;
    tail_fixture::check_images(&s.cluster, recovered.recovery().manifest(), &s.expected).await?;
    drop(recovered);
    s.finish().await
}

pub(super) async fn registry_identity_and_intents(rooted: bool) -> Result<()> {
    let mut s = Scenario::new(rooted).await?;
    let first = s.registry.prepare_upload(&s.archive_domain).await?;
    let stale = s.registry.prepare_upload(&s.archive_domain).await?;
    assert_ne!(
        first, stale,
        "distinct callers must not share an allocation"
    );
    let saved = persist_archive_intent(&s.cluster, &first).await?;
    let ticket = s.registry.reserve(&s.archive_domain, &saved).await?;
    let puts = s.remote.puts.load(Ordering::Acquire);
    assert_eq!(s.registry.reserve(&s.archive_domain, &saved).await?, ticket);
    assert!(s.registry.reserve(&s.archive_domain, &stale).await.is_err());
    assert_eq!(s.remote.puts.load(Ordering::Acquire), puts);
    s.registry.abort(&s.archive_domain, &ticket).await?;
    let puts = s.remote.puts.load(Ordering::Acquire);
    assert!(s.registry.reserve(&s.archive_domain, &saved).await.is_err());
    assert_eq!(
        s.remote.puts.load(Ordering::Acquire),
        puts,
        "an aborted allocation never reappears"
    );
    let next = s.registry.prepare_upload(&s.archive_domain).await?;
    let saved = persist_archive_intent(&s.cluster, &next).await?;
    let newer = s.registry.reserve(&s.archive_domain, &saved).await?;
    assert!(newer.generation() > ticket.generation());

    // Opening requires the owner's persisted identity. Counter loss refuses and
    // cannot be repaired by creating a new identity in the same namespace.
    let path = control_path(s.remote.as_ref()).await?;
    let identity_path = Path::from(
        path.as_ref()
            .replace("/ownership/registry", "/ownership/identity"),
    );
    let identity = s.remote.inner.get(&identity_path).await?.bytes().await?;
    s.remote.inner.delete(&path).await?;
    assert!(s
        .registry
        .archive()
        .open_registry(&s.archive_domain, s.registry.creation())
        .await
        .is_err());
    let fresh = s
        .registry
        .archive()
        .prepare_registry_creation(&s.archive_domain, s.cluster.birth.route().clone())
        .await?;
    let saved = persist_archive_intent(&s.cluster, fresh.intent()).await?;
    assert_ne!(&saved, s.registry.creation());
    assert!(fresh.commit(&s.archive_domain).await.is_err());
    assert!(s.remote.inner.get(&path).await.is_err());
    assert_eq!(
        s.remote.inner.get(&identity_path).await?.bytes().await?,
        identity
    );
    // The unavailable S3 metadata does not stop the independent local quorum.
    checkpoint_fixture::advance_partition(
        &mut s.cluster,
        "alpha",
        &s.expected["alpha"],
        rooted,
        Some(2),
    )
    .await?;

    // Losing the identity-create response leaves no permission to initialize or
    // reset a registry on restart. A serialized intent is opening metadata only.
    let uncertain = CellGroupArchivePool::new(Default::default())?.for_group(
        s.remote.clone(),
        Path::from("uncertain-initialization"),
        s.cluster.birth.route().history,
    )?;
    let creation = uncertain
        .prepare_registry_creation(&s.archive_domain, s.cluster.birth.route().clone())
        .await?;
    let saved = persist_archive_intent(&s.cluster, creation.intent()).await?;
    s.remote.lose_put_response.store(true, Ordering::Release);
    assert!(matches!(
        creation.commit(&s.archive_domain).await,
        Err(CellGroupArchiveError::Unconfirmed)
    ));
    assert!(uncertain
        .open_registry(&s.archive_domain, &saved)
        .await
        .is_err());
    let controls: Vec<_> = s
        .remote
        .list(Some(&Path::from("uncertain-initialization")))
        .try_collect()
        .await?;
    assert_eq!(controls.len(), 1);
    assert!(controls[0]
        .location
        .as_ref()
        .ends_with("/ownership/identity"));
    s.finish().await
}

pub(super) async fn source_owner_lifetimes(rooted: bool) -> Result<()> {
    let mut s = Scenario::with_owner_limits(
        rooted,
        CellGroupArchiveUploadLimits {
            max_owners: 2,
            ..Default::default()
        },
    )
    .await?;
    assert_eq!(s.owners.usage().operations, 1);
    let checkpoint = s.checkpoint(&s.upload).await?;
    let first = s.tail(&s.upload, &checkpoint).await?;
    assert_eq!(s.owners.usage().operations, 2);
    let retained = first.clone();
    drop(first);
    assert_eq!(
        s.owners.usage().operations,
        2,
        "clones retain the source witness owner"
    );
    assert!(matches!(s.tail(&s.upload, &checkpoint).await,
        Err(error) if error.downcast_ref::<CellGroupArchiveError>().is_some_and(|e| matches!(e, CellGroupArchiveError::Busy))));
    assert_eq!(s.tails.usage().operations, 0);
    checkpoint_fixture::advance_partition(
        &mut s.cluster,
        "alpha",
        &s.expected["alpha"],
        rooted,
        Some(2),
    )
    .await?;
    s.expected.insert(
        "alpha".into(),
        images::image(Some(&s.expected["alpha"]), "UPDATE value SET n=n+1")?,
    );
    let _persistent_locator = retained.into_reference();
    assert_eq!(s.owners.usage().operations, 1);
    let latest = s.tail(&s.upload, &checkpoint).await?;
    assert_eq!(s.owners.usage().operations, 2);
    let coverage = s.publish(&s.upload, &latest).await?;
    tail_fixture::check_images(&s.cluster, coverage.recovery().manifest(), &s.expected).await?;
    drop(coverage);
    drop(latest);
    assert_eq!(s.owners.usage().operations, 1);
    s.finish().await
}
