// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Real catalog CAS/archive I/O and voter disks, with a contract-test authority.
//! This is not Docker host fencing or fresh-incarnation serving qualification.
use super::*;
use cellule::raft::hosting::{DisasterFenceAuthority, VersionKeys, VersionSigningKey};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

#[path = "cell_group_disaster_activation.rs"]
mod activation;
#[path = "cell_group_disaster_seed.rs"]
mod seed;
pub(crate) use activation::{
    activate_quorum, all_disks_deleted, all_disks_deleted_rooted, all_disks_deleted_with,
    facets_disaster, filesystem_disaster, registered_receipts, sealed_split_activation,
    sealed_split_restores_parent,
};
pub(super) use seed::seed_engine;

#[derive(Default)]
struct Authority {
    fences: AtomicUsize,
    verifications: AtomicUsize,
    permanently_stopped: AtomicBool,
    lose_response: AtomicBool,
    reject: AtomicBool,
    held_verification: std::sync::Mutex<Option<Arc<archive_store::Gate>>>,
}

impl DisasterFenceAuthority<CellGroupDisasterFenceRequest> for Authority {
    fn fence<'a>(
        &'a self,
        request: &'a CellGroupDisasterFenceRequest,
    ) -> futures_util::future::BoxFuture<'a, Result<Vec<u8>>> {
        Box::pin(async move {
            self.fences.fetch_add(1, Ordering::AcqRel);
            self.permanently_stopped.store(true, Ordering::Release);
            if self.lose_response.swap(false, Ordering::AcqRel) {
                anyhow::bail!("lost authority response after fence");
            }
            Ok(request.digest().to_vec())
        })
    }

    fn verify<'a>(
        &'a self,
        request: &'a CellGroupDisasterFenceRequest,
        evidence: &'a [u8],
    ) -> futures_util::future::BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.verifications.fetch_add(1, Ordering::AcqRel);
            anyhow::ensure!(
                self.permanently_stopped.load(Ordering::Acquire),
                "no external fence"
            );
            anyhow::ensure!(
                !self.reject.load(Ordering::Acquire),
                "independent verification rejected"
            );
            anyhow::ensure!(evidence == request.digest(), "foreign fence evidence");
            let gate = self.held_verification.lock().unwrap().take();
            if let Some(gate) = gate {
                gate.entered.notify_one();
                gate.release.notified().await;
            }
            Ok(())
        })
    }
}

struct Scenario {
    cluster: Cluster,
    expected: std::collections::BTreeMap<String, Vec<u8>>,
    remote: Arc<archive_store::Store>,
    archives: CellGroupArchivePool,
    tails: CellGroupArchiveTailPool,
    receivers: CellGroupCheckpointPool,
    destination: ArchiveDestination,
    request: CellGroupRecoveryRequest,
    alternate: CellGroupRecoveryRequest,
    competing: DirectoryMutation,
    checkpoint: CellGroupArchiveReference,
    authority: Authority,
    original_head: [u8; 32],
}

/// Reserve two children that split the cluster's group, on members and nodes
/// numbered from `first`, and plan the split. It owns the topology and can
/// still be cancelled.
async fn planned_split(cluster: &Cluster, first: u8) -> Result<DirectoryMutation> {
    let directory = &cluster.directory;
    let domain = &cluster.domain;
    let route = cluster.birth.route().clone();
    let view = domain.run(directory.observe()).await??;
    let (left, right) = route.range.split(cell_routing_key(
        route.history.namespace,
        &CellId::new("pivot")?,
    ))?;
    let mut children = Vec::new();
    for (id, range) in [(41u8, left), (42, right)] {
        let child = directory.prepare_group_birth(CellGroupBirthSpec {
            history: GroupHistory {
                group: GroupId::new([id; 16])?,
                incarnation: IncarnationId::new([id + 10; 16])?,
                ..route.history
            },
            range,
            epoch: RouteEpoch::new(2)?,
            creation: ProposalId::new([id + 20; 16])?,
            voters: (first..first + 3)
                .map(|n| {
                    Ok(InitialMember {
                        member: MemberId::new(n.into())?,
                        node: NodeId::new([n; 16])?,
                    })
                })
                .collect::<Result<_>>()?,
            learners: vec![],
        })?;
        domain.run(directory.reserve_group_birth(&child)).await??;
        children.push(child.route().clone());
    }
    let plan = directory.prepare_replacement(
        &view,
        ProposalId::new([43; 16])?,
        std::slice::from_ref(&route),
        &children,
    )?;
    domain.run(directory.plan_transition(&plan)).await??;
    Ok(plan)
}

/// Plan, prepare and authorize the seal of a split of the cluster's group,
/// leaving the transition owning topology where it can no longer be cancelled.
async fn authorized_split(cluster: &Cluster) -> Result<DirectoryMutation> {
    let plan = Box::pin(planned_split(cluster, 1)).await?;
    let (directory, domain) = (&cluster.directory, &cluster.domain);
    domain
        .run(directory.prepare_transition(&plan, [15; 32]))
        .await??;
    domain
        .run(directory.authorize_transition_seal(&plan))
        .await??;
    Ok(plan)
}

impl Scenario {
    async fn new(rooted: bool, store: Arc<dyn object_store::ObjectStore>) -> Result<Self> {
        Box::pin(Self::with_workload(rooted, store, None)).await
    }

    async fn with_workload(
        rooted: bool,
        store: Arc<dyn object_store::ObjectStore>,
        workload: Option<&mut activation::ReceiptWorkload>,
    ) -> Result<Self> {
        Box::pin(Self::with_options(rooted, store, workload, None)).await
    }

    /// With `split`, the source is the only parent of a split whose seal was
    /// authorized and never published. The request then binds that plan.
    async fn with_options(
        rooted: bool,
        store: Arc<dyn object_store::ObjectStore>,
        mut workload: Option<&mut activation::ReceiptWorkload>,
        split: Option<&mut Option<DirectoryMutation>>,
    ) -> Result<Self> {
        let remote = archive_store::Store::around(store);
        let mut cluster = Cluster::with_store_birth(
            Default::default(),
            tempfile::tempdir()?,
            Arc::new(DirectFileSystem),
            workload
                .as_ref()
                .map_or([6; 32], |w| w.class.schema_digest()),
            remote.clone(),
            ClusterBirthOptions {
                group: GroupId::new([3; 16])?,
                image_storage: if rooted {
                    RaftImageStorage::Extents
                } else {
                    RaftImageStorage::Materialized
                },
                minimum: Durability::Quorum,
                log: Default::default(),
            },
        )
        .await?;
        cluster.elect().await?;
        let mut expected =
            checkpoint_fixture::enroll_images(&mut cluster, rooted, false, 0, 8192).await?;
        let archives = CellGroupArchivePool::new(Default::default())?;
        let binding = cluster
            .directory
            .prepare_group_archive_binding(&cluster.domain, &archives, &cluster.birth)
            .await?;
        let registry = binding.commit(&cluster.domain).await?;
        let owners = CellGroupArchiveUploadPool::new(Default::default())?;
        let tails = CellGroupArchiveTailPool::new(Default::default())?;
        let intent = registry.prepare_upload(&cluster.domain).await?;
        let ticket = registry.reserve(&cluster.domain, &intent).await?;
        let upload = registry
            .open_upload(&cluster.domain, &owners, &ticket, &tails)
            .await?;
        let sources = CellGroupCheckpointPool::new(checkpoint_fixture::limits())?;
        let checkpoint = upload
            .upload_checkpoint(&cluster.domain, source(&sources, &cluster)?)
            .await?;
        // Put registered receipts and client-floor maintenance in the archived
        // LTX tail, after the independent base checkpoint was uploaded.
        if let Some(workload) = workload.as_mut() {
            Box::pin(workload.populate(&mut cluster, &mut expected)).await?;
        }
        let group = cluster.voters[0]
            .log
            .cell_group(&cluster.birth.route().history)?;
        let uploaded = upload
            .upload_tail(
                &cluster.domain,
                &tails,
                &checkpoint,
                &group,
                cluster.voters[0].owner.as_ref().unwrap().manifest(),
            )
            .await?;
        drop(group);
        let destination = destination(&cluster).await?;
        let receivers = CellGroupCheckpointPool::new(checkpoint_fixture::limits())?;
        let coverage = upload
            .prepare_publication(
                &cluster.domain,
                &tails,
                &uploaded,
                receiver(&receivers, &destination, &cluster)?,
            )
            .await?
            .commit(&cluster.domain)
            .await?;
        let hold = coverage.hold().clone();
        drop(coverage);
        if let Some(workload) = workload.filter(|workload| workload.overwrites_archived_cut()) {
            let (overwritten, overwrite_index) =
                Box::pin(workload.overwrite_after_archive(&mut cluster)).await?;
            anyhow::ensure!(
                overwritten != expected["alpha"]
                    && overwrite_index > hold.marker().position().index,
                "the source did not advance beyond the selected filesystem archive"
            );
            let newer_intent = registry.prepare_upload(&cluster.domain).await?;
            let ticket = registry.reserve(&cluster.domain, &newer_intent).await?;
            let newer = registry
                .open_upload(&cluster.domain, &owners, &ticket, &tails)
                .await?;
            let base = newer
                .upload_checkpoint(&cluster.domain, source(&sources, &cluster)?)
                .await?;
            let group = cluster.voters[0]
                .log
                .cell_group(&cluster.birth.route().history)?;
            let tail = newer
                .upload_tail(
                    &cluster.domain,
                    &tails,
                    &base,
                    &group,
                    cluster.voters[0]
                        .owner
                        .as_ref()
                        .context("source owner")?
                        .manifest(),
                )
                .await?;
            let verification = destination_at(
                &cluster,
                rooted,
                Arc::new(DirectFileSystem),
                cluster._root.path().join("newer-filesystem-cut"),
                cluster.birth.route().clone(),
            )
            .await?;
            let newer = newer
                .prepare_publication(
                    &cluster.domain,
                    &tails,
                    &tail,
                    receiver(&receivers, &verification, &cluster)?,
                )
                .await?
                .commit(&cluster.domain)
                .await?;
            anyhow::ensure!(
                newer.marker().position().index >= overwrite_index && newer.hold() != &hold,
                "archive verification did not cover the later filesystem write"
            );
            let mut current = expected.clone();
            current.insert("alpha".into(), overwritten);
            tail_fixture::check_images(&cluster, newer.recovery().manifest(), &current).await?;
        }
        let route = cluster.birth.route();
        let target = cluster.directory.prepare_group_birth(CellGroupBirthSpec {
            history: GroupHistory {
                group: GroupId::new([70; 16])?,
                incarnation: IncarnationId::new([71; 16])?,
                ..route.history
            },
            range: route.range.clone(),
            epoch: RouteEpoch::new(2)?,
            creation: ProposalId::new([72; 16])?,
            voters: (11..=13)
                .map(|n| InitialMember {
                    member: MemberId::new(n).unwrap(),
                    node: NodeId::new([n as u8 + 100; 16]).unwrap(),
                })
                .collect(),
            learners: vec![],
        })?;
        let transition = match split {
            Some(slot) => {
                let plan = Box::pin(authorized_split(&cluster)).await?;
                *slot = Some(cluster.directory.decode_mutation(plan.encode())?);
                Some(plan)
            }
            None => None,
        };
        let view = cluster.domain.run(cluster.directory.observe()).await??;
        let request = match &transition {
            Some(plan) => cluster.directory.prepare_transition_group_recovery(
                &view,
                ProposalId::new([73; 16])?,
                plan,
                &cluster.birth,
                &target,
                hold.clone(),
            )?,
            None => cluster.directory.prepare_group_recovery(
                &view,
                ProposalId::new([73; 16])?,
                &cluster.birth,
                &target,
                hold.clone(),
            )?,
        };
        let alternate = cluster.directory.prepare_group_recovery(
            &view,
            ProposalId::new([74; 16])?,
            &cluster.birth,
            &target,
            hold,
        )?;
        let competing_birth = cluster.directory.prepare_group_birth(CellGroupBirthSpec {
            history: GroupHistory {
                group: GroupId::new([80; 16])?,
                incarnation: IncarnationId::new([81; 16])?,
                ..route.history
            },
            range: route.range.clone(),
            epoch: RouteEpoch::new(2)?,
            creation: ProposalId::new([82; 16])?,
            voters: target.voters().to_vec(),
            learners: vec![],
        })?;
        let competing = cluster.directory.prepare_replacement(
            &view,
            ProposalId::new([75; 16])?,
            std::slice::from_ref(route),
            std::slice::from_ref(competing_birth.route()),
        )?;
        cluster
            .domain
            .run(cluster.directory.reserve_group_birth(&competing_birth))
            .await??;
        let saved: Vec<u8> = persist_archive_intent(&cluster, &request.encode().to_vec()).await?;
        assert_eq!(saved, request.encode());
        let decoded = cluster.directory.decode_group_recovery(&saved)?;
        assert_eq!(decoded.digest(), request.digest());
        assert_eq!(decoded.hold(), request.hold());
        Ok(Self {
            cluster,
            expected,
            remote,
            archives,
            tails,
            receivers,
            destination,
            request,
            alternate,
            competing,
            checkpoint,
            authority: Default::default(),
            original_head: view.digest(),
        })
    }

    fn fence<'a>(
        &'a self,
        directory: &'a RangeDirectory,
        request: &'a CellGroupRecoveryRequest,
    ) -> futures_util::future::BoxFuture<'a, Result<FencedCellGroupRecovery, CellGroupRecoveryError>>
    {
        // Repeated by-value recovery futures made the debug caller's polling
        // frame exceed the default test-thread stack before its first poll.
        // Keep the complete admitted operation owned behind this one boundary.
        Box::pin(async move {
            directory
                .fence_group_recovery(
                    &self.cluster.domain,
                    &self.archives,
                    &self.tails,
                    request,
                    receiver(&self.receivers, &self.destination, &self.cluster).unwrap(),
                    &self.authority,
                )
                .await
        })
    }

    async fn reopen(&self) -> Result<RangeDirectory> {
        let catalog = Catalog::new(self.remote.clone(), Default::default())?;
        let namespace = self
            .cluster
            .domain
            .run(catalog.existing_namespace(self.cluster.directory.namespace_config().clone()))
            .await??;
        Ok(RangeDirectory::new(namespace, Default::default())?)
    }

    async fn assert_closed(&self) -> Result<()> {
        let cluster = &self.cluster;
        assert!(matches!(
            cluster
                .domain
                .run(
                    cluster
                        .directory
                        .require_current_group_birth(&cluster.birth)
                )
                .await?,
            Err(CatalogError::Fenced)
        ));
        assert!(cluster
            .domain
            .run(
                cluster
                    .directory
                    .materialize_selected_group(cluster.birth.route())
            )
            .await?
            .is_err());
        assert!(cluster
            .domain
            .run(
                cluster
                    .directory
                    .bootstrap_group_member(&cluster.birth, &cluster.voters[0].log)
            )
            .await?
            .is_err());
        assert!(cluster
            .domain
            .run(
                cluster
                    .directory
                    .materialize_group_birth(self.request.replacement())
            )
            .await?
            .is_err());
        assert!(cluster
            .domain
            .run(cluster.directory.publish(&self.competing))
            .await?
            .is_err());
        let before = self.authority.fences.load(Ordering::Acquire);
        assert!(self
            .fence(&cluster.directory, &self.alternate)
            .await
            .is_err());
        assert_eq!(self.authority.fences.load(Ordering::Acquire), before);
        let catalog = Catalog::new(self.remote.clone(), Default::default())?;
        let namespace = cluster
            .domain
            .run(catalog.existing_namespace(self.cluster.directory.namespace_config().clone()))
            .await??;
        assert!(matches!(
            cluster
                .domain
                .run(namespace.freeze_births(ProposalId::new([80; 16])?, Duration::from_secs(5)))
                .await?,
            Err(CatalogError::Conflict(
                "disaster namespace cannot enter managed ownership"
            ))
        ));
        Ok(())
    }

    async fn finish(self) -> Result<()> {
        assert_eq!(self.receivers.usage().sources, 0);
        assert_eq!(self.tails.usage().operations, 0);
        self.destination.store.close();
        self.cluster.close().await
    }

    /// While the recovery lock exists, the split it binds still owns the
    /// topology but cannot advance.
    async fn split_locked(&self, plan: &DirectoryMutation) -> Result<()> {
        let directory = &self.cluster.directory;
        let domain = &self.cluster.domain;
        let (active, _) = domain
            .run(directory.active_transition())
            .await??
            .context("the locked split must still own topology")?;
        assert_eq!(active.encode(), plan.encode());
        for refused in [
            domain.run(directory.cancel_transition(plan)).await?.err(),
            domain
                .run(directory.authorize_transition_seal(plan))
                .await?
                .err(),
        ] {
            assert!(matches!(refused, Some(CatalogError::Fenced)));
        }
        Ok(())
    }

    /// Completion superseded the split in the same CAS that released the
    /// lock: it no longer owns topology and refuses every advance.
    async fn split_superseded(&self, plan: &DirectoryMutation) -> Result<()> {
        let directory = &self.cluster.directory;
        let domain = &self.cluster.domain;
        assert!(domain.run(directory.active_transition()).await??.is_none());
        for refused in [
            domain.run(directory.cancel_transition(plan)).await?.err(),
            domain
                .run(directory.authorize_transition_seal(plan))
                .await?
                .err(),
        ] {
            assert!(matches!(refused, Some(CatalogError::Fenced)));
        }
        Ok(())
    }
}

pub(crate) async fn cancel_import(
    rooted: bool,
    store: Arc<dyn object_store::ObjectStore>,
) -> Result<()> {
    let s = Box::new(Scenario::new(rooted, store).await?);
    let gate = fault::Gate::new(None);
    let target = destination_at(
        &s.cluster,
        rooted,
        Arc::new(fault::FaultFileSystem { gate: gate.clone() }),
        s.cluster._root.path().join("recovery-cancel"),
        s.request.replacement().route().clone(),
    )
    .await?;
    let pool = CellGroupRecoveryPool::new(Default::default())?;
    let scratch = ScratchPool::new(ScratchLimits {
        max_bytes: 32 * 1024 * 1024,
        max_files: 1,
    })?;
    let proof = s.fence(&s.cluster.directory, &s.request).await?;
    // The anonymous receive spool is disposable. Hold the durable destination
    // file, whose fsync must remain owned after cancellation, in either format.
    let release = gate.arm(if rooted {
        fault::HOLD_DEPENDENCY_SYNC
    } else {
        fault::HOLD_IMAGE_SYNC
    });
    let mut work = Box::pin(pool.prepare(
        &s.cluster.domain,
        proof,
        target.store,
        scratch.clone(),
        s.cluster._root.path().into(),
    ));
    let entered = Box::pin(tokio::time::timeout(
        Duration::from_secs(15),
        gate.entered.notified(),
    ));
    match futures_util::future::select(entered, work.as_mut()).await {
        futures_util::future::Either::Left((result, _)) => result?,
        futures_util::future::Either::Right((result, _)) => match result {
            Ok(_) => anyhow::bail!("import skipped physical dependency sync"),
            Err(error) => {
                return Err(error).context("import refused before physical dependency sync")
            }
        },
    }
    let (path, bytes) = gate
        .dependency_cut
        .lock()
        .unwrap()
        .clone()
        .context("physical destination sync cut")?;
    assert_eq!(
        path.parent(),
        Some(
            s.cluster
                ._root
                .path()
                .join("recovery-cancel")
                .join(if rooted { "extents" } else { "images" })
                .as_path()
        )
    );
    assert!(
        bytes > 0,
        "cancellation gate must cover actual imported bytes"
    );
    drop(work);
    assert_eq!(pool.usage().operations, 1);
    assert_eq!(s.receivers.usage().sources, 1);
    drop(release);
    let s = *s;
    let receivers = s.receivers.clone();
    s.cluster.close().await?;
    assert_eq!(pool.usage().operations, 0);
    assert_eq!(receivers.usage().sources, 0);
    assert_eq!(scratch.usage()?.reserved_bytes, 0);
    Ok(())
}

pub(crate) async fn import(rooted: bool, store: Arc<dyn object_store::ObjectStore>) -> Result<()> {
    let s = Box::new(Scenario::new(rooted, store).await?);
    let route = s.request.replacement().route().clone();
    let target = destination_at(
        &s.cluster,
        rooted,
        Arc::new(DirectFileSystem),
        s.cluster._root.path().join("recovery-import"),
        route.clone(),
    )
    .await?;
    let pool = CellGroupRecoveryPool::new(Default::default())?;
    let scratch = ScratchPool::new(ScratchLimits {
        max_bytes: 32 * 1024 * 1024,
        max_files: 1,
    })?;
    let proof = s.fence(&s.cluster.directory, &s.request).await?;
    let retained_proof = proof.clone();
    let bounded = CellGroupRecoveryPool::new(CellGroupRecoveryLimits {
        max_image_bytes: 512,
        max_restore_bytes: 512,
        ..Default::default()
    })?;
    assert!(matches!(
        bounded
            .prepare(
                &s.cluster.domain,
                proof.clone(),
                target.store.clone(),
                scratch.clone(),
                s.cluster._root.path().into()
            )
            .await,
        Err(CellGroupArchiveError::Limit)
    ));
    assert_eq!(bounded.usage().operations, 0);
    let source = proof.coverage().recovery().manifest().clone();
    let preparation = pool
        .prepare(
            &s.cluster.domain,
            proof,
            target.store.clone(),
            scratch.clone(),
            s.cluster._root.path().into(),
        )
        .await?;
    let marker = preparation.manifest().marker();
    let expected_marker = marker.clone();
    let expected_commitment = preparation.commitment();
    assert_eq!(marker.route(), &route);
    assert_eq!(
        marker.position(),
        LogPosition {
            index: LogIndex::new(1),
            term: Term::new(1)
        }
    );
    assert_eq!(marker.membership_revision(), 1);
    assert_eq!(marker.recovery_request(), Some(s.request.digest()));
    assert!(!marker.is_active());
    assert_ne!(preparation.commitment(), [0; 32]);
    assert_eq!(preparation.request().encode(), s.request.encode());
    assert_eq!(pool.usage().operations, 1);
    assert_eq!(scratch.usage()?.reserved_bytes, 0);
    tail_fixture::check_images(&s.cluster, preparation.manifest(), &s.expected).await?;
    let keys = VersionKeys::new(
        VersionSigningKey::new([91; 32], 100_000)?,
        vec![],
        Duration::from_secs(10),
    )?;
    for name in s.expected.keys() {
        let cell = CellId::new(name)?;
        let (old, old_pin) = source.pin_cell(&cell).context("old leaf")?;
        let (new, new_pin) = preparation.manifest().pin_cell(&cell).context("new leaf")?;
        assert_eq!(new.version.history.incarnation, route.history.incarnation);
        assert_ne!(new.version.history, old.version.history);
        assert_eq!(new.version.sequence.get(), 1);
        assert_eq!(new.enrollment.cell(), &new.version.history);
        assert_eq!(new.enrollment.creation(), s.request.operation());
        assert_eq!(new.enrollment.initial(), new.version.image);
        assert_eq!(new.effects, old.effects);
        assert_eq!(new.geometry, old.geometry);
        assert_eq!(new.witness.group, route.history);
        assert_eq!(new.witness.position, marker.position());
        assert_eq!(new.witness.proposal, s.request.operation());
        assert_eq!(new.last_mutation, marker.position());
        match (old_pin, new_pin) {
            (CellImagePin::Materialized(old), CellImagePin::Materialized(new)) => {
                assert_ne!(old.id(), new.id());
                assert_eq!(old.state(), new.state());
            }
            (CellImagePin::Extents(old), CellImagePin::Extents(new)) => {
                assert_ne!(old.reference(), new.reference());
                assert_ne!(
                    old.manifest().binding().history,
                    new.manifest().binding().history
                );
                for n in 0..old.manifest().geometry().extent_count() {
                    assert_eq!(old.manifest().extent(n), new.manifest().extent(n));
                }
            }
            (CellImagePin::Empty, CellImagePin::Empty) => {}
            _ => anyhow::bail!("recovery changed image representation"),
        }
        let old_token = keys.issue_cell(&old.observation(), route.schema_digest, 10)?;
        assert_eq!(
            keys.verify_cell(&old_token, &new.version.history, route.schema_digest, 11),
            Err(VersionError::WrongHistory)
        );
    }
    // Holding the result owns its admission. Refusal precedes physical work;
    // the replacement still has no local Raft mapping or startup permission.
    assert!(matches!(
        pool.prepare(
            &s.cluster.domain,
            retained_proof,
            target.store.clone(),
            scratch.clone(),
            s.cluster._root.path().into()
        )
        .await,
        Err(CellGroupArchiveError::Busy)
    ));
    for voter in &s.cluster.voters {
        assert!(voter.log.cell_group(&route.history).is_err());
    }
    let retained = preparation.manifest().clone();
    drop(preparation);
    assert_eq!(pool.usage().operations, 1);
    drop(retained);
    assert_eq!(pool.usage().operations, 0);
    // Exact retry produces the same imported genesis/commitment. A wrong route
    // cannot turn the fenced old data owner into a replacement data owner.
    let proof = s.fence(&s.cluster.directory, &s.request).await?;
    assert!(pool
        .prepare(
            &s.cluster.domain,
            proof,
            s.destination.store.clone(),
            scratch.clone(),
            s.cluster._root.path().into()
        )
        .await
        .is_err());
    assert_eq!(pool.usage().operations, 0);
    let proof = s.fence(&s.cluster.directory, &s.request).await?;
    let retried = pool
        .prepare(
            &s.cluster.domain,
            proof,
            target.store,
            scratch,
            s.cluster._root.path().into(),
        )
        .await?;
    tail_fixture::check_images(&s.cluster, retried.manifest(), &s.expected).await?;
    assert!(!retried.manifest().marker().is_active());
    assert_eq!(retried.manifest().marker(), &expected_marker);
    assert_eq!(retried.commitment(), expected_commitment);
    drop(retried);
    drop(source);
    s.assert_closed().await?;
    assert_eq!(pool.usage().operations, 0);
    assert_eq!(s.receivers.usage().sources, 0);
    let s = *s;
    s.cluster.close().await
}

pub(crate) async fn resume(rooted: bool, store: Arc<dyn object_store::ObjectStore>) -> Result<()> {
    let s = Box::pin(Scenario::new(rooted, store)).await?;
    let (path, index) = index(s.remote.as_ref(), &s.checkpoint).await?;
    let dependency = cell_objects(&path, &index, "beta")[0].clone();
    let bytes = s.remote.get(&dependency).await?.bytes().await?;
    let mut corrupt = bytes.to_vec();
    corrupt[0] ^= 1;
    s.remote.put(&dependency, corrupt.into()).await?;
    assert!(s.fence(&s.cluster.directory, &s.request).await.is_err());
    assert_eq!(s.authority.fences.load(Ordering::Acquire), 0);
    assert!(!s.authority.permanently_stopped.load(Ordering::Acquire));
    assert_eq!(
        s.cluster
            .domain
            .run(s.cluster.directory.observe())
            .await??
            .digest(),
        s.original_head
    );
    s.cluster
        .domain
        .run(
            s.cluster
                .directory
                .require_current_group_birth(&s.cluster.birth),
        )
        .await??;
    s.remote.put(&dependency, bytes.into()).await?;

    // Both the catalog CAS and the external stop can commit before their
    // responses are lost. Read back the exact lock, then resume that same fence.
    s.authority.lose_response.store(true, Ordering::Release);
    let head = s
        .remote
        .list(None)
        .try_collect::<Vec<_>>()
        .await?
        .into_iter()
        .find(|meta| meta.location.as_ref().ends_with("/cell-groups/head"))
        .context("directory head")?
        .location;
    let gate = s.remote.hold_put(head);
    let mut work = s.fence(&s.cluster.directory, &s.request);
    let entered = Box::pin(tokio::time::timeout(
        Duration::from_secs(15),
        gate.entered.notified(),
    ));
    match futures_util::future::select(entered, work.as_mut()).await {
        futures_util::future::Either::Left((result, _)) => result?,
        futures_util::future::Either::Right(_) => anyhow::bail!("recovery skipped topology lock"),
    }
    s.remote.lose_put_response.store(true, Ordering::Release);
    s.remote.clear_put();
    gate.release.notify_one();
    assert!(matches!(
        work.await,
        Err(CellGroupRecoveryError::Catalog(CatalogError::Fence(_)))
    ));
    assert!(!s.remote.lose_put_response.load(Ordering::Acquire));
    assert!(s.authority.permanently_stopped.load(Ordering::Acquire));
    assert_eq!(s.authority.fences.load(Ordering::Acquire), 1);
    s.assert_closed().await?;

    s.authority.reject.store(true, Ordering::Release);
    assert!(s.fence(&s.cluster.directory, &s.request).await.is_err());
    assert_eq!(s.authority.fences.load(Ordering::Acquire), 2);
    assert_eq!(s.authority.verifications.load(Ordering::Acquire), 1);
    s.assert_closed().await?;
    s.authority.reject.store(false, Ordering::Release);
    let proof = s.fence(&s.cluster.directory, &s.request).await?;
    assert_eq!(proof.request().encode(), s.request.encode());
    assert_eq!(proof.coverage().marker(), s.request.hold().marker());
    tail_fixture::check_images(
        &s.cluster,
        proof.coverage().recovery().manifest(),
        &s.expected,
    )
    .await?;
    for voter in &s.cluster.voters {
        assert_eq!(
            voter.owner.as_ref().unwrap().manifest().marker(),
            proof.coverage().marker()
        );
        assert!(voter
            .log
            .cell_group(&s.request.replacement().route().history)
            .is_err());
    }
    drop(proof);
    assert_eq!(s.authority.fences.load(Ordering::Acquire), 3);
    assert_eq!(s.authority.verifications.load(Ordering::Acquire), 3);
    s.assert_closed().await?;

    // Fresh catalog owner reconstructs intent from durable bytes and rechecks
    // complete physical data and the winning receipt, without calling fence.
    let directory = s.reopen().await?;
    let request = directory.decode_group_recovery(s.request.encode())?;
    s.authority.reject.store(true, Ordering::Release);
    assert!(s.fence(&directory, &request).await.is_err());
    assert_eq!(s.authority.fences.load(Ordering::Acquire), 3);
    s.authority.reject.store(false, Ordering::Release);
    let resumed = s.fence(&directory, &request).await?;
    tail_fixture::check_images(
        &s.cluster,
        resumed.coverage().recovery().manifest(),
        &s.expected,
    )
    .await?;
    assert_eq!(resumed.request().encode(), s.request.encode());
    drop(resumed);
    assert_eq!(s.authority.fences.load(Ordering::Acquire), 3);
    assert_eq!(s.authority.verifications.load(Ordering::Acquire), 5);
    s.finish().await
}

pub(crate) async fn topology_wins(
    rooted: bool,
    store: Arc<dyn object_store::ObjectStore>,
) -> Result<()> {
    let s = Box::pin(Scenario::new(rooted, store)).await?;
    let head = s
        .remote
        .list(None)
        .try_collect::<Vec<_>>()
        .await?
        .into_iter()
        .find(|meta| meta.location.as_ref().ends_with("/cell-groups/head"))
        .context("directory head")?
        .location;
    let gate = s.remote.hold_put(head);
    let mut work = Box::pin(s.fence(&s.cluster.directory, &s.request));
    let entered = Box::pin(tokio::time::timeout(
        Duration::from_secs(15),
        gate.entered.notified(),
    ));
    match futures_util::future::select(entered, work.as_mut()).await {
        futures_util::future::Either::Left((result, _)) => result?,
        futures_util::future::Either::Right(_) => anyhow::bail!("recovery skipped topology CAS"),
    }
    s.remote.clear_put();
    s.cluster
        .domain
        .run(s.cluster.directory.publish(&s.competing))
        .await??;
    gate.release.notify_one();
    assert!(work.await.is_err());
    assert_eq!(s.authority.fences.load(Ordering::Acquire), 0);
    assert!(!s.authority.permanently_stopped.load(Ordering::Acquire));
    assert!(s.fence(&s.cluster.directory, &s.request).await.is_err());
    assert_eq!(s.authority.fences.load(Ordering::Acquire), 0);
    s.finish().await
}

/// Bind `plan` to a recovery of the scenario's source onto `replacement`,
/// against the current directory root.
async fn bind_split(
    s: &Scenario,
    plan: &DirectoryMutation,
    operation: u8,
    replacement: &CellGroupBirthRequest,
) -> Result<std::result::Result<CellGroupRecoveryRequest, CatalogError>> {
    let view = s
        .cluster
        .domain
        .run(s.cluster.directory.observe())
        .await??;
    Ok(s.cluster.directory.prepare_transition_group_recovery(
        &view,
        ProposalId::new([operation; 16])?,
        plan,
        &s.cluster.birth,
        replacement,
        s.request.hold().clone(),
    ))
}

/// The fence refuses with `reason` before it claims the namespace, reserves
/// the replacement or calls the authority.
async fn refuses(s: &Scenario, request: &CellGroupRecoveryRequest, reason: &str) -> Result<()> {
    let directory = &s.cluster.directory;
    let before = s.cluster.domain.run(directory.observe()).await??.digest();
    let refused = s.fence(directory, request).await;
    assert!(
        matches!(
            &refused,
            Err(CellGroupRecoveryError::Catalog(CatalogError::Conflict(found))) if *found == reason
        ),
        "{reason}: {:?}",
        refused.err()
    );
    assert_eq!(s.authority.fences.load(Ordering::Acquire), 0);
    assert_eq!(
        s.cluster.domain.run(directory.observe()).await??.digest(),
        before
    );
    Ok(())
}

/// Recovery binds only the single parent of a split whose seal was
/// authorized. A planned or prepared split can still be cancelled instead.
/// Fresh replacement members exclude the children's as well as the parent's.
pub(crate) async fn sealed_split_refusals(
    rooted: bool,
    store: Arc<dyn object_store::ObjectStore>,
) -> Result<()> {
    let s = Box::pin(Scenario::new(rooted, store)).await?;
    let directory = &s.cluster.directory;
    let domain = &s.cluster.domain;
    let replacement = s.request.replacement();
    let route = s.cluster.birth.route();
    let birth = |group: u8,
                 range: CellRange,
                 epoch: u64,
                 voters: Vec<InitialMember>|
     -> Result<CellGroupBirthRequest> {
        Ok(directory.prepare_group_birth(CellGroupBirthSpec {
            history: GroupHistory {
                group: GroupId::new([group; 16])?,
                incarnation: IncarnationId::new([group + 1; 16])?,
                ..route.history
            },
            range,
            epoch: RouteEpoch::new(epoch)?,
            creation: ProposalId::new([group + 2; 16])?,
            voters,
            learners: vec![],
        })?)
    };
    // A one-to-one replacement has no transition shape, and a merge has more
    // than one parent to restore.
    assert!(matches!(
        bind_split(&s, &s.competing, 90, replacement).await?,
        Err(CatalogError::Invalid("transition split or merge shape"))
    ));
    let (left, right) = route.range.split(cell_routing_key(
        route.history.namespace,
        &CellId::new("pivot")?,
    ))?;
    let voters = replacement.voters().to_vec();
    let merge = directory.prepare_merge(
        &domain.run(directory.observe()).await??,
        ProposalId::new([100; 16])?,
        &[
            birth(101, left, 2, voters.clone())?.route().clone(),
            birth(104, right, 2, voters.clone())?.route().clone(),
        ],
        birth(107, route.range.clone(), 3, voters.clone())?.route(),
    )?;
    // The children run on members and nodes of their own, so a replacement can
    // reuse a child's identity without reusing the parent's.
    let plan = Box::pin(planned_split(&s.cluster, 121)).await?;
    let only_parent = "transition recovery requires the split's only parent";
    let child_group = directory.prepare_group_birth(CellGroupBirthSpec {
        history: GroupHistory {
            group: GroupId::new([41; 16])?,
            ..replacement.route().history
        },
        range: replacement.route().range.clone(),
        epoch: RouteEpoch::new(2)?,
        creation: ProposalId::new([110; 16])?,
        voters: voters.clone(),
        learners: vec![],
    })?;
    for refused in [
        bind_split(&s, &merge, 90, replacement).await?,
        bind_split(&s, &plan, 43, replacement).await?,
        bind_split(&s, &plan, 90, &child_group).await?,
    ] {
        assert!(matches!(refused, Err(CatalogError::Conflict(reason)) if reason == only_parent));
    }
    let unsealed = "transition recovery requires a sealed, unpublished split";
    refuses(
        &s,
        &bind_split(&s, &plan, 90, replacement).await??,
        unsealed,
    )
    .await?;
    domain
        .run(directory.prepare_transition(&plan, [15; 32]))
        .await??;
    refuses(
        &s,
        &bind_split(&s, &plan, 90, replacement).await??,
        unsealed,
    )
    .await?;
    domain
        .run(directory.authorize_transition_seal(&plan))
        .await??;
    // Child members 121..=123 run on nodes [121..=123; 16]. Reuse one node,
    // then one member.
    for (index, (members, nodes)) in [
        ([31, 32, 33], [121, 132, 133]),
        ([121, 34, 35], [134, 135, 136]),
    ]
    .into_iter()
    .enumerate()
    {
        let reused = birth(
            111 + 3 * index as u8,
            replacement.route().range.clone(),
            2,
            members
                .into_iter()
                .zip(nodes)
                .map(|(member, node)| {
                    Ok(InitialMember {
                        member: MemberId::new(member)?,
                        node: NodeId::new([node; 16])?,
                    })
                })
                .collect::<Result<_>>()?,
        )?;
        refuses(
            &s,
            &bind_split(&s, &plan, 90, &reused).await??,
            "reused transition child member or node",
        )
        .await?;
    }
    s.finish().await
}
