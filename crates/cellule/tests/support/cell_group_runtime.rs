// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Real node workers share the existing SQLite/image fixture and engine owners.

use super::*;
use cellule::raft::hosting::RaftPerformanceSnapshot;
use std::collections::BTreeMap;

#[path = "cell_group_archive_intents.rs"]
mod archive_intents;
pub(super) use archive_intents::persist_archive_intent;
#[path = "cell_group_startup_mutation.rs"]
mod startup_mutation;
pub(super) use startup_mutation::{
    initial_private_election, retained_private_election, startup_vote_change,
};

#[path = "raft_catalog_fault.rs"]
#[allow(dead_code)]
pub mod catalog_fault;

#[path = "cell_group_multigroup.rs"]
mod multigroup;
pub(super) use multigroup::{hot_group_fairness, mixed_roles};

#[path = "cell_group_checkpoint_local.rs"]
mod checkpoint_local;
#[path = "cell_group_network_probes.rs"]
mod network_probes;
#[path = "cell_group_seed_probes.rs"]
mod seed_probes;
pub(super) use checkpoint_local::{
    local_publication, local_shutdown, tcp_cancelled_delivery, tcp_protocol, tcp_publication,
    tcp_retry,
};

#[path = "cell_group_snapshot_owner.rs"]
mod snapshot_owner;
pub(super) use snapshot_owner::{
    checkpoint_bounds, checkpoint_matching_log, checkpoint_owner, checkpoint_shutdown,
};

#[path = "cell_group_checkpoint_pressure.rs"]
mod checkpoint_pressure;
pub(super) use checkpoint_pressure::transfer_pressure;

#[path = "cell_group_ready_runtime.rs"]
mod ready_runtime;
pub(super) use ready_runtime::{append_during_sync, observations_during_sync};

#[path = "cell_group_checkpoint_receive.rs"]
mod checkpoint_receive;
pub(super) use checkpoint_receive::{install_checkpoint, refuse_checkpoint};

#[path = "cell_group_tcp.rs"]
pub(super) mod tcp;
pub(super) use tcp::physical_transport;

#[path = "cell_group_source_seal.rs"]
mod source_seal;
pub(super) use source_seal::source_seal_blocks_delayed_work;
#[path = "cell_group_source_archives.rs"]
mod source_archives;
pub(super) use source_archives::sealed_source_archives;

struct RuntimeCluster {
    hold_apply_node: usize,
    snapshot_sources: BTreeMap<(usize, GroupHistory), PreparedGroupManifest>,
    snapshot_transfers: usize,
    drop_snapshot_delivery: bool,
    retry_snapshot: bool,
    failed_snapshot: bool,
    snapshot_retry_tick_at: u64,
    retry_checkpoint: Option<CellGroupCheckpointRegistration>,
    transports: Vec<RaftTransport>,
    appliers: BTreeMap<(usize, GroupHistory), (CellGroupSqlPool, CellGroupApplier)>,
    cluster: Cluster,
    runtimes: Vec<CellGroupRuntime>,
    events: Vec<CellGroupRuntimeEvents>,
    applied: BTreeMap<GroupHistory, Vec<LogIndex>>,
    extra: BTreeMap<GroupHistory, Vec<Voter>>,
    network: VecDeque<(GroupHistory, Message)>,
}

impl RuntimeCluster {
    async fn new() -> Result<Self> {
        Self::with_limits(256, 256, 1_000_000).await
    }

    async fn with_limits(
        max_events: usize,
        max_requests: usize,
        max_cells_per_group: u32,
    ) -> Result<Self> {
        Box::pin(Self::from_cluster(
            Cluster::new().await?,
            max_events,
            max_requests,
            max_cells_per_group,
        ))
        .await
    }

    async fn from_cluster(
        cluster: Cluster,
        max_events: usize,
        max_requests: usize,
        max_cells_per_group: u32,
    ) -> Result<Self> {
        Box::pin(Self::from_cluster_with(
            cluster,
            RaftRuntimeOptions {
                tick_interval_ms: None,
                election_seed: Some([71; 32]),
                max_events,
                max_requests,
                max_cells_per_group,
                ..Default::default()
            },
        ))
        .await
    }

    /// Every member runs with the same runtime options.
    async fn from_cluster_with(mut cluster: Cluster, options: RaftRuntimeOptions) -> Result<Self> {
        let mut runtimes = Vec::new();
        let mut events = Vec::new();
        let mut applied = Vec::new();
        for n in 0..3 {
            let owner = cluster.voters[n].owner.take().context("old direct owner")?;
            let root = owner.manifest().clone();
            drop(owner);
            applied.push(root.marker().position().index);
            let (runtime, receiver) = CellGroupRuntime::start(
                cluster.voters[n].log.clone(),
                RaftRuntimeOptions {
                    max_groups: cluster.options.max_groups,
                    ..options.clone()
                },
            )
            .await?;
            runtime.attach(cluster.permit(n).await?, root).await?;
            runtimes.push(runtime);
            events.push(receiver);
        }
        let applied = BTreeMap::from([(cluster.birth.route().history, applied)]);
        Ok(Self {
            hold_apply_node: 0,
            snapshot_sources: BTreeMap::new(),
            snapshot_transfers: 0,
            drop_snapshot_delivery: false,
            retry_snapshot: false,
            failed_snapshot: false,
            snapshot_retry_tick_at: 0,
            retry_checkpoint: None,
            transports: Vec::new(),
            appliers: BTreeMap::new(),
            cluster,
            runtimes,
            events,
            applied,
            extra: BTreeMap::new(),
            network: VecDeque::new(),
        })
    }

    async fn pump(
        &mut self,
        hold: &[GroupHistory],
        held: &mut BTreeMap<GroupHistory, CellGroupApply>,
    ) -> Result<()> {
        self.pump_with_network(hold, held, |_, _| true).await
    }

    async fn pump_with_network(
        &mut self,
        hold: &[GroupHistory],
        held: &mut BTreeMap<GroupHistory, CellGroupApply>,
        mut forward: impl FnMut(GroupHistory, &Message) -> bool,
    ) -> Result<()> {
        let primary = self.cluster.birth.route().history;
        for n in 0..3 {
            for _ in 0..64 {
                let Ok(event) = self.events[n].try_recv() else {
                    break;
                };
                let scope = event.group();
                match event.effect().map_err(|e| anyhow::anyhow!(e.to_string()))? {
                    CellGroupEffect::Message(message) => {
                        self.network.push_back((scope, message.clone()))
                    }
                    CellGroupEffect::Apply(_) => {
                        let work = event.retain_apply().context("retained apply")?;
                        if n == self.hold_apply_node && hold.contains(&scope) {
                            assert!(held.insert(scope, work).is_none());
                        } else {
                            if let Some((pool, applier)) = self.appliers.get(&(n, scope)) {
                                // Keep the physical apply future out of every
                                // caller's inline transport/recovery state.
                                Box::pin(async {
                                    pool.prepare_apply(applier, work)
                                        .await?
                                        .complete(&self.runtimes[n])
                                        .await?;
                                    Ok::<_, anyhow::Error>(())
                                })
                                .await?;
                                continue;
                            }
                            let voter = if scope == primary {
                                &mut self.cluster.voters[n]
                            } else {
                                &mut self.extra.get_mut(&scope).context("extra voter")?[n]
                            };
                            let next = prepare(voter, &work)?;
                            self.runtimes[n].complete_apply(scope, work, next).await?;
                        }
                    }
                    CellGroupEffect::Applied { manifest, .. }
                    | CellGroupEffect::CheckpointInstalled { manifest }
                    | CellGroupEffect::CheckpointPublished { manifest } => {
                        self.applied.get_mut(&scope).context("applied")?[n] =
                            manifest.position().index
                    }
                    CellGroupEffect::ReadIndex { .. } | CellGroupEffect::RootPersisted { .. } => (),
                    CellGroupEffect::Persist(_) => anyhow::bail!("node worker leaked persistence"),
                }
            }
        }
        let messages = std::mem::take(&mut self.network)
            .into_iter()
            .filter(|(history, message)| forward(*history, message));
        if !self.transports.is_empty() {
            for (history, message) in messages {
                let snapshot = message.get_msg_type() == MessageType::MsgSnapshot;
                let transport = &self.transports[message.from as usize - 1];
                let delivery = match transport.submit_physical(&history, message.clone()) {
                    Ok(delivery) => delivery,
                    Err(TransportError::Overloaded) if !snapshot || self.retry_snapshot => {
                        // No transport owner accepted this exact protocol
                        // packet. Preserve it for the next bounded pump turn.
                        self.network.push_back((history, message));
                        continue;
                    }
                    Err(error) => {
                        return Err(error).with_context(|| {
                            format!(
                                "submit physical {:?} from {} to {} for {history:?}",
                                message.get_msg_type(),
                                message.from,
                                message.to
                            )
                        });
                    }
                };
                if snapshot && self.drop_snapshot_delivery {
                    drop(delivery);
                } else {
                    let result = delivery.accepted().await;
                    if snapshot && self.retry_snapshot && !self.failed_snapshot {
                        assert!(
                            result.is_err(),
                            "revoked receiver must refuse the first actual Raft snapshot"
                        );
                        self.failed_snapshot = true;
                        let to = message.to as usize - 1;
                        self.retry_checkpoint = Some(
                            self.transports[to]
                                .register_group_checkpoint(self.appliers[&(to, history)].1.clone())
                                .with_context(|| {
                                    format!(
                                        "restore checkpoint registration at member {}",
                                        message.to
                                    )
                                })?,
                        );
                        // Do not requeue this failed snapshot. Raft must create
                        // another after its delivery failure is consumed.
                        continue;
                    }
                    if !snapshot && matches!(result, Err(TransportError::Overloaded)) {
                        // Ordinary Raft packets tolerate duplicate delivery.
                        // Match the bounded in-process step path below; a
                        // receiver's temporary mailbox refusal is not a fatal
                        // snapshot retry or an application acknowledgement.
                        self.network.push_back((history, message));
                        continue;
                    }
                    result.with_context(|| {
                        format!(
                            "deliver physical {:?} from {} to {} for {history:?}",
                            message.get_msg_type(),
                            message.from,
                            message.to
                        )
                    })?;
                }
                if snapshot {
                    self.snapshot_transfers += 1;
                }
            }
            if self.failed_snapshot && self.snapshot_transfers == 0 {
                // These fixture runtimes deliberately have no automatic clock.
                // Drive retry heartbeats at the production tick cadence after
                // the actual failed delivery. A tick per pump turn can expire
                // election/check-quorum clocks before physical replies arrive.
                let now = self
                    .cluster
                    .domain
                    .run(async { cellule::asyncrt::mono_ms() })
                    .await?;
                let interval = RaftRuntimeOptions::default()
                    .tick_interval_ms
                    .context("production Raft tick cadence")?;
                if now >= self.snapshot_retry_tick_at {
                    self.runtimes[0].tick().await?;
                    self.snapshot_retry_tick_at = now.saturating_add(interval);
                }
            }
            return Ok(());
        }
        let mut ordinary = VecDeque::new();
        for (scope, message) in messages {
            if message.get_msg_type() == MessageType::MsgSnapshot {
                self.transfer_checkpoint(scope, message).await?;
            } else {
                ordinary.push_back((scope, message));
            }
        }
        let runtimes = &self.runtimes;
        for (scope, message, result) in futures_util::future::join_all(ordinary.into_iter().map(
            |(scope, message)| async move {
                let result = runtimes[message.to as usize - 1]
                    .admit_step(scope, message.clone())
                    .await;
                (scope, message, result)
            },
        ))
        .await
        {
            match result {
                Ok(()) => (),
                // Preserve the peer frame until bounded transport admission is
                // available. Test deadlines still fail a permanently stuck peer.
                Err(RuntimeError::Overloaded | RuntimeError::NotReady) => {
                    self.network.push_back((scope, message))
                }
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    async fn settle(&mut self, histories: &[GroupHistory]) -> Result<()> {
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                self.pump(&[], &mut BTreeMap::new()).await?;
                let mut done = true;
                for &scope in histories {
                    let status = self.runtimes[0].status(scope).await?;
                    done &= status.ready
                        && self.applied[&scope]
                            .iter()
                            .all(|index| *index >= status.applied.index);
                }
                if done {
                    return Ok::<_, anyhow::Error>(());
                }
                tokio::task::yield_now().await;
            }
        })
        .await?
    }

    /// Persist every voter's lazily applied root. These runtimes have no
    /// automatic clock, so the idle tick that flushes the root is explicit and
    /// paced at the production cadence to keep election clocks unexpired.
    /// Tick one voter and pump until its root flush enters the held engine sync.
    async fn hold_flush(&mut self, node: usize) -> Result<fault::Release> {
        let gate = self.cluster.voters[node].gate.clone();
        let release = gate.arm(fault::HOLD_SYNC);
        self.runtimes[node].tick().await?;
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                self.pump(&[], &mut BTreeMap::new()).await?;
                if tokio::time::timeout(Duration::from_millis(5), gate.entered.notified())
                    .await
                    .is_ok()
                {
                    return Ok::<_, anyhow::Error>(());
                }
            }
        })
        .await??;
        Ok(release)
    }

    /// Persist every voter's lazily applied root, pumping its events meanwhile.
    async fn persist_roots(&mut self, history: GroupHistory) -> Result<()> {
        tokio::time::timeout(Duration::from_secs(20), async {
            for n in 0..3 {
                loop {
                    let applied = self.runtimes[n].status(history).await?.applied;
                    let durable = self.cluster.voters[n]
                        .log
                        .cell_group(&history)?
                        .group_manifest()?
                        .context("durable root")?;
                    if durable.position() == applied {
                        break;
                    }
                    let runtime = self.runtimes[n].clone();
                    if self.events.is_empty() {
                        // Started controllers own and drain the event streams.
                        runtime.persist_root(history).await?;
                        continue;
                    }
                    let mut persisted =
                        Box::pin(async move { runtime.persist_root(history).await });
                    loop {
                        if let std::task::Poll::Ready(result) =
                            futures_util::poll!(persisted.as_mut())
                        {
                            result?;
                            break;
                        }
                        self.pump(&[], &mut BTreeMap::new()).await?;
                        tokio::task::yield_now().await;
                    }
                }
            }
            Ok::<_, anyhow::Error>(())
        })
        .await?
    }

    async fn drive(&mut self, target: Option<LogIndex>) -> Result<()> {
        let history = self.cluster.birth.route().history;
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                self.pump(&[], &mut BTreeMap::new()).await?;
                let status = match self.runtimes[0].status(history).await {
                    Ok(status) => status,
                    Err(RuntimeError::Overloaded) => {
                        // With one ordinary slot, an admitted peer frame can
                        // still own it. Keep pumping under the existing deadline.
                        tokio::task::yield_now().await;
                        continue;
                    }
                    Err(error) => return Err(error.into()),
                };
                let target = target.unwrap_or(status.applied.index);
                if status.ready && self.applied[&history].iter().all(|index| *index >= target) {
                    return Ok::<_, anyhow::Error>(());
                }
                tokio::task::yield_now().await;
            }
        })
        .await?
    }

    async fn close(self) -> Result<()> {
        for transport in &self.transports {
            transport.close().await;
        }
        drop(self.transports);
        for (pool, _) in self.appliers.values() {
            pool.close().await?;
        }
        drop(self.appliers);
        for runtime in &self.runtimes {
            runtime.close().await?;
        }
        drop(self.events);
        drop(self.runtimes);
        drop(self.extra);
        drop(self.snapshot_sources);
        drop(self.retry_checkpoint);
        self.cluster.close().await
    }
}

pub(super) async fn replicated_cells() -> Result<()> {
    let mut fixture = RuntimeCluster::new().await?;
    let route = fixture.cluster.birth.route().clone();
    fixture.runtimes[0].campaign(route.history).await?;
    fixture.drive(None).await?;
    for name in ["worker-a", "worker-b", "worker-c"] {
        let cell = history(&route, name)?;
        let bytes = images::image(None, "CREATE TABLE value(n); INSERT INTO value VALUES (1);")?;
        let cut = images::Cut::new(&[], &bytes, 0, true, false);
        let accepted = fixture.runtimes[0]
            .propose(route.history, request(&route, cell, 1, &cut)?)
            .await?;
        fixture.drive(Some(accepted.position.index)).await?;
    }
    for voter in &fixture.cluster.voters {
        let group = voter.log.cell_group(&route.history)?;
        assert_eq!(
            group
                .group_manifest()?
                .context("published group")?
                .root()
                .cells(),
            3
        );
    }
    fixture.close().await
}

pub(super) async fn capture_archive_cut() -> Result<()> {
    let (cluster, expected) =
        checkpoint_fixture::populate_images(false, false, false, 0, 8192).await?;
    let mut fixture = RuntimeCluster::from_cluster(cluster, 256, 256, 64).await?;
    let route = fixture.cluster.birth.route().clone();
    fixture.runtimes[0].campaign(route.history).await?;
    fixture.drive(None).await?;
    let pool = CellGroupCheckpointPool::new(checkpoint_fixture::limits())?;
    let mut source = fixture.runtimes[0]
        .capture_checkpoint(route.history, &pool)
        .await?;
    let cut = source.marker().clone();
    assert!(matches!(
        fixture.runtimes[0]
            .capture_checkpoint(route.history, &pool)
            .await,
        Err(CellGroupCheckpointError::Busy)
    ));
    let image = images::image(None, "CREATE TABLE value(n); INSERT INTO value VALUES(4)")?;
    let delta = images::Cut::new(&[], &image, 0, true, false);
    let accepted = fixture.runtimes[0]
        .propose(
            route.history,
            request(&route, history(&route, "later")?, 1, &delta)?,
        )
        .await?;
    fixture.drive(Some(accepted.position.index)).await?;
    assert!(
        fixture.runtimes[0]
            .status(route.history)
            .await?
            .applied
            .index
            > cut.position().index
    );
    let restored = fixture
        .cluster
        .domain
        .blocking(move || -> Result<_> {
            let mut restored = BTreeMap::<String, Vec<u8>>::new();
            source.stream(|chunk| {
                if let CellGroupCheckpointPart::Materialized(cell) = chunk.part {
                    restored
                        .entry(cell.as_str().into())
                        .or_default()
                        .extend_from_slice(chunk.bytes);
                }
                Ok(())
            })?;
            Ok(restored)
        })?
        .await??;
    for (cell, bytes) in expected {
        if !bytes.is_empty() {
            assert_eq!(restored[&cell], bytes);
        }
    }
    assert!(!restored.contains_key("later"));
    assert_eq!(pool.usage().sources, 0);
    let next = fixture.runtimes[0]
        .capture_checkpoint(route.history, &pool)
        .await?;
    assert!(next.marker().position().index > cut.position().index);
    drop(next);
    let runtime = fixture.runtimes[0].clone();
    fixture.close().await?;
    assert!(matches!(
        runtime.capture_checkpoint(route.history, &pool).await,
        Err(CellGroupCheckpointError::Authority(RuntimeError::Closed))
    ));
    Ok(())
}

pub(super) async fn cancelled_close_joins_sync() -> Result<()> {
    let mut fixture = RuntimeCluster::new().await?;
    let route = fixture.cluster.birth.route().clone();
    fixture.runtimes[0].campaign(route.history).await?;
    fixture.drive(None).await?;
    let gate = fixture.cluster.voters[0].gate.clone();
    let release = gate.arm(fault::HOLD_SYNC);
    let bytes = images::image(None, "CREATE TABLE value(n); INSERT INTO value VALUES (1);")?;
    let cut = images::Cut::new(&[], &bytes, 0, true, false);
    fixture.runtimes[0]
        .propose(
            route.history,
            request(&route, history(&route, "closing")?, 1, &cut)?,
        )
        .await?;
    tokio::time::timeout(Duration::from_secs(5), gate.entered.notified()).await?;
    let runtime = fixture.runtimes[0].clone();
    let closing = runtime.close();
    assert!(tokio::time::timeout(Duration::from_millis(30), closing)
        .await
        .is_err());
    assert!(CellGroupRuntime::start(
        fixture.cluster.voters[0].log.clone(),
        RaftRuntimeOptions::default()
    )
    .await
    .is_err());
    drop(release);
    tokio::time::timeout(Duration::from_secs(5), runtime.close()).await??;
    let (replacement, events) = CellGroupRuntime::start(
        fixture.cluster.voters[0].log.clone(),
        RaftRuntimeOptions::default(),
    )
    .await?;
    replacement.close().await?;
    drop(events);
    fixture.close().await
}

impl RuntimeCluster {
    async fn add_group(&mut self, number: u8) -> Result<GroupHistory> {
        self.add_group_with_filesystem(number, |_| Arc::new(DirectFileSystem))
            .await
    }

    async fn add_group_with_filesystem(
        &mut self,
        number: u8,
        filesystem: impl Fn(&Voter) -> Arc<dyn cellule_ltx::FileSystem>,
    ) -> Result<GroupHistory> {
        let (_, birth) = self
            .add_group_in_store(
                number,
                Arc::new(object_store::memory::InMemory::new()),
                filesystem,
            )
            .await?;
        Ok(birth.route().history)
    }

    async fn add_group_in_store(
        &mut self,
        number: u8,
        store: Arc<dyn object_store::ObjectStore>,
        filesystem: impl Fn(&Voter) -> Arc<dyn cellule_ltx::FileSystem>,
    ) -> Result<(RangeDirectory, CellGroupBirth)> {
        self.add_group_in_store_with_storage(
            number,
            store,
            filesystem,
            RaftImageStorage::Materialized,
        )
        .await
    }

    async fn add_group_in_store_with_storage(
        &mut self,
        number: u8,
        store: Arc<dyn object_store::ObjectStore>,
        filesystem: impl Fn(&Voter) -> Arc<dyn cellule_ltx::FileSystem>,
        image_storage: RaftImageStorage,
    ) -> Result<(RangeDirectory, CellGroupBirth)> {
        let rooted = image_storage == RaftImageStorage::Extents;
        anyhow::ensure!(
            !rooted || self.cluster.voters.iter().all(|v| v.extents.is_some()),
            "extent groups require the existing node inventory"
        );
        let scope = GroupHistory {
            cluster: self.cluster.birth.route().history.cluster,
            namespace: NamespaceId::new([number; 16])?,
            group: GroupId::new([number; 16])?,
            incarnation: IncarnationId::new([number; 16])?,
        };
        let domain = &self.cluster.domain;
        let catalog = Catalog::new(store, CatalogOptions::default())?;
        let mut namespace = NamespaceConfig::new(
            scope.cluster,
            scope.namespace,
            cellule_logic::NamespaceMode::Raft,
            [6; 32],
        );
        namespace.image_storage = image_storage;
        let namespace = domain.run(catalog.open_namespace(namespace)).await??;
        let directory = RangeDirectory::new(namespace, DirectoryLimits::default())?;
        let request = directory.prepare_group_birth(CellGroupBirthSpec {
            history: scope,
            range: CellRange::all(),
            epoch: RouteEpoch::new(1)?,
            creation: ProposalId::new([number; 16])?,
            voters: (1..=3)
                .map(|n| InitialMember {
                    member: MemberId::new(n).unwrap(),
                    node: NodeId::new([n as u8; 16]).unwrap(),
                })
                .collect(),
            learners: vec![],
        })?;
        domain
            .run(directory.reserve_group_birth(&request))
            .await??;
        let initialization = directory.prepare_initialization(
            ProposalId::new([number + 1; 16])?,
            &[request.route().clone()],
        )?;
        domain.run(directory.publish(&initialization)).await??;
        let birth = domain
            .run(directory.materialize_group_birth(&request))
            .await??;
        let mut voters = Vec::new();
        let mut applied = Vec::new();
        for n in 0..3 {
            let log = self.cluster.voters[n].log.clone();
            let permit = domain
                .run(directory.bootstrap_group_member(&birth, &log))
                .await??;
            let base = self
                .cluster
                ._root
                .path()
                .join(format!("extra-{number}-node-{n}"));
            let filesystem = filesystem(&self.cluster.voters[n]);
            let tree = ManifestTree::new(birth.route().clone(), ManifestLimits::default())?;
            let mut pages = ManifestPageStore::open(
                &base.join("pages"),
                filesystem.clone(),
                1024,
                16 * 1024 * 1024,
                16,
            )?;
            let images =
                GenerationStore::open(base.join("images"), filesystem, Default::default())?;
            let marker = permit.group().group_manifest()?.context("genesis")?;
            applied.push(marker.position().index);
            let root = tree.prepare_complete(
                permit.group(),
                &mut pages,
                marker.root(),
                marker.position(),
                marker.membership_revision(),
                |_| panic!("empty genesis"),
            )?;
            self.runtimes[n].attach(permit, root).await?;
            voters.push(Voter {
                log,
                owner: None,
                pages: Some(pages),
                images,
                // Extent groups share this node's existing physical inventory
                // and its quota; another group cannot create another bank.
                extents: if rooted {
                    Some(
                        self.cluster.voters[n]
                            .extents
                            .clone()
                            .context("node extent inventory")?,
                    )
                } else {
                    None
                },
                tree,
                gate: self.cluster.voters[n].gate.clone(),
                paused: false,
                held: None,
                filesystem_work: false,
            });
        }
        self.applied.insert(scope, applied);
        self.extra.insert(scope, voters);
        Ok((directory, birth))
    }
}

pub(super) async fn shared_batches() -> Result<()> {
    let mut fixture = RuntimeCluster::new().await?;
    let second = fixture.add_group(31).await?;
    let third = fixture.add_group(41).await?;
    let histories = [fixture.cluster.birth.route().history, second, third];
    let before = fixture.cluster.voters[0].log.performance_snapshot();
    for result in futures_util::future::join_all(
        histories
            .iter()
            .map(|&history| fixture.runtimes[0].campaign(history)),
    )
    .await
    {
        result?;
    }
    fixture.settle(&histories).await?;
    let after = fixture.cluster.voters[0].log.performance_snapshot();
    assert!(before.available && after.available && !before.saturated && !after.saturated);
    let groups = |s: &RaftPerformanceSnapshot| {
        s.counters
            .iter()
            .find(|c| c.name == "engine_persist_groups")
            .unwrap()
            .value
    };
    let batches = |s: &RaftPerformanceSnapshot| {
        s.operations
            .iter()
            .find(|o| o.name == "engine_persist")
            .unwrap()
            .succeeded
    };
    let group_delta = groups(&after) - groups(&before);
    let batch_delta = batches(&after) - batches(&before);
    assert!(batch_delta > 0 && group_delta > batch_delta, "actual engine batches must include multiple groups: {group_delta} groups / {batch_delta} batches");
    fixture.close().await
}

pub(super) async fn shared_proposal_budget() -> Result<()> {
    let mut fixture = RuntimeCluster::with_limits(256, 8, 1_000_000).await?;
    let first = fixture.cluster.birth.route().history;
    let second = fixture.add_group(61).await?;
    for scope in [first, second] {
        fixture.runtimes[0].campaign(scope).await?;
        fixture.settle(&[scope]).await?;
    }
    let route = fixture.cluster.birth.route().clone();
    let other_route = fixture.extra[&second][0]
        .log
        .cell_group(&second)?
        .group_manifest()?
        .context("other group")?
        .route()
        .clone();
    let bytes = images::image(None, "CREATE TABLE value(n); INSERT INTO value VALUES (1);")?;
    let cut = images::Cut::new(&[], &bytes, 0, true, false);
    let mut first_request = None;
    let mut target = LogIndex::new(0);
    for n in 0..8 {
        let data = request(&route, history(&route, &format!("budget-{n}"))?, 1, &cut)?;
        let accepted = fixture.runtimes[0].propose(first, data.clone()).await?;
        if n == 0 {
            first_request = Some((data, accepted.clone()));
        }
        target = accepted.position.index;
    }
    let other = request(&other_route, history(&other_route, "other-group")?, 1, &cut)?;
    assert!(matches!(
        fixture.runtimes[0].propose(second, other.clone()).await,
        Err(RuntimeError::Overloaded)
    ));
    let (data, accepted) = first_request.context("first acceptance")?;
    let retry = fixture.runtimes[0].propose(first, data).await?;
    assert_eq!(accepted.position, retry.position);
    assert_eq!(accepted.digest, retry.digest);
    tokio::time::timeout(Duration::from_secs(20), async {
        while fixture.applied[&first].iter().any(|index| *index < target) {
            fixture.pump(&[], &mut BTreeMap::new()).await?;
            tokio::task::yield_now().await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    let accepted = fixture.runtimes[0].propose(second, other).await?;
    tokio::time::timeout(Duration::from_secs(20), async {
        while fixture.applied[&second]
            .iter()
            .any(|index| *index < accepted.position.index)
        {
            fixture.pump(&[], &mut BTreeMap::new()).await?;
            tokio::task::yield_now().await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    fixture.close().await
}

pub(super) async fn bounded_apply_completion() -> Result<()> {
    let mut fixture = RuntimeCluster::with_limits(2, 256, 1_000_000).await?;
    let first = fixture.cluster.birth.route().history;
    let second = fixture.add_group(51).await?;
    let histories = [first, second];
    for result in futures_util::future::join_all(
        histories
            .iter()
            .map(|&scope| fixture.runtimes[0].campaign(scope)),
    )
    .await
    {
        result?;
    }
    fixture
        .settle(&histories)
        .await
        .context("settling bounded-output groups")?;
    let bytes = images::image(None, "CREATE TABLE value(n); INSERT INTO value VALUES (7);")?;
    let cut = images::Cut::new(&[], &bytes, 0, true, false);
    let mut targets = BTreeMap::new();
    for scope in histories {
        let route = if scope == first {
            fixture.cluster.birth.route().clone()
        } else {
            fixture.extra[&scope][0]
                .log
                .cell_group(&scope)?
                .group_manifest()?
                .context("route")?
                .route()
                .clone()
        };
        let accepted = fixture.runtimes[0]
            .propose(scope, request(&route, history(&route, "quota")?, 1, &cut)?)
            .await?;
        targets.insert(scope, accepted.position.index);
    }
    let mut held = BTreeMap::new();
    tokio::time::timeout(Duration::from_secs(20), async {
        while held.len() != 2 {
            fixture.pump(&histories, &mut held).await?;
            tokio::task::yield_now().await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await
    .with_context(|| {
        format!(
            "bounded apply progress: held={}, applied={:?}",
            held.len(),
            fixture.applied
        )
    })??;
    // Both output slots are retained by physical work. Completing one must
    // release its reservation before admitting its distinct Applied event.
    let work = held.remove(&first).context("first physical job")?;
    let next = prepare(&mut fixture.cluster.voters[0], &work)?;
    fixture.runtimes[0]
        .complete_apply(first, work, next)
        .await?;
    tokio::time::timeout(Duration::from_secs(20), async {
        while fixture.applied[&first][0] < targets[&first] {
            fixture.pump(&[second], &mut held).await?;
            tokio::task::yield_now().await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await
    .with_context(|| {
        format!(
            "bounded apply progress: held={}, applied={:?}",
            held.len(),
            fixture.applied
        )
    })??;
    assert_eq!(held.len(), 1, "another group's physical job remains held");
    let work = held.remove(&second).context("second physical job")?;
    let next = prepare(
        &mut fixture.extra.get_mut(&second).context("second voter")?[0],
        &work,
    )?;
    fixture.runtimes[0]
        .complete_apply(second, work, next)
        .await?;
    fixture
        .settle(&histories)
        .await
        .context("settling bounded-output groups")?;
    for scope in histories {
        assert!(fixture.applied[&scope]
            .iter()
            .all(|index| *index >= targets[&scope]));
    }
    fixture.close().await
}

// A pending peer/protocol request retains ordinary admission through a physical
// sync. Attachment must refuse before attempting to claim an existing owner.
pub(super) async fn attachment_reserves_before_owner() -> Result<()> {
    let mut cluster = Cluster::new().await?;
    let scope = cluster.birth.route().history;
    let owner = cluster.voters[0].owner.take().context("direct owner")?;
    let root = owner.manifest().clone();
    drop(owner);
    let (runtime, events) = CellGroupRuntime::start(
        cluster.voters[0].log.clone(),
        RaftRuntimeOptions {
            max_requests: 1,
            tick_interval_ms: None,
            election_seed: Some([71; 32]),
            ..Default::default()
        },
    )
    .await?;
    runtime
        .attach(cluster.permit(0).await?, root.clone())
        .await?;
    let duplicate = cluster.permit(0).await?;
    let gate = cluster.voters[0].gate.clone();
    let release = gate.arm(fault::HOLD_SYNC);
    let mut vote = Message::default();
    vote.set_msg_type(MessageType::MsgRequestVote);
    vote.from = 2;
    vote.to = 1;
    vote.term = root.marker().position().term.get() + 1;
    vote.index = root.marker().position().index.get();
    vote.log_term = root.marker().position().term.get();
    runtime.step(scope, vote.clone()).await?;
    tokio::time::timeout(Duration::from_secs(5), gate.entered.notified()).await?;
    let mut pending = Box::pin(runtime.step(scope, vote));
    assert!(
        tokio::time::timeout(Duration::from_millis(30), pending.as_mut())
            .await
            .is_err()
    );
    assert!(matches!(
        runtime.attach(duplicate, root).await,
        Err(RuntimeError::Overloaded)
    ));
    drop(release);
    tokio::time::timeout(Duration::from_secs(5), pending).await??;
    runtime.close().await?;
    drop(events);
    drop(runtime);
    cluster.close().await
}

#[path = "cell_group_sql.rs"]
mod sql;
pub(super) use sql::commit_metadata_checkpoint;
pub(super) use sql::follower_commit_metadata_publication;
pub(super) use sql::foreign_commit_ticket;
pub(super) use sql::{append_during_settlement, commit_metadata_publication};

pub(super) async fn checkpoint_retirement_progress(
    store: Arc<object_store::memory::InMemory>,
) -> Result<()> {
    sql::checkpoint_retirement_progress(store).await
}

pub(super) async fn s3_checkpoint_retirement_progress(
    store: Arc<object_store::memory::InMemory>,
    stop: bool,
) -> Result<()> {
    sql::s3_checkpoint_retirement_progress(store, stop).await
}

pub(super) async fn preview_retirement_progress(
    reconcile: bool,
    store: Arc<object_store::memory::InMemory>,
) -> Result<()> {
    sql::preview_retirement_progress(reconcile, store).await
}

pub(super) async fn warm_writer_reuse() -> Result<()> {
    sql::warm_writer_reuse().await
}
#[allow(unused_imports)]
pub(super) use sql::unproved_s3_responses;
pub(super) use sql::{
    alarms_without_clients, cleanup_failure_retains_outcome, effect_delivery_shutdown,
    effect_identity_across_bindings, effect_leader_change, effect_lost_reply, effect_s3_lost_reply,
    hot_and_cold_alarms, idle_cache_reopens_exact_base, shutdown_joins_alarm,
};
#[allow(unused_imports)]
pub(super) use sql::{
    archive_checkpoint_frontier, archive_controller_publish, archive_controller_reconcile,
    archive_controller_tail_rollover, archived_groups_reclaim_independently,
    busy_groups_reclaim_from_a_shared_pool, payload_read_failure, PayloadFailure,
};
#[allow(unused_imports)]
pub(super) use sql::{
    archive_controller_payload_outage, archive_controller_publish_store,
    archive_controller_reconcile_store, archive_controller_reservation_recovery,
    archive_reservation_renews_known_superseded_intent,
    archive_reservation_retries_from_durable_intent, archive_retirement_joins_next_intent,
};
#[allow(unused_imports)]
pub(super) use sql::{
    archive_dependencies, archive_hot_cell_tail_bound, archive_progress_wakes_commands,
    enrollment_output_during_apply, follower_acquires_published_prefix,
    follower_bootstraps_first_prefix, full_backend_outage, output_during_apply, output_progress,
    peer_connection_idle, retirement_coalesces_next_archive_intent, s3_commands, s3_deadline,
    s3_enrollment, s3_enrollment_deadline, s3_evicted_receipt_ignores_unarchived_sibling,
    s3_foreground_progresses_during_background_publication,
    s3_foreground_receipt_precedes_queued_background_archive,
    s3_idle_observation_reuses_verification, s3_incremental_cut,
    s3_late_receipt_uses_completed_verification, s3_missing_sibling, s3_namespace_minimum,
    s3_newer_receipt_bypasses_inflight_maintenance, s3_receipt_deadline, s3_receipt_failures,
    s3_receipt_minimums, s3_receipt_observations, s3_remote_deadlines, s3_remote_outputs,
    s3_remote_receipt_reconciliation, s3_remote_slow_delivery, s3_replays_from_peer_archive,
    s3_response_precedes_hold_retirement, s3_unrelated_publication_precedes_held_retirement,
};
pub(super) use sql::{
    authority_during_callback, background_admission, capacity_queue_refusal,
    capacity_terminal_refusals, capacity_wait_shutdown, command_admission_starts_before_poll,
    command_waits_for_apply, command_waits_for_capacity, owned_command_failure, owned_commands,
    sealed_deadline_refusal,
};
pub(super) use sql::{
    controller_apply_faults, controller_close, controller_owners, controller_replication,
};
pub(crate) use sql::{
    quiet_archive_preserves_background_cadence, s3_background_capacity_cadence,
    s3_capacity_release, s3_payload_capacity_release, FaultFileSystem, Faults,
};

pub(super) async fn cell_receipts(rooted: bool) -> Result<()> {
    sql::cell_receipts(rooted).await
}

pub(super) async fn sql_pool_admission(rooted: bool) -> Result<()> {
    sql::pool_admission(rooted).await
}

pub(super) async fn sql_settlement_delivery(rooted: bool, reconcile: bool) -> Result<()> {
    sql::settlement_delivery(rooted, reconcile).await
}

pub(super) async fn admission_refusal_observations(rooted: bool) -> Result<()> {
    sql::admission_refusal_observations(rooted).await
}

pub(super) async fn workspace_refusal_observations() -> Result<()> {
    sql::workspace_refusal_observations().await
}

pub(super) async fn reconcile_sql_producers(rooted: bool) -> Result<()> {
    sql::reconcile_producers(rooted).await
}

pub(super) async fn reconcile_sql_refusals(rooted: bool) -> Result<()> {
    sql::reconcile_refusals(rooted).await
}

pub(super) async fn reconcile_captured_receipt(
    rooted: bool,
    store: Arc<object_store::memory::InMemory>,
) -> Result<()> {
    sql::reconcile_captured_receipt(rooted, store).await
}

pub(super) async fn initialize_cells(rooted: bool) -> Result<()> {
    sql::initialize_cells(rooted).await
}

pub(super) async fn owned_workspace_barriers() -> Result<()> {
    sql::owned_workspace_barriers().await
}

pub(super) async fn materialized_scratch_barriers() -> Result<()> {
    sql::materialized_scratch_barriers().await
}

pub(super) async fn prepared_image_reuse(rooted: bool) -> Result<()> {
    sql::prepared_image_reuse(rooted).await
}

pub(super) async fn recover_initialization(rooted: bool) -> Result<()> {
    sql::recover_initialization(rooted).await
}

pub(super) async fn submission_rejections(rooted: bool) -> Result<()> {
    sql::submission_rejections(rooted).await
}

pub(super) async fn queued_submissions(rooted: bool, read_between: bool) -> Result<()> {
    sql::queued_submissions(rooted, read_between).await
}

pub(super) async fn bounded_queued_submissions(rooted: bool) -> Result<()> {
    sql::bounded_queued_submissions(rooted).await
}

pub(super) use sql::{
    change_reads, coherent_reads, cohort_invalidated, cohort_reads, follower_linearizable,
    leader_read_retry, lease_reads, query_lifecycle, recent_source_reads, unapplied_cell_reads,
};

pub(super) use sql::apply_images;
pub(super) use sql::committed_apply_reuses_verified_preview;
pub(super) use sql::pipeline_unrelated_mutation;
pub(super) use sql::{owned_image_recheck_guards, verified_preparation_handoff, PreparationCase};

pub(super) use sql::{apply_cancellation, apply_failure, deferred_apply_failure};

pub(super) use sql::recover_apply;

pub(super) use sql::disposable_directory;
pub(super) use sql::registered_commands;

pub(super) use sql::joined_query_capacity;
pub(super) use sql::registered_queries;
pub(super) use sql::warm_reader_reuse;

pub(super) use sql::routed_queries;

pub(super) use sql::late_submitted_mark;
pub(super) use sql::pending_progress;
pub(super) use sql::routed_commands;
pub(super) use sql::rpc_checkpoint_pending_progress;
pub(super) use sql::stale_pending_progress;

pub(super) async fn commands_over_tcp(rooted: bool) -> Result<()> {
    Box::pin(sql::commands_over_tcp(rooted)).await
}

pub(super) use sql::{
    enrollment_authority_loss_keeps_controller_alive, enrollment_requires_registration,
    owned_enrollment, owned_enrollment_failure,
};

pub(super) use sql::{
    remote_execution_deadlines, remote_follower_reads, remote_queries, remote_query_lifecycle,
};

pub(super) use sql::{nonmember_controller_queries, nonmember_queries, nonmember_query_revocation};

pub(super) use sql::cached_dispatch_execution;

pub(super) use sql::{
    remote_command_lifecycle, remote_command_receipt_limits, remote_command_receipt_reconciliation,
    remote_commands,
};

pub(super) use sql::{
    remote_enrollment, remote_enrollment_lifecycle, remote_enrollment_writer_contention,
};

pub(super) use sql::{receipt_lookup_cancelled, receipt_lookup_ingress, receipt_lookup_pending};

pub(super) use sql::{
    registration_close, registration_live, registration_recovery, registration_refusals,
};

pub(super) use sql::{
    group_quarantine_retains_producer_and_serves_healthy_group,
    shared_engine_sync_failure_still_stops_all_groups,
};

pub(super) use sql::{
    provisioning_coalesces_and_serves, provisioning_joins_cancelled_close,
    provisioning_recovers_selected_roots, provisioning_refusals_preserve_healthy_group,
    provisioning_retries_retained_owner,
};

pub(super) use sql::checkpoint_completion_pressure;
pub(super) use sql::concurrent_checkpoints;
pub(super) use sql::repair_budget_under_load;
pub(super) use sql::{
    automatic_checkpoints, checkpoint_during_apply, checkpoints_relieve_a_filling_log,
    checkpoints_relieve_the_election_reserve, controller_checkpoint_shutdown,
};

pub(super) use sql::{
    membership_delivery_fence, membership_lifecycle, membership_physical_delivery_fence,
    membership_quorum_floor, membership_quorum_followers,
    membership_read_retries_without_unrelated_work, membership_sync,
    outgoing_handoff_preserves_term, outgoing_voter_cannot_campaign,
};

pub(super) use sql::{seed_minority, seed_source};

pub(super) use sql::seed_install;

pub(super) use sql::seed_receiver_faults;

pub(super) use sql::{seed_persistence, seed_transfer_revocation};

pub(super) use sql::{root_settlement_crash, root_settlement_crash_child};
pub(super) use sql::{seed_crash, seed_process_fixture};

pub(super) use sql::{membership_crash, membership_process_fixture};

pub(super) use sql::{enrollment_crash, enrollment_process_fixture};

pub(super) use sql::{seed_retry, shared_inventory};

pub(super) async fn retained_log_admission(rooted: bool) -> Result<()> {
    Box::pin(sql::retained_log_admission(rooted)).await
}

#[allow(unused_imports)]
pub(super) use sql::physical_log_reclamation;

pub(super) use sql::{
    host_local_primitives, host_many_cells, host_query_shutdown, host_registration_and_deadline,
};

pub(super) use sql::controller_routed_queries;

pub(super) use sql::automatic_queries_finish_catalog_refresh;
pub(super) use sql::automatic_queries_keep_first_progress;
pub(super) use sql::automatic_queries_leave_blocked_local;
pub(super) use sql::expired_replica_queries_report_their_deadline;

pub(super) use sql::{prepared_prefetch, PrefetchCheck};

pub(super) use sql::late_committed_prefetch;

pub(super) use sql::uncommitted_prefetch;
