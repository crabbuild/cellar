// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The Node-owned failure service drives shared-group repair and terminal S3
//! verification. Platform/occupancy assertions are fixtures, not Docker fences.
use super::*;
use cellule::raft::hosting::{
    Catalog, CatalogOptions, DirectoryLimits, FleetFailureRecoveryPhase, FleetResourceBounds,
    FleetTopologyPolicy, LeadershipTransfer, NodeRaft, RaftCellsOperator, RaftDiscoveryMode,
};
use cellule::raft::verification::cell_groups::RangeDirectory;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize},
    Mutex,
};
#[path = "cell_group_managed_discovery_outage.rs"]
mod discovery_outage;
#[path = "cell_group_managed_failure_service.rs"]
mod failure_service;
use failure_service::{occupancy, start, wait, Inputs, Platform};

fn service_usage(
    host: &RaftCells,
    limits: cellule::raft::hosting::RaftBudgetUsage,
) -> Result<cellule::raft::hosting::CellGroupControlServiceUsage> {
    let usage = RaftCellsOperator::new(host).resource_usage();
    ensure!(
        usage.control.bytes <= limits.max_bytes
            && usage.control.items <= limits.max_items
            && usage.control.max_bytes == limits.max_bytes
            && usage.control.max_items == limits.max_items,
        "control admission exceeded or changed its bounds: {:?}",
        usage.control
    );
    // Extent collection can enter its independently charged physical turn
    // between samples. Worker admission/release is owned by the joined registry,
    // not by equality of the shared bank's unrelated transient reservations.
    Ok(usage.control_services)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_failure_recovery_restarts_and_verifies_s3_before_removal() -> Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            "cellule::raft::fleet_catalog::resources::execution::service::worker=debug",
        )
        .with_test_writer()
        .try_init();
    for rooted in [false, true] {
        Box::pin(recover(rooted, Arc::new(fault::Store::default()))).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires explicit owned RustFS endpoint, bucket and isolated prefix"]
async fn rustfs_managed_failure_recovery_restarts_and_verifies_s3_before_removal() -> Result<()> {
    for rooted in [false, true] {
        let store = Arc::new(fault::Store::around(rustfs::store(
            "managed-failure-recovery",
            rooted,
        )?));
        Box::pin(recover(rooted, store)).await?;
    }
    Ok(())
}

async fn recover(rooted: bool, store: Arc<fault::Store>) -> Result<()> {
    recover_with_discovery(rooted, store, Discovery::Disabled).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn foca_thousand_enrollments_voter_rotation_repair_and_archive_verification() -> Result<()> {
    Box::pin(recover_with_discovery(
        false,
        Arc::new(fault::Store::default()),
        Discovery::ThousandEnrollments,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn foca_targeted_repair_preserves_writes_through_voter_replacement() -> Result<()> {
    Box::pin(recover_with_discovery(
        false,
        Arc::new(fault::Store::default()),
        Discovery::TargetedWrites,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn foca_active_repair_preserves_writes_through_voter_replacement() -> Result<()> {
    Box::pin(recover_with_discovery(
        false,
        Arc::new(fault::Store::default()),
        Discovery::ActiveWrites,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn foca_interrupted_repair_preserves_writes_through_voter_replacement() -> Result<()> {
    Box::pin(recover_with_discovery(
        false,
        Arc::new(fault::Store::default()),
        Discovery::InterruptedWrites,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires explicit owned RustFS endpoint, bucket and isolated prefix"]
async fn rustfs_foca_interrupted_repair_preserves_writes_through_voter_replacement() -> Result<()> {
    rustfs_repair_writes("foca-interrupted-writes", Discovery::InterruptedWrites).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires explicit owned RustFS endpoint, bucket and isolated prefix"]
async fn rustfs_foca_targeted_repair_preserves_writes_through_voter_replacement() -> Result<()> {
    rustfs_repair_writes("foca-repair-writes", Discovery::TargetedWrites).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires explicit owned RustFS endpoint, bucket and isolated prefix"]
async fn rustfs_foca_active_repair_preserves_writes_through_voter_replacement() -> Result<()> {
    rustfs_repair_writes("foca-active-writes", Discovery::ActiveWrites).await
}

async fn rustfs_repair_writes(prefix: &str, mode: Discovery) -> Result<()> {
    for rooted in [false, true] {
        let store = Arc::new(fault::Store::around(rustfs::store(prefix, rooted)?));
        Box::pin(recover_with_discovery(rooted, store, mode))
            .await
            .with_context(|| format!("{mode:?} repair under writes, extents={rooted}"))?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires explicit owned RustFS endpoint, bucket and isolated prefix"]
async fn rustfs_foca_voter_rotation_repair_and_archive_verification() -> Result<()> {
    for rooted in [false, true] {
        let store = Arc::new(fault::Store::around(rustfs::store(
            "foca-voter-rotation",
            rooted,
        )?));
        Box::pin(recover_with_discovery(rooted, store, Discovery::FourHosts)).await?;
    }
    Ok(())
}

async fn rotate_serving_voter(cluster: &ManagedCluster, index: usize) -> Result<()> {
    let f = &cluster.fixtures[index];
    let ca = f.discovery.as_ref().context("discovery issuer")?;
    let handle = f
        .rotation
        .lock()
        .unwrap()
        .clone()
        .context("live rotation handle")?;
    let control = cellule::fleet::management::RaftFleetControl::new(
        &f.domain,
        f.catalog.clone(),
        Vec::new(),
    )?
    .with_node_observer(cluster.hosts[index].clone());
    let operator = RaftCellsOperator::new(&cluster.hosts[index]);
    let before = operator.observe_node(TIMEOUT).await?.fleet_boot;
    let first = tokio::time::timeout(TIMEOUT, async {
        loop {
            let page = control.discovery(None, 1)?;
            if page.fresh && page.observed_peers == 3 && page.exchange_age_ms.is_some() {
                return Ok::<_, anyhow::Error>(page);
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await??;
    ensure!(first.eligible_peers == 3 && first.generation == 1);
    let cursor = first.next_cursor.context("next discovery page")?;
    let next = control.discovery(Some(&cursor), 2)?;
    ensure!(next.members.len() == 2 && next.next_cursor.is_none());
    let key = rcgen::KeyPair::generate()?;
    let cert = rcgen::CertificateParams::new(vec![f.spec.server_name.clone()])?
        .signed_by(&key, ca.as_ref())?;
    let activate_at = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis(),
    )? + 500;
    let generation = tokio::time::timeout(
        TIMEOUT,
        handle.rotate_at(
            activate_at,
            vec![ca.der().clone()],
            vec![cert.der().clone()],
            rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
        ),
    )
    .await??;
    ensure!(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis()
            >= u128::from(activate_at)
    );
    ensure!(generation == 2 && control.discovery(Some(&cursor), 1).is_err());
    tokio::time::timeout(TIMEOUT, async {
        loop {
            let status = control.discovery(None, 3)?;
            if status.generation == 2
                && status.renewals == 1
                && status.observed_peers == 3
                && status.exchange_age_ms.is_some()
            {
                return Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .context("Foca convergence after rotation")??;
    Box::pin(managed_fixture::operator::discovery(
        f,
        &cluster.directory,
        &cluster.hosts[index],
    ))
    .await?;
    ensure!(operator.observe_node(TIMEOUT).await?.fleet_boot == before);
    Ok(())
}

#[derive(Clone, Copy, Debug)]
enum Discovery {
    Disabled,
    FourHosts,
    ThousandEnrollments,
    TargetedWrites,
    ActiveWrites,
    InterruptedWrites,
}

// Keep the quiet repair cases independent. This workload requires a quorum
// receipt for every increment while the old voter is down. After removal,
// replay every pair with their exact IDs and original retry deadline.
struct RepairWrites {
    retry_until: u64,
    next: u64,
    ledger: Vec<Vec<CommandReceipt>>,
}

impl RepairWrites {
    fn new() -> Result<Self> {
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?;
        Ok(Self {
            retry_until: u64::try_from(now.as_millis())?
                .checked_add(300_000)
                .context("repair write deadline")?,
            next: 2,
            ledger: Vec::new(),
        })
    }

    async fn append(&mut self, observer: &RaftCells, seed: &SeededCells) -> Result<()> {
        let mut latest = Vec::new();
        for (i, cell) in seed.cells.iter().enumerate() {
            let handle = observer.cell(cell.clone())?;
            let id = CommandId::new(seed.receipts[i].id.client, self.next)?;
            let receipt = handle
                .command(
                    &handle.contract("Add")?,
                    1i64.to_be_bytes().to_vec(),
                    CommandOptions::new(id, self.retry_until),
                )
                .await
                .with_context(|| format!("quorum increment {} on cell {i}", self.next))?;
            let previous = &self.ledger.last().unwrap_or(&seed.receipts)[i];
            ensure!(
                receipt.id == id
                    && receipt.durability == Durability::Quorum
                    && receipt.result == ([7i64, 11][i] + self.next as i64 - 1).to_be_bytes()
                    && receipt.version.history == *cell
                    && receipt.version.sequence > previous.version.sequence
                    && receipt.witness.group == previous.witness.group
                    && receipt.witness.position.index > previous.witness.position.index
            );
            latest.push(receipt);
        }
        ensure!(latest.len() == 2);
        self.ledger.push(latest);
        self.next += 1;
        Ok(())
    }

    async fn verify(&self, observer: &RaftCells, seed: &SeededCells) -> Result<()> {
        ensure!(self.next >= 4 && self.ledger.len() as u64 == self.next - 2);
        let latest = self.ledger.last().context("empty repair ledger")?;
        for (i, cell) in seed.cells.iter().enumerate() {
            let handle = observer.cell(cell.clone())?;
            let last = &latest[i];
            for (step, pair) in self.ledger.iter().enumerate() {
                let original = &pair[i];
                let replay = handle
                    .command(
                        &handle.contract("Add")?,
                        1i64.to_be_bytes().to_vec(),
                        CommandOptions::new(original.id, self.retry_until),
                    )
                    .await?;
                // Replays return the stored result and the selected image
                // covering it. Every replay must leave the final version
                // and its commit witness unchanged, even for older commands.
                ensure!(
                    replay.id == original.id
                        && replay.result == original.result
                        && replay.version == last.version
                        && replay.witness == last.witness
                        && replay.durability == original.durability,
                    "replacement changed quorum decision for cell {i} at step {step}"
                );
                for (n, consistency) in [
                    QueryConsistency::AtLeast(original.version_token.clone()),
                    QueryConsistency::AtLeast(replay.version_token.clone()),
                    QueryConsistency::Linearizable,
                ]
                .into_iter()
                .enumerate()
                {
                    let invocation = (step as u128) * 256 + 204 + (3 * i + n) as u128;
                    let read = handle
                        .query(
                            ProposalId::new(invocation.to_be_bytes())?,
                            &handle.contract("Get")?,
                            Vec::new(),
                            QueryOptions {
                                routing: QueryRouting::Local,
                                consistency,
                                ..Default::default()
                            },
                        )
                        .await?;
                    ensure!(
                        read.result == last.result
                            && read.version == last.version
                            && read.witness == last.witness
                            && read.served_by.get() == 4
                    );
                }
            }
        }
        Ok(())
    }
}

async fn transfer_to_replacement(
    hosts: &[RaftCells],
    obsolete: usize,
    history: GroupHistory,
) -> Result<()> {
    let members: Vec<_> = (1..=4).filter(|id| *id != obsolete as u64 + 1).collect();
    let leader = current_leader(hosts, &members, history).await?;
    let group = RaftCellsOperator::new(&hosts[leader]).group(history)?;
    let proof = group.quorum_membership(TIMEOUT).await?;
    let mut voters = proof.configuration().voters.clone();
    voters.sort_unstable();
    ensure!(
        voters == members
            && proof.configuration().voters_outgoing.is_empty()
            && proof.configuration().learners.is_empty()
    );
    if members[leader] != 4 {
        let progress = group.replication_status(TIMEOUT).await?;
        group
            .transfer_leadership(
                LeadershipTransfer {
                    target: MemberId::new(4)?,
                    expected_term: progress.term,
                    expected_revision: progress.membership_revision,
                },
                TIMEOUT,
            )
            .await?;
    }
    // Query only the original spare so the outgoing leader cannot satisfy the wait.
    current_leader(&hosts[2..], &[4], history).await?;
    Ok(())
}

// Four active owners plus one registered observer join these unbooted
// enrollments. The large roster must trigger the witness gate on its own.
async fn enroll_standbys(first: &Fixture) -> Result<()> {
    let mut cut = first.catalog.read(TIMEOUT).await?;
    for n in 1..=995u128 {
        let mut peer = first.spec.clone();
        peer.node = NodeId::new(n.to_be_bytes())?;
        peer.disk = DiskLineage::new(n.to_be_bytes())?;
        peer.physical_host = IncarnationId::new(n.to_be_bytes())?;
        peer.storage_instance = Some(EngineInstanceId::new(n.to_be_bytes())?);
        peer.label = format!("standby-{n}");
        let mut identity = managed_fixture::request(1, cut.revision());
        identity.id = (10000 + n).to_be_bytes();
        identity.operation = (20000 + n).to_be_bytes();
        cut = first
            .catalog
            .register_node(&cut, &identity, &peer, TIMEOUT)
            .await?
            .snapshot;
    }
    Ok(())
}

async fn archive_seed(observer: &RaftCells, seed: &managed_fixture::SeededCells) -> Result<()> {
    // Establish an explicit complete S3 cut before failing a voter.
    for (i, original) in seed.receipts.iter().enumerate() {
        let handle = observer.cell(seed.cells[i].clone())?;
        let mut options = CommandOptions::new(original.id, seed.retry);
        options.durability = Durability::S3;
        let receipt = handle
            .command(
                &handle.contract("Add")?,
                [7i64, 11][i].to_be_bytes().to_vec(),
                options,
            )
            .await?;
        ensure!(
            receipt.result == original.result
                && receipt.version == original.version
                && receipt.durability == Durability::S3
        );
    }
    Ok(())
}

async fn recover_with_discovery(
    rooted: bool,
    store: Arc<fault::Store>,
    mode: Discovery,
) -> Result<()> {
    let foca = !matches!(mode, Discovery::Disabled);
    let loaded = matches!(
        mode,
        Discovery::TargetedWrites | Discovery::ActiveWrites | Discovery::InterruptedWrites
    );
    let mut first = Fixture::with_store(rooted, managed_fixture::counter_class()?, store).await?;
    if loaded || matches!(mode, Discovery::ThousandEnrollments) {
        Box::pin(enroll_standbys(&first)).await?;
    }
    if foca {
        first.discovery = Some(Arc::new(crate::discovery_issuer()?));
        first.placement_domains = Some(
            (4u8..=7)
                .map(|id| {
                    Ok((
                        NodeId::new([id; 16])?,
                        ("local".into(), format!("zone-{id}")),
                    ))
                })
                .collect::<Result<_>>()?,
        );
    }
    let mut cluster = Box::pin(ManagedCluster::start_with_applications(
        first,
        &[7],
        ArchiveSetup::Initialized,
        false,
        None,
        managed_fixture::FirstGroupSetup::Normal,
    ))
    .await?;
    let mut stopped_index = None;
    let mut service = None;
    let replay_root = tempfile::tempdir()?;
    let work = async {
        let seed = seed_cells(&cluster.hosts, cluster.history).await?;
        discover(&cluster).await?;
        let index = leader(&cluster.hosts[..3], cluster.history).await?;
        if foca {
            Box::pin(rotate_serving_voter(&cluster, index)).await?;
        }
        let obsolete = (index + 1) % 3;
        let observer = &cluster.hosts[index];
        archive_seed(observer, &seed).await?;
        if matches!(mode, Discovery::TargetedWrites) {
            for host in &cluster.hosts {
                let op = RaftCellsOperator::new(host);
                op.set_discovery_mode(RaftDiscoveryMode::TargetedOnly)
                    .await?;
                let page = op.discovery(None, 1)?.context("suspended owner")?;
                ensure!(page.mode == RaftDiscoveryMode::TargetedOnly && page.phase == "suspended");
            }
        }
        let started = std::time::Instant::now();
        let store = &cluster.fixtures[0].store;
        let head_reads = store.fleet_head_reads.load(Ordering::Acquire);
        let view_reads = store.view_reads.load(Ordering::Acquire);
        let boot = RaftCellsOperator::new(&cluster.hosts[obsolete])
            .observe_node(TIMEOUT)
            .await?
            .fleet_boot
            .context("failed boot")?;
        let node = cluster.nodes.remove(obsolete);
        stopped_index = Some(obsolete);
        ensure!(matches!(
            node.shutdown(ShutdownMode::Preserve).await?,
            NodeOutcome::Stopped(_)
        ));
        let closure = RaftCellsOperator::new(&cluster.hosts[obsolete])
            .close()
            .await?;
        ensure!(
            closure.groups_total == 1
                && closure.mutation_outcomes == MutationOutcomes::NoUnresolvedLocalProducers
        );
        let disk = cluster.roots[obsolete].path().join("raft");
        let retained = isolation::disk_digest(&disk)?;
        let f = &cluster.fixtures[0];
        let independent = Arc::new(fault::Store::around(f.store.clone()));
        let namespace = f
            .domain
            .run(
                Catalog::new(
                    independent.clone(),
                    CatalogOptions {
                        prefix: "managed/".into(),
                        ..Default::default()
                    },
                )?
                .existing_namespace(f.declaration.namespace.clone()),
            )
            .await??;
        let verifier_directory = RangeDirectory::new(namespace, DirectoryLimits::default())?;
        let verifier = crate::managed_fixture::verifier::open(
            f,
            replay_root.path(),
            rooted,
            Default::default(),
        )
        .await?;
        independent
            .deny_group_payload_reads
            .store(true, Ordering::Release);
        let platform = Arc::new(Platform {
            cross_zone: matches!(mode, Discovery::FourHosts),
            catalog: f.catalog.clone(),
            directories: vec![verifier_directory],
            boot: boot.clone(),
            stopped: cluster.hosts[obsolete].clone(),
            hold: AtomicBool::new(true),
            active: Arc::new(AtomicUsize::new(0)),
            entered: tokio::sync::Notify::new(),
            contexts: Mutex::new(Vec::new()),
        });
        let inputs = Arc::new(Inputs {
            hosts: cluster
                .hosts
                .iter()
                .enumerate()
                .filter(|(i, _)| *i != obsolete)
                .map(|(_, host)| host.clone())
                .collect(),
            directories: vec![cluster.directory.clone()],
            histories: vec![cluster.history],
            failed: boot.clone(),
            calls: AtomicUsize::new(0),
            closed_evidence: None,
        });
        let registered = peer_fixture(f, 8).await?;
        let registered_root = tempfile::tempdir()?;
        let registered_node = start_node(
            registered_root.path(),
            registered.application.clone(),
            &registered.spec.label,
        )
        .await?;
        let (config, services) = registered
            .config(&registered_node, LogOpenMode::Create, 42)
            .await?;
        let inspection = NodeRaft::new(&registered_node)
            .start_raft_cells(config, services)
            .await?;
        let revision = f.catalog.read(TIMEOUT).await?.revision();
        let limits = RaftCellsOperator::new(&inspection).resource_usage().control;
        let baseline = service_usage(&inspection, limits)?;
        let refused = start(&f.catalog, &inspection, &inputs, &platform, &verifier).await;
        let refused = match refused {
            Ok(worker) => {
                worker.shutdown().await;
                false
            }
            Err(error) => matches!(
                error.downcast_ref::<FleetCatalogError>(),
                Some(FleetCatalogError::Conflict)
            ),
        };
        let after = service_usage(&inspection, limits)?;
        let clean = after == baseline;
        registered_node.shutdown(ShutdownMode::Preserve).await?;
        let after_revision = f.catalog.read(TIMEOUT).await?.revision();
        ensure!(
            refused && clean && after_revision == revision,
            "registered recovery admission: rooted={rooted}, refused={refused}, \
             baseline={baseline:?}, after={after:?}, revision={revision}->{after_revision}"
        );
        ensure!(
            platform.contexts.lock().unwrap().is_empty(),
            "registered boot entered isolation"
        );
        if matches!(mode, Discovery::ThousandEnrollments) {
            let spare = &cluster.hosts[3];
            let small = RaftCellsOperator::new(spare).resource_usage().control;
            ensure!(small.max_bytes == 32 * 1024 * 1024);
            let trial = start(&f.catalog, spare, &inputs, &platform, &verifier).await?;
            let rejected = wait(&trial, |s| {
                s.last_round_failure
                    == Some(cellule::raft::hosting::FleetMovementServiceFailure::Rejected)
                    && s.failure_detection.as_ref().is_some_and(|d| {
                        d.nodes
                            .iter()
                            .any(|n| n.boot == boot && n.consecutive_failures >= 3)
                    })
            })
            .await;
            trial.shutdown().await;
            rejected?;
            ensure!(platform.contexts.lock().unwrap().is_empty());
            ensure!(
                f.catalog.read(TIMEOUT).await?.revision() == revision,
                "undersized controller published an irreversible isolation intent"
            );
        }
        let limits = RaftCellsOperator::new(observer).resource_usage().control;
        let baseline = service_usage(observer, limits)?;
        service = Some(start(&f.catalog, observer, &inputs, &platform, &verifier).await?);
        if foca {
            let worker = service.as_ref().context("running recovery")?;
            wait(worker, |status| {
                status.failure_detection.as_ref().is_some_and(|d| {
                    d.witness_target.as_ref() == Some(&boot)
                        && d.witness_failures >= 3
                        && d.witness_boot.as_ref().is_some_and(|other| {
                            other.node != boot.node
                                && other.node != cluster.fixtures[index].spec.node.bytes()
                        })
                })
            })
            .await?;
            let view = Box::pin(managed_fixture::operator::controller(
                f, &cluster.directory, observer,
            )).await?;
            let witness = view.witness.context("cross-zone witness absent from management status")?;
            ensure!(witness.target == hex::encode(boot.node) && witness.failures >= 3);
            ensure!(
                platform.contexts.lock().unwrap().is_empty(),
                "early isolation during cross-zone grace"
            );
        }
        let mut writes = if loaded {
            let mut writes = RepairWrites::new()?;
            writes.append(observer, &seed).await?;
            ensure!(platform.contexts.lock().unwrap().is_empty());
            Some(writes)
        } else {
            None
        };
        tokio::time::timeout(
            TIMEOUT * if foca { 10 } else { 4 },
            platform.entered.notified(),
        )
        .await
        .context("failure detector did not enter rooted platform isolation")?;
        let detection_elapsed = started.elapsed();
        let context = platform
            .contexts
            .lock()
            .unwrap()
            .last()
            .cloned()
            .context("rooted failure context")?;
        ensure!(context.boot() == &boot && platform.active.load(Ordering::Acquire) == 1);
        let charged = service_usage(observer, limits)?;
        ensure!(
            charged.workers == baseline.workers + 1
                && charged.bytes > baseline.bytes
                && charged.bytes <= limits.max_bytes
        );
        let duplicate = start(&f.catalog, observer, &inputs, &platform, &verifier).await;
        ensure!(matches!(
            duplicate
                .err()
                .and_then(|e| e.downcast::<FleetCatalogError>().ok()),
            Some(FleetCatalogError::Overloaded)
        ));
        ensure!(service_usage(observer, limits)? == charged);
        ensure!(
            inputs.calls.load(Ordering::Acquire) == 0,
            "repair ran before platform isolation completed"
        );
        service.take().unwrap().shutdown().await;
        ensure!(service_usage(observer, limits)? == baseline);
        ensure!(
            platform.active.load(Ordering::Acquire) == 0,
            "shutdown did not join the isolation callback"
        );
        let cut = f.catalog.read(TIMEOUT).await?;
        ensure!(
            f.catalog
                .evacuation_admission(&cut, context.operation(), TIMEOUT)
                .await?
                .node()
                .bytes()
                == boot.node
        );
        ensure!(f.catalog.pending_movements(&cut, TIMEOUT).await?.is_empty());
        let outage = if matches!(mode, Discovery::InterruptedWrites) {
            ensure!(cut.disruption_held());
            let paused = Box::pin(discovery_outage::Outage::suspend(&cluster, &inputs.hosts, cut.revision())).await?;
            ensure!(f.catalog.read(TIMEOUT).await?.revision() == cut.revision());
            ensure!(inputs.calls.load(Ordering::Acquire) == 0);
            Some(paused)
        } else {
            None
        };
        platform.hold.store(false, Ordering::Release);
        service = Some(start(&f.catalog, observer, &inputs, &platform, &verifier).await?);
        let worker = service.as_ref().unwrap();
        let finalization = wait(worker, |status| {
            status
                .failure_recovery
                .as_ref()
                .is_some_and(|r| r.phase == FleetFailureRecoveryPhase::VerifyingFinalization)
                && independent
                    .denied_group_payload_reads
                    .load(Ordering::Acquire)
                    > 0
        });
        if let Some(load) = &mut writes {
            let mut finalization = std::pin::pin!(finalization);
            loop {
                // Only race the interval against the observer. Always settle
                // an issued mutation before polling for the next phase.
                cellule::asyncrt::select! {
                    result = &mut finalization => break result?,
                    _ = tokio::time::sleep(Duration::from_millis(100)) => {
                        if worker.status().failure_recovery.is_some_and(|r| {
                            r.phase == FleetFailureRecoveryPhase::Repairing
                        }) {
                            if let Some(paused) = &outage {
                                paused.verify_suspended(&inputs.hosts)?;
                            }
                            load.append(observer, &seed).await?;
                        }
                    }
                }
            }
            ensure!(load.next > 3, "no writes overlapped automatic voter repair");
        } else {
            finalization.await?;
        }
        let cut = f.catalog.read(TIMEOUT).await?;
        ensure!(f
            .catalog
            .finalization_receipt(&cut, context.operation(), TIMEOUT)
            .await?
            .is_none());
        ensure!(f
            .catalog
            .isolated_removal_receipt(&cut, context.operation(), TIMEOUT)
            .await?
            .is_none());
        ensure!(
            f.catalog
                .pending_reservations(&cut, TIMEOUT)
                .await?
                .is_empty(),
            "completed repair retained the active debit"
        );
        ensure!(
            RaftCellsOperator::new(&cluster.hosts[3])
                .resource_usage()
                .retained_manifest_cells
                == Some(2)
        );
        ensure!(isolation::disk_digest(&disk)? == retained);
        service.take().unwrap().shutdown().await;
        ensure!(service_usage(observer, limits)? == baseline);
        let payload_reads = independent.group_payload_reads.load(Ordering::Acquire);
        let isolation_calls = platform.contexts.lock().unwrap().len();
        ensure!(isolation_calls >= 2 && inputs.calls.load(Ordering::Acquire) > 0);
        independent
            .deny_group_payload_reads
            .store(false, Ordering::Release);
        service = Some(start(&f.catalog, observer, &inputs, &platform, &verifier).await?);
        wait(service.as_ref().unwrap(), |status| {
            status.failure_recovery.as_ref().is_some_and(|r| {
                r.phase == FleetFailureRecoveryPhase::Removed && r.removed_revision.is_some()
            })
        })
        .await?;
        ensure!(
            platform.contexts.lock().unwrap().len() == isolation_calls,
            "restart repeated a committed platform isolation"
        );
        let status = service
            .as_ref()
            .unwrap()
            .status()
            .failure_recovery
            .context("terminal failure recovery status")?;
        ensure!(status.context == context);
        let view = Box::pin(managed_fixture::operator::controller(
            f, &cluster.directory, observer,
        )).await?;
        let repair = view.repair.context("terminal repair absent from management status")?;
        ensure!(repair.operation_id == hex::encode(context.operation().bytes())
            && repair.node == hex::encode(boot.node)
            && repair.phase == FleetFailureRecoveryPhase::Removed
            && repair.removed_revision == status.removed_revision);
        service.take().unwrap().shutdown().await;
        ensure!(service_usage(observer, limits)? == baseline);
        let cut = f.catalog.read(TIMEOUT).await?;
        let removed = f
            .catalog
            .isolated_removal_receipt(&cut, context.operation(), TIMEOUT)
            .await?
            .context("journal-confirmed isolated removal")?;
        ensure!(
            removed.node() == boot.node
                && Some(removed.applied_revision()) == status.removed_revision
        );
        ensure!(removed.isolation_digest() != [0; 32] && removed.candidate_digest() != [0; 32]);
        ensure!(f
            .catalog
            .authorize_host(&cut, cluster.fixtures[obsolete].spec.node, TIMEOUT)
            .await
            .is_err());
        ensure!(
            f.catalog
                .pending_reservations(&cut, TIMEOUT)
                .await?
                .is_empty()
                && f.catalog.pending_movements(&cut, TIMEOUT).await?.is_empty()
        );
        ensure!(
            isolation::disk_digest(&disk)? == retained,
            "terminal removal reclaimed the old engine"
        );
        ensure!(
            independent.group_payload_reads.load(Ordering::Acquire) > payload_reads,
            "terminal proof borrowed serving state instead of S3 replay"
        );
        if let Some(mut load) = writes {
            let removal_elapsed = started.elapsed();
            let head_reads = store.fleet_head_reads.load(Ordering::Acquire) - head_reads;
            let view_reads = store.view_reads.load(Ordering::Acquire) - view_reads;
            let mut max_age_ms = 0;
            for host in &inputs.hosts {
                let page = RaftCellsOperator::new(host)
                    .discovery(None, 4)?
                    .context("survivor")?;
                ensure!(page.fresh);
                max_age_ms = max_age_ms.max(page.trust_age_ms);
                if matches!(mode, Discovery::TargetedWrites | Discovery::InterruptedWrites) {
                    ensure!(page.mode == RaftDiscoveryMode::TargetedOnly && page.phase == "suspended");
                } else {
                    ensure!(page.mode == RaftDiscoveryMode::Active && page.phase == "active");
                    ensure!(page.exchange_age_ms.is_some_and(|age| Duration::from_millis(age) < removal_elapsed));
                }
            }
            transfer_to_replacement(&inputs.hosts, obsolete, cluster.history).await?;
            let replacement = &cluster.hosts[3];
            load.verify(replacement, &seed).await?;
            if let Some(paused) = outage {
                Box::pin(paused.rejoin(&cluster, &inputs.hosts, registered.spec.node)).await?;
                load.append(replacement, &seed).await?;
                let current = f.catalog.read(TIMEOUT).await?;
                ensure!(f.catalog.authorize_host(&current, cluster.fixtures[obsolete].spec.node, TIMEOUT).await.is_err());
            }
            verify_cells(replacement, &seed, load.next).await?;
            eprintln!(
                "{mode:?} extents={rooted} verified_increments={} isolation_ms={} removal_ms={} fleet_head_reads={head_reads} view_reads={view_reads} survivor_max_trust_age_ms={max_age_ms}",
                load.ledger.len() * 2, detection_elapsed.as_millis(), removal_elapsed.as_millis()
            );
        } else {
            verify_cells(observer, &seed, 2).await?;
        }
        Ok::<_, anyhow::Error>(())
    }
    .await;
    if let Some(service) = service {
        service.shutdown().await;
    }
    if let Some(index) = stopped_index {
        cluster.hosts.remove(index);
    }
    let joined = close(std::mem::take(&mut cluster.nodes), &cluster.hosts).await;
    cluster.fixtures[0].domain.shutdown().await;
    if work.is_err() || joined.is_err() {
        for root in std::mem::take(&mut cluster.roots) {
            eprintln!(
                "retained failed automatic recovery disk: {}",
                root.keep().display()
            );
        }
        eprintln!(
            "retained independent recovery verifier: {}",
            replay_root.keep().display()
        );
    }
    joined?;
    work
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn foca_overlapping_failures_survive_controller_handoff_and_review() -> Result<()> {
    Box::pin(overlap_scenario(
        Arc::new(fault::Store::default()),
        Overlap::Persistent,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated RustFS and a real five-minute health window"]
async fn rustfs_foca_overlapping_loss_rejoins_and_releases_after_clean_window() -> Result<()> {
    let store = Arc::new(fault::Store::around(rustfs::store("foca-overlap", false)?));
    Box::pin(overlap_scenario(store, Overlap::Restore)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn foca_overlapping_loss_preserves_dispatched_isolation_and_repair() -> Result<()> {
    Box::pin(overlap_scenario(
        Arc::new(fault::Store::default()),
        Overlap::Dispatched,
    ))
    .await
}

enum Overlap {
    Persistent,
    Restore,
    Dispatched,
}

async fn overlap_scenario(store: Arc<fault::Store>, scenario: Overlap) -> Result<()> {
    let dispatched = matches!(scenario, Overlap::Dispatched);
    let restore = matches!(scenario, Overlap::Restore);
    let mut first = Fixture::with_store(false, managed_fixture::counter_class()?, store).await?;
    first.discovery = Some(Arc::new(crate::discovery_issuer()?));
    let mut cluster = Box::pin(ManagedCluster::start_with_applications(
        first,
        &[7],
        ArchiveSetup::Initialized,
        false,
        None,
        managed_fixture::FirstGroupSetup::Normal,
    ))
    .await?;
    let mut service = None;
    let mut removed = Vec::new();
    let replay_root = tempfile::tempdir()?;
    let work = async {
        discover(&cluster).await?;
        let seed = seed_cells(&cluster.hosts, cluster.history).await?;
        if dispatched {
            let index = leader(&cluster.hosts[..3], cluster.history).await?;
            archive_seed(&cluster.hosts[index], &seed).await?;
        }
        let boot = RaftCellsOperator::new(&cluster.hosts[1])
            .observe_node(TIMEOUT)
            .await?
            .fleet_boot
            .context("failed boot")?;
        for idx in [2, 1].into_iter().filter(|idx| !dispatched || *idx == 1) {
            let node = cluster.nodes.remove(idx);
            removed.push(idx);
            ensure!(matches!(
                node.shutdown(ShutdownMode::Preserve).await?,
                NodeOutcome::Stopped(_)
            ));
            RaftCellsOperator::new(&cluster.hosts[idx]).close().await?;
        }
        let f = &cluster.fixtures[0];
        let verifier = crate::managed_fixture::verifier::open(
            f,
            replay_root.path(),
            false,
            Default::default(),
        )
        .await?;
        let platform = Arc::new(Platform {
            cross_zone: false,
            catalog: f.catalog.clone(),
            directories: vec![cluster.directory.clone()],
            boot: boot.clone(),
            stopped: cluster.hosts[1].clone(),
            hold: AtomicBool::new(true),
            active: Arc::new(AtomicUsize::new(0)),
            entered: tokio::sync::Notify::new(),
            contexts: Mutex::new(Vec::new()),
        });
        let inputs = Arc::new(Inputs {
            hosts: vec![cluster.hosts[0].clone(), cluster.hosts[3].clone()],
            directories: vec![cluster.directory.clone()],
            histories: vec![cluster.history],
            failed: boot,
            calls: AtomicUsize::new(0),
            closed_evidence: None,
        });
        service = Some(start(&f.catalog, &cluster.hosts[0], &inputs, &platform, &verifier).await?);
        if dispatched {
            tokio::time::timeout(TIMEOUT * 6, platform.entered.notified()).await?;
            ensure!(platform.active.load(Ordering::Acquire) == 1);
            // Host 1 is already absent from nodes, so node 1 now owns host 2.
            let node = cluster.nodes.remove(1);
            removed.push(2);
            ensure!(matches!(
                node.shutdown(ShutdownMode::Preserve).await?,
                NodeOutcome::Stopped(_)
            ));
            RaftCellsOperator::new(&cluster.hosts[2]).close().await?;
        }
        let id = managed_fixture::operator::await_hold(f, &cluster.directory, None).await?;
        Box::pin(managed_fixture::operator::probe_status(
            f,
            &cluster.directory,
            &cluster.hosts[0],
            true,
        ))
        .await?;
        service.take().unwrap().shutdown().await;
        Box::pin(managed_fixture::operator::probe_status(
            f,
            &cluster.directory,
            &cluster.hosts[0],
            false,
        ))
        .await?;
        if restore || dispatched {
            // Resume only the original engines. No replacement or new votes
            // are authorized by the hold or the operator acknowledgement.
            while let Some(&idx) = removed.last() {
                let fixture = &cluster.fixtures[idx];
                let node = start_node(
                    cluster.roots[idx].path(),
                    fixture.application.clone(),
                    &fixture.spec.label,
                )
                .await?;
                let opened = async {
                    let (mut config, services) = fixture
                        .config(&node, LogOpenMode::Resume, 81 + idx as u8)
                        .await?;
                    archives::configure(&mut config);
                    NodeRaft::new(&node)
                        .start_raft_cells(config, services)
                        .await
                }
                .await;
                let host = match opened {
                    Ok(host) => host,
                    Err(error) => {
                        node.shutdown(ShutdownMode::Preserve).await?;
                        return Err(error).context("resume original voter under hold");
                    }
                };
                cluster.hosts[idx] = host;
                cluster.nodes.insert(idx - usize::from(dispatched), node);
                removed.pop();
                // A retained disk preserves the voter, never the prior boot's
                // capacity attestation. Qualify the successor before repair.
                let cut = fixture.catalog.read(TIMEOUT).await?;
                ensure!(matches!(
                    fixture
                        .catalog
                        .authorize_capacity(&cut, fixture.spec.node, TIMEOUT)
                        .await,
                    Err(FleetCatalogError::Conflict)
                ));
                managed_fixture::admit_capacity(
                    fixture,
                    &cluster.hosts[idx],
                    &cluster.directory,
                    220 + 2 * idx as u8,
                )
                .await?;
                if dispatched {
                    break;
                }
            }
            if dispatched {
                discover_survivors(&cluster, Some(1)).await?;
                let inputs = Arc::new(Inputs {
                    hosts: [0, 2, 3].map(|i| cluster.hosts[i].clone()).to_vec(),
                    directories: vec![cluster.directory.clone()],
                    histories: vec![cluster.history],
                    failed: inputs.failed.clone(),
                    calls: AtomicUsize::new(0),
                    closed_evidence: None,
                });
                let original = platform.contexts.lock().unwrap()[0].clone();
                platform.hold.store(false, Ordering::Release);
                service = Some(
                    start(&f.catalog, &cluster.hosts[0], &inputs, &platform, &verifier).await?,
                );
                wait(service.as_ref().unwrap(), |status| {
                    status.failure_recovery.as_ref().is_some_and(|r| {
                        r.phase == FleetFailureRecoveryPhase::Removed && r.context == original
                    })
                })
                .await?;
                ensure!(inputs.calls.load(Ordering::Acquire) > 0);
                ensure!(platform
                    .contexts
                    .lock()
                    .unwrap()
                    .iter()
                    .all(|ctx| *ctx == original));
                ensure!(
                    managed_fixture::operator::await_hold(f, &cluster.directory, None).await? == id
                );
                Box::pin(check_placement_hold(&cluster, true)).await?;
                return Ok(());
            }
            discover(&cluster).await?;
            let index = leader(&cluster.hosts[..3], cluster.history).await?;
            verify_cells(&cluster.hosts[index], &seed, 2).await?;
        }
        let before_review = tokio::time::Instant::now();
        Box::pin(managed_fixture::operator::review_hold(
            f,
            &cluster.directory,
            &id,
        ))
        .await?;
        let standby = &cluster.fixtures[3];
        Box::pin(check_placement_hold(&cluster, true)).await?;
        service = Some(
            start(
                &standby.catalog,
                &cluster.hosts[3],
                &inputs,
                &platform,
                &verifier,
            )
            .await?,
        );
        if restore {
            Box::pin(managed_fixture::operator::await_release(
                standby,
                &cluster.directory,
                &id,
                service.as_ref().unwrap(),
                &cluster.hosts[3],
            ))
            .await?;
            ensure!(
                before_review.elapsed() >= Duration::from_secs(300),
                "hold released early"
            );
            leader(&cluster.hosts[..3], cluster.history).await?;
            service.take().unwrap().shutdown().await;
            Box::pin(check_placement_hold(&cluster, false)).await?;
        } else {
            managed_fixture::operator::await_hold(standby, &cluster.directory, Some(&id)).await?;
        }
        ensure!(platform.contexts.lock().unwrap().is_empty());
        ensure!(inputs.calls.load(Ordering::Acquire) == 0);
        Ok::<_, anyhow::Error>(())
    }
    .await;
    if let Some(service) = service {
        service.shutdown().await;
    }
    for idx in removed {
        cluster.hosts.remove(idx);
    }
    let joined = close(std::mem::take(&mut cluster.nodes), &cluster.hosts).await;
    cluster.fixtures[0].domain.shutdown().await;
    work?;
    joined
}

async fn check_placement_hold(cluster: &ManagedCluster, held: bool) -> Result<()> {
    use cellule::raft::hosting::{
        FleetRequestIdentity, FleetResourceRequest, FleetTopologyIntentRequest,
    };
    let catalog = &cluster.fixtures[3].catalog;
    let cut = catalog.read(TIMEOUT).await?;
    let request = FleetTopologyIntentRequest {
        identity: FleetRequestIdentity {
            id: [217; 16],
            operation: [218; 16],
            principal: "standby".into(),
            expected_revision: cut.revision(),
        },
        keep: cluster.fixtures.iter().map(|f| f.spec.node).collect(),
        policy: FleetTopologyPolicy {
            revision: 1,
            distinct_zones: false,
            distinct_regions: false,
            max_work: 1000,
        },
    };
    let result = catalog
        .begin_topology(
            &cut,
            &request,
            std::slice::from_ref(&cluster.directory),
            TIMEOUT,
        )
        .await;
    if held {
        ensure!(
            matches!(result, Err(FleetCatalogError::DisruptionInProgress { .. })),
            "a hold must block elective placement"
        );
        let standby = &cluster.hosts[3];
        let local = RaftCellsOperator::new(standby)
            .observe_node(TIMEOUT)
            .await?;
        let direct = FleetResourceRequest {
            identity: FleetRequestIdentity {
                id: [215; 16],
                operation: [216; 16],
                ..request.identity
            },
            group: cluster.history,
            peak: FleetResourceBounds {
                engine_slots: 1,
                durable_bytes: local.node.profile.bytes_per_group,
                memory_bytes: 8 * 1024 * 1024,
            },
            attestation: occupancy(local)?,
        };
        let reservation = Box::pin(catalog.reserve_resources(
            &cut,
            &direct,
            standby,
            std::slice::from_ref(&cluster.directory),
            TIMEOUT,
        ))
        .await;
        ensure!(
            matches!(
                reservation,
                Err(FleetCatalogError::DisruptionInProgress { .. })
            ),
            "a direct reservation bypassed the hold"
        );
        ensure!(catalog.read(TIMEOUT).await?.revision() == cut.revision());
    } else {
        result?;
    }
    Ok(())
}
