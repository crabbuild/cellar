// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Storage side of the process-isolated local RustFS qualification.
use super::super::{
    failure_service::{Joined, Resources as Sample},
    service_fleet::benchmark,
};
use super::*;
use crate::asyncrt::{mono_ms, ExecutionDomain};
use cellule::raft::hosting::{
    LeadershipTransfer, LogOpenMode, NodeRaft, RaftNamespaceRegistration, RaftPeerNode,
    RuntimeError,
};

type Requests = Arc<AsyncMutex<Lines<BufReader<tokio::io::Stdin>>>>;

async fn reply(value: impl Serialize) -> Result<()> {
    let mut line = b"\nworker ".to_vec();
    serde_json::to_writer(&mut line, &value)?;
    line.push(b'\n');
    let mut out = tokio::io::stdout();
    out.write_all(&line).await?;
    out.flush().await?;
    Ok(())
}

async fn read<T: DeserializeOwned>(requests: &Requests) -> Result<T> {
    let line = requests
        .lock()
        .await
        .next_line()
        .await?
        .context("coordinator disconnected")?;
    Ok(serde_json::from_str(&line)?)
}

fn fixture(
    index: usize,
    key: Vec<u8>,
    meter: &Meter,
    domain: Arc<ExecutionDomain>,
) -> Result<Fixture> {
    let application: Arc<dyn Application> = Arc::new(
        Registry::new(|_, _| Box::pin(async { Ok(Output::Done) })).raft_class(counter_class()?)?,
    );
    let class = application.resolve_raft_class("Counter")?;
    let (backing, history, buckets) = meter.open()?;
    let mut store = fixture::fault::Store::around(backing);
    store.availability_store = Some(history);
    let store = Arc::new(store);
    let cluster = ClusterId::new([1; 16])?;
    let catalog = Fixture::open_catalog(&domain, store.clone(), cluster)?;
    let mut declarations = Vec::new();
    for n in [2, 181] {
        let mut config = NamespaceConfig::new(
            cluster,
            NamespaceId::new([n; 16])?,
            cellule_logic::NamespaceMode::Raft,
            class.schema_digest(),
        );
        config.minimum_durability = Durability::Quorum;
        declarations.push(RaftNamespaceRegistration {
            namespace: catalog.bind_namespace(config)?,
            class: class.name().into(),
        });
    }
    let mut f = Fixture::configured(domain, store, catalog, application, declarations)?;
    if index != 0 {
        f.spec = peer_spec(&f, 4 + index as u8)?;
    }
    f.fleet_buckets = Some(buckets);
    f.node_lease_ttl_ms = Some(10_000);
    let mut ca = rcgen::CertificateParams::new(Vec::<String>::new())?;
    ca.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    f.discovery = Some(Arc::new(Issuer::self_signed(
        ca,
        rcgen::KeyPair::try_from(key.as_slice())?,
    )?));
    f.placement_domains = Some(
        (4u8..=7)
            .map(|n| Ok((NodeId::new([n; 16])?, ("local".into(), format!("zone-{n}")))))
            .collect::<Result<_>>()?,
    );
    Ok(f)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "managed by the private all-paths RustFS coordinator"]
async fn storage_owner() -> Result<()> {
    ensure!(enabled()?);
    let requests = Arc::new(AsyncMutex::new(BufReader::new(tokio::io::stdin()).lines()));
    let (index, key): (usize, Vec<u8>) = read(&requests).await?;
    ensure!(index < 4);
    let meter = Meter::default();
    let domain = Arc::new(ExecutionDomain::new(tokio::runtime::Handle::current()));
    let f = fixture(index, key, &meter, domain.clone())?;
    let root = tempfile::tempdir()?;
    let result = Box::pin(serve(f, root.path(), index, meter, requests)).await;
    domain.shutdown().await;
    result
}

struct Owner {
    f: Fixture,
    host: RaftCells,
    index: usize,
    meter: Meter,
    baseline: u64,
    revision: u64,
    seeds: Vec<SeededCells>,
    groups: [GroupHistory; 2],
    directories: Vec<RangeDirectory>,
}

async fn serve(
    f: Fixture,
    root: &Path,
    index: usize,
    meter: Meter,
    requests: Requests,
) -> Result<()> {
    let adapter = adapter(&f)?;
    let mut directories = Vec::new();
    for d in [&f.declaration, &f.additional_namespaces[0]] {
        let namespace = f
            .domain
            .run(adapter.existing_namespace(d.namespace.clone()))
            .await??;
        directories.push(RangeDirectory::new(namespace, DirectoryLimits::default())?);
    }
    let (node, mut config, services) = f
        .start_voter(root, LogOpenMode::Create, 24 + index as u8)
        .await?;
    if index < 3 {
        config.host.max_control_bytes = 64 * 1024 * 1024;
    }
    fixture::archives::configure(&mut config);
    if benchmark::production_archive()? {
        config.shared.archive.as_mut().context("archive")?.io = Default::default();
    }
    let peer = &config.peers[0];
    let addresses = [peer.control_address, peer.data_address, peer.query_address];
    let host = NodeRaft::new(&node)
        .start_raft_cells(config, services)
        .await?;
    let op = RaftCellsOperator::new(&host);
    let view = op.observe_node(TIMEOUT).await?;
    ensure!(view.node.groups == 0 && view.fleet_boot.context("boot")?.node == id(index)?.bytes());
    let mut owner = Owner {
        groups: histories(&f)?,
        f,
        host: host.clone(),
        index,
        meter,
        baseline: 0,
        revision: 0,
        seeds: Vec::new(),
        directories,
    };
    reply((std::process::id(), addresses)).await?;
    let outcome = owner
        .f
        .domain
        .clone()
        .run(async {
            loop {
                match read(&requests).await? {
                    Action::Close => return Ok::<_, anyhow::Error>(None),
                    Action::Remove(start) => {
                        let boot = op
                            .observe_node(TIMEOUT)
                            .await?
                            .fleet_boot
                            .context("lost boot")?;
                        return Ok(Some((start, boot)));
                    }
                    action => reply(Box::pin(owner.act(action, &requests)).await?).await?,
                }
            }
        })
        .await;
    let stopped = node.shutdown(ShutdownMode::Preserve).await;
    let report = op.close().await?;
    ensure!(
        matches!(stopped?, NodeOutcome::Stopped(_))
            && op.is_closed()
            && report.mutation_outcomes == MutationOutcomes::NoUnresolvedLocalProducers
    );
    if let Some((start, boot)) = outcome?? {
        ensure!(report.groups_total == 2 && index == 1);
        // Keep the meter's clock and drain timer in the fixture domain
        // even after the lease-bearing node has joined.
        let counts = owner
            .f
            .domain
            .run(
                owner
                    .meter
                    .collect(start, u64::MAX, owner.trust() - owner.baseline),
            )
            .await??;
        reply((boot, counts)).await
    } else {
        reply(()).await
    }
}

impl Owner {
    fn trust(&self) -> u64 {
        let c = self.f.catalog.object_traffic().activity.managed_trust;
        c.gets + c.heads + c.lists
    }

    async fn act(&mut self, action: Action, requests: &Requests) -> Result<Value> {
        let op = RaftCellsOperator::new(&self.host);
        let monitor = self.host.discovery_monitor();
        let f = &self.f;
        match action {
            Action::Capacity => {
                admit_capacity(
                    f,
                    &self.host,
                    &self.directories[0],
                    40 + 2 * self.index as u8,
                )
                .await?
            }
            Action::Activate(n) => {
                let cut = f.catalog.read(TIMEOUT).await?;
                for i in 0..4 {
                    inspect_current(&self.host, id(i)?, cut.revision()).await?;
                }
                let authorization = f
                    .catalog
                    .authorize_group(&cut, &self.groups[n], TIMEOUT)
                    .await?;
                op.activate_managed_initial_group(authorization, TIMEOUT)
                    .await?;
            }
            Action::Check(revision) => {
                let cut = f.catalog.read(TIMEOUT).await?;
                for i in 0..4 {
                    if i == 1
                        && f.catalog.describe_node(&cut, id(i)?, TIMEOUT).await?.state
                            == cellule::raft::hosting::FleetNodeState::Removed
                    {
                        ensure!(monitor
                            .loopback_trust()
                            .context("missing trust")?
                            .node(id(i)?)
                            .is_none());
                        ensure!(op.observe_node(TIMEOUT).await?.node.groups == 2);
                        continue;
                    }
                    inspect_current(&self.host, id(i)?, revision).await?;
                }
            }
            Action::Observe {
                partition,
                revision,
                total,
                members,
            } => {
                let mut roster = Roster::new();
                for m in members {
                    let node = NodeId::new(m.node)?;
                    roster.insert(
                        node,
                        Peer {
                            service_only: m.service_only,
                            node,
                            boot: ProposalId::new(m.boot)?,
                            process: ProcessGeneration::new(m.process)?,
                            epoch: m.epoch,
                            generation: m.generation,
                        },
                    );
                }
                let (local, observed) = monitor.loopback_members();
                ensure!(local == id(self.index)? && roster.contains_key(&local));
                ensure!(observed.keys().all(
                    |node| *node != local && partition_tests::assignment(*node, 7) == partition
                ));
                let (count, recent, ..) = monitor.loopback_sample(&roster);
                let current = monitor.loopback_current(revision);
                if current && count + 1 == roster.len() && recent {
                    let page = monitor.page(None, 256)?.context("worker roster")?;
                    ensure!(
                        page.partition == partition
                            && page.partitions == 7
                            && page.fresh
                            && page.mode == RaftDiscoveryMode::Active
                            && page.phase == "active"
                    );
                    ensure!(
                        page.eligible_peers == count
                            && page.remote_participants + roster.len() == total
                            && page.members.len() == count
                            && page.next_cursor.is_none()
                    );
                    for entry in page.members {
                        let node = NodeId::new(
                            hex::decode(entry.node)?
                                .try_into()
                                .map_err(|_| anyhow::anyhow!("invalid member"))?,
                        )?;
                        ensure!(roster
                            .get(&node)
                            .is_some_and(|p| p.service_only == entry.service_only
                                && p.generation.get() == entry.generation
                                && p.epoch == entry.epoch));
                    }
                }
                return Ok(json!((count, recent, current)));
            }
            Action::Leader(n) => match op.group(self.groups[n]) {
                Ok(group) => {
                    let state = group.status().await?;
                    return Ok(json!(
                        state.ready && state.leader == Some(self.index as u64 + 1)
                    ));
                }
                Err(RuntimeError::NotFound) => return Ok(json!(false)),
                Err(e) => return Err(e.into()),
            },
            Action::Transfer(n, target) => {
                let group = op.group(self.groups[n])?;
                let progress = group.replication_status(TIMEOUT).await?;
                group
                    .transfer_leadership(
                        LeadershipTransfer {
                            target: MemberId::new(target)?,
                            expected_term: progress.term,
                            expected_revision: progress.membership_revision,
                        },
                        TIMEOUT,
                    )
                    .await?;
            }
            Action::Rotate => {
                let original = op
                    .observe_node(TIMEOUT)
                    .await?
                    .fleet_boot
                    .context("voter boot")?;
                let generation = op.discovery(None, 1)?.context("discovery")?.generation;
                let handle = f.rotation.lock().unwrap().clone().context("rotation")?;
                let key = rcgen::KeyPair::generate()?;
                let ca = f.discovery.as_ref().context("issuer")?;
                let cert = rcgen::CertificateParams::new(vec![f.spec.server_name.clone()])?
                    .signed_by(&key, ca.as_ref())?;
                let installed = tokio::time::timeout(
                    TIMEOUT * 6,
                    handle.rotate(
                        vec![ca.der().clone()],
                        vec![cert.der().clone()],
                        rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
                    ),
                )
                .await??;
                ensure!(
                    installed > generation
                        && op.observe_node(TIMEOUT).await?.fleet_boot == Some(original)
                );
            }
            Action::Grant([control_address, data_address, query_address], revision) => {
                inspect_current(&self.host, id(0)?, revision).await?;
                let peer = RaftPeerNode {
                    node: id(0)?,
                    disk: DiskLineage::new([14; 16])?,
                    process: ProcessGeneration::new([24; 16])?,
                    label: "shared-managed".into(),
                    server_name: "localhost".into(),
                    control_address,
                    data_address,
                    query_address,
                };
                for history in self.groups {
                    op.grant_command_origin(NamespaceCommandOrigin {
                        cluster: history.cluster,
                        namespace: history.namespace,
                        revision: 1,
                        peer: peer.clone(),
                    })?;
                    op.grant_query_origin(NamespaceQueryOrigin {
                        cluster: history.cluster,
                        namespace: history.namespace,
                        revision: 1,
                        peer: peer.clone(),
                    })?;
                }
            }
            Action::Seed(n) => self.seeds.push(seed_on(&self.host, self.groups[n]).await?),
            Action::Manifest(cells) => {
                tokio::time::timeout(TIMEOUT, async {
                    while op.resource_usage().host.controller.groups != 2
                        || op.resource_usage().retained_manifest_cells != Some(cells)
                    {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await?;
            }
            Action::Confirm => {
                ensure!(self.seeds.len() == 2);
                for seed in &self.seeds {
                    for (i, previous) in seed.receipts.iter().enumerate() {
                        let cell = self.host.cell(seed.cells[i].clone())?;
                        let mut options = CommandOptions::new(previous.id, seed.retry);
                        options.durability = Durability::S3;
                        let durable = cell
                            .command(
                                &cell.contract("Add")?,
                                [7i64, 11][i].to_be_bytes().to_vec(),
                                options,
                            )
                            .await?;
                        ensure!(
                            durable.result == previous.result
                                && durable.version == previous.version
                                && durable.durability == Durability::S3
                        );
                    }
                }
            }
            Action::Arm(revision) => {
                benchmark::check(&[monitor], revision)?;
                self.revision = revision;
                self.baseline = self.trust();
                self.meter.arm()?;
            }
            Action::End(start, end) => {
                let trust = self.trust() - self.baseline;
                let counts = self.meter.collect(start, end, trust).await?;
                benchmark::check(&[monitor], self.revision)?;
                return Ok(serde_json::to_value(counts)?);
            }
            Action::Commands(hot) => {
                return Ok(json!(
                    benchmark::commands(&self.host, &self.seeds, hot, mono_ms()).await?
                ))
            }
            Action::Resources => return Ok(json!(self.host.sample(TIMEOUT).await?)),
            Action::Repair(boot) => {
                return Ok(json!((
                    None::<usize>,
                    Box::pin(self.repair(*boot, requests)).await?
                )))
            }
            Action::Proof(n) => {
                let proof = op.group(self.groups[n])?.quorum_membership(TIMEOUT).await?;
                let mut voters = proof.configuration().voters.clone();
                voters.sort_unstable();
                ensure!(
                    voters == [1, 3, 4]
                        && proof.configuration().voters_outgoing.is_empty()
                        && proof.configuration().learners.is_empty()
                );
            }
            Action::Verify => {
                ensure!(self.seeds.len() == 2);
                for seed in &self.seeds {
                    fixture::movement::verify_cells(&self.host, seed, 2).await?;
                }
                let cut = f.catalog.read(TIMEOUT).await?;
                ensure!(
                    f.catalog
                        .check_inventory(&cut, &self.directories, TIMEOUT)
                        .await?
                        .histories()
                        == 2
                );
            }
            Action::Close | Action::Remove(_) => anyhow::bail!("unexpected shutdown"),
        }
        Ok(Value::Null)
    }
}

// Evidence from the coordinator is sent only after waiting for the process
// that returned the exact stopped boot. No new process can claim its disk.
struct Exited(FleetBootBinding);

impl Joined for Exited {
    fn joined(&self, boot: &FleetBootBinding) -> bool {
        self.0 == *boot
    }
}

struct Source {
    node: NodeId,
    index: usize,
    local: Option<RaftCells>,
    requests: Requests,
}

#[async_trait::async_trait]
impl Sample for Source {
    fn node(&self) -> NodeId {
        self.node
    }

    async fn sample(&self, timeout: Duration) -> Result<Resources, FleetCatalogError> {
        if let Some(local) = &self.local {
            return local.sample(timeout).await;
        }
        let response = async {
            let mut input = self.requests.lock().await;
            reply((Some(self.index), 0u64)).await?;
            let line = input
                .next_line()
                .await?
                .context("missing platform response")?;
            let evidence: Resources = serde_json::from_str(&line)?;
            ensure!(evidence.0.boot.node == self.node.bytes());
            Ok::<_, anyhow::Error>(evidence)
        };
        tokio::time::timeout(timeout, response)
            .await
            .map_err(|_| FleetCatalogError::Unconfirmed)?
            .map_err(|_| FleetCatalogError::Unconfirmed)
    }
}

impl Owner {
    async fn repair(&self, boot: FleetBootBinding, requests: &Requests) -> Result<u64> {
        let f = &self.f;
        let voter = RaftCellsOperator::new(&self.host);
        let original = voter
            .observe_node(TIMEOUT)
            .await?
            .fleet_boot
            .context("controller")?;
        let trust = self
            .host
            .discovery_monitor()
            .loopback_trust()
            .context("voter trust")?;
        ensure!(
            trust
                .node(id(1)?)
                .context("failed enrollment")?
                .boot_binding()?
                == boot
        );
        let replay = tempfile::tempdir()?;
        let verifier = fixture::verifier::open(f, replay.path(), false, Default::default()).await?;
        let platform = Arc::new(Platform {
            cross_zone: true,
            catalog: f.catalog.clone(),
            directories: self.directories.clone(),
            boot: boot.clone(),
            stopped: Exited(boot.clone()),
            hold: AtomicBool::new(false),
            active: Arc::new(AtomicUsize::new(0)),
            entered: tokio::sync::Notify::new(),
            contexts: Mutex::new(Vec::new()),
        });
        let hosts = [0, 2, 3]
            .into_iter()
            .map(|index| {
                Ok(Source {
                    index,
                    node: id(index)?,
                    local: (index == 0).then(|| self.host.clone()),
                    requests: requests.clone(),
                })
            })
            .collect::<Result<_>>()?;
        let inputs = Arc::new(Inputs {
            hosts,
            directories: self.directories.clone(),
            histories: self.groups.to_vec(),
            failed: boot.clone(),
            calls: AtomicUsize::new(0),
            closed_evidence: Some(Default::default()),
        });
        let worker = start(&f.catalog, &self.host, &inputs, &platform, &verifier).await?;
        let completed = async {
            wait(&worker, |status| {
                status.failure_detection.as_ref().is_some_and(|view| {
                    view.nodes.len() == 3
                        && view.nodes.iter().all(|n| n.active)
                        && view.witness_target.as_ref() == Some(&boot)
                        && view.witness_failures >= 3
                        && view.witness_boot.as_ref().is_some_and(|other| {
                            other.node != original.node && other.node != boot.node
                        })
                })
            })
            .await?;
            ensure!(platform.contexts.lock().unwrap().is_empty());
            wait(&worker, |status| {
                status.failure_recovery.as_ref().is_some_and(|r| {
                    r.phase == FleetFailureRecoveryPhase::Removed
                        && r.removed_revision.is_some()
                        && r.verified_histories == 2
                        && r.total_histories == 2
                })
            })
            .await
        }
        .await;
        worker.shutdown().await;
        completed?;
        {
            let attempts = inputs.closed_evidence.as_ref().unwrap().lock().unwrap();
            ensure!(
                inputs.calls.load(Ordering::Acquire) >= 3
                    && attempts.len() == 2
                    && attempts.values().all(|n| *n >= 2)
            );
            ensure!(platform.active.load(Ordering::Acquire) == 0);
        }
        let context = platform
            .contexts
            .lock()
            .unwrap()
            .last()
            .cloned()
            .context("no confirmed isolation")?;
        let cut = f.catalog.read(TIMEOUT).await?;
        let receipt = f
            .catalog
            .isolated_removal_receipt(&cut, context.operation(), TIMEOUT)
            .await?
            .context("terminal removal")?;
        ensure!(
            receipt.node() == boot.node
                && receipt.candidate_digest() != [0; 32]
                && receipt.isolation_digest() != [0; 32]
        );
        ensure!(
            f.catalog.pending_movements(&cut, TIMEOUT).await?.is_empty()
                && f.catalog
                    .pending_reservations(&cut, TIMEOUT)
                    .await?
                    .is_empty()
        );
        Ok(receipt.applied_revision())
    }
}
