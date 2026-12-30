// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Public node ownership across cells, closed registrations and joined restart.
#![allow(clippy::disallowed_methods)]
#[path = "support/cell_group_disaster_public_node.rs"]
#[allow(dead_code)]
mod public_node;

use anyhow::{ensure, Context as _, Result};
use cellule::raft::hosting::{
    CatalogOptions, CellGroupArchiveLimits, CellGroupBirthSpec, CellGroupCheckpointLimits,
    CellGroupCheckpointPolicy, CellGroupNodeArchiveOptions, CellGroupNodeLimits, CellRange,
    DirectoryLimits, InitialMember, LogOpenMode, NodeRaft, NodeRaftConfig, NodeRaftListeners,
    RaftCellsConfig, RaftCellsOperator, RaftCellsServices, RaftExtentLimits, RaftExtentOptions,
    RaftGroupAssignment, RaftGroupPlacement, RaftHostOptions, RaftNamespaceConfig,
    RaftNamespaceInitialization, RaftNamespaceProvisioning, RaftPeerNode, RaftRuntimeOptions,
    RaftTls, ReplicaLogOptions, RouteEpoch, RuntimeError, TransportOptions, VersionKeys,
    VersionSigningKey,
};
use cellule::raft::verification::cell_groups::{dispatch_fault, DispatchFault};
use cellule::sdk::{consensus::*, *};
use futures_util::TryStreamExt as _;
use object_store::ObjectStore as _;
use std::{
    collections::BTreeMap,
    io::Write as _,
    path::Path,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

const TIMEOUT: Duration = Duration::from_secs(5);

struct Group {
    namespace: NamespaceConfig,
    birth: CellGroupBirthSpec,
    cell: CellHistory,
    operation: ProposalId,
}

impl Group {
    fn new(schema: [u8; 32], index: u8) -> Result<Self> {
        let cluster = ClusterId::new([1; 16])?;
        let namespace_id = NamespaceId::new([2 + index; 16])?;
        let mut namespace =
            NamespaceConfig::new(cluster, namespace_id, NamespaceMode::Raft, schema);
        namespace.voters = VoterPolicy::SingleVoterDevelopment;
        namespace.image_storage = RaftImageStorage::Extents;
        Ok(Self {
            namespace,
            birth: CellGroupBirthSpec {
                history: GroupHistory {
                    cluster,
                    namespace: namespace_id,
                    group: GroupId::new([index; 16])?,
                    incarnation: IncarnationId::new([3; 16])?,
                },
                range: CellRange::all(),
                epoch: RouteEpoch::new(1)?,
                creation: ProposalId::new([12 + index; 16])?,
                voters: vec![InitialMember {
                    member: MemberId::new(1)?,
                    node: NodeId::new([1; 16])?,
                }],
                learners: vec![],
            },
            cell: CellHistory {
                cluster,
                namespace: namespace_id,
                cell: CellId::new(format!("Counter:{index}"))?,
                incarnation: IncarnationId::new([4; 16])?,
            },
            operation: ProposalId::new([22 + index; 16])?,
        })
    }

    fn config(&self, initialize: bool) -> RaftNamespaceConfig {
        RaftNamespaceConfig {
            namespace: self.namespace.clone(),
            class: "Counter".into(),
            initialize: initialize.then(|| RaftNamespaceInitialization {
                operation: self.operation,
                groups: vec![self.birth.clone()],
            }),
        }
    }

    async fn provision(
        &self,
        root: &Path,
        store: Arc<dyn object_store::ObjectStore>,
        domain: &ExecutionDomain,
    ) -> Result<()> {
        let provision = RaftNamespaceProvisioning::open(
            domain,
            store,
            CatalogOptions::default(),
            self.config(true),
            DirectoryLimits::default(),
            CellGroupArchiveLimits::default(),
        )
        .await?;
        let archive = provision
            .prepare_archive(domain, self.birth.history)
            .await?;
        let mut journal = std::fs::File::create_new(root.join(self.cell.cell.as_str()))?;
        journal.write_all(archive.encoded_intent())?;
        journal.sync_all()?;
        std::fs::File::open(root)?.sync_all()?;
        archive.commit(domain).await?;
        Ok(())
    }

    async fn ready(&self, service: &RaftCells) -> Result<RaftCellHandle> {
        self.ready_within(TIMEOUT, service).await
    }

    async fn ready_within(&self, timeout: Duration, service: &RaftCells) -> Result<RaftCellHandle> {
        let group = RaftCellsOperator::new(service).group(self.birth.history)?;
        tokio::time::timeout(timeout, async {
            loop {
                if group
                    .status()
                    .await
                    .is_ok_and(|status| status.ready && status.leader == Some(1))
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;
        Ok(service.cell(self.cell.clone())?)
    }
}

/// The limits one test starts its node with.
struct Limits {
    host: RaftHostOptions,
    consensus: RaftRuntimeOptions,
    shared: CellGroupNodeLimits,
}

impl Limits {
    fn new(host: RaftHostOptions) -> Self {
        let mut shared = public_node::limits();
        shared.namespaces.max_namespaces = 2;
        Self {
            host,
            consensus: RaftRuntimeOptions {
                max_groups: 2,
                tick_interval_ms: Some(20),
                ..Default::default()
            },
            shared,
        }
    }

    fn archived(host: RaftHostOptions) -> Self {
        let mut limits = Self::new(host);
        if limits.host.extents.is_some() {
            limits.shared.controller.checkpoints = Some(CellGroupCheckpointPolicy {
                interval_entries: 1,
                max_parallel: 1,
            });
            limits.shared.checkpoints = Some(CellGroupCheckpointLimits {
                max_sources: 2,
                max_retained_bytes: 32 * 1024 * 1024,
                max_cells: 32,
                max_transfer_bytes: 32 * 1024 * 1024,
                max_chunk_bytes: 4096,
            });
            limits.shared.archive = Some(CellGroupNodeArchiveOptions {
                io: Default::default(),
                uploads: Default::default(),
                tails: Default::default(),
            });
        }
        limits
    }

    /// Leave only the group owner's own bounds to seal a root. Nothing archives
    /// or checkpoints, and idle ticks wait out the longest interval.
    fn unsealed(manifest_pages: usize) -> Self {
        let mut limits = Self::new(RaftHostOptions {
            max_groups: 2,
            poll_ms: 10,
            extents: Some(RaftExtentOptions::default()),
            ..Default::default()
        });
        limits.consensus.root_seal_interval_ms = Some(60_000);
        limits.shared.manifest_pages = manifest_pages;
        limits
    }
}

async fn start(
    node: &Node,
    application: Arc<dyn Application>,
    store: Arc<dyn object_store::ObjectStore>,
    groups: &[Group],
    attached: usize,
    generation: u8,
    limits: Limits,
) -> Result<RaftCells> {
    let Limits {
        mut host,
        consensus,
        shared,
    } = limits;
    let listeners = NodeRaftListeners {
        control: tokio::net::TcpListener::bind("127.0.0.1:0").await?,
        data: tokio::net::TcpListener::bind("127.0.0.1:0").await?,
        query: tokio::net::TcpListener::bind("127.0.0.1:0").await?,
    };
    let peer = RaftPeerNode {
        node: NodeId::new([1; 16])?,
        disk: DiskLineage::new([5; 16])?,
        process: ProcessGeneration::new([generation; 16])?,
        label: "extent-native".into(),
        server_name: "localhost".into(),
        control_address: listeners.control.local_addr()?,
        data_address: listeners.data.local_addr()?,
        query_address: listeners.query.local_addr()?,
    };
    let mut log = ReplicaLogOptions::new(
        node.info().data_dir.join("raft"),
        peer.node,
        peer.disk,
        peer.process,
        if generation == 1 {
            LogOpenMode::Create
        } else {
            LogOpenMode::Resume
        },
    );
    log.max_groups = 2;
    host.max_input_bytes = shared.dispatch.max_input_bytes;
    NodeRaft::new(node)
        .start_raft_cells(
            RaftCellsConfig {
                infrastructure: NodeRaftConfig {
                    log,
                    consensus,
                    transport: TransportOptions::default(),
                },
                catalog: CatalogOptions::default(),
                namespaces: groups
                    .iter()
                    .map(|group| group.config(host.extents.is_none()))
                    .collect(),
                groups: groups
                    .iter()
                    .take(attached)
                    .map(|group| RaftGroupAssignment {
                        history: group.birth.history,
                        placement: RaftGroupPlacement::Replica,
                    })
                    .collect(),
                peers: vec![peer],
                query_origins: vec![],
                command_origins: vec![],
                host,
                shared,
            },
            RaftCellsServices {
                listeners,
                tls: RaftTls::new(
                    vec![include_bytes!("../transport/tcp/fixtures/ca.der")
                        .to_vec()
                        .into()],
                    vec![include_bytes!("../transport/tcp/fixtures/server.der")
                        .to_vec()
                        .into()],
                    rustls::pki_types::PrivatePkcs8KeyDer::from(
                        include_bytes!("../transport/tcp/fixtures/key.der").to_vec(),
                    )
                    .into(),
                )?,
                store,
                application,
                versions: VersionKeys::new(
                    VersionSigningKey::new([9; 32], u64::MAX)?,
                    vec![],
                    Duration::from_secs(60),
                )?,
                recovery: None,
            },
        )
        .await
}

fn counter(callbacks: Arc<Callbacks>) -> Result<RaftClass> {
    Ok(RaftClass::new("Counter", 1, [21; 32])?
        .initializer([24; 32], |_, sql| {
            sql.execute_batch(
                "CREATE TABLE counter(value INTEGER NOT NULL); INSERT INTO counter VALUES(0)",
            )?;
            Ok(())
        })?
        .command("Increment", [22; 32], move |context, input| {
            callbacks.record(context.identity());
            let amount = i64::from_be_bytes(input.try_into()?);
            context
                .sql()
                .execute("UPDATE counter SET value=value+?1", [amount])?;
            let value: i64 = context
                .sql()
                .query_row("SELECT value FROM counter", [], |row| row.get(0))?;
            Ok(value.to_be_bytes().to_vec())
        })?
        .query("Get", [23; 32], |context, _| {
            let value: i64 =
                context.query_row("SELECT value FROM counter", [], |row| row.get(0))?;
            Ok(value.to_be_bytes().to_vec())
        })?)
}

fn application(class: RaftClass) -> Result<Arc<dyn Application>> {
    Ok(Arc::new(
        Registry::new(|_, _| Box::pin(async { Ok(Output::Done) })).raft_class(class)?,
    ))
}

fn host(max_roots: usize) -> RaftHostOptions {
    RaftHostOptions {
        max_groups: 2,
        poll_ms: 10,
        extents: Some(RaftExtentOptions {
            inventory: RaftExtentLimits {
                max_roots,
                max_root_extents: 256,
                ..Default::default()
            },
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[derive(Default)]
struct Callbacks {
    by_cell: Mutex<BTreeMap<String, usize>>,
    refused: AtomicUsize,
}

impl Callbacks {
    fn record(&self, scope: &cellule_logic::cell_group::CellHistory) {
        *self
            .by_cell
            .lock()
            .unwrap()
            .entry(scope.cell.as_str().to_owned())
            .or_default() += 1;
    }

    fn count(&self, scope: &CellHistory) -> usize {
        self.by_cell
            .lock()
            .unwrap()
            .get(scope.cell.as_str())
            .copied()
            .unwrap_or(0)
    }

    fn total(&self) -> usize {
        self.by_cell.lock().unwrap().values().sum()
    }
}

async fn write(
    cell: &RaftCellHandle,
    contract: &OperationContract,
    sequence: u64,
    amount: i64,
    callbacks: &Callbacks,
) -> Result<CommandReceipt> {
    write_with(Durability::S3, cell, contract, sequence, amount, callbacks).await
}

async fn write_with(
    durability: Durability,
    cell: &RaftCellHandle,
    contract: &OperationContract,
    sequence: u64,
    amount: i64,
    callbacks: &Callbacks,
) -> Result<CommandReceipt> {
    let retry_until_ms = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis(),
    )? + 60_000;
    let mut options = CommandOptions::new(
        CommandId::new(ClientId::new([7; 16])?, sequence)?,
        retry_until_ms,
    );
    options.durability = durability;
    let deadline = tokio::time::Instant::now() + options.timeout;
    loop {
        options.timeout = deadline.saturating_duration_since(tokio::time::Instant::now());
        ensure!(
            !options.timeout.is_zero(),
            "extent command admission deadline"
        );
        let before = callbacks.count(cell.history());
        let result = cell
            .command(contract, amount.to_be_bytes().to_vec(), options.clone())
            .await;
        let executed = callbacks.count(cell.history()) - before;
        ensure!(
            executed <= 1,
            "one command attempt executed its callback more than once"
        );
        match result {
            Err(error)
                if matches!(error.cause.refusal(), Some(CommandFailure::Overloaded))
                    || matches!(
                        dispatch_fault(&error.cause),
                        Some(DispatchFault::Runtime(RuntimeError::Overloaded))
                    ) =>
            {
                // Capture may exhaust physical roots after the private SQL
                // callback. This definite pre-proposal refusal discards that
                // execution; retrying the same identity may run it again.
                callbacks.refused.fetch_add(executed, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            result => {
                return result
                    .map_err(anyhow::Error::from)
                    .with_context(|| format!("extent write sequence={sequence}, amount={amount}"))
            }
        }
    }
}

async fn close(node: Node, service: RaftCells) -> Result<()> {
    let closed = RaftCellsOperator::new(&service).close().await;
    let shutdown = node.shutdown(ShutdownMode::Preserve).await;
    ensure!(
        RaftCellsOperator::new(&service)
            .resource_usage()
            .serving_images
            .extents
            .is_none(),
        "retained SDK handle owns extent storage after close"
    );
    ensure!(closed?.mutation_outcomes == MutationOutcomes::NoUnresolvedLocalProducers);
    shutdown?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn extent_activation_requires_physical_admission_before_catalog_mutation() -> Result<()> {
    let root = tempfile::tempdir()?;
    let class = counter(Arc::new(Callbacks::default()))?;
    let group = Group::new(class.schema_digest(), 1)?;
    let app = application(class)?;
    let node = public_node::node_named(root.path(), app.clone(), "extent-native").await?;
    let store = Arc::new(object_store::memory::InMemory::new());
    let result = start(
        &node,
        app,
        store.clone(),
        &[group],
        1,
        1,
        Limits::archived(RaftHostOptions {
            max_groups: 2,
            ..Default::default()
        }),
    )
    .await;
    node.shutdown(ShutdownMode::Preserve).await?;
    ensure!(
        result.is_err(),
        "extent namespace activated without physical admission"
    );
    ensure!(
        store.list(None).try_collect::<Vec<_>>().await?.is_empty(),
        "failed preflight wrote catalog state"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn node_extent_gc_preserves_closed_groups_and_releases_the_shared_inventory_on_shutdown(
) -> Result<()> {
    exercise(12, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn extent_gc_retries_preserve_exact_committed_callbacks_under_root_pressure() -> Result<()> {
    exercise(8, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn warm_writers_reuse_exact_commits_and_close_before_recovery() -> Result<()> {
    exercise(32, true).await
}

async fn exercise(max_roots: usize, reuse: bool) -> Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("cellule=debug")
        .with_test_writer()
        .try_init();
    let root = tempfile::tempdir()?;
    let calls = Arc::new(Callbacks::default());
    let class = counter(calls.clone())?;
    let groups = [
        Group::new(class.schema_digest(), 1)?,
        Group::new(class.schema_digest(), 2)?,
    ];
    let increment = class.contract("Increment").context("Increment contract")?;
    let get = class.contract("Get").context("Get contract")?;
    let app = application(class)?;
    let store = Arc::new(object_store::memory::InMemory::new());
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    for group in &groups {
        group.provision(root.path(), store.clone(), &domain).await?;
    }
    domain.shutdown().await;
    let mut options = host(max_roots);
    options
        .extents
        .as_mut()
        .context("extent options")?
        .reuse_cell_writers = reuse;
    let node = public_node::node_named(root.path(), app.clone(), "extent-native").await?;
    let service = start(
        &node,
        app.clone(),
        store.clone(),
        &groups,
        2,
        1,
        Limits::archived(options),
    )
    .await?;
    let result = async {
        let a = groups[0].ready(&service).await?;
        let b = groups[1].ready(&service).await?;
        for (cell, id) in [(&a, 1), (&b, 2)] {
            cell.enroll(
                CellEnrollmentRequest {
                    creation: ProposalId::new([32 + id; 16])?,
                    durability: Durability::S3,
                },
                TIMEOUT,
            )
            .await?;
        }
        let mut retained = None;
        for sequence in 1..=16 {
            let (left, right) = futures_util::future::join(
                write(&a, &increment, sequence, 1, &calls),
                write(&b, &increment, sequence, 3, &calls),
            )
            .await;
            ensure!(left?.result == i64::try_from(sequence)?.to_be_bytes());
            let right = right?;
            ensure!(right.result == (3 * i64::try_from(sequence)?).to_be_bytes());
            retained = Some(right);
        }
        let metrics = RaftCellsOperator::new(&service).performance();
        let released = metrics
            .operations
            .iter()
            .find(|op| op.name == "sql_captured_cleanup")
            .context("captured workspace cleanup observation")?;
        ensure!(
            released.failed == 0 && (released.succeeded > 0) != reuse,
            "unexpected captured workspace cleanup: {released:?}"
        );
        let hits = metrics
            .operations
            .iter()
            .find(|op| op.name == "sql_workspace_reuse")
            .context("workspace reuse observation")?;
        ensure!(
            hits.failed == 0 && (hits.succeeded > 0) == reuse,
            "unexpected reuse count: {hits:?}"
        );
        let usage = RaftCellsOperator::new(&service)
            .resource_usage()
            .serving_images
            .extents
            .context("missing shared node inventory")?;
        ensure!(!usage.quarantined && usage.roots <= max_roots && usage.workspaces <= 2);
        let text = RaftCellsOperator::new(&service)
            .resource_usage()
            .prometheus();
        for inventory in ["serving", "archive_verifier"] {
            for metric in [
                "bytes",
                "capacity_bytes",
                "objects",
                "roots",
                "workspace_bytes",
                "quarantined",
            ] {
                ensure!(
                    text.lines().any(|line| line.starts_with(&format!(
                        "cellule_cell_groups_extent_{metric}{{kind=\"{inventory}\"}} "
                    ))),
                    "missing {inventory} extent {metric} metric"
                );
            }
            ensure!(text.contains(&format!(
                "cellule_cell_groups_extents_sample_available{{kind=\"{inventory}\"}} 1\n"
            )));
        }
        for group in &groups {
            let observed = RaftCellsOperator::new(&service)
                .group(group.birth.history)?
                .observe(TIMEOUT)
                .await?;
            ensure!(observed.archive_required && observed.checkpoint.index.get() > 0);
        }
        retained.context("missing retained receipt")
    }
    .await;
    let closed = close(node, service).await;
    let retained = result?;
    closed?;

    // Reattach only A. The node inventory also owns B's retained current
    // and checkpoint roots while the B SQL owner is absent.
    let node = public_node::node_named(root.path(), app.clone(), "extent-native").await?;
    let service = start(
        &node,
        app.clone(),
        store.clone(),
        &groups,
        1,
        2,
        Limits::archived(host(max_roots)),
    )
    .await?;
    let result = async {
        let a = groups[0].ready(&service).await?;
        let b = RaftCellsOperator::new(&service).group(groups[1].birth.history)?;
        ensure!(
            b.status().await.is_err(),
            "retained group gained a runtime owner"
        );
        ensure!(
            RaftCellsOperator::new(&service)
                .resource_usage()
                .retained_manifest_cells
                == Some(2)
        );
        for sequence in 17..=32 {
            ensure!(
                write(&a, &increment, sequence, 1, &calls).await?.result
                    == i64::try_from(sequence)?.to_be_bytes()
            );
        }
        let collected = RaftCellsOperator::new(&service)
            .resource_usage()
            .collection
            .context("node collector")?;
        ensure!(
            collected.files_reclaimed > 0 && collected.failures == 0,
            "collector did not reclaim files while B was unattached: {collected:?}"
        );
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let closed = close(node, service).await;
    result?;
    closed?;

    let node = public_node::node_named(root.path(), app.clone(), "extent-native").await?;
    let service = start(
        &node,
        app,
        store,
        &groups,
        2,
        3,
        Limits::archived(host(max_roots)),
    )
    .await?;
    let result = async {
        let b = groups[1].ready(&service).await?;
        let historical = b
            .query(
                ProposalId::new([40; 16])?,
                &get,
                vec![],
                QueryOptions {
                    consistency: QueryConsistency::AtLeast(retained.version_token.clone()),
                    ..Default::default()
                },
            )
            .await?;
        ensure!(historical.result == 48_i64.to_be_bytes());
        let before = calls.total();
        let duplicate = write(&b, &increment, 16, 3, &calls).await?;
        ensure!(duplicate.id == retained.id && duplicate.result == retained.result);
        ensure!(
            calls.total() == before,
            "restored receipt reran the callback"
        );
        ensure!(write(&b, &increment, 17, 3, &calls).await?.result == 51_i64.to_be_bytes());
        let refused = calls.refused.load(Ordering::SeqCst);
        ensure!(
            calls.total().checked_sub(refused) == Some(49),
            "expected 49 committed callbacks; total={}, pre-proposal refusals={refused}",
            calls.total()
        );
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let closed = close(node, service).await;
    result?;
    closed
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn listing_an_idle_group_drives_its_deferred_root_without_ticks() -> Result<()> {
    let root = tempfile::tempdir()?;
    let calls = Arc::new(Callbacks::default());
    let class = counter(calls.clone())?;
    let groups = [Group::new(class.schema_digest(), 1)?];
    let increment = class.contract("Increment").context("Increment contract")?;
    let app = application(class)?;
    let store = Arc::new(object_store::memory::InMemory::new());
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    groups[0]
        .provision(root.path(), store.clone(), &domain)
        .await?;
    domain.shutdown().await;
    let node = public_node::node_named(root.path(), app.clone(), "extent-native").await?;
    let mut limits = Limits::unsealed(1024);
    limits.consensus.tick_interval_ms = None;
    let service = start(&node, app, store, &groups, 1, 1, limits).await?;
    let result = async {
        let group = RaftCellsOperator::new(&service).group(groups[0].birth.history)?;
        let cell = service.cell(groups[0].cell.clone())?;
        cell.enroll(
            CellEnrollmentRequest {
                creation: ProposalId::new([40; 16])?,
                durability: Durability::Quorum,
            },
            TIMEOUT,
        )
        .await?;
        write_with(Durability::Quorum, &cell, &increment, 1, 1, &calls).await?;
        let status = group.status().await?;
        ensure!(status.durable != Some(status.applied));
        ensure!(matches!(
            group.list_cells(0, 1, TIMEOUT).await,
            Err(RuntimeError::NotReady)
        ));
        tokio::time::timeout(TIMEOUT, async {
            while group.status().await?.durable != Some(status.applied) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await
        .context("listing did not schedule the root flush")??;
        let page = group.list_cells(0, 1, TIMEOUT).await?;
        ensure!(page.applied == status.applied && page.entries.len() == 1);
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let closed = close(node, service).await;
    result?;
    closed
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn unsealed_roots_use_no_page_quota() -> Result<()> {
    // Each write copies two or three pages here. If a replica stored them for
    // every entry, the group would exhaust this quota, and fail for good,
    // before its 100th write. The same holds for the replay after a crash.
    let longest = defer_roots(256, 128, 120).await?;
    ensure!(longest == 128, "{longest} entries stayed unsealed");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_long_unsealed_run_replays_after_a_crash() -> Result<()> {
    let longest = defer_roots(32_768, 264, 256).await?;
    ensure!(longest == 264, "{longest} entries stayed unsealed");
    Ok(())
}

/// Write while only the owner's own bounds can seal a root. Then recover what a
/// process killed with `crash_at` unsealed entries leaves on disk, within the
/// same page quota. Returns the longest unsealed run.
async fn defer_roots(manifest_pages: usize, writes: u64, crash_at: u64) -> Result<u64> {
    const CELLS: usize = 8;
    let _ = tracing_subscriber::fmt()
        .with_env_filter("cellule=info")
        .with_test_writer()
        .try_init();
    let root = tempfile::tempdir()?;
    let crash = tempfile::tempdir()?;
    let calls = Arc::new(Callbacks::default());
    let class = counter(calls.clone())?;
    let groups = [Group::new(class.schema_digest(), 1)?];
    let increment = class.contract("Increment").context("Increment contract")?;
    let get = class.contract("Get").context("Get contract")?;
    let app = application(class)?;
    let store = Arc::new(object_store::memory::InMemory::new());
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    groups[0]
        .provision(root.path(), store.clone(), &domain)
        .await?;
    domain.shutdown().await;
    let cell = |service: &RaftCells, n: usize| -> Result<RaftCellHandle> {
        Ok(service.cell(CellHistory {
            cell: CellId::new(format!("Counter:deferred-{n}"))?,
            ..groups[0].cell.clone()
        })?)
    };

    let node = public_node::node_named(root.path(), app.clone(), "extent-native").await?;
    let service = start(
        &node,
        app.clone(),
        store.clone(),
        &groups,
        1,
        1,
        Limits::unsealed(manifest_pages),
    )
    .await?;
    let result = async {
        groups[0].ready(&service).await?;
        for n in 0..CELLS {
            cell(&service, n)?
                .enroll(
                    CellEnrollmentRequest {
                        creation: ProposalId::new([40 + u8::try_from(n)?; 16])?,
                        durability: Durability::Quorum,
                    },
                    TIMEOUT,
                )
                .await?;
        }
        let group = RaftCellsOperator::new(&service).group(groups[0].birth.history)?;
        let mut values = [0_u64; CELLS];
        let mut crashed = None;
        let mut longest = 0;
        for write in 0..usize::try_from(writes)? {
            let n = write % CELLS;
            values[n] += 1;
            let receipt = write_with(
                Durability::Quorum,
                &cell(&service, n)?,
                &increment,
                values[n],
                1,
                &calls,
            )
            .await
            .with_context(|| format!("write {write} after {longest} unsealed entries"))?;
            ensure!(receipt.result == values[n].to_be_bytes());
            let status = group.status().await?;
            let durable = status.durable.context("durable root")?;
            let unsealed = status.applied.index.get() - durable.index.get();
            longest = longest.max(unsealed);
            if crashed.is_none() && unsealed >= crash_at {
                // Off the runtime, whose workers also renew the node's lease.
                let (from, to) = (root.path().to_owned(), crash.path().to_owned());
                tokio::task::spawn_blocking(move || copy_files(&from, &to)).await??;
                crashed = Some(values);
            }
        }
        Ok::<_, anyhow::Error>((longest, crashed.context("no run reached the crash point")?))
    }
    .await;
    let closed = close(node, service).await;
    let (longest, values) = result?;
    closed?;

    let node = public_node::node_named(crash.path(), app.clone(), "extent-native").await?;
    let service = start(
        &node,
        app,
        store,
        &groups,
        1,
        2,
        Limits::unsealed(manifest_pages),
    )
    .await?;
    let result = async {
        // A debug build needs seconds to replay the longest unsealed run.
        groups[0]
            .ready_within(Duration::from_secs(60), &service)
            .await?;
        for (n, value) in values.into_iter().enumerate() {
            let cell = cell(&service, n)?;
            let replayed = cell
                .query(
                    ProposalId::new([60 + u8::try_from(n)?; 16])?,
                    &get,
                    vec![],
                    QueryOptions::default(),
                )
                .await?;
            ensure!(replayed.result == value.to_be_bytes());
            // The last acknowledged command for each cell was in the
            // unsealed suffix. A retry must resolve from its replayed receipt.
            let before = calls.count(cell.history());
            let duplicate =
                write_with(Durability::Quorum, &cell, &increment, value, 1, &calls).await?;
            ensure!(duplicate.result == replayed.result);
            ensure!(
                calls.count(cell.history()) == before,
                "replay reran a command"
            );
            let next =
                write_with(Durability::Quorum, &cell, &increment, value + 1, 1, &calls).await?;
            ensure!(next.result == (value + 1).to_be_bytes());
        }
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let closed = close(node, service).await;
    result?;
    closed?;
    Ok(longest)
}

/// Copy a running node's files. A killed process leaves every completed write,
/// synced or not; scratch files can disappear while this walks them.
fn copy_files(from: &Path, to: &Path) -> Result<()> {
    for entry in std::fs::read_dir(from)? {
        let entry = entry?;
        let target = to.join(entry.file_name());
        let copied = if entry.file_type()?.is_dir() {
            std::fs::create_dir(&target)?;
            copy_files(&entry.path(), &target)
        } else {
            std::fs::copy(entry.path(), &target)
                .map(drop)
                .map_err(Into::into)
        };
        match copied {
            Err(error)
                if error
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound) => {}
            result => result?,
        }
    }
    Ok(())
}
