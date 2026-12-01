// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A three-voter shared group for language cells, built on the public node
//! and Raft startup APIs as `examples/raft-counter` is. One process hosts the
//! three nodes: leader moves are real, process loss and RustFS are not.
#![allow(clippy::disallowed_methods)]

use anyhow::{ensure, Context as _, Result};
use cellar::sdk::{consensus::*, *};
use std::{sync::Arc, time::Duration};
use tokio::net::TcpListener;

/// The shared class every scenario serves; `native.rs` binds it as `COUNTERS`.
pub const CLASS: &str = "Counter";
pub const TIMEOUT: Duration = Duration::from_secs(20);

pub struct Cluster {
    pub nodes: Vec<Node>,
    pub urls: Vec<String>,
    pub cells: Vec<RaftCells>,
    _root: tempfile::TempDir,
}

fn ids() -> Result<(ClusterId, NamespaceId)> {
    Ok((ClusterId::new([1; 16])?, NamespaceId::new([2; 16])?))
}

fn history() -> Result<GroupHistory> {
    let (cluster, namespace) = ids()?;
    Ok(GroupHistory {
        cluster,
        namespace,
        group: GroupId::new([5; 16])?,
        incarnation: IncarnationId::new([4; 16])?,
    })
}

fn label(index: usize) -> String {
    format!("shared-{index}")
}

fn catalog() -> CatalogOptions {
    CatalogOptions {
        prefix: "shared-cells".into(),
        ..Default::default()
    }
}

fn namespace(
    schema: [u8; 32],
    image: RaftImageStorage,
    minimum: Durability,
    peers: &[RaftPeerNode],
    initialize: bool,
) -> Result<RaftNamespaceConfig> {
    let (cluster, namespace) = ids()?;
    let mut config = NamespaceConfig::new(cluster, namespace, NamespaceMode::Raft, schema);
    config.voters = VoterPolicy::ThreeVoters;
    config.minimum_durability = minimum;
    config.image_storage = image;
    let initialize = if initialize {
        Some(RaftNamespaceInitialization {
            operation: ProposalId::new([11; 16])?,
            groups: vec![CellGroupBirthSpec {
                history: history()?,
                range: CellRange::all(),
                epoch: RouteEpoch::new(1)?,
                creation: ProposalId::new([12; 16])?,
                voters: peers
                    .iter()
                    .enumerate()
                    .map(|(i, peer)| {
                        Ok(InitialMember {
                            node: peer.node,
                            member: MemberId::new(i as u64 + 1)?,
                        })
                    })
                    .collect::<Result<_>>()?,
                learners: vec![],
            }],
        })
    } else {
        None
    };
    Ok(RaftNamespaceConfig {
        namespace: config,
        class: CLASS.into(),
        initialize,
    })
}

fn tls() -> Result<RaftTls> {
    Ok(RaftTls::new(
        vec![
            include_bytes!("../../../cellar/transport/tcp/fixtures/ca.der")
                .to_vec()
                .into(),
        ],
        vec![
            include_bytes!("../../../cellar/transport/tcp/fixtures/server.der")
                .to_vec()
                .into(),
        ],
        rustls::pki_types::PrivatePkcs8KeyDer::from(
            include_bytes!("../../../cellar/transport/tcp/fixtures/key.der").to_vec(),
        )
        .into(),
    )?)
}

fn limits() -> CellGroupNodeLimits {
    CellGroupNodeLimits {
        payloads: None,
        namespaces: CellGroupHostLimits {
            max_namespaces: 1,
            namespace_bytes: 32 * 1024 * 1024,
        },
        controller: CellGroupControllerLimits {
            max_groups: 1,
            max_parallel_apply: 1,
            retry_interval_ms: 5,
            max_commands: 8,
            max_command_bytes: 1024 * 1024,
            max_callbacks: 2,
            checkpoints: None,
        },
        sql: CellSqlLimits {
            workers: 2,
            queue_per_worker: 4,
            max_pending_cells: 8,
            group_pending_cells: 8,
            node_bytes: 512 * 1024 * 1024,
            group_bytes: 256 * 1024 * 1024,
        },
        provisioning: CellGroupProvisionLimits {
            max_preparations: 1,
            max_preparation_bytes: 512 * 1024 * 1024,
            max_parallel_preparations: 1,
            max_waiters: 2,
            peer_revision: 1,
        },
        directory: DirectoryLimits {
            max_groups: 1,
            ..Default::default()
        },
        dispatch: CellDispatchLimits {
            max_cached_routes: 32,
            route_cache_bytes: 256 * 1024,
            max_invocations: 8,
            retained_bytes: 4 * 1024 * 1024,
            max_input_bytes: 64 * 1024,
        },
        manifest: ManifestLimits {
            max_cells: 64,
            max_depth: 16,
        },
        entries: Default::default(),
        manifest_pages: 1024,
        manifest_bytes: 16 * 1024 * 1024,
        retained_roots: 16,
        max_effect_rows: 100,
        checkpoints: Some(CellGroupCheckpointLimits {
            max_sources: 1,
            max_retained_bytes: 32 * 1024 * 1024,
            max_cells: 64,
            max_transfer_bytes: 256 * 1024 * 1024,
            max_chunk_bytes: 64 * 1024,
        }),
        archive: Some(CellGroupNodeArchiveOptions {
            io: CellGroupArchiveLimits::default(),
            uploads: CellGroupArchiveUploadLimits::default(),
            tails: CellGroupArchiveTailLimits::default(),
        }),
    }
}

async fn provision(
    store: Arc<dyn object_store::ObjectStore>,
    config: RaftNamespaceConfig,
) -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = async {
        let setup = RaftNamespaceProvisioning::open(
            &domain,
            store,
            catalog(),
            config,
            limits().directory,
            CellGroupArchiveLimits::default(),
        )
        .await?;
        setup
            .prepare_archive(&domain, history()?)
            .await?
            .commit(&domain)
            .await?;
        Ok::<_, anyhow::Error>(())
    }
    .await;
    domain.shutdown().await;
    result
}

/// Start three nodes serving `application`, provision the namespace with the
/// class's admitted schema digest and start one shared group across them.
pub async fn start(
    application: Arc<dyn Application>,
    image: RaftImageStorage,
    minimum: Durability,
) -> Result<Cluster> {
    let root = tempfile::tempdir()?;
    let mut nodes = Vec::new();
    let mut urls = Vec::new();
    for index in 0..3 {
        let (node, url) = super::native::start_named(
            &root.path().join(label(index)),
            application.clone(),
            &label(index),
            |config, _, graph| {
                // Shared commands answer after their durability proof.
                config.runtime.handler_budget = TIMEOUT;
                // Voters share one admitted configuration, so one schema digest.
                graph.primary.options.vars.clear();
            },
        )
        .await?;
        nodes.push(node);
        urls.push(url);
    }
    // Starting a node validated its deployment: the class carries the admitted
    // configuration digest from here on.
    let schema = application.resolve_raft_class(CLASS)?.schema_digest();
    let mut peers = Vec::new();
    let mut listeners = Vec::new();
    for index in 0..3u8 {
        let control = TcpListener::bind("127.0.0.1:0").await?;
        let data = TcpListener::bind("127.0.0.1:0").await?;
        let query = TcpListener::bind("127.0.0.1:0").await?;
        peers.push(RaftPeerNode {
            node: NodeId::new([index + 1; 16])?,
            disk: DiskLineage::new([index + 10; 16])?,
            process: ProcessGeneration::new([index + 20; 16])?,
            label: label(usize::from(index)),
            server_name: "localhost".into(),
            control_address: control.local_addr()?,
            data_address: data.local_addr()?,
            query_address: query.local_addr()?,
        });
        listeners.push(NodeRaftListeners {
            control,
            data,
            query,
        });
    }
    let store = cellar::bucket::Bucket::open_dev(&root.path().join("catalog.sqlite"))?.raft_store();
    provision(
        store.clone(),
        namespace(schema, image, minimum, &peers, true)?,
    )
    .await?;
    let (cluster, namespace_id) = ids()?;
    let mut cells = Vec::new();
    for (index, listeners) in listeners.into_iter().enumerate() {
        let peer = &peers[index];
        let mut log = ReplicaLogOptions::new(
            nodes[index].info().data_dir.join("raft"),
            peer.node,
            peer.disk,
            peer.process,
            LogOpenMode::Create,
        );
        log.max_groups = 1;
        let mut host = RaftHostOptions {
            max_groups: 1,
            max_input_bytes: 64 * 1024,
            ..Default::default()
        };
        if image == RaftImageStorage::Extents {
            host.extents = Some(Default::default());
        }
        let config = RaftCellsConfig {
            infrastructure: NodeRaftConfig {
                log,
                consensus: RaftRuntimeOptions {
                    tick_interval_ms: Some(50),
                    max_groups: 1,
                    ..Default::default()
                },
                transport: TransportOptions::default(),
            },
            catalog: catalog(),
            namespaces: vec![namespace(schema, image, minimum, &peers, false)?],
            groups: vec![RaftGroupAssignment {
                history: history()?,
                placement: RaftGroupPlacement::Replica,
            }],
            // Native ingress on any node submits commands to the leader.
            command_origins: peers
                .iter()
                .filter(|other| other.node != peer.node)
                .map(|other| NamespaceCommandOrigin {
                    cluster,
                    namespace: namespace_id,
                    revision: 1,
                    peer: other.clone(),
                })
                .collect(),
            peers: peers.clone(),
            query_origins: vec![],
            host,
            shared: limits(),
        };
        let services = RaftCellsServices {
            recovery: None,
            listeners,
            tls: tls()?,
            store: store.clone(),
            application: application.clone(),
            versions: VersionKeys::new(
                VersionSigningKey::new([29; 32], u64::MAX)?,
                vec![],
                Duration::from_secs(86_400),
            )?,
        };
        cells.push(
            nodes[index]
                .start_raft_cells(config, services)
                .await
                .with_context(|| format!("start shared group on {}", label(index)))?,
        );
    }
    Ok(Cluster {
        nodes,
        urls,
        cells,
        _root: root,
    })
}

impl Cluster {
    /// The member that leads the group once it is ready.
    pub async fn leader(&self) -> Result<u64> {
        let deadline = tokio::time::Instant::now() + TIMEOUT;
        loop {
            for (index, cells) in self.cells.iter().enumerate() {
                let status = cells.group(history()?)?.status().await?;
                if status.ready && status.leader == Some(index as u64 + 1) {
                    return Ok(index as u64 + 1);
                }
            }
            ensure!(
                tokio::time::Instant::now() < deadline,
                "the shared group elected no ready leader"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Hand leadership to the next member and wait until it leads.
    pub async fn move_leader(&self) -> Result<u64> {
        let from = self.leader().await?;
        let to = from % 3 + 1;
        let deadline = tokio::time::Instant::now() + TIMEOUT;
        loop {
            // Admission is not election; observe the group afterwards.
            let _ = self.cells[usize::try_from(from)? - 1]
                .group(history()?)?
                .transfer_leader(MemberId::new(to)?)
                .await;
            tokio::time::sleep(Duration::from_millis(200)).await;
            if self.leader().await? == to {
                return Ok(to);
            }
            ensure!(
                tokio::time::Instant::now() < deadline,
                "leadership did not move from member {from} to {to}"
            );
        }
    }

    /// Join every node and group owner, reporting any incomplete closure.
    pub async fn close(self) -> Result<()> {
        let mut failures = Vec::new();
        for node in self.nodes {
            if let Err(error) = node.shutdown(ShutdownMode::Preserve).await {
                failures.push(format!("node shutdown: {error:#}"));
            }
        }
        for cells in self.cells {
            match cells.close().await {
                Ok(report)
                    if report.mutation_outcomes == MutationOutcomes::NoUnresolvedLocalProducers
                        && report.groups.iter().all(|group| !group.failed) => {}
                Ok(_) => failures
                    .push("shared group closed with unresolved producers or failed groups".into()),
                Err(error) => failures.push(format!("shared group close: {error:#}")),
            }
        }
        ensure!(failures.is_empty(), "incomplete shutdown: {failures:?}");
        Ok(())
    }
}
