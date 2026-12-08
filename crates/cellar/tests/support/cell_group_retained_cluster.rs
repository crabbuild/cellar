// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Reopen every voter of a killed owned fixture from its retained disks and
//! serve the group through production TCP controllers. Each node starts a new
//! process generation; the frozen catalog snapshot is fixture input only.
use super::*;
use raft::{prelude::ConfState, Storage};
use std::path::{Path, PathBuf};

/// One retained replica as recovered, before its runtime gained authority.
pub(super) struct Reopened {
    /// Selected root read from the retained engine before applier recovery.
    pub selected: GroupManifest,
    pub marker: GroupManifest,
    pub pinned_images: usize,
    pub conf: ConfState,
    pub membership_revision: u64,
}

pub(super) struct RetainedNode {
    pub log: ReplicaLog,
    pub runtime: CellGroupRuntime,
    pub transport: RaftTransport,
    pub controller: CellGroupController,
    pub reopened: Reopened,
    images: GenerationStore,
    extents: Option<NodeExtentStore>,
}

pub(super) struct RetainedCluster {
    pub domain: ExecutionDomain,
    pub directory: RangeDirectory,
    pub route: GroupRoute,
    pub nodes: Vec<RetainedNode>,
    disk: PathBuf,
}

/// Resolve the killed fixture's disk inside the owned crash directory.
pub(super) fn owned_disk(root: &Path, name: &str) -> Result<PathBuf> {
    let name = Path::new(name);
    anyhow::ensure!(
        name.components().count() == 1
            && matches!(
                name.components().next(),
                Some(std::path::Component::Normal(_))
            ),
        "owned source directory name"
    );
    Ok(root.join(name))
}

/// The fixture directory name of a cluster created inside the crash root.
pub(super) fn disk_name(fixture: &RuntimeCluster) -> Result<String> {
    Ok(fixture
        .cluster
        ._root
        .path()
        .file_name()
        .context("fixture directory")?
        .to_str()
        .context("fixture directory name")?
        .to_owned())
}

impl RetainedCluster {
    pub(super) async fn reopen(
        disk: PathBuf,
        rooted: bool,
        route: GroupRoute,
        objects: Vec<(String, Vec<u8>)>,
        image_storage: RaftImageStorage,
    ) -> Result<Self> {
        let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
        let (directory, birth) =
            crash_fixture::restore_catalog(objects, &route, &domain, image_storage).await?;
        let mut nodes = Vec::new();
        let mut peers = Vec::new();
        for n in 1..=3u8 {
            let base = disk.join(format!("node-{n}"));
            let log = domain
                .run(ReplicaLog::open(
                    ReplicaLogOptions::new(
                        base.join("log"),
                        NodeId::new([n; 16])?,
                        DiskLineage::new([n + 10; 16])?,
                        ProcessGeneration::new([n + 90; 16])?,
                        LogOpenMode::Resume,
                    ),
                    Arc::new(DirectFileSystem),
                ))
                .await??;
            let group = log.cell_group(&route.history)?;
            let selected = group.group_manifest()?.context("retained selected root")?;
            let conf = group.initial_state()?.conf_state;
            let membership_revision = group.membership()?.revision().get();
            let permit = domain
                .run(directory.bootstrap_group_member(&birth, &log))
                .await??;
            let filesystem = Arc::new(DirectFileSystem);
            let pages = ManifestPageStore::open(
                &base.join("pages"),
                filesystem.clone(),
                1024,
                16 * 1024 * 1024,
                16,
            )?;
            let images =
                GenerationStore::open(base.join("images"), filesystem.clone(), Default::default())?;
            let extents = if rooted {
                Some(NodeExtentStore::open(
                    disk.join(format!("rooted-{}", n - 1)),
                    filesystem,
                    Default::default(),
                )?)
            } else {
                None
            };
            let config =
                super::super::checkpoint_receive::config(images.clone(), extents.clone(), &base)?;
            let recovering = group.clone();
            let (applier, recovered) = domain
                .blocking(move || {
                    CellGroupApplier::recover(
                        recovering,
                        pages,
                        config,
                        ManifestLimits::default(),
                        GroupEntryLimits::default(),
                        100,
                    )
                })?
                .await??;
            let reopened = Reopened {
                selected,
                marker: recovered.marker().clone(),
                pinned_images: recovered.pinned_images(),
                conf,
                membership_revision,
            };
            let (runtime, events) = CellGroupRuntime::start(
                log.clone(),
                RaftRuntimeOptions {
                    tick_interval_ms: None,
                    ..Default::default()
                },
            )
            .await?;
            runtime.attach(permit, recovered).await?;
            anyhow::ensure!(
                !runtime.status(route.history).await?.ready,
                "a retained replica is not fresh quorum authority"
            );
            // As host startup does once every recovered graph pins its closure,
            // retire the conservative references loaded from filenames.
            let (retiring, retiring_extents) = (images.clone(), extents.clone());
            domain
                .blocking(move || -> Result<()> {
                    retiring.retain_only(&[])?;
                    if let Some(extents) = &retiring_extents {
                        extents.retain_only(&[])?;
                    }
                    Ok(())
                })?
                .await??;
            let transport = tcp::start(&runtime, usize::from(n - 1)).await?;
            peers.push(RaftPeer {
                replica: group.identity().clone(),
                label: format!("node-{n}"),
                server_name: "localhost".into(),
                control_address: transport.control_address(),
                data_address: transport.data_address(),
                query_address: transport.query_address(),
            });
            let sql = CellGroupSqlPool::start(
                &log,
                CellSqlLimits {
                    workers: 1,
                    queue_per_worker: 1,
                    max_pending_cells: 2,
                    group_pending_cells: 2,
                    node_bytes: 1024 * 1024 * 1024,
                    group_bytes: 512 * 1024 * 1024,
                },
            )?;
            let controller = CellGroupController::start(
                runtime.clone(),
                events,
                transport.clone(),
                sql,
                vec![applier],
                controller::limits(),
            )
            .await?;
            nodes.push(RetainedNode {
                log,
                runtime,
                transport,
                controller,
                reopened,
                images,
                extents,
            });
        }
        let physical = cellar::application::consensus::verification::GroupRoute {
            scope: route.history,
            schema_digest: route.schema_digest,
            revision: 1,
            peers,
        };
        for node in &nodes {
            node.transport.install_physical_group(physical.clone())?;
        }
        Ok(Self {
            domain,
            directory,
            route,
            nodes,
            disk,
        })
    }

    /// Campaign from the first voter and return the actual ready leader.
    pub(super) async fn elect(&self) -> Result<usize> {
        let history = self.route.history;
        self.nodes[0].runtime.campaign(history).await?;
        let mut leader = None;
        let elected = controller::wait_for(async || {
            for (i, node) in self.nodes.iter().enumerate() {
                if node.runtime.status(history).await?.ready {
                    leader = Some(i);
                    return Ok(true);
                }
                node.runtime.tick().await?;
            }
            Ok(false)
        })
        .await;
        if let Err(error) = elected {
            return Err(error.context(format!(
                "retained voters regain current-term quorum; quarantine causes {:?}",
                self.failures()
            )));
        }
        leader.context("actual ready leader")
    }

    /// The failure each node's controller retained for a quarantined group.
    pub(super) fn failures(&self) -> Vec<Option<String>> {
        self.nodes
            .iter()
            .map(
                |node| match node.controller.group_failure(self.route.history) {
                    Ok(failure) => failure.map(|failure| format!("{failure:?}")),
                    Err(error) => Some(format!("{error:?}")),
                },
            )
            .collect()
    }

    /// Wait until every replica applied the leader's current commit.
    pub(super) async fn converge(&self, leader: usize) -> Result<LogIndex> {
        let history = self.route.history;
        let committed = self.nodes[leader].runtime.status(history).await?.committed;
        controller::wait_for(async || {
            for node in &self.nodes {
                if node.runtime.status(history).await?.applied.index < committed {
                    return Ok(false);
                }
            }
            Ok(true)
        })
        .await
        .context("retained replicas apply the leader commit")?;
        Ok(committed)
    }

    /// SQL options for a node, at the private path its original process used.
    pub(super) async fn cell_options(
        &self,
        node: usize,
        cell: &CellHistory,
    ) -> Result<CellSqlOptions> {
        sql_options(
            &self.domain,
            self.disk
                .join(format!("private-{node}-{}", cell.cell.as_str())),
            self.nodes[node].images.clone(),
            self.nodes[node].extents.clone(),
            self.route.schema_digest,
        )
        .await
    }

    pub(super) async fn close(self) -> Result<()> {
        for node in self.nodes {
            node.controller.close().await?;
            node.log.close().await?;
        }
        self.domain.shutdown().await;
        Ok(())
    }
}
