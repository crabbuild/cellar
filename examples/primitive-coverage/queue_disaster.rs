// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Cold restore of the queue deployment. The launcher owns the signing key
//! and releases one signature per selected history only after disk erasure.
use crate::{
    configuration::{id, limits, Config, Mode, Namespace, Target, TIMEOUT},
    guest_storage_archive as archive,
};
use anyhow::{ensure, Context as _, Result};
use cellule::{
    raft::{
        hosting::{Catalog, LogOpenMode, RaftCellsOperator, ReplicaLogOptions, RouteEpoch},
        verification::{cell_groups::*, *},
    },
    sdk::{consensus::*, ExecutionDomain},
};
use cellule_ltx::{
    generation::GenerationStore,
    internal::NodeExtentStore,
    stream_snapshot::{ScratchLimits, ScratchPool},
};
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Debug, Clone, Deserialize)]
pub struct Deployment {
    pub replacement: bool,
    #[serde(default)]
    pub hosts: Option<[String; 2]>,
    #[serde(default)]
    pub additional: Vec<crate::configuration::Voter>,
    pub targets: [String; 3],
    pub public: [u8; 32],
}

#[derive(Deserialize, Serialize)]
pub struct Intent {
    schema: [u8; 32],
    request: String,
    digest: String,
    #[serde(default)]
    certificate: Vec<u8>,
}

pub fn fresh(ns: Namespace) -> Result<GroupHistory> {
    let h = ns.group()?;
    let n = h.group.bytes()[0];
    Ok(GroupHistory {
        group: GroupId::new([100 + n; 16])?,
        incarnation: IncarnationId::new([150 + n; 16])?,
        ..h
    })
}

fn deployment(config: &Config, replacement: bool) -> Result<&Deployment> {
    let setup = config
        .queue_disaster
        .as_ref()
        .context("not a recovery deployment")?;
    ensure!(
        config.mode == Mode::Unmanaged
            && config.target == Target::Events
            && setup.replacement == replacement
            && config.voters.len() == 3
    );
    for (i, value) in setup.targets.iter().enumerate() {
        let target = NodeId::new(id(value)?)?;
        for j in 0..3 {
            ensure!((target == config.node(j)?) == (i == j && replacement));
        }
    }
    Ok(setup)
}

async fn directory(
    config: &Config,
    domain: &ExecutionDomain,
    ns: Namespace,
    schema: [u8; 32],
) -> Result<RangeDirectory> {
    let catalog = Catalog::new(config.store()?, config.catalog())?;
    let mut decl = config.namespace(ns.id()?, schema)?;
    if config.mode == Mode::Managed {
        decl = config.fleet(domain)?.bind_namespace(decl)?;
    }
    Ok(RangeDirectory::new(
        domain.run(catalog.existing_namespace(decl)).await??,
        limits(config.target).directory,
    )?)
}

/// A successful quorum command may precede publication. Retain the exact
/// quiescent cut, including its command receipts, before erasing the voters.
pub(super) async fn confirmed_archive(
    config: &Config,
    domain: &ExecutionDomain,
    cells: &RaftCells,
    ns: Namespace,
) -> Result<(RangeDirectory, CellGroupBirth, CellGroupArchiveHold)> {
    let h = ns.group()?;
    let observed = RaftCellsOperator::new(cells)
        .group(h)?
        .quorum_membership(TIMEOUT)
        .await?;
    let cut = observed.root().clone();
    let schema = cut.route().schema_digest;
    drop(observed);
    let dir = directory(config, domain, ns, schema).await?;
    let source = domain.run(dir.materialize_selected_history(h)).await??;
    ensure!(source.route() == cut.route());
    let pool = CellGroupArchivePool::new(
        limits(config.target)
            .archive
            .context("missing archive limits")?
            .io,
    )?;
    let registry = dir.open_group_archive(domain, &pool, &source).await?;
    let root = config
        .token
        .parent()
        .context("voter path")?
        .join("recovery")
        .join(ns.name());
    let hold =
        archive::wait_for_hold(domain, &registry, &root, |hold| hold.marker() == &cut).await?;
    ensure!(
        hold.marker() == &cut,
        "archive does not match quorum cut for {}",
        ns.name()
    );
    Ok((dir, source, hold))
}

pub async fn plan(
    config: &Config,
    domain: &ExecutionDomain,
    cells: &RaftCells,
) -> Result<Vec<Intent>> {
    let setup = deployment(config, false)?;
    ensure!(config.slot == 0);
    let mut plans = Vec::new();
    for &ns in config.target.namespaces() {
        let h = ns.group()?;
        let (dir, source, hold) = confirmed_archive(config, domain, cells, ns).await?;
        let schema = source.route().schema_digest;
        let mut spec = ns.birth(config)?;
        spec.history = fresh(ns)?;
        spec.epoch = RouteEpoch::new(2)?;
        spec.creation = ProposalId::new([200 + h.group.bytes()[0]; 16])?;
        for (member, target) in spec.voters.iter_mut().zip(&setup.targets) {
            member.node = NodeId::new(id(target)?)?;
            member.member = MemberId::new(10 + member.member.get())?;
        }
        let replacement = dir.prepare_group_birth(spec)?;
        let view = domain.run(dir.observe()).await??;
        let request = dir.prepare_group_recovery(
            &view,
            ProposalId::new([50 + h.group.bytes()[0]; 16])?,
            &source,
            &replacement,
            hold,
        )?;
        plans.push(Intent {
            schema,
            request: hex::encode(request.encode()),
            digest: hex::encode(request.digest()),
            certificate: vec![],
        });
    }
    Ok(plans)
}

// The inventory has an exclusive writer lock. All namespace seeds on
// this node retain clones of one store until the replica log closes.
fn inventories(
    root: &Path,
    layout: RaftImageStorage,
) -> Result<(CellGroupApplyImages, ScratchPool)> {
    let filesystem = cellule::asyncrt::fs();
    let scratch = ScratchPool::new(ScratchLimits {
        max_bytes: 32 * 1024 * 1024,
        max_files: 8,
    })?;
    let images = match layout {
        RaftImageStorage::Materialized => CellGroupApplyImages::Materialized {
            images: GenerationStore::open(
                root.join("images"),
                filesystem.clone(),
                Default::default(),
            )?,
            services: archive::read_services(),
        },
        RaftImageStorage::Extents => CellGroupApplyImages::Extents {
            images: NodeExtentStore::open(
                root.join("extent-inventory"),
                filesystem.clone(),
                Default::default(),
            )?,
            services: archive::read_services(),
            limits: Default::default(),
            cache_directory: root.join("apply-cache"),
            cache_pool: scratch.clone(),
            cache: archive::cache_limits(),
        },
    };
    Ok((images, scratch))
}

fn destination(
    root: &Path,
    route: cellule::raft::verification::cell_groups::GroupRoute,
    images: CellGroupApplyImages,
) -> Result<CellGroupArchiveStore> {
    let bounds = limits(Target::Events);
    let filesystem = cellule::asyncrt::fs();
    let h = route.history;
    let pages = root
        .join("groups")
        .join(hex::encode(h.cluster.bytes()))
        .join(hex::encode(h.namespace.bytes()))
        .join(hex::encode(h.group.bytes()))
        .join(hex::encode(h.incarnation.bytes()))
        .join("pages");
    let store = CellGroupArchiveStore::new(
        route,
        ManifestPageStore::open(
            &pages,
            filesystem,
            bounds.manifest_pages,
            bounds.manifest_bytes,
            bounds.retained_roots,
        )?,
        images,
        bounds.manifest,
        bounds.entries,
        bounds.max_effect_rows,
    )?;
    Ok(store)
}

pub async fn restore(
    config: &Config,
    domain: &ExecutionDomain,
    path: &Path,
    plans: Vec<Intent>,
    publish: bool,
) -> Result<()> {
    let setup = deployment(config, true)?;
    let namespaces = config.target.namespaces();
    ensure!(plans.len() == namespaces.len());
    let peer = config.peer(config.slot)?;
    let mut options = ReplicaLogOptions::new(
        path.join("raft"),
        peer.node,
        peer.disk,
        peer.process,
        LogOpenMode::Create,
    );
    options.max_groups = limits(config.target).controller.max_groups;
    let log = if publish {
        ensure!(config.slot == 0);
        None
    } else {
        Some(
            domain
                .run(ReplicaLog::open(options, cellule::asyncrt::fs()))
                .await??,
        )
    };
    let result = async {
        let layout = config.image_storage()?;
        let root = path.join("raft-cells");
        let stores = if publish {
            None
        } else {
            let path = root.clone();
            Some(
                domain
                    .blocking(move || inventories(&path, layout))?
                    .await??,
            )
        };
        for (&ns, plan) in namespaces.iter().zip(plans) {
            let dir = directory(config, domain, ns, plan.schema).await?;
            let request = dir.decode_group_recovery(&hex::decode(plan.request)?)?;
            ensure!(
                hex::encode(request.digest()) == plan.digest
                    && request.source().route().history == ns.group()?
                    && request.replacement().route().history == fresh(ns)?
            );
            let authority = CellGroupPermanentFenceAuthority::new(setup.public)?
                .with_certificate(plan.certificate)?;
            let archives = CellGroupArchivePool::new(Default::default())?;
            if let Some(log) = &log {
                let (receiver, _scratch, _private) =
                    archive::receiver(domain, path, request.source().route().clone(), layout)
                        .await?;
                let tails = CellGroupArchiveTailPool::new(Default::default())?;
                let proof = Box::pin(dir.fence_group_recovery(
                    domain, &archives, &tails, &request, receiver, &authority,
                ))
                .await?;
                let (images, scratch) = stores.clone().context("missing node inventory")?;
                let root = root.clone();
                let route = request.replacement().route().clone();
                let store = domain
                    .blocking(move || destination(&root, route, images))?
                    .await??;
                let prepared = CellGroupRecoveryPool::new(Default::default())?
                    .prepare(domain, proof, store, scratch, path.into())
                    .await?;
                let seeded =
                    Box::pin(dir.seed_group_recovery(domain, prepared, log, &authority)).await?;
                ensure!(seeded.group().identity().member.get() == config.slot as u64 + 11);
            } else {
                domain
                    .run(dir.publish_group_recovery(&request, &authority))
                    .await??;
                let birth = domain
                    .run(dir.materialize_selected_group(request.replacement().route()))
                    .await??;
                let binding = dir
                    .prepare_group_archive_binding(domain, &archives, &birth)
                    .await?;
                archive::persist_binding(
                    domain,
                    path.join(format!("{}-replacement.intent", ns.name())),
                    binding.encode(),
                )
                .await?;
                binding.commit(domain).await?;
                ensure!(matches!(
                    domain
                        .run(dir.materialize_group_birth(request.source()))
                        .await?,
                    Err(cellule::raft::hosting::CatalogError::Fenced)
                ));
            }
        }
        Ok(())
    }
    .await;
    if let Some(log) = log {
        domain.run(log.close()).await??;
    }
    result
}
