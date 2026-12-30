// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Exercise real immutable range pages, registrations, birth records and
//! catalog commits. These are metadata fixtures, not running Raft replicas.
use super::*;
use crate::{
    asyncrt::ExecutionDomain,
    bucket::{Bucket, StorageBackend},
    raft::{
        catalog::{Catalog, InitialMember, NamespaceConfig},
        fleet_catalog::{FleetCatalog, FleetCatalogError, FleetNodeSpec, FleetRequestIdentity},
    },
};
use anyhow::{ensure, Result};
use cellule_logic::consensus::{ClusterId, DiskLineage, MemberId, NodeId};
use object_store::{
    list::{PaginatedListOptions, PaginatedListResult, PaginatedListStore},
    ObjectStore,
};

const TIMEOUT: Duration = Duration::from_secs(60);

struct NoListing;

#[async_trait::async_trait]
impl PaginatedListStore for NoListing {
    async fn list_paginated(
        &self,
        _: Option<&str>,
        _: PaginatedListOptions,
    ) -> object_store::Result<PaginatedListResult> {
        Err(object_store::Error::NotSupported {
            source: "inventory must follow pinned indexes".into(),
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inventory_rejects_unrooted_routes_and_missing_births() -> Result<()> {
    exercise(131, 7).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "8,192 physical births and history commits across 1,000 registered nodes"]
async fn inventory_walks_8192_groups_on_1000_nodes() -> Result<()> {
    exercise(8192, 1000).await
}

async fn exercise(groups: usize, nodes: usize) -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(Box::pin(inventory(&domain, groups, nodes)))
        .await;
    domain.shutdown().await;
    result?
}

fn request(revision: u64) -> FleetRequestIdentity {
    FleetRequestIdentity {
        id: (100_000 + u128::from(revision)).to_be_bytes(),
        operation: (200_000 + u128::from(revision)).to_be_bytes(),
        expected_revision: revision,
        principal: "inventory".into(),
    }
}

async fn inventory(domain: &ExecutionDomain, groups: usize, nodes: usize) -> Result<()> {
    let store = Arc::new(object_store::memory::InMemory::new());
    let bucket = Bucket::from_clients(
        store.clone(),
        store.clone(),
        Arc::new(NoListing),
        StorageBackend::S3,
        "inventory".into(),
        "".into(),
    )?;
    let cluster = ClusterId::new([11; 16])?;
    let namespace = NamespaceId::new([12; 16])?;
    let fleet = FleetCatalog::new(
        domain,
        bucket,
        cluster,
        IncarnationId::new([13; 16])?,
        "fleet/",
    )?;
    let mut root = fleet.initialize(TIMEOUT).await?;
    let catalog = Catalog::new(store.clone(), Default::default())?;
    let config = fleet.bind_namespace(NamespaceConfig::new(
        cluster,
        namespace,
        cellule_logic::NamespaceMode::Raft,
        [14; 32],
    ))?;
    let directory = RangeDirectory::new(
        catalog.open_namespace(config).await?,
        DirectoryLimits {
            max_cached_pages: 0,
            max_cache_bytes: 0,
            operation_timeout_ms: 60_000,
            ..Default::default()
        },
    )?;
    let owner = directory.namespace_config().managed_fleet.as_ref().unwrap();
    root = fleet
        .declare_namespace(
            &root,
            &request(root.revision()),
            directory.namespace(),
            "Counter",
            TIMEOUT,
        )
        .await?
        .snapshot;
    let mut participants = Vec::new();
    for i in 1..=nodes {
        let id = (i as u128).to_be_bytes();
        let node = NodeId::new(id)?;
        root = fleet
            .register_node(
                &root,
                &request(root.revision()),
                &FleetNodeSpec {
                    node,
                    disk: DiskLineage::new(id)?,
                    physical_host: IncarnationId::new(id)?,
                    label: format!("node-{i}"),
                    server_name: format!("node-{i}.test"),
                    capability_digest: [42; 32],
                    storage_instance: None,
                },
                TIMEOUT,
            )
            .await?
            .snapshot;
        participants.push(node);
    }
    let mut splits = (1..groups)
        .map(|i| {
            Ok(cell_routing_key(
                namespace,
                &CellId::new(format!("Counter:{i}"))?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    splits.sort();
    let mut lower = CellBound::NegativeInfinity;
    let mut proposals = Vec::with_capacity(groups);
    for (i, upper) in splits
        .into_iter()
        .map(CellBound::Key)
        .chain([CellBound::PositiveInfinity])
        .enumerate()
    {
        let id = (i as u128 + 1).to_be_bytes();
        let spec = CellGroupBirthSpec {
            history: GroupHistory {
                cluster,
                namespace,
                group: GroupId::new(id)?,
                incarnation: IncarnationId::new(id)?,
            },
            range: CellRange::new(lower, upper.clone())?,
            epoch: RouteEpoch::new(1)?,
            creation: ProposalId::new(id)?,
            voters: (0..3)
                .map(|slot| {
                    Ok(InitialMember {
                        node: participants[(i + slot * (nodes / 3)) % nodes],
                        member: MemberId::new(slot as u64 + 1)?,
                    })
                })
                .collect::<Result<_>>()?,
            learners: Vec::new(),
        };
        let proposal = directory.prepare_fleet_group_birth(spec, owner)?;
        directory
            .reserve_fleet_group_identity(&proposal, owner)
            .await?;
        proposals.push(proposal);
        lower = upper;
    }
    let routes = proposals
        .iter()
        .map(|p| p.route().clone())
        .collect::<Vec<_>>();
    let mutation = directory.prepare_initialization(ProposalId::new([71; 16])?, &routes)?;
    directory.publish(&mutation).await?;
    let directories = std::slice::from_ref(&directory);
    ensure!(matches!(
        fleet.check_inventory(&root, directories, TIMEOUT).await,
        Err(FleetCatalogError::InventoryIncomplete)
    ));
    // The cursor retains a single verified path, even with a cold cache.
    let view = directory.observe().await?;
    let first = directory.group_page(&view, None, 1).await?;
    let cursor = first.next.unwrap();
    let mut changed = view.clone();
    changed.digest[0] ^= 1;
    ensure!(directory
        .group_page(&changed, Some(&cursor), 1)
        .await
        .is_err());
    ensure!(directory.group_page(&view, Some(&cursor), 1).await?.routes == routes[1..2]);
    if groups == 131 {
        for limit in [1, 2, 15, 64, 127, 128] {
            let mut next = None;
            for expected in routes.chunks(limit) {
                let page = directory.group_page(&view, next.as_ref(), limit).await?;
                ensure!(page.routes == expected);
                next = page.next;
            }
            ensure!(next.is_none());
        }
        let smaller = RangeDirectory::new(
            directory.namespace().clone(),
            DirectoryLimits {
                max_groups: 128,
                ..Default::default()
            },
        )?;
        ensure!(matches!(
            smaller.group_page(&view, Some(&cursor), 1).await,
            Err(CatalogError::Limit)
        ));
    }
    for (index, proposal) in proposals.iter().enumerate() {
        let birth = directory.decide_live_birth(proposal).await?;
        root = fleet
            .enroll_history(
                &root,
                &request(root.revision()),
                &directory,
                &birth,
                "Counter",
                TIMEOUT,
            )
            .await?
            .snapshot;
        if (index + 1) % 1024 == 0 {
            eprintln!("enrolled {} group births", index + 1);
        }
    }
    let observed = fleet.read(TIMEOUT).await?;
    let start = crate::asyncrt::mono_ms();
    let result = fleet
        .check_inventory(&observed, directories, TIMEOUT)
        .await?;
    let elapsed = crate::asyncrt::mono_ms() - start;
    ensure!(
        result.revision() == root.revision()
            && result.histories() == groups as u64
            && result.namespaces() == 1
    );
    ensure!(directory.cache_usage()? == (0, 0));
    eprintln!(
        "verified {groups} groups across {nodes} nodes in {elapsed} ms with range caching disabled"
    );
    let lost = directory.group_birth_key(&routes[groups - 1]);
    store.delete(&lost).await?;
    ensure!(matches!(
        fleet.check_inventory(&observed, directories, TIMEOUT).await,
        Err(FleetCatalogError::InventoryIncomplete)
    ));
    Ok(())
}
