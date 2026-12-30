// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::{asyncrt::ExecutionDomain, bucket::StorageBackend};
use cellule_logic::consensus::{ClusterId, DiskLineage, IncarnationId, NodeId};
use object_store::list::{PaginatedListOptions, PaginatedListResult, PaginatedListStore};

const TIMEOUT: Duration = Duration::from_secs(5);

struct NoListing;

#[async_trait::async_trait]
impl PaginatedListStore for NoListing {
    async fn list_paginated(
        &self,
        _: Option<&str>,
        _: PaginatedListOptions,
    ) -> object_store::Result<PaginatedListResult> {
        Err(object_store::Error::NotSupported {
            source: "topology views read exact index pages".into(),
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn topology_view_lists_registered_nodes_and_bounds_histories() -> anyhow::Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let memory = Arc::new(object_store::memory::InMemory::new());
    let bucket = Bucket::from_clients(
        memory.clone(),
        memory,
        Arc::new(NoListing),
        StorageBackend::S3,
        "topology-catalog".into(),
        "".into(),
    )?;
    let catalog = FleetCatalog::new(
        &domain,
        bucket,
        ClusterId::new([1; 16])?,
        IncarnationId::new([5; 16])?,
        "fleet/",
    )?;
    catalog
        .initialize_with_replica_separation(FleetReplicaSeparation::Nodes, TIMEOUT)
        .await?;
    let empty = catalog.read(TIMEOUT).await?;
    let view = catalog.topology_view(&empty, 1, TIMEOUT).await?;
    assert!(view.nodes.is_empty() && view.namespaces.is_empty() && view.histories.is_empty());
    assert_eq!(view.replica_separation, FleetReplicaSeparation::Nodes);
    for limit in [0, MAX_TOPOLOGY_HISTORIES + 1] {
        assert!(matches!(
            catalog.topology_view(&empty, limit, TIMEOUT).await,
            Err(FleetCatalogError::Limit)
        ));
    }

    let mut snapshot = empty;
    for id in 1..=2u8 {
        let commit = catalog
            .register_node(
                &snapshot,
                &FleetRequestIdentity {
                    id: [10 + id; 16],
                    operation: [20 + id; 16],
                    principal: "topology-test".into(),
                    expected_revision: snapshot.revision(),
                },
                &FleetNodeSpec {
                    node: NodeId::new([id; 16])?,
                    disk: DiskLineage::new([30 + id; 16])?,
                    physical_host: IncarnationId::new([40 + id; 16])?,
                    label: format!("node-{id}"),
                    server_name: format!("node-{id}.test"),
                    capability_digest: [9; 32],
                    storage_instance: None,
                },
                TIMEOUT,
            )
            .await?;
        snapshot = commit.snapshot;
    }
    let view = catalog
        .topology_view(&snapshot, MAX_TOPOLOGY_HISTORIES, TIMEOUT)
        .await?;
    assert_eq!(view.revision, snapshot.revision());
    assert!(!view.truncated);
    let mut nodes = view.nodes;
    nodes.sort_by_key(|n| n.node);
    assert_eq!(
        nodes
            .iter()
            .map(|n| (n.node, n.label.as_str(), n.state, n.process, n.isolated))
            .collect::<Vec<_>>(),
        vec![
            ([1; 16], "node-1", FleetNodeState::Registered, None, false),
            ([2; 16], "node-2", FleetNodeState::Registered, None, false),
        ]
    );
    assert_eq!(nodes[0].disk, [31; 16]);
    assert_eq!(nodes[1].physical_host, [42; 16]);
    Ok(())
}
