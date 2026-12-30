// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::{bucket::StorageBackend, peer_probe::PeerProbeSigner};
use cellule_logic::consensus::{DiskLineage, EngineInstanceId, ProcessGeneration, ProposalId};
use object_store::list::{PaginatedListOptions, PaginatedListResult, PaginatedListStore};
use std::collections::BTreeSet;

const T: Duration = Duration::from_secs(20);

struct NoListing;

#[async_trait::async_trait]
impl PaginatedListStore for NoListing {
    async fn list_paginated(
        &self,
        _: Option<&str>,
        _: PaginatedListOptions,
    ) -> object_store::Result<PaginatedListResult> {
        panic!("reservation directory must read exact index pages")
    }
}

async fn setup(count: u16) -> anyhow::Result<(ExecutionDomain, FleetCatalog, FleetSnapshot)> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let store = Arc::new(object_store::memory::InMemory::new());
    let bucket = Bucket::from_clients(
        store.clone(),
        store,
        Arc::new(NoListing),
        StorageBackend::S3,
        "provisioning".into(),
        "".into(),
    )?;
    let catalog = FleetCatalog::new(
        &domain,
        bucket,
        ClusterId::new([1; 16])?,
        IncarnationId::new([2; 16])?,
        "fleet/",
    )?;
    let cut = catalog
        .initialize_with_discovery_partitions(
            FleetReplicaSeparation::PhysicalHosts,
            NonZeroU16::new(count).unwrap(),
            T,
        )
        .await?;
    Ok((domain, catalog, cut))
}

fn request(cut: &FleetSnapshot, id: u128) -> FleetRequestIdentity {
    FleetRequestIdentity {
        id: id.to_be_bytes(),
        operation: (id + 100_000).to_be_bytes(),
        expected_revision: cut.revision(),
        principal: "provisioner".into(),
    }
}

fn spec(n: u128) -> FleetNodeSpec {
    FleetNodeSpec {
        node: NodeId::new(n.to_be_bytes()).unwrap(),
        disk: DiskLineage::new(n.to_be_bytes()).unwrap(),
        physical_host: IncarnationId::new(n.to_be_bytes()).unwrap(),
        label: format!("node-{n}"),
        server_name: format!("node-{n}.test"),
        capability_digest: [5; 32],
        storage_instance: Some(EngineInstanceId::new(n.to_be_bytes()).unwrap()),
    }
}

#[tokio::test]
async fn pending_claims_fence_cross_partition_enrollment_and_boot() -> anyhow::Result<()> {
    let (_domain, catalog, cut) = setup(7).await?;
    let a = spec(1);
    let b = (2..100)
        .map(spec)
        .find(|b| cut.discovery_partition(b.node) != cut.discovery_partition(a.node))
        .unwrap();
    let original = request(&cut, 1);
    let pending = catalog.reserve_node(&cut, &original, &a, T).await?.snapshot;
    assert_eq!(pending.node_reservation_count(), 1);
    assert!(catalog
        .topology_view(&pending, 1, T)
        .await?
        .nodes
        .is_empty());
    assert!(catalog.authorize_host(&pending, a.node, T).await.is_err());
    let mut variants = [b.clone(), b.clone(), b.clone(), b.clone()];
    variants[0].node = a.node;
    variants[1].disk = a.disk;
    variants[2].label = a.label.clone();
    variants[3].storage_instance = a.storage_instance;
    for collision in &variants {
        let id = request(&pending, 2);
        assert!(matches!(
            catalog.register_node(&pending, &id, collision, T).await,
            Err(FleetCatalogError::Conflict)
        ));
        assert!(matches!(
            catalog.reserve_node(&pending, &id, collision, T).await,
            Err(FleetCatalogError::Conflict)
        ));
    }
    let mut fresh = b.clone();
    fresh.storage_instance = None;
    let cut = catalog
        .register_node(&pending, &request(&pending, 2), &fresh, T)
        .await?
        .snapshot;
    let host = catalog.authorize_host(&cut, b.node, T).await?;
    let key = PeerProbeSigner::generate();
    let boot = ProposalId::new([87; 16])?;
    let process = ProcessGeneration::new([81; 16])?;
    assert!(matches!(
        host.bind_boot(
            a.storage_instance.unwrap(),
            process,
            boot,
            key.public_key_bytes(),
            None,
            T
        )
        .await,
        Err(FleetCatalogError::Conflict)
    ));
    host.bind_boot(
        b.storage_instance.unwrap(),
        process,
        boot,
        key.public_key_bytes(),
        None,
        T,
    )
    .await?;
    let cut = catalog.read(T).await?;
    assert!(matches!(
        catalog.reserve_node(&cut, &request(&cut, 3), &b, T).await,
        Err(FleetCatalogError::Conflict)
    ));
    let reserved = catalog.node_reservation(&cut, a.node, T).await?.unwrap();
    let mut forged = reserved.clone();
    forged.spec.server_name = "changed.test".into();
    let admit = request(&cut, 4);
    assert!(matches!(
        catalog
            .register_reserved_node(&cut, &admit, &forged, T)
            .await,
        Err(FleetCatalogError::Conflict)
    ));
    let generic = FleetMutation {
        id: admit.id,
        operation: admit.operation,
        expected_revision: cut.revision(),
        principal: admit.principal.clone(),
        changes: vec![command(a.node, original.id, None)],
    };
    assert!(matches!(
        catalog.commit(&cut, &generic, T).await,
        Err(FleetCatalogError::Invalid(_))
    ));
    let admitted = catalog
        .register_reserved_node(&cut, &admit, &reserved, T)
        .await?;
    let latest = catalog.read(T).await?;
    assert_eq!(latest.node_reservation_count(), 0);
    assert!(catalog
        .node_reservation(&latest, a.node, T)
        .await?
        .is_none());
    let host = catalog.authorize_host(&latest, a.node, T).await?;
    assert_eq!(host.state(), FleetNodeState::Registered);
    assert!(!host.eligibility().receive_replicas);
    assert!(host.discovery().is_none());
    assert_eq!(
        catalog
            .reserve_node(&latest, &original, &a, T)
            .await?
            .applied_revision,
        pending.revision()
    );
    assert_eq!(
        catalog
            .register_reserved_node(&latest, &admit, &reserved, T)
            .await?
            .applied_revision,
        admitted.applied_revision
    );
    assert!(matches!(
        catalog
            .cancel_node_reservation(&latest, &request(&latest, 5), a.node, original.id, T)
            .await,
        Err(FleetCatalogError::Conflict)
    ));
    assert!(matches!(
        catalog.reserve_node(&latest, &original, &b, T).await,
        Err(FleetCatalogError::PayloadConflict)
    ));
    Ok(())
}

#[tokio::test]
async fn reservation_race_reconciles_against_one_head_and_fences_stale_cancellation(
) -> anyhow::Result<()> {
    let (domain, catalog, cut) = setup(3).await?;
    let other = catalog.owned_client(domain.services().domain_token().unwrap());
    let sibling = other.read(T).await?;
    let a = spec(1);
    let mut b = spec(2);
    b.disk = a.disk;
    let left = request(&cut, 1);
    let right = request(&sibling, 2);
    let (one, two) = futures_util::future::join(
        catalog.reserve_node(&cut, &left, &a, T),
        other.reserve_node(&sibling, &right, &b, T),
    )
    .await;
    let (winner, id) = match (one, two) {
        (Ok(_), Err(FleetCatalogError::Conflict)) => (&a, left.id),
        (Err(FleetCatalogError::Conflict), Ok(_)) => (&b, right.id),
        _ => panic!("exactly one claimant must win"),
    };
    let cut = catalog.read(T).await?;
    assert_eq!(cut.node_reservation_count(), 1);
    let cancel = request(&cut, 3);
    let empty = catalog
        .cancel_node_reservation(&cut, &cancel, winner.node, id, T)
        .await?
        .snapshot;
    let latest = catalog
        .reserve_node(&empty, &request(&empty, 4), winner, T)
        .await?
        .snapshot;
    assert_eq!(
        catalog
            .cancel_node_reservation(&latest, &cancel, winner.node, id, T)
            .await?
            .applied_revision,
        empty.revision()
    );
    assert!(matches!(
        catalog
            .cancel_node_reservation(&latest, &request(&latest, 5), winner.node, id, T)
            .await,
        Err(FleetCatalogError::Conflict)
    ));
    assert_eq!(
        catalog
            .node_reservation(&latest, winner.node, T)
            .await?
            .unwrap()
            .id,
        4u128.to_be_bytes()
    );
    Ok(())
}

#[tokio::test]
async fn reservation_pages_are_scoped_to_the_immutable_partition() -> anyhow::Result<()> {
    let (_domain, catalog, mut cut) = setup(2).await?;
    for n in 1..=12 {
        cut = catalog
            .reserve_node(&cut, &request(&cut, n), &spec(n), T)
            .await?
            .snapshot;
    }
    let page = catalog.node_reservation_page(&cut, 0, None, 1, T).await?;
    let first = &page.entries[0];
    let cursor = page.next.unwrap();
    assert!(catalog
        .node_reservation_page(&cut, 1, Some(&cursor), 1, T)
        .await
        .is_err());
    assert!(catalog
        .node_reservation_page(&cut, 2, None, 1, T)
        .await
        .is_err());
    for limit in [0, 129] {
        assert!(matches!(
            catalog.node_reservation_page(&cut, 0, None, limit, T).await,
            Err(FleetCatalogError::Limit)
        ));
    }
    let remote = catalog
        .node_reservation_page(&cut, 1, None, 1, T)
        .await?
        .entries
        .remove(0);
    let updated = catalog
        .register_reserved_node(&cut, &request(&cut, 15), &remote, T)
        .await?
        .snapshot;
    let rest = catalog
        .node_reservation_page(&updated, 0, Some(&cursor), 128, T)
        .await?;
    assert!(!rest.entries.is_empty());
    let local = catalog
        .register_reserved_node(&updated, &request(&updated, 16), first, T)
        .await?
        .snapshot;
    assert!(catalog
        .node_reservation_page(&local, 0, Some(&cursor), 1, T)
        .await
        .is_err());
    assert_eq!(local.node_reservation_count(), 10);
    Ok(())
}

#[tokio::test]
#[ignore = "10,000 pending nodes plus a full managed roster, in-memory catalog"]
async fn ten_thousand_reservations_are_independent_of_managed_capacity() -> anyhow::Result<()> {
    let (domain, catalog, mut cut) = setup(37).await?;
    for n in 1..=10_000 {
        cut = catalog
            .reserve_node(&cut, &request(&cut, n), &spec(n), T)
            .await?
            .snapshot;
        if n % 1000 == 0 {
            eprintln!("pending identities: {n}");
        }
    }
    assert_eq!(cut.node_reservation_count(), 10_000);
    assert!(catalog.topology_view(&cut, 1, T).await?.nodes.is_empty());
    let reader = catalog.owned_client(domain.services().domain_token().unwrap());
    let cold = reader.read(T).await?;
    let mut seen = BTreeSet::new();
    for partition in 0..37 {
        let mut next = None;
        loop {
            let page = reader
                .node_reservation_page(&cold, partition, next.as_ref(), 64, T)
                .await?;
            assert!(page.entries.len() <= 64);
            for entry in page.entries {
                let node = entry.spec.node;
                assert_eq!(cold.discovery_partition(node), partition);
                assert_eq!(entry.id, node.bytes());
                assert!(seen.insert(u128::from_be_bytes(node.bytes())));
            }
            next = page.next;
            if next.is_none() {
                break;
            }
        }
    }
    assert!(seen.into_iter().eq(1..=10_000));
    let full = cellule_logic::raft_fleet::MAX_FLEET_NODES as u128;
    for n in 1..=full {
        let id = 10_000 + n;
        cut = catalog
            .register_node(&cut, &request(&cut, id), &spec(id), T)
            .await?
            .snapshot;
    }
    let n = 10_001 + full;
    let updated = catalog
        .reserve_node(&cut, &request(&cut, n), &spec(n), T)
        .await?
        .snapshot;
    let pending = catalog
        .node_reservation(&updated, spec(10_000).node, T)
        .await?
        .unwrap();
    assert!(matches!(
        catalog
            .register_reserved_node(&updated, &request(&updated, n + 1), &pending, T)
            .await,
        Err(FleetCatalogError::Limit)
    ));
    let observed = catalog.read(T).await?;
    assert_eq!(observed.node_reservation_count(), 10_001);
    assert_eq!(
        catalog.topology_view(&observed, 1, T).await?.nodes.len() as u128,
        full
    );
    let host = catalog
        .authorize_host(&observed, spec(10_001).node, T)
        .await?;
    let trust = host.trust_snapshot(T).await?;
    assert_eq!(trust.nodes().len() as u128, full);
    assert!(trust.node(pending.spec.node).is_none());
    Ok(())
}
