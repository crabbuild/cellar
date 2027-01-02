//! Rooted trust is distinct from directory discovery and placement eligibility.
use super::*;
use crate::bucket::{Bucket, StorageBackend};
use crate::raft::fleet_catalog::*;
use crate::raft::transport_options::NamespaceInspectionOrigin;
use object_store::list::*;

const TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug)]
struct NoListing;

#[async_trait::async_trait]
impl PaginatedListStore for NoListing {
    async fn list_paginated(
        &self,
        _: Option<&str>,
        _: PaginatedListOptions,
    ) -> object_store::Result<PaginatedListResult> {
        Err(object_store::Error::NotSupported {
            source: "no fleet listing".into(),
        })
    }
}

async fn catalog(fixture: &Fixture) -> anyhow::Result<FleetCatalog> {
    catalog_at(fixture, "fleet/").await
}

async fn catalog_at(fixture: &Fixture, prefix: &str) -> anyhow::Result<FleetCatalog> {
    let store = Arc::new(object_store::memory::InMemory::new());
    let bucket = Bucket::from_clients(
        store.clone(),
        store,
        Arc::new(NoListing),
        StorageBackend::S3,
        "test".into(),
        "".into(),
    )?;
    let catalog = FleetCatalog::new(
        &fixture.domain,
        bucket,
        ClusterId::new([1; 16])?,
        IncarnationId::new([80; 16])?,
        prefix,
    )?;
    catalog.initialize(TIMEOUT).await?;
    Ok(catalog)
}

async fn register(
    catalog: &FleetCatalog,
    peer: &RaftPeerNode,
    instance: cellule_logic::consensus::EngineInstanceId,
    id: u8,
) -> anyhow::Result<FleetHostAuthorization> {
    let snapshot = catalog.read(TIMEOUT).await?;
    let commit = catalog
        .register_node(
            &snapshot,
            &FleetRequestIdentity {
                id: [id; 16],
                operation: [100; 16],
                principal: "fleet-test".into(),
                expected_revision: snapshot.revision(),
            },
            &FleetNodeSpec {
                node: peer.node,
                disk: peer.disk,
                physical_host: IncarnationId::new([id; 16])?,
                label: peer.label.clone(),
                server_name: peer.server_name.clone(),
                capability_digest: [9; 32],
                storage_instance: Some(instance),
            },
            TIMEOUT,
        )
        .await?;
    Ok(catalog
        .authorize_host(&commit.snapshot, peer.node, TIMEOUT)
        .await?)
}

async fn change(
    catalog: &FleetCatalog,
    node: NodeId,
    id: u8,
    edit: impl FnOnce(&mut serde_json::Value),
) -> anyhow::Result<()> {
    let snapshot = catalog.read(TIMEOUT).await?;
    let key = hex::encode(node.bytes());
    let bytes = catalog
        .get(&snapshot, FleetTable::Nodes, &key, TIMEOUT)
        .await?
        .unwrap();
    let mut record: serde_json::Value = serde_json::from_slice(&bytes[13..bytes.len() - 32])?;
    edit(&mut record);
    // Preserve the strict canonical NodeRecord field order while changing its
    // contents. The serde_json map's ordering is not the stored struct order.
    let original: serde_json::Value = serde_json::from_slice(&bytes[13..bytes.len() - 32])?;
    let mut payload = std::str::from_utf8(&bytes[13..bytes.len() - 32])?.to_owned();
    for (field, value) in record.as_object().unwrap() {
        if value != &original[field] {
            // NodeRecord's top-level fields precede the retained boot. Do not
            // rewrite an identically named field inside that immutable boot.
            payload = payload.replacen(
                &format!("\"{field}\":{}", serde_json::to_string(&original[field])?),
                &format!("\"{field}\":{}", serde_json::to_string(value)?),
                1,
            );
        }
    }
    anyhow::ensure!(
        serde_json::from_str::<serde_json::Value>(&payload)? == record,
        "node fixture mutation changed unintended fields"
    );
    use sha2::{Digest, Sha256};
    let mut value = bytes[..9].to_vec();
    value.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    value.extend_from_slice(payload.as_bytes());
    value.extend_from_slice(&Sha256::digest(&value));
    catalog
        .commit(
            &snapshot,
            &FleetMutation {
                id: [id; 16],
                operation: [100; 16],
                principal: "fleet-test".into(),
                expected_revision: snapshot.revision(),
                changes: vec![FleetChange {
                    table: FleetTable::Nodes,
                    key,
                    value: Some(value),
                }],
            },
            TIMEOUT,
        )
        .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_polls_share_only_pending_io_and_check_each_owner() -> anyhow::Result<()> {
    let fixture = Fixture::start(TransportOptions::default(), vec![]).await?;
    let catalog = catalog(&fixture).await?;
    let local = register(&catalog, &peer(1)?, fixture.log.storage_instance()?, 11).await?;
    let other = register(
        &catalog,
        &peer(2)?,
        cellule_logic::consensus::EngineInstanceId::new([33; 16])?,
        12,
    )
    .await?;
    let a = local.trust_reader();
    let b = other.trust_reader();
    let direct = a.independent();
    let previous = local.trust_snapshot(TIMEOUT).await?;
    let gets = || catalog.object_traffic().activity.managed_trust.gets;
    let before = gets();
    let (left, right, private) = tokio::join!(biased;
        a.poll(&previous, TIMEOUT),
        b.poll(&previous, TIMEOUT),
        direct.refresh(Some(&previous), TIMEOUT),
    );
    for read in [left, right, private] {
        assert_eq!(read?.revision(), previous.revision());
    }
    // A single pin and head for the timers, plus the independent pair.
    assert_eq!(gets() - before, 4);
    let before = gets();
    let (a_probe, b_probe, full) = tokio::try_join!(
        a.probe(&previous, TIMEOUT),
        b.probe(&previous, TIMEOUT),
        direct.poll(&previous, TIMEOUT),
    )?;
    assert!(a_probe.is_none() && b_probe.is_none());
    assert_eq!(full.revision(), previous.revision());
    assert_eq!(gets() - before, 3);
    let before = gets();
    let (expired, live) = tokio::join!(biased;
        a.poll(&previous, Duration::from_millis(1)),
        b.poll(&previous, TIMEOUT),
    );
    assert!(matches!(expired, Err(FleetCatalogError::Unconfirmed)));
    assert_eq!(live?.revision(), previous.revision());
    assert_eq!(gets() - before, 2);
    let cut = catalog.read(TIMEOUT).await?;
    let leaf = [64; 32];
    catalog
        .revoke_discovery_certificate(
            &cut,
            &FleetRequestIdentity {
                id: [13; 16],
                operation: [101; 16],
                principal: "issuer".into(),
                expected_revision: cut.revision(),
            },
            leaf,
            TIMEOUT,
        )
        .await?;
    let revoked = a
        .probe(&previous, TIMEOUT)
        .await?
        .expect("changed head requires full trust");
    assert!(revoked.revoked(leaf));
    assert!(a.probe(&revoked, TIMEOUT).await?.is_none());
    let (left, right) = tokio::try_join!(a.poll(&previous, TIMEOUT), b.poll(&previous, TIMEOUT))?;
    assert!(left.revoked(leaf) && right.revoked(leaf) && !previous.revoked(leaf));

    // Even if both readers supply the same current cut, only the host
    // with the superseded storage identity must reject its own binding.
    change(&catalog, other.node(), 14, |record| {
        record["storage_instance"] = serde_json::json!(vec![99; 16]);
        record["epoch"] = serde_json::json!(2);
    })
    .await?;
    let changed = local.trust_snapshot(TIMEOUT).await?;
    let before = gets();
    let (healthy, fenced) = tokio::join!(a.poll(&changed, TIMEOUT), b.poll(&changed, TIMEOUT));
    assert!(healthy?.revoked(leaf));
    assert!(matches!(fenced, Err(FleetCatalogError::Conflict)));
    assert_eq!(gets() - before, 2);
    assert!(matches!(
        b.probe(&revoked, TIMEOUT).await,
        Err(FleetCatalogError::Conflict)
    ));
    assert!(matches!(
        b.probe(&changed, TIMEOUT).await,
        Err(FleetCatalogError::Conflict)
    ));
    fixture.close().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rooted_trust_rejects_unenrolled_views_and_changed_pins() -> anyhow::Result<()> {
    let fixture = Fixture::start(TransportOptions::default(), vec![]).await?;
    let catalog = catalog(&fixture).await?;
    let own = peer(1)?;
    let authorization = register(&catalog, &own, fixture.log.storage_instance()?, 11).await?;
    let first = authorization.trust_snapshot(TIMEOUT).await?;
    fixture.transport.install_fleet_trust(first.clone())?;
    let foreign = catalog_at(&fixture, "foreign/").await?;
    let other = register(&foreign, &own, fixture.log.storage_instance()?, 11)
        .await?
        .trust_snapshot(TIMEOUT)
        .await?;
    assert_ne!(first.catalog(), other.catalog());
    assert!(matches!(
        authorization.trust_reader().probe(&other, TIMEOUT).await,
        Err(FleetCatalogError::Conflict)
    ));
    assert!(authorization
        .refresh_trust(Some(&other), TIMEOUT)
        .await
        .is_err());
    assert!(matches!(
        fixture
            .transport
            .install_refreshed_fleet_trust(other.clone()),
        Err(TransportError::StalePeer)
    ));
    assert_eq!(
        fixture.transport.install_fleet_trust(other),
        Err(TransportError::StalePeer)
    );
    let publisher = Publisher::new(peer(2)?).await?;
    assert!(fixture
        .transport
        .observed_peer(publisher.peer.node)?
        .is_none());
    assert!(!fixture
        .transport
        .directory_targets()?
        .contains(&publisher.peer.node));
    let view = publisher.view().await?;
    assert_eq!(
        fixture
            .transport
            .accept_node_view(view.clone(), &publisher.peer),
        Err(TransportError::Refused)
    );
    assert!(matches!(
        fixture.transport.handle.0.seed_peer_epoch(&publisher.peer),
        Err(TransportError::Refused)
    ));
    let query = NamespaceQueryOrigin {
        cluster: scope(2)?.cluster,
        namespace: scope(2)?.namespace,
        revision: 1,
        peer: publisher.peer.clone(),
    };
    assert_eq!(
        fixture.transport.grant_query_origin(query.clone()),
        Err(TransportError::Refused)
    );
    assert_eq!(
        fixture
            .transport
            .grant_inspection_origin(NamespaceInspectionOrigin {
                cluster: query.cluster,
                namespace: query.namespace,
                revision: 1,
                peer: publisher.peer.clone(),
            }),
        Err(TransportError::Refused)
    );
    register(
        &catalog,
        &publisher.peer,
        publisher.log.storage_instance()?,
        12,
    )
    .await?;
    let next = authorization.trust_snapshot(TIMEOUT).await?;
    fixture.transport.install_fleet_trust(next.clone())?;
    assert!(fixture
        .transport
        .observed_peer(publisher.peer.node)?
        .is_none());
    assert!(fixture
        .transport
        .directory_targets()?
        .contains(&publisher.peer.node));
    let registration = publisher
        .namespace
        .register_node_storage(&fixture.log, TIMEOUT)
        .await?;
    let discovered = registration
        .observe_fleet_node(next.node(publisher.peer.node).unwrap(), TIMEOUT)
        .await?
        .unwrap();
    assert_eq!(discovered, view);
    fixture
        .transport
        .accept_node_view(view.clone(), &publisher.peer)?;
    assert!(!fixture
        .transport
        .directory_targets()?
        .contains(&publisher.peer.node));
    fixture.transport.grant_query_origin(query)?;
    assert!(fixture
        .transport
        .directory_targets()?
        .contains(&publisher.peer.node));
    let same = authorization.refresh_trust(Some(&next), TIMEOUT).await?;
    fixture.transport.install_fleet_trust(same)?;
    assert_eq!(
        fixture.transport.install_fleet_trust(first.clone()),
        Err(TransportError::StalePeer)
    );
    let retained = fixture.transport.install_refreshed_fleet_trust(first)?;
    assert_eq!(retained.revision(), next.revision());
    assert_eq!(retained.catalog(), next.catalog());
    change(&catalog, publisher.peer.node, 13, |record| {
        record["storage_instance"] = serde_json::json!(vec![99; 16]);
        record["epoch"] = serde_json::json!(2);
    })
    .await?;
    let wrong_pin = authorization.trust_snapshot(TIMEOUT).await?;
    assert!(matches!(
        fixture
            .transport
            .install_refreshed_fleet_trust(wrong_pin.clone()),
        Err(TransportError::StalePeer)
    ));
    assert_eq!(
        fixture.transport.install_fleet_trust(wrong_pin),
        Err(TransportError::StalePeer)
    );
    {
        let registry = fixture.transport.handle.0.registry.lock().unwrap();
        assert_eq!(
            registry.fleet_trust.as_ref().unwrap().revision(),
            next.revision()
        );
        assert_eq!(registry.node_views[&publisher.peer.node], view);
    }
    publisher.close().await?;
    fixture.close().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inspection_endpoint_discovery_refuses_unknown_and_superseded_callers() -> anyhow::Result<()>
{
    use crate::raft::{inspection_identity::PhysicalNode, node_inspection_wire::NodeRoute};
    use cellule_logic::consensus::{NodeIdentity, ProposalId};

    let fixture = Fixture::start(TransportOptions::default(), vec![]).await?;
    let publisher = Publisher::new(peer(2)?).await?;
    let catalog = catalog(&fixture).await?;
    let own = register(&catalog, &peer(1)?, fixture.log.storage_instance()?, 11).await?;
    let caller = register(
        &catalog,
        &publisher.peer,
        publisher.log.storage_instance()?,
        12,
    )
    .await?
    .bind_boot(
        publisher.log.storage_instance()?,
        publisher.peer.process,
        ProposalId::new([31; 16])?,
        crate::peer_probe::PeerProbeSigner::from_secret([61; 32]).public_key_bytes(),
        None,
        TIMEOUT,
    )
    .await?;
    let trust = own.trust_snapshot(TIMEOUT).await?;
    fixture.transport.install_fleet_trust(trust.clone())?;
    let state = fixture.transport.handle.0.clone();
    let route = NodeRoute::new(
        &trust,
        trust.revision(),
        &PhysicalNode {
            identity: NodeIdentity {
                node: publisher.peer.node,
                disk: publisher.peer.disk,
                process: publisher.peer.process,
            },
            storage_instance: publisher.log.storage_instance()?,
        },
        &publisher.peer.label,
        &state.local_physical()?,
        state.auth.source(),
    )?;
    let original = serde_json::to_value(&route)?;
    let mut invalid = Vec::new();
    let mut engine = publisher.log.storage_instance()?.bytes();
    engine[0] ^= 1;
    if engine == [0; 16] {
        engine[1] = 1;
    }
    for (field, value) in [
        ("node", serde_json::json!(vec![91; 16])),
        ("disk", serde_json::json!(vec![92; 16])),
        ("process", serde_json::json!(vec![93; 16])),
        ("storage_instance", serde_json::json!(engine)),
        ("label", serde_json::json!("unregistered-label")),
    ] {
        let mut changed = original.clone();
        changed["source"][field] = value;
        invalid.push((
            format!("source.{field}"),
            serde_json::from_value::<NodeRoute>(changed)?,
        ));
    }
    for (field, value) in [
        ("fleet", serde_json::json!(vec![82; 16])),
        ("catalog", serde_json::json!(vec![83; 32])),
        ("cluster", serde_json::json!(vec![84; 16])),
    ] {
        let mut changed = original.clone();
        changed[field] = value;
        invalid.push((
            field.to_owned(),
            serde_json::from_value::<NodeRoute>(changed)?,
        ));
    }
    let mut requests = fixture
        .transport
        .bind_router_refresh(Budget::new(1024 * 1024, 16))?;
    let checked = async {
        for (name, invalid) in invalid {
            let deadline = state.domain.mono_ms()? + 5000;
            let result = fixture
                .domain
                .run(crate::asyncrt::timeout(
                    Duration::from_millis(100),
                    state.authorize_current_node_inspection(&invalid, deadline),
                ))
                .await??;
            anyhow::ensure!(
                matches!(result, Err(TransportError::Refused)),
                "caller {name} was not refused"
            );
            anyhow::ensure!(
                matches!(requests.try_recv(), Err(mpsc::error::TryRecvError::Empty)),
                "caller {name} requested endpoint discovery"
            );
        }
        change(&catalog, publisher.peer.node, 60, |record| {
            record["state"] = serde_json::json!("Removed");
            record["epoch"] = serde_json::json!(caller.epoch() + 1);
            record["operation"] = serde_json::json!(vec![100; 16]);
        })
        .await?;
        fixture
            .transport
            .install_fleet_trust(own.trust_snapshot(TIMEOUT).await?)?;
        let deadline = state.domain.mono_ms()? + 5000;
        let result = fixture
            .domain
            .run(crate::asyncrt::timeout(
                Duration::from_millis(100),
                state.authorize_current_node_inspection(&route, deadline),
            ))
            .await??;
        anyhow::ensure!(
            matches!(result, Err(TransportError::Refused)),
            "removed caller was not refused"
        );
        anyhow::ensure!(
            matches!(requests.try_recv(), Err(mpsc::error::TryRecvError::Empty)),
            "removed caller requested endpoint discovery"
        );
        Ok::<_, anyhow::Error>(())
    }
    .await;
    drop(requests);
    let publisher_joined = publisher.close().await;
    let joined = fixture.close().await;
    checked?;
    publisher_joined?;
    joined
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rooted_removal_cancels_pools_origins_and_seed_owners() -> anyhow::Result<()> {
    let scope = scope(2)?;
    let fixture = Fixture::start(
        TransportOptions::default(),
        vec![crate::raft::storage::CellGroupBootstrap {
            route: group_route(scope)?,
            member: MemberId::new(1)?,
            voters: (1..=3).map(MemberId::new).collect::<Result<_, _>>()?,
            learners: vec![],
        }],
    )
    .await?;
    let catalog = catalog(&fixture).await?;
    let own = register(&catalog, &peer(1)?, fixture.log.storage_instance()?, 11).await?;
    let publisher = Publisher::new(peer(2)?).await?;
    let third = Publisher::new(peer(3)?).await?;
    register(
        &catalog,
        &publisher.peer,
        publisher.log.storage_instance()?,
        12,
    )
    .await?;
    register(&catalog, &third.peer, third.log.storage_instance()?, 13).await?;
    let first = own.trust_snapshot(TIMEOUT).await?;
    fixture.transport.install_fleet_trust(first.clone())?;
    let view = publisher.view().await?;
    fixture
        .transport
        .accept_node_view(view.clone(), &publisher.peer)?;
    let route = route(&fixture, &scope, false)?;
    fixture.transport.install_physical_group(route.clone())?;
    let query = NamespaceQueryOrigin {
        cluster: scope.cluster,
        namespace: scope.namespace,
        revision: 1,
        peer: publisher.peer.clone(),
    };
    fixture.transport.grant_query_origin(query.clone())?;
    let inspection = NamespaceInspectionOrigin {
        cluster: scope.cluster,
        namespace: scope.namespace,
        revision: 1,
        peer: publisher.peer.clone(),
    };
    fixture
        .transport
        .grant_inspection_origin(inspection.clone())?;
    let state = fixture.transport.handle.0.clone();
    let epoch = state.seed_peer_epoch(&publisher.peer)?;
    let (pool, grant, inspect) = {
        let r = state.registry.lock().unwrap();
        (
            r.pools[&publisher.peer.node].clone(),
            r.origins[&(scope.cluster, scope.namespace, publisher.peer.node)].clone(),
            r.inspection_origins[&(scope.cluster, scope.namespace, publisher.peer.node)].clone(),
        )
    };
    for (i, mode) in [
        FleetNodeState::RestartPending,
        FleetNodeState::ResizePending,
        FleetNodeState::Draining,
        FleetNodeState::Evacuated,
    ]
    .into_iter()
    .enumerate()
    {
        change(&catalog, publisher.peer.node, 20 + i as u8, |record| {
            record["state"] = serde_json::to_value(mode).unwrap();
            record["operation"] = serde_json::json!(vec![100; 16]);
            record["epoch"] = serde_json::json!(2 + i);
        })
        .await?;
        fixture
            .transport
            .install_fleet_trust(own.trust_snapshot(TIMEOUT).await?)?;
        assert!(!*epoch.borrow());
        assert!(!*pool.stop.borrow());
        assert!(!*grant.stop.borrow());
        assert!(!*inspect.stop.borrow());
        assert!(!mode.eligibility().receive_replicas);
    }
    let (entered, started) = oneshot::channel();
    let worker = state.clone();
    let captured = epoch.clone();
    let (done, joined) = oneshot::channel();
    let deadline = state.domain.mono_ms()? + 5000;
    state.spawn(async move {
        let result = worker
            .seed_process_until(&captured, deadline, async {
                let _ = entered.send(());
                std::future::pending::<Result<(), TransportError>>().await
            })
            .await;
        let _ = done.send(result);
    })?;
    started.await?;
    change(&catalog, publisher.peer.node, 30, |record| {
        record["state"] = serde_json::json!("Removed");
        record["epoch"] = serde_json::json!(6);
    })
    .await?;
    fixture
        .transport
        .install_fleet_trust(own.trust_snapshot(TIMEOUT).await?)?;
    assert_eq!(joined.await?, Err(TransportError::StalePeer));
    assert!(
        *epoch.borrow() && *pool.stop.borrow() && *grant.stop.borrow() && *inspect.stop.borrow()
    );
    assert_eq!(
        fixture.transport.accept_node_view(view, &publisher.peer),
        Err(TransportError::Refused)
    );
    assert_eq!(
        fixture.transport.install_physical_group(route),
        Err(TransportError::Refused)
    );
    assert_eq!(
        fixture.transport.grant_query_origin(query),
        Err(TransportError::Refused)
    );
    assert_eq!(
        fixture.transport.grant_inspection_origin(inspection),
        Err(TransportError::Refused)
    );
    assert!(matches!(
        state.seed_peer_epoch(&publisher.peer),
        Err(TransportError::Refused)
    ));
    assert_eq!(
        fixture.transport.install_fleet_trust(first),
        Err(TransportError::StalePeer)
    );
    {
        let r = state.registry.lock().unwrap();
        assert!(!r.pools.contains_key(&publisher.peer.node));
        assert!(
            r.origins[&(scope.cluster, scope.namespace, publisher.peer.node)]
                .peer
                .is_none()
        );
        assert!(
            r.inspection_origins[&(scope.cluster, scope.namespace, publisher.peer.node)]
                .peer
                .is_none()
        );
    }
    fixture.transport.close().await;
    assert_eq!(fixture.transport.usage().tasks, 0);
    assert_eq!(fixture.transport.usage().control_bytes, 0);
    assert_eq!(fixture.transport.usage().data_bytes, 0);
    publisher.close().await?;
    third.close().await?;
    fixture.close().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rooted_boot_refresh_restores_only_retained_routes() -> anyhow::Result<()> {
    let join_key = crate::peer_probe::PeerProbeSigner::generate().public_key_bytes();
    let scope = scope(2)?;
    let fixture = Fixture::start(
        TransportOptions::default(),
        vec![crate::raft::storage::CellGroupBootstrap {
            route: group_route(scope)?,
            member: MemberId::new(1)?,
            voters: (1..=3).map(MemberId::new).collect::<Result<_, _>>()?,
            learners: vec![],
        }],
    )
    .await?;
    let catalog = catalog(&fixture).await?;
    let own = register(&catalog, &peer(1)?, fixture.log.storage_instance()?, 11).await?;
    let mut publisher = Publisher::new(peer(2)?).await?;
    let target = register(
        &catalog,
        &publisher.peer,
        publisher.log.storage_instance()?,
        12,
    )
    .await?
    .bind_boot(
        publisher.log.storage_instance()?,
        publisher.peer.process,
        cellule_logic::consensus::ProposalId::new([21; 16])?,
        join_key,
        None,
        TIMEOUT,
    )
    .await?;
    let third = Publisher::new(peer(3)?).await?;
    register(&catalog, &third.peer, third.log.storage_instance()?, 13).await?;
    fixture
        .transport
        .install_fleet_trust(own.trust_snapshot(TIMEOUT).await?)?;
    let old_view = publisher.view().await?;
    fixture
        .transport
        .accept_node_view(old_view.clone(), &publisher.peer)?;
    // Discovery alone must not create a business connection pool.
    assert!(!fixture
        .transport
        .handle
        .0
        .registry
        .lock()
        .unwrap()
        .pools
        .contains_key(&publisher.peer.node));
    fixture
        .transport
        .install_physical_group(route(&fixture, &scope, false)?)?;
    fixture.transport.grant_query_origin(NamespaceQueryOrigin {
        cluster: scope.cluster,
        namespace: scope.namespace,
        revision: 1,
        peer: publisher.peer.clone(),
    })?;
    let key = (scope.cluster, scope.namespace, publisher.peer.node);
    let state = &fixture.transport.handle.0;
    let targets = fixture.transport.directory_targets()?;
    assert!(targets.contains(&peer(1)?.node));
    assert!(!targets.contains(&publisher.peer.node));
    assert!(targets.contains(&third.peer.node));
    let (old_pool, old_grant) = {
        let registry = state.registry.lock().unwrap();
        (
            registry.pools[&publisher.peer.node].clone(),
            registry.origins[&key].clone(),
        )
    };
    publisher.restart().await?;
    target
        .bind_boot(
            publisher.log.storage_instance()?,
            publisher.peer.process,
            cellule_logic::consensus::ProposalId::new([22; 16])?,
            join_key,
            None,
            TIMEOUT,
        )
        .await?;
    fixture
        .transport
        .install_fleet_trust(own.trust_snapshot(TIMEOUT).await?)?;
    assert!(*old_pool.stop.borrow() && *old_grant.stop.borrow());
    assert!(fixture
        .transport
        .directory_targets()?
        .contains(&publisher.peer.node));
    assert!(!state
        .registry
        .lock()
        .unwrap()
        .pools
        .contains_key(&publisher.peer.node));
    assert_eq!(
        fixture
            .transport
            .accept_node_view(old_view.clone(), old_view.peer()),
        Err(TransportError::Refused)
    );
    fixture
        .transport
        .accept_node_view(publisher.view().await?, &publisher.peer)?;
    assert!(!fixture
        .transport
        .directory_targets()?
        .contains(&publisher.peer.node));
    {
        let registry = state.registry.lock().unwrap();
        let pool = &registry.pools[&publisher.peer.node];
        assert!(!Arc::ptr_eq(pool, &old_pool) && !*pool.stop.borrow());
        assert_eq!(pool.peer, publisher.peer);
        let grant = &registry.origins[&key];
        assert!(!Arc::ptr_eq(grant, &old_grant) && !*grant.stop.borrow());
        assert_eq!(grant.peer.as_ref(), Some(&publisher.peer));
        assert_eq!(grant.revision, old_grant.revision);
        let group = &registry.physical_groups[&scope];
        assert_eq!(group.revision, 1);
        assert_eq!(
            group
                .peers
                .iter()
                .find(|peer| peer.replica.node == publisher.peer.node)
                .unwrap()
                .replica
                .process,
            publisher.peer.process
        );
        assert!(!registry.pools.contains_key(&peer(1)?.node));
    }
    publisher.close().await?;
    third.close().await?;
    fixture.close().await
}
