// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Managed boot, cold capacity and retained-group qualification over embedded Nodes.
//! Deployment bounds use fixture attestations; the full lifecycle gate is separate.
#![allow(clippy::disallowed_methods)]
use anyhow::{ensure, Context as _, Result};
use cellule::raft::hosting::{
    FleetBootBinding, FleetCatalogError, FleetStopRequest, LogOpenMode, NodeRaft,
    NodeRaftListeners, RaftCellsOperator,
};
use cellule::sdk::{consensus::*, *};
use managed_fixture::{fault, request, start_node, Fixture, TIMEOUT};
use std::{
    path::Path,
    sync::{atomic::Ordering, Arc},
    time::Duration,
};

#[path = "support/raft_catalog_fault.rs"]
pub mod catalog_fault;

#[path = "support/raft_storage_fault.rs"]
pub mod storage_fault;

#[path = "support/cell_group_managed_fixture.rs"]
pub mod managed_fixture;

#[path = "support/cell_group_managed_bootstrap.rs"]
mod bootstrap;
#[path = "support/cell_group_managed_group_endpoint.rs"]
mod group_endpoint;
#[path = "support/cell_group_managed_inspection_catchup.rs"]
mod inspection_catchup;
#[path = "support/cell_group_managed_inspection_endpoint.rs"]
mod inspection_endpoint;
#[path = "support/cell_group_managed_fleet_inspection.rs"]
mod inspection_group;
#[path = "support/cell_group_managed_peer_restart.rs"]
mod peer_restart;
#[path = "support/cell_group_managed_registry.rs"]
mod registry;
#[path = "support/cell_group_rustfs.rs"]
#[allow(dead_code)]
mod rustfs;
#[path = "support/cell_group_managed_shutdown.rs"]
mod shutdown;
#[path = "support/cell_group_managed_shutdown_retirement.rs"]
mod shutdown_retirement;

async fn stopped(node: Node, service: &RaftCells) -> Result<()> {
    ensure!(matches!(
        node.shutdown(ShutdownMode::Preserve).await?,
        NodeOutcome::Stopped(_)
    ));
    let report = RaftCellsOperator::new(service).close().await?;
    ensure!(
        report.groups_total == 0
            && report.mutation_outcomes == MutationOutcomes::NoUnresolvedLocalProducers
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retained_boot_avoids_another_nodes_advertised_port() -> Result<()> {
    for rooted in [false, true] {
        peer_restart::run(rooted).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_boot_retained_restart_and_exact_stop_owner() -> Result<()> {
    for rooted in [false, true] {
        let f = Fixture::new(rooted).await?;
        let root = tempfile::tempdir()?;
        let mut previous: Option<FleetBootBinding> = None;
        for generation in [24, 25] {
            let node = start_node(root.path(), f.application.clone(), &f.spec.label).await?;
            let (config, services) = f
                .config(
                    &node,
                    if previous.is_none() {
                        LogOpenMode::Create
                    } else {
                        LogOpenMode::Resume
                    },
                    generation,
                )
                .await?;
            let host = NodeRaft::new(&node)
                .start_raft_cells(config, services)
                .await?;
            let view = RaftCellsOperator::new(&host).observe_node(TIMEOUT).await?;
            let boot = view.fleet_boot.context("synced boot")?;
            ensure!(view.node.groups == 0 && view.declared_namespaces == 1);
            ensure!(boot.process == [generation; 16] && boot.node == f.spec.node.bytes());
            if let Some(old) = &previous {
                ensure!(
                    boot.engine == old.engine
                        && boot.epoch > old.epoch
                        && boot.boot != old.boot
                        && boot.join_key != old.join_key
                );
            }
            let mut foreign = boot.clone();
            foreign.process = [99; 16];
            let request: FleetStopRequest = serde_json::from_value(
                serde_json::json!({"selector":{"purpose":"maintenance","boot":foreign,"epoch":boot.epoch+1,"operation":vec![41;16],"finalization":vec![42;16],"request":vec![43;16]},"action":"stop"}),
            )?;
            ensure!(
                matches!(
                    NodeRaft::new(&node)
                        .request_fleet_stop(request, TIMEOUT)
                        .await,
                    Err(FleetCatalogError::Conflict)
                ),
                "Node must install the exact managed stop reporter"
            );
            stopped(node, &host).await?;
            if previous.is_none() {
                let blank = tempfile::tempdir()?;
                let candidate =
                    start_node(blank.path(), f.application.clone(), &f.spec.label).await?;
                let (config, services) = f.config(&candidate, LogOpenMode::Create, 26).await?;
                let before = f.catalog.read(TIMEOUT).await?.revision();
                ensure!(
                    NodeRaft::new(&candidate)
                        .start_raft_cells(config, services)
                        .await
                        .is_err(),
                    "recreated managed engine accepted the pinned disk identity"
                );
                ensure!(
                    f.catalog.read(TIMEOUT).await?.revision() == before,
                    "invalid engine consumed a rooted boot"
                );
                candidate.shutdown(ShutdownMode::Preserve).await?;
            }
            previous = Some(boot);
        }
        f.domain.shutdown().await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_declaration_mismatch_refuses_before_boot_claim() -> Result<()> {
    let f = Fixture::new(false).await?;
    let root = tempfile::tempdir()?;
    let node = start_node(root.path(), f.application.clone(), &f.spec.label).await?;
    let (mut config, services) = f.config(&node, LogOpenMode::Create, 24).await?;
    config.namespaces[0].namespace.schema_digest = [82; 32];
    let before = f.catalog.read(TIMEOUT).await?.revision();
    ensure!(NodeRaft::new(&node)
        .start_raft_cells(config, services)
        .await
        .is_err());
    ensure!(f.catalog.read(TIMEOUT).await?.revision() == before);
    node.shutdown(ShutdownMode::Preserve).await?;
    f.domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_directory_shutdown_joins_entered_root_refresh() -> Result<()> {
    let f = Fixture::new(false).await?;
    let root = tempfile::tempdir()?;
    let node = start_node(root.path(), f.application.clone(), &f.spec.label).await?;
    let (config, services) = f.config(&node, LogOpenMode::Create, 24).await?;
    let host = NodeRaft::new(&node)
        .start_raft_cells(config, services)
        .await?;
    // No application traffic drives discovery. A rooted node-table change must
    // be installed by the independently timed directory reader.
    let mut peer = f.spec.clone();
    peer.node = NodeId::new([5; 16])?;
    peer.disk = DiskLineage::new([15; 16])?;
    peer.physical_host = IncarnationId::new([91; 16])?;
    peer.label = "managed-other".into();
    let cut = f.catalog.read(TIMEOUT).await?;
    let cut = f
        .catalog
        .register_node(&cut, &request(3, cut.revision()), &peer, TIMEOUT)
        .await?
        .snapshot;
    tokio::time::timeout(TIMEOUT, async {
        while RaftCellsOperator::new(&host)
            .observe_node(TIMEOUT)
            .await?
            .fleet_trust_revision
            .is_none_or(|revision| revision < cut.revision())
        {
            tokio::task::yield_now().await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    f.store.fleet_read_hang.store(true, Ordering::Release);
    f.store.hold_fleet_reads.store(true, Ordering::Release);
    tokio::time::timeout(TIMEOUT, async {
        while f.store.active_fleet_reads.load(Ordering::Acquire) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    let mut closing = Box::pin(node.shutdown(ShutdownMode::Preserve));
    ensure!(
        tokio::time::timeout(Duration::from_millis(30), &mut closing)
            .await
            .is_err(),
        "shutdown dropped entered directory work"
    );
    ensure!(f.store.active_fleet_reads.load(Ordering::Acquire) > 0);
    f.store.hold_fleet_reads.store(false, Ordering::Release);
    f.store.fleet_read_hang.store(false, Ordering::Release);
    f.store.fleet_read_resume.notify_waiters();
    tokio::time::timeout(TIMEOUT, closing).await??;
    ensure!(f.store.active_fleet_reads.load(Ordering::Acquire) == 0);
    ensure!(RaftCellsOperator::new(&host).close().await?.groups_total == 0);
    f.domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_directory_preserves_explicit_advertised_endpoints() -> Result<()> {
    let f = Fixture::new(false).await?;
    let root = tempfile::tempdir()?;
    let node = start_node(root.path(), f.application.clone(), &f.spec.label).await?;
    let (mut config, mut services) = f.config(&node, LogOpenMode::Create, 24).await?;
    let listeners = NodeRaftListeners {
        control: tokio::net::TcpListener::bind("0.0.0.0:0").await?,
        data: tokio::net::TcpListener::bind("0.0.0.0:0").await?,
        query: tokio::net::TcpListener::bind("0.0.0.0:0").await?,
    };
    let advertised = |bound: std::net::SocketAddr| {
        std::net::SocketAddr::new(std::net::Ipv4Addr::LOCALHOST.into(), bound.port())
    };
    let peer = &mut config.peers[0];
    peer.control_address = advertised(listeners.control.local_addr()?);
    peer.data_address = advertised(listeners.data.local_addr()?);
    peer.query_address = advertised(listeners.query.local_addr()?);
    ensure!(peer.control_address != listeners.control.local_addr()?);
    services.listeners = listeners;
    let host = NodeRaft::new(&node)
        .start_raft_cells(config, services)
        .await?;
    ensure!(RaftCellsOperator::new(&host)
        .observe_node(TIMEOUT)
        .await?
        .fleet_boot
        .is_some());
    stopped(node, &host).await?;
    f.domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_owner_mismatch_refuses_before_boot_claim() -> Result<()> {
    for wrong_node in [true, false] {
        let f = Fixture::new(false).await?;
        let root = tempfile::tempdir()?;
        let node = start_node(root.path(), f.application.clone(), &f.spec.label).await?;
        let (mut config, services) = f.config(&node, LogOpenMode::Create, 24).await?;
        if wrong_node {
            let other = NodeId::new([5; 16])?;
            let disk = DiskLineage::new([15; 16])?;
            config.infrastructure.log.node = other;
            config.infrastructure.log.disk = disk;
            config.peers[0].node = other;
            config.peers[0].disk = disk;
        } else {
            config.peers[0].server_name = "other.example".into();
        }
        let before = f.catalog.read(TIMEOUT).await?.revision();
        ensure!(NodeRaft::new(&node)
            .start_raft_cells(config, services)
            .await
            .is_err());
        ensure!(
            f.catalog.read(TIMEOUT).await?.revision() == before,
            "invalid managed owner consumed a rooted boot (wrong_node={wrong_node})"
        );
        node.shutdown(ShutdownMode::Preserve).await?;
        f.domain.shutdown().await;
    }
    Ok(())
}

type DiscoveryIssuer = rcgen::CertifiedIssuer<'static, rcgen::KeyPair>;

fn discovery_issuer() -> Result<DiscoveryIssuer> {
    let mut params = rcgen::CertificateParams::new(Vec::<String>::new())?;
    params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    Ok(DiscoveryIssuer::self_signed(
        params,
        rcgen::KeyPair::generate()?,
    )?)
}

async fn enable_foca(
    host: &mut cellule::raft::hosting::RaftHostOptions,
    issuer: &DiscoveryIssuer,
) -> Result<std::net::SocketAddr> {
    let key = rcgen::KeyPair::generate()?;
    let cert = rcgen::CertificateParams::new(vec!["localhost".into()])?.signed_by(&key, issuer)?;
    let listen = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await?
        .local_addr()?;
    host.targeted_directory = true;
    host.max_control_bytes = 32 * 1024 * 1024;
    host.foca = Some(cellule::raft::hosting::RaftFocaOptions::new(
        listen,
        listen,
        vec![issuer.der().clone()],
        vec![cert.der().clone()],
        rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
    )?);
    Ok(listen)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn targeted_standby_does_not_sweep_unassigned_hosts() -> Result<()> {
    use cellule::raft::verification::{FleetChange, FleetMutation, FleetTable};

    let f = Fixture::new(false).await?;
    for n in 40u8..56 {
        let mut peer = f.spec.clone();
        peer.node = NodeId::new([n; 16])?;
        peer.disk = DiskLineage::new([n; 16])?;
        peer.physical_host = IncarnationId::new([n; 16])?;
        peer.storage_instance = Some(EngineInstanceId::new([n; 16])?);
        peer.label = format!("standby-{n}");
        let cut = f.catalog.read(TIMEOUT).await?;
        f.catalog
            .register_node(&cut, &request(n, cut.revision()), &peer, TIMEOUT)
            .await?;
    }
    let root = tempfile::tempdir()?;
    let node = start_node(root.path(), f.application.clone(), &f.spec.label).await?;
    let (mut config, services) = f.config(&node, LogOpenMode::Create, 24).await?;
    config.infrastructure.transport.max_peers = 4;
    let issuer = discovery_issuer()?;
    let listen = enable_foca(&mut config.host, &issuer).await?;
    let (options, rotator) = config.host.foca.take().unwrap().with_rotation();
    config.host.foca = Some(options);
    config.host.node_directory.as_mut().unwrap().poll_ms = 60_000;
    *f.store.observed_views.lock().unwrap() = Some(Default::default());
    let host = NodeRaft::new(&node)
        .start_raft_cells(config, services)
        .await?;
    let view = RaftCellsOperator::new(&host).observe_node(TIMEOUT).await?;
    ensure!(view.node.groups == 0 && view.fleet_boot.is_some());
    let before = f.catalog.read(TIMEOUT).await?.revision();
    for name in ["wrong.invalid", "localhost"] {
        let key = rcgen::KeyPair::generate()?;
        let cert = rcgen::CertificateParams::new(vec![name.into()])?.signed_by(&key, &issuer)?;
        let rotated = tokio::time::timeout(
            TIMEOUT,
            rotator.rotate(
                vec![issuer.der().clone()],
                vec![cert.der().clone()],
                rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
            ),
        )
        .await?;
        if name != "localhost" {
            ensure!(rotated.is_err());
            ensure!(f.catalog.read(TIMEOUT).await?.revision() == before);
            continue;
        }
        ensure!(rotated? == 2);
        let mut roots = rustls::RootCertStore::empty();
        roots.add(issuer.der().clone())?;
        let mut client = rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_root_certificates(roots)
        .with_client_auth_cert(
            vec![cert.der().clone()],
            rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
        )?;
        client.alpn_protocols = vec![b"cellule-foca-1".to_vec()];
        let tcp = tokio::net::TcpStream::connect(listen).await?;
        let stream = tokio::time::timeout(
            TIMEOUT,
            tokio_rustls::TlsConnector::from(std::sync::Arc::new(client))
                .connect(rustls::pki_types::ServerName::try_from("localhost")?, tcp),
        )
        .await??;
        ensure!(stream.get_ref().1.peer_certificates().unwrap()[0] == *cert.der());
    }
    let after = RaftCellsOperator::new(&host).observe_node(TIMEOUT).await?;
    ensure!(view.fleet_boot == after.fleet_boot && after.node.groups == 0);
    ensure!(f.catalog.read(TIMEOUT).await?.revision() == before + 1);
    let socket = tokio::net::TcpStream::connect(listen).await?;
    // A pending handshake and a long directory interval must not prevent
    // trust from advancing on an otherwise idle standby.
    let mut peer = f.spec.clone();
    peer.node = NodeId::new([56; 16])?;
    peer.disk = DiskLineage::new([56; 16])?;
    peer.physical_host = IncarnationId::new([56; 16])?;
    peer.label = "standby-56".into();
    let cut = f.catalog.read(TIMEOUT).await?;
    let registered = f
        .catalog
        .register_node(&cut, &request(56, cut.revision()), &peer, TIMEOUT)
        .await?;
    tokio::time::timeout(TIMEOUT, async {
        while RaftCellsOperator::new(&host)
            .observe_node(TIMEOUT)
            .await?
            .fleet_trust_revision
            .is_none_or(|revision| revision < registered.snapshot.revision())
        {
            tokio::task::yield_now().await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    // A head-only advance reuses the roster but must still be visible to
    // peers using the new revision as their inspection floor.
    let change = FleetMutation {
        id: [57; 16],
        operation: [100; 16],
        principal: "managed-test".into(),
        expected_revision: registered.snapshot.revision(),
        changes: vec![FleetChange {
            table: FleetTable::Operations,
            key: "standby-test".into(),
            value: Some(vec![1]),
        }],
    };
    let next = f
        .catalog
        .commit(&registered.snapshot, &change, TIMEOUT)
        .await?;
    managed_fixture::inspect_current(&host, f.spec.node, next.snapshot.revision()).await?;
    stopped(node, &host).await?;
    f.domain.shutdown().await;
    drop(socket);
    drop(tokio::net::TcpListener::bind(listen).await?);
    let views = f.store.observed_views.lock().unwrap().take().unwrap();
    ensure!(views.len() == 1, "unexpected process views: {views:?}");
    let own = format!("/nodes/{}/view", hex::encode(f.spec.node.bytes()));
    ensure!(views.iter().all(|key| key.ends_with(&own)));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn targeted_standby_inspects_more_hosts_than_its_pool_limit() -> Result<()> {
    let first = Fixture::new(false).await?;
    let peers = [
        managed_fixture::peer_fixture(&first, 5).await?,
        managed_fixture::peer_fixture(&first, 6).await?,
    ];
    let mut owners = Vec::new();
    for (index, fixture) in std::iter::once(&first).chain(&peers).enumerate() {
        let root = tempfile::tempdir()?;
        let node = start_node(
            root.path(),
            fixture.application.clone(),
            &fixture.spec.label,
        )
        .await?;
        let (mut config, services) = fixture
            .config(&node, LogOpenMode::Create, 24 + index as u8)
            .await?;
        config.host.targeted_directory = true;
        config.infrastructure.transport.max_peers = 1;
        let cells = NodeRaft::new(&node)
            .start_raft_cells(config, services)
            .await?;
        owners.push((node, cells, root));
    }
    let cut = first.catalog.read(TIMEOUT).await?;
    let result = async {
        for peer in peers.iter().chain(peers.iter().rev()) {
            managed_fixture::inspect_current(&owners[0].1, peer.spec.node, cut.revision()).await?;
        }
        Ok(())
    }
    .await;
    for (node, cells, _root) in owners {
        stopped(node, &cells).await?;
    }
    first.domain.shutdown().await;
    result
}
