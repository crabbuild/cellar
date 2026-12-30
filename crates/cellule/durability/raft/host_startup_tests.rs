// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A startup error owns infrastructure until actual file-lock release.
#![allow(clippy::disallowed_methods)]
use super::*;
use crate::raft::hosting::RaftCellsOperator;
use crate::raft::storage_fault as fault;
use crate::raft::{
    catalog::{Catalog, CatalogOptions, InitialMember, NamespaceConfig},
    completion::RuntimeError,
    transport::{GroupRoute as PhysicalRoute, RaftPeer, RaftTransport},
    transport_options::RaftPeerNode,
};
use crate::raft::{
    options::{LogOpenMode, RaftRuntimeOptions, ReplicaLogOptions},
    storage::ReplicaLog,
    transport_options::{RaftTls, TransportOptions},
    version::{VersionKeys, VersionSigningKey},
};
use anyhow::Context as _;
use cellule_logic::{
    cell_group::{CellId, CellRange, GroupHistory, RouteEpoch},
    consensus::*,
};
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::time::Duration;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_preflight_joins_infrastructure_with_retained_handles() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let gate = fault::Gate::new(None);
    let options = ReplicaLogOptions::new(
        root.path().join("raft"),
        NodeId::new([1; 16])?,
        DiskLineage::new([2; 16])?,
        ProcessGeneration::new([3; 16])?,
        LogOpenMode::Create,
    );
    let log = domain
        .run(ReplicaLog::open(
            options.clone(),
            Arc::new(fault::FaultFileSystem { gate: gate.clone() }),
        ))
        .await??;
    let (runtime, events) =
        CellGroupRuntime::start(log.clone(), RaftRuntimeOptions::default()).await?;
    let tls = RaftTls::new(
        vec![include_bytes!("../../transport/tcp/fixtures/ca.der")
            .to_vec()
            .into()],
        vec![include_bytes!("../../transport/tcp/fixtures/server.der")
            .to_vec()
            .into()],
        rustls::pki_types::PrivatePkcs8KeyDer::from(
            include_bytes!("../../transport/tcp/fixtures/key.der").to_vec(),
        )
        .into(),
    )?;
    let transport = RaftTransport::start_shared(
        runtime.clone(),
        Arc::new(crate::peer_auth::PeerAuth::new([8; 32], "startup")?),
        tls,
        tokio::net::TcpListener::bind("127.0.0.1:0").await?,
        tokio::net::TcpListener::bind("127.0.0.1:0").await?,
        tokio::net::TcpListener::bind("127.0.0.1:0").await?,
        TransportOptions::default(),
    )
    .await?;
    let service = crate::daemon::NodeRaftService {
        log: log.clone(),
        runtime: runtime.clone(),
        events,
        transport: transport.clone(),
    };
    let release = gate.arm(fault::HOLD_LOCK_DROP);
    let mut startup = Box::pin(domain.run(start(
        service,
        Prepared {
            namespaces: vec![],
            groups: vec![],
            peers: vec![],
            query_origins: vec![],
            command_origins: vec![],
            isolated_peers: None,
        },
        root.path().join("cells"),
        test_support::host_options(),
        test_support::limits(),
        VersionKeys::new(
            VersionSigningKey::new([31; 32], u64::MAX)?,
            vec![],
            Duration::from_secs(86400),
        )?,
        None,
    )));
    let early = tokio::time::timeout(Duration::from_millis(30), &mut startup).await;
    let returned_early = early.is_ok();
    if !returned_early {
        let waiting = futures_util::future::select(Box::pin(gate.entered.notified()), &mut startup);
        match tokio::time::timeout(Duration::from_secs(5), waiting)
            .await
            .context("wait for startup lock-drop gate")?
        {
            futures_util::future::Either::Left(_) => (),
            futures_util::future::Either::Right(_) => {
                anyhow::bail!("startup settled while lock drop was held")
            }
        }
    }
    drop(release);
    let result = match early {
        Ok(result) => result,
        Err(_) => tokio::time::timeout(Duration::from_secs(5), startup)
            .await
            .context("wait for failed startup after lock release")?,
    }?;
    let admission_closed = matches!(
        log.storage_instance(),
        Err(crate::raft::storage::LogError::Closed)
    );
    if !returned_early {
        // This is deliberately before cleanup through the retained handles.
        let mut resumed = options;
        resumed.mode = LogOpenMode::Resume;
        resumed.process = ProcessGeneration::new([9; 16])?;
        let reopened = domain
            .run(ReplicaLog::open(
                resumed,
                Arc::new(cellule_ltx::DirectFileSystem),
            ))
            .await??;
        reopened.close().await?;
    }
    let _ = runtime.close().await;
    transport.close().await;
    log.close().await?;
    domain.shutdown().await;
    assert!(
        result.is_err(),
        "empty registration unexpectedly started a host"
    );
    assert!(
        !returned_early,
        "failed startup returned while its infrastructure still owned storage"
    );
    assert!(
        admission_closed,
        "failed startup left retained storage handles admitted"
    );
    Ok(())
}

#[allow(dead_code)]
#[path = "../../tests/support/raft_catalog_fault.rs"]
mod catalog_fault;

pub(super) struct StartupNode {
    pub(super) root: tempfile::TempDir,
    pub(super) domain: crate::asyncrt::ExecutionDomain,
    pub(super) log: ReplicaLog,
    runtime: CellGroupRuntime,
    events: Option<CellGroupRuntimeEvents>,
    transport: RaftTransport,
}

impl StartupNode {
    pub(super) async fn open(id: u8) -> anyhow::Result<Self> {
        let root = tempfile::tempdir()?;
        let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
        let log = domain
            .run(ReplicaLog::open(
                ReplicaLogOptions::new(
                    root.path().join("raft"),
                    NodeId::new([id; 16])?,
                    DiskLineage::new([id + 1; 16])?,
                    ProcessGeneration::new([id + 2; 16])?,
                    LogOpenMode::Create,
                ),
                Arc::new(cellule_ltx::DirectFileSystem),
            ))
            .await??;
        let (runtime, events) = CellGroupRuntime::start(
            log.clone(),
            RaftRuntimeOptions {
                max_requests: 1,
                max_events: 1,
                tick_interval_ms: None,
                ..Default::default()
            },
        )
        .await?;
        let tls = RaftTls::new(
            vec![include_bytes!("../../transport/tcp/fixtures/ca.der")
                .to_vec()
                .into()],
            vec![include_bytes!("../../transport/tcp/fixtures/server.der")
                .to_vec()
                .into()],
            rustls::pki_types::PrivatePkcs8KeyDer::from(
                include_bytes!("../../transport/tcp/fixtures/key.der").to_vec(),
            )
            .into(),
        )?;
        let transport = RaftTransport::start_shared(
            runtime.clone(),
            Arc::new(crate::peer_auth::PeerAuth::new(
                [8; 32],
                format!("node-{id}"),
            )?),
            tls,
            tokio::net::TcpListener::bind("127.0.0.1:0").await?,
            tokio::net::TcpListener::bind("127.0.0.1:0").await?,
            tokio::net::TcpListener::bind("127.0.0.1:0").await?,
            TransportOptions::default(),
        )
        .await?;
        Ok(Self {
            root,
            domain,
            log,
            runtime,
            events: Some(events),
            transport,
        })
    }

    pub(super) fn peer(&self) -> RaftPeerNode {
        let limits = self.log.limits();
        RaftPeerNode {
            node: limits.node,
            disk: limits.disk,
            process: limits.process,
            label: format!("node-{}", limits.node.bytes()[0]),
            server_name: "localhost".into(),
            control_address: self.transport.control_address(),
            data_address: self.transport.data_address(),
            query_address: self.transport.query_address(),
        }
    }

    pub(super) fn service(&mut self) -> crate::daemon::NodeRaftService {
        crate::daemon::NodeRaftService {
            log: self.log.clone(),
            runtime: self.runtime.clone(),
            events: self.events.take().unwrap(),
            transport: self.transport.clone(),
        }
    }

    pub(super) async fn close(self) -> anyhow::Result<()> {
        self.transport.close().await;
        let _ = self.runtime.close().await;
        self.log.close().await?;
        self.domain.shutdown().await;
        Ok(())
    }
}

struct ReleaseClaim(Arc<catalog_fault::Store>);

impl Drop for ReleaseClaim {
    fn drop(&mut self) {
        self.0.claim_hang.store(false, Ordering::Release);
        self.0.claim_resume.notify_waiters();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peer_traffic_waits_until_all_local_groups_attach() -> anyhow::Result<()> {
    use super::super::transport::TransportError;
    use ::raft::prelude::{Message, MessageType};
    let mut local = StartupNode::open(1).await?;
    let remote = StartupNode::open(2).await?;
    let third = StartupNode::open(3).await?;
    let peers = BTreeMap::from_iter(
        [local.peer(), remote.peer(), third.peer()]
            .into_iter()
            .map(|p| (p.node, p)),
    );
    let store = Arc::new(catalog_fault::Store::default());
    let catalog = Catalog::new(store.clone(), CatalogOptions::default())?;
    let class =
        Arc::new(RaftClass::new("Counter", 1, [7; 32])?.query("Get", [8; 32], |_, _| Ok(vec![]))?);
    let namespace = catalog
        .open_namespace(NamespaceConfig::new(
            ClusterId::new([1; 16])?,
            NamespaceId::new([2; 16])?,
            cellule_logic::NamespaceMode::Raft,
            class.schema_digest(),
        ))
        .await?;
    let directory = RangeDirectory::new(namespace.clone(), DirectoryLimits::default())?;
    let key = crate::application::consensus::cell_routing_key(
        namespace.config().namespace,
        &CellId::new("Counter:startup-boundary").map_err(|_| anyhow::anyhow!("cell id"))?,
    );
    let (a, b) = CellRange::all()
        .split(key)
        .map_err(|_| anyhow::anyhow!("ranges"))?;
    let mut requests = Vec::new();
    for (id, range) in [(1, a), (2, b)] {
        let request = directory.prepare_group_birth(CellGroupBirthSpec {
            history: GroupHistory {
                cluster: namespace.config().cluster,
                namespace: namespace.config().namespace,
                group: GroupId::new([id; 16])?,
                incarnation: IncarnationId::new([9; 16])?,
            },
            range,
            epoch: RouteEpoch::new(1).map_err(|_| anyhow::anyhow!("epoch"))?,
            creation: ProposalId::new([id; 16])?,
            voters: (1..=3)
                .map(|member| {
                    Ok(InitialMember {
                        member: MemberId::new(member)?,
                        node: NodeId::new([member as u8; 16])?,
                    })
                })
                .collect::<anyhow::Result<_>>()?,
            learners: vec![],
        })?;
        local
            .domain
            .run(directory.reserve_group_birth(&request))
            .await??;
        requests.push(request);
    }
    let initialization = directory.prepare_initialization(
        ProposalId::new([33; 16])?,
        &requests
            .iter()
            .map(|r| r.route().clone())
            .collect::<Vec<_>>(),
    )?;
    local
        .domain
        .run(directory.publish(&initialization))
        .await??;
    let mut births = Vec::new();
    for request in requests {
        births.push(
            local
                .domain
                .run(directory.materialize_selected_history(request.route().history))
                .await??,
        );
    }
    let first = births[0].route().history;
    let second = births[1].route().history;
    let assignment = |birth: &CellGroupBirth| -> anyhow::Result<Assignment> {
        Ok(Assignment {
            namespace: 0,
            placement: RaftGroupPlacement::Replica,
            pending_transfer_archive: false,
            sealed_transfer_source: false,
            birth: birth.clone(),
            transport: PhysicalRoute {
                scope: birth.route().history,
                schema_digest: birth.route().schema_digest,
                revision: birth.route().epoch.get(),
                peers: birth
                    .voters()
                    .iter()
                    .map(|member| {
                        let peer = &peers[&member.node];
                        RaftPeer {
                            replica: ReplicaIdentity {
                                scope: birth.route().history,
                                member: member.member,
                                node: peer.node,
                                disk: peer.disk,
                                process: peer.process,
                            },
                            label: peer.label.clone(),
                            server_name: peer.server_name.clone(),
                            control_address: peer.control_address,
                            data_address: peer.data_address,
                            query_address: peer.query_address,
                        }
                    })
                    .collect(),
            },
        })
    };
    let mut remote = remote;
    let remote_prepared = Prepared {
        namespaces: vec![Namespace {
            directory: directory.clone(),
            class: class.clone(),
        }],
        groups: vec![assignment(&births[0])?],
        peers: peers.values().cloned().collect(),
        query_origins: vec![],
        command_origins: vec![],
        isolated_peers: None,
    };
    let remote_service = remote.service();
    let remote_host = remote
        .domain
        .run(start(
            remote_service,
            remote_prepared,
            remote.root.path().join("cells"),
            test_support::host_options(),
            test_support::limits(),
            VersionKeys::new(
                VersionSigningKey::new([31; 32], u64::MAX)?,
                vec![],
                Duration::from_secs(86400),
            )?,
            None,
        ))
        .await??;
    // Hold the second local member's permanent claim after the first member
    // has attached. Its real peer keeps sending while no host drains events.
    store.hold_nth_claim.store(2, Ordering::Release);
    store.claim_hang.store(true, Ordering::Release);
    let release = ReleaseClaim(store.clone());
    let registrations = Prepared {
        namespaces: vec![Namespace {
            directory: directory.clone(),
            class: class.clone(),
        }],
        groups: births
            .iter()
            .map(assignment)
            .collect::<anyhow::Result<_>>()?,
        peers: peers.into_values().collect(),
        query_origins: vec![],
        command_origins: vec![],
        isolated_peers: None,
    };
    let service = local.service();
    let directory = local.root.path().join("cells");
    let domain = local.log.domain();
    let startup = tokio::spawn(async move {
        domain
            .run(start(
                service,
                registrations,
                directory,
                test_support::host_options(),
                test_support::limits(),
                VersionKeys::new(
                    VersionSigningKey::new([31; 32], u64::MAX)?,
                    vec![],
                    Duration::from_secs(86400),
                )?,
                None,
            ))
            .await?
    });
    let observed = async {
        tokio::time::timeout(Duration::from_secs(5), store.claim_waiting.notified()).await?;
        let mut responses = Vec::new();
        for _ in 0..16 {
            let mut message = Message {
                from: 2,
                to: 1,
                term: 1,
                ..Default::default()
            };
            message.set_msg_type(MessageType::MsgHeartbeat);
            responses.push(
                tokio::time::timeout(
                    Duration::from_secs(3),
                    remote
                        .transport
                        .submit_physical(&first, message)?
                        .accepted(),
                )
                .await?,
            );
        }
        Ok::<_, anyhow::Error>(responses)
    }
    .await;
    drop(release);
    let started = tokio::time::timeout(Duration::from_secs(10), startup).await??;
    let result = async {
        let responses = observed?;
        anyhow::ensure!(
            responses
                .iter()
                .all(|response| matches!(response, Err(TransportError::UnknownGroup))),
            "peer traffic entered an incomplete host: {responses:?}"
        );
        let host = started
            .as_ref()
            .map_err(|error| anyhow::anyhow!("startup failed: {error:#}"))?;
        for scope in [&first, &second] {
            anyhow::ensure!(RaftCellsOperator::new(host).group(*scope).is_ok());
            // The active host's background inspection shares this fixture's
            // single request slot. Read-only overload is temporary contention,
            // not evidence that startup failed to attach the group.
            tokio::time::timeout(Duration::from_secs(3), async {
                loop {
                    match local.runtime.status(*scope).await {
                        Err(RuntimeError::Overloaded) => {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                        result => return result,
                    }
                }
            })
            .await
            .with_context(|| format!("startup status deadline for {:?}", scope.group))?
            .with_context(|| format!("inspect attached startup group {:?}", scope.group))?;
        }
        let mut message = Message {
            from: 2,
            to: 1,
            term: 1,
            ..Default::default()
        };
        message.set_msg_type(MessageType::MsgHeartbeat);
        tokio::time::timeout(Duration::from_secs(3), async {
            // The active host's one-item runtime queue also serves inspection.
            // Retry only explicit refusal and still require successful admission.
            loop {
                let result = match remote.transport.submit_physical(&first, message.clone()) {
                    Ok(delivery) => delivery.accepted().await,
                    Err(error) => Err(error),
                };
                match result {
                    Err(TransportError::Overloaded) => {
                        tokio::time::sleep(Duration::from_millis(10)).await
                    }
                    result => return result,
                }
            }
        })
        .await??;
        Ok::<_, anyhow::Error>(())
    }
    .await;
    if let Ok(host) = started {
        RaftCellsOperator::new(&host).close().await?;
    }
    RaftCellsOperator::new(&remote_host).close().await?;
    remote.close().await?;
    third.close().await?;
    local.close().await?;
    result
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_startup_refusal_joins_control_services_before_storage_close() -> anyhow::Result<()> {
    use crate::application::consensus::group_client::ControlServiceKind;
    let mut node = StartupNode::open(1).await?;
    let class = Arc::new(RaftClass::new("StartupOnly", 1, [65; 32])?);
    let catalog = Catalog::new(
        Arc::new(object_store::memory::InMemory::new()),
        Default::default(),
    )?;
    let namespace = node
        .domain
        .run(catalog.open_namespace(NamespaceConfig::new(
            ClusterId::new([1; 16])?,
            NamespaceId::new([2; 16])?,
            cellule_logic::NamespaceMode::Raft,
            class.schema_digest(),
        )))
        .await??;
    let prepared = Prepared {
        namespaces: vec![Namespace {
            directory: RangeDirectory::new(namespace, Default::default())?,
            class,
        }],
        peers: vec![node.peer()],
        groups: vec![],
        query_origins: vec![],
        command_origins: vec![],
        isolated_peers: None,
    };
    let options = test_support::host_options();
    let capacity = options.max_control_bytes;
    let input = node.service();
    let host = node
        .domain
        .run(start(
            input,
            prepared,
            node.root.path().join("cells"),
            options,
            test_support::limits(),
            VersionKeys::new(
                VersionSigningKey::new([31; 32], u64::MAX)?,
                vec![],
                Duration::from_secs(86400),
            )?,
            None,
        ))
        .await??;
    // Reproduce late registration refusal after another control worker entered.
    // The node's existing bank and worker lifecycle supply the real boundary.
    let lease = host.register_control_service(ControlServiceKind::Directory, capacity)?;
    let mut stop = lease.stop_receiver();
    let (entered, stopped) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    node.log
        .domain()
        .spawn_cleanup(async move {
            let _lease = lease;
            let _ = stop.changed().await;
            let _ = entered.send(());
            let _ = released.await;
        })?
        .detach();
    assert!(matches!(
        host.register_control_service(ControlServiceKind::Recovery, 4096),
        Err(crate::raft::fleet_catalog::FleetCatalogError::Overloaded)
    ));
    let mut startup = Startup {
        service: Some(Infrastructure {
            log: node.log.clone(),
            runtime: node.runtime.clone(),
            transport: node.transport.clone(),
        }),
        public: Some(host),
        sql: None,
        controller: None,
    };
    let mut closing = startup.cleanup()?.context("owned cleanup task")?;
    tokio::time::timeout(Duration::from_secs(5), stopped).await??;
    assert!(
        tokio::time::timeout(Duration::from_millis(30), &mut closing)
            .await
            .is_err(),
        "startup error returned before its entered control work joined"
    );
    let _ = release.send(());
    tokio::time::timeout(Duration::from_secs(5), closing).await??;
    assert!(matches!(
        node.log.storage_instance(),
        Err(crate::raft::storage::LogError::Closed)
    ));
    let mut options = node.log.limits().clone();
    options.mode = LogOpenMode::Resume;
    options.process = ProcessGeneration::new([9; 16])?;
    let resumed = node
        .domain
        .run(ReplicaLog::open(
            options,
            Arc::new(cellule_ltx::DirectFileSystem),
        ))
        .await??;
    resumed.close().await?;
    node.close().await
}
