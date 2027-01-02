// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The discovery identity is separate from this ordinary Fleet node's lease.
//! The node drain must nevertheless include work admitted over named RPC.
use super::{order, wait, Fixture, InventoryRegistration, InventoryService, Platform, TIMEOUT};
use anyhow::{ensure, Result};
use cellule::{asyncrt, bucket::Bucket, sdk::*};
use std::{
    path::Path,
    sync::{atomic::Ordering, Arc},
    time::Duration,
};

#[path = "../../../../tools/qualification/durable_bucket.rs"]
mod durable_bucket;
#[allow(dead_code)]
#[path = "html.rs"]
mod fixture;
// The shared native_node fixture uses a host timer before a node exists.
#[allow(dead_code, clippy::disallowed_methods)]
#[path = "node_fixture.rs"]
mod node_fixture;
#[path = "raft_service_reads.rs"]
mod reads;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fleet_node_drains_admitted_rpc_and_retires_registration() -> Result<()> {
    let f = Fixture::new().await?;
    let hosts = Platform::new()?;
    let orders = Box::pin(hosts.caller(&f)).await?;
    let core = node_fixture::Executor::new("service-node")?;
    let root = hosts.root.path();
    let bucket = durable_bucket::open(root, &["inventory"])?;
    let (config, services) =
        node_fixture::inputs("inventory", &root.join("node"), &core, Some(bucket), 0).await?;
    let apps = CompiledApplications::default().register("embedded-node", "test", || {
        Ok(Arc::new(Registry::new(|_, _| {
            Box::pin(async { Ok(Output::Done) })
        })))
    })?;
    let node = Box::pin(Node::start(
        config,
        services,
        fixture::graph("embedded-node", "", vec![]),
        apps,
    ))
    .await?;
    node_fixture::ready(&node).await?;
    let target = hosts.handler("inventory");
    let service = Box::pin(
        hosts
            .builder(&f, 2, "inventory")
            .await?
            .start_on(&node, InventoryRegistration::service(target.clone())?),
    )
    .await?;
    let client = orders.service::<InventoryService>("inventory")?;
    let reserve = client.reserve_with_timeout(order("hold"), TIMEOUT);
    let drain = async {
        wait(&f, || Ok(target.calls.load(Ordering::SeqCst) == 1)).await?;
        let mut stopped = Box::pin(node.shutdown(ShutdownMode::Handoff));
        let outcome = f
            .domain
            .run(async {
                ensure!(
                    asyncrt::timeout(Duration::from_millis(150), &mut stopped)
                        .await
                        .is_err(),
                    "node finished while a service assignment was active"
                );
                target.release.notify_one();
                asyncrt::timeout(Duration::from_secs(12), stopped)
                    .await
                    .map_err(|_| anyhow::anyhow!("node drain timed out"))?
            })
            .await??;
        let NodeOutcome::Stopped(report) = outcome else {
            anyhow::bail!("unexpected node outcome")
        };
        ensure!(report.ingress_drained && !report.deadline_elapsed && !report.drain_timed_out);
        Ok::<_, anyhow::Error>(())
    };
    let (response, result) = tokio::join!(reserve, drain);
    result?;
    ensure!(response?.instance == "inventory");
    f.domain
        .run(asyncrt::timeout(TIMEOUT, service.closed()))
        .await?
        .map_err(|_| anyhow::anyhow!("node closure left listener running"))?;
    service.shutdown().await?;
    ensure!(
        client
            .reserve(order("retired"))
            .await
            .unwrap_err()
            .outcome()
            == rpc::EffectOutcome::NotCommitted
    );
    ensure!(target.calls.load(Ordering::SeqCst) == 1);
    orders.shutdown().await?;
    ensure!(f.catalog.read(TIMEOUT).await?.discovery_service_count() == 0);
    f.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn generated_clients_follow_lease_only_instances_and_expire_with_the_host() -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let hosts = Platform::new()?;
            let core = node_fixture::Executor::new("leased-rpc")?;
            let root = hosts.root.path();
            let bucket = Bucket::open_dev(&root.join("ordinary.sqlite"))?;
            let start = |name| leased_node(name, root, &core, bucket.clone());
            let mut orders = start("orders").await?;
            let mut inventory = start("inventory").await?;
            let credentials = super::application::credentials(&hosts.application)?;
            let pin = credentials.fingerprint();
            let a = hosts.handler("first");
            let b = hosts.handler("second");
            let providers = FleetServiceBindings::new(credentials)
                .listen("127.0.0.1:0".parse()?, "localhost")?
                .export_rpc(
                    "commerce",
                    "inventory",
                    "first",
                    InventoryRegistration::service(a.clone())?,
                    [hosts.fingerprint],
                )?
                .export_rpc(
                    "commerce",
                    "inventory",
                    "second",
                    InventoryRegistration::service(b.clone())?,
                    [hosts.fingerprint],
                )?;
            let imports = FleetServiceBindings::new(hosts.caller.clone())
                .import_rpc::<InventoryService>("commerce", "inventory", [pin])?;
            orders.set_fleet_services(Some(imports)).await?;
            let client = orders.fleet_service::<InventoryService>("inventory")?;
            ensure!(orders
                .fleet_service::<InventoryService>("payments")
                .is_err());
            ensure!(
                client.reserve(order("before")).await.unwrap_err().outcome()
                    == rpc::EffectOutcome::NotCommitted
            );
            let mut watch = orders.watch_fleet_service::<InventoryService>("inventory")?;
            inventory.set_fleet_services(Some(providers)).await?;
            ensure!(watch.refresh(TIMEOUT).await?.unwrap().len() == 2);
            inventory.set_service_ready("second", false).await?;
            ensure!(watch.refresh(TIMEOUT).await?.unwrap().len() == 1);
            ensure!(client.reserve(order("one")).await?.instance == "first");
            inventory.set_service_ready("second", true).await?;
            inventory.set_service_ready("first", false).await?;
            ensure!(client.reserve(order("two")).await?.instance == "second");
            ensure!(a.calls.load(Ordering::SeqCst) == 1 && b.calls.load(Ordering::SeqCst) == 1);
            orders.set_fleet_services(None).await?;
            ensure!(
                client.reserve(order("closed")).await.unwrap_err().code()
                    == rpc::Code::ContextExpired
            );
            orders.shutdown(ShutdownMode::Handoff).await?;
            inventory.shutdown(ShutdownMode::Handoff).await?;
            Ok::<_, anyhow::Error>(())
        })
        .await;
    domain.shutdown().await;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lease_shutdown_joins_node_and_reports_admitted_rpc_drain_timeout() -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(Box::pin(async {
            let hosts = Platform::new()?;
            let core = node_fixture::Executor::new("lease-drain")?;
            let root = hosts.root.path();
            let bucket = Bucket::open_dev(&root.join("drain.sqlite"))?;
            let mut orders = leased_node("orders", root, &core, bucket.clone()).await?;
            let mut inventory = leased_node("inventory", root, &core, bucket).await?;
            let public = inventory.info().public_address;
            let tls = super::application::credentials(&hosts.application)?;
            let pin = tls.fingerprint();
            let handler = hosts.handler("blocked");
            let provider = FleetServiceBindings::new(tls)
                .listen("127.0.0.1:0".parse()?, "localhost")?
                .export_rpc(
                    "commerce",
                    "inventory",
                    "blocked",
                    InventoryRegistration::service(handler.clone())?,
                    [hosts.fingerprint],
                )?;
            inventory.set_fleet_services(Some(provider)).await?;
            let imports = FleetServiceBindings::new(hosts.caller.clone())
                .import_rpc::<InventoryService>("commerce", "inventory", [pin])?;
            orders.set_fleet_services(Some(imports)).await?;
            let client = orders.fleet_service::<InventoryService>("inventory")?;
            let request = client.reserve_with_timeout(order("hold"), Duration::from_secs(25));
            let shutdown = async {
                asyncrt::timeout(TIMEOUT, async {
                    while handler.calls.load(Ordering::SeqCst) == 0 {
                        asyncrt::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await?;
                // Leave the handler blocked beyond the listener's drain budget.
                let error = Box::pin(inventory.shutdown(ShutdownMode::Handoff))
                    .await
                    .unwrap_err();
                ensure!(
                    error
                        .chain()
                        .any(|e| e.to_string().contains("Fleet service drain timed out")),
                    "{error:#}"
                );
                // The service error must not short-circuit the node join.
                let _released = tokio::net::TcpListener::bind(public).await?;
                Ok::<_, anyhow::Error>(())
            };
            let (response, retired) = tokio::join!(request, shutdown);
            retired?;
            ensure!(response.unwrap_err().outcome() == rpc::EffectOutcome::Unknown);
            ensure!(handler.calls.load(Ordering::SeqCst) == 1);
            orders.shutdown(ShutdownMode::Handoff).await?;
            Ok::<_, anyhow::Error>(())
        }))
        .await;
    domain.shutdown().await;
    result?
}

async fn leased_node(
    name: &str,
    root: &Path,
    core: &node_fixture::Executor,
    bucket: Bucket,
) -> Result<Node> {
    let remote = bucket.backend() == cellule::bucket::StorageBackend::S3;
    let (mut config, services) =
        node_fixture::inputs(name, &root.join(name), core, Some(bucket), 0).await?;
    if remote {
        node_fixture::use_remote_store_lease(&mut config);
        config.maintenance.fleet_sample_period =
            NodeMaintenancePolicy::default().fleet_sample_period;
    }
    let apps = CompiledApplications::default().register("embedded-node", "test", || {
        Ok(Arc::new(Registry::new(|_, _| {
            Box::pin(async { Ok(Output::Done) })
        })))
    })?;
    let node = Box::pin(Node::start(
        config,
        services,
        fixture::graph("embedded-node", "", vec![]),
        apps,
    ))
    .await?;
    node_fixture::ready(&node).await?;
    Ok::<_, anyhow::Error>(node)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workload_policy_renews_rejoins_and_fences_stale_clients() -> Result<()> {
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(Box::pin(async {
            let hosts = Platform::new()?;
            let core = node_fixture::Executor::new("workload-rpc")?;
            let root = hosts.root.path();
            let bucket = Bucket::open_dev(&root.join("workload.sqlite"))?;
            let start = |name| leased_node(name, root, &core, bucket.clone());
            let inventory = Box::pin(start("inventory")).await?;
            let orders = Box::pin(start("orders")).await?;
            let before = super::application::credentials(&hosts.application)?;
            let after = super::application::credentials(&hosts.application)?;
            ensure!(before.fingerprint() != after.fingerprint());
            let caller = hosts.caller.clone();
            let fingerprint = hosts.fingerprint;
            let attempts = Arc::new(AtomicUsize::new(0));
            let restored = Arc::new(AtomicBool::new(false));
            let count = attempts.clone();
            let available = restored.clone();
            let generation = inventory.info().lease_generation.clone();
            let provider = Fleet::workload(&domain, inventory, move |identity| {
                let first = count.fetch_add(1, Ordering::SeqCst) == 0;
                let ok = first || available.load(Ordering::SeqCst);
                let credentials = if first { before.clone() } else { after.clone() };
                let generation = generation.clone();
                async move {
                    ensure!(
                        identity.node == "inventory"
                            && identity.lease_generation == generation
                            && identity.namespace == "commerce"
                            && identity.service == "inventory"
                            && identity.dependencies.is_empty()
                    );
                    ensure!(ok, "issuer temporarily unavailable");
                    let expires = asyncrt::wall_ms() as u64 + if first { 3000 } else { 60000 };
                    Ok(WorkloadGrant::new(
                        identity,
                        credentials,
                        "localhost",
                        expires,
                        WorkloadPeers::pinned([fingerprint])?,
                    ))
                }
            })?;
            let consumer = Fleet::workload(&domain, orders, move |identity| {
                let caller = caller.clone();
                async move {
                    ensure!(identity.node == "orders" && identity.dependencies.len() == 1);
                    WorkloadGrant::new(
                        identity,
                        caller,
                        "localhost",
                        asyncrt::wall_ms() as u64 + 60000,
                        WorkloadPeers::pinned([fingerprint])?,
                    )
                    .providers("inventory", WorkloadPeers::named("localhost")?)
                }
            })?;
            let build = |fleet, label| {
                Cellule::builder(fleet)
                    .namespace("commerce")
                    .service(label)
                    .listen("127.0.0.1:0".parse().unwrap())
            };
            let orders = Box::pin(
                build(consumer, "orders")
                    .routing(ServiceRouting::default().prefer_zone(["inventory".to_owned()]))
                    .requires::<InventoryService>("inventory")
                    .start(InventoryRegistration::service(hosts.handler("orders"))?),
            )
            .await?;
            let client = orders.service::<InventoryService>("inventory")?;
            let mut watch = orders
                .discovery()
                .watch_instances::<InventoryService>("inventory")?;
            let handler = hosts.handler("inventory");
            let inventory = Box::pin(
                build(provider, "inventory")
                    .start(InventoryRegistration::service(handler.clone())?),
            )
            .await?;
            let initial = watch.refresh_delta(TIMEOUT).await?.unwrap().upserted;
            ensure!(initial.len() == 1 && watch.refresh_delta(TIMEOUT).await?.is_none());
            let mut combined = ServiceInstanceSnapshot::new();
            for index in 0..8 {
                let mut shard = orders
                    .discovery()
                    .watch_instances::<InventoryService>("inventory")?
                    .partition(index, 8)?;
                for (id, value) in shard.refresh(TIMEOUT).await?.unwrap() {
                    ensure!(combined.insert(id, value).is_none());
                }
            }
            ensure!(combined == initial);
            ensure!(orders
                .discovery()
                .watch_instances::<InventoryService>("inventory")?
                .partition(1, 3)
                .is_err());
            ensure!(client.reserve(order("first")).await?.instance == "inventory");
            let monitor = cellule::fleet::management::FleetClient::new(bucket.clone(), false);
            ensure!(monitor.report_services("../orders", &orders).await.is_err());
            monitor.report_services("orders", &orders).await?;
            monitor.report_services("inventory", &inventory).await?;
            let mut request = cellule::fleet::management::PageRequest {
                limit: Some(1),
                ..Default::default()
            };
            let first = monitor.service_topology(request.clone()).await?;
            ensure!(first.items.len() == 1 && first.next_cursor.is_some());
            request.cursor = first.next_cursor;
            let second = monitor.service_topology(request).await?;
            ensure!(second.next_cursor.is_none() && second.items.len() == 1);
            let report = serde_json::to_value(&second.items[0])?;
            ensure!(
                report["reporter"] == "orders"
                    && report["observation"]["dependencies"]["inventory"]["verified"] == 1
            );
            ensure!(!report.to_string().contains("localhost"));
            inventory.set_ready(false)?;
            ensure!(client.reserve(order("not-ready")).await.is_err());
            inventory.set_ready(true)?;
            inventory.set_instance_ready("default", false).await?;
            ensure!(watch.refresh_delta(TIMEOUT).await?.unwrap().removed.len() == 1);
            inventory.set_instance_ready("default", true).await?;
            ensure!(watch.refresh_delta(TIMEOUT).await?.unwrap().upserted != initial);
            asyncrt::timeout(Duration::from_secs(10), async {
                loop {
                    if let Some(changes) = watch.refresh_delta(TIMEOUT).await? {
                        ensure!(changes.removed.len() == 1 && changes.upserted.is_empty());
                        return Ok::<_, anyhow::Error>(());
                    }
                    asyncrt::sleep(Duration::from_millis(50)).await;
                }
            })
            .await??;
            ensure!(attempts.load(Ordering::SeqCst) > 1);
            ensure!(client.reserve(order("expired")).await.is_err());
            restored.store(true, Ordering::SeqCst);
            asyncrt::timeout(Duration::from_secs(12), async {
                while watch.refresh_delta(TIMEOUT).await?.is_none() {
                    asyncrt::sleep(Duration::from_millis(50)).await;
                }
                Ok::<_, anyhow::Error>(())
            })
            .await??;
            ensure!(client.reserve(order("rejoined")).await?.instance == "inventory");
            ensure!(handler.calls.load(Ordering::SeqCst) == 2);
            inventory.shutdown().await?;
            ensure!(watch.refresh_delta(TIMEOUT).await?.unwrap().removed.len() == 1);
            orders.shutdown().await?;
            ensure!(
                client.reserve(order("retired")).await.unwrap_err().code()
                    == rpc::Code::ContextExpired
            );
            let rejected = Fleet::workload(
                &domain,
                Box::pin(start("denied")).await?,
                move |mut identity| {
                    let credentials = hosts.caller.clone();
                    async move {
                        identity.node = "another-node".into();
                        Ok(WorkloadGrant::new(
                            identity,
                            credentials,
                            "localhost",
                            asyncrt::wall_ms() as u64 + 60000,
                            WorkloadPeers::pinned([fingerprint])?,
                        ))
                    }
                },
            )?;
            let error =
                Box::pin(build(rejected, "denied").start(InventoryRegistration::service(handler)?))
                    .await
                    .err()
                    .unwrap();
            ensure!(error.to_string().contains("another workload"), "{error:#}");
            Ok::<_, anyhow::Error>(())
        }))
        .await;
    domain.shutdown().await;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workload_group_rotates_both_directions_without_reopening_drained_slots() -> Result<()> {
    use cellule::raft::hosting::RaftFocaOptions;
    use rcgen::{CertificateParams, KeyPair};
    use rustls::pki_types::PrivatePkcs8KeyDer;
    use std::sync::atomic::AtomicUsize;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(Box::pin(async {
            let hosts = Platform::new()?;
            let core = node_fixture::Executor::new("workload-group")?;
            let root = hosts.root.path();
            let bucket = Bucket::open_dev(&root.join("group.sqlite"))?;
            let node = Box::pin(leased_node("inventory", root, &core, bucket)).await?;
            let orders = hosts.caller.clone();
            let rotated = super::application::credentials(&hosts.application)?;
            let pins = [orders.fingerprint(), rotated.fingerprint()];
            ensure!(pins[0] != pins[1]);
            let count = Arc::new(AtomicUsize::new(0));
            let addr = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await?
                .local_addr()?;
            let router = || {
                ServiceRouter::<InventoryService>::new()?.method(
                    "commerce.v1.Inventory/Reserve",
                    |caller, input: super::ReserveRequest| async move {
                        Ok(super::ReserveResponse {
                            request_id: input.request_id,
                            instance: hex::encode(caller.certificate),
                        })
                    },
                )
            };
            let group = ServiceGroup::new("commerce")
                .instance("inventory", "blue", router()?)?
                .instance("inventory", "green", router()?)?;
            let digest = group.manifest().capability_digest();
            let ca = hosts.discovery.clone();
            let platform = Fleet::workload(&domain, node, move |claim| {
                let first = count.fetch_add(1, Ordering::SeqCst) == 0;
                let ca = ca.clone();
                let credentials = if first {
                    orders.clone()
                } else {
                    rotated.clone()
                };
                async move {
                    ensure!(claim.capability == digest && claim.node == "inventory");
                    let key = KeyPair::generate()?;
                    let cert =
                        CertificateParams::new(vec!["localhost".into()])?.signed_by(&key, &*ca)?;
                    let gossip = FleetLeaseDiscovery::new(
                        RaftFocaOptions::new(
                            addr,
                            addr,
                            vec![ca.der().clone()],
                            vec![cert.der().clone()],
                            PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
                        )?,
                        "localhost".to_owned(),
                        std::num::NonZeroU16::MIN,
                    )?;
                    let expires = asyncrt::wall_ms() as u64 + if first { 5000 } else { 60000 };
                    Ok(WorkloadGrant::new(
                        claim,
                        credentials,
                        "localhost",
                        expires,
                        WorkloadPeers::named("localhost")?,
                    )
                    .providers("inventory", WorkloadPeers::named("localhost")?)?
                    .discovery(Arc::new(gossip)))
                }
            })?;
            let app = Box::pin(
                Cellule::builder(platform)
                    .namespace("commerce")
                    .service("inventory")
                    .listen("0.0.0.0:0".parse()?)
                    .advertise("127.0.0.1".parse()?)
                    .requires::<InventoryService>("inventory")
                    .start_group(group),
            )
            .await?;
            let client = app.service::<InventoryService>("inventory")?;
            let mut watch = app
                .discovery()
                .watch_instances::<InventoryService>("inventory")?;
            ensure!(watch.refresh(TIMEOUT).await?.unwrap().len() == 2);
            app.set_instance_ready("green", false).await?;
            let before = watch.refresh(TIMEOUT).await?.unwrap();
            ensure!(before.len() == 1 && before.keys().all(|(_, id)| id == "blue"));
            ensure!(client.reserve(order("prior")).await?.instance == hex::encode(pins[0]));
            asyncrt::timeout(Duration::from_secs(15), async {
                loop {
                    match watch.refresh(TIMEOUT).await {
                        Ok(Some(next)) if !next.is_empty() => {
                            ensure!(next.keys().eq(before.keys()) && next != before);
                            break;
                        }
                        Ok(_)
                        | Err(
                            FleetServiceDialError::Unauthorized | FleetServiceDialError::NotReady,
                        ) => (),
                        Err(error) => return Err(error.into()),
                    }
                    asyncrt::sleep(Duration::from_millis(50)).await;
                }
                Ok::<_, anyhow::Error>(())
            })
            .await??;
            ensure!(client.reserve(order("after")).await?.instance == hex::encode(pins[1]));
            app.set_instance_ready("green", true).await?;
            ensure!(watch.refresh_delta(TIMEOUT).await?.unwrap().upserted.len() == 1);
            app.shutdown().await
        }))
        .await;
    domain.shutdown().await;
    result?
}
