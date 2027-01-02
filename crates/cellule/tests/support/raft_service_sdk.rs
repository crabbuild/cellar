// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Public, generated service RPC across independent embedded listeners.
use super::*;
use cellule::raft::hosting::{FleetServiceCredentials, FleetServiceEnrollment, RaftDiscoveryMode};
use cellule::sdk::{
    rpc::{Code, EffectOutcome, Failure, HandlerFuture},
    Cellule, CelluleBuilder, Fleet, Service, ServiceCaller, ServiceRouter,
};
use sha2::{Digest, Sha256};
use std::{num::NonZeroU16, sync::atomic::AtomicUsize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[allow(dead_code)]
#[path = "../../../../tools/rpc/fixtures/discovery-generated/rust/commerce.v1.rs"]
mod generated;
#[path = "raft_service_load.rs"]
mod load;
#[path = "raft_named_authority.rs"]
mod named;
#[path = "raft_service_node.rs"]
mod node;
#[path = "raft_named_load.rs"]
mod readers;
#[path = "raft_caller_rotation.rs"]
mod rotation;
use generated::{
    InventoryRegistration, InventoryService, InventoryServiceHandler, ReserveRequest,
    ReserveResponse,
};

type Ca = Arc<CertifiedIssuer<'static, KeyPair>>;

fn issuer() -> Result<Ca> {
    let mut ca = CertificateParams::new(Vec::<String>::new())?;
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    Ok(Arc::new(CertifiedIssuer::self_signed(
        ca,
        KeyPair::generate()?,
    )?))
}

struct Platform {
    root: tempfile::TempDir,
    discovery: Ca,
    application: Ca,
    caller: FleetServiceCredentials,
    fingerprint: [u8; 32],
}

impl Platform {
    fn issue_caller(application: &Ca) -> Result<(FleetServiceCredentials, [u8; 32])> {
        let key = KeyPair::generate()?;
        let leaf =
            CertificateParams::new(vec!["localhost".into()])?.signed_by(&key, &**application)?;
        let fingerprint = Sha256::digest(leaf.der().as_ref()).into();
        let caller = FleetServiceCredentials::new(
            vec![application.der().clone()],
            vec![leaf.der().clone()],
            PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
        )?;
        Ok((caller, fingerprint))
    }

    fn new() -> Result<Self> {
        let application = issuer()?;
        let (caller, fingerprint) = Self::issue_caller(&application)?;
        Ok(Self {
            root: tempfile::tempdir()?,
            discovery: issuer()?,
            application,
            caller,
            fingerprint,
        })
    }

    async fn builder(&self, f: &Fixture, id: u8, label: &str) -> Result<CelluleBuilder> {
        self.builder_at(&f.catalog, id, label).await
    }

    async fn builder_at(
        &self,
        catalog: &FleetCatalog,
        id: u8,
        label: &str,
    ) -> Result<CelluleBuilder> {
        let digest = Service::<InventoryService>::name("commerce", label)?.capability_digest();
        self.with_digest(catalog, id, label, digest).await
    }

    async fn with_digest(
        &self,
        catalog: &FleetCatalog,
        id: u8,
        label: &str,
        digest: [u8; 32],
    ) -> Result<CelluleBuilder> {
        let spec = FleetNodeSpec {
            node: NodeId::new([id; 16])?,
            disk: DiskLineage::new([id + 10; 16])?,
            physical_host: IncarnationId::new([id + 20; 16])?,
            label: format!("service-{id}"),
            server_name: "localhost".into(),
            capability_digest: digest,
            storage_instance: None,
        };
        let enrollment = FleetServiceEnrollment {
            spec,
            reservation: request(id, catalog.read(TIMEOUT).await?.revision()),
            replaces: None,
            campaign: None,
        };
        let discovery = self.discovery.clone();
        let application = self.application.clone();
        let fleet = Fleet::new(
            catalog,
            enrollment,
            self.root.path().join(id.to_string()),
            "127.0.0.1:0".parse()?,
            move |_claim, address| {
                let ca = discovery.clone();
                let app = application.clone();
                async move {
                    let key = KeyPair::generate()?;
                    let leaf =
                        CertificateParams::new(vec!["localhost".into()])?.signed_by(&key, &*ca)?;
                    Ok((
                        RaftFocaOptions::new(
                            address,
                            address,
                            vec![ca.der().clone()],
                            vec![leaf.der().clone()],
                            PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
                        )?,
                        application::credentials(&app)?,
                    ))
                }
            },
        )?;
        Ok(
            Cellule::builder(fleet.with_client_credentials(self.caller.clone())?)
                .namespace("commerce")
                .service(label)
                .listen("127.0.0.1:0".parse()?),
        )
    }

    fn handler(&self, name: &'static str) -> Arc<Inventory> {
        Arc::new(Inventory {
            name,
            expected: self.fingerprint,
            calls: AtomicUsize::new(0),
            release: tokio::sync::Notify::new(),
        })
    }

    async fn caller(&self, f: &Fixture) -> Result<Cellule> {
        self.builder(f, 1, "orders")
            .await?
            .concurrency(NonZeroU16::MIN)
            .requires::<InventoryService>("inventory")
            .start(InventoryRegistration::service(self.handler("orders"))?)
            .await
    }
}

struct Inventory {
    name: &'static str,
    expected: [u8; 32],
    calls: AtomicUsize,
    release: tokio::sync::Notify,
}

impl InventoryServiceHandler for Inventory {
    fn reserve(
        self: Arc<Self>,
        caller: ServiceCaller,
        input: ReserveRequest,
    ) -> HandlerFuture<ReserveResponse> {
        Box::pin(async move {
            if caller.certificate != self.expected
                || input.quantity != 2
                || input.product_id != "sku"
            {
                return Err(Failure::new(Code::InvalidArgument));
            }
            self.calls.fetch_add(1, Ordering::SeqCst);
            if input.request_id == "hold" {
                self.release.notified().await;
            }
            Ok(ReserveResponse {
                request_id: input.request_id,
                instance: self.name.into(),
            })
        })
    }
}

fn order(id: &str) -> ReserveRequest {
    ReserveRequest {
        request_id: id.into(),
        product_id: "sku".into(),
        quantity: 2,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn generated_client_follows_live_scale_out_and_withdrawal() -> Result<()> {
    scaled_calls(Fixture::new().await?).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires explicit owned RustFS endpoint, bucket and isolated prefix"]
async fn rustfs_generated_client_follows_live_scale_out_and_withdrawal() -> Result<()> {
    let source = fault::Store::around(rustfs::outage_store("embedded-service-rpc", false)?);
    scaled_calls(Fixture::with_store(source).await?).await
}

async fn scaled_calls(f: Fixture) -> Result<()> {
    let hosts = Platform::new()?;
    let orders = Box::pin(hosts.caller(&f)).await?;
    ensure!(orders.service::<InventoryService>("payments").is_err());
    let inventory = orders.service::<InventoryService>("inventory")?;
    let mut watch = orders
        .discovery()
        .service::<InventoryService>("inventory")?
        .watch();
    ensure!(watch.refresh(TIMEOUT).await?.unwrap().instances.is_empty());
    ensure!(
        inventory
            .reserve(order("absent"))
            .await
            .unwrap_err()
            .outcome()
            == EffectOutcome::NotCommitted
    );
    let first = hosts.handler("one");
    let a = Box::pin(
        hosts
            .builder(&f, 2, "inventory")
            .await?
            .listen("0.0.0.0:0".parse()?)
            .advertise("127.0.0.1".parse()?)
            .start(InventoryRegistration::service(first.clone())?),
    )
    .await?;
    ensure!(watch.refresh(TIMEOUT).await?.unwrap().instances.len() == 1);
    let response = inventory.reserve(order("r1")).await?;
    ensure!(response.instance == "one" && response.request_id == "r1");
    wait(&f, || {
        Ok(orders.boot().unwrap().page(None, 8)?.is_some_and(|p| {
            p.fresh
                && p.members
                    .iter()
                    .any(|m| m.service_only && m.observed && m.node == hex::encode([2; 16]))
        }))
    })
    .await?;
    orders
        .boot()
        .unwrap()
        .set_discovery_mode(RaftDiscoveryMode::TargetedOnly)
        .await?;
    a.boot()
        .unwrap()
        .set_discovery_mode(RaftDiscoveryMode::TargetedOnly)
        .await?;
    ensure!(inventory.reserve(order("direct")).await?.instance == "one");
    a.set_ready(false)?;
    ensure!(
        inventory
            .reserve(order("drain"))
            .await
            .unwrap_err()
            .outcome()
            == EffectOutcome::NotCommitted
    );
    ensure!(first.calls.load(Ordering::SeqCst) == 2);
    a.set_ready(true)?;
    orders
        .boot()
        .unwrap()
        .set_discovery_mode(RaftDiscoveryMode::Active)
        .await?;
    let b = Box::pin(
        hosts
            .builder(&f, 3, "inventory")
            .await?
            .start(InventoryRegistration::service(hosts.handler("two"))?),
    )
    .await?;
    ensure!(watch.refresh(TIMEOUT).await?.unwrap().instances.len() == 2);
    let first_choice = inventory.reserve(order("r2")).await?.instance;
    let next_choice = inventory.reserve(order("r3")).await?.instance;
    ensure!(first_choice != next_choice);
    // A local assignment can spill over to a remote peer, but a full
    // dependency cannot admit another request. Dropping restores capacity.
    let routed = cellule::sdk::FleetNamedService::new(
        &f.catalog,
        Service::<InventoryService>::name("commerce", "inventory")?,
        hosts.caller.clone(),
        NonZeroU16::MIN,
    )
    .with_routing(
        cellule::sdk::ServiceRouting::default()
            .prefer_zone([hex::encode([2; 16])])
            .per_endpoint(NonZeroU16::MIN),
    );
    let local = routed.connect(TIMEOUT).await?;
    ensure!(local.endpoint.node == a.boot().unwrap().node);
    let remote = routed.clone().connect(TIMEOUT).await?;
    ensure!(remote.endpoint.node == b.boot().unwrap().node);
    ensure!(matches!(
        routed.connect(TIMEOUT).await,
        Err(cellule::sdk::FleetServiceDialError::Overloaded)
    ));
    drop(local);
    ensure!(routed.connect(TIMEOUT).await?.endpoint.node == a.boot().unwrap().node);
    drop(remote);
    a.set_ready(false)?;
    ensure!(inventory.reserve(order("r4")).await?.instance == "two");
    a.shutdown().await?;
    ensure!(watch.refresh(TIMEOUT).await?.unwrap().instances.len() == 1);
    ensure!(inventory.reserve(order("r5")).await?.instance == "two");
    orders.shutdown().await?;
    ensure!(inventory.reserve(order("closed")).await.unwrap_err().code() == Code::ContextExpired);
    ensure!(matches!(
        watch.refresh(TIMEOUT).await,
        Err(cellule::sdk::FleetServiceDialError::Unauthorized)
    ));
    b.shutdown().await?;
    let cut = f.catalog.read(TIMEOUT).await?;
    ensure!(cut.discovery_service_count() == 0 && cut.node_reservation_count() == 3);
    f.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn malformed_frames_backpressure_and_ambiguous_timeout_never_replay() -> Result<()> {
    let f = Fixture::new().await?;
    let hosts = Platform::new()?;
    let orders = Box::pin(hosts.caller(&f)).await?;
    let target = hosts.handler("one");
    let a = Box::pin(
        hosts
            .builder(&f, 2, "inventory")
            .await?
            .start(InventoryRegistration::service(target.clone())?),
    )
    .await?;
    let inventory = orders.service::<InventoryService>("inventory")?;
    let foreign = application::credentials(&*issuer()?)?;
    let invalid = cellule::sdk::FleetNamedService::new(
        &f.catalog,
        Service::<InventoryService>::name("commerce", "inventory")?,
        foreign,
        NonZeroU16::MIN,
    );
    ensure!(invalid.connect(TIMEOUT).await.is_err());
    let held = inventory.reserve(order("unpolled"));
    let busy = inventory.reserve(order("busy")).await.unwrap_err();
    ensure!(
        busy.code() == Code::ResourceExhausted && busy.outcome() == EffectOutcome::NotCommitted
    );
    drop(held);
    let mut conn = orders
        .discovery()
        .service::<InventoryService>("inventory")?
        .connect(TIMEOUT)
        .await?;
    conn.stream.write_all(b"CSR1\xff\xff").await?;
    ensure!(conn.stream.read_u8().await.is_err());
    ensure!(target.calls.load(Ordering::SeqCst) == 0);
    let lost = inventory
        .reserve_with_timeout(order("hold"), Duration::from_secs(1))
        .await
        .unwrap_err();
    ensure!(lost.code() == Code::DeadlineExceeded && lost.outcome() == EffectOutcome::Unknown);
    ensure!(target.calls.load(Ordering::SeqCst) == 1);
    target.release.notify_one();
    orders.shutdown().await?;
    a.shutdown().await?;
    f.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_declarations_leave_no_registration() -> Result<()> {
    let f = Fixture::new().await?;
    let hosts = Platform::new()?;
    let router = || InventoryRegistration::service(hosts.handler("one"));
    ensure!(Box::pin(
        hosts
            .builder(&f, 1, "inventory")
            .await?
            .service("other")
            .start(router()?)
    )
    .await
    .is_err());
    ensure!(Box::pin(
        hosts
            .builder(&f, 1, "inventory")
            .await?
            .listen("0.0.0.0:0".parse()?)
            .start(router()?)
    )
    .await
    .is_err());
    ensure!(Box::pin(
        hosts
            .builder(&f, 1, "inventory")
            .await?
            .start(ServiceRouter::<InventoryService>::new()?)
    )
    .await
    .is_err());
    ensure!(Box::pin(
        hosts
            .builder(&f, 1, "inventory")
            .await?
            .dependency::<InventoryService>("orders", hosts.caller.clone())
            .dependency::<InventoryService>("orders", hosts.caller.clone())
            .start(router()?)
    )
    .await
    .is_err());
    let cut = f.catalog.read(TIMEOUT).await?;
    ensure!(cut.discovery_service_count() == 0 && cut.node_reservation_count() == 0);
    f.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_instances_share_one_boot_and_publish_independently() -> Result<()> {
    use cellule::sdk::{ServiceGroup, ServiceManifest};
    let f = Fixture::new().await?;
    let hosts = Platform::new()?;
    let router = |name| InventoryRegistration::service(hosts.handler(name));
    let group = ServiceGroup::new("commerce")
        .instance("inventory", "blue", router("blue")?)?
        .instance("inventory", "green", router("green")?)?
        .instance("backup", "cold", router("cold")?)?;
    let manifest = ServiceManifest::new("commerce")
        .instance::<InventoryService>("backup", "cold")?
        .instance::<InventoryService>("inventory", "green")?
        .instance::<InventoryService>("inventory", "blue")?;
    let digest = manifest.capability_digest();
    ensure!(group.manifest().capability_digest() == digest);
    let invalid = ServiceGroup::new("commerce").instance("inventory", "red", router("red")?)?;
    ensure!(Box::pin(
        hosts
            .with_digest(&f.catalog, 2, "workers", digest)
            .await?
            .start_group(invalid)
    )
    .await
    .is_err());
    let workers = Box::pin(
        hosts
            .with_digest(&f.catalog, 2, "workers", digest)
            .await?
            .start_group(group),
    )
    .await?;
    let caller = Box::pin(
        hosts
            .builder(&f, 1, "orders")
            .await?
            .group_dependency::<InventoryService>(
                "inventory",
                hosts.caller.clone(),
                manifest.clone(),
            )
            .group_dependency::<InventoryService>("backup", hosts.caller.clone(), manifest)
            .start(router("orders")?),
    )
    .await?;
    let inventory = caller.service::<InventoryService>("inventory")?;
    let backup = caller.service::<InventoryService>("backup")?;
    let mut watch = caller
        .discovery()
        .watch_instances::<InventoryService>("inventory")?;
    ensure!(watch.refresh(TIMEOUT).await?.unwrap().len() == 2);
    ensure!(watch.refresh(TIMEOUT).await?.is_none());
    let boot = workers.boot().unwrap();
    let cut = f.catalog.read(TIMEOUT).await?;
    ensure!(cut.discovery_service_count() == 2);
    ensure!(inventory.reserve(order("first")).await?.instance == "blue");
    ensure!(inventory.reserve(order("second")).await?.instance == "green");
    workers.set_instance_ready("blue", false).await?;
    ensure!(watch.refresh(TIMEOUT).await?.unwrap().len() == 1);
    ensure!(inventory.reserve(order("third")).await?.instance == "green");
    workers.set_instance_ready("green", false).await?;
    ensure!(
        inventory
            .reserve(order("stopped"))
            .await
            .unwrap_err()
            .outcome()
            == EffectOutcome::NotCommitted
    );
    ensure!(backup.reserve(order("fourth")).await?.instance == "cold");
    workers.set_instance_ready("blue", true).await?;
    ensure!(inventory.reserve(order("fifth")).await?.instance == "blue");
    ensure!(workers.boot().unwrap().boot == boot.boot);
    ensure!(f.catalog.read(TIMEOUT).await?.revision() == cut.revision());
    workers.shutdown().await?;
    ensure!(
        backup
            .reserve(order("retired"))
            .await
            .unwrap_err()
            .outcome()
            == EffectOutcome::NotCommitted
    );
    caller.shutdown().await?;
    f.close().await;
    Ok(())
}
