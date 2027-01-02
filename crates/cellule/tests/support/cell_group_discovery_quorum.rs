// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One catalog, live discovery-only participants and two managed RF3 groups.
//! Compile in the library test target so test boots never need a public API.
#![allow(clippy::disallowed_methods)]
use super::{
    tests::{converge, with_owners},
    Monitor, Queue, RaftDiscoveryMode, RaftFocaOptions, Service, Trust,
};
use anyhow::{ensure, Context as _, Result};
use cellule::bucket::{Bucket, StorageBackend};
use cellule::raft::hosting::{
    Catalog, CatalogOptions, DirectoryLimits, FleetCatalogError, FleetFailureRecoveryContext,
    FleetFailureRecoveryPhase, FleetFailureRecoveryPlatform, FleetIsolationAttestation,
    NamespaceCommandOrigin, NamespaceQueryOrigin, RaftCellsOperator,
};
use cellule::raft::verification::cell_groups::RangeDirectory;
use cellule::sdk::{consensus::*, *};
use std::{
    future::Future,
    path::Path,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::sync::watch;

#[path = "cell_group_discovery_fixture.rs"]
mod fixture;
use fixture::{
    cluster::*,
    node::{request, Fixture},
    TIMEOUT,
};
#[path = "cell_group_managed_failure_service.rs"]
mod failure_service;
use failure_service::{start, wait, Inputs, Platform};

#[path = "cell_group_rustfs.rs"]
#[allow(dead_code)]
mod rustfs;

#[path = "cell_group_discovery_services.rs"]
mod service_fleet;
use service_fleet::{Services, Workload};

#[path = "cell_group_discovery_rejoin.rs"]
mod rejoin;

#[path = "cell_group_discovery_interruption.rs"]
mod interruption;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Trial {
    Active,
    Targeted,
    Interrupted,
}

type Issuer = rcgen::CertifiedIssuer<'static, rcgen::KeyPair>;

// Force a publication after witness confirmation but before exclusion.
// The old controller used the pre-witness head and lost this admission.
struct RenewDuringAdmission {
    platform: Arc<Platform>,
    owner: Monitor,
    admissions: AtomicUsize,
}

impl FleetFailureRecoveryPlatform for RenewDuringAdmission {
    fn require_cross_zone_witness(&self) -> bool {
        self.platform.require_cross_zone_witness()
    }

    fn namespaces<'a>(
        &'a self,
        timeout: Duration,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<RangeDirectory>, FleetCatalogError>> + Send + 'a>>
    {
        Box::pin(async move {
            let cut = self.platform.catalog.read(timeout).await?;
            if !cut.disruption_held() {
                self.admissions.fetch_add(1, Ordering::AcqRel);
                for mode in [RaftDiscoveryMode::TargetedOnly, RaftDiscoveryMode::Active] {
                    self.owner
                        .set_mode(mode)
                        .await
                        .map_err(|_| FleetCatalogError::Unconfirmed)?;
                }
                if self
                    .owner
                    .loopback_trust()
                    .is_none_or(|t| t.revision() <= cut.revision())
                {
                    return Err(FleetCatalogError::Unconfirmed);
                }
            }
            self.platform.namespaces(timeout).await
        })
    }

    fn isolate<'a>(
        &'a self,
        context: &'a FleetFailureRecoveryContext,
        timeout: Duration,
    ) -> Pin<
        Box<dyn Future<Output = Result<FleetIsolationAttestation, FleetCatalogError>> + Send + 'a>,
    > {
        self.platform.isolate(context, timeout)
    }
}

#[tokio::test]
async fn suspended_discovery_ports_stay_with_their_fixture() -> Result<()> {
    let first = fixture::peer_ports::PeerPorts::default();
    let second = fixture::peer_ports::PeerPorts::default();
    let mut suspended = Vec::new();
    for _ in 0..65 {
        suspended.push(first.discovery_listener().await?.local_addr()?);
    }
    let other = second.discovery_listener().await?;
    ensure!(!suspended.contains(&other.local_addr()?));
    // The marker cannot keep an advertised listener open or hide a failed
    // rebind. Reclaim every original endpoint while the other fleet runs.
    let mut resumed = Vec::new();
    for address in suspended {
        resumed.push(tokio::net::TcpListener::bind(address).await?);
    }
    Ok(())
}

#[test]
#[ignore = "1,000 live Foca owners sharing one catalog with two RF3 groups and a repair spare"]
fn thousand_live_owners_rotate_repair_and_remove() -> Result<()> {
    large_trial(Trial::Active, 1)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "managed recovery with discovery-only participants"]
async fn live_owners_rotate_repair_and_remove() -> Result<()> {
    run(
        4,
        Services::None,
        Trial::Active,
        1,
        tokio::runtime::Handle::current(),
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "targeted-only repair with live discovery retirement and rejoin"]
async fn targeted_fallback_rejoins_after_managed_voter_loss() -> Result<()> {
    run(
        4,
        Services::None,
        Trial::Targeted,
        1,
        tokio::runtime::Handle::current(),
    )
    .await
}

#[test]
#[ignore = "stop 1,000 listeners during two-group repair and resume survivors"]
fn thousand_targeted_fallback_rejoins_after_managed_voter_loss() -> Result<()> {
    large_trial(Trial::Targeted, 1)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "cross-partition TLS, voter rotation, repair and replacement"]
async fn partitioned_owners_repair_across_three_partitions() -> Result<()> {
    run(
        12,
        Services::None,
        Trial::Active,
        3,
        tokio::runtime::Handle::current(),
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "suspend all partitions, repair two groups, rejoin local rosters"]
async fn partitioned_owners_rejoin_after_managed_voter_loss() -> Result<()> {
    run(
        12,
        Services::None,
        Trial::Targeted,
        3,
        tokio::runtime::Handle::current(),
    )
    .await
}

#[test]
#[ignore = "1,000 live owners in seven gossip partitions sharing two RF3 groups"]
fn thousand_partitioned_owners_rotate_repair_and_remove() -> Result<()> {
    large_trial(Trial::Active, 7)
}

#[test]
#[ignore = "disable and rejoin seven gossip partitions across a managed voter loss"]
fn thousand_partitioned_owners_rejoin_after_managed_voter_loss() -> Result<()> {
    large_trial(Trial::Targeted, 7)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "service-only owners share discovery with two real RF3 groups"]
async fn service_only_owners_stay_out_of_repair_and_voting() -> Result<()> {
    run(
        12,
        Services::Mixed(24),
        Trial::Active,
        3,
        tokio::runtime::Handle::current(),
    )
    .await
}

#[test]
#[ignore = "1,024 service-only owners and 16 managed registrations during voter loss"]
fn service_only_fleet_repairs_across_seven_partitions() -> Result<()> {
    pooled_trial(12, Services::Mixed(1024), Trial::Active, 7)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "live named application calls during repair of two RF3 groups"]
async fn named_service_calls_rotate_through_repair_and_withdrawal() -> Result<()> {
    run(
        12,
        Services::Registered(24),
        Trial::Active,
        3,
        tokio::runtime::Handle::current(),
    )
    .await
}

#[test]
#[ignore = "register and withdraw 1,024 live services around a two-group repair"]
fn listener_registered_services_repair_across_seven_partitions() -> Result<()> {
    pooled_trial(12, Services::Registered(1024), Trial::Active, 7)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "named calls while service and managed listeners rejoin after voter loss"]
async fn named_services_rejoin_with_repaired_voters() -> Result<()> {
    run(
        12,
        Services::Registered(24),
        Trial::Targeted,
        3,
        tokio::runtime::Handle::current(),
    )
    .await
}

#[test]
#[ignore = "984 named services and 16 managed boots through suspension, repair and rejoin"]
fn thousand_named_services_and_voters_rejoin_across_seven_partitions() -> Result<()> {
    pooled_trial(12, Services::Registered(984), Trial::Targeted, 7)
}

#[test]
#[ignore = "requires a private versioned loopback RustFS bucket"]
fn rustfs_all_paths_thousand() -> Result<()> {
    pooled_trial(
        0,
        Services::Full(service_fleet::benchmark::Meter::default()),
        Trial::Active,
        7,
    )
}

#[test]
#[ignore = "requires private RustFS buckets for the catalog, RF3 and versioned heartbeats"]
fn rustfs_all_paths_thousand_rejoin() -> Result<()> {
    pooled_trial(
        0,
        Services::Full(service_fleet::benchmark::Meter::default()),
        Trial::Targeted,
        7,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "suspend discovery and restart the recovery controller in joint consensus"]
async fn interrupt_joint_repair_and_rejoin() -> Result<()> {
    run(
        12,
        Services::None,
        Trial::Interrupted,
        3,
        tokio::runtime::Handle::current(),
    )
    .await
}

#[test]
#[ignore = "requires private RustFS buckets for interrupted joint repair and Foca rejoin"]
fn rustfs_all_paths_thousand_interrupted() -> Result<()> {
    pooled_trial(
        0,
        Services::Full(service_fleet::benchmark::Meter::default()),
        Trial::Interrupted,
        7,
    )
}

#[tokio::test]
#[ignore = "requires a private versioned loopback RustFS bucket"]
async fn rustfs_carried_heartbeat_rechecks_original_version() -> Result<()> {
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let store = rustfs::store("carried-heartbeat", false)?;
    let bucket = Bucket::from_clients(
        store.clone(),
        store,
        Arc::new(super::tests::NoListing),
        StorageBackend::S3,
        "discovery".into(),
        "".into(),
    )?;
    let catalog = crate::raft::fleet_catalog::FleetCatalog::new(
        &domain,
        bucket,
        ClusterId::new([1; 16])?,
        IncarnationId::new([2; 16])?,
        "proof/fleet/",
    )?;
    catalog.initialize(TIMEOUT).await?;
    let proof = domain.run(catalog.test_carried_heartbeat()).await?;
    domain.shutdown().await;
    proof
}

#[test]
#[ignore = "requires a private versioned loopback RustFS bucket"]
fn rustfs_hybrid_smoke() -> Result<()> {
    pooled_trial(0, Services::Hybrid(32), Trial::Active, 3)
}

#[test]
#[ignore = "996 services and four managed hosts, versioned loopback RustFS heartbeats"]
fn rustfs_hybrid_thousand() -> Result<()> {
    pooled_trial(0, Services::Hybrid(996), Trial::Active, 7)
}

#[test]
#[ignore = "same 1,000 owners and backend using individual heartbeats"]
fn rustfs_individual_thousand() -> Result<()> {
    pooled_trial(0, Services::Individual(996), Trial::Active, 7)
}

#[test]
#[ignore = "disable all service and managed listeners during RF3 repair with a versioned RustFS bucket"]
fn rustfs_hybrid_suspended_smoke() -> Result<()> {
    pooled_trial(0, Services::Hybrid(32), Trial::Targeted, 3)
}

#[test]
#[ignore = "disable all 1,000 listeners during RF3 repair with a versioned RustFS bucket"]
fn rustfs_hybrid_suspended_thousand() -> Result<()> {
    pooled_trial(0, Services::Hybrid(996), Trial::Targeted, 7)
}

#[test]
#[ignore = "1% live service churn with quorum writes and versioned RustFS"]
fn rustfs_churn_thousand() -> Result<()> {
    pooled_trial(0, Services::Churn, Trial::Active, 7)
}

#[test]
#[ignore = "1% service churn with all gossip suspended and versioned RustFS"]
fn rustfs_churn_thousand_targeted() -> Result<()> {
    pooled_trial(0, Services::Churn, Trial::Targeted, 7)
}

macro_rules! load_case {
    ($name:ident, $batch:literal, $shared:literal, $trial:expr) => {
        #[test]
        #[ignore = "996 application endpoints and 100 callers on an isolated RustFS bucket"]
        fn $name() -> Result<()> {
            pooled_trial(
                0,
                Services::Load {
                    batch: $batch,
                    shared: $shared,
                },
                $trial,
                7,
            )
        }
    };
}
load_case!(rustfs_load_individual_direct, false, false, Trial::Active);
load_case!(rustfs_load_individual_shared, false, true, Trial::Active);
load_case!(rustfs_load_batch_direct, true, false, Trial::Active);
load_case!(rustfs_load_batch_shared, true, true, Trial::Active);
load_case!(
    rustfs_load_individual_direct_targeted,
    false,
    false,
    Trial::Targeted
);
load_case!(
    rustfs_load_individual_shared_targeted,
    false,
    true,
    Trial::Targeted
);
load_case!(
    rustfs_load_batch_direct_targeted,
    true,
    false,
    Trial::Targeted
);
load_case!(
    rustfs_load_batch_shared_targeted,
    true,
    true,
    Trial::Targeted
);

/// Keep the same ten workers, but don't queue four hosts' lease renewals
/// behind the other 996 machines' gossip. The actual managed owners still
/// run with their storage hosts. Join the domain before dropping either pool.
fn large_trial(trial: Trial, partitions: u16) -> Result<()> {
    pooled_trial(996, Services::None, trial, partitions)
}

fn pooled_trial(count: u128, services: Services, trial: Trial, partitions: u16) -> Result<()> {
    let remote = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()?;
    let hosts = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    hosts.block_on(Box::pin(run(
        count,
        services,
        trial,
        partitions,
        remote.handle().clone(),
    )))
}

async fn run(
    count: u128,
    services: Services,
    trial: Trial,
    partitions: u16,
    remote: tokio::runtime::Handle,
) -> Result<()> {
    let fallback = trial == Trial::Targeted;
    if let Ok(filter) = tracing_subscriber::EnvFilter::try_from_default_env() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_writer(std::io::stderr)
            .with_ansi(false)
            .try_init();
    }
    let mut ca = rcgen::CertificateParams::new(Vec::<String>::new())?;
    ca.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca = Arc::new(Issuer::self_signed(ca, rcgen::KeyPair::generate()?)?);
    let application: Arc<dyn Application> = Arc::new(
        Registry::new(|_, _| Box::pin(async { Ok(Output::Done) })).raft_class(counter_class()?)?,
    );
    let class = application.resolve_raft_class("Counter")?;
    let mut store = fixture::fault::Store::default();
    let mut fleet = None;
    if let Services::Full(meter) = &services {
        let (backing, history, buckets) = meter.open()?;
        store = fixture::fault::Store::around(backing);
        store.availability_store = Some(history);
        fleet = Some(buckets);
    } else if let Some((n, hybrid)) = services.versioned() {
        // Keep the existing fault store for catalog metadata and RF3. Only
        // availability I/O goes through the versioned HTTP S3 endpoint.
        store.availability_store = Some(rustfs::store(
            &format!("services-{n}-{hybrid}-{}-{fallback}", services.profile()),
            false,
        )?);
        store.lose_batch_reply.store(hybrid, Ordering::Release);
    }
    let mut first = Box::pin(Fixture::with_discovery_partitions(
        false,
        vec![
            (class.clone(), Durability::Quorum),
            (class, Durability::Quorum),
        ],
        application,
        Arc::new(store),
        partitions.try_into()?,
    ))
    .await?;
    ensure!(
        first
            .catalog
            .read(TIMEOUT)
            .await?
            .discovery_partitions()
            .get()
            == partitions
    );
    if let Some(buckets) = fleet {
        first.fleet_buckets = Some(buckets);
        first.node_lease_ttl_ms = Some(10_000);
        eprintln!("all-paths catalog initialized");
    }
    first.discovery = Some(ca.clone());
    first.placement_domains = Some(
        (4u8..=7)
            .map(|n| Ok((NodeId::new([n; 16])?, ("local".into(), format!("zone-{n}")))))
            .collect::<Result<_>>()?,
    );
    let domain = first.domain.clone();
    let result = Box::pin(boot(first, ca, count, services, trial, remote)).await;
    domain.shutdown().await;
    result
}

async fn boot(
    first: Fixture,
    ca: Arc<Issuer>,
    count: u128,
    services: Services,
    trial: Trial,
    remote: tokio::runtime::Handle,
) -> Result<()> {
    let fallback = trial == Trial::Targeted;
    let mut owners = Vec::new();
    let mut keys = Vec::new();
    for n in 1..=count {
        let mut spec = first.spec.clone();
        let id = NodeId::new(n.to_be_bytes())?;
        let disk = EngineInstanceId::new(n.to_be_bytes())?;
        spec.node = id;
        spec.disk = DiskLineage::new(n.to_be_bytes())?;
        spec.physical_host = IncarnationId::new(n.to_be_bytes())?;
        spec.storage_instance = Some(disk);
        spec.label = format!("discovery-{n}");
        let cut = first.catalog.read(TIMEOUT).await?;
        let mut req = request(1, cut.revision());
        req.id = (10000 + n).to_be_bytes();
        req.operation = (20000 + n).to_be_bytes();
        let registered = first
            .catalog
            .register_node(&cut, &req, &spec, TIMEOUT)
            .await?;
        let host = first
            .catalog
            .authorize_host(&registered.snapshot, id, TIMEOUT)
            .await?;
        let listener = first
            .domain
            .spawn_on(&remote, first.discovery_listener())?
            .await??;
        let addr = listener.local_addr()?;
        let key = rcgen::KeyPair::generate()?;
        let cert =
            rcgen::CertificateParams::new(vec![spec.server_name.clone()])?.signed_by(&key, &ca)?;
        let options = RaftFocaOptions::new(
            addr,
            addr,
            vec![ca.der().clone()],
            vec![cert.der().clone()],
            rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
        )?;
        let signer = crate::peer_probe::PeerProbeSigner::generate();
        host.bind_boot(
            disk,
            ProcessGeneration::new(n.to_be_bytes())?,
            ProposalId::new((30000 + n).to_be_bytes())?,
            signer.public_key_bytes(),
            Some(options.advertise),
            TIMEOUT,
        )
        .await?;
        keys.push(signer);
        owners.push(Service {
            monitor: Monitor::default(),
            options: if fallback {
                options.observe_only()
            } else {
                options
            },
            listener: Some(listener),
            local: id,
            revision: 1,
            hints: Queue::default(),
        });
    }
    ensure!(
        !fallback
            || matches!(
                services,
                Services::None
                    | Services::Registered(_)
                    | Services::Full(_)
                    | Services::Hybrid(_)
                    | Services::Churn
                    | Services::Load { .. }
            )
    );
    let archives = if matches!(&services, Services::Full(_))
        && service_fleet::benchmark::production_archive()?
    {
        ArchiveSetup::Production
    } else {
        ArchiveSetup::Initialized
    };
    let prepared = services
        .prepare(&first, remote.clone(), &ca, &owners, fallback)
        .await?;
    let domain = first.domain.clone();
    let mut cluster = Box::pin(ManagedCluster::start_with_applications(
        first,
        &[7],
        archives,
        false,
        None,
        FirstGroupSetup::Normal,
    ))
    .await?;
    let result = async {
        if owners.is_empty() {
            // Use a live service's original watch (including its timestamp)
            // as the roster oracle. No extra standby or synthetic voter.
            let prepared =
                prepared.observe_load_hosts(cluster.hosts.iter().map(RaftCells::discovery_monitor));
            let cluster = &mut cluster;
            return domain
                .run(prepared.with_services(
                    Vec::new(),
                    |monitors, mut expected, load| async move {
                        let rx = monitors[0].loopback_updates().context("service watch")?;
                        Box::pin(exercise(
                            cluster,
                            rx,
                            monitors,
                            &ca,
                            trial,
                            None,
                            (&mut expected, load),
                        ))
                        .await?;
                        Ok(expected)
                    },
                ))
                .await?;
        }
        let catalog = &cluster.fixtures[0].catalog;
        let cut = catalog.read(TIMEOUT).await?;
        let auth = catalog
            .authorize_host(&cut, owners[0].local, TIMEOUT)
            .await?;
        let trust = auth.trust_snapshot(TIMEOUT).await?;
        ensure!(trust.nodes().len() == owners.len() + 4);
        let previous = trust.clone();
        let challenge = super::partition_tests::Challenge::prepare(&owners, &trust)?;
        let cluster = &mut cluster;
        let fixture = &cluster.fixtures[0];
        let catalog = fixture.catalog.clone();
        let spec = fixture.spec.clone();
        domain
            .run(with_owners(
                &domain,
                &remote,
                owners,
                keys,
                trust,
                |rx, monitors| {
                    prepared.with_services(monitors, |monitors, mut expected, load| async move {
                        Box::pin(exercise(
                            cluster,
                            rx,
                            monitors,
                            &ca,
                            trial,
                            challenge,
                            (&mut expected, load),
                        ))
                        .await?;
                        Ok(expected)
                    })
                },
            ))
            .await??;
        if trial == Trial::Active {
            Box::pin(replace_after_removal(&catalog, &auth, previous, spec)).await?;
        }
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let joined = fixture::movement::close(std::mem::take(&mut cluster.nodes), &cluster.hosts).await;
    result?;
    joined
}

async fn exercise(
    cluster: &mut ManagedCluster,
    rx: watch::Receiver<Trust>,
    mut monitors: Vec<Monitor>,
    ca: &Issuer,
    trial: Trial,
    challenge: Option<super::partition_tests::Challenge>,
    (services, load): (&mut [super::Peer], Option<Workload>),
) -> Result<()> {
    let fallback = trial == Trial::Targeted;
    let second = Box::pin(activate_additional_group(cluster, "second-archive", 0, 3)).await?;
    let histories = [cluster.history, second];
    ensure!(second.namespace != cluster.history.namespace);
    fixture::movement::discover(cluster).await?;
    let index = leader(&cluster.hosts[..3], cluster.history).await?;
    let observer = cluster.hosts[index].clone();
    let f = &cluster.fixtures[index];
    let total = monitors.len() + cluster.hosts.len();
    let managed_total = total - services.len();
    let mixed_fallback = fallback && !services.is_empty();
    let mut before = monitors.clone();
    before.extend(cluster.hosts.iter().map(RaftCells::discovery_monitor));
    converge(&rx, &before, total, 0, services)
        .await
        .context("before rotation")?;
    if let Some(challenge) = challenge {
        if !services.is_empty() {
            let count = rx.borrow().1.discovery_partitions.get();
            challenge.rejoin_service(services, &before, count).await?;
        }
        challenge.reject(&rx).await?;
        let root = f.catalog.read(TIMEOUT).await?;
        let shards: std::collections::BTreeSet<_> = cluster.peers[..3]
            .iter()
            .map(|p| root.discovery_partition(p.node))
            .collect();
        ensure!(shards.len() > 1, "fixture must span gossip partitions");
        eprintln!(
            "verified RF3 placement across {} gossip partitions",
            shards.len()
        );
    }
    let voter = RaftCellsOperator::new(&observer);
    let original = voter
        .observe_node(TIMEOUT)
        .await?
        .fleet_boot
        .context("voter boot")?;
    let generation = voter
        .discovery(None, 1)?
        .context("voter discovery")?
        .generation;
    if fallback {
        let roster = rx.borrow().1.clone();
        for monitor in &monitors {
            let page = monitor.page(None, 1)?.context("observe-only owner")?;
            ensure!(page.mode == RaftDiscoveryMode::ObserveOnly);
            let local = monitor.loopback_observer();
            let isolated_storage = mixed_fallback
                && roster.node(local).is_some()
                && !roster
                    .participants()
                    .any(|(id, _)| id != local && roster.partition_of(id) == page.partition);
            ensure!(page.suppressed_refreshes == page.proposed_refreshes);
            if isolated_storage {
                ensure!(
                    page.proposed_refreshes == 0,
                    "service triggered a storage refresh"
                );
            } else {
                ensure!(page.proposed_refreshes > 0);
            }
        }
        for host in &cluster.hosts {
            RaftCellsOperator::new(host)
                .set_discovery_mode(RaftDiscoveryMode::ObserveOnly)
                .await?;
        }
    }
    // Only a managed peer can cause a managed refresh. A voter may be
    // alone among storage hosts in a partition full of service listeners.
    // Record every counter after the mode barrier, before the rotation.
    let mut baseline_hints = Vec::new();
    if mixed_fallback {
        for monitor in &before {
            let page = monitor.page(None, 1)?.context("before rotation")?;
            ensure!(page.mode == RaftDiscoveryMode::ObserveOnly);
            baseline_hints.push((page.proposed_refreshes, page.suppressed_refreshes));
        }
    }
    let handle = f
        .rotation
        .lock()
        .unwrap()
        .clone()
        .context("rotation handle")?;
    let key = rcgen::KeyPair::generate()?;
    let cert =
        rcgen::CertificateParams::new(vec![f.spec.server_name.clone()])?.signed_by(&key, ca)?;
    let installed = tokio::time::timeout(
        TIMEOUT * 6,
        handle.rotate(
            vec![ca.der().clone()],
            vec![cert.der().clone()],
            rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
        ),
    )
    .await??;
    ensure!(installed > generation);
    let revision = f.catalog.read(TIMEOUT).await?.revision();
    converge(&rx, &before, total, revision, services)
        .await
        .context("after voter rotation")?;
    ensure!(voter.observe_node(TIMEOUT).await?.fleet_boot.as_ref() == Some(&original));
    // The observer issues commands across both namespaces. Authorize just
    // that verified endpoint on the other voters and the prospective spare.
    // Foca membership and a consensus seat confer no application permission.
    let origin = &cluster.peers[index];
    for (i, host) in cluster.hosts.iter().enumerate() {
        if i == index {
            continue;
        }
        inspect_current(host, origin.node, revision).await?;
        for history in histories {
            let operator = RaftCellsOperator::new(host);
            operator.grant_command_origin(NamespaceCommandOrigin {
                cluster: history.cluster,
                namespace: history.namespace,
                revision: 1,
                peer: origin.clone(),
            })?;
            operator.grant_query_origin(NamespaceQueryOrigin {
                cluster: history.cluster,
                namespace: history.namespace,
                revision: 1,
                peer: origin.clone(),
            })?;
        }
    }
    // Exercise forwarding to the other leader before losing it.
    let obsolete = (leader(&cluster.hosts[..3], cluster.history).await? + 1) % 3;
    let obsolete = if obsolete == index {
        (obsolete + 1) % 3
    } else {
        obsolete
    };
    move_leader(&cluster.hosts[..3], second, obsolete).await?;
    let adapter = Catalog::new(
        f.store.clone(),
        CatalogOptions {
            prefix: "managed/".into(),
            ..Default::default()
        },
    )?;
    let second_directory = RangeDirectory::new(
        adapter
            .existing_namespace(f.additional_namespaces[0].namespace.clone())
            .await?,
        DirectoryLimits::default(),
    )?;
    let directories = vec![cluster.directory.clone(), second_directory];
    let mut seeds = Vec::new();
    for (number, history) in histories.iter().enumerate() {
        let seed = Box::pin(seed_group(
            &cluster.hosts,
            *history,
            2,
            2 * (number + 1) as u64,
        ))
        .await
        .with_context(|| format!("seed managed group {number}"))?;
        for (i, previous) in seed.receipts.iter().enumerate() {
            let cell = observer.cell(seed.cells[i].clone())?;
            let mut options = CommandOptions::new(previous.id, seed.retry);
            options.durability = Durability::S3;
            let durable = cell
                .command(
                    &cell.contract("Add")?,
                    [7i64, 11][i].to_be_bytes().to_vec(),
                    options,
                )
                .await
                .with_context(|| format!("confirm S3 receipt for group {number}, cell {i}"))?;
            ensure!(
                durable.result == previous.result
                    && durable.version == previous.version
                    && durable.durability == Durability::S3
            );
        }
        seeds.push(seed);
    }
    if fallback {
        let observed = voter.discovery(None, 1)?.context("rotated owner")?;
        ensure!(observed.mode == RaftDiscoveryMode::ObserveOnly);
        let roster = rx.borrow().1.clone();
        let managed_neighbor = roster.participants().any(|(id, _)| {
            id.bytes() != original.node && roster.partition_of(id) == observed.partition
        });
        if !mixed_fallback || managed_neighbor {
            ensure!(observed.suppressed_refreshes > 0);
        } else {
            ensure!(
                observed.proposed_refreshes == 0,
                "service triggered a storage refresh"
            );
        }
        if mixed_fallback {
            let mut suppressed = 0;
            for (monitor, (proposed, blocked)) in before.iter().zip(baseline_hints) {
                let page = monitor.page(None, 1)?.context("after rotation")?;
                ensure!(page.mode == RaftDiscoveryMode::ObserveOnly);
                let delta = page
                    .proposed_refreshes
                    .checked_sub(proposed)
                    .context("reset proposals")?;
                ensure!(page.suppressed_refreshes.checked_sub(blocked) == Some(delta));
                suppressed += delta;
            }
            ensure!(suppressed > 0, "rotation produced no suppressed refreshes");
        }
        tokio::time::timeout(
            TIMEOUT * 3,
            futures_util::future::try_join_all(
                before
                    .iter()
                    .map(|m| m.set_mode(RaftDiscoveryMode::TargetedOnly)),
            ),
        )
        .await??;
        for monitor in &before {
            suspended(monitor, revision)?;
        }
        ensure!(voter.observe_node(TIMEOUT).await?.fleet_boot.as_ref() == Some(&original));
        // Ensure the listener was actually released. A failed rebind
        // must leave the owner suspended without consuming a generation.
        let endpoint = rx
            .borrow()
            .1
            .participants()
            .find(|(id, _)| id.bytes() == original.node)
            .context("voter advertisement")?
            .1
            .address;
        let occupied = tokio::net::TcpListener::bind(endpoint).await?;
        ensure!(voter
            .set_discovery_mode(RaftDiscoveryMode::Active)
            .await
            .is_err());
        let paused = voter.discovery(None, 1)?.context("suspended voter")?;
        ensure!(paused.mode == RaftDiscoveryMode::TargetedOnly && paused.generation == installed);
        drop(occupied);
        eprintln!("all {total} Foca listeners suspended before loss");
    }
    // Run exactly the same load after both RF3 groups are live and seeded,
    // before the first process loss. The disabled arm must have released all
    // listeners, including the four managed hosts.
    let mut writes = None;
    let mut repair = None;
    let mut recovery = None;
    let mut named = None;
    if let Some(workload) = load {
        if !matches!(workload, Workload::Named(_)) {
            ensure!(managed_total == 4 && services.len() == 996);
        }
        match workload {
            Workload::Named(calls) => named = Some(calls),
            Workload::Load(load) => Box::pin(load.run(&before, revision, fallback)).await?,
            Workload::Full(load, meter) => {
                let committed =
                    Box::pin(meter.run(&load, &before, revision, &observer, &seeds, trial)).await?;
                repair = Some(meter.begin("repair"));
                if trial != Trial::Active {
                    recovery = Some((load, meter, committed));
                }
            }
            Workload::Churn(churn) => {
                ensure!(monitors.len() == services.len());
                writes =
                    Some(Box::pin(churn.run(&rx, &mut before, services, &observer, &seeds)).await?);
                monitors.clone_from_slice(&before[..services.len()]);
            }
        }
    }
    // Lose a follower of the first group and the leader of the second.
    // Both histories must regain RF3 before the one boot can be removed.
    ensure!(leader(&cluster.hosts[..3], second).await? == obsolete);
    ensure!(leader(&cluster.hosts[..3], cluster.history).await? != obsolete);
    let boot = RaftCellsOperator::new(&cluster.hosts[obsolete])
        .observe_node(TIMEOUT)
        .await?
        .fleet_boot
        .context("lost boot")?;
    let failed = cluster.hosts.remove(obsolete);
    let node = cluster.nodes.remove(obsolete);
    let stopped = node.shutdown(ShutdownMode::Preserve).await;
    let report = RaftCellsOperator::new(&failed).close().await?;
    ensure!(matches!(stopped?, NodeOutcome::Stopped(_)));
    ensure!(report.groups_total == 2);
    let replay = tempfile::tempdir()?;
    let verifier = fixture::verifier::open(f, replay.path(), false, Default::default()).await?;
    let platform = Arc::new(Platform {
        // The large roster must trigger witness admission on its own.
        cross_zone: managed_total <= 64,
        catalog: f.catalog.clone(),
        directories: directories.clone(),
        boot: boot.clone(),
        stopped: failed,
        hold: AtomicBool::new(false),
        active: Arc::new(AtomicUsize::new(0)),
        entered: tokio::sync::Notify::new(),
        contexts: Mutex::new(Vec::new()),
    });
    let inputs = Arc::new(Inputs {
        hosts: cluster.hosts.clone(),
        directories,
        histories: histories.to_vec(),
        failed: boot.clone(),
        calls: AtomicUsize::new(0),
        closed_evidence: (managed_total <= 64).then(Default::default),
    });
    let renewal = (total == 8 && trial == Trial::Active).then(|| {
        Arc::new(RenewDuringAdmission {
            platform: platform.clone(),
            owner: monitors[0].clone(),
            admissions: AtomicUsize::new(0),
        })
    });
    let mut incident = (trial == Trial::Interrupted)
        .then(|| interruption::Incident::new(&inputs, &observer, obsolete));
    let worker = if let Some(case) = &incident {
        case.start(&platform, &verifier).await?
    } else if let Some(race) = &renewal {
        start(&f.catalog, &observer, &inputs, race, &verifier).await?
    } else {
        start(&f.catalog, &observer, &inputs, &platform, &verifier).await?
    };
    let mut worker = Some(worker);
    let completed = async {
        wait(worker.as_ref().context("running controller")?, |status| {
            status.failure_detection.as_ref().is_some_and(|view| {
                view.nodes.len() == managed_total - 1
                    && view.nodes.iter().filter(|n| n.active).count() == 3
                    && view
                        .nodes
                        .iter()
                        .filter(|n| !n.active)
                        .all(|n| n.sample_age_ms.is_none())
                    && view.witness_target.as_ref() == Some(&boot)
                    && view.witness_failures >= 3
                    && view
                        .witness_boot
                        .as_ref()
                        .is_some_and(|other| other.node != original.node && other.node != boot.node)
            })
        })
        .await?;
        ensure!(platform.contexts.lock().unwrap().is_empty());
        if let Some(case) = &mut incident {
            let mut survivors = monitors.clone();
            survivors.extend(cluster.hosts.iter().map(RaftCells::discovery_monitor));
            Box::pin(
                case.interrupt(
                    &mut worker,
                    &seeds,
                    &survivors,
                    &platform,
                    &verifier,
                    recovery
                        .as_ref()
                        .map(|(load, _, _)| load)
                        .zip(repair.as_ref()),
                ),
            )
            .await?;
        }
        let controller = worker.as_ref().context("recovery controller")?;
        wait(controller, |status| {
            status.failure_recovery.as_ref().is_some_and(|r| {
                r.phase == FleetFailureRecoveryPhase::Removed
                    && r.removed_revision.is_some()
                    && r.verified_histories == 2
                    && r.total_histories == 2
            })
        })
        .await?;
        if let Some(case) = &incident {
            case.verify_settlement(controller, &platform)?;
        }
        Ok::<_, anyhow::Error>(())
    }
    .await;
    if let Some(controller) = worker {
        controller.shutdown().await;
    }
    completed.with_context(|| format!("controller host closed={}", voter.is_closed()))?;
    if let Some(race) = renewal {
        ensure!(race.admissions.load(Ordering::Acquire) == 1);
    }
    if let Some(attempts) = &inputs.closed_evidence {
        let attempts = attempts.lock().unwrap();
        ensure!(inputs.calls.load(Ordering::Acquire) >= 3);
        ensure!(attempts.len() == 2 && attempts.values().all(|n| *n >= 2));
    }
    ensure!(
        platform.active.load(Ordering::Acquire) == 0 && inputs.calls.load(Ordering::Acquire) >= 2
    );
    let context = platform
        .contexts
        .lock()
        .unwrap()
        .last()
        .cloned()
        .context("no confirmed isolation")?;
    let cut = f.catalog.read(TIMEOUT).await?;
    let receipt = f
        .catalog
        .isolated_removal_receipt(&cut, context.operation(), TIMEOUT)
        .await?
        .context("terminal removal")?;
    ensure!(
        receipt.node() == boot.node
            && receipt.candidate_digest() != [0; 32]
            && receipt.isolation_digest() != [0; 32]
    );
    ensure!(
        f.catalog.pending_movements(&cut, TIMEOUT).await?.is_empty()
            && f.catalog
                .pending_reservations(&cut, TIMEOUT)
                .await?
                .is_empty()
    );
    let expected: Vec<_> = (1..=4).filter(|id| *id != obsolete as u64 + 1).collect();
    // Removing a host compacts the fixture vector. Raft member IDs remain
    // stable, including the replacement's original ID of four.
    ensure!(cluster.hosts.len() == expected.len());
    for (history, seed) in histories.into_iter().zip(&seeds) {
        let current = fixture::movement::current_leader(&cluster.hosts, &expected, history).await?;
        let primary = &cluster.hosts[current];
        let proof = RaftCellsOperator::new(primary)
            .group(history)?
            .quorum_membership(TIMEOUT)
            .await?;
        let mut voters = proof.configuration().voters.clone();
        voters.sort_unstable();
        ensure!(
            voters == expected
                && proof.configuration().voters_outgoing.is_empty()
                && proof.configuration().learners.is_empty()
        );
        fixture::movement::verify_cells(&observer, seed, 2).await?;
    }
    let inventory = f
        .catalog
        .check_inventory(&cut, &platform.directories, TIMEOUT)
        .await?;
    ensure!(inventory.histories() == 2);
    eprintln!("verified two repaired RF3 groups, four cell receipts and terminal removal");
    if let Some(window) = repair {
        let mut work = serde_json::json!({"groups": 2, "receipts": 4});
        if let Some(case) = &incident {
            work["interruption"] = case.summary();
        }
        window.finish(work).await?;
    }
    if let Some(writes) = writes {
        Box::pin(writes.replay(&observer, &seeds)).await?;
    }
    monitors.extend(cluster.hosts.iter().map(RaftCells::discovery_monitor));
    let mut required_revision = receipt.applied_revision();
    let recovery =
        recovery.map(|(load, meter, committed)| meter.rejoin(load, committed, incident.is_some()));
    let checks = rejoin::Checks {
        hosts: &cluster.hosts,
        origin: &observer,
        obsolete,
        histories,
        seeds: &seeds,
        named,
        recovery: recovery.as_ref(),
        incident: incident.as_ref(),
    };
    let mut baseline = Vec::new();
    let mut last_resume = None;
    if trial != Trial::Active {
        // The safety poll must still invalidate the removed boot on every
        // owner while all Foca transport, timers and hints are absent.
        tokio::time::timeout(TIMEOUT * 6, async {
            while !monitors.iter().all(|m| m.loopback_current(cut.revision())) {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .context("targeted safety polls after removal")?;
        for monitor in &monitors {
            suspended(monitor, receipt.applied_revision())?;
            let page = monitor.page(None, 1)?.context("post-removal trust")?;
            ensure!(page.eligible_peers + page.remote_participants == total - 2);
            baseline.push(monitor.loopback_traffic());
        }
        if mixed_fallback && checks.named.is_none() && recovery.is_none() {
            // Keep transport down through all service heartbeat checks and
            // withdrawals in the availability-only trials.
            for host in &cluster.hosts {
                ensure!(
                    RaftCellsOperator::new(host)
                        .observe_node(TIMEOUT)
                        .await?
                        .node
                        .groups
                        == 2
                );
            }
            eprintln!(
                "verified {} survivors with gossip suspended after both repairs",
                monitors.len()
            );
            return Ok(());
        }
        Box::pin(checks.verify(rejoin::Stage::Suspended)).await?;
        // Stagger generation changes and require each new publisher to
        // have observed its predecessor before submitting the next CAS.
        // An automatic rejoin can advance the catalog twice between
        // polls. Check the entire verified predecessor cut in that case.
        let mut previous = monitors[0].loopback_trust().context("removal cut")?;
        ensure!(previous.revision() == cut.revision());
        let mut service_boots: std::collections::BTreeMap<_, _> =
            services.iter().map(|p| (p.node, *p)).collect();
        ensure!(service_boots.len() == services.len());
        let mut skipped = 0usize;
        for (index, monitor) in monitors.iter().rev().enumerate() {
            if index + 1 == monitors.len() {
                last_resume = Some(crate::asyncrt::mono_ms());
            }
            let prior = monitor.page(None, 1)?.context("suspended owner")?;
            tokio::time::timeout(TIMEOUT * 6, async {
                loop {
                    if let Some(next) = monitor.loopback_trust() {
                        if next.revision() >= previous.revision() {
                            next.check_successor(&previous)?;
                            skipped += usize::from(next.revision() > previous.revision());
                            break;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                monitor
                    .set_mode(RaftDiscoveryMode::Active)
                    .await
                    .with_context(|| format!("resume discovery owner {index}"))
            })
            .await
            .with_context(|| {
                let state = monitor.page(None, 1).ok().flatten()
                    .map(|p| (p.phase, p.observed_revision, p.trust_age_ms, p.generation));
                format!("rejoin timeout at owner {index} after revision {}, phase/revision/age/generation {state:?}", previous.revision())
            })??;
            let page = monitor.page(None, 1)?.context("rejoined owner")?;
            ensure!(
                page.mode == RaftDiscoveryMode::Active
                    && page.generation == prior.generation + 1
                    && page.last_renewal.as_deref() == Some("resume")
                    && page.automatic_renewals == prior.automatic_renewals
            );
            let published = monitor.loopback_trust().context("published successor")?;
            ensure!(
                published.revision() >= page.observed_revision
                    && page.observed_revision > previous.revision()
            );
            published.check_successor(&previous)?;
            let id = monitor.loopback_observer();
            if let Some(initial) = service_boots.remove(&id) {
                let row = published
                    .services
                    .entries
                    .get(&id)
                    .context("missing resumed service")?;
                let current = super::Peer::from_service(id, row)?;
                ensure!(
                    published.node(id).is_none()
                        && !published.revoked(row.ad.certificate)
                        && current.generation.get() == page.generation
                        && current
                            == super::Peer {
                                generation: current.generation,
                                ..initial
                            },
                    "service boot changed on resume"
                );
            } else {
                ensure!(published.node(id).is_some(), "unknown managed survivor");
            }
            previous = published;
            if index % 100 == 0 {
                eprintln!("resumed {} of {} owners", index + 1, monitors.len());
            }
            if index + 1 == monitors.len() / 2 {
                Box::pin(checks.verify(rejoin::Stage::Rejoining)).await?;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        ensure!(service_boots.is_empty());
        if !services.is_empty() {
            eprintln!(
                "verified {} unchanged service boots outside the managed roster after resume",
                services.len()
            );
        }
        required_revision = previous.revision();
        eprintln!("resumed all survivors, {skipped} publishers observed a later verified revision");
        let observation = voter.observe_node(TIMEOUT).await.with_context(|| {
            let status = voter
                .discovery(None, 1)
                .ok()
                .flatten()
                .map(|page| (page.phase, page.observed_revision, page.trust_age_ms));
            format!(
                "after resume, voter closed={}, phase/revision/age {status:?}",
                voter.is_closed()
            )
        })?;
        ensure!(observation.fleet_boot.as_ref() == Some(&original));
    }
    ensure!(monitors.len() == total - 1);
    if trial != Trial::Active {
        Box::pin(super::partition_tests::after_resume(
            &rx,
            &monitors,
            services,
            required_revision,
            last_resume.context("missing final resume start")?,
        ))
        .await
        .context("after rejoining survivors")?;
    } else {
        converge(&rx, &monitors, total - 1, required_revision, services)
            .await
            .context("after isolated removal")?;
    }
    if trial != Trial::Active {
        ensure!(baseline.len() == monitors.len());
        Box::pin(checks.verify(rejoin::Stage::Converged)).await?;
        if let Some(recovery) = recovery {
            recovery.finish().await?;
        }
        let (mut admitted, mut failed, mut deferred, mut outbound) = (0, 0, 0, 0);
        let mut growth = 0;
        use super::observation::{DialOutcomes, Feed, DIAL_CLASSES};
        let mut classes = [DialOutcomes::default(); DIAL_CLASSES.len()];
        let (mut reduced, mut late, mut final_samples) = (0, 0, 0);
        for (monitor, before) in monitors.iter().zip(baseline) {
            let after = monitor.loopback_traffic();
            reduced += after.reduced - before.reduced;
            late += after.late - before.late;
            let samples = after.final_samples - before.final_samples;
            ensure!(samples <= 3);
            final_samples += samples;
            let (requests, failures, skipped, growing) = before.missing;
            let (sent, errors, paused, progress) = after.missing;
            let prior = before.failures;
            let transport = after.failures;
            let attempts = sent - requests;
            let misses = errors - failures;
            let failed_dials = (transport.outbound_errors - prior.outbound_errors)
                + (transport.outbound_timeouts - prior.outbound_timeouts);
            ensure!(misses <= attempts && misses <= failed_dials);
            ensure!(progress - growing <= paused - skipped);
            let mut classified = 0;
            let mut deadlines = 0;
            for (i, (_, purpose)) in DIAL_CLASSES.iter().enumerate() {
                let end = after.dials[i];
                let start = before.dials[i];
                let count = end.completed - start.completed;
                let lost = end.failed - start.failed;
                let expired = end.timed_out - start.timed_out;
                ensure!(expired <= lost && lost <= count);
                if *purpose == Some(Feed::Missing) {
                    ensure!(lost == misses && count <= attempts);
                }
                classes[i].completed += count;
                classes[i].failed += lost;
                classes[i].timed_out += expired;
                classified += lost;
                deadlines += expired;
            }
            ensure!(classified == failed_dials);
            ensure!(deadlines == transport.outbound_timeouts - prior.outbound_timeouts);
            growth += progress - growing;
            admitted += attempts;
            failed += misses;
            deferred += paused - skipped;
            outbound += failed_dials;
        }
        eprintln!("resume only: {outbound} outbound failures, missing peers: {admitted} admitted, {failed} failed, {deferred} deferred");
        eprintln!("resume cold: {reduced} reduced rounds, {late} late preferences");
        eprintln!("resume final: {final_samples} connected samples scheduled");
        for ((name, _), counts) in DIAL_CLASSES.iter().zip(classes) {
            eprintln!(
                "resume dials {name}: {} completed, {} failed, {} timed out",
                counts.completed, counts.failed, counts.timed_out
            );
        }
        eprintln!(
            "resume deferrals: {growth} during growth, {} during backoff",
            deferred - growth
        );
        if total == 1000 {
            ensure!(
                failed > 0 && growth > 0 && deferred > growth,
                "staged rejoin did not exercise retry pacing"
            );
        } else {
            ensure!((admitted, failed, deferred) == (0, 0, 0));
        }
    }
    for host in &cluster.hosts {
        let op = RaftCellsOperator::new(host);
        let page = op.discovery(None, 1)?.context("survivor discovery")?;
        ensure!(
            page.fresh
                && page.eligible_peers + page.remote_participants == total - 2
                && page.observed_peers == page.eligible_peers
        );
        ensure!(op.observe_node(TIMEOUT).await?.node.groups == 2);
    }
    Ok(())
}

fn suspended(monitor: &Monitor, revision: u64) -> Result<()> {
    let page = monitor.page(None, 1)?.context("suspended owner")?;
    ensure!(
        page.mode == RaftDiscoveryMode::TargetedOnly
            && page.phase == "suspended"
            && page.observed_peers == 0
            && page.exchange_age_ms.is_none()
            && page.observed_revision >= revision
            && monitor.next_probe().is_none()
    );
    Ok(())
}

// Run after joining the independent gossip workers. Keep the pre-failure
// trust cut to exercise readers that missed isolation, removal and enrollments.
async fn replace_after_removal(
    catalog: &cellule::raft::hosting::FleetCatalog,
    auth: &crate::raft::fleet_catalog::FleetHostAuthorization,
    before: crate::raft::fleet_catalog::FleetTrustSnapshot,
    spec: cellule::raft::hosting::FleetNodeSpec,
) -> Result<()> {
    use cellule::raft::hosting::FleetNodeState;
    use cellule::raft::verification::{FleetChange, FleetMutation, FleetTable};
    let reader = auth.trust_reader();
    let current = reader.refresh(Some(&before), TIMEOUT).await?;
    current.check_successor(&before)?;
    let count = before.nodes().len();
    ensure!(current.nodes().len() + 1 == count);
    let lost = before
        .nodes()
        .iter()
        .find(|host| current.node(host.node()).is_none())
        .context("terminal node still occupies a slot")?;
    let boot = lost.boot_binding()?;
    let mut cut = catalog.read(TIMEOUT).await?;
    let key = hex::encode(boot.node);
    let tombstone = catalog
        .get(&cut, FleetTable::Nodes, &key, TIMEOUT)
        .await?
        .context("permanent node")?;
    ensure!(
        catalog
            .describe_node(&cut, lost.node(), TIMEOUT)
            .await?
            .state
            == FleetNodeState::Removed
    );
    ensure!(catalog
        .authorize_host(&cut, lost.node(), TIMEOUT)
        .await
        .is_err());
    let erase = FleetMutation {
        id: 65000u128.to_be_bytes(),
        operation: 66000u128.to_be_bytes(),
        principal: "test".to_owned(),
        expected_revision: cut.revision(),
        changes: vec![FleetChange {
            table: FleetTable::Nodes,
            key: key.clone(),
            value: None,
        }],
    };
    ensure!(matches!(
        catalog.commit(&cut, &erase, TIMEOUT).await,
        Err(FleetCatalogError::Conflict)
    ));
    let standby = |n: u128| -> Result<_> {
        let mut spec = spec.clone();
        spec.node = NodeId::new(n.to_be_bytes())?;
        spec.disk = DiskLineage::new(n.to_be_bytes())?;
        spec.physical_host = IncarnationId::new(n.to_be_bytes())?;
        spec.storage_instance = Some(EngineInstanceId::new(n.to_be_bytes())?);
        spec.label = format!("replacement-{n}");
        Ok(spec)
    };
    for i in 0..3u128 {
        let mut duplicate = standby(70000 + i)?;
        match i {
            0 => duplicate.node = lost.node(),
            1 => duplicate.disk = lost.disk(),
            _ => duplicate.storage_instance = lost.storage_instance(),
        }
        let mut req = request(1, cut.revision());
        req.id = (71000 + i).to_be_bytes();
        req.operation = (72000 + i).to_be_bytes();
        ensure!(matches!(
            catalog.reserve_node(&cut, &req, &duplicate, TIMEOUT).await,
            Err(FleetCatalogError::Conflict)
        ));
        ensure!(matches!(
            catalog.register_node(&cut, &req, &duplicate, TIMEOUT).await,
            Err(FleetCatalogError::Conflict)
        ));
    }
    ensure!(catalog.read(TIMEOUT).await?.revision() == cut.revision());
    let limit = cellule_logic::raft_fleet::MAX_FLEET_NODES;
    // Exercise a short replacement on the small live test and cross the
    // previous permanent-record ceiling in the large managed trial.
    let additions = if count == 1000 { limit + 1 - count } else { 1 };
    for n in 0..additions as u128 {
        let replacement = standby(80000 + n)?;
        let mut req = request(1, cut.revision());
        req.id = (90000 + n).to_be_bytes();
        req.operation = (100000 + n).to_be_bytes();
        let added = catalog
            .register_node(&cut, &req, &replacement, TIMEOUT)
            .await?;
        cut = added.snapshot;
        let replay = catalog
            .register_node(&cut, &req, &replacement, TIMEOUT)
            .await?;
        ensure!(replay.applied_revision == added.applied_revision);
        if n == 0 {
            let host = catalog
                .authorize_host(&cut, replacement.node, TIMEOUT)
                .await?;
            let (_, old) = before
                .discovery_for(lost)
                .context("retired discovery leaf")?;
            ensure!(!current.revoked(old.certificate));
            let signer = crate::peer_probe::PeerProbeSigner::generate();
            ensure!(matches!(
                host.bind_boot(
                    replacement.storage_instance.unwrap(),
                    ProcessGeneration::new([95; 16])?,
                    ProposalId::new([96; 16])?,
                    signer.public_key_bytes(),
                    Some(old),
                    TIMEOUT
                )
                .await,
                Err(FleetCatalogError::Conflict)
            ));
            ensure!(catalog.read(TIMEOUT).await?.revision() == cut.revision());
            eprintln!("verified permanent discovery certificate reservation after removal");
        }
        ensure!(
            catalog
                .authorize_host(&cut, replacement.node, TIMEOUT)
                .await?
                .state()
                == FleetNodeState::Registered
        );
    }
    if count == 1000 {
        let mut req = request(1, cut.revision());
        req.id = 110000u128.to_be_bytes();
        ensure!(matches!(
            catalog
                .register_node(&cut, &req, &standby(120000)?, TIMEOUT)
                .await,
            Err(FleetCatalogError::Limit)
        ));
    }
    let next = reader.refresh(Some(&before), TIMEOUT).await?;
    next.check_successor(&before)?;
    let cold = reader.independent().refresh(None, TIMEOUT).await?;
    cold.check_successor(&next)?;
    ensure!(next.node(lost.node()).is_none() && next.nodes().len() == count - 1 + additions);
    ensure!(catalog.get(&cut, FleetTable::Nodes, &key, TIMEOUT).await? == Some(tombstone));
    eprintln!(
        "verified {} roster slots after {} lifetime registrations, with permanent identity claims",
        next.nodes().len(),
        count + additions
    );
    Ok(())
}
