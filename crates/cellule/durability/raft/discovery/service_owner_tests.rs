// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::{
    asyncrt::{self, ExecutionDomain},
    bucket::{Bucket, StorageBackend},
    peer_probe::PeerProbeSigner,
    raft::fleet_catalog::{
        FleetCatalog, FleetCatalogError, FleetNodeReservation, FleetNodeSpec,
        FleetReplicaSeparation, FleetRequestIdentity, FleetServiceRegistration, FleetSnapshot,
    },
};
use anyhow::{ensure, Context, Result};
use cellule_logic::consensus::{ClusterId, DiskLineage, EngineInstanceId, IncarnationId};
use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair};
use rustls::pki_types::PrivatePkcs8KeyDer;
use std::{collections::BTreeSet, net::SocketAddr, num::NonZeroU16, sync::Arc, time::Duration};
use tokio::{net::TcpListener, sync::watch};

const TIMEOUT: Duration = Duration::from_secs(15);

#[path = "issuer_tests.rs"]
mod issuer_tests;
#[path = "service_watch_tests.rs"]
mod watch_tests;

type Issuer = CertifiedIssuer<'static, KeyPair>;

pub(super) fn issuer() -> Result<Issuer> {
    let mut params = CertificateParams::new(Vec::<String>::new())?;
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    Ok(CertifiedIssuer::self_signed(params, KeyPair::generate()?)?)
}

pub(super) fn options(ca: &Issuer, addr: SocketAddr) -> Result<RaftFocaOptions> {
    let key = KeyPair::generate()?;
    let cert = CertificateParams::new(vec!["localhost".into()])?.signed_by(&key, ca)?;
    RaftFocaOptions::new(
        addr,
        addr,
        vec![ca.der().clone()],
        vec![cert.der().clone()],
        PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
    )
}

pub(super) async fn setup(
    domain: &ExecutionDomain,
    count: u16,
) -> Result<(FleetCatalog, FleetSnapshot)> {
    let store = Arc::new(object_store::memory::InMemory::new());
    let bucket = Bucket::from_clients(
        store.clone(),
        store,
        Arc::new(tests::NoListing),
        StorageBackend::S3,
        "discovery".into(),
        "".into(),
    )?;
    let catalog = FleetCatalog::new(
        domain,
        bucket,
        ClusterId::new([1; 16])?,
        IncarnationId::new([2; 16])?,
        "fleet/",
    )?;
    let cut = catalog
        .initialize_with_discovery_partitions(
            FleetReplicaSeparation::PhysicalHosts,
            NonZeroU16::new(count).unwrap(),
            TIMEOUT,
        )
        .await?;
    Ok((catalog, cut))
}

pub(super) fn request(cut: &FleetSnapshot, n: u128) -> FleetRequestIdentity {
    FleetRequestIdentity {
        id: n.to_be_bytes(),
        operation: (n + 500_000).to_be_bytes(),
        principal: "service-test".into(),
        expected_revision: cut.revision(),
    }
}

fn spec(n: u128) -> FleetNodeSpec {
    FleetNodeSpec {
        node: NodeId::new(n.to_be_bytes()).unwrap(),
        disk: DiskLineage::new(n.to_be_bytes()).unwrap(),
        physical_host: IncarnationId::new(n.to_be_bytes()).unwrap(),
        label: format!("host-{n}"),
        server_name: "localhost".into(),
        capability_digest: [3; 32],
        storage_instance: None,
    }
}

pub(super) async fn reserve(
    catalog: &FleetCatalog,
    cut: &mut FleetSnapshot,
    n: u128,
) -> Result<FleetServiceRegistration> {
    reserve_capability(catalog, cut, n, [3; 32]).await
}

pub(super) async fn reserve_capability(
    catalog: &FleetCatalog,
    cut: &mut FleetSnapshot,
    n: u128,
    capability_digest: [u8; 32],
) -> Result<FleetServiceRegistration> {
    let spec = FleetNodeSpec {
        capability_digest,
        ..spec(n)
    };
    let reserve = request(cut, n);
    *cut = catalog
        .reserve_node(cut, &reserve, &spec, TIMEOUT)
        .await?
        .snapshot;
    Ok(FleetServiceRegistration {
        reservation: FleetNodeReservation {
            id: reserve.id,
            spec,
        },
        process: ProcessGeneration::new(n.to_be_bytes())?,
        address: ([127, 0, 0, 1], (n + 2000) as u16).into(),
        replaces: None,
    })
}

pub(super) async fn publish(
    catalog: &FleetCatalog,
    cut: &mut FleetSnapshot,
    n: u128,
    tls: &RaftFocaOptions,
) -> Result<(FleetServiceRegistration, ProposalId)> {
    let registration = reserve(catalog, cut, n).await?;
    // Use a distinct request space from the managed fixture's retirement
    // probes (71,000..71,002) even in the full mixed-role run.
    let req = request(cut, (1 << 64) + n);
    *cut = catalog
        .publish_discovery_service(cut, &req, &registration, tls, TIMEOUT)
        .await?
        .snapshot;
    Ok((registration, ProposalId::new(req.id)?))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn periodic_services_share_only_the_next_read_and_keep_direct_checks() -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let (catalog, initial) = setup(&domain, 1).await?;
    let old = catalog.base_trust(None, TIMEOUT).await?;
    let clients: Vec<_> = (0..1000)
        .map(|_| catalog.owned_client(catalog.service_domain()))
        .collect();
    domain
        .run(async {
            let gets = || catalog.object_traffic().authority.gets;
            let start = gets();
            let polls = futures_util::future::join_all(
                clients
                    .iter()
                    .map(|c| c.periodic_service_trust(&old, TIMEOUT)),
            );
            // A direct read cannot use or satisfy a service poll, even if
            // issued while the service queue is still collecting.
            let (refreshed, direct) =
                tokio::join!(biased; polls, catalog.base_trust(Some(&old), TIMEOUT));
            assert_eq!(direct?.revision(), old.revision());
            for result in refreshed {
                assert_eq!(result?.revision(), old.revision());
            }
            assert_eq!(gets() - start, 4);
            assert!(matches!(
                catalog
                    .periodic_service_trust(&old, Duration::from_millis(10))
                    .await,
                Err(FleetCatalogError::Unconfirmed)
            ));
            assert_eq!(gets() - start, 4);
            catalog.periodic_service_trust(&old, TIMEOUT).await?;
            assert_eq!(gets() - start, 6);
            // A single roster change must not fan out to one immutable
            // index read per listener. Compare with one independent poll.
            let member = spec(7);
            catalog
                .register_node(&initial, &request(&initial, 7), &member, TIMEOUT)
                .await?;
            let changed = gets();
            let fresh = futures_util::future::join_all(
                clients
                    .iter()
                    .map(|c| c.periodic_service_trust(&old, TIMEOUT)),
            )
            .await;
            for result in fresh {
                let trust = result?;
                trust.check_successor(&old)?;
                assert!(trust.node(member.node).is_some());
            }
            let shared = gets() - changed;
            assert!((3..10).contains(&shared));
            let independent = gets();
            catalog.base_trust(Some(&old), TIMEOUT).await?;
            assert!(gets() - independent >= shared);
            Ok::<_, anyhow::Error>(())
        })
        .await??;
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_partition_requires_the_same_head_domain_and_partition() -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let other = ExecutionDomain::new(tokio::runtime::Handle::current());
    let (catalog, mut snapshot) = setup(&domain, 2).await?;
    let ca = issuer()?;
    let tls = options(&ca, "127.0.0.1:20001".parse()?)?;
    let (service, _) = publish(&catalog, &mut snapshot, 1, &tls).await?;
    let id = service.reservation.spec.node;
    let first = catalog.base_trust(None, TIMEOUT).await?;
    let reader = catalog.owned_client(catalog.service_domain());
    let mut a = first.clone();
    let mut b = first.clone();
    tokio::try_join!(
        catalog.project_services(id, &mut a, None, TIMEOUT),
        reader.project_services(id, &mut b, None, TIMEOUT)
    )?;
    assert!(Arc::ptr_eq(&a.services, &b.services));
    assert!(a.services.entries.contains_key(&id));
    let before = catalog.object_traffic().authority.gets;
    let mut c = first.clone();
    reader.project_services(id, &mut c, None, TIMEOUT).await?;
    assert_eq!(catalog.object_traffic().authority.gets, before);
    let isolated = catalog.owned_client(other.services().domain_token().context("second domain")?);
    let mut separate = first.clone();
    isolated
        .project_services(id, &mut separate, None, TIMEOUT)
        .await?;
    assert!(!Arc::ptr_eq(&a.services, &separate.services));
    assert!(catalog.object_traffic().authority.gets > before);
    let different = (2..128)
        .map(|n| spec(n).node)
        .find(|n| first.partition_of(*n) != first.partition_of(id))
        .context("second partition")?;
    let mut empty = first.clone();
    catalog
        .project_services(different, &mut empty, None, TIMEOUT)
        .await?;
    assert!(empty.services.entries.is_empty());

    let resolve = || {
        catalog.shared_service_status(id, TIMEOUT, crate::bucket::CatalogPurpose::ClientResolve, 0)
    };
    let gets = || catalog.object_traffic().authority.gets;
    let cold = gets();
    assert!(resolve().await?.is_some());
    let reads = gets() - cold;
    let warm = gets();
    assert!(resolve().await?.is_some());
    assert_eq!(gets() - warm, 2);
    assert!(reads > 2);
    let direct = gets();
    catalog.resolve_service(id, TIMEOUT).await?;
    assert_eq!(gets() - direct, reads);

    let request = request(&snapshot, 21);
    catalog
        .revoke_discovery_certificate(&snapshot, &request, tls.advertise.certificate, TIMEOUT)
        .await?;
    let mut denied = catalog.base_trust(None, TIMEOUT).await?;
    catalog
        .project_services(id, &mut denied, None, TIMEOUT)
        .await?;
    assert!(!Arc::ptr_eq(&a.services, &denied.services));
    assert!(denied.revoked(tls.advertise.certificate));
    assert!(matches!(resolve().await, Err(FleetCatalogError::Conflict)));
    other.shutdown().await;
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn service_replacement_revocation_and_withdrawal_fence_old_owners() -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let (catalog, mut cut) = setup(&domain, 1).await?;
    let ca = issuer()?;
    let a = TcpListener::bind("127.0.0.1:0").await?;
    let old = options(&ca, a.local_addr()?)?;
    let (mut service, boot) = publish(&catalog, &mut cut, 1, &old).await?;
    let id = service.reservation.spec.node;
    ensure!(cut.discovery_service_count() == 1 && cut.node_reservation_count() == 1);
    ensure!(catalog.authorize_host(&cut, id, TIMEOUT).await.is_err());
    ensure!(catalog
        .topology_view(&cut, 1, TIMEOUT)
        .await?
        .nodes
        .is_empty());
    let req = request(&cut, 10);
    ensure!(matches!(
        catalog
            .register_reserved_node(&cut, &req, &service.reservation, TIMEOUT)
            .await,
        Err(FleetCatalogError::Conflict)
    ));
    ensure!(matches!(
        catalog
            .cancel_node_reservation(&cut, &req, id, service.reservation.id, TIMEOUT)
            .await,
        Err(FleetCatalogError::Conflict)
    ));
    let owner = Arc::new(FleetDiscoveryListener::new(
        &catalog,
        id,
        boot,
        service.process,
        old.clone(),
    )?);
    let (_keep, stop) = watch::channel(false);
    let running = owner.clone();
    let done = stop.clone();
    let task = domain.spawn(async move { running.run_bound(a, done).await })?;
    wait_running(&domain, &owner).await?;
    let addr = old.bind;
    let next = options(&ca, addr)?;
    ensure!(matches!(
        catalog
            .publish_discovery_service(&cut, &req, &service, &next, TIMEOUT)
            .await,
        Err(FleetCatalogError::Conflict)
    ));
    service.replaces = Some(boot);
    service.process = ProcessGeneration::new([12; 16])?;
    service.address.set_port(4000);
    ensure!(matches!(
        catalog
            .publish_discovery_service(&cut, &req, &service, &old, TIMEOUT)
            .await,
        Err(FleetCatalogError::Conflict)
    ));
    let replacement = catalog
        .publish_discovery_service(&cut, &req, &service, &next, TIMEOUT)
        .await?;
    cut = replacement.snapshot;
    let updated = catalog
        .resolve_service(id, TIMEOUT)
        .await?
        .context("current endpoint")?;
    ensure!(
        updated.process == service.process
            && updated.address == service.address
            && updated.discovery_certificate == next.advertise.certificate
            && updated.boot.bytes() == req.id
    );
    ensure!(domain
        .run(asyncrt::timeout(TIMEOUT, task))
        .await?
        .map_err(|_| anyhow::anyhow!("old owner failed to stop"))??
        .is_err());
    let req2 = request(&cut, 11);
    ensure!(matches!(
        catalog
            .withdraw_discovery_service(&cut, &req2, id, boot, TIMEOUT)
            .await,
        Err(FleetCatalogError::Conflict)
    ));
    let new = Arc::new(FleetDiscoveryListener::new(
        &catalog,
        id,
        updated.boot,
        service.process,
        next.clone(),
    )?);
    let running = new.clone();
    let task = domain.spawn(async move { running.run(stop).await })?;
    wait_running(&domain, &new).await?;
    cut = catalog
        .revoke_discovery_certificate(&cut, &req2, next.advertise.certificate, TIMEOUT)
        .await?
        .snapshot;
    ensure!(matches!(
        catalog.resolve_service(id, TIMEOUT).await,
        Err(FleetCatalogError::Conflict)
    ));
    ensure!(domain
        .run(asyncrt::timeout(TIMEOUT, task))
        .await?
        .map_err(|_| anyhow::anyhow!("revoked owner failed to stop"))??
        .is_err());
    let remove = request(&cut, 12);
    cut = catalog
        .withdraw_discovery_service(&cut, &remove, id, updated.boot, TIMEOUT)
        .await?
        .snapshot;
    ensure!(
        catalog.resolve_service(id, TIMEOUT).await?.is_none() && cut.discovery_service_count() == 0
    );
    cut = catalog
        .register_reserved_node(&cut, &request(&cut, 13), &service.reservation, TIMEOUT)
        .await?
        .snapshot;
    let host = catalog.authorize_host(&cut, id, TIMEOUT).await?;
    let key = PeerProbeSigner::generate();
    ensure!(matches!(
        host.bind_boot(
            EngineInstanceId::new([61; 16])?,
            service.process,
            ProposalId::new([62; 16])?,
            key.public_key_bytes(),
            Some(old.advertise),
            TIMEOUT
        )
        .await,
        Err(FleetCatalogError::Conflict)
    ));
    ensure!(
        catalog
            .publish_discovery_service(&cut, &req, &service, &next, TIMEOUT)
            .await?
            .applied_revision
            == updated.revision
    );
    ensure!(catalog.resolve_service(id, TIMEOUT).await?.is_none());
    domain.shutdown().await;
    Ok(())
}

async fn wait_running(domain: &ExecutionDomain, owner: &FleetDiscoveryListener) -> Result<()> {
    domain
        .run(async {
            let start = asyncrt::mono_ms();
            while !owner
                .page(None, 1)?
                .is_some_and(|p| p.fresh && p.generation == 1)
            {
                ensure!(
                    asyncrt::mono_ms() - start < 10_000,
                    "service startup deadline"
                );
                asyncrt::sleep(Duration::from_millis(20)).await;
            }
            Ok(())
        })
        .await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn convergence_waits_for_the_last_boot_revision_even_in_reverse_order() -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let (catalog, mut cut) = setup(&domain, 2).await?;
    let ca = issuer()?;
    let mut peers = Vec::new();
    let mut cuts = Vec::new();
    for n in [1, 2] {
        let socket = TcpListener::bind("127.0.0.1:0").await?;
        let tls = options(&ca, socket.local_addr()?)?;
        let (service, boot) = publish(&catalog, &mut cut, n, &tls).await?;
        peers.push(Peer {
            node: service.reservation.spec.node,
            service_only: true,
            process: service.process,
            boot,
            epoch: cut.revision(),
            generation: std::num::NonZeroU64::MIN,
        });
        cuts.push(catalog.base_trust(None, TIMEOUT).await?);
    }
    peers.reverse();
    let (tx, rx) = watch::channel((0, cuts[0].clone()));
    let mut barrier = Box::pin(partition_tests::wait_for_publications(&rx, &peers));
    ensure!(futures_util::poll!(barrier.as_mut()).is_pending());
    tx.send_replace((0, cuts[1].clone()));
    barrier.await?;
    ensure!(rx.borrow().1.service_count == 2);
    let (tx, stale) = watch::channel((0, cuts[0].clone()));
    drop(tx);
    ensure!(partition_tests::wait_for_publications(&stale, &peers)
        .await
        .is_err());
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn staged_reservations_size_probes_without_publishing_members() -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let (catalog, mut cut) = setup(&domain, 2).await?;
    for n in 1..=128 {
        reserve(&catalog, &mut cut, n).await?;
    }
    let before = catalog.base_trust(None, TIMEOUT).await?;
    ensure!(!managed::large_at_start(false, &before));
    ensure!(managed::large_at_start(true, &before));
    reserve(&catalog, &mut cut, 129).await?;
    let updated = catalog.base_trust(Some(&before), TIMEOUT).await?;
    let cold = catalog.base_trust(None, TIMEOUT).await?;
    for trust in [updated, cold] {
        ensure!(managed::large_at_start(false, &trust));
        ensure!(trust.nodes().is_empty() && trust.service_count == 0);
        ensure!(trust.participants().next().is_none());
    }
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn registered_service_gives_peers_one_poll_before_announcing() -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let (catalog, mut cut) = setup(&domain, 1).await?;
    let ca = issuer()?;
    // The only possible seed records the first TCP dial. It deliberately
    // sends nothing, so no probe or reply can trigger an earlier connection.
    let seed = TcpListener::bind("127.0.0.1:0").await?;
    let seed_tls = options(&ca, seed.local_addr()?)?;
    publish(&catalog, &mut cut, 1, &seed_tls).await?;
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let reg = reserve(&catalog, &mut cut, 2).await?;
    let owner = FleetDiscoveryListener::for_registration(
        &catalog,
        request(&cut, 3),
        reg,
        options(&ca, socket.local_addr()?)?,
    )?;
    let (end, stop) = watch::channel(false);
    let elapsed = domain
        .run(async {
            let start = asyncrt::mono_ms();
            let task = domain.spawn(async move { owner.run_bound(socket, stop).await })?;
            let accepted = asyncrt::timeout(Duration::from_secs(5), seed.accept()).await;
            let elapsed = asyncrt::mono_ms() - start;
            end.send_replace(true);
            task.await??;
            accepted.map_err(|_| anyhow::anyhow!("service failed to announce"))??;
            Ok::<_, anyhow::Error>(elapsed)
        })
        .await??;
    domain.shutdown().await;
    ensure!(elapsed >= 500, "announced after only {elapsed} ms");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn service_defunct_renews_the_exact_boot_and_rejects_stale_replay() -> Result<()> {
    use foca::{Codec, Header, Message};
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let (catalog, mut cut) = setup(&domain, 1).await?;
    let ca = issuer()?;
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let tls = options(&ca, socket.local_addr()?)?;
    let (service, boot) = publish(&catalog, &mut cut, 1, &tls).await?;
    let id = service.reservation.spec.node;
    let other = TcpListener::bind("127.0.0.1:0").await?;
    let sender = options(&ca, other.local_addr()?)?;
    let (other_service, _) = publish(&catalog, &mut cut, 2, &sender).await?;
    let source = other_service.reservation.spec.node;
    let owner = Arc::new(FleetDiscoveryListener::new(
        &catalog,
        id,
        boot,
        service.process,
        tls.clone(),
    )?);
    let (shutdown, stop) = watch::channel(false);
    let listener = owner.clone();
    let task = domain.spawn(async move { listener.run_bound(socket, stop).await })?;
    let outcome = domain
        .run(async {
            wait_running(&domain, &owner).await?;
            let trust = owner.monitor().loopback_trust().context("service trust")?;
            let before = catalog.object_traffic();
            ensure!(matches!(
                catalog
                    .renew_service(&trust, id, &sender, || false, TIMEOUT)
                    .await,
                Err(FleetCatalogError::Conflict)
            ));
            let mut scope = [0; 64];
            scope[..16].copy_from_slice(&trust.cluster().bytes());
            scope[16..32].copy_from_slice(&trust.fleet());
            scope[32..].copy_from_slice(&trust.catalog());
            let src = Peer::from_service(source, &trust.services.entries[&source])?;
            let dst = Peer::from_service(id, &trust.services.entries[&id])?;
            let sample =
                seeds::ResumeSeeds::capture(&trust, id, &mut asyncrt::rng("service-sample-test"))?;
            ensure!(sample.sampled() == [src]);
            let roster = Roster::from([(id, dst), (source, src)]);
            let mut packet = Vec::new();
            codec::Wire(&roster).encode_header(
                &Header {
                    src,
                    dst,
                    src_incarnation: 0,
                    message: Message::TurnUndead,
                },
                &mut packet,
            )?;
            // Retirement can close the request before its receipt. Only the
            // successor in the catalog proves that the notification took effect.
            let _ = sender
                .send(
                    tls.advertise,
                    "localhost".into(),
                    scope,
                    packet.clone().into(),
                )
                .await;
            let start = asyncrt::mono_ms();
            loop {
                let page = owner.page(None, 10)?.context("service observations")?;
                if page.generation == 2 && page.automatic_renewals == 1 {
                    ensure!(page.last_renewal.as_deref() == Some("defunct") && page.fresh);
                    break;
                }
                ensure!(
                    asyncrt::mono_ms() - start < 15_000,
                    "unconfirmed service rejoin"
                );
                asyncrt::sleep(Duration::from_millis(50)).await;
            }
            let endpoint = catalog.resolve_service(id, TIMEOUT).await?.unwrap();
            ensure!(
                endpoint.boot == boot
                    && endpoint.process == service.process
                    && endpoint.revision == cut.revision() + 1
            );
            let committed = catalog.object_traffic();
            let puts = committed.activity.discovery_renewal.puts;
            ensure!(puts > before.activity.discovery_renewal.puts);
            ensure!(
                committed.authority.puts - before.authority.puts
                    == puts - before.activity.discovery_renewal.puts
            );
            let replay = catalog
                .renew_service(&trust, id, &tls, || false, TIMEOUT)
                .await?;
            ensure!(replay == endpoint.revision);
            let after = catalog.object_traffic();
            ensure!(
                after.activity.discovery_renewal.gets > committed.activity.discovery_renewal.gets
            );
            ensure!(after.activity.discovery_renewal.puts == puts);
            ensure!(after.authority.puts == committed.authority.puts);
            let before = owner.page(None, 1)?.unwrap().rejected_frames;
            ensure!(sender
                .send(tls.advertise, "localhost".into(), scope, packet.into())
                .await
                .is_err());
            ensure!(owner.page(None, 1)?.unwrap().rejected_frames > before);
            ensure!(catalog.read(TIMEOUT).await?.revision() == replay);
            // An automatic renewal and two manual resumes spend the same
            // three slots. A further resume must neither publish nor bind.
            for generation in [3, 4] {
                owner
                    .set_discovery_mode(RaftDiscoveryMode::TargetedOnly)
                    .await?;
                owner.set_discovery_mode(RaftDiscoveryMode::Active).await?;
                let page = owner.page(None, 1)?.context("resumed service")?;
                ensure!(page.generation == generation && page.automatic_renewals == 1);
            }
            owner
                .set_discovery_mode(RaftDiscoveryMode::TargetedOnly)
                .await?;
            let before = catalog.object_traffic();
            for mode in [RaftDiscoveryMode::ObserveOnly, RaftDiscoveryMode::Active] {
                let result = owner.set_discovery_mode(mode).await;
                ensure!(matches!(result, Err(error) if error.to_string().contains("rate limited")));
            }
            let page = owner.page(None, 1)?.context("limited service")?;
            ensure!(
                page.phase == "suspended"
                    && page.mode == RaftDiscoveryMode::TargetedOnly
                    && page.renewals == 3
                    && page.automatic_renewals == 1
                    && page.generation == 4
                    && page.fresh
                    && page.last_renewal.as_deref() == Some("resume")
            );
            ensure!(catalog.object_traffic().authority.puts == before.authority.puts);
            ensure!(catalog.read(TIMEOUT).await?.revision() == replay + 2);
            let _released = TcpListener::bind(tls.advertise.address).await?;
            let retained = catalog
                .resolve_service(id, TIMEOUT)
                .await?
                .context("lost service boot")?;
            ensure!(retained.boot == boot && retained.process == service.process);
            Ok::<_, anyhow::Error>(())
        })
        .await?;
    shutdown.send_replace(true);
    task.await??;
    domain.shutdown().await;
    outcome
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_and_service_owners_share_only_partition_local_gossip() -> Result<()> {
    mixed(24, 3).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "10,000 authenticated service publications with TLS preflight and cold partition reads"]
async fn ten_thousand_service_boots_project_only_the_selected_partition() -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let (catalog, mut cut) = setup(&domain, 40).await?;
    let ca = issuer()?;
    let mut expected = BTreeMap::<u16, BTreeMap<NodeId, [u8; 32]>>::new();
    for n in 1..=10_000 {
        let tls = options(&ca, ([127, 0, 0, 1], (n + 20_000) as u16).into())?;
        let (reg, _) = publish(&catalog, &mut cut, n, &tls).await?;
        let node = reg.reservation.spec.node;
        expected
            .entry(cut.discovery_partition(node))
            .or_default()
            .insert(node, tls.advertise.certificate);
        if n % 1000 == 0 {
            eprintln!("verified service publications: {n}");
        }
    }
    ensure!(cut.node_reservation_count() == 10_000 && cut.discovery_service_count() == 10_000);
    ensure!(catalog
        .topology_view(&cut, 1, TIMEOUT)
        .await?
        .nodes
        .is_empty());
    let client = catalog.owned_client(catalog.service_domain());
    let base = client.base_trust(None, TIMEOUT).await?;
    ensure!(base.nodes().is_empty() && base.services.entries.is_empty());
    ensure!(expected.len() == 40);
    let mut total = 0;
    let mut largest = 0;
    for (partition, group) in expected {
        let mut view = base.clone();
        let (&id, &leaf) = group.first_key_value().unwrap();
        client
            .project_services(id, &mut view, None, TIMEOUT)
            .await?;
        ensure!(view.services.entries.len() == group.len());
        for (&member, binding) in &view.services.entries {
            ensure!(group.get(&member) == Some(&binding.ad.certificate));
        }
        let endpoint = client
            .resolve_service(id, TIMEOUT)
            .await?
            .context("targeted lookup")?;
        ensure!(
            endpoint.node == id
                && endpoint.discovery_certificate == leaf
                && endpoint.partition == partition
        );
        largest = largest.max(group.len());
        total += group.len();
    }
    ensure!(total == 10_000 && largest <= 512);
    eprintln!("verified {total} TLS bindings across 40 partitions, largest projection {largest}, no managed slots");
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 10)]
#[ignore = "2,048 service-only listeners and a managed owner on real loopback TLS"]
async fn two_thousand_service_owners_and_a_managed_boot() -> Result<()> {
    mixed(2048, 16).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 10)]
#[ignore = "dedicated host with 10,001 simultaneous TLS listeners and independent catalog polling"]
async fn ten_thousand_service_owners_and_a_managed_boot() -> Result<()> {
    mixed(10_000, 80).await
}

async fn mixed(count: u128, partitions: u16) -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let (catalog, mut cut) = setup(&domain, partitions).await?;
    let ca = issuer()?;
    let managed = spec(1);
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let tls = options(&ca, socket.local_addr()?)?;
    cut = catalog
        .register_node(&cut, &request(&cut, 1), &managed, TIMEOUT)
        .await?
        .snapshot;
    let auth = catalog.authorize_host(&cut, managed.node, TIMEOUT).await?;
    let key = PeerProbeSigner::generate();
    let auth = auth
        .bind_boot(
            EngineInstanceId::new([1; 16])?,
            ProcessGeneration::new([2; 16])?,
            ProposalId::new([3; 16])?,
            key.public_key_bytes(),
            Some(tls.advertise),
            TIMEOUT,
        )
        .await?;
    cut = catalog.read(TIMEOUT).await?;
    let managed = Service {
        monitor: Monitor::default(),
        options: tls,
        listener: Some(socket),
        local: managed.node,
        revision: 1,
        hints: Queue::default(),
    };
    let managed_hints = managed.hints.clone();
    let mut members = Vec::new();
    let mut groups = BTreeMap::<u16, BTreeSet<NodeId>>::new();
    let mut next_port = 17_000u16;
    let mut candidate = None;
    groups
        .entry(cut.discovery_partition(managed.local))
        .or_default()
        .insert(managed.local);
    for n in 2..=count + 1 {
        let socket = if count > 2048 {
            // Keep outgoing probe ports available. Never displace a listener.
            loop {
                ensure!(next_port < 32_000, "insufficient loopback ports");
                let port = next_port;
                next_port += 1;
                match TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, port)).await {
                    Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => continue,
                    other => break other?,
                }
            }
        } else {
            TcpListener::bind("127.0.0.1:0").await?
        };
        let tls = options(&ca, socket.local_addr()?)?;
        let (reg, boot) = publish(&catalog, &mut cut, n, &tls).await?;
        if n % 1000 == 0 {
            eprintln!("prepared {} service listeners", n - 1);
        }
        let node = reg.reservation.spec.node;
        groups
            .entry(cut.discovery_partition(node))
            .or_default()
            .insert(node);
        let owner = FleetDiscoveryListener::new(&catalog, node, boot, reg.process, tls)?;
        if candidate.is_none()
            && cut.discovery_partition(node) != cut.discovery_partition(managed.local)
        {
            candidate = Some((members.len(), reg));
        }
        members.push((Arc::new(owner), socket));
    }
    ensure!(
        cut.discovery_service_count() as u128 == count
            && cut.node_reservation_count() as u128 == count
    );
    ensure!(groups.len() == usize::from(partitions) && groups.values().all(|g| g.len() > 1));
    let managed_id = managed.local;
    let (slot, mut replacement) = candidate.context("no remote service")?;
    let remote = replacement.reservation.spec.node;
    let resolved = catalog.resolve_service(remote, TIMEOUT).await?.unwrap();
    ensure!(resolved.partition != cut.discovery_partition(managed_id) && resolved.node == remote);
    let trust = auth.trust_snapshot(TIMEOUT).await?;
    ensure!(trust.nodes().len() == 1 && trust.services.entries.is_empty());
    let task_domain = &domain;
    let exercise = move |_: watch::Receiver<Trust>, monitors: Vec<Monitor>| async move {
        let (shutdown, stop) = watch::channel(false);
        let mut tasks = Vec::new();
        let mut owners = Vec::new();
        for (member, socket) in members {
            let done = stop.clone();
            owners.push(member.clone());
            tasks.push(task_domain.spawn(async move { member.run_bound(socket, done).await })?);
            if owners.len() % 256 == 0 {
                eprintln!("started {} service owners", owners.len());
            }
            if count > 64 {
                asyncrt::sleep(Duration::from_millis(15)).await;
            }
        }
        let mut retired = None;
        let check_coverage = async {
            let mut expected = resolved.clone();
            let mut replaced_epoch = None;
            for round in 0..2 {
                check_mixed_coverage(
                    &catalog,
                    &cut,
                    &owners,
                    &monitors[0],
                    managed_id,
                    &groups,
                    replaced_epoch,
                )
                .await?;
                ensure!(managed_hints.lock().is_empty());
                let target = catalog
                    .resolve_service(remote, TIMEOUT)
                    .await?
                    .context("remote service after convergence")?;
                ensure!(target.revision >= expected.revision);
                expected.revision = target.revision;
                ensure!(target == expected);
                if round == 1 {
                    eprintln!("verified full coverage after remote service replacement");
                    break;
                }
                // Publish a new process and leaf while the old listener and all
                // its observers are still live. Resolve before starting the
                // successor, so success cannot depend on a gossip exchange.
                let socket = TcpListener::bind("127.0.0.1:0").await?;
                let tls = options(&ca, socket.local_addr()?)?;
                replacement.replaces = Some(resolved.boot);
                replacement.process = ProcessGeneration::new([57; 16])?;
                replacement.address.set_port(16_001);
                let head = catalog.read(TIMEOUT).await?;
                let req = request(&head, 1 << 80);
                let commit = catalog
                    .publish_discovery_service(&head, &req, &replacement, &tls, TIMEOUT)
                    .await?;
                retired = Some(slot);
                replaced_epoch = Some((remote, commit.applied_revision));
                ensure!(commit.snapshot.discovery_service_count() == cut.discovery_service_count());
                expected.boot = ProposalId::new(req.id)?;
                expected.address = replacement.address;
                expected.process = replacement.process;
                expected.discovery_certificate = tls.advertise.certificate;
                expected.revision = commit.applied_revision;
                let fresh = catalog
                    .owned_client(catalog.service_domain())
                    .resolve_service(remote, TIMEOUT)
                    .await?
                    .context("replacement lookup before join")?;
                ensure!(fresh.revision >= expected.revision);
                expected.revision = fresh.revision;
                ensure!(
                    fresh == expected
                        && fresh.boot != resolved.boot
                        && fresh.discovery_certificate != resolved.discovery_certificate
                );
                let successor = Arc::new(FleetDiscoveryListener::new(
                    &catalog,
                    remote,
                    expected.boot,
                    expected.process,
                    tls,
                )?);
                owners[slot] = successor.clone();
                let done = stop.clone();
                tasks.push(
                    task_domain.spawn(async move { successor.run_bound(socket, done).await })?,
                );
                eprintln!("verified remote replacement before gossip startup, reconverging");
            }
            if count < 64 {
                change_local_service(&catalog, &ca, managed_id, &monitors[0]).await?;
                ensure!(managed_hints.lock().is_empty());
            }
            Ok::<_, anyhow::Error>(())
        };
        let observed = check_coverage.await;
        shutdown.send_replace(true);
        let mut failures = BTreeMap::new();
        for (index, task) in futures_util::future::join_all(tasks)
            .await
            .into_iter()
            .enumerate()
        {
            let result = task?;
            if Some(index) == retired {
                ensure!(
                    result.is_err_and(|e| e
                        .to_string()
                        .contains("superseded or revoked discovery service")),
                    "original service listener did not detect replacement"
                );
                continue;
            }
            if let Err(error) = result {
                *failures.entry(error.to_string()).or_insert(0usize) += 1;
            }
        }
        ensure!(
            failures.is_empty(),
            "listener failures {failures:?}, convergence {observed:?}"
        );
        observed
    };
    let result = domain
        .run(tests::with_owners(
            &domain,
            &tokio::runtime::Handle::current(),
            vec![managed],
            vec![key],
            trust,
            exercise,
        ))
        .await?;
    domain.shutdown().await;
    result
}

// Both rounds require every observer on one current revision. After a
// replacement, every observer in the remote partition must see its new epoch.
async fn check_mixed_coverage(
    catalog: &FleetCatalog,
    cut: &FleetSnapshot,
    owners: &[Arc<FleetDiscoveryListener>],
    managed: &Monitor,
    managed_id: NodeId,
    groups: &BTreeMap<u16, BTreeSet<NodeId>>,
    replacement: Option<(NodeId, u64)>,
) -> Result<()> {
    let start = asyncrt::mono_ms();
    loop {
        let mut seen = 0usize;
        let mut fresh = 0usize;
        let mut failures = 0u64;
        let mut hints = 0;
        let mut checked = 0;
        let mut renewals = 0;
        let mut inbound = 0;
        let mut outbound = 0;
        let mut phases = BTreeMap::new();
        let mut observers = BTreeSet::new();
        let mut revisions = BTreeSet::new();
        let pages = owners
            .iter()
            .map(|o| o.page(None, 256))
            .chain(std::iter::once_with(|| managed.page(None, 256)));
        for (index, page) in pages.enumerate() {
            if index % 64 == 63 {
                tokio::task::yield_now().await;
            }
            let Some(page) = page? else { continue };
            revisions.insert(page.observed_revision);
            checked += usize::from(page.fresh);
            renewals += page.automatic_renewals;
            inbound += page.connection_failures.inbound_timeouts;
            outbound += page.connection_failures.outbound_timeouts;
            *phases.entry(page.phase).or_insert(0usize) += 1;
            let node = NodeId::new(hex::decode(page.observer)?.try_into().unwrap())?;
            ensure!(observers.insert(node), "duplicate discovery observer");
            let local = &groups[&cut.discovery_partition(node)];
            ensure!(local.contains(&node), "unpublished discovery observer");
            ensure!(
                page.partition == cut.discovery_partition(node)
                    && usize::from(page.partitions) == groups.len()
            );
            ensure!(
                page.eligible_peers + 1 == local.len()
                    && page.next_cursor.is_none()
                    && page.remote_participants + local.len() == owners.len() + 1
            );
            let mut listed = BTreeSet::new();
            for entry in page.members {
                let id = NodeId::new(hex::decode(entry.node)?.try_into().unwrap())?;
                if let Some((_, epoch)) = replacement
                    .filter(|&(remote, epoch)| id == remote && page.observed_revision >= epoch)
                {
                    ensure!(entry.epoch == epoch, "stale service on a current page");
                }
                ensure!(
                    local.contains(&id)
                        && id != node
                        && listed.insert(id)
                        && entry.service_only == (id != managed_id)
                );
            }
            ensure!(listed.len() + 1 == local.len());
            if page.fresh && page.exchange_age_ms.is_some_and(|a| a < 30_000) {
                fresh += 1;
            }
            seen += page.observed_peers;
            failures += page.failed_connections;
            hints += page.proposed_refreshes;
        }
        let required: usize = groups.values().map(|s| s.len() * (s.len() - 1)).sum();
        eprintln!("mixed TLS: {fresh}/{} fresh, {seen}/{required} directed observations, {failures} failed, {hints} proposed",owners.len()+1);
        eprintln!("authority: {checked} fresh, {renewals} renewed, {inbound} inbound and {outbound} outbound timeouts, {phases:?}");
        if fresh == owners.len() + 1
            && seen == required
            && revisions.len() == 1
            && revisions.contains(&catalog.read(TIMEOUT).await?.revision())
        {
            ensure!(hints > 0);
            ensure!(owners.iter().any(|o| o.next_refresh().is_some()));
            break;
        }
        ensure!(
            asyncrt::mono_ms() - start < 180_000,
            "mixed convergence deadline"
        );
        asyncrt::sleep(Duration::from_secs(2)).await;
    }
    Ok(())
}

// Exercise the production watch projection, including an insert and delete
// after the managed owner has already joined its original partition.
async fn change_local_service(
    catalog: &FleetCatalog,
    ca: &Issuer,
    managed: NodeId,
    observer: &Monitor,
) -> Result<()> {
    let mut cut = catalog.read(TIMEOUT).await?;
    let local = cut.discovery_partition(managed);
    let n = (1000..2000)
        .find(|&n| cut.discovery_partition(spec(n).node) == local)
        .unwrap();
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let tls = options(ca, socket.local_addr()?)?;
    let (reg, boot) = publish(catalog, &mut cut, n, &tls).await?;
    let node = reg.reservation.spec.node;
    let listener = FleetDiscoveryListener::new(catalog, node, boot, reg.process, tls)?;
    let (_keep, stop) = watch::channel(false);
    let update = async {
        let start = asyncrt::mono_ms();
        loop {
            let page = observer.page(None, 256)?.context("managed page")?;
            if page.fresh
                && page.observed_revision >= cut.revision()
                && page
                    .members
                    .iter()
                    .any(|p| p.node == hex::encode(node.bytes()) && p.service_only && p.observed)
            {
                break;
            }
            ensure!(
                asyncrt::mono_ms() - start < 15_000,
                "dynamic service never appeared"
            );
            asyncrt::sleep(Duration::from_millis(100)).await;
        }
        let remove = request(&cut, 8000);
        let withdrawn = catalog
            .withdraw_discovery_service(&cut, &remove, node, boot, TIMEOUT)
            .await?;
        ensure!(catalog.resolve_service(node, TIMEOUT).await?.is_none());
        loop {
            let page = observer.page(None, 256)?.context("managed page")?;
            if page.fresh && page.observed_revision >= withdrawn.applied_revision {
                ensure!(!page
                    .members
                    .iter()
                    .any(|p| p.node == hex::encode(node.bytes())));
                break;
            }
            ensure!(
                asyncrt::mono_ms() - start < 25_000,
                "dynamic service never left"
            );
            asyncrt::sleep(Duration::from_millis(100)).await;
        }
        Ok::<_, anyhow::Error>(())
    };
    let (updated, stopped) = asyncrt::timeout(
        Duration::from_secs(30),
        futures_util::future::join(update, listener.run_bound(socket, stop)),
    )
    .await
    .map_err(|_| anyhow::anyhow!("dynamic service change deadline"))?;
    updated?;
    ensure!(stopped
        .unwrap_err()
        .to_string()
        .contains("missing discovery service publication"));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_issuer_progress_waits_for_service_boot_replacement() -> Result<()> {
    use crate::raft::fleet_catalog::TrustStage;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let (catalog, mut cut) = setup(&domain, 3).await?;
    let old = issuer()?;
    let new = issuer()?;
    let change = RaftFocaTrustChange::new(vec![old.der().clone()], vec![new.der().clone()])?;
    let mut managed = spec(42);
    let storage = EngineInstanceId::new([65; 16])?;
    managed.storage_instance = Some(storage);
    cut = catalog
        .register_node(&cut, &request(&cut, 42), &managed, TIMEOUT)
        .await?
        .snapshot;
    let host = catalog.authorize_host(&cut, managed.node, TIMEOUT).await?;
    let signer = PeerProbeSigner::generate();
    let addr = ([127, 0, 0, 1], 18080).into();
    let original = options(&old, addr)?;
    let replacement = options(&new, addr)?;
    let boot = host
        .bind_boot(
            storage,
            ProcessGeneration::new([4; 16])?,
            ProposalId::new([5; 16])?,
            signer.public_key_bytes(),
            Some(original.advertise),
            TIMEOUT,
        )
        .await?;
    cut = catalog.read(TIMEOUT).await?;
    let service_addr = ([127, 0, 0, 1], 18081).into();
    let (mut service, mut previous) =
        publish(&catalog, &mut cut, 9, &options(&old, service_addr)?).await?;
    let campaign = request(&cut, 43);
    ensure!(matches!(
        catalog
            .begin_discovery_rollout(&cut, &campaign, &change, TIMEOUT)
            .await,
        Err(FleetCatalogError::Conflict)
    ));
    catalog
        .begin_mixed_discovery_rollout(&cut, &campaign, &change, TIMEOUT)
        .await?;
    let reader = boot.trust_reader();
    let mut trust = boot.trust_snapshot(TIMEOUT).await?;
    let ads = [
        original.with_overlap(&change)?.advertise,
        replacement.clone().with_overlap(&change)?.advertise,
        replacement.advertise,
    ];
    for (i, stage) in [TrustStage::Overlap, TrustStage::Reissued, TrustStage::Final]
        .into_iter()
        .enumerate()
    {
        reader
            .advance_discovery(&trust, ads[i], &signer, || false, TIMEOUT)
            .await?;
        trust = reader.refresh(Some(&trust), TIMEOUT).await?;
        ensure!(trust.rollout.as_ref().context("no barrier")?.floor < stage);
        if i < 2 {
            ensure!(reader
                .advance_discovery(&trust, ads[i + 1], &signer, || false, TIMEOUT)
                .await
                .is_err());
        }
        let mut tls = options(if i == 0 { &old } else { &new }, service_addr)?;
        if i < 2 {
            tls = tls.with_overlap(&change)?;
        }
        service.replaces = Some(previous);
        service.process = ProcessGeneration::new([11 + i as u8; 16])?;
        cut = catalog.read(TIMEOUT).await?;
        let next = request(&cut, 44 + i as u128);
        let result = catalog
            .publish_discovery_service(&cut, &next, &service, &tls, TIMEOUT)
            .await?;
        ensure!(result.snapshot.discovery_service_count() == 1);
        previous = ProposalId::new(next.id)?;
        let refreshed = reader.refresh(Some(&trust), TIMEOUT).await?;
        refreshed.check_successor(&trust)?;
        trust = refreshed;
        ensure!(trust.rollout.as_ref().context("rollout policy")?.floor == stage);
        let endpoint = catalog
            .resolve_service(service.reservation.spec.node, TIMEOUT)
            .await?
            .context("service disappeared")?;
        ensure!(endpoint.boot == previous && endpoint.process == service.process);
    }
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn targeted_service_resume_requires_new_generation_and_preserves_boot() -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let (catalog, mut cut) = setup(&domain, 1).await?;
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let addr = socket.local_addr()?;
    let tls = options(&issuer()?, addr)?;
    let service = reserve(&catalog, &mut cut, 1).await?;
    let id = service.reservation.spec.node;
    let req = request(&cut, 2);
    let boot = req.id;
    let owner = Arc::new(FleetDiscoveryListener::for_registration(
        &catalog, req, service, tls,
    )?);
    let (stop, rx) = watch::channel(false);
    let running = owner.clone();
    let task = domain.spawn(async move { running.run_bound(socket, rx).await })?;
    wait_running(&domain, &owner).await?;
    owner
        .set_discovery_mode(RaftDiscoveryMode::TargetedOnly)
        .await?;
    let blocker = TcpListener::bind(addr).await?;
    ensure!(owner
        .set_discovery_mode(RaftDiscoveryMode::Active)
        .await
        .is_err());
    ensure!(owner.page(None, 1)?.context("suspended owner")?.generation == 1);
    let live = catalog
        .service_status(id, TIMEOUT)
        .await?
        .context("suspended service")?;
    ensure!(live.endpoint.boot.bytes() == boot && live.deadline.is_some());
    drop(blocker);
    owner.set_discovery_mode(RaftDiscoveryMode::Active).await?;
    let page = owner.page(None, 1)?.context("rejoined owner")?;
    ensure!(page.generation == 2 && page.mode == RaftDiscoveryMode::Active);
    ensure!(
        catalog
            .resolve_service(id, TIMEOUT)
            .await?
            .context("rejoined service")?
            .boot
            .bytes()
            == boot
    );
    stop.send_replace(true);
    task.await??;
    ensure!(catalog.resolve_service(id, TIMEOUT).await?.is_none());
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn enrollment_follows_mixed_campaign_and_retires_only_its_boot() -> Result<()> {
    use crate::raft::fleet_catalog::{FleetIssuerStage as Stage, FleetServiceAvailability};
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let (catalog, mut cut) = setup(&domain, 3).await?;
    let old = issuer()?;
    let new = issuer()?;
    let change = RaftFocaTrustChange::new(vec![old.der().clone()], vec![new.der().clone()])?;
    let mut managed = spec(42);
    let storage = EngineInstanceId::new([65; 16])?;
    managed.storage_instance = Some(storage);
    cut = catalog
        .register_node(&cut, &request(&cut, 42), &managed, TIMEOUT)
        .await?
        .snapshot;
    let host = catalog.authorize_host(&cut, managed.node, TIMEOUT).await?;
    let signer = PeerProbeSigner::generate();
    let addr = ([127, 0, 0, 1], 18080).into();
    let original = options(&old, addr)?;
    let replacement = options(&new, addr)?;
    let boot = host
        .bind_boot(
            storage,
            ProcessGeneration::new([4; 16])?,
            ProposalId::new([5; 16])?,
            signer.public_key_bytes(),
            Some(original.advertise),
            TIMEOUT,
        )
        .await?;
    cut = catalog.read(TIMEOUT).await?;

    let service = spec(9);
    let node = service.node;
    let directory = tempfile::tempdir()?;
    let path = directory.path().to_owned();
    let enrollment = FleetServiceEnrollment {
        spec: service,
        reservation: request(&cut, 9),
        replaces: None,
        campaign: Some((request(&cut, 43).operation, change.clone())),
    };
    let serving = catalog.clone();
    let (stop, rx) = watch::channel(false);
    let (report, latest) = watch::channel(None);
    let task = domain.spawn(async move {
        let mut issued = Vec::new();
        let mut wrong_root = true;
        enrollment
            .run_supervised(
                &serving,
                path,
                |req| {
                    let invalid = req.stage == Stage::Overlap && std::mem::take(&mut wrong_root);
                    let issuer = if invalid || matches!(req.stage, Stage::Reissued | Stage::Final) {
                        &new
                    } else {
                        &old
                    };
                    issued.push((req.stage, req.boot, req.replaces));
                    async move {
                        let socket = TcpListener::bind("127.0.0.1:0").await?;
                        Ok(FleetServiceMaterial {
                            discovery: options(issuer, socket.local_addr()?)?,
                            socket,
                            address: ([127, 0, 0, 1], 18081).into(),
                            application: None,
                        })
                    }
                },
                watch::channel(None).1,
                report,
                rx,
            )
            .await?;
        Ok::<_, anyhow::Error>(issued)
    })?;
    let checks = domain
        .run(async {
            let mut prior = None;
            let mut managed_trust = boot.trust_snapshot(TIMEOUT).await?;
            let reader = boot.trust_reader();
            let ads = [
                original.with_overlap(&change)?.advertise,
                replacement.clone().with_overlap(&change)?.advertise,
                replacement.advertise,
            ];
            let mut leaves = BTreeSet::new();
            for (i, stage) in [
                Stage::Original,
                Stage::Overlap,
                Stage::Reissued,
                Stage::Final,
            ]
            .into_iter()
            .enumerate()
            {
                let start = asyncrt::mono_ms();
                let next = loop {
                    let current = catalog.service_status(node, TIMEOUT).await?;
                    if let Some(status) = current.filter(|s| {
                        Some(s.endpoint.boot) != prior
                            && matches!(s.availability, FleetServiceAvailability::Live { .. })
                    }) {
                        break status.endpoint;
                    }
                    ensure!(
                        asyncrt::mono_ms() - start < 12_000,
                        "service did not reach {stage:?}"
                    );
                    asyncrt::sleep(Duration::from_millis(30)).await;
                };
                let handle = latest.borrow().clone().context("missing enrolled boot")?;
                ensure!(handle.boot == next.boot && handle.process == next.process);
                asyncrt::timeout(TIMEOUT, async {
                    while handle.page(None, 1)?.is_none() {
                        asyncrt::sleep(Duration::from_millis(20)).await;
                    }
                    Ok::<_, anyhow::Error>(())
                })
                .await??;
                if i == 0 {
                    handle
                        .set_discovery_mode(RaftDiscoveryMode::ObserveOnly)
                        .await?;
                }
                let page = handle.page(None, 1)?.context("published listener")?;
                ensure!(page.fresh && page.mode == RaftDiscoveryMode::ObserveOnly);
                ensure!(leaves.insert(next.discovery_certificate));
                prior = Some(next.boot);
                let snapshot = catalog.read(TIMEOUT).await?;
                ensure!(snapshot.discovery_service_count() == 1);
                if i == 0 {
                    catalog
                        .begin_mixed_discovery_rollout(
                            &snapshot,
                            &request(&snapshot, 43),
                            &change,
                            TIMEOUT,
                        )
                        .await?;
                } else {
                    let status = snapshot.service_rollout().context("missing rollout")?;
                    ensure!(status.floor.next() == stage && status.floor != stage);
                    ensure!(status.services.context("missing counts")?[i] == 1);
                    managed_trust = reader.refresh(Some(&managed_trust), TIMEOUT).await?;
                    reader
                        .advance_discovery(&managed_trust, ads[i - 1], &signer, || false, TIMEOUT)
                        .await?;
                    let status = catalog
                        .read(TIMEOUT)
                        .await?
                        .service_rollout()
                        .context("lost rollout")?;
                    ensure!(status.floor == stage);
                }
            }
            Ok::<_, anyhow::Error>(())
        })
        .await?;
    stop.send_replace(true);
    let issued = task.await??;
    checks?;
    ensure!(latest.borrow().is_none());
    ensure!(issued.len() == 5 && issued[0].2.is_none());
    ensure!(issued[1].2 == Some(issued[0].1) && issued[2].2 == Some(issued[0].1));
    ensure!(issued[3].2 == Some(issued[2].1) && issued[4].2 == Some(issued[3].1));
    let cut = catalog.read(TIMEOUT).await?;
    ensure!(cut.discovery_service_count() == 0 && cut.node_reservation_count() == 1);
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn heartbeat_operator_rejects_stale_and_reused_standbys() -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let (catalog, _) = setup(&domain, 1).await?;
    let ca = issuer()?;
    let key = KeyPair::generate()?;
    let cert = CertificateParams::new(vec!["localhost".into()])?.signed_by(&key, &ca)?;
    let client = FleetHeartbeatCredentials::new(
        vec![ca.der().clone()],
        vec![cert.der().clone()],
        PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
    )?;
    let route = |pin, port, epoch| {
        FleetHeartbeatRoute::new(
            ([127, 0, 0, 1], port).into(),
            "localhost".to_owned(),
            [pin; 32],
            client.clone(),
        )?
        .at_epoch(NonZeroU64::new(epoch).unwrap())
    };
    let policy = NonZeroU64::MIN;
    let chain = route(1, 1001, 4)?.with_standby(route(2, 1002, 5)?)?;
    let remote = domain
        .run(async { catalog.with_remote_heartbeat_batches(policy, chain) })
        .await??;
    let reader = remote.owned_client(remote.service_domain());
    ensure!(reader.heartbeat_routing(32).is_err());
    remote.hold_heartbeat_failover(3, true)?;
    ensure!(reader.heartbeat_routing(3)?.held && !reader.heartbeat_routing(4)?.held);
    let tail = reader.heartbeat_routing(3)?.tail_pin;
    for invalid in [route(1, 1003, 6)?, route(3, 1001, 6)?, route(3, 1003, 5)?] {
        ensure!(remote
            .append_heartbeat_standby(policy, tail, invalid)
            .is_err());
    }
    remote.append_heartbeat_standby(policy, tail, route(3, 1003, 6)?)?;
    ensure!(remote
        .append_heartbeat_standby(policy, tail, route(4, 1004, 7)?)
        .is_err());
    ensure!(reader.heartbeat_routing(3)?.remaining_standbys == 2);
    remote.hold_heartbeat_failover(3, false)?;
    ensure!(!reader.heartbeat_routing(3)?.held);
    domain.shutdown().await;
    Ok(())
}

/// A different authority can publish identical route bytes. Scope and expiry
/// must be checked independently, including while a handshake is pending.
#[derive(Clone)]
struct TestPublication {
    scope: [u8; 64],
    partition: u16,
    routes: service::Routes,
    expires: u64,
}

impl service::Publication for TestPublication {
    type Rollout = ();

    fn scope(&self, _: NodeId) -> ([u8; 64], u16) {
        (self.scope, self.partition)
    }

    fn routes(&self, partition: u16) -> Result<service::Routes> {
        ensure!(partition == self.partition);
        Ok(self.routes.clone())
    }

    fn same_discovery(&self, other: &Self) -> bool {
        self.routes == other.routes
    }

    fn revoked(&self, _: [u8; 32]) -> bool {
        false
    }

    fn allows_hint(&self, _: Peer, _: Peer) -> bool {
        false
    }

    fn large_at_start(&self, large: bool) -> bool {
        large
    }

    fn live(&self, now: u64) -> bool {
        now < self.expires
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn owner_pins_scope_and_releases_pending_handshakes() -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let ca = issuer()?;

            #[derive(Clone, Copy)]
            enum Change {
                Authority,
                Partition,
                Expiry,
                Pin,
                Stop,
                Cancel,
            }
            use Change::*;
            for change in [Authority, Partition, Expiry, Pin, Stop, Cancel] {
                let listener = TcpListener::bind("127.0.0.1:0").await?;
                let address = listener.local_addr()?;
                let options = options(&ca, address)?;
                let peer = Peer {
                    service_only: false,
                    node: NodeId::new([1; 16])?,
                    boot: ProposalId::new([2; 16])?,
                    process: ProcessGeneration::new([3; 16])?,
                    epoch: 1,
                    generation: NonZeroU64::MIN,
                };
                let initial = TestPublication {
                    scope: [1; 64],
                    partition: 0,
                    expires: u64::MAX,
                    routes: service::Routes {
                        peers: [(peer.node, peer)].into(),
                        destinations: [(peer.node, (options.advertise, "localhost".into()))].into(),
                    },
                };
                let at = asyncrt::mono_ms();
                let (tx, rx) = watch::channel((at, initial.clone()));
                let (stop, stopped) = watch::channel(false);
                let owner = Service {
                    monitor: Monitor::default(),
                    options,
                    listener: Some(listener),
                    local: peer.node,
                    revision: 1,
                    hints: Queue::default(),
                };
                let mut client = tokio::net::TcpStream::connect(address).await?;
                {
                    let mut task = Box::pin(owner.run(rx.clone(), stopped, 0, None));
                    ensure!(futures_util::poll!(&mut task).is_pending());
                    ensure!(service::current_exchange(&rx, &initial, peer.node, at, at)?);
                    let mut next = initial.clone();
                    match change {
                        Authority => next.scope[0] += 1,
                        Partition => next.partition += 1,
                        Expiry => next.expires = at,
                        Pin => {
                            next.routes
                                .destinations
                                .get_mut(&peer.node)
                                .unwrap()
                                .0
                                .certificate[0] ^= 1
                        }
                        Stop | Cancel => {}
                    }
                    match change {
                        Stop => {
                            stop.send_replace(true);
                            asyncrt::timeout(TIMEOUT, task).await??;
                        }
                        Cancel => drop(task),
                        Authority | Partition | Expiry | Pin => {
                            tx.send_replace((at, next));
                            ensure!(!service::current_exchange(
                                &rx, &initial, peer.node, at, at
                            )?);
                            let err = asyncrt::timeout(TIMEOUT, task).await?.unwrap_err();
                            if matches!(change, Expiry) {
                                ensure!(matches!(
                                    err.downcast_ref(),
                                    Some(observation::Renewal::TrustExpired)
                                ));
                            } else if matches!(change, Pin) {
                                ensure!(err.to_string() == "local discovery boot changed");
                            } else {
                                ensure!(err.to_string() == "discovery scope changed");
                            }
                        }
                    }
                }
                drop(owner);
                let mut byte = [0; 1];
                let read = asyncrt::timeout(
                    TIMEOUT,
                    tokio::io::AsyncReadExt::read(&mut client, &mut byte),
                )
                .await?;
                ensure!(
                    matches!(read, Ok(0))
                        || read.is_err_and(|e| e.kind() == std::io::ErrorKind::ConnectionReset)
                );
                drop(TcpListener::bind(address).await?);
            }
            Ok::<_, anyhow::Error>(())
        })
        .await?;
    domain.shutdown().await;
    result
}
