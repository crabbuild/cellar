// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::{
    codec::Wire,
    hints::{Hint, Hints},
    *,
};
use crate::discovery::observer::Observer;
use foca::{
    AccumulatingRuntime, Codec, Config, Foca, Header, Member, Message, OwnedNotification, State,
};
use rand::{rngs::StdRng, SeedableRng};
use std::time::Duration;

fn peer(n: u128) -> Peer {
    let bytes = n.to_be_bytes();
    Peer {
        service_only: false,
        node: NodeId::new(bytes).unwrap(),
        process: ProcessGeneration::new(bytes).unwrap(),
        boot: ProposalId::new(bytes).unwrap(),
        epoch: 1,
        generation: NonZeroU64::MIN,
    }
}

pub(super) fn roster(size: u128) -> Roster {
    (1..=size).map(peer).map(|p| (p.node, p)).collect()
}

#[test]
fn late_resume_prefers_one_verified_wave_without_skipping_cold_ranks() {
    use seeds::{ResumeSeeds, Seeds};
    let mut peers = roster(143);
    let local = *peers.values().next().unwrap();
    let old = *peers.values().nth(1).unwrap();
    let renewed = Peer {
        generation: old.generation.checked_add(1).unwrap(),
        ..old
    };
    let pending = || Some(ResumeSeeds::from_sample(vec![old]));
    let mut sample = pending();
    assert!(ResumeSeeds::poll(&mut sample, &peers, 600, 100, 0).is_empty());
    let state = sample.as_mut().unwrap();
    assert_eq!(state.cold_limit(), 3);
    state.failed();
    state.failed();
    assert_eq!(state.cold_limit(), 3);
    state.failed();
    assert_eq!(state.cold_limit(), 1);
    assert_eq!(state.cold_limit(), 3);
    peers.insert(
        old.node,
        Peer {
            epoch: old.epoch + 1,
            ..renewed
        },
    );
    assert!(ResumeSeeds::poll(&mut sample, &peers, 9000, 100, 0).is_empty());
    peers.insert(old.node, renewed);
    assert_eq!(
        ResumeSeeds::poll(&mut sample, &peers, 30_099, 100, 0),
        [renewed]
    );
    assert!(sample.is_none());
    for (time, connected) in [(30_100, 0), (99, 0), (800, 1)] {
        let mut sample = pending();
        assert!(ResumeSeeds::poll(&mut sample, &peers, time, 100, connected).is_empty());
        assert!(sample.is_none());
    }
    for size in [65, 143, 1000] {
        let peers = roster(size);
        let seeds = Seeds::new(&peers, local, std::iter::empty());
        let mut state = pending().unwrap();
        let mut seen = std::collections::BTreeSet::new();
        let mut cursor = 17;
        for _ in 1..size {
            let targets = seeds.targets(&peers, &mut cursor);
            seen.insert(targets[0].node);
            for _ in 0..state.cold_limit() {
                state.failed();
            }
        }
        assert_eq!(seen.len(), peers.len() - 1);
    }
    let mut small = roster(64);
    small.insert(old.node, renewed);
    let mut sample = pending();
    assert!(ResumeSeeds::poll(&mut sample, &small, 800, 100, 0).is_empty());
    assert!(sample.is_none());
}

type Pending = parking_lot::Mutex<BTreeMap<NodeId, Hint>>;
type Instance<'a> = Foca<Peer, Wire<'a>, DiscoveryRng<StdRng>, Hints<'a>>;

fn instance<'a>(own: Peer, roster: &'a Roster, pending: &'a Pending) -> Instance<'a> {
    assert_eq!(roster.get(&own.node), Some(&own));
    let seed = u128::from_be_bytes(own.node.bytes()) as u64;
    let mut config = Config::simple();
    config.probe_period = Duration::from_secs(1);
    config.probe_rtt = Duration::from_millis(200);
    config.suspect_to_down_after = Duration::from_secs(5);
    config.remove_down_after = Some(Duration::from_secs(3600));
    config.notify_down_members = true;
    config.max_packet_size = tls::MAX_PACKET.try_into().unwrap();
    Foca::with_custom_broadcast(
        own,
        config,
        DiscoveryRng(StdRng::seed_from_u64(seed)),
        Wire(roster),
        Hints {
            roster,
            pending,
            seen: BTreeMap::new(),
        },
    )
}

#[test]
fn inbound_evidence_requires_the_observed_session_and_an_accepted_request() {
    let monitor = Monitor::default();
    let first = peer(1);
    let successor = Peer {
        boot: peer(2).boot,
        ..first
    };
    monitor.up(first);
    monitor.sent(first, 1);
    assert_eq!(monitor.last_inbound(), None);
    monitor.accepted(first, 2);
    assert_eq!(monitor.last_inbound(), Some(first));
    monitor.up(successor);
    assert_eq!(monitor.last_inbound(), None);
    monitor.accepted(successor, 3);
    monitor.down(first);
    assert_eq!(monitor.last_inbound(), Some(successor));
    monitor.down(successor);
    assert_eq!(monitor.last_inbound(), None);
    monitor.phase("stopped");
    monitor.up(successor);
    assert_eq!(monitor.last_inbound(), None);
}

#[test]
fn only_an_authorized_successor_can_replace_a_boot() {
    let binding = BootBinding {
        catalog: [1; 32],
        fleet: [2; 16],
        node: [3; 16],
        disk: [4; 16],
        engine: [5; 16],
        boot: [6; 16],
        process: [7; 16],
        epoch: 9,
        join_key: ed25519_dalek::SigningKey::from_bytes(&[8; 32])
            .verifying_key()
            .to_bytes(),
    };
    let old = Peer::from_binding(&binding, NonZeroU64::MIN).unwrap();
    assert_eq!(old.renew(), None);
    let next = Peer {
        generation: NonZeroU64::MAX,
        ..old
    };
    assert!(next.win_addr_conflict(&old));
    assert!(!old.win_addr_conflict(&next));
    let conflict = Peer {
        process: peer(2).process,
        ..next
    };
    assert!(!conflict.win_addr_conflict(&old));
    let newer = Peer {
        epoch: 10,
        boot: peer(2).boot,
        process: peer(2).process,
        ..old
    };
    assert!(newer.win_addr_conflict(&next));
    assert!(!next.win_addr_conflict(&newer));

    // Keep the execution-domain stream compatible with the seeded test driver.
    fn accepts_rng(_: impl rand_10::Rng) {}
    accepts_rng(DiscoveryRng(crate::asyncrt::rng("raft-discovery")));
}

#[test]
fn reject_unknown_indirect_targets_stale_members_and_truncated_packets() {
    let roster = roster(3);
    let mut wire = Wire(&roster);
    let mut packet = Vec::new();
    let header = Header {
        src: peer(1),
        dst: peer(2),
        src_incarnation: 42,
        message: Message::PingReq {
            target: peer(3),
            probe_number: 17,
        },
    };
    wire.encode_header(&header, &mut packet).unwrap();
    assert_eq!(wire.decode_header(packet.as_slice()).unwrap(), header);
    assert!(!codec::is_dissemination(&packet));
    for (message, optional) in [
        (Message::Ping(1), false),
        (Message::Ack(1), false),
        (Message::Announce, false),
        (Message::Feed, false),
        (Message::Gossip, true),
        (Message::Broadcast, true),
        (Message::TurnUndead, false),
    ] {
        let terminal = message == Message::TurnUndead;
        let mut bytes = Vec::new();
        wire.encode_header(
            &Header {
                message,
                ..header.clone()
            },
            &mut bytes,
        )
        .unwrap();
        assert_eq!(codec::is_dissemination(&bytes), optional);
        assert_eq!(codec::is_turn_undead(&bytes), terminal);
    }
    for len in 0..packet.len() {
        assert!(wire.decode_header(&packet[..len]).is_err());
    }
    let mut unknown = roster.clone();
    unknown.remove(&peer(3).node);
    assert!(Wire(&unknown).decode_header(packet.as_slice()).is_err());

    let mut short = [0xab; 12];
    let member = Member::new(peer(1), 5, State::Suspect);
    assert!(wire.encode_member(&member, &mut short[..]).is_err());
    assert_eq!(short, [0xab; 12]);
    packet.clear();
    wire.encode_member(&member, &mut packet).unwrap();
    assert_eq!(wire.decode_member(packet.as_slice()).unwrap(), member);
    unknown.get_mut(&peer(1).node).unwrap().generation = NonZeroU64::new(2).unwrap();
    assert!(Wire(&unknown).decode_member(packet.as_slice()).is_err());
    *packet.last_mut().unwrap() = 99;
    assert!(wire.decode_member(packet.as_slice()).is_err());
}

#[test]
fn an_unverified_high_revision_cannot_suppress_a_real_hint() {
    let roster = roster(3);
    let pending = Pending::default();
    let mut owner = instance(peer(1), &roster, &pending);
    let hint = |revision| {
        Hint {
            peer: peer(2),
            revision,
        }
        .encode()
    };
    assert!(owner.add_broadcast(&hint(u64::MAX)).unwrap());
    assert!(!owner.add_broadcast(&hint(u64::MAX)).unwrap());
    pending.lock().clear();
    assert!(!owner.add_broadcast(&hint(u64::MAX)).unwrap());
    assert!(owner.add_broadcast(&hint(7)).unwrap());
    assert_eq!(owner.custom_broadcast_backlog(), 1);
    assert_eq!(pending.lock()[&peer(2).node].revision, 7);
    let unknown = Hint {
        peer: peer(4),
        revision: 8,
    };
    assert!(!owner.add_broadcast(&unknown.encode()).unwrap());
    assert_eq!(pending.lock().len(), 1);
}

#[test]
fn saturated_pending_queue_still_coalesces_existing_subjects() {
    let roster = roster(258);
    let pending = Pending::default();
    let mut owner = instance(peer(1), &roster, &pending);
    let hint = |n, revision| {
        Hint {
            peer: peer(n),
            revision,
        }
        .encode()
    };
    for subject in 2..=257 {
        assert!(owner.add_broadcast(&hint(subject, 1)).unwrap());
    }
    assert!(!owner.add_broadcast(&hint(258, 1)).unwrap());
    assert!(owner.add_broadcast(&hint(2, 2)).unwrap());
    assert_eq!(pending.lock().len(), 256);
    assert_eq!(pending.lock()[&peer(2).node].revision, 2);
    assert_eq!(owner.custom_broadcast_backlog(), 256);
}

#[test]
fn down_identity_can_be_superseded_without_waiting_an_hour() {
    let mut roster = roster(2);
    let next = Peer {
        generation: NonZeroU64::new(2).unwrap(),
        ..peer(2)
    };
    roster.insert(next.node, next);
    let pending = Pending::default();
    let mut observer = instance(peer(1), &roster, &pending);
    let mut rt = AccumulatingRuntime::new();
    // Reproduce the retained membership from before the catalog advanced.
    observer
        .apply_many(
            [Member::alive(peer(2)), Member::new(peer(2), 1, State::Down)].into_iter(),
            false,
            &mut rt,
        )
        .unwrap();
    assert_eq!(observer.num_members(), 0);
    assert_eq!(observer.iter_membership_state().len(), 1);
    let sender_pending = Pending::default();
    let mut sender = instance(next, &roster, &sender_pending);
    let mut outbound = AccumulatingRuntime::new();
    sender.announce(peer(1), &mut outbound).unwrap();
    let (_, msg) = outbound.to_send().unwrap();
    observer.handle_data(&msg, &mut rt).unwrap();
    assert_eq!(
        observer.iter_members().map(Member::id).collect::<Vec<_>>(),
        [&next]
    );
}

#[test]
fn discovery_generation_budget_releases_only_expired_slots() {
    let mut admitted = supervisor::Renewals::default();
    for at in [10, 20, 30] {
        assert_eq!(admitted.not_before(at), 0);
        admitted.committed(at);
    }
    let end = 10 + supervisor::WINDOW_MS;
    assert_eq!(admitted.not_before(end - 1), end);
    assert_eq!(admitted.not_before(end), 0);
    admitted.committed(end);
    assert_eq!(admitted.not_before(end), end + 10);
    assert_eq!(admitted.not_before(end + supervisor::WINDOW_MS), 0);
}

#[test]
fn final_resume_feed_repairs_a_single_gap_without_contacting_the_missing_peer() {
    use seeds::{FinalSamples, Seeds};
    let roster = roster(65);
    let missing = peer(65);
    let mut rng = StdRng::seed_from_u64(313);
    let mut view = Seeds::new(&roster, peer(1), (2..65).map(peer));
    let mut ordinary = FinalSamples::new(false);
    let mut samples = FinalSamples::new(true);
    for now in [0, 2999, 5000, 10_000] {
        assert!(ordinary.poll(now, &view, false, &mut rng).is_none());
        assert!(samples.poll(now, &view, now >= 5000, &mut rng).is_none());
    }
    for now in [10_001, 13_000] {
        assert!(samples.poll(now, &view, false, &mut rng).is_none());
    }
    let selected = samples.poll(15_001, &view, false, &mut rng).unwrap();
    assert!(view.is_connected(selected));
    let responder = roster[&selected];
    let pending = Pending::default();
    let mut early = instance(peer(1), &roster, &pending);
    let mut connected = instance(responder, &roster, &pending);
    let mut rt = AccumulatingRuntime::new();
    early
        .apply_many((2..65).map(peer).map(Member::alive), false, &mut rt)
        .unwrap();
    connected
        .apply_many([Member::alive(missing)].into_iter(), false, &mut rt)
        .unwrap();
    early.announce(responder, &mut rt).unwrap();
    let (dst, request) = rt.to_send().unwrap();
    assert_eq!(dst, responder);
    connected.handle_data(&request, &mut rt).unwrap();
    let (dst, feed) = rt.to_send().unwrap();
    assert_eq!(dst, peer(1));
    early.handle_data(&feed, &mut rt).unwrap();
    assert_eq!(early.num_members(), 64);
    assert!(early.iter_members().any(|m| *m.id() == missing));
    view.observe(&roster, missing, true);
    assert!(samples.poll(15_002, &view, false, &mut rng).is_none());
    view.observe(&roster, missing, false);
    for now in [20_002, 25_002] {
        assert!(samples.poll(now, &view, false, &mut rng).is_none());
    }

    // A second gap cancels the pending request. Closing it cannot
    // replenish the three attempts on a permanently incomplete view.
    let mut samples = FinalSamples::new(true);
    for turn in 0..6 {
        let now = turn * 15_000;
        view.observe(&roster, peer(2), false);
        assert!(samples.poll(now, &view, false, &mut rng).is_none());
        view.observe(&roster, peer(2), true);
        assert!(samples.poll(now + 5000, &view, false, &mut rng).is_none());
        let target = samples.poll(now + 10_000, &view, false, &mut rng);
        assert_eq!(target.is_some(), turn < 3);
        if let Some(id) = target {
            assert!(view.is_connected(id));
        }
    }
    view.remove(peer(2).node);
    let mut small = FinalSamples::new(true);
    for now in [0, 5000] {
        assert!(small.poll(now, &view, false, &mut rng).is_none());
    }
}

#[test]
fn one_observer_tracks_a_thousand_host_roster_and_delivers_a_probe_timer() {
    let roster = roster(1000);
    let pending = Pending::default();
    let mut host = instance(peer(1), &roster, &pending);
    let mut rt = AccumulatingRuntime::new();
    host.apply_many(
        roster.values().copied().skip(1).map(Member::alive),
        false,
        &mut rt,
    )
    .unwrap();
    assert_eq!(host.num_members(), 999);
    let mut up = 0;
    while let Some(event) = rt.to_notify() {
        if matches!(event, OwnedNotification::MemberUp(_)) {
            up += 1;
        }
    }
    assert_eq!(up, 999);
    let (after, event) = rt.to_schedule().unwrap();
    assert_eq!(after, Duration::from_secs(1));
    host.handle_timer(event, &mut rt).unwrap();
    let (target, payload) = rt.to_send().unwrap();
    let header = Wire(&roster).decode_header(&payload[..]).unwrap();
    assert_eq!(header.src, peer(1));
    assert_eq!(header.dst, target);
    assert!(matches!(header.message, Message::Ping(_)));
}

#[test]
fn a_thousand_instances_exchange_announcements_and_coalesce_relayed_hints() {
    // Two deterministic message rounds before any probe becomes due. All
    // processes share the same immutable input, never membership or hints.
    const HOSTS: usize = 1000;
    let roster = roster(HOSTS as u128);
    let ids: Vec<_> = roster.values().copied().collect();
    let pending: Vec<_> = (0..HOSTS).map(|_| Pending::default()).collect();
    let mut hosts: Vec<_> = ids
        .iter()
        .zip(&pending)
        .map(|(&id, hints)| instance(id, &roster, hints))
        .collect();
    let mut runtimes: Vec<_> = (0..HOSTS).map(|_| AccumulatingRuntime::new()).collect();

    for i in 0..HOSTS {
        let next = (i + 1) % HOSTS;
        hosts[i].announce(ids[next], &mut runtimes[i]).unwrap();
    }
    // Drain the entire outbound round before processing replies.
    let announcements: Vec<_> = runtimes
        .iter_mut()
        .map(|rt| rt.to_send().unwrap())
        .collect();
    for (i, (dst, packet)) in announcements.into_iter().enumerate().rev() {
        let next = (i + 1) % HOSTS;
        assert_eq!(dst, ids[next]);
        hosts[next]
            .handle_data(&packet, &mut runtimes[next])
            .unwrap();
    }
    for i in 0..HOSTS {
        let prev = (i + HOSTS - 1) % HOSTS;
        let (dst, feed) = runtimes[i].to_send().unwrap();
        assert_eq!(dst, ids[prev]);
        hosts[prev].handle_data(&feed, &mut runtimes[prev]).unwrap();
    }
    assert!(hosts.iter().all(|host| host.num_members() == 2));

    let publication = Hint {
        peer: ids[0],
        revision: 42,
    }
    .encode();
    assert!(hosts[0].add_broadcast(&publication).unwrap());
    for i in 0..2 {
        hosts[i].broadcast(&mut runtimes[i]).unwrap();
        while let Some((dst, packet)) = runtimes[i].to_send() {
            let j = ids.binary_search_by_key(&dst.node, |p| p.node).unwrap();
            for _ in 0..2 {
                hosts[j].handle_data(&packet, &mut runtimes[j]).unwrap();
            }
        }
    }
    let observed = pending[2].lock();
    assert_eq!(observed.len(), 1);
    assert_eq!(observed[&ids[0].node].revision, 42);
}

#[derive(Debug)]
pub(super) struct NoListing;

#[async_trait::async_trait]
impl object_store::list::PaginatedListStore for NoListing {
    async fn list_paginated(
        &self,
        _: Option<&str>,
        _: object_store::list::PaginatedListOptions,
    ) -> object_store::Result<object_store::list::PaginatedListResult> {
        panic!("discovery must use the pinned index")
    }
}

#[tokio::test]
async fn paged_catalog_and_two_live_discovery_owners() -> anyhow::Result<()> {
    live_roster(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 10)]
#[ignore = "1,000 concurrent loopback listeners, independent Foca timers and real mutual TLS"]
async fn thousand_live_loopback_discovery_owners() -> anyhow::Result<()> {
    live_roster(true).await
}

async fn live_roster(full: bool) -> anyhow::Result<()> {
    use crate::bucket::{Bucket, StorageBackend};
    use crate::raft::fleet_catalog::{FleetCatalog, FleetNodeSpec, FleetRequestIdentity};
    use cellule_logic::consensus::{ClusterId, DiskLineage, EngineInstanceId, IncarnationId};
    use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair};
    use rustls::pki_types::PrivatePkcs8KeyDer;
    use std::sync::Arc;
    use tokio::{net::TcpListener, sync::watch};
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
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
        &domain,
        bucket,
        ClusterId::new([1; 16])?,
        IncarnationId::new([2; 16])?,
        "foca/",
    )?;
    let timeout = Duration::from_secs(10);
    catalog.initialize(timeout).await?;
    let mut ca = CertificateParams::new(Vec::<String>::new())?;
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = CertifiedIssuer::self_signed(ca, KeyPair::generate()?)?;
    let mut owners = Vec::new();
    let mut auth = None;
    let mut before_join = None;
    let mut keys = Vec::new();
    for n in 1..=1000u128 {
        let id = peer(n);
        let snapshot = catalog.read(timeout).await?;
        let storage = EngineInstanceId::new(n.to_be_bytes())?;
        let mut request = FleetRequestIdentity {
            id: n.to_be_bytes(),
            operation: (n + 1000).to_be_bytes(),
            principal: "test".into(),
            expected_revision: snapshot.revision(),
        };
        let spec = FleetNodeSpec {
            node: id.node,
            disk: DiskLineage::new(n.to_be_bytes())?,
            physical_host: IncarnationId::new(n.to_be_bytes())?,
            label: format!("host-{n}"),
            server_name: "localhost".into(),
            capability_digest: [1; 32],
            // Exercise both import and first-boot pinning across pages.
            storage_instance: (full || (n != 1 && n != 1000)).then_some(storage),
        };
        let commit = if !full && n == 1000 {
            // The reserved identity must stay out of the managed trust view
            // until explicit admission. Then exercise the ordinary live owner.
            let pending = catalog
                .reserve_node(&snapshot, &request, &spec, timeout)
                .await?
                .snapshot;
            let first: &crate::raft::fleet_catalog::FleetHostAuthorization = auth.as_ref().unwrap();
            let staged = first.trust_snapshot(timeout).await?;
            assert_eq!(staged.nodes().len(), 999);
            assert!(staged.node(id.node).is_none());
            assert!(catalog
                .authorize_host(&pending, id.node, timeout)
                .await
                .is_err());
            let reservation = catalog
                .node_reservation(&pending, id.node, timeout)
                .await?
                .unwrap();
            request.id = [81; 16];
            request.expected_revision = pending.revision();
            catalog
                .register_reserved_node(&pending, &request, &reservation, timeout)
                .await?
        } else {
            catalog
                .register_node(&snapshot, &request, &spec, timeout)
                .await?
        };
        if !full && n == 999 {
            let first: &crate::raft::fleet_catalog::FleetHostAuthorization = auth.as_ref().unwrap();
            before_join = Some(first.trust_snapshot(timeout).await?);
        }
        if !full && n != 1 && n != 1000 {
            continue;
        }
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let key = KeyPair::generate()?;
        let cert = CertificateParams::new(vec!["localhost".into()])?.signed_by(&key, &ca)?;
        let options = RaftFocaOptions::new(
            addr,
            addr,
            vec![ca.der().clone()],
            vec![cert.der().clone()],
            PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
        )?;
        let host = catalog
            .authorize_host(&commit.snapshot, id.node, timeout)
            .await?;
        let key = crate::peer_probe::PeerProbeSigner::generate();
        let join_key = key.public_key_bytes();
        keys.push(key);
        if !full && n == 1000 {
            // The first boot added its pin after registration. Neither the
            // cache shortcut nor a fresh reader may admit it a second time.
            let duplicate = EngineInstanceId::new(1u128.to_be_bytes())?;
            assert!(matches!(
                host.bind_boot(
                    duplicate,
                    id.process,
                    ProposalId::new([14; 16])?,
                    join_key,
                    Some(options.advertise),
                    timeout,
                )
                .await,
                Err(crate::raft::fleet_catalog::FleetCatalogError::Conflict)
            ));
            let other = catalog.owned_client(domain.services().domain_token().unwrap());
            let cut = other.read(timeout).await?;
            assert_eq!(cut.revision(), commit.snapshot.revision());
            assert!(matches!(
                other
                    .register_node(
                        &cut,
                        &FleetRequestIdentity {
                            id: [15; 16],
                            operation: [16; 16],
                            principal: "test".into(),
                            expected_revision: cut.revision(),
                        },
                        &FleetNodeSpec {
                            node: peer(1001).node,
                            disk: DiskLineage::new(1001u128.to_be_bytes())?,
                            physical_host: IncarnationId::new([13; 16])?,
                            label: "host-1001".into(),
                            server_name: "localhost".into(),
                            capability_digest: [1; 32],
                            storage_instance: Some(duplicate),
                        },
                        timeout,
                    )
                    .await,
                Err(crate::raft::fleet_catalog::FleetCatalogError::Refused(reason))
                    if reason.contains("Another node already has") && reason.contains("storage instance")
            ));
            assert_eq!(other.read(timeout).await?.revision(), cut.revision());
        }
        auth = Some(
            host.bind_boot(
                storage,
                id.process,
                ProposalId::new((n + 2000).to_be_bytes())?,
                join_key,
                Some(options.advertise),
                timeout,
            )
            .await?,
        );
        owners.push(Service {
            monitor: Monitor::default(),
            options,
            listener: Some(listener),
            local: id.node,
            revision: 1,
            hints: Queue::default(),
        });
    }
    let auth = auth.unwrap();
    let trust = auth.trust_snapshot(timeout).await?;
    if let Some(before) = before_join {
        // A watch can skip the intermediate registration before boot.
        // The changed path must agree with a cold full scan.
        let first = before.node(peer(1).node).unwrap().trust_reader();
        let patched = first.refresh(Some(&before), timeout).await?;
        patched.check_successor(&before)?;
        patched.check_successor(&trust)?;
        assert_eq!(
            patched.discovery_changes_since(&before),
            Some([auth.node()].as_slice())
        );
        assert_eq!(patched.discovery_for(&auth), trust.discovery_for(&auth));
        assert!(patched.discovery_changes_since(&trust).is_none());
        // A second participant arriving between TLS preflight and the
        // publication CAS invalidates a peerless root retirement. No
        // observation from the new owner is required to enforce the gate.
        let owner = &owners[0];
        let retirement = rollout::Prepared {
            options: owner.options.clone(),
            retirement: Some(rollout::ManagedTraffic::default()),
        };
        assert!(!retirement.needs_exchange(&before, owner.local, 0));
        assert!(retirement.needs_exchange(&patched, owner.local, 0));
        let (tx, mut rx) = watch::channel((10, before.clone()));
        assert!(service::current_exchange(
            &rx,
            &before,
            owner.local,
            10,
            5009
        )?);
        assert!(!service::current_exchange(
            &rx,
            &before,
            owner.local,
            10,
            5010
        )?);
        assert!(!service::current_exchange(
            &rx,
            &before,
            owner.local,
            10,
            9
        )?);
        tx.send_replace((11, patched.clone()));
        assert!(!service::current_exchange(
            &rx,
            &before,
            owner.local,
            10,
            12
        )?);
        rx.borrow_and_update();
        assert!(service::current_exchange(
            &rx,
            &patched,
            owner.local,
            11,
            12
        )?);
        drop(tx);
        assert!(service::current_exchange(&rx, &patched, owner.local, 11, 12).is_err());
    }
    assert_eq!(trust.nodes().len(), 1000);
    assert!(trust.node(peer(1).node).is_some() && trust.node(peer(1000).node).is_some());
    // The first page's permanent disk claim still fences the last page.
    let cut = catalog.read(timeout).await?;
    let duplicate = catalog
        .register_node(
            &cut,
            &FleetRequestIdentity {
                id: [11; 16],
                operation: [12; 16],
                principal: "test".into(),
                expected_revision: cut.revision(),
            },
            &FleetNodeSpec {
                node: peer(1001).node,
                disk: DiskLineage::new(1u128.to_be_bytes())?,
                physical_host: IncarnationId::new([13; 16])?,
                label: "host-1001".into(),
                server_name: "localhost".into(),
                capability_digest: [1; 32],
                storage_instance: None,
            },
            timeout,
        )
        .await;
    // A duplicate disk is a registration precondition failure. A stale
    // revision conflict would not prove the cross-page claim was checked.
    let Err(refusal) = duplicate else {
        anyhow::bail!("duplicate disk was registered");
    };
    assert!(
        matches!(refusal, crate::raft::fleet_catalog::FleetCatalogError::Refused(reason)
            if reason.contains("disk ID")),
        "unexpected duplicate disk result {refusal:?}"
    );
    assert_eq!(catalog.read(timeout).await?.revision(), cut.revision());

    if full {
        let (options, handle) = owners[0].options.clone().with_rotation();
        owners[0].options = options;
        let key = KeyPair::generate()?;
        let cert = CertificateParams::new(vec!["localhost".into()])?.signed_by(&key, &ca)?;
        let rotate = handle.rotate(
            vec![ca.der().clone()],
            vec![cert.der().clone()],
            PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
        );
        let next_key = KeyPair::generate()?;
        let next_leaf =
            CertificateParams::new(vec!["localhost".into()])?.signed_by(&next_key, &ca)?;
        let slow = handle.rotate_with_slow_receipts(
            vec![ca.der().clone()],
            vec![next_leaf.der().clone()],
            PrivatePkcs8KeyDer::from(next_key.serialize_der()).into(),
        );
        let result = domain
            .run(run_loopback(&domain, owners, keys, rotate, slow, trust))
            .await?;
        domain.shutdown().await;
        return result;
    }
    // Size the failure detector for a staged launch. Reservations must
    // neither add a dial target nor provide an indirect probe relay.
    let mut pending = catalog.read(timeout).await?;
    for n in 40_000..40_065 {
        service_owner_tests::reserve(&catalog, &mut pending, n).await?;
    }
    let trust = auth.trust_snapshot(timeout).await?;
    assert!(managed::large_at_start(false, &trust));
    let signer = keys.pop().unwrap();
    let b = owners.pop().unwrap();
    let a = owners.pop().unwrap();
    let reader = auth.trust_reader();
    let ad = b.options.advertise;
    let mut duplicate = ad;
    duplicate.certificate = a.options.advertise.certificate;
    assert!(matches!(
        reader
            .advance_discovery(&trust, duplicate, &signer, || false, timeout)
            .await,
        Err(crate::raft::fleet_catalog::FleetCatalogError::Conflict)
    ));
    assert_eq!(trust.discovery_members(0)?.count(), 2);
    let wrong_key = crate::peer_probe::PeerProbeSigner::generate();
    assert!(reader
        .advance_discovery(&trust, ad, &wrong_key, || false, timeout)
        .await
        .is_err());
    assert!(reader
        .advance_discovery(&trust, ad, &signer, || true, timeout)
        .await
        .is_err());
    // A valid pair at entry can age out while the journal is prepared.
    // The final guard must run before the actual conditional head write.
    let evidence = Monitor::default();
    let remote_host = trust.node(a.local).unwrap();
    let remote_peer = Peer::from_host(remote_host, trust.discovery_for(remote_host).unwrap().0)?;
    evidence.accepted(remote_peer, 5);
    evidence.sent(remote_peer, 5);
    let service = Peer {
        service_only: true,
        ..remote_peer
    };
    for n in 6..100 {
        evidence.accepted(service, n);
        evidence.sent(service, n);
    }
    let prepared = rollout::Prepared {
        options: b.options.clone(),
        retirement: Some(evidence.managed_traffic()),
    };
    evidence.phase("renewing");
    assert!(!evidence.managed_traffic().exchanged(&trust, b.local, 100));
    assert!(!prepared.needs_exchange(&trust, b.local, 30_005));
    assert!(prepared.needs_exchange(&trust, b.local, 30_006));
    assert!(prepared.needs_exchange(&trust, b.local, 4));
    let checks = std::sync::atomic::AtomicU64::new(30_005);
    assert!(matches!(
        reader
            .advance_discovery(
                &trust,
                ad,
                &signer,
                || {
                    let now = checks.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    prepared.needs_exchange(&trust, b.local, now)
                },
                timeout
            )
            .await,
        Err(crate::raft::fleet_catalog::FleetCatalogError::Conflict)
    ));
    assert_eq!(checks.into_inner(), 30_007);
    assert_eq!(catalog.read(timeout).await?.revision(), trust.revision());
    let before_renewal = catalog.object_traffic();
    let revision = reader
        .advance_discovery(&trust, ad, &signer, || false, timeout)
        .await?;
    assert_eq!(revision, trust.revision() + 1);
    let committed = catalog.object_traffic();
    assert!(
        committed.activity.discovery_renewal.puts > before_renewal.activity.discovery_renewal.puts
    );
    assert_eq!(
        reader
            .advance_discovery(&trust, ad, &signer, || false, timeout)
            .await?,
        revision
    );
    let replayed = catalog.object_traffic();
    assert!(replayed.activity.discovery_renewal.gets > committed.activity.discovery_renewal.gets);
    assert_eq!(
        replayed.activity.discovery_renewal.puts,
        committed.activity.discovery_renewal.puts
    );
    // A different proposal against the same stale cut cannot use
    // the receipt of the committed renewal, even for the same owner.
    let mut stale = ad;
    stale.certificate = [92; 32];
    assert!(matches!(
        reader
            .advance_discovery(&trust, stale, &signer, || false, timeout)
            .await,
        Err(crate::raft::fleet_catalog::FleetCatalogError::Conflict)
    ));
    let updated = reader.refresh(Some(&trust), timeout).await?;
    updated.check_successor(&trust)?;
    // A new discovery generation on the very same boot invalidates the
    // opposite observer's old proof, even before the deadline.
    let prior_peer = Peer::from_host(&auth, trust.discovery_for(&auth).unwrap().0)?;
    let observed = Monitor::default();
    observed.accepted(prior_peer, 5);
    observed.sent(prior_peer, 5);
    let prior = observed.managed_traffic();
    assert!(prior.exchanged(&trust, a.local, 6));
    assert!(!prior.exchanged(&updated, a.local, 6));
    assert!(supervisor::resume_can_rebase(&trust, &updated, a.local));
    assert!(!supervisor::resume_can_rebase(&trust, &trust, a.local));
    assert!(!supervisor::resume_can_rebase(&trust, &updated, b.local));
    let mut disrupted = updated.clone();
    disrupted.disruption_held = true;
    assert!(!supervisor::resume_can_rebase(&trust, &disrupted, a.local));
    assert!(std::ptr::eq(trust.nodes(), updated.nodes()));
    assert!(!updated.same_discovery(&trust));
    assert_eq!(
        updated.renewed_since(&trust),
        Some([auth.node()].as_slice())
    );
    assert_eq!(updated.discovery_for(&auth).unwrap().0.get(), 2);
    let trust = updated;
    // A valid fleet certificate cannot substitute for the pinned destination.
    let mut wrong = b.options.advertise;
    wrong.certificate = a.options.advertise.certificate;
    let (sent, received) = futures_util::join!(
        a.options.send(
            wrong,
            "localhost".into(),
            [1; 64],
            bytes::Bytes::from_static(b"test")
        ),
        async {
            b.options
                .receive(b.listener.as_ref().unwrap().accept().await?.0, [1; 64])
                .await
        }
    );
    assert!(sent.is_err() && received.is_err());
    let (foreign, received) = futures_util::join!(
        a.options.send(
            b.options.advertise,
            "localhost".into(),
            [1; 64],
            bytes::Bytes::from_static(b"test")
        ),
        async {
            b.options
                .receive(b.listener.as_ref().unwrap().accept().await?.0, [2; 64])
                .await
        }
    );
    assert!(foreign.is_err());
    assert!(received
        .unwrap_err()
        .to_string()
        .contains("foreign discovery scope"));
    // Exercise the complete duplex path on one authenticated connection.
    // No listener on the caller is polled for the return frame.
    let (sent, served) = futures_util::join!(
        a.options.send(
            b.options.advertise,
            "localhost".into(),
            [1; 64],
            bytes::Bytes::from_static(b"request")
        ),
        async {
            let (leaf, packet, receipt) = b
                .options
                .receive(b.listener.as_ref().unwrap().accept().await?.0, [1; 64])
                .await?;
            assert_eq!(leaf, a.options.advertise.certificate);
            assert_eq!(packet, b"request");
            receipt
                .finish(Some(bytes::Bytes::from_static(b"response")))
                .await
        }
    );
    served?;
    assert_eq!(sent?.as_deref(), Some(&b"response"[..]));
    let left = a.hints.clone();
    let right = b.hints.clone();
    domain.services().configure_peer_probe(Arc::new(signer))?;
    let (tx, rx) = watch::channel((0, trust.clone()));
    let (remote, updates) = watch::channel((0, trust.clone()));
    let monitor = b.monitor.clone();
    a.monitor.lose_next_loopback_ack();
    let clock = domain.services().domain_token().unwrap();
    monitor.attach(b.local, clock.clone(), updates.clone());
    // A controller cannot lend its clock to an observer to make an invalid
    // sample appear fresh. A fresh hint still selects only the exact boot.
    let probe = Monitor::default();
    let (sample, view) = watch::channel((u64::MAX, trust.clone()));
    probe.attach(b.local, clock.clone(), view);
    let host = trust.node(a.local).unwrap();
    let target = Peer::from_host(host, trust.discovery_for(host).unwrap().0)?;
    probe.up(target);
    probe.down(target);
    assert!(probe.next_probe().is_none());
    assert!(probe.page(None, 1).is_err());
    sample.send_replace((clock.mono_ms()?, trust.clone()));
    probe.up(target);
    probe.down(target);
    assert_eq!(probe.next_probe(), Some((a.local, host.boot_binding()?)));
    assert!(probe.page(None, 1)?.unwrap().fresh);
    // Discard queued suspicions on demotion. Observe-only rumors must
    // neither prioritize probes nor survive subsequent promotion.
    probe.up(target);
    probe.down(target);
    probe.policy(RaftDiscoveryMode::ObserveOnly);
    assert!(probe.next_probe().is_none());
    probe.up(target);
    probe.down(target);
    assert!(!probe.propose_refresh());
    probe.policy(RaftDiscoveryMode::Active);
    assert!(probe.next_probe().is_none());
    assert!(probe.propose_refresh());
    let page = probe.page(None, 1)?.unwrap();
    assert_eq!((page.proposed_refreshes, page.suppressed_refreshes), (2, 1));
    probe.feed_request(observation::Feed::Ordinary);
    probe.feed_request(observation::Feed::Supplemental);
    probe.accepted_reply(&foca::Message::Feed);
    assert_eq!(probe.loopback_probe_replies(), 0);
    probe.phase("active");
    let at = clock.mono_ms()?;
    probe.accepted(target, at);
    assert!(!probe.managed_traffic().exchanged(&trust, b.local, at));
    probe.sent(target, at);
    assert!(probe
        .managed_traffic()
        .exchanged(&trust, b.local, at + 30_000));
    assert!(!probe
        .managed_traffic()
        .exchanged(&trust, b.local, at + 30_001));
    probe.backoff(Some("dial_timeout"));
    let page = probe.page(None, 1)?.unwrap();
    assert_eq!(page.backoff_reason.as_deref(), Some("dial_timeout"));
    assert_eq!(page.renewal_samples, 1);
    assert_eq!((page.feed_requests, page.feed_replies), (2, 1));
    assert_eq!(
        (
            page.missing_requests,
            page.missing_failures,
            page.missing_deferred
        ),
        (0, 0, 0)
    );
    assert!(page.recommendation().contains("sampling is paused"));
    probe.backoff(Some("slow_transfer"));
    let mut slow = probe.page(None, 1)?.unwrap();
    assert!(slow.recommendation().contains("reply latency"));
    slow.fresh = false;
    assert!(slow.recommendation().contains("Restore catalog access"));
    probe.phase("renewing");
    let page = probe.page(None, 1)?.unwrap();
    assert_eq!(page.backoff_reason, None);
    assert_eq!((page.feed_requests, page.feed_replies), (2, 1));
    probe.feed_request(observation::Feed::Missing);
    probe.failed(
        observation::Direction::Outbound(Some(observation::Feed::Missing)),
        false,
    );
    probe.missing_deferred(false);
    let page = probe.page(None, 1)?.unwrap();
    assert_eq!(page.missing_growth_deferred, Some(0));
    assert_eq!(
        (
            page.missing_requests,
            page.missing_failures,
            page.missing_deferred
        ),
        (1, 1, 1)
    );
    assert_eq!((page.feed_requests, page.renewal_samples), (3, 1));
    probe.missing_deferred(true);
    let next = probe.page(None, 1)?.unwrap();
    assert_eq!(
        (next.missing_deferred, next.missing_growth_deferred),
        (2, Some(1))
    );
    let mut earlier = serde_json::to_value(&next)?;
    earlier
        .as_object_mut()
        .unwrap()
        .remove("missing_growth_deferred");
    let earlier: RaftDiscoveryPage = serde_json::from_value(earlier)?;
    assert_eq!(earlier.missing_growth_deferred, None);
    assert_eq!(
        (
            page.failed_connections,
            page.connection_failures.outbound_errors
        ),
        (1, 1)
    );
    assert!(probe
        .set_mode(RaftDiscoveryMode::TargetedOnly)
        .await
        .is_err());
    // A queued command is checked against the observer again, even when
    // local policy has cycled back without changing the catalog generation.
    assert!(probe.page(None, 1)?.unwrap().mode_basis.is_none());
    let channel = probe.control(false);
    probe.phase("active");
    let basis = probe.page(None, 1)?.unwrap().mode_basis.unwrap();
    assert!(probe.accepts_mode(RaftDiscoveryMode::ObserveOnly, &basis));
    probe.policy(RaftDiscoveryMode::ObserveOnly);
    probe.policy(RaftDiscoveryMode::Active);
    assert!(!probe.accepts_mode(RaftDiscoveryMode::TargetedOnly, &basis));
    // A disruption gates a new signed generation, not the scheduling
    // policy of an existing listener or the ability to retire it.
    sample.send_replace((clock.mono_ms()?, disrupted));
    let live = probe.page(None, 1)?.unwrap().mode_basis.unwrap();
    assert!(probe.accepts_mode(RaftDiscoveryMode::ObserveOnly, &live));
    assert!(probe.accepts_mode(RaftDiscoveryMode::TargetedOnly, &live));
    probe.policy(RaftDiscoveryMode::TargetedOnly);
    probe.phase("suspended");
    let held = probe.page(None, 1)?.unwrap();
    assert!(held.disruption_held && held.recommendation().contains("disruption slot"));
    let paused = held.mode_basis.unwrap();
    assert!(!probe.accepts_mode(RaftDiscoveryMode::Active, &paused));
    assert!(!probe.accepts_mode(RaftDiscoveryMode::ObserveOnly, &paused));
    assert!(probe.accepts_mode(RaftDiscoveryMode::TargetedOnly, &paused));
    sample.send_replace((clock.mono_ms()?, trust.clone()));
    let current = probe.page(None, 1)?.unwrap().mode_basis.unwrap();
    assert!(probe.accepts_mode(RaftDiscoveryMode::Active, &current));
    probe.policy(RaftDiscoveryMode::Active);
    probe.phase("active");
    let current = probe.page(None, 1)?.unwrap().mode_basis.unwrap();
    drop(sample);
    assert!(!probe.page(None, 1)?.unwrap().fresh);
    assert!(!probe.accepts_mode(RaftDiscoveryMode::Active, &current));
    assert!(probe.accepts_mode(RaftDiscoveryMode::TargetedOnly, &current));
    drop(channel);
    assert!(!probe.accepts_mode(RaftDiscoveryMode::TargetedOnly, &current));
    let (shutdown, stop) = watch::channel(false);
    let poll = reader.independent();
    domain
        .run(async {
            // Measure one unchanged safety poll before starting either owner.
            // Count all adapter attempts, even if a future change were to label
            // a probe-triggered read as managed trust traffic.
            let attempts = || {
                let t = catalog.object_traffic();
                [t.authority, t.individual, t.batches]
                    .iter()
                    .map(|c| c.gets + c.heads + c.lists + c.puts)
                    .sum::<u64>()
            };
            let before = attempts();
            let mut cut = poll.refresh(Some(&trust), timeout).await?;
            assert_eq!(cut.revision(), revision);
            let baseline = attempts();
            let per_poll = baseline - before;
            assert!(per_poll > 0, "unmetered safety poll");
            let start = crate::asyncrt::mono_ms();
            tx.send_modify(|v| v.0 = start);
            remote.send_modify(|v| v.0 = start);
            let check = async {
                let result = crate::asyncrt::timeout(Duration::from_secs(20), async {
                    while !left.lock().contains(&peer(1000).node)
                        || !right.lock().contains(&peer(1).node)
                    {
                        crate::asyncrt::sleep(Duration::from_millis(20)).await;
                    }
                    // Both directions must complete a matched TLS Ping/Ack.
                    // Feed replies and membership hints cannot satisfy this.
                    let mut polls = 0;
                    let start = loop {
                        let now = crate::asyncrt::mono_ms();
                        cut = poll.refresh(Some(&cut), timeout).await?;
                        assert_eq!(cut.revision(), revision);
                        polls += 1;
                        tx.send_replace((now, cut.clone()));
                        remote.send_replace((now, cut.clone()));
                        let replies = [a.monitor.loopback_probe_replies(), monitor.loopback_probe_replies()];
                        // Losing A's first authenticated Ack must activate the
                        // direct receipt even before 65 peers have published.
                        let refutations = a.monitor.loopback_suspicion_replies().unwrap_or(0);
                        if replies.iter().all(|n| *n > 0) && refutations > 0 {
                            let observed = attempts() - baseline;
                            assert_eq!(observed, polls * per_poll, "unexpected store traffic during gossip");
                            eprintln!("verified direct probe replies {replies:?}, {refutations} suspicion replies, {polls} independent polls, {observed} store attempts");
                            break now;
                        }
                        crate::asyncrt::sleep(Duration::from_millis(200)).await;
                    };
                    // Withhold only B's independent safety poll. A keeps
                    // routing. No successor may be installed on stale trust.
                    loop {
                        let now = crate::asyncrt::mono_ms();
                        cut = poll.refresh(Some(&cut), timeout).await?;
                        tx.send_replace((now, cut.clone()));
                        if now.saturating_sub(start) >= 5500 {
                            remote.send_replace((now, cut.clone()));
                            let status = monitor.page(None, 4)?.unwrap();
                            if status.renewals == 1
                                && status.generation == 3
                                && status.observed_peers == 1
                                && status.exchange_age_ms.is_some()
                            {
                                assert_eq!(status.automatic_renewals, 1);
                                assert_eq!(status.last_renewal.as_deref(), Some("trust_expired"));
                                assert_eq!(cut.revision(), revision + 1);
                                break;
                            }
                        } else {
                            assert_eq!(cut.revision(), revision);
                        }
                        crate::asyncrt::sleep(Duration::from_millis(200)).await;
                    }
                    Ok::<_, anyhow::Error>(())
                })
                .await;
                shutdown.send_replace(true);
                result
            };
            let (first, second, observed) = futures_util::join!(
                a.run(rx, stop.clone(), 0, None),
                b.supervise(reader, updates, stop, |_| Ok(())),
                check
            );
            first?;
            second?;
            observed.map_err(|_| anyhow::anyhow!("automatic rejoin timed out"))??;
            Ok::<_, anyhow::Error>(())
        })
        .await??;
    domain.shutdown().await;
    Ok(())
}

/// Drive real Foca membership over the Cellule wire codec without sockets.
/// No application of precomputed membership or elapsed-time guarantees.
#[test]
#[ignore = "full 1,000 by 999 gossip dissemination campaign"]
fn thousand_instances_converge_from_sparse_seeds_after_partition() {
    use rand::Rng;

    const N: usize = 1000;
    let roster = roster(N as u128);
    let ids: Vec<_> = roster.values().copied().collect();
    let pending: Vec<_> = (0..N).map(|_| Pending::default()).collect();
    let mut nodes: Vec<_> = ids
        .iter()
        .zip(&pending)
        .map(|(&p, h)| instance(p, &roster, h))
        .collect();
    let mut rt: Vec<_> = (0..N).map(|_| AccumulatingRuntime::new()).collect();
    let mut rng = StdRng::seed_from_u64(183);
    let mut cursors: Vec<_> = (0..N).map(|_| rng.gen_range(0..usize::MAX)).collect();
    let mut lost = 0;
    for round in 0..180 {
        let split = round < 5;
        for i in 0..N {
            if nodes[i].num_members() == 0 || round % 10 == 0 {
                let targets = service::seed_targets(
                    &roster,
                    ids[i],
                    nodes[i].iter_members().map(|m| *m.id()),
                    &mut cursors[i],
                );
                for target in targets {
                    nodes[i].announce(target, &mut rt[i]).unwrap();
                }
            }
            nodes[i].gossip(&mut rt[i]).unwrap();
        }
        // Deliver the entire round before handling feeds, dropping one
        // percent of packets even after restoring cross-partition links.
        for _ in 0..2 {
            let mut messages = Vec::new();
            for (src, output) in rt.iter_mut().enumerate() {
                while let Some((dst, packet)) = output.to_send() {
                    let j = ids.binary_search_by_key(&dst.node, |p| p.node).unwrap();
                    if (split && (src < N / 2) != (j < N / 2)) || rng.gen_ratio(1, 100) {
                        lost += 1;
                    } else {
                        messages.push((j, packet));
                    }
                }
                while output.to_notify().is_some() {}
            }
            for (j, packet) in messages {
                nodes[j].handle_data(&packet, &mut rt[j]).unwrap();
            }
        }
        if split {
            assert!(nodes.iter().all(|n| n.num_members() < N / 2));
        } else if nodes.iter().all(|n| n.num_members() == N - 1) {
            assert!(lost > 0);
            return;
        }
    }
    panic!(
        "minimum observed membership {:?}",
        nodes.iter().map(|n| n.num_members()).min()
    );
}

#[test]
fn cold_join_spreads_across_catalog_and_visits_every_seed() {
    for size in [2, 3, 4, 10, 999, 1000] {
        let entries = roster(size);
        let mut cursor = usize::MAX;
        let mut seen = std::collections::BTreeSet::new();
        for _ in 0..size {
            let seeds = service::seed_targets(&entries, peer(1), std::iter::empty(), &mut cursor);
            let mut ids: Vec<_> = seeds
                .into_iter()
                .map(|p| u128::from_be_bytes(p.node.bytes()))
                .collect();
            ids.sort_unstable();
            ids.dedup();
            assert_eq!(ids.len() as u128, (size - 1).min(3));
            assert!(ids
                .windows(2)
                .all(|pair| pair[1] - pair[0] >= (size - 1) / 3));
            seen.extend(ids);
        }
        assert!(seen.into_iter().eq(2..=size));
    }
}

#[test]
fn roster_change_cancels_only_matching_discovery_dials() {
    let mut dials = service::Dials::default();
    let mut tracked = Vec::new();
    for n in [1, 2, 1, 3] {
        let (cancel, _registration) = futures_util::future::AbortHandle::new_pair();
        let slot = dials.register(peer(n).node, cancel.clone()).unwrap();
        tracked.push((slot, n, cancel));
    }
    dials.cancel_changed(|id| *id == peer(1).node);
    for (_, n, handle) in &tracked {
        assert_eq!(handle.is_aborted(), *n == 1);
    }
    // A completed send can free one slot while other sends to the same
    // destination remain pending. Never mistake the reused slot for them.
    dials.finish(tracked[0].0);
    let (fresh, _registration) = futures_util::future::AbortHandle::new_pair();
    assert_eq!(
        dials.register(peer(4).node, fresh.clone()).unwrap(),
        tracked[0].0
    );
    dials.cancel_changed(|id| *id == peer(1).node);
    assert!(!fresh.is_aborted());
}

#[test]
fn staggered_start_preserves_direct_partition_healing() {
    let mut turn = 0;
    assert!(!service::sample_connected(1000, 0, &mut turn));
    for n in 1..=100 {
        assert_eq!(service::sample_connected(1000, 500, &mut turn), n % 4 != 0);
    }
    for active in [936, 998, 999] {
        assert!(!service::sample_connected(1000, active, &mut turn));
    }
    assert!(!service::sample_connected(64, 1, &mut turn));
}

#[test]
fn partition_rejoin_limits_silent_dials_and_preserves_direct_attempts() {
    let mut rng = StdRng::seed_from_u64(99);
    for total in [65usize, 128, 143, 256, 512, 1000] {
        let mut turn = 0;
        let deficit = total.div_ceil(10).min(64);
        for n in 1..=100 {
            assert_eq!(
                service::sample_connected(total, total - 1 - deficit, &mut turn),
                n % 4 != 0
            );
        }
        assert!(!service::sample_connected(
            total,
            total - deficit,
            &mut turn
        ));
        assert!(!service::sample_connected(total, 0, &mut turn));
        let mut deadline = u64::MAX;
        for now in 0..2100 {
            let next = service::changed_deadline(now, deadline, total, false, &mut rng);
            assert!((2100..=30_000).contains(&next) && next <= deadline);
            deadline = next;
        }
        assert_eq!(
            service::changed_deadline(99, 100, total, false, &mut rng),
            100
        );
    }
    for total in [2, 16, 64, 65, 1000] {
        let mut deadline = 8000;
        for now in 0..5000 {
            let next = service::changed_deadline(now, deadline, total, true, &mut rng);
            assert!((5000..=deadline).contains(&next));
            deadline = next;
        }
        assert_eq!(service::changed_deadline(99, 90, total, true, &mut rng), 90);
    }
}

#[test]
fn missing_peer_retries_bound_failed_rounds_without_starving_healing() {
    use seeds::{MissingRetry, Round};
    let mut rng = StdRng::seed_from_u64(84);
    let mut retry = MissingRetry::default();
    // After a real miss, defer while previously silent listeners return.
    // Stale progress and repeated up/down notifications cannot buy time.
    retry.failed(0, 500, &mut rng);
    retry.joined(14_000, 502);
    assert_eq!(retry.round(15_000, 1000, 502), Round::Missing);
    retry.joined(15_000, 503);
    assert_eq!(retry.round(15_001, 1000, 503), Round::Growing);
    assert_eq!(retry.round(15_001, 1000, 502), Round::Missing);
    assert_eq!(retry.round(15_001, 1000, 990), Round::Missing);
    retry.joined(19_999, 503);
    assert_eq!(retry.round(20_000, 1000, 503), Round::Missing);
    retry.joined(44_999, 504);
    assert_eq!(retry.round(45_000, 1000, 504), Round::Missing);
    retry.failed(45_000, 504, &mut rng);
    for n in 1..60 {
        retry.joined(45_000 + n * 1000, 504 + n as usize);
    }
    assert_eq!(retry.round(105_000, 1000, 563), Round::Missing);
    retry.reset();
    for (total, active) in [(64, 2), (1000, 0), (1000, 999)] {
        assert_eq!(retry.round(0, 1000, 700), Round::Missing);
        retry.failed(1, 700, &mut rng);
        // A changed missing population must not let everyone try again.
        assert_eq!(retry.round(12_000, 999, 700), Round::Backoff);
        assert_eq!(retry.round(15_001, 999, 700), Round::Missing);
        retry.failed(15_002, 700, &mut rng);
        assert_eq!(retry.round(39_001, 999, 997), Round::Backoff);
        assert_eq!(retry.round(45_002, 999, 997), Round::Missing);
        retry.failed(45_003, 997, &mut rng);
        assert_eq!(retry.round(45_004, total, active), Round::Ordinary);
    }
    for total in [65, 143, 1000] {
        let mut turn = 0;
        let mut retry = MissingRetry::default();
        let mut attempts = Vec::new();
        let mut samples = 0;
        for now in (0..180_000).step_by(2500) {
            if service::sample_connected(total, total / 2, &mut turn) {
                samples += 1;
                continue;
            }
            if retry.round(now, total, total / 2) == Round::Missing {
                attempts.push(now);
                retry.failed(now, total / 2, &mut rng);
            }
        }
        assert_eq!(samples, 54);
        assert_eq!(
            attempts,
            [7500, 27_500, 57_500, 87_500, 117_500, 147_500, 177_500]
        );
        retry.reset();
        assert_eq!(retry.round(180_000, total, total / 2), Round::Missing);
        retry.failed(180_000, total / 2, &mut rng);
        assert_eq!(retry.round(195_000, total, total / 2), Round::Missing);
    }
}

#[test]
fn staged_resume_yields_to_progress_but_cannot_starve_a_missing_peer() {
    use seeds::{MissingRetry, Round};
    let mut rng = StdRng::seed_from_u64(123);
    let mut retry = MissingRetry::new(true);
    // A cold owner still runs its complete ordinary seed walk.
    assert_eq!(retry.round(1, 143, 0), Round::Ordinary);
    retry.joined(2, 2);
    assert_eq!(retry.round(3, 143, 2), Round::Missing);
    retry.joined(4, 3);
    assert_eq!(retry.round(5, 143, 3), Round::Growing);
    // Falling below the high water mark, nearing convergence or ten
    // seconds with no new high makes the same turn eligible immediately.
    retry.joined(1000, 6);
    assert_eq!(retry.round(1001, 143, 5), Round::Missing);
    let mut tail = MissingRetry::new(true);
    tail.joined(1000, 61);
    assert_eq!(tail.round(1002, 65, 61), Round::Missing);
    retry.joined(10_900, 6);
    assert_eq!(retry.round(10_999, 143, 6), Round::Growing);
    assert_eq!(retry.round(11_000, 143, 6), Round::Missing);
    retry.joined(29_999, 7);
    assert_eq!(retry.round(30_004, 143, 7), Round::Growing);
    assert_eq!(retry.round(30_005, 143, 7), Round::Missing);

    // A real failure charges ordinary backoff. Subsequent growth can
    // delay a probe by at most 30s beyond that original retry deadline.
    retry.failed(30_005, 7, &mut rng);
    retry.joined(44_000, 10);
    assert_eq!(retry.round(45_005, 143, 10), Round::Growing);
    retry.joined(75_004, 11);
    assert_eq!(retry.round(75_005, 143, 11), Round::Missing);
    retry.failed(75_005, 11, &mut rng);
    retry.joined(130_000, 18);
    assert_eq!(retry.round(135_005, 143, 18), Round::Missing);
    for boundary in [(64, 2), (143, 0), (143, 142)] {
        let mut resumed = MissingRetry::new(true);
        resumed.joined(1, 3);
        assert_eq!(resumed.round(2, boundary.0, boundary.1), Round::Ordinary);
        resumed.joined(3, 4);
        assert_eq!(resumed.round(4, 143, 4), Round::Missing);
    }
    retry.reset();
    retry.joined(135_006, 21);
    assert_eq!(retry.round(135_007, 143, 21), Round::Missing);
}

#[test]
fn resumed_partitions_save_dials_only_while_distinct_peers_return() {
    use seeds::{MissingRetry, Round};
    // Replay an identical three-second announcement clock. One partition
    // sees a returning listener every four seconds. Then growth stops.
    for total in [143, 256, 512, 1000] {
        let run = |resuming, growing| {
            let mut rng = StdRng::seed_from_u64(74);
            let mut retry = MissingRetry::new(resuming);
            let mut turn = 0;
            let mut attempts = Vec::new();
            for now in (0..=360_000).step_by(1000) {
                let connected = 1 + if growing {
                    now.min(180_000) as usize / 4000
                } else {
                    0
                };
                retry.joined(now, connected);
                if now % 3000 == 0
                    && !service::sample_connected(total, connected, &mut turn)
                    && retry.round(now, total, connected) == Round::Missing
                {
                    attempts.push(now);
                    retry.failed(now, connected, &mut rng);
                }
            }
            attempts
        };
        assert_eq!(run(true, false), run(false, false));
        let normal = run(false, true);
        let resumed = run(true, true);
        let during_growth = |calls: &[u64]| calls.iter().filter(|&&now| now < 180_000).count();
        assert!(during_growth(&resumed) < during_growth(&normal));
        assert!(resumed[0] <= 9000 + 30_000 + 12_000);
        assert!(resumed.windows(2).all(|w| w[1] - w[0] <= 60_000 + 12_000));
        let stable: Vec<_> = resumed
            .iter()
            .copied()
            .filter(|&now| now > 210_000)
            .collect();
        assert!(stable.len() >= 4);
        assert!(stable.windows(2).all(|w| w[1] - w[0] <= 30_000 + 12_000));
    }
}

#[test]
fn retained_generations_trigger_bounded_owner_replacement() {
    service::check_membership_budget(1024, 1024).unwrap();
    service::check_membership_budget(128, 1920).unwrap();
    for (live, retired) in [(1024, 1025), (128, 1921), (usize::MAX, 1)] {
        let error = service::check_membership_budget(live, retired).unwrap_err();
        let cause = *error.downcast_ref::<observation::Renewal>().unwrap();
        assert!(matches!(cause, observation::Renewal::MembershipCapacity));
        assert_eq!(supervisor::renewal_spread_ms(cause, 1000), 45_000);
    }
}

#[test]
fn renewal_samples_are_spread_bounded_and_stop_at_convergence() {
    let pressure = service::Pressure::default();
    let mut entries = roster(1000);
    let mut own = peer(522);
    let mut rng = StdRng::seed_from_u64(42);
    let mut cold = service::Rejoin::new(own, 0, 0);
    assert!(cold
        .poll(1, &pressure, &entries, 100, &mut rng, |_| true)
        .is_none());
    own.generation = NonZeroU64::new(2).unwrap();
    entries.insert(own.node, own);
    let mut small = service::Rejoin::new(own, 0, 0);
    assert!(small
        .poll(1, &pressure, &roster(64), 10, &mut rng, |_| true)
        .is_none());
    let mut rejoin = service::Rejoin::new(own, 0, 980);
    assert!(rejoin
        .poll(0, &pressure, &entries, 0, &mut rng, |_| true)
        .is_none());
    let mut seen = std::collections::BTreeSet::new();
    let mut previous = 0;
    for now in 1..=61_000 {
        if let Some(target) = rejoin.poll(now, &pressure, &entries, 998, &mut rng, |_| true) {
            assert!(now < 60_000 && (400..=650).contains(&(now - previous)));
            assert_ne!(target.node, own.node);
            assert!(seen.insert(target.node));
            previous = now;
        }
    }
    assert!((92..=149).contains(&seen.len()));
    // A grant in the catalog alone cannot trigger supplemental dials
    // to a suspended listener. Do not redirect its slot to a live one.
    let mut partial = service::Rejoin::new(own, 0, 521);
    let connected = |candidate: &Peer| *candidate == peer(524);
    assert!(partial
        .poll(0, &pressure, &entries, 1, &mut rng, connected)
        .is_none());
    assert!(partial
        .poll(399, &pressure, &entries, 1, &mut rng, connected)
        .is_none());
    assert_eq!(
        partial.poll(650, &pressure, &entries, 1, &mut rng, connected),
        Some(peer(524))
    );
    let mut finished = service::Rejoin::new(own, 0, 521);
    assert_eq!(
        finished.poll(0, &pressure, &entries, 1, &mut rng, |_| true),
        Some(peer(523))
    );
    assert!(finished
        .poll(1, &pressure, &entries, 999, &mut rng, |_| true)
        .is_none());
    assert!(finished
        .poll(1000, &pressure, &entries, 998, &mut rng, |_| true)
        .is_none());
}

#[test]
fn slow_successes_pace_rejoin_without_overriding_local_overload() {
    let mut entries = roster(1000);
    let mut own = peer(522);
    own.generation = NonZeroU64::new(2).unwrap();
    entries.insert(own.node, own);
    let mut rng = StdRng::seed_from_u64(17);
    let mut pressure = service::Pressure::default();
    let mut rejoin = service::Rejoin::new(own, 0, 521);
    let mut sampled = std::collections::BTreeSet::new();
    let mut previous = None;
    assert_eq!(pressure.catch_up_interval(0, 64), 2500);
    // A delayed timer first stops sampling. A successful but slow probe
    // every three seconds must neither clear that pause nor renew it.
    for now in 250..=61_000 {
        if now % 3000 == 250 {
            pressure.slow_transfer(now - 250, now);
        }
        assert!(pressure.shedding(now, now, (now == 250).then_some(125)));
        let target = rejoin.poll(now, &pressure, &entries, 900, &mut rng, |_| true);
        if now < 5250 {
            assert_eq!(pressure.reason(), Some("timer_lag"));
            assert_eq!(pressure.catch_up_interval(now, 64), 10_000);
            assert!(target.is_none());
            continue;
        }
        assert_eq!(pressure.reason(), Some("slow_transfer"));
        assert_eq!(pressure.catch_up_interval(now, 64), 5000);
        assert_eq!(pressure.catch_up_interval(now, 1), 30_000);
        if let Some(peer) = target {
            assert!(now < 60_000);
            if let Some(last) = previous.replace(now) {
                assert!((750..=1000).contains(&(now - last)));
            }
            assert!(sampled.insert(peer.node));
        }
    }
    assert!((55..=73).contains(&sampled.len()));
}

#[test]
fn transport_counters_distinguish_local_deadlines_from_remote_failures() {
    use observation::Direction;
    let m = Monitor::default();
    m.failed(Direction::Inbound, false);
    m.failed(Direction::Inbound, true);
    m.failed(Direction::Outbound(None), false);
    m.failed(Direction::Outbound(None), true);
    m.failed(Direction::Outbound(None), true);
    let f = m.failures();
    assert_eq!(
        (
            f.inbound_errors,
            f.inbound_timeouts,
            f.outbound_errors,
            f.outbound_timeouts
        ),
        (1, 1, 1, 2)
    );
    assert_eq!(f.total(), 5);
}

#[test]
fn announcement_prefers_missing_and_replaced_identities_with_bounded_fanout() {
    let mut members = roster(5);
    let mut cursor = 0;
    let choose = |roster: &Roster, seen: Vec<Peer>, cursor: &mut usize| {
        service::seed_targets(roster, peer(1), seen.into_iter(), cursor)
    };
    assert_eq!(choose(&members, vec![], &mut cursor).len(), 3);
    let seen = vec![peer(2), peer(3), peer(4)];
    assert_eq!(choose(&members, seen.clone(), &mut cursor), vec![peer(5)]);
    let mut newer = peer(4);
    newer.generation = NonZeroU64::new(2).unwrap();
    members.insert(newer.node, newer);
    let mut seen = seen;
    seen.push(peer(5));
    assert_eq!(choose(&members, seen, &mut cursor), vec![newer]);
    assert!(choose(&roster(1), vec![], &mut cursor).is_empty());
}

#[tokio::test]
#[ignore = "1,000 actual boot signers, TLS preflights and 3,000 durable generation changes"]
async fn thousand_boot_catalog_rollout_verifies_all_generations() -> anyhow::Result<()> {
    use crate::bucket::{Bucket, StorageBackend};
    use crate::raft::fleet_catalog::{
        FleetCatalog, FleetNodeSpec, FleetRequestIdentity, TrustStage,
    };
    use cellule_logic::consensus::{ClusterId, DiskLineage, EngineInstanceId, IncarnationId};
    use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair};
    use rustls::pki_types::PrivatePkcs8KeyDer;
    use std::sync::Arc;
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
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
        &domain,
        bucket,
        ClusterId::new([1; 16])?,
        IncarnationId::new([2; 16])?,
        "rollout/",
    )?;
    let timeout = Duration::from_secs(10);
    catalog.initialize(timeout).await?;
    let ca = || -> anyhow::Result<_> {
        let mut params = CertificateParams::new(Vec::<String>::new())?;
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        Ok(CertifiedIssuer::self_signed(params, KeyPair::generate()?)?)
    };
    let old = ca()?;
    let new = ca()?;
    let change = RaftFocaTrustChange::new(vec![old.der().clone()], vec![new.der().clone()])?;
    let mut hosts = Vec::new();
    for n in 1..=1000u128 {
        let id = peer(n);
        let storage = EngineInstanceId::new(n.to_be_bytes())?;
        let cut = catalog.read(timeout).await?;
        let commit = catalog
            .register_node(
                &cut,
                &FleetRequestIdentity {
                    id: n.to_be_bytes(),
                    operation: (n + 1000).to_be_bytes(),
                    principal: "scale".into(),
                    expected_revision: cut.revision(),
                },
                &FleetNodeSpec {
                    node: id.node,
                    disk: DiskLineage::new(n.to_be_bytes())?,
                    physical_host: IncarnationId::new(n.to_be_bytes())?,
                    label: format!("host-{n}"),
                    server_name: "localhost".into(),
                    capability_digest: [1; 32],
                    storage_instance: Some(storage),
                },
                timeout,
            )
            .await?;
        let host = catalog
            .authorize_host(&commit.snapshot, id.node, timeout)
            .await?;
        let mut identities = Vec::new();
        let addr = std::net::SocketAddr::from(([127, 0, 0, 1], 10000 + u16::try_from(n)?));
        for issuer in [&old, &new] {
            let key = KeyPair::generate()?;
            let cert = CertificateParams::new(vec!["localhost".into()])?.signed_by(&key, issuer)?;
            let options = RaftFocaOptions::new(
                addr,
                addr,
                vec![issuer.der().clone()],
                vec![cert.der().clone()],
                PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
            )?;
            let joint = options.clone().with_overlap(&change)?;
            joint.preflight("localhost".into()).await?;
            identities.push((options.advertise, joint.advertise));
        }
        let signer = crate::peer_probe::PeerProbeSigner::generate();
        let boot = host
            .bind_boot(
                storage,
                id.process,
                ProposalId::new((n + 2000).to_be_bytes())?,
                signer.public_key_bytes(),
                Some(identities[0].0),
                timeout,
            )
            .await?;
        hosts.push((
            boot,
            signer,
            [
                identities[0].0,
                identities[0].1,
                identities[1].1,
                identities[1].0,
            ],
        ));
    }
    let cut = catalog.read(timeout).await?;
    let request = FleetRequestIdentity {
        id: [171; 16],
        operation: [172; 16],
        principal: "test-issuer".into(),
        expected_revision: cut.revision(),
    };
    catalog
        .begin_discovery_rollout(&cut, &request, &change, timeout)
        .await?;
    let mut trust = hosts[0].0.trust_snapshot(timeout).await?;
    for (step, stage) in [
        (1, TrustStage::Overlap),
        (2, TrustStage::Reissued),
        (3, TrustStage::Final),
    ] {
        let sample = seeds::ResumeSeeds::capture(
            &trust,
            peer(1).node,
            &mut StdRng::seed_from_u64(step as u64),
        )?;
        let before = sample.sampled().to_vec();
        assert_eq!(before.len(), 24);
        assert!(before.iter().all(|p| p.node != peer(1).node));
        assert_eq!(
            before
                .iter()
                .map(|p| p.node)
                .collect::<std::collections::BTreeSet<_>>()
                .len(),
            24
        );
        for (i, (boot, signer, ads)) in hosts.iter().enumerate() {
            if i == 999 && step < 3 {
                let (first, key, identities) = &hosts[0];
                assert!(first
                    .trust_reader()
                    .advance_discovery(&trust, identities[step + 1], key, || false, timeout)
                    .await
                    .is_err());
                assert_eq!(catalog.read(timeout).await?.revision(), trust.revision());
            }
            let reader = boot.trust_reader();
            let applied = reader
                .advance_discovery(&trust, ads[step], signer, || false, timeout)
                .await?;
            let refreshed = reader.refresh(Some(&trust), timeout).await?;
            refreshed.check_successor(&trust)?;
            assert_eq!(refreshed.revision(), applied);
            assert_eq!(refreshed.copied_discovery_buckets(&trust), 1);
            assert_eq!(
                refreshed.discovery_for(boot),
                Some((NonZeroU64::new(step as u64 + 1).unwrap(), ads[step]))
            );
            trust = refreshed;
        }
        assert_eq!(trust.rollout.as_ref().unwrap().floor, stage);
        let clock = domain.services().domain_token().unwrap();
        let now = clock.mono_ms()?;
        let (tx, view) = tokio::sync::watch::channel((now, trust.clone()));
        let monitor = Monitor::default();
        monitor.attach(peer(1).node, clock, view);
        monitor.phase("active");
        let directions = || -> anyhow::Result<_> {
            let page = monitor.page(None, 1)?.unwrap();
            let status = page.rollout.as_ref().unwrap();
            Ok((
                status.managed_inbound_recent,
                status.managed_outbound_recent,
            ))
        };
        if stage == TrustStage::Reissued {
            let host = trust.node(peer(2).node).unwrap();
            let managed = Peer::from_host(host, trust.discovery_for(host).unwrap().0)?;
            let service = Peer {
                service_only: true,
                ..managed
            };
            monitor.accepted(service, now);
            monitor.sent(service, now);
            assert_eq!(directions()?, (Some(false), Some(false)));
            monitor.accepted(managed, now);
            assert_eq!(directions()?, (Some(true), Some(false)));
            assert!(monitor
                .page(None, 1)?
                .unwrap()
                .recommendation()
                .contains("outbound"));
            monitor.sent(managed, now);
            assert_eq!(directions()?, (Some(true), Some(true)));
            monitor.phase("renewing");
            assert_eq!(directions()?, (None, None));
            monitor.phase("active");
            assert_eq!(directions()?, (Some(false), Some(false)));
        } else {
            assert_eq!(directions()?, (None, None));
        }
        drop(tx);
        assert!(!monitor.page(None, 1)?.unwrap().fresh);
        assert_eq!(directions()?, (None, None));
        let cold = hosts[999].0.trust_snapshot(timeout).await?;
        cold.check_successor(&trust)?;
        assert_eq!(cold.participants().count(), 1000);
        let mut current = Roster::new();
        for (host, _, ads) in &hosts {
            assert_eq!(cold.discovery_for(host).unwrap().1, ads[step]);
            let next = Peer::from_host(host, cold.discovery_for(host).unwrap().0)?;
            current.insert(next.node, next);
        }
        // A rotation during suspension is only a hint. Skip an unchanged
        // identity, a withdrawn peer and every kind of different binding.
        current.insert(before[0].node, before[0]);
        current.remove(&before[1].node);
        current.get_mut(&before[2].node).unwrap().boot = before[1].boot;
        current.get_mut(&before[3].node).unwrap().process = before[1].process;
        current.get_mut(&before[4].node).unwrap().epoch += 1;
        current.get_mut(&before[5].node).unwrap().service_only = true;
        assert_eq!(
            sample.targets(&current),
            before[6..9]
                .iter()
                .map(|p| current[&p.node])
                .collect::<Vec<_>>()
        );
    }
    let (owner, signer, ads) = &hosts[0];
    // A leaf is still reserved when its old owner has rotated away from
    // it. Use the current address, trust stage, boot and owner signature.
    let mut reused = ads[3];
    reused.certificate = hosts[999].2[0].certificate;
    assert!(matches!(
        owner
            .trust_reader()
            .advance_discovery(&trust, reused, signer, || false, timeout)
            .await,
        Err(crate::raft::fleet_catalog::FleetCatalogError::Conflict)
    ));
    assert_eq!(trust.discovery_members(0)?.count(), 1000);
    assert!(owner
        .trust_reader()
        .advance_discovery(&trust, ads[0], signer, || false, timeout)
        .await
        .is_err());
    assert!(owner
        .bind_boot(
            EngineInstanceId::new(1u128.to_be_bytes())?,
            ProcessGeneration::new([92; 16])?,
            ProposalId::new([93; 16])?,
            signer.public_key_bytes(),
            Some(ads[0]),
            timeout
        )
        .await
        .is_err());
    assert_eq!(catalog.read(timeout).await?.revision(), trust.revision());
    // A denial applies to the same DER leaf even after a restart. A
    // different boot with an allowed leaf resets only its own generation.
    let (last, key, identities) = &hosts[999];
    let pin = identities[3].certificate;
    let cut = catalog.read(timeout).await?;
    let revoked = catalog
        .revoke_discovery_certificate(
            &cut,
            &FleetRequestIdentity {
                id: [173; 16],
                operation: [174; 16],
                principal: "test-issuer".into(),
                expected_revision: cut.revision(),
            },
            pin,
            timeout,
        )
        .await?;
    let denied = owner.trust_reader().refresh(Some(&trust), timeout).await?;
    denied.check_successor(&trust)?;
    assert!(!denied.same_discovery(&trust));
    assert!(denied.renewed_since(&trust).is_none());
    assert!(denied.discovery_changes_since(&trust).is_none());
    assert!(denied.revoked(pin));
    assert_eq!(denied.discovery_members(0)?.count(), 999);
    assert_eq!(trust.discovery_members(0)?.count(), 1000);
    assert!(last
        .trust_reader()
        .advance_discovery(&denied, identities[3], key, || false, timeout)
        .await
        .is_err());
    let instance = EngineInstanceId::new(1000u128.to_be_bytes())?;
    let rejoin = crate::peer_probe::PeerProbeSigner::generate();
    let process = ProcessGeneration::new([95; 16])?;
    let boot = ProposalId::new([96; 16])?;
    assert!(last
        .bind_boot(
            instance,
            process,
            boot,
            rejoin.public_key_bytes(),
            Some(identities[3]),
            timeout
        )
        .await
        .is_err());
    assert_eq!(
        catalog.read(timeout).await?.revision(),
        revoked.applied_revision
    );
    let mut replacement = identities[3];
    replacement.certificate = [98; 32];
    let rebound = last
        .bind_boot(
            instance,
            process,
            boot,
            rejoin.public_key_bytes(),
            Some(replacement),
            timeout,
        )
        .await?;
    let updated = owner.trust_reader().refresh(Some(&denied), timeout).await?;
    updated.check_successor(&denied)?;
    assert!(updated.revoked(pin));
    assert_eq!(updated.discovery_members(0)?.count(), 1000);
    assert!(updated.discovery_for(last).is_none());
    assert!(updated.renewed_since(&denied).is_none());
    assert_eq!(
        updated.discovery_changes_since(&denied),
        Some([last.node()].as_slice())
    );
    assert!(updated.discovery_changes_since(&trust).is_none());
    assert_eq!(
        updated.discovery_for(&rebound),
        Some((NonZeroU64::MIN, replacement))
    );
    assert_eq!(
        updated.discovery_for(owner),
        Some((NonZeroU64::new(4).unwrap(), ads[3]))
    );
    domain.shutdown().await;
    Ok(())
}

async fn run_loopback(
    domain: &crate::asyncrt::ExecutionDomain,
    owners: Vec<Service>,
    keys: Vec<crate::peer_probe::PeerProbeSigner>,
    rotate: impl std::future::Future<Output = anyhow::Result<u64>>,
    slow: impl std::future::Future<Output = anyhow::Result<u64>>,
    trust: crate::raft::fleet_catalog::FleetTrustSnapshot,
) -> anyhow::Result<()> {
    with_owners(
        domain,
        &tokio::runtime::Handle::current(),
        owners,
        keys,
        trust,
        |rx, observers| async move {
            let generation = crate::asyncrt::timeout(Duration::from_secs(30), rotate)
                .await
                .map_err(|_| anyhow::anyhow!("live rotation deadline"))??;
            anyhow::ensure!(generation > 1, "missing signed successor");
            converge(&rx, &observers, 1000, 0, &[]).await?;
            // Once the other 999 owners are stable, delay every outbound
            // receipt on the replacement. Each probe refreshes slow backoff.
            let before = observers[0].page(None, 1)?.unwrap();
            let installed = crate::asyncrt::timeout(Duration::from_secs(30), slow)
                .await
                .map_err(|_| anyhow::anyhow!("slow rotation deadline"))??;
            anyhow::ensure!(installed > before.generation);
            converge(&rx, &observers, 1000, before.observed_revision + 1, &[]).await?;
            let after = observers[0].page(None, 1)?.unwrap();
            anyhow::ensure!(after.generation == installed && after.fresh);
            anyhow::ensure!(after.renewal_samples > before.renewal_samples);
            anyhow::ensure!(after.feed_replies > before.feed_replies);
            Ok(())
        },
    )
    .await
}

pub(super) async fn with_owners<F, Fut>(
    domain: &crate::asyncrt::ExecutionDomain,
    executor: &tokio::runtime::Handle,
    owners: Vec<Service>,
    keys: Vec<crate::peer_probe::PeerProbeSigner>,
    boot_roster: crate::raft::fleet_catalog::FleetTrustSnapshot,
    exercise: F,
) -> anyhow::Result<()>
where
    F: FnOnce(tokio::sync::watch::Receiver<Trust>, Vec<Monitor>) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<()>>,
{
    anyhow::ensure!(!owners.is_empty() && owners.len() == keys.len());
    use crate::asyncrt::{mono_ms, sleep};
    use tokio::sync::watch;
    let mut reference: Option<watch::Receiver<Trust>> = None;
    let mut keep_open = Vec::new();
    let (shutdown, stop) = watch::channel(false);
    let mut tasks = Vec::new();
    let mut observers = Vec::new();
    for (owner, signer) in owners.into_iter().zip(keys) {
        observers.push(owner.monitor.clone());
        let done = stop.clone();
        let id = owner.local;
        let host = boot_roster.node(id).unwrap().clone();
        let writer = host.trust_reader();
        let updates = {
            // Bootstrap from the latest verified cut, preserving its age.
            // Every independent reader must then observe the new root and
            // verify the signed rotation with its own catalog read turn.
            let initial = reference.as_ref().map_or_else(
                || (mono_ms(), boot_roster.clone()),
                |rx| rx.borrow().clone(),
            );
            let mut trust = initial.1.clone();
            let (tx, rx) = watch::channel(initial);
            keep_open.push(tx.clone());
            let reader = writer.independent();
            let mut end = stop.clone();
            tasks.push(domain.spawn_on(executor, async move {
                loop {
                    crate::asyncrt::select! {
                        _ = end.changed() => return Ok::<_, anyhow::Error>(()),
                        _ = sleep(Duration::from_millis(250)) => (),
                    }
                    let now = mono_ms();
                    // Match the production safety poll. Failed reads never
                    // refresh the timestamp, including temporary overload.
                    use crate::raft::fleet_catalog::FleetCatalogError;
                    let next = match reader.refresh(Some(&trust), Duration::from_secs(5)).await {
                        Ok(next) => next,
                        Err(
                            FleetCatalogError::Overloaded
                            | FleetCatalogError::Unconfirmed
                            | FleetCatalogError::Storage(_),
                        ) => continue,
                        Err(error) => return Err(error.into()),
                    };
                    next.check_successor(&trust)?;
                    trust = next;
                    tx.send_replace((now, trust.clone()));
                }
            })?);
            rx
        };
        reference.get_or_insert_with(|| updates.clone());
        owner.monitor.attach(
            id,
            domain.services().domain_token().unwrap(),
            updates.clone(),
        );
        tasks.push(domain.spawn_on(executor, async move {
            owner
                .supervise_with(std::sync::Arc::new(signer), writer, updates, done, |cut| {
                    let current = cut.node(id).ok_or_else(|| anyhow::anyhow!("lost boot"))?;
                    anyhow::ensure!(
                        current.permits_transport()
                            && current.boot_binding()? == host.boot_binding()?,
                        "changed discovery boot"
                    );
                    Ok(())
                })
                .await
        })?);
        if observers.len() % 250 == 0 {
            failures(&observers);
        }
        sleep(Duration::from_millis(30)).await;
    }
    assert_eq!(keep_open.len(), observers.len());
    eprintln!("catalog pollers: {}", keep_open.len());
    let outcome = exercise(reference.unwrap(), observers).await;
    shutdown.send_replace(true);
    let results = futures_util::future::join_all(tasks).await;
    drop(keep_open);
    for result in results {
        result??;
    }
    outcome
}

pub(super) fn failures(observers: &[Monitor]) {
    let mut total = RaftDiscoveryConnectionFailures::default();
    for observer in observers {
        let part = observer.failures();
        total.inbound_errors += part.inbound_errors;
        total.inbound_timeouts += part.inbound_timeouts;
        total.outbound_errors += part.outbound_errors;
        total.outbound_timeouts += part.outbound_timeouts;
    }
    eprintln!("transport: {} owners {total:?}", observers.len());
}

pub(super) async fn converge(
    rx: &tokio::sync::watch::Receiver<Trust>,
    observers: &[Monitor],
    expected: usize,
    minimum_revision: u64,
    services: &[Peer],
) -> anyhow::Result<()> {
    use crate::asyncrt::{mono_ms, sleep};
    anyhow::ensure!(observers.len() == expected && expected > 1);
    if rx.borrow().1.discovery_partitions.get() > 1 {
        return super::partition_tests::converge(
            rx,
            observers,
            expected,
            minimum_revision,
            services,
        )
        .await;
    }
    anyhow::ensure!(services.is_empty());
    let start = mono_ms();
    loop {
        let now = mono_ms();
        let (at, cut) = rx.borrow().clone();
        let mut roster = Roster::new();
        for host in cut.nodes().iter().filter(|h| h.permits_transport()) {
            let (generation, ad) = cut.discovery_for(host).unwrap();
            assert!(host.permits_transport() && !cut.revoked(ad.certificate));
            roster.insert(host.node(), Peer::from_host(host, generation)?);
        }
        let samples: Vec<_> = observers
            .iter()
            .map(|m| m.loopback_sample(&roster))
            .collect();
        let minimum = samples.iter().map(|s| s.0).min().unwrap_or_default();
        let edges: usize = samples.iter().map(|s| s.0).sum();
        let recent = samples.iter().filter(|s| s.1).count();
        let current = observers
            .iter()
            .filter(|m| m.loopback_current(cut.revision()))
            .count();
        let failed: u64 = samples.iter().map(|s| s.2).sum();
        let dropped: u64 = samples.iter().map(|s| s.3).sum();
        let rejected: u64 = samples.iter().map(|s| s.4).sum();
        let renewals: u64 = samples.iter().map(|s| s.5).sum();
        eprintln!(
            "loopback: min peers {minimum}, directed observations {edges}, recent inbound {recent}, current trust {current}, failed {failed}, dropped {dropped}, rejected {rejected}, renewals {renewals}"
        );
        if renewals > 0 {
            if let Some(i) = samples.iter().position(|s| s.0 == minimum && s.5 > 0) {
                if let Some(page) = observers[i].page(None, 1)? {
                    eprintln!(
                        "renewed observer: generation {}, trust {} ms, backoff {:?}, feed requests {}, supplemental {}, replies {}, dropped {}",
                        page.generation, page.trust_age_ms, page.backoff_reason, page.feed_requests,
                        page.renewal_samples, page.feed_replies, page.dropped_frames
                    );
                }
            }
            let mut causes = std::collections::BTreeMap::new();
            for monitor in observers {
                let (count, cause) = monitor.loopback_renewals();
                if count > 0 {
                    *causes.entry(cause.unwrap().to_string()).or_insert(0usize) += 1;
                }
            }
            if !causes.is_empty() {
                eprintln!("owners with automatic renewals by last cause: {causes:?}");
            }
        }
        if minimum == expected - 1
            && roster.len() == expected
            && cut.revision() >= minimum_revision
            && edges == expected * (expected - 1)
            && recent == expected
            && current == expected
            && now.saturating_sub(at) < 5000
            && rx.borrow().1.revision() == cut.revision()
        {
            eprintln!(
                "converged: {expected} owners in {} ms",
                now.saturating_sub(start)
            );
            failures(observers);
            return Ok(());
        }
        if now.saturating_sub(start) >= 180_000 {
            return Err(anyhow::anyhow!(
                "loopback deadline with {edges} observations, {recent} recent"
            ));
        }
        sleep(Duration::from_secs(5)).await;
    }
}

#[test]
fn delayed_rumor_cannot_discard_a_current_probe_reply() {
    use bytes::BufMut;
    let mut peers = roster(4);
    let prior = peer(3);
    peers.get_mut(&prior.node).unwrap().generation = NonZeroU64::new(2).unwrap();
    let mut wire = Wire(&peers);
    let header = Header {
        src: peer(1),
        dst: peer(2),
        src_incarnation: 3,
        message: Message::Ack(7),
    };
    let mut packet = Vec::new();
    wire.encode_header(&header, &mut packet).unwrap();
    let offset = packet.len();
    packet.put_u16(2);
    wire.encode_member(&Member::down(prior), &mut packet)
        .unwrap();
    let active = Member::alive(peer(4));
    wire.encode_member(&active, &mut packet).unwrap();
    let mut short = packet.clone();
    short.pop();
    assert!(wire
        .prune_stale_members(&mut short, offset, &header.message, &Roster::new())
        .is_err());
    packet.extend_from_slice(b"opaque-tail");
    wire.prune_stale_members(&mut packet, offset, &header.message, &Roster::new())
        .unwrap();
    let mut data = packet.as_slice();
    assert_eq!(wire.decode_header(&mut data).unwrap(), header);
    assert_eq!(&data[..2], &[0, 1]);
    data = &data[2..];
    assert_eq!(wire.decode_member(&mut data).unwrap(), active);
    assert_eq!(data, b"opaque-tail");

    // A future generation or a conflicting physical boot is still invalid.
    for invalid in [
        Peer {
            generation: NonZeroU64::MAX,
            ..prior
        },
        Peer {
            boot: peer(1).boot,
            ..prior
        },
    ] {
        packet.truncate(offset);
        packet.put_u16(1);
        wire.encode_member(&Member::alive(invalid), &mut packet)
            .unwrap();
        wire.prune_stale_members(&mut packet, offset, &header.message, &Roster::new())
            .unwrap();
        assert!(wire.decode_member(&packet[offset + 2..]).is_err());
    }
}

#[test]
fn retired_member_cannot_poison_live_probes_or_authorize_relays() {
    use bytes::BufMut;
    let peers = roster(2);
    let old = peer(3);
    let retired = Roster::from([(old.node, old)]);
    let mut wire = Wire(&peers);
    let ping = Header {
        src: peer(1),
        dst: peer(2),
        src_incarnation: 1,
        message: Message::Ping(7),
    };
    let pending = Pending::default();
    let mut owner = instance(peer(2), &peers, &pending);
    let mut rt = AccumulatingRuntime::new();
    let mut packet = Vec::new();
    wire.encode_header(&ping, &mut packet).unwrap();
    let offset = packet.len();
    packet.put_u16(1);
    wire.encode_member(&Member::down(old), &mut packet).unwrap();
    assert!(owner.handle_data(&packet, &mut rt).is_err());
    assert_eq!(owner.num_members(), 0);
    wire.prune_stale_members(&mut packet, offset, &ping.message, &retired)
        .unwrap();
    owner.handle_data(&packet, &mut rt).unwrap();
    assert_eq!(owner.num_members(), 1);
    let (to, reply) = rt.to_send().unwrap();
    assert_eq!(to, ping.src);
    assert_eq!(
        wire.decode_header(&reply[..]).unwrap().message,
        Message::Ack(7)
    );

    for unknown in [
        peer(4),
        Peer {
            generation: NonZeroU64::MAX,
            ..old
        },
        Peer {
            process: peer(4).process,
            ..old
        },
        Peer {
            epoch: old.epoch + 1,
            ..old
        },
    ] {
        packet.truncate(offset);
        packet.put_u16(1);
        wire.encode_member(&Member::down(unknown), &mut packet)
            .unwrap();
        wire.prune_stale_members(&mut packet, offset, &ping.message, &retired)
            .unwrap();
        assert!(owner.handle_data(&packet, &mut rt).is_err());
    }
    for header in [
        Header {
            src: old,
            ..ping.clone()
        },
        Header {
            dst: old,
            ..ping.clone()
        },
        Header {
            message: Message::PingReq {
                target: old,
                probe_number: 8,
            },
            ..ping.clone()
        },
    ] {
        packet.clear();
        wire.encode_header(&header, &mut packet).unwrap();
        assert!(wire.decode_header(packet.as_slice()).is_err());
    }
}

#[tokio::test]
async fn suspension_during_renewal_closes_transport_and_preserves_publication() -> anyhow::Result<()>
{
    use tokio::{net::TcpListener, sync::oneshot};

    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            for resuming in [false, true] {
                let monitor = Monitor::default();
                let mut control = monitor.control(false);
                let socket = TcpListener::bind("127.0.0.1:0").await?;
                let address = socket.local_addr()?;
                let (reply, original) = oneshot::channel();
                let (mut listener, mut resume) = if resuming {
                    monitor.policy(RaftDiscoveryMode::TargetedOnly);
                    (
                        None,
                        Some((
                            mode::Request {
                                mode: RaftDiscoveryMode::Active,
                                basis: None,
                                reply,
                            },
                            socket,
                        )),
                    )
                } else {
                    (Some(socket), None)
                };
                monitor.phase("renewing");
                let (commit, confirmation) = oneshot::channel();
                let owner = mode::during_renewal(
                    &monitor,
                    &mut listener,
                    &mut resume,
                    &mut control,
                    confirmation,
                );
                let operator = async {
                    assert!(monitor.set_mode(RaftDiscoveryMode::Active).await.is_err());
                    monitor.set_mode(RaftDiscoveryMode::TargetedOnly).await?;
                    if resuming {
                        assert!(original.await?.is_err());
                    }
                    // The original socket is gone before catalog confirmation.
                    let _replacement = TcpListener::bind(address).await?;
                    monitor.set_mode(RaftDiscoveryMode::TargetedOnly).await?;
                    assert!(monitor
                        .set_mode(RaftDiscoveryMode::ObserveOnly)
                        .await
                        .is_err());
                    commit.send(42).unwrap();
                    Ok::<_, anyhow::Error>(())
                };
                let (confirmed, stopped) = crate::asyncrt::timeout(Duration::from_secs(5), async {
                    futures_util::join!(owner, operator)
                })
                .await
                .map_err(|_| anyhow::anyhow!("suspension blocked by publication"))?;
                stopped?;
                assert_eq!(confirmed?, 42);
                assert!(listener.is_none() && resume.is_none());
                monitor.renewed(if resuming {
                    observation::Renewal::Resume
                } else {
                    observation::Renewal::Defunct
                });
                assert!(!monitor.propose_refresh());
            }
            Ok::<_, anyhow::Error>(())
        })
        .await;
    domain.shutdown().await;
    result?
}

#[test]
fn seed_selection_covers_large_rosters_and_tracks_changed_generations() {
    use std::collections::BTreeSet;
    for count in [1_000, 10_000, 50_000] {
        let mut entries = roster(count);
        let local = peer(count / 2);
        let mut seeds = seeds::Seeds::new(&entries, local, std::iter::empty());
        let mut cursor = usize::MAX;
        let mut visited = BTreeSet::new();
        for _ in 1..count {
            let targets = seeds.targets(&entries, &mut cursor);
            assert_eq!(targets.len(), 3);
            assert!(targets.iter().all(|target| *target != local));
            assert!(visited.insert(targets[0].node));
        }
        assert_eq!(visited.len(), count as usize - 1);
        for &id in &visited {
            seeds.observe(&entries, entries[&id], true);
        }
        assert_eq!(seeds.connected().len(), visited.len());
        // Withdraw and reissue a selection of peers, interleaving delayed
        // notifications for both generations. Only missing successors qualify.
        let mut expected = BTreeSet::new();
        for &id in visited.iter().step_by(53) {
            let old = entries.remove(&id).unwrap();
            seeds.remove(id);
            seeds.observe(&entries, old, true);
            let mut next = old;
            next.generation = NonZeroU64::new(2).unwrap();
            entries.insert(id, next);
            seeds.insert(id);
            seeds.observe(&entries, old, true);
            expected.insert(id);
        }
        while !expected.is_empty() {
            let targets = seeds.targets(&entries, &mut cursor);
            assert_eq!(targets.len(), 1);
            let next = targets[0];
            assert_eq!(next.generation.get(), 2);
            assert!(expected.remove(&next.node));
            seeds.observe(&entries, next, true);
            seeds.observe(
                &entries,
                Peer {
                    generation: NonZeroU64::MIN,
                    ..next
                },
                false,
            );
        }
        assert_eq!(seeds.connected().len(), visited.len());
        for id in visited {
            seeds.remove(id);
            entries.remove(&id);
        }
        assert!(seeds.connected().is_empty());
        assert!(seeds.targets(&entries, &mut cursor).is_empty());
    }
}

#[test]
fn automatic_renewal_spreads_shared_failures_without_delaying_operator_actions() {
    use observation::Renewal::*;
    use supervisor::renewal_spread_ms as spread;
    assert_eq!(spread(TrustExpired, 2), 5000);
    assert_eq!(spread(Defunct, 64), 5000);
    assert!(spread(Defunct, 1000) > spread(Defunct, 64));
    assert!(spread(TrustExpired, 1000) > spread(Defunct, 1000));
    for count in [1000, 10_000, 50_000, usize::MAX] {
        assert_eq!(spread(TrustExpired, count), 60_000);
        for cause in [Resume, Rotation, Rollout] {
            assert_eq!(spread(cause, count), 0);
        }
    }
}

#[test]
fn connected_seed_fanout_leaves_capacity_for_a_probe() {
    use service::dial_budget;
    assert_eq!(dial_budget(false, false, true), (4, 0));
    assert_eq!(dial_budget(false, true, false), (4, 0));
    assert_eq!(dial_budget(false, true, true), (3, 8192));
    assert_eq!(dial_budget(true, true, true), (2, 16384));
    assert_eq!(dial_budget(true, false, true), (2, 16384));
}

#[test]
fn local_pressure_slows_gossip_without_extending_probe_deadlines() {
    let mut pressure = service::Pressure::default();
    pressure.slow_transfer(0, 249);
    assert!(!pressure.shedding(999, 0, Some(875)));
    assert!(pressure.shedding(1000, 0, None));
    assert_eq!(pressure.reason(), Some("trust_age"));
    assert!(pressure.shedding(5999, 5999, None));
    assert!(!pressure.shedding(6000, 6000, None));
    assert_eq!(pressure.reason(), None);
    pressure.slow_transfer(6000, 6250);
    assert!(pressure.shedding(6250, 6250, None));
    assert_eq!(pressure.reason(), Some("slow_transfer"));
    assert!(pressure.shedding(11000, 11000, Some(10875)));
    assert_eq!(pressure.reason(), Some("timer_lag"));
    assert!(pressure.shedding(11250, 11250, None));
    assert!(!pressure.shedding(16000, 16000, None));

    let roster = roster(65);
    let pending = Pending::default();
    for (large, started_large) in [(true, true), (true, false), (false, true), (false, false)] {
        let normal = service::discovery_config(large, started_large, false).unwrap();
        let limited = service::discovery_config(large, started_large, true).unwrap();
        assert_eq!(normal.probe_period, limited.probe_period);
        assert_eq!(normal.probe_rtt, limited.probe_rtt);
        assert_eq!(normal.suspect_to_down_after, limited.suspect_to_down_after);
        assert_eq!(normal.remove_down_after, limited.remove_down_after);
        let slow = limited.periodic_gossip.as_ref().unwrap();
        let steady = normal.periodic_gossip.as_ref().unwrap();
        assert_eq!(slow.frequency, Duration::from_secs(4));
        assert_eq!(slow.num_members.get(), 1);
        assert_eq!(steady.num_members.get(), if large { 1 } else { 2 });
        assert_eq!(
            steady.frequency,
            Duration::from_millis(if large { 1000 } else { 500 })
        );
        let mut owner = Foca::with_custom_broadcast(
            peer(1),
            normal.clone(),
            DiscoveryRng(StdRng::seed_from_u64(1)),
            Wire(&roster),
            Hints {
                roster: &roster,
                pending: &pending,
                seen: BTreeMap::new(),
            },
        );
        owner.set_config(limited).unwrap();
        owner.set_config(normal).unwrap();
    }
}

#[test]
fn automatic_writers_keep_distinct_slots_across_a_shared_outage() {
    use observation::Renewal::*;
    use supervisor::{ranked_delay_ms as delay, renewal_spread_ms as spread};
    assert_eq!(delay(0, 5000, 0, 64), None);
    assert_eq!(delay(0, 60_000, 1000, 1000), None);
    assert_eq!(delay(0, spread(Resume, 1000), 0, 1000), None);
    for cause in [Defunct, TrustExpired] {
        for count in [65, 1000, 10_000, 50_000] {
            let window = spread(cause, count);
            let mut slots = std::collections::BTreeSet::new();
            for rank in 0..count {
                let now = 55000 + (rank % 100) as u64;
                let first = delay(now, window, rank, count).unwrap();
                assert!((1000..window).contains(&first));
                let phase = (now + first) % (window - 1000);
                assert!(slots.insert(phase));
                let later = delay(u64::MAX, window, rank, count).unwrap();
                assert_eq!(
                    (u64::MAX % (window - 1000) + later) % (window - 1000),
                    phase
                );
            }
        }
    }
}

#[test]
fn failed_probe_notifies_only_the_exact_suspect_and_preserves_the_down_timer() {
    use foca::Timer;

    let peers = roster(5);
    let pending = Pending::default();
    let mut observer = instance(peer(1), &peers, &pending);
    let mut rt = AccumulatingRuntime::new();
    observer
        .apply_many((2..=5).map(|n| Member::alive(peer(n))), false, &mut rt)
        .unwrap();
    // Drop the direct ping and all three indirect attempts.
    let (_, start) = rt.to_schedule().unwrap();
    assert!(matches!(start, Timer::ProbeRandomMember(_)));
    observer.handle_timer(start, &mut rt).unwrap();
    let (suspect, ping) = rt.to_send().unwrap();
    let (_, indirect) = rt.to_schedule().unwrap();
    assert!(matches!(indirect, Timer::SendIndirectProbe { .. }));
    assert!(exchange::suspicion_notice(&mut observer, &peers, &indirect)
        .unwrap()
        .is_none());
    observer.handle_timer(indirect, &mut rt).unwrap();
    assert_eq!(std::iter::from_fn(|| rt.to_send()).count(), 3);
    let (_, next) = rt.to_schedule().unwrap();
    observer.handle_timer(next, &mut rt).unwrap();
    let (delay, down) = rt.to_schedule().unwrap();
    assert_eq!(delay, Duration::from_secs(5));
    assert!(matches!(&down, Timer::ChangeSuspectToDown { member_id, .. } if *member_id == suspect));
    let mut changed = peers.clone();
    changed.get_mut(&suspect.node).unwrap().generation = NonZeroU64::new(2).unwrap();
    assert!(exchange::suspicion_notice(&mut observer, &changed, &down)
        .unwrap()
        .is_none());
    let (dst, packet) = exchange::suspicion_notice(&mut observer, &peers, &down)
        .unwrap()
        .unwrap();
    assert_eq!(dst, suspect);
    assert!(codec::is_dissemination(&packet));
    let mut body = packet.as_ref();
    let header = Wire(&peers).decode_header(&mut body).unwrap();
    assert_eq!(header.message, Message::Gossip);
    assert_eq!(header.dst, suspect);
    let expected = exchange::Expected::for_request(&peers, &header, body).unwrap();
    for (id, state) in [
        (peer(1), State::Suspect),
        (suspect, State::Alive),
        (suspect, State::Down),
    ] {
        let mut other = vec![0, 1];
        Wire(&peers)
            .encode_member(&Member::new(id, 0, state), &mut other)
            .unwrap();
        assert!(exchange::Expected::for_request(&peers, &header, &other).is_none());
    }
    let mut trailing = body.to_vec();
    trailing.push(1);
    for other in [&[0, 0][..], &body[..body.len() - 1], &trailing] {
        assert!(exchange::Expected::for_request(&peers, &header, other).is_none());
    }
    let mut subject = instance(suspect, &peers, &pending);
    let mut responses = AccumulatingRuntime::new();
    let mut capture = exchange::Capture::new(&mut responses, &peers, &header, body);
    subject.handle_data(&packet, &mut capture).unwrap();
    let answer = capture.finish().unwrap().unwrap();
    // A coincident periodic tick cannot consume the last optional slot
    // ahead of the notice. Keep the direct ping and both gossip packets.
    let mut tick = AccumulatingRuntime::new();
    foca::Runtime::send_to(&mut tick, suspect, &ping);
    foca::Runtime::send_to(&mut tick, peer(2), &answer);
    foca::Runtime::send_to(&mut tick, peer(3), &answer);
    let sent: Vec<_> =
        exchange::protocol_packets(&observer, &mut tick, Some((dst, packet.clone()))).collect();
    assert_eq!(
        sent,
        [
            (suspect, ping),
            (dst, packet.clone()),
            (peer(2), answer.clone()),
            (peer(3), answer.clone()),
        ]
    );
    let mut payload = answer.as_ref();
    let reply = Wire(&peers).decode_header(&mut payload).unwrap();
    assert_eq!(payload, &[0, 0]);
    assert!(expected.matches(peer(1), &reply, payload));
    assert!(
        responses.to_send().is_some(),
        "normal refutation gossip must still run"
    );
    assert!(!expected.matches(
        peer(1),
        &Header {
            src_incarnation: 0,
            ..reply.clone()
        },
        payload
    ));
    assert!(!expected.matches(
        peer(1),
        &Header {
            src: changed[&suspect.node],
            ..reply.clone()
        },
        payload
    ));
    assert!(!expected.matches(peer(1), &reply, &[0, 0, 1]));
    assert!(!expected.matches(peer(1), &reply, body));
    assert!(Wire(&changed).decode_header(&mut answer.as_ref()).is_err());
    observer.handle_data(&answer, &mut rt).unwrap();
    assert!(exchange::suspicion_notice(&mut observer, &peers, &down)
        .unwrap()
        .is_none());
    // Drain the next ordinary probe before testing the timer's effects.
    assert!(rt.to_send().is_some());
    assert!(rt.to_send().is_none());
    observer.handle_timer(down, &mut rt).unwrap();
    let known = observer
        .iter_members()
        .find(|member| *member.id() == suspect)
        .unwrap();
    assert_eq!(known.state(), State::Alive);
    assert_eq!(known.incarnation(), reply.src_incarnation);
    assert!(
        exchange::protocol_packets(&observer, &mut rt, None)
            .next()
            .is_none(),
        "a refuted timer must not make a live peer retire its generation"
    );
}

#[test]
fn a_missed_suspicion_notice_cannot_delay_or_reverse_down() {
    let peers = roster(2);
    let pending = Pending::default();
    let mut observer = instance(peer(1), &peers, &pending);
    let mut rt = AccumulatingRuntime::new();
    observer
        .apply_many([Member::alive(peer(2))].into_iter(), false, &mut rt)
        .unwrap();
    for _ in 0..3 {
        let (_, timer) = rt.to_schedule().unwrap();
        observer.handle_timer(timer, &mut rt).unwrap();
    }
    let (delay, down) = rt.to_schedule().unwrap();
    assert_eq!(delay, Duration::from_secs(5));
    let (_, packet) = exchange::suspicion_notice(&mut observer, &peers, &down)
        .unwrap()
        .unwrap();
    let mut body = packet.as_ref();
    let header = Wire(&peers).decode_header(&mut body).unwrap();
    let mut subject = instance(peer(2), &peers, &pending);
    let mut outbound = AccumulatingRuntime::new();
    let mut capture = exchange::Capture::new(&mut outbound, &peers, &header, body);
    subject.handle_data(&packet, &mut capture).unwrap();
    let late = capture.finish().unwrap().unwrap();
    while rt.to_send().is_some() {}
    observer.handle_timer(down, &mut rt).unwrap();
    assert_eq!(observer.num_members(), 0);
    let (target, terminal) = exchange::protocol_packets(&observer, &mut rt, None)
        .next()
        .expect("a confirmed Down must still reach the subject");
    assert_eq!(target, peer(2));
    assert_eq!(
        Wire(&peers)
            .decode_header(&mut terminal.as_ref())
            .unwrap()
            .message,
        Message::TurnUndead
    );
    subject.handle_data(&terminal, &mut outbound).unwrap();
    assert!(std::iter::from_fn(|| outbound.to_notify())
        .any(|event| matches!(event, OwnedNotification::Defunct)));
    observer.handle_data(&late, &mut rt).unwrap();
    assert_eq!(observer.num_members(), 0);
    assert_eq!(
        observer.iter_membership_state().next().unwrap().state(),
        State::Down
    );
}

#[test]
fn same_connection_replies_preserve_foca_routing_and_timers() {
    let peers = roster(3);
    let pending = Pending::default();
    for (request, reply) in [
        (Message::Announce, Message::Feed),
        (Message::Ping(23), Message::Ack(23)),
        (
            Message::IndirectPing {
                origin: peer(3),
                probe_number: 17,
            },
            Message::IndirectAck {
                target: peer(3),
                probe_number: 17,
            },
        ),
    ] {
        let mut owner = instance(peer(2), &peers, &pending);
        let mut rt = AccumulatingRuntime::new();
        let header = Header {
            src: peer(1),
            dst: peer(2),
            src_incarnation: 0,
            message: request,
        };
        let mut packet = Vec::new();
        Wire(&peers).encode_header(&header, &mut packet).unwrap();
        let mut capture = exchange::Capture::new(&mut rt, &peers, &header, &[]);
        owner.handle_data(&packet, &mut capture).unwrap();
        let bytes = capture.finish().unwrap().unwrap();
        let received = Wire(&peers).decode_header(&mut bytes.as_ref()).unwrap();
        assert_eq!(received.message, reply);
        let expected = exchange::Expected::for_request(&peers, &header, &[]).unwrap();
        let matches = |reply: &Header<Peer>| expected.matches(header.src, reply, &[]);
        assert!(matches(&received));
        assert!(!matches(&Header {
            src: peer(3),
            ..received.clone()
        }));
        assert!(!matches(&Header {
            dst: peer(3),
            ..received.clone()
        }));
        assert!(!matches(&Header {
            message: Message::Ack(24),
            ..received.clone()
        }));
        let mut stale = received.clone();
        stale.src.generation = NonZeroU64::new(2).unwrap();
        assert!(!matches(&stale));
        assert!(rt.to_send().is_none());
        assert!(rt.to_schedule().is_some());
        assert!(rt.to_notify().is_some());
    }

    let mut owner = instance(peer(2), &peers, &pending);
    let mut rt = AccumulatingRuntime::new();
    let request = Header {
        src: peer(1),
        dst: peer(2),
        src_incarnation: 0,
        message: Message::PingReq {
            target: peer(3),
            probe_number: 11,
        },
    };
    let mut packet = Vec::new();
    Wire(&peers).encode_header(&request, &mut packet).unwrap();
    let mut capture = exchange::Capture::new(&mut rt, &peers, &request, &[]);
    owner.handle_data(&packet, &mut capture).unwrap();
    assert!(capture.finish().unwrap().is_none());
    let (target, data) = rt.to_send().unwrap();
    assert_eq!(target, peer(3));
    assert_eq!(
        Wire(&peers)
            .decode_header(&mut data.as_ref())
            .unwrap()
            .message,
        Message::IndirectPing {
            origin: peer(1),
            probe_number: 11
        }
    );
}

#[test]
fn receipt_rejects_truncated_oversized_and_multiple_replies() {
    use futures_util::FutureExt;
    let read = |bytes: &[u8]| tls::read_receipt(bytes).now_or_never().unwrap();
    assert_eq!(read(&[1]).unwrap(), None);
    assert_eq!(read(&[2, 0, 1, 17]).unwrap(), Some(vec![17]));
    for invalid in [
        &[][..],
        &[0],
        &[3],
        &[1, 1],
        &[2, 0],
        &[2, 0, 0],
        &[2, 0, 2, 7],
        &[2, 0, 1, 7, 9],
    ] {
        assert!(read(invalid).is_err(), "{invalid:?}");
    }
    let mut oversized = vec![2];
    oversized.extend(((tls::MAX_PACKET + 1) as u16).to_be_bytes());
    oversized.resize(3 + tls::MAX_PACKET + 1, 19);
    assert!(read(&oversized).is_err());
}
