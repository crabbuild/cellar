// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One event owner per managed host. Futures own their sockets directly, so
//! retiring this service drops every pending handshake and all its timers.
use super::observation::{Feed, Renewal};
use super::{
    codec::Wire,
    exchange::{protocol_packets, suspicion_notice, Capture, Expected},
    hints::{Hint, Hints},
    seeds::{FinalSamples, MissingRetry, ResumeSeeds, Round},
    *,
};
use crate::{asyncrt, raft::fleet_catalog::FleetTrustSnapshot};
use foca::{AccumulatingRuntime, Codec, Config, Foca, OwnedNotification, PeriodicParams, Timer};
use futures_util::{
    future::{abortable, AbortHandle},
    stream::FuturesUnordered,
    StreamExt,
};
use parking_lot::{Mutex, RwLock};
use rand::Rng;
use std::{
    cmp::Reverse,
    collections::{BTreeSet, BinaryHeap},
    sync::Arc,
    time::Duration,
};
use tokio::{net::TcpListener, sync::watch};

pub(crate) type Queue = Arc<Mutex<BTreeSet<NodeId>>>;
pub(crate) type Trust = (u64, FleetTrustSnapshot);

// Check both directions before crediting an exchange, including a receipt
// with no reply body. A pending roster change must be installed first.
pub(super) fn current_exchange<T: Publication>(
    trust: &watch::Receiver<(u64, T)>,
    roster: &T,
    checked: u64,
    now: u64,
) -> anyhow::Result<bool> {
    Ok(roster.live(now)
        && now.checked_sub(checked).is_some_and(|age| age < 5000)
        && (!trust.has_changed()? || roster.same_discovery(&trust.borrow().1)))
}

const TIMEOUT: Duration = Duration::from_secs(2);
const MAX_TIMERS: usize = 8192;
const MAX_HINTS: usize = 256;
const MAX_SENDS: usize = 4;

// Leave half the dial slots for probes, replies and direct announcements.
// A single gossip tick must fit even when the event loop drains it at once.
const OPTIONAL_DIALS: usize = MAX_SENDS / 2;

// A catch-up round can coincide with a probe timer. Once connected,
// reserve one outgoing slot and one packet for the next probe or reply.
pub(super) fn dial_budget(optional: bool, announce: bool, connected: bool) -> (usize, u64) {
    if optional {
        (OPTIONAL_DIALS, 2 * 8192)
    } else if announce && connected {
        (MAX_SENDS - 1, 8192)
    } else {
        (MAX_SENDS, 0)
    }
}

// A roster change can invalidate a TLS handshake. Cancel just those sends,
// preserving unrelated in-flight probes and replies. Slot identity matters
// when several simultaneous frames are going to the same destination.
#[derive(Default)]
pub(super) struct Dials([Option<(NodeId, AbortHandle)>; MAX_SENDS]);

impl Dials {
    pub(super) fn register(&mut self, id: NodeId, handle: AbortHandle) -> anyhow::Result<usize> {
        let slot = self
            .0
            .iter()
            .position(Option::is_none)
            .ok_or_else(|| anyhow::anyhow!("discovery send slots exhausted"))?;
        self.0[slot] = Some((id, handle));
        Ok(slot)
    }

    pub(super) fn cancel_changed(&self, changed: impl Fn(&NodeId) -> bool) {
        for (id, dial) in self.0.iter().flatten() {
            if changed(id) {
                dial.abort();
            }
        }
    }

    pub(super) fn finish(&mut self, slot: usize) {
        self.0[slot] = None;
    }
}

enum Source {
    Request(Box<tls::Receipt>, u64),
    Reply(Expected),
}

#[derive(Clone, Default, PartialEq, Eq)]
pub(super) struct Routes {
    pub(super) peers: Roster,
    pub(super) destinations: BTreeMap<NodeId, (Advertisement, String)>,
}

// Both authorities supply already verified identities. Only a managed
// catalog can carry a rooted delta or authorize a managed probe.
pub(super) trait Publication: Clone {
    fn catalog_cut(&self) -> Option<&FleetTrustSnapshot>;

    fn scope(&self, local: NodeId) -> ([u8; 64], u16);

    fn routes(&self, partition: u16) -> anyhow::Result<Routes>;

    fn same_discovery(&self, other: &Self) -> bool;

    fn live(&self, _now: u64) -> bool {
        true
    }
}

impl Publication for FleetTrustSnapshot {
    fn catalog_cut(&self) -> Option<&FleetTrustSnapshot> {
        Some(self)
    }

    fn scope(&self, local: NodeId) -> ([u8; 64], u16) {
        let mut scope = [0; 64];
        scope[..16].copy_from_slice(&self.cluster().bytes());
        scope[16..32].copy_from_slice(&self.fleet());
        scope[32..].copy_from_slice(&self.catalog());
        (scope, self.partition_of(local))
    }

    fn same_discovery(&self, other: &Self) -> bool {
        FleetTrustSnapshot::same_discovery(self, other)
    }

    fn routes(&self, partition: u16) -> anyhow::Result<Routes> {
        let trust = self;
        let mut peers = Roster::new();
        let mut destinations = BTreeMap::new();
        for host in trust.discovery_members(partition)? {
            let (generation, ad) = trust
                .discovery_for(host)
                .ok_or_else(|| anyhow::anyhow!("missing discovery binding"))?;
            let peer = Peer::from_host(host, generation)?;
            peers.insert(peer.node, peer);
            destinations.insert(peer.node, (ad, host.server_name().to_owned()));
        }
        for (&id, row) in &trust.services.entries {
            if trust.revoked(row.ad.certificate) {
                continue;
            }
            anyhow::ensure!(
                trust.partition_of(id) == partition && trust.node(id).is_none(),
                "invalid service partition"
            );
            let peer = Peer::from_service(id, row)?;
            peers.insert(id, peer);
            destinations.insert(id, (row.ad, row.server_name.clone()));
        }
        check_membership_budget(peers.len(), 0)?;
        Ok(Routes {
            peers,
            destinations,
        })
    }
}

pub(crate) struct Service {
    pub(crate) monitor: Monitor,
    pub(crate) options: RaftFocaOptions,
    pub(crate) listener: Option<TcpListener>,
    pub(crate) local: NodeId,
    pub(crate) revision: u64,
    pub(crate) hints: Queue,
}

impl Service {
    fn enqueue(&self, node: NodeId) {
        if !self.monitor.propose_refresh() {
            return;
        }
        let mut queue = self.hints.lock();
        if queue.len() < MAX_HINTS {
            queue.insert(node);
        }
    }
}

#[cfg(test)]
pub(super) fn seed_targets(
    roster: &Roster,
    own: Peer,
    active: impl Iterator<Item = Peer>,
    cursor: &mut usize,
) -> Vec<Peer> {
    super::seeds::Seeds::new(roster, own, active).targets(roster, cursor)
}

pub(super) fn sample_connected(total: usize, active: usize, turn: &mut u8) -> bool {
    // A fixed 64-peer deficit makes a partition of 128 aim all ordinary
    // announcements at silent listeners for the second half of a restart.
    // Scale the threshold locally but preserve a direct attempt every fourth
    // turn, plus the original cold fanout when no one is connected.
    let threshold = total.div_ceil(10).min(64);
    if total <= 64 || active == 0 || total.saturating_sub(active.saturating_add(1)) < threshold {
        *turn = 0;
        return false;
    }
    *turn = turn.wrapping_add(1) % 4;
    *turn != 0
}

pub(super) fn changed_deadline(
    now: u64,
    due: u64,
    total: usize,
    shedding: bool,
    rng: &mut impl Rng,
) -> u64 {
    // A stream of signed successors must not compress the cold retry
    // interval. An already-due ordinary attempt must never be postponed.
    let spread = (total as u64).saturating_mul(30).clamp(1000, 30_000);
    let wait = if shedding {
        rng.gen_range(5000..=spread.max(8000))
    } else if total > 64 {
        rng.gen_range(2100..=spread.max(3100))
    } else {
        rng.gen_range(0..=spread)
    };
    due.min(now.saturating_add(wait))
}

pub(super) fn check_membership_budget(current: usize, retired: usize) -> anyhow::Result<()> {
    // Foca has at most one entry per node address. Every address it has
    // learned is in the current roster or the retained discard filter.
    // Charge both generations when a node appears in both maps.
    anyhow::ensure!(
        current.saturating_add(retired) <= 2048,
        Renewal::MembershipCapacity
    );
    Ok(())
}

/// A replacement starts with an empty SWIM view even if everyone else has
/// converged. A Feed samples active members from the responder. Walk the whole
/// verified roster from a random offset. Skip missing peers instead of
/// redistributing their slots to a few live listeners during a staged restart.
/// Ordinary announcements still reach across partitions.
pub(super) struct Rejoin {
    local: NodeId,
    until: u64,
    next: u64,
    cursor: usize,
    last: Option<NodeId>,
}

impl Rejoin {
    pub(super) fn new(own: Peer, now: u64, cursor: usize) -> Self {
        Self {
            local: own.node,
            until: if own.generation > NonZeroU64::MIN {
                now.saturating_add(60_000)
            } else {
                now
            },
            next: now,
            cursor,
            last: None,
        }
    }

    pub(super) fn poll(
        &mut self,
        now: u64,
        pressure: &Pressure,
        roster: &Roster,
        active: usize,
        rng: &mut impl Rng,
        connected: impl FnOnce(&Peer) -> bool,
    ) -> Option<Peer> {
        if now >= self.until || roster.len() <= 64 || active + 1 >= roster.len() {
            // Retire permanently, including if a different host later leaves.
            self.next = u64::MAX;
            return None;
        }
        // A missed sample is never owed. Wait out the entire local pause,
        // even if a slow but successful exchange completes in the meantime.
        self.next = self.next.max(pressure.paused_until);
        if now < self.next {
            return None;
        }
        let delay = if now < pressure.slow_until {
            rng.gen_range(750..=1000)
        } else {
            rng.gen_range(400..=650)
        };
        self.next = now.saturating_add(delay);
        if active == 0 {
            return None;
        }
        // Only the first sample needs an ordinal walk. A key cursor
        // continues across removals, and wraps to the first remote ID.
        let target = if let Some(last) = self.last {
            use std::ops::Bound::{Excluded, Unbounded};
            roster
                .range((Excluded(last), Unbounded))
                .map(|(_, peer)| peer)
                .chain(roster.values())
                .find(|peer| peer.node != self.local)
        } else {
            roster
                .values()
                .filter(|peer| peer.node != self.local)
                .nth(self.cursor % (roster.len() - 1))
        }?;
        self.last = Some(target.node);
        Some(*target).filter(connected)
    }
}

/// Local congestion only changes optional fanout. A delayed event never
/// extends a lease, advances trust or changes Foca's failure detector.
#[derive(Default)]
pub(super) struct Pressure {
    paused_until: u64,
    slow_until: u64,
    reason: Option<&'static str>,
}

impl Pressure {
    fn congested(&mut self, now: u64, reason: &'static str) {
        self.paused_until = self.paused_until.max(now.saturating_add(5000));
        self.reason = Some(reason);
    }

    pub(super) fn slow_transfer(&mut self, started: u64, finished: u64) {
        if finished.saturating_sub(started) >= 250 {
            // Successful dials can consistently exceed 250 ms. Pacing those
            // exchanges must not starve a replacement's entire rejoin window.
            self.slow_until = finished.saturating_add(5000);
        }
    }

    pub(super) fn catch_up_interval(&self, now: u64, missing: usize) -> u64 {
        let floor = if now < self.paused_until {
            10_000
        } else if now < self.slow_until {
            5000
        } else {
            2500
        };
        // Preserve the aggregate cap on direct attempts at the last few peers.
        (30_000 / missing.max(1) as u64).max(floor)
    }

    pub(super) fn shedding(&mut self, now: u64, checked: u64, due: Option<u64>) -> bool {
        if now.saturating_sub(checked) >= 1000 {
            self.congested(now, "trust_age");
        } else if due.is_some_and(|at| now.saturating_sub(at) >= 125) {
            self.congested(now, "timer_lag");
        } else if now >= self.paused_until {
            self.reason = (now < self.slow_until).then_some("slow_transfer");
        }
        self.reason.is_some()
    }

    pub(super) fn reason(&self) -> Option<&'static str> {
        self.reason
    }
}

// Foca fixes its probe period at construction. During a paced launch
// the first observers see very few published peers. Use the verified
// reservation count for sizing only, never as part of the roster.
pub(super) fn large_at_start(large: bool, trust: &FleetTrustSnapshot) -> bool {
    large || trust.reservation_count > 64 * u64::from(trust.discovery_partitions.get())
}

// The four handshake slots are shared by probes and optional gossip.
// With large rosters a three-way gossip tick can crowd out replies, then
// trigger indirect probe traffic at every observer. Spread that work over
// time. Foca fixes the two probe durations for the lifetime of an owner.
pub(super) fn discovery_config(
    large: bool,
    started_large: bool,
    shedding: bool,
) -> anyhow::Result<Config> {
    Ok(Config {
        probe_period: Duration::from_secs(if started_large { 3 } else { 1 }),
        probe_rtt: Duration::from_millis(if started_large { 750 } else { 200 }),
        suspect_to_down_after: Duration::from_secs(if large || started_large { 30 } else { 5 }),
        remove_down_after: Some(Duration::from_secs(3600)),
        notify_down_members: true,
        max_packet_size: tls::MAX_PACKET.try_into()?,
        periodic_gossip: Some(PeriodicParams {
            frequency: Duration::from_millis(match (large, shedding) {
                (_, true) => 4000,
                (true, false) => 1000,
                (false, false) => 500,
            }),
            num_members: (if large || shedding { 1 } else { OPTIONAL_DIALS }).try_into()?,
        }),
        ..Config::simple()
    })
}

impl Service {
    /// Preserve the same bounded identity sample across failed or
    /// superseded resumes. Only a listening owner can spend it.
    pub(super) fn resume_seeds(
        &self,
        suspended: &mut Option<ResumeSeeds>,
        cut: &FleetTrustSnapshot,
    ) -> Option<ResumeSeeds> {
        if self.listener.is_some() {
            return suspended.take();
        }
        suspended.get_or_insert_with(|| {
            ResumeSeeds::capture(cut, self.local, &mut asyncrt::rng("raft-discovery-resume"))
                .unwrap_or_else(|error| {
                    tracing::warn!(%error, "no discovery sample for resume");
                    ResumeSeeds::default()
                })
        });
        None
    }

    pub(super) async fn run<T: Publication>(
        &self,
        mut trust: watch::Receiver<(u64, T)>,
        mut stop: watch::Receiver<bool>,
        announce_after: u64,
        mut resume_seeds: Option<ResumeSeeds>,
    ) -> anyhow::Result<()> {
        let Some(listener) = &self.listener else {
            if !*stop.borrow() {
                let _ = stop.changed().await;
            }
            return Ok(());
        };
        // Group attachment can outlast the initial cut. Await the independent
        // safety poll before opening any connections in that case.
        while asyncrt::mono_ms().saturating_sub(trust.borrow_and_update().0) >= 5000 {
            if *stop.borrow() {
                return Ok(());
            }
            asyncrt::select! {
                _ = stop.changed() => return Ok(()),
                changed = trust.changed() => changed?,
            }
        }
        let (mut checked, initial) = trust.borrow_and_update().clone();
        if initial
            .catalog_cut()
            .is_some_and(|cut| cut.revoked(self.options.advertise.certificate))
        {
            // The rotation receiver remains live in the supervisor. Do not
            // open a connection or spend renewal slots on a denied leaf.
            self.monitor.phase("revoked");
            if !*stop.borrow() {
                let _ = stop.changed().await;
            }
            return Ok(());
        }
        let (scope, partition) = initial.scope(self.local);
        let Routes {
            peers,
            mut destinations,
        } = initial.routes(partition)?;
        let mut roster_cut = initial;
        let own = *peers
            .get(&self.local)
            .ok_or_else(|| anyhow::anyhow!("no local discovery boot"))?;
        anyhow::ensure!(
            destinations
                .get(&self.local)
                .is_some_and(|(ad, _)| *ad == self.options.advertise),
            "local discovery pin mismatch"
        );
        // Keep at most one previously verified identity per catalog node.
        // Foca may still have queued rumors after a peer becomes ineligible.
        // This map is only a discard filter, never a source of routes.
        let mut retired = Roster::new();
        let mut seeds = super::seeds::Seeds::new(&peers, own, std::iter::empty());
        let roster = RwLock::new(peers);
        let pending = Mutex::new(BTreeMap::new());
        let mut large = destinations.len() > 64;
        let started_large = roster_cut
            .catalog_cut()
            .is_none_or(|cut| large_at_start(large, cut));
        let mut pressure = Pressure::default();
        let mut shedding = false;
        let mut reported = None;
        let config = discovery_config(large, started_large, shedding)?;
        let mut owner = Foca::with_custom_broadcast(
            own,
            config,
            DiscoveryRng(asyncrt::rng("raft-discovery")),
            Wire(&roster),
            Hints {
                roster: &roster,
                pending: &pending,
                seen: BTreeMap::new(),
            },
        );
        let mut rt = AccumulatingRuntime::new();
        let mut timers: BinaryHeap<Reverse<(u64, Timer<Peer>)>> = BinaryHeap::new();
        let mut incoming = FuturesUnordered::new();
        let mut outgoing = FuturesUnordered::new();
        let mut dialing = Dials::default();
        // A receipt keeps its inbound slot until TLS shutdown, even if
        // the peer stopped reading. Cancel it on a binding change too.
        let mut writing = FuturesUnordered::new();
        let mut receipts = Dials::default();
        let mut catch_up = 0u8;
        let resuming = large && resume_seeds.is_some();
        let mut retry = MissingRetry::new(resuming);
        let mut final_samples = FinalSamples::new(resuming);
        let mut tokens = 128 * 1024u64;
        let mut last = asyncrt::mono_ms();
        let started = last;
        let mut schedule = asyncrt::rng("raft-discovery-seeds");
        // Accept traffic immediately. Give remote safety polls a chance
        // to install our new signed generation before requesting Feeds.
        let announce_after = if resuming {
            announce_after.max(last.saturating_add(schedule.gen_range(500..=750)))
        } else {
            announce_after
        };
        let mut announce = announce_after;
        #[cfg(test)]
        let mut first_round = true;
        let mut seed = schedule.gen_range(0..usize::MAX);
        let mut rejoin = Rejoin::new(own, last, schedule.gen_range(0..usize::MAX));
        rejoin.next = rejoin.next.max(announce_after);
        let mut rollout_samples = rollout::ManagedSamples::default();
        let mut announcements = AccumulatingRuntime::new();
        let mut samples = AccumulatingRuntime::new();
        loop {
            if *stop.borrow() {
                return Ok(());
            }
            let now = asyncrt::mono_ms();
            if trust.has_changed()? {
                let (at, cut) = trust.borrow_and_update().clone();
                checked = at;
                if !roster_cut.same_discovery(&cut) {
                    let delta = cut.catalog_cut().zip(roster_cut.catalog_cut()).and_then(
                        |(next, previous)| {
                            next.discovery_changes_since(previous)
                                .map(|ids| (next, ids))
                        },
                    );
                    if let Some((catalog, changed)) = delta {
                        // Check the fleet-wide leaf constraint even for a
                        // remote-only update. Do not perturb local probes.
                        let _ = catalog.discovery_members(partition)?;
                        let local_change = |id: &NodeId| {
                            destinations.contains_key(id)
                                || catalog
                                    .node(*id)
                                    .is_some_and(|host| host.discovery_partition() == partition)
                        };
                        if !changed.iter().any(local_change) {
                            // No local route changed.
                            // Preserve the base for the next watch update.
                            roster_cut = cut;
                            anyhow::ensure!(
                                now.saturating_sub(checked) < 5000,
                                Renewal::TrustExpired
                            );
                            continue;
                        }
                        // An unrelated generation change must not cancel a
                        // healthy probe. Incoming completions verify the peer
                        // and leaf again against the installed cut below.
                        dialing.cancel_changed(|id| changed.contains(id));
                        receipts.cancel_changed(|id| changed.contains(id));
                        let mut peers = roster.write();
                        for id in changed {
                            if let Some(peer) = peers.remove(id) {
                                retired.insert(*id, peer);
                            }
                            seeds.remove(*id);
                            destinations.remove(id);
                        }
                        for &id in changed {
                            anyhow::ensure!(id != self.local, "local discovery boot changed");
                            // The verified roster delta includes terminal
                            // removals. Their prior routes were evicted above.
                            let Some(host) = catalog.node(id) else {
                                continue;
                            };
                            if host.discovery_partition() != partition || !host.permits_transport()
                            {
                                continue;
                            }
                            let Some((generation, ad)) = catalog.discovery_for(host) else {
                                continue;
                            };
                            if !catalog.revoked(ad.certificate) {
                                destinations.insert(id, (ad, host.server_name().to_owned()));
                                peers.insert(id, Peer::from_host(host, generation)?);
                                seeds.insert(id);
                            }
                        }
                    } else {
                        let routes = cut.routes(partition)?;
                        anyhow::ensure!(
                            routes.peers.get(&self.local) == Some(&own),
                            "local discovery boot changed"
                        );
                        let mut peers = roster.write();
                        if destinations != routes.destinations || *peers != routes.peers {
                            let changed = |id: &NodeId| {
                                destinations.get(id) != routes.destinations.get(id)
                                    || peers.get(id) != routes.peers.get(id)
                            };
                            dialing.cancel_changed(changed);
                            receipts.cancel_changed(changed);
                            destinations = routes.destinations;
                            for (&id, &peer) in peers.iter() {
                                if routes.peers.get(&id) != Some(&peer) {
                                    retired.insert(id, peer);
                                }
                            }
                            seeds = super::seeds::Seeds::new(
                                &routes.peers,
                                own,
                                owner.iter_members().map(|m| *m.id()),
                            );
                            *peers = routes.peers;
                        }
                    }
                    check_membership_budget(destinations.len(), retired.len())?;
                    // Retire only the exact superseded identities locally.
                    // Do not relay their stale records or mark successors up
                    // until an authenticated exchange or gossip brings them in.
                    let obsolete = {
                        let peers = roster.read();
                        owner
                            .iter_members()
                            .filter(|m| peers.get(&m.id().node) != Some(m.id()))
                            .map(|m| foca::Member::new(*m.id(), m.incarnation(), foca::State::Down))
                            .collect::<Vec<_>>()
                    };
                    if !obsolete.is_empty() {
                        owner.apply_many(obsolete.into_iter(), false, &mut rt)?;
                    }
                    announce = changed_deadline(
                        now,
                        announce,
                        destinations.len(),
                        shedding,
                        &mut schedule,
                    )
                    .max(announce_after);
                }
                // A signed Fleet lease can advance the deadline alone.
                // A remote service can advance the issuer barrier alone.
                roster_cut = cut;
            }
            anyhow::ensure!(
                roster_cut.live(now) && now.saturating_sub(checked) < 5000,
                Renewal::TrustExpired
            );
            let next_large = destinations.len() > 64;
            let next_shedding = pressure.shedding(now, checked, timers.peek().map(|t| t.0 .0));
            if pressure.reason() != reported {
                reported = pressure.reason();
                self.monitor.backoff(reported);
            }
            if (large, shedding) != (next_large, next_shedding) {
                large = next_large;
                shedding = next_shedding;
                owner.set_config(discovery_config(large, started_large, shedding)?)?;
            }
            let mut seed_feed = Feed::Ordinary;
            if now >= announce {
                // During a staggered start, many published listeners may not
                // yet be accepting traffic. Sample connected peers for Feeds,
                // keeping every fourth attempt for direct partition healing.
                let connected = seeds.connected();
                let resumed = if resume_seeds.is_some() {
                    ResumeSeeds::poll(
                        &mut resume_seeds,
                        &roster.read(),
                        now,
                        started,
                        connected.len(),
                    )
                } else {
                    Vec::new()
                };
                let targets = if !resumed.is_empty() {
                    seed_feed = Feed::Resumed;
                    resumed
                } else if sample_connected(destinations.len(), connected.len(), &mut catch_up) {
                    let index = schedule.gen_range(0..connected.len());
                    roster
                        .read()
                        .get(&connected[index])
                        .copied()
                        .into_iter()
                        .collect()
                } else {
                    let round = retry.round(now, destinations.len(), connected.len());
                    if matches!(round, Round::Backoff | Round::Growing) {
                        // Keep the next missing rank. Never redirect a
                        // skipped request to a connected listener.
                        self.monitor.missing_deferred(round == Round::Growing);
                        Vec::new()
                    } else {
                        if round == Round::Missing {
                            seed_feed = Feed::Missing;
                        } else if connected.is_empty() {
                            seed_feed = Feed::Cold;
                        }
                        seeds.targets(&roster.read(), &mut seed)
                    }
                };
                // Cursor advancement is one rank per cold round. A congested
                // listener can still visit every seed with a single dial.
                let limit = if shedding {
                    1
                } else if seed_feed == Feed::Cold {
                    resume_seeds.as_mut().map_or(3, ResumeSeeds::cold_limit)
                } else {
                    3
                };
                #[cfg(test)]
                {
                    if !first_round && seed_feed == Feed::Resumed {
                        self.monitor.loopback_late();
                    }
                    if seed_feed == Feed::Cold && !shedding && limit == 1 {
                        self.monitor.loopback_reduced();
                    }
                    first_round = false;
                }
                for target in targets.into_iter().take(limit) {
                    owner.announce(target, &mut announcements)?;
                }
                announce = now.saturating_add(if owner.num_members() == 0 {
                    // Leave room for an outstanding handshake and a probe reply.
                    // Never pile a second cold fanout onto three pending dials.
                    if shedding {
                        schedule.gen_range(5000..=8000)
                    } else if large {
                        schedule.gen_range(2100..=3100)
                    } else {
                        1000
                    }
                } else if large && owner.num_members() + 1 < destinations.len() {
                    // Fast catch-up for a fresh or renewed owner. Back off
                    // as the set of missing destinations shrinks, so a lone
                    // missing host does not attract the whole fleet at once.
                    let missing = destinations.len() - owner.num_members() - 1;
                    let interval = pressure.catch_up_interval(now, missing);
                    schedule.gen_range(interval..=interval + 1000)
                } else {
                    schedule.gen_range(20_000..=40_000)
                });
            }
            // Preserve Foca ordering for overdue events and never discard a
            // timer from a live instance, even under packet pressure.
            let mut due = Vec::new();
            while timers.peek().is_some_and(|t| t.0 .0 <= now) {
                if let Some(Reverse((_, event))) = timers.pop() {
                    due.push(event);
                }
            }
            due.sort();
            for event in due {
                owner.handle_timer(event, &mut rt)?;
            }
            while let Some(event) = rt.to_notify() {
                match event {
                    OwnedNotification::Active => {
                        self.monitor.phase("active");
                        owner.add_broadcast(
                            &Hint {
                                peer: own,
                                revision: self.revision,
                            }
                            .encode(),
                        )?;
                    }
                    OwnedNotification::MemberUp(peer) | OwnedNotification::Rename(_, peer) => {
                        seeds.observe(&roster.read(), peer, true);
                        let connected = seeds.connected().len();
                        if connected > 0 {
                            resume_seeds = None;
                        }
                        if connected + 1 >= destinations.len() {
                            retry.reset();
                        } else {
                            retry.joined(now, connected);
                        }
                        self.monitor.up(peer);
                        // Managed directory hints only schedule work for managed
                        // hosts. A service listener exposes its own bounded queue.
                        if own.service_only || !peer.service_only {
                            self.enqueue(peer.node)
                        }
                    }
                    OwnedNotification::MemberDown(peer) => {
                        seeds.observe(&roster.read(), peer, false);
                        self.monitor.down(peer);
                    }
                    OwnedNotification::Idle => self.monitor.phase("idle"),
                    OwnedNotification::Defunct => anyhow::bail!(Renewal::Defunct),
                    _ => (),
                }
            }
            for node in std::mem::take(&mut *pending.lock()).into_keys() {
                if node != self.local
                    && (own.service_only
                        || roster_cut
                            .catalog_cut()
                            .is_some_and(|c| c.node(node).is_some()))
                {
                    self.enqueue(node);
                }
            }
            let mut notice = None;
            while let Some((delay, event)) = rt.to_schedule() {
                anyhow::ensure!(timers.len() < MAX_TIMERS, Renewal::TimerCapacity);
                if (large || started_large) && !shedding && notice.is_none() {
                    notice = suspicion_notice(&mut owner, &roster, &event)?;
                }
                timers.push(Reverse((
                    now.saturating_add(u64::try_from(delay.as_millis())?),
                    event,
                )));
            }
            tokens = (tokens + now.saturating_sub(last).min(2000) * 65536 / 1000).min(131072);
            last = now;
            if rejoin.next != u64::MAX {
                let target = rejoin.poll(
                    now,
                    &pressure,
                    &roster.read(),
                    owner.num_members(),
                    &mut schedule,
                    |target| seeds.is_connected(target.node),
                );
                if let Some(peer) = target {
                    owner.announce(peer, &mut samples)?;
                }
            }
            if rejoin.next == u64::MAX {
                if let Some(node) = final_samples.poll(now, &seeds, shedding, &mut schedule) {
                    if let Some(peer) = roster.lookup(node) {
                        owner.announce(peer, &mut samples)?;
                        #[cfg(test)]
                        self.monitor.loopback_final_sample();
                    }
                }
            }
            // Use the optional sample budget, never the probe reserve.
            // Read the latest verified policy even when only a remote
            // service advanced the floor and local routes are unchanged.
            if !shedding && !own.service_only && now >= announce_after {
                let target = rollout_samples.poll(
                    own,
                    now,
                    roster_cut.catalog_cut(),
                    &roster,
                    &mut schedule,
                );
                if let Some(peer) = target {
                    owner.announce(peer, &mut samples)?;
                }
            }
            // Drain protocol traffic before the seed fanout. A delayed
            // announcement must not starve a probe and trigger a spurious
            // Defunct transition followed by a catalog generation write.
            let regular =
                protocol_packets(&owner, &mut rt, notice).map(|packet| (packet, false, false));
            let seed_dials =
                std::iter::from_fn(|| announcements.to_send()).map(|packet| (packet, true, false));
            let extra = std::iter::from_fn(|| samples.to_send()).map(|packet| (packet, true, true));
            for ((target, packet), announcement, sample) in regular.chain(seed_dials).chain(extra) {
                let bytes = packet.len() as u64 + 66;
                let optional = sample || super::codec::is_dissemination(&packet);
                let (capacity, reserve) =
                    dial_budget(optional, announcement, large && owner.num_members() > 0);
                let full = outgoing.len() >= capacity;
                if full || tokens < bytes + reserve || roster.lookup(target.node) != Some(target) {
                    if full {
                        pressure.congested(now, "dial_slots");
                    }
                    self.monitor.dropped();
                    continue;
                }
                let Some((ad, name)) = destinations.get(&target.node) else {
                    continue;
                };
                let mut feed = None;
                let mut body = packet.as_ref();
                let expected = Wire(&roster)
                    .decode_header(&mut body)
                    .ok()
                    .filter(|h| h.src == own && h.dst == target)
                    .and_then(|h| {
                        if matches!(h.message, foca::Message::Announce) {
                            let purpose = if sample {
                                Feed::Supplemental
                            } else {
                                seed_feed
                            };
                            feed = Some(purpose);
                            self.monitor.feed_request(purpose);
                        }
                        Expected::for_request(&roster, &h, body)
                    });
                tokens -= bytes;
                let send = self.options.send(*ad, name.clone(), scope, packet);
                let (send, cancel) =
                    abortable(async move { asyncrt::timeout(TIMEOUT, send).await });
                let slot = dialing.register(target.node, cancel)?;
                let leaf = ad.certificate;
                outgoing.push(async move { (slot, target, leaf, expected, feed, now, send.await) });
            }
            let mut wake = announce.min(rejoin.next).min(checked.saturating_add(5000));
            if let Some(Reverse((at, _))) = timers.peek() {
                wake = wake.min(*at);
            }
            let (leaf, mut packet, source) = asyncrt::select! {
                _ = stop.changed() => return Ok(()),
                changed = trust.changed() => {
                    changed?;
                    // Mark the new cut for processing at the top of this loop.
                    trust.mark_changed();
                    continue;
                },
                _ = asyncrt::sleep_until(wake) => continue,
                result = listener.accept(), if incoming.len() + writing.len() < MAX_SENDS => {
                    let (tcp, _) = result?;
                    let deadline = asyncrt::mono_ms().saturating_add(TIMEOUT.as_millis() as u64);
                    let read = asyncrt::timeout_at(deadline, self.options.receive(tcp, scope));
                    incoming.push(async move { (deadline,read.await) });
                    continue;
                },
                Some((slot, result)) = writing.next(), if !writing.is_empty() => {
                    receipts.finish(slot);
                    if let Ok(result) = result {
                        if !matches!(result, Ok(Ok(()))) {
                            self.monitor.failed(observation::Direction::Inbound, result.is_err());
                        }
                    }
                    continue;
                },
                Some((slot,peer,leaf,expected,feed,started,result)) = outgoing.next(), if !outgoing.is_empty() => {
                    dialing.finish(slot);
                    let Ok(result) = result else { continue };
                    let missing = feed == Some(Feed::Missing);
                    // The dial carries its original purpose through any
                    // concurrent roster updates. Cancellation isn't a miss.
                    let finished = asyncrt::mono_ms();
                    let Ok(Ok(reply)) = result else {
                        if result.is_err() {
                            pressure.congested(finished, "dial_timeout");
                        }
                        if missing {
                            retry.failed(finished, seeds.connected().len(), &mut schedule);
                        } else if feed == Some(Feed::Cold) {
                            if let Some(pending) = &mut resume_seeds {
                                pending.failed();
                            }
                        }
                        self.monitor.failed(observation::Direction::Outbound(feed), result.is_err());
                        tracing::debug!("discovery send failed");
                        continue;
                    };
                    #[cfg(test)]
                    self.monitor.dial_succeeded(feed);
                    if !current_exchange(&trust, &roster_cut, checked, finished)? {
                        continue;
                    }
                    if missing {
                        // A TLS receipt establishes reachability only. Keep
                        // verifying any reply before handing it to Foca.
                        retry.reset();
                    }
                    pressure.slow_transfer(started, finished);
                    self.monitor.sent(peer,finished);
                    let Some(packet) = reply else { continue };
                    let Some(expected) = expected else {
                        self.monitor.rejected();
                        continue;
                    };
                    (leaf,packet,Source::Reply(expected))
                },
                Some((deadline,result)) = incoming.next(), if !incoming.is_empty() => {
                    let Ok(Ok((leaf,packet,receipt))) = result else {
                        self.monitor.failed(observation::Direction::Inbound, result.is_err());
                        continue;
                    };
                    if !current_exchange(&trust, &roster_cut, checked, asyncrt::mono_ms())? {
                        continue;
                    }
                    (leaf,packet,Source::Request(Box::new(receipt),deadline))
                },
            };
            // The server certificate on a dial does not authorize a different sender.
            let mut body = packet.as_slice();
            let Ok(header) = Wire(&roster).decode_header(&mut body) else {
                self.monitor.rejected();
                continue;
            };
            if header.dst != own
                || header.src == own
                || !destinations
                    .get(&header.src.node)
                    .is_some_and(|(ad, _)| ad.certificate == leaf)
                || matches!(&source, Source::Reply(expected) if !expected.matches(own, &header, body))
            {
                self.monitor.rejected();
                continue;
            }
            // Determine receipt eligibility from the original frame. Pruning
            // must not turn a mixed gossip packet into a direct suspicion.
            let mut capture = Capture::new(&mut rt, &roster, &header, body);
            let header_len = packet.len() - body.len();
            if Wire(&*roster.read())
                .prune_stale_members(&mut packet, header_len, &header.message, &retired)
                .is_err()
            {
                self.monitor.rejected();
                continue;
            }
            let Source::Request(receipt, deadline) = source else {
                #[cfg(test)]
                if matches!(header.message, foca::Message::Ack(_))
                    && self.monitor.drop_loopback_ack()
                {
                    continue;
                }
                // Receiving a reply over our own dial cannot prove that
                // another node reached our listener for trust rollout.
                if let Err(error) = owner.handle_data(&packet, &mut rt) {
                    self.monitor.rejected();
                    tracing::debug!(%error, "discovery reply refused");
                } else {
                    self.monitor.accepted_reply(&header.message);
                    if header.message == foca::Message::Gossip {
                        tracing::debug!(
                            target: "cellule::raft::discovery::exchange",
                            event = "foca_suspicion_response_processed",
                            "Foca processed a direct suspicion response"
                        );
                    }
                }
                continue;
            };
            if let Err(error) = owner.handle_data(&packet, &mut capture) {
                self.monitor.rejected();
                tracing::debug!(%error, "discovery packet refused");
                continue;
            }
            self.monitor.accepted(header.src, asyncrt::mono_ms());
            let reply = capture.finish()?.filter(|packet| {
                let bytes = packet.len() as u64 + 66;
                let (_, reserve) =
                    dial_budget(super::codec::is_dissemination(packet), false, false);
                if tokens < bytes + reserve {
                    self.monitor.dropped();
                    return false;
                }
                tokens -= bytes;
                true
            });
            let (write, cancel) = abortable(asyncrt::timeout_at(deadline, receipt.finish(reply)));
            let slot = receipts.register(header.src.node, cancel)?;
            writing.push(async move { (slot, write.await) });
        }
    }
}
