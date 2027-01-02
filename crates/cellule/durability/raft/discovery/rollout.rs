// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Wait for fleet-wide barriers without interrupting the current Foca owner.
//! The writer independently rechecks the proposed transition at the CAS cut.
use super::{tls::Rotation, *};
use crate::{
    asyncrt,
    raft::fleet_catalog::{FleetTrustSnapshot, TrustStage},
};
use std::time::Duration;
use tokio::sync::{mpsc, watch};

enum Step {
    Install(Box<Prepared>),
    Wait,
    Done(u64),
}

// A service-only exchange cannot retire a managed issuer or displace
// evidence from a voter or standby. Retain a few distinct neighbors in each
// direction so that a simultaneous peer rotation need not stall this one.
#[derive(Clone, Default)]
pub(super) struct ManagedTraffic {
    inbound: Vec<(Peer, u64)>,
    outbound: Vec<(Peer, u64)>,
}

impl ManagedTraffic {
    pub(super) fn inbound(&mut self, peer: Peer, now: u64) {
        Self::remember(&mut self.inbound, peer, now);
    }

    pub(super) fn outbound(&mut self, peer: Peer, now: u64) {
        Self::remember(&mut self.outbound, peer, now);
    }

    fn remember(events: &mut Vec<(Peer, u64)>, peer: Peer, now: u64) {
        if peer.service_only {
            return;
        }
        events.retain(|(prior, _)| prior.node != peer.node);
        if events.len() == 4 {
            events.remove(0);
        }
        events.push((peer, now));
    }

    pub(super) fn exchanged(&self, trust: &FleetTrustSnapshot, local: NodeId, now: u64) -> bool {
        self.directions(trust, local, now) == (true, true)
    }

    pub(super) fn directions(
        &self,
        trust: &FleetTrustSnapshot,
        local: NodeId,
        now: u64,
    ) -> (bool, bool) {
        let Some(observer) = trust.node(local) else {
            return (false, false);
        };
        let current = |&(peer, at): &(Peer, u64)| {
            let Some(host) = trust.node(peer.node) else {
                return false;
            };
            peer.node != local
                && host.discovery_partition() == observer.discovery_partition()
                && host.permits_transport()
                && now.checked_sub(at).is_some_and(|age| age <= 30_000)
                && trust.discovery_for(host).is_some_and(|(generation, ad)| {
                    !trust.revoked(ad.certificate)
                        && host
                            .boot_binding()
                            .ok()
                            .and_then(|boot| Peer::from_binding(&boot, generation).ok())
                            == Some(peer)
                })
        };
        (
            self.inbound.iter().any(current),
            self.outbound.iter().any(current),
        )
    }
}

pub(super) struct Prepared {
    pub(super) options: RaftFocaOptions,
    // Retirements alone carry preflight evidence. A singleton must still
    // be alone at the publishing cut if it has no matching exchanges.
    pub(super) retirement: Option<ManagedTraffic>,
}

impl Prepared {
    fn install(options: RaftFocaOptions) -> Step {
        Step::Install(Box::new(Self {
            options,
            retirement: None,
        }))
    }

    pub(super) fn needs_exchange(
        &self,
        trust: &FleetTrustSnapshot,
        local: NodeId,
        now: u64,
    ) -> bool {
        self.retirement.as_ref().is_some_and(|traffic| {
            !traffic.exchanged(trust, local, now) && has_local_peer(trust, local)
        })
    }
}

// Count admitted boots, including a silent, suspended or denied peer. A
// failure to observe a neighbor can never turn a partition into a singleton.
pub(super) fn has_local_peer(trust: &FleetTrustSnapshot, local: NodeId) -> bool {
    let partition = trust.partition_of(local);
    trust
        .participants()
        .any(|(id, _)| id != local && trust.partition_of(id) == partition)
}

// A partition may contain hundreds of service listeners and only two
// managed hosts. Ordinary SWIM sampling need not connect those hosts
// within the 30s retirement window. Walk just the managed ring while
// any local host still needs to retire the old issuer.
#[derive(Default)]
pub(crate) struct ManagedSamples {
    next: u64,
    offset: usize,
}

impl ManagedSamples {
    pub(super) fn poll(
        &mut self,
        own: Peer,
        now: u64,
        trust: Option<&FleetTrustSnapshot>,
        roster: &parking_lot::RwLock<Roster>,
        rng: &mut impl rand::Rng,
    ) -> Option<Peer> {
        let trust = trust?;
        let policy = trust.rollout.as_ref()?;
        if own.service_only
            || now < self.next
            || trust.services.entries.is_empty()
            || policy.floor != TrustStage::Reissued
            || trust.disruption_held
        {
            return None;
        }
        self.next = now.saturating_add(rng.gen_range(3000..=5000));
        let roster = roster.read();
        // Hosts already on the final roots must still contact neighbors
        // that need inbound evidence. Never sample a revoked destination.
        if !roster
            .values()
            .filter(|peer| !peer.service_only)
            .any(|peer| {
                trust
                    .node(peer.node)
                    .and_then(|host| trust.discovery_for(host))
                    .is_some_and(|(_, ad)| policy.stage(ad).ok() == Some(TrustStage::Reissued))
            })
        {
            return None;
        }
        self.next_peer(own.node, &roster)
    }

    fn next_peer(&mut self, local: NodeId, roster: &Roster) -> Option<Peer> {
        use std::ops::Bound::{Excluded, Unbounded};
        let mut peers = roster
            .range((Excluded(local), Unbounded))
            .chain(roster.range(..local))
            .map(|(_, peer)| *peer)
            .filter(|peer| !peer.service_only);
        let first = peers.next()?;
        let chosen = if self.offset == 0 {
            first
        } else if let Some(next) = peers.nth(self.offset - 1) {
            next
        } else {
            self.offset = 0;
            first
        };
        self.offset += 1;
        Some(chosen)
    }
}

impl Service {
    fn step(&self, request: &Rotation, trust: &FleetTrustSnapshot) -> anyhow::Result<Step> {
        let local = trust
            .node(self.local)
            .ok_or_else(|| anyhow::anyhow!("missing local node"))?;
        let (generation, ad) = trust
            .discovery_for(local)
            .ok_or_else(|| anyhow::anyhow!("missing discovery identity"))?;
        anyhow::ensure!(
            local.permits_transport() && ad == self.options.advertise,
            "discovery owner changed"
        );
        let target = request.options.advertise;
        anyhow::ensure!(!trust.revoked(target.certificate), "revoked discovery leaf");
        let mut peers = 0;
        for (id, other) in trust.participants().filter(|(id, _)| *id != self.local) {
            anyhow::ensure!(
                other.certificate != target.certificate,
                "shared discovery leaf"
            );
            if id < self.local {
                peers += 1;
            }
        }
        let Some((operation, change)) = &request.campaign else {
            anyhow::ensure!(
                target.bundle == ad.bundle && target.verified_by == ad.verified_by,
                "trust change requires a catalog rollout"
            );
            return Ok(Prepared::install(request.options.clone()));
        };
        let policy = trust
            .rollout
            .as_ref()
            .filter(|p| p.matches(*operation, change))
            .ok_or_else(|| anyhow::anyhow!("discovery rollout does not match catalog"))?;
        let stage = policy.stage(ad)?;
        if stage == TrustStage::Reissued && trust.revoked(ad.certificate) {
            // A revoked leaf cannot provide traffic evidence. Reissue under
            // the same dual bundle, then wait for fresh exchanges as usual.
            return Ok(Prepared::install(
                request.options.clone().with_overlap(change)?,
            ));
        }
        anyhow::ensure!(
            !trust.revoked(ad.certificate) || stage == TrustStage::Overlap,
            "replace revoked discovery leaf before continuing rollout"
        );
        if stage >= TrustStage::Reissued {
            anyhow::ensure!(
                ad.certificate == target.certificate,
                "rollout leaf mismatch"
            );
        }
        if stage == TrustStage::Final {
            return Ok(Step::Done(generation.get()));
        }
        if policy.service_floor() < stage {
            return Ok(Step::Wait);
        }
        let mut count = 0;
        for (_, other) in trust.participants() {
            if policy.stage(other)? < stage {
                return Ok(Step::Wait);
            }
            count += 1;
        }
        // Spread attempts over the roster, including hosts which are silent.
        // This is a pacing hint only. The catalog serializes all changes.
        if !slot(asyncrt::wall_ms().max(0) as u64, peers, count) {
            return Ok(Step::Wait);
        }
        let next = match stage {
            TrustStage::Original => self.options.clone().with_overlap(change)?,
            TrustStage::Overlap => request.options.clone().with_overlap(change)?,
            TrustStage::Reissued => request.options.clone(),
            TrustStage::Final => return Ok(Step::Done(generation.get())),
        };
        let prepared = Prepared {
            options: next,
            retirement: (stage == TrustStage::Reissued).then(|| self.monitor.managed_traffic()),
        };
        if prepared.needs_exchange(trust, self.local, asyncrt::mono_ms()) {
            return Ok(Step::Wait);
        }
        Ok(Step::Install(Box::new(prepared)))
    }

    async fn prepare_rotation(
        &self,
        request: &Rotation,
        mut trust: watch::Receiver<Trust>,
        name: &str,
        not_before: u64,
    ) -> anyhow::Result<Step> {
        loop {
            let wait = request
                .activate_unix_ms
                .saturating_sub(asyncrt::wall_ms().max(0) as u64);
            if wait == 0 {
                break;
            }
            asyncrt::sleep(Duration::from_millis(wait.min(60_000))).await;
        }
        // A platform agent can receive the launch receipt before this host's
        // next independent catalog refresh. Await that refresh before matching.
        if request.campaign.is_some() {
            trust.borrow_and_update();
            trust.changed().await?;
        }
        loop {
            let (at, cut) = trust.borrow_and_update().clone();
            if asyncrt::mono_ms().saturating_sub(at) >= 5000 {
                trust.changed().await?;
                continue;
            }
            match self.step(request, &cut)? {
                Step::Wait => {
                    asyncrt::sleep(Duration::from_millis(100)).await;
                }
                Step::Install(prepared) => {
                    if cut.disruption_held || asyncrt::mono_ms() < not_before {
                        trust.changed().await?;
                        continue;
                    }
                    // On the first step verify the issuer-supplied replacement
                    // before admitting even an overlap with the old identity.
                    let options = &prepared.options;
                    asyncrt::timeout(Duration::from_secs(2), async {
                        if options.advertise.certificate != request.options.advertise.certificate {
                            request.options.preflight(name.to_owned()).await?;
                        }
                        options.preflight(name.to_owned()).await
                    })
                    .await
                    .map_err(|_| anyhow::anyhow!("discovery preflight timeout"))??;
                    // The previous owner can still exchange traffic until
                    // we return. Recheck before consuming a renewal slot.
                    if prepared.retirement.is_some() {
                        let (checked, latest) = trust.borrow().clone();
                        let now = asyncrt::mono_ms();
                        if latest.disruption_held
                            || !now.checked_sub(checked).is_some_and(|age| age < 5000)
                            || prepared.needs_exchange(&latest, self.local, now)
                        {
                            continue;
                        }
                    }
                    return Ok(Step::Install(prepared));
                }
                done => return Ok(done),
            }
        }
    }

    pub(super) async fn next_rotation(
        &self,
        rx: &mut Option<mpsc::Receiver<Rotation>>,
        staged: &mut Option<Rotation>,
        trust: &watch::Receiver<Trust>,
        name: &str,
        not_before: u64,
    ) -> Prepared {
        while let Some(channel) = rx {
            if staged.is_none() {
                *staged = channel.recv().await;
            }
            let Some(request) = staged.as_ref() else {
                break;
            };
            let result = match self
                .prepare_rotation(request, trust.clone(), name, not_before)
                .await
            {
                Ok(Step::Install(prepared)) => return *prepared,
                Ok(Step::Done(generation)) => Ok(generation),
                Ok(Step::Wait) => continue,
                Err(error) => Err(error),
            };
            if let Some(request) = staged.take() {
                let _ = request.reply.send(result);
            }
        }
        std::future::pending().await
    }
}

fn slot(unix_ms: u64, index: usize, count: usize) -> bool {
    count != 0 && unix_ms / 200 % count as u64 == index as u64
}

#[test]
fn one_thousand_participants_get_distinct_attempt_windows() {
    for index in 0..1000 {
        let at = index as u64 * 200;
        assert!(slot(at, index, 1000));
        assert!(slot(at + 199, index, 1000));
        assert!(!slot(at + 200, index, 1000));
        assert!(slot(at + 200_000, index, 1000));
    }
}

#[test]
fn mixed_rollout_samples_cover_only_managed_neighbors_without_hotspots() {
    let mut roster = Roster::new();
    for n in 1..=1000u128 {
        let raw = n.to_be_bytes();
        let peer = Peer {
            node: NodeId::new(raw).unwrap(),
            boot: ProposalId::new(raw).unwrap(),
            process: ProcessGeneration::new(raw).unwrap(),
            epoch: 1,
            generation: NonZeroU64::MIN,
            service_only: n % 100 != 0,
        };
        roster.insert(peer.node, peer);
    }
    let mut managed = roster
        .values()
        .filter(|p| !p.service_only)
        .map(|peer| (peer.node, ManagedSamples::default()))
        .collect::<BTreeMap<_, _>>();
    let mut edges = std::collections::BTreeSet::new();
    for _ in 1..managed.len() {
        let mut destinations = std::collections::BTreeSet::new();
        for (&local, sample) in &mut managed {
            let target = sample.next_peer(local, &roster).unwrap();
            assert!(!target.service_only && target.node != local);
            assert!(edges.insert((local, target.node)));
            assert!(destinations.insert(target.node));
        }
    }
    assert_eq!(edges.len(), 90);
    let (local, mut sample) = managed.pop_first().unwrap();
    roster.retain(|node, peer| *node == local || peer.service_only);
    assert!(sample.next_peer(local, &roster).is_none());
}
