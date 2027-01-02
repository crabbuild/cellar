// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Project a verified catalog root into one partition. Only apply deltas
//! whose base is the exact snapshot installed by the discovery owner.
use super::{
    service::{check_membership_budget, Destinations, Publication, Routes, Update},
    *,
};
use crate::raft::fleet_catalog::FleetTrustSnapshot;
use rand::{
    seq::{IteratorRandom, SliceRandom},
    Rng,
};

impl Publication for FleetTrustSnapshot {
    type Rollout = rollout::ManagedSamples;

    fn rollout_sample(
        &self,
        state: &mut Self::Rollout,
        own: Peer,
        now: u64,
        peers: &parking_lot::RwLock<Roster>,
        rng: &mut impl Rng,
    ) -> Option<Peer> {
        state.poll(own, now, Some(self), peers, rng)
    }

    fn revoked(&self, pin: [u8; 32]) -> bool {
        FleetTrustSnapshot::revoked(self, pin)
    }

    fn allows_hint(&self, local: Peer, peer: Peer) -> bool {
        // Service observers own their queue. Managed probes target hosts only.
        local.service_only || (!peer.service_only && self.node(peer.node).is_some())
    }

    fn large_at_start(&self, large: bool) -> bool {
        large_at_start(large, self)
    }

    fn update<'a>(
        &'a self,
        previous: &Self,
        partition: u16,
        destinations: &Destinations,
    ) -> anyhow::Result<Update<'a>> {
        let Some(changed) = self.discovery_changes_since(previous) else {
            return Ok(Update::Replace);
        };
        // Validate the fleet-wide leaf constraint even for remote changes.
        let _ = self.discovery_members(partition)?;
        if !changed.iter().any(|id| {
            destinations.contains_key(id)
                || self
                    .node(*id)
                    .is_some_and(|host| host.discovery_partition() == partition)
        }) {
            return Ok(Update::Unchanged);
        }
        let mut routes = Routes::default();
        for &id in changed {
            let Some(host) = self.node(id) else { continue };
            if host.discovery_partition() != partition || !host.permits_transport() {
                continue;
            }
            let Some((generation, ad)) = self.discovery_for(host) else {
                continue;
            };
            if !self.revoked(ad.certificate) {
                routes
                    .destinations
                    .insert(id, (ad, host.server_name().to_owned()));
                routes.peers.insert(id, Peer::from_host(host, generation)?);
            }
        }
        Ok(Update::Patch { changed, routes })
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

// Foca fixes its probe period at construction. During a paced launch
// the first observers see very few published peers. Use the verified
// reservation count for sizing only, never as part of the roster.
pub(super) fn large_at_start(large: bool, trust: &FleetTrustSnapshot) -> bool {
    large || trust.reservation_count > 64 * u64::from(trust.discovery_partitions.get())
}

impl seeds::ResumeSeeds {
    pub(super) fn capture(
        cut: &FleetTrustSnapshot,
        local: NodeId,
        rng: &mut impl Rng,
    ) -> anyhow::Result<Self> {
        let partition = cut.partition_of(local);
        let managed = cut.discovery_members(partition)?.map(|host| host.node());
        // Only sample the service projection already verified for this
        // observer. Never read another partition or retain its endpoints.
        let services = cut.services.entries.iter().filter_map(|(&node, row)| {
            (!cut.revoked(row.ad.certificate)
                && cut.partition_of(node) == partition
                && cut.node(node).is_none())
            .then_some(node)
        });
        let mut sample = managed
            .chain(services)
            .filter(|&node| node != local)
            .choose_multiple(rng, 24);
        sample.shuffle(rng);
        let peers = sample.into_iter().map(|node| {
            let Some(host) = cut.node(node) else {
                let row = cut
                    .services
                    .entries
                    .get(&node)
                    .ok_or_else(|| anyhow::anyhow!("missing service binding"))?;
                return Peer::from_service(node, row);
            };
            let (generation, _) = cut
                .discovery_for(host)
                .ok_or_else(|| anyhow::anyhow!("missing discovery binding"))?;
            Peer::from_host(host, generation)
        });
        Ok(Self::from_sample(peers.collect::<anyhow::Result<_>>()?))
    }
}

impl Service {
    /// Preserve the same bounded identity sample across failed or
    /// superseded resumes. Only a listening owner can spend it.
    pub(super) fn resume_seeds(
        &self,
        suspended: &mut Option<seeds::ResumeSeeds>,
        cut: &FleetTrustSnapshot,
    ) -> Option<seeds::ResumeSeeds> {
        if self.listener.is_some() {
            return suspended.take();
        }
        suspended.get_or_insert_with(|| {
            seeds::ResumeSeeds::capture(
                cut,
                self.local,
                &mut crate::asyncrt::rng("raft-discovery-resume"),
            )
            .unwrap_or_else(|error| {
                tracing::warn!(%error, "no discovery sample for resume");
                seeds::ResumeSeeds::default()
            })
        });
        None
    }
}
