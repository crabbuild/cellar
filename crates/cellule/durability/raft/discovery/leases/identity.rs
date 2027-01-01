// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Lease evidence is private to the discovery adapter. It can make a
//! transport eligible, never install a routing cache entry or choose a voter.
use super::super::Advertisement;
use super::*;
use cellule_logic::consensus::{NodeId, ProcessGeneration, ProposalId};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::num::NonZeroU64;

#[cfg(test)]
#[path = "identity_tests.rs"]
mod tests;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Binding {
    pub(super) scope: [u8; 32],
    pub(super) nonce: [u8; 16],
    pub(super) ad: Advertisement,
    pub(super) server_name: String,
}

impl Binding {
    fn scope(bucket: &Bucket, app: &AppHandle, node: &str, partitions: NonZeroU16) -> [u8; 32] {
        let hash = Sha256::digest(node.as_bytes());
        let index = u16::from_be_bytes([hash[0], hash[1]]) % partitions.get();
        app.peer_auth.raft_tag(
            b"cellule-lease-discovery-1",
            &[
                bucket.name.as_bytes(),
                bucket.prefix.as_bytes(),
                &partitions.get().to_be_bytes(),
                &index.to_be_bytes(),
            ],
        )
    }

    pub(super) fn new(
        config: &FleetLeaseDiscovery,
        bucket: &Bucket,
        app: &AppHandle,
        nonce: [u8; 16],
        ad: Advertisement,
    ) -> Result<Self> {
        ensure!(nonce != [0; 16], "invalid Fleet discovery session");
        Ok(Self {
            scope: Self::scope(bucket, app, app.peer_auth.source(), config.partitions),
            nonce,
            ad,
            server_name: config.server_name.clone(),
        })
    }

    pub(super) fn read(lease: &NodeLeaseWire) -> Option<Self> {
        let raw = lease.discovery.as_ref()?.get();
        if raw.len() > 2048 {
            return None;
        }
        serde_json::from_str(raw).ok()
    }
}

#[derive(Clone)]
pub(super) struct Entry {
    pub(super) name: String,
    pub(super) peer: Peer,
    pub(super) binding: Binding,
    pub(super) expires: u64,
    pub(super) until: u64,
    pub(super) refresh: u64,
    addr: String,
    generation: String,
    lineage: String,
    profile: Option<String>,
}

impl Entry {
    pub(super) fn local(app: &AppHandle, lease: NodeLeaseWire, binding: &Binding) -> Result<Self> {
        ensure!(
            lease.node == app.peer_auth.source()
                && lease.addr == app.advertise
                && lease.generation == asyncrt::services().peer_probe_signer()?.public_key_hex(),
            "Fleet discovery local lease identity changed"
        );
        Self::from_lease(lease, binding.clone())
    }

    fn from_lease(lease: NodeLeaseWire, binding: Binding) -> Result<Self> {
        ensure!(
            lease.generation == lease.probe_public_key
                && lease.peer_protocol == crate::peer_auth::PROTOCOL_VERSION
                && lease.addr.trim() == lease.addr
                && crate::startup::parse_advertise(&lease.addr).is_ok()
                && lease.load.draining != Some(true)
                && binding.ad.valid()
                && binding.server_name.len() <= 253
                && rustls::pki_types::ServerName::try_from(binding.server_name.as_str()).is_ok()
                && Binding::read(&lease).as_ref() == Some(&binding),
            "invalid Fleet discovery binding"
        );
        let generation: [u8; 32] = hex::decode(&lease.generation)?
            .try_into()
            .map_err(|_| anyhow::anyhow!("invalid Fleet lease key"))?;
        // Ordinary Fleet has no ordered boot epoch. Give each listener a
        // distinct Foca address, evicting its predecessor by exact identity.
        let id = Sha256::new()
            .chain_update(b"cellule-lease-peer-1")
            .chain_update(serde_json::to_vec(&(
                &binding,
                &lease.lineage,
                &lease.node,
                &lease.generation,
                &lease.addr,
                &lease.profile,
            ))?)
            .finalize();
        let peer = Peer {
            node: NodeId::new(id[..16].try_into()?)?,
            boot: ProposalId::new(binding.nonce)?,
            process: ProcessGeneration::new(generation[..16].try_into()?)?,
            epoch: 1,
            generation: NonZeroU64::MIN,
            // A lease participant can never originate a managed host probe.
            service_only: true,
        };
        let now = asyncrt::mono_ms();
        let left = lease.expires_ms.saturating_sub(ownership_store::now_ms());
        ensure!(left > 100, "Fleet discovery lease expired");
        Ok(Self {
            name: lease.node,
            binding,
            peer,
            expires: lease.expires_ms,
            until: now.saturating_add(left),
            refresh: now.saturating_add(left / 2),
            addr: lease.addr,
            generation: lease.generation,
            lineage: lease.lineage,
            profile: lease.profile,
        })
    }

    pub(super) fn valid(&self, now: u64, wall: u64) -> bool {
        now < self.until && wall < self.expires
    }

    pub(super) fn same_boot(&self, other: &Self) -> bool {
        self.peer == other.peer
            && self.binding == other.binding
            && self.addr == other.addr
            && self.generation == other.generation
            && self.lineage == other.lineage
            && self.profile == other.profile
    }

    pub(super) async fn verify(
        bucket: &Bucket,
        app: &AppHandle,
        config: &FleetLeaseDiscovery,
        local: &Self,
        name: &str,
        nonce: [u8; 16],
        prior: Option<&Self>,
    ) -> Result<Self> {
        crate::machine::validate_node_name(name)?;
        ensure!(
            name != local.name
                && nonce != [0; 16]
                && Binding::scope(bucket, app, name, config.partitions) == local.binding.scope,
            "wrong Fleet discovery partition"
        );
        let lease: NodeLeaseWire = if let Some(old) = prior {
            // No aggregate or gossip message renews a lease. The response
            // covers both the fresh challenge and the exact committed bytes.
            let lease = crate::peer_lease::ask(
                &app.peer_http,
                &app.peer_auth,
                name,
                &old.addr,
                &old.generation,
                Some(&old.lineage),
            )
            .await?;
            ensure!(
                old.valid(asyncrt::mono_ms(), ownership_store::now_ms()),
                "expired lease challenge"
            );
            lease
        } else {
            let (bytes, _) = bucket
                .get(&format!("nodes/{name}.json"))
                .await?
                .context("missing Fleet discovery lease")?;
            serde_json::from_slice(&bytes)?
        };
        let binding = Binding::read(&lease).context("Fleet discovery not advertised")?;
        ensure!(
            lease.node == name
                && lease.profile == local.profile
                && binding.nonce == nonce
                && binding.scope == local.binding.scope
                && binding.ad.bundle == local.binding.ad.bundle
                && binding.ad.certificate != local.binding.ad.certificate
                && binding.ad.address != local.binding.ad.address,
            "Fleet discovery lease changed"
        );
        let new = Self::from_lease(lease, binding)?;
        if let Some(old) = prior {
            ensure!(
                old.same_boot(&new) && new.expires > old.expires,
                "no newer matching Fleet lease"
            );
        }
        Ok(new)
    }
}
