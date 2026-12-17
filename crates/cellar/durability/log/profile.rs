// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Deployment trust comes from the local manifest and provisioned disk ID.
//! Explicit provisioning pins the canonical manifest by create-only PUT.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

use anyhow::{ensure, Context};
use cellar_logic::log_tier::FollowerPolicy;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::bucket::Bucket;
use crate::ownership_store::NodeLeaseWire;

const KEY: &str = "fleet/durability-v1.json";

/// Trusted deployment facts. Provision the unique 32-character lower-case
/// hexadecimal disk ID in `fleet-disk` at the root of the node data directory.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FleetDisk {
    pub disk: String,
    pub host: String,
    pub region: String,
    pub zone: String,
}

/// Immutable, experimental protected Fleet profile. Supply the identical
/// manifest on every participant, including nodes that only write to the bucket.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FleetDurabilityPolicy {
    pub revision: u64,
    pub minimum_followers: usize,
    pub target_followers: usize,
    pub distinct_zones: bool,
    pub observation_ms: u64,
    pub max_rows: u64,
    pub max_bytes: u64,
    pub max_age_ms: u64,
    pub nodes: BTreeMap<String, FleetDisk>,
}

impl FleetDurabilityPolicy {
    /// Validate the entire deployment before publishing its identity.
    pub fn validate(&self) -> anyhow::Result<()> {
        ensure!(self.revision > 0, "missing Fleet revision");
        let width = FollowerPolicy::new(self.minimum_followers, self.target_followers)
            .context("invalid Fleet follower counts")?;
        ensure!(
            self.nodes.len() > width.minimum() && self.nodes.len() <= 256,
            "invalid Fleet topology size"
        );
        ensure!(
            (1..=86_400_000).contains(&self.observation_ms)
                && (1..=86_400_000).contains(&self.max_age_ms)
                && (1..=1_000_000).contains(&self.max_rows)
                && (1..=i64::MAX as u64).contains(&self.max_bytes),
            "invalid Fleet limits"
        );
        let mut disks = BTreeSet::new();
        for (node, facts) in &self.nodes {
            crate::ownership_store::validate_lineage(&facts.disk)?;
            ensure!(disks.insert(&facts.disk), "duplicate Fleet disk");
            for value in [node, &facts.host, &facts.region, &facts.zone] {
                ensure!(
                    !value.is_empty()
                        && value.len() <= 255
                        && value
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b)),
                    "invalid Fleet topology label"
                );
            }
        }
        Ok(())
    }

    /// Initialize a new protected prefix before starting any participants.
    /// Concurrent provisioners must supply byte-identical canonical profiles.
    pub async fn provision(&self, bucket: &Bucket) -> anyhow::Result<()> {
        self.validate()?;
        let expected = serde_json::to_vec(self)?;
        if bucket.get(KEY).await?.is_none() {
            ensure!(
                bucket.list("nodes/").await?.is_empty(),
                "protected Fleet requires fresh storage"
            );
            bucket.put_cas(KEY, expected.clone(), None).await?;
        }
        let (body, _) = bucket
            .get(KEY)
            .await?
            .context("missing Fleet durability authority")?;
        ensure!(
            body.as_ref() == expected,
            "conflicting Fleet durability authority"
        );
        Ok(())
    }

    pub fn digest(&self) -> anyhow::Result<String> {
        self.validate()?;
        Ok(hex::encode(Sha256::digest(serde_json::to_vec(self)?)))
    }
}

pub(crate) struct Profile {
    pub(super) spool: std::sync::Mutex<super::work::Spool>,
    pub(super) commit_buffers: Arc<crate::replication_work::Pool>,
    pub policy: FleetDurabilityPolicy,
    pub digest: String,
    pub followers: FollowerPolicy,
}

impl Profile {
    pub(crate) async fn bind(
        bucket: &Bucket,
        root: &Path,
        node: &str,
        policy: Option<FleetDurabilityPolicy>,
    ) -> anyhow::Result<Option<Arc<Self>>> {
        let profile = if let Some(policy) = policy {
            let digest = policy.digest()?;
            let disk = &policy
                .nodes
                .get(node)
                .context("node missing from Fleet policy")?
                .disk;
            let path = root.join("fleet-disk");
            let fs = crate::asyncrt::fs();
            let local = crate::asyncrt::blocking(move || fs.read(&path))
                .await?
                .context("read provisioned fleet-disk")?;
            ensure!(
                std::str::from_utf8(&local)?.trim_end() == disk,
                "Fleet disk identity mismatch"
            );
            let followers = FollowerPolicy::new(policy.minimum_followers, policy.target_followers)
                .context("invalid Fleet width")?;
            let peerlog = root.join("peerlog");
            let fs = crate::asyncrt::fs();
            let spool = crate::asyncrt::blocking(move || {
                super::work::Spool::recover(fs.as_ref(), &peerlog)
            })
            .await??;
            Some(Arc::new(Self {
                policy,
                digest,
                followers,
                spool: std::sync::Mutex::new(spool),
                commit_buffers: crate::replication_work::Pool::new(256 << 20),
            }))
        } else {
            None
        };
        // Pin ordinary deployments too. A concurrent unconfigured starter
        // must never race a protected one through two successful absent reads.
        let expected = serde_json::to_vec(&profile.as_ref().map(|p| &p.policy))?;
        let (body, _) = match bucket.get(KEY).await? {
            Some(record) => record,
            None => {
                ensure!(profile.is_none(), "missing Fleet durability authority");
                bucket.put_cas(KEY, expected.clone(), None).await?;
                bucket
                    .get(KEY)
                    .await?
                    .context("missing Fleet durability authority")?
            }
        };
        ensure!(
            body.as_ref() == expected,
            "conflicting Fleet durability authority"
        );
        Ok(profile)
    }

    pub(super) fn expiry(&self, wire: &NodeLeaseWire, now: u64) -> Option<u64> {
        let facts = self.policy.nodes.get(&wire.node)?;
        let sampled = wire.load.sampled_ms;
        let until = wire
            .expires_ms
            .min(sampled.checked_add(self.policy.observation_ms)?);
        (wire.profile.as_deref() == Some(self.digest.as_str())
            && wire.lineage == facts.disk
            && wire.peer_protocol == crate::peer_auth::PROTOCOL_VERSION
            && !wire.addr.is_empty()
            && !wire.load.pressured
            && !wire.load.draining.unwrap_or(false)
            && sampled > 0
            && sampled <= now
            && until > now)
            .then_some(until)
    }
}

impl Profile {
    fn candidate<'a>(
        &'a self,
        node: &'a str,
        retained: bool,
    ) -> Option<cellar_logic::fleet_placement::Candidate<'a>> {
        let facts = self.policy.nodes.get(node)?;
        Some(cellar_logic::fleet_placement::Candidate {
            name: node,
            host: &facts.host,
            region: &facts.region,
            zone: &facts.zone,
            disk: &facts.disk,
            retained,
        })
    }

    pub(super) fn select<'a>(
        &'a self,
        owner: &'a str,
        peers: impl Iterator<Item = (&'a str, bool)>,
    ) -> Vec<&'a str> {
        let Some(owner) = self.candidate(owner, false) else {
            return Vec::new();
        };
        let candidates = peers
            .filter_map(|(name, keep)| self.candidate(name, keep))
            .collect::<Vec<_>>();
        cellar_logic::fleet_placement::select(
            owner,
            &candidates,
            self.followers,
            self.policy.distinct_zones,
        )
    }

    pub(super) fn accepts(&self, folded: &super::FoldedRead, follower: &str, epoch: u64) -> bool {
        let record = &folded.record;
        let wire = &folded.wire;
        record.epoch == epoch
            && record.state == super::LogState::Open
            && self
                .expiry(wire, crate::ownership_store::now_ms())
                .is_some()
            && record.ensemble.contains(follower)
            && wire
                .log
                .as_ref()
                .is_some_and(|log| log.ensemble.len() == record.ensemble.len())
            && self
                .select(
                    &wire.node,
                    record.ensemble.iter().map(|n| (n.as_str(), false)),
                )
                .len()
                == record.ensemble.len()
    }
}

#[cfg(test)]
#[path = "profile_tests.rs"]
mod tests;
