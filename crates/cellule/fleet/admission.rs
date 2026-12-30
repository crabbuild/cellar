// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Disk admission and freeze share one CAS object. No LIST, clock or cached
//! capacity observation can erase a reservation.
use std::collections::BTreeMap;

use anyhow::{ensure, Context, Result};
use cellule_logic::fleet_admission::{self as model, Evidence, Grant, Publication};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::bucket::Bucket;
use crate::node_log::{FleetDurabilityPolicy, Profile};
use crate::ownership_store::{NodeLeaseWire, NodeLogWire};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Binding {
    guard: String,
    targets: BTreeMap<String, String>,
    intent: String,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Reservation {
    pub owner: String,
    lineage: String,
    generation: String,
    pub epoch: u64,
    binding: Binding,
}

impl Reservation {
    fn make(
        wire: &NodeLeaseWire,
        epoch: u64,
        guard: String,
        targets: BTreeMap<String, String>,
    ) -> Result<Self> {
        let digest = wire.profile.as_ref().context("missing owner policy")?;
        ensure!(
            !guard.is_empty() && guard.len() <= 1024 && (1..=2).contains(&targets.len()),
            "invalid reservation"
        );
        let intent = hex::encode(Sha256::digest(serde_json::to_vec(&(
            digest,
            &wire.node,
            &wire.lineage,
            &wire.generation,
            epoch,
            &guard,
            &targets,
        ))?));
        Ok(Self {
            owner: wire.node.clone(),
            lineage: wire.lineage.clone(),
            generation: wire.generation.clone(),
            epoch,
            binding: Binding {
                guard,
                targets,
                intent,
            },
        })
    }

    fn evidence(&self, wire: &NodeLeaseWire, guard: &str, policy: &str) -> Evidence {
        if wire.node != self.owner
            || wire.lineage != self.lineage
            || wire.profile.as_deref() != Some(policy)
        {
            return Evidence::Unknown;
        }
        if guard == self.binding.guard {
            return Evidence::Predecessor;
        }
        if wire.generation != self.generation {
            return Evidence::Recovered;
        }
        if let Some(log) = &wire.log {
            if log.epoch == self.epoch {
                let Some(binding) = &log.binding else {
                    return Evidence::Unknown;
                };
                if binding == &self.binding {
                    return if log.state == "sealed" {
                        Evidence::Sealed
                    } else {
                        Evidence::Bound
                    };
                }
                if binding.intent == self.binding.intent {
                    return Evidence::Unknown;
                }
            }
        }
        Evidence::Cancelled
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Registry {
    pub node: String,
    pub disk: String,
    pub policy: String,
    pub revision: u64,
    pub incoming: BTreeMap<String, Reservation>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub retirement: Option<crate::fleet::management::Retirement>,
}

fn key(disk: &str) -> Result<String> {
    crate::ownership_store::validate_lineage(disk)?;
    Ok(format!("fleet/incoming/{disk}.json"))
}

impl Registry {
    pub async fn initialize(bucket: &Bucket, policy: &FleetDurabilityPolicy) -> Result<()> {
        bucket
            .put_cas("fleet/retiring.json", b"null".to_vec(), None)
            .await?;
        let digest = policy.digest()?;
        for (node, facts) in &policy.nodes {
            let empty = Self {
                node: node.clone(),
                disk: facts.disk.clone(),
                policy: digest.clone(),
                revision: 1,
                incoming: BTreeMap::new(),
                retirement: None,
            };
            bucket
                .put_cas(&key(&facts.disk)?, serde_json::to_vec(&empty)?, None)
                .await?;
            Self::read(bucket, node, &facts.disk, &digest).await?;
        }
        Ok(())
    }

    pub async fn read(
        bucket: &Bucket,
        node: &str,
        disk: &str,
        policy: &str,
    ) -> Result<(Self, String)> {
        let (body, token) = bucket
            .get_bounded(&key(disk)?, model::MAX_RECORD_BYTES)
            .await?
            .context("missing disk admission record")?;
        ensure!(
            body.len() <= model::MAX_RECORD_BYTES,
            "oversize disk admission record"
        );
        let state: Self = serde_json::from_slice(&body)?;
        ensure!(
            state.node == node
                && state.disk == disk
                && state.policy == policy
                && state.revision > 0
                && state.incoming.len() <= model::MAX_INCOMING
                && state.incoming.iter().all(|(id, r)| id == &r.binding.intent
                    && r.binding.targets.get(node) == Some(&state.disk)),
            "invalid disk admission record"
        );
        Ok((state, token))
    }

    pub async fn apply(&mut self, bucket: &Bucket, token: &str) -> Result<bool> {
        self.revision = self
            .revision
            .checked_add(1)
            .context("disk revision exhausted")?;
        let bytes = serde_json::to_vec(self)?;
        // A full accepting map must still leave space to freeze and journal
        // every remaining retirement transition.
        let headroom = if self.retirement.is_none() { 8192 } else { 0 };
        ensure!(
            bytes.len() <= model::MAX_RECORD_BYTES - headroom,
            "disk admission record full"
        );
        Ok(bucket
            .put_cas(&key(&self.disk)?, bytes, Some(token))
            .await?
            .is_some())
    }

    /// Reconcile the exact snapshot. A concurrent grant or freeze invalidates
    /// its token. Never retry an update against a different map.
    pub async fn reconcile(&mut self, bucket: &Bucket, only: Option<&str>) -> Result<bool> {
        let mut released = Vec::new();
        // Group only this CAS snapshot. Keep one decoded root at a time.
        // Every attempt after a conflict or lost reply reconstructs the
        // groups and obtains fresh authority, even for an identical body.
        let mut groups = BTreeMap::new();
        for (id, reservation) in &self.incoming {
            if only.is_none_or(|owner| owner == reservation.owner) {
                groups
                    .entry(&reservation.owner)
                    .or_insert_with(Vec::new)
                    .push((id, reservation));
            }
        }
        for (owner, group) in groups {
            let Ok((wire, guard)) = root(bucket, owner).await else {
                // Unknown roots retain the entire group.
                continue;
            };
            for (id, reservation) in group {
                if model::release(reservation.evidence(&wire, &guard, &self.policy)) {
                    released.push(id.clone());
                }
            }
        }
        for id in &released {
            self.incoming.remove(id);
        }
        Ok(!released.is_empty())
    }

    async fn grant(
        bucket: &Bucket,
        target: &str,
        policy: &str,
        request: &Reservation,
    ) -> Result<()> {
        let id = &request.binding.intent;
        for _ in 0..4 {
            let (mut state, token) =
                Self::read(bucket, target, &request.binding.targets[target], policy).await?;
            if state.retirement.is_none() {
                state.reconcile(bucket, Some(&request.owner)).await?;
            }
            match model::reserve(
                state.retirement.is_some(),
                state.incoming.get(id).map(|r| r == request),
                state.incoming.len(),
            ) {
                Grant::Replay => return Ok(()),
                Grant::Refuse => anyhow::bail!("receiver frozen, conflicting or full"),
                Grant::Insert => {
                    state.incoming.insert(id.clone(), request.clone());
                }
            }
            if state.apply(bucket, &token).await? {
                return Ok(());
            }
        }
        anyhow::bail!("concurrent disk admission changes")
    }
}

pub(crate) async fn root(bucket: &Bucket, node: &str) -> Result<(NodeLeaseWire, String)> {
    crate::machine::validate_node_name(node)?;
    let (body, guard) = bucket
        .get(&format!("nodes/{node}.json"))
        .await?
        .context("missing reservation owner")?;
    let wire: NodeLeaseWire = serde_json::from_slice(&body)?;
    ensure!(wire.node == node, "reservation owner mismatch");
    Ok((wire, guard))
}

pub(crate) async fn prepare(
    bucket: &Bucket,
    profile: &Profile,
    node: &str,
    generation: &str,
    log: &mut NodeLogWire,
) -> Result<()> {
    let (wire, guard) = root(bucket, node).await?;
    ensure!(
        wire.generation == generation
            && wire.lineage == profile.policy.nodes[node].disk
            && wire.profile.as_ref() == Some(&profile.digest)
            && wire.log.as_ref().is_none_or(|old| old.epoch < log.epoch),
        "stale protected open"
    );
    let targets = log
        .ensemble
        .iter()
        .map(|name| {
            Ok((
                name.clone(),
                profile
                    .policy
                    .nodes
                    .get(name)
                    .context("unknown target")?
                    .disk
                    .clone(),
            ))
        })
        .collect::<Result<_>>()?;
    let request = Reservation::make(&wire, log.epoch, guard, targets)?;
    // The next renewal of the owner's lease ends this reservation, so the
    // targets do not wait for each other. Take every answer: a grant that is
    // dropped can still land.
    let targets = request.binding.targets.keys();
    let grants = targets.map(|target| Registry::grant(bucket, target, &profile.digest, &request));
    for granted in futures_util::future::join_all(grants).await {
        granted?;
    }
    log.binding = Some(request.binding);
    Ok(())
}

/// Only an exact predecessor CAS can install a new binding. After a lost
/// reply a fresh direct read can recognize an already installed binding.
/// A different guard otherwise cancels the proposal, even for this writer.
pub(crate) async fn predecessor(
    bucket: &Bucket,
    node: &str,
    generation: &str,
    token: &str,
    log: &NodeLogWire,
) -> Result<Option<Option<NodeLogWire>>> {
    let binding = log.binding.as_ref().context("unreserved protected log")?;
    if token == binding.guard && log.state == "open" && !log.may_have_fleet_acks {
        return Ok(None);
    }
    let (wire, current) = root(bucket, node).await?;
    ensure!(
        wire.generation == generation && current == token,
        "owner guard changed"
    );
    let bound = wire.log.as_ref().is_some_and(|old| {
        old.binding.as_ref() == Some(binding)
            && old.epoch == log.epoch
            && old.ensemble == log.ensemble
            && old.state == "open"
    });
    match model::publication(false, bound) {
        Publication::Renew => Ok(None),
        _ => Ok(Some(wire.log)),
    }
}

pub(crate) async fn verify(bucket: &Bucket, wire: &NodeLeaseWire) -> Result<()> {
    let Some(log) = wire.log.as_ref() else {
        return Ok(());
    };
    let Some(policy) = wire.profile.as_deref() else {
        ensure!(log.binding.is_none(), "unscoped reservation");
        return Ok(());
    };
    let binding = log
        .binding
        .as_ref()
        .context("missing protected log binding")?;
    ensure!(
        binding.targets.keys().eq(log.ensemble.iter()),
        "ensemble binding mismatch"
    );
    let request = Reservation::make(
        wire,
        log.epoch,
        binding.guard.clone(),
        binding.targets.clone(),
    )?;
    ensure!(request.binding == *binding, "invalid reservation identity");
    if log.state != "sealed" {
        // A follower checks this with every append, while the leader waits.
        let targets = binding.targets.iter();
        let reads = targets.map(|(target, disk)| Registry::read(bucket, target, disk, policy));
        for (state, _) in futures_util::future::try_join_all(reads).await? {
            ensure!(
                state.incoming.get(&binding.intent) == Some(&request),
                "missing incoming reservation"
            );
        }
    }
    Ok(())
}
