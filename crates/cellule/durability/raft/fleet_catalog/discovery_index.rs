// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A discovery incarnation has no effect on the engine boot, capacity or votes.
//! Only the owner of the exact boot key can issue a conditional successor.
use super::*;
use crate::{
    peer_probe::PeerProbeSigner,
    raft::{discovery::Advertisement, fleet_stop::BootBinding},
};
use cellule_logic::consensus::NodeId;
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    hash::{DefaultHasher, Hasher},
    num::NonZeroU64,
};

pub(super) const PREFIX: &str = "discovery/";
const KIND: u8 = 190;

// Protocol-stable assignment, independent of labels, boot order, endpoints
// and the local hash used by Rows. A node can never move on peer churn.
pub(super) fn partition(count: NonZeroU16, id: NodeId) -> u16 {
    if count == NonZeroU16::MIN {
        return 0;
    }
    let [a, b, c, d, e, f, g, h, ..] = hash(&id.bytes());
    (u64::from_be_bytes([a, b, c, d, e, f, g, h]) % u64::from(count.get())) as u16
}

/// This is a projection of one verified node array. Positions are safe to
/// reuse only while the array, transport eligibility and live leaf pins
/// are unchanged. A generation-only renewal reads the new signed row.
#[derive(Debug, Default)]
pub(super) struct Partitions(std::sync::OnceLock<Option<BTreeMap<u16, Vec<usize>>>>);

impl FleetTrustSnapshot {
    // Enforce leaf uniqueness across all partitions. A duplicate disables
    // gossip, while the independent Raft trust poll remains available.
    pub(crate) fn discovery_members(
        &self,
        partition: u16,
    ) -> Result<impl Iterator<Item = &FleetHostAuthorization>> {
        let by_partition = self
            .partitions
            .0
            .get_or_init(|| {
                let mut leaves = std::collections::BTreeSet::new();
                let mut members = BTreeMap::<u16, Vec<usize>>::new();
                for (i, host) in self.nodes().iter().enumerate() {
                    if !host.permits_transport() {
                        continue;
                    }
                    let Some((_, ad)) = self.discovery.for_host(host) else {
                        continue;
                    };
                    if self.revoked(ad.certificate) {
                        continue;
                    }
                    if !leaves.insert(ad.certificate) {
                        return None;
                    }
                    members
                        .entry(host.discovery_partition())
                        .or_default()
                        .push(i);
                }
                Some(members)
            })
            .as_ref()
            .ok_or(FleetCatalogError::Corrupt("shared discovery leaf"))?;
        Ok(by_partition
            .get(&partition)
            .into_iter()
            .flatten()
            .map(|&i| &self.nodes()[i]))
    }

    pub(super) fn refresh_partitions(&mut self, old: &Self) {
        if self.same_discovery(old) {
            return;
        }
        let pins_unchanged = self.renewed_since(old).is_some_and(|ids| {
            ids.iter().all(|&id| {
                self.node(id).is_some_and(|h| {
                    self.discovery.for_host(h).map(|(_, ad)| ad.certificate)
                        == old.discovery.for_host(h).map(|(_, ad)| ad.certificate)
                })
            })
        });
        if !pins_unchanged {
            self.partitions = Arc::default();
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Successor {
    boot: BootBinding,
    revision: u64,
    generation: NonZeroU64,
    advertisement: Advertisement,
    floor: Option<TrustStage>,
}

#[derive(Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Signed {
    next: Successor,
    signature: Vec<u8>,
}

impl FleetCatalog {
    /// A verified boot or signed rotation reserves the leaf for this node
    /// under the same publishing CAS. Check before reserving a request ID.
    /// Reissuing, rebooting or retiring never frees the old leaf for others.
    pub(super) async fn reserve_discovery_leaves(
        &self,
        head: &mut Head,
        mutation: &FleetMutation,
        authority: resources::Authority,
    ) -> Result<()> {
        for change in &mutation.changes {
            let Some(value) = change.value.as_deref() else {
                continue;
            };
            let (node, ad) = match change.table {
                FleetTable::Nodes => {
                    let record: nodes::NodeRecord = decode(nodes::NODE_KIND, value, 4096)?;
                    record.validate(&self.inner)?;
                    let Some(ad) = record.boot.and_then(|b| b.discovery) else {
                        continue;
                    };
                    if change.key != hex::encode(record.node) {
                        return Err(FleetCatalogError::Conflict);
                    }
                    (record.node, ad)
                }
                FleetTable::Operations
                    if change.key.starts_with(PREFIX)
                        && authority == resources::Authority::Discovery =>
                {
                    let row: Signed = decode(KIND, value, 4096)?;
                    (row.next.boot.node, row.next.advertisement)
                }
                _ => continue,
            };
            let key = hex::encode(ad.certificate);
            match self.inner.lookup(head.discovery_pins, &key).await? {
                Some(owner) if owner.as_slice() == node => (),
                Some(_) => return Err(FleetCatalogError::Conflict),
                None => {
                    head.discovery_pins = self
                        .inner
                        .update(head.discovery_pins, &key, Some(node.to_vec()), 0)
                        .await?;
                }
            }
        }
        Ok(())
    }
}

impl Signed {
    fn verify(&self) -> Result<()> {
        let invalid = || FleetCatalogError::Corrupt("discovery signature");
        let mut message = b"cellule-foca-renewal-1\0".to_vec();
        message.extend_from_slice(&hash(&encode(KIND, &self.next, 4096)?));
        let signature =
            ed25519_dalek::Signature::from_slice(&self.signature).map_err(|_| invalid())?;
        ed25519_dalek::VerifyingKey::from_bytes(&self.next.boot.join_key)
            .and_then(|key| key.verify_strict(&message, &signature))
            .map_err(|_| invalid())
    }
}

#[derive(Clone, Debug)]
pub(super) struct Index {
    root: Option<[u8; 32]>,
    rows: Arc<Rows>,
    delta: Option<Arc<Delta>>,
}

// A trust reader publishes immutable views. Copy just the affected buckets
// when a signed generation changes. This is local structural sharing only.
// The catalog radix path and verification of each changed row are unchanged.
const BUCKETS: usize = 64;

type BucketRows = BTreeMap<NodeId, Arc<Signed>>;

#[derive(Clone, Debug)]
struct Rows([Arc<BucketRows>; BUCKETS]);

impl Default for Rows {
    fn default() -> Self {
        let empty = Arc::new(BucketRows::new());
        Self(std::array::from_fn(|_| empty.clone()))
    }
}

impl Rows {
    fn slot(id: NodeId) -> usize {
        let mut hash = DefaultHasher::new();
        hash.write(&id.bytes());
        hash.finish() as usize % BUCKETS
    }

    fn get(&self, id: &NodeId) -> Option<&Arc<Signed>> {
        self.0[Self::slot(*id)].get(id)
    }

    fn edit(&mut self, id: NodeId) -> &mut BucketRows {
        Arc::make_mut(&mut self.0[Self::slot(id)])
    }

    // Compare the actual retained pages, even when a watch consumer
    // skipped revisions or the catalog reader fell back to a full scan.
    fn changed_since<'a>(
        &'a self,
        previous: &'a Self,
    ) -> impl Iterator<Item = (&'a NodeId, &'a Arc<Signed>)> {
        self.0
            .iter()
            .zip(&previous.0)
            .filter(|(current, old)| !Arc::ptr_eq(current, old))
            .flat_map(|(_, old)| old.iter())
    }
}

#[derive(Debug)]
struct Delta {
    from: Option<[u8; 32]>,
    changed: Vec<NodeId>,
}

pub(super) fn apply_floor(head: &mut Head, change: &FleetChange) -> Result<()> {
    let row: Signed = decode(
        KIND,
        change.value.as_deref().ok_or(FleetCatalogError::Conflict)?,
        4096,
    )?;
    match (&mut head.trust_rollout, row.next.floor) {
        (Some(policy), Some(floor)) if floor >= policy.floor => policy.advance_floor(floor),
        (None, None) => (),
        _ => return Err(FleetCatalogError::Conflict),
    }
    Ok(())
}

impl Index {
    pub(super) fn for_host(
        &self,
        host: &FleetHostAuthorization,
    ) -> Option<(NonZeroU64, Advertisement)> {
        self.rows
            .get(&host.node())
            .map(|r| (r.next.generation, r.next.advertisement))
            .or_else(|| host.discovery().map(|ad| (NonZeroU64::MIN, ad)))
    }

    pub(super) async fn load(
        catalog: &FleetCatalog,
        cut: &FleetSnapshot,
        nodes: &[FleetHostAuthorization],
        previous: Option<&FleetTrustSnapshot>,
        changed_bindings: Option<&[NodeId]>,
    ) -> Result<Self> {
        let root = cut.head.discovery;
        let same_roster = previous.is_some_and(|p| std::ptr::eq(p.nodes(), nodes));
        let old = previous.filter(|_| same_roster).map(|p| &p.discovery);
        if let Some(index) = old.filter(|o| o.root == root) {
            return Ok(index.clone());
        }
        let mut delta = if let Some(old) = old {
            crate::raft::coordination_index::Index::new(catalog.inner.as_ref())
                .append_delta(old.root, root, 64)
                .await?
        } else {
            None
        };
        let mut rows = old
            .filter(|_| delta.is_some())
            .map(|o| o.rows.as_ref().clone())
            .unwrap_or_default();
        // Unchanged discovery index with a changing roster. A prior boot
        // can become ineligible, and a previously filtered row may reappear.
        // Re-read exactly those keys, bounded as for the index delta above.
        if let (Some(prior), Some(affected)) = (
            previous.filter(|p| p.discovery.root == root && root.is_some()),
            changed_bindings,
        ) {
            if affected.is_empty() {
                return Ok(prior.discovery.clone());
            }
            rows = prior.discovery.rows.as_ref().clone();
            let mut entries = Vec::new();
            for id in affected {
                rows.edit(*id).remove(id);
                let Ok(i) = nodes.binary_search_by_key(id, |h| h.node()) else {
                    // trust_roster has already checked the terminal claim.
                    continue;
                };
                let host = &nodes[i];
                if host.permits_transport() && host.discovery().is_some() {
                    let key = format!("{PREFIX}{}", hex::encode(host.node().bytes()));
                    if let Some(value) = catalog.inner.lookup(root, &key).await? {
                        entries.push(crate::raft::coordination_index::IndexEntry { key, value });
                    }
                }
            }
            delta = Some(entries);
        }
        let incremental = delta.is_some();
        let mut changed = Vec::new();
        let mut cursor = None;
        let mut count = 0;
        while root.is_some() {
            let page = if let Some(entries) = delta.take() {
                FleetPage {
                    entries,
                    next: None,
                }
            } else {
                catalog.inner.scan(root, cursor.as_ref(), 64).await?
            };
            count += page.entries.len();
            if count > cellule_logic::raft_fleet::MAX_FLEET_NODES {
                return Err(FleetCatalogError::Limit);
            }
            for entry in page.entries {
                let signed: Signed = decode(KIND, &entry.value, 4096)?;
                let next = &signed.next;
                let id = NodeId::new(next.boot.node)
                    .map_err(|_| FleetCatalogError::Corrupt("discovery node"))?;
                let host = &nodes[nodes
                    .binary_search_by_key(&id, |h| h.node())
                    .map_err(|_| FleetCatalogError::Conflict)?];
                if entry.key != format!("{PREFIX}{}", hex::encode(id.bytes()))
                    || next.revision >= cut.revision()
                    || next.generation.get() < 2
                    || !next.advertisement.valid()
                {
                    return Err(FleetCatalogError::Corrupt("discovery successor"));
                }
                // A boot supersedes every row belonging to the previous boot.
                if !host.permits_transport()
                    || host.discovery().is_none()
                    || host.boot_binding()? != next.boot
                {
                    if incremental && same_roster {
                        return Err(FleetCatalogError::Conflict);
                    }
                    continue;
                }
                // A roster change rechecks every boot binding above. Reuse
                // verification only for the exact payload AND signature.
                let verified = match previous.and_then(|p| p.discovery.rows.get(&id)) {
                    Some(prior) if **prior == signed => prior.clone(),
                    _ => {
                        signed.verify()?;
                        Arc::new(signed)
                    }
                };
                if incremental && same_roster {
                    changed.push(id);
                }
                if rows.edit(id).insert(id, verified).is_some() && !incremental {
                    return Err(FleetCatalogError::Corrupt("duplicate discovery node"));
                }
            }
            let Some(next) = page.next else { break };
            cursor = Some(next);
        }
        Ok(Self {
            root,
            rows: Arc::new(rows),
            delta: old.filter(|_| incremental).map(|prior| {
                Arc::new(Delta {
                    from: prior.root,
                    changed,
                })
            }),
        })
    }
}

impl FleetTrustSnapshot {
    #[cfg(test)]
    pub(in crate::raft) fn copied_discovery_buckets(&self, old: &Self) -> usize {
        self.discovery
            .rows
            .0
            .iter()
            .zip(&old.discovery.rows.0)
            .filter(|(a, b)| !Arc::ptr_eq(a, b))
            .count()
    }

    pub(crate) fn same_discovery(&self, other: &Self) -> bool {
        self.services.root == other.services.root
            && std::ptr::eq(self.nodes(), other.nodes())
            && self.discovery.root == other.discovery.root
            && self.same_denials(other)
    }

    // A watch receiver can skip revisions. Never apply a patch against
    // a different base, or across a changed roster or revocation policy.
    pub(crate) fn renewed_since(&self, prior: &Self) -> Option<&[NodeId]> {
        let delta = self.discovery.delta.as_ref()?;
        (std::ptr::eq(self.nodes(), prior.nodes())
            && self.same_denials(prior)
            && delta.from == prior.discovery.root)
            .then_some(delta.changed.as_slice())
    }

    // A node-table patch is valid only if the generation and denial
    // indexes did not also move. Rebuild on mixed or skipped changes.
    pub(crate) fn discovery_changes_since(&self, prior: &Self) -> Option<&[NodeId]> {
        if self.services.root != prior.services.root {
            return None;
        }
        self.renewed_since(prior).or_else(|| {
            if self.discovery.root == prior.discovery.root && self.same_denials(prior) {
                self.changed_bindings(prior)
            } else {
                None
            }
        })
    }

    pub(crate) fn discovery_for(
        &self,
        host: &FleetHostAuthorization,
    ) -> Option<(NonZeroU64, Advertisement)> {
        let current = self.node(host.node())?;
        if !std::ptr::eq(current, host) && current.record.boot != host.record.boot {
            return None;
        }
        self.discovery.for_host(current)
    }

    pub(super) fn check_discovery_successor(&self, previous: &Self) -> Result<()> {
        if self.same_discovery(previous) {
            return Ok(());
        }
        for (id, old) in self.discovery.rows.changed_since(&previous.discovery.rows) {
            let successor = self.discovery.rows.get(id);
            if successor.is_some_and(|row| Arc::ptr_eq(row, old)) {
                continue;
            }
            let old = &old.next;
            let Some(host) = self.node(*id) else {
                if successor.is_none()
                    && self
                        .changed_bindings(previous)
                        .is_some_and(|ids| ids.contains(id))
                {
                    continue;
                }
                return Err(FleetCatalogError::Conflict);
            };
            if host.permits_transport()
                && host.discovery().is_some()
                && host.boot_binding()? == old.boot
            {
                let next = &successor.ok_or(FleetCatalogError::Conflict)?.next;
                if next.generation < old.generation
                    || next.generation == old.generation && old != next
                {
                    return Err(FleetCatalogError::Conflict);
                }
            }
        }
        Ok(())
    }
}

impl FleetTrustReader {
    pub(crate) async fn advance_discovery(
        &self,
        trust: &FleetTrustSnapshot,
        advertisement: Advertisement,
        signer: &PeerProbeSigner,
        stopped: impl Fn() -> bool,
        timeout: Duration,
    ) -> Result<u64> {
        let owner = &self.authorization;
        let catalog = &owner.catalog;
        let local = trust
            .node(owner.node())
            .ok_or(FleetCatalogError::Conflict)?;
        owner.require_running_successor(local)?;
        let boot = local.boot_binding()?;
        let (previous, original) = trust
            .discovery_for(local)
            .ok_or(FleetCatalogError::Conflict)?;
        if !local.permits_transport()
            || !local.state().permits_boot()
            || boot.catalog != catalog.birth_owner()?.catalog
            || boot.join_key != signer.public_key_bytes()
            || !advertisement.valid()
            || trust.revoked(advertisement.certificate)
            || advertisement.address != original.address
        {
            return Err(FleetCatalogError::Conflict);
        }
        let next = Successor {
            floor: trust.successor_floor(owner.node(), original, advertisement)?,
            boot,
            revision: trust.revision(),
            generation: previous.checked_add(1).ok_or(FleetCatalogError::Limit)?,
            advertisement,
        };
        let digest = hash(&encode(KIND, &next, 4096)?);
        let signed = Signed {
            next,
            signature: signer.discovery_signature(digest).to_vec(),
        };
        signed.verify()?;
        let mutation = FleetMutation {
            id: digest[..16]
                .try_into()
                .map_err(|_| FleetCatalogError::Limit)?,
            operation: signed.next.boot.boot,
            expected_revision: trust.revision(),
            principal: "foca".into(),
            changes: vec![FleetChange {
                table: FleetTable::Operations,
                key: format!("{PREFIX}{}", hex::encode(owner.node().bytes())),
                value: Some(encode(KIND, &signed, 4096)?),
            }],
        };
        mutation.validate()?;
        catalog
            .run(timeout, async {
                let cut = catalog.inner.current().await?;
                if stopped() || cut.head.disruption.is_some() {
                    return Err(FleetCatalogError::Conflict);
                }
                if cut.revision() == trust.revision() {
                    // The complete verified roster above already proves this
                    // boot at this exact head. An independent writer should
                    // not fetch every node again to authorize a single CAS.
                    if hash(&encode(HEAD_KIND, &cut.head, ROOT_LIMIT)?) != trust.root_digest {
                        return Err(FleetCatalogError::Conflict);
                    }
                }
                // With a stale expected revision the commit path can only
                // return an exact journal hit. Avoid a cold roster scan per
                // losing writer after a synchronized rejoin.
                let result = catalog
                    .commit_with_disruption(
                        &cut,
                        &mutation,
                        None,
                        resources::Authority::Discovery,
                        || {
                            if stopped() {
                                Err(FleetCatalogError::Conflict)
                            } else {
                                Ok(())
                            }
                        },
                    )
                    .await?;
                if cut.revision() != trust.revision() {
                    let host = catalog.host_from(&result.snapshot, owner.node()).await?;
                    if !host.permits_transport() || host.boot_binding()? != signed.next.boot {
                        return Err(FleetCatalogError::Conflict);
                    }
                }
                Ok(result.applied_revision)
            })
            .await
    }
}
