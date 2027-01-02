// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Independently splittable publication pages. A page never
//! extends a lease. A reader proves the exact row and lease again at use.
use super::*;
use ed25519_dalek::{Signature, VerifyingKey};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub(super) const SHARDS: usize = 8;
const ROWS: usize = 64;
const BYTES: usize = 64 * 1024;

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
pub(super) struct Process {
    pub(super) node: String,
    generation: String,
    lineage: String,
    profile: Option<String>,
    address: String,
}

#[derive(Clone, Copy)]
pub(super) struct Deadline {
    wall: u64,
    mono: u64,
}

impl Deadline {
    pub(super) fn check(&self) -> Result<()> {
        ensure!(
            ownership_store::now_ms() < self.wall && asyncrt::mono_ms() < self.mono,
            "Fleet service lease expired"
        );
        Ok(())
    }
}

impl Process {
    fn from_lease(lease: &ownership_store::NodeLeaseWire) -> Result<Self> {
        crate::machine::validate_node_name(&lease.node)?;
        ensure!(
            lease.peer_protocol == crate::peer_auth::PROTOCOL_VERSION
                && lease.load.draining != Some(true)
                && lease.generation == lease.probe_public_key
                && lease.generation.len() == 64
                && lease.addr.trim() == lease.addr
                && crate::startup::parse_advertise(&lease.addr).is_ok(),
            "invalid Fleet service lease"
        );
        Ok(Self {
            node: lease.node.clone(),
            generation: lease.generation.clone(),
            lineage: lease.lineage.clone(),
            profile: lease.profile.clone(),
            address: lease.addr.clone(),
        })
    }

    pub(super) fn for_node(app: &AppHandle) -> Result<Self> {
        let process = Self::local()?;
        ensure!(
            process.node == app.peer_auth.source() && process.address == app.advertise,
            "Fleet service local identity changed"
        );
        Ok(process)
    }

    fn local() -> Result<Self> {
        let bytes = ownership_store::live_lease().context("Fleet service lease absent")?;
        let lease: ownership_store::NodeLeaseWire = serde_json::from_slice(&bytes)?;
        let process = Self::from_lease(&lease)?;
        ensure!(
            process.generation == asyncrt::services().peer_probe_signer()?.public_key_hex(),
            "Fleet service signer changed"
        );
        Ok(process)
    }

    pub(super) fn live(&self) -> Result<()> {
        ensure!(*self == Self::local()?, "Fleet service process changed");
        Ok(())
    }

    async fn lease(&self, bucket: &Bucket) -> Result<Option<ownership_store::NodeLeaseWire>> {
        crate::machine::validate_node_name(&self.node)?;
        bucket
            .get_bounded(&format!("nodes/{}.json", self.node), BYTES)
            .await?
            .map(|(bytes, _)| serde_json::from_slice(&bytes).map_err(Into::into))
            .transpose()
    }

    async fn obsolete(&self, bucket: &Bucket) -> Result<bool> {
        let Some(lease) = self.lease(bucket).await? else {
            return Ok(true);
        };
        ensure!(lease.node == self.node, "incorrect Fleet lease key");
        Ok(lease.generation != self.generation || lease.expires_ms <= ownership_store::now_ms())
    }

    pub(super) async fn verify(&self, bucket: &Bucket) -> Result<Deadline> {
        let mono = asyncrt::mono_ms();
        let wall = ownership_store::now_ms();
        let lease = self
            .lease(bucket)
            .await?
            .context("missing Fleet service lease")?;
        ensure!(
            *self == Self::from_lease(&lease)?,
            "superseded Fleet service lease"
        );
        let deadline = Deadline {
            wall: lease.expires_ms,
            mono: mono.saturating_add(lease.expires_ms.saturating_sub(wall)),
        };
        deadline.check()?;
        Ok(deadline)
    }

    pub(super) fn authenticate(&self, proof: &impl Serialize, signature: &[u8]) -> Result<()> {
        let mut key = [0; 32];
        hex::decode_to_slice(&self.generation, &mut key)?;
        let mut payload = b"cellule-fleet-worker-1\0".to_vec();
        payload.extend_from_slice(&digest(proof)?);
        VerifyingKey::from_bytes(&key)?
            .verify_strict(&payload, &Signature::from_slice(signature)?)?;
        Ok(())
    }
}

fn digest(value: &impl Serialize) -> Result<Pin> {
    Ok(Sha256::digest(serde_json::to_vec(value)?).into())
}

pub(super) fn sign(value: &impl Serialize) -> Result<[u8; 64]> {
    Ok(asyncrt::services()
        .peer_probe_signer()?
        .service_signature(digest(value)?))
}

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
pub(super) struct Endpoint {
    pub scope: Pin,
    pub instance: String,
    pub process: Process,
    pub deployment: u64,
    pub address: SocketAddr,
    pub name: String,
    pub leaf: Pin,
    pub expires_ms: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
pub(super) struct Row {
    pub endpoint: Endpoint,
    nonce: [u8; 16],
    signature: String,
}

impl Endpoint {
    pub(super) fn unexpired(&self) -> bool {
        self.expires_ms
            .is_none_or(|deadline| ownership_store::now_ms() < deadline)
    }

    fn route(&self) -> usize {
        let hash = Sha256::new()
            .chain_update(self.process.node.as_bytes())
            .chain_update([0])
            .chain_update(self.instance.as_bytes())
            .finalize();
        usize::from(u16::from_le_bytes([hash[0], hash[1]]))
    }

    fn same_slot(&self, other: &Self) -> bool {
        self.process.node == other.process.node && self.instance == other.instance
    }

    pub(super) fn issue(&self) -> Result<Row> {
        use rand::RngCore;
        let mut nonce = [0; 16];
        asyncrt::rng("fleet-service-publication").fill_bytes(&mut nonce);
        Ok(Row {
            endpoint: self.clone(),
            nonce,
            signature: hex::encode(sign(&("publish", self, nonce))?),
        })
    }
}

impl Row {
    pub(super) fn routing_key(&self) -> Pin {
        Sha256::new()
            .chain_update(self.endpoint.process.node.as_bytes())
            .chain_update(self.nonce)
            .finalize()
            .into()
    }

    pub(super) fn authenticate(&self) -> Result<()> {
        self.endpoint.process.authenticate(
            &("publish", &self.endpoint, self.nonce),
            &hex::decode(&self.signature)?,
        )
    }

    pub(super) async fn confirm(&self, bucket: &Bucket) -> Result<Deadline> {
        let end = &self.endpoint;
        ensure!(end.unexpired(), "expired Fleet workload");
        let (_, page, _) = locate(bucket, end.scope, end.route(), false).await?;
        ensure!(page.contains(self), "Fleet instance withdrawn or replaced");
        self.authenticate()?;
        end.process.verify(bucket).await
    }
}

// Each split consumes one more low bit of the stable slot hash. Branches
// never collapse. This keeps the path valid across concurrent withdrawals.
pub(super) const MAX_DEPTH: usize = 10;
const LEAF_BYTES: usize = BYTES - 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Partition {
    prefix: usize,
    depth: usize,
}

impl Partition {
    fn root(route: usize) -> Self {
        Self {
            prefix: route % SHARDS,
            depth: 0,
        }
    }

    fn child(self, right: bool) -> Self {
        Self {
            prefix: self.prefix + (usize::from(right) * (SHARDS << self.depth)),
            depth: self.depth + 1,
        }
    }

    fn key(self, scope: Pin) -> String {
        let base = format!(
            "fleet/services-v1/{}/{:02x}",
            hex::encode(scope),
            self.prefix
        );
        if self.depth == 0 {
            format!("{base}.json")
        } else {
            format!("{base}-{}.json", self.depth)
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Page {
    Leaf(Vec<Row>),
    Frozen { split: Vec<Row> },
    Branch { branch: bool },
}

async fn read(bucket: &Bucket, scope: Pin, part: Partition) -> Result<(Page, Option<String>)> {
    let Some((bytes, token)) = bucket.get_bounded(&part.key(scope), BYTES).await? else {
        ensure!(part.depth == 0, "missing Fleet service child");
        return Ok((Page::Leaf(vec![]), None));
    };
    let page: Page = serde_json::from_slice(&bytes)?;
    let rows = match &page {
        Page::Leaf(rows) => rows,
        Page::Frozen { split } if part.depth < MAX_DEPTH => split,
        Page::Branch { branch: true } if part.depth < MAX_DEPTH => return Ok((page, Some(token))),
        _ => anyhow::bail!("invalid Fleet partition depth or marker"),
    };
    let mut seen = BTreeSet::new();
    ensure!(
        rows.len() <= ROWS
            && rows.iter().all(|r| r.endpoint.scope == scope
                && r.endpoint.route() % (SHARDS << part.depth) == part.prefix
                && seen.insert((&r.endpoint.process.node, &r.endpoint.instance))),
        "invalid Fleet service page"
    );
    Ok((page, Some(token)))
}

// The freeze CAS is the only writer election. Until both children exist
// readers use the frozen rows. Any later writer can finish an interrupted
// split. Even a delayed helper can only create, never overwrite, a child.
async fn finish_split(
    bucket: &Bucket,
    scope: Pin,
    part: Partition,
    rows: &[Row],
    token: &str,
) -> Result<()> {
    for right in [false, true] {
        let child = part.child(right);
        let subset: Vec<_> = rows
            .iter()
            .filter(|r| (r.endpoint.route() & (SHARDS << part.depth) != 0) == right)
            .collect();
        bucket
            .put_cas(&child.key(scope), serde_json::to_vec(&subset)?, None)
            .await?;
    }
    bucket
        .put_cas(
            &part.key(scope),
            serde_json::to_vec(&Page::Branch { branch: true })?,
            Some(token),
        )
        .await?;
    Ok(())
}

async fn locate(
    bucket: &Bucket,
    scope: Pin,
    route: usize,
    write: bool,
) -> Result<(Partition, Vec<Row>, Option<String>)> {
    let mut part = Partition::root(route);
    loop {
        let (page, token) = read(bucket, scope, part).await?;
        match page {
            Page::Leaf(rows) => return Ok((part, rows, token)),
            Page::Frozen { split } if !write => return Ok((part, split, token)),
            Page::Frozen { split } => {
                finish_split(
                    bucket,
                    scope,
                    part,
                    &split,
                    token.as_deref().context("missing freeze revision")?,
                )
                .await?
            }
            Page::Branch { .. } => {}
        }
        part = part.child(route & (SHARDS << part.depth) != 0);
    }
}

impl Directory {
    pub(super) async fn change(&self, row: &Row, publish: bool) -> Result<()> {
        let end = &row.endpoint;
        for _ in 0..8 + MAX_DEPTH {
            let (part, mut page, token) =
                locate(&self.bucket, end.scope, end.route(), true).await?;
            let path = part.key(end.scope);
            if publish {
                self.check()?;
                self.local.verify(&self.bucket).await?;
                if page.contains(row) {
                    return Ok(());
                }
                let original = page.clone();
                page.retain(|r| !r.endpoint.same_slot(end));
                page.push(row.clone());
                if page.len() > ROWS || serde_json::to_vec(&page)?.len() > LEAF_BYTES {
                    // Check each process at most once under pressure.
                    let mut stale = BTreeMap::new();
                    let mut i = 0;
                    while i + 1 < page.len() {
                        let p = &page[i].endpoint.process;
                        let key = (p.node.clone(), p.generation.clone());
                        let obsolete = match stale.get(&key) {
                            Some(&expired) => expired,
                            None => {
                                let expired = p.obsolete(&self.bucket).await?;
                                stale.insert(key, expired);
                                expired
                            }
                        };
                        if obsolete {
                            page.remove(i);
                            if page.len() <= ROWS && serde_json::to_vec(&page)?.len() <= LEAF_BYTES
                            {
                                break;
                            }
                        } else {
                            i += 1
                        }
                    }
                    self.local.verify(&self.bucket).await?;
                    if page.len() > ROWS || serde_json::to_vec(&page)?.len() > LEAF_BYTES {
                        ensure!(
                            part.depth < self.split_depth,
                            "Fleet service partition full"
                        );
                        let bytes = serde_json::to_vec(&Page::Frozen { split: original })?;
                        ensure!(bytes.len() <= BYTES, "Fleet service split byte limit");
                        self.bucket.put_cas(&path, bytes, token.as_deref()).await?;
                        continue;
                    }
                }
            } else {
                if !page.contains(row) {
                    return Ok(());
                }
                page.retain(|r| r != row);
            }
            let bytes = serde_json::to_vec(&page)?;
            ensure!(
                bytes.len() <= LEAF_BYTES,
                "Fleet service partition byte limit"
            );
            match self.bucket.put_cas(&path, bytes, token.as_deref()).await {
                Ok(Some(_)) => return Ok(()),
                Ok(None) => continue,
                Err(error) => {
                    let (_, actual, _) =
                        locate(&self.bucket, end.scope, end.route(), false).await?;
                    if actual.contains(row) == publish {
                        return Ok(());
                    }
                    return Err(error.context("Fleet service publication unconfirmed"));
                }
            }
        }
        anyhow::bail!("Fleet service publication contention")
    }
}

/// A negative observation changes order only. Keep every root in the
/// fallback scan, rotate the preferred set and give every root first turn
/// within SHARDS squared calls, even if it was empty during a scale-in.
pub(super) fn root_order(turn: usize, empty: usize) -> [usize; SHARDS] {
    let mut order = std::array::from_fn(|i| turn.wrapping_add(i) % SHARDS);
    if empty == 0 {
        return order;
    }
    order.sort_by_key(|root| empty & (1 << root) != 0);
    let preferred = SHARDS - empty.count_ones() as usize;
    if preferred > 0 {
        order[..preferred].sort_unstable();
        order[..preferred].rotate_left(turn % preferred);
    }
    if turn.is_multiple_of(SHARDS) {
        let probe = (turn / SHARDS) % SHARDS;
        if let Some(i) = order.iter().position(|&root| root == probe) {
            order[..=i].rotate_right(1);
        }
    }
    order
}

// A separate queue per import keeps grants, scopes and TLS policy isolated.
// Every waiter still applies its own scan budget, rotation and router.
#[derive(Default)]
pub(super) struct Selection {
    pages: group::Reads<Partition, Page>,
    leases: group::Reads<Process, Deadline>,
}

impl Import {
    pub(super) async fn before_dial(
        &self,
        bucket: &Bucket,
        process: &Process,
        busy: bool,
    ) -> Result<Deadline> {
        let bucket = bucket.clone();
        let target = process.clone();
        let lease = self
            .selection
            .leases
            .observe(process.clone(), busy, async move {
                target.verify(&bucket).await
            })
            .await?;
        lease.check()?;
        Ok(lease)
    }

    // Explore siblings after scale-in removes the preferred leaf. A
    // deadline, page budget and separate dial budget limit negative lookups.
    pub(super) async fn page(
        &self,
        bucket: &Bucket,
        shard: usize,
        budget: &mut usize,
    ) -> Result<Vec<Row>> {
        let turn = self.offsets[shard].fetch_add(1, Ordering::Relaxed);
        let mut stack = vec![Partition::root(shard)];
        while let Some(part) = stack.pop() {
            if *budget == 0 {
                return Ok(vec![]);
            }
            *budget -= 1;
            let source = bucket.clone();
            let scope = self.scope;
            // Empty roots and deep split paths can require many page
            // reads. Give siblings one scheduling turn, no timer per page.
            let page = self
                .selection
                .pages
                .observe(part, false, async move {
                    Ok(read(&source, scope, part).await?.0)
                })
                .await?;
            let mut rows = match page {
                Page::Branch { .. } => {
                    let right = (turn >> part.depth) & 1 != 0;
                    stack.push(part.child(!right));
                    stack.push(part.child(right));
                    continue;
                }
                Page::Leaf(rows) | Page::Frozen { split: rows } => rows,
            };
            rows.retain(|r| r.endpoint.unexpired() && self.providers.candidate(&r.endpoint));
            if !rows.is_empty() {
                self.empty_roots.fetch_and(!(1 << shard), Ordering::Relaxed);
                let index = (turn >> part.depth) % rows.len();
                rows.rotate_left(index);
                return Ok(rows);
            }
        }
        // Only a complete scan can demote a root. Errors and exhausted
        // budgets provide no evidence of absence.
        self.empty_roots.fetch_or(1 << shard, Ordering::Relaxed);
        Ok(vec![])
    }
}

/// A watch retains only previously verified leaf content. A matching
/// revision saves payload reads and signatures, never the lease checks.
#[derive(Default)]
pub(crate) struct WatchCache {
    scope: Option<Pin>,
    leaves: BTreeMap<Partition, (String, Arc<Vec<Row>>)>,
}

impl Directory {
    pub(crate) async fn snapshot(
        &self,
        target: &str,
        cache: &mut WatchCache,
        partition: (u16, u16),
    ) -> Result<rpc::ServiceInstanceSnapshot> {
        self.check()?;
        let import = self
            .imports
            .get(target)
            .context("undeclared service dependency")?;
        if cache.scope != Some(import.scope) {
            cache.scope = Some(import.scope);
            cache.leaves.clear();
        }
        let (index, width) = (usize::from(partition.0), usize::from(partition.1));
        let mut snapshot = rpc::ServiceInstanceSnapshot::new();
        let mut pending: Vec<_> = (0..SHARDS).map(Partition::root).collect();
        let mut leases = BTreeMap::new();
        let mut count = 0;
        let mut visits = 0;
        while let Some(part) = pending.pop() {
            let modulus = width.min(SHARDS << part.depth);
            if part.prefix % modulus != index % modulus {
                continue;
            }
            visits += 1;
            ensure!(visits <= 256, FleetServiceDialError::Overloaded);
            let cached = if let Some((revision, rows)) = cache.leaves.get(&part) {
                self.bucket
                    .head(&part.key(import.scope))
                    .await?
                    .filter(|(_, token)| token == revision)
                    .map(|_| rows.clone())
            } else {
                None
            };
            let rows = if let Some(rows) = cached {
                rows
            } else {
                let (page, token) = read(&self.bucket, import.scope, part).await?;
                cache.leaves.remove(&part);
                let rows = match page {
                    Page::Branch { .. } => {
                        pending.push(part.child(true));
                        pending.push(part.child(false));
                        continue;
                    }
                    Page::Frozen { split: rows } | Page::Leaf(rows) => Arc::new(rows),
                };
                for row in rows.iter() {
                    row.authenticate()?;
                }
                if let Some(token) = token {
                    if cache.leaves.len() < 64 {
                        cache.leaves.insert(part, (token, rows.clone()));
                    }
                }
                rows
            };
            count += rows.len();
            ensure!(count <= 1024, FleetServiceDialError::Overloaded);
            for row in rows.iter() {
                let end = &row.endpoint;
                if end.route() % width != index
                    || !end.unexpired()
                    || !import.providers.candidate(end)
                {
                    continue;
                }
                let process = &end.process;
                if let Some(current) = leases.get(&process.node) {
                    if current != process {
                        continue;
                    }
                } else {
                    if process.obsolete(&self.bucket).await? {
                        continue;
                    }
                    process.verify(&self.bucket).await?;
                    leases.insert(process.node.clone(), process.clone());
                }
                snapshot.insert((process.node.clone(), end.instance.clone()), digest(row)?);
            }
        }
        self.check()?;
        Ok(snapshot)
    }
}

use crate::raft::discovery::FleetServiceDialError;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sparse_roots_keep_full_fallback_and_revisit_every_root() {
        for empty in 0..(1 << SHARDS) {
            let mut first = 0;
            for turn in 0..SHARDS * SHARDS {
                let mut order = root_order(turn, empty);
                first |= 1 << order[0];
                if empty != (1 << SHARDS) - 1 && !turn.is_multiple_of(SHARDS) {
                    assert_eq!(empty & (1 << order[0]), 0);
                }
                order.sort_unstable();
                assert_eq!(order, std::array::from_fn(|i| i));
            }
            assert_eq!(first, (1 << SHARDS) - 1);
        }
        assert_eq!(root_order(usize::MAX, 0)[0], SHARDS - 1);
    }
}
