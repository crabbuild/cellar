// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! An opt-in writer for listener-owned availability. A cohort shares one
//! CAS and one confirmation. The catalog remains the publication authority.
use super::{
    service_availability::{sample, Heartbeat, Receipt},
    *,
};
use crate::{
    asyncrt,
    raft::discovery::heartbeat::{FleetHeartbeatRoute, FRAME},
};
use cellule_logic::consensus::NodeId;
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use rand::RngCore;
use serde::Deserialize;
use std::{collections::BTreeSet, num::NonZeroU64};
use tokio::sync::oneshot;

const SHARDS: usize = 32;
const ROWS: usize = 64;
const BYTES: usize = 64 * 1024;
const SHARD: u8 = 197;
const REQUEST: u8 = 198;
const SUBMISSION: u8 = 199;

fn shard(node: NodeId) -> u8 {
    hash(&node.bytes())[0] % SHARDS as u8
}

pub(super) fn renewal_delay(node: NodeId, wall: u64, interval: u64) -> u64 {
    let offset = u64::from(shard(node)) * interval / SHARDS as u64;
    let delay = (offset + interval - wall % interval) % interval;
    if delay < interval / 2 {
        interval + delay
    } else {
        delay
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Grant {
    policy: NonZeroU64,
    shard: u8,
    publisher: [u8; 32],
}

impl Grant {
    pub(super) fn valid(&self, node: NodeId) -> bool {
        self.shard == shard(node)
            && VerifyingKey::from_bytes(&self.publisher).is_ok_and(|k| !k.is_weak())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Operation {
    policy: NonZeroU64,
    shard: u8,
    body: Heartbeat,
    predecessor: Option<String>,
}

impl Operation {
    // The canonical operation digest is both its idempotency key and the
    // next operation's predecessor. A retry cannot choose another payload.
    fn id(&self) -> Result<[u8; 32]> {
        Ok(hash(&encode(REQUEST, self, 2048)?))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Pulse {
    op: Operation,
    signature: String,
}

impl Pulse {
    fn verify(&self, endpoint: &FleetServiceEndpoint, grant: Grant) -> Result<()> {
        let bad = || FleetCatalogError::Conflict;
        if !self.op.body.matches(endpoint)
            || endpoint.batch != Some(grant)
            || self.op.policy != grant.policy
            || self.op.shard != grant.shard
        {
            return Err(bad());
        }
        let key = VerifyingKey::from_bytes(&grant.publisher).map_err(|_| bad())?;
        let bytes = hex::decode(&self.signature).map_err(|_| bad())?;
        let signature = Signature::from_slice(&bytes).map_err(|_| bad())?;
        key.verify_strict(&self.op.id()?, &signature)
            .map_err(|_| bad())
    }
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Row {
    pulse: Pulse,
    // None exactly on the version that first committed this operation.
    origin: Option<String>,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Batch {
    catalog: [u8; 32],
    policy: NonZeroU64,
    shard: u8,
    writer: NonZeroU64,
    owner: [u8; 16],
    revision: u64,
    rows: Vec<Row>,
}

fn valid_version(s: &str) -> bool {
    !s.is_empty() && s != "null" && s.len() <= 256
}

impl Batch {
    fn allows(&self, epoch: NonZeroU64, owner: [u8; 16]) -> bool {
        self.writer < epoch || (self.writer == epoch && self.owner == owner)
    }

    fn row(&self, id: NodeId) -> Option<&Row> {
        self.rows
            .iter()
            .find(|r| r.pulse.op.body.node == id.bytes())
    }

    fn validate(&self, catalog: [u8; 32], policy: NonZeroU64, index: u8) -> Result<()> {
        let bad = || FleetCatalogError::Corrupt("heartbeat batch");
        if self.catalog != catalog
            || self.policy != policy
            || self.shard != index
            || self.rows.len() > ROWS
            || self.revision == 0
            || self.owner == [0; 16]
        {
            return Err(bad());
        }
        let mut ids = BTreeSet::new();
        for row in &self.rows {
            let op = &row.pulse.op;
            let node = NodeId::new(op.body.node).map_err(|_| bad())?;
            if !ids.insert(node)
                || shard(node) != index
                || op.policy != policy
                || op.shard != index
                || op.body.catalog != catalog
                || !op.body.window().valid()
                || row.origin.as_deref().is_some_and(|v| !valid_version(v))
                || row.pulse.signature.len() != 128
                || (op.body.sequence == 1) != op.predecessor.is_none()
                || op.predecessor.as_deref().is_some_and(|p| p.len() != 64)
            {
                return Err(bad());
            }
        }
        Ok(())
    }
}

struct Committed {
    batch: Batch,
    token: String,
    version: String,
    modified: u64,
}

struct Pending {
    pulse: Pulse,
    grant: Grant,
    deadline: u64,
    reply: oneshot::Sender<Result<Receipt>>,
}

#[derive(Default)]
struct Lane {
    pending: parking_lot::Mutex<Vec<Pending>>,
    flush: Mutex<()>,
}

pub(super) struct Writer {
    route: Option<FleetHeartbeatRoute>,
    policy: NonZeroU64,
    epoch: NonZeroU64,
    owner: [u8; 16],
    lanes: [Lane; SHARDS],
}

impl FleetCatalog {
    /// Opt new listener registrations into a shared versioned S3 writer.
    /// Clone this handle for all publishers in one execution domain. Use
    /// a new policy only for fresh boots. A replacement writer must be
    /// provisioned with a strictly higher epoch by the fleet operator.
    /// Requires version retention and bounded clock offset. Readers always
    /// follow the publication, including unconfigured catalog clients.
    pub fn with_service_heartbeat_batches(
        &self,
        policy: NonZeroU64,
        epoch: NonZeroU64,
    ) -> Result<Self> {
        self.configure_batches(policy, epoch, None)
    }

    /// Publish signed operations to a provisioned writer, independently of
    /// Foca. The publisher verifies its exact receipt directly against S3.
    pub fn with_remote_heartbeat_batches(
        &self,
        policy: NonZeroU64,
        route: FleetHeartbeatRoute,
    ) -> Result<Self> {
        self.configure_batches(policy, NonZeroU64::MIN, Some(route))
    }

    fn configure_batches(
        &self,
        policy: NonZeroU64,
        epoch: NonZeroU64,
        route: Option<FleetHeartbeatRoute>,
    ) -> Result<Self> {
        if self.inner.bucket.backend() != crate::bucket::StorageBackend::S3 {
            return Err(FleetCatalogError::Invalid("versioned S3 required"));
        }
        let mut client = self.owned_client(self.service_domain());
        let mut owner = [0; 16];
        asyncrt::rng("service-batch-writer").fill_bytes(&mut owner);
        Arc::get_mut(&mut client.inner)
            .ok_or(FleetCatalogError::Conflict)?
            .service_batches = Some(Arc::new(Writer {
            route,
            policy,
            epoch,
            owner,
            lanes: std::array::from_fn(|_| Lane::default()),
        }));
        Ok(client)
    }

    pub(crate) fn heartbeat_signer(&self) -> Option<SigningKey> {
        self.inner.service_batches.as_ref()?;
        let mut seed = [0; 32];
        asyncrt::rng("service-heartbeat-key").fill_bytes(&mut seed);
        let key = SigningKey::from_bytes(&seed);
        seed.fill(0);
        Some(key)
    }

    pub(super) fn batch_grant(
        &self,
        node: NodeId,
        signer: Option<&SigningKey>,
    ) -> Result<Option<Grant>> {
        match (&self.inner.service_batches, signer) {
            (None, None) => Ok(None),
            (Some(w), Some(s)) => Ok(Some(Grant {
                policy: w.policy,
                shard: shard(node),
                publisher: s.verifying_key().to_bytes(),
            })),
            _ => Err(FleetCatalogError::Conflict),
        }
    }

    fn batch_key(&self, grant: Grant) -> String {
        self.inner.key(&format!(
            "availability-batches/{}/{}/{}",
            hex::encode(self.inner.incarnation),
            grant.policy,
            grant.shard
        ))
    }

    async fn read_batch(&self, grant: Grant, version: Option<&str>) -> Result<Option<Committed>> {
        let Some((bytes, token, modified, version)) = self
            .inner
            .bucket
            .get_bounded_revision(&self.batch_key(grant), BYTES, version)
            .await
            .map_err(FleetCatalogError::Storage)?
        else {
            return Ok(None);
        };
        let version = version
            .filter(|v| valid_version(v))
            .ok_or(FleetCatalogError::Refused(
                "versioned heartbeat storage required",
            ))?;
        let batch: Batch = decode(SHARD, &bytes, BYTES)?;
        batch.validate(self.catalog_id()?, grant.policy, grant.shard)?;
        let modified = u64::try_from(modified)
            .ok()
            .filter(|m| *m > 0)
            .ok_or(FleetCatalogError::Corrupt("heartbeat commit time"))?;
        Ok(Some(Committed {
            batch,
            token,
            version,
            modified,
        }))
    }

    async fn receipt(
        &self,
        current: &Committed,
        origin: &mut Option<Committed>,
        endpoint: &FleetServiceEndpoint,
        grant: Grant,
    ) -> Result<Option<Receipt>> {
        let Some(row) = current
            .batch
            .row(endpoint.node)
            .filter(|r| r.pulse.op.body.matches(endpoint))
        else {
            return Ok(None);
        };
        row.pulse.verify(endpoint, grant)?;
        let modified = if let Some(version) = row.origin.as_deref() {
            let missing = || FleetCatalogError::Corrupt("original heartbeat receipt");
            // A single writer turn may verify many rows carried from the
            // same immutable version. Never share a mutable read, or carry
            // an origin across batches. Each pulse still needs its own proof.
            if origin.as_ref().is_none_or(|previous| {
                previous.version != version
                    || previous.batch.catalog != current.batch.catalog
                    || previous.batch.shard != grant.shard
                    || previous.batch.policy != grant.policy
            }) {
                *origin = self.read_batch(grant, Some(version)).await?;
            }
            let original = origin.as_ref().ok_or_else(missing)?;
            let proof = original.batch.row(endpoint.node).ok_or_else(missing)?;
            if proof.origin.is_some()
                || proof.pulse != row.pulse
                || original.batch.revision >= current.batch.revision
            {
                return Err(missing());
            }
            original.modified
        } else {
            current.modified
        };
        Ok(Some(Receipt {
            body: row.pulse.op.body.clone(),
            token: hex::encode(row.pulse.op.id()?),
            modified,
        }))
    }

    pub(super) async fn batch_receipt(
        &self,
        endpoint: &FleetServiceEndpoint,
        grant: Grant,
    ) -> Result<Option<Receipt>> {
        let Some(current) = self.read_batch(grant, None).await? else {
            return Ok(None);
        };
        self.receipt(&current, &mut None, endpoint, grant).await
    }

    pub(super) async fn submit_heartbeat(
        &self,
        body: &Heartbeat,
        previous: Option<&str>,
        key: &SigningKey,
        deadline: u64,
    ) -> Result<Receipt> {
        let node = NodeId::new(body.node).map_err(|_| FleetCatalogError::Conflict)?;
        let grant = self
            .batch_grant(node, Some(key))?
            .ok_or(FleetCatalogError::Conflict)?;
        let op = Operation {
            policy: grant.policy,
            shard: grant.shard,
            body: body.clone(),
            predecessor: previous.map(str::to_owned),
        };
        let signature = hex::encode(key.sign(&op.id()?).to_bytes());
        let pulse = Pulse { op, signature };
        let writer = self
            .inner
            .service_batches
            .as_ref()
            .ok_or(FleetCatalogError::Conflict)?;
        if let Some(route) = &writer.route {
            let bytes = encode(SUBMISSION, &(grant, &pulse), FRAME)?;
            // No reply authorizes renewal, even over authenticated TLS.
            // Read the receipt on an ambiguous transport result as well.
            let response =
                asyncrt::timeout(Duration::from_millis(2100), route.submit(&bytes)).await;
            let Some((endpoint, receipt)) = self.read_service_state(node).await? else {
                return Err(FleetCatalogError::Conflict);
            };
            pulse.verify(&endpoint, grant)?;
            let Some(proof) = receipt.filter(|r| r.body == *body) else {
                return Err(if matches!(response, Ok(Ok(false))) {
                    FleetCatalogError::Conflict
                } else {
                    FleetCatalogError::Unconfirmed
                });
            };
            if proof.token != hex::encode(pulse.op.id()?) {
                return Err(FleetCatalogError::Conflict);
            }
            return Ok(proof);
        }
        self.enqueue(writer, grant, pulse, deadline).await
    }

    pub(crate) fn is_batch_writer(&self) -> bool {
        self.inner
            .service_batches
            .as_ref()
            .is_some_and(|w| w.route.is_none())
    }

    pub(crate) async fn receive_heartbeat(&self, bytes: &[u8]) -> Result<()> {
        let writer = self
            .inner
            .service_batches
            .as_ref()
            .filter(|w| w.route.is_none())
            .ok_or(FleetCatalogError::Conflict)?;
        let (grant, pulse): (Grant, Pulse) = decode(SUBMISSION, bytes, FRAME)?;
        let node = NodeId::new(pulse.op.body.node).map_err(|_| FleetCatalogError::Conflict)?;
        if !grant.valid(node)
            || grant.policy != writer.policy
            || pulse.op.body.catalog != self.catalog_id()?
        {
            return Err(FleetCatalogError::Conflict);
        }
        let deadline = asyncrt::mono_ms().saturating_add(2000);
        self.enqueue(writer, grant, pulse, deadline).await.map(drop)
    }

    async fn enqueue(
        &self,
        writer: &Writer,
        grant: Grant,
        pulse: Pulse,
        deadline: u64,
    ) -> Result<Receipt> {
        let renewal = pulse.op.body.sequence > 1;
        let lane = &writer.lanes[usize::from(grant.shard)];
        let (reply, mut receive) = oneshot::channel();
        {
            let mut pending = lane.pending.lock();
            pending.retain(|entry| !entry.reply.is_closed());
            if pending.len() >= ROWS {
                return Err(FleetCatalogError::Overloaded);
            }
            pending.push(Pending {
                pulse,
                grant,
                deadline,
                reply,
            });
        }
        // Registration is latency-sensitive. Renewals converge on one slot
        // per shard. No worker outlives the callers or holds a sync guard.
        let turn = async {
            if renewal {
                asyncrt::sleep(Duration::from_millis(100)).await;
            }
            lane.flush.lock().await
        };
        let guard = asyncrt::select! {
            result = &mut receive => return result.map_err(|_| FleetCatalogError::Unconfirmed)?,
            guard = turn => guard,
        };
        let mut pending = std::mem::take(&mut *lane.pending.lock());
        pending.retain(|p| !p.reply.is_closed());
        if !pending.is_empty() {
            // Do not select on our own receipt during dispatch. It may be
            // ready while the remaining publishers still need their proofs.
            self.flush_batch(writer, grant, pending).await?;
        }
        drop(guard);
        receive.await.map_err(|_| FleetCatalogError::Unconfirmed)?
    }

    async fn check_pulse(
        &self,
        cut: &FleetSnapshot,
        current: Option<&Committed>,
        origin: &mut Option<Committed>,
        pending: &Pending,
    ) -> Result<Option<Receipt>> {
        let op = &pending.pulse.op;
        let node = NodeId::new(op.body.node).map_err(|_| FleetCatalogError::Conflict)?;
        let endpoint = self
            .endpoint_at(cut, node)
            .await?
            .ok_or(FleetCatalogError::Conflict)?;
        pending.pulse.verify(&endpoint, pending.grant)?;
        let previous = match current {
            Some(batch) => {
                self.receipt(batch, origin, &endpoint, pending.grant)
                    .await?
            }
            None => None,
        };
        let now = sample();
        if !op.body.window().valid() || now.mono >= pending.deadline {
            return Err(FleetCatalogError::Conflict);
        }
        if let Some(r) = previous {
            if r.token == hex::encode(op.id()?) {
                return Ok(Some(r));
            }
            let window = r.body.window();
            if Some(&r.token) != op.predecessor.as_ref()
                || window.successor(op.body.issued) != Some(op.body.window())
                || window.deadline(r.modified, now, now).is_none()
            {
                return Err(FleetCatalogError::Conflict);
            }
        } else if op.body.sequence != 1 || op.predecessor.is_some() {
            return Err(FleetCatalogError::Conflict);
        }
        Ok(None)
    }

    async fn flush_batch(
        &self,
        writer: &Writer,
        grant: Grant,
        pending: Vec<Pending>,
    ) -> Result<()> {
        // Acquire the shard ETag before checking publication. A writer which
        // lost its slot cannot replace a subsequently confirmed boot.
        let current = self.read_batch(grant, None).await?;
        let mut batch = if let Some(committed) = &current {
            let mut prior = committed.batch.clone();
            if !prior.allows(writer.epoch, writer.owner) {
                for p in pending {
                    let _ = p.reply.send(Err(FleetCatalogError::Conflict));
                }
                return Ok(());
            }
            prior.owner = writer.owner;
            prior.writer = writer.epoch;
            prior.revision = prior
                .revision
                .checked_add(1)
                .ok_or(FleetCatalogError::Limit)?;
            for r in &mut prior.rows {
                r.origin.get_or_insert_with(|| committed.version.clone());
            }
            prior
        } else {
            Batch {
                catalog: self.catalog_id()?,
                policy: grant.policy,
                shard: grant.shard,
                writer: writer.epoch,
                owner: writer.owner,
                revision: 1,
                rows: Vec::new(),
            }
        };
        let cut = self.inner.current().await?;
        let mut admitted = Vec::new();
        let mut seen = BTreeSet::new();
        let mut origin = None;
        for p in pending {
            let node = p.pulse.op.body.node;
            match self
                .check_pulse(&cut, current.as_ref(), &mut origin, &p)
                .await
            {
                Ok(None) if seen.insert(node) => (),
                Ok(None) => {
                    let _ = p.reply.send(Err(FleetCatalogError::Conflict));
                    continue;
                }
                Ok(Some(r)) => {
                    let _ = p.reply.send(Ok(r));
                    continue;
                }
                Err(e) => {
                    let _ = p.reply.send(Err(e));
                    continue;
                }
            }
            batch.rows.retain(|r| r.pulse.op.body.node != node);
            if batch.rows.len() == ROWS {
                // Slots may only be reclaimed after definitive withdrawal
                // or replacement, never on a timeout or gossip suspicion.
                for i in 0..batch.rows.len() {
                    let old = &batch.rows[i].pulse.op.body;
                    let id = NodeId::new(old.node).map_err(|_| FleetCatalogError::Conflict)?;
                    if self
                        .service_at(&cut, id)
                        .await?
                        .is_none_or(|r| r.boot != old.boot)
                    {
                        batch.rows.swap_remove(i);
                        break;
                    }
                }
                if batch.rows.len() == ROWS {
                    let _ = p.reply.send(Err(FleetCatalogError::Limit));
                    continue;
                }
            }
            batch.rows.push(Row {
                pulse: p.pulse.clone(),
                origin: None,
            });
            admitted.push(p);
        }
        if admitted.is_empty() {
            return Ok(());
        }
        let bytes = encode(SHARD, &batch, BYTES)?;
        let token = current.as_ref().map(|r| r.token.as_str());
        let now = asyncrt::mono_ms();
        if admitted.iter().any(|p| now >= p.deadline) {
            return Err(FleetCatalogError::Unconfirmed);
        }
        let put = self
            .inner
            .bucket
            .put_cas(&self.batch_key(grant), bytes, token)
            .await;
        // A transport error may have followed a successful commit. Prove
        // the exact revision; subsequent retries find the operation by id.
        let committed = self.read_batch(grant, None).await?;
        let Some(committed) = committed.filter(|r| r.batch == batch) else {
            return match put {
                Err(e) => Err(FleetCatalogError::Storage(e)),
                Ok(_) => Err(FleetCatalogError::Unconfirmed),
            };
        };
        let confirmed = self.inner.current().await?;
        for p in admitted {
            let node =
                NodeId::new(p.pulse.op.body.node).map_err(|_| FleetCatalogError::Conflict)?;
            let result = async {
                let endpoint = self
                    .endpoint_at(&confirmed, node)
                    .await?
                    .ok_or(FleetCatalogError::Conflict)?;
                self.receipt(&committed, &mut None, &endpoint, p.grant)
                    .await?
                    .ok_or(FleetCatalogError::Conflict)
            }
            .await;
            let _ = p.reply.send(result);
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "service_batches_tests.rs"]
mod tests;
