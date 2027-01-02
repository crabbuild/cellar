// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! An opt-in writer for listener-owned availability. A cohort shares one
//! CAS and one confirmation. The catalog remains the publication authority.
mod confirmation;
mod rollout;
pub use rollout::FleetHeartbeatChange;

use super::{
    service_availability::{sample, Heartbeat, Receipt},
    *,
};
use crate::{
    asyncrt,
    bucket::RevisionHead,
    raft::discovery::heartbeat::{FleetHeartbeatRoute, FRAME},
};
use cellule_logic::consensus::NodeId;
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use rand::RngCore;
use serde::Deserialize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
};
use tokio::sync::oneshot;

const SHARDS: usize = 32;
const SHARD_COLLECT_MS: u64 = 100;

// Leave the primary 150 ms for transport and storage after both cuts.
// Even a subsequent 1,100 ms standby attempt and two confirmation cuts
// fit inside the publisher's original three-second turn.
const PRIMARY_RETRY_MS: u64 = SHARD_COLLECT_MS + 2 * SERVICE_COLLECT_MS + 150;
const ROWS: usize = 64;
const BYTES: usize = 64 * 1024;
const SHARD: u8 = 197;
const REQUEST: u8 = 198;
const SUBMISSION: u8 = 199;

// A publisher can be waiting on the writer or its read-back when an
// operator appends a standby. The submission snapshot is then too old to
// identify the writer of a carried pulse. Only the provisioned append-only
// chain can supply this index. Never infer a route from the epoch alone.
fn confirmation_route(
    route: &parking_lot::RwLock<FleetHeartbeatRoute>,
    epoch: Option<NonZeroU64>,
) -> (usize, Option<usize>) {
    let current = route.read();
    let count = current.candidates().count();
    let index = epoch.and_then(|epoch| {
        current
            .candidates()
            .position(|r| r.writer().1 == Some(epoch))
    });
    (count, index)
}

fn confirmation_generation(
    enabled: bool,
    sequence: u64,
    acknowledged: bool,
    status: FleetServiceReadStatus,
) -> Option<u64> {
    (enabled
        && sequence > 1
        && acknowledged
        && matches!(
            status.mode,
            FleetServiceReadMode::Configured | FleetServiceReadMode::Granted
        ))
    .then_some(status.generation)
}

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
    fn signed(
        body: Heartbeat,
        previous: Option<String>,
        grant: Grant,
        key: &SigningKey,
    ) -> Result<Self> {
        let op = Operation {
            policy: grant.policy,
            shard: grant.shard,
            body,
            predecessor: previous,
        };
        let signature = hex::encode(key.sign(&op.id()?).to_bytes());
        Ok(Self { op, signature })
    }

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
    !s.is_empty()
        && s != "null"
        && s.len() <= 256
        && s.bytes()
            .all(|b| b.is_ascii_graphic() && b != b'"' && b != b'\\')
}

impl Batch {
    // An absent origin will become a version ID on the next carried write.
    // Reserve that space before admitting a row, including during preview.
    fn reserved_size(&self) -> Result<usize> {
        Ok(encode(SHARD, self, usize::MAX)?.len()
            + self.rows.iter().filter(|r| r.origin.is_none()).count() * ORIGIN_GROWTH)
    }

    fn place(&mut self, pulse: &Pulse, size: usize) -> Result<usize> {
        let id = pulse.op.body.node;
        let index = self.rows.iter().position(|r| r.pulse.op.body.node == id);
        if index.is_none() && self.rows.len() >= ROWS {
            return Err(FleetCatalogError::Limit);
        }
        let next = Row {
            pulse: pulse.clone(),
            origin: None,
        };
        let old_size = match index {
            Some(i) => row_size(&self.rows[i])?,
            None => 0,
        };
        let separator = usize::from(index.is_none() && !self.rows.is_empty());
        let proposed = size - old_size + row_size(&next)? + separator;
        if proposed > BYTES {
            return Err(FleetCatalogError::Limit);
        }
        match index {
            Some(i) => self.rows[i] = next,
            None => self.rows.push(next),
        }
        Ok(proposed)
    }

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

// Byte-identical GETs can reuse a decode, never a freshness decision.
// Historical receipts are always read from the original object version.
type Decoded = parking_lot::Mutex<Option<(bytes::Bytes, Arc<Batch>)>>;

// The exact verified head commits to the service, issuer and revocation
// roots. No current read, negative result, deadline or receipt is cached.
#[derive(Default)]
struct Publications {
    head: Option<Head>,
    entries: BTreeMap<NodeId, FleetServiceEndpoint>,
}

impl Publications {
    fn get(&self, head: &Head, id: NodeId) -> Option<FleetServiceEndpoint> {
        if self.head.as_ref() != Some(head) {
            return None;
        }
        self.entries.get(&id).cloned()
    }

    fn insert(&mut self, head: &Head, endpoint: &FleetServiceEndpoint) {
        if self.head.as_ref() != Some(head) {
            if self
                .head
                .as_ref()
                .is_some_and(|old| old.revision >= head.revision)
            {
                return;
            }
            self.entries.clear();
            self.head = Some(head.clone());
        }
        if self.entries.len() < SHARDS * ROWS {
            self.entries.insert(endpoint.node, endpoint.clone());
        }
    }
}

pub(super) struct HeartbeatIo {
    pub(super) maintenance: service_observations::Queue<(Head, String)>,
    publications: parking_lot::Mutex<Publications>,
    pub(super) grants: service_grants::Grants,
    pub(super) projections: discovery_services::Projections,
    pub(super) pages: index::ServicePages,
    pub(super) individual: super::service_availability::WriteSlots,
    pub(super) before: service_observations::Queue<(Head, String)>,
    pub(super) after: service_observations::Queue<(Head, String)>,
    shards: [service_observations::Queue<Option<Arc<ShardRead>>>; SHARDS],
    enrolled: confirmation::Confirmations,
    confirmations: [service_observations::Queue<Option<Arc<ShardRead>>>; SHARDS],
    latest: [Decoded; SHARDS],
    history: [Decoded; SHARDS],
    // One validated GET per shard. These entries have no freshness of their own.
    observations: [parking_lot::Mutex<Option<Observation>>; SHARDS],
    originals: [parking_lot::Mutex<Option<Observation>>; SHARDS],
}

impl Default for HeartbeatIo {
    fn default() -> Self {
        Self {
            // Space for one listener and one renewal per slot plus writers.
            maintenance: service_observations::Queue::collect(
                SERVICE_COLLECT_MS,
                SHARDS * (2 * ROWS + 1),
            ),
            publications: Default::default(),
            grants: Default::default(),
            projections: Default::default(),
            pages: Default::default(),
            individual: Default::default(),
            // The instance already collected for a millisecond. Yield once
            // at each authority cut, without stacking another timer.
            before: Default::default(),
            after: Default::default(),
            shards: std::array::from_fn(|_| service_observations::Queue::collecting(1)),
            // Reply delivery and separate authority checks spread a writer's
            // cohort across several ticks. This wait is inside the publisher
            // turn and never delays admission or extends the previous lease.
            enrolled: Default::default(),
            confirmations: std::array::from_fn(|_| service_observations::Queue::collecting(4)),
            latest: std::array::from_fn(|_| Default::default()),
            history: std::array::from_fn(|_| Default::default()),
            observations: std::array::from_fn(|_| Default::default()),
            originals: std::array::from_fn(|_| Default::default()),
        }
    }
}

impl HeartbeatIo {
    fn decode(
        &self,
        bytes: bytes::Bytes,
        catalog: [u8; 32],
        grant: Grant,
        historical: bool,
    ) -> Result<Arc<Batch>> {
        let shards = if historical {
            &self.history
        } else {
            &self.latest
        };
        let slot = shards
            .get(usize::from(grant.shard))
            .ok_or(FleetCatalogError::Conflict)?;
        if let Some((prior, batch)) = slot.lock().as_ref() {
            if prior == &bytes && batch.catalog == catalog && batch.policy == grant.policy {
                return Ok(batch.clone());
            }
        }
        let batch: Batch = decode(SHARD, &bytes, BYTES)?;
        batch.validate(catalog, grant.policy, grant.shard)?;
        let batch = Arc::new(batch);
        *slot.lock() = Some((bytes, batch.clone()));
        Ok(batch)
    }
}

// Only callers sealed together before the current shard I/O can reach this
// map. Keys come from validated rows, so there are at most ROWS per read.
// A new current read always creates a new scope, even at the same revision.
type OriginCell =
    tokio::sync::OnceCell<std::result::Result<Option<Committed>, Arc<FleetCatalogError>>>;

#[derive(Default)]
struct Origins(parking_lot::Mutex<BTreeMap<String, Arc<OriginCell>>>);

impl Origins {
    async fn get(
        &self,
        version: &str,
        load: impl std::future::Future<Output = Result<Option<Committed>>>,
    ) -> Result<Option<Committed>> {
        let cell = self.0.lock().entry(version.to_owned()).or_default().clone();
        cell.get_or_init(|| async { load.await.map_err(Arc::new) })
            .await
            .clone()
            .map_err(service_observations::failure)
    }
}

// Never share a full proof with an observation that can use a HEAD.
// Each writer turn and each sealed confirmation queue owns its own scope.
enum OriginRead<'a> {
    Direct,
    Full(&'a Origins),
    Revalidate(&'a Origins),
}

struct ShardRead {
    current: Committed,
    origins: Origins,
}

impl ShardRead {
    fn new(current: Committed) -> Arc<Self> {
        Arc::new(Self {
            current,
            origins: Origins::default(),
        })
    }
}

#[derive(Clone)]
struct Observation {
    owner: DomainToken,
    start: cellule_logic::service_availability::Sample,
    received: cellule_logic::service_availability::Sample,
    body: Observed,
}

/// A versioned GET can supply bytes for an independently issued HEAD.
/// No signed row, authority decision or expiry is shared across checks.
#[derive(Clone)]
struct Observed {
    size: u64,
    value: Committed,
}

impl Observed {
    fn matches_key(&self, catalog: [u8; 32], grant: Grant) -> bool {
        let batch = &self.value.batch;
        batch.catalog == catalog && batch.policy == grant.policy && batch.shard == grant.shard
    }

    fn revalidate(&self, head: &RevisionHead) -> Result<Option<Committed>> {
        let version = head.version.as_deref().filter(|v| valid_version(v)).ok_or(
            FleetCatalogError::Refused("versioned heartbeat storage required"),
        )?;
        if version != self.value.version {
            return Ok(None);
        }
        // Even an identical ETag can describe a different commit. A version
        // claiming contradictory metadata cannot prove a heartbeat.
        if head.size != self.size
            || head.token != self.value.token
            || u64::try_from(head.modified).ok() != Some(self.value.modified)
        {
            return Err(FleetCatalogError::Corrupt("inconsistent heartbeat version"));
        }
        Ok(Some(self.value.clone()))
    }
}

#[derive(Clone)]
struct Committed {
    batch: Arc<Batch>,
    token: String,
    version: String,
    modified: u64,
}

impl Committed {
    // A carried row cannot introduce another link, change the signed
    // operation, or take its timestamp from the carrying revision.
    fn proves_origin(&self, current: &Self, row: &Row, node: NodeId, grant: Grant) -> bool {
        row.origin.as_ref() == Some(&self.version)
            && self.batch.catalog == current.batch.catalog
            && self.batch.shard == grant.shard
            && self.batch.policy == grant.policy
            && self.batch.revision < current.batch.revision
            && self
                .batch
                .row(node)
                .is_some_and(|proof| proof.origin.is_none() && proof.pulse == row.pulse)
    }
}

// Only the writer's own exact post-CAS GET may seed the next If-Match.
// This is never a receipt for a retry. The CAS tests currency, including
// takeover, and each revision changes the body even when carrying rows.
struct RenewalBase {
    committed: Committed,
    start: cellule_logic::service_availability::Sample,
}

impl RenewalBase {
    fn covers(
        &self,
        pending: &[Pending],
        now: cellule_logic::service_availability::Sample,
    ) -> bool {
        let batch = &self.committed.batch;
        pending.iter().all(|p| {
            let next = &p.pulse.op;
            let Some(row) = NodeId::new(next.body.node)
                .ok()
                .and_then(|node| batch.row(node))
            else {
                return false;
            };
            let prior = &row.pulse.op;
            row.origin.is_none()
                && batch.catalog == next.body.catalog
                && batch.shard == p.grant.shard
                && batch.policy == p.grant.policy
                && prior.body.boot == next.body.boot
                && prior.body.process == next.body.process
                && prior.body.window().successor(next.body.issued) == Some(next.body.window())
                && prior
                    .body
                    .window()
                    .deadline(self.committed.modified, self.start, now)
                    .is_some()
                && prior
                    .id()
                    .is_ok_and(|id| next.predecessor.as_ref() == Some(&hex::encode(id)))
        })
    }
}

struct Pending {
    pulse: Pulse,
    grant: Grant,
    deadline: u64,
    confirmation: Option<confirmation::Sender>,
    reply: oneshot::Sender<Result<Receipt>>,
}

impl Pending {
    fn check_admission(&self, now: u64) -> Result<()> {
        if !self.pulse.op.body.window().valid() {
            return Err(FleetCatalogError::Conflict);
        }
        // Queueing and authority reads consume this writer turn, not the
        // publisher's independent right to reconcile the original operation.
        if now >= self.deadline {
            return Err(FleetCatalogError::Unconfirmed);
        }
        Ok(())
    }

    fn stage(self, checked: &mut Vec<Self>) {
        // Both submissions passed signature and predecessor verification.
        // Compare the canonical operation, excluding per-RPC deadlines.
        // Only the original can write. A retry must read back its own proof.
        let node = self.pulse.op.body.node;
        if let Some(first) = checked.iter().find(|p| p.pulse.op.body.node == node) {
            let error = if first.pulse.op == self.pulse.op && first.grant == self.grant {
                FleetCatalogError::Unconfirmed
            } else {
                FleetCatalogError::Conflict
            };
            let _ = self.reply.send(Err(error));
        } else {
            checked.push(self);
        }
    }
}

#[derive(Default)]
struct Lane {
    active: AtomicUsize,
    held: AtomicBool,
    pending: parking_lot::Mutex<Vec<Pending>>,
    // One use, under the shard's existing dispatch lock. No reader,
    // publisher, standby or other writer can supply a base.
    flush: Mutex<Option<RenewalBase>>,
}

// Private to one signed publication. An attempted route is never evidence
// that this shard has changed writers.
#[derive(Clone, Copy)]
pub(super) struct WriterRetry {
    active: usize,
    next: usize,
}

enum FlushTurn {
    Finished(Result<Receipt>),
    Dispatch(Vec<Pending>),
}

impl Lane {
    fn standby(&self, retry: Option<WriterRetry>, active: usize, count: usize) -> Option<usize> {
        let retry = retry?;
        if retry.active != active
            || self.active.load(Ordering::Acquire) != active
            || self.held.load(Ordering::Acquire)
            || active + 1 >= count
        {
            return None;
        }
        // After exhausting the chain, recheck the primary before starting
        // again. A newly appended route can be tried without wrapping.
        Some(if retry.next < count {
            retry.next
        } else {
            active + 1
        })
    }

    // Called under the flush lock. A previous dispatcher may have resolved
    // our receipt between polling the receiver and acquiring the lock. Its
    // waiters must not drain a later cohort before its collection window.
    fn begin_flush(&self, receive: &mut oneshot::Receiver<Result<Receipt>>) -> FlushTurn {
        use oneshot::error::TryRecvError;
        match receive.try_recv() {
            Ok(result) => FlushTurn::Finished(result),
            Err(TryRecvError::Closed) => FlushTurn::Finished(Err(FleetCatalogError::Unconfirmed)),
            Err(TryRecvError::Empty) => {
                let mut pending = std::mem::take(&mut *self.pending.lock());
                pending.retain(|p| !p.reply.is_closed());
                FlushTurn::Dispatch(pending)
            }
        }
    }
}

pub(super) struct Writer {
    route: Option<parking_lot::RwLock<FleetHeartbeatRoute>>,
    previews: tokio::sync::Semaphore,
    policy: NonZeroU64,
    epoch: NonZeroU64,
    owner: [u8; 16],
    lanes: [Lane; SHARDS],
}

type Dispatch = (Batch, Vec<u8>, Vec<Pending>);

fn prepare_batch(
    base: &Batch,
    mut pending: Vec<Pending>,
    now: impl Fn() -> u64,
) -> Result<Option<Dispatch>> {
    pending.sort_by_key(|p| p.pulse.op.body.sequence == 1);
    loop {
        let at = now();
        let mut batch = base.clone();
        let mut admitted = Vec::new();
        let mut size = base.reserved_size()?;
        for p in pending {
            if p.reply.is_closed() || p.deadline <= at {
                let _ = p.reply.send(Err(FleetCatalogError::Unconfirmed));
                continue;
            }
            match batch.place(&p.pulse, size) {
                Ok(next) => size = next,
                Err(FleetCatalogError::Limit) => {
                    let _ = p.reply.send(Err(FleetCatalogError::Limit));
                    continue;
                }
                Err(error) => return Err(error),
            }
            admitted.push(p);
        }
        if admitted.is_empty() {
            return Ok(None);
        }
        let bytes = encode(SHARD, &batch, BYTES)?;
        let at = now();
        if admitted
            .iter()
            .all(|p| p.deadline > at && !p.reply.is_closed())
        {
            return Ok(Some((batch, bytes, admitted)));
        }
        // Each pass discards at least one entry. Re-check the original
        // deadlines even if constructing the wire representation was slow.
        pending = admitted;
    }
}

// JSON null becomes a quoted, at most 256-byte unescaped version ID.
const ORIGIN_GROWTH: usize = 256 + 2 - 4;

fn row_size(row: &Row) -> Result<usize> {
    let bytes = serde_json::to_vec(row).map_err(|_| FleetCatalogError::Corrupt("heartbeat row"))?;
    Ok(bytes.len()
        + if row.origin.is_none() {
            ORIGIN_GROWTH
        } else {
            0
        })
}

/// Observed shard occupancy and fencing metadata. This is not an
/// availability proof. Use service_status for the signed row and its expiry.
#[derive(Clone, Copy, Debug, Serialize)]
pub struct FleetHeartbeatShard {
    pub policy: NonZeroU64,
    pub shard: u8,
    pub writer_epoch: NonZeroU64,
    pub revision: u64,
    pub rows: usize,
    pub carried: usize,
    pub encoded_bytes: usize,
    pub modified_ms: u64,
}

/// Local publisher routing state. The catalog shard remains the fence.
/// A hold prevents new failover attempts, not already submitted writes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FleetHeartbeatRouting {
    pub policy: NonZeroU64,
    pub shard: u8,
    pub writer_pin: [u8; 32],
    pub writer_epoch: Option<NonZeroU64>,
    pub remaining_standbys: usize,
    pub tail_pin: [u8; 32],
    pub held: bool,
}

impl FleetCatalog {
    fn remote_writer(&self) -> Result<&Writer> {
        self.inner
            .service_batches
            .as_deref()
            .filter(|w| w.route.is_some())
            .ok_or(FleetCatalogError::Invalid(
                "remote heartbeat publisher required",
            ))
    }

    /// Snapshot this publisher's route without touching the object store.
    pub fn heartbeat_routing(&self, shard: u8) -> Result<FleetHeartbeatRouting> {
        let writer = self.remote_writer()?;
        let lane = writer
            .lanes
            .get(usize::from(shard))
            .ok_or(FleetCatalogError::Invalid("heartbeat shard"))?;
        let routes = writer
            .route
            .as_ref()
            .ok_or(FleetCatalogError::Conflict)?
            .read();
        let mut candidates = routes
            .candidates()
            .skip(lane.active.load(Ordering::Acquire));
        let (writer_pin, writer_epoch) = candidates
            .next()
            .ok_or(FleetCatalogError::Conflict)?
            .writer();
        let mut tail_pin = writer_pin;
        let mut remaining_standbys = 0;
        for candidate in candidates {
            remaining_standbys += 1;
            tail_pin = candidate.writer().0;
        }
        Ok(FleetHeartbeatRouting {
            policy: writer.policy,
            shard,
            writer_pin,
            writer_epoch,
            remaining_standbys,
            tail_pin,
            held: lane.held.load(Ordering::Acquire),
        })
    }

    /// Change automatic failover for one local shard. Never alters store
    /// ownership, active writer selection, renewal or expiry.
    pub fn hold_heartbeat_failover(&self, shard: u8, held: bool) -> Result<()> {
        let writer = self.remote_writer()?;
        let lane = writer
            .lanes
            .get(usize::from(shard))
            .ok_or(FleetCatalogError::Invalid("heartbeat shard"))?;
        lane.held.store(held, Ordering::Release);
        Ok(())
    }

    /// Replenish the pinned chain on a running publisher and its owned clients.
    /// Compare the policy and previous tail to reject stale operator commands.
    pub fn append_heartbeat_standby(
        &self,
        policy: NonZeroU64,
        tail: [u8; 32],
        next: FleetHeartbeatRoute,
    ) -> Result<()> {
        let writer = self.remote_writer()?;
        let mut routes = writer
            .route
            .as_ref()
            .ok_or(FleetCatalogError::Conflict)?
            .write();
        if policy != writer.policy || routes.candidates().last().map(|r| r.writer().0) != Some(tail)
        {
            return Err(FleetCatalogError::Conflict);
        }
        routes
            .append(next)
            .map_err(|_| FleetCatalogError::Invalid("heartbeat standby"))
    }

    /// Inspect the current shard of a published service, without scanning
    /// other partitions. None indicates no batched publication or shard.
    pub async fn heartbeat_shard(
        &self,
        node: NodeId,
        timeout: Duration,
    ) -> Result<Option<FleetHeartbeatShard>> {
        self.run(timeout, async {
            let Some(grant) = self.service_endpoint(node).await?.and_then(|e| e.batch) else {
                return Ok(None);
            };
            let Some(current) = self.read_batch(grant, None).await? else {
                return Ok(None);
            };
            let batch = current.batch;
            Ok(Some(FleetHeartbeatShard {
                policy: batch.policy,
                shard: batch.shard,
                writer_epoch: batch.writer,
                revision: batch.revision,
                rows: batch.rows.len(),
                carried: batch.rows.iter().filter(|r| r.origin.is_some()).count(),
                encoded_bytes: encode(SHARD, batch.as_ref(), BYTES)?.len(),
                modified_ms: current.modified,
            }))
        })
        .await
    }

    /// Deterministic placement, independent of the gossip partition.
    pub fn heartbeat_shard_for(node: NodeId) -> u8 {
        shard(node)
    }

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
            route: route.map(parking_lot::RwLock::new),
            previews: tokio::sync::Semaphore::new(4),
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
        // Preview and standby callers can run outside the catalog's domain.
        // Take both samples and the intervening read on the clock whose
        // owner is recorded in Observation, even under a foreign caller.
        self.inner
            .domain
            .run(self.read_batch_scoped(grant, version))
            .await
            .map_err(|_| FleetCatalogError::Closed)?
    }

    async fn read_batch_scoped(
        &self,
        grant: Grant,
        version: Option<&str>,
    ) -> Result<Option<Committed>> {
        let historical = version.is_some();
        let start = sample();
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
        let size = bytes.len() as u64;
        let batch = self
            .inner
            .heartbeat_io
            .decode(bytes, self.catalog_id()?, grant, historical)?;
        let modified = u64::try_from(modified)
            .ok()
            .filter(|m| *m > 0)
            .ok_or(FleetCatalogError::Corrupt("heartbeat commit time"))?;
        let value = Committed {
            batch,
            token,
            version,
            modified,
        };
        if value.token.len() <= 1024 {
            let io = &self.inner.heartbeat_io;
            let slots = if historical {
                &io.originals
            } else {
                &io.observations
            };
            let slot = &slots[usize::from(grant.shard)];
            *slot.lock() = Some(Observation {
                owner: self.inner.domain.clone(),
                start,
                received: sample(),
                body: Observed {
                    size,
                    value: value.clone(),
                },
            });
        }
        Ok(Some(value))
    }

    // Only shared status checks use versioned HEAD for historical rows.
    // Writer, takeover, direct history and publisher proofs still use GET.
    async fn observe_batch(
        &self,
        grant: Grant,
        version: Option<&str>,
    ) -> Result<Option<Committed>> {
        let catalog = self.catalog_id()?;
        let io = &self.inner.heartbeat_io;
        let slots = if version.is_some() {
            &io.originals
        } else {
            &io.observations
        };
        let slot = slots
            .get(usize::from(grant.shard))
            .ok_or(FleetCatalogError::Conflict)?;
        // Pin the candidate across I/O. An unrelated read can replace the
        // slot while HEAD is pending, but cannot change these proof bytes.
        let candidate = slot
            .lock()
            .as_ref()
            .map(|observation| &observation.body)
            .filter(|entry| {
                entry.matches_key(catalog, grant)
                    && version.is_none_or(|v| v == entry.value.version)
            })
            .cloned();
        if let Some(entry) = candidate {
            let Some(head) = self
                .inner
                .bucket
                .head_version(&self.batch_key(grant), version)
                .await
                .map_err(FleetCatalogError::Storage)?
            else {
                return Ok(None);
            };
            if let Some(value) = entry.revalidate(&head)? {
                return Ok(Some(value));
            }
        }
        self.read_batch(grant, version).await
    }

    async fn receipt(
        &self,
        current: &Committed,
        origins: OriginRead<'_>,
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
            // Deduplicate by immutable version, even if rows from other
            // versions intervene. Never reuse another row's signature,
            // predecessor check or decision.
            let original = match origins {
                OriginRead::Direct => self.read_batch(grant, Some(version)).await?,
                OriginRead::Full(scope) => {
                    scope
                        .get(version, self.read_batch(grant, Some(version)))
                        .await?
                }
                OriginRead::Revalidate(scope) => {
                    scope
                        .get(version, self.observe_batch(grant, Some(version)))
                        .await?
                }
            }
            .ok_or_else(missing)?;
            if !original.proves_origin(current, row, endpoint.node, grant) {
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
            writer: Some(current.batch.writer),
        }))
    }

    pub(super) async fn heartbeat_endpoint(
        &self,
        cut: &FleetSnapshot,
        node: NodeId,
    ) -> Result<Option<FleetServiceEndpoint>> {
        self.check_snapshot(cut)?;
        let entries = &self.inner.heartbeat_io.publications;
        if let Some(endpoint) = entries.lock().get(&cut.head, node) {
            return Ok(Some(endpoint));
        }
        let endpoint = cut.with_service_pages(self.endpoint_at(cut, node)).await?;
        if let Some(verified) = &endpoint {
            entries.lock().insert(&cut.head, verified);
        }
        Ok(endpoint)
    }

    async fn writer_cut(&self, renewal: bool) -> Result<FleetSnapshot> {
        if renewal {
            self.maintenance_cut(crate::bucket::CatalogPurpose::Heartbeat)
                .await
        } else {
            self.inner.current().await
        }
    }

    // Only a protected grant may use this candidate. The historical
    // slot is populated by a versioned GET. Require the same proof as a
    // fresh origin read and retain its own clock samples on every hit.
    fn granted_original(
        &self,
        endpoint: &FleetServiceEndpoint,
        grant: Grant,
    ) -> Option<Observation> {
        let io = &self.inner.heartbeat_io;
        let index = usize::from(grant.shard);
        let cached = |slot: &parking_lot::Mutex<Option<Observation>>| {
            slot.lock()
                .as_ref()
                .filter(|entry| {
                    entry.owner.same_owner(&self.inner.domain)
                        && entry.body.matches_key(endpoint.catalog, grant)
                })
                .cloned()
        };
        let observed = cached(io.observations.get(index)?)?;
        let current = &observed.body.value;
        let row = current.batch.row(endpoint.node)?;
        if row.origin.is_none() {
            return Some(observed);
        }
        let original = cached(io.originals.get(index)?)?;
        original
            .body
            .value
            .proves_origin(current, row, endpoint.node, grant)
            .then_some(original)
    }

    // A signed, versioned pulse is positive proof for its original
    // interval. Carry-forward and renewals cannot shorten it. Only the
    // protected publication can invalidate the boot, key or grant.
    pub(super) async fn granted_receipt(
        &self,
        endpoint: &FleetServiceEndpoint,
        grant: Grant,
    ) -> Result<(Option<Receipt>, cellule_logic::service_availability::Sample)> {
        if usize::from(grant.shard) >= SHARDS {
            return Err(FleetCatalogError::Conflict);
        }
        if let Some(original) = self.granted_original(endpoint, grant) {
            let start = original.start;
            let receipt = self
                .receipt(&original.body.value, OriginRead::Direct, endpoint, grant)
                .await?;
            if receipt.as_ref().is_some_and(|r| {
                let now = sample();
                let window = r.body.window();
                window
                    .deadline(r.modified, start, original.received)
                    .is_some()
                    && window
                        .deadline(r.modified, start, now)
                        .is_some_and(|end| end > now.mono.saturating_add(500))
            }) {
                return Ok((receipt, start));
            }
        }
        let start = sample();
        let receipt = self
            .batch_receipt(endpoint, grant, service_availability::ReadPurpose::Grouped)
            .await?;
        Ok((receipt, start))
    }

    pub(super) async fn batch_receipt(
        &self,
        endpoint: &FleetServiceEndpoint,
        grant: Grant,
        purpose: service_availability::ReadPurpose,
    ) -> Result<Option<Receipt>> {
        use service_availability::ReadPurpose;
        let current = match purpose {
            ReadPurpose::Observe => self.observe_batch(grant, None).await?,
            ReadPurpose::Grouped => {
                let Some(current) = self.observe_batch(grant, None).await? else {
                    return Ok(None);
                };
                return self
                    .receipt(
                        &current,
                        OriginRead::Revalidate(&Origins::default()),
                        endpoint,
                        grant,
                    )
                    .await;
            }
            ReadPurpose::Shared(group) => {
                // The observation covers the whole shard. A publisher's
                // grant, signature and original receipt are checked below.
                let reader = self.clone();
                let Some(read) = self
                    .inner
                    .heartbeat_io
                    .shards
                    .get(usize::from(grant.shard))
                    .ok_or(FleetCatalogError::Conflict)?
                    .enqueue(&self.inner.domain, group, Some(grant.policy), async move {
                        Ok(reader.observe_batch(grant, None).await?.map(ShardRead::new))
                    })?
                    .await
                    .map_err(service_observations::failure)?
                else {
                    return Ok(None);
                };
                return self
                    .receipt(
                        &read.current,
                        OriginRead::Revalidate(&read.origins),
                        endpoint,
                        grant,
                    )
                    .await;
            }
            ReadPurpose::Confirm(None) => self.read_batch(grant, None).await?,
            ReadPurpose::Confirm(Some(generation)) => {
                // Only publisher turns that already received their writer reply
                // and checked fresh authority can join. Never join a
                // status HEAD or the writer's pre-CAS or post-CAS read.
                let reader = self.clone();
                let group = service_observations::Group {
                    phase: crate::bucket::CatalogPurpose::Heartbeat,
                    generation,
                };
                let Some(read) = self
                    .inner
                    .heartbeat_io
                    .confirmations
                    .get(usize::from(grant.shard))
                    .ok_or(FleetCatalogError::Conflict)?
                    .enqueue(&self.inner.domain, group, Some(grant.policy), async move {
                        Ok(reader.read_batch(grant, None).await?.map(ShardRead::new))
                    })?
                    .await
                    .map_err(service_observations::failure)?
                else {
                    return Ok(None);
                };
                return self
                    .receipt(
                        &read.current,
                        OriginRead::Full(&read.origins),
                        endpoint,
                        grant,
                    )
                    .await;
            }
        };
        let Some(current) = current else {
            return Ok(None);
        };
        self.receipt(&current, OriginRead::Direct, endpoint, grant)
            .await
    }

    pub(super) async fn submit_heartbeat(
        &self,
        body: &Heartbeat,
        previous: Option<&str>,
        key: &SigningKey,
        deadline: u64,
        retry: &mut Option<WriterRetry>,
        share_confirmations: bool,
    ) -> Result<Receipt> {
        let node = NodeId::new(body.node).map_err(|_| FleetCatalogError::Conflict)?;
        let grant = self
            .batch_grant(node, Some(key))?
            .ok_or(FleetCatalogError::Conflict)?;
        let pulse = Pulse::signed(body.clone(), previous.map(str::to_owned), grant, key)?;
        let writer = self
            .inner
            .service_batches
            .as_ref()
            .ok_or(FleetCatalogError::Conflict)?;
        if let Some(route) = &writer.route {
            let lane = &writer.lanes[usize::from(grant.shard)];
            let active_index = lane.active.load(Ordering::Acquire);
            // Append-only configuration. Never hold an operator lock over I/O.
            let routes = route.read().clone();
            let count = routes.candidates().count();
            let candidate = |index| {
                routes
                    .candidates()
                    .nth(index)
                    .ok_or(FleetCatalogError::Conflict)
            };
            let active = candidate(active_index)?;
            let standby = lane.standby(*retry, active_index, count);
            let request =
                |r: &FleetHeartbeatRoute| encode(SUBMISSION, &(grant, &pulse, r.writer().1), FRAME);
            // Require a second failed primary RPC after a missing receipt.
            // Once the first standby also fails, spend subsequent turns on
            // later pins, one at a time, within the same absolute deadline.
            let (mut attempted, budget) = match standby {
                Some(i) if i > active_index + 1 => (i, 1100),
                Some(_) => (active_index, PRIMARY_RETRY_MS),
                None => (active_index, 2100),
            };
            let first = candidate(attempted)?;
            let frame = request(first)?;
            let (pin, epoch) = first.writer();
            let enrollment = confirmation_generation(
                share_confirmations && retry.is_none() && epoch.is_some(),
                body.sequence,
                true,
                self.service_read_status(),
            )
            .and_then(|generation| {
                self.inner
                    .heartbeat_io
                    .enrolled
                    .enroll(&self.inner.domain, &frame, pin, generation)
            });
            let mut response =
                asyncrt::timeout(Duration::from_millis(budget), first.submit(&frame)).await;
            if let Some(i) = standby.filter(|_| attempted == active_index) {
                if !matches!(response, Ok(Ok(true)))
                    && lane.standby(*retry, active_index, count) == Some(i)
                    && asyncrt::mono_ms() < deadline
                {
                    let next = candidate(i)?;
                    attempted = i;
                    response =
                        asyncrt::timeout(Duration::from_millis(1100), next.submit(&request(next)?))
                            .await;
                }
            }
            use service_availability::ReadPurpose;
            // Startup and ambiguous submissions always reconcile independently.
            let generation = confirmation_generation(
                share_confirmations,
                body.sequence,
                matches!(response, Ok(Ok(true))),
                self.service_read_status(),
            );
            let shared = enrollment
                .and_then(|e| e.finish(generation))
                .filter(|proof| {
                    attempted == active_index
                        && lane.active.load(Ordering::Acquire) == active_index
                        && Some(proof.committed.batch.writer) == epoch
                });
            let mut state = match shared {
                Some(proof) => Some(self.confirm_readback(&proof, &pulse, node, grant).await?),
                None => {
                    self.read_service_state(node, ReadPurpose::Confirm(generation))
                        .await?
                }
            };
            if generation.is_some_and(|g| self.service_read_status().generation != g) {
                state = self
                    .read_service_state(node, ReadPurpose::Confirm(None))
                    .await?;
            }
            let Some((endpoint, receipt)) = state else {
                return Err(FleetCatalogError::Conflict);
            };
            pulse.verify(&endpoint, grant)?;
            let (count, observed_index) =
                confirmation_route(route, receipt.as_ref().and_then(|r| r.writer));
            // A verified previous pulse can select a newer provisioned
            // route for retry only. It cannot confirm the submitted pulse.
            if receipt.as_ref().is_some_and(|r| r.body != *body) {
                if let Some(i) = observed_index.filter(|&i| i > active_index) {
                    lane.active.fetch_max(i, Ordering::AcqRel);
                    *retry = None;
                    return Err(FleetCatalogError::Unconfirmed);
                }
            }
            let Some(proof) = receipt.filter(|r| r.body == *body) else {
                if lane.active.load(Ordering::Acquire) != active_index {
                    *retry = None;
                    return Err(FleetCatalogError::Unconfirmed);
                }
                if active_index + 1 < count && !lane.held.load(Ordering::Acquire) {
                    *retry = Some(WriterRetry {
                        active: active_index,
                        next: attempted + 1,
                    });
                    if attempted + 1 < count {
                        return Err(FleetCatalogError::Unconfirmed);
                    }
                } else {
                    *retry = None;
                }
                if !matches!(response, Ok(Ok(false))) {
                    return Err(FleetCatalogError::Unconfirmed);
                }
                return Err(FleetCatalogError::Conflict);
            };
            if proof.token != hex::encode(pulse.op.id()?) {
                return Err(FleetCatalogError::Conflict);
            }
            // A lost acknowledgment cannot strand other publishers on a
            // fenced writer. Follow only explicitly provisioned epochs.
            if active.writer().1.is_some() {
                let index = observed_index.ok_or(FleetCatalogError::Conflict)?;
                if index < active_index {
                    return Err(FleetCatalogError::Conflict);
                }
                lane.active.fetch_max(index, Ordering::AcqRel);
            } else if attempted != active_index && matches!(response, Ok(Ok(true))) {
                lane.active.fetch_max(attempted, Ordering::AcqRel);
            }
            return Ok(proof);
        }
        self.enqueue(writer, grant, pulse, deadline, None).await
    }

    pub(crate) fn is_batch_writer(&self) -> bool {
        self.inner
            .service_batches
            .as_ref()
            .is_some_and(|w| w.route.is_none())
    }

    pub(crate) async fn receive_heartbeat(&self, bytes: &[u8], pin: [u8; 32]) -> Result<()> {
        let writer = self
            .inner
            .service_batches
            .as_ref()
            .filter(|w| w.route.is_none())
            .ok_or(FleetCatalogError::Conflict)?;
        let (grant, pulse, epoch): (Grant, Pulse, Option<NonZeroU64>) =
            decode(SUBMISSION, bytes, FRAME)?;
        if epoch.is_some_and(|expected| expected != writer.epoch) {
            return Err(FleetCatalogError::Conflict);
        }
        let node = NodeId::new(pulse.op.body.node).map_err(|_| FleetCatalogError::Conflict)?;
        if !grant.valid(node)
            || grant.policy != writer.policy
            || pulse.op.body.catalog != self.catalog_id()?
        {
            return Err(FleetCatalogError::Conflict);
        }
        let deadline = asyncrt::mono_ms().saturating_add(2000);
        let confirmation = self.inner.heartbeat_io.enrolled.claim(
            &self.inner.domain,
            bytes,
            pin,
            self.service_read_status().generation,
        );
        self.enqueue(writer, grant, pulse, deadline, confirmation)
            .await
            .map(drop)
    }

    async fn enqueue(
        &self,
        writer: &Writer,
        grant: Grant,
        pulse: Pulse,
        deadline: u64,
        confirmation: Option<confirmation::Sender>,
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
                confirmation,
                reply,
            });
        }
        // Registration is latency-sensitive. Renewals converge on one slot
        // per shard. No worker outlives the callers or holds a sync guard.
        let turn = async {
            if renewal {
                asyncrt::sleep(Duration::from_millis(SHARD_COLLECT_MS)).await;
            }
            lane.flush.lock().await
        };
        let mut guard = asyncrt::select! {
            result = &mut receive => return result.map_err(|_| FleetCatalogError::Unconfirmed)?,
            guard = turn => guard,
        };
        let pending = match lane.begin_flush(&mut receive) {
            FlushTurn::Finished(result) => return result,
            FlushTurn::Dispatch(pending) => pending,
        };
        if !pending.is_empty() {
            // Do not select on our own receipt during dispatch. It may be
            // ready while the remaining publishers still need their proofs.
            crate::bucket::CatalogPurpose::Heartbeat
                .during(self.flush_batch(writer, grant, pending, &mut guard))
                .await?;
        }
        drop(guard);
        receive.await.map_err(|_| FleetCatalogError::Unconfirmed)?
    }

    // Churn can invalidate every cached binding in a shard. Do not hold
    // every publisher's RPC open for up to 64 serial index walks per cut.
    // Bound parallel reads and retain submission order for duplicate checks.
    async fn pulse_endpoints(
        &self,
        cut: &FleetSnapshot,
        pulses: Vec<Pending>,
    ) -> Vec<(Pending, Result<FleetServiceEndpoint>)> {
        use futures_util::{stream, StreamExt};
        stream::iter(pulses)
            .map(|pending| async move {
                let endpoint = async {
                    let node = NodeId::new(pending.pulse.op.body.node)
                        .map_err(|_| FleetCatalogError::Conflict)?;
                    self.heartbeat_endpoint(cut, node)
                        .await?
                        .ok_or(FleetCatalogError::Conflict)
                }
                .await;
                (pending, endpoint)
            })
            .buffered(8)
            .collect()
            .await
    }

    async fn check_pulse(
        &self,
        endpoint: Result<FleetServiceEndpoint>,
        current: Option<&Committed>,
        origins: &Origins,
        pending: &Pending,
    ) -> Result<Option<Receipt>> {
        let op = &pending.pulse.op;
        let endpoint = endpoint?;
        pending.pulse.verify(&endpoint, pending.grant)?;
        let previous = match current {
            Some(batch) => {
                self.receipt(batch, OriginRead::Full(origins), &endpoint, pending.grant)
                    .await?
            }
            None => None,
        };
        let now = sample();
        pending.check_admission(now.mono)?;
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

    fn next_batch(
        &self,
        writer: &Writer,
        grant: Grant,
        current: Option<&Committed>,
    ) -> Result<Batch> {
        if let Some(committed) = current {
            let mut prior = (*committed.batch).clone();
            if !prior.allows(writer.epoch, writer.owner) {
                return Err(FleetCatalogError::Conflict);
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
            Ok(prior)
        } else {
            Ok(Batch {
                catalog: self.catalog_id()?,
                policy: grant.policy,
                shard: grant.shard,
                writer: writer.epoch,
                owner: writer.owner,
                revision: 1,
                rows: Vec::new(),
            })
        }
    }

    // Reclaim only a binding definitively gone from this authority cut.
    async fn reclaim_rows(
        &self,
        cut: &FleetSnapshot,
        batch: &mut Batch,
        additions: usize,
    ) -> Result<()> {
        if batch.rows.len() + additions > ROWS {
            let mut retained = Vec::new();
            for row in std::mem::take(&mut batch.rows) {
                let old = &row.pulse.op.body;
                let id = NodeId::new(old.node).map_err(|_| FleetCatalogError::Conflict)?;
                if self
                    .service_at(cut, id)
                    .await?
                    .is_some_and(|r| r.boot == old.boot)
                {
                    retained.push(row);
                }
            }
            batch.rows = retained;
        }
        Ok(())
    }

    async fn flush_batch(
        &self,
        writer: &Writer,
        grant: Grant,
        pending: Vec<Pending>,
        base: &mut Option<RenewalBase>,
    ) -> Result<()> {
        // Acquire the shard ETag before checking publication. Consume the
        // base even on cancellation or an ambiguous outcome. Startup,
        // retries, carried rows and changed boots need a fresh GET.
        let current = match base.take().filter(|b| b.covers(&pending, sample())) {
            Some(b) => Some(b.committed),
            None => self.read_batch(grant, None).await?,
        };
        let mut batch = match self.next_batch(writer, grant, current.as_ref()) {
            Ok(batch) => batch,
            Err(FleetCatalogError::Conflict) => {
                for p in pending {
                    let _ = p.reply.send(Err(FleetCatalogError::Conflict));
                }
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        let renewal = pending.iter().all(|p| p.pulse.op.body.sequence > 1);
        let cut = self.writer_cut(renewal).await?;
        let mut checked = Vec::new();
        // Only a fresh GET can match a duplicate or require history.
        // Share historical GETs only within this check of one shard and policy.
        let origins = Origins::default();
        for (p, endpoint) in self.pulse_endpoints(&cut, pending).await {
            match self
                .check_pulse(endpoint, current.as_ref(), &origins, &p)
                .await
            {
                Ok(None) => p.stage(&mut checked),
                Ok(Some(r)) => {
                    let _ = p.reply.send(Ok(r));
                }
                Err(e) => {
                    let _ = p.reply.send(Err(e));
                }
            }
        }
        // Reserve room for renewals before admitting new identities.
        let additions = checked
            .iter()
            .filter(|p| {
                !batch
                    .rows
                    .iter()
                    .any(|r| r.pulse.op.body.node == p.pulse.op.body.node)
            })
            .count();
        self.reclaim_rows(&cut, &mut batch, additions).await?;
        // A slow check can consume another publisher's remaining budget.
        // Rebuild from the unmodified carried rows so an expired replacement
        // cannot delete, refresh or supersede the previous signed receipt.
        let Some((batch, bytes, admitted)) = prepare_batch(&batch, checked, asyncrt::mono_ms)?
        else {
            return Ok(());
        };
        let token = current.as_ref().map(|r| r.token.as_str());
        let put = self
            .inner
            .bucket
            .put_cas(&self.batch_key(grant), bytes, token)
            .await;
        // A transport error may have followed a successful commit. Prove
        // the exact revision; subsequent retries find the operation by id.
        let start = sample();
        let committed = self.read_batch(grant, None).await?;
        let Some(committed) = committed.filter(|r| *r.batch == batch) else {
            return match put {
                Err(e) => Err(FleetCatalogError::Storage(e)),
                Ok(_) => Err(FleetCatalogError::Unconfirmed),
            };
        };
        let confirmed = self.writer_cut(renewal).await?;
        let token = &committed.token;
        let exact_put =
            !token.is_empty() && token.len() <= 1024 && matches!(put, Ok(Some(t)) if t == *token);
        let mut proof = None;
        for (p, endpoint) in self.pulse_endpoints(&confirmed, admitted).await {
            let result = async {
                let endpoint = endpoint?;
                self.receipt(&committed, OriginRead::Direct, &endpoint, p.grant)
                    .await?
                    .ok_or(FleetCatalogError::Conflict)
            }
            .await;
            if exact_put && result.is_ok() {
                if let Some(sender) = p.confirmation {
                    let shared = proof.get_or_insert_with(|| {
                        Arc::new(confirmation::Proof {
                            committed: committed.clone(),
                            head: confirmed.head.clone(),
                        })
                    });
                    let _ = sender.send(shared.clone());
                }
            }
            let _ = p.reply.send(result);
        }
        if exact_put {
            *base = Some(RenewalBase { committed, start });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
