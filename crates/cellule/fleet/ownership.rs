// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Modified for Cellule.

//! Bucket ownership effect adapter, over either conditional-write dialect.
//!
//! This module deliberately contains serialization, wall-clock sampling, SDK
//! configuration and error classification only. Ownership decisions remain in
//! `cellule-logic`.

use crate::bucket::Bucket;
use crate::host_services::HostMetricsSample;
use anyhow::Context;
use cellule_logic::{
    CapacityPeer, CasGuard, CasOutcome, LeaseCasOutcome, NodeLeaseRecord, OwnerRecord,
};
use futures_util::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tracing::Instrument as _;

#[derive(Serialize)]
struct OwnerWire<'a> {
    lineage: Option<&'a str>,
    node: &'a str,
    epoch: u64,
}

#[derive(Deserialize)]
struct OwnerWireOwned {
    lineage: Option<String>,
    node: String,
    epoch: u64,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(try_from = "NodeLeaseWireRaw")]
pub(crate) struct NodeLeaseWire {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) profile: Option<String>,
    pub(crate) lineage: String,
    pub(crate) node: String,
    pub(crate) expires_ms: u64,
    #[serde(default)]
    pub(crate) addr: String,
    #[serde(default)]
    pub(crate) probe_public_key: String,
    #[serde(default)]
    pub(crate) peer_protocol: u16,
    /// Signed shutdown adoption publishes the cell before responding.
    pub(crate) paced_handoff: bool,
    /// Explicit process generation; required by the Cellule lease format.
    pub(crate) generation: String,
    /// Optional Foca binding committed atomically with this process lease.
    /// Peers that do not use discovery never interpret the extension.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) discovery: Option<Box<RawValue>>,
    /// The folded node log: absent until the
    /// session's first fleet open. Every writer of this record carries it
    /// through unchanged except the log tier itself and recovery.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) log: Option<NodeLogWire>,
    #[serde(default)]
    pub(crate) load: NodeLoadWire,
}

// A separate, versioned key keeps advisory samples out of the node-lease
// namespace. Neither a cached lease nor the refresh claim grants authority.
const CAPACITY_SAMPLE_KEY: &str = "fleet/capacity-v1.json";
const CAPACITY_REFRESH_TIMEOUT_MS: u64 = 30_000;

/// How many sample intervals a reader still accepts the displaced sample
/// for while a refresh claim stands. `read_capacity_sample` applies
/// it to the previous sample, and `capacity_claim_ms` to the claim itself.
const CAPACITY_PREVIOUS_INTERVALS: u64 = 3;

/// How long one refresh claim can stand before another node takes it over.
///
/// A reader that meets a standing claim answers from the sample the claim
/// displaces, and refuses that sample after `CAPACITY_PREVIOUS_INTERVALS`
/// intervals. A claim that outlives its own displaced sample therefore
/// leaves every other node with nothing at all. A refresher that dies inside
/// its claim never releases it, so under the flat timeout alone the whole
/// fleet lost the sample for 30 s: its format gate closed and its balancing
/// stopped, and on 2026-09-07 a rolling update's first takeover after the
/// old release expired cloned a whale that had to page. Bind the claim to
/// the interval the displaced sample already covers, and a dead refresher
/// costs no more than the reader's own tolerance. The flat timeout stays as
/// the ceiling for a fleet whose interval is minutes; a scan that outlasts
/// this bound produces a sample every reader would have refused anyway.
fn capacity_claim_ms(sample_ms: u64) -> u64 {
    sample_ms
        .saturating_mul(CAPACITY_PREVIOUS_INTERVALS)
        .min(CAPACITY_REFRESH_TIMEOUT_MS)
}

/// One fleet scan. The lease bodies are kept as the refresher read them,
/// uninterpreted, so the refresher's release never mediates a peer's record:
/// a field a newer release added survives a refresh by an older one, where a
/// typed copy would have dropped it and every newer reader would have seen
/// the default for the length of a rollout.
#[derive(Clone, Deserialize, Serialize)]
struct CapacitySample {
    started_ms: u64,
    leases: Vec<Box<RawValue>>,
}

use cellule_logic::rebalance::{Observations, Pressure};

pub(crate) type BalanceView = (u64, Vec<CapacityPeer>, Observations);

fn balance_view(start: u64, leases: Vec<NodeLeaseWire>) -> BalanceView {
    let mut pressure = Observations::new();
    let mut peers = Vec::with_capacity(leases.len());
    for lease in leases {
        if let Some(sample) = lease.load.pressure() {
            pressure.insert(lease.node.clone(), sample);
        }
        peers.push(lease.into_capacity_peer());
    }
    (start, peers, pressure)
}

impl CapacitySample {
    fn age_ms(&self, now: u64) -> Option<u64> {
        now.checked_sub(self.started_ms)
    }

    // One point read must cover every remote member. Never choose a subset
    // from old load data or turn a placement into a fleet-wide lease scan.
    fn only_peer(&self, local: &str, now: u64) -> anyhow::Result<Option<String>> {
        let [first, second] = self.leases.as_slice() else {
            return Ok(None);
        };
        let first: NodeLeaseWire = serde_json::from_str(first.get())?;
        let second: NodeLeaseWire = serde_json::from_str(second.get())?;
        let peer = match (first.node == local, second.node == local) {
            (true, false) => second,
            (false, true) => first,
            _ => return Ok(None),
        };
        Ok((self.started_ms <= now && peer.expires_ms > now).then_some(peer.node))
    }

    /// The instant this sample was taken, and its peers.
    fn taken(&self) -> anyhow::Result<BalanceView> {
        self.taken_for(None)
    }

    fn taken_for(&self, live: Option<&LiveLoad>) -> anyhow::Result<BalanceView> {
        let leases = self
            .leases
            .iter()
            .map(|lease| {
                let lease: NodeLeaseWire = serde_json::from_str(lease.get())
                    .context("decode a lease in the fleet sample")?;
                Ok(lease)
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        // The sample supplies names only. Never admit a gossip address
        // from a placement observation or await discovery on this path.
        if let Some(offer) = live.and_then(|load| load.discovery.lock().clone()) {
            offer.observe(self.started_ms, &leases);
        }
        Ok(balance_view(self.started_ms, leases))
    }
}

// Externally tagged on purpose: an internally tagged enum buffers its body
// before it picks the variant, and a `RawValue` cannot be read back out of
// that buffer.
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum CapacitySampleWire {
    /// A refresh is in flight. `previous` is the sample it replaces, so a
    /// reader whose tick lands inside the refresh keeps the view it had a
    /// tick ago instead of closing its format gate for an interval.
    Refreshing {
        expires_ms: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        previous: Option<CapacitySample>,
    },
    Ready(CapacitySample),
}

impl NodeLeaseWire {
    pub(crate) fn into_record(self, etag: String) -> NodeLeaseRecord {
        NodeLeaseRecord {
            lineage: Some(self.lineage),
            log_state: log_state_from_wire(&self.log),
            node: self.node,
            addr: self.addr,
            expires_ms: self.expires_ms,
            peer_protocol: self.peer_protocol,
            generation: self.generation,
            etag,
        }
    }

    fn into_capacity_peer(self) -> CapacityPeer {
        CapacityPeer {
            native_container_slots: self.load.native_container_slots,
            node: self.node,
            addr: self.addr,
            expires_ms: self.expires_ms,
            peer_protocol: self.peer_protocol,
            sampled_ms: self.load.sampled_ms,
            owned_cells: self.load.owned_cells,
            placement_weight: self.load.placement_weight,
            bucket_format: self.load.bucket_format,
            resident_cells: self.load.resident_cells,
            host_websockets: self.load.host_websockets,
            rss_bytes: self.load.rss_bytes,
            in_use_bytes: self.load.in_use_bytes,
            pressured: self.load.pressured,
            memory_headroom: self.load.memory_headroom,
            restoring: self.load.restoring,
            paced_handoff: self.paced_handoff,
            rebalance_paused: self.load.rebalance_paused.unwrap_or(false),
            draining: self.load.draining.unwrap_or(false),
        }
    }
}

/// The Cellule lease format requires an explicit process generation. Original
/// lease field names and probe-key fallbacks are intentionally unsupported.
#[derive(Deserialize)]
struct NodeLeaseWireRaw {
    profile: Option<String>,
    lineage: String,
    node: String,
    expires_ms: u64,
    addr: String,
    probe_public_key: String,
    peer_protocol: u16,
    paced_handoff: bool,
    generation: String,
    discovery: Option<Box<RawValue>>,
    #[serde(default)]
    log: Option<NodeLogWire>,
    #[serde(default)]
    load: NodeLoadWire,
}

impl TryFrom<NodeLeaseWireRaw> for NodeLeaseWire {
    type Error = anyhow::Error;

    fn try_from(raw: NodeLeaseWireRaw) -> anyhow::Result<Self> {
        validate_lineage(&raw.lineage)?;
        crate::machine::validate_node_name(&raw.node)?;
        crate::machine::validate_node_name(&raw.generation)?;
        Ok(Self {
            profile: raw.profile,
            lineage: raw.lineage,
            node: raw.node,
            expires_ms: raw.expires_ms,
            addr: raw.addr,
            probe_public_key: raw.probe_public_key,
            peer_protocol: raw.peer_protocol,
            paced_handoff: raw.paced_handoff,
            generation: raw.generation,
            discovery: raw.discovery,
            log: raw.log,
            load: raw.load,
        })
    }
}

/// The folded log fields, exactly the old log/<session>.json body: the
/// record moved into the lease, the shape did not change.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub(crate) struct NodeLogWire {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) binding: Option<crate::fleet_admission::Binding>,
    pub(crate) state: String,
    pub(crate) epoch: u64,
    pub(crate) ensemble: Vec<String>,
    pub(crate) tiered: u64,
    /// False means this epoch has no fleet acknowledgements. True means it
    /// can have them: the lease writer persists this marker before the first
    /// fleet credit, and bucket coverage never clears it within that epoch.
    /// Required in every Cellule log record, independently of current liveness.
    pub(crate) may_have_fleet_acks: bool,
    /// The node recovering this log and its last heartbeat, while the state
    /// is `recovering`. Empty outside a recovery claim.
    #[serde(default)]
    pub(crate) claimant: Option<String>,
    #[serde(default)]
    pub(crate) claimed_ms: Option<u64>,
}

pub(crate) fn log_state_from_wire(
    log: &Option<NodeLogWire>,
) -> Option<cellule_logic::log_tier::LogState> {
    match log.as_ref().map(|log| log.state.as_str()) {
        Some("open") => Some(cellule_logic::log_tier::LogState::Open),
        Some("recovering") => Some(cellule_logic::log_tier::LogState::Recovering),
        Some("sealed") => Some(cellule_logic::log_tier::LogState::Sealed),
        _ => None,
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
pub(crate) struct OwnerLoad {
    pub observed_ms: u64,
    pub queue_ms: u64,
    pub memory_bp: u64,
    pub movable: usize,
    pub cooldown_until_ms: u64,
}

impl NodeLoadWire {
    fn pressure(&self) -> Option<Pressure> {
        let host = self.owner_load?;
        let [disk, bytes, latency, slots] = self.follower_pressure?;
        Some(Pressure {
            observed_ms: host.observed_ms,
            cpu: self.cpu_percent_x100,
            queue: host.queue_ms.saturating_mul(100),
            memory: host.memory_bp,
            disk,
            follower: (slots.saturating_mul(10000) / 32)
                .max(latency / 5)
                .max(bytes.saturating_mul(10000) / (32 << 20)),
            movable: host.movable,
            cooldown_until_ms: host.cooldown_until_ms,
        })
    }
}

#[derive(Clone, Default, Deserialize, Serialize)]
pub struct NodeLoadWire {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) owner_load: Option<OwnerLoad>,
    // Distinguish identical same-millisecond renewals on content-based stores.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) publication: Option<u64>,
    /// Optional receiver load. Eligibility always comes from the lease and topology.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub follower_pressure: Option<cellule_logic::fleet_placement::Pressure>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub linux_runtime: Option<crate::application::containers::LinuxRuntimeLoad>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_container_slots: Option<std::collections::BTreeMap<String, u64>>,
    pub sampled_ms: u64,
    /// Confirmed ownership, including cells that are dormant and consume no
    /// residency slot. `None` keeps an older node distinct from an empty one.
    #[serde(default)]
    pub owned_cells: Option<usize>,
    /// The share of fleet ownership this node wants, relative to the other
    /// nodes' weights. `None` from a node that predates rebalancing.
    #[serde(default)]
    pub placement_weight: Option<u64>,
    /// Current bucket layout advertised by this node. Missing capability does
    /// not authorize paged-epoch writes; mixed development builds are unsupported.
    #[serde(default)]
    pub bucket_format: Option<u16>,
    pub resident_cells: usize,
    pub host_websockets: usize,
    pub rss_bytes: u64,
    /// The allocator-adjusted RSS fallback, published next to `rss_bytes` so a
    /// gap between the two is visible.
    ///
    /// `None` means the node did not report it, which a node before this field
    /// existed does not. That is not the same as zero, and a consumer that
    /// ranks nodes must not read a silent zero as the emptiest node in the
    /// fleet for the length of a rolling upgrade.
    #[serde(default)]
    pub in_use_bytes: Option<u64>,
    /// The cgroup working set (`memory.current - inactive_file`).
    #[serde(default)]
    pub cgroup_working_set_bytes: Option<u64>,
    /// The complete cgroup charge from `memory.current`.
    #[serde(default)]
    pub cgroup_current_bytes: Option<u64>,
    pub cpu_percent_x100: u64,
    pub open_fds: u64,
    pub fd_limit: u64,
    pub pressured: bool,
    /// Every configured memory measurement is below its low watermark. `None`
    /// means that a peer predates this field.
    #[serde(default)]
    pub memory_headroom: Option<bool>,
    pub shed_cells: u64,
    /// Cold demand queued behind the activation ceiling. Zero in steady
    /// state; positive only while a restore burst saturates the node, so a
    /// rollout waits it out before it restarts the next node.
    #[serde(default)]
    pub restoring: u64,
    /// An operator paused balancing here (`POST /rebalance/pause`). `None`
    /// from a node that predates the switch, which reads as not paused.
    #[serde(default)]
    pub rebalance_paused: Option<bool>,
    /// The node is draining. `None` from a node that predates the field.
    #[serde(default)]
    pub draining: Option<bool>,
    /// The running containers this node holds, per class. Peers sum this
    /// across the fleet sample to enforce a class's `max_instances`. Absent
    /// from a node with no running container, and from one that predates the
    /// field, both of which read as no containers.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub container_instances: std::collections::BTreeMap<String, u64>,
}

#[cfg(all(test, cellule_internal_tests))]
#[derive(Clone)]
pub(crate) struct AmbientLoadSample {
    pub rss_bytes: u64,
    pub in_use_bytes: u64,
    pub cgroup_working_set_bytes: Option<u64>,
    pub cgroup_current_bytes: Option<u64>,
    pub open_fds: u64,
    pub fd_limit: u64,
}

/// A node record older than this is not worth reading. Three lease
/// lifetimes, floored, so a fleet with a short TTL does not discard records
/// a slow renewal would have refreshed.
const CAPACITY_RECORD_RECENCY_FLOOR_MS: u64 = 60_000;

fn capacity_record_is_recent(last_modified_secs: i64, now_ms: u64, lease_ttl_ms: u64) -> bool {
    let window_ms = lease_ttl_ms
        .saturating_mul(3)
        .max(CAPACITY_RECORD_RECENCY_FLOOR_MS);
    last_modified_secs >= (now_ms.saturating_sub(window_ms) / 1_000) as i64
}

/// Whether a listing shows that a node record was written less than one lease
/// lifetime ago, so that the lease in it cannot have run out. A time ahead of
/// this node's clock tells no age, and answers no.
pub(crate) fn written_within_a_lease(modified_ms: i64, now_ms: u64, lease_ttl_ms: u64) -> bool {
    u64::try_from(modified_ms)
        .ok()
        .and_then(|modified_ms| now_ms.checked_sub(modified_ms))
        .is_some_and(|age_ms| age_ms < lease_ttl_ms)
}

pub fn now_ms() -> u64 {
    crate::asyncrt::wall_ms().max(0) as u64
}

/// Failure of a conditional write to a node lease or cell ownership record.
/// Cell claims use the same distinction between preflight failures and
/// possibly committed writes. Only the latter require reconciliation.
///
/// The core decides from this class alone, so the class is a variant and
/// not a flag beside one error type: every failure on this lane has to
/// name which one it is, and a guard added later cannot inherit the
/// wrong answer by saying nothing.
///
/// [`Self::NotCommitted`] means the record in the store still holds what
/// the prior attempt left: either no request byte reached the store, or
/// the store answered in a way that proves it wrote no object. The core
/// keeps its prior authority and retries with the ETag it already has.
/// [`Self::Ambiguous`] means the request reached the store, or can have,
/// so only a readback decides what the record now holds. Ambiguous is the
/// safe default of the two: it costs a readback round trip out of the
/// remaining authority, while a wrong `NotCommitted` sends the next
/// attempt in with a stale ETag.
#[derive(Debug)]
pub enum LeaseCasError {
    NotCommitted(anyhow::Error),
    Ambiguous(anyhow::Error),
}

impl LeaseCasError {
    pub fn error(&self) -> &anyhow::Error {
        match self {
            Self::NotCommitted(error) | Self::Ambiguous(error) => error,
        }
    }

    pub fn into_error(self) -> anyhow::Error {
        match self {
            Self::NotCommitted(error) | Self::Ambiguous(error) => error,
        }
    }
}

impl std::fmt::Display for LeaseCasError {
    /// Forwards the formatter, so `{:#}` still prints anyhow's context
    /// chain — the reason a lease-CAS log line names its cause.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self.error(), f)
    }
}

/// The actor retains this phase when it cancels a bounded renewal. Only
/// submission can leave a write behind, including a detached store request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LeaseWritePhase {
    Preparing,
    Predecessor,
    Registry,
    Submitted,
}

impl LeaseWritePhase {
    pub(crate) fn timeout_failure(self) -> cellule_logic::Failure {
        match self {
            Self::Preparing | Self::Predecessor | Self::Registry => {
                cellule_logic::Failure::Definite
            }
            Self::Submitted => cellule_logic::Failure::Ambiguous,
        }
    }
}

struct PreparedNodeLineage {
    value: String,
    retained_root: bool,
}

/// Only a successful owner CAS supplies a release precondition. Each adapter
/// has a fixed bucket, node and write-once lineage, so the cell and epoch
/// identify the rest of the claim. No read or ownership decision uses this.
#[derive(Default)]
struct ReleaseTokens {
    claims: indexmap::IndexMap<String, (u64, String)>,
    victim: usize,
}

impl ReleaseTokens {
    // A node may lose cells without ever releasing them. Bound both the
    // number of retained entries and the size of opaque provider tokens.
    const CAPACITY: usize = 16_384;
    const MAX_ENTRY_BYTES: usize = 1024;

    fn remember(&mut self, cell: &str, epoch: u64, token: String) {
        if cell.len().saturating_add(token.capacity()) > Self::MAX_ENTRY_BYTES {
            return;
        }
        if let Some(previous) = self.claims.get_mut(cell) {
            // An older CAS response can arrive after a newer acquisition.
            if previous.0 <= epoch {
                *previous = (epoch, token);
            }
            return;
        }
        if self.claims.len() == Self::CAPACITY {
            // Rotate through slots without shifting the table or keeping
            // another queue of the cells that have already been released.
            self.claims.swap_remove_index(self.victim);
            self.victim = (self.victim + 1) % Self::CAPACITY;
        }
        self.claims.insert(cell.to_owned(), (epoch, token));
    }

    fn take(&mut self, cell: &str, epoch: u64) -> Option<String> {
        if self.claims.get(cell)?.0 != epoch {
            return None;
        }
        self.claims.swap_remove(cell).map(|(_, token)| token)
    }
}

/// The production-compatible conditional object store used by ownership
/// effects. A failed write is reported to the core as ambiguous unless the
/// store definitively returned HTTP 412, or the attempt provably wrote no
/// object. See [`LeaseCasError`].
pub struct BucketOwnership {
    profile: std::sync::OnceLock<Option<std::sync::Arc<crate::node_log::Profile>>>,
    bucket: Bucket,
    lease_bucket: Bucket,
    /// Runs every request on `lease_bucket` when the node supplied one, so its
    /// pooled connections are opened and driven only there.
    lease_executor: Option<tokio::runtime::Handle>,
    node: String,
    probe_public_key: String,
    lineage: std::sync::OnceLock<PreparedNodeLineage>,
    release_tokens: Mutex<ReleaseTokens>,
    live: Arc<LiveLoad>,
    lease_ttl_ms: u64,
    /// The shared fleet sample's interval and maximum age, the balancing
    /// interval in production. Placement and recruitment read the sample
    /// through it so a burst of either costs one GET each, not a fleet scan.
    fleet_sample_ms: u64,
    /// A deterministic execution must not publish ambient process telemetry into
    /// its authoritative store. The override leaves the simulated clock and
    /// the live Actor counters load-bearing.
    #[cfg(all(test, cellule_internal_tests))]
    ambient_load_override: Option<AmbientLoadSample>,
    /// The full folded log object this node's OWN lease record carries,
    /// tagged with a publish sequence.
    /// Renewals snapshot (seq, object) ONCE when they serialize the wire
    /// body, and the applied notification reports the seq of the body
    /// that actually landed — never a re-read of this slot. A confirmation
    /// must carry the identity of the write it confirms.
    publication: std::sync::atomic::AtomicU64,
    own_log: std::sync::Mutex<(u64, Option<NodeLogWire>)>,
    /// Every APPLIED write of our own lease record, as (etag, the publish
    /// seq its body carried). A waiter that published seq S is satisfied
    /// only by applied seq >= S; combined with the OwnLog write lock
    /// (one publish outstanding at a time), >= S implies the applied body
    /// IS the waiter's object.
    applied: tokio::sync::watch::Sender<(String, u64)>,
}

/// What this node currently looks like, for peers deciding where to place a
/// cell. The executor owns these numbers and publishes them on every lease
/// renewal; nothing here decides anything locally.
pub fn set_node_load(load: std::sync::Arc<LiveLoad>) {
    crate::asyncrt::services().set_node_load(load);
}

/// Pause or resume balancing on this node. False when nothing publishes
/// load (no bucket), which is also when there is no fleet to balance.
pub fn set_rebalance_paused(paused: bool) -> bool {
    crate::asyncrt::services()
        .node_load()
        .map(|load| {
            load.rebalance_paused
                .store(paused, std::sync::atomic::Ordering::Relaxed)
        })
        .is_some()
}

/// Is this node over a resource ceiling and recovering? False when nothing
/// publishes load (no bucket), which is also when there is no pressure
/// sampler to say otherwise.
pub fn node_is_shedding() -> bool {
    crate::asyncrt::services()
        .node_load()
        .is_some_and(|load| load.pressured.load(std::sync::atomic::Ordering::Relaxed))
}

/// This node's lease record while the lease runs, for a peer that asks.
pub(crate) fn live_lease() -> Option<bytes::Bytes> {
    let load = crate::asyncrt::services().node_load()?;
    let lease = load.lease.lock().unwrap();
    let (expires_ms, record) = lease.as_ref()?;
    (*expires_ms > now_ms()).then(|| record.clone())
}

#[derive(Debug, Default)]
pub struct LiveLoad {
    pub(crate) discovery:
        parking_lot::Mutex<Option<std::sync::Arc<crate::raft::discovery::LeaseOffer>>>,
    /// Keep telemetry together: a torn RSS/in-use pair reads as allocator retention.
    sample: Mutex<Option<HostMetricsSample>>,
    pub(crate) owner_load: Mutex<Option<OwnerLoad>>,
    pub(crate) nominated: Mutex<Option<(String, u64)>>,
    pub owned_cells: AtomicUsize,
    /// False until the actor has confirmed every record on its own disk
    /// after a start. The lease publishes no owned count until then, so a
    /// peer never balances against a node that only looks empty.
    pub ownership_confirmed: AtomicBool,
    /// Zero until the actor installs the configured weight, and published
    /// as absent until then, so a peer never balances against a default.
    pub placement_weight: AtomicU64,
    pub resident_cells: AtomicUsize,
    pub host_websockets: AtomicUsize,
    pub pressured: AtomicBool,
    /// Stricter than not pressured: the last sample cleared every resume line.
    pub memory_headroom: AtomicBool,
    /// Cells shed since this process started. Monotonic, and only ever read
    /// by a human or a diagnostic -- placement uses the levels, not the rate.
    pub shed_cells: AtomicU64,
    /// Cold demand queued behind the activation ceiling, republished on every
    /// lease renewal for a rollout to pace on.
    pub restoring: AtomicU64,
    /// Set by `POST /rebalance/pause`. Published in the lease, where one
    /// paused node stops every donor in the fleet.
    pub rebalance_paused: AtomicBool,
    /// Set for the rest of the process once a drain begins, so a peer never
    /// hands a cell to a node that is giving its own away.
    pub draining: AtomicBool,
    /// This node's lease record as the store last confirmed it, and its expiry.
    lease: Mutex<Option<(u64, bytes::Bytes)>>,
}

impl LiveLoad {
    pub fn store_sample(&self, sample: HostMetricsSample) {
        *self.sample.lock().unwrap() = Some(sample);
    }

    /// The stored sample, or `None` before the first one arrives.
    pub(crate) fn stored_sample(&self) -> Option<HostMetricsSample> {
        *self.sample.lock().unwrap()
    }

    pub(crate) fn sample(&self) -> HostMetricsSample {
        self.sample.lock().unwrap().unwrap_or_default()
    }
}

impl BucketOwnership {
    /// Creates an adapter with an isolated lease pool and the process key
    /// advertised for challenge-bound direct probes.
    pub fn new(
        bucket: Bucket,
        lease_bucket: Bucket,
        node: String,
        probe_public_key: String,
    ) -> Self {
        Self {
            bucket,
            lease_bucket,
            lease_executor: None,
            node,
            probe_public_key,
            profile: std::sync::OnceLock::new(),
            lineage: std::sync::OnceLock::new(),
            release_tokens: Mutex::default(),
            live: Arc::new(LiveLoad::default()),
            lease_ttl_ms: 0,
            fleet_sample_ms: 5_000,
            #[cfg(all(test, cellule_internal_tests))]
            ambient_load_override: None,
            publication: Default::default(),
            own_log: std::sync::Mutex::new((0, None)),
            applied: tokio::sync::watch::channel((String::new(), 0)).0,
        }
    }

    pub(crate) fn profile(&self) -> Option<&std::sync::Arc<crate::node_log::Profile>> {
        self.profile.get().and_then(Option::as_ref)
    }

    pub(crate) async fn bind_profile(
        &self,
        root: &std::path::Path,
        policy: Option<crate::node_log::FleetDurabilityPolicy>,
        recovery_only: bool,
    ) -> anyhow::Result<()> {
        let profile =
            crate::node_log::Profile::bind(&self.bucket, root, &self.node, policy, recovery_only)
                .await?;
        anyhow::ensure!(
            self.lineage.get().is_none() && self.profile.set(profile).is_ok(),
            "late Fleet profile installation"
        );
        Ok(())
    }

    /// Capture the persistent node identity before actor/log construction.
    /// A missing root starts a new identity; it never certifies existing cells.
    pub async fn prepare_lineage(&self) -> anyhow::Result<&str> {
        if self.lineage.get().is_none() {
            let bucket = self.lease_bucket.clone();
            let key = format!("nodes/{}.json", self.node);
            let lineage = match self
                .lease_io(async move { load_json::<NodeLeaseWire>(&bucket, &key).await })
                .await?
            {
                Some((wire, _)) => {
                    anyhow::ensure!(
                        wire.node == self.node,
                        "node lineage root identity mismatch"
                    );
                    anyhow::ensure!(
                        wire.profile.as_deref() == self.profile().map(|p| p.digest.as_str()),
                        "node Fleet authority mismatch"
                    );
                    if let Some(profile) = self.profile() {
                        anyhow::ensure!(
                            wire.lineage == profile.policy.nodes[&self.node].disk,
                            "node Fleet disk changed"
                        );
                    }
                    PreparedNodeLineage {
                        value: wire.lineage,
                        retained_root: true,
                    }
                }
                None if self.profile().is_some() => PreparedNodeLineage {
                    value: self.profile().unwrap().policy.nodes[&self.node]
                        .disk
                        .clone(),
                    retained_root: false,
                },
                None => {
                    let mut bytes = [0u8; 16];
                    rand::RngCore::fill_bytes(&mut crate::asyncrt::rng("node_lineage"), &mut bytes);
                    PreparedNodeLineage {
                        value: bytes
                            .iter()
                            .map(|byte| format!("{byte:02x}"))
                            .collect::<String>(),
                        retained_root: false,
                    }
                }
            };
            let _ = self.lineage.set(lineage);
        }
        self.lineage().context("node lineage was not prepared")
    }

    pub fn log_session(&self) -> anyhow::Result<String> {
        Ok(format!(
            "{}/{}/{}",
            self.node,
            self.lineage().context("node lineage was not prepared")?,
            self.process_generation()
                .context("node process generation is missing")?
        ))
    }

    pub fn lineage(&self) -> Option<&str> {
        self.lineage.get().map(|prepared| prepared.value.as_str())
    }

    /// A root observed during identity capture cannot become first boot if
    /// it disappears before predecessor recovery reads its folded proof.
    pub(crate) fn retained_root_required(&self) -> bool {
        self.lineage
            .get()
            .is_some_and(|prepared| prepared.retained_root)
    }

    /// The lease lifetime this fleet renews on, used to decide which node
    /// records are still worth reading.
    pub fn with_fleet_sample_ms(mut self, sample_ms: u64) -> Self {
        self.fleet_sample_ms = sample_ms;
        self
    }

    pub fn with_lease_ttl_ms(mut self, ttl_ms: u64) -> Self {
        self.lease_ttl_ms = ttl_ms;
        self
    }

    /// Run every node-lease storage request on a dedicated executor, from the
    /// lineage read onward. A pooled connection is driven by the runtime that
    /// opened it, so this keeps both the requests and their connections off
    /// busy host and core workers. The executor must outlive the node's
    /// execution domain, which joins these requests at shutdown.
    pub fn with_lease_executor(mut self, executor: tokio::runtime::Handle) -> Self {
        self.lease_executor = Some(executor);
        self
    }

    /// One request on `lease_bucket`, on the lease executor when the node
    /// supplied one. Dropping the wait cancels the request, as dropping an
    /// inline request does, so a timed-out renewal stops where it did before.
    #[cfg(not(cellule_internal_tests))]
    async fn lease_io<T, F>(&self, request: F) -> anyhow::Result<T>
    where
        T: Send + 'static,
        F: std::future::Future<Output = anyhow::Result<T>> + Send + 'static,
    {
        match &self.lease_executor {
            Some(executor) => {
                LeaseTask(crate::asyncrt::try_spawn_on_executor(executor, request)?).await
            }
            None => request.await,
        }
    }

    /// The simulated harness runs no node thread, so its requests stay inline.
    #[cfg(cellule_internal_tests)]
    async fn lease_io<T, F>(&self, request: F) -> anyhow::Result<T>
    where
        T: Send + 'static,
        F: std::future::Future<Output = anyhow::Result<T>> + Send + 'static,
    {
        let _ = &self.lease_executor;
        request.await
    }

    #[cfg(all(test, cellule_internal_tests))]
    pub(crate) fn with_ambient_load_for_test(mut self, load: AmbientLoadSample) -> Self {
        self.ambient_load_override = Some(load);
        self
    }

    #[cfg(all(test, cellule_internal_tests))]
    pub(crate) fn load_sample_for_test(&self) -> NodeLoadWire {
        self.process_load()
    }

    pub(crate) fn node(&self) -> &str {
        &self.node
    }

    pub fn lease_ttl_ms(&self) -> u64 {
        self.lease_ttl_ms
    }

    /// The store's own transport, shared with the log tier. A fresh client
    /// costs tens of milliseconds of rustls setup at boot, and boot speed is
    /// load-bearing: the clean-reload resume window is the predecessor's
    /// remaining lease TTL, and two extra client constructions can consume
    /// enough of a short lease to prevent a clean reload.
    pub fn bucket_client(&self) -> Bucket {
        self.bucket.clone()
    }

    /// The counters this node publishes to its peers.
    pub fn live(&self) -> Arc<LiveLoad> {
        self.live.clone()
    }

    /// The storage scheme this adapter coordinates through (`s3` or `gs`),
    /// for the startup banner.
    pub fn storage_scheme(&self) -> &'static str {
        self.bucket.scheme()
    }

    /// Stable identity for this exact lease-writing process.
    pub fn process_generation(&self) -> Option<&str> {
        (!self.probe_public_key.is_empty()).then_some(self.probe_public_key.as_str())
    }

    pub async fn read_owner(&self, cell: &str) -> anyhow::Result<Option<OwnerRecord>> {
        let key = format!("cells/{cell}/own.json");
        let Some((owner, etag)) = load_json::<OwnerWireOwned>(&self.bucket, &key).await? else {
            return Ok(None);
        };
        if !owner.node.is_empty() {
            crate::machine::validate_node_name(&owner.node)?;
            validate_lineage(
                owner
                    .lineage
                    .as_deref()
                    .context("owned cell has no node lineage")?,
            )?;
        } else {
            anyhow::ensure!(owner.lineage.is_none(), "released owner carries a lineage");
        }
        let record = OwnerRecord {
            lineage: owner.lineage,
            node: (!owner.node.is_empty()).then_some(owner.node),
            epoch: owner.epoch,
            etag,
        };
        Ok(Some(record))
    }

    async fn has_cell_history(&self, cell: &str) -> anyhow::Result<bool> {
        // Include every epoch and the permanent retirement marker. The
        // store lists path components, so a sibling cell cannot match.
        self.bucket.list_any(&format!("cells/{cell}/ltx/")).await
    }

    pub async fn read_node_lease(&self, owner: &str) -> anyhow::Result<Option<NodeLeaseRecord>> {
        load_node_lease(&self.bucket, owner).await
    }

    /// Read this process's authority record through the isolated lease pool.
    pub async fn read_self_node_lease(
        &self,
        owner: &str,
    ) -> anyhow::Result<Option<NodeLeaseRecord>> {
        let started_us = lease_request_started_us();
        let bucket = self.lease_bucket.clone();
        let request_owner = owner.to_owned();
        let result = self
            .lease_io(async move { load_node_lease(&bucket, &request_owner).await })
            .await;
        log_lease_request(
            "node_lease_read",
            format_args!("nodes/{owner}.json"),
            self.lease_bucket.scheme(),
            started_us,
            match &result {
                Ok(Some(record)) => LeaseRequestOutcome::Found(record),
                Ok(None) => LeaseRequestOutcome::Missing,
                Err(error) => LeaseRequestOutcome::Error(error),
            },
        );
        result
    }

    /// Enumerate the fleet membership records used for advisory placement.
    /// The adapter owns pagination and bounded I/O concurrency; the core gets
    /// every decoded observation and owns all filtering and selection policy.
    pub async fn read_capacity_peers(&self) -> anyhow::Result<Vec<CapacityPeer>> {
        Ok(self
            .read_capacity_leases()
            .await?
            .into_iter()
            .map(NodeLeaseWire::into_capacity_peer)
            .collect())
    }

    pub(crate) async fn read_capacity_leases(&self) -> anyhow::Result<Vec<NodeLeaseWire>> {
        self.read_capacity_lease_bodies()
            .await?
            .iter()
            .map(|body| {
                serde_json::from_str(body.get()).with_context(|| {
                    format!(
                        "decode {}://{}/nodes/",
                        self.bucket.scheme(),
                        self.bucket.name
                    )
                })
            })
            .collect()
    }

    /// Every live lease record's body, checked to be JSON and nothing more.
    async fn read_capacity_lease_bodies(&self) -> anyhow::Result<Vec<Box<RawValue>>> {
        const READ_CONCURRENCY: usize = 16;
        let current_ms = now_ms();
        let mut nodes = Vec::new();
        for object in self.bucket.list("nodes/").await? {
            // A record nothing has rewritten in several lease lifetimes
            // belongs to a node that is not coming back. Skipping it here
            // is the difference between reading the live fleet and
            // reading every node that has ever run: the listing is what
            // the placement decision costs, and it is paid on every
            // unowned cell.
            if !capacity_record_is_recent(
                object.last_modified.timestamp(),
                current_ms,
                self.lease_ttl_ms,
            ) {
                continue;
            }
            let Some(node) = object
                .location
                .as_ref()
                .strip_prefix("nodes/")
                .and_then(|key| key.strip_suffix(".json"))
            else {
                continue;
            };
            if !node.is_empty() {
                nodes.push(node.to_string());
            }
        }
        nodes.sort();
        nodes.dedup();

        let mut reads = stream::iter(nodes.into_iter().map(|node| async move {
            let key = format!("nodes/{node}.json");
            Ok::<_, anyhow::Error>(
                load_json::<Box<RawValue>>(&self.bucket, &key)
                    .await?
                    .map(|(lease, _)| lease),
            )
        }))
        .buffer_unordered(READ_CONCURRENCY);
        let mut peers = Vec::new();
        while let Some(peer) = reads.next().await {
            if let Some(peer) = peer? {
                peers.push(peer);
            }
        }
        Ok(peers)
    }

    /// Read the shared fleet sample for placement at the configured interval.
    ///
    /// A fresh hit costs one GET. Contention permits one re-read, then a
    /// final GET only if the claim changed or a conditional write lost.
    /// If a stale sample identifies exactly one other member, one fresh
    /// lease GET can cover that peer without racing the periodic refresher.
    /// Only the claim winner scans node leases.
    pub async fn read_shared_capacity_view(&self) -> anyhow::Result<(u64, Vec<CapacityPeer>)> {
        let (view, peers, _) = self
            .read_capacity_sample(self.fleet_sample_ms, true)
            .await?;
        Ok((view, peers))
    }

    /// Observe the last published fleet sample without participating in refresh.
    ///
    /// Costs one GET, including during a refresh. The sample can be stale or
    /// absent. Use it for diagnostics only, never to grant placement or ownership.
    pub async fn published_capacity_sample(
        &self,
    ) -> anyhow::Result<Option<(u64, Vec<CapacityPeer>)>> {
        let Some(sample) = published_sample(&self.bucket).await? else {
            return Ok(None);
        };
        let (at, peers, _) = sample.taken()?;
        Ok(Some((at, peers)))
    }

    /// Read the periodic fleet sample shared by balancing and format checks.
    /// One conditional claim admits a refresher; other nodes read its result.
    /// This bounds periodic lease GETs to one fleet scan instead of one scan
    /// per node. Readiness and lease authority use direct reads.
    /// An unavailable sample is an error, never permission to use stale data
    /// or fall back to a fleet scan on every reader.
    ///
    /// Returns the instant the sample was taken with the peers. A caller
    /// judges lease expiry at that instant, not at its own clock: the copied
    /// leases age while the real nodes keep renewing, and nodes started
    /// together renew in lock-step, so a view a few seconds old shows every
    /// lease dead in the same second. On the 2026-09-05 fleet a reader that
    /// judged at its own clock closed its format gate on a third of its
    /// ticks and skipped balancing on them.
    pub async fn read_shared_capacity_peers(
        &self,
        sample_ms: u64,
    ) -> anyhow::Result<(u64, Vec<CapacityPeer>)> {
        let (view, peers, _) = self.read_balance_view(sample_ms).await?;
        Ok((view, peers))
    }

    pub(crate) fn balance(
        &self,
        planner: &mut cellule_logic::rebalance::Planner,
        view: &BalanceView,
        settled: u64,
        capacity: usize,
    ) -> Option<usize> {
        use cellule_logic::rebalance::{Decision, COOLDOWN_MS};
        let (view_ms, peers, pressure) = view;
        let current = now_ms();
        let ttl = self.lease_ttl_ms();
        if peers
            .iter()
            .any(|p| p.expires_ms > *view_ms && p.sampled_ms <= settled)
        {
            return None;
        }
        // Count-only deployments judge the shared lease view at its
        // original instant. Pressure recommendations also require freshness
        // at dispatch, including every member still present in that view.
        let current = if pressure.is_empty() {
            *view_ms
        } else {
            current
        };
        if peers
            .iter()
            .any(|p| p.expires_ms > *view_ms && p.expires_ms <= current)
        {
            return None;
        }
        match planner.plan(peers, pressure, &self.node, current, ttl, capacity) {
            Decision::Hold => None,
            Decision::Weighted(count) => Some(count),
            Decision::Pinned(gap_bp) => {
                tracing::info!(
                    event = "ownership_pressure_pinned",
                    gap_bp,
                    "hot owner cannot split active work or exceed count margin"
                );
                None
            }
            Decision::Recommend(target, gap_bp) => {
                tracing::info!(event = "ownership_pressure_recommendation", %target, gap_bp);
                None
            }
            Decision::Transfer(target, gap_bp) => {
                tracing::info!(event = "ownership_pressure_move", %target, gap_bp);
                *self.live.nominated.lock().unwrap() =
                    Some((target, current.saturating_add(COOLDOWN_MS)));
                Some(1)
            }
        }
    }

    pub(crate) async fn handoff_view(&self) -> anyhow::Result<BalanceView> {
        Ok(balance_view(now_ms(), self.read_capacity_leases().await?))
    }

    pub(crate) async fn read_balance_view(&self, sample_ms: u64) -> anyhow::Result<BalanceView> {
        self.read_capacity_sample(sample_ms, false).await
    }

    async fn read_capacity_sample(
        &self,
        sample_ms: u64,
        placement: bool,
    ) -> anyhow::Result<BalanceView> {
        anyhow::ensure!(sample_ms > 0, "the fleet sample interval must be positive");
        let mut pending = None;
        let delay_ms = sample_ms.div_ceil(2).min(50);

        // Periodic readers have another tick. A placement can see two
        // different refreshers or lose the second CAS. Give that winner a
        // final read-only observation, never a third attempt to claim.
        const CLAIM_ATTEMPTS: usize = 2;
        let reads = CLAIM_ATTEMPTS + usize::from(placement);
        for attempt in 0..reads {
            if attempt != 0 {
                crate::asyncrt::sleep(std::time::Duration::from_millis(delay_ms)).await;
            }
            let current =
                load_json::<CapacitySampleWire>(&self.bucket, CAPACITY_SAMPLE_KEY).await?;
            let now = now_ms();
            let (token, previous, refreshing) = match current {
                Some((CapacitySampleWire::Ready(sample), token)) => {
                    if sample.age_ms(now).is_some_and(|age| age < sample_ms) {
                        return sample.taken_for(Some(&self.live));
                    }
                    (Some(token), Some(sample), false)
                }
                Some((
                    CapacitySampleWire::Refreshing {
                        expires_ms,
                        previous,
                    },
                    token,
                )) => {
                    // Synchronized ticks can displace a sample already two
                    // intervals old. Bound its use even under a stalled claim.
                    let limit = sample_ms.saturating_mul(CAPACITY_PREVIOUS_INTERVALS);
                    if let Some(sample) = previous.as_ref().filter(|sample| {
                        expires_ms > now && sample.age_ms(now).is_some_and(|age| age < limit)
                    }) {
                        return sample.taken_for(Some(&self.live));
                    }
                    (Some(token), previous, expires_ms > now)
                }
                None => (None, None, false),
            };
            if attempt == CLAIM_ATTEMPTS {
                break;
            }
            if let Some(sample) = previous.as_ref().filter(|_| placement) {
                if let Some(node) = sample.only_peer(&self.node, now)? {
                    return self.read_placement_peer(&node, sample_ms).await;
                }
            }
            if refreshing {
                if pending == token {
                    break;
                }
                pending = token;
                continue;
            }
            if let Some(view) = self
                .refresh_capacity_sample(now, sample_ms, token.as_deref(), previous)
                .await?
            {
                return Ok(view);
            }
        }
        anyhow::bail!("another node claimed the fleet sample refresh")
    }

    // A slow publication can already be stale by the time a reader sees it.
    // The old membership supplies only the key. Never reuse its address,
    // load or slots, or return this observation to balancing or format checks.
    async fn read_placement_peer(&self, node: &str, sample_ms: u64) -> anyhow::Result<BalanceView> {
        let key = format!("nodes/{node}.json");
        let start = now_ms();
        let (lease, _) = load_json::<NodeLeaseWire>(&self.bucket, &key)
            .await?
            .context("placement peer lease disappeared")?;
        let now = now_ms();
        anyhow::ensure!(
            lease.node == node
                && lease.expires_ms > now
                && now.checked_sub(start).is_some_and(|age| age < sample_ms),
            "placement peer lease is mismatched or expired",
        );
        Ok(balance_view(start, vec![lease]))
    }

    async fn refresh_capacity_sample(
        &self,
        now: u64,
        sample_ms: u64,
        token: Option<&str>,
        previous: Option<CapacitySample>,
    ) -> anyhow::Result<Option<BalanceView>> {
        let expires_ms = now.saturating_add(capacity_claim_ms(sample_ms));
        let claim = CapacitySampleWire::Refreshing {
            expires_ms,
            previous: previous.clone(),
        };
        let Some(claim_token) = self
            .bucket
            .put_cas(CAPACITY_SAMPLE_KEY, serde_json::to_vec(&claim)?, token)
            .await?
        else {
            return Ok(None);
        };
        anyhow::ensure!(
            now_ms() < expires_ms,
            "the fleet sample refresh claim expired"
        );

        // Stamp before the listing, not after the GETs: slow I/O must not
        // turn an old membership view into a newly fresh format permission.
        let started_ms = now_ms();
        // An empty scan is a lost fleet, never an empty one. The refresher is
        // itself a live member, so its own record is always there to read, and
        // a scan that returns nothing means the listing did not answer for the
        // prefix rather than that the fleet has no nodes. Published as a fresh
        // sample the empty result is worse than no sample at all: every reader
        // believes it for a whole interval, a node at its residency cap finds
        // no peer with room, and it sheds a live resident for a placement a
        // peer would have taken -- which leaves that cell unowned with its
        // epoch retained. Fail the refresh instead, which restores the
        // previous sample under the claim and makes the next reader scan
        // again at once.
        let scan = self.read_capacity_lease_bodies().await.and_then(|leases| {
            anyhow::ensure!(
                !leases.is_empty(),
                "the fleet sample scan found no live node lease",
            );
            Ok(leases)
        });
        let leases = match scan {
            Ok(leases) => leases,
            Err(error) => {
                // Give the previous sample back under the claim. The next
                // reader then claims again at once instead of every node
                // waiting out the claim with a closed gate.
                if let Some(previous) = previous {
                    let restored = CapacitySampleWire::Ready(previous);
                    let _ = self
                        .bucket
                        .put_cas(
                            CAPACITY_SAMPLE_KEY,
                            serde_json::to_vec(&restored)?,
                            Some(&claim_token),
                        )
                        .await;
                }
                return Err(error);
            }
        };
        let sample = CapacitySample { started_ms, leases };
        // An expired refresher can finish after its successor. Matching the
        // claim token prevents it from overwriting that successor's sample.
        self.bucket
            .put_cas(
                CAPACITY_SAMPLE_KEY,
                serde_json::to_vec(&CapacitySampleWire::Ready(sample.clone()))?,
                Some(&claim_token),
            )
            .await?
            .context("the fleet sample refresh claim was replaced")?;
        let now = now_ms();
        anyhow::ensure!(
            now < expires_ms && sample.age_ms(now).is_some_and(|age| age < sample_ms),
            "the fleet sample expired during refresh",
        );
        tracing::info!(
            event = "fleet_sample_refreshed",
            leases = sample.leases.len(),
            elapsed_ms = now.saturating_sub(started_ms),
            "refreshed the shared fleet sample"
        );
        sample.taken_for(Some(&self.live)).map(Some)
    }

    /// Publish a cell as unowned, keeping its epoch.
    ///
    /// A known claim token saves a GET. The store still checks the exact
    /// version at the write. A missing token or a clean rejection requires
    /// a full identity check, including after a same-owner rewrite.
    pub async fn release_owner(&self, cell: &str, epoch: u64) -> anyhow::Result<CasOutcome> {
        let key = format!("cells/{cell}/own.json");
        let body = bytes::Bytes::from(serde_json::to_vec(&OwnerWire {
            lineage: None,
            node: "",
            epoch,
        })?);
        let claimed = self.release_tokens.lock().unwrap().take(cell, epoch);
        if let Some(token) = claimed {
            // Consume the hint before I/O. Cancellation or an ambiguous PUT
            // must leave the next attempt on the authoritative read path.
            if self
                .bucket
                .put_cas(&key, body.clone(), Some(&token))
                .await?
                .is_some()
            {
                return Ok(CasOutcome::Applied);
            }
        }
        let Some(current) = self.read_owner(cell).await? else {
            return Ok(CasOutcome::Rejected);
        };
        if current.node.as_deref() != Some(self.node.as_str())
            || current.lineage.as_deref() != self.lineage()
            || current.epoch != epoch
        {
            return Ok(CasOutcome::Rejected);
        }
        match self.bucket.put_cas(&key, body, Some(&current.etag)).await? {
            Some(_) => Ok(CasOutcome::Applied),
            None => Ok(CasOutcome::Rejected),
        }
    }

    pub async fn cas_owner(
        &self,
        cell: &str,
        guard: CasGuard,
        epoch: u64,
    ) -> anyhow::Result<CasOutcome> {
        self.claim_owner(cell, guard, epoch, std::future::ready(Ok(())))
            .await
            .map_err(LeaseCasError::into_error)
    }

    /// Claim a cell, unless `admitted` refuses that. The owner record stays as
    /// it is until this answer is known.
    pub(crate) async fn claim_owner(
        &self,
        cell: &str,
        guard: CasGuard,
        epoch: u64,
        admitted: impl std::future::Future<Output = anyhow::Result<()>>,
    ) -> Result<CasOutcome, LeaseCasError> {
        // A release can now skip the decoder's node-name check.
        crate::machine::validate_node_name(&self.node).map_err(LeaseCasError::NotCommitted)?;
        let key = format!("cells/{cell}/own.json");
        if let Some(profile) = self.profile() {
            let (state, _) = crate::fleet_admission::Registry::read(
                &self.bucket,
                &self.node,
                &profile.policy.nodes[&self.node].disk,
                &profile.digest,
            )
            .await
            .map_err(LeaseCasError::NotCommitted)?;
            if state.retirement.is_some() {
                return Err(LeaseCasError::NotCommitted(anyhow::anyhow!(
                    "frozen Fleet disk cannot claim cells"
                )));
            }
        }
        let body = serde_json::to_vec(&OwnerWire {
            lineage: Some(
                self.lineage()
                    .context("owner write before node lineage preparation")
                    .map_err(LeaseCasError::NotCommitted)?,
            ),
            node: &self.node,
            epoch,
        })
        .map_err(|error| LeaseCasError::NotCommitted(error.into()))?;
        let etag = match &guard {
            CasGuard::Absent => {
                // Only a cell without history may start at epoch one. The
                // lookup did not ask for it, and placement can delay the
                // claim long after the lookup. Neither question needs the
                // other's answer, so ask both at once.
                let ((), history) =
                    futures_util::future::try_join(admitted, self.has_cell_history(cell))
                        .await
                        .map_err(LeaseCasError::NotCommitted)?;
                if history {
                    // A creator publishes its record before its first row.
                    // So either a second read finds that record, and the
                    // actor follows its owner, or the record was lost.
                    return match self.read_owner(cell).await {
                        Ok(Some(_)) => Ok(CasOutcome::Rejected),
                        Ok(None) => Err(LeaseCasError::NotCommitted(anyhow::anyhow!(
                            "refusing fresh claim: {key} missing with retained LTX history"
                        ))),
                        Err(error) => Err(LeaseCasError::NotCommitted(error)),
                    };
                }
                None
            }
            CasGuard::Match(etag) => {
                admitted.await.map_err(LeaseCasError::NotCommitted)?;
                Some(etag.as_str())
            }
        };
        match self
            .bucket
            .put_cas(&key, body, etag)
            .await
            .map_err(LeaseCasError::Ambiguous)?
        {
            Some(token) => {
                self.release_tokens
                    .lock()
                    .unwrap()
                    .remember(cell, epoch, token);
                Ok(CasOutcome::Applied)
            }
            None => Ok(CasOutcome::Rejected),
        }
    }

    pub async fn cas_node_lease(
        &self,
        guard: CasGuard,
        record: &NodeLeaseRecord,
        stamped: &mut Option<cellule_logic::log_tier::LogState>,
    ) -> Result<LeaseCasOutcome, LeaseCasError> {
        let mut phase = LeaseWritePhase::Preparing;
        self.cas_node_lease_tracked(guard, record, stamped, &mut phase)
            .await
    }

    pub(crate) async fn cas_node_lease_tracked(
        &self,
        guard: CasGuard,
        record: &NodeLeaseRecord,
        stamped: &mut Option<cellule_logic::log_tier::LogState>,
        phase: &mut LeaseWritePhase,
    ) -> Result<LeaseCasOutcome, LeaseCasError> {
        // These guards stop the attempt before the transport, so the
        // record in the store is untouched and the core needs no readback
        // to learn that.
        if self.probe_public_key.is_empty() {
            return Err(LeaseCasError::NotCommitted(anyhow::anyhow!(
                "refusing to publish a node lease without a signed-probe key"
            )));
        }
        if record.node != self.node || record.generation != self.probe_public_key {
            return Err(LeaseCasError::NotCommitted(anyhow::anyhow!(
                "node lease must match its writer's node and process generation"
            )));
        }
        if record.lineage.as_deref() != self.lineage() || self.lineage().is_none() {
            return Err(LeaseCasError::NotCommitted(anyhow::anyhow!(
                "node lease lineage must match its prepared writer"
            )));
        }
        // A rejected stale match can be followed by an absent readback even
        // after predecessor recovery succeeded. Capturing a retained root
        // requires preserving it; that readback cannot turn this writer into
        // first boot and recreate the root with the retained lineage.
        if self.retained_root_required() && matches!(&guard, CasGuard::Absent) {
            return Err(LeaseCasError::NotCommitted(anyhow::anyhow!(
                "refusing to recreate a retained node lease after root loss"
            )));
        }
        let key = format!("nodes/{}.json", self.node);
        // Snapshot the folded log ONCE, before serialization: the applied
        // notification below reports THIS seq — the identity of the body
        // that landed — never a re-read of the slot.
        let (log_seq, mut log) = self.own_log.lock().unwrap().clone();
        if self.profile().is_some() && self.applied.borrow().1 < log_seq {
            if let Some(desired) = log.as_ref() {
                let CasGuard::Match(token) = &guard else {
                    return Err(LeaseCasError::NotCommitted(anyhow::anyhow!(
                        "protected publication requires a predecessor"
                    )));
                };
                // Both protected reads are part of the renewal's authority
                // budget. Keep them and their pooled connections on the
                // lease executor just like the write and its readback.
                *phase = LeaseWritePhase::Predecessor;
                let bucket = self.lease_bucket.clone();
                let node = self.node.clone();
                let generation = record.generation.clone();
                let token = token.clone();
                let desired = desired.clone();
                if let Some(prior) = self
                    .lease_io(async move {
                        crate::fleet_admission::predecessor(
                            &bucket,
                            &node,
                            &generation,
                            &token,
                            &desired,
                        )
                        .await
                    })
                    .await
                    .map_err(LeaseCasError::NotCommitted)?
                {
                    let mut slot = self.own_log.lock().unwrap();
                    if slot.0 != log_seq {
                        return Err(LeaseCasError::NotCommitted(anyhow::anyhow!(
                            "superseded publication"
                        )));
                    }
                    slot.1 = prior.clone();
                    log = prior;
                }
            }
        }
        let mut load = self.process_load();
        if let Some(profile) = self.profile() {
            *phase = LeaseWritePhase::Registry;
            let bucket = self.lease_bucket.clone();
            let node = self.node.clone();
            let profile = profile.clone();
            let retirement = self
                .lease_io(async move {
                    let (state, _) = crate::fleet_admission::Registry::read(
                        &bucket,
                        &node,
                        &profile.policy.nodes[&node].disk,
                        &profile.digest,
                    )
                    .await?;
                    Ok(state.retirement)
                })
                .await
                .map_err(LeaseCasError::NotCommitted)?;
            if let Some(operation) = retirement {
                if operation.generation != record.generation {
                    return Err(LeaseCasError::NotCommitted(anyhow::anyhow!(
                        "frozen Fleet disk cannot restart"
                    )));
                }
                load.draining = Some(true);
            }
            load.publication = Some(
                self.publication
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            );
        }
        // Stamp the actual body before submission so a caller timing out
        // during the write can compare the right state on readback.
        *stamped = log_state_from_wire(&log);
        let body = serde_json::to_vec(&NodeLeaseWire {
            profile: self.profile().map(|p| p.digest.clone()),
            lineage: self.lineage().unwrap().to_owned(),
            node: record.node.clone(),
            expires_ms: record.expires_ms,
            addr: record.addr.clone(),
            probe_public_key: self.probe_public_key.clone(),
            peer_protocol: record.peer_protocol,
            paced_handoff: true,
            generation: record.generation.clone(),
            discovery: self
                .live
                .discovery
                .lock()
                .as_ref()
                .map(|offer| offer.wire.clone()),
            load,
            // The CORE's lease writes carry the folded log through
            // UNCHANGED: the full object lives in own_log, written only by
            // the log tier's own core-mediated updates.
            log,
        })
        .map_err(|error| LeaseCasError::NotCommitted(error.into()))?;
        let body = bytes::Bytes::from(body);
        let lease = (record.expires_ms, body.clone());
        let etag = match &guard {
            CasGuard::Absent => None,
            CasGuard::Match(etag) => Some(etag.clone()),
        };
        let started_us = lease_request_started_us();
        // Keep native phase evidence attached to this node's lease even when
        // the caller times out before the blocking store operation completes.
        let bucket = self.lease_bucket.clone();
        let request_key = key.clone();
        let span = tracing::debug_span!(target: "store", "node_lease_store", node = %self.node);
        // Mark submission before the executor can dispatch even one byte.
        *phase = LeaseWritePhase::Submitted;
        let written = self
            .lease_io(async move {
                bucket
                    .put_cas(&request_key, body, etag.as_deref())
                    .instrument(span)
                    .await
            })
            .await;
        log_lease_request(
            "node_lease_write",
            format_args!("{key}"),
            self.lease_bucket.scheme(),
            started_us,
            match &written {
                Ok(Some(_)) => LeaseRequestOutcome::Applied,
                Ok(None) => LeaseRequestOutcome::Rejected,
                Err(error) => LeaseRequestOutcome::Error(error),
            },
        );
        // `put_cas` folds a clean 412/409 into `Ok(None)`, so every failure
        // left here either carries a store answer that proves no object was
        // written, or describes a write that can have committed.
        let applied = written.map_err(|error| {
            if crate::bucket::cas_write_did_not_commit(&error) {
                LeaseCasError::NotCommitted(error)
            } else {
                LeaseCasError::Ambiguous(error)
            }
        })?;
        match applied {
            Some(etag) => {
                *self.live.lease.lock().unwrap() = Some(lease);
                self.applied.send_replace((etag.clone(), log_seq));
                Ok(LeaseCasOutcome::Applied { etag })
            }
            None => {
                // The record is not the one that this node knows, so no peer
                // may hear of the lease that it believed to hold.
                *self.live.lease.lock().unwrap() = None;
                Ok(LeaseCasOutcome::Rejected)
            }
        }
    }

    fn process_load(&self) -> NodeLoadWire {
        #[cfg(all(test, cellule_internal_tests))]
        if let Some(ambient) = &self.ambient_load_override {
            let rss_bytes = ambient.rss_bytes.max(1);
            return NodeLoadWire {
                publication: None,
                owner_load: None,
                follower_pressure: self.profile().map(|p| p.pressure()),
                sampled_ms: now_ms(),
                owned_cells: owned_cells(&self.live),
                placement_weight: placement_weight(&self.live),
                bucket_format: Some(cellule_logic::format::BUCKET_FORMAT),
                resident_cells: self.live.resident_cells.load(Ordering::Relaxed),
                host_websockets: self.live.host_websockets.load(Ordering::Relaxed),
                rss_bytes,
                in_use_bytes: Some(ambient.in_use_bytes.max(1).min(rss_bytes)),
                cgroup_working_set_bytes: ambient.cgroup_working_set_bytes,
                cgroup_current_bytes: ambient.cgroup_current_bytes,
                cpu_percent_x100: self.live.sample().cpu_percent_x100,
                open_fds: ambient.open_fds,
                fd_limit: ambient.fd_limit,
                pressured: self.live.pressured.load(Ordering::Relaxed),
                memory_headroom: Some(self.live.memory_headroom.load(Ordering::Relaxed)),
                shed_cells: self.live.shed_cells.load(Ordering::Relaxed),
                restoring: self.live.restoring.load(Ordering::Relaxed),
                rebalance_paused: Some(self.live.rebalance_paused.load(Ordering::Relaxed)),
                draining: Some(self.live.draining.load(Ordering::Relaxed)),
                linux_runtime: None,
                native_container_slots: None,
                container_instances: Default::default(),
            };
        }
        let mut load = process_load(&self.live);
        load.follower_pressure = self.profile().map(|p| p.pressure());
        if load.follower_pressure.is_some() {
            load.owner_load = *self.live.owner_load.lock().unwrap();
            if let Some(host) = &mut load.owner_load {
                host.cooldown_until_ms = self
                    .live
                    .nominated
                    .lock()
                    .unwrap()
                    .as_ref()
                    .map_or(0, |(_, until)| *until);
            }
        }
        load
    }
}

#[cfg(all(test, cellule_internal_tests))]
mod internal_tests {
    include!(env!("CELLULE_INTERNAL_OWNERSHIP_STORE_TESTS"));
}

#[cfg(all(test, not(cellule_internal_tests)))]
#[path = "ownership_tests.rs"]
mod tests;

/// A lease request on the lease executor. Dropping it aborts the request.
#[cfg(not(cellule_internal_tests))]
struct LeaseTask<T>(crate::asyncrt::TaskHandle<anyhow::Result<T>>);

#[cfg(not(cellule_internal_tests))]
impl<T> std::future::Future for LeaseTask<T> {
    type Output = anyhow::Result<T>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        std::pin::Pin::new(&mut self.0).poll(context).map(|joined| {
            joined.map_err(|failed| {
                anyhow::anyhow!("node lease request task failed: {}", failed.message)
            })?
        })
    }
}

#[cfg(not(cellule_internal_tests))]
impl<T> Drop for LeaseTask<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl BucketOwnership {
    /// Replace the folded log object the next lease write carries and
    /// return its publish seq. The caller nudges a renewal and awaits
    /// `applied_log` reaching that seq; the store never initiates writes.
    pub(crate) fn set_own_log(&self, log: Option<NodeLogWire>) -> u64 {
        let mut slot = self.own_log.lock().unwrap();
        slot.0 += 1;
        slot.1 = log;
        slot.0
    }

    pub(crate) fn own_log(&self) -> Option<NodeLogWire> {
        self.own_log.lock().unwrap().1.clone()
    }

    pub(crate) fn applied_log(&self) -> tokio::sync::watch::Receiver<(String, u64)> {
        self.applied.subscribe()
    }
}

/// The class of a completed node-lease store request.
///
/// A fence names the lease state the core observed, not the store request
/// that produced it. A removed record, a replaced record and a failed read
/// are three different operator problems, so the class has to survive to the
/// log line.
enum LeaseRequestOutcome<'a> {
    Found(&'a NodeLeaseRecord),
    Missing,
    Applied,
    Rejected,
    Error(&'a anyhow::Error),
}

impl LeaseRequestOutcome<'_> {
    fn class(&self) -> &'static str {
        match self {
            Self::Found(_) => "found",
            Self::Missing => "missing",
            Self::Applied => "applied",
            Self::Rejected => "rejected",
            Self::Error(_) => "error",
        }
    }
}

/// Sample the domain clock only when the `store` target is on.
///
/// The lease path runs a few requests per TTL, so the sample is not a
/// throughput concern. It is a determinism concern: an unconditional clock
/// read in the adapter is an execution-domain effect that the simulator would
/// have to account for on every run, including the runs that never log.
fn lease_request_started_us() -> Option<u64> {
    lease_request_logging_on().then(crate::asyncrt::mono_us)
}

fn lease_request_logging_on() -> bool {
    tracing::enabled!(target: "store", tracing::Level::DEBUG)
}

/// Report one completed node-lease store request on the opt-in `store` target.
///
/// The target is off under the default `info` filter, and
/// `RUST_LOG=cellule=info,store=debug` turns it on. A dedicated target rather
/// than a `CELLULE_*` variable keeps the switch on the mechanism operators
/// already use for the `timing` target, so this adds no configuration surface.
fn log_lease_request(
    event: &'static str,
    key: std::fmt::Arguments<'_>,
    scheme: &str,
    started_us: Option<u64>,
    outcome: LeaseRequestOutcome<'_>,
) {
    let Some(started_us) = started_us else {
        return;
    };
    // The full chain, because the class an operator needs is usually in a
    // source: a 403 and a connection reset both arrive as a read error.
    let error = match &outcome {
        LeaseRequestOutcome::Error(error) => Some(format!("{error:#}")),
        _ => None,
    };
    // A generation can span several ambiguous attempts. Record the body
    // observed on readback without disclosing the conditional write token.
    let found = match &outcome {
        LeaseRequestOutcome::Found(record) => Some(*record),
        _ => None,
    };
    tracing::debug!(
        target: "store",
        event,
        outcome = outcome.class(),
        key = %key,
        scheme,
        duration_us = crate::asyncrt::mono_us().saturating_sub(started_us),
        generation = found.map(|record| record.generation.as_str()),
        expires_ms = found.map(|record| record.expires_ms),
        log_state = found.map(|record| tracing::field::debug(record.log_state)),
        error = error.as_deref(),
        "node lease store request completed"
    );
}

pub(crate) async fn load_node_lease(
    bucket: &Bucket,
    owner: &str,
) -> anyhow::Result<Option<NodeLeaseRecord>> {
    let key = format!("nodes/{owner}.json");
    Ok(load_json::<NodeLeaseWire>(bucket, &key)
        .await?
        .map(|(lease, etag)| lease.into_record(etag)))
}

async fn published_sample(bucket: &Bucket) -> anyhow::Result<Option<CapacitySample>> {
    Ok(
        match load_json::<CapacitySampleWire>(bucket, CAPACITY_SAMPLE_KEY).await? {
            Some((CapacitySampleWire::Ready(sample), _)) => Some(sample),
            // A refresh temporarily displaces the last published sample.
            Some((CapacitySampleWire::Refreshing { previous, .. }, _)) => previous,
            None => None,
        },
    )
}

/// The running containers of `class` on every fleet node except
/// `exclude_node`, summed from the shared capacity sample. The caller adds
/// its own live count, which the sample may not carry yet, so a node always
/// sees its own containers. One read of the sample, no per-node fetch: the
/// sample already holds every lease body. Best effort, and at most one
/// refresh interval stale, so two nodes starting the same class at once can
/// briefly exceed `max_instances` and converge on the next refresh, which
/// the container design accepts. A missing or unreadable sample counts no
/// peers.
pub async fn fleet_class_instances(bucket: &Bucket, class: &str, exclude_node: &str) -> u64 {
    let Ok(Some(sample)) = published_sample(bucket).await else {
        return 0;
    };
    sample
        .leases
        .iter()
        .filter_map(|lease| serde_json::from_str::<NodeLeaseWire>(lease.get()).ok())
        .filter(|lease| lease.node != exclude_node)
        .filter_map(|lease| lease.load.container_instances.get(class).copied())
        .sum()
}

async fn load_json<T: for<'de> Deserialize<'de>>(
    bucket: &Bucket,
    key: &str,
) -> anyhow::Result<Option<(T, String)>> {
    let Some((bytes, etag)) = bucket.get(key).await? else {
        return Ok(None);
    };
    let value = serde_json::from_slice(&bytes)
        .with_context(|| format!("decode {}://{}/{key}", bucket.scheme(), bucket.name))?;
    Ok(Some((value, etag)))
}

fn owned_cells(live: &LiveLoad) -> Option<usize> {
    live.ownership_confirmed
        .load(Ordering::Relaxed)
        .then(|| live.owned_cells.load(Ordering::Relaxed))
}

fn placement_weight(live: &LiveLoad) -> Option<u64> {
    let weight = live.placement_weight.load(Ordering::Relaxed);
    (weight > 0).then_some(weight)
}

/// Build the node load record from live counters and stored resource values.
/// `/state` uses this record for `node_load`, and reports raw memory separately.
pub(crate) fn process_load(live: &LiveLoad) -> NodeLoadWire {
    // One stored sample for both numbers. Resampling RSS here would pair two
    // instants and report allocator retention that never occurred.
    let sample = live.sample();
    // A 1-byte floor is the sentinel before a sample or on a platform without /proc.
    // Both numbers take it, so the in-use figure can never read as zero beside
    // a real resident set size.
    let rss_bytes = sample.rss_bytes.max(1);
    let in_use_bytes = sample.in_use_bytes.max(1).min(rss_bytes);

    NodeLoadWire {
        publication: None,
        owner_load: None,
        follower_pressure: None,
        // Version the whole record, including live counters. Reusing the resource
        // sample's time would retain peers' capacity reservations across renewals.
        sampled_ms: now_ms(),
        owned_cells: owned_cells(live),
        placement_weight: placement_weight(live),
        bucket_format: Some(cellule_logic::format::BUCKET_FORMAT),
        rss_bytes,
        in_use_bytes: Some(in_use_bytes),
        cgroup_working_set_bytes: sample.cgroup_working_set_bytes,
        cgroup_current_bytes: sample.cgroup_current_bytes,
        open_fds: sample.open_fds,
        fd_limit: sample.fd_limit,
        cpu_percent_x100: sample.cpu_percent_x100,
        resident_cells: live.resident_cells.load(Ordering::Relaxed),
        host_websockets: live.host_websockets.load(Ordering::Relaxed),
        pressured: live.pressured.load(Ordering::Relaxed),
        memory_headroom: Some(live.memory_headroom.load(Ordering::Relaxed)),
        shed_cells: live.shed_cells.load(Ordering::Relaxed),
        restoring: live.restoring.load(Ordering::Relaxed),
        rebalance_paused: Some(live.rebalance_paused.load(Ordering::Relaxed)),
        draining: Some(live.draining.load(Ordering::Relaxed)),
        // Published each renewal, so a peer sees a start or stop within a
        // renewal and a sample refresh. Empty on a node with no engine.
        linux_runtime: crate::application::containers::LinuxRuntimeLoad::sample(),
        native_container_slots: Some(crate::container::available_instances_by_class()),
        container_instances: crate::container::running_instances_by_class(),
    }
}

pub(crate) fn validate_lineage(lineage: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        lineage.len() == 32
            && lineage
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
        "invalid node lineage"
    );
    Ok(())
}
