// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Modified for Cellule.

//! The in-fleet replicated log tier. Each node sends captured LTX rows to
//! a follower ensemble through the supplied authenticated transport. A write
//! is proven by follower fsyncs or by ordinary bucket upload, whichever wins.
//! The ensemble and acknowledgement history live in the leader's node lease;
//! every log session is identified by `<node>/<lineage>/<generation>`.
//!
//! Append data and ranged recovery tails use binary framing. Recovery requires
//! a complete retained range from a sealed follower before certifying its data.
//! The original entries-only tail protocol is unsupported. Policy and peer
//! transport are fixed at construction for every replacement ensemble.
//!
//! [`NodeLogManager::from_environment`] is the CLI adapter. Construct the
//! manager in the replication's domain and call [`NodeLogManager::recover_self`]
//! before installing the node's lease. Retain one [`DurabilityOwner`] to own the
//! coupled log and replication tasks. Its local shutdown joins those tasks after
//! runtime admission has stopped; a complete application shutdown must first
//! drain accepted writes and preserve ownership and recovery invariants. Closing
//! an execution domain forcibly cancels its work and provides no durability
//! drain proof.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;

use anyhow::anyhow;
use anyhow::Context;
use cellule_logic::log_evict::Search;
use cellule_logic::log_tier;
use cellule_logic::log_tier::LogState;
use tracing::info;
use tracing::warn;

use futures_util::FutureExt;
use futures_util::StreamExt;

use self::lane_batch::LaneBatch;
use crate::bucket::Bucket;
use crate::log_options::LogOptions;
use crate::ltx_repl::ShipEntry;
use crate::peer_auth::PeerAuth;
use crate::replication_work::{Lease as WorkLease, Pool as WorkPool};

mod bundle_budget;
#[cfg(test)]
mod bundle_index_tests;
#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod bundle_scan_tests;
mod bundle_snapshot;
mod command;
#[cfg(test)]
mod follower_batch_tests;
#[cfg(test)]
mod follower_crash_tests;
mod follower_file;
mod follower_index;
mod follower_journal;
mod follower_state;
mod follower_upkeep;
#[cfg(test)]
mod history_deletion_tests;
mod lane_batch;
pub(crate) mod latency;
mod profile;
mod work;
pub(crate) use profile::Profile;
pub use profile::{FleetDisk, FleetDurabilityPolicy};
mod recovery_bundles;
mod recovery_members;
mod recovery_progress;
mod recovery_rows;
mod recruitment;
mod reply_reader;
mod startup_retry;
#[cfg(test)]
mod stream_lane_tests;
mod tail_stream;

pub use tail_stream::serve_tail_stream;

/// The one peer-POST boundary used by the node log.
///
/// Applications can retain their HTTP pools through [`SignedPeerTransport`]
/// or supply another transport. A custom transport must authenticate peer
/// identity and protocol on both ends; the log manager trusts this boundary.
pub trait LogTransport: Send + Sync + 'static {
    fn post<'a>(
        &'a self,
        node: &'a str,
        addr: &'a str,
        path: &'a str,
        body: Vec<u8>,
        deadline: Option<std::time::Duration>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = anyhow::Result<bytes::Bytes>> + Send + 'a>,
    >;

    /// Open an authenticated duplex for ordered appends or immutable recovery
    /// snapshots. Recovery requires this capability; there is no buffered tail
    /// POST fallback. The default refuses unsupported custom transports.
    fn open_stream<'a>(
        &'a self,
        node: &'a str,
        addr: &'a str,
        path: &'a str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = anyhow::Result<LogStreamIo>> + Send + 'a>>
    {
        let _ = (node, addr, path);
        Box::pin(async { anyhow::bail!("transport does not support ordered streams") })
    }
}

/// The duplex an ordered stream rides. Anything tokio-readable and
/// -writable serves: a reqwest upgrade in production, a `tokio::io::duplex`
/// in the twins.
pub trait LogStreamDuplex: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin {}

impl<T> LogStreamDuplex for T where T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin {}

pub type LogStreamIo = Box<dyn LogStreamDuplex>;

/// One stream frame: a little-endian length prefix and the payload.
/// Leader-to-follower payloads are `encode_append` bodies; follower-to-
/// leader payloads are JSON `AppendResp`s, answered strictly in arrival
/// order. The cap bounds a corrupt or hostile length prefix.
const STREAM_FRAME_CAP: usize = 64 * 1024 * 1024;

// Append and seal answers contain scalar metadata, not retained payloads.
// This limit applies to their HTTP bodies and ordered reply frames only.
const CONTROL_REPLY_CAP: usize = 64 * 1024;

/// The longest wait for a control reply, whatever the host's HTTP client allows.
/// A follower reads all that it retains for a leader before it answers a seal.
const CONTROL_LIMIT: std::time::Duration = std::time::Duration::from_secs(30);

#[doc(hidden)]
pub async fn read_frame<R>(io: &mut R) -> anyhow::Result<Option<Vec<u8>>>
where
    R: tokio::io::AsyncRead + Unpin,
{
    read_frame_limited(io, STREAM_FRAME_CAP).await
}

async fn read_frame_limited<R>(io: &mut R, cap: usize) -> anyhow::Result<Option<Vec<u8>>>
where
    R: tokio::io::AsyncRead + Unpin,
{
    use tokio::io::AsyncReadExt;
    let mut len = [0_u8; 4];
    if io.read(&mut len[..1]).await? == 0 {
        return Ok(None);
    }
    // Once a header begins, EOF is a torn frame, never a clean close.
    io.read_exact(&mut len[1..]).await?;
    let len = u32::from_le_bytes(len) as usize;
    if len > cap {
        anyhow::bail!("stream frame of {len} bytes exceeds the cap");
    }
    let mut payload = vec![0_u8; len];
    io.read_exact(&mut payload).await?;
    Ok(Some(payload))
}

#[doc(hidden)]
pub async fn write_frame<W>(io: &mut W, payload: &[u8]) -> anyhow::Result<()>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    use tokio::io::AsyncWriteExt;
    let header = u32::try_from(payload.len())?.to_le_bytes();
    // One write for both. Sent apart, they are two packets, and each of them
    // can wake the reader.
    io.write_all_buf(&mut bytes::Buf::chain(&header[..], payload))
        .await?;
    io.flush().await?;
    Ok(())
}

/// Frames one commit may carry from one stream. The leader's window holds
/// eight frames per lane, so an honest burst is eight; the bound only keeps
/// a misbehaving peer from building an unbounded commit.
const SERVE_BATCH_FRAMES: usize = 64;

/// The bytes one serve read asks for: enough that a burst of small frames
/// arrives in one read rather than one read per frame.
const SERVE_READ_CHUNK: usize = 64 * 1024;

/// One complete frame from the front of `buf`, when it holds one. A partial
/// frame stays put for the next read; a header past the cap is the same
/// error `read_frame` reports.
fn take_buffered_frame(buf: &mut Vec<u8>) -> anyhow::Result<Option<Vec<u8>>> {
    if buf.len() < 4 {
        return Ok(None);
    }
    let len = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    if len > STREAM_FRAME_CAP {
        anyhow::bail!("stream frame of {len} bytes exceeds the cap");
    }
    if buf.len() < 4 + len {
        return Ok(None);
    }
    let frame = buf[4..4 + len].to_vec();
    buf.drain(..4 + len);
    Ok(Some(frame))
}

/// Serve one ordered append stream as a group commit: block for the next
/// frame, take every further frame the socket has ALREADY delivered, commit
/// them as one batch, and answer each in order. Apply order equals arrival
/// order because this loop is the stream's only reader — that single fact
/// is what lets the leader keep several frames in flight without the
/// follower needing reorder state. Any error or EOF ends the stream with no
/// cleanup: the contiguity rule already treats a half-received stream
/// exactly like a half-delivered round, and the seal marks fence a zombie
/// leader's frames here just as they fence its one-shot appends.
///
/// Why the commit is grouped (the 2026-09-01 write-latency ledger, 131k
/// served frames): the leader pipelines up to eight frames per lane, this
/// loop served them one at a time, and each `store.append` paid its own
/// fsync chain — ~4 ms of a ~5.8 ms serial service interval. A burst of
/// eight rounds therefore drained at eight chains, and the leader billed
/// every frame behind the head its queue position times that interval.
/// The frames a burst leaves on the socket are exactly the ones that can
/// share a chain. Merging at the leader instead was tried and refuted: the
/// lane drains its queue into the socket immediately, so there is never a
/// backlog on that side to merge.
pub async fn serve_log_stream<IO>(mut io: IO, store: Arc<FollowerStore>) -> anyhow::Result<()>
where
    IO: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut buf: Vec<u8> = Vec::new();
    // A delivered frame for another fragment or beyond this commit's byte
    // budget opens the next batch without being dropped or reordered.
    let mut carried: Option<AppendReq> = None;
    let mut cycle_started = mono_us();
    loop {
        let head = match carried.take() {
            Some(req) => req,
            None => {
                let frame = loop {
                    if let Some(frame) = take_buffered_frame(&mut buf)? {
                        break frame;
                    }
                    buf.reserve(SERVE_READ_CHUNK);
                    if io.read_buf(&mut buf).await? == 0 {
                        // EOF on a frame boundary is the peer closing;
                        // mid-frame EOF is an error, exactly like a torn
                        // append body.
                        if buf.is_empty() {
                            return Ok(());
                        }
                        anyhow::bail!("stream closed mid-frame");
                    }
                };
                decode_append(&frame)?
            }
        };
        // The cycle split is the follower-side latency ledger: `read_ms`
        // is time waiting for (and reading) the batch head, and the rest
        // is this loop's serial service — the lane's throughput ceiling.
        let read_done = mono_us();
        // The reader-idle ledger: a long read wait is either no traffic or a
        // starved reader task; paired with the leader's head-stall event it
        // tells which. One second is far past any honest inter-frame gap on
        // a loaded lane.
        let idle_ms = read_done.saturating_sub(cycle_started) / 1000;
        if idle_ms >= 1_000 {
            warn!(
                event = "log_serve_idle",
                idle_ms, "stream reader idle past one second"
            );
        }
        let mut batch = AppendBatch::new(head);
        // The drain takes only what has already arrived. A single poll of
        // `read_buf` is cancel-safe — a pending read consumes nothing — so
        // the drain never waits on the wire and never tears a frame, which
        // `read_frame` (a `read_exact` of the header, then the body) could
        // not promise if it were polled once and dropped.
        while batch.frame_count() < SERVE_BATCH_FRAMES {
            let frame = match take_buffered_frame(&mut buf)? {
                Some(frame) => frame,
                None => {
                    buf.reserve(SERVE_READ_CHUNK);
                    match io.read_buf(&mut buf).now_or_never() {
                        // Nothing more delivered, or EOF: commit what is
                        // here. The blocking read above reports the EOF.
                        None | Some(Ok(0)) => break,
                        Some(Ok(_)) => continue,
                        Some(Err(error)) => return Err(error.into()),
                    }
                }
            };
            if let Err(other) = batch.try_push(decode_append(&frame)?) {
                carried = Some(other);
                break;
            }
        }
        let decode_done = mono_us();
        let frames = batch.frame_count();
        let entries = batch.entry_count();
        let answers = store.append_batch(batch).await;
        let append_done = mono_us();
        let mut replies = Vec::new();
        for resp in &answers {
            let reply = serde_json::to_vec(resp)?;
            replies.extend_from_slice(&u32::try_from(reply.len())?.to_le_bytes());
            replies.extend_from_slice(&reply);
        }
        io.write_all(&replies).await?;
        io.flush().await?;
        let ack_done = mono_us();
        info!(
            event = "log_serve_cycle",
            frames,
            entries,
            read_ms = read_done.saturating_sub(cycle_started) / 1000,
            decode_ms = decode_done.saturating_sub(read_done) / 1000,
            append_ms = append_done.saturating_sub(decode_done) / 1000,
            ack_ms = ack_done.saturating_sub(append_done) / 1000,
            "served one stream append commit"
        );
        cycle_started = ack_done;
    }
}

/// How often the posture watch looks at the followers.
const POSTURE_TICK_MS: u64 = 250;

/// The posture watch's retry interval while a repair can still make progress.
const REPAIR_RETRY: std::time::Duration = std::time::Duration::from_secs(1);

/// How often one pass tries to open an ensemble that a renewal of the lease
/// keeps overtaking.
const OPEN_ATTEMPTS: usize = 3;

const LEASE_CHANGED: &str = "owner guard changed before log publication";

/// The longest the posture watch waits between ensemble passes that found no
/// peer to recruit. Equal to the maintenance tick, which also runs a pass, and
/// far below the default eviction quarantine.
const SHORTFALL_RETRY_CAP: std::time::Duration =
    std::time::Duration::from_millis(LOG_MAINTENANCE_TICK_MS);

/// Concurrent per-cell upload lanes during node-log recovery. The
/// sequential version cost ~47 s for 180 entries on the lab fleet; more
/// than a few lanes multiplied across RACING recoverers (self-recovery
/// plus every survivor's eager sweep) tripped Blob's same-object 429 rate
/// limit into a livelock, so the lanes are modest and each upload retries
/// 429-class refusals with backoff.
/// Recovery uploads one merged segment per cell epoch after one watermark
/// lookup each. A dead session on a loaded fleet holds thousands of cells,
/// and at eight in flight the 2026-09-03 restart spent 388 s of its 403 s
/// recovery in this phase; the bucket takes far more in flight than that.
const RECOVERY_UPLOAD_CONCURRENCY: usize = 32;
/// Maximum listed payload size per numeric recovery upload window. Bodies
/// stage to scratch under BUNDLE_TRANSFER_CONCURRENCY, then checked sorted
/// rows fold into per-cell objects. A window is an upload-order boundary,
/// not a resident-memory allowance or a universal recovery RSS ceiling:
/// provider/progress inventories and oversized uploads retain separate gates.
const RECOVERY_GATHER_WINDOW_BYTES: u64 = 512 * 1024 * 1024;
/// Per-cell coverage reads of the graceful seal and the uncovered-row scan
/// stay below a small fleet's cell count, so a close does not fan out one
/// listing per cell at once.
const COVERAGE_READ_CONCURRENCY: usize = 16;

// Body staging shares node memory with the subsequent upload batch. Native
// reader/allocator caches outlive individual transfers, so reserve headroom
// rather than using the metadata-lookup fanout for payloads as well.
const BUNDLE_TRANSFER_CONCURRENCY: usize = 8;
const BUNDLE_ROW_INDEX_CAPACITY: usize = 512;
const BUNDLE_GC_EXAMINED_PER_TICK: usize = 512;

/// How long bundle GC trusts a listing that found this session's bundle
/// prefix empty while no bundle has been flushed since. Only this session
/// writes that prefix and every flush advances `bundle_seq` before its PUT,
/// so the trust is exact; the bound only catches a PUT whose response was
/// lost yet landed later, which is an uncredited duplicate.
const BUNDLE_GC_IDLE_RELIST_MS: u64 = 10 * 60 * 1000;

/// The longest wait after an entire historical sweep found nothing
/// provably reclaimable. Missing coverage delays cleanup only. Every
/// subsequent attempt still proves coverage from storage before deletion.
const OTHER_GENERATION_GC_IDLE_MS: u64 = 10 * 60 * 1000;

/// A paged sweep that waits longer after cycles that found nothing to do.
#[derive(Default)]
struct IdleSweep {
    /// Whether the current cycle has seen an object it may act on.
    found: bool,
    /// The wait applied after the last cycle that found nothing.
    idle_ms: u64,
    /// The monotonic time before which no new cycle starts.
    resume_at_ms: u64,
}

impl IdleSweep {
    // The maintenance interval has an immediate first tick for recruitment.
    // Historical GC scans every previous session and independently verifies
    // cell coverage. Keep that optional work off the cold startup path.
    fn defer_history_scan(&mut self, now_ms: u64) {
        self.resume_at_ms = self
            .resume_at_ms
            .max(now_ms.saturating_add(LOG_MAINTENANCE_TICK_MS));
    }

    fn due(&self, now_ms: u64) -> bool {
        now_ms >= self.resume_at_ms
    }

    /// Close a cycle: one that found work keeps the caller's tick, and each
    /// further empty cycle doubles the wait from `base_ms` up to `cap_ms`.
    fn cycle_ended(&mut self, now_ms: u64, base_ms: u64, cap_ms: u64) {
        if std::mem::take(&mut self.found) {
            self.idle_ms = 0;
            self.resume_at_ms = 0;
        } else {
            self.idle_ms = self.idle_ms.saturating_mul(2).clamp(base_ms, cap_ms);
            self.resume_at_ms = now_ms.saturating_add(self.idle_ms);
        }
    }
}

struct IndexedBundle {
    _reservation: Arc<WorkLease>,
    epochs: BTreeSet<(String, u64)>,
    rows: Option<Vec<cellule_ltx::bundle::BundleRow>>,
}

struct EvictedEpoch {
    through: u64,
    bundles: usize,
}

#[derive(Default)]
struct BundleIndex {
    bundles: BTreeMap<String, IndexedBundle>,
    by_cell: BTreeMap<String, BTreeSet<String>>,
    recent: std::collections::VecDeque<String>,
    /// The highest txid whose row metadata left `recent`, per cell epoch. A
    /// cell needs its evicted bundles only until its per-cell coverage passes
    /// this cut, so a covered cell costs no bundle read. Keep a cut only while
    /// retained bundles reference it. Forgetting a live cut and later learning
    /// a lower txid could hide an older retained row from compaction.
    evicted: BTreeMap<(String, u64), EvictedEpoch>,
}

/// One cell epoch's view of the index. The rows, the evicted bundles, and
/// their cut come from one lock: an eviction between two reads could drop a
/// bundle from both the rows and the evicted set.
struct CellBundleRows {
    located: Vec<cellule_ltx::LocatedRow>,
    evicted: Vec<String>,
    evicted_through: Option<u64>,
}

impl BundleIndex {
    fn insert(
        &mut self,
        key: String,
        rows: Vec<cellule_ltx::bundle::BundleRow>,
        reservation: Arc<WorkLease>,
    ) {
        let epochs: BTreeSet<(String, u64)> = rows
            .iter()
            .map(|row| (row.cell.clone(), row.cell_epoch))
            .collect();
        for (cell, _) in &epochs {
            self.by_cell
                .entry(cell.clone())
                .or_default()
                .insert(key.clone());
        }
        self.recent.push_back(key.clone());
        let previous = self.bundles.insert(
            key.clone(),
            IndexedBundle {
                _reservation: reservation,
                epochs,
                rows: Some(rows),
            },
        );
        debug_assert!(
            previous.is_none(),
            "bundle keys are unique within a session"
        );
        while self.recent.len() > BUNDLE_ROW_INDEX_CAPACITY {
            let oldest = self
                .recent
                .pop_front()
                .expect("an over-capacity bundle row index is not empty");
            let Some(bundle) = self.bundles.get_mut(&oldest) else {
                continue;
            };
            let Some(rows) = bundle.rows.take() else {
                continue;
            };
            // Count each bundle once per epoch, even if it contains several
            // rows for that epoch. GC releases the same membership below.
            for identity in &bundle.epochs {
                let cut = self
                    .evicted
                    .entry(identity.clone())
                    .or_insert(EvictedEpoch {
                        through: 0,
                        bundles: 0,
                    });
                cut.bundles += 1;
            }
            for row in rows {
                let cut = self
                    .evicted
                    .get_mut(&(row.cell, row.cell_epoch))
                    .expect("each evicted row epoch has registered bundle membership");
                cut.through = cut.through.max(row.txid);
            }
        }
    }

    fn rows(&self, key: &str) -> Option<Vec<cellule_ltx::bundle::BundleRow>> {
        self.bundles.get(key).and_then(|bundle| bundle.rows.clone())
    }

    fn bundles_for(
        &self,
        cell: &str,
    ) -> Vec<(String, Option<Vec<cellule_ltx::bundle::BundleRow>>)> {
        self.by_cell.get(cell).map_or_else(Vec::new, |keys| {
            keys.iter()
                .filter_map(|key| {
                    self.bundles
                        .get(key)
                        .map(|bundle| (key.clone(), bundle.rows.clone()))
                })
                .collect()
        })
    }

    fn cell_rows(&self, cell: &str, epoch: u64) -> CellBundleRows {
        let mut located = Vec::new();
        let mut evicted = Vec::new();
        for key in self.by_cell.get(cell).into_iter().flatten() {
            let Some(bundle) = self.bundles.get(key) else {
                continue;
            };
            match &bundle.rows {
                Some(rows) => located.extend(
                    rows.iter()
                        .filter(|row| row.cell == cell && row.cell_epoch == epoch)
                        .map(|row| cellule_ltx::LocatedRow {
                            source: key.clone(),
                            row: row.clone(),
                        }),
                ),
                None => evicted.push(key.clone()),
            }
        }
        CellBundleRows {
            located,
            evicted,
            evicted_through: self
                .evicted
                .get(&(cell.to_string(), epoch))
                .map(|cut| cut.through),
        }
    }

    fn remove(&mut self, keys: &[String]) {
        let removed: BTreeSet<&str> = keys.iter().map(String::as_str).collect();
        for key in &removed {
            let Some(bundle) = self.bundles.remove(*key) else {
                continue;
            };
            let evicted = bundle.rows.is_none();
            for identity in bundle.epochs {
                if evicted {
                    let cut = self
                        .evicted
                        .get_mut(&identity)
                        .expect("an evicted bundle retains every referenced epoch cut");
                    cut.bundles -= 1;
                    if cut.bundles == 0 {
                        self.evicted.remove(&identity);
                    }
                }
                let cell = identity.0;
                let empty = self.by_cell.get_mut(&cell).is_some_and(|cell_keys| {
                    cell_keys.remove(*key);
                    cell_keys.is_empty()
                });
                if empty {
                    self.by_cell.remove(&cell);
                }
            }
        }
        self.recent.retain(|key| !removed.contains(key.as_str()));
    }
}

/// A contender observes a live recovery before it tries to replace it. The
/// node-log tail is bounded to the flush window, so thirty seconds is enough
/// for the elected reader in normal operation and still leaves ninety seconds
/// inside the default rollout readiness bound after a crashed recoverer.
/// A recovery claim whose heartbeat is older than this is stale and may be
/// taken over. The claimant beats every `RECOVERY_HEARTBEAT`, so a live
/// claimant is never mistaken for a dead one by a slow bucket round trip.
pub(crate) const RECOVERY_CLAIM_TTL: std::time::Duration = std::time::Duration::from_secs(30);

const RECOVERY_HEARTBEAT: std::time::Duration = std::time::Duration::from_secs(5);
/// How long a boot waits behind another node's live claim before it says
/// so again in the log.
const RECOVERY_WAIT_REPORT: std::time::Duration = std::time::Duration::from_secs(30);

/// How long a graceful stop may take to delete the bundles of the log that it
/// sealed. What it leaves, the next session examines row by row.
const SEALED_BUNDLES_LIMIT: std::time::Duration = std::time::Duration::from_secs(2);

/// What a recovery does when another node holds a live claim on the log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RecoverMode {
    /// A maintenance sweep: another node is on it, so there is nothing to
    /// do here. Every peer used to take the claim over after a fixed wait
    /// and repeat the same gather.
    Sweep,
    /// A boot, or a cold route that needs the seal: this node cannot go on
    /// until the log is sealed, so it waits behind the claimant and takes
    /// the claim over only once its heartbeat is stale.
    Boot,
}

/// The claimant's heartbeat while it gathers, beaten cooperatively at each
/// step of the gather and the upload. A cooperative beat cannot race the
/// seal, and it is deterministic under the simulated clock.
struct ClaimBeat {
    last_mono_ms: u64,
}

impl ClaimBeat {
    fn new() -> Self {
        Self {
            last_mono_ms: mono_ms(),
        }
    }
}

/// Process-monotonic milliseconds for follower-health bookkeeping: latency
/// windows and quarantine arithmetic must not jump with the wall clock.
fn mono_ms() -> u64 {
    crate::asyncrt::mono_ms()
}

fn mono_us() -> u64 {
    crate::asyncrt::mono_us()
}

/// The eviction policy, defaults per the design doc, every constant an E8
/// target the lab can override.
pub fn eviction_policy_from_env() -> anyhow::Result<cellule_logic::log_evict::EvictionPolicy> {
    let default = cellule_logic::log_evict::EvictionPolicy::default();
    Ok(cellule_logic::log_evict::EvictionPolicy {
        budget_ms: crate::env_vars::with_default("CELLULE_LOG_EVICT_BUDGET_MS", default.budget_ms)?,
        sibling_factor: default.sibling_factor,
        sustain_ms: crate::env_vars::with_default(
            "CELLULE_LOG_EVICT_SUSTAIN_MS",
            default.sustain_ms,
        )?,
        backstop_ms: crate::env_vars::with_default(
            "CELLULE_LOG_EVICT_BACKSTOP_MS",
            default.backstop_ms,
        )?,
        quarantine_ms: crate::env_vars::with_default(
            "CELLULE_LOG_EVICT_QUARANTINE_MS",
            default.quarantine_ms,
        )?,
        min_swap_interval_ms: default.min_swap_interval_ms,
        window_ms: default.window_ms,
        min_samples: default.min_samples,
        hedge_floor_ms: default.hedge_floor_ms,
        hedge_factor: default.hedge_factor,
    })
}

// ── The record ──────────────────────────────────────────────────────────────
//
// Since the lease-fold, the log record LIVES in the node lease record:
// nodes/<node>.json carries a folded `log` object
// beside its authority fields, and a session's identity is the record's
// generation. Reading "session X/G" means reading X's lease and answering
// None unless it still carries generation G — a replaced record is a
// recovered-then-superseded session. A present lease without a log also proves
// bucket completeness. A missing lease cannot prove either condition.
// Writes here are for DEAD sessions only (recovery's fence and seal): they
// CAS the full wire record, carrying every authority field through
// unchanged and never touching expiry. A LIVE session's own writes go
// through the core's lease chain instead (write_own_log below), because
// the lease has exactly one writer per process and a second one would
// race the renewal guard.

fn lease_key(node: &str) -> String {
    format!("nodes/{node}.json")
}

pub(crate) struct FoldedRead {
    pub(crate) record: log_tier::LogRecord,
    /// Persisted acknowledgement history for `record.epoch`, not liveness.
    /// The marker precedes the first fleet credit and survives bucket tiering.
    pub(crate) may_have_fleet_acks: bool,
    pub(crate) token: String,
    pub(crate) wire: crate::ownership_store::NodeLeaseWire,
}

fn log_from_wire(log: &crate::ownership_store::NodeLogWire) -> anyhow::Result<log_tier::LogRecord> {
    Ok(log_tier::LogRecord {
        epoch: log.epoch,
        ensemble: log.ensemble.iter().cloned().collect(),
        tiered: log.tiered,
        state: match log.state.as_str() {
            "open" => LogState::Open,
            "recovering" => LogState::Recovering,
            "sealed" => LogState::Sealed,
            other => return Err(anyhow!("unknown log record state {other:?}")),
        },
        claimant: log.claimant.clone(),
        claimed_ms: log.claimed_ms,
    })
}

pub(crate) fn log_to_wire(
    record: &log_tier::LogRecord,
    may_have_fleet_acks: bool,
) -> crate::ownership_store::NodeLogWire {
    crate::ownership_store::NodeLogWire {
        binding: None,
        state: match record.state {
            LogState::Open => "open",
            LogState::Recovering => "recovering",
            LogState::Sealed => "sealed",
        }
        .to_string(),
        epoch: record.epoch,
        ensemble: record.ensemble.iter().cloned().collect(),
        tiered: record.tiered,
        may_have_fleet_acks,
        claimant: record.claimant.clone(),
        claimed_ms: record.claimed_ms,
    }
}

/// Read a node lease without assuming that an absent root proves recovery.
/// Only first boot may proceed without this root; retired nodes retain it.
async fn read_node_record(
    bucket: &Bucket,
    node: &str,
) -> anyhow::Result<Option<(crate::ownership_store::NodeLeaseWire, String)>> {
    let Some((bytes, token)) = bucket.get(&lease_key(node)).await? else {
        return Ok(None);
    };
    let wire: crate::ownership_store::NodeLeaseWire = serde_json::from_slice(&bytes)?;
    anyhow::ensure!(wire.node == node, "node lease identity mismatch for {node}");
    crate::fleet_admission::verify(bucket, &wire).await?;
    Ok(Some((wire, token)))
}

fn folded_record(
    wire: crate::ownership_store::NodeLeaseWire,
    token: String,
    generation: &str,
) -> anyhow::Result<Option<FoldedRead>> {
    // A present successor lease proves recovery-before-replacement. This
    // conclusion requires the lease root; absence of that root is no proof.
    if !generation.is_empty() && wire.generation != generation {
        return Ok(None);
    }
    let Some(log) = wire.log.as_ref() else {
        return Ok(None);
    };
    Ok(Some(FoldedRead {
        record: log_from_wire(log)?,
        may_have_fleet_acks: log.may_have_fleet_acks,
        token,
        wire,
    }))
}

pub(crate) async fn read_record(
    bucket: &Bucket,
    session: &str,
) -> anyhow::Result<Option<FoldedRead>> {
    let (node, lineage, generation) = if session.contains('/') {
        let (node, lineage, generation) = session_parts(session)?;
        (node, Some(lineage), generation)
    } else {
        (session, None, "")
    };
    let (wire, token) = read_node_record(bucket, node)
        .await?
        .ok_or_else(|| anyhow!("missing node lease for {session}; recovery is unproven"))?;
    if let Some(lineage) = lineage {
        anyhow::ensure!(
            wire.lineage == lineage,
            "node lineage changed; recovery is unproven for {session}"
        );
    }
    folded_record(wire, token, generation)
}

/// CAS a DEAD session's folded log fields. Authority fields ride through
/// from the wire the caller read; expiry is never extended, so this write
/// can only fence, never revive.
pub(crate) async fn write_dead_record(
    bucket: &Bucket,
    session: &str,
    prior: &crate::ownership_store::NodeLeaseWire,
    record: &log_tier::LogRecord,
    may_have_fleet_acks: bool,
    token: &str,
) -> anyhow::Result<Option<String>> {
    let (node, _) = session.split_once('/').unwrap_or((session, ""));
    let mut wire = prior.clone();
    let mut updated = log_to_wire(record, may_have_fleet_acks);
    updated.binding = prior.log.as_ref().and_then(|l| l.binding.clone());
    wire.log = Some(updated);
    let body = serde_json::to_vec(&wire)?;
    bucket.put_cas(&lease_key(node), body, Some(token)).await
}

/// The LIVE session's writer for its own folded log: publish the desired
/// object to the ownership store, nudge the core into an immediate
/// renewal, and wait until an APPLIED lease write carries it. The lease
/// chain stays single-writer — this is how open, activation, and the
/// graceful seal become durable without racing the renewal guard. A
/// fenced node's renewals stop applying, so the wait times out and the
/// caller refuses, which is the fence doing its job.
pub struct OwnLog {
    pub ownership: Arc<crate::ownership_store::BucketOwnership>,
    pub nudge: Box<dyn Fn() + Send + Sync>,
    /// One publish outstanding at a time: with the seq-tagged applied
    /// notification, "applied seq >= mine" then implies the applied body
    /// IS my object. The live transition capability holds its wider guard
    /// across this publication and the decision that produced it.
    pub write_lock: tokio::sync::Mutex<()>,
}

impl OwnLog {
    /// Answers false if the lease changed after `log` was reserved against it.
    /// The write then only renewed the lease, with the log that it had before.
    async fn write(
        &self,
        log: Option<crate::ownership_store::NodeLogWire>,
        timeout: std::time::Duration,
    ) -> anyhow::Result<bool> {
        let _serialized = self.write_lock.lock().await;
        let mut rx = self.ownership.applied_log();
        let seq = self.ownership.set_own_log(log.clone());
        (self.nudge)();
        let deadline = crate::asyncrt::mono_ms()
            .saturating_add(crate::replication_options::duration_ms(timeout));
        loop {
            if rx.borrow_and_update().1 >= seq {
                return Ok(self.current() == log);
            }
            crate::asyncrt::select_biased! {
                "an applied-log change wins a tie so a completed write does not time out";
                changed = rx.changed() => {
                    anyhow::ensure!(changed.is_ok(), "the lease writer is gone");
                },
                _ = crate::asyncrt::sleep_until(deadline) => {
                    anyhow::bail!(
                        "no lease write carried the folded log within {timeout:?}; treating this session as fenced"
                    );
                }
            }
        }
    }

    fn current(&self) -> Option<crate::ownership_store::NodeLogWire> {
        self.ownership.own_log()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NodeLogLifecycle {
    Running,
    Quiescing,
}

/// The one capability for a live session's record transitions. The guard
/// covers the current-record read, the transition decision, the durable
/// publication, and any in-memory value coupled to that publication. A
/// separate check before this guard cannot enforce shutdown because close
/// can start between that check and the record write.
struct LiveLogTransitions {
    own_log: Arc<OwnLog>,
    lifecycle: tokio::sync::Mutex<NodeLogLifecycle>,
    publish_timeout: std::time::Duration,
    activation_started_ms: std::sync::atomic::AtomicU64,
}

/// The lifecycle guard serializes marker publications. Clear the pacing hint
/// on cancellation as well as success or failure, before releasing that guard.
struct ActivationWait<'a>(&'a std::sync::atomic::AtomicU64);

impl<'a> ActivationWait<'a> {
    fn start(slot: &'a std::sync::atomic::AtomicU64, now_ms: u64) -> Self {
        slot.store(now_ms, Ordering::Relaxed);
        Self(slot)
    }

    fn stalled(slot: &std::sync::atomic::AtomicU64, now_ms: u64, flush_ms: u64) -> bool {
        now_ms.saturating_sub(slot.load(Ordering::Relaxed)) >= flush_ms
    }
}

impl Drop for ActivationWait<'_> {
    fn drop(&mut self) {
        self.0.store(u64::MAX, Ordering::Relaxed);
    }
}

#[test]
fn only_an_outstanding_marker_can_unpace_bucket_uploads() {
    let slot = std::sync::atomic::AtomicU64::new(u64::MAX);
    assert!(!ActivationWait::stalled(&slot, 5000, 2000));
    let wait = ActivationWait::start(&slot, 5000);
    assert!(!ActivationWait::stalled(&slot, 4999, 2000));
    assert!(!ActivationWait::stalled(&slot, 6999, 2000));
    assert!(ActivationWait::stalled(&slot, 7000, 2000));
    drop(wait);
    assert!(!ActivationWait::stalled(&slot, 7001, 2000));
}

struct LiveLogTransition<'a> {
    transitions: &'a LiveLogTransitions,
    lifecycle: tokio::sync::MutexGuard<'a, NodeLogLifecycle>,
}

impl LiveLogTransitions {
    fn new(own_log: Arc<OwnLog>, publish_timeout: std::time::Duration) -> Self {
        Self {
            own_log,
            publish_timeout,
            activation_started_ms: std::sync::atomic::AtomicU64::new(u64::MAX),
            lifecycle: tokio::sync::Mutex::new(NodeLogLifecycle::Running),
        }
    }

    async fn lock(&self) -> LiveLogTransition<'_> {
        LiveLogTransition {
            transitions: self,
            lifecycle: self.lifecycle.lock().await,
        }
    }

    async fn activate(&self, expected: &log_tier::LogRecord) -> anyhow::Result<bool> {
        let transition = self.lock().await;
        if !transition.is_running() {
            return Ok(false);
        }
        let Some(current) = transition.current() else {
            return Ok(false);
        };
        let current_record = log_from_wire(&current)?;
        if current_record != *expected {
            return Ok(false);
        }
        let mut activated = log_to_wire(expected, true);
        activated.binding = current.binding;
        let _waiting = ActivationWait::start(&self.activation_started_ms, mono_ms());
        transition.write(Some(activated)).await?;
        Ok(true)
    }
}

impl LiveLogTransition<'_> {
    fn is_running(&self) -> bool {
        *self.lifecycle == NodeLogLifecycle::Running
    }

    fn begin_quiescing(&mut self) -> bool {
        if !self.is_running() {
            return false;
        }
        *self.lifecycle = NodeLogLifecycle::Quiescing;
        true
    }

    fn current(&self) -> Option<crate::ownership_store::NodeLogWire> {
        self.transitions.own_log.current()
    }

    async fn write(&self, log: Option<crate::ownership_store::NodeLogWire>) -> anyhow::Result<()> {
        anyhow::ensure!(self.publish(log).await?, LEASE_CHANGED);
        Ok(())
    }

    /// Like `write`, but answers false if the lease changed first.
    async fn publish(
        &self,
        log: Option<crate::ownership_store::NodeLogWire>,
    ) -> anyhow::Result<bool> {
        self.transitions
            .own_log
            .write(log, self.transitions.publish_timeout)
            .await
    }
}

// ── Wire types for the peer endpoints ───────────────────────────────────────
//
// Appends and buffered diagnostic tails share this entry codec. Production
// recovery transfers immutable CTS1 snapshots through tail_stream.rs, never
// the buffered CLT1 body below. Control messages and the tail request frame
// use JSON. Entries share their encoding with committed follower batches.
// All integers little-endian:
//
//   append body:   "CLA1" u16 leader_len leader u64 epoch u64 truncate_to
//                  u32 count entry*
//   diagnostic:    "CLT1" u64 fragment_epoch u64 base u64 end
//                  u8 complete u32 count entry*
//   entry:         "CLE1" u64 seq u16 cell_len cell u64 cell_epoch
//                  u64 txid u32 len bytes

const APPEND_MAGIC: &[u8; 4] = b"CLA1";
const TAIL_MAGIC: &[u8; 4] = b"CLT1";
const ENTRY_MAGIC: &[u8; 4] = b"CLE1";

pub struct Entry {
    pub seq: u64,
    pub cell: String,
    pub cell_epoch: u64,
    pub txid: u64,
    pub bytes: Vec<u8>,
}

pub struct AppendReq {
    pub leader: String,
    pub epoch: u64,
    /// Follower may drop entries at or below this sequence; they are in the
    /// bucket.
    pub truncate_to: u64,
    pub entries: Vec<Entry>,
}

fn session_parts(session: &str) -> anyhow::Result<(&str, &str, &str)> {
    let mut parts = session.split('/');
    let node = parts.next().unwrap_or("");
    let lineage = parts
        .next()
        .context("log session requires node/lineage/generation")?;
    let generation = parts
        .next()
        .context("log session requires node/lineage/generation")?;
    anyhow::ensure!(
        parts.next().is_none(),
        "log session has extra identity segments"
    );
    crate::machine::validate_node_name(node)?;
    crate::ownership_store::validate_lineage(lineage)?;
    crate::machine::validate_node_name(generation)?;
    Ok((node, lineage, generation))
}

fn validate_log_leader(leader: &str) -> anyhow::Result<()> {
    session_parts(leader).map(|_| ())
}

fn deserialize_log_leader<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let leader = <String as serde::Deserialize>::deserialize(deserializer)?;
    validate_log_leader(&leader).map_err(|error| {
        serde::de::Error::custom(format!("invalid log leader identity: {error}"))
    })?;
    Ok(leader)
}

fn take<'a>(buf: &mut &'a [u8], n: usize, what: &str) -> anyhow::Result<&'a [u8]> {
    if buf.len() < n {
        return Err(anyhow!("log wire: truncated {what}"));
    }
    let (head, rest) = buf.split_at(n);
    *buf = rest;
    Ok(head)
}

fn take_u16(buf: &mut &[u8], what: &str) -> anyhow::Result<u16> {
    Ok(u16::from_le_bytes(take(buf, 2, what)?.try_into().unwrap()))
}

fn take_u32(buf: &mut &[u8], what: &str) -> anyhow::Result<u32> {
    Ok(u32::from_le_bytes(take(buf, 4, what)?.try_into().unwrap()))
}

fn take_u64(buf: &mut &[u8], what: &str) -> anyhow::Result<u64> {
    Ok(u64::from_le_bytes(take(buf, 8, what)?.try_into().unwrap()))
}

fn take_string(buf: &mut &[u8], what: &str) -> anyhow::Result<String> {
    let len = take_u16(buf, what)? as usize;
    Ok(std::str::from_utf8(take(buf, len, what)?)
        .map_err(|_| anyhow!("log wire: {what} not utf-8"))?
        .to_string())
}

#[doc(hidden)]
pub fn encode_entry(entry: &Entry, out: &mut Vec<u8>) {
    out.extend_from_slice(ENTRY_MAGIC);
    out.extend_from_slice(&entry.seq.to_le_bytes());
    out.extend_from_slice(&(entry.cell.len() as u16).to_le_bytes());
    out.extend_from_slice(entry.cell.as_bytes());
    out.extend_from_slice(&entry.cell_epoch.to_le_bytes());
    out.extend_from_slice(&entry.txid.to_le_bytes());
    out.extend_from_slice(&(entry.bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(&entry.bytes);
}

fn decode_entry(buf: &mut &[u8]) -> anyhow::Result<Entry> {
    if take(buf, 4, "entry magic")? != ENTRY_MAGIC {
        return Err(anyhow!("log wire: bad entry magic"));
    }
    let seq = take_u64(buf, "entry seq")?;
    let cell = take_string(buf, "entry cell")?;
    let cell_epoch = take_u64(buf, "entry cell_epoch")?;
    let txid = take_u64(buf, "entry txid")?;
    let len = take_u32(buf, "entry len")? as usize;
    let bytes = take(buf, len, "entry bytes")?.to_vec();
    Ok(Entry {
        seq,
        cell,
        cell_epoch,
        txid,
        bytes,
    })
}

pub fn encode_append(req: &AppendReq) -> Vec<u8> {
    encode_lane_append(req, &[])
}

// Concatenate entries directly into the existing CLA1 body. Keep the first
// round's conservative truncate watermark: later rounds may already have
// bucket coverage for entries inside this very append.
fn encode_lane_append(req: &AppendReq, following: &[LaneJob]) -> Vec<u8> {
    let extra = following
        .iter()
        .map(|job| committed_entry_bytes(&job.req.entries).unwrap_or_default())
        .sum::<usize>();
    let mut out = Vec::with_capacity(work::frame_size(req).unwrap_or_default() + extra);
    out.extend_from_slice(APPEND_MAGIC);
    out.extend_from_slice(&(req.leader.len() as u16).to_le_bytes());
    out.extend_from_slice(req.leader.as_bytes());
    out.extend_from_slice(&req.epoch.to_le_bytes());
    out.extend_from_slice(&req.truncate_to.to_le_bytes());
    let count = req.entries.len()
        + following
            .iter()
            .map(|job| job.req.entries.len())
            .sum::<usize>();
    out.extend_from_slice(&(count as u32).to_le_bytes());
    for entry in req
        .entries
        .iter()
        .chain(following.iter().flat_map(|job| &job.req.entries))
    {
        encode_entry(entry, &mut out);
    }
    out
}

pub fn decode_append(mut body: &[u8]) -> anyhow::Result<AppendReq> {
    let buf = &mut body;
    if take(buf, 4, "append magic")? != APPEND_MAGIC {
        return Err(anyhow!("log wire: bad append magic"));
    }
    let leader = take_string(buf, "append leader")?;
    validate_log_leader(&leader).context("invalid log leader identity")?;
    let epoch = take_u64(buf, "append epoch")?;
    let truncate_to = take_u64(buf, "append truncate_to")?;
    let entries = decode_entries(buf, "append")?;
    Ok(AppendReq {
        leader,
        epoch,
        truncate_to,
        entries,
    })
}

/// The shared tail of both framed bodies: a count, that many entries,
/// and nothing after them.
fn decode_entries(buf: &mut &[u8], what: &str) -> anyhow::Result<Vec<Entry>> {
    let count = take_u32(buf, what)? as usize;
    let mut entries = Vec::with_capacity(count.min(4096));
    for _ in 0..count {
        entries.push(decode_entry(buf)?);
    }
    if !buf.is_empty() {
        return Err(anyhow!("log wire: trailing bytes after {what}"));
    }
    Ok(entries)
}

pub fn encode_tail_resp(resp: &TailResp) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(TAIL_MAGIC);
    out.extend_from_slice(&resp.range.fragment_epoch.to_le_bytes());
    out.extend_from_slice(&resp.range.base.to_le_bytes());
    out.extend_from_slice(&resp.range.end.to_le_bytes());
    out.push(u8::from(resp.range.complete));
    out.extend_from_slice(&(resp.entries.len() as u32).to_le_bytes());
    for entry in &resp.entries {
        encode_entry(entry, &mut out);
    }
    out
}

pub fn decode_tail_resp(mut body: &[u8]) -> anyhow::Result<TailResp> {
    let buf = &mut body;
    anyhow::ensure!(
        take(buf, 4, "tail magic")? == TAIL_MAGIC,
        "log wire: unsupported tail format"
    );
    let fragment_epoch = take_u64(buf, "tail fragment_epoch")?;
    let base = take_u64(buf, "tail base")?;
    let end = take_u64(buf, "tail end")?;
    anyhow::ensure!(base <= end, "log wire: tail base is above its end");
    let complete = match take(buf, 1, "tail completeness")?[0] {
        0 => false,
        1 => true,
        _ => anyhow::bail!("log wire: invalid tail completeness"),
    };
    let range = TailRange {
        fragment_epoch,
        base,
        end,
        complete,
    };
    let entries = decode_entries(buf, "tail")?;
    if range.complete && !tail_covers_sealed_range(range.base, range.end, &entries) {
        anyhow::bail!("log wire: complete tail does not cover its range");
    }
    Ok(TailResp { range, entries })
}

/// The frames one commit may carry: consecutive stream frames of ONE
/// fragment within its byte/frame bounds. Growing a batch is the only way
/// to build one; a different fragment or excess frame is handed back to the
/// caller to open the next batch, preserving ordered delivery.
pub struct AppendBatch {
    frames: Vec<AppendReq>,
    // None retains an invalid first request so append_batch can refuse it
    // without touching disk. Later frames must fit before joining the burst.
    entry_bytes: Option<usize>,
}

impl AppendBatch {
    pub fn new(first: AppendReq) -> Self {
        let entry_bytes = committed_entry_bytes(&first.entries);
        Self {
            frames: vec![first],
            entry_bytes,
        }
    }

    /// Add a frame of the same fragment within the commit byte/frame bounds,
    /// or hand it back untouched for the next commit.
    pub fn try_push(&mut self, req: AppendReq) -> Result<(), AppendReq> {
        let head = &self.frames[0];
        if req.leader != head.leader
            || req.epoch != head.epoch
            || self.frames.len() >= SERVE_BATCH_FRAMES
        {
            return Err(req);
        }
        let Some(entry_bytes) = self
            .entry_bytes
            .zip(committed_entry_bytes(&req.entries))
            .and_then(|(current, next)| current.checked_add(next))
            .filter(|total| *total <= COMMITTED_BATCH_ENTRY_CAP)
        else {
            return Err(req);
        };
        self.frames.push(req);
        self.entry_bytes = Some(entry_bytes);
        Ok(())
    }

    pub fn frame_count(&self) -> usize {
        self.frames.len()
    }

    pub fn entry_count(&self) -> usize {
        self.frames.iter().map(|frame| frame.entries.len()).sum()
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct AppendResp {
    pub ok: bool,
    pub end: u64,
    /// The fragment epoch the reported `end` belongs to. A refusal whose
    /// echo matches the request epoch and whose end covers the batch still
    /// confirms durability — the retransmission case — while a refusal
    /// from another fragment says nothing about these sequences.
    #[serde(deserialize_with = "deserialize_present_option")]
    pub epoch: Option<u64>,
}

// A null value represents an unknown fragment. An absent field represents an
// unsupported wire shape and must not silently deserialize to the same value.
fn deserialize_present_option<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::Deserialize<'de>,
{
    serde::Deserialize::deserialize(deserializer)
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct SealReq {
    #[serde(deserialize_with = "deserialize_log_leader")]
    pub leader: String,
    pub epoch: u64,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct SealResp {
    pub end: u64,
    /// The highest sequence that this follower already removed after the
    /// bucket covered it. Recovery must receive every sequence in
    /// `(base, end]` before this follower is complete evidence.
    #[serde(deserialize_with = "deserialize_present_option")]
    pub base: Option<u64>,
    /// The fragment epoch that this response can certify. A name-reused
    /// machine with a fresh disk answers 0. A follower with an incomplete
    /// retained range also answers 0, so a gap cannot certify recovery.
    pub fragment_epoch: u64,
    /// The fragment epoch that this follower actually holds. Recovery uses
    /// this field to distinguish an incomplete current fragment from a
    /// different fragment.
    #[serde(deserialize_with = "deserialize_present_option")]
    pub held_fragment_epoch: Option<u64>,
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct TailReq {
    #[serde(deserialize_with = "deserialize_log_leader")]
    pub leader: String,
}

#[derive(Clone, Copy, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "u8", into = "u8")]
enum TailFormat {
    Ranged,
}

impl TryFrom<u8> for TailFormat {
    type Error = &'static str;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        if value == 1 {
            Ok(Self::Ranged)
        } else {
            Err("unsupported tail_format")
        }
    }
}

impl From<TailFormat> for u8 {
    fn from(_: TailFormat) -> Self {
        1
    }
}

/// Current tail requests require the ranged format; no format is inferred
/// from an omitted field or negotiated down to entries-only responses.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct TailWireReq {
    #[serde(flatten)]
    pub request: TailReq,
    tail_format: TailFormat,
}

impl TailWireReq {
    pub fn ranged(request: TailReq) -> Self {
        Self {
            request,
            tail_format: TailFormat::Ranged,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TailRange {
    pub fragment_epoch: u64,
    pub base: u64,
    pub end: u64,
    /// True only when the response contains every retained sequence and no
    /// unreadable batch can hide a sequence that the process forgot on restart.
    pub complete: bool,
}

pub struct TailResp {
    pub range: TailRange,
    pub entries: Vec<Entry>,
}

// ── The follower side ───────────────────────────────────────────────────────

#[derive(serde::Serialize, serde::Deserialize, Clone, Copy, Default, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
#[doc(hidden)]
pub struct FollowerState {
    pub fragment_epoch: u64,
    pub base: u64,
    pub end: u64,
    pub sealed_to: u64,
}

impl FollowerState {
    fn sealed(self, epoch: u64) -> Self {
        let mut log = log_tier::FollowerLog {
            fragment_epoch: self.fragment_epoch,
            base: self.base,
            end: self.end,
            sealed_to: self.sealed_to,
        };
        log.seal(epoch);
        Self {
            sealed_to: log.sealed_to,
            ..self
        }
    }
}

// A committed follower batch carries the state transition that its entries
// make durable. The SHA-256 footer distinguishes a complete fsynced batch from
// a crash-torn direct write. Append credit also requires the independent
// checksummed state-file barrier, so later batch loss cannot lower the end.
//
//   batch: "CLB1" fragment_epoch base end sealed_to count entry* sha256
const COMMITTED_BATCH_MAGIC: &[u8; 4] = b"CLB1";
const COMMITTED_BATCH_DIGEST_LEN: usize = 32;
/// A batch gets its own name once its content is ordered before that name. So an
/// append that a crash interrupts leaves this file, which the next one replaces,
/// and an unreadable batch always means damage.
const STAGED_BATCH: &str = "batch.tmp";

// One commit can merge frames, but its total encoded entry bytes stay within
// one frame's budget. The stream carries any additional frame into the next
// commit. Retained readers use the same bound plus the fixed CLB1 envelope.
const COMMITTED_BATCH_ENTRY_CAP: usize = STREAM_FRAME_CAP;
const COMMITTED_BATCH_OVERHEAD: usize = 4 + 4 * 8 + 4 + COMMITTED_BATCH_DIGEST_LEN;
const COMMITTED_BATCH_MAX_BYTES: usize = COMMITTED_BATCH_OVERHEAD + COMMITTED_BATCH_ENTRY_CAP;

fn committed_entry_bytes(entries: &[Entry]) -> Option<usize> {
    u32::try_from(entries.len()).ok()?;
    entries.iter().try_fold(0_usize, |total, entry| {
        u16::try_from(entry.cell.len()).ok()?;
        u32::try_from(entry.bytes.len()).ok()?;
        total
            .checked_add(4 + 8 + 2 + 8 + 8 + 4)?
            .checked_add(entry.cell.len())?
            .checked_add(entry.bytes.len())
            .filter(|total| *total <= COMMITTED_BATCH_ENTRY_CAP)
    })
}

struct CommittedBatch {
    state: FollowerState,
    entries: Vec<Entry>,
}

struct CommittedBatchScan {
    batches: follower_index::Index,
    unreadable_end: Option<u64>,
    unknown_unreadable_range: bool,
    directory_present: bool,
}

#[derive(Clone, Copy)]
enum SuspectEnd {
    Known(u64),
    Unknown,
}

#[derive(Clone, Copy)]
struct DiskRecoveryGap {
    fragment_epoch: u64,
    suspect_end: SuspectEnd,
}

#[derive(Clone, Copy)]
struct LoadedFollowerState {
    state: FollowerState,
    disk_recovery_gap: Option<DiskRecoveryGap>,
    acknowledged_range_missing: bool,
}

fn check_follower_work(cancelled: Option<&std::sync::atomic::AtomicBool>) -> anyhow::Result<()> {
    anyhow::ensure!(
        cancelled.is_none_or(|flag| !flag.load(Ordering::Acquire)),
        "follower work cancelled"
    );
    Ok(())
}

impl CommittedBatchScan {
    fn covers_acknowledged_range(
        &mut self,
        state: FollowerState,
        cancelled: Option<&std::sync::atomic::AtomicBool>,
    ) -> anyhow::Result<bool> {
        let mut covered = state.base;
        for index in 0..self.batches.len() {
            check_follower_work(cancelled)?;
            if covered >= state.end {
                break;
            }
            let batch = self.batches.get(index)?;
            if batch.state.fragment_epoch != state.fragment_epoch || batch.last <= covered {
                continue;
            }
            if batch.first > covered.saturating_add(1) {
                return Ok(false);
            }
            covered = batch.last;
        }
        Ok(covered >= state.end)
    }

    fn recovery_gap(
        &mut self,
        state: FollowerState,
        cancelled: Option<&std::sync::atomic::AtomicBool>,
    ) -> anyhow::Result<Option<DiskRecoveryGap>> {
        if state.fragment_epoch == 0 {
            return Ok(None);
        }
        if self.unknown_unreadable_range {
            return Ok(Some(DiskRecoveryGap {
                fragment_epoch: state.fragment_epoch,
                suspect_end: SuspectEnd::Unknown,
            }));
        }
        let mut suspect_end = self.unreadable_end.unwrap_or(0);
        for index in 0..self.batches.len() {
            check_follower_work(cancelled)?;
            let batch = self.batches.get(index)?;
            if batch.state.fragment_epoch == state.fragment_epoch {
                suspect_end = suspect_end.max(batch.state.end);
            }
        }
        Ok((suspect_end > state.end).then_some(DiskRecoveryGap {
            fragment_epoch: state.fragment_epoch,
            suspect_end: SuspectEnd::Known(suspect_end),
        }))
    }
}

fn encode_committed_batch(state: FollowerState, entries: &[Entry]) -> Vec<u8> {
    let mut out = Vec::with_capacity(
        COMMITTED_BATCH_OVERHEAD + committed_entry_bytes(entries).unwrap_or_default(),
    );
    append_committed_batch(&mut out, state, entries);
    out
}

// A journal record already has a header. Only the CLB1 bytes belong to
// the batch digest, whether the batch is standalone or inside a journal.
fn append_committed_batch(out: &mut Vec<u8>, state: FollowerState, entries: &[Entry]) {
    use sha2::Digest as _;

    let start = out.len();
    out.extend_from_slice(COMMITTED_BATCH_MAGIC);
    out.extend_from_slice(&state.fragment_epoch.to_le_bytes());
    out.extend_from_slice(&state.base.to_le_bytes());
    out.extend_from_slice(&state.end.to_le_bytes());
    out.extend_from_slice(&state.sealed_to.to_le_bytes());
    out.extend_from_slice(&(entries.len() as u32).to_le_bytes());
    for entry in entries {
        encode_entry(entry, out);
    }
    let digest = sha2::Sha256::digest(&out[start..]);
    out.extend_from_slice(&digest);
}

fn decode_committed_batch(bytes: &[u8]) -> anyhow::Result<CommittedBatch> {
    use sha2::Digest as _;

    anyhow::ensure!(
        bytes.len() <= COMMITTED_BATCH_MAX_BYTES,
        "follower batch exceeds format bound"
    );
    let payload_len = bytes
        .len()
        .checked_sub(COMMITTED_BATCH_DIGEST_LEN)
        .ok_or_else(|| anyhow!("follower batch is shorter than its digest"))?;
    let (payload, stored_digest) = bytes.split_at(payload_len);
    let actual_digest = sha2::Sha256::digest(payload);
    if actual_digest.as_slice() != stored_digest {
        anyhow::bail!("follower batch digest mismatch");
    }

    let mut buf = payload;
    if take(&mut buf, 4, "follower batch magic")? != COMMITTED_BATCH_MAGIC {
        anyhow::bail!("bad follower batch magic");
    }
    let state = FollowerState {
        fragment_epoch: take_u64(&mut buf, "follower batch epoch")?,
        base: take_u64(&mut buf, "follower batch base")?,
        end: take_u64(&mut buf, "follower batch end")?,
        sealed_to: take_u64(&mut buf, "follower batch seal")?,
    };
    let entries = decode_entries(&mut buf, "follower batch")?;
    let Some(first) = entries.first() else {
        anyhow::bail!("follower batch has no entries");
    };
    let last = entries.last().expect("a non-empty batch has a last entry");
    if state.fragment_epoch == 0 || state.base > state.end || state.end != last.seq {
        anyhow::bail!("follower batch state does not cover its entries");
    }
    if entries
        .windows(2)
        .any(|pair| pair[1].seq != pair[0].seq.saturating_add(1))
    {
        anyhow::bail!("follower batch entries are not contiguous");
    }
    if first.seq <= state.base {
        anyhow::bail!("follower batch starts at or below its base");
    }
    Ok(CommittedBatch { state, entries })
}

fn committed_batch_meta(bytes: &[u8], batch: &CommittedBatch) -> follower_index::BatchMeta {
    follower_index::BatchMeta {
        first: batch.entries[0].seq,
        last: batch.state.end,
        state: batch.state,
        bytes: bytes.len() as u64,
        digest: bytes[bytes.len() - COMMITTED_BATCH_DIGEST_LEN..]
            .try_into()
            .expect("validated batch digest"),
    }
}

fn follower_batch_range(name: &str, suffix: &str) -> Option<(u64, u64)> {
    let stem = name.strip_suffix(suffix)?;
    let (first, last) = stem.split_once('-')?;
    Some((first.parse().ok()?, last.parse().ok()?))
}

#[cfg(cellule_internal_tests)]
#[doc(hidden)]
pub fn sync_directory(path: &Path) -> std::io::Result<()> {
    let filesystem = cellule_ltx::DirectFileSystem;
    cellule_ltx::FileSystem::sync_all(&filesystem, path)
}

#[cfg(cellule_internal_tests)]
type DirectorySyncForTest = dyn Fn(&Path) -> std::io::Result<()> + Send + Sync;

#[derive(Default)]
struct FollowerPersistTiming {
    write_us: u64,
    fsync_us: u64,
    rename_us: u64,
    directory_us: u64,
}

/// One node's store of the log fragments that it follows.
///
/// Each follower session uses `<root>/peerlog/<node>/<lineage>/<generation>/`. The store
/// persists the seal mark before it sends the response, so the mark survives a
/// follower restart. Only this current session layout is discovered.
pub struct FollowerStore {
    latency: Arc<latency::Follower>,
    profile: Option<Arc<Profile>>,
    root: PathBuf,
    filesystem: Arc<dyn cellule_ltx::FileSystem>,
    bucket: Option<Arc<Bucket>>,
    node: String,
    /// A fresh process can recover a smaller end after it finds a damaged
    /// batch or a gap between valid batches. Keep that evidence beside the
    /// recovered state, so an empty recovered range cannot certify completeness.
    logs: Mutex<HashMap<String, LoadedFollowerState>>,
    journals: Mutex<BTreeMap<String, follower_journal::Journal>>,
    /// Per-leader mutual exclusion over the whole read-modify-write of a
    /// fragment. Without it, an append that loaded state before a seal
    /// persists writes the stale `sealed_to` back afterwards — the seal
    /// mark is atomic in the model and must be atomic here.
    guards: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Per-leader exclusion of background journal upkeep. It comes after the
    /// guard, see `settle`. An append that finds room in the open journal
    /// holds only the guard, so it never waits for upkeep.
    upkeep_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    upkeep_due: tokio::sync::Notify,
    /// The buffer that a full journal file is read back into, kept for the next
    /// one. A new buffer of that size costs a page fault for every page.
    journal_image: Mutex<Vec<u8>>,
    /// From then on, every append publishes its own end.
    upkeep_stopped: std::sync::atomic::AtomicBool,
    tail_transfers: Arc<tokio::sync::Semaphore>,
    /// Leaders whose directory chain this process has already fsynced to
    /// the data root. Ancestor directory entries only change when the
    /// leader directory is created, so re-syncing them on every state
    /// persist was one serial fsync chain per append — the write-latency
    /// floor the 2026-08-25 gate decomposition landed on. A restart
    /// starts empty and conservatively re-syncs each chain once.
    synced_namespaces: Mutex<std::collections::BTreeSet<String>>,
    #[cfg(cellule_internal_tests)]
    directory_sync_for_test: Arc<DirectorySyncForTest>,
}

fn append_replies(lasts: Vec<Option<u64>>, new_state: FollowerState) -> Vec<AppendResp> {
    lasts
        .into_iter()
        .map(|last| {
            let last = last.unwrap_or(new_state.end);
            AppendResp {
                ok: new_state.end >= last,
                end: new_state.end,
                epoch: Some(new_state.fragment_epoch),
            }
        })
        .collect()
}

impl FollowerStore {
    pub(crate) fn with_profile(mut self, profile: Option<&Arc<Profile>>) -> Self {
        self.profile = profile.cloned();
        self
    }

    pub fn new(root: &Path, bucket: Option<Arc<Bucket>>, node: &str) -> Self {
        let filesystem = crate::asyncrt::fs();
        #[cfg(cellule_internal_tests)]
        let directory_filesystem = filesystem.clone();
        Self {
            profile: None,
            root: root.join("peerlog"),
            filesystem,
            bucket,
            node: node.to_string(),
            logs: Mutex::new(HashMap::new()),
            latency: Arc::default(),
            journals: Mutex::new(BTreeMap::new()),
            guards: Mutex::new(HashMap::new()),
            upkeep_locks: Mutex::new(HashMap::new()),
            upkeep_due: tokio::sync::Notify::new(),
            journal_image: Mutex::default(),
            upkeep_stopped: std::sync::atomic::AtomicBool::new(false),
            tail_transfers: Arc::new(tokio::sync::Semaphore::new(2)),
            synced_namespaces: Mutex::new(std::collections::BTreeSet::new()),
            #[cfg(cellule_internal_tests)]
            directory_sync_for_test: Arc::new(move |path| directory_filesystem.sync_all(path)),
        }
    }

    #[cfg(cellule_internal_tests)]
    #[doc(hidden)]
    pub fn new_with_directory_sync_for_test(
        root: &Path,
        bucket: Option<Arc<Bucket>>,
        node: &str,
        directory_sync: impl Fn(&Path) -> std::io::Result<()> + Send + Sync + 'static,
    ) -> Self {
        let mut store = Self::new(root, bucket, node);
        store.directory_sync_for_test = Arc::new(directory_sync);
        store
    }

    /// A store over an injected filesystem, so a test can count every
    /// fsync the serve path issues — the directory sync included, which is
    /// why the directory seam is wired to the same filesystem here.
    #[cfg(cellule_internal_tests)]
    #[doc(hidden)]
    pub fn new_with_filesystem_for_test(
        root: &Path,
        bucket: Option<Arc<Bucket>>,
        node: &str,
        filesystem: Arc<dyn cellule_ltx::FileSystem>,
    ) -> Self {
        let mut store = Self::new(root, bucket, node);
        let directory_filesystem = filesystem.clone();
        store.filesystem = filesystem;
        store.directory_sync_for_test = Arc::new(move |path| directory_filesystem.sync_all(path));
        store
    }

    #[cfg(cellule_internal_tests)]
    fn sync_directory(&self, path: &Path) -> std::io::Result<()> {
        (self.directory_sync_for_test)(path)
    }

    #[cfg(not(cellule_internal_tests))]
    fn sync_directory(&self, path: &Path) -> std::io::Result<()> {
        self.filesystem.sync_all(path)
    }

    /// Barrier every directory entry from the session leaf through the data
    /// root. A follower session is `<node>/<lineage>/<generation>`, so the chain is
    /// five directories deep, and a leaf-only fsync leaves the three
    /// intermediate entries outside the barrier the acknowledgment claims.
    ///
    /// Every process walks the chain once, not only when `create_dir_all`
    /// reports a fresh directory. A predecessor process can create the
    /// chain and die before its own barrier completes; this process would
    /// then find the directories present, skip the fsync, and acknowledge
    /// over a chain that was never durable.
    fn sync_namespace_to_data_root(&self, leaf: &Path) -> anyhow::Result<()> {
        let data_root = self
            .root
            .parent()
            .ok_or_else(|| anyhow!("peerlog root has no data-root parent"))?;
        for directory in leaf.ancestors() {
            self.sync_directory(directory)?;
            if directory == data_root {
                return Ok(());
            }
        }
        Err(anyhow!(
            "follower directory {} is outside data root {}",
            leaf.display(),
            data_root.display()
        ))
    }

    /// Make the leader directory durable, and the first time this process
    /// commits anything for `leader`, its ancestor chain as well. The leaf
    /// sync makes the state's rename and a new batch file durable on every
    /// commit; the ancestor chain only holds the directory's creation, so it
    /// is synced once per (process, leader) rather than on every append serve
    /// cycle, and a failed chain sync re-arms so the next commit retries it. A
    /// predecessor can create the chain and die before its own barrier
    /// completes, so a directory that already exists proves nothing. A batch
    /// acknowledged over a chain this process never synced would claim a
    /// durability its directory entries do not have.
    fn sync_leader_directory(&self, leader: &str, dir: &Path) -> anyhow::Result<()> {
        let first_commit = self
            .synced_namespaces
            .lock()
            .unwrap()
            .insert(leader.to_string());
        if first_commit {
            if let Err(error) = self.sync_namespace_to_data_root(dir) {
                self.synced_namespaces.lock().unwrap().remove(leader);
                return Err(error);
            }
            return Ok(());
        }
        self.sync_directory(dir)?;
        Ok(())
    }

    fn guard(&self, leader: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.guards
            .lock()
            .unwrap()
            .entry(leader.to_string())
            .or_default()
            .clone()
    }

    fn dir(&self, leader: &str) -> PathBuf {
        self.root.join(leader)
    }

    fn followed_sessions(&self) -> Vec<String> {
        let mut sessions = Vec::new();
        let Ok(nodes) = self.filesystem.read_dir(&self.root) else {
            return sessions;
        };
        for node in nodes.into_iter().filter(|item| item.is_dir) {
            let Some(node_name) = node.file_name.to_str() else {
                continue;
            };
            let Ok(lineages) = self.filesystem.read_dir(&node.path) else {
                continue;
            };
            for lineage in lineages.into_iter().filter(|item| item.is_dir) {
                let Some(lineage_name) = lineage.file_name.to_str() else {
                    continue;
                };
                if crate::ownership_store::validate_lineage(lineage_name).is_err() {
                    continue;
                }
                let Ok(generations) = self.filesystem.read_dir(&lineage.path) else {
                    continue;
                };
                for generation in generations.into_iter().filter(|item| item.is_dir) {
                    let Some(generation_name) = generation.file_name.to_str() else {
                        continue;
                    };
                    let session = format!("{node_name}/{lineage_name}/{generation_name}");
                    if validate_log_leader(&session).is_ok()
                        && self
                            .filesystem
                            .metadata(&generation.path.join("state.json"))
                            .is_ok_and(|m| m.is_file)
                    {
                        sessions.push(session);
                    }
                }
            }
        }
        sessions.sort();
        sessions.dedup();
        sessions
    }

    fn scan_committed_batches(&self, leader: &str) -> anyhow::Result<CommittedBatchScan> {
        self.scan_committed_batches_cancellable(leader, None, self.filesystem.as_ref())
    }

    fn scan_committed_batches_cancellable(
        &self,
        leader: &str,
        cancelled: Option<Arc<std::sync::atomic::AtomicBool>>,
        filesystem: &dyn cellule_ltx::FileSystem,
    ) -> anyhow::Result<CommittedBatchScan> {
        check_follower_work(cancelled.as_deref())?;
        let dir = self.dir(leader);
        let (read, directory_present): (cellule_ltx::HostDirIterator, bool) =
            match filesystem.read_dir_iter(&dir) {
                Ok(read) => (read, true),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    (Box::new(std::iter::empty()), false)
                }
                // A failed observation is retryable, not evidence of a damaged
                // batch. Caching it as an unknown gap would reject healthy tails
                // for the rest of the epoch and could declare a false loss.
                Err(error) => return Err(error.into()),
            };
        let mut batches =
            follower_index::Builder::new(filesystem, &dir).with_cancellation(cancelled.clone());
        let mut unreadable_end = None;
        let mut unknown_unreadable_range = false;
        for item in read {
            check_follower_work(cancelled.as_deref())?;
            let item = item?;
            let Some(name) = item.file_name.to_str() else {
                if item
                    .path
                    .extension()
                    .is_some_and(|suffix| suffix == "batch")
                {
                    unknown_unreadable_range = true;
                    warn!(
                        leader,
                        path = %item.path.display(),
                        "follower batch has a non-UTF-8 name"
                    );
                }
                continue;
            };
            anyhow::ensure!(
                !name.ends_with(".entry") && !name.ends_with(".entries"),
                "unsupported follower entry layout for {leader}; recreate development state"
            );
            if !name.ends_with(".batch") {
                continue;
            }
            let Some((named_first, named_last)) = follower_batch_range(name, ".batch") else {
                unknown_unreadable_range = true;
                warn!(
                    leader,
                    path = %item.path.display(),
                    "follower batch name does not contain a valid range"
                );
                continue;
            };
            if named_first > named_last || name != format!("{named_first}-{named_last}.batch") {
                unknown_unreadable_range = true;
                warn!(
                    leader,
                    path = %item.path.display(),
                    "follower batch name is reversed or noncanonical"
                );
                continue;
            }
            let decoded = follower_file::read(
                filesystem,
                &item.path,
                COMMITTED_BATCH_MAX_BYTES,
                "follower batch",
            )
            .and_then(|bytes| bytes.context("committed follower batch disappeared"))
            .and_then(|bytes| {
                let batch = decode_committed_batch(&bytes)?;
                let meta = committed_batch_meta(&bytes, &batch);
                Ok(meta)
            });
            check_follower_work(cancelled.as_deref())?;
            match decoded {
                Ok(batch) if batch.first == named_first && batch.last == named_last => {
                    batches.push(batch)?;
                }
                Ok(_) => {
                    unreadable_end = Some(unreadable_end.unwrap_or(0).max(named_last));
                    warn!(
                        leader,
                        path = %item.path.display(),
                        "follower batch filename does not match its committed range"
                    );
                }
                Err(error) => {
                    unreadable_end = Some(unreadable_end.unwrap_or(0).max(named_last));
                    warn!(
                        leader,
                        path = %item.path.display(),
                        %error,
                        "invalid committed follower batch ignored"
                    );
                }
            }
        }
        Ok(CommittedBatchScan {
            batches: batches.finish()?,
            unreadable_end,
            unknown_unreadable_range,
            directory_present,
        })
    }

    /// Recover the newest checksum-valid state whose live suffix is complete.
    /// The durable state file proves its prefix. A later batch can advance the
    /// base past a missing prefix because its `base` is a bucket watermark;
    /// every sequence above that base must still be present without a gap.
    fn recover_committed_state(
        &self,
        seed: FollowerState,
        batches: &mut follower_index::Index,
        cancelled: Option<Arc<std::sync::atomic::AtomicBool>>,
        filesystem: &dyn cellule_ltx::FileSystem,
    ) -> anyhow::Result<FollowerState> {
        if seed.fragment_epoch == 0 {
            return Ok(seed);
        }
        // Order candidate states separately from range coverage, spilling as
        // needed. Trying the largest end first avoids rescanning every prefix
        // in the normal case. Each candidate still uses the original seed:
        // a higher bucket base can legitimately discharge a missing prefix.
        let mut candidates = follower_index::Builder::candidates(filesystem, &self.root)
            .with_cancellation(cancelled.clone());
        for index in 0..batches.len() {
            check_follower_work(cancelled.as_deref())?;
            let batch = batches.get(index)?;
            if batch.state.fragment_epoch == seed.fragment_epoch && batch.state.end > seed.end {
                candidates.push(batch)?;
            }
        }
        let mut candidates = candidates.finish()?;
        for index in 0..candidates.len() {
            check_follower_work(cancelled.as_deref())?;
            let candidate = candidates.get(index)?;
            let mut covered = seed.end.max(candidate.state.base);
            for position in 0..batches.len() {
                check_follower_work(cancelled.as_deref())?;
                let batch = batches.get(position)?;
                if batch.state.fragment_epoch != seed.fragment_epoch || batch.last <= covered {
                    continue;
                }
                if batch.first > covered.saturating_add(1) {
                    break;
                }
                covered = covered.max(batch.last);
            }
            if covered >= candidate.state.end {
                return Ok(FollowerState {
                    fragment_epoch: seed.fragment_epoch,
                    base: seed.base.max(candidate.state.base),
                    end: candidate.state.end,
                    sealed_to: seed.sealed_to.max(candidate.state.sealed_to),
                });
            }
        }
        Ok(seed)
    }

    #[doc(hidden)]
    pub fn load(&self, leader: &str) -> anyhow::Result<FollowerState> {
        self.load_cancellable(leader, None, self.filesystem.as_ref(), None)
            .map(|(state, _)| state)
    }

    fn load_cancellable(
        &self,
        leader: &str,
        cancelled: Option<Arc<std::sync::atomic::AtomicBool>>,
        filesystem: &dyn cellule_ltx::FileSystem,
        seal: Option<u64>,
    ) -> anyhow::Result<(FollowerState, bool)> {
        check_follower_work(cancelled.as_deref())?;
        validate_log_leader(leader)?;
        if let Some(loaded) = self.logs.lock().unwrap().get(leader) {
            return Ok((loaded.state, false));
        }
        let seed = follower_state::load(
            filesystem,
            &self.dir(leader).join("state.json"),
            leader,
            &self.node,
        )
        .with_context(|| format!("invalid follower state for {leader}"))?;
        let mut published = None;
        let seed = match seed {
            Some((checkpoint, Some(start))) => {
                let recovered =
                    self.recover_journal(leader, checkpoint, start, filesystem, seal)?;
                published = Some(recovered);
                Some(recovered)
            }
            inactive => {
                let checkpoint = inactive.map(|(state, _)| state);
                Self::check_inactive_journal(filesystem, &self.dir(leader), checkpoint)?;
                checkpoint
            }
        };
        // Use one directory observation for both recovery and its evidence.
        // A second scan could lose the invalid or later file that explains why
        // recovery stopped, then certify the shortened state as complete.
        let mut batch_scan =
            self.scan_committed_batches_cancellable(leader, cancelled.clone(), filesystem)?;
        anyhow::ensure!(
            seed.is_some()
                || batch_scan.batches.is_empty()
                    && batch_scan.unreadable_end.is_none()
                    && !batch_scan.unknown_unreadable_range,
            "missing follower state for retained fragment {leader}"
        );
        let seed = seed.unwrap_or_default();
        let state = self.recover_committed_state(
            seed,
            &mut batch_scan.batches,
            cancelled.clone(),
            filesystem,
        )?;
        let disk_recovery_gap = batch_scan.recovery_gap(state, cancelled.as_deref())?;
        let acknowledged_range_missing =
            !batch_scan.covers_acknowledged_range(state, cancelled.as_deref())?;
        check_follower_work(cancelled.as_deref())?;
        self.logs.lock().unwrap().insert(
            leader.to_string(),
            LoadedFollowerState {
                state,
                disk_recovery_gap,
                acknowledged_range_missing,
            },
        );
        // Only this load's successful journal fold is a fresh barrier. A
        // retained batch can still advance the recovered end past that fold.
        Ok((state, published == Some(state)))
    }

    fn cache_state(&self, leader: &str, state: FollowerState) {
        let mut logs = self.logs.lock().unwrap();
        let disk_recovery_gap = logs.get(leader).and_then(|loaded| {
            let gap = loaded.disk_recovery_gap?;
            (gap.fragment_epoch == state.fragment_epoch
                && !matches!(gap.suspect_end, SuspectEnd::Known(end) if state.end >= end))
            .then_some(gap)
        });
        let acknowledged_range_missing = logs.get(leader).is_some_and(|loaded| {
            loaded.acknowledged_range_missing
                && loaded.state.fragment_epoch == state.fragment_epoch
                && state.base < loaded.state.end
        });
        logs.insert(
            leader.to_string(),
            LoadedFollowerState {
                state,
                disk_recovery_gap,
                acknowledged_range_missing,
            },
        );
    }

    fn recovered_disk_range_complete(&self, leader: &str) -> bool {
        self.logs
            .lock()
            .unwrap()
            .get(leader)
            .is_none_or(|loaded| loaded.disk_recovery_gap.is_none())
    }

    /// A complete file observation can disprove the warm cache's retained
    /// prefix too. Keep that refusal until cold verification, a covered base,
    /// or verified epoch adoption establishes authority again. This changes no
    /// durable watermark and cannot poison a later epoch or already covered
    /// prefix from a stale observation.
    fn mark_missing_range(&self, leader: &str, observed: FollowerState) {
        let mut logs = self.logs.lock().unwrap();
        if let Some(loaded) = logs.get_mut(leader) {
            if loaded.state.fragment_epoch == observed.fragment_epoch
                && loaded.state.base < observed.end
            {
                loaded.acknowledged_range_missing = true;
            }
        }
    }

    fn read_indexed_batch(
        &self,
        filesystem: &dyn cellule_ltx::FileSystem,
        leader: &str,
        state: FollowerState,
        meta: follower_index::BatchMeta,
    ) -> anyhow::Result<CommittedBatch> {
        let path = self
            .dir(leader)
            .join(format!("{}-{}.batch", meta.first, meta.last));
        let result = (|| {
            let bytes = follower_file::read(
                filesystem,
                &path,
                COMMITTED_BATCH_MAX_BYTES,
                "follower batch",
            )?
            .context("indexed follower batch disappeared")?;
            let batch = decode_committed_batch(&bytes)?;
            anyhow::ensure!(
                committed_batch_meta(&bytes, &batch) == meta,
                "indexed follower batch changed"
            );
            Ok(batch)
        })();
        if result.is_err() && meta.first <= state.end && meta.last > state.base {
            // The scan succeeded, but these acknowledged bytes could not be
            // verified a second time. A later duplicate must not re-credit
            // the original in-memory end over the unreadable source.
            self.mark_missing_range(leader, state);
        }
        result
    }

    #[doc(hidden)]
    pub fn persist(&self, leader: &str, state: FollowerState) -> anyhow::Result<()> {
        self.checkpoint_journal(leader)?;
        self.persist_timed(leader, state, None, None)?;
        self.cache_state(leader, state);
        Ok(())
    }

    /// Publish `state`, and with it the `batch` that this commit has written to
    /// `STAGED_BATCH`. One directory sync makes both durable: it covers both
    /// renames, and both contents are ordered before them. The batch goes first.
    /// So a crash in between leaves the previous state, or the new one with its
    /// batch, because filesystems keep the changes of a directory in order.
    /// Should one not, recovery refuses a state whose batch is missing.
    fn persist_timed(
        &self,
        leader: &str,
        state: FollowerState,
        batch: Option<&Path>,
        journal: Option<follower_state::JournalStart>,
    ) -> anyhow::Result<FollowerPersistTiming> {
        validate_log_leader(leader)?;
        let dir = self.dir(leader);
        self.filesystem.create_dir_all(&dir)?;
        let path = dir.join("state.json");
        let tmp = dir.join("state.json.tmp");
        let write_started = mono_us();
        self.filesystem.write(
            &tmp,
            &follower_state::encode_checkpoint(leader, &self.node, state, journal)?,
        )?;
        let write_us = mono_us().saturating_sub(write_started);
        let batch = batch.map(|batch| (dir.join(STAGED_BATCH), batch));
        let staged = batch.iter().map(|(staged, _)| staged.as_path());
        let staged = staged.chain([tmp.as_path()]).collect::<Vec<_>>();
        let fsync_started = mono_us();
        self.filesystem.sync_staged(&staged)?;
        let fsync_us = mono_us().saturating_sub(fsync_started);
        let rename_started = mono_us();
        if let Some((staged, batch)) = &batch {
            self.filesystem.rename(staged, batch)?;
        }
        self.filesystem.rename(&tmp, &path)?;
        let rename_us = mono_us().saturating_sub(rename_started);
        let dir_started = mono_us();
        self.sync_leader_directory(leader, &dir)?;
        let directory_us = mono_us().saturating_sub(dir_started);
        Ok(FollowerPersistTiming {
            write_us,
            fsync_us,
            rename_us,
            directory_us,
        })
    }

    /// Adopt a new fragment epoch — only against the record. A leader's
    /// stream announcing an epoch is not authority: a fenced leader could
    /// invent one above our seal mark and talk past the fence, so the view
    /// change is verified against the leader's folded node lease before any entry at
    /// the new epoch is accepted. `checked` is that record if this append has
    /// read it already: the leader waits for every read of a slow store.
    async fn adopt(
        &self,
        leader: &str,
        epoch: u64,
        first_seq: u64,
        checked: Option<log_tier::LogRecord>,
    ) -> bool {
        let record = match (checked, &self.bucket) {
            (Some(record), _) => record,
            (None, Some(bucket)) => match read_record(bucket, leader).await {
                Ok(Some(folded)) => folded.record,
                _ => return false,
            },
            (None, None) => return false,
        };
        let member = record.ensemble.contains(&self.node);
        let Ok(state) = self.load(leader) else {
            return false;
        };
        if record.epoch != epoch
            || record.state != LogState::Open
            || !member
            || state.sealed_to >= epoch
            || first_seq != 1
        {
            return false;
        }
        // A new fragment has no durable records before its first append.
        // Starting above sequence 1 would let its seal response certify an
        // epoch whose missing prefix cannot be gathered during recovery.
        // Old-fragment entries are garbage the record no longer references.
        // A damaged old batch has no readable epoch. If cleanup fails, its
        // range can poison the new fragment's completeness evidence. Refuse
        // adoption until cleanup succeeds; persist also syncs these deletions.
        crate::asyncrt::blocking_region(|| {
            if let Err(error) = self
                .checkpoint_journal(leader)
                .and_then(|_| self.remove_entries_below(leader, u64::MAX))
            {
                warn!(leader, epoch, %error, "fragment adoption could not remove the old files");
                return false;
            }
            self.persist(
                leader,
                FollowerState {
                    fragment_epoch: epoch,
                    base: first_seq.saturating_sub(1),
                    end: first_seq.saturating_sub(1),
                    sealed_to: state.sealed_to,
                },
            )
            .is_ok()
        })
    }

    /// Delete what an append left that failed, or that a crash interrupted, before
    /// its batch got a name. Nobody acknowledged it.
    fn discard_staged(&self, leader: &str) -> std::io::Result<()> {
        let staged = self.dir(leader).join(STAGED_BATCH);
        match self.filesystem.remove_file(&staged) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error),
            _ => Ok(()),
        }
    }

    fn remove_entries_below(&self, leader: &str, seq: u64) -> anyhow::Result<()> {
        let dir = self.dir(leader);
        let read = match self.filesystem.read_dir(&dir) {
            Ok(read) => read,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        for item in read {
            let name = item.file_name;
            let Some(name) = name.to_str() else { continue };
            // Reclaim a committed batch only when its whole range is covered.
            // Straddling batches retain their covered prefix as harmless data.
            if follower_batch_range(name, ".batch").is_some_and(|(_, last)| last <= seq) {
                self.filesystem.remove_file(&item.path)?;
                if let Some(profile) = &self.profile {
                    profile.spool.lock().unwrap().removed(&item.path);
                }
            }
        }
        Ok(())
    }

    /// One frame through the batch commit: the stream and the one-shot
    /// `/peer/log/append` share a single implementation, so an answer
    /// means the same thing on both transports.
    pub async fn append(&self, req: AppendReq) -> AppendResp {
        let mut answers = self.append_batch(AppendBatch::new(req)).await;
        debug_assert_eq!(answers.len(), 1, "one frame in, one answer out");
        answers.pop().expect("append_batch answers every frame")
    }

    /// Commit a batch of consecutive frames of one fragment as ONE
    /// durability chain and answer every frame from the committed end.
    ///
    /// Each frame's answer is its own: confirmed when the committed end
    /// reaches its last sequence, refused otherwise — exactly what it
    /// would have received alone, because the contiguity rule accepts the
    /// batch's entries in the order the frames arrived and a refusal stops
    /// the batch where a lone frame would have been refused. The cost this
    /// removes is one fsync chain per frame; see `serve_log_stream`.
    pub async fn append_batch(&self, batch: AppendBatch) -> Vec<AppendResp> {
        if batch.entry_bytes.is_none() || batch.frames.len() > SERVE_BATCH_FRAMES {
            warn!("append refused: invalid or oversized encoded follower batch");
            return batch
                .frames
                .iter()
                .map(|_| AppendResp {
                    ok: false,
                    end: 0,
                    epoch: None,
                })
                .collect();
        }

        fn refusals(count: usize, state: FollowerState) -> Vec<AppendResp> {
            (0..count)
                .map(|_| AppendResp {
                    ok: false,
                    end: state.end,
                    // No completed state barrier. Preserve the diagnostic
                    // end without letting a replay infer a durable prefix.
                    epoch: None,
                })
                .collect()
        }
        // Reserve before entering the follower commit path. The guard
        // covers the accepted entries and encoded copy through both syncs.
        let _commit = if let Some(profile) = &self.profile {
            let charge = (batch.entry_bytes.unwrap_or_default() + COMMITTED_BATCH_OVERHEAD) * 2;
            let Some(slot) = profile.receiver.enter() else {
                return refusals(batch.frames.len(), FollowerState::default());
            };
            let Some(permit) = profile.commit_buffers.reserve(charge as u64) else {
                profile.receiver.decline();
                return refusals(batch.frames.len(), FollowerState::default());
            };
            Some((permit, slot))
        } else {
            None
        };
        let frames = batch.frames;
        let leader = frames[0].leader.clone();
        let epoch = frames[0].epoch;
        let total_entries: usize = frames.iter().map(|frame| frame.entries.len()).sum();
        let handled = mono_us();
        let guard = self.guard(&leader);
        let guard_started = mono_us();
        let _held = guard.lock().await;
        let guard_us = mono_us().saturating_sub(guard_started);
        self.latency.guard.record(guard_us);
        let _emit = HandleTiming {
            handled,
            guard_us,
            entries: total_entries,
        };
        // The folded lease binds the digest to this exact owner session
        // and epoch. Recheck even on the fast path for an adopted fragment.
        let mut checked = None;
        if let Some(profile) = &self.profile {
            let folded = match &self.bucket {
                Some(bucket) if leader.contains('/') => {
                    read_record(bucket, &leader).await.ok().flatten()
                }
                _ => None,
            };
            checked = folded
                .filter(|folded| profile.accepts(folded, &self.node, epoch))
                .map(|folded| folded.record);
            if checked.is_none() {
                return refusals(frames.len(), FollowerState::default());
            }
        }
        // Recovery, adoption and an immutable batch replace files that upkeep
        // can be working on. An append to an open journal does not.
        let mut settled = None;
        if !self.journal_open(&leader, epoch) {
            settled = Some(self.settle(&leader).await);
        }
        let mut state = match self.load(&leader) {
            Ok(state) => state,
            Err(error) => {
                warn!(leader, %error, "append could not recover the follower state");
                return refusals(frames.len(), FollowerState::default());
            }
        };
        if state.fragment_epoch != epoch {
            if total_entries == 0 {
                // An idle probe at an epoch we do not hold: adopting here
                // would fix the fragment base at zero and poison the next
                // real append, so refuse — the probe measured the guard
                // lock and nothing else.
                return refusals(frames.len(), state);
            }
            let first = frames
                .iter()
                .flat_map(|frame| frame.entries.first())
                .map(|entry| entry.seq)
                .next()
                .unwrap_or(0);
            if !self.adopt(&leader, epoch, first, checked).await {
                // A refusal here degrades the leader to bucket acks; the
                // silent version cost the lab an unattributed 85 s window.
                warn!(
                    leader,
                    epoch,
                    held_epoch = state.fragment_epoch,
                    sealed_to = state.sealed_to,
                    "append refused: fragment adoption failed against the record"
                );
                return refusals(frames.len(), state);
            }
            // Successful adoption installed its state in the cache.
            state = match self.load(&leader) {
                Ok(state) => state,
                Err(_) => return refusals(frames.len(), state),
            };
        }
        if self
            .logs
            .lock()
            .unwrap()
            .get(&leader)
            .is_some_and(|loaded| loaded.acknowledged_range_missing)
        {
            // An end marker requires retained bytes; it is not proof that they
            // remain readable. Neither duplicates nor probes may re-credit a
            // damaged witness. Cold valid bytes, a genuinely covered base or
            // adoption of a new epoch must establish its range again.
            return refusals(frames.len(), state);
        }
        // The shipping decision is cellule_logic::log_tier::FollowerLog; drive
        // it entry by entry so the seal and contiguity refusals are exactly
        // the modeled ones.
        let mut log = log_tier::FollowerLog {
            fragment_epoch: state.fragment_epoch,
            base: state.base,
            end: state.end,
            sealed_to: state.sealed_to,
        };
        let dir = self.dir(&leader);
        // An open journal already has its files in this folder.
        if settled.is_some() && self.filesystem.create_dir_all(&dir).is_err() {
            return refusals(frames.len(), state);
        }
        // The accepted prefix of every frame in the burst persists as ONE
        // checksum-protected commit file. It carries the entries and their
        // resulting follower state. The state file must independently retain
        // the acknowledged end before answering: if a committed batch later
        // disappears, scanning only the remaining batches could certify a
        // shorter (or empty) fragment as complete. Both files become durable
        // together, once per burst and not per frame.
        let persist_started = mono_ms();
        let mut entry_write_us = 0_u64;
        // Each frame's answer needs its own last sequence after the frames
        // have given up their entries to the commit below.
        let frame_count = frames.len();
        let lasts: Vec<Option<u64>> = frames
            .iter()
            .map(|frame| frame.entries.last().map(|entry| entry.seq))
            .collect();
        let truncate_to = frames
            .iter()
            .map(|frame| frame.truncate_to)
            .max()
            .unwrap_or(0);
        let mut accepted: Vec<Entry> = Vec::new();
        'accept: for frame in frames {
            // A frame the fragment already covers confirms from the end
            // without reapplying — the resume rule's follower half. The
            // model refuses a covered sequence as a contiguity break, and
            // alone that refusal is harmless because the frame's answer is
            // read off the end anyway; in a batch it must not stop the
            // frames behind it, which a retransmission delivers in the same
            // burst as the duplicate. Only a real gap or seal stops the
            // batch, where it would have refused the lone frame too.
            if frame
                .entries
                .last()
                .is_none_or(|entry| entry.seq <= log.end)
            {
                continue;
            }
            for entry in frame.entries {
                if !log.accept_append(epoch, entry.seq) {
                    warn!(
                        leader,
                        epoch,
                        seq = entry.seq,
                        end = log.end,
                        sealed_to = log.sealed_to,
                        "append refused: seal or contiguity"
                    );
                    break 'accept;
                }
                accepted.push(entry);
            }
        }
        let mut new_state = FollowerState {
            fragment_epoch: log.fragment_epoch,
            base: log.base,
            end: log.end,
            sealed_to: log.sealed_to,
        };
        // The truncate folds into the commit file's state. The watermark is
        // monotone per lane, so the burst's newest value is what applying
        // each frame's in turn would leave — capped below the burst's first
        // accepted sequence, because `decode_committed_batch` rejects a
        // file whose first entry is at or below its base, and a later
        // frame's watermark can cover an earlier frame's range once the
        // bucket proves it mid-burst. The rest of the truncation arrives
        // with the next round's watermark.
        let truncate_to = match accepted.first() {
            Some(first) => truncate_to.min(first.seq.saturating_sub(1)),
            None => truncate_to,
        };
        if truncate_to > 0 {
            let mut truncated = log_tier::FollowerLog {
                fragment_epoch: new_state.fragment_epoch,
                base: new_state.base,
                end: new_state.end,
                sealed_to: new_state.sealed_to,
            };
            truncated.truncate(truncate_to.min(new_state.end));
            new_state.base = truncated.base;
        }

        let settled = match settled {
            None if !self.journal_fits(&leader, &accepted) => {
                let waiting = mono_us();
                let settled = self.settle(&leader).await;
                let waited_us = mono_us().saturating_sub(waiting);
                self.latency.upkeep_wait.record(waited_us);
                Some(settled)
            }
            settled => settled,
        };
        // Materialize any outstanding journal before returning to immutable
        // batches. Both paths run under the same fragment guard and permits.
        let journal = crate::asyncrt::blocking_region(|| {
            // Only a pure idle probe may leave the verified journal in place.
            // A duplicate, truncation or cold recovery still needs the full fold.
            if total_entries == 0 && truncate_to == 0 {
                if let Some(timing) = self.probe_journal(&leader, state)? {
                    return Ok(Some(timing));
                }
            }
            self.journal_commit(&leader, state, new_state, &accepted, settled.is_some())
        });
        match journal {
            Err(error) => {
                warn!(leader, %error, "follower journal commit failed");
                return refusals(frame_count, state);
            }
            Ok(Some(elapsed)) => {
                if let Err(error) = self.publish_late_end(&leader, settled).await {
                    warn!(leader, %error, "follower journal end stays unpublished");
                    return refusals(frame_count, state);
                }
                info!(
                    event = "log_append_serve",
                    leader,
                    frames = frame_count,
                    entries = total_entries,
                    guard_ms = _emit.guard_us / 1000,
                    entry_write_us = elapsed.write_us,
                    state_write_us = 0,
                    state_fsync_us = elapsed.fsync_us,
                    state_rename_us = elapsed.rename_us,
                    state_directory_us = elapsed.directory_us,
                    "follower persisted journal append"
                );
                return append_replies(lasts, new_state);
            }
            Ok(None) => {}
        }
        debug_assert!(settled.is_some(), "upkeep beside an immutable batch");
        let mut commit_ok = true;
        let mut batch_path = None;
        if !accepted.is_empty() {
            let first = accepted
                .first()
                .expect("an accepted batch has a first entry")
                .seq;
            let last = accepted
                .last()
                .expect("an accepted batch has a last entry")
                .seq;
            let path = dir.join(format!("{first}-{last}.batch"));
            if let Some(profile) = &self.profile {
                let Some(cost) = committed_entry_bytes(&accepted) else {
                    return refusals(frame_count, state);
                };
                if !profile
                    .spool
                    .lock()
                    .unwrap()
                    .reserve(&path, (cost + COMMITTED_BATCH_OVERHEAD) as u64)
                {
                    profile.receiver.decline();
                    return refusals(frame_count, state);
                }
            }
            let encoded = encode_committed_batch(new_state, &accepted);
            let write_started = mono_us();
            commit_ok = self
                .filesystem
                .write(&dir.join(STAGED_BATCH), &encoded)
                .is_ok();
            entry_write_us = mono_us().saturating_sub(write_started);
            batch_path = Some(path);
        }
        let handle_ms = mono_us().saturating_sub(_emit.handled) / 1000;
        let persist_ms = mono_ms().saturating_sub(persist_started);
        let state_started = mono_ms();
        let state_persist = if !commit_ok {
            Err(anyhow!("the follower batch did not reach its commit point"))
        } else {
            // Also persist duplicate/probe responses: a cold load may have
            // recovered a batch whose previous state commit was never acked.
            // Returning its end without this barrier would reopen the same
            // missing-batch hole. Cache advancement occurs only after persist.
            // Keep the fragment guard and the admission permits on this
            // task until the full barrier finishes. Other leaders and lease
            // renewals can progress while this worker waits for the disk.
            crate::asyncrt::blocking_region(|| {
                let persisted = self.persist_timed(&leader, new_state, batch_path.as_deref(), None);
                if persisted.is_ok() && (!accepted.is_empty() || new_state.base > state.base) {
                    // Reclaim only after the independent base/end is durable.
                    // Best-effort deletion may retain already-covered files.
                    let _ = self.remove_entries_below(&leader, new_state.base);
                }
                persisted
            })
        };
        let state_ok = state_persist.is_ok();
        let state_timing = state_persist.unwrap_or_default();
        info!(
            event = "log_append_serve",
            leader,
            frames = frame_count,
            entries = total_entries,
            guard_ms = _emit.guard_us / 1000,
            handle_ms,
            persist_ms,
            state_ms = mono_ms().saturating_sub(state_started),
            entry_write_us,
            state_write_us = state_timing.write_us,
            state_fsync_us = state_timing.fsync_us,
            state_rename_us = state_timing.rename_us,
            state_directory_us = state_timing.directory_us,
            "follower persisted an append batch"
        );
        if let Some(profile) = &self.profile {
            if state_ok && !accepted.is_empty() {
                profile.receiver.completed(
                    mono_ms(),
                    committed_entry_bytes(&accepted).unwrap_or_default() as u64,
                    state_timing
                        .fsync_us
                        .saturating_add(state_timing.directory_us),
                );
            } else if !state_ok {
                profile.receiver.decline();
                // The commit may have failed before its batch got a name. The
                // charge then stays until the staged file is gone.
                if let Some(path) = batch_path {
                    let found = self.filesystem.metadata(&path);
                    if found.is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
                        && self.discard_staged(&leader).is_ok()
                    {
                        profile.spool.lock().unwrap().removed(&path);
                    }
                }
            }
        }
        if !state_ok {
            return refusals(frame_count, state);
        }
        self.cache_state(&leader, new_state);
        append_replies(lasts, new_state)
    }

    /// Persist the seal mark BEFORE answering: once the response leaves,
    /// this follower must refuse the sealed epoch forever, including across
    /// a restart.
    pub async fn seal(&self, req: &SealReq) -> anyhow::Result<SealResp> {
        let guard = self.guard(&req.leader);
        let _held = guard.lock().await;
        let _settled = self.settle(&req.leader).await;
        // Keep both guards while the disk works, but let the executor
        // service lease renewals and other leaders during the barrier.
        crate::asyncrt::blocking_region(|| self.seal_locked(req))
    }

    fn seal_locked(&self, req: &SealReq) -> anyhow::Result<SealResp> {
        let (state, folded) =
            self.load_cancellable(&req.leader, None, self.filesystem.as_ref(), Some(req.epoch))?;
        let sealed = state.sealed(req.epoch);
        let end = sealed.end;
        if !folded || sealed != state {
            self.persist_seal(&req.leader, sealed)?;
        }
        // Verify each committed payload once while retaining only bounded
        // metadata. The held guard freezes the range against append/adoption/GC;
        // certifying it does not require materializing a TailResp payload.
        let mut scan = self.scan_committed_batches(&req.leader)?;
        let covered = scan.covers_acknowledged_range(state, None)?;
        if !covered {
            self.mark_missing_range(&req.leader, state);
        }
        let retained_complete = state.end == end
            && scan.directory_present
            && !scan.unknown_unreadable_range
            && self.recovered_disk_range_complete(&req.leader)
            && scan.recovery_gap(state, None)?.is_none()
            && covered;
        if !retained_complete {
            warn!(
                leader = req.leader,
                fragment_epoch = state.fragment_epoch,
                base = state.base,
                end,
                "sealed follower cannot certify its incomplete retained range"
            );
        }
        Ok(SealResp {
            end,
            base: Some(state.base),
            fragment_epoch: if retained_complete {
                state.fragment_epoch
            } else {
                0
            },
            held_fragment_epoch: Some(state.fragment_epoch),
        })
    }

    /// One fragment-GC pass over every leader this node follows. A
    /// fragment is garbage when its epoch is closed: the record moved past
    /// it (reconfiguration or a reopened incarnation force-tiered or
    /// recovered it away), or the record at its epoch is Sealed (recovery
    /// certified and uploaded the tail, so this copy is redundant by
    /// write-all). The deletion runs under the per-leader guard, keeps the
    /// state file, and extends the seal mark over the closed epoch, so a
    /// straggling append at it is refused rather than resurrected.
    pub async fn gc_fragments(&self) {
        let Some(bucket) = &self.bucket else { return };
        let leaders = self.followed_sessions();
        for leader in leaders {
            let Ok(Some(folded)) = read_record(bucket, &leader).await else {
                continue;
            };
            let record = folded.record;
            let guard = self.guard(&leader);
            let _held = guard.lock().await;
            let _settled = self.settle(&leader).await;
            let Ok(state) = self.load(&leader) else {
                continue;
            };
            if state.fragment_epoch == 0 {
                continue;
            }
            let closed = log_tier::fragment_closed(&record, state.fragment_epoch);
            if !closed {
                continue;
            }
            // No later append replaces this file, and its session keeps its directory.
            let _ = self.discard_staged(&leader);
            if state.base == state.end
                && self
                    .filesystem
                    .metadata(&self.dir(&leader).join("state.json"))
                    .is_ok_and(|metadata| metadata.is_file)
            {
                // Already empty; nothing to remove, and the state file
                // stays as the seal-mark carrier.
                let _ = self.persist(
                    &leader,
                    FollowerState {
                        sealed_to: state.sealed_to.max(state.fragment_epoch),
                        ..state
                    },
                );
                continue;
            }
            if self.checkpoint_journal(&leader).is_err() {
                continue;
            }
            let _ = self.remove_entries_below(&leader, u64::MAX);
            if self
                .persist(
                    &leader,
                    FollowerState {
                        fragment_epoch: state.fragment_epoch,
                        base: state.end,
                        end: state.end,
                        sealed_to: state.sealed_to.max(state.fragment_epoch),
                    },
                )
                .is_ok()
            {
                info!(
                    leader,
                    epoch = state.fragment_epoch,
                    "fragment GC: closed epoch's fragments removed"
                );
            }
        }
    }

    /// Buffered inspection for diagnostics. Production recovery uses the bounded
    /// tail snapshot stream instead. Return entries while append, seal, adoption, and GC
    /// cannot change the fragment. The range and the data therefore describe
    /// one follower state rather than two observations around a concurrent write.
    pub async fn tail(&self, req: &TailReq) -> anyhow::Result<TailResp> {
        let guard = self.guard(&req.leader);
        let _held = guard.lock().await;
        let _settled = self.settle(&req.leader).await;
        self.read_tail(req)
    }

    fn read_tail(&self, req: &TailReq) -> anyhow::Result<TailResp> {
        let mut entries = Vec::new();
        let mut range = self.visit_tail(
            self.filesystem.as_ref(),
            req,
            &Arc::new(std::sync::atomic::AtomicBool::new(false)),
            |entry| {
                entries.push(entry);
                Ok(())
            },
        )?;
        entries.sort_by_key(|entry| entry.seq);
        entries.dedup_by_key(|entry| entry.seq);
        range.complete &= tail_covers_sealed_range(range.base, range.end, &entries);
        Ok(TailResp { range, entries })
    }

    fn visit_tail(
        &self,
        filesystem: &dyn cellule_ltx::FileSystem,
        req: &TailReq,
        cancelled: &Arc<std::sync::atomic::AtomicBool>,
        mut visit: impl FnMut(Entry) -> anyhow::Result<()>,
    ) -> anyhow::Result<TailRange> {
        // Only checksum-protected committed batches supply retained entries.
        // Unsupported development layouts cannot supply recovery evidence.
        let (state, _) =
            self.load_cancellable(&req.leader, Some(cancelled.clone()), filesystem, None)?;
        self.checkpoint_journal(&req.leader)?;
        let base = state.base;
        let end = state.end;
        let mut batch_scan = self.scan_committed_batches_cancellable(
            &req.leader,
            Some(cancelled.clone()),
            filesystem,
        )?;
        let covered = batch_scan.covers_acknowledged_range(state, Some(cancelled))?;
        if !covered {
            self.mark_missing_range(&req.leader, state);
        }
        // A checksum-invalid batch above `base` was whole when it got its name,
        // and may have been acknowledged before it was damaged. Treating it as
        // complete can lose data, so the recovered gap stays until
        // retransmission covers its end.
        // Replay can use different batch boundaries and leave the torn file
        // behind. Sequence coverage, not the health of every overlapping file,
        // proves that its retained rows have replacements. An unparseable name
        // still has no bounded range that replacement coverage can discharge.
        let mut retained_files_complete = covered
            && !batch_scan.unknown_unreadable_range
            && self.recovered_disk_range_complete(&req.leader);
        let dir = self.dir(&req.leader);
        for position in 0..batch_scan.batches.len() {
            anyhow::ensure!(
                !cancelled.load(Ordering::Acquire),
                "tail snapshot cancelled"
            );
            let meta = batch_scan.batches.get(position)?;
            if meta.state.fragment_epoch != state.fragment_epoch {
                continue;
            }
            let batch = self.read_indexed_batch(filesystem, &req.leader, state, meta)?;
            for entry in batch.entries.into_iter().filter(|entry| entry.seq > base) {
                anyhow::ensure!(
                    !cancelled.load(Ordering::Acquire),
                    "tail snapshot cancelled"
                );
                visit(entry)?;
            }
        }
        match filesystem.read_dir_iter(&dir) {
            Ok(entries) => {
                for entry in entries {
                    check_follower_work(Some(cancelled))?;
                    entry?;
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                self.mark_missing_range(&req.leader, state);
                retained_files_complete = false;
                if state.fragment_epoch != 0 {
                    warn!(
                        leader = req.leader,
                        %error,
                        "follower directory could not be read while building a tail"
                    );
                }
            }
            Err(error) => return Err(error.into()),
        }
        Ok(TailRange {
            fragment_epoch: state.fragment_epoch,
            base,
            end,
            complete: retained_files_complete,
        })
    }
}

/// Flush order of a retained bundle key, `log/<session>/bundle/e<epoch>-<seq>.ltxb`,
/// as the numeric (epoch, seq) pair: the shipper's sequence counter is
/// monotonic for the session and the epoch only rises, so this is the order
/// the rows were captured in. A key sort is not: `e10-` sorts before `e9-`.
/// A key that does not parse sorts last, after every bundle the shipper
/// named, so a foreign object under the prefix cannot move a real bundle.
fn bundle_flush_order(key: &str) -> (u64, u64, String) {
    let parsed = key
        .rsplit('/')
        .next()
        .and_then(|name| name.strip_prefix('e'))
        .and_then(|name| name.strip_suffix(".ltxb"))
        .and_then(|name| name.split_once('-'))
        .and_then(|(epoch, seq)| Some((epoch.parse::<u64>().ok()?, seq.parse::<u64>().ok()?)));
    match parsed {
        Some((epoch, seq)) => (epoch, seq, String::new()),
        None => (u64::MAX, u64::MAX, key.to_string()),
    }
}

/// Split the listed bundles, `(key, size)`, into the gather windows of a
/// recovery: consecutive bundles in flush order whose sizes sum to at most
/// `budget`. A bundle larger than the budget is a window of its own, so the
/// fold always advances, and an empty listing is one empty window, so the
/// follower tails still fold. The listing's size is the bound on the rows a
/// window's bundles can carry, so the plan needs no read.
fn gather_windows(mut bundles: Vec<(String, u64)>, budget: u64) -> Vec<Vec<String>> {
    bundles.sort_by_cached_key(|(key, _)| bundle_flush_order(key));
    let mut windows: Vec<Vec<String>> = vec![Vec::new()];
    let mut held = 0_u64;
    for (key, size) in bundles {
        let open = windows.last_mut().expect("a gather window is always open");
        if !open.is_empty() && held.saturating_add(size) > budget {
            windows.push(vec![key]);
            held = size;
        } else {
            open.push(key);
            held = held.saturating_add(size);
        }
    }
    windows
}

fn tail_covers_sealed_range(base: u64, end: u64, entries: &[Entry]) -> bool {
    if base > end {
        return false;
    }
    // `(base, end]` is empty here. `tail` can still expose an entry above
    // `end` because an entry-file sync precedes the state commit, but that
    // unacknowledged debris says nothing about this retained range.
    if base == end {
        return true;
    }
    let mut covered = base;
    for entry in entries {
        if entry.seq <= covered {
            continue;
        }
        if covered.checked_add(1) != Some(entry.seq) {
            return false;
        }
        covered = entry.seq;
        if covered == end {
            return true;
        }
    }
    covered == end
}

/// The signed production implementation. It preserves the previous request
/// construction, authentication, response validation, and timeout behavior.
pub struct SignedPeerTransport {
    http: reqwest::Client,
    stream_http: reqwest::Client,
    auth: Arc<PeerAuth>,
}

impl SignedPeerTransport {
    /// Retain the application's HTTP pools and authentication. The stream
    /// client must allow a long-lived upgraded body without a total timeout.
    pub fn from_clients(
        http: reqwest::Client,
        stream_http: reqwest::Client,
        auth: Arc<PeerAuth>,
    ) -> Self {
        Self {
            http,
            stream_http,
            auth,
        }
    }

    fn for_cli(auth: Arc<PeerAuth>) -> anyhow::Result<Self> {
        Ok(Self::from_clients(
            reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(10))
                .tcp_nodelay(true)
                .build()?,
            reqwest::Client::builder()
                .connect_timeout(std::time::Duration::from_secs(5))
                .tcp_nodelay(true)
                .build()?,
            auth,
        ))
    }
}

impl LogTransport for SignedPeerTransport {
    fn post<'a>(
        &'a self,
        node: &'a str,
        addr: &'a str,
        path: &'a str,
        body: Vec<u8>,
        deadline: Option<std::time::Duration>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = anyhow::Result<bytes::Bytes>> + Send + 'a>,
    > {
        Box::pin(async move {
            let mut builder = self.http.post(format!("http://{addr}{path}"));
            if let Some(deadline) = deadline {
                builder = builder.timeout(deadline);
            }
            let request = self.auth.sign(builder, "POST", path, &body, node)?;
            let mut response = request.body(body).send().await?;
            // Status before response-auth: a peer can answer an unsigned
            // route error, and callers need that status to classify
            // a protocol-incapable member separately from transport failure.
            if !response.status().is_success() {
                let status = response.status();
                return Err(anyhow::Error::new(PeerHttpError { status })
                    .context(format!("peer {node} answered {status}")));
            }
            crate::peer_auth::validate_response(response.headers())?;
            if response
                .content_length()
                .is_some_and(|length| length > CONTROL_REPLY_CAP as u64)
            {
                anyhow::bail!("log control reply exceeds {CONTROL_REPLY_CAP} byte limit");
            }
            let mut collected = Vec::new();
            let mut frames = 0;
            while let Some(chunk) = response.chunk().await? {
                if chunk.len() > CONTROL_REPLY_CAP.saturating_sub(collected.len()) {
                    anyhow::bail!("log control reply exceeds {CONTROL_REPLY_CAP} byte limit");
                }
                // Reserve only accepted bytes, including with an absent or
                // misleading Content-Length. Do not retain a chunk list.
                collected.try_reserve_exact(chunk.len())?;
                collected.extend_from_slice(&chunk);
                frames += 1;
                if frames == 16 {
                    frames = 0;
                    tokio::task::yield_now().await;
                }
            }
            Ok(bytes::Bytes::from(collected))
        })
    }

    fn open_stream<'a>(
        &'a self,
        node: &'a str,
        addr: &'a str,
        path: &'a str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = anyhow::Result<LogStreamIo>> + Send + 'a>>
    {
        Box::pin(async move {
            // The supplied pool survives stream reconnects; the application
            // controls its transport and handshake timeout policy.
            let builder = self
                .stream_http
                .post(format!("http://{addr}{path}"))
                .header(hyper::header::CONNECTION, "upgrade")
                .header(hyper::header::UPGRADE, "cellule-log-stream");
            let request = self.auth.sign(builder, "POST", path, &[], node)?;
            let response = request.send().await?;
            if response.status() != reqwest::StatusCode::SWITCHING_PROTOCOLS {
                let status = response.status();
                return Err(anyhow::Error::new(PeerHttpError { status })
                    .context(format!("peer {node} refused the stream: {status}")));
            }
            crate::peer_auth::validate_response(response.headers())?;
            Ok(Box::new(response.upgrade().await?) as LogStreamIo)
        })
    }
}

/// A peer answered with an HTTP error status: typed so callers can tell
/// "the route is not there" from transport silence.
#[derive(Debug)]
struct PeerHttpError {
    status: reqwest::StatusCode,
}

impl std::fmt::Display for PeerHttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "peer answered {}", self.status)
    }
}

impl std::error::Error for PeerHttpError {}

// ── The leader side ─────────────────────────────────────────────────────────

#[derive(Clone)]
#[doc(hidden)]
pub struct Member {
    pub node: String,
    pub addr: String,
}

/// One round's work for one member lane: the shared request and the slot
/// its answer lands in.
#[doc(hidden)]
pub struct LaneJob {
    pub req: Arc<AppendReq>,
    /// Submission time in monotonic microseconds, for the lane-wait split.
    pub enqueued: u64,
    /// The request's entry bytes, released from the stream window when the
    /// member answers.
    pub bytes: u64,
    pub resp: tokio::sync::oneshot::Sender<Option<(String, u64)>>,
}

/// One outstanding round, counted from submission until its completion is
/// applied or discarded. The completion owns this guard after the network
/// future resolves, so cancellation releases every reservation exactly once.
/// Follower-side handler timing carrier for the serve event.
struct HandleTiming {
    handled: u64,
    guard_us: u64,
    #[allow(dead_code)]
    entries: usize,
}

struct OutstandingRound(Arc<std::sync::atomic::AtomicU64>);

impl Drop for OutstandingRound {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// The fleet shipper for ONE ensemble at one epoch: assigns sequence
/// numbers, POSTs pipelined batches to every member, and reports all-acked.
/// Each member's ordered lane keeps its fragment contiguous. Membership and
/// epoch are immutable, so an ensemble change builds and swaps a new shipper.
/// The stream window (the stream-window design): per-member
/// append accounting and the fleet watermark. Each ordered lane keeps the
/// contiguous acked end its follower reports, the watermark is the minimum
/// across members, and admission is bounded per lane by appends and bytes,
/// so a slow member becomes bounded backpressure instead of unbounded
/// queueing. `CELLULE_LOG_WINDOW=0` (the default) disables the stream and
/// the ship loop keeps today's round bound.
#[doc(hidden)]
pub struct StreamWindow {
    /// Appends one lane may hold in flight.
    window: u64,
    /// Request bytes one lane may hold in flight.
    byte_cap: u64,
    lanes: Vec<StreamLane>,
    /// The fleet watermark: the minimum contiguous acked end across
    /// members. Monotone by `fetch_max`; a concurrent stale minimum can
    /// only be conservative, never ahead.
    watermark: std::sync::atomic::AtomicU64,
}

struct StreamLane {
    inflight: std::sync::atomic::AtomicU64,
    bytes: std::sync::atomic::AtomicU64,
    /// This member's contiguous acked end. Monotone because the lane is
    /// one ordered worker and `append_confirms` only accepts an end that
    /// covers the batch at the leader's fragment epoch.
    acked: std::sync::atomic::AtomicU64,
}

impl StreamWindow {
    #[doc(hidden)]
    pub fn new(window: u64, byte_cap: u64, members: usize) -> Self {
        Self {
            window,
            byte_cap,
            lanes: (0..members)
                .map(|_| StreamLane {
                    inflight: std::sync::atomic::AtomicU64::new(0),
                    bytes: std::sync::atomic::AtomicU64::new(0),
                    acked: std::sync::atomic::AtomicU64::new(0),
                })
                .collect(),
            watermark: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// True while every lane has room for one more append. The slowest
    /// member closes the window; its lane refilling is what reopens it.
    #[doc(hidden)]
    pub fn admit(&self) -> bool {
        self.lanes.iter().all(|lane| {
            lane.inflight.load(Ordering::SeqCst) < self.window
                && lane.bytes.load(Ordering::SeqCst) < self.byte_cap
        })
    }

    #[doc(hidden)]
    pub fn submitted(&self, lane: usize, bytes: u64) {
        self.lanes[lane].inflight.fetch_add(1, Ordering::SeqCst);
        self.lanes[lane].bytes.fetch_add(bytes, Ordering::SeqCst);
    }

    #[doc(hidden)]
    pub fn answered(&self, lane: usize, bytes: u64) {
        self.lanes[lane].inflight.fetch_sub(1, Ordering::SeqCst);
        self.lanes[lane].bytes.fetch_sub(bytes, Ordering::SeqCst);
    }

    /// A confirmed append: advance the lane's acked end to what its
    /// follower reported and recompute the watermark. Returns the new
    /// watermark when it moved. A refusal or failure never reaches here,
    /// so a lagging or refusing member pins the watermark in place.
    #[doc(hidden)]
    pub fn confirmed(&self, lane: usize, end: u64) -> Option<u64> {
        self.lanes[lane].acked.fetch_max(end, Ordering::SeqCst);
        let minimum = self
            .lanes
            .iter()
            .map(|lane| lane.acked.load(Ordering::SeqCst))
            .min()
            .unwrap_or(0);
        let prior = self.watermark.fetch_max(minimum, Ordering::SeqCst);
        (minimum > prior).then_some(minimum)
    }

    #[cfg(cellule_internal_tests)]
    #[doc(hidden)]
    pub fn watermark(&self) -> u64 {
        self.watermark.load(Ordering::SeqCst)
    }
}

/// The fleet shipper for ONE ensemble at one epoch: assigns sequence
/// numbers, POSTs one in-flight batch to every member, and reports
/// all-acked. One batch at a time is what keeps each follower's fragment
/// contiguous. Membership and epoch are immutable — an ensemble change
/// builds a new shipper and the manager swaps it.
pub struct FleetShipper {
    transport_budget: Arc<Mutex<work::Transport>>,
    eligible_until: Arc<std::sync::atomic::AtomicU64>,
    followers: log_tier::FollowerPolicy,
    node: String,
    transport: Arc<dyn LogTransport>,
    live_log: Arc<LiveLogTransitions>,
    record: log_tier::LogRecord,
    /// True only after the authoritative record applies `may_have_fleet_acks`
    /// for this epoch. The first eligible batch publishes the marker before
    /// its acknowledgements are credited; a failed publication permanently
    /// degrades the shipper. Recovery uses the marker to distinguish an epoch
    /// without fleet credits from an all-amnesiac ensemble with possible acks.
    activated: Arc<std::sync::atomic::AtomicBool>,
    epoch: u64,
    members: Vec<Member>,
    /// One ordered lane per member: a single worker serves that member's
    /// rounds strictly in submission order, so pipelining across rounds
    /// can never reorder appends at a follower — contiguity holds by
    /// construction and the follower needs no reorder state.
    lanes: Vec<tokio::sync::mpsc::UnboundedSender<LaneJob>>,
    /// Rounds the ship loop may keep in flight at once.
    pipeline: usize,
    seq: std::sync::atomic::AtomicU64,
    /// A failed member degrades the shipper permanently: fleet proofs stop
    /// and every ack rides the bucket, which is always safe, until the
    /// maintenance loop CASes a fresh ensemble.
    degraded: Arc<std::sync::atomic::AtomicBool>,
    /// Batches between capture and credit, one count per round. The
    /// reconfigure barrier cannot see such a batch in the shipped/tiered
    /// counters — its frames credit only after the round completes — so
    /// `maintain` must refuse to step epochs while any is out, or a frame
    /// covered only by the old ensemble could ack under a record that no
    /// longer names its holders.
    outstanding: Arc<std::sync::atomic::AtomicU64>,
    /// The gray-follower ledger lives with the member lanes now: append
    /// timings feed it from each lane worker, and it outlives this shipper
    /// so quarantine survives the swap.
    policy: Arc<cellule_logic::log_evict::EvictionPolicy>,
    /// The stream window, when `CELLULE_LOG_WINDOW` enables it. `None` keeps
    /// the round-bounded ship loop unchanged.
    stream: Option<Arc<StreamWindow>>,
}

impl crate::ltx_repl::Shipper for FleetShipper {
    fn ship(
        &self,
        batch: Vec<ShipEntry>,
        covered_seq: u64,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = crate::ltx_repl::ShipCompletion> + Send + 'static>,
    > {
        self.ship_batch(batch, covered_seq)
    }

    fn active(&self) -> bool {
        self.is_active()
    }

    fn epoch(&self) -> u64 {
        self.epoch
    }

    fn pipeline(&self) -> usize {
        self.pipeline
    }

    fn admit(&self) -> bool {
        self.stream.as_ref().is_none_or(|stream| stream.admit())
    }
}

impl FleetShipper {
    fn degrade(&self, why: &str) {
        degrade_shared(&self.degraded, self.epoch, why);
    }

    async fn post_append(&self, member: &Member, req: &AppendReq) -> AppendSend {
        post_append_to(&self.transport, &self.policy, member, req, &[]).await
    }

    fn is_active(&self) -> bool {
        self.followers.permits(self.members.len())
            && !self.degraded.load(Ordering::SeqCst)
            && self.eligible_until.load(Ordering::Acquire) > crate::ownership_store::now_ms()
    }
}

/// One member's answer to one append POST, classified for the health
/// ledger: a parsed response, a protocol-level incapability (route
/// missing or body unparseable — quarantine), or a transient transport
/// failure (retry).
enum AppendSend {
    Answered(AppendResp),
    Incapable(anyhow::Error),
    Failed(#[allow(dead_code)] anyhow::Error),
}

/// Even a successful response must identify the requested fragment and
/// cover the batch. A retransmission can confirm when it echoes the same
/// fragment epoch and its contiguous end covers the batch — the entries are
/// durable there, which is all write-all needs, and it is exactly the shape
/// a hedged retransmission produces when the original landed first. The
/// epoch echo is what makes the refusal reading sound: a follower on
/// another fragment reports an end that says nothing about these sequences.
#[doc(hidden)]
pub fn append_confirms(req_epoch: u64, last: u64, resp: &AppendResp) -> bool {
    resp.epoch == Some(req_epoch) && resp.end >= last
}

/// Whether one ATTEMPT confirms this append. Only a well-formed answer can:
/// a transport failure and a protocol-level incapability report on the
/// attempt, not on what the follower holds.
fn send_confirms(req_epoch: u64, last: u64, send: &AppendSend) -> bool {
    matches!(send, AppendSend::Answered(resp) if append_confirms(req_epoch, last, resp))
}

fn degrade_shared(degraded: &std::sync::atomic::AtomicBool, epoch: u64, why: &str) {
    if !degraded.swap(true, Ordering::SeqCst) {
        warn!(epoch, why, "log ensemble degraded; acks ride the bucket");
    }
}

/// The longest one append may take. Bounded by the eviction backstop, not the
/// generic client timeout: an append slower than the backstop triggers the
/// evict regardless, and a gray follower must not pin the in-flight batch (and
/// with it the reconfigure barrier) for ten seconds.
fn append_limit_ms(policy: &cellule_logic::log_evict::EvictionPolicy) -> u64 {
    policy.backstop_ms.saturating_add(100)
}

/// The append POST: a binary body (the entries dominate it), a JSON
/// response, within [`append_limit_ms`].
async fn post_append_to(
    transport: &Arc<dyn LogTransport>,
    policy: &cellule_logic::log_evict::EvictionPolicy,
    member: &Member,
    req: &AppendReq,
    following: &[LaneJob],
) -> AppendSend {
    let deadline = std::time::Duration::from_millis(append_limit_ms(policy));
    let encode_started = mono_us();
    let body = encode_lane_append(req, following);
    let encode_us = mono_us().saturating_sub(encode_started);
    let body_len = body.len();
    let bytes = match transport
        .post(
            &member.node,
            &member.addr,
            "/peer/log/append",
            body,
            Some(deadline),
        )
        .await
    {
        Ok(bytes) => bytes,
        // A missing or unimplemented route cannot serve log appends. Everything
        // else (timeouts, resets, 5xx) stays a transient failure.
        Err(error) => {
            let incapable = error
                .downcast_ref::<PeerHttpError>()
                .is_some_and(|http| matches!(http.status.as_u16(), 404 | 405 | 501));
            return if incapable {
                AppendSend::Incapable(error)
            } else {
                AppendSend::Failed(error)
            };
        }
    };
    tracing::debug!(
        target: "timing",
        event = "log_append_encode",
        encode_us,
        body_len,
        "append body encoded"
    );
    match serde_json::from_slice(&bytes) {
        Ok(resp) => AppendSend::Answered(resp),
        // A 200 whose body is not an AppendResp is no cellule follower.
        Err(error) => AppendSend::Incapable(error.into()),
    }
}

/// How the lane arms its hedge deadline. `Fixed` is the lab override
/// (`CELLULE_LOG_HEDGE_MS`; 0 disables hedging); `Adaptive` derives the
/// deadline from the follower-health ledger per arming, so the deadline
/// tracks the fleet's measured honest tail instead of a constant that a
/// loaded fleet's tail can cross (the log-hedge-deadline design).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HedgeMode {
    Fixed(u64),
    Adaptive,
}

fn resolve_hedge_ms(
    tuning: &LaneTuning,
    policy: &cellule_logic::log_evict::EvictionPolicy,
    health: &Arc<Mutex<cellule_logic::log_evict::FollowerHealth>>,
) -> u64 {
    match tuning.hedge {
        HedgeMode::Fixed(ms) => ms,
        HedgeMode::Adaptive => health.lock().unwrap().hedge_deadline_ms(policy, mono_ms()),
    }
}

/// The per-lane knobs that ride beside the transport handles: the hedge
/// deadline, this lane's slot in the stream window when the window is on,
/// and whether the lane speaks the ordered stream transport.
#[doc(hidden)]
pub struct LaneTuning {
    pub hedge: HedgeMode,
    pub stream: Option<(Arc<StreamWindow>, usize)>,
    pub stream_transport: bool,
}

/// Resolve one append's answer: the health sample, the rtt event, the
/// confirmation reading, the window accounting, and the caller's oneshot.
/// Shared by the serial lane, the stream lane, and the stream lane's
/// hedge and fallback paths, so every transport reads an answer the same
/// way.
#[allow(clippy::too_many_arguments)]
fn resolve_append(
    member: &Member,
    policy: &cellule_logic::log_evict::EvictionPolicy,
    health: &Arc<Mutex<cellule_logic::log_evict::FollowerHealth>>,
    tuning: &LaneTuning,
    batch: impl Into<LaneBatch>,
    started: u64,
    write_ms: u64,
    resp: AppendSend,
) {
    let batch = batch.into();
    let done = mono_ms();
    health
        .lock()
        .unwrap()
        .append_completed(&member.node, done, done.saturating_sub(started));
    info!(
        event = "log_append_rtt",
        member = member.node,
        entries = batch.entry_count(),
        rounds = batch.following.len() + 1,
        lane_wait_ms = started.saturating_sub(batch.first.enqueued / 1000),
        rtt_ms = done.saturating_sub(started),
        write_ms,
        "append round trip completed"
    );
    let (epoch, last) = (batch.first.req.epoch, batch.last_seq());
    let outcome = match resp {
        AppendSend::Answered(resp) if append_confirms(epoch, last, &resp) => {
            health.lock().unwrap().append_confirmed(&member.node, epoch);
            Some(resp.end)
        }
        AppendSend::Incapable(error) => {
            // Fast rejections read as healthy latency samples, so
            // the gray verdicts never fire on this member and the
            // rebuild re-picks it forever (#95): quarantine it
            // here and the next rebuild recruits around it.
            warn!(
                member = member.node,
                %error,
                "follower cannot serve log appends; quarantined from recruitment"
            );
            health
                .lock()
                .unwrap()
                .append_incapable(policy, &member.node, done);
            None
        }
        // A follower with a full disk refuses at once, so its latency looks
        // healthy, and a rebuild would take the same one again.
        AppendSend::Failed(_) | AppendSend::Answered(_) => {
            health
                .lock()
                .unwrap()
                .append_failed(policy, &member.node, epoch, done);
            None
        }
    };
    // One health sample per POST. A short or wrong-epoch answer cannot
    // confirm the combined append. Each original round still needs its
    // other member replies, activation fence and ordered ledger credit.
    for job in batch.jobs() {
        // The window accounting settles BEFORE the round future can
        // resolve: by the time the ship loop sees a completed round, every
        // one of its lane slots is already released.
        if let Some((window, index)) = &tuning.stream {
            window.answered(*index, job.bytes);
            if let Some(end) = &outcome {
                if let Some(watermark) = window.confirmed(*index, *end) {
                    info!(
                        event = "log_watermark_advance",
                        watermark,
                        member = member.node,
                        "fleet watermark advanced"
                    );
                }
            }
        }
        let _ = job.resp.send(outcome.map(|end| (member.node.clone(), end)));
    }
}

/// One batch through the one-shot HTTP path, hedged: the serial lane's whole
/// step, used when the host selects individual HTTP requests.
async fn http_append_job(
    member: &Member,
    transport: &Arc<dyn LogTransport>,
    policy: &cellule_logic::log_evict::EvictionPolicy,
    health: &Arc<Mutex<cellule_logic::log_evict::FollowerHealth>>,
    tuning: &LaneTuning,
    batch: LaneBatch,
    http: Option<&latency::Sender>,
) {
    let start = mono_us();
    if let Some(metrics) = http {
        metrics.dispatched(&batch, start);
    }
    let started = start / 1000;
    health.lock().unwrap().append_started(&member.node, started);
    let last = batch.last_seq();
    let req = &batch.first.req;
    let send = || post_append_to(transport, policy, member, req, &batch.following);
    // The hedge: appends are idempotent per sequence — a duplicate of a
    // persisted range refuses with an end that covers it, which
    // `append_confirms` reads as the ack — so a round trip stuck in a
    // platform tail is raced by a second copy. This is what keeps one
    // slow append from stalling its round and every round behind it
    // (#140).
    //
    // The race is for the first CONFIRMING answer, never for the first
    // answer: a duplicate may only ever turn a non-confirmation into a
    // confirmation, so in every other case the round's verdict and the
    // health-ledger classification are the ORIGINAL attempt's, exactly
    // as if no duplicate had been sent. Returning whichever attempt
    // merely resolved first instead lets a hedge that fails fast cancel
    // a healthy original — failing a round the original was about to
    // confirm, degrading the whole shipper onto bucket acks for a tail
    // it had already absorbed, and quarantining a live member for
    // `quarantine_ms` when the duplicate's answer is an `Incapable` one.
    // The lane therefore waits the loser out whenever the winner does
    // not confirm. That wait is bounded and small: both attempts carry
    // the same eviction-backstop deadline, so the lane holds a job for
    // at most `hedge_ms` longer than the un-hedged path did.
    let hedge_ms = resolve_hedge_ms(tuning, policy, health);
    let resp = if hedge_ms == 0 {
        send().await
    } else {
        let mut original = std::pin::pin!(send());
        let inside_deadline = crate::asyncrt::select_biased! {
            "the original response wins a tie with the hedge deadline so no duplicate is sent";
            resp = &mut original => Some(resp),
            _ = crate::asyncrt::sleep(std::time::Duration::from_millis(hedge_ms)) => None,
        };
        match inside_deadline {
            // Answered before the deadline: no duplicate is sent, and
            // the answer stands whether or not it confirms.
            Some(resp) => resp,
            None => {
                info!(
                    event = "log_append_hedge",
                    member = member.node,
                    entries = batch.entry_count(),
                    hedge_ms,
                    "append hedged after the deadline"
                );
                let mut hedged = std::pin::pin!(send());
                let (winner, winner_is_original) = crate::asyncrt::select_biased! {
                    "the original attempt wins simultaneous replies so it retains the verdict";
                    resp = &mut original => (resp, true),
                    resp = &mut hedged => (resp, false),
                };
                if send_confirms(req.epoch, last, &winner) {
                    winner
                } else if winner_is_original {
                    // Give the duplicate the rest of its deadline, and
                    // take it only to upgrade a non-confirmation.
                    let late = hedged.await;
                    if send_confirms(req.epoch, last, &late) {
                        late
                    } else {
                        winner
                    }
                } else {
                    // The duplicate answered first and did not confirm:
                    // whatever it said, the original owns the verdict.
                    original.await
                }
            }
        }
    };
    resolve_append(member, policy, health, tuning, batch, started, 0, resp);
    if let Some(metrics) = http {
        metrics.http_rtt.record(mono_us().saturating_sub(start));
    }
}

/// One member's ordered append lane. A single worker serves the member's
/// rounds strictly in submission order, so several rounds in flight can
/// never reorder appends at this follower; the worker exits when its
/// shipper is dropped and the channel closes. With the stream transport
/// the same worker pumps one long-lived duplex instead of awaiting each
/// request round trip.
#[doc(hidden)]
pub async fn member_lane(
    member: Member,
    transport: Arc<dyn LogTransport>,
    policy: Arc<cellule_logic::log_evict::EvictionPolicy>,
    health: Arc<Mutex<cellule_logic::log_evict::FollowerHealth>>,
    tuning: LaneTuning,
    jobs: tokio::sync::mpsc::UnboundedReceiver<LaneJob>,
    stop: crate::ltx_repl::StopToken,
) {
    MemberLane {
        member,
        transport,
        policy,
        health,
        tuning,
    }
    .run(jobs, stop, None)
    .await
}

struct MemberLane {
    member: Member,
    transport: Arc<dyn LogTransport>,
    policy: Arc<cellule_logic::log_evict::EvictionPolicy>,
    health: Arc<Mutex<cellule_logic::log_evict::FollowerHealth>>,
    tuning: LaneTuning,
}

impl MemberLane {
    async fn run(
        self,
        mut jobs: tokio::sync::mpsc::UnboundedReceiver<LaneJob>,
        stop: crate::ltx_repl::StopToken,
        http: Option<Arc<latency::Sender>>,
    ) {
        let Self {
            member,
            transport,
            policy,
            health,
            tuning,
        } = self;
        if tuning.stream_transport {
            stream_lane(
                &member, &transport, &policy, &health, &tuning, &mut jobs, &stop,
            )
            .await;
            return;
        }
        let mut carry = None;
        loop {
            let job = crate::asyncrt::select_biased! {
                "a stop signal that ties queued work prevents the lane from taking another job";
                _ = stop.stopped() => break,
                job = LaneBatch::receive(&mut jobs, &mut carry) => job,
            };
            let Some(batch) = job else { break };
            let work = http_append_job(
                &member,
                &transport,
                &policy,
                &health,
                &tuning,
                batch,
                http.as_deref(),
            );
            tokio::pin!(work);
            crate::asyncrt::select_biased! {
                "a stop signal that ties one-shot completion ends the lane before more work";
                _ = stop.stopped() => break,
                _ = &mut work => {},
            }
        }
    }
}

/// One frame the stream lane has written and not yet matched to a
/// response. `job` empties when the hedge answers first; the entry then
/// only holds the FIFO slot for the stream's late duplicate answer.
struct StreamInFlight {
    // A hedged answer may take the job while replay still retains the frame.
    _reservation: Arc<AppendReq>,
    job: Option<LaneJob>,
    frame: Vec<u8>,
    /// When the frame was written — queue residency starts here.
    started: u64,
    /// How long the socket write itself blocked the lane worker. Nonzero
    /// values mean TCP backpressure paces the lane; ~zero means the lane
    /// waits on the follower's serve cycle, not on the wire.
    write_ms: u64,
    /// The head-stall event fired for this frame (once per frame).
    stall_reported: bool,
    /// When the frame became the pipeline head — the follower's service
    /// clock. The health ledger and the hedge run on THIS, not on the
    /// write time: with W frames queued, write-to-resolve includes up to
    /// W round trips of residency, and a ledger built for one-in-flight
    /// lanes reads that as grayness and evicts a healthy member (the
    /// 2026-08-21 stall attribution).
    head_started: Option<u64>,
    hedged: bool,
}

#[derive(Clone, Copy)]
enum StreamProgress {
    AwaitingFirstResponse,
    ReceivedResponse,
}

impl StreamProgress {
    fn after_response(self) -> Self {
        match self {
            Self::AwaitingFirstResponse => Self::ReceivedResponse,
            Self::ReceivedResponse => self,
        }
    }

    fn permits_replay(self) -> bool {
        matches!(self, Self::ReceivedResponse)
    }
}

/// The progress recovered by consuming and fully retiring one connection.
/// Replay code cannot carry progress away from a live connection.
struct RetiredStream {
    progress: StreamProgress,
}

impl RetiredStream {
    fn permits_replay(&self) -> bool {
        self.progress.permits_replay()
    }
}

/// One physical append stream, its reader, and the progress observed on that
/// stream. A new connection always starts without progress. Only a response
/// matched to a frame advances its state, so a one-shot answer cannot permit a
/// replay on a silent stream. Dropping `responses` closes the reader's sender;
/// `retire` then joins the reader before a replacement stream can start.
struct StreamConnection {
    write: tokio::io::WriteHalf<LogStreamIo>,
    responses: reply_reader::Responses,
    reader: crate::asyncrt::TaskHandle<()>,
    progress: StreamProgress,
}

impl StreamConnection {
    fn new(
        write: tokio::io::WriteHalf<LogStreamIo>,
        responses: reply_reader::Responses,
        reader: crate::asyncrt::TaskHandle<()>,
    ) -> Self {
        Self {
            write,
            responses,
            reader,
            progress: StreamProgress::AwaitingFirstResponse,
        }
    }

    async fn retire(self) -> RetiredStream {
        let Self {
            write,
            responses,
            reader,
            progress,
        } = self;
        drop(write);
        drop(responses);
        let _ = reader.await;
        RetiredStream { progress }
    }
}

/// The follower end of one stream lane, and what the lane records about it.
///
/// The kernel of a frozen follower still accepts a connection and a few
/// frames, so only time tells it from a slow one. Every wait for it has a
/// deadline, a little past the eviction backstop, and a stop ends it at once.
struct StreamPeer<'a> {
    member: &'a Member,
    transport: &'a Arc<dyn LogTransport>,
    policy: &'a cellule_logic::log_evict::EvictionPolicy,
    health: &'a Arc<Mutex<cellule_logic::log_evict::FollowerHealth>>,
    tuning: &'a LaneTuning,
    limit_ms: u64,
    stop: &'a crate::ltx_repl::StopToken,
}

impl StreamPeer<'_> {
    /// When a wait that begins now has to end.
    fn deadline(&self) -> u64 {
        mono_ms().saturating_add(self.limit_ms)
    }

    /// When the oldest unanswered frame must have its answer.
    fn head_deadline(&self, inflight: &std::collections::VecDeque<StreamInFlight>) -> Option<u64> {
        let head = inflight.iter().find(|entry| entry.job.is_some())?;
        Some(head.head_started?.saturating_add(self.limit_ms))
    }

    /// The follower owes something from now on, unless it already did. The
    /// watch evicts it, or suspects this node, by the age of that debt.
    fn append_started(&self, now: u64) {
        let mut health = self.health.lock().unwrap();
        health.append_started(&self.member.node, now);
    }

    fn resolve(
        &self,
        batch: impl Into<LaneBatch>,
        started: u64,
        write_ms: u64,
        answer: AppendSend,
    ) {
        resolve_append(
            self.member,
            self.policy,
            self.health,
            self.tuning,
            batch,
            started,
            write_ms,
            answer,
        );
    }

    fn report_expired(&self, step: &'static str) {
        warn!(
            event = "log_stream_expired",
            member = self.member.node,
            limit_ms = self.limit_ms,
            step,
            "append stream closed: the follower did not keep up in time"
        );
    }

    async fn dial(&self, deadline: u64) -> anyhow::Result<StreamConnection> {
        let dialed =
            self.transport
                .open_stream(&self.member.node, &self.member.addr, "/peer/log/stream");
        let io = self.wait("dial", deadline, dialed).await?;
        let (read, write) = tokio::io::split(io);
        let (responses, reader) = reply_reader::spawn(read)?;
        Ok(StreamConnection::new(write, responses, reader))
    }

    /// A failed write can leave a part of the frame behind, so the caller
    /// retires the connection.
    async fn write(
        &self,
        conn: &mut StreamConnection,
        frame: &[u8],
        deadline: u64,
    ) -> anyhow::Result<()> {
        self.wait("write", deadline, write_frame(&mut conn.write, frame))
            .await
    }

    async fn wait<T>(
        &self,
        step: &'static str,
        deadline: u64,
        work: impl std::future::Future<Output = anyhow::Result<T>>,
    ) -> anyhow::Result<T> {
        crate::asyncrt::select_biased! {
            "a stop signal that ties a wait for the follower releases the lane first";
            _ = self.stop.stopped() => Err(anyhow::anyhow!("append lane stopped")),
            done = crate::asyncrt::timeout_at(deadline, work) => match done {
                Ok(done) => done,
                Err(elapsed) => {
                    self.report_expired(step);
                    Err(anyhow::Error::new(elapsed).context("append stream stalled"))
                }
            },
        }
    }
}

/// How the write of one frame ended.
enum FrameWrite {
    Done,
    /// The stream ended, or an answer broke its protocol.
    Broken,
    /// The follower neither took the frame nor answered an older one in time.
    Expired,
}

/// A failed append and every round queued behind it. Their sequences follow a
/// gap now, which the follower refuses, and asking a silent one again would
/// cost each of them a whole limit.
fn with_queued(
    job: LaneJob,
    jobs: &mut tokio::sync::mpsc::UnboundedReceiver<LaneJob>,
) -> LaneBatch {
    let mut batch = LaneBatch::from(job);
    while let Ok(queued) = jobs.try_recv() {
        batch.following.push(queued);
    }
    batch
}

/// Arm the service clock on the current head — the first unresolved
/// frame — and give the health ledger its start sample.
fn arm_head(peer: &StreamPeer<'_>, inflight: &mut std::collections::VecDeque<StreamInFlight>) {
    if let Some(head) = inflight.iter_mut().find(|entry| entry.job.is_some()) {
        if head.head_started.is_none() {
            let now = mono_ms();
            head.head_started = Some(now);
            peer.append_started(now);
        }
    }
}

/// The stream lane (the ordered-transport design): pump queued
/// jobs down one ordered duplex and match responses strictly FIFO, so W
/// frames ride the wire while the follower's single reader keeps apply
/// order equal to submission order. The resume rule: on a broken stream,
/// redial once and retransmit every unanswered frame in order — the
/// follower's covering-end reading turns duplicates into acks, so the
/// follower's own state decides what was persisted, never the leader's
/// sent count (BrokenStreamResumeBlind is the model tooth). A break with
/// no progress since the last dial fails every outstanding job instead,
/// which degrades the shipper exactly as a failed append does today. A
/// head frame stalled past the hedge deadline is raced by a one-shot
/// duplicate. One that stays unanswered for as long as an HTTP append may
/// take fails every outstanding job without a replay: the eviction backstop
/// is behind it, and the rounds hold up a replacement ensemble. A peer that
/// refuses ordered streams is classified as incapable; the configured lane
/// never silently changes transport modes.
async fn stream_lane(
    member: &Member,
    transport: &Arc<dyn LogTransport>,
    policy: &cellule_logic::log_evict::EvictionPolicy,
    health: &Arc<Mutex<cellule_logic::log_evict::FollowerHealth>>,
    tuning: &LaneTuning,
    jobs: &mut tokio::sync::mpsc::UnboundedReceiver<LaneJob>,
    stop: &crate::ltx_repl::StopToken,
) {
    let mut conn: Option<StreamConnection> = None;
    let mut inflight: std::collections::VecDeque<StreamInFlight> =
        std::collections::VecDeque::new();
    let mut hedge_rx: Option<futures_util::future::BoxFuture<'static, AppendSend>> = None;
    let peer = StreamPeer {
        member,
        transport,
        policy,
        health,
        tuning,
        // The watch has to see a silent follower before the lane gives up on
        // it: only the watch can tell that all of them fell silent at once.
        limit_ms: append_limit_ms(policy).saturating_add(POSTURE_TICK_MS),
        stop,
    };

    async fn retire_connection(conn: &mut Option<StreamConnection>) {
        if let Some(conn) = conn.take() {
            let _ = conn.retire().await;
        }
    }

    /// Match an answer with the oldest frame. False if the stream broke its
    /// protocol: an answer without a frame, or one that does not parse.
    fn settle_answer(
        peer: &StreamPeer<'_>,
        inflight: &mut std::collections::VecDeque<StreamInFlight>,
        progress: &mut StreamProgress,
        payload: &[u8],
    ) -> bool {
        let Some(mut entry) = inflight.pop_front() else {
            return false;
        };
        *progress = progress.after_response();
        let mut parsed = true;
        // Without a job, the hedge has answered this frame already. The
        // stream's duplicate then only frees the FIFO slot.
        if let Some(job) = entry.job.take() {
            let answer = serde_json::from_slice::<AppendResp>(payload);
            parsed = answer.is_ok();
            peer.resolve(
                job,
                entry.head_started.unwrap_or(entry.started),
                entry.write_ms,
                match answer {
                    Ok(answer) => AppendSend::Answered(answer),
                    Err(error) => AppendSend::Failed(error.into()),
                },
            );
        }
        if parsed {
            arm_head(peer, inflight);
        }
        parsed
    }

    /// Write one frame, and count the answers that come in meanwhile: a
    /// follower that takes large frames slowly keeps up. `inflight` holds only
    /// what this stream has sent. Without an unanswered frame, `deadline` is
    /// the limit of the write.
    async fn write_and_settle(
        peer: &StreamPeer<'_>,
        conn: &mut StreamConnection,
        inflight: &mut std::collections::VecDeque<StreamInFlight>,
        frame: &[u8],
        mut deadline: u64,
    ) -> FrameWrite {
        let StreamConnection {
            write,
            responses,
            progress,
            ..
        } = conn;
        let mut writing = std::pin::pin!(write_frame(write, frame));
        loop {
            // If the head's deadline passes during the write, the head is a
            // round that has failed already.
            if let Some(head) = peer.head_deadline(inflight) {
                deadline = head;
            } else {
                // The follower has to take this frame before anything else.
                peer.append_started(mono_ms());
            }
            let answer = crate::asyncrt::select_biased! {
                "a finished frame wins a tie with an answer, which the lane reads next";
                done = peer.wait("write", deadline, &mut writing) => {
                    return match done {
                        Ok(()) => FrameWrite::Done,
                        Err(_) if mono_ms() >= deadline => FrameWrite::Expired,
                        Err(_) => FrameWrite::Broken,
                    };
                },
                answer = responses.recv(), if !inflight.is_empty() => answer,
            };
            let settled =
                answer.is_some_and(|payload| settle_answer(peer, inflight, progress, &payload));
            if !settled {
                return FrameWrite::Broken;
            }
            deadline = peer.deadline();
        }
    }

    /// Fail every unanswered frame and what is queued behind them; the round
    /// futures then fail and the shipper degrades through the existing path.
    fn fail_all(
        peer: &StreamPeer<'_>,
        inflight: &mut std::collections::VecDeque<StreamInFlight>,
        jobs: &mut tokio::sync::mpsc::UnboundedReceiver<LaneJob>,
    ) {
        for entry in inflight.drain(..) {
            if let Some(job) = entry.job {
                peer.resolve(
                    with_queued(job, jobs),
                    entry.started,
                    entry.write_ms,
                    AppendSend::Failed(anyhow::anyhow!("append stream failed")),
                );
            }
        }
    }

    loop {
        // Disconnected: wait for work, then establish.
        if conn.is_none() {
            let job = crate::asyncrt::select_biased! {
                "a stop signal that ties queued work prevents a new stream connection";
                _ = stop.stopped() => None,
                job = jobs.recv() => job,
            };
            let Some(job) = job else { return };
            // The dial is a part of this append, for the ledger as well: a
            // follower that never completes one must reach the backstop.
            let started = mono_ms();
            let deadline = peer.deadline();
            peer.append_started(started);
            let mut established = match peer.dial(deadline).await {
                Ok(established) => established,
                Err(error) => {
                    let incapable = error
                        .downcast_ref::<PeerHttpError>()
                        .is_some_and(|http| matches!(http.status.as_u16(), 404 | 405 | 501));
                    peer.resolve(
                        with_queued(job, jobs),
                        started,
                        0,
                        if incapable {
                            AppendSend::Incapable(error)
                        } else {
                            AppendSend::Failed(error)
                        },
                    );
                    continue;
                }
            };
            let frame = encode_append(&job.req);
            let started = mono_ms();
            if let Err(error) = peer.write(&mut established, &frame, deadline).await {
                let write_ms = mono_ms().saturating_sub(started);
                established.retire().await;
                peer.resolve(
                    with_queued(job, jobs),
                    started,
                    write_ms,
                    AppendSend::Failed(error.context("append stream write failed")),
                );
                continue;
            }
            conn = Some(established);
            inflight.push_back(StreamInFlight {
                _reservation: job.req.clone(),
                job: Some(job),
                frame,
                started,
                write_ms: mono_ms().saturating_sub(started),
                stall_reported: false,
                head_started: None,
                hedged: false,
            });
            arm_head(&peer, &mut inflight);
            continue;
        }

        // The hedge deadline for the head frame, when one is eligible.
        let armed_hedge_ms = if hedge_rx.is_none() {
            resolve_hedge_ms(tuning, policy, health)
        } else {
            0
        };
        let hedge_deadline = if armed_hedge_ms > 0 {
            inflight
                .iter()
                .find(|entry| entry.job.is_some())
                .filter(|entry| !entry.hedged)
                .and_then(|entry| Some(entry.head_started?.saturating_add(armed_hedge_ms)))
        } else {
            None
        };
        let expires = peer.head_deadline(&inflight);
        let hedge_first = match (hedge_deadline, expires) {
            (Some(hedge), Some(expires)) => hedge < expires,
            (hedge, _) => hedge.is_some(),
        };
        let wake = if hedge_first { hedge_deadline } else { expires };
        // The head-stall ledger (the overload-stability design): a head
        // outstanding past half the backstop is on its way to evicting a
        // member, and this is the leader's only view of WHERE the frame
        // sat — write_ms says whether the socket write drained; a frame
        // that wrote in ~0 ms yet goes unanswered was not read.
        {
            let now = mono_ms();
            let queued = inflight.len();
            if let Some(head) = inflight.iter_mut().find(|entry| entry.job.is_some()) {
                if let Some(head_started) = head.head_started {
                    let age_ms = now.saturating_sub(head_started);
                    if !head.stall_reported && age_ms >= policy.backstop_ms / 2 {
                        head.stall_reported = true;
                        warn!(
                            event = "log_head_stall",
                            member = member.node,
                            age_ms,
                            queue_residency_ms = head_started.saturating_sub(head.started),
                            write_ms = head.write_ms,
                            entries = head.job.as_ref().map_or(0, |job| job.req.entries.len()),
                            bytes = head.frame.len(),
                            queued,
                            "stream head outstanding past half the backstop"
                        );
                    }
                }
            }
        }

        let responses = &mut conn.as_mut().expect("connected").responses;

        enum LaneEvent {
            Job(Option<LaneJob>),
            Response(Option<Vec<u8>>),
            HedgeFire,
            HedgeAnswer(AppendSend),
            Expired,
            Stopped,
        }
        let hedge_side = async {
            crate::asyncrt::select_biased! {
                "a deadline of the head wins a tie with the preceding hedge answer";
                fired = async {
                    match wake {
                        Some(deadline) => crate::asyncrt::sleep_until(deadline).await,
                        None => std::future::pending().await,
                    }
                } => {
                    let () = fired;
                    if hedge_first {
                        LaneEvent::HedgeFire
                    } else {
                        LaneEvent::Expired
                    }
                },
                answer = async {
                    match &mut hedge_rx {
                        Some(answer) => answer.await,
                        None => std::future::pending().await,
                    }
                } => LaneEvent::HedgeAnswer(answer),
            }
        };
        let event = crate::asyncrt::select_biased! {
            "a lane event wins a tie with hedge work so ordered stream progress runs first";
            event = async {
                crate::asyncrt::select_biased! {
                    "a stop signal that ties stream activity closes the lane first";
                    stopped = async {
                        stop.stopped().await;
                        LaneEvent::Stopped
                    } => stopped,
                    event = async {
                        crate::asyncrt::select_biased! {
                            "a queued append with reply capacity wins a tie with a response to preserve lane order";
                            // Every written frame needs a reply slot. Larger
                            // configured submission windows wait here while
                            // answers drain; otherwise bidirectional socket
                            // backpressure can deadlock this writer and reader.
                            job = jobs.recv(), if inflight.len() < reply_reader::CAPACITY => LaneEvent::Job(job),
                            response = responses.recv() => LaneEvent::Response(response),
                        }
                    } => event,
                }
            } => event,
            event = hedge_side => event,
        };

        match event {
            LaneEvent::Stopped => {
                fail_all(&peer, &mut inflight, jobs);
                retire_connection(&mut conn).await;
                return;
            }
            LaneEvent::Expired => {
                peer.report_expired("answer");
                hedge_rx = None;
                fail_all(&peer, &mut inflight, jobs);
                retire_connection(&mut conn).await;
            }
            LaneEvent::Job(None) => {
                retire_connection(&mut conn).await;
                return;
            }
            LaneEvent::Job(Some(job)) => {
                let frame = encode_append(&job.req);
                let started = mono_ms();
                let written = write_and_settle(
                    &peer,
                    conn.as_mut().expect("connected"),
                    &mut inflight,
                    &frame,
                    peer.deadline(),
                )
                .await;
                inflight.push_back(StreamInFlight {
                    _reservation: job.req.clone(),
                    job: Some(job),
                    frame,
                    started,
                    write_ms: mono_ms().saturating_sub(started),
                    stall_reported: false,
                    head_started: None,
                    hedged: false,
                });
                match written {
                    FrameWrite::Done => arm_head(&peer, &mut inflight),
                    FrameWrite::Expired => {
                        hedge_rx = None;
                        fail_all(&peer, &mut inflight, jobs);
                        retire_connection(&mut conn).await;
                    }
                    FrameWrite::Broken => {
                        let broken = conn.take().expect("connected");
                        conn = reconnect(broken, &peer, &mut inflight, jobs).await;
                    }
                }
            }
            LaneEvent::Response(answer) => {
                let progress = &mut conn.as_mut().expect("connected").progress;
                let settled = answer
                    .is_some_and(|payload| settle_answer(&peer, &mut inflight, progress, &payload));
                // Drop a stream that ended or broke its protocol, and let the
                // redial sort it out.
                if !settled {
                    let broken = conn.take().expect("connected");
                    conn = reconnect(broken, &peer, &mut inflight, jobs).await;
                }
            }
            LaneEvent::HedgeFire => {
                if let Some(entry) = inflight
                    .iter_mut()
                    .find(|entry| entry.job.is_some())
                    .filter(|entry| !entry.hedged)
                {
                    entry.hedged = true;
                    info!(
                        event = "log_append_hedge",
                        member = member.node,
                        hedge_ms = armed_hedge_ms,
                        "stream head hedged after the deadline"
                    );
                    // The lane owns and polls its duplicate. Ending the lane
                    // cancels the hedge and releases its physical request.
                    let transport = transport.clone();
                    let policy_owned = policy.clone();
                    let member_owned = member.clone();
                    let req = entry
                        .job
                        .as_ref()
                        .map(|job| job.req.clone())
                        .expect("checked job.is_some");
                    hedge_rx = Some(Box::pin(async move {
                        post_append_to(&transport, &policy_owned, &member_owned, &req, &[]).await
                    }));
                }
            }
            LaneEvent::HedgeAnswer(resp) => {
                hedge_rx = None;
                let mut confirmed = None;
                if let Some(entry) = inflight
                    .iter_mut()
                    .find(|entry| entry.hedged && entry.job.is_some())
                {
                    // The one-shot duplicate may only ever turn a
                    // non-confirmation into a confirmation (the #199 race
                    // rule): a duplicate that failed fast or answered
                    // Incapable proves nothing about what the follower
                    // holds, and the stream's own answer — bounded by the
                    // head's deadline — owns the verdict.
                    let last = entry
                        .job
                        .as_ref()
                        .map(|job| job.req.entries.last().map_or(0, |entry| entry.seq))
                        .unwrap_or(0);
                    let epoch = entry.job.as_ref().map(|job| job.req.epoch).unwrap_or(0);
                    if send_confirms(epoch, last, &resp) {
                        if let Some(job) = entry.job.take() {
                            let service_started = entry.head_started.unwrap_or(entry.started);
                            confirmed = Some((job, service_started, entry.write_ms));
                        }
                    }
                }
                if let Some((job, service_started, write_ms)) = confirmed {
                    // A one-shot answer proves that the follower is reachable,
                    // but it is not progress on this stream connection. Retire
                    // the stalled connection now, so its complete unresolved
                    // queue shares one deadline. `reconnect` permits one ordered
                    // replay only when this stream previously returned a frame.
                    let retired = conn.take().expect("connected").retire().await;
                    peer.resolve(job, service_started, write_ms, resp);
                    conn = redial_after_retire(retired, &peer, &mut inflight, jobs).await;
                } else {
                    arm_head(&peer, &mut inflight);
                }
            }
        }
    }

    /// Redial once and retransmit every unanswered frame in order. The
    /// follower's reported state decides what those retransmissions mean:
    /// a persisted range refuses with a covering end, which reads as the
    /// ack. A break with no answer since the last dial fails everything
    /// instead of looping.
    async fn reconnect(
        established: StreamConnection,
        peer: &StreamPeer<'_>,
        inflight: &mut std::collections::VecDeque<StreamInFlight>,
        jobs: &mut tokio::sync::mpsc::UnboundedReceiver<LaneJob>,
    ) -> Option<StreamConnection> {
        let retired = established.retire().await;
        redial_after_retire(retired, peer, inflight, jobs).await
    }

    async fn redial_after_retire(
        retired: RetiredStream,
        peer: &StreamPeer<'_>,
        inflight: &mut std::collections::VecDeque<StreamInFlight>,
        jobs: &mut tokio::sync::mpsc::UnboundedReceiver<LaneJob>,
    ) -> Option<StreamConnection> {
        if !retired.permits_replay() {
            fail_all(peer, inflight, jobs);
            return None;
        }
        // Hedge-resolved slots have no response coming on the new stream.
        inflight.retain(|entry| entry.job.is_some());
        // Nothing waits for a new stream, so the next append opens it. A dial
        // that hangs then costs what is queued behind it only one limit.
        if inflight.is_empty() {
            return None;
        }
        // The dial is a part of the next answer, for the ledger as well.
        peer.append_started(mono_ms());
        let mut deadline = peer.deadline();
        let Ok(mut conn) = peer.dial(deadline).await else {
            fail_all(peer, inflight, jobs);
            return None;
        };
        let mut unsent = std::mem::take(inflight);
        while let Some(mut entry) = unsent.pop_front() {
            // The retransmission restarts the frame's service; a stale head
            // clock would bill the outage to the follower's health.
            entry.head_started = None;
            let written = write_and_settle(peer, &mut conn, inflight, &entry.frame, deadline).await;
            inflight.push_back(entry);
            if !matches!(written, FrameWrite::Done) {
                inflight.append(&mut unsent);
                conn.retire().await;
                fail_all(peer, inflight, jobs);
                return None;
            }
            arm_head(peer, inflight);
            deadline = peer.deadline();
        }
        Some(conn)
    }
}

impl FleetShipper {
    /// Ship one batch to every member through its ordered lane.
    ///
    /// The synchronous prefix allocates the sequence range and enqueues the
    /// round on every member lane BEFORE returning the future, so submission
    /// order — not poll order — fixes the per-member append order. The
    /// returned future only collects the answers: `Some(last_seq)` when
    /// every member confirmed every entry fsync'd — the ack-all rule. Any
    /// failure degrades the shipper: fleet proofs stop and the gate rides
    /// the bucket upload, which is always safe. `covered_seq` rides along
    /// as the followers' truncate_to.
    fn ship_batch(
        &self,
        batch: Vec<ShipEntry>,
        covered_seq: u64,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = crate::ltx_repl::ShipCompletion> + Send + 'static>,
    > {
        if !self.is_active() || batch.is_empty() {
            return Box::pin(std::future::ready(
                crate::ltx_repl::ShipCompletion::unreserved(None),
            ));
        }
        // The count rises BEFORE the degraded check:
        // maintain sets degraded and then reads the outstanding count as
        // its drain barrier, so the old order let a batch slip past a
        // reconfiguration's decision and fleet-ack frames on the retired
        // ensemble that the barrier never counted.
        self.outstanding.fetch_add(1, Ordering::SeqCst);
        let outstanding = OutstandingRound(self.outstanding.clone());
        if self.degraded.load(Ordering::SeqCst) {
            return Box::pin(async move {
                crate::ltx_repl::ShipCompletion::reserved(None, outstanding)
            });
        }
        let first = self.seq.fetch_add(batch.len() as u64, Ordering::SeqCst) + 1;
        let entries: Vec<Entry> = batch
            .into_iter()
            .enumerate()
            .map(|(index, entry)| Entry {
                seq: first + index as u64,
                cell: entry.cell,
                cell_epoch: entry.epoch,
                txid: entry.txid,
                bytes: entry.bytes,
            })
            .collect();
        let last = first + entries.len() as u64 - 1;
        let req = Arc::new(AppendReq {
            leader: self.node.clone(),
            epoch: self.epoch,
            truncate_to: covered_seq,
            entries,
        });
        if !self
            .transport_budget
            .lock()
            .unwrap()
            .reserve(&req, self.members.len())
        {
            // A sequence range was assigned. Never continue on this fragment
            // after refusing to enqueue that range.
            self.degrade("append work budget exhausted");
            return Box::pin(async move {
                crate::ltx_repl::ShipCompletion::reserved(None, outstanding)
            });
        }
        let req_bytes = req
            .entries
            .iter()
            .map(|entry| entry.bytes.len() as u64)
            .sum::<u64>();
        // The round has one submission time, before fan-out to any lane.
        let enqueued = mono_us();
        let receivers: Vec<tokio::sync::oneshot::Receiver<Option<(String, u64)>>> = self
            .lanes
            .iter()
            .enumerate()
            .map(|(index, lane)| {
                if let Some(stream) = &self.stream {
                    stream.submitted(index, req_bytes);
                }
                let (resp, receive) = tokio::sync::oneshot::channel();
                let _ = lane.send(LaneJob {
                    req: req.clone(),
                    enqueued,
                    bytes: req_bytes,
                    resp,
                });
                receive
            })
            .collect();
        let view = log_tier::LeaderView {
            epoch: self.epoch,
            ensemble: self.record.ensemble.clone(),
        };
        let eligible_until = self.eligible_until.clone();
        let followers = self.followers;
        let activated = self.activated.clone();
        let degraded = self.degraded.clone();
        let live_log = self.live_log.clone();
        let record = self.record.clone();
        let epoch = self.epoch;
        Box::pin(async move {
            // Write-all, ack-all is the core's decision: every ensemble
            // member must confirm a contiguous end at or past the batch — a
            // member that refused, errored, or answered short is a failed
            // batch.
            let ends: BTreeMap<String, u64> = futures_util::future::join_all(receivers)
                .await
                .into_iter()
                .flatten()
                .flatten()
                .collect();
            if log_tier::ack_fleet_allowed(&view, &ends, last) {
                // The activation fence: before the epoch's first fleet ack
                // is credited, the record must set `may_have_fleet_acks`, or
                // recovery meeting only amnesiac members would seal an empty
                // gather as if nothing had ever been acked.
                if !activated.load(Ordering::SeqCst) {
                    let activation_applied = live_log.activate(&record).await.unwrap_or(false);
                    // Through the core's lease chain (lease-fold): a fenced
                    // session's renewals stop applying, so the wait fails
                    // and the ack must not credit.
                    if activation_applied {
                        activated.store(true, Ordering::SeqCst);
                    } else {
                        degrade_shared(&degraded, epoch, "activation transition not applied");
                        return crate::ltx_repl::ShipCompletion::reserved(None, outstanding);
                    }
                }
                // The round reservation prevents a swap through ordered
                // credit. A concurrent degradation can still end eligibility
                // while waiting for the activation write.
                let marker = (activated.load(Ordering::SeqCst)
                    && !degraded.load(Ordering::SeqCst)
                    && eligible_until.load(Ordering::Acquire) > crate::ownership_store::now_ms())
                .then_some(epoch);
                let credit = followers
                    .allows_credit(&view, &ends, last, marker)
                    .then_some(last);
                return crate::ltx_repl::ShipCompletion::reserved(credit, outstanding);
            }
            degrade_shared(&degraded, epoch, "member append failed");
            crate::ltx_repl::ShipCompletion::reserved(None, outstanding)
        })
    }
}

// ── Recovery and the takeover interlock ─────────────────────────────────────

/// The wait before epoch GC retries a cell whose last pass decided nothing
/// or left an epoch inside the grace.
pub(crate) const EPOCH_GC_RETRY_MS: u64 = 5 * 60 * 1000;

/// The period of the node-log maintenance loop, which runs epoch GC.
pub(crate) const LOG_MAINTENANCE_TICK_MS: u64 = 30 * 1000;

/// The wait before epoch GC looks again at a cell whose last pass deleted
/// everything it could.
const EPOCH_GC_SETTLED_RETRY_MS: u64 = 60 * 60 * 1000;

/// The most cells one maintenance pass examines for epoch GC. Each costs a
/// few bucket listings, and on a fleet node the pass shares the 30 s tick
/// with the lease and log maintenance, so a node holding thousands of cells
/// spreads them over several ticks instead of stalling the others behind
/// one pass. A bucket node runs the pass alone on the tick, and the bound
/// still keeps one tick from listing the bucket thousands of times.
pub(crate) const EPOCH_GC_CELLS_PER_PASS: usize = 32;

/// How many cells delete replaced history files at once. Each needs about three
/// requests, so a pass over many busy cells still ends before the next tick.
const HISTORY_DELETIONS: usize = 8;

/// One node record as a dead-leader sweep last saw it.
struct SweptRecord {
    /// The entity tag in the listing, which changes with every write. Not every
    /// provider lists the token that a conditional write needs.
    tag: String,
    /// The record needs nothing for as long as its tag stays: its node is
    /// retired without a log, or its log is sealed and its bundles are gone.
    settled: bool,
}

/// Everything node-log recovery needs from the node: the bucket, the signed
/// peer client, address resolution, and the raw per-cell upload.
pub struct NodeLogManager {
    pub(crate) latency: Arc<latency::Sender>,
    transport_budget: Arc<Mutex<work::Transport>>,
    pub(crate) exposure: Option<Mutex<crate::ltx_repl::Exposure>>,
    followers: log_tier::FollowerPolicy,
    /// Advisory only. Set when the lifecycle owner installs its registration.
    fleet_requested: std::sync::OnceLock<bool>,
    node: String,
    lineage: String,
    /// The single-writer path for our own folded log state: publishes to
    /// the ownership store and rides the core's immediate renewal.
    live_log: Arc<LiveLogTransitions>,
    /// This process session's log identity: `<node>/<lineage>/<generation>`, the
    /// generation from the node lease record. Every self record, bundle,
    /// fragment, and loss key hangs off it.
    session: String,
    bucket: Arc<Bucket>,
    ownership: Arc<crate::ownership_store::BucketOwnership>,
    ltx: Arc<crate::ltx_repl::LtxRepl>,
    transport: Arc<dyn LogTransport>,
    options: LogOptions,
    /// The current ensemble's shipper, swapped whole by the maintenance
    /// loop. The manager itself is the installed `Shipper`, delegating here.
    inner: Mutex<Option<Arc<FleetShipper>>>,
    bundle_seq: std::sync::atomic::AtomicU64,
    /// The leader's own index of the bundles it wrote this run. Cell
    /// membership stays complete for the process session, while full row
    /// metadata stays bounded. A restart loses the index safely because it
    /// creates a new session and recovers the previous session as one unit.
    index_budget: Arc<WorkPool>,
    scratch_budget: Arc<WorkPool>,
    bundle_budget_bytes: Arc<WorkPool>,
    bundle_index: Mutex<BundleIndex>,
    /// Shared across cell folds and close; a cancelled caller's entered I/O
    /// and derived spool retain admission until their actual resources drop.
    bundle_scan_budget: bundle_budget::Budget,
    /// Resume after examined bundles, including those not yet covered.
    /// Serialize passes so overlapping callers cannot move the cursor back.
    bundle_gc_cursor: tokio::sync::Mutex<Option<String>>,
    /// Historical sessions share a bounded, independently covered sweep.
    other_generation_gc_cursor: tokio::sync::Mutex<Option<String>>,
    /// The `bundle_seq` and monotonic time of the last bundle GC listing
    /// that found this session's bundle prefix empty with no flush running.
    bundle_gc_clean: std::sync::Mutex<Option<(u64, u64)>>,
    /// The historical-generation sweep's idle wait: whether the current
    /// cycle proved any object reclaimable, the last idle delay,
    /// and when the next cycle may start.
    other_generation_gc_idle: std::sync::Mutex<IdleSweep>,
    /// What the last dead-leader sweep saw of every other node's record.
    swept: Mutex<HashMap<String, SweptRecord>>,
    /// Sessions whose bundle subtree one sweep pass confirmed empty:
    /// a permanent tombstone (dead-lease GC never deletes a folded
    /// record) must not cost a bundle LIST on every sweep tick forever
    /// Process-local; a restart re-confirms once.
    gc_confirmed_empty: Mutex<std::collections::HashSet<String>>,
    /// When each resident (cell, epoch) pair is next due for an epoch-GC
    /// attempt, in monotonic milliseconds. A pair enters at the time a pass
    /// first sees it, so it waits behind the overdue pairs. A
    /// pass that decides nothing (an idle cell whose opener is not listed
    /// yet, a paged cell still filling, an epoch inside the grace) waits
    /// [`EPOCH_GC_RETRY_MS`] instead of listing the bucket every tick.
    epoch_gc_due: Mutex<BTreeMap<(String, u64), u64>>,
    /// Retained bundles this process has already declared unreadable. The
    /// record is the durable one; this only keeps one process from
    /// rewriting the same declaration on every scan.
    declared_bundle_losses: Mutex<BTreeSet<String>>,
    /// One-slot cache for the compactor's fetches: bundles are read many
    /// rows at a time, and re-GETting per row would refund the savings.
    bundle_cache: tokio::sync::Mutex<Option<(String, Arc<Vec<u8>>)>>,
    balance: Mutex<cellule_logic::fleet_placement::Balance>,
    /// The gray-follower ledger: append timings in, eviction verdicts and
    /// the quarantine out. Outlives every shipper swap.
    health: Arc<Mutex<cellule_logic::log_evict::FollowerHealth>>,
    policy: Arc<cellule_logic::log_evict::EvictionPolicy>,
    /// When we last said that the fleet posture is requested and not
    /// achieved. `maintain` runs on a ticker and used to return silently
    /// whenever it found no peer to recruit, so a fleet that never formed an
    /// ensemble logged nothing at all — only a fleet that formed one and lost
    /// it did. A single node then paid the bucket for every write with no
    /// line anywhere saying why, or that a second node changes it.
    shortfall_logged_ms: Arc<std::sync::atomic::AtomicU64>,
    /// Set by an ensemble pass that read the peers and found none that
    /// would improve the ensemble. The posture watch then widens its retry
    /// interval, because every pass costs a `nodes/` listing and one GET per
    /// live lease, and an idle node with fewer than two eligible peers would
    /// otherwise pay that every second for as long as it runs.
    peer_shortfall: std::sync::atomic::AtomicBool,
    /// When a pass last found that shortfall. The posture watch counts the
    /// maintenance tick's pass as its own, so the two do not list `nodes/`
    /// twice for the same answer.
    peer_shortfall_at_ms: std::sync::atomic::AtomicU64,
    /// The shutdown latch: once set, the bundle sink refuses new flushes
    /// so the graceful seal's uncovered-scan cannot go stale between the
    /// LIST and the seal CAS.
    closing: std::sync::atomic::AtomicBool,
    /// A bundle flush between its PUT and its credit; the graceful seal
    /// waits this out after latching `closing`.
    flush_in_flight: std::sync::atomic::AtomicBool,
    #[cfg(all(test, cellule_internal_tests))]
    close_transition_pause: Mutex<Option<Arc<NodeLogTransitionPause>>>,
    #[cfg(all(test, cellule_internal_tests))]
    maintenance_install_pause: Mutex<Option<Arc<NodeLogTransitionPause>>>,
    #[cfg(all(test, cellule_internal_tests))]
    maintenance_publish_pause: Mutex<Option<Arc<NodeLogTransitionPause>>>,
    #[cfg(all(test, cellule_internal_tests))]
    shipper_injection_calls: std::sync::atomic::AtomicU64,
    /// The gather window budget. A test override lowers it to fold a
    /// small session in several windows.
    #[cfg(all(test, cellule_internal_tests))]
    recovery_gather_window_bytes: std::sync::atomic::AtomicU64,
    /// The most row bytes one gather window held at once, the measure of
    /// the memory a recovery costs.
    #[cfg(all(test, cellule_internal_tests))]
    recovery_gather_peak_bytes: std::sync::atomic::AtomicU64,
    /// Every predecessor session's log is proven recovered; see
    /// `ensure_predecessors_recovered` for why this can latch.
    predecessors_clean: std::sync::atomic::AtomicBool,
    /// Process-local single-flight locks for dead-session recovery. The map
    /// stores weak values, so observing many historical sessions does not
    /// retain one allocation per session for the process lifetime.
    recovery_locks: Mutex<BTreeMap<String, std::sync::Weak<tokio::sync::Mutex<()>>>>,
    /// Sessions for which this process won the Open -> Recovering CAS. A
    /// failed elected pass can retry immediately; other processes wait for
    /// the bounded claim before they compete to replace it.
    task_stop: crate::ltx_repl::StopToken,
    child_tasks: crate::ltx_repl::TaskGroup,
}

struct NodeLogTaskOwner {
    stop: crate::ltx_repl::StopToken,
    roots: crate::ltx_repl::TaskGroup,
    children: crate::ltx_repl::TaskGroup,
}

struct FollowerTaskOwner {
    store: Option<Arc<FollowerStore>>,
    follower_stop: crate::ltx_repl::StopToken,
    follower_tasks: crate::ltx_repl::TaskGroup,
}

struct OwnedDurabilityStack {
    ltx: Arc<crate::ltx_repl::LtxRepl>,
    manager: Arc<NodeLogManager>,
    registration: Option<crate::ltx_repl::DurabilityRegistration>,
    ltx_tasks: Option<crate::ltx_repl::LtxTaskOwner>,
    replica_close_task: Option<crate::asyncrt::TaskHandle<()>>,
    node_log_tasks: NodeLogTaskOwner,
    fleet: bool,
}

/// The daemon's unique owner for one local durability stack.
///
/// Cloneable runtime handles can borrow the replicator and the manager, but
/// only this value controls their coupled registration and background tasks.
/// A drop requests the local fallback but does not join tasks. Call
/// [`Self::shutdown_local`] to prove that all admitted tasks completed.
pub struct DurabilityOwner {
    stack: Option<OwnedDurabilityStack>,
    follower_tasks: FollowerTaskOwner,
}

impl DurabilityOwner {
    /// Creates the unique owner for a runtime durability stack.
    ///
    /// Set `fleet` to install the coupled node-log registration.
    /// The fleet shipper and bundle sink are always installed together.
    ///
    /// # Panics
    ///
    /// The function panics if another owner controls the LTX task set. It also
    /// panics if a fleet registration targets a stopped LTX service.
    pub fn new(manager: Arc<NodeLogManager>, fleet: bool) -> Self {
        let ltx = manager.ltx.clone();
        // Claim the unique lifecycle capability before changing the coupled
        // registration. A duplicate construction fails here, so its unwind
        // cannot supersede and then clear the live owner's generation.
        let ltx_tasks = ltx.take_task_owner();
        let registration = fleet.then(|| {
            ltx.register_durability(manager.clone())
                .expect("a new durability owner cannot install on a stopped LTX service")
        });
        let _ = manager.fleet_requested.set(fleet);
        if fleet && manager.exposure.is_some() {
            // The execution domain owns admission. Never keep a stopped
            // replication stack alive through an application handle.
            let log = Arc::downgrade(&manager);
            let _ = crate::asyncrt::services()
                .gates()
                .command_log
                .set(Box::new(move || log.upgrade()));
        }
        Self::from_claimed_registration(manager, fleet, ltx, ltx_tasks, registration)
    }

    /// Installs a gated shipper decorator at the shipping registration seam.
    /// The lifecycle owner still retains the real manager, so the decorator
    /// cannot replace its maintenance, shutdown, or bundle ownership.
    #[cfg(all(test, cellule_internal_tests))]
    pub(crate) fn new_with_shipper_for_world(
        manager: Arc<NodeLogManager>,
        fleet: bool,
        shipper: Arc<dyn crate::ltx_repl::Shipper>,
    ) -> Self {
        manager
            .shipper_injection_calls
            .fetch_add(1, Ordering::SeqCst);
        let ltx = manager.ltx.clone();
        let ltx_tasks = ltx.take_task_owner();
        let registration = fleet.then(|| {
            ltx.register_durability_for_world(manager.clone(), shipper)
                .expect("a new durability owner cannot install on a stopped LTX service")
        });
        Self::from_claimed_registration(manager, fleet, ltx, ltx_tasks, registration)
    }

    fn from_claimed_registration(
        manager: Arc<NodeLogManager>,
        fleet: bool,
        ltx: Arc<crate::ltx_repl::LtxRepl>,
        ltx_tasks: crate::ltx_repl::LtxTaskOwner,
        registration: Option<crate::ltx_repl::DurabilityRegistration>,
    ) -> Self {
        let follower_stop = crate::ltx_repl::StopToken::new();
        let node_log_stop = manager.task_stop.clone();
        let child_tasks = manager.child_tasks.clone();
        Self {
            stack: Some(OwnedDurabilityStack {
                ltx,
                manager,
                registration,
                ltx_tasks: Some(ltx_tasks),
                replica_close_task: None,
                node_log_tasks: NodeLogTaskOwner {
                    stop: node_log_stop.clone(),
                    roots: crate::ltx_repl::TaskGroup::new(node_log_stop),
                    children: child_tasks,
                },
                fleet,
            }),
            follower_tasks: FollowerTaskOwner {
                store: None,
                follower_stop: follower_stop.clone(),
                follower_tasks: crate::ltx_repl::TaskGroup::new(follower_stop),
            },
        }
    }

    /// Creates an owner for a follower store without a runtime durability stack.
    ///
    /// The owner starts and retains the follower's background tasks.
    ///
    /// # Panics
    ///
    /// The function panics outside the asynchronous runtime.
    pub fn new_follower(follower: Arc<FollowerStore>) -> Self {
        let follower_stop = crate::ltx_repl::StopToken::new();
        let follower_tasks = crate::ltx_repl::TaskGroup::new(follower_stop.clone());
        spawn_follower_tasks(&follower, &follower_stop, &follower_tasks);
        Self {
            stack: None,
            follower_tasks: FollowerTaskOwner {
                store: Some(follower),
                follower_stop,
                follower_tasks,
            },
        }
    }

    /// Starts the background tasks for a runtime durability stack.
    ///
    /// The optional follower store adds the follower's own background tasks.
    ///
    /// # Panics
    ///
    /// The function panics for a follower-only owner or outside the asynchronous
    /// runtime. It also panics while node-log roots are active or when a
    /// follower store is already installed.
    pub fn start_background(&mut self, follower: Option<Arc<FollowerStore>>) {
        let stack = self
            .stack
            .as_ref()
            .expect("the durability stack must be installed");
        assert!(
            stack.node_log_tasks.roots.is_empty(),
            "node-log background tasks were already started"
        );
        // Every posture runs the maintenance loop, because epoch GC
        // (denoland/celld#240) does not depend on the posture: every
        // activation adds a whole-database image in either one. The loop
        // runs the fleet phases only on a fleet node.
        spawn_maintenance(
            stack.manager.clone(),
            stack.node_log_tasks.stop.clone(),
            &stack.node_log_tasks.roots,
            stack.fleet,
        );
        if let Some(follower) = follower {
            assert!(
                self.follower_tasks.store.is_none(),
                "follower background tasks were already started"
            );
            let _ = stack.manager.latency.follower.set(follower.latency.clone());
            spawn_follower_tasks(
                &follower,
                &self.follower_tasks.follower_stop,
                &self.follower_tasks.follower_tasks,
            );
            self.follower_tasks.store = Some(follower);
        }
    }

    /// Quiesces live log transitions, seals covered data, and joins the node-log roots.
    ///
    /// This method has no deadline. Use [`Self::quiesce_and_seal_within`] during
    /// a bounded process shutdown.
    pub async fn quiesce_and_seal(&mut self) {
        if self.seal().await {
            self.retire_sealed_bundles(SEALED_BUNDLES_LIMIT).await;
        }
    }

    async fn seal(&mut self) -> bool {
        let Some(stack) = &self.stack else {
            return false;
        };
        // Close first takes the live-transition guard and prevents new
        // publications. An already-admitted maintenance pass must finish
        // installing its published epoch: stopping it first can leave the
        // record ahead of the shipper, making the graceful seal refuse and
        // an immediate restart wait for the predecessor lease to expire.
        let sealed = stack.manager.close_gracefully().await;
        stack.node_log_tasks.stop.request_stop();
        stack.node_log_tasks.roots.join().await;
        sealed
    }

    /// Delete the bundles of the log that this session has just sealed, as a
    /// sweep does for a dead one. A successor would first have to prove each of
    /// their rows covered. It could not for a deleted facet, whose objects are
    /// gone, and would keep those bundles for good.
    async fn retire_sealed_bundles(&self, limit: std::time::Duration) {
        let Some(stack) = &self.stack else {
            return;
        };
        let session = &stack.manager.session;
        let retired = crate::asyncrt::timeout(limit, stack.manager.gc_sealed_session(session));
        match retired.await {
            Ok(Ok(_)) => {}
            Ok(Err(error)) => eprintln!("node-log close: sealed bundles stay: {error:#}"),
            Err(_) => eprintln!("node-log close: sealed bundles stay: no time left"),
        }
    }

    /// Quiesces the durability stack within the specified remaining time.
    ///
    /// The method returns `true` after a complete quiesce. It runs the local
    /// fallback and returns `false` after a timeout.
    #[must_use]
    pub async fn quiesce_and_seal_within(&mut self, remaining: std::time::Duration) -> bool {
        let deadline = mono_ms().saturating_add(crate::replication_options::duration_ms(remaining));
        if let Ok(sealed) = crate::asyncrt::timeout(remaining, self.seal()).await {
            if sealed {
                // The quiesce is complete whatever becomes of the bundles, and
                // the rest of the shutdown keeps half of the time.
                let left = deadline.saturating_sub(mono_ms()) / 2;
                let limit = SEALED_BUNDLES_LIMIT.min(std::time::Duration::from_millis(left));
                self.retire_sealed_bundles(limit).await;
            }
            true
        } else {
            // Cancellation can drop a join while it holds an admitted task
            // handle. Publish the local stop state immediately, so no task or
            // registration can recreate a durability resource after the
            // process deadline. The process exits without requiring a join.
            self.stop_local_now();
            false
        }
    }

    /// Stops local admission and joins all admitted durability tasks.
    ///
    /// The caller must await this method to prove that all tasks completed and
    /// all registered managed replicas are closed. The caller must first stop
    /// and join the runtime operations that can open a replica. This method has
    /// no deadline. Use [`Self::shutdown_local_within`] during a bounded process
    /// shutdown.
    pub async fn shutdown_local(&mut self) {
        self.follower_tasks.follower_stop.request_stop();
        if let Some(stack) = &mut self.stack {
            stack.node_log_tasks.stop.request_stop();
            if let Some(tasks) = &stack.ltx_tasks {
                tasks.request_stop();
            }
            stack.registration.take();
            stack.manager.shutdown_local_fallback();
            stack.ltx.shutdown_local_fallback();
            stack.node_log_tasks.roots.join().await;
            if let Some(tasks) = &stack.ltx_tasks {
                tasks.join().await;
            }
            // Keep the owner installed until its join completes. A deadline
            // can cancel this future while one handle is claimed, and the
            // task group returns that handle for a later shutdown attempt.
            stack.ltx_tasks.take();
            stack.node_log_tasks.children.join().await;
            // A direct durability pass is not in an owned task group and can
            // still hold a replica mutex. Every admitted release close has
            // joined now. Snapshot the remaining registered replicas, run the
            // close loop off the executor, and retain its handle before await.
            if stack.replica_close_task.is_none() {
                stack.replica_close_task = stack.ltx.start_close_local_replicas();
            }
            if let Some(close) = &mut stack.replica_close_task {
                if let Err(error) = close.await {
                    warn!(%error, "managed replica close task stopped with an error");
                }
            }
            stack.replica_close_task.take();
        }
        self.follower_tasks.follower_tasks.join().await;
        self.follower_tasks.store.take();
    }

    /// Stops local admission and joins tasks within the specified remaining time.
    ///
    /// The method returns `true` after all admitted tasks complete and all
    /// registered managed replicas are closed. The caller must first stop and
    /// join the runtime operations that can open a replica. It runs the local
    /// fallback and returns `false` after a timeout.
    #[must_use]
    pub async fn shutdown_local_within(&mut self, remaining: std::time::Duration) -> bool {
        if crate::asyncrt::timeout(remaining, self.shutdown_local())
            .await
            .is_ok()
        {
            true
        } else {
            // A cancelled group join returns its claimed handle, and the owner
            // retains every admitted release close plus the final snapshot
            // close. Publish fallback without taking a replica mutex, so a
            // blocked capture cannot extend the process deadline a second time.
            self.stop_local_now();
            false
        }
    }

    /// Stops local admission and breaks component cycles without waiting.
    ///
    /// The daemon uses this fallback after its shutdown deadline. A completed
    /// [`Self::shutdown_local`] call proves that all admitted tasks completed
    /// and all registered managed replicas are closed. A `true` result from
    /// [`Self::shutdown_local_within`] gives the same proof.
    pub fn stop_local_now(&mut self) {
        self.shutdown_local_fallback();
    }

    fn shutdown_local_fallback(&mut self) {
        self.follower_tasks.follower_stop.request_stop();
        self.follower_tasks.store.take();
        if let Some(stack) = &mut self.stack {
            stack.node_log_tasks.stop.request_stop();
            stack.registration.take();
            stack.manager.shutdown_local_fallback();
            stack.ltx.shutdown_local_fallback();
        }
    }
}

impl Drop for DurabilityOwner {
    fn drop(&mut self) {
        self.shutdown_local_fallback();
    }
}

impl crate::ltx_repl::Shipper for NodeLogManager {
    fn ship(
        &self,
        batch: Vec<ShipEntry>,
        covered_seq: u64,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = crate::ltx_repl::ShipCompletion> + Send + 'static>,
    > {
        let epoch = self.epoch();
        self.ship_at_epoch(epoch, batch, covered_seq)
    }

    fn ship_at_epoch(
        &self,
        expected_epoch: u64,
        batch: Vec<ShipEntry>,
        covered_seq: u64,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = crate::ltx_repl::ShipCompletion> + Send + 'static>,
    > {
        // Select the delegate and reserve its round under the same manager
        // lock that maintenance uses to replace it. A capture that finishes
        // after an epoch swap cannot reach the new followers with the old
        // epoch's truncation watermark.
        let round = self
            .inner
            .lock()
            .unwrap()
            .as_ref()
            .filter(|shipper| shipper.epoch == expected_epoch)
            .map(|shipper| shipper.ship_batch(batch, covered_seq));
        Box::pin(async move {
            match round {
                Some(round) => round.await,
                None => crate::ltx_repl::ShipCompletion::unreserved(None),
            }
        })
    }

    fn pipeline(&self) -> usize {
        self.inner
            .lock()
            .unwrap()
            .as_ref()
            .map_or(1, |shipper| shipper.pipeline)
    }

    fn active(&self) -> bool {
        if self.exposure.is_some() {
            return self.proof_grant(false).is_some();
        }
        self.inner
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|shipper| shipper.is_active())
    }

    fn epoch(&self) -> u64 {
        self.inner
            .lock()
            .unwrap()
            .as_ref()
            .map_or(0, |shipper| shipper.epoch)
    }

    fn admit(&self) -> bool {
        self.inner
            .lock()
            .unwrap()
            .as_ref()
            .is_none_or(|shipper| shipper.stream.as_ref().is_none_or(|stream| stream.admit()))
    }
}

impl NodeLogManager {
    #[cfg(all(test, cellule_internal_tests))]
    pub fn reset_shipper_injection_calls_for_world(&self) {
        self.shipper_injection_calls.store(0, Ordering::SeqCst);
    }

    #[cfg(all(test, cellule_internal_tests))]
    pub fn shipper_injection_calls_for_world(&self) -> u64 {
        self.shipper_injection_calls.load(Ordering::SeqCst)
    }

    /// Start inside the owning execution domain. `session` must be the
    /// ownership adapter's exact `<node>/<lineage>/<generation>` identity. The caller
    /// supplies authenticated transport and immutable ensemble policy.
    pub fn new(
        session: &str,
        bucket: Arc<Bucket>,
        own_log: Arc<OwnLog>,
        ltx: Arc<crate::ltx_repl::LtxRepl>,
        transport: Arc<dyn LogTransport>,
        options: LogOptions,
    ) -> anyhow::Result<Self> {
        options.validate()?;
        validate_log_leader(session)?;
        let (node, lineage, generation) = session_parts(session)?;
        anyhow::ensure!(
            node == own_log.ownership.node()
                && Some(lineage) == own_log.ownership.lineage()
                && Some(generation) == own_log.ownership.process_generation(),
            "log session must match its ownership adapter's node, lineage and generation"
        );
        anyhow::ensure!(
            bucket.prefix == own_log.ownership.bucket_client().prefix
                && bucket.prefix == ltx.storage_prefix(),
            "log, ownership and replication must use the same fleet prefix"
        );
        #[cfg(not(cellule_internal_tests))]
        anyhow::ensure!(
            Arc::ptr_eq(ltx.host_services(), &crate::asyncrt::services())
                && crate::asyncrt::services().accepts_work(),
            "log replication belongs to another or closed execution domain"
        );
        Ok(Self::assemble(
            session, bucket, own_log, ltx, transport, options,
        ))
    }

    /// Explicit process-runner adapter. Captures environment policy and builds
    /// the CLI transport before any log ensemble can open.
    pub fn from_environment(
        session: &str,
        bucket: Arc<Bucket>,
        own_log: Arc<OwnLog>,
        ltx: Arc<crate::ltx_repl::LtxRepl>,
        auth: Arc<PeerAuth>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            auth.source() == own_log.ownership.node(),
            "log authentication must identify its owning node"
        );
        Self::new(
            session,
            bucket,
            own_log,
            ltx,
            Arc::new(SignedPeerTransport::for_cli(auth)?),
            LogOptions::from_env()?,
        )
    }

    #[cfg(all(test, cellule_internal_tests))]
    pub(crate) fn new_with_transport(
        session: &str,
        bucket: Arc<Bucket>,
        own_log: Arc<OwnLog>,
        ltx: Arc<crate::ltx_repl::LtxRepl>,
        transport: Arc<dyn LogTransport>,
        policy: cellule_logic::log_evict::EvictionPolicy,
    ) -> Self {
        Self::new(
            session,
            bucket,
            own_log,
            ltx,
            transport,
            LogOptions {
                eviction: policy,
                ..Default::default()
            },
        )
        .unwrap()
    }

    pub fn options(&self) -> &LogOptions {
        &self.options
    }

    fn assemble(
        session: &str,
        bucket: Arc<Bucket>,
        own_log: Arc<OwnLog>,
        ltx: Arc<crate::ltx_repl::LtxRepl>,
        transport: Arc<dyn LogTransport>,
        options: LogOptions,
    ) -> Self {
        let ownership = own_log.ownership.clone();
        let live_log = Arc::new(LiveLogTransitions::new(
            own_log,
            options.record_publish_timeout,
        ));
        let task_stop = crate::ltx_repl::StopToken::new();
        let child_tasks = crate::ltx_repl::TaskGroup::new(task_stop.clone());
        Self {
            node: session_parts(session).unwrap().0.to_string(),
            lineage: session_parts(session).unwrap().1.to_string(),
            session: session.to_string(),
            live_log,
            bucket,
            latency: Arc::default(),
            transport_budget: Default::default(),
            exposure: ownership.profile().map(|profile| {
                let policy = &profile.policy;
                Mutex::new(
                    cellule_logic::exposure::Ledger::new(cellule_logic::exposure::Limits {
                        rows: policy.max_rows,
                        bytes: policy.max_bytes,
                        age_ms: policy.max_age_ms,
                    })
                    .expect("validated Fleet limits"),
                )
            }),
            followers: ownership
                .profile()
                .map_or(log_tier::FollowerPolicy::ORDINARY, |p| p.followers),
            ownership,
            ltx,
            transport,

            fleet_requested: std::sync::OnceLock::new(),
            inner: Mutex::new(None),
            bundle_seq: std::sync::atomic::AtomicU64::new(0),
            index_budget: WorkPool::new(128 << 20),
            scratch_budget: WorkPool::new(8 << 30),
            bundle_budget_bytes: WorkPool::new(32 << 20),
            bundle_index: Mutex::new(BundleIndex::default()),
            bundle_scan_budget: bundle_budget::Budget::default(),
            bundle_gc_cursor: tokio::sync::Mutex::new(None),
            other_generation_gc_cursor: tokio::sync::Mutex::new(None),
            bundle_gc_clean: std::sync::Mutex::new(None),
            other_generation_gc_idle: std::sync::Mutex::new(IdleSweep::default()),
            bundle_cache: tokio::sync::Mutex::new(None),
            balance: Mutex::default(),
            health: Arc::new(Mutex::new(
                cellule_logic::log_evict::FollowerHealth::default(),
            )),
            policy: Arc::new(options.eviction.clone()),
            options,
            shortfall_logged_ms: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            peer_shortfall: std::sync::atomic::AtomicBool::new(false),
            peer_shortfall_at_ms: std::sync::atomic::AtomicU64::new(0),
            closing: std::sync::atomic::AtomicBool::new(false),
            flush_in_flight: std::sync::atomic::AtomicBool::new(false),
            #[cfg(all(test, cellule_internal_tests))]
            close_transition_pause: Mutex::new(None),
            #[cfg(all(test, cellule_internal_tests))]
            maintenance_install_pause: Mutex::new(None),
            #[cfg(all(test, cellule_internal_tests))]
            maintenance_publish_pause: Mutex::new(None),
            #[cfg(all(test, cellule_internal_tests))]
            shipper_injection_calls: std::sync::atomic::AtomicU64::new(0),
            #[cfg(all(test, cellule_internal_tests))]
            recovery_gather_window_bytes: std::sync::atomic::AtomicU64::new(
                RECOVERY_GATHER_WINDOW_BYTES,
            ),
            #[cfg(all(test, cellule_internal_tests))]
            recovery_gather_peak_bytes: std::sync::atomic::AtomicU64::new(0),
            predecessors_clean: std::sync::atomic::AtomicBool::new(false),
            recovery_locks: Mutex::new(BTreeMap::new()),
            swept: Mutex::new(HashMap::new()),
            gc_confirmed_empty: Mutex::new(std::collections::HashSet::new()),
            epoch_gc_due: Mutex::new(BTreeMap::new()),
            declared_bundle_losses: Mutex::new(BTreeSet::new()),
            task_stop,
            child_tasks,
        }
    }

    /// Recover the predecessor session's log, read from this NODE's own
    /// lease record: until our install replaces it, the record carries the
    /// predecessor's generation and folded state, and recovery-before-
    /// install is the invariant that lets a successor write log: None.
    /// DONE-ONCE per process: after one clean pass the latch holds — a
    /// predecessor state can only reappear if another process supersedes
    /// our lease, and then we are fenced regardless. The latch sets only
    /// on success; a failed pass retries on the next cold path.
    async fn ensure_predecessors_recovered(&self) -> anyhow::Result<()> {
        if self.predecessors_clean.load(Ordering::SeqCst) {
            return Ok(());
        }
        // Only identity capture which observed no root can treat absence as
        // first boot. Losing a retained root cannot erase its recovery duty.
        let prior = read_node_record(&self.bucket, &self.node).await?;
        anyhow::ensure!(
            prior.is_some() || !self.ownership.retained_root_required(),
            "missing retained node lease after lineage capture; recovery is unproven"
        );
        if let Some(folded) = prior
            .map(|(wire, token)| {
                anyhow::ensure!(
                    wire.lineage == self.lineage,
                    "own node lineage changed before recovery"
                );
                folded_record(wire, token, "")
            })
            .transpose()?
            .flatten()
        {
            let session = format!(
                "{}/{}/{}",
                self.node, folded.wire.lineage, folded.wire.generation
            );
            if session != self.session
                && log_tier::takeover_gate(Some(&folded.record))
                    == log_tier::TakeoverGate::RecoverFirst
            {
                info!(session, "recovering a predecessor session's node log");
                self.recover_as(&session, RecoverMode::Boot).await?;
            }
        }
        // A root read cannot authorize deleting other generations: its
        // no-log or sealed snapshot can race a writer opening a new log.
        // Historical GC independently proves per-cell coverage in maintenance.
        self.predecessors_clean.store(true, Ordering::SeqCst);
        Ok(())
    }

    /// The fast eviction watch, one poll: any member the policy says to
    /// evict degrades the shipper now (acks fall to the bucket, which is
    /// always safe) and joins the quarantine; the caller runs `maintain`
    /// immediately so the swap costs detection plus flush plus CAS, not a
    /// maintenance tick. Returns whether anything was evicted.
    pub fn evict_gray_followers(&self) -> bool {
        let inner = self.inner.lock().unwrap().clone();
        let Some(shipper) = inner else { return false };
        if !shipper.is_active() {
            return false;
        }
        let now = mono_ms();
        let members: Vec<String> = shipper
            .members
            .iter()
            .map(|member| member.node.clone())
            .collect();
        let mut health = self.health.lock().unwrap();
        // Every member stuck at once is OUR fault, not theirs: degrade
        // without quarantining anyone, so the pool is intact the moment
        // connectivity returns.
        if health.correlated_stall(&self.policy, &members, now) {
            health.suspect_self(now);
            drop(health);
            shipper.degrade("correlated member stall; suspecting ourselves");
            return true;
        }
        if !health.swap_allowed(&self.policy, now) {
            return false;
        }
        for member in &members {
            if health.verdict(&self.policy, member, &members, now)
                == cellule_logic::log_evict::Verdict::Evict
            {
                // The evidence is a second, idempotent read of the same
                // ledger at the same instant: the eviction path is rare,
                // and the decision entry stays the one the DST drives.
                let (_, detail) = health.verdict_detailed(&self.policy, member, &members, now);
                health.evicted(&self.policy, member, now);
                drop(health);
                // The evidence, not just the sentence: which rule, and the
                // numbers it saw. Reconstructing this after the fact from
                // completed appends is impossible for the backstop, whose
                // evidence is the append that never completed.
                warn!(
                    event = "log_evict_verdict",
                    member,
                    rule = detail.rule,
                    outstanding_ms = detail.outstanding_ms,
                    own_median_ms = detail.own_median_ms,
                    samples = detail.samples,
                    sibling_median_ms = detail.sibling_median_ms,
                    threshold_ms = detail.threshold_ms,
                    suspect_ms = detail.suspect_ms,
                    backstop_ms = self.policy.backstop_ms,
                    budget_ms = self.policy.budget_ms,
                    "gray follower evicted"
                );
                shipper.degrade(&format!("gray follower {member} evicted"));
                return true;
            }
        }
        false
    }

    /// Idle disk probes sync a verified journal end or a follower checkpoint
    /// so a quiet fleet finds a dying follower disk
    /// before load does. One owned probe runs per quiet member per interval.
    /// A hanging probe marks the member outstanding and the backstop acts.
    pub fn probe_followers(self: &Arc<Self>) {
        const PROBE_QUIET_MS: u64 = 2_000;
        let inner = self.inner.lock().unwrap().clone();
        let Some(shipper) = inner else { return };
        // Probes run DEGRADED too — a degraded shipper is exactly when
        // connectivity evidence matters: the probe's signed 200 is what
        // lifts self-suspicion after a partition heals, and gating probes
        // on health once parked recruitment forever.
        let now = mono_ms();
        for member in &shipper.members {
            if !self
                .health
                .lock()
                .unwrap()
                .probe_due(&member.node, now, PROBE_QUIET_MS)
            {
                continue;
            }
            let shipper = shipper.clone();
            let node = member.node.clone();
            let health = self.health.clone();
            let stop = self.task_stop.clone();
            self.child_tasks
                .spawn_owned("node_log_follower_probe", async move {
                    let member = shipper
                        .members
                        .iter()
                        .find(|member| member.node == node)
                        .expect("probed member is in the ensemble");
                    let req = AppendReq {
                        leader: shipper.node.clone(),
                        epoch: shipper.epoch,
                        truncate_to: 0,
                        entries: Vec::new(),
                    };
                    let started = mono_ms();
                    health.lock().unwrap().append_started(&node, started);
                    let outcome = crate::asyncrt::select_biased! {
                        "a stop signal that ties a probe response prevents recording stale health";
                        _ = stop.stopped() => return,
                        outcome = shipper.post_append(member, &req) => outcome,
                    };
                    let done = mono_ms();
                    health.lock().unwrap().append_completed(
                        &node,
                        done,
                        done.saturating_sub(started),
                    );
                    // ANY well-formed peer response — even an append refusal,
                    // which is still a signed HTTP 200 — proves connectivity
                    // and lifts self-suspicion. An incapable answer proves
                    // the peer is the wrong binary, not that we are cut off,
                    // and it quarantines here exactly as a shipped batch
                    // would — an idle ensemble must not keep a 0.2.x member
                    // recruit-eligible just because no writes arrive.
                    match outcome {
                        AppendSend::Answered(_) => health.lock().unwrap().answered(),
                        AppendSend::Incapable(error) => {
                            warn!(
                                member = node,
                                %error,
                                "follower cannot serve log appends; quarantined from recruitment"
                            );
                            health
                                .lock()
                                .unwrap()
                                .append_incapable(&shipper.policy, &node, done);
                        }
                        AppendSend::Failed(_) => {}
                    }
                });
        }
    }

    /// Which of these nodes answer an empty append to the ensemble that `ended`.
    /// It changes nothing, and a node that was no member refuses it.
    async fn answering(&self, ended: &FleetShipper, nodes: Vec<Member>) -> Vec<Member> {
        let req = AppendReq {
            leader: ended.node.clone(),
            epoch: ended.epoch,
            truncate_to: 0,
            entries: Vec::new(),
        };
        let asked = nodes.iter().map(|node| ended.post_append(node, &req));
        let answers = futures_util::future::join_all(asked).await;
        let now = mono_ms();
        let mut health = self.health.lock().unwrap();
        let mut answering = Vec::new();
        for (node, answer) in nodes.into_iter().zip(answers) {
            match answer {
                AppendSend::Answered(_) => answering.push(node),
                AppendSend::Incapable(_) => {
                    health.append_incapable(&self.policy, &node.node, now);
                }
                AppendSend::Failed(_) => {
                    health.stayed_silent(&self.policy, &node.node, ended.epoch, now);
                }
            }
        }
        answering
    }

    async fn post<Req: serde::Serialize, Resp: serde::de::DeserializeOwned>(
        &self,
        node: &str,
        addr: &str,
        path: &str,
        req: &Req,
    ) -> anyhow::Result<Resp> {
        let answer = self
            .transport
            .post(node, addr, path, serde_json::to_vec(req)?, None);
        let bytes = crate::asyncrt::timeout(CONTROL_LIMIT, answer)
            .await
            .with_context(|| format!("peer {node} did not answer {path}"))??;
        Ok(serde_json::from_slice(&bytes)?)
    }

    /// Node-log recovery, the model's StartRecovery/SealFollower/
    /// FinishRecovery in one pass: fence via CAS, seal every reachable
    /// member, gather their tails, require one matching member to return its
    /// complete retained range, upload each entry to the exact per-cell key
    /// the dead leader would have used, and CAS the record sealed. Every step
    /// is a CAS or an idempotent PUT, so racing recoverers re-run harmlessly.
    /// Upload gathered rows into the per-cell layout: grouped per
    /// (cell, epoch), each group's contiguous tail merged into ONE L0
    /// segment (per-row fallback for non-contiguous chains), skipping
    /// rows the per-cell watermark already covers. Shared by recovery's
    /// gather and `fold_cell`. Any failure propagates —
    /// callers must not seal past an incomplete fold. A recovery passes
    /// its claim and its progress record, which carries the watermarks
    /// from one gather window to the next.
    async fn upload_gathered(
        &self,
        gathered: recovery_rows::Batch,
        retention: Arc<dyn Send + Sync>,
        mut claim: Option<(&str, &mut ClaimBeat, &mut recovery_progress::Progress)>,
    ) -> anyhow::Result<usize> {
        if gathered.is_empty() {
            return Ok(0);
        }

        type CellRows = Vec<(u64, bytes::Bytes)>;
        let mut groups: BTreeMap<(String, u64), CellRows> = BTreeMap::new();
        for ((cell, cell_epoch, txid), bytes) in gathered {
            groups
                .entry((cell, cell_epoch))
                .or_default()
                .push((txid, bytes));
        }
        if let Some((_, _, progress)) = claim.as_ref() {
            groups.retain(|(cell, epoch), rows| {
                if let Some(through) = progress.through(cell, *epoch) {
                    rows.retain(|(txid, _)| *txid > through);
                }
                !rows.is_empty()
            });
        }
        let mut extensions = object_store::Extensions::new();
        extensions.insert(crate::bucket::IoGuard::new(retention));
        let uploads = groups.into_iter().map(|((cell, cell_epoch), rows)| {
            let ltx = self.ltx.clone();
            let extensions = extensions.clone();
            async move {
                let through = rows.last().expect("a gathered cell has at least one row").0;
                let watermark = ltx.covered_txid(&cell, cell_epoch, through).await;
                let rows: Vec<(u64, bytes::Bytes)> = rows
                    .into_iter()
                    .filter(|(txid, _)| *txid > watermark)
                    .collect();
                if rows.is_empty() {
                    return anyhow::Ok((recovery_progress::CoveredCell { cell, epoch: cell_epoch, through }, 0_usize));
                }
                let uploaded = rows.len();
                let puts: Vec<(u64, u64, bytes::Bytes)> =
                    match crate::ltx_repl::LtxRepl::merge_l0_rows(&rows) {
                        Some(merged) => {
                            vec![(rows[0].0, rows[uploaded - 1].0, merged.into())]
                        }
                        None => rows
                            .into_iter()
                            .map(|(txid, bytes)| (txid, txid, bytes))
                            .collect(),
                    };
                for (min_txid, max_txid, bytes) in puts {
                    // Racing recoverers PUT the same idempotent keys, and
                    // the object store answers the collision with a
                    // retryable refusal, not corruption — one recoverer
                    // backing off is all it takes to converge.
                    let mut attempt = 0_u32;
                    loop {
                        match ltx
                            .upload_raw_l0_with_context(&cell, cell_epoch, min_txid, max_txid, &bytes, extensions.clone())
                            .await
                        {
                            Ok(()) => break,
                            Err(error) if attempt < 4 => {
                                attempt += 1;
                                let jitter = (min_txid.wrapping_mul(2654435761) >> 27) % 97;
                                let wait = 150_u64 * (1 << attempt) + jitter;
                                warn!(%error, cell, min_txid, attempt, "recovery upload refused; backing off");
                                crate::asyncrt::sleep(std::time::Duration::from_millis(wait)).await;
                            }
                            Err(error) => {
                                return Err(error).with_context(|| {
                                    format!(
                                        "recovery upload {cell} e{cell_epoch} \
                                         t{min_txid}-{max_txid}"
                                    )
                                });
                            }
                        }
                    }
                }
                anyhow::Ok((recovery_progress::CoveredCell { cell, epoch: cell_epoch, through }, uploaded))
            }
        });
        let mut count = 0_usize;
        let mut uploads =
            futures_util::stream::iter(uploads).buffer_unordered(RECOVERY_UPLOAD_CONCURRENCY);
        // A saturated store can stall every upload simultaneously. A
        // completion-driven heartbeat alone would let the claim expire.
        let mut ticker = crate::asyncrt::interval(RECOVERY_HEARTBEAT);
        loop {
            let uploaded = crate::asyncrt::select! {
                result = futures_util::StreamExt::next(&mut uploads) => result,
                _ = ticker.tick(), if claim.is_some() => {
                    if let Some((dead, beat, _)) = claim.as_mut() {
                        self.beat_claim(dead, beat).await?;
                    }
                    continue;
                },
            };
            let Some(uploaded) = uploaded else { break };
            let (cell, uploaded) = uploaded?;
            count += uploaded;
            if let Some((dead, beat, progress)) = claim.as_mut() {
                progress.completed(&self.bucket, cell).await;
                self.beat_claim(dead, beat).await?;
            }
        }
        Ok(count)
    }

    fn recovery_rows(&self) -> recovery_rows::Rows {
        let (filesystem, directory) = self.ltx.recovery_scratch();
        recovery_rows::Rows::new(filesystem, directory).with_budget(&self.scratch_budget)
    }

    /// Every long recovery wait beats its claim and propagates cancellation
    /// to entered disk work. The domain still joins those workers on closure.
    async fn recovery_wait<T>(
        &self,
        cancellation: Arc<std::sync::atomic::AtomicBool>,
        mut claim: Option<(&str, &mut ClaimBeat)>,
        operation: impl std::future::Future<Output = anyhow::Result<T>>,
    ) -> anyhow::Result<T> {
        let mut cancel = tail_stream::StopOnDrop(Some(cancellation));
        futures_util::pin_mut!(operation);
        let mut ticker = crate::asyncrt::interval(RECOVERY_HEARTBEAT);
        loop {
            crate::asyncrt::select! {
                result = &mut operation => {
                    let result = result?;
                    cancel.0 = None;
                    return Ok(result);
                },
                _ = ticker.tick() => {
                    if let Some((dead, beat)) = claim.as_mut() { self.beat_claim(dead, beat).await?; }
                },
            }
        }
    }

    async fn recovery_io<T: Send + 'static>(
        &self,
        cancellation: Arc<std::sync::atomic::AtomicBool>,
        claim: Option<(&str, &mut ClaimBeat)>,
        operation: impl FnOnce() -> anyhow::Result<T> + Send + 'static,
    ) -> anyhow::Result<T> {
        let job = crate::asyncrt::try_blocking(operation)?;
        self.recovery_wait(cancellation, claim, async { job.await? })
            .await
    }

    async fn upload_spilled(
        &self,
        rows: recovery_rows::Rows,
        mut claim: Option<(&str, &mut ClaimBeat, &mut recovery_progress::Progress)>,
    ) -> anyhow::Result<usize> {
        let cancellation = rows.cancellation();
        let mut rows = self
            .recovery_io(
                cancellation,
                claim.as_mut().map(|(dead, beat, _)| (*dead, &mut **beat)),
                move || rows.finish(),
            )
            .await?;
        let retention = rows.retention();
        let mut count = 0;
        loop {
            let cancellation = rows.cancellation();
            let (returned, batch) = self
                .recovery_io(
                    cancellation,
                    claim.as_mut().map(|(dead, beat, _)| (*dead, &mut **beat)),
                    move || {
                        let batch = rows.next_upload_batch()?;
                        Ok((rows, batch))
                    },
                )
                .await?;
            rows = returned;
            if batch.is_empty() {
                break;
            }
            #[cfg(all(test, cellule_internal_tests))]
            self.recovery_gather_peak_bytes.fetch_max(
                batch.values().map(|bytes| bytes.len() as u64).sum(),
                Ordering::SeqCst,
            );
            count += self
                .upload_gathered(
                    batch,
                    retention.clone(),
                    claim
                        .as_mut()
                        .map(|(dead, beat, progress)| (*dead, &mut **beat, &mut **progress)),
                )
                .await?;
        }
        Ok(count)
    }

    /// Recover one dead SESSION's log: `dead` is `<node>/<lineage>/<generation>`.
    pub async fn recover(&self, dead: &str) -> anyhow::Result<()> {
        self.recover_as(dead, RecoverMode::Sweep).await
    }

    pub(crate) async fn recover_as(&self, dead: &str, mode: RecoverMode) -> anyhow::Result<()> {
        self.recover_observed(dead, mode, None).await
    }

    async fn recover_observed(
        &self,
        dead: &str,
        mode: RecoverMode,
        mut observed: Option<FoldedRead>,
    ) -> anyhow::Result<()> {
        validate_log_leader(dead)?;
        let recovery_lock = {
            let mut locks = self.recovery_locks.lock().unwrap();
            locks.retain(|_, lock| lock.strong_count() > 0);
            match locks.get(dead).and_then(std::sync::Weak::upgrade) {
                Some(lock) => lock,
                None => {
                    let lock = Arc::new(tokio::sync::Mutex::new(()));
                    locks.insert(dead.to_string(), Arc::downgrade(&lock));
                    lock
                }
            }
        };
        // A sweep that finds this process already recovering the session,
        // for a boot or a cold route, has nothing to add; waiting here held
        // the maintenance ticker for the length of the recovery.
        let _single_flight = match mode {
            RecoverMode::Boot => match recovery_lock.try_lock() {
                Ok(guard) => guard,
                Err(_) => {
                    // A local recovery may finish before we acquire the guard.
                    observed = None;
                    recovery_lock.lock().await
                }
            },
            RecoverMode::Sweep => match recovery_lock.try_lock() {
                Ok(guard) => guard,
                Err(_) => {
                    info!(dead, "this node is already recovering the log");
                    return Ok(());
                }
            },
        };
        self.recover_serial(dead, mode, observed).await
    }

    /// Refresh the claim's heartbeat once `RECOVERY_HEARTBEAT` has passed.
    /// An error means another node took the claim over because this one
    /// looked stale; the gather stops and the caller re-resolves.
    async fn beat_claim(&self, dead: &str, beat: &mut ClaimBeat) -> anyhow::Result<()> {
        if mono_ms().saturating_sub(beat.last_mono_ms) < RECOVERY_HEARTBEAT.as_millis() as u64 {
            return Ok(());
        }
        let Some(folded) = read_record(&self.bucket, dead).await? else {
            return Ok(());
        };
        let now = crate::ownership_store::now_ms();
        let Some(refreshed) = log_tier::refresh_recovery(&folded.record, &self.node, now) else {
            anyhow::bail!("node-log recovery for {dead} was taken over by another node");
        };
        // A lost CAS is a concurrent record write, not a lost claim; the
        // next beat re-reads and refreshes again.
        let _ = write_dead_record(
            &self.bucket,
            dead,
            &folded.wire,
            &refreshed,
            folded.may_have_fleet_acks,
            &folded.token,
        )
        .await?;
        beat.last_mono_ms = mono_ms();
        Ok(())
    }

    async fn recover_serial(
        &self,
        dead: &str,
        mode: RecoverMode,
        mut observed: Option<FoldedRead>,
    ) -> anyhow::Result<()> {
        let stale_after_ms = RECOVERY_CLAIM_TTL.as_millis() as u64;
        for _attempt in 0..5 {
            let claim_started = mono_ms();
            // Only Open has an obligatory compare-and-swap before any
            // gather. Use the verified takeover read for this first CAS.
            // A failed CAS always re-reads, even for the same generation.
            let current = match observed.take().filter(|r| r.record.state == LogState::Open) {
                Some(open) => Some(open),
                None => read_record(&self.bucket, dead).await?,
            };
            let Some(folded) = current else {
                return Ok(());
            };
            let FoldedRead {
                record,
                may_have_fleet_acks,
                token,
                wire,
            } = folded;
            // Re-judge deadness on the record actually being fenced: the
            // caller's verdict may be stale — an owner
            // can restart between the read that justified this call and
            // now, and the spec's RecoverLog is enabled only past expiry
            // AT the step. A live lease is an error, not a skip: the
            // caller's claim must refuse and re-resolve to routing.
            let now = crate::ownership_store::now_ms();
            anyhow::ensure!(
                wire.expires_ms <= now,
                "refusing to fence {dead}: its lease is live again (expires in {}ms)",
                wire.expires_ms.saturating_sub(now)
            );
            // No justification pin: the record is keyed by session, so a
            // revived process writes a NEW key and can never step this one.
            // The only concurrent writer is a rival recoverer, and every
            // recovery step is a CAS or an idempotent upload — a lost CAS
            // re-reads and converges on the rival's outcome.
            match record.state {
                LogState::Sealed => return Ok(()),
                LogState::Open => {
                    let Some(recovering) = log_tier::start_recovery(&record, &self.node, now)
                    else {
                        continue;
                    };
                    if write_dead_record(
                        &self.bucket,
                        dead,
                        &wire,
                        &recovering,
                        may_have_fleet_acks,
                        &token,
                    )
                    .await?
                    .is_none()
                    {
                        continue; // lost the CAS; re-read
                    }
                }
                LogState::Recovering if log_tier::recovery_claimed_by(&record, &self.node) => {}
                LogState::Recovering
                    if log_tier::recovery_claim_live(&record, now, stale_after_ms) =>
                {
                    // The Open -> Recovering CAS elects one reader, and its
                    // heartbeat is the proof it is still reading. A sweep
                    // leaves it alone. A boot cannot go on without the seal,
                    // so it waits; the wait ends when the log seals or the
                    // heartbeat goes stale, and the next pass takes over.
                    let claimant = record.claimant.clone().unwrap_or_default();
                    if mode == RecoverMode::Sweep {
                        info!(dead, claimant, "another node is recovering this log");
                        return Ok(());
                    }
                    let waited_from = mono_ms();
                    let mut reported = waited_from;
                    loop {
                        let deadline = startup_retry::next_claim_poll_ms(waited_from, mono_ms());
                        crate::asyncrt::sleep_until(deadline).await;
                        let Some(current) = read_record(&self.bucket, dead).await? else {
                            return Ok(());
                        };
                        let now = crate::ownership_store::now_ms();
                        if current.record.state == LogState::Sealed {
                            return Ok(());
                        }
                        if !log_tier::recovery_claim_live(&current.record, now, stale_after_ms) {
                            break;
                        }
                        if mono_ms().saturating_sub(reported)
                            >= RECOVERY_WAIT_REPORT.as_millis() as u64
                        {
                            reported = mono_ms();
                            info!(
                                dead,
                                claimant,
                                waited_ms = mono_ms().saturating_sub(waited_from),
                                "waiting behind another node's live recovery"
                            );
                        }
                    }
                    continue;
                }
                LogState::Recovering => {
                    let Some(taken) =
                        log_tier::take_over_recovery(&record, &self.node, now, stale_after_ms)
                    else {
                        continue;
                    };
                    warn!(
                        dead,
                        stale_claimant = record.claimant.as_deref().unwrap_or("none"),
                        "taking over a stale recovery claim"
                    );
                    if write_dead_record(
                        &self.bucket,
                        dead,
                        &wire,
                        &taken,
                        may_have_fleet_acks,
                        &token,
                    )
                    .await?
                    .is_none()
                    {
                        continue; // lost the CAS; re-read
                    }
                }
            }
            let mut beat = ClaimBeat::new();
            let Some(folded) = read_record(&self.bucket, dead).await? else {
                return Ok(());
            };
            let FoldedRead {
                record,
                may_have_fleet_acks,
                token: _,
                wire: _,
            } = folded;
            if record.state == LogState::Sealed {
                return Ok(());
            }

            let mut tail_rows = self.recovery_rows();
            let cancellation = tail_rows.cancellation();
            // Admission covers follower staging as well as bundle transfer,
            // verification and sorted upload consumption. Waiting for another
            // fold must keep this session's already-acquired claim alive.
            let budget = self
                .recovery_wait(
                    cancellation.clone(),
                    Some((dead, &mut beat)),
                    self.bundle_scan_budget.acquire(),
                )
                .await?;
            budget.hold_rows(&mut tail_rows);
            let now = crate::ownership_store::now_ms();
            let pass_started = mono_ms();
            let claim_ms = pass_started.saturating_sub(claim_started);
            let recovery_members::Gather {
                rows: tail_rows,
                complete: complete_witnesses,
                inconclusive,
                witnesses,
                seal_ms,
                transfer_ms,
            } = self
                .gather_sealed_members(dead, &record, now, &mut beat, &budget, tail_rows)
                .await?;
            let members_ms = mono_ms().saturating_sub(pass_started);
            // `may_have_fleet_acks` was CASed before the epoch's first fleet
            // credit, so this marker without a complete witness means that
            // acked frames can be missing. If any member's state remains
            // inconclusive, keep failing loudly because its data can still
            // become readable. If every member is conclusive, declare the
            // missing evidence in a diagnostic, but do not drain, seal or
            // authorize a replacement from that record. Expiry or a dead
            // connection cannot certify that acknowledged data may be
            // discarded. An empty ensemble with the ack marker is likewise
            // missing proof. A later pass can succeed if a witness returns.
            if complete_witnesses == 0 && may_have_fleet_acks {
                if inconclusive != 0 {
                    return Err(anyhow::anyhow!(
                        "node-log recovery for {dead}: no complete true witness among {:?} and \
                     {inconclusive} member(s) undecided; refusing to seal while \
                     member state remains unverified",
                        record.ensemble
                    )
                    .context(witnesses));
                }
                let loss = serde_json::json!({
                    "leader": dead,
                    "epoch": record.epoch,
                    "declared_at_ms": now,
                    "declared_by": self.node,
                    "ensemble": record.ensemble.iter().collect::<Vec<_>>(),
                    "recovery_blocked": true,
                    "note": "no complete true witness is available; acknowledged writes \
                             may be missing and recovery must not seal this log",
                });
                self.bucket
                    .put(
                        &format!("log/{dead}.e{}.loss.json", record.epoch),
                        serde_json::to_vec(&loss)?,
                    )
                    .await?;
                return Err(anyhow::anyhow!(
                    "node-log recovery for {dead}: no complete true witness among {:?}; \
                     acknowledged writes may be missing; recovery remains blocked",
                    record.ensemble
                )
                .context(witnesses));
            }
            // The dead leader's un-drained bundles are bucket-durable
            // coverage that recovery folds into the per-cell prefixes —
            // one GET per bundle, sliced locally, the same idempotent
            // per-cell PUTs as the follower gather. This runs only after
            // the witness requirement passes. EVERY retained bundle, not only
            // the record epoch's: a live reconfiguration steps the epoch
            // behind a barrier that counts bundle coverage as tiered, so
            // rows can be durable only in a prior epoch's bundle — an
            // epoch filter here sealed them out of the per-cell layout
            // forever (the RecoveryEpochFilter tooth). What bounds this
            // gather to the true un-drained window is bundle GC deleting
            // covered bundles, not a filter that can orphan acked rows;
            // the covered-txid check in the upload still bounds the
            // uploads. Transfers stage bounded chunks into guarded scratch;
            // full-envelope verification precedes copying rows to the spool.
            //
            // The bundles fold in WINDOWS of `RECOVERY_GATHER_WINDOW_BYTES`.
            // A window is an upload-order boundary, not a resident-memory
            // allowance: payloads and sorted metadata live in bounded spools.
            // Windows make the fold ORDER-
            // DEPENDENT where the whole-session gather was not: a window
            // raises the per-cell watermark to the last txid it uploads,
            // and every later window skips rows at or below it, which is
            // correct only if every later window's rows for a cell epoch
            // lie at or above that txid. Flush order guarantees this: the
            // shipper reads each cell from its durable txid upward, so
            // consecutive bundles carry adjacent ranges (a credited flush)
            // or a repeat that extends the earlier one (an uncredited
            // flush re-read from the same durable txid), and never a lower
            // range. Flush order is numeric (epoch, seq) order — a key sort
            // puts `e10-` before `e9-` — and the follower tails, the newest
            // acked rows of the current epoch, fold with the LAST window;
            // folded first, their txids would have raised the watermark
            // over every bundled row behind them and orphaned the session.
            let scan_started = mono_ms();
            let bundle_metas = self
                .recovery_wait(
                    cancellation.clone(),
                    Some((dead, &mut beat)),
                    self.bucket.list(&format!("log/{dead}/bundle/")),
                )
                .await
                .with_context(|| format!("list retained recovery bundles for {dead}"))?;
            let scan_ms = mono_ms().saturating_sub(scan_started);
            let bundles_read = bundle_metas.len();
            #[cfg(all(test, cellule_internal_tests))]
            let window_bytes = self.recovery_gather_window_bytes.load(Ordering::SeqCst);
            #[cfg(not(all(test, cellule_internal_tests)))]
            let window_bytes = RECOVERY_GATHER_WINDOW_BYTES;
            let windows = gather_windows(
                bundle_metas
                    .into_iter()
                    .map(|meta| (meta.location.as_ref().to_string(), meta.size))
                    .collect(),
                window_bytes,
            );
            let window_count = windows.len();
            // Loaded ahead of the first upload, as before the windows: a
            // session with nothing to fold costs no checkpoint listing.
            let mut progress: Option<recovery_progress::Progress> = None;
            let mut count = 0_usize;
            let mut bundles_ms = 0_u64;
            let mut upload_ms = 0_u64;
            let mut gathered_bytes = 0_u64;
            let mut tail = Some(tail_rows);
            for (index, window) in windows.into_iter().enumerate() {
                let gathered = if index + 1 == window_count {
                    tail.take().expect("tail folded only in final window")
                } else {
                    self.recovery_rows().with_cancellation(cancellation.clone())
                };
                let fetch_started = mono_ms();
                let gathered = self
                    .gather_recovery_window(window, gathered, &budget, dead, &mut beat)
                    .await?;
                bundles_ms += mono_ms().saturating_sub(fetch_started);
                gathered_bytes = gathered_bytes.saturating_add(gathered.payload_bytes());
                // Skip rows the drain points already folded into the
                // per-cell prefix: one listing per cell bounds uploads to
                // the true un-drained tail, so recovery cost tracks the
                // flush window, not the epoch's age. LTX TXIDs are
                // contiguous per epoch, so coverage up to the listed
                // maximum is coverage of everything at or below it. Cells
                // drive concurrently — the sequential version cost the lab
                // ~47 s for 180 entries — while rows within a cell stay
                // ordered; any failure aborts the pass before the record
                // can seal.
                if gathered.is_empty() {
                    continue;
                }
                let upload_started = mono_ms();
                if progress.is_none() {
                    progress =
                        Some(recovery_progress::Progress::load(self, dead, &mut beat).await?);
                }
                let loaded = progress.as_mut().expect("progress loaded before upload");
                // The final spool includes all followers and its bucket
                // window. Sort them together before advancing cell coverage;
                // preferred follower duplicates retain their original rank.
                count += self
                    .upload_spilled(gathered, Some((dead, &mut beat, loaded)))
                    .await?;
                self.beat_claim(dead, &mut beat).await?;
                loaded.finish_window(&self.bucket, window_count).await;
                self.beat_claim(dead, &mut beat).await?;
                upload_ms += mono_ms().saturating_sub(upload_started);
            }
            let finish_started = mono_ms();
            // The record is re-read for the token the beats moved.
            let mut sealed = false;
            for _ in 0..3 {
                let Some(current) = read_record(&self.bucket, dead).await? else {
                    return Ok(());
                };
                if current.record.state == LogState::Sealed {
                    return Ok(());
                }
                anyhow::ensure!(
                    log_tier::recovery_claimed_by(&current.record, &self.node),
                    "node-log recovery for {dead} was taken over by another node"
                );
                let Some(done) = log_tier::finish_recovery(&current.record, record.tiered) else {
                    break;
                };
                if write_dead_record(
                    &self.bucket,
                    dead,
                    &current.wire,
                    &done,
                    current.may_have_fleet_acks,
                    &current.token,
                )
                .await?
                .is_some()
                {
                    sealed = true;
                    break;
                }
            }
            if sealed {
                info!(
                    dead,
                    entries = count,
                    pass = _attempt,
                    members_ms,
                    claim_ms,
                    seal_ms,
                    transfer_ms,
                    scan_ms,
                    finish_ms = mono_ms().saturating_sub(finish_started),
                    bundles_read,
                    windows = window_count,
                    gathered_bytes,
                    bundles_ms,
                    upload_ms,
                    total_ms = mono_ms().saturating_sub(pass_started),
                    "node log recovered and sealed"
                );
                return Ok(());
            }
        }
        Err(anyhow!("node-log recovery for {dead} lost every CAS race"))
    }

    /// The takeover interlock: may this cell's takeover treat the bucket as
    /// complete? Runs before the restore reads or seals anything. `prior`
    /// arrives through the decision core's Claim, so an acquire confirmed by
    /// reconciliation names the displaced owner exactly like one confirmed
    /// by the CAS response — the v0 ambiguous-CAS window is closed. `None`
    /// means the consumed record was released or absent, which the release
    /// path already proved durable. A present lease without a log proves the
    /// node never acked past the bucket; a sealed log proves recovery already
    /// ran. A missing lease root is unproven and must refuse the takeover.
    pub async fn ensure_recovered(
        &self,
        prior: Option<&str>,
        lineage: Option<&str>,
    ) -> anyhow::Result<()> {
        self.ensure_predecessors_recovered().await?;
        let Some(prior) = prior else {
            return Ok(());
        };
        let lineage = lineage.context("named owner has no node lineage")?;
        if prior == self.node {
            anyhow::ensure!(
                lineage == self.lineage,
                "same-name owner belongs to another node lineage"
            );
            return Ok(());
        }
        // ONE rule for every cold path, at the cost of ONE read the core
        // usually already performed: before restoring a cell last owned
        // by node X, X's lease must exist and its log be sealed or absent. The
        // lease record holds at most one session's state — recovery-
        // before-install is what keeps a predecessor's Open state from
        // being replaced unrecovered — so a single GET decides.
        // Require the cell's durable identity even for a present no-log root.
        // A fresh root after erasure cannot certify the displaced lineage.
        let (wire, token) = read_node_record(&self.bucket, prior)
            .await?
            .context("missing node lease for owner recovery")?;
        anyhow::ensure!(
            wire.lineage == lineage,
            "owner node lineage changed; recovery is unproven"
        );
        let folded = folded_record(wire, token, "")?;
        let session = folded
            .as_ref()
            .map(|folded| format!("{prior}/{}/{}", folded.wire.lineage, folded.wire.generation));
        match log_tier::takeover_gate(folded.as_ref().map(|folded| &folded.record)) {
            log_tier::TakeoverGate::BucketComplete => {}
            log_tier::TakeoverGate::RecoverFirst => {
                self.recover_observed(
                    &session.expect("a record implies a session"),
                    RecoverMode::Boot,
                    folded,
                )
                .await?
            }
        }
        Ok(())
    }

    fn shipper_batch_in_flight(shipper: &FleetShipper) -> bool {
        shipper.outstanding.load(Ordering::SeqCst) > 0
    }

    /// The graceful-shutdown drain point: stop fleet acks, wait for the
    /// ticking bundle loop to tier what was shipped, then seal our own
    /// record. The next incarnation finds Sealed and opens a fresh epoch
    /// with no gather at all — without this, a routine restart hands
    /// recovery a whole epoch of already-drained bundles to re-fold.
    /// Best-effort: any failure leaves the record Open, and recovery
    /// does what it always does. Answers whether it sealed the record.
    pub async fn close_gracefully(&self) -> bool {
        let shipper = {
            let mut transition = self.live_log.lock().await;
            if !transition.begin_quiescing() {
                return false;
            }
            // Quiesce the sink before degrading the shipper. The lifecycle
            // guard makes both decisions visible before any maintenance or
            // first-ack transition can enter its publication section.
            self.closing.store(true, Ordering::SeqCst);
            self.inner.lock().unwrap().clone()
        };
        let Some(shipper) = shipper else {
            return false;
        };
        shipper.degrade("graceful shutdown");
        // Coverage counters cannot see a captured round until its completion
        // is applied or discarded. Let the ship loop release those reservations
        // before deciding whether the epoch is sealable. Do not hold the live
        // transition guard: an admitted round may still need it to finish.
        // The owner's process deadline cancels this wait and reports incomplete
        // quiescence; a still-owned round must never look like a complete drain.
        while Self::shipper_batch_in_flight(&shipper) {
            crate::asyncrt::sleep(std::time::Duration::from_millis(10)).await;
        }
        for _ in 0..50 {
            if self.ltx.all_shipped_tiered() {
                break;
            }
            crate::asyncrt::sleep(std::time::Duration::from_millis(200)).await;
        }
        for _ in 0..30 {
            if !self.flush_in_flight.load(Ordering::SeqCst) {
                break;
            }
            crate::asyncrt::sleep(std::time::Duration::from_millis(100)).await;
        }
        #[cfg(all(test, cellule_internal_tests))]
        {
            // Capture the real folded record before the test pause. The
            // final transition deliberately re-reads it under a fresh guard.
            let transition = self.live_log.lock().await;
            let _captured = transition.current();
            drop(transition);
            self.pause_close_transition_for_world().await;
        }
        let transition = self.live_log.lock().await;
        debug_assert!(!transition.is_running());
        // eprintln, not tracing: this runs on the way out of the process,
        // and buffered stdout may never flush before exit.
        let Some(current) = transition.current() else {
            eprintln!("node-log close: no folded log; nothing to seal");
            return false;
        };
        let Ok(record) = log_from_wire(&current) else {
            eprintln!("node-log close: folded log unreadable; left as is");
            return false;
        };
        let may_have_fleet_acks = current.may_have_fleet_acks;
        // "Tiered" includes bundle coverage, but a sealed
        // record tells every future recovery there is nothing to gather —
        // so the seal requires every acked row as a per-cell object. The
        // barrier is the RETAINED BUNDLE SCAN, not a cell counter: the
        // gate's synced_seq is advanced by bundle credits (it must be —
        // it is the ack counter), so the old all_synced_per_cell check
        // never actually demanded the per-cell layout, and the class-A
        // hour sealed 1,300 acked rows into orphanhood behind epoch 156.
        // An Open record is always safe: the next incarnation's recovery
        // drains the bundles.
        let per_cell_complete = self.ltx.all_tails_tiered()
            && match self
                .gather_uncovered_bundles(None, self.recovery_rows())
                .await
            {
                Ok(uncovered) => {
                    if !uncovered.is_empty() {
                        eprintln!("node-log close: retained bundles contain rows outside per-cell coverage");
                    }
                    uncovered.is_empty()
                }
                Err(error) => {
                    eprintln!("node-log close: retained-bundle coverage scan failed: {error:#}");
                    false
                }
            };
        if !log_tier::graceful_seal_allowed(
            &record,
            shipper.epoch,
            Self::shipper_batch_in_flight(&shipper),
            per_cell_complete,
        ) {
            eprintln!(
                "node-log close: not sealable (record epoch {} state {:?}, shipper epoch {}, batch_in_flight={}, active_shipped_tiered={}, fragment_rows_tiered={}, tails_tiered={}, per_cell_complete={}); record left open",
                record.epoch, record.state, shipper.epoch,
                Self::shipper_batch_in_flight(&shipper),
                self.ltx.all_shipped_tiered(),
                self.ltx.all_fragment_rows_tiered(),
                self.ltx.all_tails_tiered(),
                per_cell_complete,
            );
            return false;
        }
        let sealed = log_tier::LogRecord {
            state: LogState::Sealed,
            ..record
        };
        let mut closing = log_to_wire(&sealed, may_have_fleet_acks);
        closing.binding = transition.current().and_then(|log| log.binding);
        match transition.write(Some(closing)).await {
            Ok(()) => {
                eprintln!("node-log close: sealed epoch {}", sealed.epoch);
                true
            }
            Err(error) => {
                eprintln!("node-log close: seal not durable: {error:#}");
                false
            }
        }
    }

    /// Startup: recover every predecessor session's open log — their
    /// acked tails may sit on our old followers or our own staged files,
    /// and nothing may ack against a fresh ensemble until those tails are
    /// in the bucket. Our own session's record cannot exist yet, so this
    /// is ordinary dead-session recovery under other keys.
    pub async fn recover_self(&self) -> anyhow::Result<()> {
        self.ensure_predecessors_recovered().await
    }

    /// A returning witness may need this recovery to finish before its own
    /// application activation deadline. Its fresh lease is a reason to retry
    /// the real proof, never permission to skip it or enlarge the boot budget.
    pub(crate) async fn wait_for_startup_retry(
        &self,
        error: &anyhow::Error,
        backoff: std::time::Duration,
    ) {
        startup_retry::wait(error, &self.ownership, backoff).await;
    }

    /// Is the fleet tier serving acknowledgements?
    ///
    /// One follower is the floor, not two. Recruitment still takes two, so a
    /// healthy fleet holds three copies; the floor is what the ensemble may
    /// shrink to and keep acknowledging, which is the shape an in-sync replica
    /// set has: Kafka recruits a replication factor and serves while at least
    /// `min.insync.replicas` are in sync, canonically three and two.
    ///
    /// Two copies is where surviving the loss of the leader begins, and the
    /// bucket upload races every fleet acknowledgement regardless. Requiring
    /// two followers put the fast tier one node past the guarantee that
    /// matters, and made a single eviction on a three-node fleet drop every
    /// acknowledgement to the bucket, because the ensemble fell under the
    /// floor with nothing left to recruit.
    /// Say that the fleet posture is requested and not achieved, at most
    /// once every five minutes.
    ///
    /// Silence is the failure that costs the most here. `log ensemble
    /// degraded` fires only when an ensemble that existed was lost, so a node
    /// that never formed one said nothing, and a single-node fleet ran the
    /// default fleet posture on bucket acknowledgements forever with no line
    /// explaining the latency or naming the fix.
    ///
    /// The two cases differ. No live peer is an ordinary single-node fleet and
    /// the message is an invitation: a second node acknowledges from a
    /// follower's disk instead of a storage round trip. Live peers that are
    /// all ineligible is a fault the operator can act on.
    fn note_peer_shortfall(&self) {
        self.peer_shortfall_at_ms.store(mono_ms(), Ordering::SeqCst);
        self.peer_shortfall.store(true, Ordering::SeqCst);
    }

    fn report_fleet_shortfall(&self, live_peers: usize, now_ms: u64) {
        const REPORT_INTERVAL_MS: u64 = 300_000;
        let last = match self.shortfall_logged_ms.load(Ordering::SeqCst) {
            0 => None,
            stamp => Some(stamp),
        };
        let Some(shortfall) =
            log_tier::fleet_shortfall(live_peers, now_ms, last, REPORT_INTERVAL_MS)
        else {
            return;
        };
        self.shortfall_logged_ms.store(now_ms, Ordering::SeqCst);
        match shortfall {
            log_tier::Shortfall::NoPeer => info!(
                live_peers,
                "fleet durability requested and no peer is available; writes \
                 wait for the bucket. A second node acknowledges a write when \
                 its follower holds it on disk, which is much faster"
            ),
            log_tier::Shortfall::NoEligiblePeer => warn!(
                live_peers,
                "fleet durability requested and no peer is eligible; writes \
                 wait for the bucket. Every live peer failed its last \
                 appends, cannot serve them, or has not been recruited yet"
            ),
        }
    }

    /// Bounded observation of one installed shipper. Never scan cells or
    /// storage, or infer durable coverage from submitted sequence numbers.
    pub(crate) fn owner_observation(&self) -> Option<serde_json::Value> {
        let fleet = *self.fleet_requested.get()?;
        let current = self.inner.lock().unwrap().clone();
        let installed = current.as_ref().map_or(0, |s| s.members.len());
        let active = current.as_ref().is_some_and(|s| s.is_active());
        let (reserved, peak, jobs) = self.transport_budget.lock().unwrap().usage();
        let snapshot = self.exposure.as_ref().map(|state| {
            let state = state.lock().unwrap();
            (
                state.rows(),
                state.bytes(),
                state.age(mono_ms()),
                state.trip().map(|v| format!("{v:?}")),
            )
        });
        let (changes, reduced_ms) = self.balance.lock().unwrap().observe(
            mono_ms(),
            fleet && (!active || installed < self.followers.target()),
        );
        let limited = snapshot.as_ref().is_some_and(|s| s.3.is_some());
        let reason = match (fleet, installed, active) {
            (true, _, _) if limited => "exposure_limit",
            (false, _, _) => "bucket_only",
            (true, 0, _) => "no_followers",
            (true, _, false) => "degraded",
            (true, width, true) if width < self.followers.target() => "below_target",
            _ => "at_target",
        };
        Some(serde_json::json!({
            "mode": if fleet { "fleet" } else { "bucket" },
            "target": if fleet { self.followers.target() } else { 0 },
            "minimum": if fleet { self.followers.minimum() } else { 0 },
            "installed": installed,
            "eligible": if fleet && active && !limited { installed } else { 0 },
            "reason": reason,
            "epoch": current.as_ref().map(|s| s.epoch),
            "marker": current.as_ref().map(|s| s.activated.load(Ordering::Acquire)),
            "in_flight_rounds": current.as_ref().map(|s| s.outstanding.load(Ordering::Acquire)),
            "distinct_domains": snapshot.as_ref().map(|_| installed), "last_coverage": null,
            "outstanding_rows": snapshot.as_ref().map(|s|s.0),
            "outstanding_bytes": snapshot.as_ref().map(|s|s.1), "oldest_ms": snapshot.as_ref().map(|s|s.2),
            "exposure_trip": snapshot.as_ref().and_then(|s|s.3.as_ref()),
            "resume_below": self.ownership.profile().map(|p|serde_json::json!({"rows":p.policy.max_rows.div_ceil(2),"bytes":p.policy.max_bytes.div_ceil(2),"age_ms":p.policy.max_age_ms.div_ceil(2)})), "reserved_bytes": reserved, "peak_transport_bytes":peak, "transport_jobs":jobs,
            "work": {"scratch":self.scratch_budget.sample(),"index":self.index_budget.sample(),
                "bundle":self.bundle_budget_bytes.sample(), "direct":self.ltx.direct_usage(),
                "follower":self.ownership.profile().map(|profile|serde_json::json!({
                    "commit":profile.commit_buffers.sample(),"spool":profile.spool.lock().unwrap().sample()
                }))},
            "assignment_changes":changes, "reduced_width_ms":reduced_ms,
            "receiver_pressure":self.ownership.profile().map(|p|p.pressure()),
            "receiver_declines":self.ownership.profile().map(|p|p.receiver.declined()),
            "blocked_recovery_phase": null
        }))
    }

    /// Followers in the installed ensemble, whether or not it is active.
    /// Currently recruited followers, for application health and metrics.
    pub fn ensemble_width(&self) -> usize {
        self.inner
            .lock()
            .unwrap()
            .as_ref()
            .map_or(0, |shipper| shipper.members.len())
    }

    pub(crate) fn proof_grant(
        &self,
        activated: bool,
    ) -> Option<(u64, cellule_logic::exposure::Grant)> {
        let current = self.inner.lock().unwrap();
        let shipper = current.as_ref()?;
        if !shipper.is_active() || (activated && !shipper.activated.load(Ordering::Acquire)) {
            return None;
        }
        let grant = self.exposure.as_ref()?.lock().unwrap().grant(mono_ms());

        grant.map(|grant| (shipper.epoch, grant))
    }

    pub(crate) fn replication(&self) -> &crate::ltx_repl::LtxRepl {
        &self.ltx
    }

    pub fn healthy(&self) -> bool {
        self.inner
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|shipper| shipper.is_active() && !shipper.members.is_empty())
    }

    fn shutdown_local_fallback(&self) {
        self.task_stop.request_stop();
        self.closing.store(true, Ordering::SeqCst);
        if let Some(shipper) = self.inner.lock().unwrap().take() {
            shipper.degrade("local durability shutdown");
        }
    }

    /// One ensemble-maintenance pass: if the shipper is absent, degraded,
    /// or under-strength while better peers exist, rebuild it. The order is
    /// the model's reconfiguration discipline, enforced against live
    /// uploads: deactivate (acks fall to the bucket), drain until every
    /// shipped frame is tiered (the force-tier barrier — old fragments
    /// become garbage), CAS the record at the next epoch, then install the
    /// new shipper. A lost CAS leaves us at bucket posture; the next pass
    /// re-reads and retries.
    pub async fn maintain(&self) -> anyhow::Result<()> {
        // Avoid every remote read after local ownership has ended. Shutdown
        // can still race a pass after this check, so publication has a second
        // check under the lifecycle transition below.
        self.peer_shortfall.store(false, Ordering::SeqCst);
        if self.task_stop.is_stopped() {
            return Ok(());
        }
        // A healthy ensemble below the recruitment target still reads peers.
        // Returning on `healthy` alone kept a one-follower ensemble at one
        // forever, because one follower is healthy: a third node that was not
        // live when the ensemble formed never joined, and the acknowledged
        // tail had one witness on a three-node fleet (denoland/celld#245).
        // The width check below returns before any change when no further
        // peer is eligible, so the cost is one peer listing per tick.
        let profile = self.ownership.profile();
        if profile.is_none() && self.healthy() && self.ensemble_width() >= self.followers.target() {
            return Ok(());
        }
        let search = self.health.lock().unwrap().search(mono_ms());
        let hanging = match search {
            Search::Nobody => return Ok(()),
            Search::Others => self.inner.lock().unwrap().clone(),
            Search::Anyone => None,
        }
        .filter(|ended| !ended.is_active());
        let mut peers = self.ownership.read_capacity_leases().await?;
        let now = crate::ownership_store::now_ms();
        let mono = mono_ms();
        let mut eligible_until = u64::MAX;
        let mut compared_epoch = None;
        // Kept before the filters consume the vector: a fleet with no peer at
        // all is a different message from a fleet whose peers are all
        // ineligible, and an operator needs to be told which one they have.
        let live_peers = peers
            .iter()
            .filter(|peer| peer.node != self.node && peer.expires_ms > now)
            .count();
        if let Some(hanging) = &hanging {
            // Their probes tell when they are back.
            peers.retain(|peer| {
                let same = |member: &Member| member.node == peer.node && member.addr == peer.addr;
                !hanging.members.iter().any(same)
            });
        }
        let mut members: Vec<Member> = if let Some(profile) = profile {
            let owner = peers.iter().find(|wire| {
                wire.node == self.node
                    && Some(wire.generation.as_str()) == self.ownership.process_generation()
            });
            eligible_until = owner.and_then(|w| profile.expiry(w, now)).unwrap_or(0);
            let current = self.inner.lock().unwrap().clone();
            compared_epoch = current.as_ref().map(|s| s.epoch);
            let active = current.as_ref().filter(|s| s.is_active());
            let candidates = recruitment::candidates(
                &self.node,
                &peers,
                profile,
                active.map_or(&[], |s| &s.members),
                &self.health.lock().unwrap(),
                now,
                mono,
            );
            self.balance.lock().unwrap().observe(
                mono,
                !self.healthy() || self.ensemble_width() < self.followers.target(),
            );
            let selected = profile.choose(
                &self.balance,
                &candidates,
                &self.node,
                candidates.keys().map(|&name| {
                    let keep = current
                        .as_ref()
                        .is_some_and(|s| s.members.iter().any(|m| m.node == name));
                    (name, keep)
                }),
            );
            selected
                .into_iter()
                .filter_map(|name| {
                    let peer = candidates.get(name)?;
                    eligible_until = eligible_until.min(profile.expiry(peer, now)?);
                    (eligible_until > now).then(|| Member {
                        node: peer.node.clone(),
                        addr: peer.addr.clone(),
                    })
                })
                .collect()
        } else {
            // Replication factor and the in-sync floor are separate numbers:
            // recruit to the target, serve on one.
            let health = self.health.lock().unwrap();
            recruitment::choose(&self.node, &peers, self.followers, &health, now, mono)
        };
        let mut asked = None;
        if let Some(hanging) = &hanging {
            asked = Some(members.len());
            members = self.answering(hanging, members).await;
        }
        // Peer discovery is intentionally outside the transition guard.
        // Recheck the lifecycle after that await, then keep the snapshot,
        // publication, and successor installation in one critical section.
        let transition = self.live_log.lock().await;
        if !transition.is_running() {
            return Ok(());
        }
        {
            let inner = self.inner.lock().unwrap().clone();
            if profile.is_some() && inner.as_ref().map(|s| s.epoch) != compared_epoch {
                return Ok(()); // A different pass already installed a successor.
            }
            if let Some(current) = inner {
                // Same strength available: nothing to improve.
                if current.is_active()
                    && members.len() <= current.members.len()
                    && (profile.is_none()
                        || (eligible_until > crate::ownership_store::now_ms()
                            && current.members.len() == members.len()
                            && current.members.iter().all(|old| {
                                members
                                    .iter()
                                    .any(|m| m.node == old.node && m.addr == old.addr)
                            })))
                {
                    current
                        .eligible_until
                        .store(eligible_until, Ordering::Release);
                    // In a protected fleet only the next pass can extend this
                    // again, so the watch must not put it off.
                    if profile.is_none() && members.len() < self.followers.target() {
                        self.note_peer_shortfall();
                    }
                    return Ok(());
                }
                // Deactivate first: acks fall to the bucket and pacing
                // stops, so the drain below converges.
                if !current.degraded.swap(true, Ordering::SeqCst) {
                    info!(
                        epoch = current.epoch,
                        members = current.members.len(),
                        eligible = members.len(),
                        "log ensemble no longer current; acks ride the bucket until its successor opens"
                    );
                }
                self.ltx.wake_bucket();
                // The reconfiguration barrier is a core decision: a batch
                // between capture and credit is invisible to the coverage
                // counters, and every fleet-shipped frame must be
                // bucket-covered before the old fragments become
                // abandonable. Wait it out; the next tick retries.
                if !log_tier::may_reconfigure(
                    current.outstanding.load(Ordering::SeqCst) > 0,
                    self.ltx.all_fragment_rows_tiered(),
                ) {
                    return Ok(());
                }
            }
        }
        if !self.followers.permits(members.len()) {
            match asked {
                // Only some of them are silent, so the next pass asks others.
                Some(asked) if (1..asked).contains(&members.len()) => {}
                // Not a shortfall for the watch, which would then be slow to
                // see that a member answers again.
                Some(_) => self.health.lock().unwrap().suspect_self(mono_ms()),
                None => self.note_peer_shortfall(),
            }
            self.report_fleet_shortfall(live_peers, mono);
            return Ok(());
        }
        if self
            .exposure
            .as_ref()
            .is_some_and(|l| l.lock().unwrap().rows() != 0)
        {
            return Ok(());
        }
        if !self.ltx.all_fragment_rows_tiered() {
            return Ok(()); // re-checked: the drain may regress between locks
        }
        let ensemble: BTreeSet<String> = members.iter().map(|member| member.node.clone()).collect();
        anyhow::ensure!(
            ensemble.len() == members.len(),
            "duplicate node in follower candidate set"
        );
        // The in-process folded state IS the record (single lease writer):
        // no bucket read, and no CAS-lost re-read loop — the only
        // concurrent mutation is a peer's recovery of our EXPIRED lease,
        // and then our renewals stop applying and write_own_log fails.
        let prior = transition
            .current()
            .as_ref()
            .map(log_from_wire)
            .transpose()?;
        let step = log_tier::maintain_step(prior.as_ref());
        let record = match step {
            log_tier::MaintainStep::CreateFresh => log_tier::create_record(ensemble.clone(), 0)
                .ok_or_else(|| anyhow!("empty ensemble"))?,
            log_tier::MaintainStep::Wait => return Ok(()),
            // v0 tiers per cell, so the record's tiered offset stays 0
            // and the drain barrier above is what makes the old
            // fragments abandonable — the same precondition
            // plan_reconfigure encodes for the bundle tier. The reopen
            // healing pass is deleted with the per-session key: a
            // within-session reopen sits behind the drain barrier (every
            // shipped row tiered), and a new session recovers its
            // predecessors before its first open, so no reopen can strand
            // bundle rows behind a record it never owned.
            log_tier::MaintainStep::Reopen(epoch) => log_tier::LogRecord {
                epoch,
                ensemble: ensemble.clone(),
                tiered: 0,
                state: LogState::Open,
                claimant: None,
                claimed_ms: None,
            },
        };
        // A fresh epoch has no fleet acknowledgements: `may_have_fleet_acks`
        // flips through the lease chain before its first fleet credit. The
        // open itself rides an immediate renewal; a failure means our lease
        // is not applying and the posture stays bucket.
        #[cfg(all(test, cellule_internal_tests))]
        self.pause_maintenance_publish_for_world().await;
        // Keep this check under the transition guard and immediately before
        // the remote write. A pass stopped before this point cannot publish.
        // A write admitted here can finish after fallback, so dead-session
        // recovery remains responsible for that remote Open record.
        let ended =
            || self.task_stop.is_stopped() || eligible_until <= crate::ownership_store::now_ms();
        let mut attempts = 0;
        loop {
            if ended() {
                return Ok(());
            }
            let mut opening = log_to_wire(&record, false);
            if let Some(profile) = profile {
                crate::fleet_admission::prepare(
                    &self.bucket,
                    profile,
                    &self.node,
                    self.ownership
                        .process_generation()
                        .context("missing protected generation")?,
                    &mut opening,
                )
                .await?;
                if ended() {
                    return Ok(());
                }
            }
            if transition.publish(Some(opening)).await? {
                break;
            }
            // A renewal ended the reservation. The write that found out has
            // renewed the lease again, so the next renewal is as far away as
            // it can be. A later pass would meet it halfway: with a slow
            // store, reserving takes about as long as the time between two.
            attempts += 1;
            anyhow::ensure!(attempts < OPEN_ATTEMPTS, LEASE_CHANGED);
        }
        #[cfg(all(test, cellule_internal_tests))]
        self.pause_maintenance_install_for_world().await;
        info!(
            epoch = record.epoch,
            members = ?record.ensemble,
            "log ensemble open; fleet acks enabled"
        );
        self.balance.lock().unwrap().installed(mono_ms());
        self.health.lock().unwrap().reset(record.epoch);
        let hedge = self.options.hedge;
        // Local shutdown publishes stop before it takes `inner`. Keep the
        // stop recheck and successor installation under that same mutex: an
        // install that wins is removed by shutdown, and an install that loses
        // cannot resurrect a shipper or its member lanes afterward.
        let mut installed = self.inner.lock().unwrap();
        if self.task_stop.is_stopped() {
            return Ok(());
        }
        let stream = self.options.window.map(|window| {
            Arc::new(StreamWindow::new(
                window.max_appends as u64,
                window.max_bytes,
                members.len(),
            ))
        });
        let stream_transport = self.options.ordered_streams;
        let pipeline = self.options.rounds();
        let mut lanes = Vec::with_capacity(members.len());
        for (index, member) in members.iter().enumerate() {
            let (send, receive) = tokio::sync::mpsc::unbounded_channel();
            self.child_tasks.spawn_owned(
                "node_log_member_lane",
                MemberLane {
                    member: member.clone(),
                    transport: self.transport.clone(),
                    policy: self.policy.clone(),
                    health: self.health.clone(),
                    tuning: LaneTuning {
                        hedge,
                        stream: stream.clone().map(|window| (window, index)),
                        stream_transport,
                    },
                }
                .run(
                    receive,
                    self.task_stop.clone(),
                    (!stream_transport).then(|| self.latency.clone()),
                ),
            );
            lanes.push(send);
        }
        *installed = Some(Arc::new(FleetShipper {
            transport_budget: self.transport_budget.clone(),
            eligible_until: Arc::new(std::sync::atomic::AtomicU64::new(eligible_until)),
            followers: self.followers,
            // The wire leader identity IS the session string: followers key
            // fragments and seal marks by it, so a restarted process's
            // appends can never collide with its predecessor's fragments.
            node: self.session.clone(),
            transport: self.transport.clone(),
            record: record.clone(),
            live_log: self.live_log.clone(),
            activated: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            epoch: record.epoch,
            members,
            lanes,
            pipeline,
            seq: std::sync::atomic::AtomicU64::new(0),
            degraded: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            outstanding: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            policy: self.policy.clone(),
            stream,
        }));
        // The successor record and its in-memory shipper form one state
        // transition. Keep shutdown excluded until both values are visible.
        drop(transition);
        Ok(())
    }
}

impl NodeLogManager {
    /// Bundle GC: delete a bundle object once every row it carries is
    /// covered by the per-cell layout. The watermark is what keeps
    /// recovery's whole-prefix gather bounded to the true un-drained
    /// window without an epoch filter that could orphan acked rows — a
    /// bundle is deletable exactly when nothing could ever need to gather
    /// it. Bounded per tick; rows come from the in-memory index when this
    /// incarnation wrote the bundle, one GET otherwise. An unreadable
    /// bundle is never deleted on a guess: it stays, and stays cheap.
    /// Every retained bundle row above its (cell, epoch) per-cell
    /// covered watermark — the rows a sealed record would ORPHAN. The
    /// graceful seal refuses while any exist, and the reopen path folds
    /// them per-cell first (the healing pass). The previous barrier sealed
    /// over exactly this set: `all_synced_per_cell` counted
    /// bundle credits (the gate's counter must), so the old barrier
    /// never actually demanded the per-cell layout.
    pub async fn uncovered_bundle_rows(
        &self,
    ) -> anyhow::Result<BTreeMap<(String, u64, u64), Vec<u8>>> {
        self.uncovered_bundle_rows_for(None).await
    }

    /// The same scan bounded to one cell. The reactivation fold uses the
    /// complete process-session membership index, so it does not list the
    /// bundle prefix or read a bundle that cannot contain the named cell.
    async fn uncovered_bundle_rows_for(
        &self,
        only_cell: Option<&str>,
    ) -> anyhow::Result<BTreeMap<(String, u64, u64), Vec<u8>>> {
        let prefix = format!("log/{}/bundle/", self.session);
        let mut uncovered: BTreeMap<(String, u64, u64), Vec<u8>> = BTreeMap::new();

        // The index first, GETs only for the misses, and those
        // concurrently: the first cut GET every retained bundle serially
        // and blew systemd's stop budget — the graceful close timed out
        // into SIGKILL and the seal never happened at all.
        // Where one bundle's rows come from: its payload, or the bounded
        // index that already holds them.
        enum Fetched {
            Payload(bytes::Bytes),
            Indexed(Vec<cellule_ltx::bundle::BundleRow>),
        }
        let candidates = match only_cell {
            Some(cell) => self.bundle_index.lock().unwrap().bundles_for(cell),
            None => self
                .bucket
                .list(&prefix)
                .await?
                .into_iter()
                .map(|meta| {
                    let key = meta.location.as_ref().to_string();
                    let rows = self.bundle_index.lock().unwrap().rows(&key);
                    (key, rows)
                })
                .collect(),
        };
        let fetches = candidates.into_iter().map(|(key, indexed)| {
            let bucket = self.bucket.clone();
            async move {
                // The rows travel WITH the index hit. Looking them up again
                // after the fetch let a rotation out of the bounded row index
                // drop the bundle from the scan between the two lookups, and a
                // dropped bundle reads as a bundle with no rows -- the same
                // silent gap a failed read used to leave.
                if let Some(rows) = indexed {
                    return anyhow::Ok(Some((key, Fetched::Indexed(rows))));
                }
                match bucket.get(&key).await {
                    Ok(Some((bytes, _))) => Ok(Some((key, Fetched::Payload(bytes)))),
                    // Absent IS an answer: bundle GC deletes a bundle only
                    // once the per-cell layout covers every row it carries,
                    // so a listed-then-absent bundle carries nothing this
                    // scan must report. A read FAILURE is not an answer.
                    // Reporting one as a bundle with no rows is what let the
                    // graceful seal call an unread bundle drained and orphan
                    // its acked rows behind a record that says the bucket is
                    // complete; the callers both fail closed on an error, so
                    // the error has to reach them.
                    Ok(None) => Ok(None),
                    Err(error) => Err(error.context(format!(
                        "read retained bundle {key} for the uncovered-row scan"
                    ))),
                }
            }
        });
        let mut fetched = Vec::new();
        let mut fetches =
            futures_util::stream::iter(fetches).buffer_unordered(COVERAGE_READ_CONCURRENCY);
        while let Some(item) = futures_util::StreamExt::next(&mut fetches).await {
            if let Some(item) = item? {
                fetched.push(item);
            }
        }
        drop(fetches);
        // Bundles whose bytes this pass read and could not use. They are
        // recorded together below before refusing the fold. A diagnostic
        // cannot authorize a caller to restore or seal incomplete state.
        let mut unreadable: BTreeMap<String, (String, Vec<cellule_ltx::bundle::BundleRow>)> =
            BTreeMap::new();
        let mut bundles = Vec::new();
        for (key, item) in fetched {
            let (rows, bytes) = match item {
                Fetched::Payload(bytes) => match cellule_ltx::bundle::decode_rows(&bytes) {
                    Ok(rows) => (rows, Some(bytes)),
                    // The envelope is unreadable, so the object no longer
                    // says what it held and the declaration cannot name a
                    // row. Skipping it instead reported a bundle with no
                    // rows, which seals over whatever it carried.
                    Err(error) => {
                        unreadable
                            .entry(key)
                            .or_insert_with(|| (error.to_string(), Vec::new()));
                        continue;
                    }
                },
                Fetched::Indexed(rows) => (rows, None),
            };
            bundles.push((key, rows, bytes));
        }

        // A coverage watermark for a cell this node does not hold costs at
        // most one object-store listing of the epoch's prefix, and a
        // retired-mark read for a row it does not cover. Awaiting every
        // distinct cell here serialized hundreds of pairs on the process-exit
        // path, after the handoff itself had completed. Collect the exact
        // unique set first and overlap it under the same bound recovery uses. An unbounded fan-out would trade the
        // shutdown delay for a store burst and recreate the recovery storm
        // this barrier exists to avoid.
        // Each key's highest row is what its coverage must reach.
        let mut cells: BTreeMap<(String, u64), u64> = BTreeMap::new();
        for row in bundles.iter().flat_map(|(_, rows, _)| rows.iter()) {
            if only_cell.is_some_and(|only| only != row.cell) {
                continue;
            }
            let needed = cells.entry((row.cell.clone(), row.cell_epoch)).or_insert(0);
            *needed = (*needed).max(row.txid);
        }
        let ltx = &self.ltx;
        let lookups = cells.into_iter().map(|((cell, epoch), needed)| async move {
            let watermark = ltx.covered_txid(&cell, epoch, needed).await;
            ((cell, epoch), watermark)
        });
        let mut lookups =
            futures_util::stream::iter(lookups).buffer_unordered(COVERAGE_READ_CONCURRENCY);
        let mut covered: HashMap<(String, u64), u64> = HashMap::new();
        while let Some((cell, watermark)) = lookups.next().await {
            covered.insert(cell, watermark);
        }
        drop(lookups);

        for (key, rows, mut bytes) in bundles {
            for row in rows {
                if only_cell.is_some_and(|only| only != row.cell) {
                    continue;
                }
                let cache_key = (row.cell.clone(), row.cell_epoch);
                let watermark = covered.get(&cache_key).copied().unwrap_or_default();
                // The twin-gated decision IS the predicate: a row the
                // per-cell layout covers is deletable; anything else is
                // exactly what a seal would orphan. Routing through
                // bundle_deletable keeps this barrier inside the ratchet
                // instead of an inline comparison free to drift again.
                if !log_tier::bundle_deletable([(row.txid, watermark)]) {
                    // Index-hit bundles were not fetched; an uncovered row
                    // forces the one lazy GET its payload needs.
                    if bytes.is_none() {
                        // Same rule as the first pass: absence is an answer,
                        // a failed read is not.
                        bytes = self
                            .bucket
                            .get(&key)
                            .await
                            .with_context(|| {
                                format!("read retained bundle {key} for the uncovered-row scan")
                            })?
                            .map(|(bytes, _)| bytes);
                    }
                    let Some(bytes) = bytes.as_ref() else {
                        continue;
                    };
                    match cellule_ltx::bundle::slice(bytes, &row) {
                        Ok(payload) => {
                            uncovered
                                .entry((row.cell.clone(), row.cell_epoch, row.txid))
                                .or_insert_with(|| payload.to_vec());
                        }
                        // The envelope decoded, and this row does not lie
                        // inside the object. The row reached here only
                        // because the per-cell layout does not cover it, so
                        // this is one acknowledged row with no remaining
                        // bucket copy, and the declaration can name it.
                        Err(error) => {
                            let entry = unreadable
                                .entry(key.clone())
                                .or_insert_with(|| (error.to_string(), Vec::new()));
                            entry.1.push(row);
                        }
                    }
                }
            }
        }
        // Record before refusing, including on later scans whose diagnostics
        // are already cached. No caller may treat unreadable bytes as an
        // empty set of outstanding rows.
        let unreadable_count = unreadable.len();
        for (key, (reason, rows)) in unreadable {
            self.declare_bundle_loss(&key, &rows, &reason).await?;
        }
        anyhow::ensure!(
            unreadable_count == 0,
            "session {} has {unreadable_count} unreadable retained bundle(s); recovery remains blocked",
            self.session
        );
        Ok(uncovered)
    }

    /// Production close/fold scan. Only the diagnostic API above collects a
    /// complete payload map. Each retained object is verified into disk scratch
    /// before any coverage decision or preferred row can escape.
    async fn gather_uncovered_bundles(
        &self,
        only_cell: Option<&str>,
        gathered: recovery_rows::Rows,
    ) -> anyhow::Result<recovery_rows::Rows> {
        let budget = self.bundle_scan_budget.acquire().await?;
        self.gather_bundles_in_scope(only_cell, gathered, budget)
            .await
    }

    async fn gather_bundles_in_scope(
        &self,
        only_cell: Option<&str>,
        mut gathered: recovery_rows::Rows,
        budget: bundle_budget::Scope,
    ) -> anyhow::Result<recovery_rows::Rows> {
        budget.hold_rows(&mut gathered);
        let candidates = match only_cell {
            Some(cell) => self.bundle_index.lock().unwrap().bundles_for(cell),
            None => self
                .bucket
                .list(&format!("log/{}/bundle/", self.session))
                .await?
                .into_iter()
                .map(|meta| {
                    let key = meta.location.as_ref().to_owned();
                    let rows = self.bundle_index.lock().unwrap().rows(&key);
                    (key, rows)
                })
                .collect(),
        };
        let cancellation = gathered.cancellation();
        let mut candidates = candidates.into_iter();
        let mut coverage: Option<((String, u64), u64)> = None;
        loop {
            let window: Vec<_> = candidates
                .by_ref()
                .take(BUNDLE_TRANSFER_CONCURRENCY)
                .collect();
            if window.is_empty() {
                break;
            }
            // Reserve upload headroom with bounded body staging. Finish this
            // transfer group's reads before decoding: retained state is file handles, not
            // bodies, and only one decoder allocates an upload-sized batch.
            let flag = cancellation.clone();
            let fetches = window.into_iter().map(|(key, indexed)| {
                let cancellation = flag.clone();
                let budget = budget.clone();
                async move {
                    if let Some(indexed) = indexed {
                        let mut complete = true;
                        for row in indexed {
                            if only_cell.is_some_and(|cell| cell != row.cell) {
                                continue;
                            }
                            let through = self
                                .ltx
                                .covered_txid(&row.cell, row.cell_epoch, row.txid)
                                .await;
                            if !log_tier::bundle_deletable([(row.txid, through)]) {
                                complete = false;
                                break;
                            }
                        }
                        if complete {
                            return anyhow::Ok(None);
                        }
                    }
                    Ok(self
                        .stage_bundle(&key, cancellation, budget)
                        .await?
                        .map(|file| (key, file)))
                }
            });
            let mut fetches =
                futures_util::stream::iter(fetches).buffer_unordered(BUNDLE_TRANSFER_CONCURRENCY);
            let mut staged = Vec::new();
            while let Some(item) = fetches.next().await {
                if let Some(item) = item? {
                    staged.push(item);
                }
            }
            drop(fetches);
            for (key, file) in staged {
                let mut rows = self.recovery_rows().with_cancellation(cancellation.clone());
                budget.hold_rows(&mut rows);
                let mut bundle = match self
                    .recovery_io(cancellation.clone(), None, move || {
                        bundle_snapshot::decode(file, rows)
                    })
                    .await
                {
                    Ok(rows) => rows,
                    Err(error) => {
                        self.declare_bundle_loss(&key, &[], &error.to_string())
                            .await?;
                        return Err(error.context(format!("verify retained bundle {key}")));
                    }
                };
                loop {
                    let (returned, batch) = self
                        .recovery_io(cancellation.clone(), None, move || {
                            let batch = bundle.next_batch()?;
                            Ok((bundle, batch))
                        })
                        .await?;
                    bundle = returned;
                    if batch.is_empty() {
                        break;
                    }
                    let mut uncovered = Vec::new();
                    for (identity, bytes) in batch {
                        if only_cell.is_some_and(|cell| cell != identity.0) {
                            continue;
                        }
                        let same = coverage
                            .as_ref()
                            .is_some_and(|(key, _)| key.0 == identity.0 && key.1 == identity.1);
                        if !same {
                            // The sorted stream keeps one cell/epoch observation in
                            // memory. Asking for its maximum also checks retirement;
                            // later rising coverage can only leave redundant rows.
                            let through = self
                                .ltx
                                .covered_txid(&identity.0, identity.1, u64::MAX)
                                .await;
                            coverage = Some(((identity.0.clone(), identity.1), through));
                        }
                        let through = coverage.as_ref().expect("coverage observed").1;
                        if !log_tier::bundle_deletable([(identity.2, through)]) {
                            uncovered.push((identity, bytes));
                        }
                    }
                    gathered = self
                        .recovery_io(cancellation.clone(), None, move || {
                            for (identity, bytes) in uncovered {
                                gathered.insert(
                                    identity,
                                    bytes,
                                    recovery_rows::Priority::Preferred,
                                    recovery_rows::Duplicates::First,
                                )?;
                            }
                            Ok(gathered)
                        })
                        .await?;
                }
            }
        }
        Ok(gathered)
    }

    async fn stage_bundle(
        &self,
        key: &str,
        cancellation: Arc<std::sync::atomic::AtomicBool>,
        budget: bundle_budget::Scope,
    ) -> anyhow::Result<Option<cellule_ltx::HostFile>> {
        let response = self
            .recovery_wait(
                cancellation.clone(),
                None,
                self.bucket.get_streamed(key, budget.read_guard()),
            )
            .await?;
        let Some(response) = response else {
            return Ok(None);
        };
        let expected = response.meta.size;
        let (filesystem, directory) = self.ltx.recovery_scratch();
        let mut file = self
            .recovery_io(cancellation.clone(), None, move || {
                filesystem.create_dir_all(&directory)?;
                Ok(budget.file(filesystem.temporary_file(Some(&directory))?))
            })
            .await?;
        let mut stream = response.into_stream();
        let mut length = 0_u64;
        while let Some(bytes) = self
            .recovery_wait(cancellation.clone(), None, async {
                Ok(stream.next().await.transpose()?)
            })
            .await?
        {
            length = length
                .checked_add(bytes.len() as u64)
                .context("bundle size overflow")?;
            anyhow::ensure!(length <= expected, "bundle body exceeds its object size");
            // Keep the incoming buffer alive through the actual file write.
            // Copying every block into a second Vec multiplies allocator
            // churn across concurrent transfers and retains idle heap pages.
            for offset in (0..bytes.len()).step_by(128 << 10) {
                let chunk = bytes.slice(offset..offset.saturating_add(128 << 10).min(bytes.len()));
                let flag = cancellation.clone();
                file = self
                    .recovery_io(cancellation.clone(), None, move || {
                        anyhow::ensure!(!flag.load(Ordering::Relaxed), "bundle stage cancelled");
                        file.write_all(&chunk)?;
                        Ok(file)
                    })
                    .await?;
            }
        }
        anyhow::ensure!(
            length == expected,
            "bundle body shorter than its object size"
        );
        Ok(Some(file))
    }

    /// Record a retained bundle that this session wrote and cannot read
    /// back.
    ///
    /// The scan reads `log/<session>/bundle/` only, so the writer is this
    /// process running this binary. Bytes that do not decode are therefore
    /// corruption, not a newer envelope this reader does not know, and no
    /// retry alone cannot repair them. Persist a diagnostic before refusing
    /// the fold; the record cannot certify an incomplete state as recovered.
    /// A later scan may succeed after valid bytes are restored.
    ///
    /// `rows` names what was lost when one row failed to slice out of an
    /// envelope that decoded. It is empty when the envelope itself was
    /// unreadable, because the object then no longer says what it held.
    ///
    /// The record sits beside `log/<session>/`, never inside its `bundle/`
    /// subtree, so no bundle listing tries to decode a declaration.
    async fn declare_bundle_loss(
        &self,
        key: &str,
        rows: &[cellule_ltx::bundle::BundleRow],
        reason: &str,
    ) -> anyhow::Result<()> {
        if !self
            .declared_bundle_losses
            .lock()
            .unwrap()
            .insert(key.to_string())
        {
            return Ok(());
        }
        let name = key.rsplit('/').next().unwrap_or(key);
        let record = format!("log/{}.bundle-{name}.loss.json", self.session);
        let body = serde_json::json!({
            "session": self.session,
            "bundle": key,
            "declared_at_ms": crate::ownership_store::now_ms(),
            "declared_by": self.node,
            "recovery_blocked": true,
            "reason": reason,
            "rows": rows
                .iter()
                .map(|row| {
                    serde_json::json!({
                        "cell": row.cell,
                        "cell_epoch": row.cell_epoch,
                        "txid": row.txid,
                    })
                })
                .collect::<Vec<_>>(),
            "note": "a retained bundle this session wrote could not be read \
                     back; an acknowledged row it carried that the per-cell \
                     layout does not cover is unrecovered",
        });
        if let Err(error) = self.bucket.put(&record, serde_json::to_vec(&body)?).await {
            // The scan must not answer until the record is durable, so a
            // failed declaration un-latches and the next pass retries it.
            self.declared_bundle_losses.lock().unwrap().remove(key);
            return Err(error.context(format!("declare the unreadable bundle {key}")));
        }
        warn!(
            bundle = key,
            reason,
            rows = rows.len(),
            "declared a retained bundle this session cannot read back"
        );
        Ok(())
    }

    /// Does the ownership record still name this node at `epoch`? Epoch GC
    /// reads it only after the owner's own opener is listed; see
    /// [`crate::ltx_repl::LtxRepl::gc_superseded_epochs`] for why that order
    /// is the fence. The deletion of replaced history files reads it after
    /// its listing for the same reason, see [`cellule_logic::history`].
    async fn owns_epoch(&self, cell: &str, epoch: u64) -> anyhow::Result<bool> {
        Ok(matches!(
            self.ownership.read_owner(cell).await?,
            Some(record)
                if record.node.as_deref() == Some(self.node.as_str()) && record.lineage.as_deref() == Some(self.lineage.as_str()) && record.epoch == epoch
        ))
    }

    /// The maintenance pass of epoch GC (denoland/celld#240): for each root
    /// cell this node holds, delete the epochs below its restore chain's
    /// base. Off unless `CELLULE_LTX_RETENTION_SECS` is positive. A facet stream is
    /// skipped: it has no ownership record, its epochs are a sparse subset of
    /// its root's, and its own chain base is usually far below the root's.
    /// A per-cell failure does not stop the pass.
    pub async fn gc_superseded_epochs(&self) -> anyhow::Result<()> {
        let Some(grace_ms) = self.ltx.epoch_gc_grace_ms() else {
            return Ok(());
        };
        let resident: BTreeSet<(String, u64)> = self.ltx.resident_epochs().into_iter().collect();
        let now = mono_ms();
        // The cells that have been due longest go first. A cell this pass
        // sees for the first time is due from now, so it queues behind every
        // overdue cell and ages like them. Due time 0 for an unseen cell put
        // a node that gains more than `EPOCH_GC_CELLS_PER_PASS` cells per
        // tick ahead of every overdue cell for as long as the arrivals lasted.
        // Stamping `now` without recording it would restart the
        // wait of an unexamined cell on every pass, so the stamp is kept.
        let due: Vec<(String, u64)> = {
            let mut schedule = self.epoch_gc_due.lock().unwrap();
            schedule.retain(|key, _| resident.contains(key));
            let mut due: Vec<(u64, (String, u64))> = resident
                .into_iter()
                .filter(|(cell, _)| !crate::engine_api::is_facet_cell(cell))
                .map(|key| (*schedule.entry(key.clone()).or_insert(now), key))
                .filter(|(at, _)| *at <= now)
                .collect();
            due.sort();
            due.into_iter()
                .take(EPOCH_GC_CELLS_PER_PASS)
                .map(|(_, key)| key)
                .collect()
        };
        for (cell, epoch) in due {
            let next = match self
                .ltx
                .gc_superseded_epochs(&cell, epoch, grace_ms, || self.owns_epoch(&cell, epoch))
                .await
            {
                Ok(Some(outcome)) => {
                    if !outcome.deleted.is_empty() {
                        info!(
                            event = "ltx_epoch_gc",
                            cell = %cell,
                            epoch,
                            retired_below = outcome.retired_below,
                            deleted = ?outcome.deleted,
                            "deleted superseded epoch prefixes"
                        );
                    }
                    // A settled cell is looked at again later, because a
                    // recovery upload issued before the retirement can still
                    // recreate a deleted prefix.
                    mono_ms().saturating_add(if outcome.settled {
                        EPOCH_GC_SETTLED_RETRY_MS
                    } else {
                        EPOCH_GC_RETRY_MS
                    })
                }
                Ok(None) => mono_ms().saturating_add(EPOCH_GC_RETRY_MS),
                Err(error) => {
                    warn!(
                        event = "ltx_epoch_gc",
                        cell = %cell,
                        epoch,
                        %error,
                        "epoch GC pass failed"
                    );
                    mono_ms().saturating_add(EPOCH_GC_RETRY_MS)
                }
            };
            self.epoch_gc_due
                .lock()
                .unwrap()
                .insert((cell, epoch), next);
        }
        Ok(())
    }

    /// Deletes the history files that a merge replaced, for every stream of
    /// this node that is due. `CELLULE_LTX_DELETE_REPLACED=0` keeps them.
    async fn delete_replaced_history(&self, now_ms: u64) {
        let due = self.ltx.replaced_history_due(now_ms);
        futures_util::stream::iter(due)
            .for_each_concurrent(HISTORY_DELETIONS, |history| async move {
                history
                    .delete_replaced(now_ms, |root, epoch| self.owns_epoch(root, epoch))
                    .await;
            })
            .await;
    }

    // Only periodic discovery backs off. Explicit passes after recovery
    // must be able to inspect newly published coverage immediately.
    async fn gc_other_generations_if_due(&self) -> anyhow::Result<()> {
        if self.other_generation_gc_idle.lock().unwrap().due(mono_ms()) {
            self.gc_other_generations().await?;
        }
        Ok(())
    }

    /// Collect other generations only after independent, current storage
    /// coverage proves every row safe. A cached root observation, recovery
    /// checkpoint or generation mismatch is never deletion authority.
    /// Runs in both Bucket and Fleet postures, outside startup admission.
    pub async fn gc_other_generations(&self) -> anyhow::Result<()> {
        let deadline = mono_ms().saturating_add(2_000);
        crate::asyncrt::timeout_at(deadline, async {
            let mut cursor = self.other_generation_gc_cursor.lock().await;
            let prefix = format!("log/{}/{}/", self.node, self.lineage);
            let page = self
                .bucket
                .list_page(
                    &prefix,
                    cursor.as_deref(),
                    BUNDLE_GC_EXAMINED_PER_TICK,
                    None,
                )
                .await?;
            let mut covered = HashMap::new();
            let mut deletable = Vec::new();
            // Finish the proven batch even if a later coverage read stalls.
            // Keep the hard two-second bound, including the delete request.
            let scan = async {
                for meta in page.objects {
                    let key = meta.key;
                    // Advance even on skipped, corrupt or unavailable objects.
                    // Cancellation keeps this progress and the next pass wraps.
                    *cursor = Some(key.clone());
                    let Some(rest) = key.strip_prefix(&prefix) else {
                        continue;
                    };
                    let Some((generation, tail)) = rest.split_once('/') else {
                        continue;
                    };
                    if format!("{}/{}/{generation}", self.node, self.lineage) == self.session {
                        continue;
                    }
                    let bundle = tail.starts_with("bundle/");
                    if !bundle && !tail.starts_with("recovered/") {
                        continue;
                    }
                    let Ok(Some((bytes, _))) = self.bucket.get(&key).await else {
                        continue;
                    };
                    let cells = if bundle {
                        let Ok(rows) = cellule_ltx::bundle::decode_rows(&bytes) else {
                            continue;
                        };
                        rows.into_iter()
                            .map(|row| recovery_progress::CoveredCell {
                                cell: row.cell,
                                epoch: row.cell_epoch,
                                through: row.txid,
                            })
                            .collect()
                    } else {
                        let Ok(cells) = recovery_progress::decode_checkpoint(&key, &bytes) else {
                            continue;
                        };
                        cells
                    };
                    let mut safe = true;
                    for cell in cells {
                        let identity = (cell.cell.clone(), cell.epoch);
                        let watermark = match covered.get(&identity) {
                            Some(through) => *through,
                            None => {
                                let through =
                                    self.ltx.observed_covered_txid(&cell.cell, cell.epoch).await;
                                covered.insert(identity, through);
                                through
                            }
                        };
                        if !log_tier::bundle_deletable([(cell.through, watermark)]) {
                            safe = false;
                            break;
                        }
                    }
                    if safe {
                        deletable.push(key);
                    }
                }
            };
            let exhausted = crate::asyncrt::timeout_at(deadline.saturating_sub(500), scan)
                .await
                .is_ok();
            if !exhausted && deletable.is_empty() {
                anyhow::bail!("historical generation GC timed out without a verified batch");
            }
            {
                // Preserve progress across pages, even when a delete fails.
                // Retained rows alone must not keep an idle sweep hot.
                let mut idle = self.other_generation_gc_idle.lock().unwrap();
                idle.found |= !deletable.is_empty();
                if exhausted && !page.truncated {
                    *cursor = None;
                    idle.cycle_ended(
                        mono_ms(),
                        LOG_MAINTENANCE_TICK_MS,
                        OTHER_GENERATION_GC_IDLE_MS,
                    );
                }
            }
            if !deletable.is_empty() {
                let gone = self.bucket.delete_many(&deletable).await;
                info!(
                    objects = gone.len(),
                    "covered historical recovery objects retired"
                );
            }
            Ok::<_, anyhow::Error>(())
        })
        .await
        .context("historical generation GC timed out")?
    }

    pub async fn gc_bundles(&self) -> anyhow::Result<()> {
        // Bound both the listing and the work. Restarting at the prefix
        // every tick starved newer, covered bundles behind an undrained
        // prefix forever. Advance after every examination, even a failed GET,
        // and wrap only when the page reaches the end of the session.
        const TICK_BUDGET: std::time::Duration = std::time::Duration::from_secs(2);
        let mut cursor = self.bundle_gc_cursor.lock().await;
        let started = mono_ms();
        // Every flush sets `flush_in_flight` and then advances `bundle_seq`
        // before its PUT, and only this session writes its bundle prefix. A
        // listing that found the prefix empty with no flush running therefore
        // stays exact until either changes. An idle node skips the LIST.
        let seq = self.bundle_seq.load(Ordering::SeqCst);
        let quiet = !self.flush_in_flight.load(Ordering::SeqCst);
        if quiet
            && cursor.is_none()
            && self
                .bundle_gc_clean
                .lock()
                .unwrap()
                .is_some_and(|(clean, listed_at)| {
                    clean == seq && started.saturating_sub(listed_at) < BUNDLE_GC_IDLE_RELIST_MS
                })
        {
            return Ok(());
        }
        let from_start = cursor.is_none();
        let prefix = format!("log/{}/bundle/", self.session);
        let page = self
            .bucket
            .list_page(
                &prefix,
                cursor.as_deref(),
                BUNDLE_GC_EXAMINED_PER_TICK,
                None,
            )
            .await?;
        let empty = from_start && page.objects.is_empty() && !page.truncated;
        *self.bundle_gc_clean.lock().unwrap() = (empty
            && quiet
            && !self.flush_in_flight.load(Ordering::SeqCst)
            && self.bundle_seq.load(Ordering::SeqCst) == seq)
            .then_some((seq, started));
        let mut covered: HashMap<(String, u64), u64> = HashMap::new();
        let mut deletable: Vec<(String, usize)> = Vec::new();
        let mut exhausted = true;
        for (examined, meta) in page.objects.into_iter().enumerate() {
            // Always examine one object so a slow listing cannot prevent
            // progress. The budget can stop the remainder of the page.
            if examined > 0 && mono_ms().saturating_sub(started) > TICK_BUDGET.as_millis() as u64 {
                exhausted = false;
                break;
            }
            let key = meta.key;
            *cursor = Some(key.clone());
            let indexed = {
                let index = self.bundle_index.lock().unwrap();
                index.rows(&key)
            };
            let rows = match indexed {
                Some(rows) => rows,
                None => {
                    let Ok(Some((bytes, _))) = self.bucket.get(&key).await else {
                        continue;
                    };
                    match cellule_ltx::bundle::decode_rows(&bytes) {
                        Ok(rows) => rows,
                        Err(_) => continue,
                    }
                }
            };
            let mut paired = Vec::with_capacity(rows.len());
            for row in &rows {
                let cache_key = (row.cell.clone(), row.cell_epoch);
                // A cached watermark answers only the rows it reaches; a
                // higher row asks again, because only that question may read
                // the retired mark.
                let watermark = match covered.get(&cache_key) {
                    Some(watermark) if *watermark >= row.txid => *watermark,
                    cached => {
                        let cached = cached.copied().unwrap_or(0);
                        let watermark = self
                            .ltx
                            .covered_txid(&row.cell, row.cell_epoch, row.txid)
                            .await
                            .max(cached);
                        covered.insert(cache_key, watermark);
                        watermark
                    }
                };
                paired.push((row.txid, watermark));
                // One uncovered row retains the whole bundle. Do not pay
                // for every other cell before reaching the same answer.
                if !log_tier::bundle_deletable([(row.txid, watermark)]) {
                    break;
                }
            }
            if !log_tier::bundle_deletable(paired) {
                continue;
            }
            deletable.push((key, rows.len()));
        }
        if exhausted && !page.truncated {
            *cursor = None;
        }
        if deletable.is_empty() {
            return Ok(());
        }
        // One DeleteObjects request instead of one DELETE per bundle: the
        // lab priced the per-key path at 9k class A operations an hour.
        let keys: Vec<String> = deletable.iter().map(|(key, _)| key.clone()).collect();
        let gone = self.bucket.delete_many(&keys).await;
        if !gone.is_empty() {
            let rows: usize = deletable
                .iter()
                .filter(|(key, _)| gone.contains(key))
                .map(|(_, rows)| rows)
                .sum();
            self.bundle_index.lock().unwrap().remove(&gone);
            info!(
                bundles = gone.len(),
                rows, "bundle GC: drained bundles deleted in one batch"
            );
        }
        Ok(())
    }

    /// Eager recovery ("Recovery is one verb"): every maintenance tick,
    /// sweep `log/` for a foreign, unsealed record whose owner's lease has
    /// expired, and recover it — traffic or none. Lazy-only recovery left
    /// an idle dead owner's un-tiered tail on two follower disks for an
    /// unbounded time; the sweep bounds that exposure at roughly one tick
    /// past lease expiry. Every survivor sweeps; racing recoverers collapse
    /// onto the CAS like every other recovery race.
    ///
    /// The listing answers for almost every record, so a healthy fleet pays
    /// one LIST a tick and not one GET for every pair of its nodes.
    pub async fn sweep_dead_leaders(&self) -> anyhow::Result<()> {
        let now = crate::ownership_store::now_ms();
        let nodes = self.bucket.list("nodes/").await?;
        let listed_ms = crate::ownership_store::now_ms();
        let lease_ttl_ms = self.ownership.lease_ttl_ms();
        let previous = std::mem::take(&mut *self.swept.lock().unwrap());
        let mut swept = HashMap::new();
        for meta in nodes {
            let Some(node) = meta
                .location
                .as_ref()
                .strip_prefix("nodes/")
                .and_then(|name| name.strip_suffix(".json"))
                .filter(|name| !name.contains('/'))
                .map(str::to_string)
            else {
                continue;
            };
            if node == self.node {
                continue;
            }
            // LIST still discovers replacements on every tick. A record that
            // this node sees for the first time, or without a tag, is read.
            let modified_ms = meta.last_modified.timestamp_millis();
            let tag = meta.e_tag.filter(|tag| !tag.is_empty());
            if let (Some(known), Some(tag)) = (previous.get(&node), &tag) {
                let settled = known.settled && known.tag == *tag;
                // Its owner renewed it, or a recovery works on it. A dead
                // node's record stops changing, so even a store with a wrong
                // clock hides one for a single tick at most.
                let renewed = known.tag != *tag
                    && crate::ownership_store::written_within_a_lease(
                        modified_ms,
                        listed_ms,
                        lease_ttl_ms,
                    );
                if settled || renewed {
                    let tag = tag.clone();
                    swept.insert(node, SweptRecord { tag, settled });
                    continue;
                }
            }
            let Ok(Some((wire, token))) = read_node_record(&self.bucket, &node).await else {
                continue;
            };
            let settled = wire.expires_ms == 0 && wire.log.is_none();
            if let Some(tag) = tag {
                swept.insert(node.clone(), SweptRecord { tag, settled });
            }
            if settled {
                continue;
            }
            let Ok(Some(folded)) = folded_record(wire, token, "") else {
                continue;
            };
            let session = format!("{node}/{}/{}", folded.wire.lineage, folded.wire.generation);
            let record = folded.record;
            // Under the fold, the lease we just read IS the record: a
            // session is dead the moment its published expiry passed. A
            // restarted node replaces the record (generation and all)
            // through recovery-before-install, so the sweep never
            // contends with a returning leader; an expired same-
            // generation lease is a process that self-fenced or is about
            // to, and recovery's CAS fences its remaining renewals.
            let dead = folded.wire.expires_ms <= now;
            if record.state == LogState::Sealed {
                // A dead session's sealed subtree is one GC unit: recovery
                // folded every acked row per-cell before the seal, so the
                // retained bundles are garbage, and deleting the record
                // afterwards keeps the invariant — absence means complete,
                // exactly as sealed did. Bundles go FIRST so a session
                // record never vanishes while its subtree still holds
                // objects; loss records are declarations and stay forever.
                // Racing sweepers double-delete idempotently. Without this,
                // log/ grows one record per restart for the fleet's
                // lifetime, and every sweep and takeover LIST scales with
                // restart history.
                if !dead {
                    continue;
                }
                let confirmed = self.gc_confirmed_empty.lock().unwrap().contains(&session);
                let empty = confirmed
                    || match self.gc_sealed_session(&session).await {
                        Ok(empty) => empty,
                        Err(error) => {
                            warn!(session, %error, "sealed-session GC failed");
                            false
                        }
                    };
                if empty {
                    self.gc_confirmed_empty.lock().unwrap().insert(session);
                    swept.entry(node).and_modify(|known| known.settled = true);
                }
                continue;
            }
            if !dead {
                continue;
            }
            info!(session, "eager recovery: dead session with an open log");
            if let Err(error) = self.recover(&session).await {
                warn!(session, %error, "eager node-log recovery failed");
                // The attempt itself wrote the record, which now looks new.
                swept.remove(&node);
            }
        }
        *self.swept.lock().unwrap() = swept;
        Ok(())
    }

    /// Delete a dead, sealed session's retained bundles. Under the fold
    /// the record itself lives in the lease and is retired by dead-lease
    /// GC; a sealed session leaves bundles and recovery checkpoints behind.
    /// Recovery folded every acked row per-cell before the seal, so both
    /// subtrees are garbage. Batched: a session can retain hundreds, and
    /// the lab priced one-key-at-a-time GC at 9k class A operations an
    /// hour. A key that fails stays for the next sweep tick.
    async fn gc_sealed_session(&self, session: &str) -> anyhow::Result<bool> {
        let prefix = format!("log/{session}/");
        let keys: Vec<String> = self
            .bucket
            .list(&prefix)
            .await?
            .into_iter()
            .map(|meta| meta.location.as_ref().to_string())
            .filter(|key| {
                key.strip_prefix(&prefix).is_some_and(|tail| {
                    tail.starts_with("bundle/") || tail.starts_with("recovered/")
                })
            })
            .collect();
        if keys.is_empty() {
            return Ok(true);
        }
        let count = keys.len();
        let gone = self.bucket.delete_many(&keys).await;
        if gone.len() != count {
            anyhow::bail!(
                "{} of {count} recovery objects survived the delete; retrying next tick",
                count - gone.len()
            );
        }
        info!(
            session,
            objects = count,
            "sealed session's recovery objects retired"
        );
        Ok(true)
    }
}

/// The maintenance cadence: recruit at startup, repair forever after, and
/// sweep for dead leaders' open logs. Beside it, the fast eviction watch:
/// gray-follower detection cannot wait thirty seconds when one slow fsync
/// tail is every ack's tail, so verdicts poll at a sub-second cadence and
/// an eviction repairs the ensemble immediately.
///
/// Without `fleet`, the tick runs only epoch GC, and no eviction watch
/// starts. A bucket node installs no registration, so it has no ensemble
/// to recruit or repair, no bundles to collect, and no posture to watch.
/// Its acks wait for per-cell uploads, so its restore chain base already
/// holds every acknowledged row when epoch GC deletes below it. A fleet
/// predecessor's follower-only rows reach the bucket before this node can
/// hold the cell: the boot runs `recover_self` before it builds the owner
/// and starts this loop, and a takeover runs `ensure_recovered` before the
/// restore. The actor reaches that interlock through the manager in every
/// posture, so neither step depends on the fleet phases here.
///
/// The deletion of replaced history files has a loop of its own in every
/// posture. A phase above can wait for a slow peer, and busy cells go on
/// replacing files meanwhile.
fn spawn_maintenance(
    manager: Arc<NodeLogManager>,
    stop: crate::ltx_repl::StopToken,
    roots: &crate::ltx_repl::TaskGroup,
    fleet: bool,
) {
    manager
        .other_generation_gc_idle
        .lock()
        .unwrap()
        .defer_history_scan(mono_ms());
    let maintenance_manager = Arc::downgrade(&manager);
    let watcher = Arc::downgrade(&manager);
    let maintenance_stop = stop.clone();
    roots.spawn_owned("node_log_maintenance", async move {
        let mut tick =
            crate::asyncrt::interval(std::time::Duration::from_millis(LOG_MAINTENANCE_TICK_MS));
        tick.set_missed_tick_behavior(crate::asyncrt::MissedTickBehavior::Delay);
        loop {
            crate::asyncrt::select_biased! {
                "a stop signal that ties the maintenance tick prevents another maintenance pass";
                _ = maintenance_stop.stopped() => break,
                _ = tick.tick() => {},
            }
            let Some(manager) = maintenance_manager.upgrade() else {
                break;
            };
            // The watchdog for #490: on the 2026-08-28 fleet this loop's
            // heartbeat stopped mid-pass and never returned — no error, no
            // panic, no recovery line — and the silence cost the diagnosis.
            // Every phase must end; a phase that outlives the warning
            // budget names itself while it is still stuck, so the next
            // occurrence is a one-line diagnosis plus a stack, not an
            // archaeology session. The pass still runs to completion —
            // this observes, it does not cancel: an aborted maintenance
            // phase could orphan a half-installed ensemble.
            let mut phases = Vec::with_capacity(5);
            if fleet {
                phases.push(("maintain", manager.maintain().boxed()));
                phases.push(("dead-leader sweep", manager.sweep_dead_leaders().boxed()));
                phases.push(("bundle GC", manager.gc_bundles().boxed()));
            }
            phases.push((
                "historical generation GC",
                manager.gc_other_generations_if_due().boxed(),
            ));
            phases.push(("epoch GC", manager.gc_superseded_epochs().boxed()));
            for (phase, work) in phases {
                let started = mono_ms();
                let mut work = work;
                loop {
                    match crate::asyncrt::timeout(std::time::Duration::from_secs(60), &mut work)
                        .await
                    {
                        Ok(Ok(())) => break,
                        Ok(Err(error)) => {
                            warn!(%error, phase, "log maintenance phase failed");
                            break;
                        }
                        Err(_) => {
                            warn!(
                                phase,
                                stuck_ms = mono_ms().saturating_sub(started),
                                "log maintenance phase has not returned; \
                                 the ticker is blocked behind it (#490)"
                            );
                        }
                    }
                }
            }
        }
    });
    let history_manager = Arc::downgrade(&manager);
    let history_stop = stop.clone();
    roots.spawn_owned("node_log_history", async move {
        let mut tick =
            crate::asyncrt::interval(std::time::Duration::from_millis(LOG_MAINTENANCE_TICK_MS));
        tick.set_missed_tick_behavior(crate::asyncrt::MissedTickBehavior::Delay);
        loop {
            crate::asyncrt::select_biased! {
                "a stop signal that ties the history tick starts no further deletion";
                _ = history_stop.stopped() => break,
                _ = tick.tick() => {},
            }
            let Some(manager) = history_manager.upgrade() else {
                break;
            };
            crate::asyncrt::select_biased! {
                "a stop signal leaves replaced files to the next activation";
                _ = history_stop.stopped() => break,
                _ = manager.delete_replaced_history(mono_ms()) => {},
            }
        }
    });
    if !fleet {
        return;
    }
    let ordinary = manager.ownership.profile().is_none();
    roots.spawn_owned("node_log_posture_watch", async move {
        let mut recruitment = ordinary.then(|| startup_retry::Recruitment::new(mono_ms()));
        let mut tick = crate::asyncrt::interval(std::time::Duration::from_millis(POSTURE_TICK_MS));
        tick.set_missed_tick_behavior(crate::asyncrt::MissedTickBehavior::Delay);
        let mut repair_since: Option<u64> = None;
        let mut last_repair_try = mono_ms().saturating_sub(2_000);
        let mut repair_interval = REPAIR_RETRY;
        // When a follower that rests may come back. That is worth a pass,
        // however long the interval has grown.
        let mut next_return = None;
        loop {
            crate::asyncrt::select_biased! {
                "a stop signal that ties the posture tick prevents another repair attempt";
                _ = stop.stopped() => break,
                _ = tick.tick() => {},
            }
            let Some(watcher) = watcher.upgrade() else {
                break;
            };
            watcher.probe_followers();
            watcher.evict_gray_followers();
            // Posture repair does not wait for the 30 s maintenance tick:
            // while the shipper is absent or degraded, retry about once a
            // second — the first attempt after an eviction usually loses
            // to the drain barrier, and E8's first light measured a 22 s
            // hole where nothing retried until the tick. The repair
            // latency line is the E8 recruit-repair metric.
            if watcher.healthy() {
                if let Some(since) = repair_since.take() {
                    info!(
                        event = "posture_repair",
                        degraded_ms = mono_ms().saturating_sub(since),
                        "fleet posture repaired"
                    );
                    repair_interval = REPAIR_RETRY;
                }
                // One follower satisfies the serving floor. A later peer
                // still needs recruitment to reach the requested two-follower
                // target; otherwise it waits for the 30-second maintenance pass.
                if ordinary && watcher.ensemble_width() >= watcher.followers.target() {
                    recruitment = None;
                    continue;
                }
            } else if repair_since.is_none() {
                // A fresh degrade repairs at once, whatever wait an earlier
                // peer shortfall had grown to.
                repair_since = Some(mono_ms());
                repair_interval = REPAIR_RETRY;
                last_repair_try = 0;
                watcher.peer_shortfall.store(false, Ordering::SeqCst);
            }
            // The first repair after a degrade is immediate — that is the
            // 0.7s swap — but successive failed repairs back off to the
            // swap rate cap: a full peer partition once opened seventeen
            // doomed epochs in twenty seconds at the flat retry rate.
            // While no peer can be recruited, a maintenance-tick pass that
            // reached the same answer counts as this watch's last try.
            let last_try = if watcher.peer_shortfall.load(Ordering::SeqCst) {
                last_repair_try.max(watcher.peer_shortfall_at_ms.load(Ordering::SeqCst))
            } else {
                last_repair_try
            };
            let now = mono_ms();
            let early = recruitment.as_mut().is_some_and(|checks| checks.due(now));
            if early
                || now.saturating_sub(last_try) >= repair_interval.as_millis() as u64
                || next_return.is_some_and(|at| at <= now)
            {
                last_repair_try = now;
                let epoch_before = crate::ltx_repl::Shipper::epoch(&*watcher);
                if let Err(error) = watcher.maintain().await {
                    recruitment = None;
                    warn!(%error, "posture repair failed");
                }
                next_return = watcher.health.lock().unwrap().next_return(now);
                let stepped = crate::ltx_repl::Shipper::epoch(&*watcher) != epoch_before;
                // A boot probe must not double the wait for a peer still recovering.
                repair_interval = if early {
                    REPAIR_RETRY
                } else if watcher.peer_shortfall.load(Ordering::SeqCst) {
                    // No live peer would improve the ensemble: a lone node,
                    // a two-node fleet, or every other peer rests or is
                    // quarantined. Each pass lists `nodes/` and reads every
                    // lease, so widen the wait up to the maintenance tick
                    // instead of paying that every second. A peer that starts
                    // is recruited within the cap.
                    (repair_interval * 2).min(SHORTFALL_RETRY_CAP)
                } else if watcher.healthy() {
                    REPAIR_RETRY
                } else if stepped {
                    (repair_interval * 2).min(std::time::Duration::from_secs(10))
                } else {
                    REPAIR_RETRY
                };
            }
        }
    });
}

fn spawn_follower_tasks(
    store: &Arc<FollowerStore>,
    stop: &crate::ltx_repl::StopToken,
    tasks: &crate::ltx_repl::TaskGroup,
) {
    spawn_fragment_gc(store.clone(), stop.clone(), tasks);
    follower_upkeep::spawn(store.clone(), stop.clone(), tasks);
}

/// The follower-side fragment GC: a fragment whose epoch the record has
/// moved past (a reconfiguration or a reopened incarnation), or whose
/// epoch's record is Sealed (recovery certified and uploaded the tail), is
/// garbage no gather will ever consult — without this sweep a follower
/// that is never re-recruited keeps one closed epoch's fragments per
/// leader forever. The seal mark is preserved and extended: a closed
/// epoch is refused from here on, which is also what makes the deletion
/// safe against any straggling append.
fn spawn_fragment_gc(
    store: Arc<FollowerStore>,
    stop: crate::ltx_repl::StopToken,
    tasks: &crate::ltx_repl::TaskGroup,
) {
    tasks.spawn_owned("follower_fragment_gc", async move {
        let mut tick = crate::asyncrt::interval(std::time::Duration::from_secs(600));
        tick.set_missed_tick_behavior(crate::asyncrt::MissedTickBehavior::Delay);
        loop {
            crate::asyncrt::select_biased! {
                "a stop signal that ties the fragment-GC tick prevents another deletion pass";
                _ = stop.stopped() => break,
                _ = tick.tick() => {},
            }
            store.gc_fragments().await;
        }
    });
}

pub(crate) enum BundleOutcome {
    Credited,
    Retry,
    Capacity,
}

impl NodeLogManager {
    /// One object per node-flush: `log/<node>/bundle/e<epoch>-<seq>.ltxb`,
    /// verbatim L0 segments plus the footer (`crate::bundle`). Keys are
    /// unique per (epoch, seq), so the PUT needs no condition; the epoch in
    /// the key scopes recovery's gather and the eventual GC sweep.
    pub(crate) async fn put_bundle(
        &self,
        entries: Vec<cellule_ltx::bundle::BundleEntry>,
    ) -> BundleOutcome {
        struct FlushGuard<'a>(&'a std::sync::atomic::AtomicBool);

        impl Drop for FlushGuard<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::SeqCst);
            }
        }
        self.flush_in_flight.store(true, Ordering::SeqCst);
        let _flush = FlushGuard(&self.flush_in_flight);
        let (epoch, flusher) = {
            let inner = self.inner.lock().unwrap();
            match inner.as_ref() {
                Some(shipper) => (shipper.epoch, shipper.clone()),
                None => return BundleOutcome::Retry,
            }
        };
        let seq = self.bundle_seq.fetch_add(1, Ordering::SeqCst);
        let key = format!("log/{}/bundle/e{epoch}-{seq:08}.ltxb", self.session);
        // Keep funding for each row, its epoch, cell membership and eviction
        // cut until GC. Evicting row details alone cannot return that space.
        let mut metadata = 256 + 3 * key.len() as u64;
        let mut encoded = 16_u64;
        for row in &entries {
            metadata = metadata.saturating_add(512 + 4 * row.cell.len() as u64 + key.len() as u64);
            encoded = encoded.saturating_add(34 + row.cell.len() as u64 + row.bytes.len() as u64);
        }
        let Some(index) = self.index_budget.reserve(metadata) else {
            return BundleOutcome::Capacity;
        };
        // Source, encoder and PUT copies. Row metadata is reserved above.
        let Some(buffers) = self.bundle_budget_bytes.reserve(encoded.saturating_mul(3)) else {
            return BundleOutcome::Capacity;
        };
        let body = match cellule_ltx::bundle::encode(&entries) {
            Ok(body) => body,
            Err(error) => {
                warn!(%error, "bundle encode failed");
                return BundleOutcome::Retry;
            }
        };
        let rows = match cellule_ltx::bundle::decode_rows(&body) {
            Ok(rows) => rows,
            Err(error) => {
                warn!(%error, "bundle self-decode failed");
                return BundleOutcome::Retry;
            }
        };
        drop(entries);
        match self
            .bucket
            .put_guarded(&key, body, crate::bucket::IoGuard::new(buffers.clone()))
            .await
        {
            Ok(()) => {
                // The credit check: the PUT is unconditional, so by
                // itself it proves nothing to the ack path — a healed
                // zombie whose record a recoverer already sealed can
                // still land bundle objects, and crediting them would
                // ack rows no future takeover reads (the sealed record
                // says the bucket is complete, and takeovers read
                // per-cell prefixes). Durability credits only if the
                // record is still Open at this shipper's epoch AFTER
                // the PUT: any recovery that fences later must list
                // after this PUT completed and therefore gathers it.
                // A BUCKET read on purpose: the hazard is a peer's
                // recovery CAS fencing this record, which the
                // in-process copy cannot see.
                //
                // The hazard of this node's own seal is in process. It lists
                // the bundles after it sets `closing`, so its list holds this
                // one only if the PUT ended before. A flush that began just
                // before `closing` can end after the list. Crediting it would
                // acknowledge rows that the sealed record calls complete, so
                // they take the per-cell path instead.
                if self.closing.load(Ordering::SeqCst) {
                    return BundleOutcome::Retry;
                }
                let credit = log_tier::bundle_credit_allowed(
                    read_record(&self.bucket, &self.session)
                        .await
                        .ok()
                        .flatten()
                        .as_ref()
                        .map(|folded| &folded.record),
                    epoch,
                );
                if !credit {
                    // Degrade the shipper that OWNED this flush's
                    // epoch, not whichever is installed now: a flush
                    // racing a legitimate reconfiguration must not
                    // poison the successor ensemble it knows nothing
                    // about. For a true zombie the flusher IS the
                    // installed shipper and stops exactly as before;
                    // for a swap race this degrades a retired object,
                    // which is the correct no-op — the lab measured
                    // the alternative as an epoch-churn loop.
                    flusher.degrade("record moved under a bundle flush");
                    warn!(key, "bundle flush not credited: record moved");
                    return BundleOutcome::Retry;
                }
                self.bundle_index.lock().unwrap().insert(key, rows, index);
                BundleOutcome::Credited
            }
            Err(error) => {
                warn!(%error, key, "bundle put failed");
                BundleOutcome::Retry
            }
        }
    }

    /// Scheduling hint only. While the first marker is stuck in the lease
    /// writer, even confirmed appends cannot release a fleet reply.
    pub(crate) fn activation_stalled(&self, now_ms: u64, flush_ms: u64) -> bool {
        ActivationWait::stalled(&self.live_log.activation_started_ms, now_ms, flush_ms)
    }

    pub(crate) fn bundle_active(&self) -> bool {
        // Draining rides the bundle path even while the shipper is
        // DEGRADED: degrade stops fleet proofs, not tiering. The credit
        // check against the record is the safety gate (a sealed or
        // stepped record refuses the credit), and demoting the
        // post-eviction drain to sequential per-cell PUTs was measured at
        // 57 s of bucket-posture acks under load — where the design
        // promised one flush. The one exception is the shutdown latch:
        // once the graceful close begins its seal scan, a new flush could
        // credit rows the scan never saw, so `closing` quiesces the sink
        // and late writes ride per-cell acks instead.
        !self.closing.load(Ordering::SeqCst) && self.inner.lock().unwrap().is_some()
    }

    /// One cell epoch's retained bundle rows, for the compaction overlay.
    /// A slow cell can outlive the bounded row index, so a row that left the
    /// index is read from the persisted bundles that the membership names.
    pub(crate) async fn rows_for(
        &self,
        cell: &str,
        epoch: u64,
    ) -> anyhow::Result<Vec<cellule_ltx::LocatedRow>> {
        let CellBundleRows {
            mut located,
            evicted,
            evicted_through,
        } = self.bundle_index.lock().unwrap().cell_rows(cell, epoch);
        // The cell is normally resident for the whole compaction, so the
        // answer is its per-cell watermark; see `LtxRepl::covered_txid`.
        let covered = self
            .ltx
            .covered_txid(cell, epoch, evicted_through.unwrap_or(0))
            .await;
        if evicted_through.is_some_and(|through| covered < through) {
            // A cache is not the source of truth. A slow cell can lose its
            // first row long before it reaches the compaction threshold.
            // Fetch only the evicted bundles that contain the cell, with
            // bounded concurrency. A failed read must fail the compaction;
            // treating it as no rows would hide a gap or report false
            // completion.
            let fetches = evicted.into_iter().map(|key| async move {
                let rows = match self.bucket.get(&key).await? {
                    Some((bytes, _)) => cellule_ltx::bundle::decode_rows(&bytes)?,
                    // GC removes only rows covered by the per-cell layout.
                    // A concurrent deletion is safe to omit.
                    None => Vec::new(),
                };
                anyhow::Ok((key, rows))
            });
            let mut fetches =
                futures_util::stream::iter(fetches).buffer_unordered(COVERAGE_READ_CONCURRENCY);
            while let Some(fetched) = fetches.next().await {
                let (key, rows) = fetched?;
                located.extend(
                    rows.into_iter()
                        .filter(|row| row.cell == cell && row.cell_epoch == epoch)
                        .map(|row| cellule_ltx::LocatedRow {
                            source: key.clone(),
                            row,
                        }),
                );
            }
        }
        // A folded L0 can cover several rows still in the index. The
        // overlay deduplicates file starts, not interior transactions;
        // returning those rows merges the same transaction twice.
        located.retain(|located| located.row.txid > covered);
        Ok(located)
    }

    pub(crate) async fn fetch_bundle(&self, source: &str) -> anyhow::Result<Vec<u8>> {
        {
            let cache = self.bundle_cache.lock().await;
            if let Some((key, bytes)) = cache.as_ref() {
                if key == source {
                    return Ok(bytes.as_ref().clone());
                }
            }
        }
        let Some((bytes, _)) = self.bucket.get(source).await? else {
            anyhow::bail!("bundle {source} vanished");
        };
        let bytes: Vec<u8> = bytes.to_vec();
        *self.bundle_cache.lock().await = Some((source.to_string(), Arc::new(bytes.clone())));
        Ok(bytes)
    }

    /// Compaction can encounter a snapshot row larger than its input budget.
    /// Read only that row's requested bytes, without cloning or caching its
    /// complete bundle. The compactor validates the assembled LTX checksum.
    pub(crate) async fn fetch_bundle_range(
        &self,
        located: &cellule_ltx::LocatedRow,
        offset: u64,
        len: u64,
    ) -> anyhow::Result<Vec<u8>> {
        use crate::bucket::{BlobConditions, BlobRange, BlobRead};
        let len = len.min(located.row.len.saturating_sub(offset));
        if len == 0 {
            return Ok(Vec::new());
        }
        let offset = located
            .row
            .offset
            .checked_add(offset)
            .ok_or_else(|| anyhow!("bundle row range overflows"))?;
        let BlobRead::Hit(mut blob) = self
            .bucket
            .get_blob(
                &located.source,
                BlobRange::Bounded {
                    offset,
                    length: len,
                },
                &BlobConditions::default(),
            )
            .await?
        else {
            anyhow::bail!("bundle {} vanished", located.source);
        };
        let mut bytes = Vec::new();
        while let Some(chunk) = blob.body.next().await {
            bytes.extend_from_slice(&chunk.map_err(|error| anyhow!(error))?);
        }
        anyhow::ensure!(bytes.len() as u64 == len, "bundle row range is short");
        Ok(bytes)
    }

    /// Recovery's gather for one cell, run by the successor of a quiet
    /// ending before its restore. The tail can live in two places: this
    /// node's own retained bundles, and the live members' fragments — a
    /// fleet ack proves follower fsync, not a bundle flush, so the member
    /// gather is the one the field incident needed. No seal: the leader
    /// is alive, the cell's epoch is closed, and rows at or below the ack
    /// are immutable. An epoch with possible fleet acknowledgements needs a
    /// ranged tail proving that a current member returned every retained
    /// sequence. Without that proof, activation fails rather than exposing a
    /// database that is missing acknowledged data.
    /// `upload_gathered` skips rows the per-cell watermark covers and
    /// merges contiguous rows within each bounded upload batch, so a re-run
    /// after a partial failure skips covered rows.
    pub(crate) async fn fold_cell(&self, cell: &str) -> anyhow::Result<()> {
        let budget = self.bundle_scan_budget.acquire().await?;
        let mut gathered = self.recovery_rows();
        budget.hold_rows(&mut gathered);
        let folded = read_record(&self.bucket, &self.session)
            .await?
            .ok_or_else(|| anyhow!("fold session {} has no log record", self.session))?;
        let record = folded.record;
        let (mut gathered, complete_witnesses) = self
            .gather_live_members(cell, &record, &budget, gathered)
            .await?;
        // Activation is durable before the epoch's first fleet credit. An
        // epoch without fleet acknowledgements can credit a bundle PUT without
        // appending to any follower, so requiring a follower would strand a
        // bucket-only tail. Possible fleet acknowledgements need the proof.
        anyhow::ensure!(
            !folded.may_have_fleet_acks || complete_witnesses > 0,
            "fold session {} has no complete follower tail for {cell}",
            self.session
        );
        // Read the bundle index after the epoch and follower observations.
        // Publishing a bundle can permit epoch replacement or truncation of
        // the old fragments. An earlier snapshot could miss that bundle and
        // then accept a newer inactive epoch or already-truncated tail as
        // empty, losing the acknowledged rows that enabled the transition.
        gathered = self
            .gather_bundles_in_scope(Some(cell), gathered, budget)
            .await?;
        let uploaded = self.upload_spilled(gathered, None).await?;
        info!(
            cell,
            uploaded, "folded a quietly stranded tail before reactivation"
        );
        Ok(())
    }
}

#[cfg(all(test, cellule_internal_tests))]
include!(env!("CELLULE_INTERNAL_NODE_LOG_OBSERVERS"));
