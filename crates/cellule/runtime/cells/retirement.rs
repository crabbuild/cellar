// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Permanent admission barriers outside the SQLite/replica subtree being erased.
use anyhow::{ensure, Context as _, Result};
use futures_util::{stream::BoxStream, TryStreamExt};
use object_store::{path::Path, ObjectStore, PutMode, PutOptions};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{path::PathBuf, sync::Arc};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Evidence {
    Parent {
        scope: String,
        incarnation: String,
    },
    Child {
        scope: String,
        identity_digest: String,
    },
}

impl Evidence {
    pub(crate) fn scope(&self) -> &str {
        match self {
            Self::Parent { scope, .. } | Self::Child { scope, .. } => scope,
        }
    }

    pub(crate) fn validate(&self) -> Result<()> {
        match self {
            Self::Parent { incarnation, .. } => ensure!(
                crate::application::sandbox_catalog::values::hex(incarnation, 32),
                "invalid parent retirement identity"
            ),
            Self::Child {
                identity_digest, ..
            } => ensure!(
                crate::application::sandbox_catalog::values::hex(identity_digest, 64),
                "invalid child retirement identity"
            ),
        }
        ensure!(
            cellule_logic::cell::valid_cell_scope(self.scope()) && self.scope().contains(':'),
            "invalid erased cell scope"
        );
        Ok(())
    }

    pub(crate) fn child(identity: &crate::runtime::sandbox_execution::Identity) -> Result<Self> {
        identity.validate()?;
        Ok(Self::Child {
            scope: identity.execution_scope.clone(),
            identity_digest: hex::encode(Sha256::digest(serde_json::to_vec(identity)?)),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Record {
    format: u32,
    pub evidence: Evidence,
}

impl Record {
    pub(crate) fn new(evidence: Evidence) -> Result<Self> {
        evidence.validate()?;
        Ok(Self {
            format: 1,
            evidence,
        })
    }

    pub(crate) fn validate(&self) -> Result<()> {
        ensure!(self.format == 1, "unsupported cell retirement format");
        self.evidence.validate()
    }
}

pub(crate) fn key(prefix: &str, scope: &str) -> Path {
    Path::from(format!("{prefix}cell-retirement/records/{scope}.json"))
}

pub(crate) async fn read(
    store: &dyn ObjectStore,
    prefix: &str,
    scope: &str,
) -> Result<Option<Record>> {
    // Facet recovery and historical-log reclamation use the root's barrier.
    let root = scope.split('/').next().context("missing retirement root")?;
    match store.get(&key(prefix, root)).await {
        Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(error) => Err(error.into()),
        Ok(response) => {
            ensure!(
                response.meta.size <= 16 * 1024,
                "retirement record exceeds limit"
            );
            let record: Record = serde_json::from_slice(&response.bytes().await?)?;
            record.validate()?;
            ensure!(
                record.evidence.scope() == root,
                "retirement record belongs to another cell"
            );
            Ok(Some(record))
        }
    }
}

pub(crate) struct Candidate {
    pub scope: String,
    location: Path,
    audit: bool,
}

type Inventory = BoxStream<'static, object_store::Result<object_store::ObjectMeta>>;

/// The wait after a pending scan that found requests, and the first wait
/// after one that found none.
const PENDING_RESCAN_MS: u64 = 1_000;
/// The longest wait between pending scans that keep finding nothing. Every
/// scan is a LIST, which object stores bill at the write rate, so an idle
/// fleet that rescanned each second paid for a listing per node per second.
/// A local request wakes the scan at once; only another node's request that
/// its writer could not finish waits up to this long.
const PENDING_IDLE_RESCAN_MS: u64 = 30_000;
/// The audit rescans every retirement record at this period while any exist.
const AUDIT_RESCAN_MS: u64 = 30_000;
/// The longest wait between audits that keep finding no record at all. A
/// record appears only through `begin`, which wakes this node's audit, and
/// a node whose audit finds a record keeps the short period, so only another
/// node's new record waits for this cap here, well inside the qualified
/// 300-second audit bound.
const AUDIT_IDLE_RESCAN_MS: u64 = 120_000;

#[derive(Default)]
struct Scan {
    stream: Option<Inventory>,
    resume_at_ms: u64,
    /// Whether the current listing has yielded an entry.
    found: bool,
    /// The wait applied after the last exhausted listing.
    idle_ms: u64,
}

impl Scan {
    /// The wait before the next listing, once this one is exhausted.
    fn exhausted_wait(&mut self, audit: bool) -> u64 {
        let (base, cap) = if audit {
            (AUDIT_RESCAN_MS, AUDIT_IDLE_RESCAN_MS)
        } else {
            (PENDING_RESCAN_MS, PENDING_IDLE_RESCAN_MS)
        };
        self.idle_ms = if self.found {
            base
        } else {
            self.idle_ms.saturating_mul(2).clamp(base, cap)
        };
        self.idle_ms
    }
}

/// How many retired cells a node remembers.
const SEEN_CAPACITY: usize = 4_096;

/// How many restored cells may wait for their start.
const RESTORED_CAPACITY: usize = 4_096;

/// Fleet barriers share the caller's replica store. Local nodes retain a
/// separate metadata database; removing a cell never removes these records.
pub(crate) struct Store {
    store: tokio::sync::OnceCell<Arc<dyn ObjectStore>>,
    prefix: String,
    local: PathBuf,
    /// Retired cells that this node erased or refused, oldest first. Records
    /// are permanent, so an entry never goes stale. Forgetting one is safe: the
    /// next claim of that cell reads its record again.
    seen: std::sync::Mutex<indexmap::IndexSet<String>>,
    /// The epochs of cells that were restored and have yet to start. Losing an
    /// entry is safe: the start reads the cell's record again.
    restored: std::sync::Mutex<std::collections::HashMap<String, u64>>,
    scans: [tokio::sync::Mutex<Scan>; 2],
    /// A local request published while a scan was busy, per scan: the next
    /// discovery resets its backoff, so a racing exhaustion cannot park the
    /// request behind the idle wait.
    wake: [std::sync::atomic::AtomicBool; 2],
}

impl Store {
    pub(crate) fn new(
        remote: Option<(Arc<dyn ObjectStore>, String)>,
        data: &std::path::Path,
    ) -> Self {
        let (store, prefix) = remote.map_or_else(
            || (tokio::sync::OnceCell::new(), String::new()),
            |(store, prefix)| (tokio::sync::OnceCell::new_with(Some(store)), prefix),
        );
        Self {
            store,
            prefix,
            local: data.join("cell-retirement.sqlite"),
            seen: Default::default(),
            restored: Default::default(),
            scans: Default::default(),
            wake: Default::default(),
        }
    }

    async fn backend(&self) -> Result<&Arc<dyn ObjectStore>> {
        self.store
            .get_or_try_init(|| async {
                let path = self.local.clone();
                crate::asyncrt::try_blocking(move || {
                    crate::bucket::Bucket::open_dev(&path).map(|bucket| bucket.store)
                })?
                .await?
            })
            .await
    }

    /// Prepare the durable backend before admitting application requests. This
    /// opens local metadata only; each cold activation still reads its marker.
    pub(crate) async fn prepare(&self) -> Result<()> {
        self.backend().await.map(|_| ())
    }

    pub(crate) async fn get(&self, scope: &str) -> Result<Option<Record>> {
        let record = read(self.backend().await?.as_ref(), &self.prefix, scope).await?;
        if let Some(record) = &record {
            self.remember(record);
        }
        Ok(record)
    }

    /// Refuse a permanently retired cell, or one whose record is unreadable.
    pub(crate) async fn admit(&self, scope: &str) -> Result<()> {
        ensure!(
            self.get(scope).await?.is_none(),
            "cell has been permanently retired"
        );
        Ok(())
    }

    /// The restore of this epoch found no record after the epoch was claimed.
    pub(crate) fn restored(&self, scope: &str, epoch: u64) {
        let mut restored = self.restored.lock().unwrap();
        // Activations that ended before their start leave entries behind.
        if restored.len() >= RESTORED_CAPACITY {
            restored.clear();
        }
        restored.insert(scope.to_owned(), epoch);
    }

    /// Admit the start of a runtime. One read after the claim is enough: a
    /// later record finds the owner, and erasure evicts a cell that runs. A
    /// start without a restore, such as a generation swap, reads the record.
    pub(crate) async fn admit_start(&self, scope: &str, epoch: u64) -> Result<()> {
        let restored = self.restored.lock().unwrap().remove(scope);
        if restored == Some(epoch) {
            return Ok(());
        }
        self.admit(scope).await
    }

    /// Whether this node already knows that the cell is retired. `false` is not
    /// evidence that a cell may run: only [`Self::admit`] answers that.
    pub(crate) fn seen(&self, scope: &str) -> bool {
        let root = scope.split('/').next().unwrap_or(scope);
        self.seen.lock().unwrap().contains(root)
    }

    fn remember(&self, record: &Record) {
        let mut seen = self.seen.lock().unwrap();
        if seen.insert(record.evidence.scope().to_owned()) && seen.len() > SEEN_CAPACITY {
            seen.shift_remove_index(0);
        }
    }

    /// Release paginated provider responses after the driver has joined or
    /// dropped its dispatches, before the owning execution domain closes.
    pub(crate) async fn close_scans(&self) {
        for scan in &self.scans {
            scan.lock().await.stream = None;
        }
    }

    fn pending_key(&self, scope: &str) -> Path {
        Path::from(format!(
            "{}cell-retirement/pending/{scope}.json",
            self.prefix
        ))
    }

    fn completed_key(&self, scope: &str) -> Path {
        Path::from(format!(
            "{}cell-retirement/erased/{scope}.json",
            self.prefix
        ))
    }

    async fn immutable(&self, key: &Path, record: &Record) -> Result<()> {
        record.validate()?;
        let bytes = serde_json::to_vec(record)?;
        ensure!(bytes.len() <= 16 * 1024, "retirement record exceeds limit");
        let store = self.backend().await?;
        let result = store
            .put_opts(
                key,
                bytes.into(),
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            )
            .await;
        // Read back even a lost response. Only byte-equivalent immutable
        // evidence permits continuation; no error is interpreted as success.
        let response = store.get(key).await?;
        ensure!(
            response.meta.size <= 16 * 1024,
            "retirement record exceeds limit"
        );
        let current = response.bytes().await?;
        let current: Record = serde_json::from_slice(&current)?;
        ensure!(&current == record, "cell retirement identity changed");
        let _ = result;
        Ok(())
    }

    pub(crate) async fn begin(&self, record: &Record) -> Result<()> {
        let scope = record.evidence.scope();
        // Discovery comes first. A crash before the admission barrier is
        // published leaves the full validated request available to finish it.
        self.immutable(&self.pending_key(scope), record).await?;
        // An active provider listing must not delay durable publication. Only
        // an idle scan needs waking; a busy one rescans on its next discovery.
        // The audit is woken too, so a fleet with a record keeps auditing at
        // its short period from the first record on.
        for (scan, wake) in self.scans.iter().zip(&self.wake) {
            if let Ok(mut scan) = scan.try_lock() {
                scan.resume_at_ms = 0;
                scan.idle_ms = 0;
            } else {
                wake.store(true, std::sync::atomic::Ordering::Release);
            }
        }
        self.immutable(&key(&self.prefix, scope), record).await?;
        self.remember(record);
        Ok(())
    }

    /// Consume at most `limit` metadata entries, retaining the provider stream
    /// between passes. No ordering assumption or full-inventory rescan is needed.
    pub(crate) async fn discover(
        &self,
        audit: bool,
        limit: usize,
        now_ms: u64,
    ) -> Result<Vec<Candidate>> {
        ensure!((1..=64).contains(&limit), "invalid erasure discovery bound");
        let directory = if audit { "records" } else { "pending" };
        let prefix = format!("{}cell-retirement/{directory}/", self.prefix);
        let mut scan = self.scans[usize::from(audit)].lock().await;
        if self.wake[usize::from(audit)].swap(false, std::sync::atomic::Ordering::AcqRel) {
            scan.resume_at_ms = 0;
            scan.idle_ms = 0;
        }
        if now_ms < scan.resume_at_ms {
            return Ok(Vec::new());
        }
        if scan.stream.is_none() {
            scan.found = false;
            scan.stream = Some(
                self.backend()
                    .await?
                    .list(Some(&Path::from(prefix.clone()))),
            );
        }
        let mut selected = Vec::with_capacity(limit);
        for _ in 0..limit {
            let entry = match scan.stream.as_mut().unwrap().try_next().await {
                Ok(Some(entry)) => entry,
                Ok(None) => {
                    scan.stream = None;
                    // Idle fleets back off empty pending scans and audits.
                    // Fresh local publication wakes both immediately.
                    let wait = scan.exhausted_wait(audit);
                    scan.resume_at_ms = now_ms.saturating_add(wait);
                    break;
                }
                Err(error) => {
                    scan.stream = None;
                    return Err(error.into());
                }
            };
            let scope = entry
                .location
                .as_ref()
                .strip_prefix(&prefix)
                .and_then(|key| key.strip_suffix(".json"));
            let Some(scope) = scope.filter(|scope| {
                cellule_logic::cell::valid_cell_scope(scope)
                    && scope.contains(':')
                    && !scope.contains('/')
            }) else {
                tracing::warn!(key = %entry.location, "invalid sandbox erasure discovery key");
                continue;
            };
            scan.found = true;
            selected.push(Candidate {
                scope: scope.into(),
                location: entry.location,
                audit,
            });
        }
        Ok(selected)
    }

    /// Validate each discovered object independently. One unreadable record must
    /// not block unrelated work, and a concurrent collector may remove pending.
    pub(crate) async fn load(&self, candidate: &Candidate) -> Result<Option<Record>> {
        let response = match self.backend().await?.get(&candidate.location).await {
            Ok(response) => response,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        ensure!(
            response.meta.size <= 16 * 1024,
            "retirement request exceeds limit"
        );
        let record: Record = serde_json::from_slice(&response.bytes().await?)?;
        record.validate()?;
        ensure!(
            record.evidence.scope() == candidate.scope,
            "retirement request key differs"
        );
        if !candidate.audit {
            self.immutable(&key(&self.prefix, record.evidence.scope()), &record)
                .await?;
            // An audit walks every record of the fleet. Remembering those would
            // push out the cells that this node is erasing.
            self.remember(&record);
        }
        Ok(Some(record))
    }

    pub(crate) async fn complete(&self, record: &Record) -> Result<()> {
        self.immutable(&self.completed_key(record.evidence.scope()), record)
            .await?;
        match self
            .backend()
            .await?
            .delete(&self.pending_key(record.evidence.scope()))
            .await
        {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => return Err(error.into()),
        }
        Ok(())
    }

    pub(crate) async fn status(&self, scope: &str) -> Result<Option<&'static str>> {
        let Some(record) = self.get(scope).await? else {
            return Ok(None);
        };
        match self.backend().await?.get(&self.completed_key(scope)).await {
            Ok(response) => {
                ensure!(
                    response.meta.size <= 16 * 1024,
                    "erasure receipt exceeds limit"
                );
                ensure!(
                    serde_json::from_slice::<Record>(&response.bytes().await?)? == record,
                    "erasure receipt differs from its barrier"
                );
                Ok(Some("erased"))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(Some("pending")),
            Err(error) => Err(error.into()),
        }
    }
}

#[cfg(test)]
#[path = "retirement_tests.rs"]
mod tests;
