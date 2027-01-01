// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Conditional writes use the selected store unchanged; faults surround real operations.
use futures_util::{stream::BoxStream, StreamExt, TryStreamExt};
use object_store::{
    path::Path, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// Observe complete selected bodies, including cancellation, without buffering or
/// changing the real store's stream, conditional requests or error delivery.
struct StoreObservation {
    started: std::time::Instant,
    operation: &'static str,
    ownership: bool,
    archive_kind: Option<&'static str>,
    bytes: usize,
    outcome: &'static str,
}

impl StoreObservation {
    // This external backend also observes catalog setup before a host domain
    // exists. Instrument elapsed process time without installing a new owner.
    #[allow(clippy::disallowed_methods)]
    fn start(store: &Store, path: &Path, operation: &'static str) -> Option<Self> {
        let archive_kind = (store.observe_group_archive_io.load(Ordering::Acquire)
            && path.as_ref().contains("/cell-group-archives/"))
        .then(|| match path.filename() {
            Some("identity") => "identity",
            Some("registry") => "registry",
            _ => [
                ("chunks", "/chunks/"),
                ("indexes", "/indexes/"),
                ("entries", "/entries/"),
                ("tails", "/tails/"),
                ("roots", "/roots/"),
            ]
            .into_iter()
            .find(|(_, part)| path.as_ref().contains(*part))
            .map_or("other-control", |(kind, _)| kind),
        });
        ((store.observe_cell_payloads.load(Ordering::Acquire)
            && path.as_ref().contains("/cell-payloads-1/"))
            || archive_kind.is_some())
        .then(|| Self {
            started: std::time::Instant::now(),
            operation,
            ownership: path.as_ref().contains("/ownership/"),
            archive_kind,
            bytes: 0,
            outcome: "cancelled",
        })
    }
}

impl Drop for StoreObservation {
    fn drop(&mut self) {
        if let Some(kind) = self.archive_kind {
            eprintln!(
                "[DEBUG-cg17-archive-io] op={} kind={} bytes={} outcome={} elapsed_us={} at_ms={}",
                self.operation,
                kind,
                self.bytes,
                self.outcome,
                self.started.elapsed().as_micros(),
                cellule::asyncrt::wall_ms()
            );
            return;
        }
        eprintln!(
            "payload observation op={} ownership={} bytes={} outcome={} elapsed_us={}",
            self.operation,
            self.ownership,
            self.bytes,
            self.outcome,
            self.started.elapsed().as_micros()
        );
    }
}

fn is_managed_recovery_record(path: &Path) -> bool {
    path.as_ref()
        .contains("/fleet/managed-transition-recovery/")
        || path
            .as_ref()
            .contains("/fleet/managed-transition-recovery-fences/")
        || path
            .as_ref()
            .contains("/fleet/managed-transition-recovery-cuts/")
        || path
            .as_ref()
            .contains("/fleet/managed-transition-recovery-replacements/")
        || path
            .as_ref()
            .contains("/fleet/managed-transition-recovery-seed-quorums/")
        || (path.as_ref().contains("/managed-recovery-seeds/")
            && matches!(path.filename(), Some("complete" | "activation")))
}

tokio::task_local! {
    static READ_COUNTS: std::cell::RefCell<std::collections::BTreeMap<String, usize>>;
    static MISSING_READ: String;
    static GATED_READ: (String, std::sync::Arc<RegistryGate>);
    static GATED_STORE_READ: (std::sync::Arc<()>, String, std::sync::Arc<RegistryGate>);
    static DENIED_ARCHIVE_CREATION: (&'static str, std::cell::Cell<bool>);
    static DIRECTORY_CONFIRMATION: std::cell::Cell<DirectoryConfirmation>;
    static GROUP_BIRTH_CONFIRMATION: std::cell::Cell<DirectoryConfirmation>;
    static FLEET_PAGE_WRITES: std::sync::Arc<tokio::sync::Barrier>;
}

/// Hold this commit's immutable fleet pages until the test observes the root.
#[allow(dead_code)]
pub async fn gate_fleet_pages<T>(
    gate: std::sync::Arc<tokio::sync::Barrier>,
    work: impl std::future::Future<Output = T>,
) -> T {
    FLEET_PAGE_WRITES.scope(gate, work).await
}

/// Lose this caller's confirmation after a real group birth-decision create.
#[allow(dead_code)]
pub async fn lose_group_birth_confirmation<T>(
    work: impl std::future::Future<Output = T>,
) -> (T, bool) {
    GROUP_BIRTH_CONFIRMATION
        .scope(
            std::cell::Cell::new(DirectoryConfirmation::WaitingForWrite),
            async {
                let result = work.await;
                let delivered = GROUP_BIRTH_CONFIRMATION
                    .with(|state| state.get() == DirectoryConfirmation::Delivered);
                (result, delivered)
            },
        )
        .await
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DirectoryConfirmation {
    WaitingForWrite,
    WaitingForRead,
    Delivered,
}

/// Lose only this operation's first directory confirmation after a real CAS.
#[allow(dead_code)]
pub async fn lose_directory_confirmation<T>(
    work: impl std::future::Future<Output = T>,
) -> (T, bool) {
    DIRECTORY_CONFIRMATION
        .scope(
            std::cell::Cell::new(DirectoryConfirmation::WaitingForWrite),
            async {
                let result = work.await;
                let delivered = DIRECTORY_CONFIRMATION
                    .with(|state| state.get() == DirectoryConfirmation::Delivered);
                (result, delivered)
            },
        )
        .await
}

/// Interrupt one foreground archive initializer before its conditional create.
#[allow(dead_code)]
pub async fn deny_archive_creation<T>(
    suffix: &'static str,
    work: impl std::future::Future<Output = T>,
) -> (T, bool) {
    DENIED_ARCHIVE_CREATION
        .scope((suffix, std::cell::Cell::new(false)), async {
            let result = work.await;
            let delivered = DENIED_ARCHIVE_CREATION.with(|(_, delivered)| delivered.get());
            (result, delivered)
        })
        .await
}

// Keep a lost observation on one foreground client's store, without delaying
// background trust refresh or the controller's independent catalog client.
pub async fn gate_store_read<T>(
    store: &Store,
    suffix: String,
    gate: std::sync::Arc<RegistryGate>,
    work: impl std::future::Future<Output = T>,
) -> T {
    GATED_STORE_READ
        .scope((store.gate_identity.clone(), suffix, gate), work)
        .await
}

// Keep a read fault local to one verifier; running nodes still see the store.
#[allow(dead_code)]
pub async fn missing_read<T>(path: String, work: impl std::future::Future<Output = T>) -> T {
    MISSING_READ.scope(path, work).await
}

// Scope a stalled read to one routing waiter; unrelated metadata continues.
#[allow(dead_code)]
pub async fn gate_read<T>(
    path: String,
    gate: std::sync::Arc<RegistryGate>,
    work: impl std::future::Future<Output = T>,
) -> T {
    GATED_READ.scope((path, gate), work).await
}

// Count exact object reads on this foreground task.
#[allow(dead_code)]
pub async fn count_reads<T>(
    work: impl std::future::Future<Output = T>,
) -> (T, std::collections::BTreeMap<String, usize>) {
    READ_COUNTS
        .scope(Default::default(), async {
            let result = work.await;
            let counts = READ_COUNTS.with(|counts| counts.take());
            (result, counts)
        })
        .await
}

// This test-only external store runs outside the node execution boundary.
// Its transport delay must remain observable while the node's work is idle.
#[allow(clippy::disallowed_methods)]
async fn slow_confirmation_chunk() {
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
}

/// One precisely controlled registry write, before CAS or after it committed.
#[derive(Debug, Default)]
pub struct RegistryGate {
    pub armed: AtomicBool,
    pub entered: tokio::sync::Notify,
    pub resume: tokio::sync::Notify,
}

impl RegistryGate {
    async fn pause(&self) {
        if self.armed.swap(false, Ordering::AcqRel) {
            self.entered.notify_one();
            self.resume.notified().await;
        }
    }
}

/// Park actual backend reads for one namespace while an SDK metadata owner is
/// observed. This does not replace bytes, routing, admission or quorum proofs.
#[derive(Debug)]
pub struct NamespaceReadGate {
    namespace: String,
    pending: AtomicBool,
    pub entered: AtomicUsize,
    resume: tokio::sync::Notify,
}

/// Hold admitted archive PUTs without changing conditional-write semantics.
/// Release wakes every waiter, including work whose response was cancelled.
#[derive(Debug, Default)]
pub struct ArchiveWriteGate {
    blocked: AtomicBool,
    pub entered: tokio::sync::Notify,
    resumed: tokio::sync::Notify,
}

impl ArchiveWriteGate {
    pub fn arm(&self) {
        self.blocked.store(true, Ordering::Release);
    }

    pub fn release(&self) {
        self.blocked.store(false, Ordering::Release);
        self.resumed.notify_waiters();
    }

    async fn pause(&self) {
        if !self.blocked.load(Ordering::Acquire) {
            return;
        }
        loop {
            let resumed = self.resumed.notified();
            tokio::pin!(resumed);
            resumed.as_mut().enable();
            if !self.blocked.load(Ordering::Acquire) {
                return;
            }
            self.entered.notify_one();
            resumed.await;
        }
    }
}

impl NamespaceReadGate {
    pub fn new(namespace: String) -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self {
            namespace,
            pending: AtomicBool::new(true),
            entered: AtomicUsize::new(0),
            resume: tokio::sync::Notify::new(),
        })
    }

    pub fn release(&self) {
        self.pending.store(false, Ordering::Release);
        self.resume.notify_waiters();
    }

    async fn wait(&self) {
        self.entered.fetch_add(1, Ordering::AcqRel);
        loop {
            let resumed = self.resume.notified();
            tokio::pin!(resumed);
            resumed.as_mut().enable();
            if !self.pending.load(Ordering::Acquire) {
                return;
            }
            resumed.await;
        }
    }
}

// Number each PUT before dispatch. A sample waits for its own exact-version
// receipt GETs, even when other services keep issuing PUTs throughout the cut.
// Missing versions and cancelled operations must stay pending.
#[derive(Debug, Default)]
pub struct AvailabilityTraffic {
    pub writes: usize,
    pub reads: usize,
    pub history: usize,
    pending: std::collections::BTreeSet<usize>,
    versions: std::collections::HashMap<Path, PendingReceipt>,
    pub cut: AvailabilityCut,
}

#[derive(Debug)]
struct PendingReceipt {
    version: String,
    write: usize,
    prior_reads: usize,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct AvailabilityCut {
    pub writes: usize,
    pub reads: usize,
    pub history: usize,
    pub late_receipts: usize,
}

impl AvailabilityCut {
    // The previous cut's late receipts already belong to its PUTs. Every
    // other read stays in its dispatch window, including retries.
    pub fn paired_reads_since(self, before: Self) -> usize {
        self.reads - before.reads - before.late_receipts + self.late_receipts
    }
}

impl AvailabilityTraffic {
    // One serial sampler per store. Keep the raw dispatch counters intact.
    pub fn begin_cut(&mut self) {
        self.cut = AvailabilityCut {
            writes: self.writes,
            reads: self.reads,
            history: self.history,
            late_receipts: 0,
        };
    }

    pub fn begin_write(&mut self, individual: bool) -> usize {
        self.writes += 1;
        if individual {
            self.pending.insert(self.writes);
        }
        self.writes
    }

    pub fn pending_through(&self, writes: usize) -> usize {
        self.pending.range(..=writes).count()
    }

    pub fn written(&mut self, write: usize, path: &Path, version: Option<&str>) {
        if let Some(version) = version.filter(|v| !v.is_empty() && *v != "null") {
            self.versions.insert(
                path.clone(),
                PendingReceipt {
                    version: version.to_owned(),
                    write,
                    prior_reads: self.reads,
                },
            );
        }
    }

    pub fn begin_read(&mut self, historical: bool) -> usize {
        self.reads += 1;
        self.history += usize::from(historical);
        self.reads
    }

    pub fn fetched(&mut self, read: usize, path: &Path, version: Option<&str>) {
        let Some(receipt) = self.versions.get(path) else {
            return;
        };
        if read > receipt.prior_reads && Some(receipt.version.as_str()) == version {
            // Charge only the first matching current GET to its PUT, even
            // when dispatched just after the cut. Never move unrelated reads.
            if receipt.write <= self.cut.writes && read > self.cut.reads {
                self.cut.late_receipts += 1;
            }
            self.pending.remove(&receipt.write);
            self.versions.remove(path);
        }
    }
}

#[derive(Debug, Default)]
pub struct Store {
    pub binding_namespace_reads: std::sync::Mutex<Option<std::sync::Arc<NamespaceReadGate>>>,
    external: Option<std::sync::Arc<dyn ObjectStore>>,
    pub availability_store: Option<std::sync::Arc<dyn ObjectStore>>,
    pub availability: std::sync::Mutex<AvailabilityTraffic>,
    pub lose_batch_reply: AtomicBool,
    gate_identity: std::sync::Arc<()>,
    pub deny_routing_metadata_reads: AtomicBool,
    pub denied_routing_metadata_reads: AtomicUsize,
    pub group_payload_reads: AtomicUsize,
    pub cell_payload_put_calls: AtomicUsize,
    pub cell_payload_put_bytes: AtomicUsize,
    pub cell_payload_get_calls: AtomicUsize,
    pub cell_payload_chunk_bytes: AtomicUsize,
    pub observe_cell_payloads: AtomicBool,
    pub observe_group_archive_io: AtomicBool,
    pub deny_cell_payload_reads: AtomicBool,
    pub denied_cell_payload_reads: AtomicUsize,
    pub denied_group_payload_reads: AtomicUsize,
    pub deny_group_payload_reads: AtomicBool,
    pub denied_prefix: std::sync::Mutex<Option<Path>>,
    pub denied_prefix_reads: AtomicUsize,
    pub deny_group_archive_writes: AtomicBool,
    pub deny_sandbox_parent_writes: AtomicBool,
    pub sandbox_parent_archive_prefix: std::sync::Mutex<Option<Path>>,
    pub denied_sandbox_parent_writes: AtomicUsize,
    pub group_archive_writes: ArchiveWriteGate,
    pub denied_group_archive_writes: AtomicUsize,
    pub group_archive_puts_hang: AtomicBool,
    pub group_archive_puts_entered: AtomicUsize,
    pub group_archive_puts_resume: tokio::sync::Notify,
    pub deny_registry_writes: std::sync::Arc<AtomicBool>,
    pub denied_registry_writes: AtomicUsize,
    pub registry_denial_on_payload_refusal: std::sync::Mutex<Option<std::sync::Arc<AtomicBool>>>,
    pub range_before: RegistryGate,
    pub range_tree_change: std::sync::Arc<RegistryGate>,
    range_tree_before: std::sync::Mutex<Option<serde_json::Value>>,
    pub routing_read_after: std::sync::Mutex<Option<(Path, std::sync::Arc<RegistryGate>)>>,
    pub range_genesis_after: RegistryGate,
    pub first_group_birth_after: RegistryGate,
    pub range_head_reads: AtomicUsize,
    pub range_page_reads: AtomicUsize,
    pub range_page_puts: AtomicUsize,
    pub fail_closure_after: AtomicBool,
    pub fail_fleet_before: AtomicBool,
    pub fail_fleet_after: AtomicBool,
    pub fail_fleet_confirmation: AtomicBool,
    // Take ownership of an entered heartbeat so a test can deliver the real
    // conditional write after the publishing process has been cancelled.
    pub capture_heartbeat: AtomicBool,
    pub pending_heartbeat: std::sync::Mutex<Option<(Path, PutPayload, PutOptions)>>,
    pub fail_recovery_record_confirmation: AtomicBool,
    fail_recovery_record_read: AtomicBool,
    pub fail_fleet_read: AtomicBool,
    // Background trust refresh must not steal the mutator's confirmation loss.
    fleet_confirmation_task: std::sync::Mutex<Option<tokio::task::Id>>,
    /// Lose the read that confirms the next directory CAS, in the task that made
    /// it. Use this where a request crosses tasks, such as an operator server.
    pub fail_directory_confirmation: AtomicBool,
    directory_confirmation_task: std::sync::Mutex<Option<tokio::task::Id>>,
    pub lost_directory_confirmations: AtomicUsize,
    pub hold_next_fleet_cas: AtomicBool,
    pub fleet_cas_hang: AtomicBool,
    pub fleet_cas_waiting: AtomicBool,
    pub fleet_cas_resume: tokio::sync::Notify,
    pub hold_next_fleet_read: AtomicBool,
    pub hold_fleet_reads: AtomicBool,
    pub fleet_read_hang: AtomicBool,
    pub fleet_head_reads: AtomicUsize,
    pub active_fleet_reads: AtomicUsize,
    pub fleet_read_resume: tokio::sync::Notify,
    pub registry_before: RegistryGate,
    pub registry_after: RegistryGate,
    pub group_archive_read: RegistryGate,
    pub router_birth_read: RegistryGate,
    pub fail_registry_before: AtomicBool,
    pub fail_registry_after: AtomicBool,
    pub registry_writes: AtomicUsize,
    /// Hold one exact ordinal initial-member claim while the host initializes.
    pub hold_nth_claim: AtomicUsize,
    pub claim_hang: AtomicBool,
    pub claim_waiting: tokio::sync::Notify,
    pub claim_resume: tokio::sync::Notify,
    pub inner: object_store::memory::InMemory,
    pub fail_before: AtomicBool,
    pub fail_after: AtomicBool,
    pub fail_read: AtomicBool,
    pub fail_confirmation: AtomicBool,
    pub hold_next_birth: AtomicBool,
    pub hold_birth_confirmation: AtomicBool,
    pub birth_confirmation_pending: AtomicBool,
    pub birth_hang: AtomicBool,
    pub birth_waiting: AtomicBool,
    pub birth_resume: tokio::sync::Notify,
    pub fail_birth_after: AtomicBool,
    pub fail_birth_confirmation: AtomicBool,
    pub fail_birth_read: AtomicBool,
    pub fail_head_before: AtomicBool,
    pub fail_head_after: AtomicBool,
    pub fail_bundle_after: AtomicBool,
    pub fail_head_confirmation: AtomicBool,
    pub fail_join_claim_before: AtomicBool,
    pub fail_join_claim_after: AtomicBool,
    pub fail_join_claim_confirmation: AtomicBool,
    pub fail_join_claim_read: AtomicBool,
    pub archive_unavailable: AtomicBool,
    pub dependency_unavailable: AtomicBool,
    pub archive_hang: AtomicBool,
    pub archive_resume: tokio::sync::Notify,
    pub archive_attempts: AtomicUsize,
    pub archive_heads_hang: AtomicBool,
    pub archive_heads_waiting: AtomicUsize,
    pub archive_heads_resume: tokio::sync::Notify,
    pub archive_payload_reads: AtomicUsize,
    pub snapshot_part_reads: AtomicUsize,
    pub snapshot_part_puts: AtomicUsize,
    pub root_extent_reads: AtomicUsize,
    pub root_extent_hits: AtomicUsize,
    pub root_extent_puts: AtomicUsize,
    pub fail_root_confirmation: AtomicBool,
    root_confirmation_failure: std::sync::Mutex<Option<Path>>,
    pub root_extent_ready: AtomicUsize,
    pub hold_root_extents_after: AtomicUsize,
    pub fail_root_extent: AtomicUsize,
    pub root_extents_resume: tokio::sync::Notify,
    pub hold_part_confirmations: AtomicBool,
    pub slow_part_confirmations: std::sync::Arc<AtomicBool>,
    pub fail_first_part_after_window_enters: AtomicBool,
    pub active_part_confirmations: AtomicUsize,
    pub peak_part_confirmations: AtomicUsize,
    pub part_confirmations_resume: tokio::sync::Notify,
    pub hold_next_publication_release: AtomicBool,
    pub publication_release_waiting: AtomicBool,
    pub publication_release_resume: tokio::sync::Notify,
    pub corrupt_scratch_after_part_read: std::sync::Mutex<Option<std::sync::Arc<AtomicBool>>>,
    pub hold_archive_payloads: AtomicBool,
    pub active_payload_reads: AtomicUsize,
    pub held_payload_reads: AtomicUsize,
    pub peak_payload_reads: AtomicUsize,
    pub payload_window_resume: tokio::sync::Notify,
    pub payload_size_delta: AtomicUsize,
    pub payload_chunks: std::sync::Arc<AtomicUsize>,
    pub refuse_archive_payload_reads: AtomicBool,
    pub refused_archive_payload_reads: AtomicUsize,
    pub hold_next_payload: AtomicBool,
    pub payload_hang: AtomicBool,
    pub payload_waiting: AtomicBool,
    pub payload_resume: tokio::sync::Notify,
    pub held_payload_path: std::sync::Mutex<Option<Path>>,
    pub hold_archive_head_until_payload: std::sync::Mutex<Option<String>>,
    pub non_create: AtomicUsize,
    pub birth_inventory_cas: AtomicUsize,
    pub hold_next_birth_inventory_cas: AtomicBool,
    pub birth_inventory_cas_hang: AtomicBool,
    pub birth_inventory_cas_waiting: AtomicBool,
    pub birth_inventory_cas_resume: tokio::sync::Notify,
    pub fail_birth_inventory_after: AtomicBool,
    pub fail_birth_inventory_confirmation: AtomicBool,
    pub fail_birth_inventory_read: AtomicBool,
    pub reject_listing: AtomicBool,
    pub listing_calls: AtomicUsize,
    pub hold_next_view: AtomicBool,
    pub view_hang: AtomicBool,
    pub view_waiting: AtomicBool,
    pub view_resume: tokio::sync::Notify,
    pub fail_directory_reads: AtomicBool,
    pub group_head_read: RegistryGate,
    pub hold_group_head_reads: AtomicBool,
    pub active_group_head_reads: AtomicUsize,
    pub group_head_reads_resume: tokio::sync::Notify,
    pub hold_view_reads: AtomicBool,
    pub view_reads: AtomicUsize,
    pub observed_views: std::sync::Mutex<Option<std::collections::BTreeSet<String>>>,
    pub active_view_reads: AtomicUsize,
    pub view_reads_resume: tokio::sync::Notify,
}

impl std::fmt::Display for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "catalog fault store")
    }
}

fn failure() -> object_store::Error {
    object_store::Error::Generic {
        store: "catalog-test",
        source: Box::new(std::io::Error::other("lost store response")),
    }
}

// Only chooses a physical fault cut in the test adapter. Production readers
// still validate the complete marker, record checksum and directory binding.
fn range_tree(bytes: &[u8]) -> Option<serde_json::Value> {
    let size = u32::from_be_bytes(bytes.get(9..13)?.try_into().ok()?) as usize;
    if bytes.len() != size.checked_add(45)? {
        return None;
    }
    let value: serde_json::Value = serde_json::from_slice(bytes.get(13..13 + size)?).ok()?;
    value.get("tree").cloned()
}

struct BirthWaiting<'a>(&'a AtomicBool);

impl Drop for BirthWaiting<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl Store {
    /// Hold the next real directory CAS that changes the selected range tree.
    /// Phase-only journal writes retain that tree and cannot consume this cut.
    #[allow(dead_code)]
    pub async fn gate_range_tree_change(&self, head: &Path) -> object_store::Result<()> {
        let bytes = self.backend().get(head).await?.bytes().await?;
        let tree = range_tree(&bytes).ok_or_else(failure)?;
        *self.range_tree_before.lock().unwrap() = Some(tree);
        self.range_tree_change.armed.store(true, Ordering::Release);
        Ok(())
    }

    pub fn around(store: std::sync::Arc<dyn ObjectStore>) -> Self {
        Self {
            external: Some(store),
            ..Default::default()
        }
    }

    fn backend(&self) -> &dyn ObjectStore {
        self.external.as_deref().unwrap_or(&self.inner)
    }

    async fn wait_birth(&self) {
        self.birth_waiting.store(true, Ordering::Release);
        let _waiting = BirthWaiting(&self.birth_waiting);
        loop {
            let resumed = self.birth_resume.notified();
            tokio::pin!(resumed);
            resumed.as_mut().enable();
            if !self.birth_hang.load(Ordering::Acquire) {
                break;
            }
            resumed.await;
        }
    }

    // Shared with targets that do not arm the payload gate.
    #[allow(dead_code)]
    pub fn release_payload(&self) {
        self.hold_next_payload.store(false, Ordering::Release);
        self.payload_hang.store(false, Ordering::Release);
        self.payload_resume.notify_waiters();
    }

    async fn archive_fault(&self, path: &Path) -> object_store::Result<()> {
        if path.as_ref().contains("/archives/") {
            self.archive_attempts.fetch_add(1, Ordering::AcqRel);
            loop {
                let resumed = self.archive_resume.notified();
                tokio::pin!(resumed);
                resumed.as_mut().enable();
                if !self.archive_hang.load(Ordering::Acquire) {
                    break;
                }
                resumed.await;
            }
            if self.archive_unavailable.load(Ordering::Acquire) {
                return Err(failure());
            }
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl ObjectStore for Store {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        if path.as_ref().contains("/fleet/availability-batches/")
            || path.as_ref().contains("/fleet/availability/")
        {
            let individual =
                self.availability_store.is_some() && path.as_ref().contains("/fleet/availability/");
            let write = self.availability.lock().unwrap().begin_write(individual);
            if let Some(store) = &self.availability_store {
                let put = store.put_opts(path, payload, options).await?;
                if individual {
                    self.availability
                        .lock()
                        .unwrap()
                        .written(write, path, put.version.as_deref());
                }
                if self.lose_batch_reply.swap(false, Ordering::AcqRel) {
                    return Err(failure());
                }
                return Ok(put);
            }
        }
        if (path.as_ref().contains("/fleet/availability/")
            || path.as_ref().contains("/fleet/availability-batches/"))
            && self.capture_heartbeat.swap(false, Ordering::AcqRel)
        {
            *self.pending_heartbeat.lock().unwrap() = Some((path.clone(), payload, options));
            return std::future::pending().await;
        }
        if path.as_ref().contains("/fleet/objects/") {
            if let Ok(gate) = FLEET_PAGE_WRITES.try_with(Clone::clone) {
                gate.wait().await;
            }
        }
        if path.as_ref().contains("/cell-group-archives/")
            && self.group_archive_puts_hang.load(Ordering::Acquire)
        {
            self.group_archive_puts_entered
                .fetch_add(1, Ordering::AcqRel);
            loop {
                let resumed = self.group_archive_puts_resume.notified();
                tokio::pin!(resumed);
                resumed.as_mut().enable();
                if !self.group_archive_puts_hang.load(Ordering::Acquire) {
                    break;
                }
                resumed.await;
            }
        }
        // Match the configured parent group's archive keys, not SQLite bytes.
        // An extent delta need not repeat the parent's unchanged scope record.
        // Child archives stay available even when their payload names a parent.
        if self.deny_sandbox_parent_writes.load(Ordering::Acquire)
            && self
                .sandbox_parent_archive_prefix
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|prefix| path.prefix_match(prefix).is_some())
        {
            self.denied_sandbox_parent_writes
                .fetch_add(1, Ordering::AcqRel);
            return Err(failure());
        }
        let mut observation = StoreObservation::start(self, path, "put");
        if let Some(observation) = &mut observation {
            observation.bytes = payload.iter().map(|bytes| bytes.len()).sum();
        }
        if path.as_ref().contains("/cell-payloads-1/")
            && !path.as_ref().contains("/cell-payloads-1/ownership/")
        {
            self.cell_payload_put_calls.fetch_add(1, Ordering::AcqRel);
            self.cell_payload_put_bytes.fetch_add(
                payload.iter().map(|bytes| bytes.len()).sum::<usize>(),
                Ordering::AcqRel,
            );
        }
        if matches!(options.mode, PutMode::Create)
            && path.as_ref().contains("/cell-group-archives/")
            && DENIED_ARCHIVE_CREATION
                .try_with(|(suffix, delivered)| {
                    path.as_ref().ends_with(suffix) && {
                        delivered.set(true);
                        true
                    }
                })
                .unwrap_or(false)
        {
            return Err(failure());
        }
        if path.as_ref().contains("/cell-groups/ranges/") {
            self.range_page_puts.fetch_add(1, Ordering::AcqRel);
        }
        let directory_cas = path.as_ref().ends_with("/cell-groups/head")
            && matches!(options.mode, PutMode::Update(_));
        if directory_cas {
            self.range_before.pause().await;
            if self.range_tree_change.armed.load(Ordering::Acquire) {
                let bytes: Vec<_> = payload
                    .iter()
                    .flat_map(|part| part.iter().copied())
                    .collect();
                let changed = range_tree(&bytes).is_some_and(|next| {
                    self.range_tree_before
                        .lock()
                        .unwrap()
                        .as_ref()
                        .is_some_and(|old| old != &next)
                });
                if changed {
                    self.range_tree_change.pause().await;
                }
            }
        }
        if path.as_ref().contains("/root-extents/") {
            self.root_extent_puts.fetch_add(1, Ordering::AcqRel);
        }
        if path.as_ref().contains("/snapshot-parts/") {
            self.snapshot_part_puts.fetch_add(1, Ordering::AcqRel);
        }
        let release = b"\"released\":true";
        if path.filename() == Some("publication")
            && payload
                .iter()
                .any(|bytes| bytes.windows(release.len()).any(|part| part == release))
            && self
                .hold_next_publication_release
                .swap(false, Ordering::AcqRel)
        {
            self.publication_release_waiting
                .store(true, Ordering::Release);
            loop {
                let resumed = self.publication_release_resume.notified();
                tokio::pin!(resumed);
                resumed.as_mut().enable();
                if !self.publication_release_waiting.load(Ordering::Acquire) {
                    break;
                }
                resumed.await;
            }
        }
        if path.as_ref().contains("/dependencies/")
            && self.dependency_unavailable.load(Ordering::Acquire)
        {
            return Err(failure());
        }
        tokio::task::yield_now().await;
        if path.filename() == Some("birth") && self.hold_next_birth.swap(false, Ordering::AcqRel) {
            self.wait_birth().await;
        }
        if path.as_ref().contains("/claims/")
            && self
                .hold_nth_claim
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |remaining| {
                    remaining.checked_sub(1)
                })
                .is_ok_and(|remaining| remaining == 1)
        {
            self.claim_waiting.notify_one();
            loop {
                let resumed = self.claim_resume.notified();
                tokio::pin!(resumed);
                resumed.as_mut().enable();
                if !self.claim_hang.load(Ordering::Acquire) {
                    break;
                }
                resumed.await;
            }
        }
        if path.filename() == Some("view") && self.hold_next_view.swap(false, Ordering::AcqRel) {
            self.view_waiting.store(true, Ordering::Release);
            loop {
                let resumed = self.view_resume.notified();
                tokio::pin!(resumed);
                resumed.as_mut().enable();
                if !self.view_hang.load(Ordering::Acquire) {
                    break;
                }
                resumed.await;
            }
            self.view_waiting.store(false, Ordering::Release);
        }
        self.archive_fault(path).await?;
        if !matches!(options.mode, PutMode::Create) {
            self.non_create.fetch_add(1, Ordering::AcqRel);
        }
        let inventory_cas =
            path.as_ref().ends_with("/births/head") && matches!(options.mode, PutMode::Update(_));
        if inventory_cas {
            self.birth_inventory_cas.fetch_add(1, Ordering::AcqRel);
            if self
                .hold_next_birth_inventory_cas
                .swap(false, Ordering::AcqRel)
            {
                self.birth_inventory_cas_waiting
                    .store(true, Ordering::Release);
                let _waiting = BirthWaiting(&self.birth_inventory_cas_waiting);
                loop {
                    let resumed = self.birth_inventory_cas_resume.notified();
                    tokio::pin!(resumed);
                    resumed.as_mut().enable();
                    if !self.birth_inventory_cas_hang.load(Ordering::Acquire) {
                        break;
                    }
                    resumed.await;
                }
            }
        }
        let registry = path.filename() == Some("registry") && path.as_ref().contains("/retained/");
        if registry {
            self.registry_writes.fetch_add(1, Ordering::AcqRel);
            self.registry_before.pause().await;
            if self.fail_registry_before.swap(false, Ordering::AcqRel) {
                return Err(failure());
            }
        }
        if path.as_ref().contains("/cell-group-archives/") {
            self.group_archive_writes.pause().await;
            if self.deny_group_archive_writes.load(Ordering::Acquire) {
                self.denied_group_archive_writes
                    .fetch_add(1, Ordering::AcqRel);
                return Err(failure());
            }
        }
        if path.as_ref().contains("/cell-group-archives/")
            && path.as_ref().ends_with("/ownership/registry")
            && self.deny_registry_writes.load(Ordering::Acquire)
        {
            self.denied_registry_writes.fetch_add(1, Ordering::AcqRel);
            return Err(failure());
        }
        if self.fail_before.swap(false, Ordering::AcqRel) {
            return Err(failure());
        }
        let joining_claim = path.as_ref().ends_with("/claims/0000000000000004");
        if joining_claim && self.fail_join_claim_before.swap(false, Ordering::AcqRel) {
            return Err(failure());
        }
        if path.filename() == Some("head") && self.fail_head_before.swap(false, Ordering::AcqRel) {
            return Err(failure());
        }
        if path.as_ref().ends_with("/fleet/head")
            && matches!(options.mode, PutMode::Update(_))
            && self.hold_next_fleet_cas.swap(false, Ordering::AcqRel)
        {
            self.fleet_cas_waiting.store(true, Ordering::Release);
            let _waiting = BirthWaiting(&self.fleet_cas_waiting);
            loop {
                let resumed = self.fleet_cas_resume.notified();
                tokio::pin!(resumed);
                resumed.as_mut().enable();
                if !self.fleet_cas_hang.load(Ordering::Acquire) {
                    break;
                }
                resumed.await;
            }
        }
        let fleet_cas =
            path.as_ref().ends_with("/fleet/head") && matches!(options.mode, PutMode::Update(_));
        if fleet_cas && self.fail_fleet_before.swap(false, Ordering::AcqRel) {
            return Err(failure());
        }
        let range_genesis =
            path.as_ref().ends_with("/cell-groups/head") && matches!(options.mode, PutMode::Create);
        let group_birth = path.as_ref().contains("/cell-groups/births/")
            && matches!(options.mode, PutMode::Create);
        let result = self.backend().put_opts(path, payload, options).await;
        if let Some(observation) = &mut observation {
            observation.outcome = if result.is_ok() { "complete" } else { "error" };
        }
        drop(observation);
        let result = result?;
        if directory_cas {
            let _ = DIRECTORY_CONFIRMATION.try_with(|state| {
                if state.get() == DirectoryConfirmation::WaitingForWrite {
                    state.set(DirectoryConfirmation::WaitingForRead);
                }
            });
            if self
                .fail_directory_confirmation
                .swap(false, Ordering::AcqRel)
            {
                *self.directory_confirmation_task.lock().unwrap() = tokio::task::try_id();
            }
        }
        if group_birth {
            self.first_group_birth_after.pause().await;
            if GROUP_BIRTH_CONFIRMATION
                .try_with(|state| {
                    if state.get() != DirectoryConfirmation::WaitingForWrite {
                        return false;
                    }
                    state.set(DirectoryConfirmation::WaitingForRead);
                    true
                })
                .unwrap_or(false)
            {
                return Err(failure());
            }
        }
        if range_genesis {
            self.range_genesis_after.pause().await;
        }
        if path.as_ref().contains("/closures/")
            && self.fail_closure_after.swap(false, Ordering::AcqRel)
        {
            return Err(failure());
        }
        if is_managed_recovery_record(path)
            && self
                .fail_recovery_record_confirmation
                .swap(false, Ordering::AcqRel)
        {
            self.fail_recovery_record_read
                .store(true, Ordering::Release);
            return Err(failure());
        }
        if fleet_cas && self.fail_fleet_confirmation.swap(false, Ordering::AcqRel) {
            *self.fleet_confirmation_task.lock().unwrap() = tokio::task::try_id();
            self.fail_fleet_read.store(true, Ordering::Release);
            return Err(failure());
        }
        if fleet_cas && self.fail_fleet_after.swap(false, Ordering::AcqRel) {
            return Err(failure());
        }
        if inventory_cas
            && self
                .fail_birth_inventory_confirmation
                .swap(false, Ordering::AcqRel)
        {
            self.fail_birth_inventory_read
                .store(true, Ordering::Release);
            return Err(failure());
        }
        if inventory_cas
            && self
                .fail_birth_inventory_after
                .swap(false, Ordering::AcqRel)
        {
            return Err(failure());
        }
        if registry {
            self.registry_after.pause().await;
            if self.fail_registry_after.swap(false, Ordering::AcqRel) {
                return Err(failure());
            }
        }
        if path.as_ref().contains("/root-extents/")
            && self.fail_root_confirmation.swap(false, Ordering::AcqRel)
        {
            // Bind this failure to the successful write's exact read-back;
            // another concurrent absence probe must not consume it.
            *self.root_confirmation_failure.lock().unwrap() = Some(path.clone());
        }
        if path.as_ref().contains("/archives/bundles/")
            && self.fail_bundle_after.swap(false, Ordering::AcqRel)
        {
            return Err(failure());
        }
        if joining_claim
            && self
                .fail_join_claim_confirmation
                .swap(false, Ordering::AcqRel)
        {
            self.fail_join_claim_read.store(true, Ordering::Release);
        }
        if joining_claim && self.fail_join_claim_after.swap(false, Ordering::AcqRel) {
            return Err(failure());
        }

        if path.filename() == Some("birth") {
            if self.fail_birth_confirmation.swap(false, Ordering::AcqRel) {
                self.fail_birth_read.store(true, Ordering::Release);
                return Err(failure());
            }
            if self.fail_birth_after.swap(false, Ordering::AcqRel) {
                return Err(failure());
            }
            if self.hold_birth_confirmation.swap(false, Ordering::AcqRel) {
                self.birth_confirmation_pending
                    .store(true, Ordering::Release);
            }
        }
        let head = path.filename() == Some("head");
        if head && path.as_ref().contains("/archives/") {
            self.archive_heads_waiting.fetch_add(1, Ordering::AcqRel);
            loop {
                let resumed = self.archive_heads_resume.notified();
                tokio::pin!(resumed);
                resumed.as_mut().enable();
                if !self.archive_heads_hang.load(Ordering::Acquire) {
                    break;
                }
                resumed.await;
            }
        }
        if head && self.fail_head_confirmation.swap(false, Ordering::AcqRel) {
            self.fail_read.store(true, Ordering::Release);
        }
        if head && self.fail_head_after.swap(false, Ordering::AcqRel) {
            return Err(failure());
        }
        if self.fail_confirmation.swap(false, Ordering::AcqRel) {
            self.fail_read.store(true, Ordering::Release);
        }
        if self.fail_after.swap(false, Ordering::AcqRel) {
            return Err(failure());
        }
        Ok(result)
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.backend().put_multipart_opts(path, options).await
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        if path.as_ref().ends_with("/fleet/head") {
            self.fleet_head_reads.fetch_add(1, Ordering::AcqRel);
        }
        if path.as_ref().ends_with("/cell-groups/head") {
            self.range_head_reads.fetch_add(1, Ordering::AcqRel);
        }
        if path.as_ref().contains("/cell-groups/ranges/") {
            self.range_page_reads.fetch_add(1, Ordering::AcqRel);
        }
        let mut observation = StoreObservation::start(self, path, "get");
        if path.as_ref().ends_with("/cell-groups/head") {
            self.group_head_read.pause().await;
        }
        let gate = self.binding_namespace_reads.lock().unwrap().clone();
        if let Some(gate) = gate.filter(|gate| path.as_ref().contains(&gate.namespace)) {
            gate.wait().await;
        }
        if path.as_ref().contains("/cell-payloads-1/")
            && !path.as_ref().contains("/cell-payloads-1/ownership/")
        {
            self.cell_payload_get_calls.fetch_add(1, Ordering::AcqRel);
            if self.deny_cell_payload_reads.load(Ordering::Acquire) {
                self.denied_cell_payload_reads
                    .fetch_add(1, Ordering::AcqRel);
                return Err(failure());
            }
        }
        if self.deny_routing_metadata_reads.load(Ordering::Acquire)
            && (path.as_ref().contains("/cell-groups/")
                || path.as_ref().contains("/fleet/")
                || (path.as_ref().contains("/raft/") && path.as_ref().contains("/nodes/")))
        {
            self.denied_routing_metadata_reads
                .fetch_add(1, Ordering::AcqRel);
            return Err(failure());
        }
        if path.as_ref().contains("/cell-groups/births/")
            && GROUP_BIRTH_CONFIRMATION
                .try_with(|state| {
                    if state.get() != DirectoryConfirmation::WaitingForRead {
                        return false;
                    }
                    state.set(DirectoryConfirmation::Delivered);
                    true
                })
                .unwrap_or(false)
        {
            return Err(failure());
        }
        if path.as_ref().contains("/cell-groups/births/") {
            self.router_birth_read.pause().await;
        }
        let denied = self
            .denied_prefix
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|prefix| path.prefix_match(prefix).is_some());
        if denied {
            self.denied_prefix_reads.fetch_add(1, Ordering::AcqRel);
            return Err(failure());
        }
        let gate = GATED_STORE_READ
            .try_with(|(identity, suffix, gate)| {
                (std::sync::Arc::ptr_eq(identity, &self.gate_identity)
                    && path.as_ref().ends_with(suffix))
                .then(|| gate.clone())
            })
            .ok()
            .flatten();
        if let Some(gate) = gate {
            gate.pause().await;
        }
        if path.as_ref().contains("/cell-group-archives/") && path.as_ref().contains("/chunks/") {
            self.group_payload_reads.fetch_add(1, Ordering::AcqRel);
            if self.deny_group_payload_reads.load(Ordering::Acquire) {
                self.denied_group_payload_reads
                    .fetch_add(1, Ordering::AcqRel);
                if let Some(denial) = self
                    .registry_denial_on_payload_refusal
                    .lock()
                    .unwrap()
                    .as_ref()
                {
                    denial.store(true, Ordering::Release);
                }
                return Err(failure());
            }
        }
        if path.as_ref().contains("/cell-group-archives/") {
            // Name the read an armed gate holds: CI keeps only this output.
            if self.group_archive_read.armed.load(Ordering::Acquire) {
                eprintln!("group archive read at the armed gate: {path}");
            }
            self.group_archive_read.pause().await;
        }
        let _ = READ_COUNTS.try_with(|counts| {
            *counts.borrow_mut().entry(path.to_string()).or_default() += 1;
        });
        if path.as_ref().contains("/fleet/availability-batches/")
            || path.as_ref().contains("/fleet/availability/")
        {
            let read = self
                .availability
                .lock()
                .unwrap()
                .begin_read(options.version.is_some());
            if let Some(store) = &self.availability_store {
                let current = !options.head
                    && options.version.is_none()
                    && path.as_ref().contains("/fleet/availability/");
                let result = store.get_opts(path, options).await?;
                if current {
                    self.availability.lock().unwrap().fetched(
                        read,
                        path,
                        result.meta.version.as_deref(),
                    );
                }
                return Ok(result);
            }
        }
        let gate = GATED_READ
            .try_with(|(key, gate)| (key == path.as_ref()).then(|| gate.clone()))
            .ok()
            .flatten();
        if let Some(gate) = gate {
            gate.pause().await;
        }
        if MISSING_READ
            .try_with(|missing| missing == path.as_ref())
            .unwrap_or(false)
        {
            return Err(object_store::Error::NotFound {
                path: path.to_string(),
                source: Box::new(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    "scoped missing object",
                )),
            });
        }
        if path.as_ref().ends_with("/cell-groups/head")
            && DIRECTORY_CONFIRMATION
                .try_with(|state| {
                    if state.get() != DirectoryConfirmation::WaitingForRead {
                        return false;
                    }
                    state.set(DirectoryConfirmation::Delivered);
                    true
                })
                .unwrap_or(false)
        {
            return Err(failure());
        }
        if path.as_ref().ends_with("/cell-groups/head") {
            let mut task = self.directory_confirmation_task.lock().unwrap();
            if task.is_some() && *task == tokio::task::try_id() {
                *task = None;
                self.lost_directory_confirmations
                    .fetch_add(1, Ordering::AcqRel);
                return Err(failure());
            }
        }
        if is_managed_recovery_record(path)
            && self.fail_recovery_record_read.swap(false, Ordering::AcqRel)
        {
            return Err(failure());
        }
        if path.as_ref().ends_with("/fleet/head")
            && *self.fleet_confirmation_task.lock().unwrap() == tokio::task::try_id()
            && self.fail_fleet_read.swap(false, Ordering::AcqRel)
        {
            return Err(failure());
        }
        tokio::task::yield_now().await;
        if path.as_ref().ends_with("/births/head")
            && self.fail_birth_inventory_read.swap(false, Ordering::AcqRel)
        {
            return Err(failure());
        }
        if path.as_ref().ends_with("/fleet/head")
            && (self.hold_fleet_reads.load(Ordering::Acquire)
                || self.hold_next_fleet_read.swap(false, Ordering::AcqRel))
        {
            struct Reading<'a>(&'a AtomicUsize);

            impl Drop for Reading<'_> {
                fn drop(&mut self) {
                    self.0.fetch_sub(1, Ordering::AcqRel);
                }
            }
            self.active_fleet_reads.fetch_add(1, Ordering::AcqRel);
            let _reading = Reading(&self.active_fleet_reads);
            loop {
                let resumed = self.fleet_read_resume.notified();
                tokio::pin!(resumed);
                resumed.as_mut().enable();
                if !self.fleet_read_hang.load(Ordering::Acquire) {
                    break;
                }
                resumed.await;
            }
        }
        if path.filename() == Some("birth")
            && self
                .birth_confirmation_pending
                .swap(false, Ordering::AcqRel)
        {
            self.wait_birth().await;
        }
        if path.filename() == Some("birth") && self.fail_birth_read.swap(false, Ordering::AcqRel) {
            return Err(failure());
        }
        if matches!(path.filename(), Some("pin" | "view"))
            && self.fail_directory_reads.load(Ordering::Acquire)
        {
            return Err(failure());
        }
        if path.filename() == Some("head") {
            struct Reading<'a>(&'a AtomicUsize);

            impl Drop for Reading<'_> {
                fn drop(&mut self) {
                    self.0.fetch_sub(1, Ordering::AcqRel);
                }
            }
            self.active_group_head_reads.fetch_add(1, Ordering::AcqRel);
            let _reading = Reading(&self.active_group_head_reads);
            loop {
                let resumed = self.group_head_reads_resume.notified();
                tokio::pin!(resumed);
                resumed.as_mut().enable();
                if !self.hold_group_head_reads.load(Ordering::Acquire) {
                    break;
                }
                resumed.await;
            }
        }
        if path.filename() == Some("view") {
            self.view_reads.fetch_add(1, Ordering::AcqRel);
            if let Some(views) = self.observed_views.lock().unwrap().as_mut() {
                views.insert(path.to_string());
            }

            struct Reading<'a>(&'a AtomicUsize);

            impl Drop for Reading<'_> {
                fn drop(&mut self) {
                    self.0.fetch_sub(1, Ordering::AcqRel);
                }
            }
            self.active_view_reads.fetch_add(1, Ordering::AcqRel);
            let _reading = Reading(&self.active_view_reads);
            loop {
                let resumed = self.view_reads_resume.notified();
                tokio::pin!(resumed);
                resumed.as_mut().enable();
                if !self.hold_view_reads.load(Ordering::Acquire) {
                    break;
                }
                resumed.await;
            }
        }
        let wait_for_payload = {
            let mut selector = self
                .hold_archive_head_until_payload
                .lock()
                .map_err(|_| failure())?;
            if selector
                .as_ref()
                .is_some_and(|suffix| path.as_ref().ends_with(suffix))
            {
                selector.take();
                true
            } else {
                false
            }
        };
        if wait_for_payload {
            loop {
                let signaled = self.payload_resume.notified();
                tokio::pin!(signaled);
                signaled.as_mut().enable();
                if self.payload_waiting.load(Ordering::Acquire)
                    || !self.payload_hang.load(Ordering::Acquire)
                {
                    break;
                }
                signaled.await;
            }
        }
        self.archive_fault(path).await?;
        let root_extent = !options.head && path.as_ref().contains("/root-extents/");
        if root_extent {
            let ordinal = self.root_extent_reads.fetch_add(1, Ordering::AcqRel) + 1;
            loop {
                let resumed = self.root_extents_resume.notified();
                tokio::pin!(resumed);
                resumed.as_mut().enable();
                let after = self.hold_root_extents_after.load(Ordering::Acquire);
                if after == 0 || ordinal <= after {
                    break;
                }
                resumed.await;
            }
            self.root_extent_ready.fetch_add(1, Ordering::AcqRel);
            if ordinal == self.fail_root_extent.load(Ordering::Acquire) {
                return Err(failure());
            }
            let mut pending = self.root_confirmation_failure.lock().unwrap();
            if pending.as_ref() == Some(path) {
                pending.take();
                return Err(failure());
            }
        }
        if !options.head && path.as_ref().contains("/snapshot-parts/") {
            let ordinal = self.snapshot_part_reads.fetch_add(1, Ordering::AcqRel) + 1;

            struct Confirmation<'a>(&'a AtomicUsize);

            impl Drop for Confirmation<'_> {
                fn drop(&mut self) {
                    self.0.fetch_sub(1, Ordering::AcqRel);
                }
            }
            let active = self
                .active_part_confirmations
                .fetch_add(1, Ordering::AcqRel)
                + 1;
            self.peak_part_confirmations
                .fetch_max(active, Ordering::AcqRel);
            let _confirmation = Confirmation(&self.active_part_confirmations);
            if ordinal == 1
                && self
                    .fail_first_part_after_window_enters
                    .load(Ordering::Acquire)
            {
                while self.active_part_confirmations.load(Ordering::Acquire) < 2 {
                    tokio::task::yield_now().await;
                }
                self.fail_first_part_after_window_enters
                    .store(false, Ordering::Release);
                return Err(failure());
            }
            loop {
                let resumed = self.part_confirmations_resume.notified();
                tokio::pin!(resumed);
                resumed.as_mut().enable();
                if !self.hold_part_confirmations.load(Ordering::Acquire) {
                    break;
                }
                resumed.await;
            }
            let corrupt = self
                .corrupt_scratch_after_part_read
                .lock()
                .map_err(|_| failure())?
                .take();
            if let Some(corrupt) = corrupt {
                corrupt.store(true, Ordering::Release);
            }
        }
        let payload = path.as_ref().contains("/archives/")
            && [
                "/snapshots/",
                "/tails/",
                "/dependencies/",
                "/bundles/",
                "/root-extents/",
            ]
            .iter()
            .any(|part| path.as_ref().contains(part));

        struct PayloadRead<'a>(&'a AtomicUsize);

        impl Drop for PayloadRead<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::AcqRel);
            }
        }
        let _reading = payload.then(|| {
            let active = self.active_payload_reads.fetch_add(1, Ordering::AcqRel) + 1;
            self.peak_payload_reads.fetch_max(active, Ordering::AcqRel);
            PayloadRead(&self.active_payload_reads)
        });
        if payload {
            self.archive_payload_reads.fetch_add(1, Ordering::AcqRel);
            loop {
                let resumed = self.payload_window_resume.notified();
                tokio::pin!(resumed);
                resumed.as_mut().enable();
                if !self.hold_archive_payloads.load(Ordering::Acquire) {
                    break;
                }
                resumed.await;
            }
            if self.hold_next_payload.swap(false, Ordering::AcqRel) {
                self.held_payload_reads.fetch_add(1, Ordering::AcqRel);
                let _held = PayloadRead(&self.held_payload_reads);
                *self.held_payload_path.lock().map_err(|_| failure())? = Some(path.clone());
                self.payload_waiting.store(true, Ordering::Release);
                self.payload_resume.notify_waiters();
                loop {
                    let resumed = self.payload_resume.notified();
                    tokio::pin!(resumed);
                    resumed.as_mut().enable();
                    if !self.payload_hang.load(Ordering::Acquire) {
                        break;
                    }
                    resumed.await;
                }
                self.payload_waiting.store(false, Ordering::Release);
            }

            if self.refuse_archive_payload_reads.load(Ordering::Acquire) {
                self.refused_archive_payload_reads
                    .fetch_add(1, Ordering::AcqRel);
                return Err(failure());
            }
        }
        if path.as_ref().ends_with("/claims/0000000000000004")
            && self.fail_join_claim_read.swap(false, Ordering::AcqRel)
        {
            return Err(failure());
        }
        if self.fail_read.swap(false, Ordering::AcqRel) {
            return Err(failure());
        }
        let result = self.backend().get_opts(path, options).await;
        if let Some(observation) = &mut observation {
            observation.outcome = if result.is_ok() { "cancelled" } else { "error" };
        }
        let mut result = result?;
        // Retain the real response selected by this GET, including its body and
        // version, while a later CAS can advance the directory independently.
        let gate = self
            .routing_read_after
            .lock()
            .unwrap()
            .as_ref()
            .filter(|(selected, _)| selected == path)
            .map(|(_, gate)| gate.clone());
        if let Some(gate) = gate {
            gate.pause().await;
        }

        let chunk_bytes = self.cell_payload_chunk_bytes.load(Ordering::Acquire);
        if path.as_ref().contains("/cell-payloads-1/")
            && !path.as_ref().contains("/cell-payloads-1/ownership/")
            && chunk_bytes != 0
        {
            let GetResultPayload::Stream(stream) = result.payload;
            result.payload = GetResultPayload::Stream(
                stream
                    .flat_map(move |item| match item {
                        Ok(bytes) => futures_util::stream::unfold(
                            (bytes, 0),
                            move |(bytes, at)| async move {
                                if at == bytes.len() {
                                    return None;
                                }
                                cellule::asyncrt::sleep(std::time::Duration::from_millis(1)).await;
                                let end = (at + chunk_bytes).min(bytes.len());
                                Some((Ok(bytes.slice(at..end)), (bytes, end)))
                            },
                        )
                        .boxed(),
                        Err(error) => futures_util::stream::once(async move { Err(error) }).boxed(),
                    })
                    .boxed(),
            );
        }
        if root_extent {
            self.root_extent_hits.fetch_add(1, Ordering::AcqRel);
        }
        if path.as_ref().contains("/snapshot-parts/")
            && self.slow_part_confirmations.load(Ordering::Acquire)
        {
            let GetResultPayload::Stream(stream) = result.payload;
            let slow = self.slow_part_confirmations.clone();
            result.payload = GetResultPayload::Stream(
                stream
                    .flat_map(move |result| {
                        let slow = slow.clone();
                        match result {
                            Ok(bytes) => futures_util::stream::unfold(
                                (bytes, 0, slow),
                                |(bytes, at, slow)| async move {
                                    if at == bytes.len() {
                                        return None;
                                    }
                                    if slow.load(Ordering::Acquire) {
                                        slow_confirmation_chunk().await;
                                    }
                                    let end = (at + 64 * 1024).min(bytes.len());
                                    Some((Ok(bytes.slice(at..end)), (bytes, end, slow)))
                                },
                            )
                            .boxed(),
                            Err(error) => {
                                futures_util::stream::once(async move { Err(error) }).boxed()
                            }
                        }
                    })
                    .boxed(),
            );
        }
        if payload {
            let delta = self.payload_size_delta.load(Ordering::Acquire) as u64;
            result.meta.size += delta;
            result.range.end += delta;
            let GetResultPayload::Stream(stream) = result.payload;
            let chunks = self.payload_chunks.clone();
            result.payload = GetResultPayload::Stream(
                stream
                    .inspect_ok(move |_| {
                        chunks.fetch_add(1, Ordering::AcqRel);
                    })
                    .boxed(),
            );
        }
        if let Some(observation) = observation {
            let GetResultPayload::Stream(stream) = result.payload;
            result.payload = GetResultPayload::Stream(
                futures_util::stream::unfold(
                    (stream, observation),
                    |(mut stream, mut observation)| async move {
                        match stream.next().await {
                            Some(item) => {
                                match &item {
                                    Ok(bytes) => observation.bytes += bytes.len(),
                                    Err(_) => observation.outcome = "error",
                                }
                                Some((item, (stream, observation)))
                            }
                            None => {
                                if observation.outcome != "error" {
                                    observation.outcome = "complete";
                                }
                                drop(observation);
                                None
                            }
                        }
                    },
                )
                .boxed(),
            );
        }
        Ok(result)
    }

    async fn delete(&self, path: &Path) -> object_store::Result<()> {
        self.backend().delete(path).await
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.listing_calls.fetch_add(1, Ordering::AcqRel);
        if self.reject_listing.load(Ordering::Acquire) {
            return futures_util::stream::once(async { Err(failure()) }).boxed();
        }
        self.backend().list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.listing_calls.fetch_add(1, Ordering::AcqRel);
        if self.reject_listing.load(Ordering::Acquire) {
            return Err(failure());
        }
        self.backend().list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.backend().copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.backend().copy_if_not_exists(from, to).await
    }
}
