// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Immutable cell queries on the existing node SQL workers.

use super::*;
use crate::raft::cell_groups::{CellImagePin, CellReadAuthority};
use crate::raft::effects::scan::RecoveryScanPreference;
use crate::raft::execution::binding_seal;
use crate::storage::raft_binding_recovery as binding;
use cellule_logic::cell_group::CellVersion;
use cellule_logic::consensus::{CommandFailure, Durability};
use std::panic::AssertUnwindSafe;

type VerificationCallback = Box<
    dyn FnOnce(&crate::storage::ImmutableQuery, &CellVersion) -> anyhow::Result<Vec<u8>> + Send,
>;

pub(crate) struct RegisteredQuery {
    pub class: Arc<crate::application::consensus::RaftClass>,
    pub contract: crate::application::consensus::OperationContract,
    pub input: Vec<u8>,
    pub admission: crate::application::consensus::QueryAdmission,
}

enum Callback {
    Effects {
        class: Arc<crate::application::consensus::RaftClass>,
        now: u64,
        recovery_preference: RecoveryScanPreference,
        reservation: crate::raft::budget::Permit,
    },
    Receipt {
        class: Arc<crate::application::consensus::RaftClass>,
        request: crate::raft::execution::CommandRequest,
        input: Box<[u8]>,
        system: bool,
    },
    BindingTarget {
        request: crate::raft::execution::CommandRequest,
        source_claim: [u8; 32],
        kind: binding_seal::TargetRead,
    },
    InvocationExpiry(crate::raft::receipts::StagedInvocationExpiry),
    BindingSource {
        request: binding::Claim,
        expected: binding::SourceDecision,
        minimum: Durability,
    },
    BindingPrepare {
        request: Box<binding_seal::PrepareRead>,
        encoded_bytes: usize,
        minimum: Durability,
    },
    Verification(VerificationCallback),
    Registered {
        class: Arc<crate::application::consensus::RaftClass>,
        contract: crate::application::consensus::OperationContract,
        admission: crate::application::consensus::QueryAdmission,
        input: Box<[u8]>,
    },
}

/// Keeps upstream admission alive on the physical reader after async timeout.
/// The SQL owner does not interpret or release that admission early.
pub(crate) struct ReadRetention {
    _owner: Arc<dyn Send + Sync>,
}

impl ReadRetention {
    pub(crate) fn new<T: Send + Sync + 'static>(owner: Arc<T>) -> Self {
        Self { _owner: owner }
    }
}

pub(super) struct Query {
    _retention: Option<ReadRetention>,
    // SQL can outlive both its response deadline and the controller's reply.
    // Node drain must still observe the physical callback until it exits.
    _work: crate::host_services::ApplicationWorkGuard,
    options: CellSqlOptions,
    authority: CellReadAuthority,
    callback: Callback,
    cancelled: Arc<AtomicBool>,
    closing: Arc<AtomicBool>,
    bytes: Arc<Bytes>,
}

impl Query {
    /// The group and image that fresh authority selected for this query.
    pub(super) fn group(&self) -> GroupHistory {
        self.authority.route().history
    }

    pub(super) fn image(&self) -> cellule_logic::cell_group::CellImage {
        self.authority.cell().version.image
    }
}

/// Opaque committed effect observation, charged to the node scheduler until
/// the complete claim/delivery/settlement turn releases it.
pub struct CellSqlEffectScan {
    scan: Box<crate::raft::effects::scan::EffectScan>,
    _bytes: Arc<Bytes>,
}

impl CellSqlEffectScan {
    /// SQL discovery has joined. Its payload is already charged to the effect
    /// metadata permit, so release the read slot before admitting the private
    /// command. A group with one SQL slot must not recursively acquire it.
    pub(crate) fn into_scan(self) -> Box<crate::raft::effects::scan::EffectScan> {
        self.scan
    }
}

pub struct CellSqlQueryResult {
    result: Vec<u8>,
    replica: cellule_logic::consensus::ReplicaIdentity<cellule_logic::cell_group::GroupHistory>,
    observation: crate::raft::version::CellVersionObservation,
    _retention: OutputRetention,
    _archive: Option<Box<crate::raft::cell_groups::S3OutputProof>>,
}

impl CellSqlQueryResult {
    pub(super) fn receipt_settlement(
        proof: crate::raft::execution::CellReceiptSettlement,
        mut bytes: Arc<Bytes>,
    ) -> Self {
        Bytes::retain_joined(&mut bytes);
        Self {
            result: vec![proof.outcome as u8],
            replica: proof.replica,
            observation: proof.observation,
            _retention: OutputRetention::Sql { _bytes: bytes },
            _archive: None,
        }
    }

    // Call only after receiving the physical SQL worker's reply. The callback,
    // immutable database, image pin and work guard have then joined. Delivery
    // keeps the same byte reservations and cannot occupy another SQL item.
    fn retain_joined(mut self) -> Self {
        if let OutputRetention::Sql { _bytes } = &mut self._retention {
            Bytes::retain_joined(_bytes);
        }
        self
    }

    /// The callback and image pin have joined before this immutable result
    /// exists. Acquire archive admission before releasing its SQL reservation.
    pub(crate) fn retain_for_archive(
        mut self: Box<Self>,
        permit: Arc<Mutex<crate::raft::budget::Permit>>,
    ) -> Box<Self> {
        self._retention = OutputRetention::Archive { _permit: permit };
        self
    }

    pub(crate) fn retain_archive(&mut self, proof: Box<crate::raft::cell_groups::S3OutputProof>) {
        self._archive = Some(proof);
    }

    pub fn replica(
        &self,
    ) -> &cellule_logic::consensus::ReplicaIdentity<cellule_logic::cell_group::GroupHistory> {
        &self.replica
    }

    pub fn result(&self) -> &[u8] {
        &self.result
    }

    pub fn observation(&self) -> &crate::raft::version::CellVersionObservation {
        &self.observation
    }

    pub fn version(&self) -> &CellVersion {
        &self.observation.version
    }
}

/// None means the selected image has no retained receipt, never non-commit.
pub struct CellSqlReceiptLookup {
    receipt: Option<crate::raft::execution::StoredReceipt>,
    observation: crate::raft::version::CellVersionObservation,
    _retention: OutputRetention,
}

impl CellSqlReceiptLookup {
    /// Move a positive result without releasing its selected-image retention.
    pub(in crate::raft) fn take_receipt(
        &mut self,
    ) -> Option<crate::raft::execution::StoredReceipt> {
        self.receipt.take()
    }

    pub(crate) fn retain_for_archive(
        mut self: Box<Self>,
        permit: Arc<Mutex<crate::raft::budget::Permit>>,
    ) -> Box<Self> {
        self._retention = OutputRetention::Archive { _permit: permit };
        self
    }

    pub(crate) fn select_archived(
        &mut self,
        receipt: Option<crate::raft::execution::StoredReceipt>,
        observation: crate::raft::version::CellVersionObservation,
    ) {
        self.receipt = receipt;
        self.observation = observation;
    }

    pub fn receipt(&self) -> Option<&crate::raft::execution::StoredReceipt> {
        self.receipt.as_ref()
    }

    pub fn observation(&self) -> &crate::raft::version::CellVersionObservation {
        &self.observation
    }
}

enum Output {
    Effects(Box<crate::raft::effects::scan::EffectScan>),
    Query(Vec<u8>),
    Receipt(Option<crate::raft::execution::StoredReceipt>),
}

impl Output {
    fn retained_bytes(&self) -> usize {
        match self {
            // The scheduler's metadata permit accounts for scan payloads and
            // remains owned by EffectScan, independently of SQL read admission.
            Self::Effects(_) => 0,
            Self::Query(bytes) => bytes.len(),
            Self::Receipt(receipt) => receipt.as_ref().map_or(0, |r| r.result().len()),
        }
    }
}

struct Cancel(Arc<AtomicBool>);

impl Drop for Cancel {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

impl CellGroupSqlPool {
    pub(crate) async fn scan_effects(
        &self,
        options: CellSqlOptions,
        authority: CellReadAuthority,
        class: Arc<crate::application::consensus::RaftClass>,
        now: u64,
        recovery_preference: RecoveryScanPreference,
        reservation: crate::raft::budget::Permit,
    ) -> Result<CellSqlEffectScan, ExecutionError> {
        if authority.barrier().is_none()
            || !class.has_system_commands()
            || class.schema_digest() != authority.route().schema_digest
        {
            return Err(ExecutionError::Invalid("effect scan authority/class"));
        }
        match self
            .query_callback(
                options,
                authority,
                Callback::Effects {
                    class,
                    now,
                    recovery_preference,
                    reservation,
                },
            )
            .await?
        {
            CellSqlOutcome::EffectsScanned(output) => Ok(output),
            _ => Err(ExecutionError::Invalid("effect scan reply")),
        }
    }

    /// Consume an invocation's coherent pin. Queries can coexist with an
    /// unresolved private writer but read only the selected committed image.
    /// The registered dispatcher must enforce operation contracts before here.
    pub async fn query(
        &self,
        options: CellSqlOptions,
        authority: CellReadAuthority,
        callback: impl FnOnce(&crate::storage::ImmutableQuery, &CellVersion) -> anyhow::Result<Vec<u8>>
            + Send
            + 'static,
    ) -> Result<CellSqlQueryResult, ExecutionError> {
        match self
            .query_callback(
                options,
                authority,
                Callback::Verification(Box::new(callback)),
            )
            .await?
        {
            CellSqlOutcome::Queried(output) => Ok(output),
            _ => Err(ExecutionError::Invalid("cell query reply")),
        }
    }

    pub(crate) async fn observe_invocation_expiry(
        &self,
        options: CellSqlOptions,
        authority: CellReadAuthority,
        staged: crate::raft::receipts::StagedInvocationExpiry,
    ) -> Result<CellSqlQueryResult, ExecutionError> {
        if authority.barrier().is_none() {
            return Err(ExecutionError::Invalid("invocation expiry read authority"));
        }
        match self
            .query_callback(options, authority, Callback::InvocationExpiry(staged))
            .await?
        {
            CellSqlOutcome::Queried(result) => Ok(result),
            _ => Err(ExecutionError::Invalid("invocation expiry read response")),
        }
    }

    /// Prove the committed status of a binding without allocating its retained
    /// value. Only a locally led retirement read can rely on an idle writer.
    pub(crate) async fn observe_binding_target(
        &self,
        options: CellSqlOptions,
        authority: CellReadAuthority,
        request: crate::raft::execution::CommandRequest,
        source_claim: [u8; 32],
        kind: binding_seal::TargetRead,
    ) -> Result<CellSqlQueryResult, ExecutionError> {
        if authority.barrier().is_none() {
            return Err(ExecutionError::Invalid(
                "binding target requires quorum read",
            ));
        }
        match self
            .query_callback(
                options,
                authority,
                Callback::BindingTarget {
                    request,
                    source_claim,
                    kind,
                },
            )
            .await?
        {
            CellSqlOutcome::Queried(output) => Ok(output),
            _ => Err(ExecutionError::Invalid("binding target reply")),
        }
    }

    /// Read the exact bound intent under a fresh quorum grant on the source.
    /// The selected image remains attached to the result for proof checking.
    /// The effect owner's metadata reservation covers reading the intent body.
    pub(crate) async fn observe_binding_source(
        &self,
        options: CellSqlOptions,
        authority: CellReadAuthority,
        (request, expected): (binding::Claim, binding::SourceDecision),
        minimum: Durability,
        retention: ReadRetention,
    ) -> Result<CellSqlQueryResult, ExecutionError> {
        if authority.barrier().is_none() {
            return Err(ExecutionError::Invalid(
                "binding source requires quorum read",
            ));
        }
        match self
            .query_callback_retained(
                options,
                authority,
                Callback::BindingSource {
                    request,
                    expected,
                    minimum,
                },
                Some(retention),
            )
            .await?
        {
            CellSqlOutcome::Queried(output) => Ok(output),
            _ => Err(ExecutionError::Invalid("binding source reply")),
        }
    }

    /// Invoke the namespace's compiled query against the exact selected cell
    /// image and version witness. The existing query owner enforces the original
    /// deadline, cancellation, read-only SQL, output budget and joined cleanup.
    pub async fn query_registered(
        &self,
        options: CellSqlOptions,
        authority: CellReadAuthority,
        class: Arc<crate::application::consensus::RaftClass>,
        contract: crate::application::consensus::OperationContract,
        input: Vec<u8>,
    ) -> Result<CellSqlQueryResult, ExecutionError> {
        self.query_registered_retained(
            options,
            authority,
            RegisteredQuery {
                class,
                contract,
                input,
                admission: crate::application::consensus::QueryAdmission::Public,
            },
            None,
        )
        .await
    }

    pub(crate) async fn query_registered_retained(
        &self,
        options: CellSqlOptions,
        authority: CellReadAuthority,
        request: RegisteredQuery,
        retention: Option<ReadRetention>,
    ) -> Result<CellSqlQueryResult, ExecutionError> {
        let RegisteredQuery {
            class,
            mut contract,
            input,
            admission,
        } = request;
        if let crate::application::consensus::QueryAdmission::BindingPrepare(minimum) = admission {
            class
                .validate_query_admission(&contract, admission)
                .map_err(ExecutionError::Registration)?;
            if authority.barrier().is_none() || retention.is_none() {
                return Err(ExecutionError::Invalid("binding prepare read authority"));
            }
            let encoded_bytes = input.len();
            if encoded_bytes > binding_seal::MAX_PREPARE_READ {
                return Err(overloaded());
            }
            let request = serde_json::from_slice(&input)
                .map_err(|_| ExecutionError::Invalid("binding prepare read request"))?;
            return match self
                .query_callback_retained(
                    options,
                    authority,
                    Callback::BindingPrepare {
                        request: Box::new(request),
                        encoded_bytes,
                        minimum,
                    },
                    retention,
                )
                .await?
            {
                CellSqlOutcome::Queried(output) => Ok(output),
                _ => Err(ExecutionError::Invalid("binding prepare read reply")),
            };
        }
        if contract.operation.len() > 128 {
            return Err(ExecutionError::Registration(
                crate::application::consensus::RegistrationError::Invalid("class/operation name"),
            ));
        }
        contract.operation = contract.operation.into_boxed_str().into_string();
        if input.len() > options.limits().envelope.max_payload_bytes {
            return Err(overloaded());
        }
        match self
            .query_callback_retained(
                options,
                authority,
                Callback::Registered {
                    class,
                    contract,
                    admission,
                    input: input.into_boxed_slice(),
                },
                retention,
            )
            .await?
        {
            CellSqlOutcome::Queried(output) => Ok(output),
            _ => Err(ExecutionError::Invalid("cell query reply")),
        }
    }

    /// Inspect a committed image without a private writer or command callback.
    /// Contract, payload digest and authenticated command identity are checked
    /// before returning even a duplicate receipt. Missing state is not a proof.
    pub async fn lookup_receipt_registered(
        &self,
        options: CellSqlOptions,
        authority: CellReadAuthority,
        class: Arc<crate::application::consensus::RaftClass>,
        request: crate::raft::execution::CommandRequest,
        input: Vec<u8>,
    ) -> Result<CellSqlReceiptLookup, ExecutionError> {
        self.lookup_receipt_admitted(options, authority, class, request, input, false)
            .await
    }

    /// Private reconciliation retains the registered system contract and exact
    /// system client checks on the physical SQL worker. Public reads cannot
    /// select this admission, and neither path invokes a command callback.
    pub(crate) async fn lookup_system_receipt_registered(
        &self,
        options: CellSqlOptions,
        authority: CellReadAuthority,
        class: Arc<crate::application::consensus::RaftClass>,
        request: crate::raft::execution::CommandRequest,
        input: Vec<u8>,
    ) -> Result<CellSqlReceiptLookup, ExecutionError> {
        self.lookup_receipt_admitted(options, authority, class, request, input, true)
            .await
    }

    async fn lookup_receipt_admitted(
        &self,
        options: CellSqlOptions,
        authority: CellReadAuthority,
        class: Arc<crate::application::consensus::RaftClass>,
        mut request: crate::raft::execution::CommandRequest,
        input: Vec<u8>,
        system: bool,
    ) -> Result<CellSqlReceiptLookup, ExecutionError> {
        if authority.barrier().is_none() {
            return Err(ExecutionError::Invalid(
                "receipt lookup requires quorum read",
            ));
        }
        if request.operation.len() > 128
            || input.len() > options.limits().envelope.max_payload_bytes
        {
            return Err(overloaded());
        }
        request.operation = request.operation.into_boxed_str().into_string();
        match self
            .query_callback(
                options,
                authority,
                Callback::Receipt {
                    class,
                    request,
                    input: input.into_boxed_slice(),
                    system,
                },
            )
            .await?
        {
            CellSqlOutcome::ReceiptLookedUp(output) => Ok(output),
            _ => Err(ExecutionError::Invalid("cell receipt lookup reply")),
        }
    }

    async fn query_callback(
        &self,
        options: CellSqlOptions,
        authority: CellReadAuthority,
        callback: Callback,
    ) -> Result<CellSqlOutcome, ExecutionError> {
        self.query_callback_retained(options, authority, callback, None)
            .await
    }

    async fn query_callback_retained(
        &self,
        options: CellSqlOptions,
        authority: CellReadAuthority,
        callback: Callback,
        retention: Option<ReadRetention>,
    ) -> Result<CellSqlOutcome, ExecutionError> {
        self.admit()?;
        let domain = &self.inner.workers[0].domain;
        if !authority.belongs_to_engine(&self.inner.engine_owner)
            || options.application_digest() != authority.route().schema_digest
        {
            return Err(ExecutionError::Invalid("cell query engine/schema"));
        }
        authority
            .check(domain.mono_ms().map_err(|_| unavailable())?)
            .map_err(read_authority_failure)?;
        options.limits().validate()?;
        let max_result = options.limits().max_result_bytes;
        let (input_bytes, result_bytes) = match &callback {
            Callback::Verification(_) | Callback::Effects { .. } => (0, max_result),
            Callback::Registered { input, .. } | Callback::Receipt { input, .. } => {
                (input.len(), max_result)
            }
            Callback::BindingTarget {
                request,
                source_claim,
                ..
            } => (request.operation.len() + source_claim.len(), 1),
            Callback::InvocationExpiry(staged) => (staged.original().operation.len() + 256, 1),
            Callback::BindingSource { .. } => (
                std::mem::size_of::<(binding::Claim, binding::SourceDecision)>(),
                1,
            ),
            Callback::BindingPrepare { encoded_bytes, .. } => (*encoded_bytes, 1),
        };
        let bytes = self.inner.admission.reserve_read(
            authority.route().history,
            result_bytes
                .checked_add(4096)
                .and_then(|n| n.checked_add(input_bytes))
                .ok_or_else(overloaded)?,
        )?;
        let cell = authority.cell().version.history.clone();
        let deadline = authority.deadline();
        let cancelled = Arc::new(AtomicBool::new(false));
        let _cancel = Cancel(cancelled.clone());
        let work = domain
            .run(async {
                crate::asyncrt::services()
                    .application_work_registry()
                    .enter()
            })
            .await
            .map_err(|_| unavailable())?;
        let query = Query {
            _retention: retention,
            _work: work,
            options,
            authority,
            callback,
            cancelled,
            closing: self.inner.closing.clone(),
            bytes,
        };
        let timer = domain.sleep_until(deadline).map_err(|_| unavailable())?;
        crate::asyncrt::select! {
            result = self.call(cell, worker::Action::Query(Box::new(query))) => {
                match result? {
                    output @ (CellSqlOutcome::Queried(_) | CellSqlOutcome::ReceiptLookedUp(_) | CellSqlOutcome::EffectsScanned(_)) => {
                        if domain.mono_ms().map_err(|_| unavailable())? >= deadline {
                            return Err(crate::raft::execution::storage(RuntimeError::DeadlineExceeded));
                        }
                        Ok(match output {
                            CellSqlOutcome::Queried(result) => CellSqlOutcome::Queried(result.retain_joined()),
                            output => output,
                        })
                    }
                    _ => Err(ExecutionError::Invalid("cell query reply")),
                }
            }
            _ = timer => Err(crate::raft::execution::storage(RuntimeError::DeadlineExceeded)),
        }
    }
}

// A selected immutable read can lose its leader/source epoch without a
// mutation of this cell. Discard its output and preserve the typed request for
// fresh authority; routing must prove a new read inside the original deadline.
// Cancellation, shutdown and retired SQL admission still refuse Unavailable.
fn read_authority_failure(error: RuntimeError) -> ExecutionError {
    match error {
        RuntimeError::NotReady => crate::raft::execution::storage(error),
        error => crate::raft::execution::authority_failure(error),
    }
}

/// A read-only connection parked between application queries of one cell.
/// Field order is drop order: the connection closes before the image handle
/// it reads through and before the root pin.
pub(super) struct ParkedReader {
    database: crate::storage::ImmutableQuery,
    image: cellule_ltx::internal::ExtentImage,
    source: ReaderSource,
    _root: Arc<cellule_ltx::internal::SealedImageRoot>,
}

/// What a parked connection was opened with besides its root. Reuse requires
/// the same clock and randomness services, cache directory, scratch pool and
/// cache bounds.
struct ReaderSource {
    services: cellule_ltx::generation::ReadServices,
    cache_directory: std::path::PathBuf,
    cache_pool: cellule_ltx::stream_snapshot::ScratchPool,
    cache: cellule_ltx::internal::CacheLimits,
}

impl ReaderSource {
    fn new(options: &CellSqlRootOptions) -> Self {
        Self {
            services: options.query_services.clone(),
            cache_directory: options.cache_directory.clone(),
            cache_pool: options.cache_pool.clone(),
            cache: options.cache,
        }
    }

    fn serves(&self, options: &CellSqlRootOptions) -> bool {
        Arc::ptr_eq(
            &self.services.now_unix_millis,
            &options.query_services.now_unix_millis,
        ) && Arc::ptr_eq(
            &self.services.fill_random,
            &options.query_services.fill_random,
        ) && self.cache_directory == options.cache_directory
            && self.cache_pool.same_pool(&options.cache_pool)
            && self.cache.max_cached_bytes == options.cache.max_cached_bytes
            && self.cache.max_cached_extents == options.cache.max_cached_extents
    }
}

/// The exact cell, group and extent root a parked reader serves.
struct ReaderKey {
    cell: CellHistory,
    group: GroupHistory,
    root: cellule_ltx::internal::ExtentRootReference,
}

/// Park a connection after a successful application query. Its policy is
/// restored first, and its page cache and its image's cached extents are
/// released, so a parked reader holds no scratch that apply, writers and
/// active reads share. A connection that cannot be restored closes instead.
fn park_reader(
    readers: &mut warm_readers::WarmReaders<ParkedReader>,
    key: ReaderKey,
    mut database: crate::storage::ImmutableQuery,
    image: cellule_ltx::internal::ExtentImage,
    options: &CellSqlRootOptions,
    root: Arc<cellule_ltx::internal::SealedImageRoot>,
    now: u64,
) {
    if database.prepare_reuse().is_err() || image.evict_all().is_err() {
        return;
    }
    let parked = ParkedReader {
        database,
        image,
        source: ReaderSource::new(options),
        _root: root,
    };
    readers.put(key.cell, key.group, key.root, parked, now);
}

// The SQLite wrapper catches progress-hook panics. This wrapper allows the
// domain clock to be captured without claiming that arbitrary clock backends
// themselves implement unwind-safety; a clock failure interrupts the query.
struct QueryClock(AssertUnwindSafe<crate::asyncrt::DomainToken>);

impl QueryClock {
    fn expired(&self, deadline: u64) -> bool {
        self.0.mono_ms().map_or(true, |now| now >= deadline)
    }
}

/// Run one query. `writer` lends the connection of a writer whose captured
/// image is the selected one; it is still there afterwards unless the callback
/// unwound or kept a reference to it.
pub(super) fn run(
    mut query: Query,
    writer: &mut Option<crate::storage::ImmutableQuery>,
    domain: &crate::asyncrt::DomainToken,
    binding_ready: bool,
    writer_idle: bool,
    performance: &Arc<crate::raft::performance::Registry>,
    readers: &mut warm_readers::WarmReaders<ParkedReader>,
) -> Result<CellSqlOutcome, ExecutionError> {
    let check = |query: &Query| {
        if query.cancelled.load(Ordering::Acquire) || query.closing.load(Ordering::Acquire) {
            return Err(unavailable());
        }
        query
            .authority
            .check(domain.mono_ms().map_err(|_| unavailable())?)
            .map_err(read_authority_failure)
    };
    check(&query)?;
    if let Callback::Registered {
        class,
        contract,
        input,
        admission,
    } = &query.callback
    {
        crate::raft::execution::validate_admitted_query(
            class,
            contract,
            input,
            query.authority.route().schema_digest,
            query.options.limits(),
            *admission,
        )?;
    }
    let lent = writer.is_some();
    // An image that so far exists only in the log is written once, by its
    // first reader without a writer or by the next stored root.
    let selected = if lent {
        performance.increment(crate::raft::performance::Counter::SqlQueryWriterHits, 1);
        query.authority.image().clone()
    } else {
        query.authority.image().sealed()?
    };
    // Only application queries over an extent root use parked readers. Other
    // callbacks read framework state through their own fresh connection.
    let reuse = match (&query.options, &selected, &query.callback) {
        (CellSqlOptions::Extents(_), CellImagePin::Extents(pin), Callback::Registered { .. })
            if readers.enabled() && !lent =>
        {
            Some(ReaderKey {
                cell: query.authority.cell().version.history.clone(),
                group: query.authority.route().history,
                root: pin.reference(),
            })
        }
        _ => None,
    };
    let parked = match (&reuse, &query.options) {
        (Some(key), CellSqlOptions::Extents(options)) => readers
            .take(&key.cell, key.group, key.root)
            .filter(|parked| parked.source.serves(options)),
        _ => None,
    };
    let mut opened = None;
    let image = if lent {
        None
    } else if let Some(parked) = parked {
        performance.increment(crate::raft::performance::Counter::SqlQueryWarmHits, 1);
        // The authority pins the same root for this query.
        let ParkedReader {
            database, image, ..
        } = parked;
        opened = Some(database);
        Some(image)
    } else {
        let opening = performance.timer(crate::raft::performance::Operation::SqlQueryOpen);
        let mut retained = None;
        let database = match (&query.options, &selected) {
            (CellSqlOptions::Materialized(options), CellImagePin::Materialized(pin)) => {
                crate::storage::open_immutable_generation(
                    pin.clone(),
                    crate::storage::ImmutableQueryOptions {
                        services: options.query_services.clone(),
                        sqlite_vec: false,
                    },
                )
            }
            (CellSqlOptions::Extents(options), CellImagePin::Extents(pin)) => {
                let image = pin
                    .view()
                    .image(
                        options.cache_directory.clone(),
                        options.cache_pool.clone(),
                        options.cache,
                    )
                    .map_err(crate::raft::execution::storage)?;
                if reuse.is_some() {
                    retained = Some(image.clone());
                }
                crate::storage::open_immutable_extent_image(
                    image,
                    crate::storage::ImmutableQueryOptions {
                        services: options.query_services.clone(),
                        sqlite_vec: false,
                    },
                )
            }
            _ => return Err(ExecutionError::Invalid("cell query image storage")),
        }
        .map_err(crate::raft::execution::storage);
        opening.finish(database.is_ok());
        opened = Some(database?);
        retained
    };
    let owned = if lent { writer } else { &mut opened };
    let database = owned
        .as_ref()
        .ok_or(ExecutionError::Invalid("cell query connection"))?;
    let clock = QueryClock(AssertUnwindSafe(domain.clone()));
    let deadline = query.authority.deadline();
    let cancelled = query.cancelled.clone();
    let closing = query.closing.clone();
    database
        .connection()
        .progress_handler(
            1000,
            Some(move || {
                cancelled.load(Ordering::Acquire)
                    || closing.load(Ordering::Acquire)
                    || clock.expired(deadline)
            }),
        )
        .map_err(crate::raft::execution::storage)?;
    check(&query)?;
    let observation = query.authority.cell().observation();
    // Until the callback returns normally and its frame has released the
    // connection, only this turn owns it. A panic closes it.
    let database = owned
        .take()
        .ok_or(ExecutionError::Invalid("cell query connection"))?;
    let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
        let mut database = Some(database);
        let result = answer(
            query.callback,
            &mut database,
            &query.authority,
            &query.options,
            &observation,
            binding_ready,
            writer_idle,
        );
        *owned = database;
        result
    }))
    .unwrap_or_else(|panic| {
        Err(crate::raft::execution::storage(
            crate::native_worker::panic_error(panic),
        ))
    })?;
    // The callback has been consumed. The authority still pins the observed
    // image while we validate the result against the same grant.
    if query.cancelled.load(Ordering::Acquire) || query.closing.load(Ordering::Acquire) {
        return Err(unavailable());
    }
    query
        .authority
        .check(domain.mono_ms().map_err(|_| unavailable())?)
        .map_err(read_authority_failure)?;
    if result.retained_bytes() > query.options.limits().max_result_bytes {
        return Err(overloaded());
    }
    if let (Some(key), Some(image), CellSqlOptions::Extents(options), CellImagePin::Extents(root)) =
        (reuse, image, &query.options, &selected)
    {
        if let (Some(database), Ok(now)) = (opened.take(), domain.mono_ms()) {
            park_reader(readers, key, database, image, options, root.clone(), now);
        }
    }
    let replica = query.authority.replica().clone();
    drop(query.authority);
    Bytes::shrink(&mut query.bytes, result.retained_bytes() + 4096)?;
    Ok(match result {
        Output::Effects(scan) => CellSqlOutcome::EffectsScanned(CellSqlEffectScan {
            scan,
            _bytes: query.bytes,
        }),
        Output::Query(result) => CellSqlOutcome::Queried(CellSqlQueryResult {
            result,
            replica,
            observation,
            _retention: OutputRetention::Sql {
                _bytes: query.bytes,
            },
            _archive: None,
        }),
        Output::Receipt(receipt) => CellSqlOutcome::ReceiptLookedUp(CellSqlReceiptLookup {
            receipt,
            observation,
            _retention: OutputRetention::Sql {
                _bytes: query.bytes,
            },
        }),
    })
}

/// Run one callback on `connection`. An application callback takes it into its
/// own frame, and it stays there if a reference to that frame outlives it.
fn answer(
    callback: Callback,
    connection: &mut Option<crate::storage::ImmutableQuery>,
    authority: &CellReadAuthority,
    options: &CellSqlOptions,
    observation: &crate::raft::version::CellVersionObservation,
    binding_ready: bool,
    writer_idle: bool,
) -> Result<Output, ExecutionError> {
    let missing = || ExecutionError::Invalid("cell query connection");
    let database = connection.as_ref().ok_or_else(missing)?;
    match callback {
        Callback::Effects {
            class,
            now,
            recovery_preference,
            reservation,
        } => crate::raft::effects::scan::scan_connection_fair(
            database.connection(),
            &observation.version.history,
            &class,
            now,
            binding_ready,
            recovery_preference,
            reservation,
        )
        .map(Box::new)
        .map(Output::Effects)
        .map_err(crate::raft::execution::storage),
        Callback::Verification(callback) => callback(database, &observation.version)
            .map(Output::Query)
            .map_err(crate::raft::execution::storage),
        Callback::BindingTarget {
            request,
            source_claim,
            kind,
        } => match kind {
            binding_seal::TargetRead::Retirement => {
                let state = crate::raft::receipts::observe_binding_retirement(
                    database.connection(),
                    &request,
                    source_claim,
                    &options.limits(),
                    observation.version.sequence.get(),
                    writer_idle && authority.is_local_leader_read(),
                )?;
                Ok(Output::Query(
                    state.map_or_else(Vec::new, |state| vec![state as u8]),
                ))
            }
            binding_seal::TargetRead::Reservation => {
                let reserved = crate::raft::receipts::observe_binding_reservation(
                    database.connection(),
                    &request,
                    source_claim,
                    &options.limits(),
                    observation.version.sequence.get(),
                )?;
                Ok(Output::Query(if reserved { vec![1] } else { Vec::new() }))
            }
            binding_seal::TargetRead::Abort | binding_seal::TargetRead::RetireReservation => {
                if !writer_idle || !authority.is_local_leader_read() {
                    return Err(ExecutionError::Busy);
                }
                let outcome = crate::raft::receipts::observe_binding_settlement(
                    database.connection(),
                    &request,
                    source_claim,
                    if kind == binding_seal::TargetRead::Abort {
                        crate::raft::receipts::BindingReservationDecision::AbortedBeforeArm
                    } else {
                        crate::raft::receipts::BindingReservationDecision::Armed
                    },
                    &options.limits(),
                    observation.version.sequence.get(),
                )?;
                Ok(Output::Query(
                    outcome.map_or_else(Vec::new, |outcome| vec![outcome as u8]),
                ))
            }
        },
        Callback::InvocationExpiry(staged) => {
            staged.observe(database.connection()).map(|outcome| {
                Output::Query(outcome.map_or_else(Vec::new, |outcome| vec![outcome as u8]))
            })
        }
        Callback::BindingSource {
            request,
            expected,
            minimum,
        } => {
            let state = binding::observe_source_decision(
                database.connection(),
                &observation.version.history,
                binding_source_origin(authority)?,
                crate::asyncrt::wall_ms().max(0) as u64,
                minimum,
                &request,
            )
            .map_err(binding_source_error)?;
            Ok(Output::Query(if state == Some(expected) {
                vec![1]
            } else {
                Vec::new()
            }))
        }
        Callback::BindingPrepare {
            request, minimum, ..
        } => binding::observe_target_source(
            database.connection(),
            &observation.version.history,
            binding_source_origin(authority)?,
            crate::asyncrt::wall_ms().max(0) as u64,
            minimum,
            &request,
        )
        .map(|matched| Output::Query(vec![u8::from(matched)]))
        .map_err(binding_source_error),
        Callback::Registered {
            class,
            contract,
            input,
            admission,
        } => {
            let (result, returned) = class.invoke_cell_query_returning(
                &contract,
                observation,
                connection
                    .take()
                    .ok_or_else(missing)?
                    .with_result_limit(options.limits().max_result_bytes),
                &input,
                admission,
            );
            *connection = returned;
            result
                .map(Output::Query)
                .map_err(crate::raft::execution::storage)
        }
        Callback::Receipt {
            class,
            request,
            input,
            system,
        } => {
            crate::raft::execution::validate_registered_command(
                options.limits(),
                authority.route().schema_digest,
                &observation.version.history,
                &request,
                &class,
                &input,
                system,
            )?;
            let receipt = crate::raft::receipts::lookup_cell_identity(
                database.connection(),
                &request,
                &options.limits(),
                observation.version.sequence.get(),
            )?;
            Ok(Output::Receipt(receipt))
        }
    }
}

fn binding_source_origin(authority: &CellReadAuthority) -> Result<binding::Origin, ExecutionError> {
    let barrier = authority
        .barrier()
        .ok_or(ExecutionError::Invalid("binding source barrier"))?;
    Ok(binding::Origin {
        group: authority.route().history,
        term: barrier.term.get(),
    })
}

fn binding_source_error(error: anyhow::Error) -> ExecutionError {
    match error.downcast_ref::<CommandFailure>() {
        Some(failure) => ExecutionError::Refused(failure.clone()),
        None => crate::raft::execution::storage(error),
    }
}

#[cfg(all(test, not(cellule_internal_tests)))]
#[path = "query_tests.rs"]
mod tests;
