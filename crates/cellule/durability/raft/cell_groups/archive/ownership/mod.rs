// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Persistent ownership of group archive generations. Dropping local handles
//! never retires a remote owner. Allocating intents must be persisted before CAS.
mod state;
mod wire;
use wire::WireCreation;

use super::{objects::Object, *};
use cellule_logic::cell_group::GroupRoute;
use object_store::{PutMode, PutOptions, UpdateVersion};
use rand::RngCore;
use state::State;
use tracing::Instrument as _;

const IDENTITY_DOMAIN: &str = "cellule-cell-group-archive-identity-1";
const STATE_DOMAIN: &str = "cellule-cell-group-archive-ownership-1";
const INTENT_DOMAIN: &str = "cellule-cell-group-archive-intent-1";
const MAX_CONTROL_BYTES: usize = 64 * 1024;
const MAX_INTENT_BYTES: usize = 8192;

/// One exact allocation intent prepared against a registry observation.
pub(crate) enum CellGroupArchiveAllocationPlan {
    Acquire(CellGroupArchiveIntent),
    Upload(CellGroupArchiveIntent),
}

/// Persist before creation. Retry reconciles an already complete creation.
/// An incomplete identity requires authority recovery; counters never reset.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "WireCreation", into = "WireCreation")]
pub struct CellGroupArchiveCreation {
    domain: String,
    id: [u8; 32],
    route: GroupRoute,
}

/// Fresh, one-use initialization authority. Serialized creation metadata can
/// reopen established state but cannot recreate counters after metadata loss.
pub struct PreparedCellGroupArchiveCreation {
    archive: CellGroupArchive,
    identity: CellGroupArchiveCreation,
}

impl PreparedCellGroupArchiveCreation {
    pub fn intent(&self) -> &CellGroupArchiveCreation {
        &self.identity
    }

    pub async fn commit(
        self,
        domain: &impl CellGroupArchiveExecution,
    ) -> Result<CellGroupArchiveRegistry> {
        self.archive.create_registry(domain, &self.identity).await
    }
}

impl CellGroupArchiveCreation {
    pub fn route(&self) -> &GroupRoute {
        &self.route
    }

    fn check(&self, history: GroupHistory) -> Result<()> {
        if self.domain != IDENTITY_DOMAIN || self.id == [0; 32] || self.route.history != history {
            return Err(CellGroupArchiveError::Invalid("archive registry identity"));
        }
        super::super::ManifestTree::new(self.route.clone(), Default::default())
            .map_err(CellGroupCheckpointError::from)?;
        Ok(())
    }
}

/// A never-reused upload generation. It is protected until explicitly aborted
/// or consumed by publication, including after its local handle is dropped.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CellGroupArchiveUploadTicket {
    registry: [u8; 32],
    generation: u64,
    allocation: [u8; 32],
}

impl CellGroupArchiveUploadTicket {
    pub fn generation(&self) -> u64 {
        self.generation
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Descriptor {
    pub object: Object,
    pub marker: GroupManifest,
}

impl Descriptor {
    fn check(&self, identity: &CellGroupArchiveCreation, revision: u64) -> Result<()> {
        self.marker
            .check()
            .map_err(CellGroupCheckpointError::from)?;
        if self.marker.route() != &identity.route
            || self.object.registry != identity.id
            || self.object.generation < 2
            || self.object.generation >= revision
            || self.object.length == 0
            || self.object.length > 8192
        {
            return Err(CellGroupArchiveError::Invalid(
                "archive retained descriptor",
            ));
        }
        Ok(())
    }
}

/// Explicit remote hold, distinct from integrity, quorum and serving proofs.
/// Persist it with its owner; release only after that owner retires/fences all
/// users and joins entered work. Never release merely because a Rust value drops.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CellGroupArchiveHold {
    registry: [u8; 32],
    id: u64,
    allocation: [u8; 32],
    root: Descriptor,
}

impl CellGroupArchiveHold {
    pub fn marker(&self) -> &GroupManifest {
        &self.root.marker
    }

    /// Descriptor shape only. Persistent registry membership must still be
    /// checked by the owning registry before and after physical verification.
    pub(crate) fn check_reference(&self) -> Result<()> {
        self.root
            .marker
            .check()
            .map_err(CellGroupCheckpointError::from)?;
        if self.registry == [0; 32]
            || self.allocation == [0; 32]
            || self.id == 0
            || self.id >= u64::MAX - 2
            || self.root.object.registry != self.registry
            || self.root.object.digest == [0; 32]
            || self.root.object.generation < 2
            || self.root.object.generation >= u64::MAX - 2
            || self.root.object.length == 0
            || self.root.object.length > 8192
        {
            return Err(CellGroupArchiveError::Invalid("archive hold descriptor"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) enum Action {
    Reserve {
        parent: Option<Descriptor>,
    },
    Acquire {
        root: Descriptor,
    },
    Publish {
        ticket: CellGroupArchiveUploadTicket,
        root: Descriptor,
    },
}

/// An exact allocation with a registry revision. Publication can use a later
/// revision while its exact upload ticket remains pending. Persist the entire
/// intent before sending its mutation and reconcile the same intent after loss.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CellGroupArchiveIntent {
    domain: String,
    registry: [u8; 32],
    revision: u64,
    nonce: [u8; 32],
    action: Action,
}

impl CellGroupArchiveIntent {
    pub(crate) fn acquire_marker(&self) -> Result<&GroupManifest> {
        self.digest()?;
        match &self.action {
            Action::Acquire { root } => Ok(&root.marker),
            _ => Err(CellGroupArchiveError::Invalid("acquire intent purpose")),
        }
    }

    fn digest(&self) -> Result<[u8; 32]> {
        if self.domain != INTENT_DOMAIN
            || self.registry == [0; 32]
            || self.nonce == [0; 32]
            || self.revision < 2
            || self.revision == u64::MAX
        {
            return Err(CellGroupArchiveError::Invalid("archive allocation intent"));
        }
        Ok(Sha256::digest(encode(self, MAX_INTENT_BYTES)?).into())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Pending {
    pub ticket: CellGroupArchiveUploadTicket,
    pub parent: Option<Descriptor>,
}

pub(super) enum Allocation {
    Upload(CellGroupArchiveUploadTicket),
    Hold(Box<CellGroupArchiveHold>),
}

/// A fresh registry observation, distinct from an unsuccessful mutation. Only
/// Superseded proves that this allocation cannot still commit later.
pub(crate) enum CellGroupArchiveAcquireOutcome {
    Held(Box<CellGroupArchiveHold>),
    Pending,
    Superseded,
}

pub(super) struct Protection {
    pub revision: u64,
    pub roots: Vec<Descriptor>,
    pub pending_generations: Vec<u64>,
}

/// A single-use conditional write candidate. It cannot confirm an allocation.
/// Keep its budget charged through the local journal write. Recovery has no
/// candidate and must always inspect the live registry.
pub(in crate::raft::cell_groups) struct AllocationStart<'a> {
    registry: &'a CellGroupArchiveRegistry,
    digest: [u8; 32],
    observed: Box<(State, UpdateVersion)>,
    permit: Arc<Permit>,
}

/// Conditional storage adapter for one exact group route and registry identity.
/// Owns no Raft engine and cannot grant membership or application durability.
#[derive(Clone)]
pub struct CellGroupArchiveRegistry {
    pub(super) archive: CellGroupArchive,
    identity: CellGroupArchiveCreation,
}

impl CellGroupArchiveRegistry {
    pub(in crate::raft::cell_groups) fn capture_payload_capacity(
        &mut self,
        capture: super::capacity::Capture,
    ) {
        if let Some(pool) = &mut self.archive.payloads {
            // Only this publication's registry clone receives the hint. Its
            // original bank and namespace capabilities stay shared; caller
            // pools and previously retained archive contexts stay unchanged.
            Arc::make_mut(pool).capture_capacity(capture);
        }
    }
}

fn encode(value: &impl Serialize, limit: usize) -> Result<Vec<u8>> {
    let mut output = super::checkpoint::Bounded {
        bytes: Vec::new(),
        limit,
    };
    serde_json::to_writer(&mut output, value).map_err(|_| CellGroupArchiveError::Limit)?;
    Ok(output.bytes)
}

fn check_registry_version(version: &UpdateVersion) -> Result<()> {
    if version.e_tag.as_ref().is_some_and(String::is_empty)
        || version.version.as_ref().is_some_and(String::is_empty)
        || version.e_tag.as_ref().map_or(0, String::len)
            + version.version.as_ref().map_or(0, String::len)
            > 8192
        || (version.e_tag.is_none() && version.version.is_none())
    {
        return Err(CellGroupArchiveError::Invalid(
            "archive registry conditional version",
        ));
    }
    Ok(())
}

impl CellGroupArchive {
    /// Preparation performs no storage mutation. The execution domain supplies
    /// randomness; the caller durably records the complete result before create.
    pub async fn prepare_registry_creation(
        &self,
        domain: &impl CellGroupArchiveExecution,
        route: GroupRoute,
    ) -> Result<PreparedCellGroupArchiveCreation> {
        domain
            .run(async {
                let mut id = [0; 32];
                crate::asyncrt::rng("cell-group-archive-registry").fill_bytes(&mut id);
                let creation = CellGroupArchiveCreation {
                    domain: IDENTITY_DOMAIN.into(),
                    id,
                    route,
                };
                creation.check(self.history)?;
                Ok(PreparedCellGroupArchiveCreation {
                    archive: self.clone(),
                    identity: creation,
                })
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }

    async fn create_registry(
        &self,
        domain: &impl CellGroupArchiveExecution,
        creation: &CellGroupArchiveCreation,
    ) -> Result<CellGroupArchiveRegistry> {
        domain
            .run(async {
                let _io = self.admit()?;
                creation.check(self.history)?;
                let registry = CellGroupArchiveRegistry {
                    archive: self.clone(),
                    identity: creation.clone(),
                };
                if self
                    .read_versioned(&registry.path("registry"), MAX_CONTROL_BYTES)
                    .await?
                    .is_some()
                {
                    registry.load().await?;
                    return Ok(registry);
                }
                let bytes = encode(creation, MAX_CONTROL_BYTES)?;
                // Only a confirmed exclusive identity creation can initialize the
                // counter. An existing identity may be reconciled only by opening
                // valid established state, never by recreating a missing registry.
                match registry.write("identity", bytes, PutMode::Create).await {
                    Ok(()) => (),
                    Err(_) => {
                        registry
                            .load()
                            .await
                            .map_err(|_| CellGroupArchiveError::Unconfirmed)?;
                        return Ok(registry);
                    }
                }
                let desired = encode(&State::empty(creation.clone()), MAX_CONTROL_BYTES)?;
                let outcome = registry.write("registry", desired, PutMode::Create).await;
                match registry.load().await {
                    Ok(_) => Ok(registry),
                    Err(_) => outcome.and(Err(CellGroupArchiveError::Unconfirmed)),
                }
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }

    /// Initialize a fresh replacement whose exact namespace binding is already
    /// selected under the managed recovery fence. Write the empty counter
    /// before publishing its immutable identity so either partial setup can
    /// be reopened. An established identity still forbids counter recreation.
    pub(crate) async fn initialize_recovery_registry(
        &self,
        domain: &impl CellGroupArchiveExecution,
        expected: &CellGroupArchiveCreation,
    ) -> Result<CellGroupArchiveRegistry> {
        domain
            .run(async {
                let _io = self.admit()?;
                expected.check(self.history)?;
                let registry = CellGroupArchiveRegistry {
                    archive: self.clone(),
                    identity: expected.clone(),
                };
                if self
                    .read_versioned(&registry.path("identity"), MAX_CONTROL_BYTES)
                    .await?
                    .is_some()
                {
                    registry.load().await?;
                    return Ok(registry);
                }

                let empty = encode(&State::empty(expected.clone()), MAX_CONTROL_BYTES)?;
                let key = registry.path("registry");
                let existing = self.read_versioned(&key, MAX_CONTROL_BYTES).await?;
                let (state, version) = match existing {
                    Some(existing) => existing,
                    None => {
                        let outcome = registry
                            .write("registry", empty.clone(), PutMode::Create)
                            .await;
                        self.read_versioned(&key, MAX_CONTROL_BYTES)
                            .await?
                            .ok_or_else(|| {
                                outcome.err().unwrap_or(CellGroupArchiveError::Unconfirmed)
                            })?
                    }
                };
                check_registry_version(&version)?;
                // A concurrent controller may have established this identity
                // and published later state. Only an exact empty state can
                // receive a new identity; any other state must already open.
                if state == empty {
                    let bytes = encode(expected, MAX_CONTROL_BYTES)?;
                    let outcome = registry.write("identity", bytes, PutMode::Create).await;
                    match registry.load().await {
                        Ok(_) => (),
                        Err(CellGroupArchiveError::MissingRegistry) => {
                            return outcome.and(Err(CellGroupArchiveError::Unconfirmed));
                        }
                        Err(error) => return Err(error),
                    }
                } else {
                    registry.load().await?;
                }
                Ok(registry)
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }

    /// Open established state. Missing identity/state and malformed conditional
    /// versions refuse; opening never allocates or repairs a missing record.
    pub async fn open_registry(
        &self,
        domain: &impl CellGroupArchiveExecution,
        expected: &CellGroupArchiveCreation,
    ) -> Result<CellGroupArchiveRegistry> {
        domain
            .run(async {
                let _io = self.admit()?;
                expected.check(self.history)?;
                let registry = CellGroupArchiveRegistry {
                    archive: self.clone(),
                    identity: expected.clone(),
                };
                registry.load().await?;
                Ok(registry)
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }
}

impl CellGroupArchiveRegistry {
    pub fn archive(&self) -> &CellGroupArchive {
        &self.archive
    }

    pub fn route(&self) -> &GroupRoute {
        &self.identity.route
    }

    pub fn creation(&self) -> &CellGroupArchiveCreation {
        &self.identity
    }

    pub(super) fn id(&self) -> [u8; 32] {
        self.identity.id
    }

    fn path(&self, name: &str) -> Path {
        self.archive.prefix.child("ownership").child(name)
    }

    async fn write(&self, name: &str, bytes: Vec<u8>, mode: PutMode) -> Result<()> {
        let span = tracing::trace_span!(
            target: "cellule::raft::archive_store", "control_put",
            group = ?self.archive.history.group,
            kind = name,
            bytes = bytes.len(),
            conditional_update = matches!(&mode, PutMode::Update(_)),
        );
        self.archive
            .io(async {
                self.archive
                    .store
                    .put_opts(&self.path(name), bytes.into(), PutOptions::from(mode))
                    .await
                    .map_err(CellGroupArchiveError::Storage)?;
                Ok(())
            })
            .instrument(span)
            .await
    }

    /// Both control objects. Every operation that opens the registry or
    /// prepares an allocation starts from this complete observation.
    async fn load(&self) -> Result<(State, UpdateVersion)> {
        let identity_path = self.path("identity");
        let registry_path = self.path("registry");
        // Both bounded bodies fit the existing eight-chunk I/O workspace.
        // Identity is immutable; state still binds that exact expected identity
        // and its own conditional version. Join both reads on ordinary errors
        // before releasing the caller's admission, including unread peer bodies.
        let (identity, registry) = futures_util::future::join(
            self.archive
                .read_versioned(&identity_path, MAX_CONTROL_BYTES),
            self.archive
                .read_versioned(&registry_path, MAX_CONTROL_BYTES),
        )
        .await;
        let identity = identity?.ok_or(CellGroupArchiveError::MissingRegistry)?.0;
        if identity != encode(&self.identity, MAX_CONTROL_BYTES)? {
            return Err(CellGroupArchiveError::Invalid(
                "archive registry identity changed",
            ));
        }
        self.decode(registry?)
    }

    /// The mutable record alone, for the steps of an operation that already
    /// began with `load`. The identity object is immutable, and this record
    /// embeds the complete identity, which `check` compares.
    async fn load_state(&self) -> Result<(State, UpdateVersion)> {
        self.decode(
            self.archive
                .read_versioned(&self.path("registry"), MAX_CONTROL_BYTES)
                .await?,
        )
    }

    fn decode(&self, registry: Option<(Vec<u8>, UpdateVersion)>) -> Result<(State, UpdateVersion)> {
        let (bytes, version) = registry.ok_or(CellGroupArchiveError::MissingRegistry)?;
        check_registry_version(&version)?;
        let state: State = serde_json::from_slice(&bytes)
            .map_err(|_| CellGroupArchiveError::Invalid("archive registry encoding"))?;
        state.check(&self.identity)?;
        Ok((state, version))
    }

    pub async fn prepare_upload(
        &self,
        domain: &impl CellGroupArchiveExecution,
    ) -> Result<CellGroupArchiveIntent> {
        domain
            .run(async {
                let _io = self.archive.admit()?;
                let state = self.load().await?.0;
                self.intent(
                    &state,
                    Action::Reserve {
                        parent: state.selected.clone(),
                    },
                )
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }

    /// Select one allocation from the same registry state that binds its intent.
    /// A follower may bootstrap only when that state has no selected root.
    pub(in crate::raft::cell_groups) async fn prepare_archive_allocation(
        &self,
        domain: &impl CellGroupArchiveExecution,
        publishing: bool,
        should_acquire: impl FnOnce(&GroupManifest) -> bool + Send,
    ) -> Result<(CellGroupArchiveAllocationPlan, AllocationStart<'_>)> {
        domain
            .run(async {
                let permit = self.archive.admit()?;
                let (state, version) = self.load().await?;
                let acquire = if let Some(root) = &state.selected {
                    // Preserve the hold preflight even when publication needs a new cut.
                    let acquisition =
                        self.intent(&state, Action::Acquire { root: root.clone() })?;
                    if should_acquire(&root.marker) {
                        Some(acquisition)
                    } else if !publishing {
                        return Err(CellGroupArchiveError::Busy);
                    } else {
                        None
                    }
                } else {
                    None
                };
                let plan = match acquire {
                    Some(intent) => CellGroupArchiveAllocationPlan::Acquire(intent),
                    None => CellGroupArchiveAllocationPlan::Upload(self.intent(
                        &state,
                        Action::Reserve {
                            parent: state.selected.clone(),
                        },
                    )?),
                };
                let (CellGroupArchiveAllocationPlan::Acquire(intent)
                | CellGroupArchiveAllocationPlan::Upload(intent)) = &plan;
                let start = AllocationStart {
                    registry: self,
                    digest: intent.digest()?,
                    observed: Box::new((state, version)),
                    permit,
                };
                Ok((plan, start))
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }

    /// Prepare a successor only when fresh registry state proves that the old
    /// reservation cannot allocate now or through a delayed CAS. This grants
    /// no permission to replace a ticket or an uncertain publication.
    pub(in crate::raft::cell_groups) async fn renew_superseded_reservation(
        &self,
        domain: &impl CellGroupArchiveExecution,
        original: &CellGroupArchiveIntent,
        current: &GroupManifest,
    ) -> Result<Option<CellGroupArchiveAllocationPlan>> {
        domain
            .run(async {
                let _io = self.archive.admit()?;
                let state = self.load().await?.0;
                if !state.reservation_superseded(original)? {
                    return Ok(None);
                }
                if let Some(root) = state
                    .selected
                    .as_ref()
                    .filter(|root| &root.marker == current)
                {
                    self.intent(&state, Action::Acquire { root: root.clone() })
                        .map(CellGroupArchiveAllocationPlan::Acquire)
                        .map(Some)
                } else {
                    self.intent(
                        &state,
                        Action::Reserve {
                            parent: state.selected.clone(),
                        },
                    )
                    .map(CellGroupArchiveAllocationPlan::Upload)
                    .map(Some)
                }
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }

    pub async fn reserve(
        &self,
        domain: &impl CellGroupArchiveExecution,
        intent: &CellGroupArchiveIntent,
    ) -> Result<CellGroupArchiveUploadTicket> {
        self.reserve_from(domain, intent, None).await
    }

    pub(in crate::raft::cell_groups) async fn reserve_from(
        &self,
        domain: &impl CellGroupArchiveExecution,
        intent: &CellGroupArchiveIntent,
        start: Option<AllocationStart<'_>>,
    ) -> Result<CellGroupArchiveUploadTicket> {
        if !matches!(intent.action, Action::Reserve { .. }) {
            return Err(CellGroupArchiveError::Invalid("upload intent purpose"));
        }
        domain
            .run(async {
                match self.allocate_from(intent, start).await? {
                    Allocation::Upload(ticket) => Ok(ticket),
                    _ => Err(CellGroupArchiveError::Invalid("upload allocation purpose")),
                }
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }

    pub async fn prepare_acquire(
        &self,
        domain: &impl CellGroupArchiveExecution,
    ) -> Result<CellGroupArchiveIntent> {
        domain
            .run(async {
                let _io = self.archive.admit()?;
                let state = self.load().await?.0;
                let root = state
                    .selected
                    .clone()
                    .ok_or(CellGroupArchiveError::Unconfirmed)?;
                self.intent(&state, Action::Acquire { root })
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }

    pub async fn acquire(
        &self,
        domain: &impl CellGroupArchiveExecution,
        intent: &CellGroupArchiveIntent,
    ) -> Result<CellGroupArchiveHold> {
        self.acquire_from(domain, intent, None).await
    }

    pub(in crate::raft::cell_groups) async fn acquire_from(
        &self,
        domain: &impl CellGroupArchiveExecution,
        intent: &CellGroupArchiveIntent,
        start: Option<AllocationStart<'_>>,
    ) -> Result<CellGroupArchiveHold> {
        if !matches!(intent.action, Action::Acquire { .. }) {
            return Err(CellGroupArchiveError::Invalid("acquire intent purpose"));
        }
        domain
            .run(async {
                match self.allocate_from(intent, start).await? {
                    Allocation::Hold(hold) => Ok(*hold),
                    _ => Err(CellGroupArchiveError::Invalid("hold allocation purpose")),
                }
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }

    pub(crate) async fn acquire_outcome(
        &self,
        domain: &impl CellGroupArchiveExecution,
        intent: &CellGroupArchiveIntent,
    ) -> Result<CellGroupArchiveAcquireOutcome> {
        intent.acquire_marker()?;
        domain
            .run(async {
                let _io = self.archive.admit()?;
                self.load().await?.0.acquire_outcome(intent)
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }

    fn intent(&self, state: &State, action: Action) -> Result<CellGroupArchiveIntent> {
        let mut nonce = [0; 32];
        crate::asyncrt::rng("cell-group-archive-intent").fill_bytes(&mut nonce);
        let intent = CellGroupArchiveIntent {
            domain: INTENT_DOMAIN.into(),
            registry: self.identity.id,
            revision: state
                .revision
                .checked_add(1)
                .ok_or(CellGroupArchiveError::Limit)?,
            nonce,
            action,
        };
        let mut proposed = state.clone();
        proposed.allocate(&intent)?;
        proposed.check(&self.identity)?;
        Ok(intent)
    }

    async fn allocate_from(
        &self,
        intent: &CellGroupArchiveIntent,
        start: Option<AllocationStart<'_>>,
    ) -> Result<Allocation> {
        let (_io, observed) = match start {
            Some(start) => {
                if !std::ptr::eq(self, start.registry) || intent.digest()? != start.digest {
                    return Err(CellGroupArchiveError::Conflict);
                }
                (start.permit, Some(start.observed))
            }
            None => (self.archive.admit()?, None),
        };
        self.commit_from(intent, observed).await
    }

    pub(super) async fn commit(&self, intent: &CellGroupArchiveIntent) -> Result<Allocation> {
        self.commit_from(intent, None).await
    }

    async fn commit_from(
        &self,
        intent: &CellGroupArchiveIntent,
        mut candidate: Option<Box<(State, UpdateVersion)>>,
    ) -> Result<Allocation> {
        if intent.registry != self.identity.id {
            return Err(CellGroupArchiveError::Conflict);
        }
        let attempts = if matches!(intent.action, Action::Publish { .. }) {
            8
        } else {
            1
        };
        for _ in 0..attempts {
            // Only a fresh observation can establish an earlier success.
            // A candidate must win the exact version CAS below.
            let (mut state, version) = match candidate.take() {
                Some(pair) => *pair,
                None => {
                    let pair = self.load_state().await?;
                    if let Some(result) = pair.0.reconcile(intent)? {
                        return Ok(result);
                    }
                    pair
                }
            };
            let revision = state.revision;
            let allocation = state.allocate(intent)?;
            state.check(&self.identity)?;
            let outcome = self
                .write(
                    "registry",
                    encode(&state, MAX_CONTROL_BYTES)?,
                    PutMode::Update(version),
                )
                .await;
            // The store replaced exactly the version read above with exactly
            // this state. Any other answer, including a lost one, says nothing
            // about the record and needs a fresh observation of it.
            if outcome.is_ok() {
                return Ok(allocation);
            }
            let (observed, version) = self
                .load_state()
                .await
                .map_err(|_| CellGroupArchiveError::Unconfirmed)?;
            if let Some(result) = observed.reconcile(intent)? {
                return Ok(result);
            }
            if !matches!(
                outcome,
                Err(CellGroupArchiveError::Storage(
                    object_store::Error::Precondition { .. }
                        | object_store::Error::AlreadyExists { .. }
                ))
            ) {
                return Err(CellGroupArchiveError::Unconfirmed);
            }
            if observed.revision <= revision {
                break;
            }
            // A confirmed CAS loss can retry the same live publication. The
            // next attempt rechecks the exact pending ticket and selected cut.
            candidate = Some(Box::new((observed, version)));
        }
        Err(CellGroupArchiveError::Conflict)
    }

    pub(super) async fn prepare_publish(
        &self,
        ticket: CellGroupArchiveUploadTicket,
        root: Descriptor,
    ) -> Result<CellGroupArchiveIntent> {
        let state = self.load_state().await?.0;
        self.intent(&state, Action::Publish { ticket, root })
    }

    pub(super) async fn publication_hold(
        &self,
        intent: &CellGroupArchiveIntent,
    ) -> Result<CellGroupArchiveHold> {
        if !matches!(intent.action, Action::Publish { .. }) {
            return Err(CellGroupArchiveError::Invalid("publication intent purpose"));
        }
        match self.load_state().await?.0.reconcile(intent)? {
            Some(Allocation::Hold(hold)) => Ok(*hold),
            _ => Err(CellGroupArchiveError::Expired),
        }
    }

    pub(super) async fn pending(&self, ticket: &CellGroupArchiveUploadTicket) -> Result<Pending> {
        if ticket.registry != self.identity.id {
            return Err(CellGroupArchiveError::Conflict);
        }
        self.load_state()
            .await?
            .0
            .pending
            .iter()
            .find(|p| &p.ticket == ticket)
            .cloned()
            .ok_or(CellGroupArchiveError::Expired)
    }

    /// Check both protections against one live version before successor I/O.
    pub(super) async fn pending_parent(
        &self,
        ticket: &CellGroupArchiveUploadTicket,
        hold: &CellGroupArchiveHold,
    ) -> Result<Descriptor> {
        if ticket.registry != self.identity.id || hold.registry != self.identity.id {
            return Err(CellGroupArchiveError::Conflict);
        }
        let state = self.load_state().await?.0;
        if !state.pending.iter().any(|p| &p.ticket == ticket) || !state.retains(hold) {
            return Err(CellGroupArchiveError::Expired);
        }
        Ok(hold.root.clone())
    }

    pub(super) async fn protection(&self) -> Result<Protection> {
        let state = self.load().await?.0;
        Ok(Protection {
            revision: state.revision,
            roots: state.roots(),
            pending_generations: state.pending.iter().map(|p| p.ticket.generation).collect(),
        })
    }

    pub(super) async fn referenced(&self, hold: &CellGroupArchiveHold) -> Result<Descriptor> {
        Ok(self.referenced_anchored(hold, None).await?.0)
    }

    /// The held root and, from the same observation, whether `anchor` is held.
    pub(super) async fn referenced_anchored(
        &self,
        hold: &CellGroupArchiveHold,
        anchor: Option<&CellGroupArchiveHold>,
    ) -> Result<(Descriptor, bool)> {
        if hold.registry != self.identity.id {
            return Err(CellGroupArchiveError::Conflict);
        }
        let state = self.load_state().await?.0;
        if !state.retains(hold) {
            return Err(CellGroupArchiveError::Expired);
        }
        Ok((hold.root.clone(), self.holds(&state, anchor)))
    }

    /// Whether this registry state still holds `anchor`. Hold identities are
    /// fresh registry revisions and are never reissued after retirement, so a
    /// hold present in two observations was present at every moment between.
    fn holds(&self, state: &State, anchor: Option<&CellGroupArchiveHold>) -> bool {
        anchor.is_some_and(|anchor| anchor.registry == self.identity.id && state.retains(anchor))
    }

    /// Per-group reuse of objects that this binding's completed verifications
    /// read. Only the node controller's archive job holds one.
    pub(in crate::raft::cell_groups) fn object_reuse(&self) -> super::ObjectReuse {
        super::ObjectReuse::new(self.archive.reuse.clone())
    }

    /// A held historical root is insufficient when recovery must cover every
    /// S3-acknowledged write. Require the exact independently retained head.
    pub(crate) async fn require_selected_hold(
        &self,
        domain: &impl CellGroupArchiveExecution,
        hold: &CellGroupArchiveHold,
    ) -> Result<()> {
        domain
            .run(async {
                let _io = self.archive.admit()?;
                if hold.registry != self.identity.id {
                    return Err(CellGroupArchiveError::Conflict);
                }
                let state = self.load().await?.0;
                if state.selected.as_ref() != Some(&hold.root) {
                    return Err(CellGroupArchiveError::Conflict);
                }
                if !state.retains(hold) {
                    return Err(CellGroupArchiveError::Expired);
                }
                Ok(())
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }

    /// Freeze the latest head in the same CAS used by every archive publisher.
    /// Only the directory's already-selected recovery intent may call this.
    pub(crate) async fn freeze_recovery(
        &self,
        domain: &impl CellGroupArchiveExecution,
        owner: [u8; 32],
    ) -> Result<CellGroupArchiveHold> {
        domain
            .run(async {
                let _io = self.archive.admit()?;
                for _ in 0..8 {
                    let (mut state, version) = self.load().await?;
                    if let Some(hold) = state.recovery_hold(owner)? {
                        return Ok(hold);
                    }
                    state.freeze_recovery(owner)?;
                    state.check(&self.identity)?;
                    let outcome = self
                        .write(
                            "registry",
                            encode(&state, MAX_CONTROL_BYTES)?,
                            PutMode::Update(version),
                        )
                        .await;
                    let (observed, _) = self
                        .load()
                        .await
                        .map_err(|_| CellGroupArchiveError::Unconfirmed)?;
                    if let Some(hold) = observed.recovery_hold(owner)? {
                        return Ok(hold);
                    }
                    if !matches!(
                        outcome,
                        Err(CellGroupArchiveError::Storage(
                            object_store::Error::Precondition { .. }
                                | object_store::Error::AlreadyExists { .. }
                        ))
                    ) {
                        return Err(CellGroupArchiveError::Unconfirmed);
                    }
                }
                Err(CellGroupArchiveError::Conflict)
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }

    pub(crate) async fn require_recovery_hold(
        &self,
        domain: &impl CellGroupArchiveExecution,
        owner: [u8; 32],
        hold: &CellGroupArchiveHold,
    ) -> Result<()> {
        domain
            .run(async {
                let _io = self.archive.admit()?;
                if self.load().await?.0.recovery_hold(owner)?.as_ref() != Some(hold) {
                    return Err(CellGroupArchiveError::Conflict);
                }
                Ok(())
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }

    pub(crate) async fn require_retained_hold(
        &self,
        domain: &impl CellGroupArchiveExecution,
        hold: &CellGroupArchiveHold,
    ) -> Result<()> {
        domain
            .run(async {
                let _io = self.archive.admit()?;
                self.referenced(hold).await?;
                Ok(())
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }

    pub async fn release(
        &self,
        domain: &impl CellGroupArchiveExecution,
        hold: &CellGroupArchiveHold,
    ) -> Result<()> {
        if hold.registry != self.identity.id {
            return Err(CellGroupArchiveError::Conflict);
        }
        domain
            .run(self.retire(Some(hold), None))
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }

    pub(crate) async fn cancel_acquire(
        &self,
        domain: &impl CellGroupArchiveExecution,
        intent: &CellGroupArchiveIntent,
    ) -> Result<()> {
        domain
            .run(self.retire_allocation(|state| state.cancel_acquire(intent)))
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }

    pub async fn abort(
        &self,
        domain: &impl CellGroupArchiveExecution,
        ticket: &CellGroupArchiveUploadTicket,
    ) -> Result<()> {
        if ticket.registry != self.identity.id {
            return Err(CellGroupArchiveError::Conflict);
        }
        domain
            .run(self.retire(None, Some(ticket)))
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }

    async fn retire(
        &self,
        hold: Option<&CellGroupArchiveHold>,
        ticket: Option<&CellGroupArchiveUploadTicket>,
    ) -> Result<()> {
        self.retire_allocation(|state| state.retire(hold, ticket))
            .await
    }

    async fn retire_allocation(
        &self,
        retire: impl Fn(&mut State) -> Result<bool> + Send,
    ) -> Result<()> {
        let _io = self.archive.admit()?;
        let (mut state, mut version) = self.load_state().await?;
        if !retire(&mut state)? {
            return Ok(());
        }
        for _ in 0..8 {
            state.check(&self.identity)?;
            let outcome = self
                .write(
                    "registry",
                    encode(&state, MAX_CONTROL_BYTES)?,
                    PutMode::Update(version),
                )
                .await;
            // As in `commit`: a confirmed replacement is the observation.
            if outcome.is_ok() {
                return Ok(());
            }
            let (mut observed, token) = self
                .load_state()
                .await
                .map_err(|_| CellGroupArchiveError::Unconfirmed)?;
            if !retire(&mut observed)? {
                return Ok(());
            }
            if matches!(
                outcome,
                Err(CellGroupArchiveError::Storage(
                    object_store::Error::Precondition { .. }
                        | object_store::Error::AlreadyExists { .. }
                ))
            ) {
                state = observed;
                version = token;
                continue;
            }
            return Err(CellGroupArchiveError::Unconfirmed);
        }
        Err(CellGroupArchiveError::Conflict)
    }
}
