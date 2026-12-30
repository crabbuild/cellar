// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Compiled Raft operations and their private application callbacks.

use super::{
    native_cell::{CellRpcActivation, CellRpcFactory, CellRpcMethod, NativeCellFactory},
    CommandId, Durability,
};
use crate::application::{cell_queue, HandlerFuture};
use crate::raft::version::CellVersionObservation;
use crate::storage::{CommandInputs, CommandTransaction, ImmutableQuery, QueryFrame};
use cellule_logic::{
    cell_group::{CellHistory, RouteEpoch},
    NamespaceMode,
};
use futures_util::FutureExt;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    sync::Arc,
    task::{Context as TaskContext, Poll},
};

thread_local! { static CALLBACK_ACTIVE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) }; }
thread_local! { static FRAMEWORK_DISPATCH: std::cell::Cell<bool> = const { std::cell::Cell::new(false) }; }

pub(crate) fn require_framework_dispatch() -> anyhow::Result<()> {
    anyhow::ensure!(
        FRAMEWORK_DISPATCH.with(std::cell::Cell::get),
        super::CommandFailure::UnsupportedCapability
    );
    Ok(())
}

pub(crate) fn callback_active() -> bool {
    CALLBACK_ACTIVE.with(std::cell::Cell::get)
}

/// The private SDK adapter alone polls under this scope, after its source root
/// is proven. Entry and return use the same live source permit. Application SQL
/// callbacks retain the ordinary dispatch refusal.
pub(crate) fn framework_dispatch<T>(
    permit: &crate::application::storage::RaftDispatchPermit,
    callback: impl FnOnce() -> T,
) -> anyhow::Result<T> {
    with_framework_dispatch(|| permit.check(), callback)
}

fn with_framework_dispatch<T>(
    check: impl Fn() -> anyhow::Result<()>,
    callback: impl FnOnce() -> T,
) -> anyhow::Result<T> {
    check()?;

    struct Restore(bool, bool);

    impl Drop for Restore {
        fn drop(&mut self) {
            CALLBACK_ACTIVE.with(|active| active.set(self.0));
            FRAMEWORK_DISPATCH.with(|active| active.set(self.1));
        }
    }
    let result = {
        let _restore = Restore(
            CALLBACK_ACTIVE.with(|active| active.replace(false)),
            FRAMEWORK_DISPATCH.with(|active| active.replace(true)),
        );
        callback()
    };
    // A single poll can cross the original deadline or lose its source fence.
    // Restore the caller's scope before validating and possibly dropping its
    // result. Refusing that result does not undo an entered child operation.
    check()?;
    Ok(result)
}

#[cfg(test)]
#[path = "framework_dispatch_tests.rs"]
mod framework_dispatch_tests;

struct CallbackGuard;

impl CallbackGuard {
    fn enter() -> anyhow::Result<Self> {
        if CALLBACK_ACTIVE.with(|active| active.replace(true)) {
            anyhow::bail!(super::CommandFailure::UnsupportedCapability);
        }
        Ok(Self)
    }
}

impl Drop for CallbackGuard {
    fn drop(&mut self) {
        CALLBACK_ACTIVE.with(|active| active.set(false));
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OperationKind {
    Command,
    Query,
}

/// Ingress and destination both check the operation's kind and compiled digest
/// before running application code. A version token is not access permission.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperationContract {
    pub operation: String,
    pub kind: OperationKind,
    pub digest: [u8; 32],
}

/// Digest of the exact normalized input bytes sent by native or HTTP ingress.
/// Operation and contract identity are separately retained in the receipt.
pub fn command_request_digest(input: &[u8]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"cellule-raft-command-input-1");
    hash.update((input.len() as u64).to_be_bytes());
    hash.update(input);
    hash.finalize().into()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RegistrationError {
    Invalid(&'static str),
    Duplicate(String),
    Limit,
    UnknownClass(String),
    UnsupportedFactory(String),
    WrongMode { class: String, mode: NamespaceMode },
    UnknownOperation(String),
    KindMismatch,
    ContractMismatch,
}

impl fmt::Display for RegistrationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Raft registration: {self:?}")
    }
}

impl std::error::Error for RegistrationError {}

/// Borrowed for one synchronous command transaction. This context has no
/// outbound network, cell-call or task-spawn capability. SQL and KV are
/// scoped to the private command transaction.
/// Explicitly declared alarms persist intents through the command transaction.
/// Native code is trusted; this contract is not an operating-system sandbox.
/// Mutable Fleet capabilities are absent from this context, including bindings
/// declared elsewhere in a mixed Fleet/Raft native application.
///
/// ```compile_fail
/// use cellule::sdk::consensus::CommandContext;
/// fn workflow(context: &CommandContext<'_>) { let _ = context.workflow("FLOW"); }
/// ```
/// ```compile_fail
/// use cellule::sdk::consensus::CommandContext;
/// fn queue(context: &CommandContext<'_>) { let _ = context.queue("JOBS"); }
/// ```
/// ```compile_fail
/// use cellule::sdk::consensus::CommandContext;
/// fn container(context: &CommandContext<'_>) { let _ = context.container(); }
/// ```
/// ```compile_fail
/// use cellule::sdk::consensus::CommandContext;
/// fn socket(context: &CommandContext<'_>) { let _ = context.websocket_pair(); }
/// ```
pub struct CommandContext<'a> {
    scope: &'a CellHistory,
    command: CommandId,
    transaction: &'a CommandTransaction<'a>,
    blobs: Option<super::RaftBlobLimits>,
    alarm_limits: Option<super::RaftAlarmLimits>,
    alarm_names: &'a BTreeSet<String>,
    durability: Durability,
    schema_digest: [u8; 32],
    definition_digest: [u8; 32],
    outbox: Option<&'a super::RaftOutbox>,
}

impl<'a> CommandContext<'a> {
    pub fn identity(&self) -> &CellHistory {
        self.scope
    }

    pub fn command(&self) -> CommandId {
        self.command
    }

    pub fn schema_digest(&self) -> [u8; 32] {
        self.schema_digest
    }

    pub(crate) fn definition_digest(&self) -> [u8; 32] {
        self.definition_digest
    }

    pub(crate) fn durability(&self) -> Durability {
        self.durability
    }

    pub fn inputs(&self) -> CommandInputs {
        self.transaction.inputs()
    }

    /// SQL runs inside the framework's receipt transaction. The connection and
    /// commit/rollback operations are never exposed to the callback.
    pub fn sql(&self) -> &CommandTransaction<'a> {
        self.transaction
    }

    /// Access SQL and KV storage inside this command's private transaction.
    /// The view expires when the command callback ends. Successful local
    /// operations are included in the command receipt's durability proof.
    pub fn storage(&self) -> anyhow::Result<crate::application::Storage> {
        self.transaction.storage()
    }

    /// Retain actual immutable bytes in this command's transaction. Returned
    /// references supply no durability proof before the command commits.
    pub fn put_blob(&self, bytes: &[u8]) -> anyhow::Result<super::RaftBlobReference> {
        crate::raft::effects::put_blob(
            &*self.transaction.framework()?,
            self.blobs
                .ok_or(super::CommandFailure::UnsupportedCapability)?,
            bytes,
        )
    }

    pub fn blob(&self, reference: super::RaftBlobReference) -> anyhow::Result<Vec<u8>> {
        crate::raft::effects::get_blob(
            &*self.transaction.framework()?,
            self.blobs
                .ok_or(super::CommandFailure::UnsupportedCapability)?,
            reference,
        )
    }
}

impl CommandContext<'_> {
    /// Append immutable bytes to a declared delivery lane in this transaction.
    /// The returned lane sequence supplies no commit or external-effect proof.
    pub fn emit(&self, lane: &str, payload: &[u8]) -> anyhow::Result<u64> {
        self.outbox
            .ok_or(super::CommandFailure::UnsupportedCapability)?
            .emit(self, lane, payload)
    }

    /// Arm a declared alarm in this transaction. Only its committed generation
    /// can fire; setting it again replaces the previously selected generation.
    pub fn set_alarm(
        &self,
        name: &str,
        due_unix_millis: u64,
        payload: &[u8],
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.alarm_names.contains(name),
            super::CommandFailure::UnsupportedCapability
        );
        crate::raft::effects::alarm::arm(
            self,
            self.durability,
            name,
            due_unix_millis,
            payload,
            self.alarm_limits
                .ok_or(super::CommandFailure::UnsupportedCapability)?,
        )
    }

    pub fn cancel_alarm(&self, name: &str) -> anyhow::Result<bool> {
        anyhow::ensure!(
            self.alarm_names.contains(name),
            super::CommandFailure::UnsupportedCapability
        );
        crate::raft::effects::alarm::cancel(&*self.transaction.framework()?, name)
    }
}

/// A pinned, read-only committed image. The host establishes consistency before
/// constructing this context. Query code cannot open or migrate writable state.
pub struct QueryContext<'a> {
    observation: &'a CellVersionObservation,
    frame: &'a QueryFrame,
    blobs: Option<super::RaftBlobLimits>,
    outbox: Option<&'a super::RaftOutbox>,
    schema: [u8; 32],
    sandbox_catalog: bool,
}

impl QueryContext<'_> {
    /// Read parent lifecycle metadata from this exact immutable image without
    /// constructing a business cell or granting child execution authority.
    pub fn sandbox_parent(
        &self,
    ) -> anyhow::Result<Option<crate::application::containers::SandboxParent>> {
        anyhow::ensure!(
            self.sandbox_catalog,
            super::CommandFailure::UnsupportedCapability
        );
        crate::storage::sandbox_shared::query_parent(
            self.frame.database().connection(),
            self.identity(),
        )
    }

    /// Whether deletion or terminal durability confirmation still needs work.
    /// Periodic observation of a healthy active parent is not cleanup debt.
    pub fn sandbox_cleanup_pending(&self) -> anyhow::Result<bool> {
        anyhow::ensure!(
            self.sandbox_catalog,
            super::CommandFailure::UnsupportedCapability
        );
        crate::storage::sandbox_shared::query_cleanup_pending(
            self.frame.database().connection(),
            self.identity(),
        )
    }

    /// Read one retained named generation from the same committed image.
    pub fn sandbox_allocation(
        &self,
        name: &str,
    ) -> anyhow::Result<Option<crate::application::containers::SandboxAllocation>> {
        anyhow::ensure!(
            self.sandbox_catalog,
            super::CommandFailure::UnsupportedCapability
        );
        crate::storage::sandbox_shared::query_allocation(
            self.frame.database().connection(),
            self.identity(),
            name,
        )
    }

    pub(super) fn result_limit(&self) -> usize {
        self.frame.database().result_limit()
    }

    pub(super) fn sql_ingress_sequence(&self, input: &[u8]) -> anyhow::Result<Vec<u8>> {
        super::sql_ingress_identity::observe(
            self.frame.database().connection(),
            self.observation.version.sequence.get(),
            input,
        )
    }

    pub fn outbox_progress(&self, lane: &str) -> anyhow::Result<super::RaftOutboxProgress> {
        crate::raft::effects::outbox::progress(
            self.frame.database().connection(),
            self.outbox
                .ok_or(super::CommandFailure::UnsupportedCapability)?,
            self.identity(),
            self.schema,
            lane,
        )
    }

    pub fn identity(&self) -> &CellHistory {
        &self.observation.version.history
    }

    /// Logical version and original commit witness of the selected immutable image.
    pub fn version(&self) -> &CellVersionObservation {
        self.observation
    }

    /// Read SQL and KV from the same committed image as this query's version.
    /// Storage views expire when the callback returns and refuse mutations.
    pub fn storage(&self) -> crate::application::Storage {
        self.frame.storage()
    }

    /// Read the named facet database from the same committed image selected
    /// for this query. An absent facet returns `None`.
    pub fn read_facet_database<T>(
        &self,
        path: &[&str],
        callback: impl FnOnce(&super::FacetDatabase) -> anyhow::Result<T>,
    ) -> anyhow::Result<Option<T>> {
        crate::storage::raft_facets::read(self.frame.database().connection(), path, callback)
    }

    /// Read only bytes present in this query's pinned committed generation.
    pub fn blob(&self, reference: super::RaftBlobReference) -> anyhow::Result<Vec<u8>> {
        crate::raft::effects::get_blob(
            self.frame.database().connection(),
            self.blobs
                .ok_or(super::CommandFailure::UnsupportedCapability)?,
            reference,
        )
    }

    pub fn query_row<T>(
        &self,
        sql: &str,
        params: impl rusqlite::Params,
        read: impl FnOnce(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
    ) -> anyhow::Result<T> {
        self.frame.database().query_row(sql, params, read)
    }

    pub(super) fn connection(&self) -> &rusqlite::Connection {
        self.frame.database().connection()
    }
}

type CommandCallback =
    dyn for<'a> Fn(&CommandContext<'a>, &[u8]) -> anyhow::Result<Vec<u8>> + Send + Sync;
type QueryCallback =
    dyn for<'a> Fn(&QueryContext<'a>, &[u8]) -> anyhow::Result<Vec<u8>> + Send + Sync;
type InitializerCallback =
    dyn Fn(&CellHistory, &CommandTransaction<'_>) -> anyhow::Result<()> + Send + Sync;

#[derive(Clone)]
struct Initializer {
    digest: [u8; 32],
    callback: Arc<InitializerCallback>,
}

#[derive(Clone)]
struct Command {
    digest: [u8; 32],
    handler: CommandHandler,
}

#[derive(Clone)]
enum CommandHandler {
    Registered(Arc<CommandCallback>),
    JsonCellRpc,
    NativeCellRpc { method: String, json_only: bool },
    NativeWork,
    NativeEventRpc,
    NativeContainerOutbound,
    NativeFetch,
    NativeWebSocket,
}

/// Framework provenance is supplied by admission, never by application input.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum CommandAdmission {
    Public,
    System,
    Event,
    Binding,
    BindingEvent,
}

impl CommandAdmission {
    pub(crate) fn is_system(self) -> bool {
        self == Self::System
    }

    pub(crate) fn is_event(self) -> bool {
        matches!(self, Self::Event | Self::BindingEvent)
    }

    pub(crate) fn is_binding(self) -> bool {
        matches!(self, Self::Binding | Self::BindingEvent)
    }

    pub(crate) fn validate_client(
        self,
        client: super::ClientId,
    ) -> Result<(), super::CommandFailure> {
        // System commands already require their exact cell-scoped client.
        if self.is_system() {
            return Ok(());
        }
        if self.is_binding() != client.bytes().starts_with(b"RCB1") {
            return Err(super::CommandFailure::UnsupportedCapability);
        }
        Ok(())
    }
}

/// Admission is minted by the host or authenticated private query transport;
/// Resource bytes alone never grant access to the private resource reader.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum QueryAdmission {
    Public,
    Event(super::Durability),
    QueueOperator(super::Durability),
    QueueMetrics(super::Durability),
    BindingPrepare(super::Durability),
    Operator(super::Durability),
}

impl QueryAdmission {
    pub(crate) fn minimum(self) -> Option<super::Durability> {
        match self {
            Self::Public => None,
            Self::Event(minimum)
            | Self::QueueOperator(minimum)
            | Self::QueueMetrics(minimum)
            | Self::BindingPrepare(minimum)
            | Self::Operator(minimum) => Some(minimum),
        }
    }
}

pub(crate) struct CommandTarget<'a> {
    pub(crate) cell: &'a CellHistory,
    pub(crate) route_epoch: Option<RouteEpoch>,
}

enum RegisteredCommand<'a> {
    Application(&'a OperationContract),
    System(&'a OperationContract),
}

#[derive(Clone)]
struct Query {
    digest: [u8; 32],
    callback: Arc<QueryCallback>,
}

/// A compiled definition for a Raft namespace. Register direct callbacks with
/// `Registry::raft_class` or bind ordinary cell RPC handlers with
/// `Registry::raft_cell`. Schema versions do not authorize automatic migration.
pub struct RaftClass {
    pub(super) event_configuration_bytes: usize,
    pub(super) event_enrollments: Option<Arc<super::native_event_enrollment::CatalogEnrollments>>,
    pub(super) event_enrollment_bytes: usize,
    name: String,
    schema_version: u32,
    base_schema_digest: [u8; 32],
    schema_digest: [u8; 32],
    commands: BTreeMap<String, Command>,
    initializer: Option<Initializer>,
    system_commands: BTreeMap<String, Command>,
    queries: BTreeMap<String, Query>,
    blobs: Option<super::RaftBlobLimits>,
    alarm_limits: Option<super::RaftAlarmLimits>,
    alarm_names: BTreeSet<String>,
    inboxes: BTreeMap<String, super::RaftInbox>,
    outbox: Option<Arc<super::RaftOutbox>>,
    cell_factory: Option<Arc<CellRpcFactory>>,
    filesystem: Option<crate::application::filesystem::Policy>,
    cell_queues: Arc<cell_queue::Policies>,
    event_log: Option<crate::application::event_log::Policy>,
    cell_storage: Option<crate::application::cell_storage::Capabilities>,
    providers: Arc<crate::application::container_bindings::ProviderDeclarations>,
    provider_supervision: Option<Arc<crate::application::container_supervision::Supervision>>,
    container_adapter: Option<Arc<crate::application::containers::backend::Binding>>,
    sandbox_catalog: bool,
    sandbox_execution: bool,
    sse: bool,
    facet_factories: Arc<crate::application::facets::FactoryMap>,
}

impl RaftClass {
    pub fn new(
        name: impl Into<String>,
        schema_version: u32,
        schema_digest: [u8; 32],
    ) -> Result<Self, RegistrationError> {
        let name = name.into();
        validate_name(&name)?;
        if crate::deploy::is_reserved_class(&name) {
            return Err(RegistrationError::Invalid("reserved class"));
        }
        Self::definition(name, schema_version, schema_digest)
    }

    // Only the runtime can define the reserved SQL service. Public factories
    // cannot substitute an application handler for a shared database identity.
    pub(super) fn sql_service() -> Result<Self, RegistrationError> {
        Self::definition(
            crate::deploy::SQL_CLASS.into(),
            1,
            Sha256::digest(b"cellule-raft-sql-service-operator-1").into(),
        )
    }

    pub(super) fn queue_service() -> Result<Self, RegistrationError> {
        Self::definition(
            crate::deploy::QUEUE_CLASS.into(),
            1,
            Sha256::digest(b"cellule-raft-queue-service-clock-1").into(),
        )
    }

    pub(super) fn event_service(catalog: bool) -> Result<Self, RegistrationError> {
        let name = if catalog {
            crate::deploy::EVENT_CATALOG_CLASS
        } else {
            crate::deploy::EVENT_STREAM_CLASS
        };
        let mut class = Self::definition(
            name.into(),
            1,
            Sha256::digest(b"cellule-raft-event-service-1").into(),
        )?;
        class.event_configuration_bytes = 4096;
        let contract = super::native_event_rpc::contract(name);
        class.system_commands.insert(
            contract.operation,
            Command {
                digest: contract.digest,
                handler: CommandHandler::NativeEventRpc,
            },
        );
        class.bind_command_manifest();
        Ok(class)
    }

    pub(super) fn cron_service(digest: [u8; 32]) -> Result<Self, RegistrationError> {
        Self::definition(cellule_logic::cron::RESERVED_CLASS.into(), 1, digest)
    }

    pub(crate) fn cron_scope(&self) -> Option<String> {
        if self.name != cellule_logic::cron::RESERVED_CLASS {
            return None;
        }
        let factory = self.cell_factory.as_ref()?;
        factory.configuration_digest()?;
        Some(cellule_logic::cron::reserved_cell(factory.script()))
    }

    pub(super) fn kv_service() -> Result<Self, RegistrationError> {
        Self::definition(
            crate::deploy::KV_CLASS.into(),
            1,
            Sha256::digest(b"cellule-raft-kv-full-history-revision-payload-service-1").into(),
        )
    }

    pub(super) fn workflow_service(
        script: &str,
        compiled: [u8; 32],
    ) -> Result<Self, RegistrationError> {
        let mut digest = Sha256::new();
        // Older writers collapsed distinct UTF-16 names into one journal key.
        digest.update(b"cellule-raft-workflow-quorum-exact-step-journal-service-1");
        digest.update(compiled);
        Self::definition(
            crate::deploy::workflow_class(script),
            1,
            digest.finalize().into(),
        )
    }

    fn definition(
        name: String,
        schema_version: u32,
        schema_digest: [u8; 32],
    ) -> Result<Self, RegistrationError> {
        if schema_version == 0 || schema_digest == [0; 32] {
            return Err(RegistrationError::Invalid("schema version/digest"));
        }
        // The namespace's immutable schema identity includes the explicit
        // version; changing it cannot retain the old root merely by repeating
        // the user-supplied definition digest.
        let mut hash = Sha256::new();
        hash.update(b"cellule-raft-schema-1");
        hash.update((name.len() as u16).to_be_bytes());
        hash.update(name.as_bytes());
        hash.update(schema_version.to_be_bytes());
        hash.update(schema_digest);
        let schema_digest = hash.finalize().into();
        let mut class = Self {
            name,
            schema_version,
            base_schema_digest: schema_digest,
            schema_digest,
            commands: BTreeMap::new(),
            initializer: None,
            event_configuration_bytes: 0,
            event_enrollments: None,
            event_enrollment_bytes: 0,
            system_commands: BTreeMap::new(),
            queries: BTreeMap::new(),
            blobs: None,
            alarm_limits: None,
            alarm_names: BTreeSet::new(),
            inboxes: BTreeMap::new(),
            outbox: None,
            cell_factory: None,
            filesystem: None,
            cell_queues: Arc::default(),
            event_log: None,
            cell_storage: None,
            providers: Arc::default(),
            container_adapter: None,
            sandbox_catalog: false,
            sandbox_execution: false,
            sse: false,
            facet_factories: Arc::default(),
            provider_supervision: None,
        };
        class.bind_command_manifest();
        Ok(class)
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn schema_version(&self) -> u32 {
        self.schema_version
    }

    /// Namespace/application identity binding class name, explicit version and
    /// the supplied schema-definition digest and required command contracts.
    /// Query contracts are checked independently and do not change voting
    /// compatibility. Ordinary cell factories also bind their admitted deployment
    /// configuration. Resolve the active application definition before provisioning
    /// or preparing a host; unconfigured definitions cannot serve its history.
    pub fn schema_digest(&self) -> [u8; 32] {
        self.schema_digest
    }

    /// Stable declaration identity binding class name, explicit schema version
    /// and supplied definition digest. Effect targets pair this value with an
    /// exact operation contract, avoiding recursive hashes for self/cyclic
    /// delivery. Namespace admission still requires the complete schema_digest.
    pub fn definition_digest(&self) -> [u8; 32] {
        self.base_schema_digest
    }

    /// Enable the transactional filesystem on an ordinary Raft cell. Policy
    /// participates in namespace compatibility; maintenance uses shared callbacks.
    pub fn filesystem(
        mut self,
        policy: crate::application::filesystem::Policy,
    ) -> Result<Self, RegistrationError> {
        policy
            .validate()
            .map_err(|_| RegistrationError::Invalid("filesystem policy"))?;
        if self.filesystem.is_some() || self.cell_factory.is_some() {
            return Err(RegistrationError::Invalid("filesystem registration"));
        }
        self.filesystem = Some(policy);
        if !self.has_native_callbacks() {
            self = self.durable_callbacks()?;
        }
        self.bind_command_manifest();
        Ok(self)
    }

    /// Register a named queue. Automatic delivery needs an ordinary Cell factory.
    pub fn cell_queue(
        mut self,
        name: impl Into<String>,
        policy: cell_queue::Policy,
    ) -> Result<Self, RegistrationError> {
        if self.cell_factory.is_some() {
            return Err(RegistrationError::Invalid("cell queue registration"));
        }
        cell_queue::register(Arc::make_mut(&mut self.cell_queues), name.into(), policy)
            .map_err(|_| RegistrationError::Invalid("cell queue policy or name"))?;
        if policy.automatic && !self.has_native_callbacks() {
            self.install_native_callbacks();
        }
        self.bind_command_manifest();
        Ok(self)
    }

    /// Enable a transactional event log for this class. The policy and log
    /// format participate in namespace compatibility.
    pub fn event_log(
        mut self,
        policy: crate::application::event_log::Policy,
    ) -> Result<Self, RegistrationError> {
        policy
            .validate()
            .map_err(|_| RegistrationError::Invalid("event log policy"))?;
        if self.event_log.is_some() {
            return Err(RegistrationError::Invalid("duplicate event log capability"));
        }
        self.event_log = Some(policy);
        self.bind_command_manifest();
        Ok(self)
    }

    /// Enable checked root-cell KV, SQL or workflow views. These declarations
    /// participate in Raft class compatibility.
    pub fn cell_storage(
        mut self,
        capabilities: crate::application::cell_storage::Capabilities,
    ) -> Result<Self, RegistrationError> {
        capabilities
            .validate()
            .map_err(|_| RegistrationError::Invalid("cell storage policy"))?;
        if self.cell_storage.is_some() {
            return Err(RegistrationError::Invalid(
                "duplicate cell storage declaration",
            ));
        }
        self.cell_storage = Some(capabilities);
        self.bind_command_manifest();
        Ok(self)
    }

    fn has_local_storage_policy(&self) -> bool {
        !self.cell_queues.is_empty()
            || self.filesystem.is_some()
            || self.event_log.is_some()
            || self.cell_storage.is_some()
    }

    fn configure_local_storage(
        &self,
        storage: &crate::application::Storage,
        identity: &CellHistory,
        read_only: bool,
    ) {
        if let Some(mut policy) = self.filesystem {
            policy.read_only |= read_only;
            *storage.resources().filesystem_policy.lock().unwrap() = Some(
                crate::application::filesystem::RaftPolicy::new(policy, identity),
            );
        }
        if !self.cell_queues.is_empty() {
            storage
                .resources()
                .cell_queues
                .get_or_init(|| self.cell_queues.clone());
            if !read_only && self.has_native_callbacks() {
                storage
                    .resources()
                    .durable_callbacks
                    .store(true, std::sync::atomic::Ordering::Release);
            }
        }
        if let Some(policy) = self.event_log {
            storage.resources().event_log_policy.get_or_init(|| policy);
        }
        if let Some(capabilities) = self.cell_storage {
            storage
                .resources()
                .cell_storage
                .get_or_init(|| capabilities);
        }
    }

    /// Register schema initialization for shared-group enrollment. The digest
    /// participates in voting compatibility. Initialization runs once on a
    /// private SQL transaction; only its committed creation record is success.
    pub fn initializer(
        mut self,
        digest: [u8; 32],
        callback: impl Fn(&CellHistory, &CommandTransaction<'_>) -> anyhow::Result<()>
            + Send
            + Sync
            + 'static,
    ) -> Result<Self, RegistrationError> {
        if digest == [0; 32] || self.initializer.is_some() {
            return Err(RegistrationError::Invalid("initializer registration"));
        }
        self.initializer = Some(Initializer {
            digest,
            callback: Arc::new(callback),
        });
        self.bind_command_manifest();
        Ok(self)
    }

    pub(crate) fn require_initializer(&self) -> Result<(), RegistrationError> {
        self.initializer
            .as_ref()
            .map(|_| ())
            .ok_or(RegistrationError::Invalid("missing initializer"))
    }

    pub(crate) fn invoke_initializer(
        &self,
        cell: &CellHistory,
        transaction: &CommandTransaction<'_>,
    ) -> anyhow::Result<()> {
        let initializer = self
            .initializer
            .as_ref()
            .ok_or(RegistrationError::Invalid("missing initializer"))?;
        let _guard = CallbackGuard::enter()?;
        if self.has_native_callbacks() {
            transaction
                .storage()?
                .resources()
                .durable_callbacks
                .store(true, std::sync::atomic::Ordering::Release);
        }
        if self.has_local_storage_policy() {
            let storage = transaction.storage()?;
            self.configure_local_storage(&storage, cell, false);
        }
        if self.filesystem.is_some() {
            crate::storage::filesystem::initialize(
                crate::storage::RAFT_STORAGE_SCOPE,
                crate::application::limits::current().filesystem,
            )?;
        }
        (initializer.callback)(cell, transaction)
    }

    /// Opt in to bounded immutable bytes replicated with the cell. This changes
    /// the class identity and requires a fresh compatible namespace.
    pub fn immutable_blobs(
        mut self,
        limits: super::RaftBlobLimits,
    ) -> Result<Self, RegistrationError> {
        limits
            .validate()
            .map_err(|_| RegistrationError::Invalid("Blob limits"))?;
        if self.blobs.is_some() {
            return Err(RegistrationError::Invalid("duplicate Blob capability"));
        }
        self.blobs = Some(limits);
        self.bind_command_manifest();
        Ok(self)
    }

    /// Declare one host-owned provider journal for ordinary cell invocations.
    /// The credential-free provider/configuration identity participates in the
    /// namespace schema. This grants no remote execution fencing or automatic
    /// provider retry; adapters must reconcile their original pending operation.
    pub fn provider_binding(
        mut self,
        name: impl Into<String>,
        provider: impl Into<String>,
        configuration_digest: [u8; 32],
    ) -> Result<Self, RegistrationError> {
        let name = name.into();
        crate::storage::container_bindings::validate_name(&name)
            .map_err(|_| RegistrationError::Invalid("provider binding name"))?;
        let declaration = crate::application::container_bindings::ProviderDeclaration::new(
            provider.into(),
            configuration_digest,
        )
        .map_err(|_| RegistrationError::Invalid("provider binding declaration"))?;
        if self.providers.contains_key(&name) {
            return Err(RegistrationError::Duplicate(name));
        }
        if self.providers.len() == crate::application::container_bindings::MAX_BINDINGS {
            return Err(RegistrationError::Limit);
        }
        Arc::make_mut(&mut self.providers).insert(name, declaration);
        self.bind_command_manifest();
        Ok(self)
    }

    /// Admit the canonical identity supplied by a host-configured provider.
    #[doc(hidden)]
    pub fn provider_binding_identity(
        self,
        identity: crate::application::containers::BackendIdentity,
    ) -> Result<Self, RegistrationError> {
        let digest = hex::decode(&identity.configuration_digest)
            .map_err(|_| RegistrationError::Invalid("provider binding digest"))?
            .try_into()
            .map_err(|_| RegistrationError::Invalid("provider binding digest"))?;
        if identity.configuration_digest != hex::encode(digest) {
            return Err(RegistrationError::Invalid("provider binding digest"));
        }
        self.provider_binding(identity.binding, identity.provider, digest)
    }

    /// Attach the ordinary Context.container API to a host-selected adapter.
    /// The adapter's identity and bounds participate in the namespace schema.
    /// Preparation and execution retain the original invocation's durability,
    /// ownership and deadline; no Fleet engine fallback is permitted.
    pub fn container_adapter(
        mut self,
        adapter: Arc<dyn crate::application::containers::ContainerAdapter>,
    ) -> Result<Self, RegistrationError> {
        if self.container_adapter.is_some() {
            return Err(RegistrationError::Invalid(
                "duplicate native container adapter",
            ));
        }
        let binding = crate::application::containers::backend::Binding::new(adapter)
            .map_err(|_| RegistrationError::Invalid("native container adapter"))?;
        self = self.provider_binding(
            binding.identity.binding.clone(),
            binding.identity.provider.clone(),
            hex::decode(&binding.identity.configuration_digest)
                .map_err(|_| RegistrationError::Invalid("native container adapter digest"))?
                .try_into()
                .map_err(|_| RegistrationError::Invalid("native container adapter digest"))?,
        )?;
        if binding.supports_outbound() {
            let contract = super::native_container_outbound::contract();
            if self.system_commands.contains_key(&contract.operation)
                || self.system_commands.len() >= 64
            {
                return Err(RegistrationError::Invalid("container outbound command"));
            }
            self.system_commands.insert(
                contract.operation,
                Command {
                    digest: contract.digest,
                    handler: CommandHandler::NativeContainerOutbound,
                },
            );
        }
        self.container_adapter = Some(binding);
        self.bind_command_manifest();
        Ok(self)
    }

    /// Enable named sandbox metadata and constructor-independent cleanup on
    /// the shared scheduler. Execution classes require `sandbox_execution`.
    pub fn sandbox_catalog(mut self) -> Result<Self, RegistrationError> {
        if self.sandbox_catalog || self.sandbox_execution {
            return Err(RegistrationError::Invalid(
                "duplicate/incompatible sandbox catalog",
            ));
        }
        self.sandbox_catalog = true;
        self.install_native_callbacks();
        self.bind_command_manifest();
        Ok(self)
    }

    /// A dedicated execution namespace. Only authenticated parent bindings may
    /// invoke it; ordinary RPC/fetch cannot construct its execution cell.
    /// Install an independently fenced native Container adapter first.
    pub fn sandbox_execution(mut self) -> Result<Self, RegistrationError> {
        if self.sandbox_catalog
            || self.sandbox_execution
            || self.cell_factory.is_some()
            || self.initializer.is_some()
            || !self.commands.is_empty()
            || !self.queries.is_empty()
        {
            return Err(RegistrationError::Invalid(
                "sandbox execution requires a dedicated class",
            ));
        }
        let binding = self
            .container_adapter
            .as_ref()
            .ok_or(RegistrationError::Invalid(
                "sandbox requires a native container adapter",
            ))?;
        if !binding.supports_bounded_sandbox() {
            return Err(RegistrationError::Invalid(
                "sandbox requires independently fenced bounded execution",
            ));
        }
        let configuration = binding.identity.configuration_digest.clone();
        self = self.provider_binding(
            "sandbox-execution",
            "cellule-sandbox-control",
            Sha256::digest(configuration.as_bytes()).into(),
        )?;
        // Enrollment creates an empty private image. Only a later authenticated
        // parent dispatch may install its retained history/parent authority.
        // This dedicated framework class never runs an application initializer.
        self = self.initializer(
            Sha256::digest(b"cellule-shared-sandbox-execution-initializer-1").into(),
            |_, _| Ok(()),
        )?;
        self.sandbox_execution = true;
        self.install_native_callbacks();
        let contract = super::native_event_rpc::contract(&self.name);
        self.system_commands.insert(
            contract.operation,
            Command {
                digest: contract.digest,
                handler: CommandHandler::NativeEventRpc,
            },
        );
        self.cell_factory = Some(NativeCellFactory::bind(
            &self.name,
            Arc::new(|_, _| {
                Ok(Arc::new(
                    crate::application::sandbox_catalog::shared::ExecutionCell,
                ))
            }),
            true,
        ));
        self.bind_command_manifest();
        Ok(self)
    }

    pub(crate) fn has_sandbox_catalog(&self) -> bool {
        self.sandbox_catalog
    }

    pub(crate) fn sandbox_configuration(&self) -> Option<&str> {
        self.sandbox_execution
            .then(|| {
                self.container_adapter
                    .as_ref()
                    .map(|b| b.identity.configuration_digest.as_str())
            })
            .flatten()
    }

    pub fn alarms(mut self, limits: super::RaftAlarmLimits) -> Result<Self, RegistrationError> {
        limits
            .validate()
            .map_err(|_| RegistrationError::Invalid("alarm limits"))?;
        if self.alarm_limits.is_some() {
            return Err(RegistrationError::Invalid("duplicate alarm capability"));
        }
        self.alarm_limits = Some(limits);
        self.bind_command_manifest();
        Ok(self)
    }

    /// The owned scheduler invokes this synchronous transaction callback through
    /// a private replicated command after selecting its committed generation.
    pub fn alarm(
        mut self,
        name: impl Into<String>,
        digest: [u8; 32],
        callback: impl for<'a> Fn(&CommandContext<'a>, &[u8]) -> anyhow::Result<()>
            + Send
            + Sync
            + 'static,
    ) -> Result<Self, RegistrationError> {
        let name = name.into();
        self.validate_new(&name, digest)?;
        let limits = self.alarm_limits.unwrap_or_default();
        if name.len() > 64 || self.alarm_names.len() >= limits.max_alarms {
            return Err(RegistrationError::Limit);
        }
        self.alarm_limits = Some(limits);
        self.alarm_names.insert(name.clone());
        let operation = crate::raft::effects::alarm::operation(&name);
        let mut hash = Sha256::new();
        hash.update(b"cellule-raft-alarm-callback-1");
        hash.update(digest);
        self.register_system_command(operation, hash.finalize().into(), move |context, input| {
            crate::raft::effects::alarm::fire(context, &name, limits, input, &callback)
        })?;
        Ok(self)
    }

    pub(crate) fn alarm_limits(&self) -> Option<super::RaftAlarmLimits> {
        self.alarm_limits
    }

    pub fn outbox(mut self, outbox: super::RaftOutbox) -> Result<Self, RegistrationError> {
        if self.outbox.is_some() || outbox.bindings.is_empty() {
            return Err(RegistrationError::Invalid("empty/duplicate outbox"));
        }
        let identity = outbox
            .identity()
            .map_err(|_| RegistrationError::Invalid("outbox identity"))?;
        let outbox = Arc::new(outbox);
        self.outbox = Some(outbox.clone());
        let claim = outbox.clone();
        self.register_system_command(
            crate::raft::effects::outbox::CLAIM.into(),
            identity,
            move |context, input| claim.claim(context, input),
        )?;
        self.register_system_command(
            crate::raft::effects::outbox::COMPLETE.into(),
            identity,
            move |context, input| outbox.complete(context, input),
        )?;
        Ok(self)
    }

    pub(crate) fn outbox_definition(&self) -> Option<&Arc<super::RaftOutbox>> {
        self.outbox.as_ref()
    }

    /// Shared groups support initializers. All other declared capabilities
    /// retain the same execution, receipt, scheduler and archive bounds.
    pub(crate) fn validate_shared_host(
        &self,
        host: &crate::raft::host::RaftHostOptions,
    ) -> anyhow::Result<()> {
        self.validate_cell_factory()?;
        let outbound = self
            .system_commands
            .contains_key(super::native_container_outbound::OPERATION);
        if let Some(supervision) = &self.provider_supervision {
            anyhow::ensure!(
                supervision.max_attempt_timeout_ms().is_none_or(|timeout| {
                    timeout <= host.effects.unwrap_or_default().callback_timeout_ms
                }),
                "provider maintenance timeout exceeds the callback budget"
            );
        }
        if !self.providers.is_empty() {
            // Provider records consume framework-generated SQLite mutations.
            // The producer also checks each complete encoded checkpoint.
            let metadata = self.providers.len()
                * (crate::application::container_bindings::MAX_BINDING_BYTES + 1024)
                + 128 * 1024;
            anyhow::ensure!(
                self.has_cell_factory()
                    && host.execution.max_pending_transactions > 0
                    && host.execution.max_client_identities
                        >= 2 + usize::from(outbound && self.has_scheduled_work())
                    && host.execution.max_retained_receipts >= 2
                    && host.execution.envelope.max_payload_bytes >= 64 * 1024
                    && host.execution.envelope.max_decoded_bytes >= 64 * 1024
                    && host.execution.envelope.max_pages >= 16
                    && host.execution.max_image_bytes >= metadata as u64
                    && host.archive.limits.max_capture_bytes >= metadata,
                "provider journals require an ordinary cell factory and bounded command/image/archive capacity"
            );
        }
        if self.has_native_callbacks() {
            anyhow::ensure!(
                host.effects
                    .unwrap_or_default()
                    .callback_timeout_ms
                    .checked_add(1000)
                    .is_some_and(|n| n <= host.execution.max_retry_window_ms),
                "callback budget exceeds execution receipt horizon"
            );
            anyhow::ensure!(
                host.execution.max_pending_transactions > 0
                    && host.max_input_bytes >= 1024
                    && host.execution.max_client_identities >= 2
                    && host.execution.max_retained_receipts >= 2,
                "durable callbacks require checkpoint and receipt capacity"
            );
        }
        if let Some(outbox) = &self.outbox {
            anyhow::ensure!(host.effects.is_some_and(|options|options.metadata_bytes>=512*1024)
                && host.max_input_bytes>=32*1024
                && host.execution.max_result_bytes>=33+crate::raft::effects::delivery::MAX_REQUEST
                && host.execution.max_client_identities>=2
                && host.execution.max_retained_receipts>=3
                && (outbox.limits.max_total_bytes as u64).checked_add(128*1024).is_some_and(|n|n<=host.execution.max_image_bytes),
                "outbox requires owned scheduler and bounded metadata/command/receipt/image capacity");
        }
        for inbox in self.inboxes.values() {
            let internal = usize::from(self.has_scheduled_work()) + usize::from(outbound);
            anyhow::ensure!(
                host.max_input_bytes >= crate::raft::effects::delivery::MAX_REQUEST
                    && host.execution.max_result_bytes
                        >= crate::raft::effects::delivery::MAX_RECEIPT
                    && inbox.max_sources + 1 + internal <= host.execution.max_client_identities
                    && inbox.max_sources + 1 + 2 * internal <= host.execution.max_retained_receipts
                    && (inbox.max_sources as u64)
                        .checked_mul(crate::raft::effects::delivery::MAX_RECEIPT as u64)
                        .and_then(|n| n.checked_add(128 * 1024))
                        .is_some_and(|n| n <= host.execution.max_image_bytes),
                "inbox exceeds host command/receipt/image limits"
            );
        }
        if let Some(limits) = self.alarm_limits {
            anyhow::ensure!(
                host.effects.is_some()
                    && host.max_input_bytes >= 1024
                    && host.execution.max_client_identities >= 2
                    && host.execution.max_retained_receipts >= 2
                    && limits
                        .max_payload_bytes
                        .checked_mul(limits.max_alarms)
                        .and_then(|n| n.checked_add(128 * 1024))
                        .is_some_and(|n| n as u64 <= host.execution.max_image_bytes),
                "alarm capability requires an enabled scheduler, internal command capacity and image capacity"
            );
        }
        if let Some(limits) = self.blobs {
            let archive = host.archive.limits;
            anyhow::ensure!(
                limits.max_objects <= archive.max_dependencies
                    && limits.max_blob_bytes <= archive.max_object_bytes
                    && limits.max_blob_bytes <= host.execution.max_result_bytes
                    && (limits.max_total_bytes as u64)
                        .checked_add(128 * 1024)
                        .is_some_and(|n| n <= host.execution.max_image_bytes)
                    && limits
                        .max_total_bytes
                        .checked_add(128 * 1024)
                        .is_some_and(|n| n <= archive.max_capture_bytes)
                    && (limits.max_total_bytes as u64)
                        .checked_add(host.execution.max_image_bytes)
                        .is_some_and(|n| n <= archive.max_set_bytes as u64),
                "Blob capability exceeds host archive/execution bounds"
            );
        }
        Ok(())
    }

    pub(crate) fn validate_event_host(
        &self,
        host: &crate::raft::host::RaftHostOptions,
        events: cellule_logic::event_stream::Limits,
    ) -> anyhow::Result<()> {
        let source = self.event_source_configuration().is_some();
        if !source && self.event_contract().is_none() {
            return Ok(());
        }
        anyhow::ensure!(
            host.effects.is_some(),
            "EventStream requires the shared durable work scheduler"
        );
        if source {
            anyhow::ensure!(
                events.max_outbox_bytes > 0 && host.execution.max_image_bytes > (128 << 10),
                "EventStream requires bounded outbox image capacity"
            );
        }
        if self.event_contract().is_some() {
            // Compiled configuration must fit. Append batching intersects policy
            // maxima with this target's actual wire/result bounds, while private
            // image capture enforces the source image limit before output.
            anyhow::ensure!(
                self.event_configuration_bytes.max(4096) <= host.max_input_bytes
                    && host.execution.max_result_bytes >= 4096,
                "EventStream exceeds the declared command or retained result capacity"
            );
        }
        Ok(())
    }

    pub fn command(
        mut self,
        operation: impl Into<String>,
        digest: [u8; 32],
        callback: impl for<'a> Fn(&CommandContext<'a>, &[u8]) -> anyhow::Result<Vec<u8>>
            + Send
            + Sync
            + 'static,
    ) -> Result<Self, RegistrationError> {
        let operation = operation.into();
        self.validate_new(&operation, digest)?;
        self.commands.insert(
            operation,
            Command {
                digest,
                handler: CommandHandler::Registered(Arc::new(callback)),
            },
        );
        self.bind_command_manifest();
        Ok(self)
    }

    /// Route a JSON RPC operation to the ordinary `Cell::invoke` handler
    /// supplied by `Registry::raft_cell`. The factory and handler share one
    /// private Storage transaction and the JSON reply is retained in its receipt.
    /// The shared SQL owner resumes a suspended handler under the original
    /// transaction and routing authority.
    pub fn json_cell_rpc(
        mut self,
        operation: impl Into<String>,
        digest: [u8; 32],
    ) -> Result<Self, RegistrationError> {
        let operation = operation.into();
        self.validate_new(&operation, digest)?;
        self.commands.insert(
            operation,
            Command {
                digest,
                handler: CommandHandler::JsonCellRpc,
            },
        );
        self.bind_command_manifest();
        Ok(self)
    }

    /// Enable ordinary durable Alarm callbacks on the shared scheduler. Queue
    /// services use this same kernel. Hosts install bounded scheduler defaults;
    /// configure `RaftEffectOptions` to tune them.
    /// Callbacks are at least once after interrupted execution; external effects
    /// require application idempotency. Followers apply bytes, never callbacks.
    pub fn durable_callbacks(mut self) -> Result<Self, RegistrationError> {
        if self
            .system_commands
            .contains_key(super::native_work::OPERATION)
        {
            return Err(RegistrationError::Invalid("duplicate durable callbacks"));
        }
        self.install_native_callbacks();
        Ok(self)
    }

    fn install_native_callbacks(&mut self) {
        self.system_commands.insert(
            super::native_work::OPERATION.into(),
            Command {
                digest: Sha256::digest(b"cellule-native-work-alarm-deadlines-1").into(),
                handler: CommandHandler::NativeWork,
            },
        );
        self.bind_command_manifest();
    }

    /// Route owned JSON or structured RPC values through the ordinary cell.
    /// Leased capabilities require their separate session adapter.
    pub fn cell_rpc(
        mut self,
        operation: impl Into<String>,
        digest: [u8; 32],
    ) -> Result<Self, RegistrationError> {
        let operation = operation.into();
        self.validate_new(&operation, digest)?;
        self.commands.insert(
            operation.clone(),
            Command {
                digest,
                handler: CommandHandler::NativeCellRpc {
                    method: operation,
                    json_only: false,
                },
            },
        );
        self.bind_command_manifest();
        Ok(self)
    }

    /// Retain buffered ordinary `Invocation::Fetch` responses in independently
    /// durable command receipts. Input and result use the host's encoded byte
    /// limits. Streams and WebSocket upgrades require a separate session owner.
    pub fn cell_fetch(mut self, digest: [u8; 32]) -> Result<Self, RegistrationError> {
        let operation = super::native_fetch::OPERATION;
        self.validate_new(operation, digest)?;
        self.commands.insert(
            operation.into(),
            Command {
                digest,
                handler: CommandHandler::NativeFetch,
            },
        );
        self.bind_command_manifest();
        Ok(self)
    }

    /// Accept shared-group WebSocket sessions from this class's buffered fetch
    /// handler. Inbound frames and closes run as framework commands on the
    /// cell's leader; output leaves only after its durability proof. Declare
    /// `durable_callbacks` first: session leases use its scheduler. See
    /// `docs/design/multi-raft/primitives.md`.
    pub fn cell_websockets(mut self) -> Result<Self, RegistrationError> {
        if !self
            .commands
            .get(super::native_fetch::OPERATION)
            .is_some_and(|command| matches!(command.handler, CommandHandler::NativeFetch))
        {
            return Err(RegistrationError::Invalid(
                "WebSocket sessions require cell_fetch",
            ));
        }
        if !self.has_native_callbacks() {
            // Session leases run on the durable callback scheduler.
            return Err(RegistrationError::Invalid(
                "WebSocket sessions require durable_callbacks",
            ));
        }
        let operation = super::native_websocket::OPERATION;
        let digest = super::native_websocket::digest();
        self.validate_new(operation, digest)?;
        self.commands.insert(
            operation.into(),
            Command {
                digest,
                handler: CommandHandler::NativeWebSocket,
            },
        );
        self.bind_command_manifest();
        Ok(self)
    }

    pub(crate) fn has_websockets(&self) -> bool {
        self.commands
            .get(super::native_websocket::OPERATION)
            .is_some_and(|command| matches!(command.handler, CommandHandler::NativeWebSocket))
    }

    /// Allow long-lived SSE responses to be owned by the ingress process.
    /// Enable `cell_websockets` first to register the shared session leases.
    pub fn cell_sse(mut self) -> Result<Self, RegistrationError> {
        if !self.has_websockets() || self.sse {
            return Err(RegistrationError::Invalid(
                "SSE requires one declaration after cell_websockets",
            ));
        }
        self.sse = true;
        self.bind_command_manifest();
        Ok(self)
    }

    /// Admit a named facet factory under this parent's deployment schema.
    /// Change the digest whenever the child database's contract changes.
    pub fn facet_class(
        mut self,
        name: impl Into<String>,
        digest: [u8; 32],
        factory: impl Fn(
                crate::application::Context,
                &crate::application::CellIdentity,
            ) -> anyhow::Result<Arc<dyn crate::application::Cell>>
            + Send
            + Sync
            + 'static,
    ) -> Result<Self, RegistrationError> {
        let name = name.into();
        validate_name(&name)?;
        if crate::deploy::is_reserved_class(&name) || digest == [0; 32] {
            return Err(RegistrationError::Invalid("facet factory"));
        }
        if self.facet_factories.contains_key(&name) {
            return Err(RegistrationError::Duplicate(name));
        }
        if self.facet_factories.len() == crate::storage::raft_facets::CHILDREN {
            return Err(RegistrationError::Limit);
        }
        Arc::make_mut(&mut self.facet_factories).insert(name, (digest, Arc::new(factory)));
        self.bind_command_manifest();
        Ok(self)
    }

    pub(crate) fn binding_contract(&self, operation: &str) -> Option<OperationContract> {
        if (self.name == crate::deploy::SQL_CLASS
            && operation == crate::application::sql::operator::METHOD)
            || (self.name == crate::deploy::QUEUE_CLASS
                && operation == crate::application::queue::OPERATOR)
            || (self.name == crate::deploy::KV_CLASS
                && operation == crate::application::kv::OPERATOR)
            || (crate::deploy::is_workflow_class(&self.name)
                && operation == crate::application::workflow::OPERATOR)
        {
            return None;
        }
        let (operation, command) = self.commands.get_key_value(operation).or_else(|| {
            self.commands
                .get_key_value(&super::native_rpc::binding_operation(operation))
        })?;
        match &command.handler {
            CommandHandler::NativeCellRpc { .. }
            | CommandHandler::NativeFetch
            | CommandHandler::NativeWebSocket => self.contract(operation),
            CommandHandler::JsonCellRpc => {
                self.contract(&super::native_rpc::binding_operation(operation))
            }
            CommandHandler::Registered(_)
            | CommandHandler::NativeWork
            | CommandHandler::NativeContainerOutbound
            | CommandHandler::NativeEventRpc => None,
        }
    }

    pub(crate) fn sql_operator_contract(&self) -> Option<OperationContract> {
        (self.name == crate::deploy::SQL_CLASS)
            .then(|| self.contract(crate::application::sql::operator::METHOD))
            .flatten()
    }

    pub(crate) fn queue_operator_contract(&self) -> Option<OperationContract> {
        (self.name == crate::deploy::QUEUE_CLASS)
            .then(|| self.contract(crate::application::queue::OPERATOR))
            .flatten()
    }

    pub(crate) fn queue_operator_read_contract(&self) -> Option<OperationContract> {
        (self.name == crate::deploy::QUEUE_CLASS)
            .then(|| self.contract(crate::application::queue::read::OPERATION))
            .flatten()
    }

    pub(crate) fn kv_inline_read_contract(&self, method: &str) -> Option<OperationContract> {
        use crate::application::kv::read;
        if self.name != crate::deploy::KV_CLASS {
            return None;
        }
        self.contract(match method {
            "__kvGet" => read::OPERATION,
            "__kvList" => read::LIST_OPERATION,
            _ => return None,
        })
    }

    pub(crate) fn is_kv_inline_read_contract(&self, candidate: &OperationContract) -> bool {
        use crate::application::kv::read;
        self.name == crate::deploy::KV_CLASS
            && matches!(
                candidate.operation.as_str(),
                read::OPERATION | read::LIST_OPERATION
            )
            && self.contract(&candidate.operation).as_ref() == Some(candidate)
    }

    pub(crate) fn workflow_operator_contract(&self) -> Option<OperationContract> {
        crate::deploy::is_workflow_class(&self.name)
            .then(|| self.contract(crate::application::workflow::OPERATOR))
            .flatten()
    }

    pub(crate) fn kv_operator_contract(&self) -> Option<OperationContract> {
        (self.name == crate::deploy::KV_CLASS)
            .then(|| self.contract(crate::application::kv::OPERATOR))
            .flatten()
    }

    pub(crate) fn binding_json_only(&self, operation: &str) -> Option<bool> {
        let command = self.commands.get(operation).or_else(|| {
            self.commands
                .get(&super::native_rpc::binding_operation(operation))
        })?;
        match &command.handler {
            CommandHandler::JsonCellRpc => Some(true),
            CommandHandler::NativeCellRpc { json_only, .. } => Some(*json_only),
            CommandHandler::NativeFetch | CommandHandler::NativeWebSocket => Some(false),
            CommandHandler::Registered(_)
            | CommandHandler::NativeWork
            | CommandHandler::NativeContainerOutbound
            | CommandHandler::NativeEventRpc => None,
        }
    }

    pub(in crate::application) fn validate_binding_configuration(
        &self,
    ) -> Result<(), RegistrationError> {
        let mut operations: BTreeSet<_> = self
            .commands
            .keys()
            .chain(self.queries.keys())
            .cloned()
            .collect();
        for (name, command) in &self.commands {
            if matches!(command.handler, CommandHandler::JsonCellRpc) {
                let wire = super::native_rpc::binding_operation(name);
                if !operations.insert(wire.clone()) {
                    return Err(RegistrationError::Duplicate(wire));
                }
            }
        }
        if operations.len() > 256 {
            return Err(RegistrationError::Limit);
        }
        if self.has_cell_factory() && !crate::deploy::is_reserved_class(&self.name) {
            if !operations.insert(super::sql_ingress_identity::OPERATION.into()) {
                return Err(RegistrationError::Invalid("reserved ingress query"));
            }
            if operations.len() > 256 {
                return Err(RegistrationError::Limit);
            }
        }
        Ok(())
    }

    pub(in crate::application) fn with_cell_factory(
        mut self,
        factory: crate::application::Factory,
    ) -> Result<Self, RegistrationError> {
        // Generated RPC declarations arrive through Registry::rpc_service.
        // They are compiled before deployment admission, after this builder.
        if self.cell_factory.is_some() {
            return Err(RegistrationError::Invalid("Raft cell factory registration"));
        }
        self.cell_factory = Some(NativeCellFactory::bind(
            &self.name,
            factory,
            self.system_commands
                .contains_key(super::native_work::OPERATION),
        ));
        Ok(self)
    }

    pub(in crate::application) fn with_kv_factory(mut self) -> Result<Self, RegistrationError> {
        if self.name != crate::deploy::KV_CLASS
            || self.cell_factory.is_some()
            || !self.uses_cell_factory()
        {
            return Err(RegistrationError::Invalid("Raft KV factory registration"));
        }
        self.cell_factory = Some(NativeCellFactory::kv(
            self.system_commands
                .contains_key(super::native_work::OPERATION),
        ));
        Ok(self)
    }

    pub(crate) fn has_cell_factory(&self) -> bool {
        self.cell_factory.is_some()
    }

    pub(crate) fn cell_configuration_digest(&self) -> Option<[u8; 32]> {
        self.cell_factory
            .as_ref()
            .and_then(|factory| factory.configuration_digest())
    }

    pub(crate) fn validate_cell_rpc_identity(
        &self,
        scope: &str,
        name: Option<&str>,
    ) -> anyhow::Result<()> {
        let factory = self
            .cell_factory
            .as_ref()
            .ok_or(super::CommandFailure::UnsupportedCapability)?;
        // Private events can target application-owned classes, whose IDs are
        // authenticated with the compiled application namespace as well as
        // their class. Reserved service namespaces remain shared by design.
        super::native_rpc::validate_identity(factory.script(), &self.name, scope, name)
    }

    pub(crate) fn cell_binding_classes(&self) -> Option<&BTreeSet<String>> {
        self.cell_factory
            .as_ref()
            .map(|factory| factory.binding_classes())
    }

    pub(crate) fn cell_queue_scopes(&self) -> Option<&BTreeSet<String>> {
        self.cell_factory
            .as_ref()
            .map(|factory| factory.queue_scopes())
    }

    pub(crate) fn cell_event_scopes(&self) -> Option<&BTreeSet<String>> {
        self.cell_factory
            .as_ref()
            .map(|factory| factory.event_scopes())
    }

    pub(crate) fn queue_ownership(&self, scope: &str) -> Option<bool> {
        self.cell_factory
            .as_ref()
            .and_then(|factory| factory.queue_ownership(scope))
    }

    pub(crate) fn queue_redrives_from(&self, queue: &str, dead_letter: &str) -> bool {
        self.name == crate::deploy::QUEUE_CLASS
            && self
                .cell_factory
                .as_ref()
                .is_some_and(|factory| factory.queue_redrives_from(queue, dead_letter))
    }

    pub(crate) fn allows_cell_binding(&self, scope: &str) -> bool {
        self.cell_factory
            .as_ref()
            .is_some_and(|factory| factory.allows_binding(scope))
    }

    fn clone_definition(&self) -> Self {
        Self {
            name: self.name.clone(),
            schema_version: self.schema_version,
            base_schema_digest: self.base_schema_digest,
            schema_digest: self.schema_digest,
            commands: self.commands.clone(),
            initializer: self.initializer.clone(),
            event_configuration_bytes: self.event_configuration_bytes,
            event_enrollments: self.event_enrollments.clone(),
            event_enrollment_bytes: self.event_enrollment_bytes,
            system_commands: self.system_commands.clone(),
            queries: self.queries.clone(),
            blobs: self.blobs,
            alarm_limits: self.alarm_limits,
            alarm_names: self.alarm_names.clone(),
            inboxes: self.inboxes.clone(),
            outbox: self.outbox.clone(),
            cell_factory: self.cell_factory.clone(),
            filesystem: self.filesystem,
            cell_queues: self.cell_queues.clone(),
            event_log: self.event_log,
            cell_storage: self.cell_storage,
            providers: self.providers.clone(),
            provider_supervision: self.provider_supervision.clone(),
            container_adapter: self.container_adapter.clone(),
            sandbox_catalog: self.sandbox_catalog,
            sandbox_execution: self.sandbox_execution,
            sse: self.sse,
            facet_factories: self.facet_factories.clone(),
        }
    }

    pub(crate) fn with_provider_supervision(
        self: &Arc<Self>,
        registry: &Arc<crate::application::container_supervision::Supervision>,
    ) -> Result<Arc<Self>, RegistrationError> {
        let mut selected = registry
            .select(&self.providers)
            .map_err(|_| RegistrationError::Invalid("provider supervision configuration"))?;
        if selected.is_empty() {
            return Ok(self.clone());
        }
        // The event catalog already owns this reconciliation reason.
        if !self.has_cell_factory() || self.name == crate::deploy::EVENT_CATALOG_CLASS {
            return Err(RegistrationError::UnsupportedFactory(self.name.clone()));
        }
        if let Some(previous) = &self.provider_supervision {
            selected
                .merge(previous)
                .map_err(|_| RegistrationError::Invalid("ambiguous provider supervision"))?;
            if selected.same_registrations(previous) {
                return Ok(self.clone());
            }
        }
        let mut class = self.clone_definition();
        class.provider_supervision = Some(Arc::new(selected));
        class.install_native_callbacks();
        class.bind_command_manifest();
        Ok(Arc::new(class))
    }

    pub(in crate::application) fn configured_cell(
        &self,
        configuration: &super::AdmittedCellConfiguration,
    ) -> Self {
        let mut class = self.clone_definition();
        if !configuration.stream_bindings.is_empty() && !class.has_native_callbacks() {
            class.install_native_callbacks();
        }
        if let Some(factory) = &self.cell_factory {
            if !configuration.stream_bindings.is_empty() && !class.has_native_callbacks() {
                class = class
                    .durable_callbacks()
                    .expect("fresh stream callback registration");
            }
            if configuration.has_cell_bindings() {
                for (name, command) in &self.commands {
                    if matches!(command.handler, CommandHandler::JsonCellRpc) {
                        class.commands.insert(
                            super::native_rpc::binding_operation(name),
                            Command {
                                digest: super::native_rpc::binding_digest(name, command.digest),
                                handler: CommandHandler::NativeCellRpc {
                                    method: name.clone(),
                                    json_only: true,
                                },
                            },
                        );
                    }
                }
            }
            class.cell_factory =
                Some(factory.configured(configuration, class.has_native_callbacks()));
            if class.event_source_configuration().is_some()
                && !crate::deploy::is_reserved_class(&class.name)
            {
                // Outbox administration enters the owning turn through the
                // private event command; only host-minted admission selects it.
                let contract = super::native_event_rpc::contract(&class.name);
                class.system_commands.insert(
                    contract.operation,
                    Command {
                        digest: contract.digest,
                        handler: CommandHandler::NativeEventRpc,
                    },
                );
            }
            if configuration.has_cell_bindings() && !crate::deploy::is_reserved_class(&class.name) {
                class.queries.insert(
                    super::sql_ingress_identity::OPERATION.into(),
                    Query {
                        digest: super::sql_ingress_identity::native_digest(),
                        callback: Arc::new(|query, input| query.sql_ingress_sequence(input)),
                    },
                );
            }
            class.bind_command_manifest();
        }
        class
    }

    pub(in crate::application) fn configured_rpc(
        &self,
        configuration: &super::AdmittedCellConfiguration,
    ) -> Result<Self, RegistrationError> {
        let mut class = self.clone_definition();
        for (method, _) in configuration.rpc.methods(&self.name) {
            let operation = super::native_rpc::binding_operation(method);
            let digest =
                super::native_rpc::binding_digest(method, configuration.rpc.configuration_digest());
            // A generated method may not shadow an explicitly declared operation.
            class.validate_new(&operation, digest)?;
            class.commands.insert(
                operation,
                Command {
                    digest,
                    handler: CommandHandler::NativeCellRpc {
                        method: method.into(),
                        json_only: false,
                    },
                },
            );
        }
        if class.has_cell_factory() && !class.uses_cell_factory() {
            return Err(RegistrationError::Invalid(
                "Raft cell has no native operations",
            ));
        }
        class.bind_command_manifest();
        Ok(class.configured_cell(configuration))
    }

    pub(crate) fn event_source_configuration(
        &self,
    ) -> Option<Arc<crate::application::storage::EventSourceConfiguration>> {
        self.cell_factory.as_ref()?.event_source()
    }

    pub(crate) fn validate_cell_factory(&self) -> Result<(), RegistrationError> {
        if self.sandbox_execution
            && (!self.commands.is_empty()
                || self
                    .queries
                    .keys()
                    .any(|q| q != super::sql_ingress_identity::OPERATION))
        {
            return Err(RegistrationError::Invalid(
                "sandbox class cannot expose business RPC or queries",
            ));
        }
        if (self.uses_cell_factory() || !self.facet_factories.is_empty())
            && self.cell_factory.is_none()
        {
            return Err(RegistrationError::UnsupportedFactory(self.name.clone()));
        }
        Ok(())
    }

    fn uses_cell_factory(&self) -> bool {
        self.commands
            .values()
            .chain(self.system_commands.values())
            .any(|command| {
                matches!(
                    command.handler,
                    CommandHandler::JsonCellRpc
                        | CommandHandler::NativeCellRpc { .. }
                        | CommandHandler::NativeWork
                        | CommandHandler::NativeContainerOutbound
                        | CommandHandler::NativeEventRpc
                        | CommandHandler::NativeFetch
                        | CommandHandler::NativeWebSocket
                )
            })
    }

    pub(crate) fn is_cell_rpc(&self, operation: &str) -> bool {
        self.commands
            .get(operation)
            .or_else(|| self.system_commands.get(operation))
            .is_some_and(|command| {
                matches!(
                    command.handler,
                    CommandHandler::JsonCellRpc
                        | CommandHandler::NativeCellRpc { .. }
                        | CommandHandler::NativeWork
                        | CommandHandler::NativeContainerOutbound
                        | CommandHandler::NativeEventRpc
                        | CommandHandler::NativeFetch
                        | CommandHandler::NativeWebSocket
                )
            })
    }

    pub(crate) fn start_cell_rpc(
        &self,
        contract: &OperationContract,
        target: CommandTarget<'_>,
        input: &[u8],
        transaction: &CommandTransaction<'_>,
        activation: &mut Option<CellRpcActivation>,
    ) -> anyhow::Result<HandlerFuture<Vec<u8>>> {
        if contract.operation == super::native_event_rpc::OPERATION {
            self.validate_command_admission(contract, CommandAdmission::Event)?;
        } else if matches!(
            contract.operation.as_str(),
            super::native_work::OPERATION | super::native_container_outbound::OPERATION
        ) {
            self.validate_system_operation(contract)?;
        } else {
            self.validate_operation(contract)?;
        }
        anyhow::ensure!(
            self.is_cell_rpc(&contract.operation),
            RegistrationError::KindMismatch
        );
        let factory = self
            .cell_factory
            .as_ref()
            .ok_or(super::CommandFailure::UnsupportedCapability)?;
        let epoch = target
            .route_epoch
            .ok_or(super::CommandFailure::UnsupportedCapability)?;
        let _guard = CallbackGuard::enter()?;
        let method = match &self
            .commands
            .get(&contract.operation)
            .or_else(|| self.system_commands.get(&contract.operation))
            .ok_or(RegistrationError::KindMismatch)?
            .handler
        {
            CommandHandler::JsonCellRpc => CellRpcMethod::Json(&contract.operation),
            CommandHandler::NativeCellRpc { method, json_only } => CellRpcMethod::Owned {
                method,
                json_only: *json_only,
            },
            CommandHandler::NativeWork => CellRpcMethod::Work,
            CommandHandler::NativeContainerOutbound => CellRpcMethod::ContainerOutbound,
            CommandHandler::NativeEventRpc => CellRpcMethod::Event,
            CommandHandler::NativeFetch => CellRpcMethod::Fetch,
            CommandHandler::NativeWebSocket => CellRpcMethod::WebSocket,
            CommandHandler::Registered(_) => return Err(RegistrationError::KindMismatch.into()),
        };
        if self.has_local_storage_policy() {
            self.configure_local_storage(&transaction.storage()?, target.cell, false);
        }
        if !self.providers.is_empty() {
            let storage = transaction.storage()?;
            if let Some(supervision) = &self.provider_supervision {
                let installed = storage
                    .resources()
                    .provider_supervision
                    .get_or_init(|| supervision.clone());
                anyhow::ensure!(
                    installed.same_registrations(supervision),
                    "provider supervision changed within an activation"
                );
            } else {
                anyhow::ensure!(
                    storage.resources().provider_supervision.get().is_none(),
                    "provider supervision was removed within an activation"
                );
            }
            let installed = storage
                .resources()
                .provider_bindings
                .get_or_init(|| self.providers.clone());
            anyhow::ensure!(
                installed.as_ref() == self.providers.as_ref(),
                "provider declaration changed within an activation"
            );
            for (name, checkpoint) in
                crate::storage::container_bindings::list(crate::storage::RAFT_STORAGE_SCOPE)?
            {
                anyhow::ensure!(
                    self.providers
                        .get(&name)
                        .is_some_and(|declaration| declaration.accepts(&checkpoint.record)),
                    "retained provider journal has an undeclared backend configuration"
                );
            }
            for task in
                crate::storage::container_maintenance::list(crate::storage::RAFT_STORAGE_SCOPE)?
            {
                let checkpoint = crate::storage::container_bindings::load(
                    crate::storage::RAFT_STORAGE_SCOPE,
                    &task.binding,
                )?
                .ok_or_else(|| anyhow::anyhow!("provider maintenance journal missing"))?;
                anyhow::ensure!(
                    checkpoint.record.generation == task.generation
                        && self
                            .provider_supervision
                            .as_ref()
                            .and_then(
                                |supervision| supervision.find(&task.binding, &checkpoint.record)
                            )
                            .is_some_and(|registration| registration.policy == task.policy),
                    "retained provider maintenance has an undeclared policy"
                );
            }
        }
        let storage = transaction.storage()?;
        if !self.facet_factories.is_empty() {
            let admitted = storage
                .resources()
                .facet_factories
                .get_or_init(|| self.facet_factories.clone());
            anyhow::ensure!(
                Arc::ptr_eq(admitted, &self.facet_factories),
                super::CommandFailure::UnsupportedCapability
            );
        }
        storage
            .resources()
            .sandbox_catalog
            .store(self.sandbox_catalog, std::sync::atomic::Ordering::Release);
        storage
            .resources()
            .sandbox_execution
            .store(self.sandbox_execution, std::sync::atomic::Ordering::Release);
        storage
            .resources()
            .websockets
            .store(self.has_websockets(), std::sync::atomic::Ordering::Release);
        storage
            .resources()
            .sse
            .store(self.sse, std::sync::atomic::Ordering::Release);
        match &self.container_adapter {
            Some(binding) => {
                let installed = storage
                    .resources()
                    .container_adapter
                    .get_or_init(|| binding.clone());
                anyhow::ensure!(
                    Arc::ptr_eq(installed, binding),
                    "native container adapter changed within an activation"
                );
            }
            None => anyhow::ensure!(
                storage.resources().container_adapter.get().is_none(),
                "native container adapter was removed within an activation"
            ),
        }
        factory.start(target.cell, epoch, method, input, transaction, activation)
    }

    pub(crate) fn accepts_cell_activation(&self, activation: &CellRpcActivation) -> bool {
        self.cell_factory
            .as_ref()
            .is_some_and(|factory| factory.accepts(activation))
    }

    pub(crate) fn poll_cell_rpc(
        future: &mut HandlerFuture<Vec<u8>>,
        context: &mut TaskContext<'_>,
    ) -> Poll<anyhow::Result<Vec<u8>>> {
        let _guard = CallbackGuard::enter()?;
        future.as_mut().poll(context)
    }

    pub(crate) fn poll_cell_work(
        future: &mut HandlerFuture<()>,
        context: &mut TaskContext<'_>,
    ) -> Poll<anyhow::Result<()>> {
        let _guard = CallbackGuard::enter()?;
        future.as_mut().poll(context)
    }

    /// Register a normal command with authenticated, durable receiver receipts.
    /// Business changes and the deduplication record commit atomically. Native
    /// callbacks remain trusted and must not leak a receipt before commit.
    pub fn inbox(
        mut self,
        operation: impl Into<String>,
        digest: [u8; 32],
        inbox: super::RaftInbox,
        callback: impl for<'a> Fn(&CommandContext<'a>, &[u8]) -> anyhow::Result<Vec<u8>>
            + Send
            + Sync
            + 'static,
    ) -> Result<Self, RegistrationError> {
        let operation = operation.into();
        self.validate_new(&operation, digest)?;
        if self
            .inboxes
            .values()
            .any(|existing| existing.max_sources != inbox.max_sources)
        {
            return Err(RegistrationError::Invalid(
                "inconsistent class inbox source limit",
            ));
        }
        self.inboxes.insert(operation.clone(), inbox.clone());
        let contract = OperationContract {
            operation: operation.clone(),
            kind: OperationKind::Command,
            digest,
        };
        self.commands.insert(
            operation,
            Command {
                digest,
                handler: CommandHandler::Registered(Arc::new(move |context, input| {
                    inbox.receive(context, &contract, input, &callback)
                })),
            },
        );
        self.bind_command_manifest();
        Ok(self)
    }

    pub(crate) fn validate_command_identity(
        &self,
        scope: &CellHistory,
        contract: &OperationContract,
        id: CommandId,
        durability: Durability,
        input: &[u8],
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            id.client != super::native_container_outbound::client()
                || !self
                    .system_commands
                    .contains_key(super::native_container_outbound::OPERATION),
            super::CommandFailure::UnsupportedCapability
        );
        let ingress = id.client == super::sql_ingress_identity::client();
        let event = self.event_contract().as_ref() == Some(contract);
        let fetch = self
            .commands
            .get(&contract.operation)
            .is_some_and(|command| matches!(command.handler, CommandHandler::NativeFetch));
        let websocket = self
            .commands
            .get(&contract.operation)
            .is_some_and(|command| matches!(command.handler, CommandHandler::NativeWebSocket));
        let nonce = if event {
            super::native_event_rpc::has_ingress_nonce(input)
        } else if fetch {
            super::native_fetch::has_ingress_nonce(input)
        } else if websocket {
            super::native_websocket::decode(input).is_ok()
        } else {
            super::native_rpc::has_ingress_nonce(input)
        };
        if self.name == crate::deploy::KV_CLASS
            && contract.operation == super::super::kv::PUT_IDENTIFIED
        {
            anyhow::ensure!(
                id.client
                    .bytes()
                    .starts_with(super::super::kv::PUT_IDENTITY_PREFIX)
                    && !nonce,
                super::CommandFailure::UnsupportedCapability
            );
        }
        if id
            .client
            .bytes()
            .starts_with(super::super::kv::EDIT_IDENTITY_PREFIX)
        {
            anyhow::ensure!(
                self.name == crate::deploy::KV_CLASS
                    && contract.operation == super::super::kv::OPERATOR
                    && !nonce,
                super::CommandFailure::UnsupportedCapability
            );
        }
        let ingress_class = matches!(
            self.name.as_str(),
            crate::deploy::SQL_CLASS
                | crate::deploy::QUEUE_CLASS
                | crate::deploy::KV_CLASS
                | crate::deploy::EVENT_STREAM_CLASS
                | crate::deploy::EVENT_CATALOG_CLASS
        ) || self.has_native_ingress();
        if (ingress_class && ingress) || ((event || self.is_cell_rpc(&contract.operation)) && nonce)
        {
            anyhow::ensure!(
                ingress
                    && ingress_class
                    && (event || self.is_cell_rpc(&contract.operation))
                    && nonce,
                super::CommandFailure::UnsupportedCapability
            );
            if event {
                super::native_event_rpc::decode(scope.cell.as_str(), input)?;
            } else if fetch {
                super::native_fetch::decode_request(input)?;
            } else if websocket {
                super::native_websocket::decode(input)?;
            } else {
                super::native_rpc::decode_request(input)?;
            }
        }
        if let Some(inbox) = self.inboxes.get(&contract.operation) {
            anyhow::ensure!(
                durability >= inbox.durability,
                super::CommandFailure::UnsupportedCapability
            );
            let incoming = crate::raft::effects::delivery::authenticate(
                input,
                &inbox.grants,
                scope,
                self.base_schema_digest,
                contract,
                inbox.signer.verification_key(),
                inbox.durability,
            )?;
            anyhow::ensure!(
                incoming.command == id,
                super::CommandFailure::CommandConflict
            );
        } else if !self.inboxes.is_empty() {
            anyhow::ensure!(
                !crate::raft::effects::delivery::reserved_client(id.client),
                super::CommandFailure::UnsupportedCapability
            );
        }
        if self.has_system_commands() {
            anyhow::ensure!(
                id.client != crate::raft::effects::system_client(scope)?,
                super::CommandFailure::UnsupportedCapability
            );
        }
        Ok(())
    }

    pub fn query(
        mut self,
        operation: impl Into<String>,
        digest: [u8; 32],
        callback: impl for<'a> Fn(&QueryContext<'a>, &[u8]) -> anyhow::Result<Vec<u8>>
            + Send
            + Sync
            + 'static,
    ) -> Result<Self, RegistrationError> {
        let operation = operation.into();
        self.validate_new(&operation, digest)?;
        self.queries.insert(
            operation,
            Query {
                digest,
                callback: Arc::new(callback),
            },
        );
        Ok(self)
    }

    pub fn contract(&self, operation: &str) -> Option<OperationContract> {
        let (kind, digest) = if let Some(command) = self.commands.get(operation) {
            (OperationKind::Command, command.digest)
        } else {
            (OperationKind::Query, self.queries.get(operation)?.digest)
        };
        Some(OperationContract {
            operation: operation.into(),
            kind,
            digest,
        })
    }

    pub fn validate_operation(
        &self,
        contract: &OperationContract,
    ) -> Result<(), RegistrationError> {
        validate_name(&contract.operation)?;
        let registered = self
            .contract(&contract.operation)
            .ok_or_else(|| RegistrationError::UnknownOperation(contract.operation.clone()))?;
        if registered.kind != contract.kind {
            return Err(RegistrationError::KindMismatch);
        }
        if registered.digest != contract.digest {
            return Err(RegistrationError::ContractMismatch);
        }
        Ok(())
    }

    /// System operations are absent from public discovery and normal command
    /// validation. Only the node's owned business-feature adapters use them.
    pub(crate) fn system_contract(&self, operation: &str) -> Option<OperationContract> {
        if self.has_binding_maintenance() {
            if operation == crate::raft::execution::binding_seal::OPERATION {
                return Some(crate::raft::execution::binding_seal::contract());
            }
            if operation == crate::raft::execution::binding_seal::RESERVE {
                return Some(crate::raft::execution::binding_seal::reservation_contract());
            }
            if matches!(
                operation,
                crate::storage::raft_binding_recovery::CLAIM
                    | crate::storage::raft_binding_recovery::SETTLE
                    | crate::storage::raft_binding_recovery::SETTLE_ABORT
                    | crate::storage::raft_binding_recovery::SETTLE_ARMED
                    | crate::storage::raft_binding_recovery::CONFIRM
            ) {
                let domain = if operation == crate::storage::raft_binding_recovery::CLAIM {
                    crate::storage::raft_binding_recovery::CLAIM_CONTRACT_DOMAIN
                } else {
                    operation.as_bytes()
                };
                return Some(OperationContract {
                    operation: operation.into(),
                    kind: OperationKind::Command,
                    digest: Sha256::digest(domain).into(),
                });
            }
        }
        let command = self.system_commands.get(operation)?;
        if matches!(command.handler, CommandHandler::NativeEventRpc) {
            return None;
        }
        Some(OperationContract {
            operation: operation.into(),
            kind: OperationKind::Command,
            digest: command.digest,
        })
    }

    pub(crate) fn event_contract(&self) -> Option<OperationContract> {
        let contract = super::native_event_rpc::contract(&self.name);
        self.system_commands
            .get(&contract.operation)
            .filter(|command| matches!(command.handler, CommandHandler::NativeEventRpc))
            .map(|_| contract)
    }

    pub(crate) fn event_query_contract(&self) -> Option<OperationContract> {
        self.event_contract()
            .map(|_| super::native_event_query::contract(&self.name))
    }

    pub(crate) fn queue_query_contract(&self) -> Option<OperationContract> {
        self.queue_operator_contract()
            .map(|_| super::native_queue_query::contract())
    }

    /// Present for every class that constructs cells; filesystem browsing
    /// within it still requires a registered filesystem policy.
    pub(crate) fn operator_query_contract(&self) -> Option<OperationContract> {
        self.cell_factory
            .as_ref()
            .map(|_| super::native_operator_query::contract())
    }

    pub(crate) fn queue_metrics_query_contract(&self) -> Option<OperationContract> {
        (self.name == crate::deploy::QUEUE_CLASS
            && self.binding_contract("__queueMetrics").is_some())
        .then(super::native_queue_metrics::contract)
    }

    pub(crate) fn validate_query_admission(
        &self,
        contract: &OperationContract,
        admission: QueryAdmission,
    ) -> Result<(), RegistrationError> {
        match admission {
            QueryAdmission::Public => self.validate_operation(contract),
            QueryAdmission::Event(_) if self.event_query_contract().as_ref() == Some(contract) => {
                Ok(())
            }
            QueryAdmission::Event(_) => Err(RegistrationError::ContractMismatch),
            QueryAdmission::QueueOperator(_)
                if self.queue_query_contract().as_ref() == Some(contract) =>
            {
                Ok(())
            }
            QueryAdmission::QueueOperator(_) => Err(RegistrationError::ContractMismatch),
            QueryAdmission::QueueMetrics(_)
                if self.queue_metrics_query_contract().as_ref() == Some(contract) =>
            {
                Ok(())
            }
            QueryAdmission::QueueMetrics(_) => Err(RegistrationError::ContractMismatch),
            QueryAdmission::Operator(_)
                if self.operator_query_contract().as_ref() == Some(contract) =>
            {
                Ok(())
            }
            QueryAdmission::Operator(_) => Err(RegistrationError::ContractMismatch),
            QueryAdmission::BindingPrepare(_)
                if self.has_binding_maintenance()
                    && *contract
                        == crate::raft::execution::binding_seal::prepare_query_contract() =>
            {
                Ok(())
            }
            QueryAdmission::BindingPrepare(_) => Err(RegistrationError::ContractMismatch),
        }
    }

    pub(crate) fn validate_command_admission(
        &self,
        contract: &OperationContract,
        admission: CommandAdmission,
    ) -> Result<(), RegistrationError> {
        match admission {
            CommandAdmission::Public => self.validate_operation(contract),
            CommandAdmission::System => self.validate_system_operation(contract),
            CommandAdmission::Binding
                if self.binding_contract(&contract.operation).as_ref() == Some(contract) =>
            {
                Ok(())
            }
            CommandAdmission::Event | CommandAdmission::BindingEvent
                if self.event_contract().as_ref() == Some(contract) =>
            {
                Ok(())
            }
            CommandAdmission::Binding
            | CommandAdmission::Event
            | CommandAdmission::BindingEvent => Err(RegistrationError::ContractMismatch),
        }
    }

    pub(crate) fn has_system_commands(&self) -> bool {
        !self.system_commands.is_empty()
            || self.has_binding_maintenance()
            || self.uses_cell_factory()
    }

    /// Bindings require the shared recovery owner even without user effects.
    /// Target retirement itself is invoked by the claiming source owner.
    pub(crate) fn has_native_callbacks(&self) -> bool {
        self.system_commands
            .contains_key(super::native_work::OPERATION)
    }

    pub(crate) fn has_scheduled_work(&self) -> bool {
        self.system_commands
            .keys()
            .any(|name| name != super::native_container_outbound::OPERATION)
            || self.has_binding_maintenance()
            || self.uses_cell_factory()
    }

    pub(crate) fn has_invocation_expiry(&self) -> bool {
        self.uses_cell_factory()
    }

    pub(crate) fn has_binding_maintenance(&self) -> bool {
        self.cell_binding_classes()
            .is_some_and(|classes| !classes.is_empty())
    }

    pub(crate) fn validate_system_operation(
        &self,
        contract: &OperationContract,
    ) -> Result<(), RegistrationError> {
        if self.system_contract(&contract.operation).as_ref() != Some(contract) {
            return Err(RegistrationError::ContractMismatch);
        }
        Ok(())
    }

    pub(crate) fn register_system_command(
        &mut self,
        operation: String,
        digest: [u8; 32],
        callback: impl for<'a> Fn(&CommandContext<'a>, &[u8]) -> anyhow::Result<Vec<u8>>
            + Send
            + Sync
            + 'static,
    ) -> Result<(), RegistrationError> {
        validate_name(&operation)?;
        if !operation.starts_with("__sys_raft_")
            || digest == [0; 32]
            || self.system_commands.contains_key(&operation)
            || self.system_commands.len() >= 64
        {
            return Err(RegistrationError::Invalid("system command"));
        }
        self.system_commands.insert(
            operation,
            Command {
                digest,
                handler: CommandHandler::Registered(Arc::new(callback)),
            },
        );
        self.bind_command_manifest();
        Ok(())
    }

    pub(crate) fn invoke_command(
        &self,
        contract: &OperationContract,
        target: CommandTarget<'_>,
        command: CommandId,
        durability: Durability,
        transaction: &CommandTransaction<'_>,
        input: &[u8],
    ) -> anyhow::Result<Vec<u8>> {
        self.invoke_registered_command(
            RegisteredCommand::Application(contract),
            target,
            command,
            durability,
            transaction,
            input,
        )
    }

    pub(crate) fn invoke_system_command(
        &self,
        scope: &CellHistory,
        request: &crate::raft::execution::CommandRequest,
        transaction: &CommandTransaction<'_>,
        input: &[u8],
        limits: crate::raft::execution::ExecutionLimits,
        origin: crate::storage::raft_binding_recovery::Origin,
    ) -> anyhow::Result<Vec<u8>> {
        let contract = OperationContract {
            operation: request.operation.clone(),
            kind: OperationKind::Command,
            digest: request.contract_digest,
        };
        self.validate_system_operation(&contract)?;
        if contract.operation == crate::raft::execution::binding_seal::OPERATION {
            let _guard = CallbackGuard::enter()?;
            return crate::raft::execution::binding_seal::execute(
                self,
                scope,
                request.id,
                request.durability,
                transaction,
                input,
                limits,
            );
        }
        if contract.operation == crate::raft::execution::binding_seal::RESERVE {
            let _guard = CallbackGuard::enter()?;
            return crate::raft::execution::binding_seal::reserve(
                self,
                scope,
                request.id,
                request.durability,
                transaction,
                input,
                limits,
            );
        }
        if matches!(
            contract.operation.as_str(),
            crate::storage::raft_binding_recovery::CLAIM
                | crate::storage::raft_binding_recovery::SETTLE
                | crate::storage::raft_binding_recovery::SETTLE_ABORT
                | crate::storage::raft_binding_recovery::SETTLE_ARMED
                | crate::storage::raft_binding_recovery::CONFIRM
        ) {
            let _guard = CallbackGuard::enter()?;
            anyhow::ensure!(
                input.len() <= crate::storage::raft_binding_recovery::MAX_METADATA,
                super::CommandFailure::Overloaded
            );
            let connection = transaction.framework()?;
            if contract.operation == crate::storage::raft_binding_recovery::CLAIM {
                let claimed = crate::storage::raft_binding_recovery::claim(
                    &connection,
                    scope,
                    origin,
                    transaction.inputs().now_unix_millis,
                    &serde_json::from_slice(input)?,
                    request,
                )?;
                if claimed != crate::storage::raft_binding_recovery::ClaimOutcome::Gone {
                    transaction.pin_binding_receipt(request.id)?;
                }
                return Ok(vec![claimed as u8]);
            }
            if contract.operation == crate::storage::raft_binding_recovery::CONFIRM {
                crate::storage::raft_binding_recovery::confirm(
                    &connection,
                    scope,
                    origin,
                    request.durability,
                    &serde_json::from_slice(input)?,
                )?;
                return Ok(vec![1]);
            }
            let settlement = serde_json::from_slice(input)?;
            if crate::storage::raft_binding_recovery::settle(
                &connection,
                scope,
                origin,
                request.durability,
                &settlement,
                request,
            )? {
                transaction.pin_binding_receipt(request.id)?;
            }
            return Ok(vec![1]);
        }
        self.invoke_registered_command(
            RegisteredCommand::System(&contract),
            CommandTarget {
                cell: scope,
                route_epoch: None,
            },
            request.id,
            request.durability,
            transaction,
            input,
        )
    }

    fn invoke_registered_command(
        &self,
        registration: RegisteredCommand<'_>,
        target: CommandTarget<'_>,
        command: CommandId,
        durability: Durability,
        transaction: &CommandTransaction<'_>,
        input: &[u8],
    ) -> anyhow::Result<Vec<u8>> {
        let (contract, commands) = match registration {
            RegisteredCommand::Application(contract) => {
                self.validate_operation(contract)?;
                (contract, &self.commands)
            }
            RegisteredCommand::System(contract) => {
                self.validate_system_operation(contract)?;
                (contract, &self.system_commands)
            }
        };
        anyhow::ensure!(
            contract.kind == OperationKind::Command,
            RegistrationError::KindMismatch
        );
        let handler = &commands
            .get(&contract.operation)
            .ok_or(RegistrationError::KindMismatch)?
            .handler;
        let CommandHandler::Registered(callback) = handler else {
            let mut activation = None;
            let result = (|| {
                let future =
                    self.start_cell_rpc(contract, target, input, transaction, &mut activation)?;
                // The low-level synchronous verification entry point cannot park
                // or retain a native instance after returning its private view.
                let _guard = CallbackGuard::enter()?;
                future
                    .now_or_never()
                    .ok_or(super::CommandFailure::UnsupportedCapability)?
            })();
            if let Some(activation) = activation {
                activation.close()?;
            }
            return result;
        };
        let _guard = CallbackGuard::enter()?;
        if self.has_local_storage_policy() {
            self.configure_local_storage(&transaction.storage()?, target.cell, false);
        }
        callback(
            &CommandContext {
                scope: target.cell,
                command,
                transaction,
                blobs: self.blobs,
                alarm_limits: self.alarm_limits,
                alarm_names: &self.alarm_names,
                durability,
                schema_digest: self.schema_digest,
                definition_digest: self.base_schema_digest,
                outbox: self.outbox.as_deref(),
            },
            input,
        )
    }

    pub(crate) fn invoke_cell_query(
        &self,
        contract: &OperationContract,
        observation: &CellVersionObservation,
        database: ImmutableQuery,
        input: &[u8],
        admission: QueryAdmission,
    ) -> anyhow::Result<Vec<u8>> {
        self.invoke_cell_query_returning(contract, observation, database, input, admission)
            .0
    }

    /// Invoke as [`Self::invoke_cell_query`] does, and return the connection
    /// unless the callback unwound or a frame reference outlived it.
    pub(crate) fn invoke_cell_query_returning(
        &self,
        contract: &OperationContract,
        observation: &CellVersionObservation,
        database: ImmutableQuery,
        input: &[u8],
        admission: QueryAdmission,
    ) -> (anyhow::Result<Vec<u8>>, Option<ImmutableQuery>) {
        let identity = &observation.version.history;
        if let Err(error) = self.validate_query_admission(contract, admission) {
            return (Err(error.into()), Some(database));
        }
        if contract.kind != OperationKind::Query {
            return (
                Err(anyhow::anyhow!(RegistrationError::KindMismatch)),
                Some(database),
            );
        }
        let mut returned = None;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = CallbackGuard::enter()?;
            let (result, database) = QueryFrame::run_returning(database, |frame| {
                if self.has_local_storage_policy() {
                    self.configure_local_storage(&frame.storage(), identity, true);
                }
                let context = QueryContext {
                    observation,
                    frame,
                    blobs: self.blobs,
                    outbox: self.outbox.as_deref(),
                    schema: self.schema_digest,
                    sandbox_catalog: self.sandbox_catalog,
                };
                match admission {
                    QueryAdmission::Public => (self
                        .queries
                        .get(&contract.operation)
                        .ok_or(RegistrationError::KindMismatch)?
                        .callback)(&context, input),
                    QueryAdmission::Event(_) => super::native_event_query::invoke(&context, input),
                    QueryAdmission::QueueOperator(_) => {
                        super::native_queue_query::invoke(&context, input)
                    }
                    QueryAdmission::QueueMetrics(_) => {
                        super::native_queue_metrics::invoke(&context, input)
                    }
                    QueryAdmission::Operator(_) => super::native_operator_query::invoke(
                        &context,
                        input,
                        self.filesystem.is_some(),
                    ),
                    QueryAdmission::BindingPrepare(_) => {
                        // This reader uses the selected SQL worker's current
                        // quorum grant rather than a registered application callback.
                        anyhow::bail!(super::CommandFailure::UnsupportedCapability)
                    }
                }
            });
            returned = database;
            result
        }))
        .unwrap_or_else(|panic| Err(crate::native_worker::panic_error(panic)));
        (result, returned)
    }

    pub(crate) fn has_native_ingress(&self) -> bool {
        self.cell_configuration_digest().is_some()
            && self
                .queries
                .get(super::sql_ingress_identity::OPERATION)
                .is_some_and(|query| query.digest == super::sql_ingress_identity::native_digest())
    }

    fn bind_command_manifest(&mut self) {
        let mut hash = Sha256::new();
        hash.update(b"cellule-cell-class-call-schedule-1");
        hash.update(self.base_schema_digest);
        hash.update(b"raft-receipt-owner-reserved-due-index-1");
        hash.update(b"raft-binding-recovery-receipt-pin-1");
        hash.update(b"raft-system-owner-floor-reservation-1");
        hash.update(b"raft-fixed-invocation-expiry-checkpoint-1");
        hash.update(b"raft-fixed-target-reservation-checkpoint-1");
        hash.update(b"raft-source-recovery-receipt-bank-1");
        if self.uses_cell_factory() {
            hash.update(b"raft-invocation-receipt-free-expiry-1");
            hash.update(b"raft-invocation-owner-admission-1");
            hash.update(b"binding-recovery-receipts-1");
            hash.update(b"binding-source-reserved-arm-storage-1");
            hash.update(b"binding-source-compact-recovery-reference-1");
            hash.update(b"binding-source-fixed-destination-key-1");
            hash.update(b"binding-source-intent-rowid-1");
        }
        if self.sandbox_catalog {
            hash.update(b"shared-sandbox-catalog-1");
            hash.update(b"shared-sandbox-owner-minimum-1");
        }
        if self.sandbox_execution {
            hash.update(b"shared-sandbox-execution-1");
            hash.update(b"shared-sandbox-owner-minimum-1");
        }
        if let Some(binding) = &self.container_adapter {
            hash.update(b"native-container-adapter-1");
            hash.update(b"native-container-bounded-execution-1");
            hash.update((binding.max_body_bytes as u64).to_be_bytes());
        }
        if let Some(supervision) = &self.provider_supervision {
            hash.update(b"provider-supervision-1");
            hash.update(supervision.contract_digest());
        }
        if !self.providers.is_empty() {
            hash.update(b"provider-bindings-1");
            hash.update((self.providers.len() as u16).to_be_bytes());
            for (name, declaration) in self.providers.iter() {
                for text in [
                    name,
                    &declaration.provider,
                    &declaration.configuration_digest,
                ] {
                    hash.update((text.len() as u16).to_be_bytes());
                    hash.update(text.as_bytes());
                }
            }
        }
        if let Some(policy) = self.filesystem {
            hash.update(b"filesystem-1");
            hash.update(policy.creation_mask.to_be_bytes());
            hash.update([u8::from(policy.read_only)]);
        }
        for (name, policy) in self.cell_queues.iter() {
            hash.update(b"cell-queue-1");
            hash.update((name.len() as u64).to_be_bytes());
            hash.update(name.as_bytes());
            hash.update(policy.max_messages.to_be_bytes());
            hash.update(policy.max_message_bytes.to_be_bytes());
            hash.update(policy.max_attempts.to_be_bytes());
            hash.update(policy.visibility_timeout_ms.to_be_bytes());
            hash.update([u8::from(policy.automatic)]);
        }
        if let Some(policy) = self.event_log {
            hash.update(b"cell-event-log-1");
            hash.update(policy.retained_records.to_be_bytes());
            hash.update(policy.max_record_bytes.to_be_bytes());
        }
        if let Some(capabilities) = self.cell_storage {
            hash.update(b"cell-storage-1");
            hash.update([
                u8::from(capabilities.kv),
                u8::from(capabilities.sql),
                u8::from(capabilities.workflow.is_some()),
            ]);
            if let Some(policy) = capabilities.workflow {
                hash.update(policy.max_instances.to_be_bytes());
                hash.update(policy.max_payload_bytes.to_be_bytes());
            }
        }
        if self.has_native_ingress() {
            hash.update(b"native-cell-ingress-1");
            hash.update(super::sql_ingress_identity::native_digest());
        }
        if !self.facet_factories.is_empty() {
            hash.update(b"native-cell-facet-factories-1");
            hash.update((self.facet_factories.len() as u16).to_be_bytes());
            for (name, (digest, _)) in self.facet_factories.iter() {
                hash.update((name.len() as u16).to_be_bytes());
                hash.update(name.as_bytes());
                hash.update(digest);
            }
        }
        if let Some(initializer) = &self.initializer {
            hash.update(b"initializer-1");
            hash.update(initializer.digest);
        }
        if let Some(limits) = self.blobs {
            hash.update(b"immutable-blobs-1");
            for size in [
                limits.max_blob_bytes,
                limits.max_objects,
                limits.max_total_bytes,
            ] {
                hash.update((size as u64).to_be_bytes());
            }
        }
        if let Some(limits) = self.alarm_limits {
            hash.update(b"alarms-1");
            hash.update((limits.max_alarms as u64).to_be_bytes());
            hash.update((limits.max_payload_bytes as u64).to_be_bytes());
        }
        if !self.inboxes.is_empty() {
            hash.update(b"inboxes-1");
            hash.update((self.inboxes.len() as u64).to_be_bytes());
            for (name, inbox) in &self.inboxes {
                hash.update((name.len() as u16).to_be_bytes());
                hash.update(name.as_bytes());
                hash.update(inbox.identity());
            }
        }
        // Outbox limits, keys and bindings are included by the mandatory system
        // command digests. Definitions cannot silently change after restart.
        hash.update((self.commands.len() as u16).to_be_bytes());
        // BTree order makes declaration order irrelevant. A voter cannot omit
        // or alter required commands while claiming the same application root.
        for (name, command) in &self.commands {
            hash.update((name.len() as u16).to_be_bytes());
            hash.update(name.as_bytes());
            hash.update(command.digest);
        }
        if self.uses_cell_factory() {
            if let Some(configuration) = self
                .cell_factory
                .as_ref()
                .and_then(|f| f.configuration_digest())
            {
                hash.update(b"cell-configuration-1");
                hash.update(configuration);
            }
            hash.update(b"json-cell-rpc-1");
            for (name, command) in &self.commands {
                if matches!(command.handler, CommandHandler::JsonCellRpc) {
                    hash.update((name.len() as u16).to_be_bytes());
                    hash.update(name.as_bytes());
                }
            }
        }
        for (name, command) in &self.commands {
            if let CommandHandler::NativeCellRpc { method, json_only } = &command.handler {
                hash.update(b"native-cell-rpc-error-replies-1");
                hash.update((name.len() as u16).to_be_bytes());
                hash.update(name.as_bytes());
                hash.update((method.len() as u16).to_be_bytes());
                hash.update(method.as_bytes());
                hash.update([u8::from(*json_only)]);
            }
        }
        if self
            .commands
            .values()
            .any(|c| matches!(c.handler, CommandHandler::NativeFetch))
        {
            hash.update(b"native-cell-buffered-http-ingress-1");
        }
        if self.has_websockets() {
            hash.update(b"native-cell-shared-websocket-sessions-1");
        }
        if self.sse {
            hash.update(b"native-cell-shared-sse-sessions-1");
        }
        if self.has_binding_maintenance() {
            hash.update(b"binding-sequence-seal-1");
            hash.update(crate::raft::execution::binding_seal::contract().digest);
            hash.update(crate::raft::execution::binding_seal::prepare_query_contract().digest);
            hash.update(crate::storage::raft_binding_recovery::CLAIM_CONTRACT_DOMAIN);
            hash.update(crate::storage::raft_binding_recovery::SETTLE.as_bytes());
            hash.update(crate::storage::raft_binding_recovery::SETTLE_ABORT.as_bytes());
            hash.update(crate::storage::raft_binding_recovery::SETTLE_ARMED.as_bytes());
            hash.update(crate::storage::raft_binding_recovery::CONFIRM.as_bytes());
            hash.update(b"binding-dispatch-checkpoint-and-settlement-confirmation-1");
        }
        if !self.system_commands.is_empty() {
            hash.update(b"system-commands-1");
            hash.update((self.system_commands.len() as u16).to_be_bytes());
            for (name, command) in &self.system_commands {
                hash.update((name.len() as u16).to_be_bytes());
                hash.update(name.as_bytes());
                hash.update(command.digest);
            }
        }
        self.schema_digest = hash.finalize().into();
    }

    fn validate_new(&self, operation: &str, digest: [u8; 32]) -> Result<(), RegistrationError> {
        validate_name(operation)?;
        if operation.starts_with("__sys_raft_") {
            return Err(RegistrationError::Invalid("reserved system command"));
        }
        if operation == super::sql_ingress_identity::OPERATION
            && !crate::deploy::is_reserved_class(&self.name)
        {
            return Err(RegistrationError::Invalid("reserved ingress query"));
        }
        if digest == [0; 32] {
            return Err(RegistrationError::Invalid("operation digest"));
        }
        if self.commands.contains_key(operation)
            || self.queries.contains_key(operation)
            || self.alarm_names.contains(operation)
        {
            return Err(RegistrationError::Duplicate(operation.into()));
        }
        if self.commands.len() + self.queries.len() >= 256 {
            return Err(RegistrationError::Limit);
        }
        Ok(())
    }
}

pub(super) fn validate_name(name: &str) -> Result<(), RegistrationError> {
    if !cellule_logic::cell::valid_cell_scope(name) || name.len() > 128 || name.contains(':') {
        return Err(RegistrationError::Invalid("class/operation name"));
    }
    Ok(())
}

#[cfg(test)]
#[path = "class_initializer_tests.rs"]
mod initializer_tests;
