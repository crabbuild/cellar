// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

#![doc = include_str!("README.md")]

use crate::engine_api::{HttpResponse, QueueBatch, QueueDispatchResult, RequestBody, RpcData};
use anyhow::{anyhow, Result};
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::{Arc, Mutex};

mod admission;
mod authority;
pub use admission::ApplicationOverloaded;
pub use authority::InvocationAuthority;
pub use concurrency::CallbackScope;
pub mod assets;
pub mod blob;
pub mod cache;
pub(crate) mod cell_bindings;
pub mod cell_queue;
pub mod cell_storage;
pub mod cell_workflow;
pub mod cells;
pub(crate) mod concurrency;
pub(crate) mod concurrency_shared;
pub mod consensus;
mod container_bindings;
pub(crate) mod container_controller;
mod container_execution;
mod container_execution_wire;
pub(crate) mod container_supervision;
pub mod containers;
pub mod cron;
pub mod event_log;
pub mod event_stream;
pub mod events;
pub mod facets;
pub mod filesystem;
pub mod fleet_command;
pub mod html_rewriter;
pub mod http;
pub mod kv;
pub mod limits;
pub mod linux_sandbox;
pub mod loader;
pub(crate) mod outbox;
pub mod queue;
pub mod rpc;
pub(crate) mod sandbox_catalog;
pub mod service;
pub mod sockets;
pub mod sql;
pub mod storage;
pub mod streams;
pub mod websocket;
mod websocket_port;
pub(crate) mod websocket_shared;
pub mod workflow;
#[doc(hidden)]
pub use storage::AlarmDiagnostics;
pub use storage::{
    ListOptions, OutboxBlocked, OutboxLane, OutboxObservation, OutboxOptions, OutboxPage,
    OutboxRevision, Storage, TransactionStorage,
};

/// An owned application callback; the host supplies its execution and lifetime.
pub type HandlerFuture<T> =
    std::pin::Pin<Box<dyn Future<Output = anyhow::Result<T>> + Send + 'static>>;

pub type SqlResult = (Vec<String>, Vec<Vec<serde_json::Value>>, u64);

/// A persisted structured value. A capability tree retains its original
/// marker; callers must materialize its stubs through the host protocol.
#[derive(Clone, Debug)]
pub struct StoredClone {
    pub value: cellule_native::clone::StructuredValue,
    pub stored_stubs: bool,
}

pub fn decode_rpc(data: &RpcData) -> Result<cellule_native::clone::StructuredValue> {
    match data {
        RpcData::Json(json) => {
            cellule_native::clone::StructuredValue::from_json(serde_json::from_str(json)?)
        }
        RpcData::Structured(bytes) => cellule_native::clone::decode(bytes),
        RpcData::Leased { .. } => anyhow::bail!("RPC value requires an owned session decoder"),
    }
}

pub fn encode_rpc(value: &cellule_native::clone::StructuredValue) -> Result<RpcData> {
    Ok(RpcData::Structured(
        cellule_native::clone::encode(value)?.into(),
    ))
}

/// Read a response, retaining the original remote error envelope on failure.
pub fn decode_rpc_result(data: &RpcData) -> Result<cellule_native::clone::StructuredValue> {
    decode_rpc_result_with_limits(data, cellule_native::clone::Limits::default())
}

/// Bound routed results before materializing either a value or a remote error.
pub fn decode_rpc_result_with_limits(
    data: &RpcData,
    limits: cellule_native::clone::Limits,
) -> Result<cellule_native::clone::StructuredValue> {
    match data {
        RpcData::Json(json) => {
            anyhow::ensure!(
                json.len() <= limits.bytes,
                "RPC response exceeds byte limit"
            );
            let value = decode_rpc(data)?;
            cellule_native::clone::encode_with_limits(&value, limits)?;
            Ok(value)
        }
        RpcData::Structured(bytes) => {
            cellule_native::rpc::decode_response_with_limits(bytes, limits)
        }
        RpcData::Leased { .. } => anyhow::bail!("RPC result requires an owned session decoder"),
    }
}

pub struct Request {
    pub url: String,
    pub method: String,
    pub headers: Vec<(String, String)>,
    pub body: RequestBody,
    pub entrypoint: Option<crate::WorkerFetchEntrypoint>,
}

/// All events entering an application use the existing host job protocol.
pub enum Invocation {
    Fetch(Request),
    Rpc {
        entrypoint: String,
        operation: crate::WorkerRpcOperation,
        props: Vec<u8>,
    },
    CellRpc {
        method: String,
        args: RpcData,
    },
    Queue(QueueBatch),
    /// A leased job owned by this root cell. Settle its receipt in a transaction.
    CellQueue(cell_queue::Delivery),
    Scheduled(cron::Scheduled),
    Alarm {
        scheduled_ms: i64,
    },
    WebSocketOpen {
        id: u64,
        protocol: String,
    },
    WebSocketMessage {
        id: u64,
        data: crate::ws_registry::WsIn,
    },
    WebSocketClose {
        id: u64,
        code: u16,
        reason: String,
        was_clean: bool,
    },
}

pub enum Output {
    Http(HttpResponse),
    Bytes(Vec<u8>),
    Rpc(RpcData),
    Queue(QueueDispatchResult),
    WebSocket(crate::ws_registry::WsBatch),
    Done,
}

pub trait Cell: Send + Sync + 'static {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output>;
}

pub trait Application: Send + Sync + 'static {
    /// Select the shared primitive host, including producer-only applications
    /// that do not own a stream/catalog namespace.
    fn uses_raft_primitives(&self) -> bool {
        self.resolve_raft_class(crate::deploy::EVENT_STREAM_CLASS)
            .is_ok()
    }

    /// Trusted compiled resource ownership, validated before constructing cells.
    fn raft_event_definitions(&self) -> &[event_stream::Definition] {
        &[]
    }

    /// Host-owned provider backends; registration must perform no I/O.
    fn container_supervision(&self) -> Option<Arc<containers::Supervision>> {
        None
    }

    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output>;

    /// Validate compiled application requirements against this deployment before
    /// it becomes active. Implementations must not perform I/O or create cells.
    fn validate_configuration(
        &self,
        _options: &crate::engine_api::WorkerConfigOptions,
    ) -> Result<()> {
        Ok(())
    }

    /// Validate deployment-level event declarations before activation. This
    /// hook must perform no I/O or cell construction. The default retains the
    /// existing configuration validator for ordinary native applications.
    fn validate_deployment(&self, deployment: &crate::fleet::LoadedDeployment) -> Result<()> {
        self.validate_configuration(&deployment.options)
    }

    fn supports_cell(&self, class: &str) -> bool;

    /// Dedicated sandbox execution classes accept host-authenticated calls only.
    fn sandbox_executor(&self, _class: &str) -> Option<Arc<dyn containers::SandboxExecutor>> {
        None
    }

    /// Explicit compiled capability for a root-cell filesystem.
    fn filesystem_policy(&self, _class: &str) -> Option<filesystem::Policy> {
        None
    }

    /// Policy of a named queue in the root cell's own database.
    fn cell_queue_policy(&self, _class: &str, _queue: &str) -> Option<cell_queue::Policy> {
        None
    }

    /// Explicit compiled capability for a root cell's event log.
    fn event_log_policy(&self, _class: &str) -> Option<event_log::Policy> {
        None
    }

    /// Explicit capabilities for the root cell's scoped KV, SQL and workflows.
    fn cell_storage_capabilities(&self, _class: &str) -> Option<cell_storage::Capabilities> {
        None
    }

    /// Startup-owned typed method inventory. The host validates registered RPC
    /// input before constructing a business cell. This hook must perform no I/O.
    fn rpc_catalog(&self) -> Option<&rpc::Catalog> {
        None
    }

    fn create_cell(&self, context: Context, identity: &CellIdentity) -> Result<Arc<dyn Cell>>;

    /// Resolve a restricted Raft definition without invoking a mutable cell
    /// factory. Custom applications opt in explicitly; existing applications
    /// keep their Fleet dispatch behavior.
    fn resolve_raft_class(
        &self,
        class: &str,
    ) -> std::result::Result<Arc<consensus::RaftClass>, consensus::RegistrationError> {
        Err(
            if self.supports_cell(class) || self.supports_workflow(class) {
                consensus::RegistrationError::UnsupportedFactory(class.into())
            } else {
                consensus::RegistrationError::UnknownClass(class.into())
            },
        )
    }

    /// Resolve the immutable definition selected by a namespace, including
    /// cohosted deployments that export the same reserved service class.
    fn resolve_raft_namespace(
        &self,
        namespace: &consensus::NamespaceConfig,
        class: &str,
    ) -> std::result::Result<Arc<consensus::RaftClass>, consensus::RegistrationError> {
        let definition = self.resolve_raft_class(class)?;
        if definition.schema_digest() != namespace.schema_digest {
            return Err(consensus::RegistrationError::ContractMismatch);
        }
        Ok(definition)
    }

    fn supports_workflow(&self, _class: &str) -> bool {
        false
    }

    fn run_workflow(
        self: Arc<Self>,
        class: String,
        _context: Context,
        _event: workflow::Event,
        _steps: workflow::Step,
    ) -> HandlerFuture<cellule_native::clone::StructuredValue> {
        Box::pin(async move { Err(anyhow!("no native workflow handler for {class}")) })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CellIdentity {
    pub scope: String,
    pub class: String,
    pub name: Option<String>,
    pub epoch: u64,
}

type Factory = Arc<dyn Fn(Context, &CellIdentity) -> Result<Arc<dyn Cell>> + Send + Sync>;
type Handler = Arc<dyn Fn(Context, Invocation) -> HandlerFuture<Output> + Send + Sync>;
type WorkflowHandler = Arc<
    dyn Fn(
            Context,
            workflow::Event,
            workflow::Step,
        ) -> HandlerFuture<cellule_native::clone::StructuredValue>
        + Send
        + Sync,
>;

/// A compiled Rust application's handlers, Fleet factories and Raft definitions.
pub struct Registry {
    rpc: rpc::Catalog,
    handler: Handler,
    entrypoints: HashMap<String, Handler>,
    cells: HashMap<String, Factory>,
    filesystems: HashMap<String, filesystem::Policy>,
    cell_queues: HashMap<String, cell_queue::Policies>,
    event_logs: HashMap<String, event_log::Policy>,
    cell_storage: HashMap<String, cell_storage::Capabilities>,
    raft_classes: HashMap<String, Arc<consensus::RaftClass>>,
    raft_streams: Vec<event_stream::Definition>,
    raft_stream_successors: BTreeMap<String, event_stream::Successor>,
    raft_primitives: bool,
    raft_admission: Mutex<()>,
    raft_configuration: std::sync::OnceLock<RaftConfiguration>,
    raft_cron: std::sync::OnceLock<Arc<consensus::RaftClass>>,
    workflows: HashMap<String, WorkflowHandler>,
    workflow_digests: std::collections::BTreeMap<String, [u8; 32]>,
}

struct RaftConfiguration {
    digest: [u8; 32],
    classes: HashMap<String, Arc<consensus::RaftClass>>,
}

impl Registry {
    pub fn new(
        handler: impl Fn(Context, Invocation) -> HandlerFuture<Output> + Send + Sync + 'static,
    ) -> Self {
        Self {
            rpc: rpc::Catalog::new(),
            handler: Arc::new(handler),
            entrypoints: HashMap::new(),
            cells: HashMap::new(),
            filesystems: HashMap::new(),
            cell_queues: HashMap::new(),
            event_logs: HashMap::new(),
            cell_storage: HashMap::new(),
            raft_classes: HashMap::new(),
            raft_streams: Vec::new(),
            raft_stream_successors: BTreeMap::new(),
            raft_primitives: false,
            raft_admission: Mutex::new(()),
            raft_configuration: std::sync::OnceLock::new(),
            raft_cron: std::sync::OnceLock::new(),
            workflows: HashMap::new(),
            workflow_digests: Default::default(),
        }
    }

    /// Compile trusted EventStream resource ownership for shared Raft namespaces.
    /// New resources start at revision one; later changes use the stream's
    /// authorized configuration API and retain their existing incarnation.
    pub fn raft_event_stream(mut self, definition: event_stream::Definition) -> Result<Self> {
        definition.validate()?;
        anyhow::ensure!(
            self.raft_configuration.get().is_none(),
            "Raft resources are already admitted"
        );
        anyhow::ensure!(
            definition.revision == 1
                && self.raft_streams.len() + self.raft_stream_successors.len() < 256,
            "invalid initial Raft stream definition"
        );
        anyhow::ensure!(
            !self
                .raft_streams
                .iter()
                .any(
                    |current| current.resource.tenant == definition.resource.tenant
                        && current.resource.application == definition.resource.application
                        && (current.resource.id == definition.resource.id
                            || current.resource.name == definition.resource.name)
                )
                && !self
                    .raft_stream_successors
                    .contains_key(&definition.resource.id),
            "duplicate Raft stream resource or name"
        );
        self.raft_streams.push(definition);
        self.raft_streams.sort_by(|a, b| {
            (&a.resource.tenant, &a.resource.application, &a.resource.id).cmp(&(
                &b.resource.tenant,
                &b.resource.application,
                &b.resource.id,
            ))
        });
        self.check_event_definition_bytes()?;
        Ok(self)
    }

    /// Compile a successor into the same Raft namespace contract. Select its
    /// exact definition in the deployment after retiring the predecessor.
    /// Declare the chain before admitting any deployment. Omitted declarations
    /// keep using the initial stream definitions.
    pub fn raft_event_stream_successor(
        mut self,
        predecessor: &event_stream::Resource,
        definition: event_stream::Definition,
    ) -> Result<Self> {
        definition.validate()?;
        anyhow::ensure!(
            self.raft_configuration.get().is_none(),
            "Raft resources are already admitted"
        );
        anyhow::ensure!(
            definition.revision == 1
                && self.raft_streams.len() + self.raft_stream_successors.len() < 256
                && predecessor.same_name(&definition.resource),
            "invalid Raft stream successor"
        );
        anyhow::ensure!(
            self.raft_streams
                .iter()
                .any(|entry| entry.resource == *predecessor)
                || self
                    .raft_stream_successors
                    .get(&predecessor.id)
                    .is_some_and(|entry| entry.definition.resource == *predecessor),
            "Raft stream predecessor is not registered"
        );
        anyhow::ensure!(
            !self
                .raft_streams
                .iter()
                .any(|entry| entry.resource.id == definition.resource.id)
                && !self
                    .raft_stream_successors
                    .contains_key(&definition.resource.id)
                && !self
                    .raft_stream_successors
                    .values()
                    .any(|entry| entry.predecessor == *predecessor),
            "duplicate Raft stream successor or predecessor"
        );
        self.raft_stream_successors.insert(
            definition.resource.id.clone(),
            event_stream::Successor {
                predecessor: predecessor.clone(),
                definition,
            },
        );
        self.check_event_definition_bytes()?;
        Ok(self)
    }

    fn check_event_definition_bytes(&self) -> Result<()> {
        let mut bytes = serde_json::to_vec(&self.raft_streams)?.len();
        if !self.raft_stream_successors.is_empty() {
            bytes += serde_json::to_vec(&self.raft_stream_successors)?.len();
        }
        anyhow::ensure!(
            bytes <= 64 * 1024,
            "Raft stream definitions exceed capacity"
        );
        Ok(())
    }

    fn admits_event_definitions(&self, definitions: &[event_stream::Definition]) -> bool {
        if definitions.is_empty() {
            return true;
        }
        if self.raft_stream_successors.is_empty() {
            return definitions == self.raft_streams.as_slice();
        }
        definitions.len() == self.raft_streams.len()
            && self.raft_streams.iter().all(|initial| {
                definitions.iter().any(|selected| {
                    selected.resource.same_name(&initial.resource)
                        && (selected == initial
                            || self
                                .raft_stream_successors
                                .get(&selected.resource.id)
                                .is_some_and(|entry| &entry.definition == selected))
                })
            })
    }

    /// Register a named stateless service. Once names are registered, unknown
    /// names fail explicitly; the constructor's handler remains `default`.
    /// A registry without named registrations retains its custom dispatcher.
    ///
    /// ```
    /// use cellule::application::{Invocation, Output, Registry};
    /// let app = Registry::new(|_, _| Box::pin(async { Ok(Output::Done) }))
    ///     .entrypoint("Ledger", |context, invocation| Box::pin(async move {
    ///         let Invocation::Fetch(request) = invocation else {
    ///             anyhow::bail!("Ledger expects an HTTP request");
    ///         };
    ///         let target = context.service("ACCOUNTS")?;
    ///         Ok(Output::Http(target.fetch(&context, request).await?))
    ///     }))?;
    /// # Ok::<(), anyhow::Error>(())
    /// ```
    pub fn entrypoint(
        mut self,
        name: impl Into<String>,
        handler: impl Fn(Context, Invocation) -> HandlerFuture<Output> + Send + Sync + 'static,
    ) -> Result<Self> {
        let name = name.into();
        anyhow::ensure!(!name.is_empty(), "entrypoint name must not be empty");
        anyhow::ensure!(
            name != "default",
            "default entrypoint is supplied by Registry::new"
        );
        anyhow::ensure!(
            !self.entrypoints.contains_key(&name),
            "duplicate native entrypoint {name}"
        );
        self.entrypoints.insert(name, Arc::new(handler));
        Ok(self)
    }

    /// Enable the filesystem for a registered cell class. Limits are captured
    /// separately by the execution domain before cells are admitted.
    pub fn filesystem(
        mut self,
        class: impl Into<String>,
        policy: filesystem::Policy,
    ) -> Result<Self> {
        let class = class.into();
        policy.validate()?;
        anyhow::ensure!(
            self.cells.contains_key(&class),
            "filesystem class must be registered first"
        );
        anyhow::ensure!(
            !self.filesystems.contains_key(&class),
            "duplicate filesystem capability"
        );
        self.filesystems.insert(class, policy);
        Ok(self)
    }

    /// Declare a bounded queue for each root cell of this native class.
    pub fn cell_queue(
        mut self,
        class: impl Into<String>,
        name: impl Into<String>,
        policy: cell_queue::Policy,
    ) -> Result<Self> {
        let class = class.into();
        anyhow::ensure!(
            self.cells.contains_key(&class),
            "queue class must be registered first"
        );
        cell_queue::register(
            self.cell_queues.entry(class).or_default(),
            name.into(),
            policy,
        )?;
        Ok(self)
    }

    /// Enable a per-cell event log on an already registered native cell class.
    pub fn event_log(
        mut self,
        class: impl Into<String>,
        policy: event_log::Policy,
    ) -> Result<Self> {
        policy.validate()?;
        let class = class.into();
        anyhow::ensure!(
            self.cells.contains_key(&class),
            "event log class must be registered first"
        );
        anyhow::ensure!(
            !self.event_logs.contains_key(&class),
            "duplicate event log capability"
        );
        self.event_logs.insert(class, policy);
        Ok(self)
    }

    /// Enable scoped database capabilities on an already registered native class.
    pub fn cell_storage(
        mut self,
        class: impl Into<String>,
        capabilities: cell_storage::Capabilities,
    ) -> Result<Self> {
        capabilities.validate()?;
        let class = class.into();
        anyhow::ensure!(
            self.cells.contains_key(&class),
            "cell storage class must be registered first"
        );
        anyhow::ensure!(
            !self.cell_storage.contains_key(&class),
            "duplicate cell storage declaration"
        );
        self.cell_storage.insert(class, capabilities);
        Ok(self)
    }

    pub fn cell(
        mut self,
        class: impl Into<String>,
        factory: impl Fn(Context, &CellIdentity) -> Result<Arc<dyn Cell>> + Send + Sync + 'static,
    ) -> Result<Self> {
        let class = class.into();
        anyhow::ensure!(!class.is_empty(), "cell class must not be empty");
        anyhow::ensure!(
            !self.cells.contains_key(&class) && !self.raft_classes.contains_key(&class),
            "duplicate native cell class {class}"
        );
        self.cells.insert(class, Arc::new(factory));
        Ok(self)
    }

    /// Declare a typed service independently of its cell factory. Declaration
    /// lets the host reject requests before any application construction runs.
    pub fn rpc_service(
        mut self,
        class: &str,
        service: &str,
        contract: Arc<rpc::Contract>,
    ) -> Result<Self> {
        self.rpc.register(class, service, contract)?;
        Ok(self)
    }

    /// Declare a consumer-only contract, including its application codec limits.
    /// Generated native clients resolve this startup inventory before encoding.
    pub fn rpc_contract(mut self, contract: Arc<rpc::Contract>) -> Result<Self> {
        self.rpc.add_contract(contract)?;
        Ok(self)
    }

    /// Register synchronous SQL commands and read-only queries. Raft classes
    /// cannot also have an ordinary `Cell` factory under the same class name.
    pub fn raft_class(mut self, class: consensus::RaftClass) -> Result<Self> {
        anyhow::ensure!(
            self.raft_configuration.get().is_none(),
            consensus::RegistrationError::ContractMismatch
        );
        class.validate_cell_factory()?;
        anyhow::ensure!(
            !self.cells.contains_key(class.name())
                && !self.raft_classes.contains_key(class.name())
                && !self.workflows.contains_key(class.name()),
            consensus::RegistrationError::Duplicate(class.name().into())
        );
        self.raft_classes
            .insert(class.name().into(), Arc::new(class));
        Ok(self)
    }

    /// Register an ordinary cell factory for the Raft operations declared by
    /// this class. The factory belongs to the Raft namespace exclusively.
    pub fn raft_cell(
        self,
        class: consensus::RaftClass,
        factory: impl Fn(Context, &CellIdentity) -> Result<Arc<dyn Cell>> + Send + Sync + 'static,
    ) -> Result<Self> {
        self.raft_class(class.with_cell_factory(Arc::new(factory))?)
    }

    /// Select shared-group Raft for declared SQL, KV, Queue and cron services
    /// without requiring an application-owned cell factory. Declare the matching
    /// namespaces and start their Raft host before serving the application.
    /// Namespace policy selects the minimum durability; unsupported bindings and
    /// deployment capabilities refuse admission rather than falling back to Fleet.
    /// Ordinary Raft cell factories already select these service adapters.
    pub fn raft_primitives(mut self) -> Result<Self> {
        anyhow::ensure!(
            self.raft_configuration.get().is_none() && self.raft_cron.get().is_none(),
            consensus::RegistrationError::ContractMismatch
        );
        self.raft_primitives = true;
        Ok(self)
    }

    fn uses_raft_primitives(&self) -> bool {
        !self.raft_streams.is_empty()
            || self.raft_primitives
            || !self.workflow_digests.is_empty()
            || self
                .raft_classes
                .values()
                .any(|class| class.has_cell_factory())
    }

    pub fn workflow(
        mut self,
        class: impl Into<String>,
        handler: impl Fn(
                Context,
                workflow::Event,
                workflow::Step,
            ) -> HandlerFuture<cellule_native::clone::StructuredValue>
            + Send
            + Sync
            + 'static,
    ) -> Result<Self> {
        let class = class.into();
        anyhow::ensure!(!class.is_empty(), "workflow class must not be empty");
        anyhow::ensure!(
            !self.workflows.contains_key(&class) && !self.raft_classes.contains_key(&class),
            "duplicate native workflow class {class}"
        );
        self.workflows.insert(class, Arc::new(handler));
        Ok(self)
    }

    /// Register a Workflow's compiled behavior for shared-group Quorum execution.
    /// The digest must change with its code or replay contract. Definitions with
    /// different digests cannot share a namespace; migration is not implicit.
    pub fn raft_workflow(
        self,
        class: impl Into<String>,
        digest: [u8; 32],
        handler: impl Fn(
                Context,
                workflow::Event,
                workflow::Step,
            ) -> HandlerFuture<cellule_native::clone::StructuredValue>
            + Send
            + Sync
            + 'static,
    ) -> Result<Self> {
        anyhow::ensure!(
            self.raft_configuration.get().is_none() && self.raft_cron.get().is_none(),
            consensus::RegistrationError::ContractMismatch
        );
        anyhow::ensure!(digest != [0; 32], "Workflow code digest must be nonzero");
        let class = class.into();
        let mut registry = self.workflow(class.clone(), handler)?;
        registry.workflow_digests.insert(class, digest);
        Ok(registry)
    }
}

impl Registry {
    fn prepare_raft(
        &self,
        options: &crate::engine_api::WorkerConfigOptions,
        services: &[(String, String, Option<String>)],
        assets: Option<&str>,
        loaders: &[String],
    ) -> Result<Option<RaftConfiguration>> {
        let shared = self.uses_raft_primitives();
        for class in self.rpc.classes() {
            anyhow::ensure!(
                self.cells.contains_key(class)
                    || (shared
                        && self
                            .raft_classes
                            .get(class)
                            .is_some_and(|definition| definition.has_cell_factory())),
                "RPC service requires an ordinary cell factory"
            );
        }
        for class in options
            .do_classes
            .iter()
            .chain(options.bindings.iter().map(|(_, class)| class))
            .chain(
                options
                    .workflow_bindings
                    .iter()
                    .map(|binding| &binding.class),
            )
        {
            if shared {
                if ((class == crate::deploy::EVENT_STREAM_CLASS
                    || class == crate::deploy::EVENT_CATALOG_CLASS)
                    && !self.raft_streams.is_empty())
                    || (class == crate::deploy::SQL_CLASS && !options.sql_bindings.is_empty())
                    || (class == &crate::deploy::workflow_class(&options.script_name)
                        && !options.workflow_bindings.is_empty())
                    || options.workflow_bindings.iter().any(|binding| {
                        &binding.class == class && self.workflow_digests.contains_key(class)
                    })
                    || (class == crate::deploy::KV_CLASS && !options.kv_bindings.is_empty())
                    || (class == crate::deploy::QUEUE_CLASS
                        && (!options.queue_bindings.is_empty()
                            || !options.queue_consumers.is_empty()))
                {
                    continue;
                }
                anyhow::ensure!(
                    self.raft_classes
                        .get(class)
                        .is_some_and(|target| target.has_cell_factory()),
                    consensus::RegistrationError::UnsupportedFactory(class.clone())
                );
                continue;
            }
            anyhow::ensure!(
                !self.raft_classes.contains_key(class),
                consensus::RegistrationError::WrongMode {
                    class: class.clone(),
                    mode: consensus::NamespaceMode::Fleet,
                }
            );
        }
        if shared {
            let config = consensus::AdmittedCellConfiguration::from_options(options)?
                .with_adapters(services, &self.rpc)?
                .with_assets(assets)?
                .with_loaders(loaders)?;
            if config.has_cell_bindings() {
                for class in self.raft_classes.values() {
                    class.validate_binding_configuration()?;
                }
            }
            let digest = config.digest();
            let mut classes: HashMap<_, _> = self
                .raft_classes
                .iter()
                .map(|(name, class)| Ok((name.clone(), Arc::new(class.configured_rpc(&config)?))))
                .collect::<std::result::Result<_, consensus::RegistrationError>>()?;
            if !options.sql_bindings.is_empty() {
                classes.insert(
                    crate::deploy::SQL_CLASS.into(),
                    Arc::new(consensus::sql_service()?),
                );
            }
            if !options.kv_bindings.is_empty() {
                classes.insert(
                    crate::deploy::KV_CLASS.into(),
                    Arc::new(consensus::kv_service()?),
                );
            }
            if !options.queue_bindings.is_empty() || !options.queue_consumers.is_empty() {
                classes.insert(
                    crate::deploy::QUEUE_CLASS.into(),
                    Arc::new(consensus::queue_service(&config, self.handler.clone())?),
                );
            }
            if !self.raft_streams.is_empty() {
                for catalog in [false, true] {
                    let service = consensus::event_service(
                        &config,
                        &self.raft_streams,
                        &self.raft_stream_successors,
                        catalog,
                    )?;
                    classes.insert(service.name().into(), Arc::new(service));
                }
            }

            if !options.workflow_bindings.is_empty() {
                classes.insert(
                    crate::deploy::workflow_class(&options.script_name),
                    Arc::new(consensus::workflow_service(
                        &config,
                        self.workflows.clone(),
                        &self.workflow_digests,
                    )?),
                );
            }
            return Ok(Some(RaftConfiguration { digest, classes }));
        }
        Ok(None)
    }

    fn check_raft_configuration(&self, candidate: Option<&RaftConfiguration>) -> Result<()> {
        if let (Some(installed), Some(candidate)) = (self.raft_configuration.get(), candidate) {
            anyhow::ensure!(
                installed.digest == candidate.digest,
                consensus::RegistrationError::ContractMismatch
            );
        }
        Ok(())
    }

    fn install_raft_configuration(&self, candidate: Option<RaftConfiguration>) {
        if let Some(candidate) = candidate {
            self.raft_configuration.get_or_init(|| candidate);
        }
    }
}

impl Application for Registry {
    fn uses_raft_primitives(&self) -> bool {
        Registry::uses_raft_primitives(self)
    }

    fn raft_event_definitions(&self) -> &[event_stream::Definition] {
        &self.raft_streams
    }

    fn rpc_catalog(&self) -> Option<&rpc::Catalog> {
        Some(&self.rpc)
    }

    fn validate_configuration(
        &self,
        options: &crate::engine_api::WorkerConfigOptions,
    ) -> Result<()> {
        let _admission = self.raft_admission.lock().unwrap();
        let configuration = self.prepare_raft(options, &[], None, &[])?;
        self.check_raft_configuration(configuration.as_ref())?;
        self.install_raft_configuration(configuration);
        Ok(())
    }

    fn validate_deployment(&self, deployment: &crate::fleet::LoadedDeployment) -> Result<()> {
        let _admission = self.raft_admission.lock().unwrap();
        if self.uses_raft_primitives() {
            anyhow::ensure!(
                deployment.options.script_name == deployment.script_name
                    && self.admits_event_definitions(&deployment.event_streams)
                    && deployment.containers.is_empty()
                    && deployment.fence_image.is_none()
                    && deployment.container_images.is_empty(),
                consensus::RegistrationError::Invalid(
                    "unimplemented Raft cell deployment adapters"
                )
            );
        }
        let configuration = self.prepare_raft(
            &deployment.options,
            &deployment.services,
            deployment.asset_binding.as_deref(),
            &deployment.loader_bindings,
        )?;
        self.check_raft_configuration(configuration.as_ref())?;
        let cron = if self.raft_primitives
            || !self.raft_classes.is_empty()
            || !self.workflow_digests.is_empty()
        {
            if deployment.crons.is_empty()
                && deployment
                    .options
                    .workflow_bindings
                    .iter()
                    .all(|binding| binding.settings.schedules.is_empty())
            {
                None
            } else {
                let config =
                    consensus::AdmittedCellConfiguration::from_options(&deployment.options)?
                        .with_adapters(&deployment.services, &self.rpc)?
                        .with_assets(deployment.asset_binding.as_deref())?
                        .with_loaders(&deployment.loader_bindings)?;
                let class = Arc::new(consensus::cron_service(
                    &config,
                    self.handler.clone(),
                    deployment.crons.clone(),
                    cron::HistoryConfiguration {
                        prefix: deployment.prefix.clone(),
                        deployment_version: deployment.version.clone(),
                        schedule_revision: deployment.cron_revision.clone(),
                    },
                )?);
                Some(class)
            }
        } else {
            None
        };
        if let Some(installed) = self.raft_cron.get() {
            anyhow::ensure!(
                cron.as_ref()
                    .is_some_and(|candidate| installed.schema_digest() == candidate.schema_digest()),
                consensus::RegistrationError::ContractMismatch
            );
        }
        // Both admission entrypoints serialize preparation. Validate every
        // component before either immutable definition is published: a failed
        // deployment must leave a fresh registry unpinned and allow valid retry.
        self.install_raft_configuration(configuration);
        if let Some(cron) = cron {
            self.raft_cron.get_or_init(|| cron);
        }
        Ok(())
    }

    fn resolve_raft_class(
        &self,
        class: &str,
    ) -> std::result::Result<Arc<consensus::RaftClass>, consensus::RegistrationError> {
        if class == cellule_logic::cron::RESERVED_CLASS {
            if let Some(class) = self.raft_cron.get() {
                return Ok(class.clone());
            }
        }
        self.raft_configuration
            .get()
            .map_or(&self.raft_classes, |config| &config.classes)
            .get(class)
            .cloned()
            .ok_or_else(|| {
                if self.cells.contains_key(class) || self.workflows.contains_key(class) {
                    consensus::RegistrationError::UnsupportedFactory(class.into())
                } else {
                    consensus::RegistrationError::UnknownClass(class.into())
                }
            })
    }

    fn supports_workflow(&self, class: &str) -> bool {
        self.workflows.contains_key(class)
    }

    fn run_workflow(
        self: Arc<Self>,
        class: String,
        context: Context,
        event: workflow::Event,
        steps: workflow::Step,
    ) -> HandlerFuture<cellule_native::clone::StructuredValue> {
        match self.workflows.get(&class) {
            Some(handler) => handler(context, event, steps),
            None => Box::pin(async move { Err(anyhow!("no native workflow handler for {class}")) }),
        }
    }

    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        let name = match &invocation {
            Invocation::Fetch(request) => {
                request.entrypoint.as_ref().map(|entry| entry.name.as_str())
            }
            Invocation::Rpc { entrypoint, .. } => Some(entrypoint.as_str()),
            _ => None,
        };
        let handler = match name {
            None | Some("default") => &self.handler,
            Some(_) if self.entrypoints.is_empty() => &self.handler,
            Some(name) => match self.entrypoints.get(name) {
                Some(handler) => handler,
                None => {
                    let name = name.to_string();
                    return Box::pin(
                        async move { Err(anyhow!("no native entrypoint named {name}")) },
                    );
                }
            },
        };
        handler(context, invocation)
    }

    fn supports_cell(&self, class: &str) -> bool {
        self.cells.contains_key(class)
    }

    fn filesystem_policy(&self, class: &str) -> Option<filesystem::Policy> {
        self.filesystems.get(class).copied()
    }

    fn cell_queue_policy(&self, class: &str, queue: &str) -> Option<cell_queue::Policy> {
        self.cell_queues.get(class)?.get(queue).copied()
    }

    fn event_log_policy(&self, class: &str) -> Option<event_log::Policy> {
        self.event_logs.get(class).copied()
    }

    fn cell_storage_capabilities(&self, class: &str) -> Option<cell_storage::Capabilities> {
        self.cell_storage.get(class).copied()
    }

    fn create_cell(&self, context: Context, identity: &CellIdentity) -> Result<Arc<dyn Cell>> {
        anyhow::ensure!(
            !self.raft_classes.contains_key(&identity.class),
            consensus::RegistrationError::WrongMode {
                class: identity.class.clone(),
                mode: consensus::NamespaceMode::Fleet,
            }
        );
        self.cells
            .get(&identity.class)
            .ok_or_else(|| anyhow!("no native factory for {}", identity.class))?(
            context, identity
        )
    }
}

#[derive(Default)]
pub(crate) struct EventState {
    pub(crate) provider_operation: std::sync::atomic::AtomicU64,
    pub(crate) container_observation:
        std::sync::OnceLock<Arc<dyn containers::backend::Observation>>,
    /// Only the Workflow command driver joins these retained continuations.
    pub(crate) raft_workflow_turn: bool,
    pub(crate) raft_retire_after_turn: std::sync::atomic::AtomicBool,
    pub(crate) workflow_backgrounds: std::sync::atomic::AtomicUsize,
    /// Immutable source declaration, including stateless native invocations.
    /// Global SQL identities can resolve to another co-hosted script.
    pub(crate) raft_sql: bool,
    pub(crate) raft_queue: bool,
    pub(crate) raft_kv: bool,
    pub(crate) raft_event: bool,
    /// Declared native classes and their immutable deployment configurations.
    pub(crate) raft_cell_classes: Option<Arc<std::collections::BTreeMap<String, [u8; 32]>>>,
    pub background: Mutex<Vec<HandlerFuture<()>>>,
    pub(crate) blocks: concurrency::Blocks,
    /// Shared-group critical sections of this invocation or constructor.
    pub(crate) shared_blocks: concurrency_shared::Blocks,
    // Keep framework cleanup behind the requesting event and its reply proof.
    pub(crate) erasure_gate: Mutex<Option<Arc<crate::native_worker::InputGate>>>,
    pub(crate) retired: std::sync::atomic::AtomicBool,
    pub(crate) incoming_abort: Mutex<Option<cellule_native::web::WeakAbortSignal>>,
    pub(crate) unrefed: Mutex<Vec<HandlerFuture<()>>>,
    pub(crate) websocket_capture: Mutex<Option<crate::ws_registry::WsBatch>>,
    /// Shared-group session scope and staged output of this one invocation.
    pub(crate) shared_websocket: websocket_shared::Invocation,
}

impl EventState {
    pub(crate) fn discard_websocket_capture(&self) {
        let capture = self.websocket_capture.lock().unwrap().take();
        if let Some(capture) = capture {
            capture.discard();
        }
    }
}

pub(crate) struct Activation {
    pub(crate) worker_config: Arc<crate::worker_config::WorkerConfig>,
    pub scope: String,
    pub epoch: u64,
    pub delete_all_deletes_alarm: bool,
    pub(crate) resources: storage::Resources,
    pub(crate) websocket_states: Mutex<HashMap<u64, Arc<Mutex<websocket::SocketState>>>>,
}

#[derive(Clone)]
pub struct Context {
    pub(crate) raft_storage: Option<storage::RaftStorageAuthority>,
    pub(crate) container_supervision: Option<Arc<containers::Supervision>>,
    pub(crate) rpc_catalog: Option<Arc<rpc::Catalog>>,
    pub(crate) event_authority: Option<event_stream::Authority>,
    pub(crate) name_authority: Option<event_stream::name_resolution::NameAuthority>,
    pub(crate) catalog_authority: Option<crate::runtime::rpc_authority::CatalogAuthority>,
    pub(crate) sandbox_authority: Option<sandbox_catalog::shared::Authority>,
    pub(crate) io: Arc<crate::host_io::IoContext>,
    pub(crate) state: Arc<EventState>,
    pub(crate) identity: Option<CellIdentity>,
    pub(crate) facet: Option<Arc<FacetContext>>,
    pub(crate) trace: Option<crate::telemetry::TraceContext>,
    pub(crate) vars: Arc<HashMap<String, String>>,
    pub(crate) sql_bindings: Arc<HashMap<String, String>>,
    pub(crate) kv_bindings: Arc<HashMap<String, String>>,
    pub(crate) queue_bindings: Arc<HashMap<String, queue::Producer>>,
    pub(crate) workflow_bindings: Arc<HashMap<String, workflow::Workflow>>,
    pub(crate) blob_bindings: Arc<HashMap<String, blob::Bucket>>,
    pub(crate) asset_binding: Option<(Arc<str>, assets::Fetcher)>,
    pub(crate) queue_config: Option<Arc<queue::Config>>,
    pub(crate) generation: crate::generation::GenerationId,
    pub(crate) worker_config: Arc<crate::worker_config::WorkerConfig>,
    pub(crate) loader_owner: Option<Arc<loader::Owner>>,
    pub(crate) loaded_environment: Option<Arc<cellule_native::clone::StructuredValue>>,
}

/// Startup values of a facet, retained for the lifetime of its activation.
/// Identity is a literal string or the cloned `[class, id, name]` tuple used
/// by named Durable Object IDs. Properties retain their structured graph.
#[derive(Clone, Debug)]
pub struct FacetContext {
    pub id: cellule_native::clone::StructuredValue,
    pub props: cellule_native::clone::StructuredValue,
    /// Number of facet ancestors, excluding the root cell.
    pub depth: usize,
}

impl Context {
    pub fn assets(&self, name: &str) -> Result<assets::Fetcher> {
        self.check_binding_turn()?;
        if self.raft_storage.is_some() {
            return assets::shared::fetcher(self, name);
        }
        self.asset_binding
            .as_ref()
            .filter(|(binding, _)| binding.as_ref() == name)
            .map(|(_, fetcher)| fetcher.clone())
            .ok_or_else(|| anyhow!("no assets binding named {name}"))
    }

    pub fn caches(&self) -> cache::CacheStorage {
        cache::CacheStorage::new()
    }

    pub fn blob(&self, name: &str) -> Result<blob::Bucket> {
        self.blob_bindings
            .get(name)
            .cloned()
            .ok_or_else(|| anyhow!("no Blob binding named {name}"))
    }

    pub fn workflow(&self, name: &str) -> Result<workflow::Workflow> {
        self.workflow_bindings
            .get(name)
            .cloned()
            .ok_or_else(|| anyhow!("no Workflow binding named {name}"))
    }

    pub fn identity(&self) -> Option<&CellIdentity> {
        self.identity.as_ref()
    }

    pub fn facet(&self) -> Option<&FacetContext> {
        self.facet.as_deref()
    }

    pub fn var(&self, name: &str) -> Option<&str> {
        self.vars.get(name).map(String::as_str)
    }

    pub fn sql(&self, name: &str) -> Result<sql::Database> {
        self.sql_bindings
            .get(name)
            .cloned()
            .map(sql::Database::new)
            .ok_or_else(|| anyhow!("no SQL binding named {name}"))
    }

    pub fn kv(&self, name: &str) -> Result<kv::Namespace> {
        self.kv_bindings
            .get(name)
            .cloned()
            .map(kv::Namespace::new)
            .ok_or_else(|| anyhow!("no KV binding named {name}"))
    }

    pub fn queue(&self, name: &str) -> Result<queue::Producer> {
        self.queue_bindings
            .get(name)
            .cloned()
            .ok_or_else(|| anyhow!("no Queue binding named {name}"))
    }

    pub(crate) fn check_turn(&self) -> Result<()> {
        anyhow::ensure!(
            self.raft_storage.is_none(),
            consensus::CommandFailure::UnsupportedCapability
        );
        anyhow::ensure!(
            crate::host_io::installed_context()
                .as_ref()
                .is_some_and(|io| Arc::ptr_eq(io, &self.io)),
            "native context is outside its executing turn"
        );
        anyhow::ensure!(
            Arc::ptr_eq(self.io.host_services(), &crate::asyncrt::services()),
            "native context belongs to another execution domain"
        );
        anyhow::ensure!(
            self.io.host_services().accepts_work(),
            "native context execution domain is closed"
        );
        self.io.check_rpc_authority()?;
        anyhow::ensure!(
            !self
                .state
                .retired
                .load(std::sync::atomic::Ordering::Acquire),
            "native event context has retired"
        );
        if let Some(identity) = &self.identity {
            anyhow::ensure!(
                crate::storage::activation_epoch(&identity.scope) == Some(identity.epoch),
                "native cell context belongs to a retired activation"
            );
        }
        if let Some(activation) = &self.io.native_activation {
            anyhow::ensure!(
                activation.resources.source_admitted(
                    self.io.source_generation,
                    self.io
                        .framework_source
                        .load(std::sync::atomic::Ordering::Acquire),
                    self.io
                        .erasure_cleanup
                        .load(std::sync::atomic::Ordering::Acquire),
                ),
                "source business admission is closed or its incarnation has changed"
            );
            if let Some(failure) = activation.resources.failure.lock().unwrap().as_ref() {
                anyhow::bail!("native cell was reset: {failure}");
            }
            anyhow::ensure!(
                !activation
                    .resources
                    .retired
                    .load(std::sync::atomic::Ordering::Acquire),
                "native cell activation has retired"
            );
        }
        Ok(())
    }

    pub(crate) fn check_binding_turn(&self) -> Result<()> {
        if let Some(resources) = &self.raft_storage {
            Storage::raft_command(resources.clone()).check_raft_turn()
        } else {
            self.check_turn()
        }
    }

    /// Background futures are polled by the same turn driver and retain the
    /// event's residency after the response has been sent.
    pub fn wait_until(
        &self,
        future: impl Future<Output = Result<()>> + Send + 'static,
    ) -> Result<()> {
        if self.raft_storage.is_some() {
            self.check_binding_turn()?;
            anyhow::ensure!(
                self.state.raft_workflow_turn,
                consensus::CommandFailure::UnsupportedCapability
            );
            use std::sync::atomic::Ordering;
            self.state
                .workflow_backgrounds
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |count| {
                    if count < 256 {
                        Some(count + 1)
                    } else {
                        None
                    }
                })
                .map_err(|_| consensus::CommandFailure::Overloaded)?;

            struct Pending(std::sync::Weak<EventState>);

            impl Drop for Pending {
                fn drop(&mut self) {
                    if let Some(state) = self.0.upgrade() {
                        state.workflow_backgrounds.fetch_sub(1, Ordering::AcqRel);
                    }
                }
            }
            let pending = Pending(Arc::downgrade(&self.state));
            self.state
                .background
                .lock()
                .unwrap()
                .push(Box::pin(async move {
                    let _pending = pending;
                    future.await
                }));
        } else {
            self.check_turn()?;
            self.state.background.lock().unwrap().push(Box::pin(future));
        }
        Ok(())
    }

    pub fn storage(&self) -> Result<Storage> {
        if let Some(resources) = &self.raft_storage {
            anyhow::ensure!(
                self.identity.is_some(),
                "stateless handlers have no cell storage"
            );
            let storage = Storage::raft_command(resources.clone());
            storage.check_raft_turn()?;
            return Ok(storage);
        }
        self.check_turn()?;
        anyhow::ensure!(
            self.identity.is_some(),
            "stateless handlers have no cell storage"
        );
        Ok(Storage::native(
            self.io
                .native_activation
                .clone()
                .expect("native cell has an activation"),
            None,
            self.io.source_generation,
        ))
    }

    /// Access this root cell's declared POSIX-style filesystem primitive.
    pub fn fs(&self) -> filesystem::Result<filesystem::Filesystem> {
        self.storage()
            .map_err(|error| {
                let mut error = filesystem::Error::from(error).in_operation("filesystem.acquire");
                // Acquiring the storage capability performs no filesystem I/O.
                // Preserve the cause without implying an ambiguous mutation.
                error.outcome = filesystem::Outcome::NotApplied;
                error
            })?
            .fs()
    }

    /// Dispatch through cellule's ordinary routing and output-gate channels.
    pub fn fetch_cell(
        &self,
        scope: String,
        name: Option<String>,
        request: Request,
    ) -> HandlerFuture<HttpResponse> {
        crate::native_worker::fetch_cell(self, scope, name, request, false)
    }

    /// Call a cell through the same host RPC and durability channel used by
    /// system bindings. The host resolves its owner for each invocation.
    pub fn rpc_cell(
        &self,
        scope: String,
        name: Option<String>,
        method: String,
        args: RpcData,
    ) -> HandlerFuture<RpcData> {
        crate::native_worker::rpc_cell(
            self,
            scope,
            name,
            method,
            args,
            crate::host_rpc::CallScope::in_context(
                self,
                self.io.rpc_deadline_ms.get().copied(),
                None,
            ),
        )
    }

    /// Move an incoming body into an owned, backpressured stream. Dropping the
    /// stream cancels the source through the ordinary host ownership claim.
    pub fn take_body(&self, body: RequestBody) -> Result<crate::engine_api::HttpChunkStream> {
        self.check_binding_turn()?;
        match body {
            RequestBody::Bytes(bytes) => Ok(Box::pin(futures_util::stream::once(async move {
                Ok(bytes.to_vec())
            }))),
            RequestBody::Stream(id) => {
                self.check_turn()?;
                crate::native_worker::take_body(self, id)
            }
        }
    }
}
