// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Ordinary cell construction, RPC and buffered HTTP on the private Raft worker.

use super::{
    native_configuration::AdmittedCellConfiguration, CellHistory, CommandFailure,
    CommandTransaction,
};
use crate::application::{
    Cell, CellIdentity, Context, EventState, Factory as ApplicationFactory, HandlerFuture,
    Invocation, Output,
};
use crate::engine_api::RpcData;
use crate::worker_config::{EgressPolicy, WorkerConfig};
use anyhow::Result;
use cellar_logic::cell_group::RouteEpoch;
use std::sync::{Arc, Mutex};

#[derive(Clone)]
enum Factory {
    Application(ApplicationFactory),
    Kv,
}

struct Instance {
    cell: Arc<dyn Cell>,
    expiry: Option<Arc<dyn crate::application::kv::raft_expiry::ReplicatedExpiry>>,
}

impl Instance {
    fn deferred(owner: Arc<NativeCellFactory>) -> Self {
        Self {
            cell: Arc::new(DeferredCell {
                owner,
                instance: Mutex::new(None),
            }),
            expiry: None,
        }
    }
}

impl Factory {
    fn create(&self, context: Context, identity: &CellIdentity) -> Result<Instance> {
        Ok(match self {
            Self::Application(factory) => {
                // Critical sections a constructor starts gate its invocations,
                // as Fleet's initialization blocks gate the first event.
                let blocks = context.state.clone();
                blocks.shared_blocks.begin_initialization();
                let cell = factory(context, identity);
                let pending = blocks.shared_blocks.finish_initialization();
                Instance {
                    cell: crate::application::concurrency_shared::Initialized::wrap(cell?, pending),
                    expiry: None,
                }
            }
            Self::Kv => {
                let (cell, expiry) = crate::application::kv::raft_expiry::create(&context)?;
                Instance {
                    cell,
                    expiry: Some(expiry),
                }
            }
        })
    }
}

pub(crate) struct NativeCellFactory {
    factory: Factory,
    class: String,
    vars: Arc<std::collections::HashMap<String, String>>,
    config: Arc<WorkerConfig>,
    identity: Arc<()>,
    rpc_catalog: Arc<crate::application::rpc::Catalog>,
    callbacks: bool,
    event_source: Option<Arc<crate::application::storage::EventSourceConfiguration>>,
    /// The admitted configuration digest that addresses this class's cells.
    configuration: Option<[u8; 32]>,
}

#[derive(Clone, Copy)]
pub(super) enum CellRpcMethod<'a> {
    Json(&'a str),
    Work,
    Event,
    ContainerOutbound,
    Fetch,
    WebSocket,
    Owned { method: &'a str, json_only: bool },
}

type CellRpcHandler = dyn Fn(
        &CellHistory,
        RouteEpoch,
        CellRpcMethod<'_>,
        &[u8],
        &CommandTransaction<'_>,
        &mut Option<CellRpcActivation>,
    ) -> Result<HandlerFuture<Vec<u8>>>
    + Send
    + Sync;

type ConfigureCellFactory =
    dyn Fn(&AdmittedCellConfiguration, bool) -> Arc<CellRpcFactory> + Send + Sync;

/// Compiled dispatch keeps ordinary native configuration out of consensus
/// handle types. Its identity also fences cache reuse after factory replacement.
pub(super) struct CellRpcFactory {
    handler: Arc<CellRpcHandler>,
    identity: Arc<()>,
    configuration: Option<[u8; 32]>,
    script: String,
    binding_classes: std::collections::BTreeSet<String>,
    sql_scopes: std::collections::BTreeSet<String>,
    kv_scopes: std::collections::BTreeSet<String>,
    queue_scopes: std::collections::BTreeSet<String>,
    event_scopes: std::collections::BTreeSet<String>,
    queue_owners: std::collections::BTreeSet<String>,
    queue_dead_letters: std::collections::BTreeSet<String>,
    queue_dead_letter_targets: std::collections::BTreeMap<String, String>,
    event_source: Option<Arc<crate::application::storage::EventSourceConfiguration>>,
    configure: Arc<ConfigureCellFactory>,
}

impl CellRpcFactory {
    pub(super) fn script(&self) -> &str {
        &self.script
    }

    pub(super) fn configured(
        &self,
        config: &AdmittedCellConfiguration,
        callbacks: bool,
    ) -> Arc<Self> {
        (self.configure)(config, callbacks)
    }

    pub(super) fn event_source(
        &self,
    ) -> Option<Arc<crate::application::storage::EventSourceConfiguration>> {
        self.event_source.clone()
    }

    pub(super) fn configuration_digest(&self) -> Option<[u8; 32]> {
        self.configuration
    }

    pub(super) fn binding_classes(&self) -> &std::collections::BTreeSet<String> {
        &self.binding_classes
    }

    pub(super) fn allows_binding(&self, scope: &str) -> bool {
        let Some((class, _)) = scope.split_once(':') else {
            return false;
        };
        if crate::application::event_stream::is_event_scope(scope) {
            self.event_scopes.contains(scope)
        } else if class == crate::deploy::QUEUE_CLASS {
            self.queue_scopes.contains(scope)
        } else if class == crate::deploy::SQL_CLASS {
            self.sql_scopes.contains(scope)
        } else if class == crate::deploy::KV_CLASS {
            self.kv_scopes.contains(scope)
        } else {
            self.binding_classes.contains(class)
        }
    }

    pub(super) fn event_scopes(&self) -> &std::collections::BTreeSet<String> {
        &self.event_scopes
    }

    pub(super) fn queue_scopes(&self) -> &std::collections::BTreeSet<String> {
        &self.queue_scopes
    }

    /// Explicit consumer/storage declarations own resources; a dead-letter
    /// reference supplies a fallback only when no explicit owner exists.
    pub(super) fn queue_ownership(&self, scope: &str) -> Option<bool> {
        if self.queue_owners.contains(scope) {
            Some(true)
        } else if self.queue_dead_letters.contains(scope) {
            Some(false)
        } else {
            None
        }
    }

    pub(super) fn queue_redrives_from(&self, queue: &str, dead_letter: &str) -> bool {
        self.queue_dead_letter_targets
            .get(queue)
            .is_some_and(|target| target == dead_letter)
    }

    pub(super) fn accepts(&self, activation: &CellRpcActivation) -> bool {
        activation.0.belongs_to(&self.identity)
    }

    pub(super) fn start(
        &self,
        cell: &CellHistory,
        epoch: RouteEpoch,
        method: CellRpcMethod<'_>,
        input: &[u8],
        transaction: &CommandTransaction<'_>,
        activation: &mut Option<CellRpcActivation>,
    ) -> Result<HandlerFuture<Vec<u8>>> {
        (self.handler)(cell, epoch, method, input, transaction, activation)
    }
}

// Runtime services contain SQL handles too. Keep native payloads behind this
// lifetime contract instead of recursively exposing their whole auto-trait graph.
trait LiveCell: Send + Sync {
    fn resources(&self) -> Arc<crate::application::storage::Resources>;

    fn belongs_to(&self, factory: &Arc<()>) -> bool;

    fn invoke(&self, context: Context, invocation: Invocation) -> Result<HandlerFuture<Output>>;

    fn try_kv_expiry(&self, at_ms: u64) -> Result<bool>;

    fn retire(&self) -> Result<()>;
}

#[derive(Clone)]
pub(crate) struct CellRpcActivation(Arc<dyn LiveCell>);

struct NativeActivation {
    owner: Arc<()>,
    instance: Mutex<Option<Instance>>,
    resources: Arc<crate::application::storage::Resources>,
}

// Framework cleanup needs cache/resource continuity while its writer is parked.
// Construct the business cell only when an application invocation actually runs.
struct DeferredCell {
    owner: Arc<NativeCellFactory>,
    instance: Mutex<Option<Arc<dyn Cell>>>,
}

impl Cell for DeferredCell {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        let prepared = (|| -> Result<Arc<dyn Cell>> {
            let mut instance = self
                .instance
                .lock()
                .map_err(|_| CommandFailure::Unavailable)?;
            if let Some(instance) = instance.as_ref() {
                return Ok(instance.clone());
            }
            let identity = context
                .identity()
                .cloned()
                .ok_or(CommandFailure::Unavailable)?;
            let authority = context
                .raft_storage
                .as_ref()
                .ok_or(CommandFailure::Unavailable)?;
            let constructor = self
                .owner
                .context(identity.clone(), authority.activation())?;
            crate::application::containers::backend::prepare_constructor(&context, &constructor)?;
            let created = self.owner.factory.create(constructor, &identity)?.cell;
            *instance = Some(created.clone());
            Ok(created)
        })();
        match prepared {
            Ok(instance) => instance.invoke(context, invocation),
            Err(error) => Box::pin(async move { Err(error) }),
        }
    }
}

impl CellRpcActivation {
    pub(crate) fn shared(&self) -> bool {
        Arc::strong_count(&self.0) > 1
    }

    pub(crate) fn live(&self) -> bool {
        !self
            .resources()
            .retired
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn resources(&self) -> Arc<crate::application::storage::Resources> {
        self.0.resources()
    }

    pub(crate) fn close(self) -> Result<()> {
        self.0.retire()
    }

    fn invoke(&self, context: Context, invocation: Invocation) -> Result<HandlerFuture<Output>> {
        if context
            .raft_storage
            .as_ref()
            .is_none_or(|storage| storage.resources.container_adapter.get().is_none())
        {
            return self.0.invoke(context, invocation);
        }
        let instance = self.clone();
        Ok(Box::pin(async move {
            let sandbox = context.raft_storage.as_ref().is_some_and(|s| {
                s.resources
                    .sandbox_execution
                    .load(std::sync::atomic::Ordering::Acquire)
            });
            if sandbox {
                crate::application::sandbox_catalog::shared::prepare_entry(&context)?;
            }
            let direct = sandbox
                && context.sandbox_authority.as_ref().is_some_and(|authority| {
                    !authority.execution.action().requires_running_snapshot()
                });
            // This dedicated framework cell has no application constructor that
            // needs a running snapshot. These operations reconcile original
            // debt and fence execution at their own adapter boundary. Preserve
            // entry observation for operations that actually consume it.
            if !direct {
                crate::application::containers::backend::prepare_invocation(&context).await?;
            }
            instance.0.invoke(context, invocation)?.await
        }))
    }
}

impl LiveCell for NativeActivation {
    fn resources(&self) -> Arc<crate::application::storage::Resources> {
        self.resources.clone()
    }

    fn belongs_to(&self, factory: &Arc<()>) -> bool {
        Arc::ptr_eq(factory, &self.owner)
    }

    fn invoke(&self, context: Context, invocation: Invocation) -> Result<HandlerFuture<Output>> {
        let instance = self
            .instance
            .lock()
            .map_err(|_| CommandFailure::Unavailable)?
            .as_ref()
            .ok_or(CommandFailure::Unavailable)?
            .cell
            .clone();
        Ok(instance.invoke(context, invocation))
    }

    fn try_kv_expiry(&self, at_ms: u64) -> Result<bool> {
        let expiry = self
            .instance
            .lock()
            .map_err(|_| CommandFailure::Unavailable)?
            .as_ref()
            .ok_or(CommandFailure::Unavailable)?
            .expiry
            .clone();
        match expiry {
            Some(expiry) => expiry.try_expire(i64::try_from(at_ms)?),
            None => Ok(false),
        }
    }

    fn retire(&self) -> Result<()> {
        self.resources
            .retired
            .store(true, std::sync::atomic::Ordering::Release);
        // Loaded workers belong to the activation and retire with it.
        if let Some(loader) = self.resources.loader.get() {
            loader.retire();
        }
        if let Some(facets) = self.resources.shared_facets.get() {
            facets.retire();
        }
        let instance = self
            .instance
            .lock()
            .map_err(|_| CommandFailure::Unavailable)?
            .take();
        if let Some(instance) = instance {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(instance)))
                .map_err(crate::native_worker::panic_error)?;
        }
        Ok(())
    }
}

impl Drop for NativeActivation {
    fn drop(&mut self) {
        if let Err(error) = self.retire() {
            self.resources()
                .failure
                .lock()
                .unwrap()
                .get_or_insert_with(|| error.to_string());
        }
    }
}

impl NativeCellFactory {
    pub(super) fn bind(
        class: &str,
        factory: ApplicationFactory,
        callbacks: bool,
    ) -> Arc<CellRpcFactory> {
        Self::bind_configuration(class, Factory::Application(factory), None, callbacks)
    }

    pub(super) fn kv(callbacks: bool) -> Arc<CellRpcFactory> {
        Self::bind_configuration(crate::deploy::KV_CLASS, Factory::Kv, None, callbacks)
    }

    fn bind_configuration(
        class: &str,
        factory: Factory,
        declared: Option<&AdmittedCellConfiguration>,
        callbacks: bool,
    ) -> Arc<CellRpcFactory> {
        let callbacks =
            callbacks || declared.is_some_and(|config| !config.stream_bindings.is_empty());
        let options = declared.map_or_else(
            || super::NativeCellConfiguration::default().options(class),
            AdmittedCellConfiguration::options,
        );
        let vars = Arc::new(options.vars.iter().cloned().collect());
        let mut binding_classes: std::collections::BTreeSet<_> = options
            .do_classes
            .iter()
            .cloned()
            .chain(options.bindings.iter().map(|(_, class)| class.clone()))
            .collect();
        if !options.sql_bindings.is_empty() {
            binding_classes.insert(crate::deploy::SQL_CLASS.into());
        }
        if !options.kv_bindings.is_empty() {
            binding_classes.insert(crate::deploy::KV_CLASS.into());
        }
        let mut event_scopes = std::collections::BTreeSet::new();
        for declaration in &options.stream_bindings {
            let namespace = crate::application::event_stream::CatalogNamespace {
                tenant: declaration.resource.tenant.clone(),
                application: declaration.resource.application.clone(),
            };
            event_scopes.insert(namespace.scope().expect("admitted catalog namespace"));
            if let Ok(binding) = declaration.explicit() {
                event_scopes.insert(
                    crate::application::event_stream::cell_scope(&binding.resource)
                        .expect("admitted stream"),
                );
            }
        }
        if !event_scopes.is_empty() || class == crate::deploy::EVENT_CATALOG_CLASS {
            binding_classes.insert(crate::deploy::EVENT_STREAM_CLASS.into());
            binding_classes.insert(crate::deploy::EVENT_CATALOG_CLASS.into());
        }
        let kv_scopes = options
            .kv_bindings
            .iter()
            .map(|(_, identity)| crate::engine_api::kv_cell_scope(identity, 0))
            .collect();
        if !options.queue_bindings.is_empty() || !options.queue_consumers.is_empty() {
            binding_classes.insert(crate::deploy::QUEUE_CLASS.into());
        }
        if !options.workflow_bindings.is_empty() {
            binding_classes.insert(crate::deploy::workflow_class(&options.script_name));
        }
        if !options.stream_bindings.is_empty() {
            binding_classes.insert(crate::deploy::EVENT_STREAM_CLASS.into());
            binding_classes.insert(crate::deploy::EVENT_CATALOG_CLASS.into());
        }
        let queue_scopes = options
            .queue_bindings
            .iter()
            .map(|b| b.queue.as_str())
            .chain(options.queue_consumers.iter().map(|c| c.queue.as_str()))
            .chain(
                options
                    .queue_consumers
                    .iter()
                    .filter_map(|c| c.dead_letter_queue.as_deref()),
            )
            .map(crate::engine_api::queue_cell_scope)
            .collect();
        let queue_owners = if options.queue_consumers.is_empty() {
            options
                .queue_bindings
                .iter()
                .map(|b| crate::engine_api::queue_cell_scope(&b.queue))
                .collect()
        } else {
            options
                .queue_consumers
                .iter()
                .map(|b| crate::engine_api::queue_cell_scope(&b.queue))
                .collect()
        };
        let queue_dead_letter_targets: std::collections::BTreeMap<_, _> = options
            .queue_consumers
            .iter()
            .filter_map(|consumer| {
                consumer.dead_letter_queue.as_deref().map(|dead_letter| {
                    (
                        crate::engine_api::queue_cell_scope(&consumer.queue),
                        crate::engine_api::queue_cell_scope(dead_letter),
                    )
                })
            })
            .collect();
        let queue_dead_letters = queue_dead_letter_targets.values().cloned().collect();
        let sql_scopes = options
            .sql_bindings
            .iter()
            .map(|(_, identity)| crate::engine_api::sql_cell_scope(identity))
            .collect();
        let script = options.script_name.clone();
        let mut config = WorkerConfig::new(options)
            .with_egress(EgressPolicy::Allow)
            .with_services(declared.map_or_else(Vec::new, |config| config.services.clone()))
            .with_asset_binding(declared.and_then(|config| config.asset_binding.clone()))
            .with_loaders(declared.map_or_else(Vec::new, |config| config.loaders.clone()));
        if !config.stream_bindings.is_empty() {
            config.event_readiness = Arc::new(
                crate::application::event_stream::readiness::Readiness::new(false),
            );
        }
        let event_source = (!config.stream_bindings.is_empty()
            && !matches!(
                class,
                crate::deploy::EVENT_STREAM_CLASS | crate::deploy::EVENT_CATALOG_CLASS
            ))
        .then(|| {
            Arc::new(crate::application::storage::EventSourceConfiguration::new(
                &config,
            ))
        });
        let compiled_factory = factory.clone();
        let compiled_class = class.to_owned();
        let identity = Arc::new(());
        let owner = Arc::new(Self {
            factory,
            class: class.to_owned(),
            vars,
            config: Arc::new(config),
            event_source: event_source.clone(),
            identity: identity.clone(),
            rpc_catalog: declared.map_or_else(
                || Arc::new(crate::application::rpc::Catalog::new()),
                |config| config.rpc.clone(),
            ),
            callbacks,
            configuration: declared.map(AdmittedCellConfiguration::digest),
        });
        Arc::new(CellRpcFactory {
            identity,
            configuration: declared.map(AdmittedCellConfiguration::digest),
            script,
            binding_classes,
            event_scopes,
            sql_scopes,
            kv_scopes,
            queue_scopes,
            queue_owners,
            queue_dead_letters,
            queue_dead_letter_targets,
            event_source,
            configure: Arc::new(move |config, callbacks| {
                Self::bind_configuration(
                    &compiled_class,
                    compiled_factory.clone(),
                    Some(config),
                    callbacks,
                )
            }),
            handler: Arc::new(move |cell, epoch, method, input, transaction, activation| {
                owner.start(cell, epoch, method, input, transaction, activation)
            }),
        })
    }

    pub(super) fn accepts(self: &Arc<Self>, activation: &CellRpcActivation) -> bool {
        activation.0.belongs_to(&self.identity)
    }

    pub(super) fn start(
        self: &Arc<Self>,
        cell: &CellHistory,
        epoch: RouteEpoch,
        method: CellRpcMethod<'_>,
        input: &[u8],
        transaction: &CommandTransaction<'_>,
        activation: &mut Option<CellRpcActivation>,
    ) -> Result<HandlerFuture<Vec<u8>>> {
        let fetch = if matches!(method, CellRpcMethod::Fetch) {
            let (name, request) = super::native_fetch::decode_request(input)?;
            super::native_rpc::validate_identity(
                &self.config.script_name,
                &self.class,
                cell.cell.as_str(),
                name.as_deref(),
            )?;
            let limit = transaction.result_limit()?;
            Some((name, request, limit))
        } else {
            None
        };
        let websocket_event = if matches!(method, CellRpcMethod::WebSocket) {
            Some(super::native_websocket::decode(input)?)
        } else {
            None
        };
        let storage = transaction.storage()?;
        let websockets = storage
            .resources()
            .websockets
            .load(std::sync::atomic::Ordering::Acquire);
        let sse = storage
            .resources()
            .sse
            .load(std::sync::atomic::Ordering::Acquire);
        // An ingress upgrade names the process that will hold its transport,
        // so any leader can accept it.
        let upgrade = match &fetch {
            Some((_, request, _))
                if (websockets && super::native_fetch::is_upgrade(request))
                    || (sse && super::native_fetch::accepts_sse(request)) =>
            {
                super::native_fetch::ingress_nonce(input)
                    .zip(super::native_fetch::upgrade_descriptor(input))
                    .map(
                        |(nonce, descriptor)| crate::application::websocket_shared::Upgrade {
                            nonce,
                            owner: descriptor.owner,
                            token: descriptor.token,
                            sse: super::native_fetch::accepts_sse(request),
                        },
                    )
            }
            _ => None,
        };
        let owned_wire = matches!(method, CellRpcMethod::Owned { .. } | CellRpcMethod::Event);
        let work = if matches!(method, CellRpcMethod::Work) {
            let supervised = transaction
                .storage()?
                .resources()
                .provider_supervision
                .get()
                .is_some();
            anyhow::ensure!(
                self.callbacks || supervised,
                CommandFailure::UnsupportedCapability
            );
            anyhow::ensure!(input.len() <= 1024, CommandFailure::Overloaded);
            let work: super::native_work::Work = serde_json::from_slice(input)?;
            let facet = work.facet_generation();
            anyhow::ensure!(
                work.reason == "alarm"
                    || (facet.is_some() && storage.resources().facet_factories.get().is_some())
                    || work.reason == "filesystem"
                    || work.reason == "outbox"
                    || (work.reason == "cell-queue"
                        && storage.resources().cell_queues.get().is_some())
                    || (work.reason == "stream-maintenance"
                        && self.class == crate::deploy::EVENT_STREAM_CLASS)
                    || (work.reason == "resource-reconciliation"
                        && (self.class == crate::deploy::EVENT_CATALOG_CLASS || supervised))
                    || (work.reason == "sandbox-cleanup"
                        && transaction
                            .storage()?
                            .resources()
                            .sandbox_catalog
                            .load(std::sync::atomic::Ordering::Acquire))
                    || (work.reason == "queue" && self.class == crate::deploy::QUEUE_CLASS)
                    || (work.reason == crate::application::websocket_shared::LEASE_REASON
                        && websockets),
                CommandFailure::UnsupportedCapability
            );
            if facet.is_some() {
                anyhow::ensure!(
                    transaction.rpc_minimum()? >= work.minimum(),
                    CommandFailure::UnsupportedCapability
                );
            }
            if work.reason == "sandbox-cleanup" {
                let admitted = crate::storage::raft_invocation_minimum()?;
                crate::storage::sandbox_shared::check_work_minimum(
                    &*transaction.framework()?,
                    admitted,
                )?;
            }
            if !super::native_work::claim(
                &*transaction.framework()?,
                &work,
                transaction.inputs().now_unix_millis,
            )? {
                return Ok(Box::pin(async { Ok(vec![0]) }));
            }
            if work.reason == "alarm" {
                transaction.begin_native_alarm(work.generation)?;
            }
            if let Some(facet) = facet {
                transaction.begin_facet_alarm(facet, work.generation)?;
            }
            let leased_until = transaction
                .inputs()
                .now_unix_millis
                .checked_add(work.lease_ms)
                .ok_or(CommandFailure::Overloaded)?;
            Some((work, leased_until))
        } else {
            None
        };
        let (operation, args, incoming_name, event_authority) = match method {
            CellRpcMethod::Owned { method, json_only } => {
                let request = super::native_rpc::decode_request(input)?;
                super::native_rpc::validate_identity(
                    &self.config.script_name,
                    &self.class,
                    cell.cell.as_str(),
                    request.name.as_deref(),
                )?;
                anyhow::ensure!(
                    !json_only || matches!(&request.args, RpcData::Json(_)),
                    CommandFailure::UnsupportedCapability
                );
                (method.to_owned(), request.args, request.name, None)
            }
            CellRpcMethod::Event => {
                let request = super::native_event_rpc::decode(cell.cell.as_str(), input)?;
                let reserved = crate::deploy::is_reserved_class(&self.class);
                anyhow::ensure!(
                    match &request.authority {
                        super::native_event_rpc::Authority::Event(_)
                        | super::native_event_rpc::Authority::Name(_)
                        | super::native_event_rpc::Authority::Catalog(_) => reserved,
                        super::native_event_rpc::Authority::Source(_) => !reserved,
                        super::native_event_rpc::Authority::Sandbox(_) => true,
                    },
                    CommandFailure::UnsupportedCapability
                );
                (
                    request.method,
                    request.rpc.args,
                    request.rpc.name,
                    Some(request.authority),
                )
            }
            CellRpcMethod::Fetch => (
                String::new(),
                RpcData::Json("null".into()),
                fetch.as_ref().and_then(|(name, _, _)| name.clone()),
                None,
            ),
            CellRpcMethod::Work | CellRpcMethod::WebSocket | CellRpcMethod::ContainerOutbound => {
                (String::new(), RpcData::Json("null".into()), None, None)
            }
            CellRpcMethod::Json(operation) => {
                let json = std::str::from_utf8(input)?;
                serde_json::from_str::<serde::de::IgnoredAny>(json)?;
                (
                    operation.to_owned(),
                    RpcData::Json(json.to_owned()),
                    None,
                    None,
                )
            }
        };
        let name = crate::storage::raft_bindings::cell_name(
            &*transaction.framework()?,
            incoming_name.as_deref(),
        )?;
        if !self.config.bindings.is_empty()
            || !self.config.do_classes.is_empty()
            || !self.config.sql_bindings.is_empty()
            || !self.config.kv_bindings.is_empty()
            || !self.config.queue_bindings.is_empty()
            || !self.config.queue_consumers.is_empty()
            || !self.config.stream_bindings.is_empty()
            || self.class == crate::deploy::EVENT_CATALOG_CLASS
            || !self.config.workflow_bindings.is_empty()
        {
            crate::storage::raft_bindings::install(&*transaction.framework()?)?;
        }
        if name.is_some() {
            super::native_rpc::validate_identity(
                &self.config.script_name,
                &self.class,
                cell.cell.as_str(),
                name.as_deref(),
            )?;
        }
        let identity = CellIdentity {
            scope: cell.cell.as_str().into(),
            class: self.class.clone(),
            name,
            epoch: epoch.get(),
        };
        // The descriptor and namespace identity are checked before a cold
        // constructor or any business callback. Refusal bytes still travel
        // through the ordinary independently durable command receipt.
        if matches!(method, CellRpcMethod::Owned { .. }) {
            if let Some(refusal) = self.rpc_catalog.refusal(&self.class, &operation, &args)? {
                let bytes = super::native_rpc::encode_response(&refusal)?;
                return Ok(Box::pin(async move { Ok(bytes) }));
            }
        }
        let mut entered = crate::application::rpc::Entered::cell_rpc(&args);
        let limits = self
            .rpc_catalog
            .limits(&self.class, &operation)
            .unwrap_or_default();
        if let Some(refusal) = entered.admit_response(limits)? {
            let bytes = super::native_rpc::encode_response(&refusal)?;
            return Ok(Box::pin(async move { Ok(bytes) }));
        }
        let authority = transaction.storage()?.raft_command_authority()?;
        if let Some(cached) = activation.as_ref() {
            anyhow::ensure!(
                self.accepts(cached) && Arc::ptr_eq(&cached.resources(), &authority.resources),
                "Raft activation factory or storage changed"
            );
        }
        if matches!(method, CellRpcMethod::ContainerOutbound) {
            let call = super::native_container_outbound::Call::decode(input)?;
            let limit = transaction.result_limit()?;
            if activation.is_none() {
                *activation = Some(CellRpcActivation(Arc::new(NativeActivation {
                    owner: self.identity.clone(),
                    instance: Mutex::new(Some(Instance::deferred(self.clone()))),
                    resources: authority.resources.clone(),
                })));
            }
            let keepalive = activation
                .as_ref()
                .ok_or(CommandFailure::Unavailable)?
                .clone();
            let context = self.context(identity, authority)?;
            return Ok(Box::pin(async move {
                let _activation = keepalive;
                call.dispatch(context, limit).await
            }));
        }
        if let Some((work, leased_until)) = work
            .as_ref()
            .filter(|(work, _)| work.reason == "filesystem")
        {
            // A cold business constructor cannot prevent the storage owner
            // from reclaiming blocks already charged to its cell.
            let storage = crate::application::Storage::raft_command(authority);
            let work = work.clone();
            let leased_until = *leased_until;
            return Ok(Box::pin(async move {
                // Prove this exact claim before editing the retained image.
                storage.sync().await?;
                storage.fs()?.collect_garbage()?;
                crate::storage::raft_native_work(|db| {
                    super::native_work::complete(db, &work, leased_until)
                })?;
                Ok(vec![1])
            }));
        }
        if let Some((work, leased_until)) = work
            .as_ref()
            .filter(|(work, _)| work.reason == "sandbox-cleanup")
        {
            // Framework cleanup must survive a broken/retired business factory.
            if activation.is_none() {
                *activation = Some(CellRpcActivation(Arc::new(NativeActivation {
                    owner: self.identity.clone(),
                    instance: Mutex::new(Some(Instance::deferred(self.clone()))),
                    resources: authority.resources.clone(),
                })));
            }
            let keepalive = activation
                .as_ref()
                .ok_or(CommandFailure::Unavailable)?
                .clone();
            let context = self.context(identity, authority)?;
            let work = work.clone();
            let leased_until = *leased_until;
            return Ok(Box::pin(async move {
                let _activation = keepalive;
                let storage = context.storage()?;
                if let Some(installation) =
                    storage.work_installation(cellar_logic::work::Reason::SandboxCleanup)?
                {
                    let output = crate::application::sandbox_catalog::maintenance::maintain_shared(
                        context,
                        installation,
                        &work,
                        leased_until,
                    )
                    .await?;
                    anyhow::ensure!(
                        matches!(output, Output::Done),
                        CommandFailure::UnsupportedCapability
                    );
                }
                crate::storage::raft_native_work(|db| {
                    super::native_work::complete(db, &work, leased_until)
                })?;
                Ok(vec![1])
            }));
        }
        if let Some((work, leased_until)) = work.as_ref().filter(|(work, _)| {
            work.reason == "resource-reconciliation"
                && self.class != crate::deploy::EVENT_CATALOG_CLASS
                && authority.resources.provider_supervision.get().is_some()
        }) {
            // Cleanup owns a fresh framework invocation, not a business cell.
            // A broken constructor after restart must not strand provider debt.
            if activation.is_none() {
                *activation = Some(CellRpcActivation(Arc::new(NativeActivation {
                    owner: self.identity.clone(),
                    instance: Mutex::new(Some(Instance::deferred(self.clone()))),
                    resources: authority.resources.clone(),
                })));
            }
            let keepalive = activation
                .as_ref()
                .ok_or(CommandFailure::Unavailable)?
                .clone();
            let context = self.context(identity, authority)?;
            let resources = context.raft_storage.as_ref().unwrap().resources.clone();
            let state = context.state.clone();
            let workflow = crate::deploy::is_workflow_class(&self.class);
            let work = work.clone();
            let leased_until = *leased_until;
            let future: HandlerFuture<Vec<u8>> = Box::pin(async move {
                let _activation = keepalive;
                crate::application::container_supervision::recover(&context)?;
                let storage = context.storage()?;
                if let Some(installation) =
                    storage.work_installation(cellar_logic::work::Reason::ResourceReconciliation)?
                {
                    let output =
                        crate::application::container_supervision::maintain(context, installation)
                            .await?;
                    anyhow::ensure!(
                        matches!(output, Output::Done),
                        CommandFailure::UnsupportedCapability
                    );
                }
                crate::storage::raft_native_work(|db| {
                    super::native_work::complete(db, &work, leased_until)
                })?;
                Ok(vec![1])
            });
            return Ok(if workflow {
                Box::pin(WorkflowTurn {
                    future,
                    resources,
                    state,
                })
            } else {
                future
            });
        }
        if websocket_event
            .as_ref()
            .is_some_and(|request| matches!(request.event, super::native_websocket::Event::Lease))
        {
            // A lease event is framework work: it runs no constructor or
            // handler and only arms the cell's lease work for now.
            anyhow::ensure!(websockets, CommandFailure::UnsupportedCapability);
            if activation.is_none() {
                *activation = Some(CellRpcActivation(Arc::new(NativeActivation {
                    owner: self.identity.clone(),
                    instance: Mutex::new(Some(Instance::deferred(self.clone()))),
                    resources: authority.resources.clone(),
                })));
            }
            let keepalive = activation
                .as_ref()
                .ok_or(CommandFailure::Unavailable)?
                .clone();
            let context = self.context(identity, authority)?;
            let session_cell = crate::raft::cell_groups::cell_image_history_digest(cell);
            return Ok(Box::pin(async move {
                let _activation = keepalive;
                let fence = crate::storage::capture_raft_dispatch()?
                    .ok_or(CommandFailure::UnsupportedCapability)?
                    .session_fence()?;
                let local = crate::ws_shared::owner(&fence.replica().node_identity());
                crate::application::websocket_shared::install(
                    &context,
                    crate::application::websocket_shared::Scope {
                        cell: session_cell,
                        leader: crate::application::websocket_shared::Leader::new(fence),
                        local,
                        upgrade: None,
                        route: None,
                    },
                );
                let woken = crate::application::websocket_shared::wake_lease(&context)?;
                Ok(vec![if woken {
                    super::native_websocket::DELIVERED
                } else {
                    super::native_websocket::REVOKED
                }])
            }));
        }
        if activation.is_none() {
            let instance = if authority.resources.container_adapter.get().is_some()
                && !matches!(&self.factory, Factory::Kv)
            {
                // The owned future prepares current provider authority before
                // constructing a cell that can inspect its container snapshot.
                Instance::deferred(self.clone())
            } else {
                let context = self.context(identity.clone(), authority.activation())?;
                self.factory.create(context, &identity)?
            };
            *activation = Some(CellRpcActivation(Arc::new(NativeActivation {
                owner: self.identity.clone(),
                instance: Mutex::new(Some(instance)),
                resources: authority.resources.clone(),
            })));
        }
        let mut context = self.context(identity, authority)?;
        let source = event_authority.and_then(|authority| authority.install(&mut context));
        let fetch_limit = fetch.as_ref().map(|(_, _, limit)| *limit);
        let event = websocket_event.as_ref().map(|request| {
            (
                request.session,
                request.token,
                request.auto_response_at,
                matches!(request.event, super::native_websocket::Event::Close { .. }),
            )
        });
        let invocation = match (&work, fetch, websocket_event) {
            (None, Some((_, request, _)), _) => Invocation::Fetch(request),
            (Some((work, _)), _, _) => Invocation::Alarm {
                scheduled_ms: i64::try_from(if self.class == cellar_logic::cron::RESERVED_CLASS {
                    work.installed_ms
                } else {
                    work.scheduled_ms
                })?,
            },
            (None, None, Some(request)) => match request.event {
                super::native_websocket::Event::Open { protocol } => Invocation::WebSocketOpen {
                    id: request.session,
                    protocol,
                },
                super::native_websocket::Event::Message(data) => Invocation::WebSocketMessage {
                    id: request.session,
                    data,
                },
                super::native_websocket::Event::Close {
                    code,
                    reason,
                    clean,
                } => Invocation::WebSocketClose {
                    id: request.session,
                    code,
                    reason,
                    was_clean: clean,
                },
                // Lease events returned above without an invocation.
                super::native_websocket::Event::Lease => {
                    return Err(CommandFailure::CorruptState.into())
                }
            },
            (None, None, None) => Invocation::CellRpc {
                method: operation.to_owned(),
                args,
            },
        };
        let session_cell = crate::raft::cell_groups::cell_image_history_digest(cell);
        // Sessions this cell dials submit their events to its own address.
        let route = self
            .configuration
            .map(|configuration| crate::ws_shared::Route {
                scope: cell.cell.as_str().into(),
                name: context
                    .identity()
                    .and_then(|identity| identity.name.clone()),
                configuration,
            });
        let instance = activation
            .as_ref()
            .ok_or(CommandFailure::Unavailable)?
            .clone();
        let storage = context.storage()?;
        let state = context.state.clone();
        let workflow = crate::deploy::is_workflow_class(&self.class);
        let kv_expiry = matches!(&self.factory, Factory::Kv);
        let at_ms = transaction.inputs().now_unix_millis;
        let retire = workflow.then(|| (instance.resources(), state.clone()));
        let future: HandlerFuture<Vec<u8>> = Box::pin(async move {
            if context.container_supervision.is_some() {
                crate::application::container_supervision::recover(&context)?;
            }
            let sessions = if websockets {
                let fence = crate::storage::capture_raft_dispatch()?
                    .ok_or(CommandFailure::UnsupportedCapability)?
                    .session_fence()?;
                // The executing leader replica is this process.
                let local = crate::ws_shared::owner(&fence.replica().node_identity());
                crate::application::websocket_shared::install(
                    &context,
                    crate::application::websocket_shared::Scope {
                        cell: session_cell,
                        leader: crate::application::websocket_shared::Leader::new(fence),
                        local,
                        upgrade,
                        route,
                    },
                );
                Some(context.clone())
            } else {
                None
            };
            if let Some((session, token, auto_response_at, _)) = event {
                let admitted = match &sessions {
                    Some(context) => crate::application::websocket_shared::admit_event(
                        context,
                        session,
                        &token,
                        auto_response_at,
                    )?,
                    None => false,
                };
                if !admitted {
                    // Nothing ran; the session owner closes its transport.
                    return Ok(vec![super::native_websocket::REVOKED]);
                }
            }
            if let Some((work, leased_until)) = work {
                if let Some(generation) = work.facet_generation() {
                    storage.sync().await?;
                    let scheduled = i64::try_from(work.scheduled_ms)?;
                    use futures_util::FutureExt as _;
                    let delivered = std::panic::AssertUnwindSafe(
                        crate::application::facets::deliver_shared_alarm(
                            context, generation, scheduled,
                        ),
                    )
                    .catch_unwind()
                    .await
                    .map_err(crate::native_worker::panic_error)
                    .and_then(std::convert::identity);
                    if let Err(cause) = delivered {
                        return Err(super::native_work::Failure {
                            work,
                            leased_until,
                            at_ms: crate::asyncrt::wall_ms(),
                            cause,
                        }
                        .into());
                    }
                    crate::storage::raft_native_work(|db| {
                        super::native_work::complete(db, &work, leased_until)
                    })?;
                    return Ok(vec![1]);
                }
                // The sealed KV constructor supplies this synchronous hook.
                // It acquires the actual namespace protocol without waiting,
                // performs only SQL expiry, and cannot enter provider I/O.
                // Claim, deletion, rearm and completion share the final proof.
                if work.reason == "alarm" && kv_expiry {
                    let expired = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        instance.0.try_kv_expiry(at_ms)
                    }))
                    .map_err(crate::native_worker::panic_error)
                    .and_then(std::convert::identity)?;
                    // No claim has been proven yet. A SQL failure rolls back
                    // this whole turn; only the ordinary proven callback below
                    // may produce native_work::Failure and a durable backoff.
                    if expired {
                        crate::storage::raft_native_work(|db| {
                            super::native_work::complete(db, &work, leased_until)
                        })?;
                        return Ok(vec![1]);
                    }
                }
                if work.reason == crate::application::websocket_shared::LEASE_REASON {
                    let Some(sessions) = &sessions else {
                        anyhow::bail!(CommandFailure::UnsupportedCapability);
                    };
                    // Probing twice is harmless and a lost row closes once, so
                    // the lease needs no claim proof before its exchanges.
                    let probe_started_ms = crate::asyncrt::wall_ms();
                    if let Some(id) = crate::application::websocket_shared::lease(sessions).await? {
                        // One lost session per command receives its callback.
                        let close = Invocation::WebSocketClose {
                            id,
                            code: 1006,
                            reason: String::new(),
                            was_clean: false,
                        };
                        use futures_util::FutureExt as _;
                        let output =
                            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                instance.invoke(context.clone(), close)
                            })) {
                                Ok(Ok(future)) => std::panic::AssertUnwindSafe(future)
                                    .catch_unwind()
                                    .await
                                    .map_err(crate::native_worker::panic_error)
                                    .and_then(std::convert::identity)?,
                                Ok(Err(error)) => return Err(error),
                                Err(panic) => return Err(crate::native_worker::panic_error(panic)),
                            };
                        anyhow::ensure!(
                            matches!(output, Output::Done),
                            CommandFailure::UnsupportedCapability
                        );
                        crate::application::websocket_shared::remove(sessions, id)?;
                        crate::application::websocket_shared::release(sessions).await?;
                    }
                    crate::application::websocket_shared::rearm_lease(probe_started_ms)?;
                    crate::storage::raft_native_work(|db| {
                        super::native_work::complete(db, &work, leased_until)
                    })?;
                    return Ok(vec![1]);
                }
                // Queue proves the claim with its lease before consumer entry
                // or its DLQ intent before dispatch. Trusted catalog preparation
                // likewise proves claim + binding intent before any child I/O.
                // Outbox proves claim + retry reservation + binding intent at
                // that same dispatch gate; a claim-only checkpoint is redundant.
                // Provider maintenance proves its task claim before backend I/O.
                // Other callbacks still need their entry proof here. Final
                // completion retains its minimum.
                if !matches!(
                    work.reason.as_str(),
                    "queue" | "cell-queue" | "outbox" | "resource-reconciliation"
                ) {
                    storage.sync().await?;
                }
                if let Some(reason) = cellar_logic::work::Reason::parse(&work.reason) {
                    if let Some(installation) = storage.work_installation(reason)? {
                        let output = match reason {
                            cellar_logic::work::Reason::CellQueue => {
                                if let Some(job) =
                                    crate::application::cell_queue::claim(&context, installation)
                                        .await?
                                {
                                    let result = instance
                                        .invoke(context, Invocation::CellQueue(job))?
                                        .await?;
                                    if let Some(context) = &sessions {
                                        crate::application::websocket_shared::release(context)
                                            .await?;
                                    }
                                    result
                                } else {
                                    Output::Done
                                }
                            }
                            cellar_logic::work::Reason::Outbox => {
                                crate::application::outbox::dispatch(context, installation).await?
                            }
                            cellar_logic::work::Reason::StreamMaintenance => {
                                crate::application::event_stream::broker::maintain(
                                    context,
                                    installation,
                                )
                                .await?
                            }
                            cellar_logic::work::Reason::ResourceReconciliation => {
                                // Provider cleanup returned before construction.
                                crate::application::event_stream::catalog::maintain(
                                    context,
                                    installation,
                                )
                                .await?
                            }
                            _ => anyhow::bail!(CommandFailure::UnsupportedCapability),
                        };
                        anyhow::ensure!(
                            matches!(output, Output::Done),
                            CommandFailure::UnsupportedCapability
                        );
                    }
                    crate::storage::raft_native_work(|db| {
                        super::native_work::complete(db, &work, leased_until)
                    })?;
                    return Ok(vec![1]);
                }
                use futures_util::FutureExt as _;
                // Preserve known alarm failure capture around the entire owned
                // Workflow turn, including physical timeout continuations.
                let invoked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    instance.invoke(context, invocation)
                }));
                let result = match invoked {
                    Ok(Ok(future)) => {
                        let future: HandlerFuture<Output> = if workflow {
                            Box::pin(crate::application::workflow::join_turn(
                                future,
                                state,
                                storage.clone(),
                            ))
                        } else {
                            future
                        };
                        std::panic::AssertUnwindSafe(future)
                            .catch_unwind()
                            .await
                            .map_err(crate::native_worker::panic_error)
                            .and_then(std::convert::identity)
                    }
                    Ok(Err(error)) => return Err(error),
                    Err(panic) => Err(crate::native_worker::panic_error(panic)),
                };
                let result = result.and_then(|result| {
                    anyhow::ensure!(
                        matches!(result, Output::Done),
                        CommandFailure::UnsupportedCapability
                    );
                    Ok(())
                });
                if let Err(cause) = result {
                    if work.reason == "alarm" {
                        return Err(super::native_work::Failure {
                            work,
                            leased_until,
                            at_ms: crate::asyncrt::wall_ms(),
                            cause,
                        }
                        .into());
                    }
                    return Err(cause);
                }
                if let Some(context) = &sessions {
                    crate::application::websocket_shared::release(context).await?;
                }
                crate::storage::raft_native_work(|db| {
                    super::native_work::complete(db, &work, leased_until)
                })?;
                return Ok(vec![1]);
            }
            let future: HandlerFuture<Output> = match source {
                Some(authority) => Box::pin(crate::runtime::source_control::invoke(
                    context, invocation, authority,
                )),
                None => instance.invoke(context, invocation)?,
            };
            let output = if workflow {
                crate::application::workflow::join_turn(future, state, storage.clone()).await?
            } else {
                future.await?
            };
            let output = entered.finish(output)?;
            if let Some(context) = &sessions {
                if let Some((session, _, _, true)) = event {
                    crate::application::websocket_shared::remove(context, session)?;
                }
                crate::application::websocket_shared::release(context).await?;
            }
            if event.is_some() {
                return Ok(vec![super::native_websocket::DELIVERED]);
            }
            if let Some(limit) = fetch_limit {
                let Output::Http(response) = output else {
                    anyhow::bail!(CommandFailure::UnsupportedCapability);
                };
                // A streamed body drains into this receipt within the result
                // bound and the original deadline, so no byte leaves first.
                let response = crate::application::http::drain_receipt(response, limit).await?;
                return super::native_fetch::encode_response(&response, limit);
            }
            let Output::Rpc(result) = output else {
                anyhow::bail!(CommandFailure::UnsupportedCapability);
            };
            if owned_wire {
                super::native_rpc::encode_response(&result)
            } else {
                let RpcData::Json(result) = result else {
                    anyhow::bail!(CommandFailure::UnsupportedCapability);
                };
                serde_json::from_str::<serde::de::IgnoredAny>(&result)?;
                Ok(result.into_bytes())
            }
        });
        Ok(match retire {
            Some((resources, state)) => Box::pin(WorkflowTurn {
                future,
                resources,
                state,
            }),
            None => future,
        })
    }

    fn context(
        &self,
        identity: CellIdentity,
        storage: crate::application::storage::RaftStorageAuthority,
    ) -> Result<Context> {
        if let Some(config) = &self.event_source {
            let admitted = storage
                .resources
                .event_source
                .get_or_init(|| config.clone());
            anyhow::ensure!(
                Arc::ptr_eq(admitted, config),
                CommandFailure::UnsupportedCapability
            );
        }
        let container_supervision = storage.resources.provider_supervision.get().cloned();
        storage.resources.durable_callbacks.store(
            self.callbacks || container_supervision.is_some(),
            std::sync::atomic::Ordering::Release,
        );
        storage.resources.delete_all_deletes_alarm.store(
            self.config.compat.delete_all_deletes_alarm,
            std::sync::atomic::Ordering::Release,
        );
        Ok(Context {
            raft_storage: Some(storage),
            container_supervision,
            rpc_catalog: Some(self.rpc_catalog.clone()),
            event_authority: None,
            name_authority: None,
            catalog_authority: None,
            sandbox_authority: None,
            io: crate::host_io::IoContext::new(),
            state: Arc::new(EventState {
                raft_workflow_turn: crate::deploy::is_workflow_class(&self.class),
                ..Default::default()
            }),
            identity: Some(identity),
            facet: None,
            trace: None,
            vars: self.vars.clone(),
            sql_bindings: Arc::new(
                self.config
                    .sql_bindings
                    .iter()
                    .map(|(name, id)| {
                        (
                            name.clone(),
                            crate::application::sql::Database::new(id.clone()),
                        )
                    })
                    .collect(),
            ),
            kv_bindings: Arc::new(self.config.kv_bindings.iter().cloned().collect()),
            queue_bindings: Arc::new(
                self.config
                    .queue_bindings
                    .iter()
                    .map(|b| {
                        (
                            b.environment.clone(),
                            crate::application::queue::Producer::new(
                                b.queue.clone(),
                                b.delivery_delay,
                                self.config.compat.queue_json_messages,
                            ),
                        )
                    })
                    .collect(),
            ),
            workflow_bindings: Arc::new(
                self.config
                    .workflow_bindings
                    .iter()
                    .map(|b| {
                        (
                            b.environment.clone(),
                            crate::application::workflow::Workflow::new(
                                &self.config.script_name,
                                &b.workflow,
                            )
                            .with_settings(b.settings.clone()),
                        )
                    })
                    .collect(),
            ),
            blob_bindings: Arc::new(
                self.config
                    .blob_bindings
                    .iter()
                    .map(|(binding, bucket)| {
                        (
                            binding.clone(),
                            crate::application::blob::Bucket::new(binding, bucket),
                        )
                    })
                    .collect(),
            ),
            asset_binding: self.config.asset_binding.as_ref().map(|binding| {
                (
                    binding.clone().into(),
                    crate::application::assets::Fetcher::new(&self.config.script_name),
                )
            }),
            queue_config: if self.class == crate::deploy::QUEUE_CLASS {
                Some(Arc::new(serde_json::from_value(
                    crate::queue_policy::consumer_config(&self.config)?,
                )?))
            } else {
                None
            },
            generation: self.config.generation,
            worker_config: self.config.clone(),
            loader_owner: None,
            loaded_environment: None,
        })
    }
}

/// Own even unpolled continuations through cancellation and callback panics.
/// A successful delete requests retirement after its captured image commits.
/// Retiring when the future drops would invalidate its own physical preparation.
/// The SQL owner's committed-result handoff closes the old activation before
/// returning its receipt; recreation requires a fresh resource identity.
struct WorkflowTurn {
    future: HandlerFuture<Vec<u8>>,
    resources: Arc<crate::application::storage::Resources>,
    state: Arc<EventState>,
}

impl std::future::Future for WorkflowTurn {
    type Output = Result<Vec<u8>>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        self.future.as_mut().poll(cx)
    }
}

impl Drop for WorkflowTurn {
    fn drop(&mut self) {
        // A queued callback may capture Context and therefore EventState itself.
        // Break that cycle even if cancellation/panic prevents the turn driver
        // from moving it into its polled background set. Drop outside the lock.
        let pending = std::mem::take(
            &mut *self
                .state
                .background
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        drop(pending);
        if self
            .state
            .raft_retire_after_turn
            .load(std::sync::atomic::Ordering::Acquire)
        {
            self.resources
                .retire_after_commit
                .store(true, std::sync::atomic::Ordering::Release);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workflow_turn_cancellation_releases_queued_context_cycle() {
        let state = Arc::new(EventState::default());
        let weak = Arc::downgrade(&state);
        let retained = state.clone();
        state.background.lock().unwrap().push(Box::pin(async move {
            let _context = retained;
            std::future::pending::<()>().await;
            Ok(())
        }));
        let resources = Arc::new(crate::application::storage::Resources::default());
        let turn = WorkflowTurn {
            state,
            resources: resources.clone(),
            future: Box::pin(std::future::pending()),
        };
        drop(turn);
        assert!(
            weak.upgrade().is_none(),
            "cancelled callback retained its Context cycle"
        );
        assert!(!resources.retired.load(std::sync::atomic::Ordering::Acquire));
        assert!(!resources
            .retire_after_commit
            .load(std::sync::atomic::Ordering::Acquire));
    }

    #[test]
    fn workflow_turn_defers_retirement_until_committed() {
        let state = Arc::new(EventState::default());
        state
            .raft_retire_after_turn
            .store(true, std::sync::atomic::Ordering::Release);
        let resources = Arc::new(crate::application::storage::Resources::default());
        drop(WorkflowTurn {
            state,
            resources: resources.clone(),
            future: Box::pin(std::future::pending()),
        });
        assert!(!resources.retired.load(std::sync::atomic::Ordering::Acquire));
        assert!(resources
            .retire_after_commit
            .load(std::sync::atomic::Ordering::Acquire));
    }
}
