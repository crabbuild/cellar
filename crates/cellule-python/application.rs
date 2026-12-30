// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use crate::{
    operations::{self, State},
    runtime::{self, Event, InvocationBridge, InvocationState, Life, Lifetime, Runtime, Start},
    values,
};
use anyhow::{ensure, Result};
use cellule::sdk::rpc::{Catalog, Contract, Prepared};
use cellule::sdk::{
    queue, Application, Cell, CellIdentity, Context, HandlerFuture, Invocation, Output,
};
use cellule_guest::shared::{self, RpcRegistration, SharedCell};
use futures_util::{stream::FuturesUnordered, Future, StreamExt};
use serde_json::{json, Value};
use std::{
    collections::HashSet,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
};

/// Handler registrations validated before the Rust host admits any work.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum EventKind {
    Fetch,
    #[serde(rename = "facet_rpc")]
    FacetRpc,
    Alarm,
    Queue,
    Scheduled,
    #[serde(rename = "websocket_open")]
    WebSocketOpen,
    #[serde(rename = "websocket_message")]
    WebSocketMessage,
    #[serde(rename = "websocket_close")]
    WebSocketClose,
}

impl EventKind {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Fetch => "fetch",
            Self::FacetRpc => "facet_rpc",
            Self::Alarm => "alarm",
            Self::Queue => "queue",
            Self::Scheduled => "scheduled",
            Self::WebSocketOpen => "websocket_open",
            Self::WebSocketMessage => "websocket_message",
            Self::WebSocketClose => "websocket_close",
        }
    }
}

/// Python source included in the compiled host, with explicitly registered cells.
#[derive(Clone)]
pub struct Source {
    sandbox_executors:
        std::collections::BTreeMap<String, Arc<dyn cellule::sdk::containers::SandboxExecutor>>,
    containers: cellule_guest::containers::Adapter,
    container_bindings: cellule_guest::containers::Bindings,
    pub(crate) rpc: Catalog,
    pub(crate) code: String,
    pub(crate) filename: String,
    pub(crate) classes: Vec<String>,
    pub(crate) filesystems: std::collections::BTreeMap<String, cellule::sdk::filesystem::Policy>,
    pub(crate) events: Vec<EventKind>,
    pub(crate) cell_events: std::collections::BTreeMap<String, Vec<EventKind>>,
    pub(crate) initial_reads:
        std::collections::BTreeMap<String, std::collections::BTreeMap<EventKind, Vec<String>>>,
    pub(crate) distributions: Vec<(String, String)>,
    /// Typed RPC registrations in call order, replayed into the shared-group
    /// Registry so that both catalogs hold the same contracts.
    rpc_registrations: Vec<RpcRegistration>,
    shared: std::collections::BTreeMap<String, SharedCell>,
    shared_sse: std::collections::BTreeSet<String>,
    /// Facet classes each shared parent may open, in declaration order.
    shared_facets: std::collections::BTreeMap<String, Vec<shared::FacetClass>>,
    providers: cellule_guest::facet_provider::Bindings,
    raft_primitives: bool,
}

impl Source {
    pub fn new(code: impl Into<String>, filename: impl Into<String>) -> Self {
        Self {
            sandbox_executors: Default::default(),
            containers: Default::default(),
            container_bindings: Default::default(),
            rpc: Catalog::new(),
            code: code.into(),
            filename: filename.into(),
            classes: Vec::new(),
            filesystems: Default::default(),
            distributions: Vec::new(),
            events: Vec::new(),
            cell_events: Default::default(),
            initial_reads: Default::default(),
            rpc_registrations: Vec::new(),
            shared: Default::default(),
            shared_sse: Default::default(),
            shared_facets: Default::default(),
            providers: Default::default(),
            raft_primitives: false,
        }
    }

    /// Use shared-group SQL, KV, Queue and cron services in stateless handlers.
    /// Declare their matching Raft namespaces in the deployment. Shared cell
    /// declarations already select these services.
    pub fn raft_primitives(mut self) -> Self {
        self.raft_primitives = true;
        self
    }

    /// Enable explicit cell filesystem access for an already registered class.
    pub fn filesystem(
        mut self,
        class: &str,
        policy: cellule::sdk::filesystem::Policy,
    ) -> Result<Self> {
        policy.validate()?;
        ensure!(
            self.classes.iter().any(|name| name == class),
            "filesystem class must be registered first"
        );
        ensure!(
            !self.filesystems.contains_key(class),
            "duplicate filesystem capability"
        );
        self.filesystems.insert(class.into(), policy);
        Ok(self)
    }

    /// Register a native executor for a dedicated sandbox class. The guest
    /// exports no constructor for this class; only authenticated child RPC runs.
    pub fn sandbox_executor(
        mut self,
        class: &str,
        executor: Arc<dyn cellule::sdk::containers::SandboxExecutor>,
    ) -> Result<Self> {
        ensure!(
            !class.is_empty()
                && class.len() <= 128
                && class
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_'),
            "invalid sandbox class"
        );
        ensure!(
            !self.sandbox_executors.contains_key(class),
            "duplicate sandbox executor"
        );
        self.sandbox_executors.insert(class.into(), executor);
        Ok(self)
    }

    pub fn cell(mut self, name: impl Into<String>) -> Self {
        self = self.cell_events(name, [EventKind::Fetch]);
        self
    }

    /// Register unary business methods without requiring an HTTP fetch handler.
    pub fn cell_rpc(mut self, class: &str, service: &str, contract: Arc<Contract>) -> Result<Self> {
        self.rpc.register(class, service, contract.clone())?;
        self.rpc_registrations.push(RpcRegistration::Service {
            class: class.into(),
            service: service.into(),
            contract,
        });
        if !self.classes.iter().any(|name| name == class) {
            self.classes.push(class.into());
            self.cell_events.insert(class.into(), Vec::new());
        }
        Ok(self)
    }

    /// Install an interface used by generated callers, without exposing methods.
    pub fn rpc_contract(mut self, contract: Arc<Contract>) -> Result<Self> {
        self.rpc.add_contract(contract.clone())?;
        self.rpc_registrations
            .push(RpcRegistration::Contract(contract));
        Ok(self)
    }

    /// Serve a registered class from a shared-group Raft namespace. Register
    /// its events first: they select the class's fetch, callback and WebSocket
    /// commands. A source with shared classes declares no Fleet classes and no
    /// sandbox executors. Its containers need a [`Self::container_binding`]
    /// whose provider supports shared cells.
    pub fn shared_cell(mut self, class: &str, declaration: SharedCell) -> Result<Self> {
        ensure!(
            self.classes.iter().any(|name| name == class),
            "shared cell class must be registered first"
        );
        ensure!(
            !self.shared.contains_key(class),
            "duplicate shared cell class"
        );
        self.shared.insert(class.into(), declaration);
        Ok(self)
    }

    /// Let shared class `parent` open registered class `child` as a facet. The
    /// child may register Fetch, FacetRpc and Alarm handlers. Its
    /// database lives inside each parent's replicated image. Change
    /// `schema_digest` whenever the child's SQL schema or stored formats change.
    pub fn shared_facet(
        mut self,
        parent: &str,
        child: &str,
        schema_digest: [u8; 32],
    ) -> Result<Self> {
        ensure!(
            self.shared.contains_key(parent),
            "shared facet parent must be registered first"
        );
        let declaration = self.registered_facet(child, schema_digest)?;
        self.shared_facets
            .entry(parent.into())
            .or_default()
            .push(declaration);
        Ok(self)
    }

    /// Export a registered static child to the Rust host. The child has no
    /// standalone namespace. Bind its provider explicitly on each importing parent.
    pub fn export_facet(mut self, child: &str, schema_digest: [u8; 32]) -> Result<Self> {
        let declaration = self.registered_facet(child, schema_digest)?;
        self.providers.export(declaration)?;
        Ok(self)
    }

    fn registered_facet(&self, child: &str, schema_digest: [u8; 32]) -> Result<shared::FacetClass> {
        let handlers = self
            .cell_events
            .get(child)
            .ok_or_else(|| anyhow::anyhow!("missing facet handlers"))?;
        shared::FacetClass::registered(
            child,
            schema_digest,
            handlers.iter().map(|event| event.name()),
        )
    }

    fn is_facet(&self, class: &str) -> bool {
        self.providers.exports.contains_key(class)
            || self
                .shared_facets
                .values()
                .flatten()
                .any(|facet| facet.class == class)
    }

    /// Enable ingress-owned SSE on a shared class with fetch and close handlers.
    pub fn shared_cell_sse(mut self, class: &str) -> Result<Self> {
        ensure!(
            self.shared.contains_key(class),
            "shared SSE class must be registered first"
        );
        ensure!(
            self.shared_sse.insert(class.into()),
            "duplicate shared SSE declaration"
        );
        Ok(self)
    }

    /// The declared shared classes with the events each registered.
    fn shared_classes(&self) -> Result<Vec<shared::Class<'_>>> {
        self.shared
            .iter()
            .map(|(name, declaration)| {
                let mut events = shared::Events {
                    rpc: self.rpc.classes().any(|class| class == name),
                    sse: self.shared_sse.contains(name),
                    ..Default::default()
                };
                for event in self.cell_events.get(name).into_iter().flatten() {
                    match event {
                        EventKind::Fetch => events.fetch = true,
                        EventKind::Alarm => events.alarm = true,
                        EventKind::WebSocketOpen => events.websocket_open = true,
                        EventKind::WebSocketMessage => events.websocket_message = true,
                        EventKind::WebSocketClose => events.websocket_close = true,
                        EventKind::FacetRpc | EventKind::Queue | EventKind::Scheduled => {
                            anyhow::bail!(
                                "shared cell {name} cannot register {} handlers",
                                event.name()
                            )
                        }
                    }
                }
                Ok(shared::Class {
                    name,
                    declaration,
                    events,
                    filesystem: self.filesystems.get(name).copied(),
                    facets: self.shared_facets.get(name).map_or(&[], Vec::as_slice),
                })
            })
            .collect()
    }

    fn validate_shared(&self) -> Result<()> {
        if self.shared.is_empty() && self.providers.exports.is_empty() && !self.raft_primitives {
            return Ok(());
        }
        ensure!(
            self.sandbox_executors.is_empty(),
            "sandbox execution classes are unavailable in shared-group mode"
        );
        // In shared mode every class a deployment names must be a Raft cell
        // class, so a Fleet class beside a shared one could never serve.
        for class in &self.classes {
            ensure!(
                self.shared.contains_key(class) || self.is_facet(class),
                "a source in shared-group mode cannot declare Fleet class {class}"
            );
        }
        for facet in self
            .shared_facets
            .values()
            .flatten()
            .chain(self.providers.exports.values())
        {
            if self.providers.imports.contains_key(&facet.class) {
                continue;
            }
            ensure!(
                !self.shared.contains_key(&facet.class)
                    && !self.filesystems.contains_key(&facet.class)
                    && !self.rpc.classes().any(|class| class == facet.class)
                    && self.cell_events.get(&facet.class).is_some_and(
                        |events| facet.matches(events.iter().map(|event| event.name()))
                    ),
                "facet class {} requires Fetch or FacetRpc and may also declare Alarm",
                facet.class
            );
        }
        for class in self.shared_classes()? {
            shared::definition(&class, shared::Backend::Python)?;
        }
        Ok(())
    }

    pub fn events(mut self, events: impl IntoIterator<Item = EventKind>) -> Self {
        self.events = events.into_iter().collect();
        self
    }

    pub fn cell_events(
        mut self,
        name: impl Into<String>,
        events: impl IntoIterator<Item = EventKind>,
    ) -> Self {
        let name = name.into();
        let rpc_only = self.rpc.classes().any(|class| class == name)
            && self.cell_events.get(&name).is_some_and(Vec::is_empty);
        if !rpc_only {
            self.classes.push(name.clone());
        }
        self.cell_events.insert(name, events.into_iter().collect());
        self
    }

    /// Capture declared JSON snapshots on the original native cell turn before
    /// dispatching this event to Python. The handler receives `ctx.initial_storage`.
    /// These snapshots do not reserve keys or refresh after an await or mutation;
    /// use checked writes to detect intervening changes. Capture failure refuses
    /// the invocation before the Python handler runs.
    pub fn cell_initial_reads<K: Into<String>>(
        mut self,
        class: impl Into<String>,
        event: EventKind,
        keys: impl IntoIterator<Item = K>,
    ) -> Self {
        self.initial_reads
            .entry(class.into())
            .or_default()
            .insert(event, keys.into_iter().map(Into::into).collect());
        self
    }

    /// Select a trusted container/sandbox backend before starting the runtime.
    /// Omission uses Cellule's native Docker/Podman provider.
    pub fn container_provider(
        mut self,
        provider: Arc<dyn cellule_guest::containers::Provider>,
    ) -> Self {
        self.containers = cellule_guest::containers::Adapter::new(provider);
        self
    }

    /// Declare an additional provider slot before runtime startup. The provider's
    /// durable binding name must equal `name`; duplicate slots refuse.
    pub fn container_binding(
        mut self,
        name: impl Into<String>,
        provider: Arc<dyn cellule_guest::containers::Provider>,
    ) -> Result<Self> {
        self.container_bindings.insert(name, provider)?;
        self.container_bindings
            .validate(self.containers.provider())?;
        Ok(self)
    }

    pub(crate) fn descriptor(&self) -> Value {
        let mut descriptor = json!({"events":self.events, "cells":self.cell_events});
        let contracts = self.rpc.codec_inventory();
        if contracts
            .as_object()
            .is_some_and(|entries| !entries.is_empty())
        {
            descriptor["rpc_contracts"] = contracts;
        }
        if self.rpc.classes().next().is_some() {
            descriptor["rpc"] = self.rpc.inventory();
        }
        if !self.initial_reads.is_empty() {
            descriptor["initial_reads"] = json!(self.initial_reads);
        }
        descriptor
    }

    pub(crate) fn validate_initial_reads(&self, maximum: usize) -> Result<()> {
        for (class, events) in &self.initial_reads {
            for (event, keys) in events {
                ensure!(
                    self.supports(Some(class), event.name()),
                    "initial reads require a registered Python cell event"
                );
                ensure!(
                    keys.len() <= maximum,
                    "initial reads exceed operation limit"
                );
                let unique: HashSet<_> = keys.iter().collect();
                ensure!(unique.len() == keys.len(), "duplicate initial read key");
            }
        }
        Ok(())
    }

    fn supports(&self, class: Option<&str>, kind: &str) -> bool {
        if kind == "rpc" {
            return class.is_some_and(|name| self.rpc.classes().any(|class| class == name));
        }
        let events = match class {
            Some(class) => self.cell_events.get(class),
            None => Some(&self.events),
        };
        events.is_some_and(|events| events.iter().any(|event| event.name() == kind))
    }

    /// Refuse startup unless the installed distribution has this exact version.
    /// Deploy the same locked environment alongside every executable replica.
    pub fn require_distribution(
        mut self,
        name: impl Into<String>,
        version: impl Into<String>,
    ) -> Self {
        self.distributions.push((name.into(), version.into()));
        self
    }

    pub(crate) fn validate(&self) -> Result<()> {
        self.container_bindings
            .validate(self.containers.provider())?;
        ensure!(
            !self.code.is_empty() && !self.filename.is_empty(),
            "Python source and filename must be supplied"
        );
        ensure!(
            !self.code.as_bytes().contains(&0) && !self.filename.as_bytes().contains(&0),
            "Python source and filename must not contain NUL bytes"
        );
        for events in std::iter::once(&self.events).chain(self.cell_events.values()) {
            let unique: HashSet<_> = events.iter().collect();
            ensure!(
                unique.len() == events.len(),
                "duplicate Python event registration"
            );
        }
        let mut seen = HashSet::new();
        for name in &self.classes {
            ensure!(
                !self.sandbox_executors.contains_key(name),
                "sandbox execution class cannot export guest handlers"
            );
            ensure!(
                !name.is_empty() && seen.insert(name),
                "duplicate or empty Python class"
            );
        }
        let mut distributions = HashSet::new();
        for (name, version) in &self.distributions {
            ensure!(
                !name.is_empty() && !version.is_empty() && distributions.insert(name),
                "empty or duplicate Python distribution pin"
            );
        }
        self.validate_shared()
    }
}

/// Native application proxy. Python never receives a raw Rust SDK context.
pub struct PythonApplication {
    runtime: Arc<Runtime>,
    source: Arc<Source>,
    policy: cellule_guest::facet_provider::Policy,

    /// Shared-group classes and their configuration admission. Cells and the
    /// application handler that the Registry owns use a proxy without it, so
    /// the Registry never owns itself.
    raft: Option<Arc<cellule::sdk::Registry>>,
}

impl PythonApplication {
    /// Return an explicitly exported constructor tied to this running adapter.
    pub fn facet_provider(self: &Arc<Self>, class: &str) -> Result<crate::FacetProvider> {
        let declaration = self
            .source
            .providers
            .exports
            .get(class)
            .ok_or_else(|| anyhow::anyhow!("class is not exported as a facet"))?
            .clone();
        let app = self.clone();
        crate::FacetProvider::guest(
            declaration,
            shared::Backend::Python,
            move |_, identity, policy| {
                let proxy = Arc::new(Self {
                    runtime: app.runtime.clone(),
                    source: app.source.clone(),
                    policy,
                    raft: None,
                });
                Self::cell(proxy, identity, true)
            },
        )
    }

    /// Compose an application for deployment before starting its voters.
    /// The original application and the supplying runtime stay unchanged.
    pub fn with_facet(&self, parent: &str, provider: crate::FacetProvider) -> Result<Arc<Self>> {
        let mut source = (*self.source).clone();
        ensure!(
            source.shared.contains_key(parent),
            "facet import requires a shared parent"
        );
        source.providers.import(
            source.shared_facets.entry(parent.into()).or_default(),
            &source.classes,
            provider,
        )?;
        source.validate_shared()?;
        Ok(Arc::new(Self::new(self.runtime.clone(), source)?))
    }

    pub(crate) fn new(runtime: Arc<Runtime>, source: Source) -> Result<Self> {
        let proxy = Arc::new(Self {
            runtime,
            policy: cellule_guest::facet_provider::Policy::new(
                source.shared_facets.values().flatten(),
                None,
            ),
            source: Arc::new(source),
            raft: None,
        });
        let raft = if proxy.source.shared.is_empty() && !proxy.source.raft_primitives {
            None
        } else {
            let cells = proxy.clone();
            let factory: shared::Factory = Arc::new(move |context, identity| {
                if let Some(provider) = cells.source.providers.imports.get(&identity.class) {
                    return provider.create(context, identity, cells.policy.clone());
                }
                Self::cell(cells.clone(), identity, true)
            });
            let handler = proxy.clone();
            let registry = shared::registry_with_bindings(
                shared::Backend::Python,
                proxy.source.shared_classes()?,
                &proxy.source.rpc_registrations,
                move |context, invocation| handler.clone().invoke(context, invocation),
                factory,
                &proxy.source.container_bindings,
            )?
            .raft_primitives()?;
            Some(Arc::new(registry))
        };
        Ok(Self {
            runtime: proxy.runtime.clone(),
            source: proxy.source.clone(),
            policy: proxy.policy.clone(),
            raft,
        })
    }

    fn cell(
        application: Arc<Self>,
        identity: &CellIdentity,
        shared: bool,
    ) -> Result<Arc<dyn Cell>> {
        ensure!(
            application.source.classes.contains(&identity.class)
                && (application.source.shared.contains_key(&identity.class)
                    || application.source.is_facet(&identity.class))
                    == shared,
            "unknown Python cell class"
        );
        Ok(Arc::new(PythonCell {
            object: application.runtime.id()?,
            application,
            class: identity.class.clone(),
            life: Arc::new(AtomicBool::new(true)),
            shared,
        }))
    }

    /// A live, nonblocking snapshot of native bridge resource accounting.
    /// Does not enter Python or confer invocation authority.
    pub fn bridge_report(&self) -> crate::BridgeReport {
        self.runtime.bridge_report()
    }

    /// Last sampled interpreter state, without acquiring the GIL or blocking.
    /// `None` means startup has not sampled yet or the publisher is busy. Check
    /// the returned age; a blocked Python loop cannot refresh this observation.
    pub fn interpreter_snapshot(&self) -> Option<crate::InterpreterSnapshot> {
        self.runtime.samples.read()
    }

    async fn run(
        self: &Arc<Self>,
        context: Context,
        event: Invocation,
        cell: Option<(u64, String, Life)>,
        mut state: State,
    ) -> Result<Output> {
        if matches!(event, Invocation::Fetch(_)) && state.queue.is_none() {
            let app = self.clone();
            let producer = context.clone();
            return cellule_guest::transport::serve(&context, move |session| async move {
                state.transport = session;
                app.run_inner(producer, event, cell, state).await
            })
            .await;
        }
        self.run_inner(context, event, cell, state).await
    }

    async fn run_inner(
        &self,
        context: Context,
        event: Invocation,
        cell: Option<(u64, String, Life)>,
        state: State,
    ) -> Result<Output> {
        let mut state = state;
        state.facets.policy = self.policy.clone();
        state.facet_alarms = context.facet().is_some()
            && self
                .source
                .supports(cell.as_ref().map(|cell| cell.1.as_str()), "alarm");
        state.containers = self.source.containers.session();
        state.container_bindings = self.source.container_bindings.sessions();
        let _permit =
            self.runtime
                .permits
                .clone()
                .try_acquire_owned()
                .map_err(|error| match error {
                    tokio::sync::TryAcquireError::NoPermits => {
                        anyhow::Error::new(cellule::sdk::ApplicationOverloaded)
                    }
                    tokio::sync::TryAcquireError::Closed => {
                        anyhow::anyhow!("Python runtime admission is closed")
                    }
                })?;
        let mut body = Vec::new();
        let mut rpc_prepared = None;
        let (kind, payload) = if let Some(batch) = &state.queue {
            (
                "queue",
                json!({"queue":batch.queue(),"messages":batch.messages().iter().map(|message|Ok(json!({"id":message.id,"attempts":message.attempts,"timestamp_ms":message.timestamp_ms,"body":values::queue_body(&message.body)?}))).collect::<Result<Vec<_>>>()?}),
            )
        } else {
            match event {
                Invocation::CellRpc { method, args } if context.facet().is_some() => {
                    ("facet_rpc", cellule_guest::facets::rpc_event(method, args)?)
                }
                Invocation::CellRpc { method, args } => {
                    let class = &context
                        .identity()
                        .ok_or_else(|| anyhow::anyhow!("cell RPC requires a cell identity"))?
                        .class;
                    if let Some(refusal) = self
                        .source
                        .rpc
                        .refusal_in_context(&context, class, &method, &args)?
                    {
                        return Ok(Output::Rpc(refusal));
                    }
                    let contract = self
                        .source
                        .rpc
                        .provider(class, &method)
                        .ok_or_else(|| anyhow::anyhow!("undeclared Python RPC method"))?;
                    let mut prepared = Prepared::from_context(&context, contract, &method, &args)?;
                    body = prepared.take_request();
                    rpc_prepared = Some(prepared);
                    ("rpc", json!({"method":method}))
                }
                Invocation::Fetch(request) => {
                    let (metadata, bytes) =
                        values::request(&context, request, self.runtime.options.max_body_bytes)
                            .await?;
                    body = bytes;
                    ("fetch", metadata)
                }
                Invocation::Alarm { scheduled_ms } => {
                    ("alarm", json!({"scheduled_ms":scheduled_ms}))
                }
                Invocation::Scheduled(ref scheduled) => (
                    "scheduled",
                    json!({"scheduled_ms":scheduled.scheduled_ms,"cron":scheduled.cron}),
                ),
                event => cellule_guest::transport::invocation(
                    event,
                    self.runtime.options.max_body_bytes,
                )?,
            }
        };
        let identity = context
            .identity()
            .map(|id| json!({"name":id.name,"class":id.class,"scope":id.scope,"epoch":id.epoch}));
        let (object, class, owner) = cell
            .map(|(object, class, life)| (Some(object), Some(class), life))
            .unwrap_or((None, None, Arc::new(AtomicBool::new(true))));
        ensure!(
            self.source.supports(class.as_deref(), kind),
            "undeclared Python event {kind}"
        );
        let active = Arc::new(InvocationState::new());
        let _lifetime = Lifetime(active.clone(), self.runtime.clone());
        let (sender, mut receive) = runtime::channel(self.runtime.options.max_pending_operations);
        let (cancelled, mut cancellation) = tokio::sync::watch::channel(false);
        let invocation = self.runtime.id()?;
        let mut payload = serde_json::to_string(
            &json!({"kind":kind,"event":payload,"object":object,"class":class,"identity":identity,
                "rpc_limits":self.source.rpc.invocation_limits(&context)}),
        )?;
        if let Some(keys) = class
            .as_ref()
            .and_then(|class| self.source.initial_reads.get(class))
            .and_then(|events| events.iter().find(|(event, _)| event.name() == kind))
            .map(|(_, keys)| keys)
            .filter(|keys| !keys.is_empty())
        {
            let body_charge = values::envelope_size(0, body.len())?;
            let maximum = self
                .runtime
                .options
                .max_value_bytes
                .checked_sub(body_charge)
                .ok_or_else(|| anyhow::anyhow!("Python invocation exceeds value budget"))?;
            payload = crate::read_batch::append_initial(&context, payload, keys, maximum)?;
        }
        let charge = if kind == "rpc" {
            payload
                .len()
                .checked_add(body.len())
                .ok_or_else(|| anyhow::anyhow!("RPC invocation size overflow"))?
        } else {
            values::envelope_size(payload.len(), body.len())?
        };
        ensure!(
            charge <= self.runtime.options.max_value_bytes,
            "Python invocation exceeds value budget"
        );
        self.runtime.start(Start {
            queued_at: cellule::asyncrt::instant(),
            id: invocation,
            reservation: self.runtime.budget.reserve(charge)?,
            payload,
            body,
            bridge: InvocationBridge {
                lifecycle: self.runtime.lifecycle(),
                sender,
                active: active.clone(),
                // Keep a sender here so ordinary bridge collection cannot
                // close the cancellation channel ahead of queued completion.
                cancelled: cancelled.clone(),
                completion_enqueued: AtomicBool::new(false),
                owner,
                operations: AtomicUsize::new(0),
                mutation: Arc::new(AtomicBool::new(false)),
                rpc_calls: Arc::default(),
                rpc_budget_source: cellule::sdk::rpc::BudgetSource::capture(&context)?,
                max_operations: self.runtime.options.max_operations,
                max_bytes: self.runtime.options.max_value_bytes,
                raw_rpc: kind == "rpc",
                budget: self.runtime.budget.clone(),
                event_loop: None,
                scope: None,
                clock_origin: cellule::asyncrt::instant(),
            },
        })?;
        let mut stopped = self.runtime.stopped.subscribe();
        let mut pending = FuturesUnordered::new();
        loop {
            ensure!(!*stopped.borrow(), "Python runtime stopped");
            // All futures stay inside this invocation and its original native
            // authority. Poll the mailbox while a nested SDK call awaits I/O.
            let event = cellule::asyncrt::select_biased! { "runtime shutdown revokes authority before queued operations";
                _ = stopped.changed() => anyhow::bail!("Python runtime stopped"),
                _ = cancellation.changed() => anyhow::bail!("Python invocation cancelled"),
                result = pending.next(), if !pending.is_empty() => {
                    let (id, encoded, observation, raw, response_owner) = result.expect("nonempty native operation set");
                    // Bridge reservation precedes release of the native frame.
                    self.runtime.reply(invocation, id, encoded?, observation, raw)?;
                    drop(response_owner);
                    continue;
                },
                event = receive.recv() => event,
            };
            let Some(event) = event else { break };
            ensure!(
                !self.runtime.closed.load(Ordering::Acquire),
                "Python runtime is closed"
            );
            match event {
                Event::Operation {
                    id,
                    name,
                    payload,
                    body,
                    rpc,
                    rpc_budget,
                    mutation,
                    reservation,
                    mut observation,
                } => {
                    if !active.active() {
                        continue;
                    }
                    // Shared cells refuse operations without a shared-group owner, and
                    // a dial whose class cannot handle the session's first (open) event.
                    if state.shared
                        && (shared::refuses_with_bindings(&name, &self.source.container_bindings)
                            || (name == "websocket.connect"
                                && !self.source.supports(class.as_deref(), "websocket_open")))
                    {
                        // Refused before dispatch, so this operation affected nothing.
                        observation.begin();
                        observation.complete(false);
                        let encoded = crate::failure::result(
                            &name,
                            Err(anyhow::Error::new(cellule_guest::failure::SharedRefusal)),
                            self.runtime.options.max_value_bytes,
                        );
                        self.runtime.reply(
                            invocation,
                            id,
                            encoded?,
                            observation,
                            name == "cell.call",
                        )?;
                        continue;
                    }
                    let context = &context;
                    let state = &state;
                    let mut operation = Box::pin(async move {
                        observation.begin();
                        // The reservation is retained by the native future even
                        // if the awaiting Python task has already been cancelled.
                        let _mutation = mutation;
                        let _reservation = reservation;
                        let _rpc = rpc;
                        let mut response_owner = None;
                        let result = match cellule_guest::operations::decode_metadata_with(
                            &name,
                            &payload,
                            |bytes| self.runtime.budget.reserve(bytes),
                        ) {
                            Ok((payload, _control_bytes)) if name == "cell.call" => {
                                operations::call(
                                    context,
                                    &self.source.rpc,
                                    payload,
                                    body,
                                    _rpc.as_ref().map(|call| call.signal()),
                                    rpc_budget,
                                )
                                .await
                                .map(|(value, owner)| {
                                    response_owner = Some(owner);
                                    value
                                })
                            }
                            Ok((payload, _control_bytes)) => {
                                operations::execute(
                                    context,
                                    state,
                                    &name,
                                    payload,
                                    body,
                                    &self.runtime.options,
                                )
                                .await
                            }
                            Err(error) => Err(error),
                        };
                        observation.complete(result.is_ok());
                        let encoded = crate::failure::result(
                            &name,
                            result,
                            self.runtime.options.max_value_bytes,
                        );
                        (
                            id,
                            encoded,
                            observation,
                            name == "cell.call",
                            response_owner,
                        )
                    });
                    // Initiate operations in receive order. Polling once here
                    // establishes FIFO start even for futures awaiting nested
                    // work; subsequent readiness may finish out of order.
                    match std::future::poll_fn(|cx| {
                        std::task::Poll::Ready(operation.as_mut().poll(cx))
                    })
                    .await
                    {
                        std::task::Poll::Ready((id, encoded, observation, raw, response_owner)) => {
                            self.runtime
                                .reply(invocation, id, encoded?, observation, raw)?;
                            drop(response_owner);
                        }
                        std::task::Poll::Pending => pending.push(operation),
                    }
                }
                Event::Complete {
                    queued_at,
                    payload,
                    body,
                    failed,
                    reservation,
                } => {
                    let _reservation = reservation;
                    self.runtime
                        .budget
                        .completion_handoff
                        .observe(queued_at.elapsed());
                    if let Some(prepared) = rpc_prepared.take() {
                        let result = if failed {
                            let failure = match payload.as_str() {
                                "{\"error\":\"InvalidResponse\"}" => {
                                    cellule::sdk::rpc::Failure::new(
                                        cellule::sdk::rpc::Code::InvalidResponse,
                                    )
                                }
                                "{\"error\":\"Overloaded\"}" => cellule::sdk::rpc::Failure::new(
                                    cellule::sdk::rpc::Code::ResourceExhausted,
                                ),
                                _ => cellule_guest::rpc_failure::failure(&payload),
                            };
                            Err(failure)
                        } else {
                            body.ok_or_else(|| {
                                cellule::sdk::rpc::Failure::new(
                                    cellule::sdk::rpc::Code::InvalidResponse,
                                )
                            })
                        };
                        return Ok(Output::Rpc(prepared.finish(result)?));
                    }
                    if failed {
                        if payload == "{\"error\":\"Overloaded\"}" {
                            return Err(cellule::sdk::ApplicationOverloaded.into());
                        }
                        anyhow::bail!("Python handler failed");
                    }
                    let value: Value = serde_json::from_str(&payload).map_err(|_| {
                        anyhow::anyhow!("Python handler completion decoding failed")
                    })?;
                    return if kind == "facet_rpc" {
                        ensure!(body.is_none(), "facet RPC must return JSON");
                        cellule_guest::facets::rpc_output(value)
                    } else if kind == "fetch" {
                        if let Some(output) = state
                            .transport
                            .output(&context, &value)
                            .map_err(|_| anyhow::anyhow!("invalid guest transport response"))?
                        {
                            return Ok(output);
                        }
                        // Serde and HTTP conversion errors may quote malformed
                        // application values. Native ingress formats the full
                        // handler error chain, so replace it at this boundary.
                        values::output(&context, &value, body, self.runtime.options.max_body_bytes)
                            .map(Output::Http)
                            .map_err(|_| anyhow::anyhow!("Python response conversion failed"))
                    } else {
                        ensure!(body.is_none(), "Python event completion has an HTTP body");
                        Ok(Output::Done)
                    };
                }
            }
        }
        anyhow::bail!("Python invocation channel closed before completion")
    }
}

impl Application for PythonApplication {
    fn sandbox_executor(
        &self,
        class: &str,
    ) -> Option<Arc<dyn cellule::sdk::containers::SandboxExecutor>> {
        self.source.sandbox_executors.get(class).cloned()
    }

    fn rpc_catalog(&self) -> Option<&Catalog> {
        Some(&self.source.rpc)
    }

    fn uses_raft_primitives(&self) -> bool {
        self.raft
            .as_deref()
            .is_some_and(Application::uses_raft_primitives)
    }

    fn raft_event_definitions(&self) -> &[cellule::sdk::event_stream::Definition] {
        self.raft
            .as_deref()
            .map_or(&[], Application::raft_event_definitions)
    }

    fn resolve_raft_class(
        &self,
        class: &str,
    ) -> std::result::Result<Arc<cellule::sdk::RaftClass>, cellule::sdk::RegistrationError> {
        match &self.raft {
            Some(registry) => registry.resolve_raft_class(class),
            None if self.supports_cell(class) => Err(
                cellule::sdk::RegistrationError::UnsupportedFactory(class.into()),
            ),
            None => Err(cellule::sdk::RegistrationError::UnknownClass(class.into())),
        }
    }

    fn validate_configuration(
        &self,
        options: &cellule::engine_api::WorkerConfigOptions,
    ) -> Result<()> {
        self.check_configuration(options)?;
        match &self.raft {
            Some(registry) => registry.validate_configuration(options),
            None => Ok(()),
        }
    }

    fn validate_deployment(&self, deployment: &cellule::fleet::LoadedDeployment) -> Result<()> {
        // The Registry admits its own configuration: validating its options
        // first would install a digest without the deployment's services.
        self.check_configuration(&deployment.options)?;
        ensure!(
            deployment.crons.is_empty() || self.source.supports(None, "scheduled"),
            "Python cron declarations require a declared scheduled handler"
        );
        match &self.raft {
            Some(registry) => registry.validate_deployment(deployment),
            None => Ok(()),
        }
    }

    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        if let Invocation::Queue(batch) = invocation {
            return queue::dispatch(batch, move |event| async move {
                self.run(
                    context,
                    Invocation::Alarm { scheduled_ms: 0 },
                    None,
                    State {
                        filesystem: Default::default(),
                        transport: Default::default(),
                        queue: Some(event),
                        scheduled: None,
                        ..Default::default()
                    },
                )
                .await?;
                Ok(())
            });
        }
        let scheduled = if let Invocation::Scheduled(event) = &invocation {
            Some(event.clone())
        } else {
            None
        };
        Box::pin(async move {
            self.run(
                context,
                invocation,
                None,
                State {
                    filesystem: Default::default(),
                    transport: Default::default(),
                    queue: None,
                    scheduled,
                    ..Default::default()
                },
            )
            .await
        })
    }

    fn filesystem_policy(&self, class: &str) -> Option<cellule::sdk::filesystem::Policy> {
        self.source.filesystems.get(class).copied()
    }

    /// Fleet classes only. Provisioning refuses a class that reports both a
    /// Fleet factory and a Raft definition.
    fn supports_cell(&self, class: &str) -> bool {
        self.source.classes.iter().any(|name| name == class)
            && !self.source.shared.contains_key(class)
            && !self.source.is_facet(class)
    }

    fn create_cell(&self, _context: Context, identity: &CellIdentity) -> Result<Arc<dyn Cell>> {
        Self::cell(
            Arc::new(Self {
                runtime: self.runtime.clone(),
                source: self.source.clone(),
                policy: self.policy.clone(),
                raft: None,
            }),
            identity,
            false,
        )
    }
}

impl PythonApplication {
    /// Validate application-level handlers and the classes a deployment names.
    fn check_configuration(
        &self,
        options: &cellule::engine_api::WorkerConfigOptions,
    ) -> Result<()> {
        ensure!(
            options.queue_consumers.is_empty() || self.source.supports(None, "queue"),
            "Python queue consumers require a declared queue handler"
        );
        for class in &options.do_classes {
            ensure!(
                cellule::deploy::is_reserved_class(class)
                    || self.supports_cell(class)
                    || self.source.shared.contains_key(class)
                    || self.sandbox_executor(class).is_some(),
                "Python deployment names an unregistered cell class"
            );
        }
        Ok(())
    }
}

struct PythonCell {
    application: Arc<PythonApplication>,
    object: u64,
    class: String,
    life: Life,
    /// Created by the shared-group Registry; its invocations refuse operations
    /// that have no shared-group owner.
    shared: bool,
}

impl Drop for PythonCell {
    fn drop(&mut self) {
        self.life.store(false, Ordering::Release);
        self.application.runtime.retire();
    }
}

impl Cell for PythonCell {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            self.application
                .run(
                    context,
                    event,
                    Some((self.object, self.class.clone(), self.life.clone())),
                    State {
                        filesystem: Default::default(),
                        transport: Default::default(),
                        queue: None,
                        scheduled: None,
                        shared: self.shared,
                        ..Default::default()
                    },
                )
                .await
        })
    }
}

#[cfg(test)]
#[path = "application_tests.rs"]
mod tests;
