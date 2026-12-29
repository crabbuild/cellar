// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Translate native application calls into bounded engine messages, then execute
//! each requested SDK operation inside the original native invocation.
#[cfg(test)]
#[path = "application_tests.rs"]
mod tests;

use crate::runtime::{Event, Life, Runtime, Start};
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::{
    queue,
    rpc::{Catalog, Contract, Prepared},
    Application, Cell, CellIdentity, Context, HandlerFuture, Invocation, Output,
};
use cellule_guest::{
    operations::{self, State},
    shared::{self, RpcRegistration, SharedCell},
    values,
};
use futures_util::{stream::FuturesUnordered, Future, StreamExt};
use serde_json::{json, Value};
use std::{
    collections::HashSet,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

/// Handler registrations validated before the Rust host admits any work.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum EventKind {
    Fetch,
    /// Stateless Worker entrypoint RPC through native service/loopback routes.
    #[serde(rename = "worker_rpc")]
    WorkerRpc,
    /// Native cell RPC, with structured arguments and results.
    #[serde(rename = "cell_rpc")]
    CellRpc,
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
            Self::WorkerRpc => "worker_rpc",
            Self::CellRpc => "cell_rpc",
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

/// JavaScript source and handler registrations checked before host admission.
///
/// Use [`Source::new`] for an embedded bundle. With the `node` feature,
/// `Source::module` describes registrations for an external Node module.
#[derive(Clone)]
pub struct Source {
    pub(crate) workers_lifetimes: bool,
    workers_http_streams: bool,
    sandbox_executors:
        std::collections::BTreeMap<String, Arc<dyn cellule::sdk::containers::SandboxExecutor>>,
    containers: cellule_guest::containers::Adapter,
    container_bindings: cellule_guest::containers::Bindings,
    pub(crate) code: String,
    pub(crate) filename: String,
    pub(crate) classes: Vec<String>,
    pub(crate) filesystems: std::collections::BTreeMap<String, cellule::sdk::filesystem::Policy>,
    pub(crate) events: Vec<EventKind>,
    pub(crate) cell_events: std::collections::BTreeMap<String, Vec<EventKind>>,
    pub(crate) rpc: Catalog,
    /// Typed RPC registrations in call order, replayed into the shared-group
    /// Registry so that both catalogs hold the same contracts.
    rpc_registrations: Vec<RpcRegistration>,
    pub(crate) shared: std::collections::BTreeMap<String, SharedCell>,
    #[cfg(feature = "embed")]
    pub(crate) dynamic_events: Vec<EventKind>,
    pub(crate) restricted_facet: bool,
    pub(crate) approved: Option<cellule_guest::facets::Approved>,
    shared_sse: std::collections::BTreeSet<String>,
    /// Facet classes each shared parent may open, in declaration order.
    pub(crate) shared_facets: std::collections::BTreeMap<String, Vec<shared::FacetClass>>,
    providers: cellule_guest::facet_provider::Bindings,
    raft_primitives: bool,
}

impl Source {
    /// Registrations for an external Node module. `NodeOptions::entry` selects
    /// the actual module; its exports are validated before host admission.
    #[cfg(feature = "node")]
    pub fn module() -> Self {
        Self::new("external Node module", "node")
    }

    /// `code` must define `CelluleApp`, as emitted by the Cellule npm build tool.
    pub fn new(code: impl Into<String>, filename: impl Into<String>) -> Self {
        Self {
            workers_lifetimes: false,
            workers_http_streams: false,
            sandbox_executors: Default::default(),
            containers: Default::default(),
            container_bindings: Default::default(),
            code: code.into(),
            filename: filename.into(),
            classes: Vec::new(),
            filesystems: Default::default(),
            events: Vec::new(),
            cell_events: Default::default(),
            rpc: Catalog::new(),
            rpc_registrations: Vec::new(),
            shared: Default::default(),
            #[cfg(feature = "embed")]
            dynamic_events: Vec::new(),
            restricted_facet: false,
            approved: None,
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

    /// Register a cell class with a fetch handler. Use [`Self::cell_events`]
    /// when the class also handles alarms or other supported events.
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

    /// Declare a service without requiring an HTTP handler. The native catalog
    /// validates requests before the lazy JavaScript business constructor runs.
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

    /// Include a consumer contract without declaring a provider class.
    pub fn rpc_contract(mut self, contract: Arc<Contract>) -> Result<Self> {
        self.rpc.add_contract(contract.clone())?;
        self.rpc_registrations
            .push(RpcRegistration::Contract(contract));
        Ok(self)
    }

    /// Serve a registered class from a shared-group Raft namespace. Register
    /// its events first: they select the class's fetch, callback and WebSocket
    /// commands. A source with shared classes declares no Fleet classes, and
    /// the Workers profile, sandboxes and containers are unavailable to it.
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
                        // A shared class declares each operation in advance;
                        // untyped cell RPC dispatches any method name.
                        EventKind::FacetRpc
                        | EventKind::CellRpc
                        | EventKind::WorkerRpc
                        | EventKind::Queue
                        | EventKind::Scheduled => anyhow::bail!(
                            "shared cell {name} cannot register {} handlers",
                            event.name()
                        ),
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
        // Both lifetimes drive work through `wait_until`, which a shared
        // command refuses outside Workflow turns.
        ensure!(
            (self.shared.is_empty() && self.providers.exports.is_empty())
                || (!self.workers_lifetimes && !self.workers_http_streams),
            "the Workers profile is unavailable to shared-group cells"
        );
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
            if facet.dynamic {
                ensure!(
                    !self.classes.contains(&facet.class),
                    "dynamic class name already registered"
                );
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
            shared::definition(&class, shared::Backend::JavaScriptV8)?;
        }
        Ok(())
    }

    /// Set application-level handlers, such as ingress fetches or queue batches.
    /// Registrations describe exports; deployment configuration supplies bindings.
    pub fn events(mut self, events: impl IntoIterator<Item = EventKind>) -> Self {
        self.events = events.into_iter().collect();
        self
    }

    /// Register a named cell class and its supported handlers.
    /// Duplicate class or event registrations fail during runtime startup.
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

    /// Enable native-owned Workers event/background lifetimes. This selects
    /// lifetime semantics only, not a complete Workers API compatibility profile.
    pub fn workers_lifetimes(mut self) -> Self {
        self.workers_lifetimes = true;
        self
    }

    /// Opt in to pull-based incoming Workers HTTP bodies. Requires the Node
    /// web runtime; ordinary SDK request buffering retains its existing limit.
    /// Each read retains native invocation authority and the body-size bound.
    #[cfg(feature = "node")]
    pub fn workers_http_streams(mut self) -> Self {
        self.workers_lifetimes = true;
        self.workers_http_streams = true;
        self
    }

    pub(crate) fn descriptor(&self) -> Value {
        let mut descriptor = json!({
            "workers_lifetimes": self.workers_lifetimes,
            "workers_http_streams": self.workers_http_streams,
            "events": self.events,
            "cells": self.cell_events
        });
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
        descriptor
    }

    fn supports(&self, class: Option<&str>, kind: &str) -> bool {
        if kind == "rpc" {
            return class.is_some_and(|class| self.rpc.classes().any(|name| name == class));
        }
        let events = match class {
            Some(class) => self.cell_events.get(class),
            None => Some(&self.events),
        };
        events.is_some_and(|events| events.iter().any(|event| event.name() == kind))
    }

    pub(crate) fn validate(&self) -> Result<()> {
        self.container_bindings
            .validate(self.containers.provider())?;
        ensure!(
            !self.code.is_empty() && !self.filename.is_empty(),
            "JavaScript source and filename must be supplied"
        );
        ensure!(
            !self.code.as_bytes().contains(&0) && !self.filename.as_bytes().contains(&0),
            "JavaScript source and filename must not contain NUL bytes"
        );
        for events in std::iter::once(&self.events).chain(self.cell_events.values()) {
            let unique: HashSet<_> = events.iter().collect();
            ensure!(
                unique.len() == events.len(),
                "duplicate JavaScript event registration"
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
                "duplicate or empty JavaScript class"
            );
        }
        self.validate_shared()
    }
}

/// Native application proxy. JavaScript never receives a raw Rust SDK context.
pub struct JavaScriptApplication {
    pub(crate) runtime: Arc<Runtime>,
    source: Arc<Source>,
    policy: cellule_guest::facet_provider::Policy,
    backend: shared::Backend,

    rpc_sessions: Arc<crate::rpc_sessions::Registry>,
    /// Shared-group classes and their configuration admission. Cells and the
    /// application handler that the Registry owns use a proxy without it, so
    /// the Registry never owns itself.
    raft: Option<Arc<cellule::sdk::Registry>>,
}

impl JavaScriptApplication {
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
        crate::FacetProvider::guest(declaration, self.backend, move |_, identity, policy| {
            let proxy = Arc::new(Self {
                runtime: app.runtime.clone(),
                source: app.source.clone(),
                policy,
                backend: app.backend,
                rpc_sessions: app.rpc_sessions.clone(),
                raft: None,
            });
            Self::cell(proxy, identity, true)
        })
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
        Ok(Arc::new(Self::new(
            self.runtime.clone(),
            source,
            self.backend,
        )?))
    }

    pub(crate) fn new(
        runtime: Arc<Runtime>,
        source: Source,
        backend: shared::Backend,
    ) -> Result<Self> {
        ensure!(
            source.approved.is_none() || backend == shared::Backend::JavaScriptV8,
            "dynamic facets require the embedded V8 backend"
        );
        let proxy = Arc::new(Self {
            runtime,
            backend,
            policy: cellule_guest::facet_provider::Policy::new(
                source.shared_facets.values().flatten(),
                source.approved.clone(),
            ),
            source: Arc::new(source),
            rpc_sessions: Default::default(),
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

                #[cfg(feature = "embed")]
                if identity.class == cellule_guest::facets::DYNAMIC_CLASS {
                    if let Some(approved) = &cells.source.approved {
                        return crate::dynamic::DynamicCell::create(
                            context,
                            cells.runtime.clone(),
                            approved,
                            cells.source.dynamic_events.clone(),
                        );
                    }
                }
                Self::cell(cells.clone(), identity, true)
            });
            let handler = proxy.clone();
            let registry = shared::registry_with_bindings(
                backend,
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
            backend,
            rpc_sessions: proxy.rpc_sessions.clone(),
            raft,
        })
    }

    pub(crate) fn cell(
        application: Arc<Self>,
        identity: &CellIdentity,
        shared: bool,
    ) -> Result<Arc<dyn Cell>> {
        ensure!(
            application.source.classes.contains(&identity.class)
                && (application.source.shared.contains_key(&identity.class)
                    || application.source.is_facet(&identity.class))
                    == shared,
            "unknown JavaScript cell class"
        );
        Ok(Arc::new(JavaScriptCell {
            object: application.runtime.id()?,
            application,
            class: identity.class.clone(),
            life: Arc::new(AtomicBool::new(true)),
            shared,
        }))
    }

    /// Completes when the engine stops. Pass this to `Host::run_until` so a
    /// runtime failure also drains the native node before bootstrap returns.
    pub async fn stopped(&self) {
        let mut stopped = self.runtime.stopped.subscribe();
        while !*stopped.borrow_and_update() {
            if stopped.changed().await.is_err() {
                break;
            }
        }
    }

    /// Observe native invocation and payload reservations. A stopped engine
    /// can still have native work retiring; check cleanup after callers and
    /// the host have joined, rather than interpreting `stopped` as a drain.
    pub fn bridge_usage(&self) -> crate::BridgeUsage {
        self.runtime.usage()
    }

    async fn run(
        self: &Arc<Self>,
        context: Context,
        event: Invocation,
        cell: Option<(u64, String, Life)>,
        mut state: State,
    ) -> Result<Output> {
        if context.facet().is_none()
            && matches!(&event, Invocation::CellRpc { method, .. } if method == crate::rpc_sessions::METHOD)
        {
            let Invocation::CellRpc { args, .. } = event else {
                anyhow::bail!("invalid delegate event")
            };
            ensure!(
                self.source.workers_lifetimes,
                "Workers result sessions are not enabled"
            );
            let object = cell
                .as_ref()
                .map(|cell| cell.0)
                .context("delegate requires an activation")?;
            ensure!(
                self.source
                    .supports(cell.as_ref().map(|cell| cell.1.as_str()), "cell_rpc"),
                "delegate requires a declared cell RPC handler"
            );
            return self
                .rpc_sessions
                .dispatch(&context, object, args, &self.runtime)
                .await
                .map(Output::Rpc);
        }
        // A streaming producer and its pending SDK operations all belong to
        // this invocation. Share its context instead of copying the cell
        // identity and every binding table handle at each dispatch.
        let context = Arc::new(context);
        let retained = self.source.workers_lifetimes
            && !matches!(&event, Invocation::CellRpc { .. }
            if context.identity().is_some_and(|identity| self.source.rpc.classes().any(|class| class == identity.class)));
        state.workers_lifetimes = retained;
        if matches!(event, Invocation::Fetch(_)) && state.queue.is_none() {
            let app = self.clone();
            let producer = context.clone();
            let make = move |session| async move {
                state.transport = session;
                app.run_inner(producer, event, cell, state, None).await
            };
            return if retained {
                cellule_guest::transport::serve_retained(&context, make).await
            } else {
                cellule_guest::transport::serve(&context, make).await
            };
        }
        if retained {
            let app = self.clone();
            let producer = context.clone();
            return crate::lifetime::serve(&context, move |reply| async move {
                app.run_inner(producer, event, cell, state, Some(reply))
                    .await
            })
            .await;
        }
        self.run_inner(context, event, cell, state, None).await
    }

    async fn run_inner(
        &self,
        context: Arc<Context>,
        event: Invocation,
        cell: Option<(u64, String, Life)>,
        state: State,
        reply: Option<crate::lifetime::Reply>,
    ) -> Result<Output> {
        let mut state = state;
        state.facets.policy = self.policy.clone();
        state.facet_alarms = context.facet().is_some()
            && self
                .source
                .supports(cell.as_ref().map(|cell| cell.1.as_str()), "alarm");
        state.containers = self.source.containers.session();
        state.container_bindings = self.source.container_bindings.sessions();
        let state = Arc::new(state);
        let callbacks = Arc::new(crate::callbacks::Callbacks::default());
        let _permit = self.runtime.admit_invocation()?;

        let mut body = None;
        let mut rpc_prepared = None;
        let (kind, payload) = if let Some(batch) = &state.queue {
            (
                "queue",
                json!({
                    "queue": batch.queue(),
                    "messages": batch.messages().iter().map(|message| {
                        Ok(json!({
                            "id": message.id,
                            "attempts": message.attempts,
                            "timestamp_ms": message.timestamp_ms,
                            "body": values::queue_body(&message.body)?
                        }))
                    }).collect::<Result<Vec<_>>>()?
                }),
            )
        } else {
            match event {
                Invocation::CellRpc { method, args } if context.facet().is_some() => {
                    ("facet_rpc", cellule_guest::facets::rpc_event(method, args)?)
                }
                Invocation::CellRpc { method, args }
                    if context.identity().is_some_and(|identity| {
                        !self
                            .source
                            .rpc
                            .classes()
                            .any(|class| class == identity.class)
                    }) =>
                {
                    (
                        "cell_rpc",
                        cellule_guest::workers::rpc::request(
                            method,
                            args,
                            self.runtime.options.max_body_bytes,
                        )?,
                    )
                }
                Invocation::CellRpc { method, args } => {
                    let identity = context
                        .identity()
                        .ok_or_else(|| anyhow::anyhow!("cell RPC requires a cell identity"))?;
                    if let Some(refusal) = self.source.rpc.refusal_in_context(
                        &context,
                        &identity.class,
                        &method,
                        &args,
                    )? {
                        return Ok(Output::Rpc(refusal));
                    }
                    let contract = self
                        .source
                        .rpc
                        .provider(&identity.class, &method)
                        .ok_or_else(|| anyhow::anyhow!("undeclared JavaScript RPC method"))?;
                    let mut prepared = Prepared::from_context(&context, contract, &method, &args)?;
                    body = Some(prepared.take_request());
                    rpc_prepared = Some(prepared);
                    ("rpc", json!({"method":method}))
                }
                Invocation::Fetch(mut request) => {
                    let entrypoint = request.entrypoint.take();
                    let mut frame = if self.source.workers_http_streams
                        && !matches!(request.method.as_str(), "GET" | "HEAD")
                    {
                        state.transport.request(&context, request)?
                    } else {
                        values::request(&context, request, self.runtime.options.max_body_bytes)
                            .await?
                    };
                    if let Some(entrypoint) = entrypoint {
                        frame["entrypoint"] = json!({"name":entrypoint.name, "props": cellule_guest::workers::service::props(&entrypoint.props, self.runtime.options.max_body_bytes)?});
                    }
                    ("fetch", frame)
                }
                Invocation::Rpc {
                    entrypoint,
                    operation,
                    props,
                } => (
                    "worker_rpc",
                    cellule_guest::workers::service::request(
                        entrypoint,
                        operation,
                        props,
                        self.runtime.options.max_body_bytes,
                    )?,
                ),
                Invocation::Alarm { scheduled_ms } => {
                    ("alarm", json!({"scheduled_ms": scheduled_ms}))
                }
                Invocation::Scheduled(ref scheduled) => (
                    "scheduled",
                    json!({
                        "scheduled_ms": scheduled.scheduled_ms,
                        "cron": scheduled.cron
                    }),
                ),
                event => cellule_guest::transport::invocation(
                    event,
                    self.runtime.options.max_body_bytes,
                )?,
            }
        };

        let (object, class, owner) = cell
            .map(|(object, class, life)| (Some(object), Some(class), life))
            .unwrap_or((None, None, Arc::new(AtomicBool::new(true))));
        let rpc_session = Arc::new(crate::rpc_sessions::Session::new(
            self.rpc_sessions.clone(),
            &context,
            object,
            owner.clone(),
            self.runtime.options.clone(),
        )?);
        ensure!(
            self.source.supports(class.as_deref(), kind),
            "undeclared JavaScript event {kind}"
        );

        // Invocation authority and activation ownership have separate lifetimes.
        // Dropping this future revokes `active`; dropping the cell revokes `owner`.
        let active = Arc::new(AtomicBool::new(true));
        let _lifetime = Lifetime(&self.runtime, active.clone());
        // A completion must fit even when every operation slot is occupied.
        let (sender, mut receive) =
            tokio::sync::mpsc::channel(self.runtime.options.max_pending_operations + 1);
        let invocation = self.runtime.id()?;
        let payload = crate::runtime::Frame::encode(
            kind,
            payload,
            object,
            class.as_deref(),
            context.identity(),
            self.source.rpc.invocation_limits(&context),
        )?;
        let charge = crate::runtime::value_size(payload.encoded(), body.as_deref())?;
        ensure!(
            charge <= self.runtime.options.max_value_bytes,
            "JavaScript invocation exceeds value budget"
        );
        self.runtime.start(Start {
            _completion: Default::default(),
            budget_source: Some(cellule::sdk::rpc::BudgetSource::capture(&context)?),
            id: invocation,
            _bytes: self.runtime.reserve(charge)?,
            payload,
            body,
            sender,
            active: active.clone(),
            owner: owner.clone(),
        })?;

        let mut stopped = self.runtime.stopped.subscribe();
        // Most operations complete on their initial poll. Allocate a
        // readiness queue only for invocations that actually suspend.
        let mut pending: Option<FuturesUnordered<_>> = None;
        let mut published = false;
        loop {
            ensure!(!*stopped.borrow(), "JavaScript runtime stopped");
            // All futures stay inside this invocation and its original native
            // authority. Poll the mailbox while a nested SDK call awaits I/O.
            let event = cellule::asyncrt::select_biased! { "runtime shutdown revokes authority before queued operations";
                _ = stopped.changed() => anyhow::bail!("JavaScript runtime stopped"),
                result = async { pending.as_mut().expect("pending operations").next().await }, if pending.as_ref().is_some_and(|ops| !ops.is_empty()) => {
                    let (id, encoded, synchronous, response_owner, wrote) = result.expect("nonempty native operation set");
                    // Bridge reservation precedes release of the native frame.
                    self.runtime.respond_parts(invocation, id, encoded?, synchronous, wrote)?;
                    drop(response_owner);
                    continue;
                },
                event = receive.recv() => event,
            };
            let Some(event) = event else { break };
            ensure!(
                !self.runtime.closed.load(Ordering::Acquire),
                "JavaScript runtime is closed"
            );
            match event {
                // Shared cells refuse operations without a shared-group owner, and a
                // dial whose class cannot handle the session's first (open) event.
                Event::Operation {
                    id,
                    name,
                    synchronous,
                    ..
                } if (self.source.restricted_facet
                    && !matches!(
                        name.as_str(),
                        "storage.read"
                            | "storage.apply"
                            | "storage.sql"
                            | "alarm.get"
                            | "clock.now"
                    ))
                    || state.shared
                        && (shared::refuses_with_bindings(
                            &name,
                            &self.source.container_bindings,
                        ) || (name == "websocket.connect"
                            && !self.source.supports(class.as_deref(), "websocket_open"))) =>
                {
                    // Refused before dispatch, so this operation affected nothing.
                    self.runtime.respond(
                        invocation,
                        id,
                        cellule_guest::failure::result(
                            &name,
                            Err(anyhow::Error::new(cellule_guest::failure::SharedRefusal)),
                            self.runtime.options.max_value_bytes,
                        )?,
                        synchronous,
                    )?;
                }
                Event::Operation {
                    id,
                    name,
                    payload,
                    callback_scope,
                    blocking,
                    synchronous,
                    body,
                    signal: _,
                    budget: _,
                    _bytes,
                } if name == "workers.lifetime.response" => {
                    let result = (|| -> Result<Value> {
                        ensure!(
                            self.source.workers_lifetimes
                                && kind != "rpc"
                                && body.is_none()
                                && !published
                                && !blocking
                                && callback_scope.is_none(),
                            cellule_guest::failure::Validation
                        );
                        let input: Value = serde_json::from_str(&payload)
                            .context(cellule_guest::failure::Validation)?;
                        ensure!(
                            input.as_object().is_some_and(|value| value.len() == 2),
                            cellule_guest::failure::Validation
                        );
                        let encoded = input["value"]
                            .as_str()
                            .context(cellule_guest::failure::Validation)?;
                        let value: Value = serde_json::from_str(encoded)
                            .context(cellule_guest::failure::Validation)?;
                        let failed = input["failed"]
                            .as_bool()
                            .context(cellule_guest::failure::Validation)?;
                        let output = if failed {
                            Err(anyhow::anyhow!("JavaScript handler failed"))
                        } else {
                            self.output(&context, kind, &state, &rpc_session, value)
                        };
                        rpc_session.discard_unpublished();
                        if let Some(reply) = &reply {
                            crate::lifetime::publish(reply, output);
                        } else {
                            state.transport.publish(output)?;
                        }
                        published = true;
                        Ok(Value::Null)
                    })();
                    self.runtime.respond(
                        invocation,
                        id,
                        cellule_guest::failure::result(
                            &name,
                            result,
                            self.runtime.options.max_value_bytes,
                        )?,
                        synchronous,
                    )?;
                }
                event if matches!(&event, Event::Operation { name, .. } if name == "workers.callback.start_sync") =>
                {
                    crate::callbacks::Pump {
                        runtime: &self.runtime,
                        context: &context,
                        state: &state,
                        callbacks: &callbacks,
                        receive: &mut receive,
                        active: &active,
                        owner: &owner,
                        invocation,
                    }
                    .serve(event)?;
                }
                Event::Operation {
                    id,
                    name,
                    payload,
                    callback_scope,
                    blocking: _,
                    synchronous,
                    body,
                    signal,
                    budget,
                    _bytes,
                } => {
                    if !active.load(Ordering::Acquire) {
                        continue;
                    }
                    let context = &context;
                    let state = &state;
                    let callbacks = &callbacks;
                    let runtime = &self.runtime;
                    let rpc_session = &rpc_session;
                    let mut operation = Box::pin(async move {
                        // The reservation is retained by the native future even
                        // if the awaiting JavaScript task has already been cancelled.
                        let _bytes = _bytes;
                        let result =
                            match operations::decode_metadata_with(&name, &payload, |bytes| {
                                Ok(runtime
                                    .bytes
                                    .clone()
                                    .try_acquire_many_owned(u32::try_from(bytes)?)?)
                            }) {
                                Ok((mut payload, _control_bytes)) => {
                                    // Automatic discard readers hold an invocation-owned
                                    // process capability. This route has no SQL view and
                                    // is limited to observations of that event's handles.
                                    let event_owned = match &mut payload {
                                        Value::Object(fields)
                                            if crate::callbacks::event_owned_observation(&name)
                                                && fields.get("$event_owned")
                                                    == Some(&Value::Bool(true)) =>
                                        {
                                            fields.remove("$event_owned");
                                            true
                                        }
                                        _ => false,
                                    };
                                    // A parent can be draining an unawaited child
                                    // after its JS callback returned. Completion is
                                    // owned by this invocation and the named child;
                                    // it must not borrow the already closed parent.
                                    let scope = if event_owned
                                        || matches!(
                                            name.as_str(),
                                            "workers.callback.finish"
                                                | "container.release"
                                                | "workers.r2.part_cancel"
                                        ) {
                                        // Releasing an event-owned resource is cleanup,
                                        // and never borrows a callback's storage view.
                                        Ok(None)
                                    } else {
                                        callback_scope
                                            .map(|id| callbacks.scope(context, id))
                                            .transpose()
                                    };
                                    match scope {
                                        Err(error) => Err(error),
                                        // A transaction cannot prove its own commit
                                        // while awaiting an external container effect.
                                        Ok(Some(scope))
                                            if scope.is_transaction()
                                                && matches!(
                                                    name.as_str(),
                                                    "workers.r2.head"
                                                        | "workers.r2.get"
                                                        | "workers.r2.delete"
                                                        | "workers.r2.create"
                                                        | "workers.r2.part"
                                                        | "workers.r2.complete"
                                                        | "workers.r2.abort"
                                                        | "workers.r2.part_begin"
                                                        | "workers.r2.part_write"
                                                        | "workers.r2.part_finish"
                                                        | "workers.container.admit"
                                                        | "workers.container.perform"
                                                        | "container.exec"
                                                        | "container.exec_output"
                                                ) =>
                                        {
                                            Err(anyhow::Error::new(
                                                cellule_guest::failure::Validation,
                                            ))
                                        }
                                        Ok(scope) => {
                                            // CallbackScope::run owns its future. Clone the
                                            // handles only after native admission succeeds.
                                            let scoped_context = context.clone();
                                            let state = state.clone();
                                            let callbacks = callbacks.clone();
                                            let catalog = self.source.rpc.clone();
                                            let rpc_session = rpc_session.clone();
                                            let rpc_enabled = self.source.workers_lifetimes;
                                            let operation_name = name.clone();
                                            let scope_id = id;
                                            let payload_capacity = runtime.clone();
                                            let future = async move {
                                                let options = &payload_capacity.options;
                                                if operation_name == "cell.call" {
                                                    let digest = payload
                                                        .get("contract_digest")
                                                        .and_then(Value::as_str)
                                                        .context("missing RPC contract digest")
                                                        .context(
                                                            cellule_guest::failure::Validation,
                                                        )?;
                                                    let contract = catalog
                                                        .contract(digest)
                                                        .context("unregistered RPC contract")
                                                        .context(
                                                            cellule_guest::failure::Validation,
                                                        )?;
                                                    let bytes = body
                                                        .context(
                                                            "RPC call requires a byte attachment",
                                                        )
                                                        .context(
                                                            cellule_guest::failure::Validation,
                                                        )?;
                                                    let result =
                                                        operations::call_response_bytes_in_budget(
                                                            &scoped_context,
                                                            contract,
                                                            payload,
                                                            bytes,
                                                            signal,
                                                            budget,
                                                        )
                                                        .await?;
                                                    let (bytes, owner) = result.into_parts();
                                                    return Ok((
                                                        Value::Null,
                                                        Some(bytes),
                                                        Some(owner),
                                                    ));
                                                }
                                                ensure!(
                                                    body.is_none(),
                                                    cellule_guest::failure::Validation
                                                );
                                                if operation_name.starts_with("workers.r2.") {
                                                    ensure!(
                                                        rpc_enabled && signal.is_none(),
                                                        cellule_guest::failure::Validation
                                                    );
                                                    let limits = cellule_guest::Limits {
                                                        max_value_bytes: options.max_value_bytes,
                                                        max_body_bytes: options.max_body_bytes,
                                                        max_batch_operations: options
                                                            .max_batch_operations,
                                                    };
                                                    let reserve = |size| {
                                                        let lease = payload_capacity
                                                            .reserve(size)
                                                            .context(
                                                                cellule_guest::failure::Validation,
                                                            )?;
                                                        Ok(Arc::new(lease) as Arc<dyn Send + Sync>)
                                                    };
                                                    let value = state
                                                        .workers
                                                        .r2_with_capacity(
                                                            &scoped_context,
                                                            &operation_name,
                                                            payload,
                                                            &limits,
                                                            &state.transport,
                                                            reserve,
                                                        )
                                                        .await?;
                                                    return Ok((value, None, None));
                                                }
                                                if rpc_enabled
                                                    && callback_scope.is_none()
                                                    && ((operation_name == "workers.rpc"
                                                        && payload.get("service").is_none())
                                                        || operation_name
                                                            .starts_with("workers.rpc."))
                                                {
                                                    rpc_session
                                                        .execute(
                                                            &scoped_context,
                                                            &operation_name,
                                                            payload,
                                                            signal,
                                                        )
                                                        .await
                                                        .map(|value| (value, None, None))
                                                } else if operation_name
                                                    .starts_with("workers.callback.")
                                                {
                                                    callbacks
                                                        .execute(
                                                            &scoped_context,
                                                            &operation_name,
                                                            payload,
                                                            scope_id,
                                                            options.max_batch_operations,
                                                        )
                                                        .await
                                                        .map(|value| (value, None, None))
                                                } else {
                                                    operations::execute_with_signal(
                                                        &scoped_context,
                                                        &state,
                                                        &operation_name,
                                                        payload,
                                                        &cellule_guest::Limits {
                                                            max_value_bytes: options
                                                                .max_value_bytes,
                                                            max_body_bytes: options.max_body_bytes,
                                                            max_batch_operations: options
                                                                .max_batch_operations,
                                                        },
                                                        signal,
                                                    )
                                                    .await
                                                    .map(|value| (value, None, None))
                                                }
                                            };
                                            match scope {
                                            Some(scope)
                                                if !crate::callbacks::event_owned_observation(
                                                    &name,
                                                ) =>
                                            {
                                                scope.run(context, future).await
                                            }
                                            _ => future.await,
                                        }
                                        }
                                    }
                                }
                                Err(error) => Err(error),
                            };
                        let (result, response_owner) = match result {
                            Ok((value, body, owner)) => (Ok((value, body)), owner),
                            Err(error) => (Err(error), None),
                        };
                        // SQLite reports the actual change count, including for
                        // RETURNING statements. SQL text cannot classify writes.
                        let wrote = result.as_ref().is_ok_and(|(value, _)| {
                            name == "storage.apply"
                                || (name == "storage.sql"
                                    && value["written"].as_u64().is_some_and(|n| n > 0))
                        });
                        let encoded = cellule_guest::failure::result_parts(
                            &name,
                            result,
                            runtime.options.max_value_bytes,
                        );
                        (id, encoded, synchronous, response_owner, wrote)
                    });
                    // Initiate operations in receive order. Polling once here
                    // establishes FIFO start even for futures awaiting nested
                    // work; subsequent readiness may finish out of order.
                    match std::future::poll_fn(|cx| {
                        std::task::Poll::Ready(operation.as_mut().poll(cx))
                    })
                    .await
                    {
                        std::task::Poll::Ready((
                            id,
                            encoded,
                            synchronous,
                            response_owner,
                            wrote,
                        )) => {
                            self.runtime.respond_parts(
                                invocation,
                                id,
                                encoded?,
                                synchronous,
                                wrote,
                            )?;
                            drop(response_owner);
                        }
                        std::task::Poll::Pending => pending
                            .get_or_insert_with(FuturesUnordered::new)
                            .push(operation),
                    }
                }
                Event::Complete {
                    payload,
                    body,
                    failed,
                    _bytes,
                } => {
                    let _bytes = _bytes;
                    if let Some(prepared) = rpc_prepared.take() {
                        let result = if failed {
                            Err(cellule_guest::rpc_failure::failure(&payload))
                        } else {
                            body.ok_or_else(|| {
                                cellule::sdk::rpc::Failure::new(
                                    cellule::sdk::rpc::Code::InvalidResponse,
                                )
                            })
                        };
                        return Ok(Output::Rpc(prepared.finish(result)?));
                    }
                    ensure!(!failed, "JavaScript handler failed");
                    let value: Value = serde_json::from_str(&payload).map_err(|_| {
                        anyhow::anyhow!("JavaScript handler completion decoding failed")
                    })?;
                    return if published {
                        Ok(Output::Done)
                    } else {
                        self.output(&context, kind, &state, &rpc_session, value)
                    };
                }
            }
        }
        anyhow::bail!("JavaScript invocation channel closed before completion")
    }

    fn output(
        &self,
        context: &Context,
        kind: &str,
        state: &State,
        rpc_session: &crate::rpc_sessions::Session,
        value: Value,
    ) -> Result<Output> {
        if kind == "fetch" {
            if let Some(output) = state
                .transport
                .output(context, &value)
                .map_err(|_| anyhow::anyhow!("invalid guest transport response"))?
            {
                return Ok(output);
            }
            // Serde and HTTP conversion errors may quote malformed
            // application values. Native ingress formats the full
            // handler error chain, so replace it at this boundary.
            values::output(context, &value, self.runtime.options.max_body_bytes)
                .map(Output::Http)
                .map_err(|_| anyhow::anyhow!("JavaScript response conversion failed"))
        } else if kind == "facet_rpc" {
            cellule_guest::facets::rpc_output(value)
        } else if kind == "worker_rpc" {
            cellule_guest::workers::service::output(value, self.runtime.options.max_body_bytes)
                .map(Output::Bytes)
                .map_err(|_| anyhow::anyhow!("JavaScript Worker RPC response conversion failed"))
        } else if kind == "cell_rpc" {
            rpc_session
                .output(value)
                .map(Output::Rpc)
                .map_err(|_| anyhow::anyhow!("JavaScript RPC response conversion failed"))
        } else {
            Ok(Output::Done)
        }
    }
}

/// Revoke invocation authority on completion, error, or future cancellation.
struct Lifetime<'a>(&'a Runtime, Life);

impl Drop for Lifetime<'_> {
    fn drop(&mut self) {
        self.0.revoke(&self.1);
    }
}

impl Application for JavaScriptApplication {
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
            "JavaScript cron declarations require a declared scheduled handler"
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
                    // Queue state selects the event before this placeholder is read.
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
                backend: self.backend,
                rpc_sessions: self.rpc_sessions.clone(),
                raft: None,
            }),
            identity,
            false,
        )
    }
}

impl JavaScriptApplication {
    /// Validate application-level handlers and the classes a deployment names.
    fn check_configuration(
        &self,
        options: &cellule::engine_api::WorkerConfigOptions,
    ) -> Result<()> {
        ensure!(
            options.queue_consumers.is_empty() || self.source.supports(None, "queue"),
            "JavaScript queue consumers require a declared queue handler"
        );
        for class in &options.do_classes {
            ensure!(
                cellule::deploy::is_reserved_class(class)
                    || self.supports_cell(class)
                    || self.source.shared.contains_key(class)
                    || self.sandbox_executor(class).is_some(),
                "JavaScript deployment names an unregistered cell class"
            );
        }
        Ok(())
    }
}

/// One activation-local object identity, shared across calls until cell retirement.
struct JavaScriptCell {
    application: Arc<JavaScriptApplication>,
    object: u64,
    class: String,
    life: Life,
    /// Created by the shared-group Registry; its invocations refuse operations
    /// that have no shared-group owner.
    shared: bool,
}

impl Drop for JavaScriptCell {
    fn drop(&mut self) {
        self.application.runtime.revoke(&self.life);
    }
}

impl Cell for JavaScriptCell {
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
