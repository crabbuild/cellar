// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Shared-group cell classes for language adapters.
//!
//! An adapter declares each class with [`SharedCell`] and composes one internal
//! [`Registry`] from the declarations. The Registry owns configuration
//! admission, so a language class receives the admitted configuration digest,
//! and with it the route that dialed sessions and lease events use, exactly as
//! a Rust cell does. See `docs/design/multi-raft/cell-groups/language-adapters.md`.
#[cfg(test)]
#[path = "shared_tests.rs"]
mod tests;

use anyhow::{ensure, Result};
use cellar::sdk::{
    crypto::{DigestAlgorithm, DigestStream, HashAlgorithm},
    filesystem, rpc, Cell, CellIdentity, Context, HandlerFuture, Invocation, Output, RaftClass,
    Registry,
};
use std::sync::Arc;

/// A language cell class served by a shared-group Raft namespace.
///
/// The application owns `schema_version` and `schema_digest`; it changes them
/// when its SQL schema or stored formats change. Neither authorizes a
/// migration. `initializer` is SQL that runs once per cell, in a private
/// transaction, before the cell's first command. Its content is its digest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SharedCell {
    pub schema_version: u32,
    pub schema_digest: [u8; 32],
    pub initializer: String,
}

/// The runtime that executes a class. It is part of the namespace's voting
/// identity: V8, Node and Python voters never serve one namespace together.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Backend {
    JavaScriptV8,
    JavaScriptNode,
    Python,
}

impl Backend {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::JavaScriptV8 => "javascript-v8",
            Self::JavaScriptNode => "javascript-node",
            Self::Python => "python",
        }
    }
}

/// The handlers a shared class registered with its adapter.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Events {
    pub fetch: bool,
    pub alarm: bool,
    pub websocket_open: bool,
    pub websocket_message: bool,
    pub websocket_close: bool,
    /// The class provides typed RPC methods from the adapter's catalog.
    pub rpc: bool,
    /// The host admits ingress-owned server-sent event sessions.
    pub sse: bool,
}

impl Events {
    fn websockets(self) -> bool {
        self.websocket_open || self.websocket_message || self.websocket_close
    }
}

/// A child class that a shared parent may open as a facet. The child's
/// database lives inside the parent image; change `schema_digest` whenever
/// the child's SQL schema or stored formats change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FacetClass {
    pub fetch: bool,
    pub rpc: bool,
    pub alarm: bool,
    pub dynamic: bool,
    pub class: String,
    pub schema_digest: [u8; 32],
}

impl FacetClass {
    /// Derive a static child's contract from the owning runtime's registrations.
    pub fn registered(
        class: &str,
        schema_digest: [u8; 32],
        events: impl Iterator<Item = &'static str>,
    ) -> Result<Self> {
        let (fetch, rpc, alarm) = Self::handlers(events)
            .ok_or_else(|| anyhow::anyhow!("invalid registered facet handlers"))?;
        ensure!(schema_digest != [0; 32], "invalid facet schema");
        Ok(Self {
            class: class.into(),
            schema_digest,
            fetch,
            rpc,
            alarm,
            dynamic: false,
        })
    }

    fn handlers(events: impl Iterator<Item = &'static str>) -> Option<(bool, bool, bool)> {
        let mut supplied = (false, false, false);
        for event in events {
            match event {
                "fetch" if !supplied.0 => supplied.0 = true,
                "facet_rpc" if !supplied.1 => supplied.1 = true,
                "alarm" if !supplied.2 => supplied.2 = true,
                _ => return None,
            }
        }
        (supplied.0 || supplied.1).then_some(supplied)
    }

    /// Validate the final registration, including any changes after declaration.
    pub fn matches(&self, events: impl Iterator<Item = &'static str>) -> bool {
        Self::handlers(events) == Some((self.fetch, self.rpc, self.alarm))
    }
}

/// One declared shared class with its registrations.
#[derive(Clone, Copy, Debug)]
pub struct Class<'a> {
    pub name: &'a str,
    pub declaration: &'a SharedCell,
    pub events: Events,
    pub filesystem: Option<filesystem::Policy>,
    /// The facet classes this parent may open, in declaration order.
    pub facets: &'a [FacetClass],
}

/// One typed RPC registration, replayed into the Registry in the adapter's
/// call order so both catalogs hold the same contracts and codec limits.
#[derive(Clone)]
pub enum RpcRegistration {
    Service {
        class: String,
        service: String,
        contract: Arc<rpc::Contract>,
    },
    Contract(Arc<rpc::Contract>),
}

/// Creates a shared class's cell on the leader's SQL owner.
pub type Factory = Arc<dyn Fn(Context, &CellIdentity) -> Result<Arc<dyn Cell>> + Send + Sync>;

// Format markers stay at 1 during internal development; a changed contract is
// a hard cutover to a fresh namespace, never a reinterpreted one.
const CONTRACT: &[u8] = b"cellar-language-shared-class-1";
const INITIALIZER: &[u8] = b"cellar-language-initializer-1";
const FETCH: &[u8] = b"cellar-language-cell-fetch-1";
const FACET: &[u8] = b"cellar-language-facet-1";
pub(crate) const BRIDGE_FORMAT: u32 = 1;

pub(crate) fn sha256(parts: &[&[u8]]) -> [u8; 32] {
    let mut digest = DigestStream::new(DigestAlgorithm::Hash(HashAlgorithm::Sha256));
    for part in parts {
        // Length prefixes keep adjacent fields from sharing a boundary.
        digest.update(&(part.len() as u64).to_be_bytes());
        digest.update(part);
    }
    let mut output = [0; 32];
    output.copy_from_slice(&digest.finish());
    output
}

/// Refuse a declaration that the shared runtime could not serve.
pub fn validate(class: &Class<'_>) -> Result<()> {
    let declaration = class.declaration;
    ensure!(
        declaration.schema_version != 0 && declaration.schema_digest != [0; 32],
        "shared cell {} needs a nonzero schema version and digest",
        class.name
    );
    let events = class.events;
    ensure!(
        events.fetch || events.alarm || events.rpc,
        "shared cell {} needs a fetch, alarm or typed RPC handler",
        class.name
    );
    // Lease work runs the close callback for each lost session and requires it
    // to return; without the handler, a lost row could never be removed.
    ensure!(
        !events.websockets() || events.websocket_close,
        "shared cell {} declares WebSocket events but no websocket_close handler",
        class.name
    );
    ensure!(
        !events.sse || (events.fetch && events.websocket_close),
        "shared cell {} needs fetch and websocket_close for SSE",
        class.name
    );
    for (index, facet) in class.facets.iter().enumerate() {
        ensure!(
            facet.schema_digest != [0; 32]
                && facet.class != class.name
                && (facet.fetch || facet.rpc),
            "shared cell {} declares an invalid facet class {}",
            class.name,
            facet.class
        );
        ensure!(
            !class.facets[..index]
                .iter()
                .any(|other| other.class == facet.class),
            "shared cell {} declares facet class {} twice",
            class.name,
            facet.class
        );
    }
    Ok(())
}

/// Derive a class's Raft definition. The calls follow the order that
/// `RaftClass` enforces: fetch before WebSocket sessions, durable callbacks
/// before the filesystem (which installs them only when absent), and every
/// definition call before the Registry binds the factory.
pub fn definition(class: &Class<'_>, backend: Backend) -> Result<RaftClass> {
    validate(class)?;
    let declaration = class.declaration;
    let contract = sha256(&[
        CONTRACT,
        backend.name().as_bytes(),
        &BRIDGE_FORMAT.to_be_bytes(),
        &declaration.schema_digest,
    ]);
    let sql = declaration.initializer.clone();
    let mut definition = RaftClass::new(class.name, declaration.schema_version, contract)?
        .initializer(
            sha256(&[INITIALIZER, sql.as_bytes()]),
            move |_, transaction| transaction.execute_batch(&sql),
        )?;
    let events = class.events;
    if events.fetch {
        definition = definition.cell_fetch(sha256(&[FETCH]))?;
    }
    if events.alarm || events.websockets() || class.facets.iter().any(|facet| facet.alarm) {
        definition = definition.durable_callbacks()?;
    }
    if events.websockets() {
        definition = definition.cell_websockets()?;
    }
    if events.sse {
        definition = definition.cell_sse()?;
    }
    if let Some(policy) = class.filesystem {
        definition = definition.filesystem(policy)?;
    }
    Ok(definition)
}

/// Compose an adapter's internal Registry. `handler` receives the
/// application-level invocations of Raft Queue consumers and cron; `factory`
/// creates every shared class's cells.
pub fn registry<'a>(
    backend: Backend,
    classes: impl IntoIterator<Item = Class<'a>>,
    rpc: &[RpcRegistration],
    handler: impl Fn(Context, Invocation) -> HandlerFuture<Output> + Send + Sync + 'static,
    factory: Factory,
) -> Result<Registry> {
    registry_with_bindings(backend, classes, rpc, handler, factory, &Default::default())
}

#[doc(hidden)]
pub fn registry_with_bindings<'a>(
    backend: Backend,
    classes: impl IntoIterator<Item = Class<'a>>,
    rpc: &[RpcRegistration],
    handler: impl Fn(Context, Invocation) -> HandlerFuture<Output> + Send + Sync + 'static,
    factory: Factory,
    bindings: &crate::containers::Bindings,
) -> Result<Registry> {
    let mut registry = Registry::new(handler);
    for class in classes {
        let factory = factory.clone();
        let mut definition = bindings.declare_shared(definition(&class, backend)?)?;
        for facet in class.facets {
            // The factory receives the child's identity, whose class is the
            // facet class, so the adapter constructs the child's own handlers.
            let factory = factory.clone();
            let digest = sha256(&[
                FACET,
                backend.name().as_bytes(),
                &BRIDGE_FORMAT.to_be_bytes(),
                facet.class.as_bytes(),
                &facet.schema_digest,
                &[
                    facet.fetch as u8,
                    facet.rpc as u8,
                    facet.alarm as u8,
                    facet.dynamic as u8,
                ],
            ]);
            definition =
                definition.facet_class(&facet.class, digest, move |context, identity| {
                    factory(context, identity)
                })?;
        }
        registry = registry.raft_cell(definition, move |context, identity| {
            factory(context, identity)
        })?;
    }
    for registration in rpc {
        registry = match registration {
            RpcRegistration::Service {
                class,
                service,
                contract,
            } => registry.rpc_service(class, service, contract.clone())?,
            RpcRegistration::Contract(contract) => registry.rpc_contract(contract.clone())?,
        };
    }
    Ok(registry)
}

pub fn refuses_with_bindings(operation: &str, bindings: &crate::containers::Bindings) -> bool {
    refuses(operation) && !(operation.starts_with("container.") && bindings.has_shared_binding())
}

/// Whether a shared cell must refuse a guest operation before any effect.
///
/// The Workers profile needs Fleet lifetimes and `wait_until`. The shared
/// fetch command drains a finite response into its receipt. Waiting for the
/// client to close or upgrading a raw response still needs a live transport.
/// Refusals use [`crate::failure::SharedRefusal`].
pub fn refuses(operation: &str) -> bool {
    operation.starts_with("workers.")
        || operation.starts_with("container.")
        || operation.starts_with("sandbox.")
        || matches!(operation, "response.closed" | "response.upgrade")
}
