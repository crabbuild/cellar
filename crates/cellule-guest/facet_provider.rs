// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Host-owned facet factories that can cross an adapter boundary. A provider
//! carries a constructor and its deployment contract, never a guest handle.

use crate::{
    facets::{Approved, DYNAMIC_CLASS},
    shared::{sha256, Backend, FacetClass, BRIDGE_FORMAT},
};
use anyhow::{ensure, Result};
use cellule::sdk::{
    consensus::CommandFailure, Cell, CellIdentity, Context, HandlerFuture, Invocation, Output,
    RaftClass,
};
use std::{collections::BTreeSet, sync::Arc};

/// Handlers implemented by a native child of a language parent.
#[derive(Clone, Copy, Debug)]
pub struct FacetHandlers {
    pub fetch: bool,
    pub rpc: bool,
    pub alarm: bool,
}

struct NativeFacet {
    handlers: FacetHandlers,
    cell: Arc<dyn Cell>,
}

impl Cell for NativeFacet {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        let allowed = match &event {
            Invocation::Fetch(_) => self.handlers.fetch,
            Invocation::CellRpc { .. } => self.handlers.rpc,
            Invocation::Alarm { .. } => self.handlers.alarm,
            _ => false,
        };
        if !allowed {
            return Box::pin(async { Err(CommandFailure::UnsupportedCapability.into()) });
        }
        self.cell.clone().invoke(context, event)
    }
}

/// Nested calls use the importing deployment's policy, including when the
/// owning runtime also serves unrelated roots.
#[derive(Clone, Default)]
pub struct Policy {
    pub approved: Option<Approved>,
    pub alarm_classes: Arc<BTreeSet<String>>,
}

impl Policy {
    pub fn new<'a>(
        facets: impl Iterator<Item = &'a FacetClass>,
        approved: Option<Approved>,
    ) -> Self {
        Self {
            approved,
            alarm_classes: Arc::new(
                facets
                    .filter(|facet| facet.alarm)
                    .map(|facet| facet.class.clone())
                    .collect(),
            ),
        }
    }
}

type Constructor = dyn Fn(Context, &CellIdentity, Policy) -> Result<Arc<dyn Cell>> + Send + Sync;

/// An explicitly exported child of a running adapter or a native Rust factory.
/// Keep the providing runtime alive until every importing host has stopped.
#[derive(Clone)]
pub struct FacetProvider {
    declaration: FacetClass,
    factory: Arc<Constructor>,
}

impl FacetProvider {
    /// Native RPC handlers receive an array of JSON arguments as
    /// `RpcData::Json` and return one JSON value in the same encoding.
    pub fn native(
        class: &str,
        schema_digest: [u8; 32],
        handlers: FacetHandlers,
        factory: impl Fn(Context, &CellIdentity) -> Result<Arc<dyn Cell>> + Send + Sync + 'static,
    ) -> Result<Self> {
        let declaration = FacetClass {
            class: class.into(),
            schema_digest,
            fetch: handlers.fetch,
            rpc: handlers.rpc,
            alarm: handlers.alarm,
            dynamic: false,
        };
        Self::new(
            declaration,
            "rust",
            Arc::new(move |context, identity, _| {
                Ok(Arc::new(NativeFacet {
                    handlers,
                    cell: factory(context, identity)?,
                }))
            }),
        )
    }

    #[doc(hidden)]
    pub fn guest(
        declaration: FacetClass,
        backend: Backend,
        factory: impl Fn(Context, &CellIdentity, Policy) -> Result<Arc<dyn Cell>>
            + Send
            + Sync
            + 'static,
    ) -> Result<Self> {
        Self::new(declaration, backend.name(), Arc::new(factory))
    }

    fn new(mut declaration: FacetClass, backend: &str, factory: Arc<Constructor>) -> Result<Self> {
        ensure!(
            !declaration.class.is_empty()
                && declaration.class != DYNAMIC_CLASS
                && !declaration.dynamic
                && declaration.schema_digest != [0; 32]
                && (declaration.fetch || declaration.rpc),
            "invalid facet provider"
        );
        declaration.schema_digest = sha256(&[
            b"cellule-imported-facet-1",
            backend.as_bytes(),
            &BRIDGE_FORMAT.to_be_bytes(),
            declaration.class.as_bytes(),
            &declaration.schema_digest,
            &[
                declaration.fetch as u8,
                declaration.rpc as u8,
                declaration.alarm as u8,
            ],
        ]);
        Ok(Self {
            declaration,
            factory,
        })
    }

    #[doc(hidden)]
    pub fn declaration(&self) -> &FacetClass {
        &self.declaration
    }

    #[doc(hidden)]
    pub fn create(
        &self,
        context: Context,
        identity: &CellIdentity,
        policy: Policy,
    ) -> Result<Arc<dyn Cell>> {
        ensure!(
            context.facet().is_some() && identity.class == self.declaration.class,
            "provider requires its registered child context"
        );
        (self.factory)(context, identity, policy)
    }

    /// Bind the complete provider set on a native parent before registering
    /// the parent factory. Enable `RaftClass::durable_callbacks` on the parent
    /// if any provider uses alarms.
    pub fn install(
        mut parent: RaftClass,
        providers: impl IntoIterator<Item = Self>,
    ) -> Result<RaftClass> {
        let providers: Vec<_> = providers.into_iter().collect();
        let policy = Policy::new(providers.iter().map(Self::declaration), None);
        for provider in providers {
            let policy = policy.clone();
            parent = parent.facet_class(
                provider.declaration.class.clone(),
                provider.declaration.schema_digest,
                move |context, identity| provider.create(context, identity, policy.clone()),
            )?;
        }
        Ok(parent)
    }
}

/// The host resolves factories by class, while each parent still gets only
/// the classes explicitly admitted on its own RaftClass.
#[derive(Clone, Default)]
pub struct Bindings {
    pub exports: std::collections::BTreeMap<String, FacetClass>,
    pub imports: std::collections::BTreeMap<String, FacetProvider>,
}

impl Bindings {
    pub fn export(&mut self, child: FacetClass) -> Result<()> {
        ensure!(
            child.class != DYNAMIC_CLASS && !self.exports.contains_key(&child.class),
            "duplicate or reserved facet export"
        );
        self.exports.insert(child.class.clone(), child);
        Ok(())
    }

    pub fn import(
        &mut self,
        parent: &mut Vec<FacetClass>,
        local: &[String],
        provider: FacetProvider,
    ) -> Result<()> {
        let child = provider.declaration();
        ensure!(
            !local.contains(&child.class) && !parent.iter().any(|item| item.class == child.class),
            "duplicate or conflicting facet provider {}",
            child.class
        );
        if let Some(existing) = self.imports.get(&child.class) {
            ensure!(
                Arc::ptr_eq(&existing.factory, &provider.factory),
                "different constructors for imported class {}",
                child.class
            );
        }
        parent.push(child.clone());
        self.imports.insert(child.class.clone(), provider);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn guest(backend: Backend) -> FacetProvider {
        let declaration =
            FacetClass::registered("Ledger", [1; 32], ["facet_rpc"].into_iter()).unwrap();
        FacetProvider::guest(declaration, backend, |_, _, _| {
            anyhow::bail!("unexpected construction")
        })
        .unwrap()
    }

    #[test]
    fn backend_and_handlers_are_part_of_the_deployment() -> Result<()> {
        let digest = |provider| -> Result<_> {
            let parent = RaftClass::new("Parent", 1, [4; 32])?;
            Ok(FacetProvider::install(parent, [provider])?.schema_digest())
        };
        let python = digest(guest(Backend::Python))?;
        let v8 = digest(guest(Backend::JavaScriptV8))?;
        let node = digest(guest(Backend::JavaScriptNode))?;
        assert_ne!(python, v8);
        assert_ne!(v8, node);
        let native = |rpc| {
            FacetProvider::native(
                "Ledger",
                [1; 32],
                FacetHandlers {
                    fetch: true,
                    rpc,
                    alarm: false,
                },
                |_, _| anyhow::bail!("unexpected construction"),
            )
        };
        assert_ne!(digest(native(true)?)?, digest(native(false)?)?);
        Ok(())
    }

    #[test]
    fn provider_reuse_requires_a_distinct_parent_and_the_same_factory() -> Result<()> {
        let mut bindings = Bindings::default();
        let mut first = vec![];
        let provider = guest(Backend::Python);
        bindings.import(&mut first, &[], provider.clone())?;
        assert!(bindings.import(&mut first, &[], provider.clone()).is_err());
        assert!(bindings
            .import(&mut vec![], &[], guest(Backend::Python))
            .is_err());
        bindings.import(&mut vec![], &[], provider)?;
        Ok(())
    }
}
