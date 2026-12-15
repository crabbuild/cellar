// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A supervisor can select reviewed class source at runtime. Every call gets
//! a separate V8 heap, bridge, deadline watchdog and no inherited bindings.
//! V8 shares the host process, so the digest admission check is mandatory.

use crate::{
    application::Source, runtime::Runtime, EventKind, JavaScriptApplication, JavaScriptRuntime,
};
use anyhow::{ensure, Context as _, Result};
use cellar::sdk::{Cell, Context, HandlerFuture, Invocation, Output};
use cellar_guest::facets::{Approved, DYNAMIC_CLASS};
use std::sync::Arc;

pub(crate) struct DynamicCell {
    code: String,
    parent: Arc<Runtime>,
    events: Vec<EventKind>,
}

impl DynamicCell {
    pub(crate) fn create(
        context: Context,
        parent: Arc<Runtime>,
        approved: &Approved,
        events: Vec<EventKind>,
    ) -> Result<Arc<dyn Cell>> {
        let props = context
            .facet()
            .context("missing dynamic facet context")?
            .props
            .to_json()?;
        let code = approved.check(&props)?.to_owned();
        Ok(Arc::new(Self {
            code,
            parent,
            events,
        }))
    }
}

impl Cell for DynamicCell {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let admission = self.parent.admit_invocation()?;
            let charge = self.parent.reserve(self.code.len())?;
            let mut options = self.parent.options.clone();
            options.max_invocations = 1;
            options.max_objects = 1;
            let mut source = Source::new(
                format!(
                    "var CellarApp = {{ cells: {{ DynamicFacet: ({}\n) }} }};",
                    self.code
                ),
                "dynamic-facet.js",
            )
            .cell_events(DYNAMIC_CLASS, self.events.clone());
            source.restricted_facet = true;

            // Keep the engine on its domain-owned blocking task. SDK calls
            // must stay on the SQL owner under the original child permit.
            // Dropping the invocation disconnects stop, including at startup.
            let (ready, started) = tokio::sync::oneshot::channel::<Arc<JavaScriptApplication>>();
            let (stop, stopped) = std::sync::mpsc::channel::<()>();
            let task = cellar::asyncrt::try_blocking(move || {
                let _reservations = (admission, charge);
                JavaScriptRuntime::run(options, source, |app| {
                    if ready.send(app).is_ok() {
                        let _ = stopped.recv();
                    }
                    Ok(())
                })
            })?;
            let result = async {
                let app = started
                    .await
                    .context("dynamic facet initialization failed")?;
                let identity = context.identity().context("missing facet identity")?;
                let cell = JavaScriptApplication::cell(app, identity, false)?;
                cell.invoke(context, event).await
            }
            .await;
            drop(stop);
            task.await??;
            result
        })
    }
}

impl Source {
    /// Admit runtime-loaded class expressions by SHA-256 of exact UTF-8
    /// source. Register one policy per source. The class must provide the
    /// selected handlers. Only the embedded V8 backend is supported.
    pub fn dynamic_facet(
        mut self,
        parent: &str,
        schema_digest: [u8; 32],
        hashes: impl IntoIterator<Item = [u8; 32]>,
        events: impl IntoIterator<Item = EventKind>,
    ) -> Result<Self> {
        ensure!(
            self.shared.contains_key(parent),
            "dynamic facet requires a shared parent"
        );
        ensure!(
            self.approved.is_none() && schema_digest != [0; 32],
            "invalid dynamic facet declaration"
        );
        let approved = Approved::new(hashes)?;
        let events: Vec<_> = events.into_iter().collect();
        let declaration = cellar_guest::shared::FacetClass {
            class: DYNAMIC_CLASS.into(),
            schema_digest: approved.contract(schema_digest),
            fetch: events.contains(&EventKind::Fetch),
            rpc: events.contains(&EventKind::FacetRpc),
            alarm: events.contains(&EventKind::Alarm),
            dynamic: true,
        };
        ensure!(
            declaration.matches(events.iter().map(|event| event.name()))
                && events.len() <= 3
                && events
                    .iter()
                    .collect::<std::collections::HashSet<_>>()
                    .len()
                    == events.len(),
            "invalid dynamic facet handlers"
        );
        self.dynamic_events = events;
        self.shared_facets
            .entry(parent.into())
            .or_default()
            .push(declaration);
        self.approved = Some(approved);
        Ok(self)
    }
}
