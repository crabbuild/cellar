// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use anyhow::Result;
use cellule::sdk::Host;
use cellule_javascript::{EventKind, JavaScriptRuntime, Options, Source};

fn main() -> Result<()> {
    JavaScriptRuntime::run(
        Options::default(),
        Source::new(include_str!("app.bundle.js"), "app.ts")
            .events([EventKind::Fetch])
            .cell_events("Counter", [EventKind::Fetch])
            .cell_events("OtherCounter", [EventKind::Fetch])
            .cell_events("Cart", [EventKind::Fetch]),
        |application| {
            let stop = application.clone();
            Host::fleet()
                .register("bindings-example", "v1", move || Ok(application.clone()))?
                .run_until(async move { stop.stopped().await })
        },
    )
}
