// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

#![allow(clippy::disallowed_methods)]
mod ordinary_cell_queue;

use anyhow::Result;
use cellule_javascript::{EventKind, NodeOptions, NodeRuntime, Options, Source};

fn main() -> Result<()> {
    let package = tempfile::tempdir()?;
    let entry = package.path().join("cell_queue.mjs");
    std::fs::write(
        package.path().join("sdk.mjs"),
        include_str!("../../packages/cellule-sdk/index.js"),
    )?;
    std::fs::write(&entry, include_str!("cell_queue.mjs"))?;
    NodeRuntime::run(
        Options::default(),
        NodeOptions::new(entry),
        Source::module().events([EventKind::Fetch]),
        |app| ordinary_cell_queue::run("javascript", app),
    )
}
