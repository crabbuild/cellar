// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

#![cfg(any(feature = "embed", feature = "node"))]
#![allow(clippy::disallowed_methods)]
use anyhow::Result;
use cellule_javascript::{EventKind, Options, Source};
use std::path::Path;

#[cfg(feature = "node")]
#[path = "support/joined_node.rs"]
mod joined_node;
#[path = "support/native.rs"]
mod native;
#[path = "../../cellule/tests/support/workerd.rs"]
mod workerd;

fn options() -> Options {
    Options {
        turn_timeout: std::time::Duration::from_secs(10),
        ..Default::default()
    }
}

fn source() -> Result<Source> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tools/qualification/workerd/dist");
    Ok(Source::new(
        std::fs::read_to_string(root.join("embed.js"))?,
        "qualification",
    )
    .workers_lifetimes()
    .events([EventKind::Fetch])
    .cell_events("Counter", [EventKind::CellRpc]))
}

#[cfg(feature = "node")]
#[test]
#[ignore = "requires npm run build in tools/qualification/workerd"]
fn node_matches_workerd() -> Result<()> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tools/qualification/workerd/dist/node.mjs");
    let options = options();
    let mut node = cellule_javascript::NodeOptions::new(path);
    node.heartbeat_timeout = options.turn_timeout;
    joined_node::run(options, node, source()?, |app| {
        workerd::check(app, "node", |_| {})
    })
}

#[cfg(feature = "embed")]
#[test]
#[ignore = "requires npm run build in tools/qualification/workerd"]
fn embedded_matches_workerd() -> Result<()> {
    cellule_javascript::JavaScriptRuntime::run(options(), source()?, |app| {
        workerd::check(app, "v8", |_| {})
    })
}
