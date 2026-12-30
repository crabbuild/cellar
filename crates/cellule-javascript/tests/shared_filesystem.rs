// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

#![cfg(any(feature = "embed", feature = "node"))]
#![allow(clippy::disallowed_methods)]
#![recursion_limit = "256"]

use anyhow::Result;
use cellule::sdk::filesystem::Policy;
use cellule_javascript::{EventKind, JavaScriptApplication, Options, SharedCell, Source};
use std::{sync::Arc, time::Duration};

#[path = "support/native.rs"]
mod native;
#[path = "../../cellule/tests/support/cell_group_rustfs.rs"]
#[allow(dead_code)]
mod rustfs;
#[path = "support/shared_cluster.rs"]
#[allow(dead_code)]
mod shared_cluster;
#[path = "support/shared_filesystem.rs"]
mod shared_filesystem;

const SDK: &str = include_str!("../../../packages/cellule-sdk/index.js");
const APP: &str = include_str!("support/shared-filesystem.js");

#[derive(Clone, Copy)]
enum Backend {
    #[cfg(feature = "embed")]
    V8,
    #[cfg(feature = "node")]
    Node,
}

fn register(source: Source) -> Result<Source> {
    let class = shared_filesystem::CLASS;
    source
        .events([EventKind::Fetch])
        .cell(class)
        .shared_cell(
            class,
            SharedCell {
                schema_version: 1,
                schema_digest: [85; 32],
                initializer: String::new(),
            },
        )?
        .filesystem(class, Policy::default())
}

fn qualify(backend: Backend, real_rustfs: bool) -> Result<()> {
    let case = match backend {
        #[cfg(feature = "embed")]
        Backend::V8 => "v8-filesystem-leader",
        #[cfg(feature = "node")]
        Backend::Node => "node-filesystem-leader",
    };
    let bundle = format!("{}\n{APP}", SDK.replace("export function ", "function "));
    let options = Options {
        turn_timeout: Duration::from_secs(2),
        ..Options::default()
    };
    let host = move |application: Arc<JavaScriptApplication>| {
        let store = real_rustfs
            .then(|| rustfs::store(case, false))
            .transpose()?;
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(8)
            .enable_all()
            .build()?
            .block_on(shared_filesystem::run(
                application,
                store,
                "ContextMismatch",
            ))
    };
    match backend {
        #[cfg(feature = "embed")]
        Backend::V8 => cellule_javascript::JavaScriptRuntime::run(
            options,
            register(Source::new(
                format!("{bundle}\nvar CelluleApp = app;"),
                "shared-filesystem.js",
            ))?,
            host,
        ),
        #[cfg(feature = "node")]
        Backend::Node => {
            let directory = tempfile::tempdir()?;
            let entry = directory.path().join("shared-filesystem.mjs");
            std::fs::write(&entry, format!("{bundle}\nexport default app;\n"))?;
            let mut node = cellule_javascript::NodeOptions::new(entry);
            if let Some(executable) = std::env::var_os("CELLULE_TEST_NODE_EXECUTABLE") {
                node.executable = executable.into();
            }
            cellule_javascript::NodeRuntime::run(options, node, register(Source::module())?, host)
        }
    }
}

#[cfg(feature = "embed")]
#[test]
fn javascript_axum_shared_filesystem_recovers_after_leader_stop() -> Result<()> {
    qualify(Backend::V8, false)
}

#[cfg(feature = "embed")]
#[test]
#[ignore = "requires isolated real RustFS"]
fn rustfs_javascript_axum_shared_filesystem_recovers_after_leader_stop() -> Result<()> {
    qualify(Backend::V8, true)
}

#[cfg(feature = "node")]
#[test]
fn node_axum_shared_filesystem_recovers_after_leader_stop() -> Result<()> {
    qualify(Backend::Node, false)
}

#[cfg(feature = "node")]
#[test]
#[ignore = "requires isolated real RustFS"]
fn rustfs_node_axum_shared_filesystem_recovers_after_leader_stop() -> Result<()> {
    qualify(Backend::Node, true)
}
