// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

#![cfg(any(feature = "embed", feature = "node"))]
#![allow(clippy::disallowed_methods)]
#![recursion_limit = "256"]

use anyhow::Result;
use cellule_javascript::{EventKind, JavaScriptApplication, Options, Source};
use std::{sync::Arc, time::Duration};

#[path = "support/native.rs"]
mod native;
#[path = "../../cellule/tests/support/cell_group_rustfs.rs"]
#[allow(dead_code)]
mod rustfs;
#[path = "support/shared_cluster.rs"]
#[allow(dead_code)]
mod shared_cluster;
#[path = "support/shared_named_service.rs"]
mod shared_service;

const APP: &str = include_str!("support/shared-named-service.js");
const SDK: &str = include_str!("../../../packages/cellule-sdk/index.js");

#[derive(Clone, Copy)]
enum Backend {
    #[cfg(feature = "embed")]
    V8,
    #[cfg(feature = "node")]
    Node,
}

fn qualify(backend: Backend, real_rustfs: bool) -> Result<()> {
    let bundle = format!("{}\n{APP}", SDK.replace("export function ", "function "));
    let (case, ingress) = match backend {
        #[cfg(feature = "embed")]
        Backend::V8 => ("v8-named-service-cancel", shared_cluster::Ingress::Native),
        #[cfg(feature = "node")]
        Backend::Node => ("node-named-service-cancel", shared_cluster::Ingress::Axum),
    };
    let options = Options {
        turn_timeout: Duration::from_secs(2),
        ..Options::default()
    };
    let host = move |provider: Arc<JavaScriptApplication>| {
        let store = real_rustfs
            .then(|| rustfs::store(case, false))
            .transpose()?;
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(8)
            .enable_all()
            .build()?
            .block_on(shared_service::run(
                provider,
                shared_service::Guest::JavaScript,
                ingress,
                store,
            ))
    };
    match backend {
        #[cfg(feature = "embed")]
        Backend::V8 => cellule_javascript::JavaScriptRuntime::run(
            options,
            Source::new(bundle, "shared-named-service.js").events([EventKind::Fetch]),
            host,
        ),
        #[cfg(feature = "node")]
        Backend::Node => {
            let directory = tempfile::tempdir()?;
            let entry = directory.path().join("shared-named-service.mjs");
            std::fs::write(&entry, format!("{bundle}\nexport default CelluleApp;\n"))?;
            let mut node = cellule_javascript::NodeOptions::new(entry);
            if let Some(executable) = std::env::var_os("CELLULE_TEST_NODE_EXECUTABLE") {
                node.executable = executable.into();
            }
            cellule_javascript::NodeRuntime::run(
                options,
                node,
                Source::module().events([EventKind::Fetch]),
                host,
            )
        }
    }
}

#[cfg(feature = "embed")]
#[test]
fn javascript_shared_named_service_cancels_after_checkpoint() -> Result<()> {
    qualify(Backend::V8, false)
}

#[cfg(feature = "embed")]
#[test]
#[ignore = "requires isolated real RustFS"]
fn rustfs_javascript_shared_named_service_cancels_after_checkpoint() -> Result<()> {
    qualify(Backend::V8, true)
}

#[cfg(feature = "node")]
#[test]
fn node_axum_shared_named_service_cancels_after_checkpoint() -> Result<()> {
    qualify(Backend::Node, false)
}

#[cfg(feature = "node")]
#[test]
#[ignore = "requires isolated real RustFS"]
fn rustfs_node_axum_shared_named_service_cancels_after_checkpoint() -> Result<()> {
    qualify(Backend::Node, true)
}
