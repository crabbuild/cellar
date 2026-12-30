// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

#![cfg(any(feature = "embed", feature = "node"))]
#![allow(clippy::disallowed_methods)]
#![recursion_limit = "256"]

use anyhow::{Context as _, Result};
use cellule::sdk::{
    consensus::{Durability, RaftImageStorage},
    rpc,
};
use cellule_javascript::{EventKind, JavaScriptApplication, Options, SharedCell, Source};
use std::{path::PathBuf, sync::Arc, time::Duration};

#[path = "support/native.rs"]
mod native;
#[path = "../../cellule/tests/support/cell_group_rustfs.rs"]
#[allow(dead_code)]
mod rustfs;
#[path = "support/shared_cluster.rs"]
mod shared_cluster;
#[path = "support/shared_typed_rpc.rs"]
mod shared_rpc;

#[derive(Clone, Copy, Debug)]
enum Backend {
    #[cfg(feature = "embed")]
    V8,
    #[cfg(feature = "node")]
    Node,
}

const DEPENDENT_QUORUM: (RaftImageStorage, Durability) =
    (RaftImageStorage::Materialized, Durability::Quorum);

fn qualify(
    backend: Backend,
    real_rustfs: bool,
    dependent: Option<(RaftImageStorage, Durability)>,
) -> Result<()> {
    if let Ok(filter) = tracing_subscriber::EnvFilter::try_from_default_env() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_span_events(tracing_subscriber::fmt::format::FmtSpan::CLOSE)
            .with_test_writer()
            .try_init();
    }
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tools/rpc/dist");
    let (class, binding, target, digest, caller_digest, ingress) = match backend {
        #[cfg(feature = "embed")]
        Backend::V8 => (
            "V8Counter",
            "V8",
            "v8",
            [47; 32],
            [51; 32],
            shared_cluster::Ingress::Native,
        ),
        #[cfg(feature = "node")]
        Backend::Node => (
            "NodeCounter",
            "NODE",
            "node",
            [48; 32],
            [52; 32],
            shared_cluster::Ingress::Axum,
        ),
    };
    let registered = |source: Source| -> Result<Source> {
        let source = source
            .events([EventKind::Fetch])
            .cell_rpc(
                class,
                shared_rpc::SERVICE,
                Arc::new(rpc::Contract::from_descriptor(
                    shared_rpc::DESCRIPTOR,
                    rpc::Limits::default(),
                )?),
            )?
            .shared_cell(
                class,
                SharedCell {
                    schema_version: 1,
                    schema_digest: digest,
                    initializer: String::new(),
                },
            )?;
        if dependent.is_some() {
            return source
                .cell_events("RpcCaller", [EventKind::Fetch])
                .shared_cell(
                    "RpcCaller",
                    SharedCell {
                        schema_version: 1,
                        schema_digest: caller_digest,
                        initializer: String::new(),
                    },
                );
        }
        Ok(source)
    };
    let options = Options {
        turn_timeout: Duration::from_secs(2),
        ..Options::default()
    };
    let host = move |application: Arc<JavaScriptApplication>| {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(8)
            .enable_all()
            .build()?;
        if let Some((image, minimum)) = dependent {
            let case = format!("{target}-dependent-typed-rpc-{minimum:?}").to_lowercase();
            let store = real_rustfs
                .then(|| rustfs::store(&case, image == RaftImageStorage::Extents))
                .transpose()?;
            return runtime.block_on(shared_rpc::run_dependent_on(
                application,
                shared_cluster::Deployment {
                    class,
                    binding,
                    vars: vec![],
                    image,
                    minimum,
                    ingress,
                    store,
                },
                target,
            ));
        }
        shared_cluster::qualify(
            &format!("{backend:?} shared typed RPC"),
            |image, minimum| {
                let case = format!("{target}-typed-rpc-{minimum:?}").to_lowercase();
                let store = real_rustfs
                    .then(|| rustfs::store(&case, image == RaftImageStorage::Extents))
                    .transpose()?;
                runtime.block_on(shared_rpc::run(
                    application.clone(),
                    class,
                    binding,
                    target,
                    image,
                    minimum,
                    store,
                ))
            },
        )
    };
    let build = "build the generated RPC fixtures with npm run build --prefix tools/rpc";
    match backend {
        #[cfg(feature = "embed")]
        Backend::V8 => {
            let bundle = std::fs::read_to_string(root.join("app.v8.js")).context(build)?;
            cellule_javascript::JavaScriptRuntime::run(
                options,
                registered(Source::new(bundle, "rpc/v8.ts"))?,
                host,
            )
        }
        #[cfg(feature = "node")]
        Backend::Node => {
            let entry = root.join("node/node.mjs").canonicalize().context(build)?;
            let mut node = cellule_javascript::NodeOptions::new(&entry);
            if let Some(executable) = std::env::var_os("CELLULE_TEST_NODE_EXECUTABLE") {
                node.executable = executable.into();
            }
            cellule_javascript::NodeRuntime::run(options, node, registered(Source::module())?, host)
        }
    }
}

#[cfg(feature = "embed")]
#[test]
fn javascript_shared_typed_rpc_preserves_the_counter_receipt() -> Result<()> {
    qualify(Backend::V8, false, None)
}

#[cfg(feature = "embed")]
#[test]
#[ignore = "requires isolated real RustFS"]
fn rustfs_javascript_shared_typed_rpc_preserves_the_counter_receipt() -> Result<()> {
    qualify(Backend::V8, true, None)
}

#[cfg(feature = "node")]
#[test]
fn node_shared_typed_rpc_preserves_the_counter_receipt() -> Result<()> {
    qualify(Backend::Node, false, None)
}

#[cfg(feature = "node")]
#[test]
#[ignore = "requires isolated real RustFS"]
fn rustfs_node_shared_typed_rpc_preserves_the_counter_receipt() -> Result<()> {
    qualify(Backend::Node, true, None)
}

#[cfg(feature = "embed")]
#[test]
fn javascript_shared_dependent_typed_rpc_preserves_target_receipt() -> Result<()> {
    qualify(Backend::V8, false, Some(DEPENDENT_QUORUM))
}

#[cfg(feature = "embed")]
#[test]
#[ignore = "requires isolated real RustFS"]
fn rustfs_javascript_shared_dependent_typed_rpc_preserves_target_receipt() -> Result<()> {
    qualify(Backend::V8, true, Some(DEPENDENT_QUORUM))
}

#[cfg(feature = "node")]
#[test]
fn node_axum_shared_dependent_typed_rpc_preserves_target_receipt() -> Result<()> {
    qualify(Backend::Node, false, Some(DEPENDENT_QUORUM))
}

#[cfg(feature = "node")]
#[test]
#[ignore = "requires isolated real RustFS"]
fn rustfs_node_axum_shared_dependent_typed_rpc_preserves_target_receipt() -> Result<()> {
    qualify(Backend::Node, true, Some(DEPENDENT_QUORUM))
}

#[cfg(feature = "node")]
#[test]
#[ignore = "focused hosted dependent RPC S3 diagnostic"]
fn node_axum_shared_dependent_typed_rpc_preserves_target_receipt_extents_s3() -> Result<()> {
    qualify(
        Backend::Node,
        false,
        Some((RaftImageStorage::Extents, Durability::S3)),
    )
}

#[cfg(feature = "node")]
#[test]
#[ignore = "requires isolated real RustFS"]
fn rustfs_node_axum_shared_dependent_typed_rpc_preserves_target_receipt_extents_s3() -> Result<()> {
    qualify(
        Backend::Node,
        true,
        Some((RaftImageStorage::Extents, Durability::S3)),
    )
}
