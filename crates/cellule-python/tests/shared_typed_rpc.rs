// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

#![allow(clippy::disallowed_methods)]
#![recursion_limit = "256"]

use anyhow::{ensure, Context as _, Result};
use cellule::sdk::{consensus::RaftImageStorage, rpc};
use cellule_python::{EventKind, Options, PythonRuntime, SharedCell, Source};
use std::{path::PathBuf, sync::Arc};

#[path = "../../cellule-javascript/tests/support/native.rs"]
mod native;
#[path = "../../cellule/tests/support/cell_group_rustfs.rs"]
#[allow(dead_code)]
mod rustfs;
#[path = "support/shared_cases.rs"]
mod shared_cases;
#[path = "../../cellule-javascript/tests/support/shared_cluster.rs"]
mod shared_cluster;
#[path = "../../cellule-javascript/tests/support/shared_typed_rpc.rs"]
mod shared_rpc;

const DEPENDENT: &str = "python_shared_dependent_typed_rpc_preserves_target_receipt";
const RUSTFS_DEPENDENT: &str = "rustfs_python_shared_dependent_typed_rpc_preserves_target_receipt";
const CASES: [(&str, bool); 4] = [
    (
        "python_shared_typed_rpc_preserves_the_counter_receipt",
        false,
    ),
    (
        "rustfs_python_shared_typed_rpc_preserves_the_counter_receipt",
        true,
    ),
    (DEPENDENT, true),
    (RUSTFS_DEPENDENT, true),
];

fn qualify(case: &str) -> Result<()> {
    let real_rustfs = case.starts_with("rustfs_");
    let dependent = matches!(case, DEPENDENT | RUSTFS_DEPENDENT);
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut options = Options::default();
    options.module_paths.push(
        root.join("tools/rpc/fixtures/generated/python")
            .canonicalize()?,
    );
    let site = std::env::var_os("CELLULE_RPC_PYTHON_SITE")
        .map(PathBuf::from)
        .unwrap_or_else(|| root.join(".cellule/rpc/python/lib/python3.14/site-packages"));
    options.module_paths.push(site.canonicalize().context(
        "install the pinned RPC fixture protobuf distribution as described in tools/rpc/README.md",
    )?);
    let mut source = Source::new(include_str!("typed_rpc.py"), "typed_rpc.py")
        .events([EventKind::Fetch])
        .cell_rpc(
            "Counter",
            shared_rpc::SERVICE,
            Arc::new(rpc::Contract::from_descriptor(
                shared_rpc::DESCRIPTOR,
                rpc::Limits::default(),
            )?),
        )?
        .shared_cell(
            "Counter",
            SharedCell {
                schema_version: 1,
                schema_digest: [49; 32],
                initializer: String::new(),
            },
        )?
        .require_distribution("protobuf", "7.34.2");
    if dependent {
        source = source
            .cell_events("RpcCaller", [EventKind::Fetch])
            .shared_cell(
                "RpcCaller",
                SharedCell {
                    schema_version: 1,
                    schema_digest: [50; 32],
                    initializer: String::new(),
                },
            )?;
    }
    // SAFETY: the fixture starts CPython once on its main thread.
    let report = unsafe {
        PythonRuntime::run(options, source, move |application, _| {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(8)
                .enable_all()
                .build()?;
            if dependent {
                let store = real_rustfs
                    .then(|| rustfs::store("python-dependent-typed-rpc-quorum", false))
                    .transpose()?;
                return runtime.block_on(shared_rpc::run_dependent(
                    application,
                    "Counter",
                    "COUNTERS",
                    "python",
                    shared_cluster::Ingress::Native,
                    store,
                ));
            }
            shared_cluster::qualify("Python shared typed RPC", |image, minimum| {
                let case = format!("python-typed-rpc-{minimum:?}").to_lowercase();
                let store = real_rustfs
                    .then(|| rustfs::store(&case, image == RaftImageStorage::Extents))
                    .transpose()?;
                runtime.block_on(shared_rpc::run(
                    application.clone(),
                    "Counter",
                    "COUNTERS",
                    "python",
                    image,
                    minimum,
                    store,
                ))
            })
        })
    }?;
    ensure!(report.complete(), "Python typed RPC fixture did not join");
    Ok(())
}

fn main() -> Result<()> {
    shared_cases::run_named(&CASES, qualify)
}
