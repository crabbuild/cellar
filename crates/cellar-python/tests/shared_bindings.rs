// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

#![allow(clippy::disallowed_methods)]

use anyhow::{ensure, Result};
use cellar::sdk::consensus::RaftImageStorage;
use cellar_python::{EventKind, Options, PythonRuntime, SharedCell, Source};

#[path = "../../cellar-javascript/tests/support/shared_bindings.rs"]
mod binding_fixture;
#[path = "../../cellar-javascript/tests/support/native.rs"]
mod native;
#[path = "../../cellar/tests/support/cell_group_rustfs.rs"]
#[allow(dead_code)]
mod rustfs;
#[path = "support/shared_cases.rs"]
mod shared_cases;
#[path = "../../cellar-javascript/tests/support/shared_cluster.rs"]
mod shared_cluster;

const CASES: [(&str, bool); 2] = [
    (
        "python_shared_service_bindings_survive_leader_transfer",
        false,
    ),
    (
        "rustfs_python_shared_service_bindings_survive_leader_transfer",
        true,
    ),
];

fn qualify(real_rustfs: bool) -> Result<()> {
    binding_fixture::enable_tracing()?;
    let source = Source::new(include_str!("shared_bindings.py"), "shared_bindings.py")
        .events([EventKind::Fetch, EventKind::Queue, EventKind::Scheduled])
        .cell_events("BindingProbe", [EventKind::Fetch])
        .shared_cell(
            "BindingProbe",
            SharedCell {
                schema_version: 1,
                schema_digest: [46; 32],
                initializer: String::new(),
            },
        )?;
    // SAFETY: This executable starts CPython once on its main thread.
    let report = unsafe {
        PythonRuntime::run(Options::default(), source, move |application, _| {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(8)
                .enable_all()
                .build()?;
            shared_cluster::qualify("Python shared bindings", |image, minimum| {
                let case = format!("python-bindings-{minimum:?}").to_lowercase();
                let store = real_rustfs
                    .then(|| rustfs::store(&case, image == RaftImageStorage::Extents))
                    .transpose()?;
                runtime.block_on(binding_fixture::run(
                    application.clone(),
                    image,
                    minimum,
                    store,
                ))
            })
        })
    }?;
    ensure!(report.complete(), "Python shared bindings did not join");
    Ok(())
}

fn main() -> Result<()> {
    shared_cases::run(&CASES, qualify)
}
