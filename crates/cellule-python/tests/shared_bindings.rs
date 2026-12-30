// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

#![recursion_limit = "256"]
#![allow(clippy::disallowed_methods)]

use anyhow::{ensure, Result};
use cellule::sdk::consensus::{Durability, RaftImageStorage};
use cellule_python::{EventKind, Options, PythonRuntime, SharedCell, Source};

#[path = "../../cellule-javascript/tests/support/shared_bindings.rs"]
mod binding_fixture;
#[path = "../../cellule-javascript/tests/support/native.rs"]
mod native;
#[path = "../../cellule/tests/support/cell_group_rustfs.rs"]
#[allow(dead_code)]
mod rustfs;
#[path = "support/shared_cases.rs"]
mod shared_cases;
#[path = "../../cellule-javascript/tests/support/shared_cluster.rs"]
mod shared_cluster;

const ISOLATED_QUEUE: &str = "python_shared_queue_isolated_extents_s3";

const RUSTFS_ISOLATED_QUEUE: &str = "rustfs_python_shared_queue_isolated_extents_s3";

const CASES: [(&str, bool); 4] = [
    (
        "python_shared_service_bindings_survive_leader_transfer",
        false,
    ),
    (
        "rustfs_python_shared_service_bindings_survive_leader_transfer",
        true,
    ),
    (ISOLATED_QUEUE, true),
    (RUSTFS_ISOLATED_QUEUE, true),
];

fn qualify(case: &str) -> Result<()> {
    binding_fixture::enable_tracing()?;
    let real_rustfs = case.starts_with("rustfs_");
    let isolated_queue = matches!(case, ISOLATED_QUEUE | RUSTFS_ISOLATED_QUEUE);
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
            if isolated_queue {
                let store = real_rustfs
                    .then(|| rustfs::store("python-queue-extents-s3", true))
                    .transpose()?;
                return runtime.block_on(binding_fixture::run_first_queue_round(
                    application,
                    RaftImageStorage::Extents,
                    Durability::S3,
                    binding_fixture::QueueRound::Isolated,
                    store,
                ));
            }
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
    shared_cases::run_named(&CASES, qualify)
}
