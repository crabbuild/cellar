// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

#![allow(clippy::disallowed_methods)]
#![recursion_limit = "256"]

use anyhow::{ensure, Result};
use cellule_python::{EventKind, Options, PythonRuntime, Source};

#[path = "../../cellule-javascript/tests/support/native.rs"]
mod native;
#[path = "../../cellule/tests/support/cell_group_rustfs.rs"]
#[allow(dead_code)]
mod rustfs;
#[path = "support/shared_cases.rs"]
mod shared_cases;
#[path = "../../cellule-javascript/tests/support/shared_cluster.rs"]
#[allow(dead_code)]
mod shared_cluster;
#[path = "../../cellule-javascript/tests/support/shared_named_service.rs"]
mod shared_service;

const DEV: &str = "python_shared_named_service_cancels_after_checkpoint";
const RUSTFS: &str = "rustfs_python_shared_named_service_cancels_after_checkpoint";
const CASES: [(&str, bool); 2] = [(DEV, false), (RUSTFS, true)];

fn qualify(case: &str) -> Result<()> {
    let real_rustfs = case == RUSTFS;
    let source = Source::new(
        include_str!("shared_named_service.py"),
        "shared_named_service.py",
    )
    .events([EventKind::Fetch]);
    // SAFETY: the fixture starts CPython once on its main thread.
    let report = unsafe {
        PythonRuntime::run(Options::default(), source, move |provider, _| {
            let store = real_rustfs
                .then(|| rustfs::store("python-named-service-cancel", false))
                .transpose()?;
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(8)
                .enable_all()
                .build()?
                .block_on(shared_service::run(
                    provider,
                    shared_service::Guest::Python,
                    shared_cluster::Ingress::Axum,
                    store,
                ))
        })
    }?;
    ensure!(
        report.complete(),
        "Python named service fixture did not join"
    );
    Ok(())
}

fn main() -> Result<()> {
    shared_cases::run_named(&CASES, qualify)
}
