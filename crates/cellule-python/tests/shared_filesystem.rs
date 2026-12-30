// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

#![allow(clippy::disallowed_methods)]
#![recursion_limit = "256"]

use anyhow::{ensure, Result};
use cellule::sdk::filesystem::Policy;
use cellule_python::{EventKind, Options, PythonRuntime, SharedCell, Source};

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

#[path = "../../cellule-javascript/tests/support/shared_filesystem.rs"]
mod shared_filesystem;

use shared_filesystem::CLASS;

const DEV: &str = "python_shared_filesystem_recovers_after_leader_stop";
const RUSTFS: &str = "rustfs_python_shared_filesystem_recovers_after_leader_stop";
const CASES: [(&str, bool); 2] = [(DEV, false), (RUSTFS, true)];

fn qualify(case: &str) -> Result<()> {
    let real_rustfs = case == RUSTFS;
    let source = Source::new(include_str!("shared_filesystem.py"), "shared_filesystem.py")
        .events([EventKind::Fetch])
        .cell(CLASS)
        .shared_cell(
            CLASS,
            SharedCell {
                schema_version: 1,
                schema_digest: [85; 32],
                initializer: String::new(),
            },
        )?
        .filesystem(CLASS, Policy::default())?;
    // SAFETY: this fixture starts CPython once on its main thread.
    let report = unsafe {
        PythonRuntime::run(Options::default(), source, move |application, _| {
            let store = real_rustfs
                .then(|| rustfs::store("python-filesystem-leader", false))
                .transpose()?;
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(8)
                .enable_all()
                .build()?
                .block_on(shared_filesystem::run(application, store, "ContextExpired"))
        })
    }?;
    ensure!(report.complete(), "CPython filesystem fixture did not join");
    Ok(())
}

fn main() -> Result<()> {
    shared_cases::run_named(&CASES, qualify)
}
