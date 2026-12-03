// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

#![allow(clippy::disallowed_methods)]

use anyhow::{ensure, Result};
use cellar_python::{EventKind, Options, PythonRuntime, SharedCell, Source};
use sha2::{Digest, Sha256};

#[path = "../../cellar-javascript/tests/support/native.rs"]
mod native;
#[path = "support/shared_cases.rs"]
mod shared_cases;
#[path = "../../cellar-javascript/tests/support/shared_cluster.rs"]
mod shared_cluster;
#[path = "../../cellar-javascript/tests/support/primitive_guest_storage.rs"]
mod storage_fixture;

fn qualify() -> Result<()> {
    let source = Source::new(
        include_str!("../../../examples/primitive-guest-storage/app.py"),
        "primitive_guest_storage.py",
    )
    .events([EventKind::Fetch])
    .cell_events("StorageProbe", [EventKind::Fetch])
    .shared_cell(
        "StorageProbe",
        SharedCell {
            schema_version: 1,
            schema_digest: Sha256::digest(storage_fixture::INITIALIZER.as_bytes()).into(),
            initializer: storage_fixture::INITIALIZER.into(),
        },
    )?;
    // SAFETY: This executable starts CPython once on its main thread.
    let report = unsafe {
        PythonRuntime::run(Options::default(), source, |application, _| {
            storage_fixture::run(application, false)
        })
    }?;
    ensure!(report.complete(), "Python guest storage did not join");
    Ok(())
}

fn main() -> Result<()> {
    shared_cases::run(
        &[("python_packaged_storage_survives_leader_transfer", false)],
        |_| qualify(),
    )
}
