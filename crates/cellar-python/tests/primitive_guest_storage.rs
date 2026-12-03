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
    let mut source = Source::new(
        include_str!("../../../examples/primitive-guest-storage/app.py"),
        "primitive_guest_storage.py",
    )
    .events([EventKind::Fetch]);
    for class in ["StorageProbe", "StoragePeer"] {
        source = source
            .cell_events(class, [EventKind::Fetch])
            .cell_initial_reads(class, EventKind::Fetch, ["count", "storage-marker"])
            .shared_cell(
                class,
                SharedCell {
                    schema_version: 1,
                    schema_digest: Sha256::digest(storage_fixture::INITIALIZER.as_bytes()).into(),
                    initializer: storage_fixture::INITIALIZER.into(),
                },
            )?;
    }
    // SAFETY: This executable starts CPython once on its main thread.
    let report = unsafe {
        PythonRuntime::run(Options::default(), source, |application, _| {
            storage_fixture::run(application, true)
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
