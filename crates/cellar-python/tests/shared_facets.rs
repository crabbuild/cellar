// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Python facets on a shared group: a parent cell opens a `Ledger` child that
//! opens a nested `audit` child, on native RF3 voters across a leader move.
//! CPython starts once per process, so one application serves both
//! configurations in turn. See `docs/design/multi-raft/cell-groups/facets.md`.
#![allow(clippy::disallowed_methods)]
#![recursion_limit = "256"]

use anyhow::{ensure, Result};
use cellar::sdk::consensus::{Durability, RaftImageStorage};
use cellar_python::{EventKind, Options, PythonRuntime, SharedCell, Source};

#[path = "../../cellar-javascript/tests/support/native.rs"]
mod native;
#[path = "support/shared_cases.rs"]
mod shared_cases;
#[path = "../../cellar-javascript/tests/support/shared_cluster.rs"]
mod shared_cluster;
#[path = "../../cellar-javascript/tests/support/shared_facets.rs"]
mod shared_facets;

const CASE: &str = "python_facets_commit_with_parent_and_move_leader";

fn qualify(_: &str) -> Result<()> {
    let source = Source::new(include_str!("shared_facets.py"), "shared_facets.py")
        .events([EventKind::Fetch])
        .cell_events("Parent", [EventKind::Fetch])
        .cell_events(
            "Ledger",
            [EventKind::Fetch, EventKind::FacetRpc, EventKind::Alarm],
        )
        .cell_events("Replacement", [EventKind::FacetRpc, EventKind::Alarm])
        .shared_cell(
            "Parent",
            SharedCell {
                schema_version: 1,
                schema_digest: [53; 32],
                initializer: String::new(),
            },
        )?
        .shared_facet("Parent", "Replacement", [83; 32])?
        .shared_facet("Parent", "Ledger", [54; 32])?;
    // SAFETY: this standalone test initializes CPython once on its main thread.
    let report = unsafe {
        PythonRuntime::run(Options::default(), source, move |application, _| {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(8)
                .enable_all()
                .build()?;
            for (image, minimum) in [
                (RaftImageStorage::Materialized, Durability::Quorum),
                (RaftImageStorage::Extents, Durability::S3),
            ] {
                runtime.block_on(async {
                    let deployment = shared_facets::deployment(image, minimum);
                    let cluster = shared_cluster::start(application.clone(), deployment).await?;
                    let exercised = shared_facets::exercise(&cluster).await;
                    let closed = cluster.close().await;
                    exercised.and(closed)
                })?;
            }
            Ok(())
        })
    }?;
    ensure!(
        report.complete(),
        "Python facet teardown incomplete: {report:?}"
    );
    Ok(())
}

fn main() -> Result<()> {
    shared_cases::run_named(&[(CASE, false)], qualify)
}
