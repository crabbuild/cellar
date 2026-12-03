// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A Python counter cell on a shared group: native RF3 in both image forms
//! and both durability minima, across a leader move. Increments read their
//! snapshot from declared initial storage. CPython starts once per process,
//! so one application serves every configuration's cluster in turn.
//! The quorum fixture also parks a live callback after `storage.sync()` and
//! verifies cancellation revokes its retained context and preserves the proof.
//! See `docs/design/multi-raft/cell-groups/language-adapters.md`, increments 3 and 5.
#![allow(clippy::disallowed_methods)]

use anyhow::{ensure, Result};
use cellar::sdk::consensus::{Durability, RaftImageStorage};
use cellar_python::{EventKind, Options, PythonRuntime, SharedCell, Source};

#[path = "../../cellar-javascript/tests/support/native.rs"]
mod native;
#[path = "../../cellar-javascript/tests/support/shared_cluster.rs"]
mod shared_cluster;
#[path = "../../cellar-javascript/tests/support/shared_counter.rs"]
mod shared_counter;
#[path = "support/shared_lifecycle.rs"]
mod shared_lifecycle;

fn main() -> Result<()> {
    let source = Source::new(include_str!("shared_cells.py"), "shared_cells.py")
        .events([EventKind::Fetch])
        .cell_events("Counter", [EventKind::Fetch, EventKind::Alarm])
        .cell_initial_reads("Counter", EventKind::Fetch, ["count"])
        .shared_cell(
            "Counter",
            SharedCell {
                schema_version: 1,
                schema_digest: [42; 32],
                initializer: "CREATE TABLE visits(id INTEGER PRIMARY KEY);".into(),
            },
        )?;
    // SAFETY: this standalone test initializes CPython once on its main thread.
    let report = unsafe {
        PythonRuntime::run(Options::default(), source, |application, _| {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(8)
                .enable_all()
                .build()?;
            shared_cluster::qualify("shared Python counter", |image, minimum| {
                runtime.block_on(async {
                    let deployment = shared_counter::deployment(image, minimum);
                    let cluster = shared_cluster::start(application.clone(), deployment).await?;
                    let exercised = async {
                        shared_counter::exercise(&cluster).await?;
                        if (image, minimum) == (RaftImageStorage::Materialized, Durability::Quorum)
                        {
                            shared_lifecycle::exercise(&cluster).await?;
                        }
                        Ok(())
                    }
                    .await;
                    let closed = cluster.close().await;
                    exercised.and(closed)
                })
            })
        })
    }?;
    ensure!(
        report.complete() && report.interpreter.handlers_cancelled > 0,
        "Python shared counter or callback cancellation teardown incomplete: {report:?}"
    );
    Ok(())
}
