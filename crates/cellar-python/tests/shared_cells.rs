// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A Python counter cell on a shared group: native RF3 in both image forms
//! and both durability minima, across a leader move. Increments read their
//! snapshot from declared initial storage. CPython starts once per process,
//! so one application serves every configuration's cluster in turn.
//! The quorum fixture also parks a live callback after `storage.sync()` and
//! verifies cancellation revokes its retained context and preserves the proof.
//! A separate interpreter run covers saturation and reuse through RF3 ingress.
//! See `docs/design/multi-raft/cell-groups/language-adapters.md`, increments 3 and 5.
#![allow(clippy::disallowed_methods)]
#![recursion_limit = "256"]

use anyhow::{ensure, Context as _, Result};
use cellar::sdk::consensus::{Durability, RaftImageStorage};
use cellar_python::{EventKind, Options, PythonRuntime, SharedCell, Source};
use serde_json::Value;
use std::time::Duration;

#[path = "../../cellar-javascript/tests/support/native.rs"]
mod native;
#[path = "support/python_control.rs"]
mod python_control;
#[path = "support/shared_admission.rs"]
mod shared_admission;
#[path = "support/shared_cases.rs"]
mod shared_cases;
#[path = "../../cellar-javascript/tests/support/shared_cluster.rs"]
mod shared_cluster;
#[path = "../../cellar-javascript/tests/support/shared_counter.rs"]
mod shared_counter;
#[path = "support/shared_lifecycle.rs"]
mod shared_lifecycle;

const COUNTER: &str = "python_counter_moves_leader_and_retires_cancelled_context";
const ADMISSION: &str = "python_counter_refuses_overload_and_reuses_shared_capacity";
const HANDOFF: &str = "python_fetch_retires_parked_callback_on_handoff";

fn qualify(case: &str) -> Result<()> {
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
    let admission = case == ADMISSION;
    let handoff = case == HANDOFF;
    let mut options = Options::default();
    if admission {
        options.max_invocations = shared_admission::MAX_INVOCATIONS;
    }
    // SAFETY: this standalone test initializes CPython once on its main thread.
    let report = unsafe {
        PythonRuntime::run(options, source, move |application, _| {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(8)
                .enable_all()
                .build()?;
            if handoff {
                return runtime.block_on(async {
                    let deployment = shared_counter::deployment(
                        RaftImageStorage::Materialized,
                        Durability::Quorum,
                    );
                    let mut cluster =
                        shared_cluster::start_configured(application, deployment, &[], |node| {
                            node.config.shutdown.no_progress_ms = 6_250;
                            Ok(())
                        })
                        .await?;
                    let result = shared_lifecycle::handoff(&mut cluster).await;
                    result.and(cluster.close().await)
                });
            }
            if admission {
                return runtime.block_on(async {
                    let deployment = shared_counter::deployment(
                        RaftImageStorage::Materialized,
                        Durability::Quorum,
                    );
                    let cluster = shared_cluster::start(application.clone(), deployment).await?;
                    shared_admission::exercise(&application, cluster).await
                });
            }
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

fn main() -> Result<()> {
    // The admission scenario uses a smaller interpreter budget and needs
    // its own process. The default scenario still runs the full counter matrix.
    shared_cases::run_named(
        &[(COUNTER, false), (ADMISSION, true), (HANDOFF, true)],
        qualify,
    )
}
