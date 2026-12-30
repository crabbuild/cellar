// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

#![allow(clippy::disallowed_methods)]
#![recursion_limit = "256"]

use anyhow::{ensure, Result};
use cellule_python::{EventKind, Options, PythonApplication, PythonRuntime, SharedCell, Source};
use sha2::{Digest, Sha256};
use std::sync::Arc;

#[path = "../../cellule-javascript/tests/support/primitive_guest_alarm.rs"]
mod alarm;
#[path = "../../cellule-javascript/tests/support/primitive_guest_named_fetch.rs"]
mod named_fetch;
#[path = "../../cellule-javascript/tests/support/native.rs"]
mod native;
#[path = "../../cellule/tests/support/cell_group_primitive_relay.rs"]
mod relay;
#[path = "../../cellule/tests/support/cell_group_rustfs.rs"]
#[allow(dead_code)]
mod rustfs;
#[path = "support/shared_cases.rs"]
mod shared_cases;
#[path = "../../cellule-javascript/tests/support/shared_cluster.rs"]
mod shared_cluster;
#[path = "support/shared_deadline.rs"]
mod shared_deadline;
#[path = "support/shared_lifecycle.rs"]
mod shared_lifecycle;
#[path = "../../cellule-javascript/tests/support/primitive_guest_storage.rs"]
mod storage_fixture;

const STORAGE: &str = "python_packaged_storage_survives_leader_transfer";
const LIFECYCLE: &str = "python_packaged_storage_retires_cancelled_context";
const DEADLINE: &str = "rustfs_python_packaged_storage_retires_expired_context";
const ALARM: &str = "python_packaged_alarm_survives_owner_stop";
const NAMED_FETCH: &str = "python_packaged_named_fetch_survives_peer_leader_transfer";

fn qualify(case: &str) -> Result<()> {
    let lifecycle = matches!(case, LIFECYCLE | DEADLINE);
    let deadline = case == DEADLINE;
    let named = case == NAMED_FETCH;
    let alarm = case == ALARM;
    let mut source = Source::new(
        include_str!("../../../examples/primitive-guest-storage/app.py"),
        "primitive_guest_storage.py",
    )
    .events([EventKind::Fetch]);
    for class in ["StorageProbe", "StoragePeer"] {
        let events: &[_] = if class == "StorageProbe" {
            &[EventKind::Fetch, EventKind::Alarm]
        } else {
            &[EventKind::Fetch]
        };
        source = source
            .cell_events(class, events.iter().copied())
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
        PythonRuntime::run(Options::default(), source, move |application, _| {
            if lifecycle {
                run_lifecycle(application, deadline)
            } else if named {
                named_fetch::run(application)
            } else if alarm {
                alarm::run(application)
            } else {
                storage_fixture::run(application, true)
            }
        })
    }?;
    ensure!(report.complete(), "Python guest storage did not join");
    if deadline {
        ensure!(
            report.interpreter.handlers_cancelled == 1,
            "expected one retired deadline callback: {:?}",
            report.interpreter
        );
    }
    Ok(())
}

fn run_lifecycle(application: Arc<PythonApplication>, deadline: bool) -> Result<()> {
    use cellule::sdk::consensus::{Durability, RaftImageStorage};
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()?
        .block_on(async move {
            let deployment = shared_cluster::Deployment {
                class: "StorageProbe",
                binding: "PROBES",
                vars: vec![],
                image: RaftImageStorage::Materialized,
                minimum: Durability::Quorum,
                ingress: shared_cluster::Ingress::Native,
                store: deadline
                    .then(|| rustfs::store("python-guest-lifecycle-deadline", false))
                    .transpose()?,
            };
            let cluster = shared_cluster::start_with_bindings(
                application.clone(),
                deployment,
                &["StoragePeer"],
                |graph| {
                    graph.options.do_classes.push("StoragePeer".into());
                    graph
                        .options
                        .bindings
                        .push(("PEERS".into(), "StoragePeer".into()));
                },
            )
            .await?;
            let checked = if deadline {
                shared_deadline::exercise_deadline(&application, &cluster).await
            } else {
                shared_lifecycle::exercise(&cluster).await
            };
            let closed = cluster.close().await;
            checked.and(closed)
        })
}

fn main() -> Result<()> {
    // Each case needs a fresh interpreter.
    shared_cases::run_named(
        &[
            (STORAGE, false),
            (LIFECYCLE, true),
            (DEADLINE, true),
            (NAMED_FETCH, true),
            (ALARM, true),
        ],
        qualify,
    )
}
