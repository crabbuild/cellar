// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

#![recursion_limit = "256"]
#![cfg(any(feature = "embed", feature = "node"))]
#![allow(clippy::disallowed_methods)]

use anyhow::Result;
use binding_fixture::QueueRound;
use cellule::sdk::consensus::{Durability, RaftImageStorage};
use cellule_javascript::{EventKind, JavaScriptApplication, Options, SharedCell, Source};
use std::{sync::Arc, time::Duration};

#[path = "support/shared_bindings.rs"]
mod binding_fixture;
#[path = "support/native.rs"]
mod native;
#[path = "../../cellule/tests/support/cell_group_rustfs.rs"]
#[allow(dead_code)]
mod rustfs;
#[path = "support/shared_cluster.rs"]
mod shared_cluster;

const APP: &str = include_str!("shared_bindings.js");

#[derive(Clone, Copy, Debug)]
enum Backend {
    #[cfg(feature = "embed")]
    V8,
    #[cfg(feature = "node")]
    Node,
}

fn registrations(source: Source) -> Result<Source> {
    source
        .events([EventKind::Fetch, EventKind::Queue, EventKind::Scheduled])
        .cell_events("BindingProbe", [EventKind::Fetch])
        .shared_cell(
            "BindingProbe",
            SharedCell {
                schema_version: 1,
                schema_digest: [45; 32],
                initializer: String::new(),
            },
        )
}

fn qualify(
    backend: Backend,
    real_rustfs: bool,
    first_queue_round: Option<(RaftImageStorage, Durability, QueueRound)>,
) -> Result<()> {
    binding_fixture::enable_tracing()?;
    let options = Options {
        turn_timeout: Duration::from_secs(2),
        ..Options::default()
    };
    let host = move |application: Arc<JavaScriptApplication>| {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(8)
            .enable_all()
            .build()?;
        if let Some((image, minimum, round)) = first_queue_round {
            eprintln!("{backend:?} first Queue round image={image:?} minimum={minimum:?}");
            let mut case = format!("javascript-queue-{backend:?}-{minimum:?}").to_lowercase();
            if round == QueueRound::BindingsWarmed {
                case.push_str("-warm");
            }
            let store = real_rustfs
                .then(|| rustfs::store(&case, image == RaftImageStorage::Extents))
                .transpose()?;
            return runtime.block_on(binding_fixture::run_first_queue_round(
                application,
                image,
                minimum,
                round,
                store,
            ));
        }
        shared_cluster::qualify(&format!("{backend:?} shared bindings"), |image, minimum| {
            let case = format!("javascript-bindings-{backend:?}-{minimum:?}").to_lowercase();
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
    };
    match backend {
        #[cfg(feature = "embed")]
        Backend::V8 => cellule_javascript::JavaScriptRuntime::run(
            options,
            registrations(Source::new(APP, "shared-bindings.js"))?,
            host,
        ),
        #[cfg(feature = "node")]
        Backend::Node => {
            let directory = tempfile::tempdir()?;
            let entry = directory.path().join("shared-bindings.mjs");
            std::fs::write(&entry, format!("{APP}\nexport default CelluleApp;\n"))?;
            let mut node = cellule_javascript::NodeOptions::new(&entry);
            if let Some(executable) = std::env::var_os("CELLULE_TEST_NODE_EXECUTABLE") {
                node.executable = executable.into();
            }
            cellule_javascript::NodeRuntime::run(
                options,
                node,
                registrations(Source::module())?,
                host,
            )
        }
    }
}

#[cfg(feature = "embed")]
#[test]
fn javascript_shared_service_bindings_survive_leader_transfer() -> Result<()> {
    qualify(Backend::V8, false, None)
}

#[cfg(feature = "embed")]
#[test]
#[ignore = "requires isolated real RustFS"]
fn rustfs_javascript_shared_service_bindings_survive_leader_transfer() -> Result<()> {
    qualify(Backend::V8, true, None)
}

#[cfg(feature = "node")]
#[test]
fn node_shared_service_bindings_survive_leader_transfer() -> Result<()> {
    qualify(Backend::Node, false, None)
}

#[cfg(feature = "node")]
#[test]
#[ignore = "requires isolated real RustFS"]
fn rustfs_node_shared_service_bindings_survive_leader_transfer() -> Result<()> {
    qualify(Backend::Node, true, None)
}

#[cfg(feature = "embed")]
#[test]
#[ignore = "focused Queue diagnostic"]
fn javascript_shared_queue_first_round() -> Result<()> {
    qualify(
        Backend::V8,
        false,
        Some((
            RaftImageStorage::Materialized,
            Durability::Quorum,
            QueueRound::Bindings,
        )),
    )
}

#[cfg(feature = "embed")]
#[test]
#[ignore = "focused Queue diagnostic"]
fn javascript_shared_queue_first_round_extents_s3() -> Result<()> {
    qualify(
        Backend::V8,
        false,
        Some((
            RaftImageStorage::Extents,
            Durability::S3,
            QueueRound::Bindings,
        )),
    )
}

#[cfg(feature = "node")]
#[test]
#[ignore = "focused Queue diagnostic"]
fn node_shared_queue_first_round() -> Result<()> {
    qualify(
        Backend::Node,
        false,
        Some((
            RaftImageStorage::Materialized,
            Durability::Quorum,
            QueueRound::Bindings,
        )),
    )
}

#[cfg(feature = "node")]
#[test]
#[ignore = "focused Queue diagnostic"]
fn node_shared_queue_first_round_extents_s3() -> Result<()> {
    qualify(
        Backend::Node,
        false,
        Some((
            RaftImageStorage::Extents,
            Durability::S3,
            QueueRound::Bindings,
        )),
    )
}

#[cfg(feature = "embed")]
#[test]
#[ignore = "hosted Queue-only diagnostic with the development object store"]
fn javascript_shared_queue_isolated_extents_s3() -> Result<()> {
    qualify(
        Backend::V8,
        false,
        Some((
            RaftImageStorage::Extents,
            Durability::S3,
            QueueRound::Isolated,
        )),
    )
}

#[cfg(feature = "node")]
#[test]
#[ignore = "hosted Queue-only diagnostic with the development object store"]
fn node_shared_queue_isolated_extents_s3() -> Result<()> {
    qualify(
        Backend::Node,
        false,
        Some((
            RaftImageStorage::Extents,
            Durability::S3,
            QueueRound::Isolated,
        )),
    )
}

#[cfg(feature = "embed")]
#[test]
#[ignore = "requires isolated real RustFS"]
fn rustfs_javascript_shared_queue_isolated_extents_s3() -> Result<()> {
    qualify(
        Backend::V8,
        true,
        Some((
            RaftImageStorage::Extents,
            Durability::S3,
            QueueRound::Isolated,
        )),
    )
}

#[cfg(feature = "node")]
#[test]
#[ignore = "requires isolated real RustFS"]
fn rustfs_node_shared_queue_isolated_extents_s3() -> Result<()> {
    qualify(
        Backend::Node,
        true,
        Some((
            RaftImageStorage::Extents,
            Durability::S3,
            QueueRound::Isolated,
        )),
    )
}

#[cfg(feature = "node")]
#[test]
#[ignore = "local first-round diagnostic"]
fn rustfs_node_first_compound_round_materialized_s3_trace() -> Result<()> {
    qualify(
        Backend::Node,
        true,
        Some((
            RaftImageStorage::Materialized,
            Durability::S3,
            QueueRound::Bindings,
        )),
    )
}

#[cfg(feature = "node")]
#[test]
#[ignore = "local warmed first-round diagnostic"]
fn rustfs_node_first_compound_round_materialized_s3_warmed_trace() -> Result<()> {
    qualify(
        Backend::Node,
        true,
        Some((
            RaftImageStorage::Materialized,
            Durability::S3,
            QueueRound::BindingsWarmed,
        )),
    )
}
