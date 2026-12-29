// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

#![cfg(any(feature = "embed", feature = "node"))]
#![allow(clippy::disallowed_methods)]
#![recursion_limit = "256"]

use anyhow::Result;
use cellule_javascript::{EventKind, JavaScriptApplication, Options, SharedCell, Source};
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};

#[path = "support/primitive_guest_alarm.rs"]
mod alarm;
#[path = "support/primitive_guest_deadline.rs"]
mod deadline;
#[path = "support/primitive_guest_named_fetch.rs"]
mod named_fetch;
#[path = "support/native.rs"]
mod native;
#[path = "../../cellule/tests/support/cell_group_primitive_relay.rs"]
mod relay;
#[path = "../../cellule/tests/support/cell_group_rustfs.rs"]
#[allow(dead_code)]
mod rustfs;
#[path = "support/shared_cluster.rs"]
mod shared_cluster;
#[path = "support/primitive_guest_storage.rs"]
mod storage_fixture;

fn registration(source: Source) -> Result<Source> {
    use storage_fixture::INITIALIZER;
    let mut source = source.events([EventKind::Fetch]);
    for class in ["StorageProbe", "StoragePeer"] {
        let events: &[_] = if class == "StorageProbe" {
            &[EventKind::Fetch, EventKind::Alarm]
        } else {
            &[EventKind::Fetch]
        };
        source = source
            .cell_events(class, events.iter().copied())
            .shared_cell(
                class,
                SharedCell {
                    schema_version: 1,
                    schema_digest: Sha256::digest(INITIALIZER.as_bytes()).into(),
                    initializer: INITIALIZER.into(),
                },
            )?;
    }
    Ok(source)
}

fn options() -> Options {
    Options {
        turn_timeout: Duration::from_secs(2),
        ..Options::default()
    }
}

#[cfg(feature = "node")]
#[test]
fn node_packaged_storage_survives_leader_transfer() -> Result<()> {
    run_node(|app| storage_fixture::run(app, false))
}

#[cfg(feature = "node")]
#[test]
fn node_packaged_named_fetch_survives_peer_leader_transfer() -> Result<()> {
    run_node(|app| named_fetch::run(app))
}

#[cfg(feature = "node")]
#[test]
fn node_packaged_alarm_survives_owner_stop() -> Result<()> {
    run_node(|app| alarm::run(app))
}

#[cfg(feature = "node")]
fn run_node<T>(host: impl FnOnce(Arc<JavaScriptApplication>) -> Result<T>) -> Result<T> {
    let directory = tempfile::tempdir()?;
    let sdk = directory.path().join("node_modules/@cellule/sdk");
    std::fs::create_dir_all(&sdk)?;
    for (path, bytes) in [
        (
            directory.path().join("app.mjs"),
            include_bytes!("../../../examples/primitive-guest-storage/app.mjs").as_slice(),
        ),
        (
            directory.path().join("package.json"),
            include_bytes!("../../../examples/primitive-guest-storage/package.json").as_slice(),
        ),
        (
            sdk.join("package.json"),
            include_bytes!("../../../packages/cellule-sdk/package.json").as_slice(),
        ),
        (
            sdk.join("index.js"),
            include_bytes!("../../../packages/cellule-sdk/index.js").as_slice(),
        ),
    ] {
        std::fs::write(path, bytes)?;
    }
    let mut node = cellule_javascript::NodeOptions::new(directory.path().join("app.mjs"));
    if let Some(executable) = std::env::var_os("CELLULE_TEST_NODE_EXECUTABLE") {
        node.executable = executable.into();
    }
    cellule_javascript::NodeRuntime::run(options(), node, registration(Source::module())?, host)
}

#[cfg(feature = "embed")]
#[test]
#[ignore = "requires built guest application bundle"]
fn v8_bundled_storage_survives_leader_transfer() -> Result<()> {
    run_v8(|app| storage_fixture::run(app, false))
}

#[cfg(feature = "embed")]
#[test]
#[ignore = "requires built guest application bundle"]
fn v8_bundled_named_fetch_survives_peer_leader_transfer() -> Result<()> {
    run_v8(|app| named_fetch::run(app))
}

#[cfg(feature = "embed")]
#[test]
#[ignore = "requires built guest application bundle"]
fn v8_bundled_alarm_survives_owner_stop() -> Result<()> {
    run_v8(|app| alarm::run(app))
}

#[cfg(feature = "embed")]
fn run_v8<T>(host: impl FnOnce(Arc<JavaScriptApplication>) -> Result<T>) -> Result<T> {
    use anyhow::Context as _;

    let bundle = std::env::var_os("CELLULE_PRIMITIVE_JAVASCRIPT_BUNDLE")
        .context("set CELLULE_PRIMITIVE_JAVASCRIPT_BUNDLE to the built app.bundle.js")?;
    let code = std::fs::read_to_string(bundle)?;
    cellule_javascript::JavaScriptRuntime::run(
        options(),
        registration(Source::new(code, "primitive-guest-storage.bundle.js"))?,
        host,
    )
}

#[cfg(feature = "node")]
#[test]
#[ignore = "requires isolated real RustFS"]
fn rustfs_node_packaged_storage_retires_expired_context() -> Result<()> {
    let application = run_node(|app| deadline::run(app, "node-guest-deadline"))?;
    deadline::check_joined(&application)
}

#[cfg(feature = "embed")]
#[test]
#[ignore = "requires the built application bundle and isolated real RustFS"]
fn rustfs_v8_bundled_storage_retires_expired_context() -> Result<()> {
    let application = run_v8(|app| deadline::run(app, "v8-guest-deadline"))?;
    deadline::check_joined(&application)
}
