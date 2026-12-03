// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

#![cfg(any(feature = "embed", feature = "node"))]
#![allow(clippy::disallowed_methods)]

use anyhow::Result;
use cellar_javascript::{EventKind, Options, SharedCell, Source};
use sha2::{Digest, Sha256};
use std::time::Duration;

#[path = "support/native.rs"]
mod native;
#[path = "support/shared_cluster.rs"]
mod shared_cluster;
#[path = "support/primitive_guest_storage.rs"]
mod storage_fixture;

fn registration(source: Source) -> Result<Source> {
    use storage_fixture::INITIALIZER;
    let mut source = source.events([EventKind::Fetch]);
    for class in ["StorageProbe", "StoragePeer"] {
        source = source.cell_events(class, [EventKind::Fetch]).shared_cell(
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
    let directory = tempfile::tempdir()?;
    let sdk = directory.path().join("node_modules/@cellar/sdk");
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
            include_bytes!("../../../packages/cellar-sdk/package.json").as_slice(),
        ),
        (
            sdk.join("index.js"),
            include_bytes!("../../../packages/cellar-sdk/index.js").as_slice(),
        ),
    ] {
        std::fs::write(path, bytes)?;
    }
    let mut node = cellar_javascript::NodeOptions::new(directory.path().join("app.mjs"));
    if let Some(executable) = std::env::var_os("CELLAR_TEST_NODE_EXECUTABLE") {
        node.executable = executable.into();
    }
    cellar_javascript::NodeRuntime::run(options(), node, registration(Source::module())?, |app| {
        storage_fixture::run(app, false)
    })
}

#[cfg(feature = "embed")]
#[test]
#[ignore = "requires built guest application bundle"]
fn v8_bundled_storage_survives_leader_transfer() -> Result<()> {
    use anyhow::Context as _;

    let bundle = std::env::var_os("CELLAR_PRIMITIVE_JAVASCRIPT_BUNDLE")
        .context("set CELLAR_PRIMITIVE_JAVASCRIPT_BUNDLE to the built app.bundle.js")?;
    let code = std::fs::read_to_string(bundle)?;
    cellar_javascript::JavaScriptRuntime::run(
        options(),
        registration(Source::new(code, "primitive-guest-storage.bundle.js"))?,
        |app| storage_fixture::run(app, false),
    )
}
