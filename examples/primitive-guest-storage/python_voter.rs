// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A Raft voter for the inventory-bound CPython storage guest.
#![allow(clippy::disallowed_methods)]

mod voter;

use anyhow::{ensure, Context as _, Result};
use cellar::protocol::FEATURE_EMBEDDED_PYTHON_V1;
use cellar_python::{EventKind, Options, PythonRuntime, SharedCell, Source};
use sha2::{Digest, Sha256};

fn source() -> Result<Source> {
    let mut source = Source::new(include_str!("app.py"), "app.py").events([EventKind::Fetch]);
    for class in [voter::CLASS, voter::PEER_CLASS] {
        let events: &[EventKind] = if class == voter::CLASS {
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
                    schema_digest: Sha256::digest(voter::INITIALIZER.as_bytes()).into(),
                    initializer: voter::INITIALIZER.into(),
                },
            )?;
    }
    Ok(source)
}

fn main() -> Result<()> {
    let voter = voter::Voter::from_env("CPython")?;
    let inventory = cellar_python::verified_inventory_sha256()
        .context("CPython storage voter requires a build-bound CELLAR_PYTHON_INVENTORY")?;
    if let Some(expected) = std::env::var_os("CELLAR_PRIMITIVE_PYTHON_INVENTORY_SHA256") {
        ensure!(
            expected == inventory.as_str(),
            "CPython storage voter inventory differs from the staged inventory"
        );
    }
    // SAFETY: The process main thread owns initialization. No Python API or
    // host worker starts before PythonRuntime finishes its bootstrap.
    unsafe {
        PythonRuntime::run(Options::default(), source()?, move |application, stop| {
            voter.run(application, move |host| {
                let monitor = stop.clone();
                host.runtime_inventory(FEATURE_EMBEDDED_PYTHON_V1, inventory)?
                    .run_until_observed(stop.cancelled(), move |outcome| {
                        monitor.record_node(outcome)
                    })
            })
        })
    }?;
    Ok(())
}
