// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Real Node Worker -> Durable Object -> provider -> Linux/Wasm. No engine socket.
#![cfg(feature = "node")]
#![allow(clippy::disallowed_methods)]
use anyhow::{ensure, Result};
use cellule::sdk::*;
use cellule_container::{
    unkernel::{Config, Unkernel},
    Ownership,
};
use cellule_javascript::{EventKind, NodeOptions, Options, Source};
use serde_json::{json, Value};
use std::{path::PathBuf, sync::Arc, time::Duration};

#[path = "support/joined_node.rs"]
mod joined_node;
#[path = "support/native.rs"]
mod native;

#[test]
#[ignore = "requires Node >=24.20 and npm ci in tools/qualification/unkernel"]
fn durable_objects_keep_storage_and_discard_compute() -> Result<()> {
    exercise(|executable, root| {
        Config::new(
            "Counter",
            executable,
            root.join("../../tools/qualification/unkernel/node_modules/unkernel"),
            Ownership::LocalChecksAndExpiry,
        )
    })
}

#[cfg(feature = "test-unkernel-wasmtime")]
#[test]
#[ignore = "requires the Node Worker and python3 tools/qualification/unkernel/fetch.py"]
fn durable_objects_with_wasmtime_guests() -> Result<()> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tools/qualification/unkernel/unkernel.wasm");
    let image = Arc::new(cellule_container::unkernel::Image::compile(
        &std::fs::read(path)?,
    )?);
    exercise(|_, _| Config::wasmtime("Counter", image.clone(), Ownership::LocalChecksAndExpiry))
}

fn exercise(config: impl Fn(&std::path::Path, &std::path::Path) -> Result<Config>) -> Result<()> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let executable = std::process::Command::new("node")
        .args(["-p", "process.execPath"])
        .output()?;
    ensure!(executable.status.success());
    let executable = PathBuf::from(String::from_utf8(executable.stdout)?.trim());
    let directory = tempfile::tempdir()?;
    for restart in [false, true] {
        let provider = Arc::new(Unkernel::new(config(&executable, &root)?));
        let source = Source::module()
            .workers_lifetimes()
            .events([EventKind::Fetch])
            .cell_events("Counter", [EventKind::Fetch])
            .container_provider(provider.clone());
        let mut options = NodeOptions::new(root.join("tests/support/unkernel.mjs"));
        options.executable = executable.clone();
        joined_node::run(
            Options {
                turn_timeout: Duration::from_secs(5),
                ..Default::default()
            },
            options,
            source,
            |application| {
                tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build()?.block_on(async {
                let (node, address) = native::start_configured(directory.path(), application, |config, _, _| {
                    config.runtime.handler_budget = Duration::from_secs(15);
                    config.actor.core.operation_deadline_ms = Some(20_000);
                }).await?;
                let client = reqwest::Client::builder().timeout(Duration::from_secs(25)).build()?;
                let check = async |path: &str, expected: Value| -> Result<()> {
                    let response = client.get(format!("{address}/{path}")).send().await?;
                    let status = response.status();
                    let body = response.text().await?;
                    ensure!(status.is_success(), "{path} {status} {body}");
                    ensure!(serde_json::from_str::<Value>(&body)? == expected, "{path} {body} expected {expected}");
                    Ok(())
                };
                let result = async {
                    if restart {
                        check("alice/status", json!([3,false])).await?;
                        check("alice/run", json!([4,true,"guest:fresh","err",7])).await?;
                    } else {
                        check("alice/status", json!([0,false])).await?;
                        check("alice/run", json!([1,true,"guest:fresh","err",7])).await?;
                        check("alice/run", json!([2,true,"guest:warm","err",7])).await?;
                        check("bob/run", json!([1,true,"guest:fresh","err",7])).await?;
                        ensure!(provider.active_guests() == 2);
                        check("alice/port", json!([200,"pong"])).await?;
                        check("alice/destroy", json!([2,false])).await?;
                        ensure!(provider.active_guests() == 1);
                        check("bob/status", json!([1,true])).await?;
                        check("alice/run", json!([3,true,"guest:fresh","err",7])).await?;
                    }
                    Ok::<_, anyhow::Error>(())
                }.await;
                let outcome = node.shutdown(ShutdownMode::Preserve).await?;
                result?;
                ensure!(matches!(outcome, NodeOutcome::Stopped(report)
                    if report.cells_drained && report.application_work_drained && !report.drain_timed_out));
                ensure!(provider.active_guests() == 0, "guest survived domain shutdown");
                Ok(())
            })
            },
        )?;
    }
    Ok(())
}
