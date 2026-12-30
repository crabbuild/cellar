// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

#![cfg(feature = "node")]
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::*;
use cellule_javascript::{EventKind, NodeOptions, NodeRuntime, Options, Source};
use std::time::{Duration, Instant};
#[path = "support/native.rs"]
mod native;
use native::start;

#[test]
// Observe bootstrap and joined shutdown outside the node's execution domain.
#[allow(clippy::disallowed_methods)]
fn node_npm_native_addon_components_routing_and_restart() -> Result<()> {
    if std::env::var_os("RUST_LOG").is_some() {
        tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env()?)
            .with_ansi(false)
            .with_test_writer()
            .try_init()
            .map_err(|error| anyhow::anyhow!("Node delivery tracing: {error}"))?;
    }
    let source = Source::module().events([EventKind::Fetch]).cell("Counter");
    let entry = std::env::var_os("CELLULE_TEST_NODE_ENTRY")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| {
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/node/dist/app.js")
        });
    let entry = std::path::absolute(entry)?;
    let mut node_options = NodeOptions::new(&entry);
    if let Some(executable) = std::env::var_os("CELLULE_TEST_NODE_EXECUTABLE") {
        node_options.executable = executable.into();
    }
    let mut directory = tempfile::Builder::new()
        .prefix("cellule-node-compatibility-")
        .tempdir()?;
    directory.disable_cleanup(true);
    eprintln!(
        "retained Node compatibility disk: {}",
        directory.path().display()
    );
    // A fresh Node process and activation after restart must read durable SQLite.
    for expected in [3, 6] {
        NodeRuntime::run(
            Options {
                turn_timeout: Duration::from_secs(2),
                ..Default::default()
            },
            node_options.clone(),
            source.clone(),
            |application| {
                tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .build()?
                    .block_on(async {
                        let started = Instant::now();
                        let (node, address) = start(directory.path(), application.clone()).await?;
                        let startup = started.elapsed();
                        let requests_started = Instant::now();
                        let result = check(&address, expected).await;
                        let elapsed = requests_started.elapsed();
                        let before = application.bridge_usage();
                        let failed_sql = result.is_err().then(|| (|| -> Result<Vec<_>> {
                            let mut rows = Vec::new();
                            for entry in std::fs::read_dir(directory.path())? {
                                let entry = entry?;
                                if !entry.file_name().to_string_lossy().starts_with("Counter:") { continue; }
                                let path = entry.path().join("ltx/e1/db.sqlite");
                                let observed = (|| -> Result<Vec<String>> {
                                    let db = rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX)?;
                                    db.busy_timeout(Duration::ZERO)?;
                                    let mut query = db.prepare("SELECT v FROM __sys_cell_kv WHERE k = 'count'")?;
                                    let values = query.query_map([], |row| row.get::<_, String>(0))?.collect::<std::result::Result<Vec<_>, _>>()?;
                                    Ok(values)
                                })();
                                rows.push(format!("{}: {observed:?}", entry.file_name().to_string_lossy()));
                            }
                            Ok(rows)
                        })());
                        // A failed request must join the same host/process ownership
                        // path and retain evidence without replacing its error.
                        let shutdown_started = Instant::now();
                        let outcome = node.shutdown(ShutdownMode::Preserve).await;
                        let shutdown_elapsed = shutdown_started.elapsed();
                        let after = application.bridge_usage();
                        result.with_context(|| format!(
                            "Node compatibility/restart expected={expected}, startup={startup:?}, requests={elapsed:?}, bridge_before={before:?}, bridge_after={after:?}, failed_sql={failed_sql:?}, shutdown_elapsed={shutdown_elapsed:?}, shutdown={outcome:?}"
                        ))?;
                        let outcome = outcome?;
                        let NodeOutcome::Stopped(report) = outcome else {
                            anyhow::bail!("node failed on shutdown")
                        };
                        ensure!(
                            report.ingress_drained
                                && report.application_work_drained
                                && report.cells_drained
                                && !report.drain_timed_out
                        );
                        Ok(())
                    })
            },
        )?;
    }
    Ok(())
}

async fn check(address: &str, expected: i64) -> Result<()> {
    let client = reqwest::Client::new();
    let reply = client
        .get(format!("{address}/compatibility"))
        .send()
        .await?;
    let status = reply.status();
    let body = reply.text().await?;
    ensure!(
        status.is_success(),
        "Node compatibility failed: {status}: {body}"
    );
    let compatible: serde_json::Value = serde_json::from_str(&body)?;
    ensure!(compatible["nativeAddon"] == true);
    ensure!(compatible["cjs"] == "celluleNode");
    ensure!(compatible["esm"] == "app.ts");
    ensure!(compatible["filesystem"] == "cellule-node-example");
    ensure!(compatible["stream"] == "node-stream");
    ensure!(compatible["fetch"] == "node-fetch");
    ensure!(compatible["component"] == "<strong>Cellule + Node</strong>");
    ensure!(compatible["digest"].as_str().is_some_and(|s| s.len() == 64));
    let reply = client
        .post(format!("{address}/alice"))
        .body("3")
        .send()
        .await?;
    let status = reply.status();
    let body = reply.text().await?;
    ensure!(status.is_success(), "request failed: {status}: {body}");
    ensure!(serde_json::from_str::<serde_json::Value>(&body)?["count"] == expected);
    let reply = client.get(format!("{address}/alice")).send().await?;
    ensure!(reply.status().is_success());
    ensure!(serde_json::from_str::<serde_json::Value>(&reply.text().await?)?["count"] == expected);
    let reply = client.get(format!("{address}/bob")).send().await?;
    ensure!(serde_json::from_str::<serde_json::Value>(&reply.text().await?)?["count"] == 0);
    // Zod validation must fail without modifying the cell.
    ensure!(!client
        .post(format!("{address}/alice"))
        .body("101")
        .send()
        .await?
        .status()
        .is_success());
    let reply = client.get(format!("{address}/alice")).send().await?;
    ensure!(serde_json::from_str::<serde_json::Value>(&reply.text().await?)?["count"] == expected);
    Ok(())
}
