// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! The streaming example's `Room`, in Python, as a shared-group class: the
//! WebSocket session scenario of `shared_sessions.rs` on native RF3, in both
//! image forms and both durability minima, across a leader move, leader loss
//! and owner loss, against a local store or an isolated real RustFS. CPython
//! starts once per process, so one process runs one case and one application
//! serves every configuration's cluster in turn.
//! See `docs/design/multi-raft/cell-groups/language-adapters.md`, increment 3.
#![allow(clippy::disallowed_methods)]

use anyhow::{ensure, Context as _, Result};
use cellar::sdk::consensus::RaftImageStorage;
use cellar_python::{EventKind, Options, PythonRuntime, SharedCell, Source};
use std::{io::Write as _, time::Instant};

#[path = "../../cellar-javascript/tests/support/native.rs"]
mod native;
#[path = "../../cellar/tests/support/cell_group_rustfs.rs"]
#[allow(dead_code)]
mod rustfs;
#[path = "../../cellar-javascript/tests/support/shared_cluster.rs"]
mod shared_cluster;
#[path = "../../cellar-javascript/tests/support/shared_sessions.rs"]
mod shared_sessions;

/// Each case and whether libtest would ignore it by default.
const CASES: [(&str, bool); 2] = [
    ("python_websocket_sessions_survive_leader_moves", false),
    (
        "rustfs_python_websocket_sessions_survive_leader_moves",
        true,
    ),
];

fn qualify(real_rustfs: bool) -> Result<()> {
    let source = Source::new(include_str!("shared_websockets.py"), "shared_websockets.py")
        .events([EventKind::Fetch])
        .cell_events(
            "Room",
            [
                EventKind::Fetch,
                EventKind::WebSocketOpen,
                EventKind::WebSocketMessage,
                EventKind::WebSocketClose,
            ],
        )
        .shared_cell(
            "Room",
            SharedCell {
                schema_version: 1,
                schema_digest: [44; 32],
                initializer: String::new(),
            },
        )?;
    // SAFETY: this standalone test initializes CPython once on its main thread.
    let report = unsafe {
        PythonRuntime::run(Options::default(), source, move |application, _| {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(8)
                .enable_all()
                .build()?;
            let echo = runtime.block_on(shared_sessions::echo_server())?;
            shared_cluster::qualify("shared Python WebSocket Native", |image, minimum| {
                // Each configuration owns its store prefix: the catalog
                // identities repeat across configurations.
                let case = format!("python-websockets-{minimum:?}").to_lowercase();
                let store = real_rustfs
                    .then(|| rustfs::store(&case, image == RaftImageStorage::Extents))
                    .transpose()?;
                let deployment = shared_sessions::deployment(
                    image,
                    minimum,
                    shared_cluster::Ingress::Native,
                    &echo.url,
                    store,
                );
                runtime.block_on(async {
                    let mut cluster =
                        shared_cluster::start(application.clone(), deployment).await?;
                    let exercised = shared_sessions::sessions(&mut cluster).await;
                    let closed = cluster.close().await;
                    exercised.and(closed)
                })
            })
        })
    }?;
    ensure!(
        report.complete(),
        "Python shared WebSocket teardown incomplete"
    );
    Ok(())
}

/// libtest's command line and output, enough for `cargo test` filters and for
/// `tools/multi-raft/cell_groups.py`: `--list`, `--ignored`, `--exact` and
/// name filters. Other flags are accepted and ignored.
fn main() -> Result<()> {
    let mut list = false;
    let mut ignored = false;
    let mut include_ignored = false;
    let mut exact = false;
    let mut filters = Vec::new();
    let mut arguments = std::env::args().skip(1);
    while let Some(argument) = arguments.next() {
        match argument.as_str() {
            "--list" => list = true,
            "--ignored" => ignored = true,
            "--include-ignored" => include_ignored = true,
            "--exact" => exact = true,
            "--format" | "--test-threads" | "--skip" | "--color" | "--logfile" => {
                arguments.next();
            }
            flag if flag.starts_with("--") => {}
            _ => filters.push(argument),
        }
    }
    let mut stdout = std::io::stdout().lock();
    let selected: Vec<_> = CASES
        .into_iter()
        .filter(|(name, _)| {
            filters.is_empty()
                || filters.iter().any(|filter| {
                    if exact {
                        name == filter
                    } else {
                        name.contains(filter.as_str())
                    }
                })
        })
        .collect();
    if list {
        for (name, is_ignored) in selected {
            if !ignored || is_ignored {
                writeln!(stdout, "{name}: test")?;
            }
        }
        return Ok(());
    }
    let runnable: Vec<_> = selected
        .iter()
        .filter(|(_, is_ignored)| include_ignored || *is_ignored == ignored)
        .collect();
    ensure!(
        runnable.len() <= 1,
        "CPython starts once per process: select one case"
    );
    let skipped = CASES.len() - runnable.len();
    writeln!(
        stdout,
        "\nrunning {} test{}",
        runnable.len(),
        if runnable.len() == 1 { "" } else { "s" }
    )?;
    let Some((name, _)) = runnable.first() else {
        writeln!(stdout, "\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; {skipped} filtered out; finished in 0.00s\n")?;
        return Ok(());
    };
    drop(stdout);
    let started = Instant::now();
    let result = qualify(name.starts_with("rustfs_"));
    let elapsed = started.elapsed().as_secs_f64();
    let mut stdout = std::io::stdout().lock();
    let (outcome, summary) = match &result {
        Ok(()) => ("ok", "ok. 1 passed; 0 failed"),
        Err(_) => ("FAILED", "FAILED. 0 passed; 1 failed"),
    };
    writeln!(stdout, "test {name} ... {outcome}")?;
    writeln!(stdout, "\ntest result: {summary}; 0 ignored; 0 measured; {skipped} filtered out; finished in {elapsed:.2}s\n")?;
    drop(stdout);
    result.with_context(|| format!("{name} failed"))
}
