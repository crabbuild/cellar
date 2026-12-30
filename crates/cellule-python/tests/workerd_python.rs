// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use anyhow::Result;
use cellule_python::{EventKind, Options, PythonRuntime, Source};
#[path = "../../cellule-javascript/tests/support/native.rs"]
mod native;
#[path = "../../cellule/tests/support/workerd.rs"]
mod workerd;

fn main() -> Result<()> {
    let source = Source::new(include_str!("workerd_python.py"), "workerd_python.py")
        .events([EventKind::Fetch])
        .cell_events("Counter", [EventKind::Fetch]);
    // SAFETY: this standalone test initializes CPython once on its main thread.
    let report = unsafe {
        PythonRuntime::run(Options::default(), source, |application, monitor| {
            workerd::check(application, "python", |outcome| {
                monitor.record_node(outcome)
            })
        })
    }?;
    anyhow::ensure!(report.complete(), "Python teardown incomplete");
    Ok(())
}
