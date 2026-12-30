// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

#![allow(clippy::disallowed_methods)]
mod ordinary_cell_queue;

use anyhow::{ensure, Result};
use cellule_python::{EventKind, Options, PythonRuntime, Source};

fn main() -> Result<()> {
    let source =
        Source::new(include_str!("cell_queue.py"), "cell_queue.py").events([EventKind::Fetch]);
    // SAFETY: This is the process main thread. Start host workers only inside
    // the callback after exclusive interpreter initialization has completed.
    let report = unsafe {
        PythonRuntime::run(Options::default(), source, |app, _| {
            ordinary_cell_queue::run("python", app)
        })
    }?;
    ensure!(report.complete(), "incomplete Python shutdown");
    Ok(())
}
