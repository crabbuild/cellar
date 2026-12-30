// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use anyhow::{ensure, Context as _, Result};
use std::{io::Write as _, time::Instant};

#[allow(dead_code)] // The shared binding target selects its named case directly.
pub fn run(cases: &[(&str, bool)], qualify: impl FnOnce(bool) -> Result<()>) -> Result<()> {
    run_named(cases, |name| qualify(name.starts_with("rustfs_")))
}

/// libtest's command line and output, enough for `cargo test` filters and for
/// `tools/multi-raft/cell_groups.py`: `--list`, `--ignored`, `--exact` and
/// name filters. Other flags are accepted and ignored.
pub fn run_named(cases: &[(&str, bool)], qualify: impl FnOnce(&str) -> Result<()>) -> Result<()> {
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
    let selected: Vec<_> = cases
        .iter()
        .copied()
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
    let skipped = cases.len() - runnable.len();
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
    let result = qualify(name);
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
