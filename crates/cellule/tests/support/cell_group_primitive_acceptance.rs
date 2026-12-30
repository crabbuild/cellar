// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Shared CG-17 acceptance-driver checks. A named test passing never stands in
//! for a case oracle: each driver states and checks its complete evidence.
use anyhow::{ensure, Context as _, Result};
use std::{
    path::{Path, PathBuf},
    process::Command,
};

pub(crate) fn repository() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// Run a repository Python tool and return its standard output.
pub(crate) fn python(arguments: &[&str]) -> Result<String> {
    let output = Command::new("python3")
        .arg("-B")
        .args(arguments)
        .env("PYTHONDONTWRITEBYTECODE", "1")
        .current_dir(repository())
        .output()
        .with_context(|| format!("run {}", arguments.join(" ")))?;
    ensure!(
        output.status.success(),
        "{} failed: {}",
        arguments.join(" "),
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(String::from_utf8(output.stdout)?)
}

/// Run an independent Python oracle. It must select tests and skip none.
pub(crate) fn python_tests(directory: &str, selection: &[&str]) -> Result<usize> {
    let output = Command::new("python3")
        .args(["-B", "-m", "unittest"])
        .args(selection)
        .env("PYTHONDONTWRITEBYTECODE", "1")
        .current_dir(repository().join(directory))
        .output()
        .context("run the Python oracle")?;
    let summary = String::from_utf8_lossy(&output.stderr);
    ensure!(output.status.success(), "Python oracle failed: {summary}");
    selected(&summary)
}

/// unittest's summary must report a nonzero count and a bare `OK`.
pub(crate) fn selected(summary: &str) -> Result<usize> {
    let count = summary.lines().find_map(|line| {
        line.strip_prefix("Ran ")?
            .split_once(" test")?
            .0
            .parse::<usize>()
            .ok()
    });
    match count {
        Some(count) if count > 0 && summary.trim_end().ends_with("\nOK") => Ok(count),
        _ => anyhow::bail!("Python oracle must select nonzero tests without skips"),
    }
}
