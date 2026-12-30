// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Invoke the independent evidence reader, never a command from a report.
use anyhow::{ensure, Context, Result};
use std::{path::Path, process::Command};

#[allow(clippy::disallowed_methods)]
pub fn verify(case: &str) -> Result<()> {
    let record = std::env::var("CELLULE_CELL_GROUPS_CAMPAIGN_RECORD")
        .context("set CELLULE_CELL_GROUPS_CAMPAIGN_RECORD to a repository-relative input record")?;
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let output = Command::new("python3")
        .current_dir(root)
        .args([
            "tools/multi-raft/release/plan.py",
            "campaign-case",
            case,
            &record,
        ])
        .output()?;
    ensure!(
        output.status.success()
            && String::from_utf8_lossy(&output.stdout).trim()
                == format!("Verified campaign case {case}"),
        "campaign refused: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}
