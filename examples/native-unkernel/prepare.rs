// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Offline setup must use the executable that will actually boot the guest.
use anyhow::{ensure, Result};
use cellule_container::unkernel::Image;
use std::path::Path;

#[allow(clippy::disallowed_methods)] // Offline setup, before a node or worker starts.
pub(super) fn kernel(kernel: &Path, directory: &Path, cpus: u32) -> Result<()> {
    let bytes = std::fs::read(kernel)?;
    let load = || Image::compile_cached_with_cpus(&bytes, directory, cpus);
    let hit = load()?.cache_hit();
    // Successful compilation alone does not prove that cache insertion worked.
    // Drop the first engine before checking persistence with a second one.
    if !hit {
        ensure!(
            load()?.cache_hit(),
            "Wasmtime did not persist the compiled kernel"
        );
    }
    let result = serde_json::json!({"prepared": true, "already_cached": hit});
    cellule::cli_output::Output::new(cellule::cli_output::Format::Text)
        .line(format_args!("{result}"))
}
