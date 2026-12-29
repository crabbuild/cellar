// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Public SDK/process acceptance. Other CG-07 gates remain separate requirements.
#![allow(clippy::disallowed_methods)]

use anyhow::{ensure, Result};
#[path = "support/cell_group_public_counter.rs"]
mod counter;
use counter::counter_process;
use std::{path::Path, process::Command};

#[path = "support/raft_catalog_fault.rs"]
pub mod catalog_fault;

#[path = "support/raft_storage_fault.rs"]
pub mod storage_fault;

#[path = "support/cell_group_managed_fixture.rs"]
pub mod managed_fixture;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ingress_cannot_cross_cell_authority() -> Result<()> {
    Box::pin(managed_fixture::requests::run_native()).await
}

#[path = "support/native_daemon_counter.rs"]
pub mod native_daemon_counter;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn feature_off_fleet_contract_unchanged() -> Result<()> {
    use native_daemon_counter::DurabilityMode;
    for mode in [DurabilityMode::Bucket, DurabilityMode::Fleet] {
        Box::pin(native_daemon_counter::run(mode)).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_group_lifecycle() -> Result<()> {
    Box::pin(managed_fixture::maintenance::run_public(|_| {
        Ok(std::sync::Arc::new(managed_fixture::fault::Store::default()))
    }))
    .await
}

#[path = "support/cell_group_rustfs.rs"]
pub mod rustfs;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires explicit owned RustFS endpoint, bucket and isolated prefix"]
async fn rustfs_managed_group_lifecycle() -> Result<()> {
    Box::pin(managed_fixture::maintenance::run_public(|rooted| {
        Ok(std::sync::Arc::new(managed_fixture::fault::Store::around(
            rustfs::store("public-managed-lifecycle", rooted)?,
        )))
    }))
    .await
}

#[test]
fn harness_rejects_stale_binary() -> Result<()> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let output = Command::new("python3")
        .args(["-m", "unittest", "test_raft_run.Freshness"])
        .current_dir(root.join("tools/perf"))
        .output()?;
    ensure!(
        output.status.success(),
        "image refusal cases failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

#[test]
fn sdk_many_cells_share_group() -> Result<()> {
    counter_process(false)
}

#[test]
fn occupancy_one_uses_shared_path() -> Result<()> {
    counter_process(true)
}

#[path = "support/cell_group_slow_leader.rs"]
mod slow_leader;
