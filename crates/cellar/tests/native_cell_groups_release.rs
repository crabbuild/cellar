// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! CG-16 public cutover regressions. Deployment and primitive evidence is
//! checked independently by plan.py at the same revision as these tests.
#![allow(clippy::disallowed_methods)]
use anyhow::{ensure, Result};
use std::{path::Path, process::Command, sync::Arc};

#[path = "support/raft_catalog_fault.rs"]
pub mod catalog_fault;
#[path = "support/cell_group_public_counter.rs"]
mod counter;
#[path = "support/cell_group_managed_fixture.rs"]
pub mod managed_fixture;
#[path = "support/native_daemon_counter.rs"]
pub mod native_daemon_counter;
#[path = "support/raft_storage_fault.rs"]
pub mod storage_fault;

#[test]
fn no_legacy_per_cell_consensus_path() -> Result<()> {
    // Both occupancies execute the same example callback, which verifies
    // the selected logical history and original decision on each GET.
    for single in [true, false] {
        counter::counter_process(single)?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn public_group_operations_end_to_end() -> Result<()> {
    Box::pin(managed_fixture::requests::run_native()).await?;
    Box::pin(managed_fixture::requests::split_repairs_only_overlap()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn release_all_modes_and_shutdown() -> Result<()> {
    use native_daemon_counter::{run, DurabilityMode};
    for mode in [DurabilityMode::Bucket, DurabilityMode::Fleet] {
        Box::pin(run(mode)).await?;
    }
    Box::pin(managed_fixture::maintenance::run_public(|_| {
        Ok(Arc::new(catalog_fault::Store::default()))
    }))
    .await
}

#[test]
fn release_evidence_single_source() -> Result<()> {
    let plan =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/design/multi-raft/cell-groups");
    // Run the validator's positive and negative controls without recursively
    // requiring this test's own finished release record.
    let output = Command::new("python3").current_dir(plan)
        .args(["-m", "unittest",
            "test_plan.PlanTests.test_release_covers_all_executable_paths_and_plan_only_commits",
            "test_plan.PlanTests.test_release_envelope_uses_validated_task_and_profile_evidence_at_one_source",
            "test_plan.PlanTests.test_release_commands_repeat_every_exact_case",
        ]).output()?;
    let log = String::from_utf8_lossy(&output.stderr);
    ensure!(
        output.status.success() && log.contains("Ran 3 tests") && log.trim_end().ends_with("OK"),
        "release validator controls failed: {log}"
    );
    Ok(())
}
