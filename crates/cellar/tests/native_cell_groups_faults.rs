// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! CG-15 transition history and owned process-kill qualification.
#![allow(clippy::disallowed_methods)]

use anyhow::{ensure, Context as _, Result};
use cellar::application::consensus::verification::cell_groups::*;
use cellar::sdk::{consensus::*, *};
use managed_fixture::{fault, request, start_node, Fixture, TIMEOUT};
use std::{
    sync::{atomic::Ordering, Arc},
    time::Duration,
};

// Other native targets select the shared transition fixture entry points.
#[allow(dead_code)]
#[path = "support/cell_group_transition_context.rs"]
mod bootstrap;
#[path = "support/cell_group_managed_fixture.rs"]
pub mod managed_fixture;
#[path = "support/cell_group_rustfs_operator.rs"]
mod rustfs_operator;
#[path = "support/cell_group_host_context.rs"]
mod source_fixture;
#[path = "support/raft_storage_fault.rs"]
pub mod storage_fault;

pub use source_fixture::runtime_fixture::catalog_fault;
pub use source_fixture::rustfs;

// This is the native transition portion of the CG-15 history oracle. The
// multi-family and physical campaign evidence has its own admission gate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_split_history_rejects_cross_cell_loss_materialized() -> Result<()> {
    managed_split_history(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_split_history_rejects_cross_cell_loss_extents() -> Result<()> {
    managed_split_history(true).await
}

async fn managed_split_history(rooted: bool) -> Result<()> {
    Box::pin(bootstrap::transition::restart::qualify(
        rooted,
        Arc::new(fault::Store::default()),
    ))
    .await
    .with_context(|| format!("managed split history oracle, extents={rooted}"))
}

// The crash fixture waits for the named on-disk cut, checks the child died by
// SIGKILL, and reopens that child's disks to validate the original closure.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn group_install_and_membership_survive_process_crash() -> Result<()> {
    for rooted in [false, true] {
        Box::pin(source_fixture::group_install_and_membership_crash(rooted))
            .await
            .with_context(|| format!("install and membership process cuts, extents={rooted}"))?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "owned process-kill child for group_install_and_membership_survive_process_crash"]
async fn seed_process_fixture() -> Result<()> {
    source_fixture::group_seed_crash_child().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "owned process-kill child for group_install_and_membership_survive_process_crash"]
async fn membership_process_fixture() -> Result<()> {
    source_fixture::group_membership_crash_child().await
}

// Kills hold a creation's or command's callback before its proposal, hold the
// leader's publication after the write commits, or follow the acknowledgement.
// All three voters reopen from retained disks; exact retries never re-execute
// a committed callback.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn registered_writes_survive_process_crash() -> Result<()> {
    for rooted in [false, true] {
        Box::pin(source_fixture::group_enrollment_crash(rooted))
            .await
            .with_context(|| format!("registered write process cuts, extents={rooted}"))?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "owned process-kill child for registered_writes_survive_process_crash"]
async fn enrollment_process_fixture() -> Result<()> {
    source_fixture::group_enrollment_crash_child().await
}
