// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Physical source-seal and host fixtures shared by native integration targets.
#![allow(clippy::disallowed_methods)]
// Common engine fixture helpers are selected by several independent targets.
#![allow(dead_code, unused_imports)]
#[path = "cell_group_archive_store.rs"]
mod archive_store;
#[path = "cell_group_checkpoint.rs"]
mod checkpoint_fixture;
use crate::storage_fault as fault;
#[path = "raft_ltx_fixture.rs"]
mod images;
#[path = "cell_group_runtime.rs"]
pub mod runtime_fixture;
include!("cell_group_engine_fixture.rs");
#[path = "cell_group_rustfs.rs"]
pub mod rustfs;

pub(crate) async fn sealed_source_archives_require_exact_live_holds() -> Result<()> {
    for rooted in [false, true] {
        Box::pin(runtime_fixture::sealed_source_archives(
            rooted,
            Arc::new(object_store::memory::InMemory::new()),
        ))
        .await?;
    }
    Ok(())
}

pub(crate) async fn rustfs_sealed_source_archives() -> Result<()> {
    for rooted in [false, true] {
        Box::pin(runtime_fixture::sealed_source_archives(
            rooted,
            rustfs::store("sealed-source-archives", rooted)?,
        ))
        .await?;
    }
    Ok(())
}

pub(crate) async fn source_seal_blocks_delayed_work() -> Result<()> {
    Box::pin(runtime_fixture::source_seal_blocks_delayed_work()).await
}

pub(crate) async fn namespace_host_many_cells_share_one_physical_group() -> Result<()> {
    for rooted in [false, true] {
        Box::pin(runtime_fixture::host_many_cells(rooted)).await?;
    }
    Ok(())
}

pub(crate) async fn namespace_host_query_cancellation_retains_physical_join() -> Result<()> {
    for rooted in [false, true] {
        Box::pin(runtime_fixture::host_query_shutdown(rooted)).await?;
    }
    Ok(())
}

pub(crate) async fn namespace_host_bounds_identity_and_enrollment_deadline() -> Result<()> {
    for rooted in [false, true] {
        Box::pin(runtime_fixture::host_registration_and_deadline(rooted)).await?;
    }
    Ok(())
}

pub(crate) async fn group_install_and_membership_crash(rooted: bool) -> Result<()> {
    Box::pin(runtime_fixture::seed_crash(rooted)).await?;
    Box::pin(runtime_fixture::membership_crash(rooted)).await
}

pub(crate) async fn group_seed_crash_child() -> Result<()> {
    Box::pin(runtime_fixture::seed_process_fixture()).await
}

pub(crate) async fn group_membership_crash_child() -> Result<()> {
    Box::pin(runtime_fixture::membership_process_fixture()).await
}

pub(crate) async fn group_enrollment_crash(rooted: bool) -> Result<()> {
    Box::pin(runtime_fixture::enrollment_crash(rooted)).await
}

pub(crate) async fn group_enrollment_crash_child() -> Result<()> {
    Box::pin(runtime_fixture::enrollment_process_fixture()).await
}

pub(crate) async fn reclaim_on_rustfs(rooted: bool) -> Result<()> {
    runtime_fixture::physical_log_reclamation(rooted, rustfs::store("faults-reclaim", rooted)?)
        .await
}

pub(crate) async fn local_primitives_survive_leader_transfer() -> Result<()> {
    for rooted in [false, true] {
        Box::pin(runtime_fixture::host_local_primitives(rooted)).await?;
    }
    Ok(())
}
