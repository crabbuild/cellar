// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use cellule::raft::hosting::RaftExtentOptions;
use cellule_ltx::{
    internal::{NodeExtentStore, StoreError},
    DirectFileSystem,
};

#[test]
fn writer_disk_bank_admits_bounded_overlap_and_releases_physical_ownership() -> Result<()> {
    // Without parked writers, only commands in flight hold workspaces.
    let mut host = RaftHostOptions {
        warm_writers: 0,
        ..Default::default()
    };
    host.images.max_bytes = 128 * 1024 * 1024;
    host.execution.max_image_bytes = host.images.max_bytes / 8;
    let bounds = RootPrivateOptions::workspace_bounds(host.execution)?;
    let charge = bounds.reservation()?;
    let directory = tempfile::tempdir()?;
    // The control bank has room for one workspace, so it must refuse overlap.
    let mut single = raft_limits::extents(&host)?;
    single.inventory.max_bytes = charge * 2 - 1;
    let control = NodeExtentStore::open(
        directory.path().join("single"),
        Arc::new(DirectFileSystem),
        single.inventory,
    )?;
    let first = control.create_workspace([1; 32], bounds)?;
    assert!(matches!(
        control.create_workspace([2; 32], bounds),
        Err(StoreError::Limit)
    ));
    drop(first);
    assert_eq!(control.usage()?.workspaces, 0);

    let options = extents(&host)?;
    let store = NodeExtentStore::open(
        directory.path().join("overlap"),
        Arc::new(DirectFileSystem),
        options.inventory,
    )?;
    let mut retained = Vec::new();
    for slot in 1..=WRITER_WORKSPACES {
        retained.push(store.create_workspace([u8::try_from(slot)?; 32], bounds)?);
    }
    assert_eq!(options.inventory.max_workspaces, WRITER_WORKSPACES);
    assert_eq!(store.usage()?.workspaces, WRITER_WORKSPACES);
    assert_eq!(store.usage()?.bytes, charge * WRITER_WORKSPACES as u64);
    assert!(matches!(
        store.create_workspace([64; 32], bounds),
        Err(StoreError::Limit)
    ));
    drop(retained.pop().context("retained workspace")?);
    let replacement = store.create_workspace([64; 32], bounds)?;
    drop(replacement);
    drop(retained);
    assert_eq!(store.usage()?.workspaces, 0);
    assert_eq!(store.usage()?.bytes, 0);
    assert!(!store.usage()?.quarantined);
    Ok(())
}

#[test]
fn workflow_groups_admit_planned_creations_beside_frozen_cells() -> Result<()> {
    // Without creations a group holds exactly its frozen cells.
    assert_eq!(group_capacity(64, 16, 0)?, 64);
    // 1,024 seeds in 16 groups with three batches of 1,024 creations: four
    // times the mean share of 192 plus 64.
    assert_eq!(group_capacity(64, 16, 3 * 1024)?, 64 + 4 * 192 + 64);
    // 256 groups of four: the headroom far exceeds the mean of 12.
    assert_eq!(group_capacity(4, 256, 3 * 1024)?, 4 + 4 * 12 + 64);
    // Headroom never exceeds every creation landing in one group.
    assert_eq!(group_capacity(8, 3, 24)?, 8 + 24);
    assert!(group_capacity(8, 0, 24).is_err());
    Ok(())
}

#[test]
fn route_hints_stay_within_the_route_cache() {
    assert_eq!(route_hints(1024, 24, 0), 1024);
    assert_eq!(route_hints(1024, 1024, 0), 2048);
    // 1,024 Workflow seeds and 3,072 creations reach the cache's maximum.
    assert_eq!(route_hints(1024, 1024, 3 * 1024), MAX_CACHED_ROUTES);
    assert_eq!(route_hints(1024, 4096, 4096), MAX_CACHED_ROUTES);
}

#[test]
fn extent_roots_cover_every_planned_cell() -> Result<()> {
    let configured = RaftExtentOptions::default().inventory.max_roots;
    // The default already covers frozen populations of up to 2,048 cells.
    assert_eq!(extent_roots(configured, 1024, 0)?, configured);
    // 1,024 Workflow seeds and three batches of 1,024 creations fill the
    // default exactly; each node needs room beyond one root per cell.
    assert_eq!(configured, 4096);
    assert_eq!(extent_roots(configured, 1024, 3 * 1024)?, 2 * 4096);
    assert_eq!(extent_roots(16_384, 1024, 3 * 1024)?, 16_384);
    assert!(extent_roots(configured, usize::MAX, 1).is_err());
    Ok(())
}
