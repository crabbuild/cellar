// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Shared immutable/private file admission and actual named-file lifetime.
#![allow(clippy::disallowed_methods)]
#[path = "support/stream_snapshot_files.rs"]
mod bounded_files;

use bounded_files::BoundedFiles;
use cellule_ltx::{
    internal::{
        CacheLimits, ExtentId, ExtentManifest, ExtentWorkspace, Geometry, ImageBinding,
        NodeExtentLimits, NodeExtentStore, StoreError, WorkspaceBounds, WorkspaceOptions,
        EXTENT_BYTES,
    },
    stream_snapshot::{ScratchLimits, ScratchPool},
    DirectFileSystem, FileSystem,
};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

fn retained_directory() -> tempfile::TempDir {
    let mut directory = tempfile::tempdir().unwrap();
    directory.disable_cleanup(true);
    eprintln!(
        "retained workspace admission disk: {}",
        directory.path().display()
    );
    directory
}

fn bounds() -> WorkspaceBounds {
    WorkspaceBounds {
        image_bytes: 1024 * 1024,
        wal_bytes: 1024 * 1024,
        capture_bytes: 1024 * 1024,
    }
}

fn files(directory: &std::path::Path) -> Arc<BoundedFiles> {
    Arc::new(BoundedFiles {
        directory: directory.to_path_buf(),
        metrics: Arc::default(),
    })
}

#[test]
fn immutable_objects_and_workspaces_share_admission_before_source_or_directory_io() {
    let directory = retained_directory();
    let bounds = bounds();
    let charge = bounds.reservation().unwrap();
    let store = NodeExtentStore::open(
        directory.path().join("store"),
        Arc::new(DirectFileSystem),
        NodeExtentLimits {
            max_bytes: charge,
            max_workspaces: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let workspace = store.create_workspace([1; 32], bounds).unwrap();
    assert_eq!(store.usage().unwrap().workspace_bytes, charge);
    assert!(matches!(
        store.create_workspace([1; 32], bounds),
        Err(StoreError::Busy)
    ));
    assert!(matches!(
        store.create_workspace([2; 32], bounds),
        Err(StoreError::Limit)
    ));
    assert_eq!(
        std::fs::read_dir(directory.path().join("store"))
            .unwrap()
            .count(),
        2
    );
    let calls = AtomicUsize::new(0);
    assert!(matches!(
        store.put_extent(ExtentId::of(b"data").unwrap(), |_, _| {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(b"data".to_vec())
        }),
        Err(StoreError::Limit)
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let held = workspace.clone();
    let path = workspace.directory().to_path_buf();
    drop(workspace);
    assert!(path.exists());
    assert_eq!(store.usage().unwrap().bytes, charge);
    drop(held);
    assert!(!path.exists());
    assert_eq!(store.usage().unwrap().bytes, 0);
    let next = store.create_workspace([2; 32], bounds).unwrap();
    assert!(store.owns_workspace(&next));
    let other = NodeExtentStore::open(
        directory.path().join("other"),
        Arc::new(DirectFileSystem),
        Default::default(),
    )
    .unwrap();
    assert!(!other.owns_workspace(&next));
}

#[test]
fn workspace_creation_reuses_only_the_open_inventory_ancestor_barriers() {
    let directory = retained_directory();
    let files = files(directory.path());
    let path = directory.path().join("nested/store");
    let store = NodeExtentStore::open(path.clone(), files.clone(), Default::default()).unwrap();
    let before = files.metrics.dir_sync_calls.load(Ordering::Acquire);
    let workspace = store.create_workspace([1; 32], bounds()).unwrap();
    assert_eq!(
        files.metrics.dir_sync_calls.load(Ordering::Acquire) - before,
        2,
        "workspace creation must sync its child and owned parent, without resyncing durable ancestors"
    );
    assert!(workspace.directory().is_dir());
    let retained = workspace.clone();
    drop(workspace);
    assert_eq!(store.usage().unwrap().workspaces, 1);
    drop(retained);
    assert_eq!(store.usage().unwrap().workspaces, 0);
    drop(store);
    // Restart must establish its own ancestor barriers before issuing another
    // workspace. A pathname or an observation from a former owner is no proof.
    let before = files.metrics.dir_sync_calls.load(Ordering::Acquire);
    let store = NodeExtentStore::open(path, files.clone(), Default::default()).unwrap();
    assert!(files.metrics.dir_sync_calls.load(Ordering::Acquire) > before);
    let before = files.metrics.dir_sync_calls.load(Ordering::Acquire);
    drop(store.create_workspace([2; 32], bounds()).unwrap());
    assert_eq!(
        files.metrics.dir_sync_calls.load(Ordering::Acquire) - before,
        3,
        "creation barriers and the final deletion barrier must remain"
    );
}

#[test]
fn disposable_mount_is_exclusive_charged_and_distinct_from_durable_storage() {
    let directory = retained_directory();
    let path = directory.path().join("store");
    let scratch = path.join("disposable");
    std::fs::create_dir_all(&scratch).unwrap();
    let files = files(directory.path());
    let open = || {
        NodeExtentStore::open_serialized(
            path.clone(),
            files.clone(),
            NodeExtentLimits {
                max_workspaces: 2,
                ..Default::default()
            },
        )
    };
    let store = open().unwrap();
    let private = store.create_growing_workspace([1; 32], bounds()).unwrap();
    let durable = store.create_workspace([2; 32], bounds()).unwrap();
    assert_eq!(private.directory().parent(), Some(scratch.as_path()));
    assert_eq!(durable.directory().parent(), Some(path.as_path()));
    assert_eq!(
        store.usage().unwrap().workspace_bytes,
        bounds().initial_reservation().unwrap() + bounds().reservation().unwrap()
    );
    assert!(matches!(
        store.create_disposable_workspace([1; 32], bounds()),
        Err(StoreError::Busy)
    ));
    assert!(matches!(
        store.create_disposable_workspace([3; 32], bounds()),
        Err(StoreError::Limit)
    ));
    assert!(NodeExtentStore::open(scratch.clone(), files.clone(), Default::default()).is_err());
    let stale = private.directory().to_owned();
    drop(durable);
    files.metrics.fail_dir_sync.store(true, Ordering::Release);
    drop(private);
    assert!(store.usage().unwrap().quarantined);
    assert_eq!(
        store.usage().unwrap().workspace_bytes,
        bounds().initial_reservation().unwrap()
    );
    drop(store);
    files.metrics.fail_dir_sync.store(false, Ordering::Release);
    std::fs::create_dir(&stale).unwrap();
    std::fs::write(stale.join("working.sqlite"), b"torn").unwrap();
    let unknown = scratch.join("unexpected");
    std::fs::write(&unknown, b"unowned").unwrap();
    assert!(matches!(open(), Err(StoreError::Layout)));
    assert!(stale.exists());
    std::fs::remove_file(unknown).unwrap();
    let reopened = open().unwrap();
    assert!(!stale.exists());
    assert_eq!(reopened.usage().unwrap().workspace_bytes, 0);
}

#[test]
fn an_idle_workspace_charges_its_files_and_reserves_its_bounds_before_resuming() {
    const MIB: u64 = 1024 * 1024;
    let directory = retained_directory();
    let full = bounds().reservation().unwrap();
    let store = NodeExtentStore::open(
        directory.path().join("store"),
        Arc::new(DirectFileSystem),
        NodeExtentLimits {
            max_bytes: full + 2 * MIB,
            ..Default::default()
        },
    )
    .unwrap();
    let charged = || store.usage().unwrap().workspace_bytes;
    let parked = store.create_growing_workspace([1; 32], bounds()).unwrap();
    assert_eq!(charged(), full);
    assert!(matches!(
        store.create_growing_workspace([2; 32], bounds()),
        Err(StoreError::Limit)
    ));
    let mut released = store.workspace_releases();
    released.mark_unchanged();
    parked.idle(MIB / 2).unwrap();
    assert!(released.has_changed().unwrap());
    let idle = charged();
    assert!((MIB / 2..=2 * MIB).contains(&idle));
    assert!(matches!(parked.idle(0), Err(StoreError::Busy)));

    // Another writer may use the refund. The parked one then stays idle.
    let active = store.create_growing_workspace([2; 32], bounds()).unwrap();
    assert_eq!(charged(), full + idle);
    assert!(matches!(parked.resume(), Err(StoreError::Limit)));
    assert_eq!(charged(), full + idle);
    drop(active);
    parked.resume().unwrap();
    parked.resume().unwrap();
    assert_eq!(charged(), full);

    // Files never charge more while idle than while active.
    parked.idle(u64::MAX / 2).unwrap();
    assert_eq!(charged(), full);
    parked.resume().unwrap();
    parked.idle(0).unwrap();
    drop(parked);
    let usage = store.usage().unwrap();
    assert_eq!((usage.workspaces, usage.workspace_bytes), (0, 0));
    assert!(!usage.quarantined);
}

#[cfg(unix)]
#[test]
fn disposable_mount_rejects_symlinks_before_cleanup() {
    let directory = retained_directory();
    let path = directory.path().join("store");
    let target = directory.path().join("outside");
    std::fs::create_dir(&path).unwrap();
    std::fs::create_dir(&target).unwrap();
    std::os::unix::fs::symlink(&target, path.join("disposable")).unwrap();
    assert!(matches!(
        NodeExtentStore::open_serialized(path, Arc::new(DirectFileSystem), Default::default()),
        Err(StoreError::Layout)
    ));
    assert!(!target.join("extents.lock").exists());
}

#[test]
fn deletion_sync_covers_only_removals_registered_before_it_started() {
    use cellule_ltx::internal::WorkspaceCleanup;
    let directory = retained_directory();
    let files = files(directory.path());
    let store = NodeExtentStore::open(
        directory.path().join("store"),
        files.clone(),
        NodeExtentLimits {
            max_workspaces: 3,
            ..Default::default()
        },
    )
    .unwrap();
    let before = files.metrics.dir_sync_calls.load(Ordering::Acquire);
    let mut first = store
        .create_disposable_workspace([1; 32], bounds())
        .unwrap();
    let mut second = store
        .create_disposable_workspace([2; 32], bounds())
        .unwrap();
    let mut third = store
        .create_disposable_workspace([3; 32], bounds())
        .unwrap();
    let ready = Arc::new(std::sync::Barrier::new(3));
    for workspace in [&mut second, &mut third] {
        let ready = ready.clone();
        workspace
            .observe_cleanup(move |event| {
                if event == WorkspaceCleanup::WaitingForSync {
                    ready.wait();
                }
            })
            .unwrap();
    }
    let (tx, rx) = std::sync::mpsc::channel();
    let held = store.clone();
    first
        .observe_cleanup(move |event| {
            if event == WorkspaceCleanup::Syncing {
                tx.send(()).unwrap();
                ready.wait();
                assert_eq!(
                    held.usage().unwrap().workspace_bytes,
                    bounds().reservation().unwrap() * 3
                );
            }
        })
        .unwrap();
    std::thread::scope(|threads| {
        threads.spawn(move || drop(first));
        rx.recv_timeout(std::time::Duration::from_secs(10)).unwrap();
        threads.spawn(move || drop(second));
        threads.spawn(move || drop(third));
    });
    assert_eq!(
        files.metrics.dir_sync_calls.load(Ordering::Acquire) - before,
        2
    );
    assert_eq!(store.usage().unwrap().workspace_bytes, 0);
    assert!(!store.usage().unwrap().quarantined);
}

#[test]
fn disposable_creation_keeps_full_admission_and_synced_physical_release() {
    let directory = retained_directory();
    let files = files(directory.path());
    let charge = bounds().reservation().unwrap();
    let path = directory.path().join("store");
    let store = NodeExtentStore::open(
        path.clone(),
        files.clone(),
        NodeExtentLimits {
            max_bytes: charge,
            max_workspaces: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let before = files.metrics.dir_sync_calls.load(Ordering::Acquire);
    let workspace = store
        .create_disposable_workspace([1; 32], bounds())
        .unwrap();
    assert_eq!(files.metrics.dir_sync_calls.load(Ordering::Acquire), before);
    let usage = store.usage().unwrap();
    assert_eq!(
        (usage.bytes, usage.workspace_bytes, usage.workspaces),
        (charge, charge, 1)
    );
    assert_eq!((usage.objects, usage.roots), (0, 0));
    assert!(matches!(
        store.create_disposable_workspace([1; 32], bounds()),
        Err(StoreError::Busy)
    ));
    assert!(matches!(
        store.create_disposable_workspace([2; 32], bounds()),
        Err(StoreError::Limit)
    ));
    assert_eq!(std::fs::read_dir(&path).unwrap().count(), 2);
    let private = workspace.directory().to_path_buf();
    let retained = workspace.retention();
    drop(workspace);
    assert!(private.is_dir());
    assert_eq!(store.usage().unwrap().workspace_bytes, charge);
    assert_eq!(files.metrics.dir_sync_calls.load(Ordering::Acquire), before);
    drop(retained);
    assert!(!private.exists());
    assert_eq!(
        files.metrics.dir_sync_calls.load(Ordering::Acquire) - before,
        1
    );
    let usage = store.usage().unwrap();
    assert_eq!(
        (usage.bytes, usage.workspace_bytes, usage.workspaces),
        (0, 0, 0)
    );
}

#[test]
fn disposable_failed_release_preserves_charge_and_quarantines_until_reopen() {
    for fault in 0..3 {
        let directory = retained_directory();
        let files = files(directory.path());
        let path = directory.path().join("store");
        let store = NodeExtentStore::open(path.clone(), files.clone(), Default::default()).unwrap();
        let workspace = store
            .create_disposable_workspace([1; 32], bounds())
            .unwrap();
        std::fs::write(workspace.directory().join("working.sqlite"), b"private").unwrap();
        match fault {
            0 => files.metrics.fail_remove.store(true, Ordering::Release),
            1 => files.metrics.fail_dir_sync.store(true, Ordering::Release),
            _ => files
                .metrics
                .fail_dir_remove_after
                .store(true, Ordering::Release),
        }
        drop(workspace);
        let usage = store.usage().unwrap();
        assert!(usage.quarantined);
        assert_eq!(
            (usage.workspaces, usage.workspace_bytes),
            (1, bounds().reservation().unwrap())
        );
        assert!(matches!(
            store.create_disposable_workspace([2; 32], bounds()),
            Err(StoreError::Quarantined)
        ));
        files.metrics.fail_remove.store(false, Ordering::Release);
        files.metrics.fail_dir_sync.store(false, Ordering::Release);
        files
            .metrics
            .fail_dir_remove_after
            .store(false, Ordering::Release);
        drop(store);
        let recovered = NodeExtentStore::open(path, files, Default::default()).unwrap();
        let usage = recovered.usage().unwrap();
        assert_eq!((usage.workspaces, usage.workspace_bytes), (0, 0));
        assert!(!usage.quarantined);
    }
}

#[test]
fn workspace_child_and_parent_sync_failures_keep_the_full_reservation() {
    for barrier in [1, 2] {
        let directory = retained_directory();
        let files = files(directory.path());
        let path = directory.path().join("store");
        let store = NodeExtentStore::open(path.clone(), files.clone(), Default::default()).unwrap();
        files
            .metrics
            .fail_dir_sync_countdown
            .store(barrier, Ordering::Release);
        assert!(store.create_workspace([1; 32], bounds()).is_err());
        let usage = store.usage().unwrap();
        assert!(usage.quarantined);
        assert_eq!(usage.workspaces, 1);
        assert_eq!(usage.workspace_bytes, bounds().reservation().unwrap());
        assert!(matches!(
            store.create_workspace([2; 32], bounds()),
            Err(StoreError::Quarantined)
        ));
        drop(store);
        let recovered = NodeExtentStore::open(path, files, Default::default()).unwrap();
        assert_eq!(recovered.usage().unwrap().workspace_bytes, 0);
        assert_eq!(recovered.usage().unwrap().workspaces, 0);
        assert!(!recovered.usage().unwrap().quarantined);
    }
}

#[test]
fn failed_cleanup_or_deletion_sync_retains_the_whole_charge_until_reopen() {
    for fault in 0..3 {
        let directory = retained_directory();
        let files = files(directory.path());
        let path = directory.path().join("store");
        let store = NodeExtentStore::open(path.clone(), files.clone(), Default::default()).unwrap();
        let workspace = store.create_workspace([1; 32], bounds()).unwrap();
        std::fs::write(workspace.directory().join("working.sqlite"), b"private").unwrap();
        match fault {
            0 => files.metrics.fail_remove.store(true, Ordering::Release),
            1 => files.metrics.fail_dir_sync.store(true, Ordering::Release),
            _ => files
                .metrics
                .fail_dir_remove_after
                .store(true, Ordering::Release),
        }
        drop(workspace);
        let usage = store.usage().unwrap();
        assert!(usage.quarantined);
        assert_eq!(usage.workspace_bytes, bounds().reservation().unwrap());
        assert!(matches!(
            store.create_workspace([2; 32], bounds()),
            Err(StoreError::Quarantined)
        ));
        drop(store);
        let recovered = NodeExtentStore::open(path, files, Default::default()).unwrap();
        assert_eq!(recovered.usage().unwrap().bytes, 0);
        assert_eq!(recovered.usage().unwrap().workspaces, 0);
        assert!(!recovered.usage().unwrap().quarantined);
    }
}

#[test]
fn uncertain_directory_creation_remains_charged_and_restart_discards_it() {
    let directory = retained_directory();
    let files = files(directory.path());
    let path = directory.path().join("store");
    let store = NodeExtentStore::open(path.clone(), files.clone(), Default::default()).unwrap();
    files.metrics.fail_dir_sync.store(true, Ordering::Release);
    assert!(store.create_workspace([1; 32], bounds()).is_err());
    assert!(store.usage().unwrap().quarantined);
    assert_eq!(
        store.usage().unwrap().workspace_bytes,
        bounds().reservation().unwrap()
    );
    drop(store);
    let recovered = NodeExtentStore::open(path, files, Default::default()).unwrap();
    assert_eq!(recovered.usage().unwrap().workspaces, 0);
    assert_eq!(recovered.usage().unwrap().bytes, 0);
}

#[test]
fn open_sqlite_files_keep_the_directory_and_node_lock_after_workspace_drop() {
    for disposable in [false, true] {
        sqlite_files_retain_owner(disposable);
    }
}

fn sqlite_files_retain_owner(disposable: bool) {
    let directory = retained_directory();
    let path = directory.path().join("store");
    let store = NodeExtentStore::open(path.clone(), Arc::new(DirectFileSystem), Default::default())
        .unwrap();
    let empty = ExtentManifest::new(
        ImageBinding {
            history: [1; 32],
            schema: [2; 32],
            epoch: 1,
            txid: 0,
            checksum: 0,
        },
        Geometry::new(0, 0).unwrap(),
        &[],
    )
    .unwrap();
    let base = Arc::new(
        store
            .seal_image_root(empty, &mut vec![0; EXTENT_BYTES as usize])
            .unwrap(),
    );
    let workspace = if disposable {
        store.create_disposable_workspace([1; 32], bounds())
    } else {
        store.create_workspace([1; 32], bounds())
    }
    .unwrap();
    let private = workspace.directory().to_path_buf();
    let database = private.join("working.sqlite");
    let cache = directory.path().join("cache");
    DirectFileSystem.create_dir_all(&cache).unwrap();
    let vfs = ExtentWorkspace::new(
        base,
        WorkspaceOptions {
            path: database.clone(),
            sqlite_vfs: None,
            filesystem: Arc::new(DirectFileSystem),
            max_image_bytes: bounds().image_bytes,
            max_wal_bytes: bounds().wal_bytes,
            cache_directory: cache,
            scratch: ScratchPool::new(ScratchLimits {
                max_bytes: 2 * EXTENT_BYTES,
                max_files: 2,
            })
            .unwrap(),
            cache: CacheLimits {
                max_cached_bytes: EXTENT_BYTES,
                max_cached_extents: 1,
            },
            retention: Some(workspace.retention()),
        },
    )
    .unwrap();
    let db = rusqlite::Connection::open_with_flags_and_vfs(
        &database,
        rusqlite::OpenFlags::default(),
        vfs.vfs_name(),
    )
    .unwrap();
    db.execute_batch(
        "PRAGMA journal_mode=WAL;CREATE TABLE counter(value);INSERT INTO counter VALUES(7)",
    )
    .unwrap();
    drop(workspace);
    drop(vfs);
    assert_eq!(store.usage().unwrap().workspaces, 1);
    assert_eq!(
        db.query_row("SELECT value FROM counter", [], |row| row.get::<_, i64>(0))
            .unwrap(),
        7
    );
    drop(store);
    assert!(
        NodeExtentStore::open(path.clone(), Arc::new(DirectFileSystem), Default::default())
            .is_err()
    );
    drop(db);
    assert!(!private.exists());
    let recovered =
        NodeExtentStore::open(path, Arc::new(DirectFileSystem), Default::default()).unwrap();
    assert_eq!(recovered.usage().unwrap().workspaces, 0);
}

#[test]
fn creation_handle_closes_before_the_last_directory_pin_can_refund_storage() {
    let directory = retained_directory();
    let files = files(directory.path());
    files
        .metrics
        .refuse_dir_remove_with_handles
        .store(true, Ordering::Release);
    let store = NodeExtentStore::open(
        directory.path().join("store"),
        files.clone(),
        Default::default(),
    )
    .unwrap();
    let empty = ExtentManifest::new(
        ImageBinding {
            history: [1; 32],
            schema: [2; 32],
            epoch: 1,
            txid: 0,
            checksum: 0,
        },
        Geometry::new(0, 0).unwrap(),
        &[],
    )
    .unwrap();
    let base = Arc::new(
        store
            .seal_image_root(empty, &mut vec![0; EXTENT_BYTES as usize])
            .unwrap(),
    );
    let workspace = store.create_workspace([1; 32], bounds()).unwrap();
    let path = workspace.directory().to_path_buf();
    let vfs = ExtentWorkspace::new(
        base,
        WorkspaceOptions {
            path: path.join("working.sqlite"),
            sqlite_vfs: None,
            filesystem: files.clone(),
            max_image_bytes: bounds().image_bytes,
            max_wal_bytes: bounds().wal_bytes,
            cache_directory: directory.path().join("cache"),
            scratch: ScratchPool::new(ScratchLimits {
                max_bytes: 2 * EXTENT_BYTES,
                max_files: 2,
            })
            .unwrap(),
            cache: CacheLimits {
                max_cached_bytes: EXTENT_BYTES,
                max_cached_extents: 1,
            },
            retention: Some(workspace.retention()),
        },
    )
    .unwrap();
    // No SQLite connection holds another pin: this directly exercises the
    // creation handle and registration's own drop order.
    assert_eq!(files.metrics.active_handles.load(Ordering::Acquire), 1);
    drop(workspace);
    drop(vfs);
    assert_eq!(files.metrics.active_handles.load(Ordering::Acquire), 0);
    assert!(!path.exists());
    let usage = store.usage().unwrap();
    assert!(!usage.quarantined);
    assert_eq!(usage.workspaces, 0);
}

#[test]
#[ignore = "abrupt private-directory owner exit, invoked by the parent"]
fn workspace_crash_child() {
    let path = std::path::PathBuf::from(std::env::var_os("CELLULE_WORKSPACE_CRASH_PATH").unwrap());
    let store =
        NodeExtentStore::open(path, Arc::new(DirectFileSystem), Default::default()).unwrap();
    store
        .put_extent(ExtentId::of(b"data").unwrap(), |offset, count| {
            Ok(b"data"[offset as usize..offset as usize + count].to_vec())
        })
        .unwrap();
    let disposable = std::env::var_os("CELLULE_WORKSPACE_CRASH_DISPOSABLE").as_deref()
        == Some(std::ffi::OsStr::new("1"));
    let workspace = if disposable {
        store.create_disposable_workspace([1; 32], bounds())
    } else {
        store.create_workspace([1; 32], bounds())
    }
    .unwrap();
    std::fs::write(
        workspace.directory().join("working.sqlite"),
        b"private crash state",
    )
    .unwrap();
    std::process::exit(77);
}

#[test]
fn process_exit_discards_private_files_without_skipping_immutable_inventory() {
    for disposable in [false, true] {
        process_exit_preserves_inventory(disposable);
    }
}

fn process_exit_preserves_inventory(disposable: bool) {
    let directory = retained_directory();
    let path = directory.path().join("store");
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "workspace_crash_child",
            "--ignored",
            "--exact",
            "--test-threads=1",
        ])
        .env("CELLULE_WORKSPACE_CRASH_PATH", &path)
        .env(
            "CELLULE_WORKSPACE_CRASH_DISPOSABLE",
            if disposable { "1" } else { "0" },
        )
        .output()
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(77),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let store = NodeExtentStore::open(path.clone(), Arc::new(DirectFileSystem), Default::default())
        .unwrap();
    let usage = store.usage().unwrap();
    assert_eq!(usage.objects, 1);
    assert_eq!(usage.bytes, 4);
    assert_eq!(usage.workspaces, 0);
    assert_eq!(std::fs::read_dir(path).unwrap().count(), 2);
}

#[cfg(unix)]
#[test]
fn restart_refuses_symlinked_workspace_names_without_removing_the_target() {
    let directory = retained_directory();
    let path = directory.path().join("store");
    let store = NodeExtentStore::open(path.clone(), Arc::new(DirectFileSystem), Default::default())
        .unwrap();
    let workspace = store.create_workspace([1; 32], bounds()).unwrap();
    let private = workspace.directory().to_path_buf();
    drop(workspace);
    drop(store);
    let target = directory.path().join("outside");
    std::fs::create_dir(&target).unwrap();
    std::fs::write(target.join("keep"), b"keep").unwrap();
    std::os::unix::fs::symlink(&target, &private).unwrap();
    assert!(matches!(
        NodeExtentStore::open(path, Arc::new(DirectFileSystem), Default::default()),
        Err(StoreError::Layout)
    ));
    assert_eq!(std::fs::read(target.join("keep")).unwrap(), b"keep");
}
