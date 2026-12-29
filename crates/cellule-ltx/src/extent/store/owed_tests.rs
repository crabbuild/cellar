// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::extent::store::inventory::object_name;
use std::sync::mpsc::channel;
use std::time::Duration;

fn two_generations() -> (
    tempfile::TempDir,
    NodeExtentStore,
    ExtentBarrier,
    ExtentBarrier,
) {
    let dir = tempfile::tempdir().unwrap();
    let store = NodeExtentStore::open_serialized(
        dir.path().join("store"),
        Arc::new(crate::DirectFileSystem),
        NodeExtentLimits::default(),
    )
    .unwrap();
    let register = |byte| {
        let bytes = vec![byte; 4096];
        store
            .put_deferred_extent_bytes(ExtentId::of(&bytes).unwrap(), &bytes)
            .unwrap();
        store.barrier().unwrap()
    };
    let first = register(1);
    // Freeze the first participant immediately after it detached the
    // registered descriptors. Force the later waiter to finish both turns.
    {
        let mut turn = store.inner.settling.lock().unwrap();
        *turn = store.inner.state().unwrap().owed.begin_turn(0, 0);
    }
    let second = register(2);
    // On platforms without async writeback the publisher already synced
    // this file. Inject a redundant sync to exercise the same race there.
    {
        let mut state = store.inner.state().unwrap();
        let [OwedFile::Object(id, file)] = state.owed.files.as_mut_slice() else {
            panic!("expected one deferred extent");
        };
        if file.is_none() {
            let path = store.inner.directory.join(object_name(*id));
            *file = Some(store.inner.filesystem.open_read_write(&path).unwrap());
        }
    }
    assert!(!first.settled() && !second.settled());
    (dir, store, first, second)
}

#[test]
fn helping_an_earlier_turn_does_not_complete_a_newer_barrier() {
    let (_dir, store, first, second) = two_generations();
    second.settle().unwrap();
    assert!(first.settled());
    assert!(second.settled());
    assert!(store.inner.state().unwrap().owed.is_empty());
}

const LIMIT: Duration = Duration::from_secs(5);

#[test]
#[allow(clippy::disallowed_methods)]
fn directory_can_finish_while_the_next_generation_syncs_a_file() {
    let (_dir, store, first, second) = two_generations();
    let (directory, started) = channel();
    let (file, syncing) = channel();
    let (release, blocked) = channel();
    std::thread::scope(|scope| {
        let current = first.clone();
        let earlier = scope.spawn(move || {
            first
                .settle_observed(|event| {
                    if event == ExtentSync::Directory {
                        directory.send(()).unwrap();
                        syncing.recv_timeout(LIMIT).unwrap();
                    }
                })
                .unwrap();
            assert!(first.settled());
        });
        started.recv_timeout(LIMIT).unwrap();
        assert!(current.would_wait());
        assert!(!second.would_wait());
        let later = second.clone();
        let helper = scope.spawn(move || {
            let mut events = Vec::new();
            later
                .settle_observed(|event| {
                    events.push(event);
                    if event == ExtentSync::File {
                        file.send(()).unwrap();
                        blocked.recv_timeout(LIMIT).unwrap();
                    }
                })
                .unwrap();
            events
        });
        earlier.join().unwrap();
        assert!(!current.would_wait());
        assert!(second.would_wait());
        assert!(!second.settled());
        assert!(!store.inner.state().unwrap().owed.is_empty());
        release.send(()).unwrap();
        use ExtentSync::*;
        assert_eq!(
            helper.join().unwrap(),
            [File, Complete, Directory, Complete]
        );
    });
    assert!(!second.would_wait());
    assert!(second.settled());
    assert!(store.inner.state().unwrap().owed.is_empty());
}

#[test]
#[allow(clippy::disallowed_methods)]
fn failed_lookahead_cannot_be_overwritten_by_directory_completion() {
    let (_dir, store, first, second) = two_generations();
    let (directory, started) = channel();
    let (release, blocked) = channel();
    let earlier = first.clone();
    let owner = std::thread::spawn(move || {
        earlier.settle_observed(|event| {
            if event == ExtentSync::Directory {
                directory.send(()).unwrap();
                blocked.recv_timeout(LIMIT).unwrap();
            }
        })
    });
    started.recv_timeout(LIMIT).unwrap();
    let helper = second.clone();
    assert!(std::thread::spawn(move || {
        helper.settle_observed(|event| {
            if event == ExtentSync::File {
                panic!("injected file failure");
            }
        })
    })
    .join()
    .is_err());
    release.send(()).unwrap();
    assert!(matches!(
        owner.join().unwrap(),
        Err(StoreError::Quarantined)
    ));
    assert!(!first.settled() && !second.settled());
    assert!(matches!(second.settle(), Err(StoreError::Quarantined)));
    assert!(store.inner.state().unwrap().quarantined);
}

#[test]
#[allow(clippy::disallowed_methods)]
fn later_files_can_overlap_the_last_current_file_without_sharing_its_proof() {
    let (_dir, store, first, second) = two_generations();
    {
        // Force a real first file even on platforms with inline writeback.
        let mut turn = store.inner.settling.lock().unwrap();
        let Turn::Files { files, .. } = &mut *turn else {
            panic!("missing files")
        };
        let [OwedFile::Object(id, file)] = files.as_mut_slice() else {
            panic!("expected one extent")
        };
        if file.is_none() {
            let path = store.inner.directory.join(object_name(*id));
            *file = Some(store.inner.filesystem.open_read_write(&path).unwrap());
        }
    }
    let (entered, started) = channel();
    let (claimed, syncing) = channel();
    let (release, blocked) = channel();
    std::thread::scope(|scope| {
        let current = first.clone();
        let earlier = scope.spawn(move || {
            current
                .settle_observed(|event| {
                    if event == ExtentSync::File {
                        entered.send(()).unwrap();
                        syncing.recv_timeout(LIMIT).unwrap();
                    }
                })
                .unwrap();
        });
        started.recv_timeout(LIMIT).unwrap();
        assert!(first.would_wait());
        assert!(!second.would_wait());
        let later = second.clone();
        let helper = scope.spawn(move || {
            let mut events = vec![];
            later
                .settle_observed(|event| {
                    events.push(event);
                    if event == ExtentSync::File {
                        claimed.send(()).unwrap();
                        blocked.recv_timeout(LIMIT).unwrap();
                    }
                })
                .unwrap();
            events
        });
        earlier.join().unwrap();
        assert!(first.settled());
        assert!(!second.settled());
        release.send(()).unwrap();
        use ExtentSync::*;
        assert_eq!(
            helper.join().unwrap(),
            [File, Complete, Directory, Complete]
        );
    });
    assert!(second.settled());
    assert!(store.inner.state().unwrap().owed.is_empty());
}
