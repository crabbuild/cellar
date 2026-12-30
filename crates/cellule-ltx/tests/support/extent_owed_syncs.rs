// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Deferred publications owe their file and directory syncs to the inventory's
//! barrier; no durable seal may select their closure before it settles.
use super::*;
use cellule_ltx::internal::ExtentSync;

#[test]
fn a_deferred_publication_owes_its_syncs_until_the_barrier_settles() {
    let (fixture, before) = Fixture::new(4096, 4096);
    let mut buffer = vec![0; EXTENT_BYTES as usize];
    let base = fixture.seal(&before, true, &mut buffer);
    let after = fixture.mutate("UPDATE counter SET value=8");
    let encoded = delta(&before, &after, 4096, 2, true);
    let update = fixture.update(&base, &encoded, &after, 2, true);
    let metrics = &fixture.files.metrics;
    metrics.writeback_mode.store(1, Ordering::Release);
    metrics.sync_log.lock().unwrap().clear();
    let directories = metrics.dir_sync_calls.load(Ordering::Acquire);
    assert!(fixture.store.barrier().unwrap().settled());
    let prepared = fixture
        .store
        .prepare_deferred_image_root(Some(&base), &update, &ApplyLimits::default(), &mut buffer)
        .unwrap();
    assert_eq!(*metrics.sync_log.lock().unwrap(), "");
    assert_eq!(metrics.dir_sync_calls.load(Ordering::Acquire), directories);
    fixture.query(&prepared.image, 8);
    let barrier = fixture.store.barrier().unwrap();
    assert!(barrier.same_inventory(&fixture.store));
    assert!(!barrier.settled());

    // A recheck on the same inventory reuses the owed proof without syncing.
    let rechecked = fixture
        .store
        .recheck_image_root(prepared.image.manifest().clone(), &mut buffer)
        .unwrap();
    assert_eq!(rechecked.reference(), prepared.image.reference());
    assert_eq!(*metrics.sync_log.lock().unwrap(), "");
    assert!(!fixture.store.barrier().unwrap().settled());

    let mut observed = Vec::new();
    barrier
        .settle_observed(|event| observed.push(event))
        .unwrap();
    assert_eq!(
        observed,
        [
            ExtentSync::File,
            ExtentSync::Complete,
            ExtentSync::File,
            ExtentSync::Complete,
            ExtentSync::Directory,
            ExtentSync::Complete
        ]
    );
    assert!(barrier.settled());
    let mut log = metrics.sync_log.lock().unwrap().chars().collect::<Vec<_>>();
    log.sort_unstable();
    assert_eq!(log, ['e', 'r']);
    assert_eq!(
        metrics.dir_sync_calls.load(Ordering::Acquire) - directories,
        1
    );
    // Settling covers every registration so far, including the recheck's.
    assert!(fixture.store.barrier().unwrap().settled());
    barrier.settle().unwrap();
    assert_eq!(
        metrics.dir_sync_calls.load(Ordering::Acquire) - directories,
        1
    );
    // The settled closure now supplies a durable seal without another sync.
    fixture
        .store
        .seal_root(manifest(&after, 4096, 2, true))
        .unwrap();
    assert_eq!(metrics.sync_log.lock().unwrap().len(), 2);
    fixture.query(&rechecked, 8);
    fixture.query(&base, 7);
}

#[test]
fn a_settle_during_a_deferred_recheck_keeps_its_closure_sealable() {
    let (fixture, before) = Fixture::new(4096, 4096);
    let mut buffer = vec![0; EXTENT_BYTES as usize];
    let base = fixture.seal(&before, false, &mut buffer);
    let after = fixture.mutate("UPDATE counter SET value=8");
    let encoded = delta(&before, &after, 4096, 2, false);
    let update = fixture.update(&base, &encoded, &after, 2, false);
    let metrics = &fixture.files.metrics;
    metrics.writeback_mode.store(1, Ordering::Release);
    let prepared = fixture
        .store
        .prepare_deferred_image_root(Some(&base), &update, &ApplyLimits::default(), &mut buffer)
        .unwrap();
    let barrier = fixture.store.barrier().unwrap();
    assert!(!barrier.settled());

    // Another group's root write settles the owed set while the recheck is
    // reading the owed extent, outside the inventory's mutation lane.
    let settling = barrier.clone();
    *metrics.before_file_len.lock().unwrap() = Some(Box::new(move || settling.settle().unwrap()));
    let rechecked = fixture
        .store
        .recheck_image_root(prepared.image.manifest().clone(), &mut buffer)
        .unwrap();
    assert!(metrics.before_file_len.lock().unwrap().is_none());
    assert!(barrier.settled());
    assert!(fixture.store.barrier().unwrap().settled());
    let directories = metrics.dir_sync_calls.load(Ordering::Acquire);
    let files = metrics.sync_log.lock().unwrap().len();
    fixture
        .store
        .seal_root(manifest(&after, 4096, 2, false))
        .unwrap();
    assert_eq!(metrics.dir_sync_calls.load(Ordering::Acquire), directories);
    assert_eq!(metrics.sync_log.lock().unwrap().len(), files);
    fixture.query(&rechecked, 8);
}

#[test]
fn a_durable_seal_settles_the_deferred_closure_it_selects() {
    let (fixture, before) = Fixture::new(4096, 4096);
    let mut buffer = vec![0; EXTENT_BYTES as usize];
    let base = fixture.seal(&before, false, &mut buffer);
    let after = fixture.mutate("UPDATE counter SET value=8");
    let encoded = delta(&before, &after, 4096, 2, false);
    let update = fixture.update(&base, &encoded, &after, 2, false);
    let metrics = &fixture.files.metrics;
    metrics.writeback_mode.store(1, Ordering::Release);
    metrics.sync_log.lock().unwrap().clear();
    let directories = metrics.dir_sync_calls.load(Ordering::Acquire);
    let prepared = fixture
        .store
        .prepare_deferred_image_root(Some(&base), &update, &ApplyLimits::default(), &mut buffer)
        .unwrap();
    let barrier = fixture.store.barrier().unwrap();
    assert!(!barrier.settled());
    let sealed = fixture
        .store
        .seal_image_root(prepared.image.manifest().clone(), &mut buffer)
        .unwrap();
    assert!(barrier.settled());
    assert_eq!(metrics.sync_log.lock().unwrap().len(), 2);
    assert!(metrics.dir_sync_calls.load(Ordering::Acquire) > directories);
    fixture.query(&sealed, 8);
}

#[test]
fn a_failed_owed_sync_quarantines_the_inventory() {
    let (fixture, before) = Fixture::new(4096, 4096);
    let mut buffer = vec![0; EXTENT_BYTES as usize];
    let base = fixture.seal(&before, false, &mut buffer);
    let after = fixture.mutate("UPDATE counter SET value=8");
    let encoded = delta(&before, &after, 4096, 2, false);
    let update = fixture.update(&base, &encoded, &after, 2, false);
    let expected = manifest(&after, 4096, 2, false);
    let metrics = &fixture.files.metrics;
    metrics.writeback_mode.store(1, Ordering::Release);
    let directories = metrics.dir_sync_calls.load(Ordering::Acquire);
    fixture
        .store
        .prepare_deferred_image_root(Some(&base), &update, &ApplyLimits::default(), &mut buffer)
        .unwrap();
    let barrier = fixture.store.barrier().unwrap();
    metrics.fail_file_sync_countdown.store(1, Ordering::Release);
    let mut observed = Vec::new();
    assert!(barrier
        .settle_observed(|event| observed.push(event))
        .is_err());
    assert_eq!(observed.last(), Some(&ExtentSync::Failed));
    assert!(!barrier.settled());
    assert_eq!(metrics.dir_sync_calls.load(Ordering::Acquire), directories);
    assert!(fixture.store.usage().unwrap().quarantined);
    assert!(matches!(barrier.settle(), Err(StoreError::Quarantined)));
    assert!(matches!(
        fixture.store.seal_root(expected),
        Err(StoreError::Quarantined)
    ));
}

#[test]
fn received_images_share_a_barrier_and_refuse_a_failed_sync() {
    for fail in [false, true] {
        let (fixture, before) = Fixture::new(4096, 4096);
        let after = fixture.mutate("UPDATE counter SET value=8");
        let metrics = &fixture.files.metrics;
        metrics.writeback_mode.store(1, Ordering::Release);
        let calls = metrics.dir_sync_calls.load(Ordering::Acquire);
        let store = &fixture.store;
        let mut buffer = vec![0; EXTENT_BYTES as usize];
        let mut pins = Vec::new();
        for (txid, bytes) in [(1, &before), (2, &after), (1, &before)] {
            let manifest = manifest(bytes, 4096, txid, true);
            let view = store
                .stage_deferred_transient_root(manifest.clone())
                .unwrap();
            assert_eq!(view.manifest().root(), manifest.root());
            for chunk in bytes.chunks(EXTENT_BYTES as usize) {
                store
                    .put_deferred_extent_bytes(ExtentId::of(chunk).unwrap(), chunk)
                    .unwrap();
            }
            pins.push(store.recheck_image_root(manifest, &mut buffer).unwrap());
        }
        let barrier = store.barrier().unwrap();
        assert!(!barrier.settled());
        assert_eq!(metrics.dir_sync_calls.load(Ordering::Acquire), calls);
        metrics.fail_dir_sync.store(fail, Ordering::Release);
        if fail {
            assert!(barrier.settle().is_err());
            assert!(!barrier.settled());
            assert!(store.usage().unwrap().quarantined);
        } else {
            barrier.settle().unwrap();
            assert!(barrier.settled());
            assert_eq!(metrics.dir_sync_calls.load(Ordering::Acquire), calls + 1);
            fixture.query(&pins[0], 7);
            fixture.query(&pins[1], 8);
        }
    }
}

#[test]
fn deferred_private_preview_stays_pinned_through_apply_and_retirement() {
    let (fixture, before) = Fixture::new(4096, 4096);
    let mut buffer = vec![0; EXTENT_BYTES as usize];
    let base = fixture.seal(&before, false, &mut buffer);
    let store = &fixture.store;
    store.retain_only(&[base.reference()]).unwrap();
    let after = fixture.mutate("UPDATE counter SET value=8");
    let encoded = delta(&before, &after, 4096, 2, false);
    let update = fixture.update(&base, &encoded, &after, 2, false);
    let preview = store
        .prepare_deferred_transient_image_root(
            Some(&base),
            &update,
            &ApplyLimits::default(),
            &mut buffer,
        )
        .unwrap()
        .image;
    assert_eq!(store.reclaim(4096).unwrap(), 0);
    let applied = store
        .recheck_image_root(preview.manifest().clone(), &mut buffer)
        .unwrap();
    store.barrier().unwrap().settle().unwrap();
    store.retire_preview(&preview).unwrap();
    drop(preview);
    assert_eq!(store.reclaim(4096).unwrap(), 0);
    fixture.query(&applied, 8);
    drop(applied);
    assert!(store.reclaim(4096).unwrap() > 0);
    fixture.query(&base, 7);
}

#[test]
fn live_collection_leaves_new_owed_names_for_a_later_turn() {
    let (fixture, before) = Fixture::new(4096, 4096);
    let after = fixture.mutate("UPDATE counter SET value=8");
    let store = &fixture.store;
    store.retain_only(&[]).unwrap();
    store
        .put_deferred_extent_bytes(ExtentId::of(&before).unwrap(), &before)
        .unwrap();
    let inventory = store.clone();
    *fixture.files.metrics.before_dir_sync.lock().unwrap() = Some(Box::new(move || {
        assert!(!inventory.usage().unwrap().busy);
        inventory
            .stage_deferred_transient_root(manifest(&after, 4096, 2, true))
            .unwrap();
        // An unreferenced object also needs protection independently of the root.
        let bytes = vec![1u8; 4096];
        inventory
            .put_deferred_extent_bytes(ExtentId::of(&bytes).unwrap(), &bytes)
            .unwrap();
    }));
    assert_eq!(store.reclaim_live(16).unwrap(), 1);
    let usage = store.usage().unwrap();
    assert_eq!((usage.roots, usage.objects), (1, 1));
    assert!(store.needs_reclaim().unwrap());
    let pending = store.barrier().unwrap();
    assert!(!pending.settled());
    assert_eq!(store.reclaim_live(16).unwrap(), 2);
    assert!(pending.settled());
    assert_eq!(store.usage().unwrap().bytes, 0);
}

#[test]
fn concurrent_barriers_share_file_work_and_wait_for_all_original_descriptors() {
    use std::{sync::mpsc, thread, time::Duration};
    for fail in [false, true] {
        let (fixture, _) = Fixture::new(4096, 4096);
        let store = &fixture.store;
        let metrics = &fixture.files.metrics;
        metrics.writeback_mode.store(1, Ordering::Release);
        let before = metrics.dir_sync_calls.load(Ordering::Acquire);
        let file_calls = metrics.file_sync_calls.load(Ordering::Acquire);
        for byte in 1..=2 {
            let bytes = vec![byte; 4096];
            store
                .put_deferred_extent_bytes(ExtentId::of(&bytes).unwrap(), &bytes)
                .unwrap();
        }
        let barrier = store.barrier().unwrap();
        let (entered, started) = mpsc::sync_channel(1);
        let (release, held) = mpsc::sync_channel(1);
        *metrics.before_file_sync.lock().unwrap() = Some(Box::new(move || {
            entered.send(()).unwrap();
            held.recv_timeout(Duration::from_secs(10)).unwrap();
        }));
        thread::scope(|scope| {
            let first = scope.spawn(|| barrier.settle());
            started.recv_timeout(Duration::from_secs(5)).unwrap();
            let (second_entered, second_started) = mpsc::sync_channel(1);
            *metrics.before_file_sync.lock().unwrap() = Some(Box::new(move || {
                second_entered.send(()).unwrap();
            }));
            metrics.fail_sync.store(fail, Ordering::Release);
            let second = scope.spawn(|| barrier.settle());
            second_started.recv_timeout(Duration::from_secs(5)).unwrap();
            assert_eq!(
                metrics.file_sync_calls.load(Ordering::Acquire),
                file_calls + 2
            );
            assert_eq!(metrics.dir_sync_calls.load(Ordering::Acquire), before);
            assert!(!barrier.settled());
            if fail {
                assert!(second.join().unwrap().is_err());
                release.send(()).unwrap();
                assert!(first.join().unwrap().is_err());
            } else {
                release.send(()).unwrap();
                first.join().unwrap().unwrap();
                second.join().unwrap().unwrap();
            }
        });
        assert_eq!(barrier.settled(), !fail);
        assert_eq!(store.usage().unwrap().quarantined, fail);
        assert_eq!(
            metrics.dir_sync_calls.load(Ordering::Acquire),
            before + usize::from(!fail)
        );
        assert_eq!(
            metrics.file_sync_calls.load(Ordering::Acquire),
            file_calls + 2
        );
    }
}

#[test]
fn live_collection_releases_lane_but_keeps_charges_and_rechecks_objects() {
    let (fixture, bytes) = Fixture::new(4096, 4096);
    let store = &fixture.store;
    store.retain_only(&[]).unwrap();
    let id = ExtentId::of(&bytes).unwrap();
    let root = manifest(&bytes, 4096, 1, true);
    store.put_extent_bytes(id, &bytes).unwrap();
    store.stage_deferred_transient_root(root.clone()).unwrap();
    store.barrier().unwrap().settle().unwrap();
    let before = store.usage().unwrap();
    let inventory = store.clone();
    *fixture.files.metrics.before_dir_sync.lock().unwrap() = Some(Box::new(move || {
        let pending = inventory.usage().unwrap();
        assert!(!pending.busy);
        assert_eq!((pending.bytes, pending.roots), (before.bytes, 1));
        assert!(matches!(inventory.reclaim(16), Err(StoreError::Busy)));
        inventory.stage_deferred_transient_root(root).unwrap();
        let overlap = inventory.usage().unwrap();
        assert_eq!(overlap.roots, 2);
        assert_eq!(overlap.root_extents, before.root_extents * 2);
        assert!(overlap.bytes > before.bytes);
    }));
    // A new root republished while the old one was flushing still owns id.
    assert_eq!(store.reclaim_live(16).unwrap(), 1);
    assert_eq!(store.usage().unwrap().objects, 1);
    assert_eq!(store.usage().unwrap().bytes, before.bytes);
    assert_eq!(store.reclaim_live(1).unwrap(), 1);
    let inventory = store.clone();
    *fixture.files.metrics.before_dir_sync.lock().unwrap() = Some(Box::new(move || {
        let pending = inventory.usage().unwrap();
        assert!(!pending.busy);
        assert_eq!(pending.objects, 1);
        assert!(matches!(inventory.reclaim(1), Err(StoreError::Busy)));
        inventory.put_deferred_extent_bytes(id, &bytes).unwrap();
        let overlap = inventory.usage().unwrap();
        assert_eq!(overlap.objects, 2);
        assert_eq!(overlap.bytes, pending.bytes * 2);
    }));
    assert_eq!(store.reclaim_live(16).unwrap(), 1);
    assert!(store.needs_reclaim().unwrap());
    assert_eq!(store.usage().unwrap().objects, 1);
    assert_eq!(store.reclaim_live(16).unwrap(), 1);
    assert_eq!(store.usage().unwrap().bytes, 0);
}

#[test]
fn failed_live_removal_keeps_credit_and_quarantines() {
    let (fixture, bytes) = Fixture::new(4096, 4096);
    let store = &fixture.store;
    store.retain_only(&[]).unwrap();
    store
        .put_extent_bytes(ExtentId::of(&bytes).unwrap(), &bytes)
        .unwrap();
    fixture
        .files
        .metrics
        .fail_dir_sync
        .store(true, Ordering::Release);
    assert!(store.reclaim_live(16).is_err());
    let usage = store.usage().unwrap();
    assert!(usage.quarantined && !usage.busy);
    assert_eq!((usage.bytes, usage.objects), (bytes.len() as u64, 1));
    assert!(matches!(store.reclaim(16), Err(StoreError::Quarantined)));
}

#[test]
fn serialized_deferred_publications_run_concurrently_and_deduplicate() {
    use cellule_ltx::internal::NodeExtentLimits;

    let (fixture_a, before_a) = Fixture::new(4096, 4096);
    let after_a = fixture_a.mutate("UPDATE counter SET value=11");
    let after_b = fixture_a.mutate("UPDATE counter SET value=22");
    let encoded_a = delta(&before_a, &after_a, 4096, 2, true);
    let encoded_b = delta(&before_a, &after_b, 4096, 2, true);

    let root = tempfile::tempdir().unwrap();
    let files = Arc::new(bounded_files::BoundedFiles {
        directory: root.path().into(),
        metrics: Arc::default(),
    });
    files.metrics.writeback_mode.store(1, Ordering::Release);
    let store = NodeExtentStore::open_serialized(
        root.path().join("store"),
        files.clone(),
        NodeExtentLimits::default(),
    )
    .unwrap();

    let mut buffer = vec![0; EXTENT_BYTES as usize];
    let base_manifest = manifest(&before_a, 4096, 1, true);
    store
        .put_extent_bytes(base_manifest.extent(0).unwrap(), &before_a)
        .unwrap();
    let base = Arc::new(store.seal_image_root(base_manifest, &mut buffer).unwrap());
    store.retain_only(&[base.reference()]).unwrap();

    let store_a = store.clone();
    let base_a = base.clone();
    let enc_a = encoded_a.clone();
    let bytes_a = after_a.clone();
    let t_a = std::thread::spawn(move || {
        let mut buf = vec![0; EXTENT_BYTES as usize];
        let expected = manifest(&bytes_a, 4096, 2, true);
        let file = ltx::decode_file_bounded(&enc_a, Default::default()).unwrap();
        let update = ImageRootUpdate {
            base: base_a.reference(),
            result: reference(&expected),
            binding: expected.binding(),
            geometry: expected.geometry(),
            segments: vec![LtxSegment {
                bytes: &enc_a,
                min_txid: file.header().min_txid,
                max_txid: file.header().max_txid,
                page_count: file.pages().len(),
                decoded_bytes: file.decoded_bytes(),
            }],
        };
        store_a
            .prepare_deferred_transient_image_root(
                Some(&base_a),
                &update,
                &ApplyLimits::default(),
                &mut buf,
            )
            .unwrap()
            .image
    });

    let store_b = store.clone();
    let base_b = base.clone();
    let enc_b = encoded_b.clone();
    let bytes_b = after_b.clone();
    let t_b = std::thread::spawn(move || {
        let mut buf = vec![0; EXTENT_BYTES as usize];
        let expected = manifest(&bytes_b, 4096, 2, true);
        let file = ltx::decode_file_bounded(&enc_b, Default::default()).unwrap();
        let update = ImageRootUpdate {
            base: base_b.reference(),
            result: reference(&expected),
            binding: expected.binding(),
            geometry: expected.geometry(),
            segments: vec![LtxSegment {
                bytes: &enc_b,
                min_txid: file.header().min_txid,
                max_txid: file.header().max_txid,
                page_count: file.pages().len(),
                decoded_bytes: file.decoded_bytes(),
            }],
        };
        store_b
            .prepare_deferred_transient_image_root(
                Some(&base_b),
                &update,
                &ApplyLimits::default(),
                &mut buf,
            )
            .unwrap()
            .image
    });

    // Race a duplicate publication of `after_a` concurrently with `t_a` to test
    // per-key `inflight_objects` and `inflight_roots` deduplication.
    let store_dup = store.clone();
    let base_dup = base.clone();
    let enc_dup = encoded_a.clone();
    let bytes_dup = after_a.clone();
    let t_dup = std::thread::spawn(move || {
        let mut buf = vec![0; EXTENT_BYTES as usize];
        let expected = manifest(&bytes_dup, 4096, 2, true);
        let file = ltx::decode_file_bounded(&enc_dup, Default::default()).unwrap();
        let update = ImageRootUpdate {
            base: base_dup.reference(),
            result: reference(&expected),
            binding: expected.binding(),
            geometry: expected.geometry(),
            segments: vec![LtxSegment {
                bytes: &enc_dup,
                min_txid: file.header().min_txid,
                max_txid: file.header().max_txid,
                page_count: file.pages().len(),
                decoded_bytes: file.decoded_bytes(),
            }],
        };
        store_dup
            .prepare_deferred_transient_image_root(
                Some(&base_dup),
                &update,
                &ApplyLimits::default(),
                &mut buf,
            )
            .unwrap()
            .image
    });

    let img_a = t_a.join().unwrap();
    let img_b = t_b.join().unwrap();
    let img_dup = t_dup.join().unwrap();
    assert_eq!(img_a.reference(), img_dup.reference());
    assert_ne!(img_a.reference(), img_b.reference());
    assert!(!store.barrier().unwrap().settled());
    store.barrier().unwrap().settle().unwrap();
    assert!(store.barrier().unwrap().settled());
    fixture_a.query(&img_a, 11);
    fixture_a.query(&img_b, 22);
    drop(img_a);
    drop(img_dup);
    drop(img_b);
    assert!(store.reclaim(64).unwrap() > 0);
}
