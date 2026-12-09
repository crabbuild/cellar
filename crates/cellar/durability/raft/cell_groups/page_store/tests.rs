// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Containers written after the last durable root may be torn by a crash, and
//! replay rewrites them under the same deterministic identity.
#![allow(clippy::disallowed_methods)]

use super::*;
use cellar_ltx::DirectFileSystem;

fn open(directory: &Path) -> ManifestPageStore {
    ManifestPageStore::open(directory, Arc::new(DirectFileSystem), 64, 1 << 20, 16).unwrap()
}

fn pages() -> Vec<([u8; 32], Vec<u8>)> {
    [vec![1; 64], vec![2; 80]]
        .into_iter()
        .map(|page| (digest(&page), page))
        .collect()
}

fn pack_path(directory: &Path) -> PathBuf {
    let mut packs = std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "pack"))
        .collect::<Vec<_>>();
    assert_eq!(packs.len(), 1);
    packs.pop().unwrap()
}

fn physical(usage: ManifestStoreUsage) -> (usize, usize, u64) {
    (usage.pages, usage.files, usage.bytes)
}

fn written(directory: &Path) -> ((usize, usize, u64), PathBuf) {
    let mut store = open(directory);
    store.put_batch(&pages()).unwrap();
    (physical(store.usage()), pack_path(directory))
}

#[test]
fn replay_replaces_a_pack_with_a_torn_payload() {
    let temp = tempfile::tempdir().unwrap();
    let (usage, path) = written(temp.path());
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[(HEADER_BYTES + FRAME_BYTES) as usize] ^= 1;
    std::fs::write(&path, bytes).unwrap();

    let mut store = open(temp.path());
    assert_eq!(physical(store.usage()), usage);
    store.put_batch(&pages()).unwrap();
    for (key, page) in pages() {
        assert_eq!(store.read(key).unwrap(), page);
    }
    assert_eq!(physical(store.usage()), usage);
    assert_eq!(pack_path(temp.path()), path);
}

#[test]
fn replay_replaces_a_pack_with_torn_framing() {
    let temp = tempfile::tempdir().unwrap();
    let (usage, path) = written(temp.path());
    let mut bytes = std::fs::read(&path).unwrap();
    bytes.truncate(bytes.len() - 1);
    std::fs::write(&path, &bytes).unwrap();

    let mut store = open(temp.path());
    assert_eq!(physical(store.usage()), (0, 1, bytes.len() as u64));
    assert!(store.read(pages()[0].0).is_err());
    store.put_batch(&pages()).unwrap();
    for (key, page) in pages() {
        assert_eq!(store.read(key).unwrap(), page);
    }
    assert_eq!(physical(store.usage()), usage);
    assert_eq!(pack_path(temp.path()), path);
}

#[test]
fn a_torn_page_that_is_leased_or_covered_by_a_barrier_still_refuses() {
    let temp = tempfile::tempdir().unwrap();
    let (_, path) = written(temp.path());
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[(HEADER_BYTES + FRAME_BYTES) as usize] ^= 1;
    std::fs::write(&path, bytes).unwrap();

    let mut store = open(temp.path());
    let held = store.pin(pages()[1].0).unwrap();
    assert!(store.put_batch(&pages()).is_err());
    drop(held);
    drop(store);

    let mut store = open(temp.path());
    store.packs.values().for_each(|pack| {
        pack.persisted.store(true, Ordering::Release);
    });
    assert!(store.put_batch(&pages()).is_err());
}

fn persisted(store: &ManifestPageStore) -> Vec<bool> {
    store
        .packs
        .values()
        .map(|pack| pack.persisted.load(Ordering::Acquire))
        .collect()
}

#[test]
fn a_deferred_pack_stays_unpersisted_until_its_barrier_settles() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = open(temp.path());
    assert!(!store.defer_barriers(true));
    store.put_batch(&pages()).unwrap();
    assert!(store.defer_barriers(false));
    let barrier = store.barrier().unwrap();
    assert!(!barrier.settled());
    assert_eq!(persisted(&store), [false]);
    for (key, page) in pages() {
        assert_eq!(store.read(key).unwrap(), page);
    }

    barrier.settle().unwrap();
    assert!(barrier.settled());
    assert_eq!(persisted(&store), [true]);
    assert!(store.barrier().unwrap().settled());
    drop(store);
    let store = open(temp.path());
    for (key, page) in pages() {
        assert_eq!(store.read(key).unwrap(), page);
    }
}

#[test]
fn an_undeferred_batch_owes_no_barrier() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = open(temp.path());
    store.put_batch(&pages()).unwrap();
    assert!(store.barrier().unwrap().settled());
    assert_eq!(persisted(&store), [true]);
}
