// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Containers written after the last durable root may be torn by a crash, and
//! replay rewrites them under the same deterministic identity.
#![allow(clippy::disallowed_methods)]

use super::*;
use cellule_ltx::DirectFileSystem;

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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_collection_skips_owed_packs_and_preserves_held_pages() -> anyhow::Result<()> {
    use crate::{
        asyncrt::ExecutionDomain,
        raft::{
            cell_groups::ManifestTree,
            options::{LogOpenMode, ReplicaLogOptions},
            storage::{CellGroupBootstrap, ReplicaLog},
        },
    };
    use cellule_logic::{cell_group::*, consensus::*};

    let temp = tempfile::tempdir()?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let log = domain
        .run(ReplicaLog::open(
            ReplicaLogOptions::new(
                temp.path().join("log"),
                NodeId::new([21; 16])?,
                DiskLineage::new([22; 16])?,
                ProcessGeneration::new([23; 16])?,
                LogOpenMode::Create,
            ),
            Arc::new(DirectFileSystem),
        ))
        .await??;
    let route = GroupRoute {
        history: GroupHistory {
            cluster: ClusterId::new([1; 16])?,
            namespace: NamespaceId::new([2; 16])?,
            group: GroupId::new([3; 16])?,
            incarnation: IncarnationId::new([4; 16])?,
        },
        range: CellRange::all(),
        epoch: RouteEpoch::new(1)?,
        birth_digest: [5; 32],
        schema_digest: [6; 32],
    };
    let group = log
        .create_cell_group(CellGroupBootstrap {
            route: route.clone(),
            member: MemberId::new(1)?,
            voters: vec![MemberId::new(1)?],
            learners: vec![],
        })
        .await?;
    let directory = temp.path().join("pages");
    domain
        .blocking(move || -> anyhow::Result<()> {
            let mut pages = open(&directory);
            let marker = group.group_manifest()?.unwrap();
            let tree = ManifestTree::new(route, Default::default())?;
            let root = tree.prepare_bound_complete(&group, &mut pages, marker, &mut |_| {
                unreachable!("genesis has no cells")
            })?;

            let held = vec![42; 32];
            let key = digest(&held);
            let mut batch = vec![(key, held.clone())];
            batch.extend((0..30).map(|byte| (digest(&[byte]), vec![byte])));
            pages.put_batch(&batch)?;
            let pin = pages.pin(key)?;
            assert_eq!(pages.usage().pages, 31);
            assert_eq!(pages.reclaim_live(&group)?.files, 0);

            pages.defer_barriers(true);
            let owed_key = digest(&[90]);
            pages.put(owed_key, &[90])?;
            pages.defer_barriers(false);
            let barrier = pages.barrier()?;
            assert!(!barrier.settled());
            let report = pages.reclaim_live(&group)?;
            assert_eq!(report.files, 1);
            assert_eq!(report.compactions, 1);
            assert_eq!(report.pages, 30);
            assert_eq!(pages.usage().pages, 2);
            assert_eq!(pages.read(owed_key)?, [90]);
            assert_eq!(pages.read(key)?, held);
            assert!(!barrier.settled());

            barrier.settle()?;
            assert_eq!(pages.read(key)?, held);
            drop(pin);
            drop(root);
            drop(pages);
            let reopened = open(&directory);
            assert_eq!(reopened.usage().pages, 2);
            assert_eq!(reopened.read(key)?, held);
            Ok(())
        })?
        .await??;
    log.close().await?;
    Ok(())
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
fn owed_packs_crowd_their_store_until_they_settle() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = open(temp.path());
    let fill = |store: &mut ManifestPageStore, pages: std::ops::Range<u8>| {
        for page in pages {
            store.put(digest(&[page]), &[page]).unwrap();
        }
    };
    // Settled pages use quota, but collection can already release them.
    fill(&mut store, 0..40);
    assert!(!store.barrier().unwrap().crowded());

    // Of 64 pages, 11 are owed with 13 free, and then 12 with 12 free.
    store.defer_barriers(true);
    fill(&mut store, 40..51);
    let roomy = store.barrier().unwrap();
    assert!(!roomy.crowded());
    fill(&mut store, 51..52);
    let barrier = store.barrier().unwrap();
    assert!(barrier.crowded());
    assert!(!roomy.crowded());

    barrier.settle().unwrap();
    assert!(!barrier.crowded());
    assert!(!store.barrier().unwrap().crowded());

    // A new queue counts only packs registered after the preceding drain.
    fill(&mut store, 52..53);
    let next = store.barrier().unwrap();
    assert!(!next.settled());
    assert!(!next.crowded());
    next.settle().unwrap();

    // A full store that owes nothing has no pack for a settle to release.
    store.defer_barriers(false);
    fill(&mut store, 53..64);
    assert_eq!(store.usage().pages, 64);
    assert!(!store.barrier().unwrap().crowded());
}

#[test]
fn owed_packs_crowd_a_store_by_bytes_before_its_page_limit() {
    const BYTES: u64 = 8192;
    let temp = tempfile::tempdir().unwrap();
    let mut store =
        ManifestPageStore::open(temp.path(), Arc::new(DirectFileSystem), 1024, BYTES, 16).unwrap();
    store.defer_barriers(true);
    let mut crowded = 0;
    for page in 0..16 {
        store.put(digest(&[page; 256]), &[page; 256]).unwrap();
        let used = store.usage().bytes;
        assert_eq!(store.barrier().unwrap().crowded(), used >= BYTES - used);
        crowded += usize::from(store.barrier().unwrap().crowded());
    }
    assert!((1..16).contains(&crowded));
    assert!(store.usage().pages < 512);
}

#[test]
fn equal_page_generations_in_separate_groups_require_independent_proofs() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    let mut first = open(a.path());
    let mut second = open(b.path());
    for store in [&mut first, &mut second] {
        store.defer_barriers(true);
        store.put_batch(&pages()).unwrap();
    }
    let first_barrier = first.barrier().unwrap();
    let second_barrier = second.barrier().unwrap();
    second_barrier.settle().unwrap();
    assert!(second_barrier.settled());
    assert!(!first_barrier.settled());
    assert_eq!(persisted(&first), [false]);
    first_barrier.settle().unwrap();
    assert_eq!(persisted(&first), [true]);
}

#[test]
fn an_undeferred_batch_owes_no_barrier() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = open(temp.path());
    store.put_batch(&pages()).unwrap();
    assert!(store.barrier().unwrap().settled());
    assert_eq!(persisted(&store), [true]);
}

#[test]
fn split_root_still_requires_both_generations_in_either_order() {
    use crate::raft::cell_groups::root::RootBarriers;
    use cellule_ltx::internal::{ExtentId, NodeExtentStore};

    for pages_first in [true, false] {
        let temp = tempfile::tempdir().unwrap();
        let mut store = open(temp.path());
        store.defer_barriers(true);
        store.put_batch(&pages()).unwrap();
        let images = NodeExtentStore::open(
            temp.path().join("images"),
            Arc::new(DirectFileSystem),
            Default::default(),
        )
        .unwrap();
        let bytes = vec![1; 4096];
        images
            .put_deferred_extent_bytes(ExtentId::of(&bytes).unwrap(), &bytes)
            .unwrap();
        let root = RootBarriers::new(store.barrier().unwrap(), Some(images.barrier().unwrap()));
        let mut image_part = root.clone();
        let page_part = image_part.split_pending_pages().unwrap();
        assert!(image_part.split_pending_pages().is_none());
        let (first, second) = if pages_first {
            (page_part, image_part)
        } else {
            (image_part, page_part)
        };
        first.settle().unwrap();
        assert!(!root.settled());
        assert!(root.clone().split_pending_pages().is_none());
        second.settle().unwrap();
        assert!(root.settled());
    }
}
