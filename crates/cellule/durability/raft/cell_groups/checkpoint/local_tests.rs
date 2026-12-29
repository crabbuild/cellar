// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::{
    asyncrt::ExecutionDomain,
    raft::{
        cell_groups::{ManifestLimits, ManifestPageStore, ManifestTree},
        options::{LogOpenMode, ReplicaLogOptions},
        storage::{CellGroupBootstrap, ReplicaLog},
    },
};
use cellule_logic::{
    cell_group::{CellRange, GroupRoute, RouteEpoch},
    consensus::{
        ClusterId, DiskLineage, GroupId, IncarnationId, MemberId, NamespaceId, NodeId,
        ProcessGeneration,
    },
};
use cellule_ltx::DirectFileSystem;

const POOL_BYTES: usize = 32 * 1024 * 1024;

struct Source {
    _root: tempfile::TempDir,
    domain: ExecutionDomain,
    log: ReplicaLog,
    group: GroupLog<GroupHistory>,
    manifest: PreparedGroupManifest,
}

/// One empty durable group. Every cut of it charges the same small header, so
/// the number that fit depends only on what a waiting cut keeps charged.
async fn source() -> anyhow::Result<Source> {
    let root = tempfile::tempdir()?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let log = domain
        .run(ReplicaLog::open(
            ReplicaLogOptions::new(
                root.path().join("log"),
                NodeId::new([1; 16])?,
                DiskLineage::new([2; 16])?,
                ProcessGeneration::new([3; 16])?,
                LogOpenMode::Create,
            ),
            Arc::new(DirectFileSystem),
        ))
        .await??;
    let group = log
        .create_cell_group(CellGroupBootstrap {
            route: GroupRoute {
                history: GroupHistory {
                    cluster: ClusterId::new([1; 16])?,
                    namespace: NamespaceId::new([2; 16])?,
                    group: GroupId::new([5; 16])?,
                    incarnation: IncarnationId::new([4; 16])?,
                },
                range: CellRange::all(),
                epoch: RouteEpoch::new(1)?,
                birth_digest: [9; 32],
                schema_digest: [8; 32],
            },
            member: MemberId::new(1)?,
            voters: [1, 2, 3].map(|id| MemberId::new(id).unwrap()).to_vec(),
            learners: vec![],
        })
        .await?;
    let source = group.clone();
    let pages = root.path().join("pages");
    let manifest = domain
        .blocking(move || -> anyhow::Result<_> {
            let mut pages =
                ManifestPageStore::open(&pages, Arc::new(DirectFileSystem), 128, 1024 * 1024, 16)?;
            let marker = source.group_manifest()?.unwrap();
            let tree = ManifestTree::new(marker.route().clone(), ManifestLimits::default())?;
            Ok(tree.prepare_complete(
                &source,
                &mut pages,
                marker.root(),
                marker.position(),
                marker.membership_revision(),
                |_| unreachable!("empty group"),
            )?)
        })?
        .await??;
    Ok(Source {
        _root: root,
        domain,
        log,
        group,
        manifest,
    })
}

fn pool(max_sources: usize) -> CellGroupCheckpointPool {
    CellGroupCheckpointPool::new(CellGroupCheckpointLimits {
        max_sources,
        max_retained_bytes: POOL_BYTES,
        max_cells: 64,
        max_transfer_bytes: POOL_BYTES as u64,
        max_chunk_bytes: 64 * 1024,
    })
    .unwrap()
}

/// Stand in for other retained work, leaving exactly `free` bytes.
fn leave(pool: &CellGroupCheckpointPool, free: usize) -> crate::raft::budget::RetainedBytes {
    let bytes = POOL_BYTES - pool.usage().retained_bytes - free;
    pool.budget
        .acquire(bytes)
        .expect("free operation slot")
        .retain_all()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn small_waiting_cuts_do_not_exhaust_the_pool() -> anyhow::Result<()> {
    let source = source().await?;
    let pool = pool(1);
    // A node at the first qualification target holds 50 replicas. Each needs
    // its own waiting cut, because archive coverage trails the applied tip.
    let cuts = (0..100)
        .map(|_| pool.defer(&source.group, &source.manifest))
        .collect::<Result<Vec<_>>>()?;
    let waiting = pool.usage();
    assert_eq!(waiting.sources, 0, "waiting cuts hold no operation slot");
    assert!(waiting.retained_bytes < POOL_BYTES / 8, "{waiting:?}");

    // The next archive capture fits beside them, so none has to start over.
    let active = pool.capture(&source.group, &source.manifest)?;
    assert!(cuts.iter().all(|cut| cut.marker().is_some()));
    drop(active);
    assert_eq!(pool.usage(), waiting);

    let prefix = cuts[0].resume(&pool).expect("free operation slot");
    assert!(prefix.is_prefix());
    prefix.membership()?;
    assert_eq!(pool.usage().sources, 1);
    drop(prefix);
    drop(cuts);
    assert_eq!(
        pool.usage(),
        CellGroupCheckpointUsage {
            sources: 0,
            retained_bytes: 0
        }
    );
    source.log.close().await?;
    source.domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn waiting_cuts_keep_their_metadata_charged_and_yield_to_captures() -> anyhow::Result<()> {
    let source = source().await?;
    let pool = pool(1);
    let mut cuts = Vec::new();
    loop {
        let mut cut =
            match pool.capture_checked(&source.group, &source.manifest, SourceRoot::Candidate) {
                Ok(cut) => cut,
                Err(CellGroupCheckpointError::Busy) => break,
                Err(error) => return Err(error.into()),
            };
        // Stand in for the pinned pages of a populated group.
        let before = pool.usage().retained_bytes;
        let metadata = 512 * 1024;
        cut.metadata = metadata;
        let header = cut.header.len();
        cuts.push(pool.candidates.remember(cut)?);
        assert_eq!(
            before - pool.usage().retained_bytes,
            STREAM_WORKSPACE
                - EXTENT_BYTES as usize
                - metadata
                - WAITING_FIXED
                - WAITING_HEADER_COPIES * header
        );
    }
    assert!(pool.usage().retained_bytes > POOL_BYTES - STREAM_WORKSPACE);

    // A capture takes back only the newest cuts that it needs.
    let active = pool.capture(&source.group, &source.manifest)?;
    let kept = cuts.iter().filter(|cut| cut.marker().is_some()).count();
    assert!((1..cuts.len()).contains(&kept), "{kept} of {}", cuts.len());
    assert!(cuts[..kept].iter().all(|cut| cut.marker().is_some()));
    drop(active);
    drop(cuts);
    assert_eq!(pool.usage().retained_bytes, 0);
    source.log.close().await?;
    source.domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_an_admitted_operation_evicts_waiting_cuts() -> anyhow::Result<()> {
    let source = source().await?;
    let pool = pool(1);
    let cuts = (0..20)
        .map(|_| pool.defer(&source.group, &source.manifest))
        .collect::<Result<Vec<_>>>()?;
    let waiting = pool.usage().retained_bytes;
    let intact = || cuts.iter().all(|cut| cut.marker().is_some());

    // Half of the cuts would give a second capture enough bytes, but the first
    // one holds the only slot.
    let others = leave(&pool, 2 * STREAM_WORKSPACE - waiting / 2);
    let active = pool.capture(&source.group, &source.manifest)?;
    assert!(matches!(
        pool.capture(&source.group, &source.manifest),
        Err(CellGroupCheckpointError::Busy)
    ));
    assert!(intact(), "a refusal for lack of a slot evicted cuts");
    drop((active, others));

    // Even without any cut, active work leaves too few bytes.
    let others = leave(&pool, STREAM_WORKSPACE - 2 * waiting);
    assert!(matches!(
        pool.capture(&source.group, &source.manifest),
        Err(CellGroupCheckpointError::Busy)
    ));
    assert!(intact(), "a refusal for lack of bytes evicted cuts");
    drop(others);

    // Once eviction admits the capture, it takes only the newest cuts needed.
    let others = leave(&pool, STREAM_WORKSPACE - waiting / 2);
    let active = pool.capture(&source.group, &source.manifest)?;
    let (kept, evicted) = cuts.split_at(cuts.len() / 2);
    assert!(kept.iter().all(|cut| cut.marker().is_some()));
    assert!(evicted.iter().all(|cut| cut.marker().is_none()));
    drop((active, others, cuts));
    assert_eq!(pool.usage().retained_bytes, 0);
    source.log.close().await?;
    source.domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resumed_cut_is_not_evicted() -> anyhow::Result<()> {
    let source = source().await?;
    let pool = pool(2);
    let older = pool.defer(&source.group, &source.manifest)?;
    let waiting = pool.usage().retained_bytes;
    let newer = pool.defer(&source.group, &source.manifest)?;
    // Its publication owns these bytes, so evicting it would refund nothing.
    let publishing = newer.resume(&pool).expect("free operation slot");
    let others = leave(&pool, STREAM_WORKSPACE - waiting);
    let active = pool.capture(&source.group, &source.manifest)?;
    assert!(older.marker().is_none());
    assert!(newer.marker().is_some());
    drop((active, others, publishing, newer));
    assert_eq!(pool.usage().retained_bytes, 0);
    source.log.close().await?;
    source.domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fitted_pool_keeps_every_cut_beside_concurrent_receives() -> anyhow::Result<()> {
    let source = source().await?;
    let replicas = 30;
    let limits = CellGroupCheckpointLimits {
        max_sources: 2,
        max_retained_bytes: POOL_BYTES,
        max_cells: 1_000,
        max_transfer_bytes: 256 * 1024 * 1024,
        max_chunk_bytes: 64 * 1024,
    };
    let fitted = limits.fit_waiting_cuts(replicas)?;
    let pool = CellGroupCheckpointPool::new(fitted)?;
    let cuts = (0..replicas)
        .map(|_| pool.defer(&source.group, &source.manifest))
        .collect::<Result<Vec<_>>>()?;
    // Charge what full groups would pin on top of these empty ones.
    let full = replicas * fitted.maximum_waiting().unwrap();
    let _rest = pool
        .budget
        .acquire(full - pool.usage().retained_bytes)
        .expect("room for full groups")
        .retain_all();
    let receive = receive::admission(&fitted).unwrap();
    let _receives = [pool.reserve(receive)?, pool.reserve(receive)?];
    assert!(cuts.iter().all(|cut| cut.marker().is_some()));

    // The rule only ever raises a configured bound.
    let larger = CellGroupCheckpointLimits {
        max_retained_bytes: usize::MAX,
        ..limits
    };
    assert_eq!(
        larger.fit_waiting_cuts(replicas)?.max_retained_bytes,
        usize::MAX
    );
    assert!(matches!(
        limits.fit_waiting_cuts(usize::MAX),
        Err(CellGroupCheckpointError::Limit)
    ));
    drop(cuts);
    source.log.close().await?;
    source.domain.shutdown().await;
    Ok(())
}
