// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Explicit archive initialization for the managed fixture.

use super::*;
use cellule::raft::hosting::{
    Catalog, CellGroupArchiveLimits, CellGroupNodeArchiveOptions, DirectoryLimits, RaftCellsConfig,
    RaftManagedArchiveProvisioning,
};
use cellule::raft::verification::cell_groups::{
    CellGroupApplyImages, CellGroupArchiveError, CellGroupArchiveHold, CellGroupArchiveRegistry,
    CellGroupArchiveStore, CellGroupTransferTarget, GroupRoute, ManifestPageStore,
};
use cellule_ltx::{
    generation::{GenerationStore, ReadServices},
    internal::{CacheLimits, NodeExtentStore, EXTENT_BYTES},
    stream_snapshot::{ScratchLimits, ScratchPool},
    DirectFileSystem,
};
use rand::RngCore as _;

pub fn configure(config: &mut RaftCellsConfig) {
    config.shared.checkpoints = Some(checkpoint_limits());
    config.shared.archive = Some(CellGroupNodeArchiveOptions {
        io: CellGroupArchiveLimits {
            background_interval_ms: 100,
            ..Default::default()
        },
        uploads: Default::default(),
        tails: Default::default(),
    });
}

pub async fn open_provisioning(
    fixture: &Fixture,
    adapter: &Catalog,
) -> Result<RaftManagedArchiveProvisioning> {
    Ok(fixture
        .catalog
        .open_managed_archive_provisioning(
            adapter,
            &fixture.declaration,
            DirectoryLimits::default(),
            CellGroupArchiveLimits::default(),
            TIMEOUT,
        )
        .await?)
}

pub async fn initialize(
    fixture: &Fixture,
    adapter: &Catalog,
    history: GroupHistory,
    disk: &Path,
) -> Result<()> {
    let prepared = open_provisioning(fixture, adapter)
        .await?
        .prepare_archive(history, TIMEOUT)
        .await?;
    // Sync the exact operator intent before entering the one-use operation.
    let intent = disk.join("archive-initialization");
    use std::io::Write as _;
    let mut file = std::fs::File::create_new(&intent)?;
    file.write_all(prepared.encoded_intent())?;
    file.sync_all()?;
    std::fs::File::open(disk)?.sync_all()?;
    prepared.commit(fixture.domain.as_ref()).await?;
    open_provisioning(fixture, adapter)
        .await?
        .verify_archive(history, &std::fs::read(intent)?, TIMEOUT)
        .await?;
    Ok(())
}

pub fn store(
    base: std::path::PathBuf,
    route: GroupRoute,
    rooted: bool,
) -> Result<CellGroupTransferTarget> {
    store_with_filesystem(base, route, rooted, Arc::new(DirectFileSystem))
}

pub fn store_with_filesystem(
    base: std::path::PathBuf,
    route: GroupRoute,
    rooted: bool,
    filesystem: Arc<dyn cellule_ltx::FileSystem>,
) -> Result<CellGroupTransferTarget> {
    let scratch = ScratchPool::new(ScratchLimits {
        max_bytes: 32 * 1024 * 1024,
        max_files: 1,
    })?;
    let services = ReadServices {
        now_unix_millis: Arc::new(cellule::asyncrt::wall_ms),
        fill_random: Arc::new(|bytes| {
            cellule::asyncrt::rng("transition-precopy").fill_bytes(bytes)
        }),
    };
    let images = if rooted {
        CellGroupApplyImages::Extents {
            images: NodeExtentStore::open(
                base.join("extents"),
                filesystem.clone(),
                Default::default(),
            )?,
            services,
            limits: Default::default(),
            cache_directory: base.join("cache"),
            cache_pool: scratch.clone(),
            cache: CacheLimits {
                max_cached_bytes: EXTENT_BYTES,
                max_cached_extents: 1,
            },
        }
    } else {
        CellGroupApplyImages::Materialized {
            images: GenerationStore::open(
                base.join("images"),
                filesystem.clone(),
                Default::default(),
            )?,
            services,
        }
    };
    let limits = limits();
    Ok(CellGroupTransferTarget {
        store: CellGroupArchiveStore::new(
            route,
            ManifestPageStore::open(
                &base.join("pages"),
                filesystem,
                limits.manifest_pages,
                limits.manifest_bytes,
                limits.retained_roots,
            )?,
            images,
            limits.manifest,
            limits.entries,
            limits.max_effect_rows,
        )?,
        scratch,
        directory: base,
    })
}

pub async fn acquire_hold(
    domain: &ExecutionDomain,
    registry: &CellGroupArchiveRegistry,
) -> Result<CellGroupArchiveHold> {
    Ok(domain
        .run(cellule::asyncrt::timeout(TIMEOUT, async {
            let mut intent = registry.prepare_acquire(domain).await?;
            loop {
                match registry.acquire(domain, &intent).await {
                    Ok(hold) => return Ok(hold),
                    // A newer registry revision has fenced this exact intent.
                    Err(CellGroupArchiveError::Expired) => {
                        intent = registry.prepare_acquire(domain).await?;
                    }
                    // Reconcile the same allocation until a hold or definite
                    // expiry is observed. The archive publisher is still live.
                    Err(CellGroupArchiveError::Conflict | CellGroupArchiveError::Unconfirmed) => {
                        tokio::task::yield_now().await;
                    }
                    Err(error) => return Err(error),
                }
            }
        }))
        .await???)
}
