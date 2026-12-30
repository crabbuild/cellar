// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Independently replay an older public KV value after the live key changes.

use super::*;
use cellule::raft::hosting::{Catalog, CatalogOptions, DirectoryLimits, RaftCellsOperator};
use cellule::raft::verification::cell_groups::{
    CellGroupArchivePool, CellGroupArchiveTailPool, CellGroupCheckpointPool,
    CellGroupPayloadCollectionLimits, CellGroupPayloadCollectionProgress, CellGroupPayloadError,
    CellGroupPayloadPool, CellGroupPayloadReference, CellImagePin, RangeDirectory,
};
use cellule_ltx::{
    generation::ReadServices,
    internal::{CacheLimits, EXTENT_BYTES},
    stream_snapshot::{ScratchLimits, ScratchPool},
};
use object_store::{path::Path, ObjectStore};

pub(super) const REPLACEMENT: &str = "value in the newer archive";

async fn wait_for_archive(
    cluster: &ManagedCluster,
    group: GroupHistory,
    stage: &str,
) -> Result<LogIndex> {
    let voter = managed_fixture::leader(&cluster.hosts, group).await?;
    let observed = RaftCellsOperator::new(&cluster.hosts[voter])
        .group(group)?
        .status()
        .await?
        .applied
        .index;
    let result = cellule::asyncrt::timeout(Duration::from_secs(30), async {
        loop {
            for host in &cluster.hosts {
                let published = RaftCellsOperator::new(host)
                    .group(group)?
                    .archive_status()?
                    .and_then(|status| status.published);
                if published.is_some_and(|marker| {
                    marker.route().history == group && marker.position().index >= observed
                }) {
                    return Ok::<_, anyhow::Error>(observed);
                }
            }
            cellule::asyncrt::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    if result.is_err() {
        for (voter, host) in cluster.hosts.iter().enumerate() {
            match RaftCellsOperator::new(host).group(group).and_then(|handle| handle.archive_status()) {
                Ok(Some(status)) => eprintln!(
                    "KV archive stage={stage} voter={voter} published={:?} attempts={} stopped={} error={:?}",
                    status.published.map(|marker| marker.position()),
                    status.attempts,
                    status.stopped,
                    status.error,
                ),
                Ok(None) => eprintln!("KV archive stage={stage} voter={voter} has no registered publisher"),
                Err(error) => eprintln!("KV archive stage={stage} voter={voter} status refused: {error:?}"),
            }
        }
    }
    result.with_context(|| {
        format!("KV archive stage={stage} did not cover applied index {observed:?}")
    })?
}

fn read_reference(
    pin: CellImagePin,
    scratch: std::path::PathBuf,
) -> Result<CellGroupPayloadReference> {
    let services = ReadServices {
        now_unix_millis: Arc::new(cellule::asyncrt::wall_ms),
        fill_random: Arc::new(|bytes| bytes.fill(17)),
    };
    // Inspect the archive as a storage verifier. Application SQL intentionally
    // cannot read the private KV table through its immutable query facade.
    let db = match pin {
        CellImagePin::Materialized(pin) => cellule_ltx::generation::open_immutable(pin, services)?,
        CellImagePin::Extents(pin) => cellule_ltx::internal::open_extent_image(
            pin.view().image(
                scratch,
                ScratchPool::new(ScratchLimits {
                    max_bytes: 32 * 1024 * 1024,
                    max_files: 1,
                })?,
                CacheLimits {
                    max_cached_bytes: EXTENT_BYTES,
                    max_cached_extents: 1,
                },
            )?,
            services,
        )?,
        CellImagePin::Empty => anyhow::bail!("archived KV image is empty"),
        CellImagePin::Pending(_) => anyhow::bail!("image is not written yet"),
    };
    let encoded: String = db.connection().query_row(
        "SELECT blob_id FROM __sys_kv WHERE name='large'",
        [],
        |row| row.get(0),
    )?;
    Ok(serde_json::from_str(&encoded)?)
}

pub(super) async fn qualify(
    cluster: &ManagedCluster,
    group: GroupHistory,
    original: &Path,
) -> Result<()> {
    let fixture = &cluster.fixtures[0];
    let domain = fixture.domain.as_ref();
    let declaration = &fixture.additional_namespaces[0];
    ensure!(declaration.namespace.namespace == group.namespace);
    let adapter = Catalog::new(
        fixture.store.clone(),
        CatalogOptions {
            prefix: "managed/".into(),
            ..Default::default()
        },
    )?;
    let namespace = domain
        .run(adapter.existing_namespace(declaration.namespace.clone()))
        .await??;
    let payload_pool = CellGroupPayloadPool::new(Default::default())?;
    let payloads = namespace.cell_payloads(&payload_pool)?;
    let directory = RangeDirectory::new(namespace, DirectoryLimits::default())?;
    let birth = domain
        .run(directory.materialize_selected_history(group))
        .await??;
    let pool = CellGroupArchivePool::new(Default::default())?.with_payloads(payload_pool);
    let registry = directory.open_group_archive(domain, &pool, &birth).await?;
    let minimum = wait_for_archive(cluster, group, "original").await?;
    let old = managed_fixture::archives::acquire_hold(domain, &registry).await?;
    let checked = async {
        ensure!(old.marker().position().index >= minimum);
        public_ok(cluster, 0, "ReplaceLarge").await?;
        public_ok(cluster, 1, "ReadReplacement").await?;
        let current = wait_for_archive(cluster, group, "replacement").await?;
        ensure!(
            current > old.marker().position().index,
            "archive did not advance after the public replacement"
        );
        let mut scan = registry
            .begin_payload_collection(
                domain,
                group.cluster,
                group.namespace,
                CellGroupPayloadCollectionLimits {
                    max_scan_objects: 1,
                    max_delete_objects: 1,
                },
            )
            .await?
            .context("KV payload namespace was not tracked by the archive")?;
        let collected = loop {
            match domain
                .run(scan.scan_next(Duration::from_secs(10)))
                .await??
            {
                CellGroupPayloadCollectionProgress::Pending(next) => scan = next,
                CellGroupPayloadCollectionProgress::Complete(report) => break report,
            }
        };
        ensure!(
            collected.scanned_objects > 1 && collected.protected_objects > 0,
            "continued collection did not examine the archived payload roots"
        );
        ensure!(
            fixture.store.head(original).await?.size == cellule_logic::kv::MAX_VALUE_BYTES as u64
        );

        let scratch = tempfile::tempdir_in(cluster.roots[0].path())?;
        let base = scratch.path().join("receiver");
        let route = old.marker().route().clone();
        let rooted = declaration.namespace.image_storage == RaftImageStorage::Extents;
        let store = domain
            .blocking(move || managed_fixture::archives::store(base, route, rooted))?
            .await??;
        let receiver = CellGroupCheckpointPool::new(managed_fixture::checkpoint_limits())?
            .receive_archive(store.store, store.scratch, store.directory)?;
        let tails = CellGroupArchiveTailPool::new(Default::default())?;
        let replay = registry.verify_hold(domain, &old, &tails, receiver).await?;
        ensure!(replay.marker() == old.marker());
        let cell = CellId::new(cellule::engine_api::kv_cell_scope(NAMESPACE, 0))?;
        let (leaf, pin) = replay
            .recovery()
            .manifest()
            .pin_cell(&cell)
            .context("archived primary KV cell")?;
        let path = scratch.path().join("query");
        let reference = domain
            .blocking(move || read_reference(pin, path))?
            .await??;
        let digest = hex::encode(reference.digest());
        ensure!(original
            .filename()
            .is_some_and(|name| name.ends_with(&digest)));
        // The second binding published the same bytes under another key. A
        // missing-object result here proves the restored row uses this exact
        // allocation. The fault applies only to this foreground read.
        let (missing, reads) = domain
            .run(catalog_fault::count_reads(catalog_fault::missing_read(
                original.to_string(),
                payloads.get(&leaf.version.history, &reference, TIMEOUT),
            )))
            .await?;
        ensure!(
            matches!(missing, Err(CellGroupPayloadError::Missing))
                && reads.get(original.as_ref()) == Some(&1),
            "restored KV reference did not require the original allocation"
        );
        let bytes = domain
            .run(payloads.get(&leaf.version.history, &reference, TIMEOUT))
            .await??;
        ensure!(bytes.as_ref().len() == cellule_logic::kv::MAX_VALUE_BYTES);
        ensure!(bytes
            .as_ref()
            .iter()
            .enumerate()
            .all(|(index, byte)| *byte == (index % 251) as u8));
        public_ok(cluster, 2, "ReadReplacement").await
    }
    .await;
    let released = registry
        .release(domain, &old)
        .await
        .context("release the older KV archive hold");
    checked.and(released)
}
