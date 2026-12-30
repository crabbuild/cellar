// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Private, fresh recovery of the guest retry fixture's archived SQLite state.
use crate::configuration::{limits, Config, Mode, Namespace, TIMEOUT};
use anyhow::{ensure, Context as _, Result};
use cellule::raft::hosting::{Catalog, RaftCellsOperator};
use cellule::raft::verification::cell_groups::{
    CellGroupApplyImages, CellGroupArchiveCheckpointReceiver, CellGroupArchiveError,
    CellGroupArchiveHold, CellGroupArchiveIntent, CellGroupArchivePool, CellGroupArchiveRegistry,
    CellGroupArchiveStore, CellGroupArchiveTailPool, CellGroupCheckpointPool, CellId, CellImagePin,
    CellManifestLeaf, GroupManifest, GroupRoute, ManifestPageStore, RangeDirectory,
};
use cellule::sdk::{
    consensus::{RaftCells, RaftImageStorage},
    ExecutionDomain,
};
use cellule_ltx::{
    generation::{open_immutable, GenerationStore, ReadServices},
    internal::{open_extent_image, CacheLimits, NodeExtentStore, EXTENT_BYTES},
    stream_snapshot::{ScratchLimits, ScratchPool},
};
use rand::RngCore as _;
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    io::{Read as _, Write as _},
    path::{Path, PathBuf},
    sync::Arc,
};

#[cfg(feature = "qualification-sql-reply-loss")]
#[path = "guest_child_archive.rs"]
mod child;
#[cfg(feature = "qualification-sql-reply-loss")]
pub(super) use child::{observe_child, ChildEvidence};

const MAX_INTENT_BYTES: u64 = 16 * 1024;

/// The retained voter owns the intent directory. The fixture chooses the
/// namespace and cell at boot, independently of the observer's HTTP caller.
#[derive(Clone)]
pub struct ArchiveLocation {
    directory: PathBuf,
    cell: CellId,
}

pub(super) fn probe_cell(script: &str, class: &str) -> Result<CellId> {
    // Unreserved classes use the deployment-specific named-cell key.
    let key = format!("cells:v1:{}:{script}:{class}", script.len());
    let names = cellule_native::cell_id::Namespace::new(class, key);
    Ok(CellId::new(names.id_from_name("one").scope())?)
}

impl ArchiveLocation {
    pub fn new(data_dir: PathBuf, script: &str, class: &str) -> Result<Self> {
        Ok(Self {
            directory: data_dir.join("guest-archive-observer"),
            cell: probe_cell(script, class)?,
        })
    }
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum Stage {
    Original,
    Later,
}

impl Stage {
    fn rows(self) -> &'static [(&'static str, i64)] {
        match self {
            Self::Original => &[("original", 2)],
            Self::Later => &[("next", 4), ("original", 2)],
        }
    }
}

#[derive(Serialize)]
pub(super) struct Evidence {
    slot: usize,
    stage: Stage,
    cell: String,
    group: String,
    incarnation: String,
    index: u64,
    term: u64,
    membership_revision: u64,
    cut_sha256: String,
    image: &'static str,
    cells: u32,
    count: i64,
    writes: usize,
}

/// Select a fresh local quorum cut after the guest response, hold that exact
/// archive publication, independently replay it, and inspect only fixture rows.
pub(super) async fn observe(
    domain: &ExecutionDomain,
    config: &Config,
    service: &RaftCells,
    location: &ArchiveLocation,
    stage: Stage,
) -> Result<Evidence> {
    let target = ArchiveCell {
        namespace: Namespace::Probe,
        path: &location.directory,
        cell: &location.cell,
        selection: Publication::QuorumCut,
    };
    let history = target.namespace.group()?;
    let slot = config.slot;
    restore_cell(
        domain,
        config,
        service,
        target,
        move |cut, leaf, image, database| {
            let (count, writes) = check_rows(database, stage)?;
            Ok(Evidence {
                slot,
                stage,
                cell: leaf.version.history.cell.as_str().to_owned(),
                group: hex::encode(history.group.bytes()),
                incarnation: hex::encode(history.incarnation.bytes()),
                index: cut.position().index.get(),
                term: cut.position().term.get(),
                membership_revision: cut.membership_revision(),
                cut_sha256: hex::encode(Sha256::digest(serde_json::to_vec(cut)?)),
                image,
                cells: cut.root().cells(),
                count,
                writes,
            })
        },
    )
    .await
}

/// Replay a held quorum publication into a private SQLite image. The ledger
/// and the internal queue must agree at the exact same recovered manifest.
pub async fn restore_queue(
    domain: &ExecutionDomain,
    config: &Config,
    service: &RaftCells,
    cell: &CellId,
) -> Result<serde_json::Value> {
    ensure!(config.queue_archive);
    let path = config
        .token
        .parent()
        .context("private voter disk")?
        .join("queue-replay");
    let target = ArchiveCell {
        namespace: Namespace::Probe,
        path: &path,
        cell,
        selection: Publication::QuorumCut,
    };
    restore_cell(domain, config, service, target, |cut,_,image,db| {
        let remaining:i64 = db.query_row("SELECT COUNT(*) FROM __sys_cell_queue",[],|row|row.get(0))?;
        let mut query = db.prepare("SELECT path,command,attempts FROM queue_audit ORDER BY path")?;
        let results = query.query_map([],|row| Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?,row.get::<_,String>(2)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(serde_json::json!({"index":cut.position().index.get(),"image":image,"remaining":remaining,"rows":results}))
    }).await
}

struct ArchiveCell<'a> {
    namespace: Namespace,
    path: &'a Path,
    cell: &'a CellId,
    selection: Publication,
}

#[derive(Clone, Copy)]
enum Publication {
    QuorumCut,
    #[cfg(feature = "qualification-sql-reply-loss")]
    CoveringArchive,
}

impl Publication {
    fn require(self, selected: &GroupManifest, archived: &GroupManifest) -> Result<()> {
        match self {
            Self::QuorumCut => require_cut(archived, selected),
            #[cfg(feature = "qualification-sql-reply-loss")]
            Self::CoveringArchive => {
                ensure!(
                    archived.route() == selected.route()
                        && archived.membership_revision() == selected.membership_revision(),
                    "held archive has a different route or membership"
                );
                Ok(())
            }
        }
    }
}

async fn restore_cell<T: Send + 'static>(
    domain: &ExecutionDomain,
    config: &Config,
    service: &RaftCells,
    target: ArchiveCell<'_>,
    inspect: impl FnOnce(&GroupManifest, &CellManifestLeaf, &'static str, &Connection) -> Result<T>
        + Send
        + 'static,
) -> Result<T> {
    let history = target.namespace.group()?;
    let selected = RaftCellsOperator::new(service)
        .group(history)?
        .quorum_membership(TIMEOUT)
        .await?;
    let configured = config.peer(config.slot)?;
    let local = RaftCellsOperator::new(service).identity();
    let replica = selected.replica();
    let managed = config.mode == Mode::Managed;
    ensure!(
        replica.scope == history
            && (replica.node, replica.disk) == (configured.node, configured.disk)
            && (replica.node, replica.disk, replica.process)
                == (local.node, local.disk, local.process)
            && (managed || replica.process == configured.process),
        "archive observation selected another process"
    );
    ensure!(
        selected.membership().fleet_status().is_some() == managed,
        "archive observation selected a different membership mode"
    );
    let cut = selected.root().clone();
    let membership = selected.membership().clone();
    let configuration = selected.configuration().clone();
    drop(selected);
    let bounds = limits(config.target);
    let archive = bounds.archive.context("missing archive limits")?;
    let catalog = Catalog::new(config.store()?, config.catalog())?;
    let namespace = config.namespace(history.namespace, cut.route().schema_digest)?;
    let namespace = if managed {
        config.fleet(domain)?.bind_namespace(namespace)?
    } else {
        namespace
    };
    let layout = namespace.image_storage;
    let expected_image = config.image.clone();
    let directory = RangeDirectory::new(
        domain.run(catalog.existing_namespace(namespace)).await??,
        bounds.directory,
    )?;
    let birth = domain
        .run(directory.materialize_selected_history(history))
        .await??;
    ensure!(birth.route() == cut.route(), "archive group route changed");
    let pool = CellGroupArchivePool::new(archive.io)?;
    let registry = directory.open_group_archive(domain, &pool, &birth).await?;
    let journal = target.path.join("held-cut.intent");
    let hold = acquire_hold(domain, &registry, target.path, &journal).await?;
    let verified = async {
        target.selection.require(&cut, hold.marker())?;
        let tails = CellGroupArchiveTailPool::new(archive.tails)?;
        let (receiver, scratch, private) =
            receiver(domain, target.path, cut.route().clone(), layout).await?;
        let cache = private.path().join("sql-cache");
        let logical = async {
            let recovered = registry
                .verify_hold(domain, &hold, &tails, receiver)
                .await?;
            require_cut(recovered.marker(), hold.marker())?;
            ensure!(
                recovered.recovery().membership() == &membership
                    && recovered.recovery().configuration() == &configuration,
                "archive replay membership differs from the selected quorum cut"
            );
            let marker = recovered.marker().clone();
            let (leaf, image) = recovered
                .recovery()
                .manifest()
                .pin_cell(target.cell)
                .context("archive cut lacks the named guest cell")?;
            let leaf = leaf.clone();
            domain
                .blocking(move || {
                    inspect_image(image, cache, scratch, |layout, database| {
                        ensure!(
                            layout == expected_image,
                            "archive image storage differs from the guest deployment"
                        );
                        inspect(&marker, &leaf, layout, database)
                    })
                })?
                .await?
        }
        .await;
        domain.blocking(move || private.close())?.await??;
        logical
    }
    .await;
    // Retain the persisted intent across any ambiguous acquire/release. Upon
    // replay it can identify only the original hold, never a new publication.
    registry.release(domain, &hold).await?;
    remove_intent(domain, journal).await?;
    verified
}

/// Sync the one-shot identity before publishing any part of a fresh
/// archive binding. A previous attempt cannot be replaced after ambiguity.
pub(super) async fn persist_binding(
    domain: &ExecutionDomain,
    path: PathBuf,
    bytes: &[u8],
) -> Result<()> {
    let bytes = bytes.to_owned();
    domain
        .blocking(move || -> Result<()> {
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            std::fs::File::open(path.parent().context("binding intent parent")?)?.sync_all()?;
            Ok(())
        })?
        .await?
}

/// A Raft commit can lead its RustFS publication. Release a proven
/// predecessor before allocating a new hold. Never replace an ambiguous
/// allocation or treat an unrelated error as publication lag.
pub(super) async fn wait_for_hold(
    domain: &ExecutionDomain,
    registry: &CellGroupArchiveRegistry,
    path: &Path,
    accepts: impl Fn(&CellGroupArchiveHold) -> bool,
) -> Result<CellGroupArchiveHold> {
    let journal = path.join("intent");
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        match acquire_hold(domain, registry, path, &journal).await {
            Ok(hold) if accepts(&hold) => return Ok(hold),
            Ok(hold) => {
                registry.release(domain, &hold).await?;
                remove_intent(domain, journal.clone()).await?;
            }
            Err(error)
                if matches!(
                    error.downcast_ref::<CellGroupArchiveError>(),
                    Some(CellGroupArchiveError::Unconfirmed)
                ) => {}
            Err(error) => return Err(error),
        }
        ensure!(
            tokio::time::Instant::now() < deadline,
            "expected archive publication did not arrive"
        );
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    }
}

pub(super) async fn acquire_hold(
    domain: &ExecutionDomain,
    registry: &CellGroupArchiveRegistry,
    path: &Path,
    journal: &Path,
) -> Result<CellGroupArchiveHold> {
    for _ in 0..8 {
        let intent = acquire_intent(domain, registry, path, journal).await?;
        match registry.acquire(domain, &intent).await {
            Ok(hold) => return Ok(hold),
            Err(CellGroupArchiveError::Expired) => {
                // Only definite fencing allows a fresh allocation. The caller
                // still compares the final held publication to its first cut.
                remove_intent(domain, journal.to_owned()).await?;
            }
            Err(CellGroupArchiveError::Conflict | CellGroupArchiveError::Unconfirmed) => {
                tokio::task::yield_now().await;
            }
            Err(error) => return Err(error.into()),
        }
    }
    anyhow::bail!("cannot acquire the archive hold")
}

async fn acquire_intent(
    domain: &ExecutionDomain,
    registry: &CellGroupArchiveRegistry,
    path: &Path,
    journal: &Path,
) -> Result<CellGroupArchiveIntent> {
    let read = journal.to_owned();
    match domain
        .blocking(move || {
            let mut bytes = Vec::new();
            std::fs::File::open(read)?
                .take(MAX_INTENT_BYTES + 1)
                .read_to_end(&mut bytes)?;
            Ok::<_, std::io::Error>(bytes)
        })?
        .await?
    {
        Ok(bytes) => {
            ensure!(
                bytes.len() as u64 <= MAX_INTENT_BYTES,
                "archive intent is too large"
            );
            Ok(serde_json::from_slice(&bytes)?)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let intent = registry.prepare_acquire(domain).await?;
            let (path, journal, bytes) = (
                path.to_owned(),
                journal.to_owned(),
                serde_json::to_vec(&intent)?,
            );
            domain
                .blocking(move || -> Result<()> {
                    ensure!(
                        bytes.len() as u64 <= MAX_INTENT_BYTES,
                        "archive intent is too large"
                    );
                    cellule_ltx::host::create_dir_all_durable(
                        cellule::asyncrt::fs().as_ref(),
                        &path,
                    )?;
                    let mut file = tempfile::NamedTempFile::new_in(&path)?;
                    file.write_all(&bytes)?;
                    file.as_file().sync_all()?;
                    file.persist_noclobber(journal)?;
                    std::fs::File::open(path)?.sync_all()?;
                    Ok(())
                })?
                .await??;
            Ok(intent)
        }
        Err(error) => Err(error.into()),
    }
}

fn require_cut(actual: &GroupManifest, expected: &GroupManifest) -> Result<()> {
    ensure!(
        actual == expected,
        "archive publication differs from the selected quorum cut"
    );
    Ok(())
}

async fn remove_intent(domain: &ExecutionDomain, journal: PathBuf) -> Result<()> {
    domain
        .blocking(move || -> Result<()> {
            std::fs::remove_file(&journal)?;
            std::fs::File::open(journal.parent().context("archive intent parent")?)?.sync_all()?;
            Ok(())
        })?
        .await?
}

pub(super) fn read_services() -> ReadServices {
    ReadServices {
        now_unix_millis: Arc::new(cellule::asyncrt::wall_ms),
        fill_random: Arc::new(|bytes| {
            cellule::asyncrt::rng("guest-archive-observer").fill_bytes(bytes)
        }),
    }
}

pub(super) fn cache_limits() -> CacheLimits {
    CacheLimits {
        max_cached_bytes: EXTENT_BYTES,
        max_cached_extents: 1,
    }
}

pub(super) async fn receiver(
    domain: &ExecutionDomain,
    base: &Path,
    route: GroupRoute,
    layout: RaftImageStorage,
) -> Result<(
    CellGroupArchiveCheckpointReceiver,
    ScratchPool,
    tempfile::TempDir,
)> {
    let (store, scratch, private) = transfer_store(domain, base, route, layout).await?;
    let bounds = limits(crate::configuration::Target::Sql);
    let receiver =
        CellGroupCheckpointPool::new(bounds.checkpoints.context("missing checkpoint limits")?)?
            .receive_archive(store, scratch.clone(), private.path().to_owned())?;
    Ok((receiver, scratch, private))
}

pub(super) async fn transfer_store(
    domain: &ExecutionDomain,
    base: &Path,
    route: GroupRoute,
    layout: RaftImageStorage,
) -> Result<(CellGroupArchiveStore, ScratchPool, tempfile::TempDir)> {
    let base = base.to_owned();
    let bounds = limits(crate::configuration::Target::Sql);
    domain
        .blocking(move || {
            let private = tempfile::tempdir_in(base)?;
            let path = private.path();
            let filesystem = cellule::asyncrt::fs();
            let scratch = ScratchPool::new(ScratchLimits {
                max_bytes: 32 * 1024 * 1024,
                max_files: 8,
            })?;
            let images = match layout {
                RaftImageStorage::Materialized => CellGroupApplyImages::Materialized {
                    images: GenerationStore::open(
                        path.join("images"),
                        filesystem.clone(),
                        Default::default(),
                    )?,
                    services: read_services(),
                },
                RaftImageStorage::Extents => CellGroupApplyImages::Extents {
                    images: NodeExtentStore::open(
                        path.join("extents"),
                        filesystem.clone(),
                        Default::default(),
                    )?,
                    services: read_services(),
                    limits: Default::default(),
                    cache_directory: path.join("apply-cache"),
                    cache_pool: scratch.clone(),
                    cache: cache_limits(),
                },
            };
            let store = CellGroupArchiveStore::new(
                route,
                ManifestPageStore::open(
                    &path.join("pages"),
                    filesystem,
                    bounds.manifest_pages,
                    bounds.manifest_bytes,
                    bounds.retained_roots,
                )?,
                images,
                bounds.manifest,
                bounds.entries,
                bounds.max_effect_rows,
            )?;
            Ok((store, scratch, private))
        })?
        .await?
}

fn inspect_image<T>(
    image: CellImagePin,
    cache: PathBuf,
    scratch: ScratchPool,
    inspect: impl FnOnce(&'static str, &Connection) -> Result<T>,
) -> Result<T> {
    let (layout, database) = match image {
        CellImagePin::Materialized(pin) => ("materialized", open_immutable(pin, read_services())?),
        CellImagePin::Extents(pin) => (
            "extents",
            open_extent_image(
                pin.view().image(cache, scratch, cache_limits())?,
                read_services(),
            )?,
        ),
        CellImagePin::Empty | CellImagePin::Pending(_) => {
            anyhow::bail!("guest cell has no archived image")
        }
    };
    inspect(layout, database.connection())
}

fn check_rows(database: &Connection, stage: Stage) -> Result<(i64, usize)> {
    let mut statement = database.prepare("SELECT id, delta FROM updates ORDER BY id LIMIT 3")?;
    let mut rows = statement.query([])?;
    let expected = stage.rows();
    let mut count = 0;
    for &(id, delta) in expected {
        let row = rows.next()?.context("missing archived operation")?;
        ensure!(
            row.get_ref(0)?.as_str()? == id && row.get::<_, i64>(1)? == delta,
            "archived operation or delta differs"
        );
        count += delta;
    }
    ensure!(rows.next()?.is_none(), "extra archived operation");
    Ok((count, expected.len()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn archived_rows_require_the_exact_stage_and_operation_ids() -> Result<()> {
        let database = Connection::open_in_memory()?;
        database.execute_batch(
            "CREATE TABLE updates (id TEXT PRIMARY KEY, delta INTEGER NOT NULL);
             INSERT INTO updates VALUES ('original', 2);",
        )?;
        assert_eq!(check_rows(&database, Stage::Original)?, (2, 1));
        assert!(check_rows(&database, Stage::Later).is_err());
        database.execute("INSERT INTO updates VALUES ('next', 4)", [])?;
        assert_eq!(check_rows(&database, Stage::Later)?, (6, 2));
        assert!(check_rows(&database, Stage::Original).is_err());
        database.execute("UPDATE updates SET id = 'same-delta' WHERE id = 'next'", [])?;
        assert!(check_rows(&database, Stage::Later).is_err());
        Ok(())
    }
}
