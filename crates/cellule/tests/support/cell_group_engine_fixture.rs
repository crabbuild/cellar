// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// Shared at each integration target root to preserve the support modules' paths.
#[path = "manifest_pack_fixture.rs"]
#[allow(dead_code)]
mod manifest_pages;

use anyhow::{Context, Result};
use cellule::application::consensus::*;
use cellule::raft::hosting::{
    Catalog, CatalogOptions, CellGroupBirthSpec, CellRange, DirectoryLimits, GroupEntryLimits,
    ImageCommitment, InitialMember, LogOpenMode, LtxImage, ManifestLimits, RaftRuntimeOptions,
    ReplicaLogOptions, RouteEpoch, RuntimeError,
};
use cellule::raft::verification::cell_groups::GroupRoute;
use cellule::raft::verification::{cell_groups::*, *};
use cellule::sdk::ExecutionDomain;
use cellule_ltx::{
    apply::{ImageState, ImageUpdate, LtxSegment},
    generation::{GenerationPin, GenerationStore, ImageId},
    DirectFileSystem, TXID,
};
use raft::prelude::{Message, MessageType};
use sha2::{Digest, Sha256};
use std::{collections::VecDeque, sync::Arc, time::Duration};

struct Voter {
    log: ReplicaLog,
    owner: Option<CellGroupOwner>,
    pages: Option<ManifestPageStore>,
    images: GenerationStore,
    extents: Option<cellule_ltx::internal::NodeExtentStore>,
    tree: ManifestTree,
    gate: Arc<fault::Gate>,
    paused: bool,
    held: Option<CellGroupApply>,
    filesystem_work: bool,
}

struct Cluster {
    _root: tempfile::TempDir,
    domain: ExecutionDomain,
    directory: RangeDirectory,
    store: Arc<dyn object_store::ObjectStore>,
    birth: CellGroupBirth,
    voters: Vec<Voter>,
    network: VecDeque<Message>,
    reads: Vec<(usize, Term, LogIndex, Vec<u8>)>,
    options: RaftRuntimeOptions,
}

#[derive(Clone, Copy)]
struct ClusterLogLimits {
    max_groups: Option<usize>,
    retention: CellGroupLogRetentionLimits,
    target_file_bytes: u64,
    purge_threshold_bytes: u64,
    purge_interval_ms: Option<u64>,
}

struct ClusterBirthOptions {
    group: GroupId,
    image_storage: RaftImageStorage,
    minimum: Durability,
    log: ClusterLogLimits,
}

impl Default for ClusterLogLimits {
    fn default() -> Self {
        Self {
            max_groups: None,
            retention: Default::default(),
            target_file_bytes: 16 * 1024 * 1024,
            purge_threshold_bytes: 64 * 1024 * 1024,
            purge_interval_ms: Some(1000),
        }
    }
}

impl Cluster {
    async fn new() -> Result<Self> {
        Self::with_options(RaftRuntimeOptions::default()).await
    }

    async fn with_options(options: RaftRuntimeOptions) -> Result<Self> {
        Box::pin(Self::with_storage(
            options,
            tempfile::tempdir()?,
            Arc::new(DirectFileSystem),
        ))
        .await
    }

    async fn with_storage(
        options: RaftRuntimeOptions,
        root: tempfile::TempDir,
        filesystem: Arc<dyn cellule_ltx::FileSystem>,
    ) -> Result<Self> {
        Box::pin(Self::with_storage_schema(
            options, root, filesystem, [6; 32],
        ))
        .await
    }

    async fn with_storage_schema(
        options: RaftRuntimeOptions,
        root: tempfile::TempDir,
        filesystem: Arc<dyn cellule_ltx::FileSystem>,
        schema: [u8; 32],
    ) -> Result<Self> {
        Self::with_store(
            options,
            root,
            filesystem,
            schema,
            Arc::new(object_store::memory::InMemory::new()),
        )
        .await
    }

    async fn with_store(
        options: RaftRuntimeOptions,
        root: tempfile::TempDir,
        filesystem: Arc<dyn cellule_ltx::FileSystem>,
        schema: [u8; 32],
        store: Arc<dyn object_store::ObjectStore>,
    ) -> Result<Self> {
        Self::with_store_minimum(options, root, filesystem, schema, store, Durability::Quorum).await
    }

    async fn with_store_minimum(
        options: RaftRuntimeOptions,
        root: tempfile::TempDir,
        filesystem: Arc<dyn cellule_ltx::FileSystem>,
        schema: [u8; 32],
        store: Arc<dyn object_store::ObjectStore>,
        minimum: Durability,
    ) -> Result<Self> {
        Self::with_store_retention(
            options,
            root,
            filesystem,
            schema,
            store,
            minimum,
            Default::default(),
        )
        .await
    }

    async fn with_store_retention(
        options: RaftRuntimeOptions,
        root: tempfile::TempDir,
        filesystem: Arc<dyn cellule_ltx::FileSystem>,
        schema: [u8; 32],
        store: Arc<dyn object_store::ObjectStore>,
        minimum: Durability,
        retention: CellGroupLogRetentionLimits,
    ) -> Result<Self> {
        Box::pin(Self::with_store_log_limits(
            options,
            root,
            filesystem,
            schema,
            store,
            minimum,
            ClusterLogLimits {
                retention,
                ..Default::default()
            },
        ))
        .await
    }

    async fn with_store_log_limits(
        options: RaftRuntimeOptions,
        root: tempfile::TempDir,
        filesystem: Arc<dyn cellule_ltx::FileSystem>,
        schema: [u8; 32],
        store: Arc<dyn object_store::ObjectStore>,
        minimum: Durability,
        log_limits: ClusterLogLimits,
    ) -> Result<Self> {
        Self::with_store_birth(
            options,
            root,
            filesystem,
            schema,
            store,
            ClusterBirthOptions {
                group: GroupId::new([3; 16])?,
                image_storage: RaftImageStorage::Materialized,
                minimum,
                log: log_limits,
            },
        )
        .await
    }

    async fn with_store_birth(
        options: RaftRuntimeOptions,
        root: tempfile::TempDir,
        filesystem: Arc<dyn cellule_ltx::FileSystem>,
        schema: [u8; 32],
        store: Arc<dyn object_store::ObjectStore>,
        birth_options: ClusterBirthOptions,
    ) -> Result<Self> {
        Self::with_store_birth_domain(
            options,
            root,
            filesystem,
            schema,
            store,
            birth_options,
            ExecutionDomain::new(tokio::runtime::Handle::current()),
        )
        .await
    }

    async fn with_store_birth_domain(
        options: RaftRuntimeOptions,
        mut root: tempfile::TempDir,
        filesystem: Arc<dyn cellule_ltx::FileSystem>,
        schema: [u8; 32],
        store: Arc<dyn object_store::ObjectStore>,
        birth_options: ClusterBirthOptions,
        domain: ExecutionDomain,
    ) -> Result<Self> {
        // These owners have no clock: tests tick them, so a commit has to reach
        // the other voters without waiting for a heartbeat.
        let options = RaftRuntimeOptions {
            tick_interval_ms: None,
            ..options
        };
        root.disable_cleanup(true);
        let minimum = birth_options.minimum;
        let log_limits = birth_options.log;
        let history = GroupHistory {
            cluster: ClusterId::new([1; 16])?,
            namespace: NamespaceId::new([2; 16])?,
            group: birth_options.group,
            incarnation: IncarnationId::new([4; 16])?,
        };
        let catalog = Catalog::new(store.clone(), CatalogOptions::default())?;
        let mut config = NamespaceConfig::new(
            history.cluster,
            history.namespace,
            cellule_logic::NamespaceMode::Raft,
            schema,
        );
        config.minimum_durability = minimum;
        config.image_storage = birth_options.image_storage;
        let namespace = domain.run(catalog.open_namespace(config)).await??;
        let directory = RangeDirectory::new(namespace, DirectoryLimits::default())?;
        let request = directory.prepare_group_birth(CellGroupBirthSpec {
            history,
            range: CellRange::all(),
            epoch: RouteEpoch::new(1)?,
            creation: ProposalId::new([5; 16])?,
            voters: (1..=3)
                .map(|n| InitialMember {
                    member: MemberId::new(n).unwrap(),
                    node: NodeId::new([n as u8; 16]).unwrap(),
                })
                .collect(),
            learners: vec![],
        })?;
        domain
            .run(directory.reserve_group_birth(&request))
            .await??;
        let init = directory
            .prepare_initialization(ProposalId::new([7; 16])?, &[request.route().clone()])?;
        domain.run(directory.publish(&init)).await??;
        let birth = domain
            .run(directory.materialize_group_birth(&request))
            .await??;
        let mut voters = Vec::new();
        for n in 1..=3 {
            let base = root.path().join(format!("node-{n}"));
            let gate = fault::Gate::new(None);
            let log = domain
                .run(ReplicaLog::open(
                    {
                        let mut log = ReplicaLogOptions::new(
                            base.join("log"),
                            NodeId::new([n; 16])?,
                            DiskLineage::new([n + 10; 16])?,
                            ProcessGeneration::new([20; 16])?,
                            LogOpenMode::Create,
                        );
                        if let Some(max_groups) = log_limits.max_groups {
                            log.max_groups = max_groups;
                        }
                        log.cell_group_retention = log_limits.retention;
                        log.target_file_bytes = log_limits.target_file_bytes;
                        log.purge_threshold_bytes = log_limits.purge_threshold_bytes;
                        log.purge_interval_ms = log_limits.purge_interval_ms;
                        log
                    },
                    Arc::new(fault::FaultFileSystem { gate: gate.clone() }),
                ))
                .await??;
            let permit = domain
                .run(directory.bootstrap_group_member(&birth, &log))
                .await??;
            let tree = ManifestTree::new(birth.route().clone(), ManifestLimits::default())?;
            let mut pages = ManifestPageStore::open(
                &base.join("pages"),
                filesystem.clone(),
                1024,
                16 * 1024 * 1024,
                16,
            )?;
            let marker = permit.group().group_manifest()?.context("genesis root")?;
            let prepared = tree.prepare_complete(
                permit.group(),
                &mut pages,
                marker.root(),
                marker.position(),
                marker.membership_revision(),
                |_| panic!("empty genesis"),
            )?;
            let owner = domain
                .run(CellGroupOwner::start(
                    permit,
                    prepared,
                    options.clone(),
                    [n; 32],
                ))
                .await??;
            let images =
                GenerationStore::open(base.join("images"), filesystem.clone(), Default::default())?;
            voters.push(Voter {
                log,
                owner: Some(owner),
                pages: Some(pages),
                images,
                extents: None,
                tree,
                gate,
                paused: false,
                held: None,
                filesystem_work: false,
            });
        }
        Ok(Self {
            _root: root,
            domain,
            directory,
            store,
            birth,
            voters,
            network: VecDeque::new(),
            reads: vec![],
            options,
        })
    }

    async fn permit(&self, voter: usize) -> Result<CellGroupBootstrapPermit> {
        Ok(self
            .domain
            .run(
                self.directory
                    .bootstrap_group_member(&self.birth, &self.voters[voter].log),
            )
            .await??)
    }

    async fn drive(&mut self, isolated: bool) -> Result<()> {
        self.drive_partition(isolated, None).await
    }

    async fn drive_partition(&mut self, isolated: bool, excluded: Option<usize>) -> Result<()> {
        self.drive_with_flush(isolated, excluded, true).await
    }

    async fn drive_with_flush(
        &mut self,
        isolated: bool,
        excluded: Option<usize>,
        idle_flush: bool,
    ) -> Result<()> {
        let mut flushed = vec![None; self.voters.len()];
        for _ in 0..2000 {
            let mut progress = false;
            for (n, voter) in self.voters.iter_mut().enumerate() {
                if excluded == Some(n) {
                    continue;
                }
                let event = voter.owner.as_mut().unwrap().poll()?;
                let Some(event) = event else { continue };
                progress = true;
                match event {
                    CellGroupEffect::Persist(work) => {
                        let done = work.run().await?;
                        voter.owner.as_mut().unwrap().complete_persist(done)?;
                    }
                    CellGroupEffect::Message(message) => {
                        if !isolated {
                            self.network.push_back(message);
                        }
                    }
                    CellGroupEffect::Apply(apply) => {
                        if voter.paused {
                            assert!(voter.held.replace(*apply).is_none());
                        } else {
                            let prepared = prepare(voter, &apply)?;
                            voter
                                .owner
                                .as_mut()
                                .unwrap()
                                .complete_apply(apply.ticket, prepared)?;
                        }
                    }
                    CellGroupEffect::Applied {
                        ticket,
                        manifest,
                        durable,
                    } => {
                        assert_eq!(ticket.position(), manifest.position());
                        let persisted = voter.log.cell_groups()?[0].group_manifest()?;
                        if durable {
                            assert_eq!(persisted.as_ref(), Some(manifest.as_ref()));
                        } else {
                            let persisted = persisted.expect("durable root");
                            assert!(persisted.position().index < manifest.position().index);
                            assert_eq!(persisted.route(), manifest.route());
                        }
                    }
                    CellGroupEffect::CheckpointInstalled { manifest }
                    | CellGroupEffect::CheckpointPublished { manifest }
                    | CellGroupEffect::RootPersisted { manifest } => {
                        assert_eq!(
                            voter.log.cell_groups()?[0].group_manifest()?.as_ref(),
                            Some(manifest.as_ref())
                        );
                    }
                    CellGroupEffect::ReadIndex {
                        term,
                        index,
                        context,
                    } => self.reads.push((n, term, index, context)),
                }
            }
            for _ in 0..self.network.len() {
                let message = self.network.pop_front().unwrap();
                let target = message.to as usize - 1;
                if excluded == Some(target) || excluded == Some(message.from as usize - 1) {
                    continue;
                }
                match self.voters[target]
                    .owner
                    .as_mut()
                    .unwrap()
                    .step(message.clone())
                {
                    Ok(()) => progress = true,
                    Err(RuntimeError::NotReady) => self.network.push_back(message),
                    Err(error) => return Err(error.into()),
                }
            }
            // An idle production owner flushes its lazily applied root on the
            // next tick. Quiescence stands in for that tick, once per root.
            if !progress && idle_flush {
                for (n, voter) in self.voters.iter_mut().enumerate() {
                    if excluded == Some(n) {
                        continue;
                    }
                    let owner = voter.owner.as_mut().unwrap();
                    let applied = owner.manifest().marker().clone();
                    let durable = voter.log.cell_groups()?[0].group_manifest()?;
                    if durable.as_ref() != Some(&applied) && flushed[n].as_ref() != Some(&applied) {
                        owner.persist_root()?;
                        flushed[n] = Some(applied);
                        progress = true;
                    }
                }
            }
            // A bounded receiver may refuse messages until a held apply settles.
            // Keep those messages for the next pump instead of busy-spinning.
            if !progress {
                return Ok(());
            }
        }
        anyhow::bail!("group did not quiesce")
    }

    async fn elect(&mut self) -> Result<()> {
        self.voters[0].owner.as_mut().unwrap().campaign()?;
        self.drive(false).await?;
        assert!(self.voters[0].owner.as_ref().unwrap().status()?.ready);
        Ok(())
    }

    async fn close(self) -> Result<()> {
        for mut voter in self.voters {
            drop(voter.owner.take());
            voter.log.close().await?;
        }
        self.domain.shutdown().await;
        Ok(())
    }
}

fn image_id(history: &CellHistory, sequence: u64) -> Result<ImageId> {
    let mut hash = Sha256::new();
    hash.update(history.cell.as_str());
    hash.update(sequence.to_be_bytes());
    Ok(ImageId::new(hash.finalize()[..16].try_into()?)?)
}

fn apply_image(
    store: &GenerationStore,
    history: &CellHistory,
    sequence: u64,
    base: Option<&GenerationPin>,
    image: LtxImage,
    files: &[GroupLtx<'_>],
) -> Result<GenerationPin> {
    let header = cellule_ltx::ltx::Header::parse(files.last().context("LTX")?.bytes)?;
    let ImageCommitment::Sha256(digest) = image.commitment else {
        anyhow::bail!("materialized commitment required")
    };
    let result = ImageState {
        epoch: image.epoch,
        txid: TXID(image.txid),
        checksum: image.checksum,
        digest,
        page_size: header.page_size,
        length: u64::from(header.page_size) * u64::from(header.commit),
    };
    let update = ImageUpdate {
        base: match base {
            Some(pin) => pin.state(),
            None => ImageState::empty(image.epoch)?,
        },
        result,
        segments: files
            .iter()
            .map(|f| LtxSegment {
                bytes: f.bytes,
                min_txid: TXID(f.min_txid),
                max_txid: TXID(f.max_txid),
                page_count: f.page_count as usize,
                decoded_bytes: f.decoded_bytes,
            })
            .collect(),
    };
    Ok(store.prepare(image_id(history, sequence)?, base, &update)?)
}

fn prepare_cell_image(
    stores: (
        &GenerationStore,
        Option<&cellule_ltx::internal::NodeExtentStore>,
    ),
    schema: [u8; 32],
    cell: &CellHistory,
    sequence: u64,
    base: Option<&CellImagePin>,
    image: LtxImage,
    files: &[GroupLtx<'_>],
) -> Result<EnrollmentImage> {
    use cellule_ltx::internal::{
        ExtentManifest, ExtentRootReference, Geometry, ImageBinding, ImageRootUpdate, EXTENT_BYTES,
    };
    let (images, extents) = stores;
    if image.txid == 0 {
        anyhow::ensure!(base.is_none() && files.is_empty());
        return Ok(EnrollmentImage {
            pin: CellImagePin::Empty,
            geometry: CellImageGeometry {
                length: 0,
                page_size: 512,
            },
            effects: EffectSummary::default(),
        });
    }
    let (pin, geometry) = match image.commitment {
        ImageCommitment::Sha256(_) => {
            let base = match base {
                Some(CellImagePin::Materialized(pin)) => Some(pin),
                None => None,
                _ => anyhow::bail!("materialized base"),
            };
            let pin = apply_image(images, cell, sequence, base, image, files)?;
            let geometry = CellImageGeometry {
                length: pin.state().length,
                page_size: pin.state().page_size,
            };
            (CellImagePin::Materialized(pin), geometry)
        }
        ImageCommitment::Extents(result) => {
            let store = extents.context("extent store")?;
            let base = match base {
                Some(CellImagePin::Extents(pin)) => Some(pin.as_ref()),
                None => None,
                _ => anyhow::bail!("extent base"),
            };
            let binding = ImageBinding {
                history: cell_image_history_digest(cell),
                schema,
                epoch: image.epoch,
                txid: image.txid,
                checksum: image.checksum,
            };
            let empty = ExtentManifest::new(
                ImageBinding {
                    txid: 0,
                    checksum: 0,
                    ..binding
                },
                Geometry::new(0, 0)?,
                &[],
            )?;
            let before = base
                .map(|pin| pin.reference())
                .unwrap_or(ExtentRootReference::new(
                    empty.root(),
                    empty.encode()?.len().try_into()?,
                )?);
            let header =
                cellule_ltx::ltx::Header::parse(files.last().context("extent LTX")?.bytes)?;
            let geometry = Geometry::new(
                header.page_size,
                u64::from(header.page_size) * u64::from(header.commit),
            )?;
            let update = ImageRootUpdate {
                base: before,
                result,
                binding,
                geometry,
                segments: files
                    .iter()
                    .map(|file| LtxSegment {
                        bytes: file.bytes,
                        min_txid: TXID(file.min_txid),
                        max_txid: TXID(file.max_txid),
                        page_count: file.page_count as usize,
                        decoded_bytes: file.decoded_bytes,
                    })
                    .collect(),
            };
            let prepared = store.prepare_image_root(
                base,
                &update,
                &images.apply_limits(),
                &mut vec![0; EXTENT_BYTES as usize],
            )?;
            (
                CellImagePin::Extents(Arc::new(prepared.image)),
                CellImageGeometry {
                    length: geometry.length(),
                    page_size: geometry.page_size(),
                },
            )
        }
    };
    Ok(EnrollmentImage {
        pin,
        geometry,
        effects: EffectSummary::default(),
    })
}

fn prepare(voter: &mut Voter, apply: &CellGroupApply) -> Result<PreparedGroupManifest> {
    if apply.entry.get_entry_type() == raft::prelude::EntryType::EntryConfChangeV2 {
        let group = voter.log.cell_group(&apply.base.marker().route().history)?;
        return Ok(voter.tree.prepare_membership(
            voter.pages.as_ref().context("fixture page owner")?,
            &apply.base,
            &apply.entry,
            &raft::Storage::initial_state(&group)?.conf_state,
            &group.membership()?,
        )?);
    }
    if apply.entry.data.is_empty() {
        return Ok(voter.tree.prepare_unchanged(
            voter.pages.as_ref().context("fixture page owner")?,
            &apply.base,
            apply.ticket.position(),
        )?);
    }
    let decoded = CellGroupEntry::decode(
        &apply.entry.data,
        apply.base.marker().route(),
        GroupEntryLimits::default(),
    )?;
    match decoded.command {
        GroupCommand::Enroll { cell, image, files } => {
            let (next, _) = voter.tree.prepare_enrollment(
                voter.pages.as_mut().context("fixture page owner")?,
                &apply.base,
                EnrollmentApply {
                    position: apply.ticket.position(),
                    phase: EnrollmentPhase::Active,
                    entry: &apply.entry.data,
                    limits: GroupEntryLimits::default(),
                },
                |_| {
                    prepare_cell_image(
                        (&voter.images, voter.extents.as_ref()),
                        apply.base.marker().route().schema_digest,
                        &cell,
                        1,
                        None,
                        image,
                        &files,
                    )
                    .map_err(|_| ManifestError::Invalid("fixture initial LTX"))
                },
            )?;
            Ok(next)
        }
        GroupCommand::Mutation(mutation) => {
            let (old, base) = apply.base.pin_cell(&mutation.cell.cell).context("cell")?;
            let prepared = prepare_cell_image(
                (&voter.images, voter.extents.as_ref()),
                apply.base.marker().route().schema_digest,
                &mutation.cell,
                mutation.sequence.get(),
                Some(&base),
                mutation.result,
                &mutation.files,
            )?;
            let leaf = CellManifestLeaf {
                enrollment: old.enrollment.clone(),
                version: CellVersion {
                    history: mutation.cell,
                    sequence: mutation.sequence,
                    image: mutation.result.into(),
                },
                geometry: prepared.geometry,
                last_mutation: apply.ticket.position(),
                witness: CommitWitness {
                    group: decoded.binding.group,
                    position: apply.ticket.position(),
                    proposal: decoded.binding.proposal,
                },
                effects: if voter.filesystem_work {
                    filesystem_effects(&prepared.pin)?
                } else {
                    old.effects
                },
            };
            Ok(voter.tree.prepare_update(
                voter.pages.as_mut().context("fixture page owner")?,
                &apply.base,
                leaf,
                Some(&old.version),
                prepared.pin,
            )?)
        }
        _ => anyhow::bail!("unexpected administration"),
    }
}

// The minimal log fixture normally carries explicit hints forward. The
// filesystem-only registered workload creates native GC work in SQLite, so
// derive that hint from its actual image just as the production applier does.
// This workload declares no other alarms, deliveries or child calls.
fn filesystem_effects(pin: &CellImagePin) -> Result<EffectSummary> {
    let bytes = match pin {
        CellImagePin::Empty => return Ok(Default::default()),
        CellImagePin::Pending(_) => anyhow::bail!("image is not written yet"),
        CellImagePin::Materialized(pin) => {
            anyhow::ensure!(pin.state().length <= 64 * 1024 * 1024);
            images::read(pin)?
        }
        CellImagePin::Extents(pin) => {
            let manifest = pin.manifest();
            anyhow::ensure!(manifest.geometry().length() <= 64 * 1024 * 1024);
            let mut bytes = Vec::new();
            for ordinal in 0..manifest.geometry().extent_count() {
                bytes.extend(
                    pin.view()
                        .read_extent(manifest.extent(ordinal).context("filesystem extent")?)?,
                );
            }
            anyhow::ensure!(bytes.len() as u64 == manifest.geometry().length());
            bytes
        }
    };
    let file = tempfile::NamedTempFile::new()?;
    std::fs::write(file.path(), bytes)?;
    let connection = rusqlite::Connection::open_with_flags(
        file.path(),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    let present: bool = connection.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='__sys_raft_native_work')", [], |row| row.get(0))?;
    let next_alarm_unix_millis = if present {
        let (count, due): (u64, Option<u64>) = connection.query_row(
            "SELECT count(*),min(due) FROM (SELECT due FROM __sys_raft_native_work LIMIT 2)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        anyhow::ensure!(count <= 1, "filesystem fixture native work bound");
        due
    } else {
        None
    };
    Ok(EffectSummary {
        next_alarm_unix_millis,
        ..Default::default()
    })
}

fn history(route: &GroupRoute, name: &str) -> Result<CellHistory> {
    Ok(CellHistory {
        cluster: route.history.cluster,
        namespace: route.history.namespace,
        cell: CellId::new(name)?,
        incarnation: IncarnationId::new([8; 16])?,
    })
}

fn request(
    route: &GroupRoute,
    cell: CellHistory,
    sequence: u64,
    cut: &images::Cut,
) -> Result<Vec<u8>> {
    let image = |state: ImageState| LtxImage {
        epoch: state.epoch,
        txid: state.txid.0,
        checksum: state.checksum,
        commitment: state.digest.into(),
    };
    let files = vec![GroupLtx {
        min_txid: cut.base.txid.0 + 1,
        max_txid: cut.result.txid.0,
        page_count: cut.pages.len() as u64,
        decoded_bytes: cut.pages.len() as u64 * 512,
        bytes: &cut.bytes,
    }];
    let command = if sequence == 1 {
        GroupCommand::Enroll {
            cell,
            image: image(cut.result),
            files,
        }
    } else {
        GroupCommand::Mutation(GroupMutation {
            cell,
            sequence: MutationSequence::new(sequence)?,
            base: image(cut.base),
            result: image(cut.result),
            effects: Default::default(),
            files,
        })
    };
    Ok(CellGroupEntry {
        binding: GroupEntryBinding {
            group: route.history,
            route_epoch: route.epoch,
            birth_digest: route.birth_digest,
            schema_digest: route.schema_digest,
            proposal: ProposalId::new([sequence as u8; 16])?,
        },
        command,
    }
    .encode(route, GroupEntryLimits::default())?)
}
