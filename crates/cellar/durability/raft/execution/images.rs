// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Physical image choices beneath the one command/receipt/authority owner.
//! Commitment kinds stay explicit; an extent root is never a flat digest.

use super::*;
use crate::raft::hosting::{CellUpdate, ImageCommitment, LtxImage};
use crate::raft::{cache::CommittedImage, rooted::RootPublishedImage};
use cellar_ltx::{
    internal::{
        CacheLimits, ExtentManifest, ExtentRootReference, Geometry, ImageBinding, ImageRootUpdate,
        NodeExtentStore, NodeWorkspace, SealedImageRoot, WorkspaceBounds,
    },
    stream_snapshot::ScratchPool,
    TXID,
};
use std::sync::Arc;

#[derive(Clone)]
pub struct RootPrivateOptions {
    pub workspace: NodeWorkspace,
    pub host: LtxHost,
    pub sqlite_vfs: Option<String>,
    pub images: NodeExtentStore,
    pub query_services: ReadServices,
    pub application_digest: [u8; 32],
    pub limits: ExecutionLimits,
    /// Separate admitted read-cache files; never inside the private directory.
    pub cache_directory: PathBuf,
    pub cache_pool: ScratchPool,
    pub cache: CacheLimits,
}

impl RootPrivateOptions {
    /// Reserve main/WAL plus all bounded captured files and their temporary
    /// replacements before opening a disposable SQLite writer.
    pub fn workspace_bounds(limits: ExecutionLimits) -> Result<WorkspaceBounds, ExecutionError> {
        limits.validate()?;
        // CaptureOutput enforces an aggregate encoded-byte budget before file
        // creation. Admit a retained cut, the new batch and its temporary file.
        let capture_bytes = (limits.envelope.max_payload_bytes as u64)
            .checked_mul(3)
            .ok_or(ExecutionError::Invalid("private capture reservation"))?;
        let bounds = WorkspaceBounds {
            image_bytes: limits.max_image_bytes,
            wal_bytes: super::rooted_working::WAL_BYTES,
            capture_bytes,
        };
        bounds.reservation().map_err(storage)?;
        Ok(bounds)
    }
}

#[derive(Clone)]
pub(super) struct Options {
    pub directory: PathBuf,
    pub host: LtxHost,
    pub sqlite_vfs: Option<String>,
    pub images: Images,
    pub query_services: ReadServices,
    pub application_digest: [u8; 32],
    pub limits: ExecutionLimits,
    /// The node's committed-apply profile, separate from writer/capture bounds.
    root_apply_limits: Option<cellar_ltx::apply::ApplyLimits>,
}

#[derive(Clone)]
pub(super) enum Images {
    Materialized(GenerationStore),
    Extents {
        store: NodeExtentStore,
        workspace: Option<NodeWorkspace>,
        cache_directory: PathBuf,
        cache_pool: ScratchPool,
        cache: CacheLimits,
    },
}

impl From<PrivateOptions> for Options {
    fn from(options: PrivateOptions) -> Self {
        Self {
            directory: options.directory,
            host: options.host,
            sqlite_vfs: options.sqlite_vfs,
            images: Images::Materialized(options.images),
            query_services: options.query_services,
            application_digest: options.application_digest,
            limits: options.limits,
            root_apply_limits: None,
        }
    }
}

impl From<RootPrivateOptions> for Options {
    fn from(options: RootPrivateOptions) -> Self {
        Self {
            directory: options.workspace.directory().to_path_buf(),
            host: options.host.with_filesystem(options.workspace.filesystem()),
            sqlite_vfs: options.sqlite_vfs,
            images: Images::Extents {
                store: options.images,
                workspace: Some(options.workspace),
                cache_directory: options.cache_directory,
                cache_pool: options.cache_pool,
                cache: options.cache,
            },
            query_services: options.query_services,
            application_digest: options.application_digest,
            limits: options.limits,
            root_apply_limits: None,
        }
    }
}

fn same_execution_limits(a: ExecutionLimits, b: ExecutionLimits) -> bool {
    a.envelope == b.envelope
        && a.max_image_bytes == b.max_image_bytes
        && a.max_result_bytes == b.max_result_bytes
        && a.max_client_identities == b.max_client_identities
        && a.max_retained_receipts == b.max_retained_receipts
        && a.max_pending_transactions == b.max_pending_transactions
        && a.max_retry_window_ms == b.max_retry_window_ms
        && a.receipt_reserve_bytes == b.receipt_reserve_bytes
        && a.receipt_maintenance == b.receipt_maintenance
        && a.max_effect_rows == b.max_effect_rows
}

fn same_apply_limits(
    a: Option<cellar_ltx::apply::ApplyLimits>,
    b: Option<cellar_ltx::apply::ApplyLimits>,
) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => {
            a.max_files == b.max_files
                && a.max_total_encoded_bytes == b.max_total_encoded_bytes
                && a.max_total_decoded_bytes == b.max_total_decoded_bytes
                && a.max_total_pages == b.max_total_pages
                && a.decode.max_encoded_bytes == b.decode.max_encoded_bytes
                && a.decode.max_decoded_bytes == b.decode.max_decoded_bytes
                && a.decode.max_pages == b.decode.max_pages
                && a.decode.max_image_bytes == b.decode.max_image_bytes
        }
        _ => false,
    }
}

impl Options {
    pub(super) fn rooted(
        options: RootPrivateOptions,
        limits: Option<cellar_ltx::apply::ApplyLimits>,
    ) -> Self {
        Self {
            root_apply_limits: limits,
            ..options.into()
        }
    }

    pub(super) fn compatible_with_materialized(&self, other: &PrivateOptions) -> bool {
        self.application_digest == other.application_digest
            && same_execution_limits(self.limits, other.limits)
            && self.sqlite_vfs == other.sqlite_vfs
            && matches!(
                &self.images,
                Images::Materialized(store) if store.same_inventory(&other.images)
            )
    }

    pub(super) fn compatible_with_extents(
        &self,
        store: &NodeExtentStore,
        application_digest: [u8; 32],
        limits: ExecutionLimits,
        sqlite_vfs: &Option<String>,
        root_apply_limits: Option<cellar_ltx::apply::ApplyLimits>,
    ) -> bool {
        self.application_digest == application_digest
            && same_execution_limits(self.limits, limits)
            && self.sqlite_vfs == *sqlite_vfs
            && same_apply_limits(self.root_apply_limits, root_apply_limits)
            && matches!(
                &self.images,
                Images::Extents { store: mine, .. } if mine.same_inventory(store)
            )
    }

    pub(super) fn prepare_directory(&self) -> Result<(), ExecutionError> {
        let filesystem = self.host.filesystem();
        if let Some(workspace) = self.images.workspace() {
            // This exact live inventory owner created and charged the private
            // directory. Scratch may disappear after a crash; its pin grants
            // neither persistence nor image authority. Validate the path while
            // retaining the full reservation through physical completion.
            if workspace.directory() != self.directory.as_path()
                || !filesystem
                    .symlink_metadata(workspace.directory())
                    .map_err(storage)?
                    .is_dir
            {
                return Err(ExecutionError::Invalid("private workspace directory"));
            }
            return Ok(());
        }
        if !self.directory.is_absolute() || self.directory.components().take(129).count() > 128 {
            return Err(storage(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "bounded absolute directory required",
            )));
        }
        // This directory contains only disposable SQLite/WAL/capture scratch.
        // Every open rebuilds it from an independently authoritative image;
        // neither its existence nor its contents can acknowledge a command.
        // Durable previews, committed images and the replicated log retain
        // their own persistence barriers. Repeating ancestor fsync here adds
        // serial I/O to every command without protecting recovery state.
        filesystem.create_dir_all(&self.directory).map_err(storage)
    }

    /// Cell writers rebuild scratch from a separately sealed image before entry.
    /// Its directories need no crash-persistence barrier; the live lock and
    /// workspace reservation still outlive every physical producer.
    pub(super) fn prepare_cell_scratch(&self) -> Result<(), ExecutionError> {
        if self.images.workspace().is_some() {
            return self.prepare_directory();
        }
        if !self.directory.is_absolute() || self.directory.components().take(129).count() > 128 {
            return Err(storage(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "bounded absolute directory required",
            )));
        }
        self.host
            .filesystem()
            .create_dir_all(&self.directory)
            .map_err(storage)
    }

    /// Only shared-cell private scratch is disposable here. Keep the lock inode
    /// and sealed image stores; an unresolved producer still owns this directory
    /// until its physical callback/settlement has joined.
    pub(super) fn discard_cell_scratch(&self) -> anyhow::Result<()> {
        if let Images::Materialized(_) = &self.images {
            crate::raft::working::clean(
                self.host.filesystem().as_ref(),
                &self.directory,
                &self.directory.join("working.sqlite"),
            )?;
        }
        Ok(())
    }

    pub fn materialized(&self) -> anyhow::Result<PrivateOptions> {
        let Images::Materialized(images) = &self.images else {
            anyhow::bail!("materialized private storage required");
        };
        Ok(PrivateOptions {
            directory: self.directory.clone(),
            host: self.host.clone(),
            sqlite_vfs: self.sqlite_vfs.clone(),
            images: images.clone(),
            query_services: self.query_services.clone(),
            application_digest: self.application_digest,
            limits: self.limits,
        })
    }
}

#[derive(Clone)]
pub(crate) enum Published {
    Materialized(PublishedImage),
    Rooted(RootPublishedImage),
}

impl Published {
    pub fn scope(&self) -> &cellar_logic::consensus::GroupScope {
        match self {
            Self::Materialized(image) => image.scope(),
            Self::Rooted(image) => image.scope(),
        }
    }

    pub fn application_digest(&self) -> [u8; 32] {
        match self {
            Self::Materialized(image) => image.application_digest(),
            Self::Rooted(image) => image.application_digest(),
        }
    }

    pub fn position(&self) -> LogPosition {
        match self {
            Self::Materialized(image) => image.position(),
            Self::Rooted(image) => image.position(),
        }
    }

    pub fn proposal(&self) -> Option<ProposalId> {
        match self {
            Self::Materialized(image) => image.proposal(),
            Self::Rooted(image) => image.proposal(),
        }
    }

    pub fn marker(&self) -> CommittedImage {
        match self {
            Self::Materialized(image) => marker(&image.pin()),
            Self::Rooted(image) => image.marker(),
        }
    }

    pub(super) fn state(&self) -> State {
        match self {
            Self::Materialized(image) => State::Materialized(image.pin().state()),
            Self::Rooted(image) => State::Rooted(RootState::of(&image.image())),
        }
    }

    pub fn flat(&self) -> anyhow::Result<&PublishedImage> {
        match self {
            Self::Materialized(image) => Ok(image),
            Self::Rooted(_) => anyhow::bail!("materialized base required"),
        }
    }

    pub fn rooted(&self) -> anyhow::Result<&RootPublishedImage> {
        match self {
            Self::Rooted(image) => Ok(image),
            Self::Materialized(_) => anyhow::bail!("extent base required"),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct RootState {
    pub image: LtxImage,
    pub geometry: Geometry,
}

impl RootState {
    // Private comparison metadata only. The empty workspace has no durable
    // inventory root and this value cannot stand in for an image seal.
    pub fn empty(binding: ImageBinding) -> anyhow::Result<Self> {
        let geometry = Geometry::new(0, 0)?;
        let manifest = ExtentManifest::new(binding, geometry, &[])?;
        Ok(Self {
            image: LtxImage {
                epoch: binding.epoch,
                txid: binding.txid,
                checksum: binding.checksum,
                commitment: ImageCommitment::Extents(ExtentRootReference::new(
                    manifest.root(),
                    manifest.encode()?.len().try_into()?,
                )?),
            },
            geometry,
        })
    }

    pub fn of(root: &SealedImageRoot) -> Self {
        let binding = root.manifest().binding();
        Self {
            image: LtxImage {
                epoch: binding.epoch,
                txid: binding.txid,
                checksum: binding.checksum,
                commitment: ImageCommitment::Extents(root.reference()),
            },
            geometry: root.manifest().geometry(),
        }
    }

    /// The exact image a cell selects, whether or not it has been written.
    pub fn of_pin(pin: &crate::raft::cell_groups::CellImagePin) -> anyhow::Result<Self> {
        use crate::raft::cell_groups::CellImagePin;
        match pin {
            CellImagePin::Extents(root) => Ok(Self::of(root)),
            CellImagePin::Pending(image) => {
                let geometry = image.geometry();
                Ok(Self {
                    image: image.image(),
                    geometry: Geometry::new(geometry.page_size, geometry.length)?,
                })
            }
            _ => anyhow::bail!("extent image required"),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum State {
    Materialized(ImageState),
    Rooted(RootState),
}

pub(super) enum Preview {
    Materialized(GenerationPin),
    Rooted(Arc<SealedImageRoot>),
}

pub(super) fn cell_preview_id(
    cell: &cellar_logic::cell_group::CellHistory,
    sequence: u64,
    update: &crate::raft::working::CapturedUpdate,
    fallback: ImageId,
) -> Result<ImageId, ExecutionError> {
    match update.result.commitment {
        ImageCommitment::Sha256(_) => crate::raft::cell_groups::materialized_image_id(
            cell,
            sequence,
            crate::raft::working::materialized_result(update.result, &update.files)
                .map_err(private_failure)?,
        ),
        ImageCommitment::Extents(_) => Ok(fallback),
    }
}

pub(super) enum WorkingImage {
    Materialized(Box<crate::raft::working::Working>),
    Rooted(Box<super::rooted_working::RootWorking>),
}

impl WorkingImage {
    pub fn observation_work(&self) -> Option<cellar_ltx::internal::db::ObservationWork> {
        match self {
            Self::Materialized(_) => None,
            Self::Rooted(working) => working.observation_work(),
        }
    }

    pub fn open(
        options: &Options,
        base: Option<&Published>,
        history: [u8; 32],
    ) -> anyhow::Result<Self> {
        match &options.images {
            Images::Materialized(_) => Ok(Self::Materialized(Box::new(
                crate::raft::working::Working::open(
                    &options.materialized()?,
                    base.map(Published::flat).transpose()?,
                )?,
            ))),
            Images::Extents { .. } => Ok(Self::Rooted(Box::new(
                super::rooted_working::RootWorking::open(
                    options,
                    base.map(Published::rooted).transpose()?,
                    history,
                )?,
            ))),
        }
    }

    pub(super) fn open_cell(
        options: &Options,
        base: &crate::raft::cell_groups::CellImagePin,
        history: [u8; 32],
    ) -> anyhow::Result<Self> {
        use crate::raft::cell_groups::CellImagePin;
        match (&options.images, base) {
            (Images::Materialized(_), CellImagePin::Materialized(pin)) => {
                Ok(Self::Materialized(Box::new(
                    crate::raft::working::Working::open_pin(&options.materialized()?, Some(pin))?,
                )))
            }
            (Images::Materialized(_), CellImagePin::Empty) => Ok(Self::Materialized(Box::new(
                crate::raft::working::Working::open_pin(&options.materialized()?, None)?,
            ))),
            (Images::Extents { .. }, CellImagePin::Extents(pin)) => Ok(Self::Rooted(Box::new(
                super::rooted_working::RootWorking::open_pin(options, Some(pin.clone()), history)?,
            ))),
            _ => anyhow::bail!("cell image storage differs"),
        }
    }

    pub(super) fn capture_cell(
        &mut self,
        options: &Options,
        base: &crate::raft::cell_groups::CellImagePin,
    ) -> anyhow::Result<crate::raft::working::CapturedUpdate> {
        use crate::raft::cell_groups::CellImagePin;
        match (self, base) {
            (Self::Materialized(working), CellImagePin::Materialized(pin)) => {
                working.capture_pin(&options.materialized()?, Some(pin))
            }
            (Self::Materialized(working), CellImagePin::Empty) => {
                working.capture_pin(&options.materialized()?, None)
            }
            (Self::Rooted(working), CellImagePin::Extents(_) | CellImagePin::Pending(_)) => {
                working.capture_pin(options, Some(RootState::of_pin(base)?))
            }
            _ => anyhow::bail!("cell image storage differs"),
        }
    }

    pub(super) fn capture_initial(
        &mut self,
        options: &Options,
    ) -> anyhow::Result<crate::raft::working::CapturedUpdate> {
        match self {
            Self::Materialized(working) => working.capture_pin(&options.materialized()?, None),
            Self::Rooted(working) => working.capture_pin(options, None),
        }
    }

    pub fn database(&self) -> &crate::storage::CommandDatabase {
        match self {
            Self::Materialized(working) => &working.database,
            Self::Rooted(working) => &working.database,
        }
    }

    pub fn database_mut(&mut self) -> &mut crate::storage::CommandDatabase {
        // Every writable borrow invalidates the captured cut, even if its
        // caller later aborts. Reuse requires another successful capture.
        self.begin_mutation();
        match self {
            Self::Materialized(working) => &mut working.database,
            Self::Rooted(working) => &mut working.database,
        }
    }

    /// Read a quiescent connection at its captured main/WAL cut. The caller
    /// must hold a proposal whose files were verified to give this image, and
    /// check authority; this supplies data, never proof.
    pub(super) fn captured_connection(
        &self,
        image: cellar_logic::cell_group::CellImage,
    ) -> Option<&rusqlite::Connection> {
        let captured = match self {
            Self::Materialized(working) => working.captured_image(),
            Self::Rooted(working) => working.captured_image(),
        };
        if captured.map(cellar_logic::cell_group::CellImage::from) != Some(image) {
            return None;
        }
        self.database().quiescent()
    }

    /// Lend the connection of [`Self::captured_connection`] to one read-only
    /// query. Reading leaves the captured cut in place.
    pub(super) fn lend_query(
        &mut self,
        image: cellar_logic::cell_group::CellImage,
    ) -> Option<crate::storage::ImmutableQuery> {
        self.captured_connection(image)?;
        match self {
            Self::Materialized(working) => working.database.lend_query(),
            Self::Rooted(working) => working.database.lend_query(),
        }
    }

    pub(super) fn restore_query(
        &mut self,
        query: crate::storage::ImmutableQuery,
    ) -> anyhow::Result<()> {
        match self {
            Self::Materialized(working) => working.database.restore_query(query),
            Self::Rooted(working) => working.database.restore_query(query),
        }
    }

    pub fn begin_mutation(&mut self) {
        match self {
            Self::Materialized(working) => working.begin_mutation(),
            Self::Rooted(working) => working.begin_mutation(),
        }
    }

    pub fn close(self) -> anyhow::Result<()> {
        match self {
            Self::Materialized(working) => (*working).close(),
            Self::Rooted(working) => (*working).close(),
        }
    }

    pub(super) fn close_cell(self, options: &Options) -> anyhow::Result<()> {
        // Close SQLite/WAL capture before removing any path, including when its
        // close reports an error. The caller still owns the private lock.
        let closed = self.close_cell_writer();
        options.discard_cell_scratch()?;
        closed
    }

    pub(super) fn close_cell_writer(self) -> anyhow::Result<()> {
        match self {
            Self::Materialized(working) => (*working).close_for_discard(),
            Self::Rooted(working) => (*working).close(),
        }
    }

    pub(super) fn trim_cell(
        &self,
        options: &Options,
        base: &crate::raft::cell_groups::CellImagePin,
    ) -> anyhow::Result<()> {
        use crate::raft::cell_groups::CellImagePin;
        match (self, base) {
            (Self::Materialized(working), CellImagePin::Materialized(pin)) => {
                working.trim_through(&options.materialized()?, pin.state().txid)
            }
            (Self::Materialized(working), CellImagePin::Empty) => {
                working.trim_through(&options.materialized()?, cellar_ltx::TXID(0))
            }
            (Self::Rooted(working), CellImagePin::Extents(_) | CellImagePin::Pending(_)) => working
                .trim_through(
                    options,
                    cellar_ltx::TXID(RootState::of_pin(base)?.image.txid),
                ),
            _ => anyhow::bail!("cell capture trim storage differs"),
        }
    }

    pub fn trim(&self, options: &Options, base: Option<&Published>) -> anyhow::Result<()> {
        match self {
            Self::Materialized(working) => working.trim(
                &options.materialized()?,
                base.map(Published::flat).transpose()?,
            ),
            Self::Rooted(working) => {
                working.trim(options, base.map(Published::rooted).transpose()?)
            }
        }
    }

    pub fn matches(&self, options: &Options, base: &Published) -> bool {
        match (self, base) {
            (Self::Materialized(working), Published::Materialized(base)) => working.matches(base),
            (Self::Rooted(working), Published::Rooted(base)) => working.matches(options, base),
            _ => false,
        }
    }

    pub(super) fn matches_cell(
        &self,
        options: &Options,
        base: &crate::raft::cell_groups::CellImagePin,
    ) -> bool {
        use crate::raft::cell_groups::CellImagePin;
        match (self, base) {
            (Self::Materialized(working), CellImagePin::Materialized(pin)) => {
                working.matches_pin(Some(pin))
            }
            (Self::Rooted(working), CellImagePin::Extents(_) | CellImagePin::Pending(_)) => {
                RootState::of_pin(base).is_ok_and(|base| working.matches_pin(options, base))
            }
            _ => false,
        }
    }

    pub(super) fn is_reusable(&self, options: &Options) -> bool {
        match self {
            Self::Materialized(working) => working.is_reusable(),
            Self::Rooted(working) => working.is_reusable(options),
        }
    }

    /// Return the reservation a parked writer does not use.
    pub(super) fn idle(&self, options: &Options) -> anyhow::Result<()> {
        match self {
            Self::Materialized(_) => Ok(()),
            Self::Rooted(working) => working.idle(options),
        }
    }

    /// Reserve a parked writer's bounds again before it may write.
    pub(super) fn resume(&self, options: &Options) -> anyhow::Result<()> {
        match self {
            Self::Materialized(_) => Ok(()),
            Self::Rooted(working) => working.resume(options),
        }
    }

    pub fn capture(
        &mut self,
        options: &Options,
        scope: &cellar_logic::consensus::GroupScope,
        proposal: ProposalId,
        base: Option<&Published>,
    ) -> anyhow::Result<CellUpdate> {
        match self {
            Self::Materialized(working) => working.capture(
                &options.materialized()?,
                scope,
                proposal,
                base.map(Published::flat).transpose()?,
            ),
            Self::Rooted(working) => working.capture(
                options,
                scope,
                proposal,
                base.map(Published::rooted).transpose()?,
            ),
        }
    }
}

impl Preview {
    pub(super) fn cell_pin(&self) -> crate::raft::cell_groups::CellImagePin {
        match self {
            Self::Materialized(pin) => {
                crate::raft::cell_groups::CellImagePin::Materialized(pin.clone())
            }
            Self::Rooted(root) => crate::raft::cell_groups::CellImagePin::Extents(root.clone()),
        }
    }

    pub fn state(&self) -> State {
        match self {
            Self::Materialized(pin) => State::Materialized(pin.state()),
            Self::Rooted(root) => State::Rooted(RootState::of(root)),
        }
    }
}

impl Images {
    pub(super) fn preparation_limits(
        &self,
        options: &Options,
    ) -> anyhow::Result<cellar_ltx::apply::ApplyLimits> {
        match self {
            Self::Materialized(store) => Ok(store.apply_limits()),
            Self::Extents { .. } => options
                .root_apply_limits
                .map(Ok)
                .unwrap_or_else(|| apply_limits(options.limits)),
        }
    }

    /// Whether one preparation on any replica admits these captured files.
    pub(super) fn admits(
        &self,
        options: &Options,
        update: &crate::raft::working::CapturedUpdate,
    ) -> bool {
        let Ok(limits) = self.preparation_limits(options) else {
            return false;
        };
        let mut totals = (0usize, 0u64, 0u64);
        update.files.len() <= limits.max_files
            && update.files.iter().all(|file| {
                totals.0 = totals.0.saturating_add(file.bytes.len());
                totals.1 = totals.1.saturating_add(file.decoded_bytes);
                totals.2 = totals.2.saturating_add(file.page_count);
                file.bytes.len() <= limits.decode.max_encoded_bytes
                    && file.decoded_bytes <= limits.decode.max_decoded_bytes
                    && file.page_count <= limits.decode.max_pages as u64
            })
            && totals.0 <= limits.max_total_encoded_bytes
            && totals.1 <= limits.max_total_decoded_bytes
            && totals.2 <= limits.max_total_pages as u64
    }

    pub fn workspace(&self) -> Option<&NodeWorkspace> {
        match self {
            Self::Materialized(_) => None,
            Self::Extents { workspace, .. } => workspace.as_ref(),
        }
    }

    /// Immutable preview and receipt reads need the store, never SQL scratch.
    pub(super) fn detach_workspace(&mut self) {
        if let Self::Extents { workspace, .. } = self {
            workspace.take();
        }
    }

    pub fn root_store(&self) -> Option<&NodeExtentStore> {
        match self {
            Self::Materialized(_) => None,
            Self::Extents { store, .. } => Some(store),
        }
    }

    pub fn validate_workspace(&self, limits: ExecutionLimits) -> Result<(), ExecutionError> {
        if let Self::Extents {
            store, workspace, ..
        } = self
        {
            let workspace = workspace.as_ref().ok_or(ExecutionError::RebuildRequired)?;
            if !store.owns_workspace(workspace)
                || workspace.bounds() != RootPrivateOptions::workspace_bounds(limits)?
            {
                return Err(ExecutionError::Invalid(
                    "private workspace owner/bounds differ",
                ));
            }
        }
        Ok(())
    }

    /// Retain a settled workspace as warm only while the shared extent store
    /// still has spare workspace slots, bytes and root headroom for active work.
    pub(super) fn has_warm_workspace_headroom(&self, limits: ExecutionLimits) -> bool {
        match self {
            Self::Materialized(_) => true,
            Self::Extents { store, .. } => {
                let Ok(bounds) = RootPrivateOptions::workspace_bounds(limits) else {
                    return false;
                };
                let Ok(reservation) = bounds.reservation() else {
                    return false;
                };
                let Some((usage, ext_limits)) = store.observer().capture() else {
                    return false;
                };
                !usage.quarantined
                    && usage.workspaces.saturating_add(2) <= ext_limits.max_workspaces
                    && usage.bytes.saturating_add(reservation.saturating_mul(2))
                        <= ext_limits.max_bytes
                    && usage.roots.saturating_add(16) <= ext_limits.max_roots
            }
        }
    }

    pub fn matches(&self, base: Option<&Published>) -> bool {
        matches!(
            (self, base),
            (
                Self::Materialized(_),
                None | Some(Published::Materialized(_))
            ) | (Self::Extents { .. }, None | Some(Published::Rooted(_)))
        )
    }

    pub fn retire(&self, preview: &Preview) -> anyhow::Result<()> {
        match (self, preview) {
            (Self::Materialized(store), Preview::Materialized(pin)) => Ok(store.retire(pin.id())?),
            (Self::Extents { store, .. }, Preview::Rooted(root)) => Ok(store.retire_preview(root)?),
            _ => anyhow::bail!("preview storage kind differs"),
        }
    }

    pub fn reclaim_private(&self) -> anyhow::Result<()> {
        if let Self::Materialized(store) = self {
            store.reclaim(2)?;
        }
        // One group cannot reconcile the node's references or run node-wide GC.
        Ok(())
    }

    pub fn preview(
        &self,
        options: &Options,
        base: Option<&Published>,
        id: ImageId,
        update: &CellUpdate,
        history: [u8; 32],
    ) -> anyhow::Result<Preview> {
        let pin = base.map(|base| match base {
            Published::Materialized(image) => {
                crate::raft::cell_groups::CellImagePin::Materialized(image.pin())
            }
            Published::Rooted(image) => {
                crate::raft::cell_groups::CellImagePin::Extents(image.image())
            }
        });
        self.preview_payload(
            options,
            pin.as_ref(),
            id,
            crate::raft::working::CapturedUpdateRef {
                base: update.base,
                result: update.result,
                files: &update.files,
            },
            history,
            false,
        )
    }

    /// The prepared image owes its extent syncs to the store's barrier: only
    /// committed apply, which rechecks it and binds that barrier to its root,
    /// may make it durable.
    pub(super) fn preview_cell(
        &self,
        options: &Options,
        base: &crate::raft::cell_groups::CellImagePin,
        id: ImageId,
        update: &crate::raft::working::CapturedUpdate,
        history: [u8; 32],
    ) -> anyhow::Result<Preview> {
        self.preview_payload(options, Some(base), id, update.as_ref(), history, true)
    }

    pub(super) fn preview_initial(
        &self,
        options: &Options,
        id: ImageId,
        update: &crate::raft::working::CapturedUpdate,
        history: [u8; 32],
    ) -> anyhow::Result<Preview> {
        self.preview_payload(options, None, id, update.as_ref(), history, false)
    }

    fn preview_payload(
        &self,
        options: &Options,
        base: Option<&crate::raft::cell_groups::CellImagePin>,
        id: ImageId,
        update: crate::raft::working::CapturedUpdateRef<'_>,
        history: [u8; 32],
        deferred: bool,
    ) -> anyhow::Result<Preview> {
        let crate::raft::working::CapturedUpdateRef {
            base: before,
            result: after,
            files,
        } = update;
        match self {
            Self::Materialized(_) => Ok(Preview::Materialized(
                crate::raft::working::verify_preview_pin(
                    &options.materialized()?,
                    match base {
                        None | Some(crate::raft::cell_groups::CellImagePin::Empty) => None,
                        Some(crate::raft::cell_groups::CellImagePin::Materialized(pin)) => {
                            Some(pin)
                        }
                        _ => anyhow::bail!("materialized base required"),
                    },
                    id,
                    before,
                    after,
                    files,
                )?,
            )),
            Self::Extents { store, .. } => {
                let result = match after.commitment {
                    ImageCommitment::Extents(reference) => reference,
                    _ => anyhow::bail!("extent result required"),
                };
                let before = match before.commitment {
                    ImageCommitment::Extents(reference) => reference,
                    _ => anyhow::bail!("extent base required"),
                };
                let header = cellar_ltx::ltx::Header::parse(
                    &files
                        .last()
                        .ok_or_else(|| anyhow::anyhow!("empty update"))?
                        .bytes,
                )?;
                let base = match base {
                    Some(crate::raft::cell_groups::CellImagePin::Extents(pin)) => {
                        Some(pin.as_ref())
                    }
                    None => None,
                    _ => anyhow::bail!("extent base required"),
                };
                let segments = files
                    .iter()
                    .map(|file| {
                        Ok(cellar_ltx::apply::LtxSegment {
                            bytes: &file.bytes,
                            min_txid: TXID(file.min_txid),
                            max_txid: TXID(file.max_txid),
                            page_count: usize::try_from(file.page_count)?,
                            decoded_bytes: file.decoded_bytes,
                        })
                    })
                    .collect::<anyhow::Result<Vec<_>>>()?;
                let prepare = if deferred {
                    // The private preparation and then PendingCell own a live
                    // pin until exact settlement. A new preview needs no
                    // independent retention entry. Committed apply rechecks
                    // the image, holds its own pin and binds its sync barrier.
                    NodeExtentStore::prepare_deferred_transient_image_root
                } else {
                    NodeExtentStore::prepare_image_root
                };
                let mut buffer = store.acquire_buffer();
                let prepared = prepare(
                    store,
                    base,
                    &ImageRootUpdate {
                        base: before,
                        result,
                        binding: ImageBinding {
                            history,
                            schema: options.application_digest,
                            epoch: after.epoch,
                            txid: after.txid,
                            checksum: after.checksum,
                        },
                        geometry: Geometry::new(
                            header.page_size,
                            u64::from(header.commit) * u64::from(header.page_size),
                        )?,
                        segments,
                    },
                    &self.preparation_limits(options)?,
                    &mut buffer,
                )?;
                Ok(Preview::Rooted(Arc::new(prepared.image)))
            }
        }
    }

    pub fn read(
        &self,
        options: &Options,
        image: &Published,
    ) -> anyhow::Result<cellar_ltx::generation::ImmutableDatabase> {
        let image = match image {
            Published::Materialized(image) => {
                crate::raft::cell_groups::CellImagePin::Materialized(image.pin())
            }
            Published::Rooted(image) => {
                crate::raft::cell_groups::CellImagePin::Extents(image.image())
            }
        };
        self.read_cell(options, &image)
    }

    pub(super) fn read_cell(
        &self,
        options: &Options,
        image: &crate::raft::cell_groups::CellImagePin,
    ) -> anyhow::Result<cellar_ltx::generation::ImmutableDatabase> {
        use crate::raft::cell_groups::CellImagePin;
        match (self, image) {
            (Self::Materialized(_), CellImagePin::Materialized(image)) => {
                Ok(cellar_ltx::generation::open_immutable(
                    image.clone(),
                    options.query_services.clone(),
                )?)
            }
            (
                Self::Extents {
                    cache_directory,
                    cache_pool,
                    cache,
                    ..
                },
                CellImagePin::Extents(image),
            ) => Ok(cellar_ltx::internal::open_extent_image(
                image
                    .view()
                    .image(cache_directory.clone(), cache_pool.clone(), *cache)?,
                options.query_services.clone(),
            )?),
            _ => anyhow::bail!("receipt image storage differs"),
        }
    }
}

pub(super) fn apply_limits(
    limits: ExecutionLimits,
) -> anyhow::Result<cellar_ltx::apply::ApplyLimits> {
    let envelope = limits.envelope;
    Ok(cellar_ltx::apply::ApplyLimits {
        decode: cellar_ltx::ltx::DecodeLimits {
            max_encoded_bytes: envelope.max_payload_bytes,
            max_decoded_bytes: envelope.max_decoded_bytes,
            max_pages: usize::try_from(envelope.max_pages)?,
            max_image_bytes: limits.max_image_bytes,
            ..Default::default()
        },
        max_files: envelope.max_files,
        max_total_encoded_bytes: envelope.max_payload_bytes,
        max_total_decoded_bytes: envelope.max_decoded_bytes,
        max_total_pages: usize::try_from(envelope.max_pages)?,
    })
}

#[cfg(test)]
#[path = "images_tests.rs"]
mod tests;
