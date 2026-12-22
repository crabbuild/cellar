// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! The private command database on tracked, disposable extent residency.
//! Its SQL policy is the same CommandDatabase used by materialized execution.

use super::{
    images::{Images, Options, RootState},
    *,
};
use crate::raft::hosting::{CellUpdate, ImageCommitment, LtxImage};
use crate::storage::CommandDatabase;
use anyhow::{ensure, Result};
use cellar_ltx::{
    internal::{
        db::{observe_extents, ExtentObservation},
        ExtentWorkspace, ImageBinding, WorkspaceOptions,
    },
    Db, TXID,
};
use std::sync::Arc;

pub(super) const WAL_BYTES: u64 = 128 * 1024 * 1024;
const RECYCLE_WAL_BYTES: u64 = WAL_BYTES / 2;
const MAX_WARM_REUSES: u32 = 256;

pub(super) struct RootWorking {
    pub database: CommandDatabase,
    capture: Db,
    workspace: ExtentWorkspace,
    observation: Option<ExtentObservation>,
    initial: RootState,
    frozen: Option<RootState>,
    history: [u8; 32],
    reuses: u32,
    /// Bytes of the last captured change files, kept until the next trim.
    captured_bytes: u64,
}

impl RootWorking {
    pub fn open(
        options: &Options,
        base: Option<&crate::raft::rooted::RootPublishedImage>,
        history: [u8; 32],
    ) -> Result<Self> {
        Self::open_pin(options, base.map(|base| base.image()), history)
    }

    pub fn open_pin(
        options: &Options,
        base: Option<Arc<cellar_ltx::internal::SealedImageRoot>>,
        history: [u8; 32],
    ) -> Result<Self> {
        let Images::Extents {
            workspace: Some(admission),
            cache_directory,
            cache_pool,
            cache,
            ..
        } = &options.images
        else {
            anyhow::bail!("extent storage required");
        };
        ensure!(
            !cache_directory.starts_with(&options.directory),
            "read cache must be outside the private directory"
        );
        let filesystem = options.host.filesystem();
        let path = options.directory.join("working.sqlite");
        crate::raft::working::clean(filesystem.as_ref(), &options.directory, &path)?;
        let empty = ImageBinding {
            history,
            schema: options.application_digest,
            epoch: 1,
            txid: 0,
            checksum: 0,
        };
        let initial = match &base {
            Some(image) => {
                ensure!(
                    image.manifest().binding().history == history
                        && image.manifest().binding().schema == options.application_digest,
                    "working extent history/schema differs"
                );
                RootState::of(image)
            }
            None => RootState::empty(empty)?,
        };
        // Anonymous read-cache files are disposable and never supply recovery
        // authority. Their directory need not survive a crash; immutable image
        // publication still requires the inventory's own persistence barriers.
        filesystem.create_dir_all(cache_directory)?;
        let workspace_options = WorkspaceOptions {
            path: path.clone(),
            sqlite_vfs: options.sqlite_vfs.clone(),
            filesystem,
            max_image_bytes: options.limits.max_image_bytes,
            max_wal_bytes: WAL_BYTES,
            cache_directory: cache_directory.clone(),
            scratch: cache_pool.clone(),
            cache: *cache,
            retention: None,
        };
        let workspace =
            ExtentWorkspace::admitted(base, empty, workspace_options, admission.clone())?;
        let mut capture =
            Db::open_disposable_with_host(&path, options.host.clone(), Some(workspace.vfs_name()))?;
        // Recycle a quiescent writer at a bounded WAL high-water mark. Do not
        // let capture's in-place checkpoint fallback build a full-image delta.
        // The VFS independently caps actual WAL writes before capture runs.
        capture.min_checkpoint_page_n = u32::MAX;
        capture.truncate_page_n = 0;
        capture.checkpoint_interval = std::time::Duration::ZERO;
        capture.require_incremental_capture()?;
        capture.disable_disposable_close_checkpoint()?;
        let database = CommandDatabase::open(
            &path,
            Some(workspace.vfs_name()),
            options.limits.max_image_bytes,
        )?;
        database.framework().set_db_config(
            rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
            true,
        )?;
        receipts::install(database.framework())?;
        if initial.image.txid != 0 {
            capture.seed_continuation(
                TXID(initial.image.txid),
                (initial.geometry.length() / u64::from(initial.geometry.page_size())) as u32,
            )?;
        }
        Ok(Self {
            database,
            capture,
            workspace,
            observation: None,
            initial,
            frozen: None,
            history,
            reuses: 0,
            captured_bytes: 0,
        })
    }

    pub fn matches(
        &self,
        options: &Options,
        base: &crate::raft::rooted::RootPublishedImage,
    ) -> bool {
        self.matches_pin(options, RootState::of(&base.image()))
    }

    pub fn matches_pin(&self, options: &Options, base: RootState) -> bool {
        self.frozen == Some(base)
            && self.reuses < MAX_WARM_REUSES
            && options
                .host
                .metadata(&self.capture.wal_path())
                .is_ok_and(|metadata| metadata.len <= RECYCLE_WAL_BYTES)
    }

    pub fn is_reusable(&self, options: &Options) -> bool {
        self.frozen.is_some()
            && self.reuses < MAX_WARM_REUSES
            && self.database.quiescent().is_some()
            && options
                .host
                .metadata(&self.capture.wal_path())
                .is_ok_and(|metadata| metadata.len <= RECYCLE_WAL_BYTES)
    }

    /// Refund the disk this quiescent writer does not use while it is parked.
    /// Nothing may write through it again until `resume` succeeds.
    pub fn idle(&self, options: &Options) -> Result<()> {
        let workspace = options
            .images
            .workspace()
            .ok_or_else(|| anyhow::anyhow!("admitted workspace required"))?;
        let main = options
            .host
            .metadata(&options.directory.join("working.sqlite"))?
            .len;
        let wal = options.host.metadata(&self.capture.wal_path())?.len;
        workspace.idle(main.saturating_add(wal).saturating_add(self.captured_bytes))?;
        Ok(())
    }

    pub fn resume(&self, options: &Options) -> Result<()> {
        let workspace = options
            .images
            .workspace()
            .ok_or_else(|| anyhow::anyhow!("admitted workspace required"))?;
        workspace.resume()?;
        Ok(())
    }

    pub fn begin_mutation(&mut self) {
        self.frozen = None;
    }

    pub fn captured_image(&self) -> Option<LtxImage> {
        self.frozen.map(|state| state.image)
    }

    pub fn observation_work(&self) -> Option<cellar_ltx::internal::db::ObservationWork> {
        self.observation.as_ref().map(ExtentObservation::work)
    }

    pub fn trim(
        &self,
        options: &Options,
        base: Option<&crate::raft::rooted::RootPublishedImage>,
    ) -> Result<()> {
        self.trim_through(
            options,
            TXID(base.map_or(0, |base| base.image().manifest().binding().txid)),
        )
    }

    pub fn trim_through(&self, options: &Options, txid: TXID) -> Result<()> {
        crate::raft::working::trim_capture(
            &self.capture,
            &options.host,
            options.limits.envelope.max_files,
            txid,
        )
    }

    pub fn capture(
        &mut self,
        options: &Options,
        scope: &cellar_logic::consensus::GroupScope,
        proposal: ProposalId,
        base: Option<&crate::raft::rooted::RootPublishedImage>,
    ) -> Result<CellUpdate> {
        Ok(self
            .capture_pin(options, base.map(|base| RootState::of(&base.image())))?
            .bind(scope.clone(), options.application_digest, proposal))
    }

    pub fn capture_pin(
        &mut self,
        options: &Options,
        base: Option<RootState>,
    ) -> Result<crate::raft::working::CapturedUpdate> {
        let before = base.unwrap_or(self.initial);
        let (position, files, decoded) = crate::raft::working::capture_update(
            &mut self.capture,
            &self.database,
            &options.limits,
            TXID(before.image.txid),
        )?;
        let (length, page_size) = self.database.geometry(options.limits.max_image_bytes)?;
        let history = self.history;
        let observed = observe_extents(
            &self.capture,
            self.observation.as_ref(),
            ImageBinding {
                history,
                schema: options.application_digest,
                epoch: before.image.epoch,
                txid: position.txid.0,
                checksum: position.post_apply_checksum,
            },
            length,
            WAL_BYTES,
        )?;
        ensure!(
            observed.manifest().geometry().page_size() == page_size,
            "root capture geometry changed"
        );
        let reference = cellar_ltx::internal::ExtentRootReference::new(
            observed.manifest().root(),
            u32::try_from(observed.manifest().encode()?.len())?,
        )?;
        let result = LtxImage {
            epoch: before.image.epoch,
            txid: position.txid.0,
            checksum: position.post_apply_checksum,
            commitment: ImageCommitment::Extents(reference),
        };
        self.frozen = Some(RootState {
            image: result,
            geometry: observed.manifest().geometry(),
        });
        let proven = matches!(before.image.commitment, ImageCommitment::Extents(base)
            if observed.proves(base.root(), decoded));
        self.observation = Some(observed);
        self.captured_bytes = files.iter().map(|file| file.bytes.len() as u64).sum();
        self.reuses = self.reuses.saturating_add(1);
        Ok(crate::raft::working::CapturedUpdate {
            base: before.image,
            result,
            files,
            proven,
        })
    }

    pub fn close(self) -> Result<()> {
        drop(self.database);
        self.capture.close()?;
        drop(self.workspace);
        Ok(())
    }
}
