// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Disposable private clusters. Only the selected, fully verified physical
//! history can reach PostgreSQL redo. A new activation publishes its own
//! base before accepting application writes.

use super::collection::{Delta, Snapshot, Sweep};
use super::journal::{Group, Journal, INLINE_LIMIT};
use crate::asyncrt;
use anyhow::{bail, ensure, Context, Result};
use cellar_pglite::paging::Plan;
use cellar_pglite::standby::StandbyOptions;
use cellar_pglite::{
    archive::{self, Base, Inventory, Piece, Redo, Wal},
    limits::StorageLimits,
    process::Session,
    wal::Lsn,
    Command, Outcome, Position,
};
use futures_util::{stream, StreamExt, TryStreamExt};
use std::path::{Path, PathBuf};
use tempfile::TempDir;

// Keep transfer memory bounded independently of the database size. The
// archive order is fixed even if concurrent object requests finish out of order.
const TRANSFERS: usize = 4;

pub(super) type Verified = std::collections::BTreeMap<String, (u32, u64)>;

pub(super) struct Working {
    pub replica: Option<super::standby::Replica>,
    pub db: Session,
    // Drop and join the child before removing its private files.
    pub root: std::sync::Arc<TempDir>,
    verified: Verified,
    pub sweep: Option<Sweep>,
    pub base_end: Lsn,
    pub limits: StorageLimits,
}

impl Working {
    pub fn data(&self) -> PathBuf {
        self.root.path().join("data")
    }

    pub async fn open(
        binary: PathBuf,
        dir: PathBuf,
        journal: &mut Journal,
        limits: StorageLimits,
        standby: Option<StandbyOptions>,
        lazy: Option<(
            super::cache::Cache,
            std::sync::Arc<super::operations::Metrics>,
        )>,
    ) -> Result<Self> {
        let fs = asyncrt::fs();
        let root = asyncrt::blocking(move || {
            let dir = std::path::absolute(dir)?;
            fs.create_dir_all(&dir)?;
            tempfile::Builder::new().prefix("pglite-").tempdir_in(dir)
        })
        .await??;
        let data = root.path().join("data");
        let mut verified = std::collections::BTreeMap::new();
        let mut pager = None;
        let restore = if let Some(reference) = journal.base() {
            let snapshot: Snapshot = serde_json::from_slice(&journal.get(reference).await?)?;
            snapshot.validate(journal.archive())?;
            let Snapshot {
                base,
                origins,
                delta,
            } = snapshot;
            let end = journal.end().context("missing PostgreSQL recovery end")?;
            ensure!(
                end.flushed
                    .0
                    .checked_sub(base.wal.end.flushed.0)
                    .is_some_and(|n| n <= limits.recovery_wal_bytes + limits.wal_bytes),
                "recovery WAL exceeds the reserved space"
            );
            let reserved = limits.recovery_space()?;
            let archive_bytes = base.pieces.iter().map(|p| u64::from(p.bytes)).sum::<u64>();
            ensure!(
                archive_bytes <= limits.database_bytes + cellar_pglite::limits::CLUSTER_HEADROOM
                    && end
                        .flushed
                        .0
                        .checked_sub(base.wal.start.0)
                        .is_some_and(|redo| redo <= reserved.saturating_sub(archive_bytes)),
                "PostgreSQL archive exceeds restore reservation"
            );
            let mut plan = Plan::default();
            if let Some((cache, metrics)) = lazy.filter(|_| standby.is_none() && delta.is_none()) {
                plan = cellar_pglite::paging::plan(&base.files, &base.pieces)?;
                if !plan.is_empty() {
                    let path = root.path().join("lazy.json");
                    let body = serde_json::to_vec(&plan)?;
                    let fs = asyncrt::fs();
                    asyncrt::blocking(move || fs.write(&path, &body)).await??;
                    pager = Some(cache.loader(journal, &plan, &origins, metrics)?);
                }
            }
            let cut = restore_files(
                journal,
                &data,
                base.clone(),
                &origins,
                delta,
                standby.as_ref(),
                plan,
            )
            .await?;
            for (piece, origin) in base.pieces.into_iter().zip(origins) {
                verified.insert(piece.sha256, (piece.bytes, origin));
            }
            Some((base.cluster, cut))
        } else {
            None
        };
        let helper = binary.clone();
        let work = asyncrt::blocking(move || -> Result<_> {
            let db = match restore {
                Some((cluster, cut)) => match pager {
                    Some(loader) => {
                        Session::recover_paged(&binary, root.path(), &cluster, cut, limits, loader)?
                    }
                    None => {
                        Session::recover_with_limits(&binary, root.path(), &cluster, cut, limits)?
                    }
                },
                None => Session::init_with_limits(&binary, root.path(), limits)?,
            };
            Ok(Self {
                base_end: db.position().flushed,
                db,
                root: std::sync::Arc::new(root),
                verified,
                sweep: None,
                replica: None,
                limits,
            })
        })
        .await??;
        if work.db.is_paged() {
            let mut work = work;
            work.base_end = journal.end().context("missing lazy restore cut")?.flushed;
            return Ok(work);
        }
        let mut work = work.rebase(journal).await?;
        if let Some(options) = standby {
            work.replica =
                Some(super::standby::Replica::start(options, helper, &work, journal).await?);
        }
        Ok(work)
    }

    /// Serialize physical backup with SQL. Never move the slot or replace
    /// the previous head until the full base and its redo are published.
    pub async fn rebase(mut self, journal: &mut Journal) -> Result<Self> {
        let (work, start, files, reader) = asyncrt::blocking(move || -> Result<_> {
            let Outcome::BackupStarted { start } = self.db.call(Command::StartBackup)? else {
                bail!("missing PostgreSQL backup start")
            };
            let data = self.data();
            let files = Inventory::scan(&data)?;
            let reader = files.reader(&data)?;
            Ok((self, start, files, reader))
        })
        .await??;
        let archive = journal.begin_snapshot()?;
        let (pieces, origins) = store_base(journal, reader, &work.verified)
            .await?
            .into_iter()
            .unzip();
        let (work, finish) = work.command(Command::FinishBackup).await?;
        let Outcome::BackupFinished {
            label,
            stop,
            position,
        } = finish
        else {
            bail!("missing PostgreSQL backup end")
        };
        let cluster = work.db.cluster().clone();
        let wal = capture(
            journal,
            work.data(),
            cluster.timeline,
            start.segment_start(),
            position,
        )
        .await?;
        let base = Base {
            cluster,
            files,
            pieces,
            label,
            start,
            stop,
            wal,
        };
        let snapshot = Snapshot {
            base,
            origins,
            delta: None,
        };
        snapshot.validate(archive)?;
        let reference = journal.put(serde_json::to_vec(&snapshot)?).await?;
        journal.replace(reference, position).await?;
        let (mut work, _) = work
            .command(Command::Advance {
                through: position.flushed,
            })
            .await?;
        if archive > 1 {
            work.sweep = Some(journal.sweep(&snapshot)?);
        }
        work.verified = snapshot
            .base
            .pieces
            .into_iter()
            .zip(snapshot.origins)
            .map(|(piece, origin)| (piece.sha256, (piece.bytes, origin)))
            .collect();
        work.base_end = position.flushed;
        Ok(work)
    }

    pub async fn probe(
        mut self,
        metrics: std::sync::Arc<super::operations::Metrics>,
    ) -> Result<Self> {
        asyncrt::blocking(move || {
            self.db.check_alive()?;
            if let Some(replica) = self.replica.as_mut() {
                metrics.replay_lsn.store(
                    replica.replay_lsn()?.0,
                    std::sync::atomic::Ordering::Relaxed,
                );
            }
            anyhow::Ok(self)
        })
        .await?
    }

    pub async fn command(mut self, command: Command) -> Result<(Self, Outcome)> {
        asyncrt::blocking(move || self.db.call(command).map(|reply| (self, reply))).await?
    }
}

pub(super) async fn store_base(
    journal: &Journal,
    reader: archive::Files,
    verified: &Verified,
) -> Result<Vec<(Piece, u64)>> {
    stream::try_unfold(reader, |mut reader| async move {
        asyncrt::blocking(move || -> Result<_> {
            let bytes = reader.read()?;
            if bytes.is_empty() {
                return Ok(None);
            }
            let piece = Piece::of(&bytes)?;
            Ok(Some(((piece, bytes), reader)))
        })
        .await?
    })
    .map_ok(|(piece, bytes)| async move {
        // Reuse only immutable objects actually verified during this restore.
        if let Some(&(length, origin)) = verified.get(&piece.sha256) {
            ensure!(
                length == piece.bytes,
                "inconsistent PostgreSQL chunk length"
            );
            return Ok((piece, origin));
        }
        journal.put_checked(&piece, bytes).await?;
        Ok((piece, journal.archive()))
    })
    .try_buffered(TRANSFERS)
    .try_collect()
    .await
}

async fn capture(
    journal: &Journal,
    data: PathBuf,
    timeline: u32,
    start: Lsn,
    end: Position,
) -> Result<Wal> {
    ensure!(start < end.flushed, "empty PostgreSQL capture");
    let stride = archive::PIECE_SIZE as u64;
    let count = (end.flushed.0 - start.0).div_ceil(stride);
    let pieces = stream::iter(0..count)
        .map(|index| {
            let root = data.clone();
            let at = Lsn(start.0 + index * stride);
            async move {
                let (piece, bytes) = asyncrt::blocking(move || -> Result<_> {
                    let bytes = archive::read_wal(&root, timeline, at, end.flushed)?;
                    Ok((Piece::of(&bytes)?, bytes))
                })
                .await??;
                journal.put_checked(&piece, bytes).await?;
                anyhow::Ok(piece)
            }
        })
        .buffered(TRANSFERS)
        .try_collect()
        .await?;
    Ok(Wal { start, end, pieces })
}

pub(super) async fn capture_group(journal: &Journal, work: &Working) -> Result<Group> {
    let start = journal.end().context("missing PGlite base")?.flushed;
    let end = work.db.position();
    let timeline = work.db.cluster().timeline;
    let data = work.data();
    ensure!(start < end.flushed, "write has no flushed WAL");
    ensure!(
        end.flushed.0 - start.0 <= work.limits.wal_bytes,
        "oversized WAL group"
    );
    let group = if end.flushed.0 - start.0 <= super::fleet::PEER_BYTES {
        let inline =
            asyncrt::blocking(move || archive::read_wal(&data, timeline, start, end.flushed))
                .await??;
        let pieces = vec![Piece::of(&inline)?];
        Group {
            wal: Wal { start, end, pieces },
            inline,
        }
    } else {
        Group {
            wal: capture(journal, data, timeline, start, end).await?,
            inline: Vec::new(),
        }
    };
    Ok(group)
}

async fn unpack(
    journal: &Journal,
    data: &Path,
    inventory: Inventory,
    pieces: Vec<Piece>,
    origins: &[u64],
    label: String,
    plan: Plan,
) -> Result<()> {
    let path = data.to_owned();
    let mut files = asyncrt::blocking(move || inventory.restore(&path)).await??;
    let downloads = pieces
        .into_iter()
        .zip(origins.iter().copied())
        .enumerate()
        .map(|(index, (piece, origin))| (piece, origin, plan.get(&(index as u32)).cloned()));
    let mut downloads = stream::iter(downloads)
        .map(|(piece, origin, range)| async move {
            let bytes = if range.is_some() {
                None
            } else {
                Some(journal.download_at(&piece, origin).await?)
            };
            anyhow::Ok((piece, bytes, range))
        })
        .buffered(TRANSFERS);
    while let Some((piece, bytes, range)) = downloads.try_next().await? {
        files = asyncrt::blocking(move || {
            match range {
                Some(range) => files.defer(&range)?,
                None => files.write(&piece, &bytes.context("missing PostgreSQL chunk")?)?,
            }
            anyhow::Ok(files)
        })
        .await??;
    }
    let path = data.to_owned();
    asyncrt::blocking(move || files.finish(&path, &label)).await?
}

pub(super) async fn restore_files(
    journal: &Journal,
    data: &Path,
    base: Base,
    origins: &[u64],
    delta: Option<Delta>,
    standby: Option<&StandbyOptions>,
    plan: Plan,
) -> Result<Position> {
    if let Some(delta) = delta {
        let options = standby
            .context("PostgreSQL incremental recovery requires a standby toolchain")?
            .clone();
        let root = data.parent().context("missing private restore directory")?;
        let parent = root.join("full");
        let child = root.join("delta");
        let target = data.to_owned();
        let current = vec![journal.archive(); delta.pieces.len()];
        unpack(
            journal,
            &parent,
            base.files.clone(),
            base.pieces.clone(),
            origins,
            delta.parent_label,
            Plan::default(),
        )
        .await?;
        unpack(
            journal,
            &child,
            delta.files,
            delta.pieces,
            &current,
            base.label.clone(),
            Plan::default(),
        )
        .await?;
        let fs = asyncrt::fs();
        asyncrt::blocking(move || -> Result<()> {
            options.check_tools()?;
            options.combine(&parent, &child, &target)?;
            fs.remove_dir_all(&parent)?;
            fs.remove_dir_all(&child)?;
            Ok(())
        })
        .await??;
    } else {
        unpack(
            journal,
            data,
            base.files.clone(),
            base.pieces.clone(),
            origins,
            base.label.clone(),
            plan,
        )
        .await?;
    }
    let path = data.to_owned();
    let (base, mut redo) = asyncrt::blocking(move || -> Result<_> {
        let redo = Redo::new(&path, &base)?;
        Ok((base, redo))
    })
    .await??;
    for p in &base.wal.pieces {
        let bytes = journal.download(p).await?;
        let piece = p.clone();
        redo = asyncrt::blocking(move || redo.write(&piece, &bytes).map(|()| redo)).await??;
    }
    let mut cut = base.wal.end;
    for reference in journal.history().await? {
        let groups = journal.groups(&reference).await?;
        (redo, cut) = apply_groups(journal, redo, cut, &groups).await?;
    }
    (redo, cut) = apply_groups(journal, redo, cut, journal.tail()).await?;
    ensure!(
        journal.end() == Some(cut),
        "PostgreSQL history misses requested recovery cut"
    );
    asyncrt::blocking(move || redo.finish(cut.flushed)).await??;
    Ok(cut)
}

async fn apply_groups(
    journal: &Journal,
    mut redo: Redo,
    mut cut: Position,
    groups: &[Group],
) -> Result<(Redo, Position)> {
    for group in groups {
        group.wal.validate(cut)?;
        ensure!(
            group.inline.is_empty()
                || (group.wal.pieces.len() == 1 && group.inline.len() as u64 <= INLINE_LIMIT),
            "invalid inline PostgreSQL record"
        );
        for p in &group.wal.pieces {
            let bytes = if group.inline.is_empty() {
                journal.download(p).await?
            } else {
                bytes::Bytes::copy_from_slice(&group.inline)
            };
            let piece = p.clone();
            redo = asyncrt::blocking(move || redo.write(&piece, &bytes).map(|()| redo)).await??;
        }
        cut = group.wal.end;
    }
    Ok((redo, cut))
}
