// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Disposable private clusters. Only the selected, fully verified physical
//! history can reach PostgreSQL redo. A new activation publishes its own
//! base before accepting application writes.

use super::journal::{Group, Journal, INLINE_LIMIT};
use crate::asyncrt;
use anyhow::{bail, ensure, Context, Result};
use cellar_pglite::{
    archive::{self, Base, Inventory, Piece, Redo, Wal},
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

pub(super) struct Working {
    pub db: Session,
    // Drop and join the child before removing its private files.
    pub root: std::sync::Arc<TempDir>,
}

impl Working {
    pub fn data(&self) -> PathBuf {
        self.root.path().join("data")
    }

    pub async fn open(binary: PathBuf, dir: PathBuf, journal: &mut Journal) -> Result<Self> {
        let fs = asyncrt::fs();
        let root = asyncrt::blocking(move || {
            let dir = std::path::absolute(dir)?;
            fs.create_dir_all(&dir)?;
            tempfile::Builder::new().prefix("pglite-").tempdir_in(dir)
        })
        .await??;
        let data = root.path().join("data");
        let mut verified = std::collections::BTreeMap::new();
        let restore = if let Some(reference) = journal.base() {
            let base: Base = serde_json::from_slice(&journal.get(reference).await?)?;
            base.validate()?;
            let cut = restore_files(journal, &data, base.clone()).await?;
            for piece in base.pieces {
                verified.insert(piece.sha256, piece.bytes);
            }
            Some((base.cluster, cut))
        } else {
            None
        };
        let (work, start, files, reader) = asyncrt::blocking(move || -> Result<_> {
            let mut db = match restore {
                Some((cluster, cut)) => Session::recover(&binary, root.path(), &cluster, cut)?,
                None => Session::init(&binary, root.path())?,
            };
            let Outcome::BackupStarted { start } = db.call(Command::StartBackup)? else {
                bail!("missing PostgreSQL backup start")
            };
            let files = Inventory::scan(&data)?;
            let reader = files.reader(&data)?;
            Ok((
                Self {
                    db,
                    root: std::sync::Arc::new(root),
                },
                start,
                files,
                reader,
            ))
        })
        .await??;
        let pieces = store_base(journal, reader, &verified).await?;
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
        base.validate()?;
        let reference = journal.put(serde_json::to_vec(&base)?).await?;
        journal.replace(reference, position).await?;
        let (work, _) = work
            .command(Command::Advance {
                through: position.flushed,
            })
            .await?;
        Ok(work)
    }

    pub async fn command(mut self, command: Command) -> Result<(Self, Outcome)> {
        asyncrt::blocking(move || self.db.call(command).map(|reply| (self, reply))).await?
    }
}

async fn store_base(
    journal: &Journal,
    reader: archive::Files,
    verified: &std::collections::BTreeMap<String, u32>,
) -> Result<Vec<Piece>> {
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
        if verified.get(&piece.sha256) != Some(&piece.bytes) {
            journal.put_checked(&piece, bytes).await?;
        }
        Ok(piece)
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

pub(super) async fn prove(journal: &mut Journal, work: &Working) -> Result<()> {
    let start = journal.end().context("missing PGlite base")?.flushed;
    let end = work.db.position();
    let timeline = work.db.cluster().timeline;
    let data = work.data();
    ensure!(start < end.flushed, "write has no flushed WAL");
    let group = if end.flushed.0 - start.0 <= INLINE_LIMIT {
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
    journal.append(group).await
}

async fn restore_files(journal: &Journal, data: &Path, base: Base) -> Result<Position> {
    let path = data.to_owned();
    let (base, mut files) =
        asyncrt::blocking(move || base.files.restore(&path).map(|f| (base, f))).await??;
    let mut downloads = stream::iter(base.pieces.clone())
        .map(|piece| async move {
            let bytes = journal.download(&piece).await?;
            anyhow::Ok((piece, bytes))
        })
        .buffered(TRANSFERS);
    while let Some((piece, bytes)) = downloads.try_next().await? {
        files = asyncrt::blocking(move || files.write(&piece, &bytes).map(|()| files)).await??;
    }
    let path = data.to_owned();
    let (base, mut redo) = asyncrt::blocking(move || -> Result<_> {
        files.finish(&path, &base.label)?;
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
