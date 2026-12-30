// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A standby belongs to one disposable backend. Only an owner's successful
//! archive CAS can make its snapshots authoritative. The first backup
//! provides a parent manifest. Subsequent deltas all refer to that parent.

use super::{
    asyncrt,
    collection::{Delta, Snapshot},
    journal::Group,
    operations::{Control, Metrics},
    physical::{self, Verified},
    Journal, Working,
};
use anyhow::{ensure, Context, Result};
use cellar_pglite::{
    archive::{self, Base, Inventory, Piece, Wal},
    standby::{Standby, StandbyOptions},
    wal::Lsn,
    Command, Position, Query, Statement,
};
use std::{
    path::{Path, PathBuf},
    sync::atomic::Ordering,
};
use tempfile::TempDir;

struct Parent {
    files: Inventory,
    pieces: Vec<Piece>,
    origins: Vec<u64>,
    label: String,
}

pub(super) struct Replica {
    worker: Standby,
    parent: Option<Parent>,
    _root: TempDir,
}

impl Replica {
    pub fn replay_lsn(&mut self) -> Result<Lsn> {
        let (at, ticket) = self.worker.replay()?;
        ensure!(
            at <= self.worker.published.flushed && ticket <= self.worker.published.ticket,
            "standby replay exceeded captured history"
        );
        Ok(at)
    }

    pub async fn start(
        options: StandbyOptions,
        binary: PathBuf,
        source: &Working,
        journal: &Journal,
    ) -> Result<Self> {
        let directory = options.directory.clone();
        let root =
            asyncrt::blocking(move || tempfile::Builder::new().prefix("pg-").tempdir_in(directory))
                .await??;
        let reference = journal.base().context("missing standby source")?;
        let snapshot: Snapshot = serde_json::from_slice(&journal.get(reference).await?)?;
        snapshot.validate(journal.archive())?;
        let start = snapshot.base.wal.start;
        let cluster = snapshot.base.cluster.clone();
        let end = physical::restore_files(
            journal,
            &root.path().join("data"),
            snapshot.base,
            &snapshot.origins,
            snapshot.delta,
            Some(&options),
            Default::default(),
        )
        .await?;
        let postgres = source.root.path().join("runtime/bin/postgres");
        asyncrt::blocking(move || {
            let worker = Standby::start(
                options,
                &binary,
                &postgres,
                root.path().to_owned(),
                cluster,
                start,
                end,
            )?;
            anyhow::Ok(Self {
                worker,
                parent: None,
                _root: root,
            })
        })
        .await?
    }

    fn copy_checkpoint(&mut self, data: &Path, timeline: u32, end: Position) -> Result<()> {
        let mut cursor = self.worker.published.flushed;
        while cursor < end.flushed {
            let bytes = archive::read_wal(data, timeline, cursor, end.flushed)?;
            self.worker.write(&Piece::of(&bytes)?, &bytes)?;
            cursor.0 += bytes.len() as u64;
        }
        self.worker.publish(end)
    }

    pub(super) fn deliver(&mut self, data: &Path, timeline: u32, groups: &[Group]) -> Result<()> {
        // Standby::write checks every piece against its archive digest.
        // The receiver sees only the final contiguous end, even if a file
        // read or digest check fails halfway through a batch.
        let end = write_confirmed(
            data,
            timeline,
            self.worker.published,
            groups,
            |piece, bytes| self.worker.write(piece, bytes),
        )?;
        self.worker.publish(end)
    }
}

fn write_confirmed(
    data: &Path,
    timeline: u32,
    mut previous: Position,
    groups: &[Group],
    mut write: impl FnMut(&Piece, &[u8]) -> Result<()>,
) -> Result<Position> {
    ensure!(!groups.is_empty(), "empty PostgreSQL standby batch");
    for group in groups {
        let wal = &group.wal;
        wal.validate(previous)?;
        if group.inline.is_empty() {
            let mut at = wal.start;
            for piece in &wal.pieces {
                let bytes = archive::read_wal(data, timeline, at, wal.end.flushed)?;
                write(piece, &bytes)?;
                at.0 += bytes.len() as u64;
            }
        } else {
            ensure!(wal.pieces.len() == 1, "invalid captured standby group");
            write(&wal.pieces[0], &group.inline)?;
        }
        previous = wal.end;
    }
    Ok(previous)
}

impl Working {
    pub async fn start_backup(
        mut self,
        journal: &Journal,
        control: Option<Control>,
    ) -> Result<(Self, Pending)> {
        let staged = journal.staging()?;
        let started = asyncrt::mono_us();
        let (work, replica) = asyncrt::blocking(move || {
            let mut replica = self.replica.take().context("missing PostgreSQL standby")?;
            // Include the source checkpoint and its restartpoint in this
            // cut. The query samples the flushed end without a new ticket.
            self.db.call(Command::Checkpoint)?;
            self.db.call(Command::Query(Query {
                read_only: true,
                statements: vec![Statement::new("SELECT 1")],
            }))?;
            let end = self.db.position();
            ensure!(
                end.ticket == replica.worker.published.ticket,
                "standby ticket changed during backup"
            );
            replica.copy_checkpoint(&self.data(), self.db.cluster().timeline, end)?;
            anyhow::Ok((self, replica))
        })
        .await??;
        let cluster = work.db.cluster().clone();
        let cut = work.db.position();
        let previous = journal
            .end()
            .context("missing PostgreSQL standby predecessor")?;
        ensure!(
            previous.ticket == cut.ticket && previous.flushed <= cut.flushed,
            "unpublished PostgreSQL standby cut"
        );
        let root = work.root.clone();
        let join = asyncrt::try_spawn(async move {
            let _pin = root;
            stage(replica, cluster, staged).await
        })?;
        Ok((
            work,
            Pending {
                control,
                started,
                join,
                cut,
                previous,
                tail: Vec::new(),
            },
        ))
    }
}

struct Staged {
    replica: Replica,
    snapshot: Snapshot,
    archive: u64,
}

pub(super) struct Pending {
    control: Option<Control>,
    started: u64,
    join: asyncrt::TaskHandle<Result<Staged>>,
    cut: Position,
    previous: Position,
    tail: Vec<Wal>,
}

impl Pending {
    /// Only signed-off transaction boundaries enter the pending suffix.
    /// Keep metadata only. The physical slot still pins the source bytes.
    pub fn include(&mut self, journal: &Journal) -> Result<()> {
        let end = journal.end().context("missing PostgreSQL suffix")?;
        if end == self.previous {
            return Ok(());
        }
        let wal = &journal
            .tail()
            .last()
            .context("missing PostgreSQL suffix group")?
            .wal;
        wal.validate(self.previous)?;
        ensure!(wal.end == end, "unconfirmed PostgreSQL suffix");
        self.tail.push(wal.clone());
        self.previous = end;
        Ok(())
    }

    pub async fn discard(self) {
        // Never detach a backup on stop, helper loss or publication error.
        if let Ok(Ok(staged)) = self.join.await {
            let _ = asyncrt::blocking(move || drop(staged)).await;
        }
    }

    /// Return immediately until staging finishes, unless a second barrier
    /// or the retention bound requires the owner to wait at this point.
    pub async fn finish(
        mut self,
        mut work: Working,
        journal: &mut Journal,
        metrics: &Metrics,
        wait: bool,
    ) -> Result<(Working, Option<Self>)> {
        let staged = if wait {
            self.join.await??
        } else {
            match futures_util::poll!(&mut self.join) {
                std::task::Poll::Pending => return Ok((work, Some(self))),
                std::task::Poll::Ready(result) => result??,
            }
        };
        let Staged {
            mut replica,
            mut snapshot,
            archive,
        } = staged;
        ensure!(
            journal.end() == Some(self.previous)
                && snapshot.base.wal.end == self.cut
                && journal.begin_snapshot()? == archive,
            "stale PostgreSQL standby backup"
        );
        if !self.tail.is_empty() {
            let path = work.data();
            let timeline = work.db.cluster().timeline;
            let tail = self.tail;
            replica = asyncrt::blocking(move || {
                for wal in &tail {
                    replica.copy_suffix(&path, timeline, wal)?;
                }
                anyhow::Ok(replica)
            })
            .await??;
            ensure!(
                replica.worker.published == self.previous,
                "missing PostgreSQL standby tail"
            );
            let wal = &mut snapshot.base.wal;
            let mut start = wal.end.flushed;
            // The last partial piece now has more input. Re-read just
            // that piece and the confirmed suffix from private capture.
            if let Some(piece) = wal
                .pieces
                .last()
                .filter(|p| (p.bytes as usize) < archive::PIECE_SIZE)
            {
                start.0 -= u64::from(piece.bytes);
                wal.pieces.pop();
            }
            wal.end = self.previous;
            replica = store_wal(journal, replica, start, &mut wal.pieces).await?;
        }
        snapshot.validate(archive)?;
        let reference = journal.put(serde_json::to_vec(&snapshot)?).await?;
        let end = snapshot.base.wal.end;
        journal.replace(reference, end).await?;
        work.sweep = Some(journal.sweep(&snapshot)?);
        let (mut work, _) = work
            .command(Command::Advance {
                through: end.flushed,
            })
            .await?;
        work.base_end = end.flushed;
        work.replica = Some(replica);
        if snapshot.delta.is_some() {
            metrics.incremental.fetch_add(1, Ordering::Relaxed);
        }
        metrics.snapshots.fetch_add(1, Ordering::Relaxed);
        metrics.max_snapshot_us.fetch_max(
            asyncrt::mono_us().saturating_sub(self.started),
            Ordering::Relaxed,
        );
        metrics.last_lsn.store(end.flushed.0, Ordering::Relaxed);
        metrics
            .replay_lsn
            .store(self.cut.flushed.0, Ordering::Relaxed);
        if let Some(control) = self.control {
            let _ = control.reply.send(());
        }
        Ok((work, None))
    }
}

impl Replica {
    fn copy_suffix(&mut self, path: &Path, timeline: u32, wal: &Wal) -> Result<()> {
        let mut at = wal.start;
        let cut = self.worker.published.flushed;
        ensure!(
            at <= cut && cut < wal.end.flushed,
            "invalid PostgreSQL suffix overlap"
        );
        // The first group includes the already streamed checkpoint. Verify
        // its complete digest before removing the overlapping bytes.
        for piece in &wal.pieces {
            let bytes = archive::read_wal(path, timeline, at, wal.end.flushed)?;
            piece.check(&bytes)?;
            let skip = cut.0.saturating_sub(at.0).min(bytes.len() as u64) as usize;
            if skip < bytes.len() {
                let rest = &bytes[skip..];
                self.worker.write(&Piece::of(rest)?, rest)?;
            }
            at.0 += bytes.len() as u64;
        }
        self.worker.publish(wal.end)
    }
}

async fn stage(
    mut replica: Replica,
    cluster: cellar_pglite::wal::Cluster,
    staged: Journal,
) -> Result<Staged> {
    let journal = &staged;
    let (mut replica, backup, files, reader) = asyncrt::blocking(move || {
        let backup = replica.worker.backup()?;
        let files = Inventory::scan(&backup.path)?;
        let reader = files.reader(&backup.path)?;
        anyhow::Ok((replica, backup, files, reader))
    })
    .await??;
    let archive = journal.archive();
    let (pieces, origins): (Vec<_>, Vec<_>) =
        physical::store_base(journal, reader, &Verified::default())
            .await?
            .into_iter()
            .unzip();
    let delta = if backup.incremental {
        let parent = replica
            .parent
            .as_ref()
            .context("missing PostgreSQL parent backup")?;
        Some(Delta {
            files,
            pieces,
            parent_label: parent.label.clone(),
        })
    } else {
        replica.parent = Some(Parent {
            files,
            pieces,
            origins,
            label: backup.label.clone(),
        });
        None
    };
    let end = replica.worker.published;
    let start = backup.start.segment_start();
    let mut pieces = Vec::new();
    replica = store_wal(journal, replica, start, &mut pieces).await?;
    let parent = replica
        .parent
        .as_ref()
        .context("missing PostgreSQL parent inventory")?;
    let snapshot = Snapshot {
        base: Base {
            cluster,
            files: parent.files.clone(),
            pieces: parent.pieces.clone(),
            label: backup.label.clone(),
            start: backup.start,
            stop: backup.stop,
            wal: Wal { start, end, pieces },
        },
        origins: parent.origins.clone(),
        delta,
    };
    snapshot.validate(archive)?;
    let replica = asyncrt::blocking(move || {
        replica.worker.release(backup)?;
        anyhow::Ok(replica)
    })
    .await??;
    Ok(Staged {
        replica,
        snapshot,
        archive,
    })
}

async fn store_wal(
    journal: &Journal,
    mut replica: Replica,
    start: Lsn,
    pieces: &mut Vec<Piece>,
) -> Result<Replica> {
    let end = replica.worker.published;
    let mut at = start;

    while at < end.flushed {
        let (returned, piece, bytes) = asyncrt::blocking(move || {
            let bytes = replica.worker.read(at)?;
            let piece = Piece::of(&bytes)?;
            anyhow::Ok((replica, piece, bytes))
        })
        .await??;
        replica = returned;
        at = Lsn(at.0 + bytes.len() as u64);
        journal.put_checked(&piece, bytes).await?;
        pieces.push(piece);
    }

    Ok(replica)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queued_captures_use_only_confirmed_bytes_and_reject_gaps() -> Result<()> {
        let root = tempfile::tempdir()?;
        let at = |n: u64| Position {
            ticket: n,
            flushed: Lsn(100 + 3 * n),
        };
        let group = |n: u64| -> Result<Group> {
            let inline = vec![n as u8; 3];
            Ok(Group {
                wal: Wal {
                    start: at(n - 1).flushed,
                    end: at(n),
                    pieces: vec![Piece::of(&inline)?],
                },
                inline,
            })
        };
        // No pg_wal exists here. An inline capture must not reopen it.
        let mut batch = [group(1)?, group(2)?];
        let mut received = Vec::new();
        let end = write_confirmed(root.path(), 1, at(0), &batch, |piece, bytes| {
            piece.check(bytes)?;
            received.extend_from_slice(bytes);
            Ok(())
        })?;
        assert_eq!(received, [1, 1, 1, 2, 2, 2]);
        assert_eq!(end, at(2));
        let deliver =
            |groups: &[Group]| write_confirmed(root.path(), 1, at(0), groups, Piece::check);
        assert!(deliver(&[]).is_err());
        assert!(deliver(&batch[1..]).is_err());
        batch[1].inline[0] ^= 1;
        assert!(deliver(&batch).is_err());
        batch[1].inline.clear();
        assert!(deliver(&batch).is_err());
        Ok(())
    }
}
