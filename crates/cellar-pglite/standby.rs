// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Blocking control of a private, disposable PostgreSQL standby. The host
//! owns storage reservations and serializes commands on its blocking pool.
//! Only verified WAL is fed to the sender. Standby files never prove writes.
#![allow(clippy::disallowed_methods)]

use crate::{
    archive::Piece,
    wal::{Cluster, Lsn, SEGMENT_SIZE},
    Position,
};
use anyhow::{bail, ensure, Context, Result};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    io::{Seek, SeekFrom, Write},
    os::{fd::OwnedFd, unix::net::UnixStream},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StandbyOptions {
    /// Private scratch volume for the worker, WAL and backup staging.
    pub directory: PathBuf,
    /// Directory containing the matching PostgreSQL 17.5 client tools.
    pub tools: PathBuf,
}

impl StandbyOptions {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.directory.is_absolute() && self.tools.is_absolute(),
            "PostgreSQL standby paths must be absolute"
        );
        Ok(())
    }

    pub fn check_tools(&self) -> Result<()> {
        self.validate()?;
        for tool in [
            "pg_basebackup",
            "pg_verifybackup",
            "pg_combinebackup",
            "psql",
        ] {
            let result = run(Command::new(self.tools.join(tool)).arg("--version"), 10)?;
            ensure!(
                result.split_whitespace().any(|s| s == "17.5"),
                "expected PostgreSQL 17.5 {tool}"
            );
        }
        Ok(())
    }

    pub fn combine(&self, parent: &Path, delta: &Path, target: &Path) -> Result<()> {
        ensure!(
            !target.try_exists()?,
            "refusing to overwrite PostgreSQL restore path"
        );
        run(
            Command::new(self.tools.join("pg_combinebackup"))
                .arg("-o")
                .arg(target)
                .arg(parent)
                .arg(delta),
            600,
        )?;
        self.verify(target)?;
        // PostgreSQL creates these empty subdirectories even for -X none.
        // Do not accept any pre-existing segment as authority.
        for path in ["pg_wal/archive_status", "pg_wal/summaries"] {
            if target.join(path).is_dir() {
                fs::remove_dir(target.join(path))?;
            }
        }
        ensure!(
            !target.join("standby.signal").exists() && !target.join("recovery.signal").exists(),
            "combined PostgreSQL backup has an unexpected signal file"
        );
        Ok(())
    }

    fn verify(&self, path: &Path) -> Result<()> {
        run(
            Command::new(self.tools.join("pg_verifybackup"))
                .arg("-n")
                .arg(path),
            600,
        )?;
        Ok(())
    }
}

// Tools use fixed arguments and a private socket. Bound diagnostic output
// by sending it to the owning helper's log, never to a waiting pipe.
fn run(command: &mut Command, seconds: u64) -> Result<String> {
    let mut child = command
        .env_clear()
        .env("LANG", "C")
        .env("PGCONNECT_TIMEOUT", "3")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    let deadline = Instant::now() + Duration::from_secs(seconds);
    loop {
        if let Some(status) = child.try_wait()? {
            ensure!(
                status.success(),
                "PostgreSQL tool {:?} exited {status}",
                command.get_program()
            );
            return Ok(String::from_utf8(child.wait_with_output()?.stdout)?
                .trim()
                .to_owned());
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            bail!("PostgreSQL tool {:?} timed out", command.get_program());
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

pub struct Standby {
    options: StandbyOptions,
    root: PathBuf,
    cluster: Cluster,
    child: Child,
    control: UnixStream,
    cursor: Lsn,
    pub published: Position,
    floor: Lsn,
}

pub struct Backup {
    pub path: PathBuf,
    pub start: Lsn,
    pub stop: Lsn,
    pub label: String,
    pub incremental: bool,
}

impl Standby {
    /// The caller has restored an exact base into root/data, including
    /// the WAL through the first published boundary.
    pub fn start(
        options: StandbyOptions,
        binary: &Path,
        postgres: &Path,
        root: PathBuf,
        cluster: Cluster,
        start: Lsn,
        end: Position,
    ) -> Result<Self> {
        options.check_tools()?;
        ensure!(
            start == start.segment_start() && start < end.flushed,
            "invalid standby WAL interval"
        );
        fs::rename(root.join("data/pg_wal"), root.join("capture"))?;
        for name in ["feed", "sql", "data/pg_wal"] {
            fs::create_dir(root.join(name))?;
        }
        File::create_new(root.join("data/standby.signal"))?;
        fs::write(root.join("end"), end.flushed.0.to_be_bytes())?;
        let (control, peer) = UnixStream::pair()?;
        let child = Command::new(binary)
            .current_dir(&root)
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("LANG", "C")
            .env("TZ", "UTC")
            .arg("standby")
            .arg(postgres)
            .arg(cluster.system_id.to_string())
            .arg(cluster.timeline.to_string())
            .stdin(Stdio::from(OwnedFd::from(peer)))
            .stdout(Stdio::null())
            .spawn()?;
        let mut worker = Self {
            options,
            root,
            cluster,
            child,
            control,
            cursor: end.flushed,
            published: end,
            floor: start,
        };
        worker.wait_for_replay()?;
        Ok(worker)
    }

    pub fn write(&mut self, piece: &Piece, bytes: &[u8]) -> Result<()> {
        piece.check(bytes)?;
        let mut bytes = bytes;
        while !bytes.is_empty() {
            let offset = self.cursor.0 % SEGMENT_SIZE;
            let path = self
                .root
                .join("capture")
                .join(self.cursor.filename(self.cluster.timeline));
            let mut f = OpenOptions::new()
                .create_new(offset == 0)
                .write(true)
                .open(path)?;
            f.seek(SeekFrom::Start(offset))?;
            let count = bytes.len().min((SEGMENT_SIZE - offset) as usize);
            f.write_all(&bytes[..count])?;
            self.cursor.0 = self
                .cursor
                .0
                .checked_add(count as u64)
                .context("standby WAL overflow")?;
            bytes = &bytes[count..];
        }
        Ok(())
    }

    pub fn publish(&mut self, end: Position) -> Result<()> {
        ensure!(
            self.cursor == end.flushed
                && end.ticket >= self.published.ticket
                && self.child.try_wait()?.is_none(),
            "invalid or stopped PostgreSQL standby stream"
        );
        fs::write(self.root.join("next"), end.flushed.0.to_be_bytes())?;
        fs::rename(self.root.join("next"), self.root.join("end"))?;
        self.published = end;
        Ok(())
    }

    pub fn replay(&mut self) -> Result<(Lsn, u64)> {
        ensure!(self.child.try_wait()?.is_none(), "standby helper stopped");
        let result = run(Command::new(self.options.tools.join("psql"))
            .args(["-XAtq","-w","-h"]).arg(self.root.join("sql"))
            .args(["-U","postgres","-d","postgres","-v","ON_ERROR_STOP=1","-c",
                "SELECT pg_is_in_recovery(),system_identifier,timeline_id,pg_last_wal_replay_lsn(),ticket FROM pg_control_system(),pg_control_checkpoint(),cellar_private.boundary"]),10)?;
        let fields: Vec<_> = result.split('|').collect();
        let ["t", id, tli, at, ticket] = fields.as_slice() else {
            bail!("invalid standby status or promotion")
        };
        ensure!(
            id.parse::<u64>()? == self.cluster.system_id
                && tli.parse::<u32>()? == self.cluster.timeline,
            "PostgreSQL standby left the source history"
        );
        Ok((at.parse()?, ticket.parse()?))
    }

    fn wait_for_replay(&mut self) -> Result<()> {
        let deadline = Instant::now() + Duration::from_secs(120);
        loop {
            let progress = self.replay();
            if let Ok((at, ticket)) = &progress {
                ensure!(
                    *at <= self.published.flushed && *ticket <= self.published.ticket,
                    "standby advanced beyond its input"
                );
                if *at == self.published.flushed && *ticket == self.published.ticket {
                    return Ok(());
                }
            }
            if Instant::now() >= deadline || self.child.try_wait()?.is_some() {
                bail!(
                    "PostgreSQL standby failed to reach {:?}, last status: {progress:?}",
                    self.published
                )
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    pub fn backup(&mut self) -> Result<Backup> {
        self.wait_for_replay()?;
        let parent = self.root.join("parent");
        let incremental = parent.exists();
        let path = if incremental {
            self.root.join("delta")
        } else {
            parent.clone()
        };
        ensure!(!path.try_exists()?, "previous standby backup not released");
        let mut command = Command::new(self.options.tools.join("pg_basebackup"));
        command
            .args(["-w", "-U", "postgres", "-h"])
            .arg(self.root.join("sql"))
            .arg("-D")
            .arg(&path)
            .args(["-X", "none", "-c", "fast", "--manifest-checksums=CRC32C"]);
        if incremental {
            command.arg("-i").arg(parent.join("backup_manifest"));
        }
        run(&mut command, 600)?;
        self.options.verify(&path)?;
        let info: serde_json::Value =
            serde_json::from_reader(File::open(path.join("backup_manifest"))?)?;
        let ranges = info["WAL-Ranges"]
            .as_array()
            .context("missing PostgreSQL WAL ranges")?;
        let [range] = ranges.as_slice() else {
            bail!("standby backup spans timelines")
        };
        let start: Lsn = range["Start-LSN"]
            .as_str()
            .context("missing start LSN")?
            .parse()?;
        let stop: Lsn = range["End-LSN"]
            .as_str()
            .context("missing end LSN")?
            .parse()?;
        let label = fs::read_to_string(path.join("backup_label"))?;
        ensure!(
            range["Timeline"].as_u64() == Some(u64::from(self.cluster.timeline))
                && start.segment_start() >= self.floor
                && start < stop
                && stop <= self.published.flushed
                && label.contains("BACKUP FROM: standby")
                && label.contains("INCREMENTAL FROM LSN:") == incremental,
            "invalid PostgreSQL standby snapshot boundary"
        );
        self.wait_for_replay()?;
        Ok(Backup {
            path,
            start,
            stop,
            label,
            incremental,
        })
    }

    pub fn read(&self, at: Lsn) -> Result<Vec<u8>> {
        ensure!(
            at >= self.floor && at < self.published.flushed,
            "missing PostgreSQL standby WAL"
        );
        let mut result = Vec::new();
        let mut cursor = at;
        while cursor < self.published.flushed && result.len() < crate::archive::PIECE_SIZE {
            let remaining = crate::archive::PIECE_SIZE - result.len();
            let offset = cursor.0 % SEGMENT_SIZE;
            let n = (self.published.flushed.0 - cursor.0)
                .min(SEGMENT_SIZE - offset)
                .min(remaining as u64);
            let mut file = File::open(
                self.root
                    .join("capture")
                    .join(cursor.filename(self.cluster.timeline)),
            )?;
            file.seek(SeekFrom::Start(offset))?;
            let start = result.len();
            result.resize(start + n as usize, 0);
            std::io::Read::read_exact(&mut file, &mut result[start..])?;
            cursor.0 += n;
        }
        Ok(result)
    }

    pub fn release(&mut self, backup: Backup) -> Result<()> {
        if backup.incremental {
            fs::remove_dir_all(backup.path)?;
        }
        let through = backup.start.segment_start();
        while self.floor < through {
            fs::remove_file(
                self.root
                    .join("capture")
                    .join(self.floor.filename(self.cluster.timeline)),
            )?;
            self.floor.0 += SEGMENT_SIZE;
        }
        Ok(())
    }
}

impl Drop for Standby {
    fn drop(&mut self) {
        let _ = self.control.shutdown(std::net::Shutdown::Both);
        let _ = self.child.wait();
    }
}
