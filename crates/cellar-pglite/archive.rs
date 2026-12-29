// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Physical backup and exact WAL ranges for an isolated helper directory.
//! Call only on a blocking worker. Files are disposable working copies.
//! The caller publishes a manifest only after storing every checked piece.
#![allow(clippy::disallowed_methods)]

use crate::{
    wal::{Cluster, Lsn, SEGMENT_SIZE},
    Position,
};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

pub const PIECE_SIZE: usize = 4 * 1024 * 1024;
pub const MAX_BASE: u64 = 16 * 1024 * 1024 * 1024;
const MAX_FILES: usize = 65_536;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Piece {
    pub bytes: u32,
    pub sha256: String,
}

impl Piece {
    pub fn of(bytes: &[u8]) -> Result<Self> {
        ensure!(
            (1..=PIECE_SIZE).contains(&bytes.len()),
            "invalid PGlite piece length"
        );
        Ok(Self {
            bytes: bytes.len() as u32,
            sha256: format!("{:x}", Sha256::digest(bytes)),
        })
    }

    pub fn check(&self, bytes: &[u8]) -> Result<()> {
        ensure!(&Self::of(bytes)? == self, "damaged PGlite piece");
        Ok(())
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(
            (1..=PIECE_SIZE as u32).contains(&self.bytes)
                && self.sha256.len() == 64
                && self
                    .sha256
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
            "invalid PGlite piece"
        );
        Ok(())
    }
}

fn check_length(pieces: &[Piece], expected: u64) -> Result<()> {
    let mut remaining = expected;
    for p in pieces {
        p.validate()?;
        ensure!(
            u64::from(p.bytes) == remaining.min(PIECE_SIZE as u64),
            "wrong PGlite piece size"
        );
        remaining -= u64::from(p.bytes);
    }
    ensure!(remaining == 0, "incomplete PGlite archive");
    Ok(())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Wal {
    pub start: Lsn,
    pub end: Position,
    pub pieces: Vec<Piece>,
}

impl Wal {
    pub fn validate(&self, previous: Position) -> Result<()> {
        ensure!(
            self.start == previous.flushed && self.end.ticket > previous.ticket,
            "WAL gap, overlap or ticket regression"
        );
        self.check_pieces()
    }

    fn check_pieces(&self) -> Result<()> {
        ensure!(self.start < self.end.flushed, "empty WAL interval");
        check_length(&self.pieces, self.end.flushed.0 - self.start.0)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Base {
    pub cluster: Cluster,
    pub files: Inventory,
    pub pieces: Vec<Piece>,
    pub label: String,
    pub start: Lsn,
    pub stop: Lsn,
    pub wal: Wal,
}

impl Base {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.cluster.system_id != 0
                && self.cluster.timeline != 0
                && self.cluster.block_size == 8192
                && self.cluster.segment_size as u64 == SEGMENT_SIZE,
            "unsupported PGlite cluster"
        );
        ensure!(
            self.wal.start == self.start.segment_start()
                && self.start < self.stop
                && self.stop <= self.wal.end.flushed
                && self.label.len() <= 16 * 1024
                && self.label.starts_with(&format!(
                    "START WAL LOCATION: {} (file {})\n",
                    self.start,
                    self.start.filename(self.cluster.timeline)
                )),
            "invalid PostgreSQL backup label or boundary"
        );
        check_length(&self.pieces, self.files.validate()?)?;
        self.wal.check_pieces()
    }
}

/// A directory has no length. Files are concatenated in lexical order,
/// with pg_control last as required by the PostgreSQL backup protocol.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Inventory(BTreeMap<String, Option<u64>>);

fn empty_directory(name: &str) -> bool {
    matches!(
        name,
        "pg_wal"
            | "pg_replslot"
            | "pg_stat_tmp"
            | "pg_dynshmem"
            | "pg_serial"
            | "pg_subtrans"
            | "pg_notify"
            | "pg_snapshots"
            | "pg_tblspc"
    )
}

fn excluded(name: &str) -> bool {
    matches!(
        name,
        "pg_internal.init"
            | "postmaster.opts"
            | "postmaster.pid"
            | "backup_label"
            | "backup_label.old"
            | "tablespace_map"
            | "standby.signal"
            | "recovery.signal"
    ) || name.starts_with("pgsql_tmp")
}

const CONTROL: &str = "global/pg_control";

impl Inventory {
    pub fn scan(root: &Path) -> Result<Self> {
        let mut files = Self(BTreeMap::new());
        files.visit(root, Path::new(""))?;
        files.validate()?;
        Ok(files)
    }

    fn visit(&mut self, root: &Path, dir: &Path) -> Result<()> {
        for item in fs::read_dir(root.join(dir))? {
            let item = item?;
            let name = item.file_name();
            let name = name.to_str().context("invalid PGlite filename")?;
            if excluded(name) {
                continue;
            }
            let relative = dir.join(name);
            let path = relative.to_str().context("invalid PGlite path")?;
            ensure!(
                self.0.len() < MAX_FILES && path.len() <= 256,
                "PGlite inventory too large"
            );
            let ty = item.file_type()?;
            ensure!(ty.is_dir() || ty.is_file(), "unsupported PGlite file type");
            let len = if ty.is_dir() {
                None
            } else {
                Some(item.metadata()?.len())
            };
            self.0.insert(path.to_owned(), len);
            if path == "pg_tblspc" {
                ensure!(
                    fs::read_dir(item.path())?.next().is_none(),
                    "tablespaces are unsupported"
                );
            }
            if ty.is_dir() && !empty_directory(name) {
                self.visit(root, &relative)?;
            }
        }
        Ok(())
    }

    fn validate(&self) -> Result<u64> {
        ensure!(
            self.0.len() <= MAX_FILES
                && self.0.get("pg_wal") == Some(&None)
                && self.0.get(CONTROL) == Some(&Some(8192))
                && self.0.get("PG_VERSION") == Some(&Some(3)),
            "incomplete PGlite backup"
        );
        let mut size = 0u64;
        for (path, len) in &self.0 {
            ensure!(
                path.len() <= 256
                    && path.split('/').all(|s| !matches!(s, "" | "." | "..")
                        && s.bytes()
                            .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
                        && !excluded(s)),
                "invalid PGlite backup path"
            );
            if let Some((parent, _)) = path.rsplit_once('/') {
                ensure!(
                    self.0.get(parent) == Some(&None) && !empty_directory(parent),
                    "invalid backup directory"
                );
            }
            if let Some(n) = len {
                size = size.checked_add(*n).context("oversized PGlite backup")?;
                ensure!(size <= MAX_BASE, "PGlite database limit exceeded");
            }
        }
        Ok(size)
    }

    pub(crate) fn entries(&self) -> impl Iterator<Item = (&str, Option<u64>)> {
        self.0
            .iter()
            .filter(|(k, _)| k.as_str() != CONTROL)
            .map(|(k, v)| (k.as_str(), *v))
            .chain(std::iter::once((CONTROL, Some(8192))))
    }

    /// Validate a physical inventory before allocating files for a delta.
    pub fn check_pieces(&self, pieces: &[Piece]) -> Result<()> {
        check_length(pieces, self.validate()?)
    }

    pub fn reader(&self, root: &Path) -> Result<Files> {
        self.validate()?;
        Ok(Files::new(self, root, false))
    }

    pub fn restore(&self, root: &Path) -> Result<Files> {
        self.validate()?;
        fs::DirBuilder::new().mode(0o700).create(root)?;
        for (name, size) in self.entries() {
            if size.is_none() {
                fs::DirBuilder::new().mode(0o700).create(root.join(name))?;
            }
        }
        Ok(Files::new(self, root, true))
    }
}

pub struct Files {
    pending: std::vec::IntoIter<(PathBuf, u64)>,
    current: Option<(File, u64)>,
    writing: bool,
}

impl Files {
    fn new(inventory: &Inventory, root: &Path, writing: bool) -> Self {
        let pending = inventory
            .entries()
            .filter_map(|(name, size)| Some((root.join(name), size?)))
            .collect::<Vec<_>>()
            .into_iter();
        Self {
            pending,
            current: None,
            writing,
        }
    }

    fn advance(&mut self) -> Result<bool> {
        while self.current.as_ref().is_none_or(|(_, n)| *n == 0) {
            let Some((path, n)) = self.pending.next() else {
                return Ok(false);
            };
            let file = if self.writing {
                OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .mode(0o600)
                    .open(path)?
            } else {
                let file = File::open(path)?;
                ensure!(
                    file.metadata()?.len() == n,
                    "PGlite file changed during quiesced backup"
                );
                file
            };
            self.current = Some((file, n));
        }
        Ok(true)
    }

    pub fn read(&mut self) -> Result<Vec<u8>> {
        ensure!(!self.writing, "cannot read from restore");
        let mut buf = vec![0; PIECE_SIZE];
        let mut offset = 0;
        while offset < buf.len() && self.advance()? {
            let (file, n) = self.current.as_mut().context("missing base file")?;
            let take = (*n as usize).min(buf.len() - offset);
            file.read_exact(&mut buf[offset..offset + take])?;
            *n -= take as u64;
            offset += take;
        }
        buf.truncate(offset);
        Ok(buf)
    }

    /// Reserve a whole chunk only when the verified plan placed it in
    /// exactly one file. The helper must start with its pager attached.
    pub fn defer(&mut self, range: &crate::paging::Range) -> Result<()> {
        ensure!(self.writing && self.advance()?, "unexpected deferred range");
        let (file, remaining) = self.current.as_mut().context("missing deferred file")?;
        let count = u64::from(range.piece.bytes);
        ensure!(
            count == PIECE_SIZE as u64
                && *remaining >= count
                && file.stream_position()? == range.offset,
            "misplaced PostgreSQL chunk"
        );
        file.set_len(range.offset + count)?;
        file.seek(SeekFrom::Start(range.offset + count))?;
        *remaining -= count;
        Ok(())
    }

    pub fn write(&mut self, piece: &Piece, mut buf: &[u8]) -> Result<()> {
        ensure!(self.writing, "cannot write to source");
        piece.check(buf)?;
        while !buf.is_empty() {
            ensure!(self.advance()?, "extra PGlite base data");
            let (file, n) = self.current.as_mut().context("missing restore file")?;
            let take = (*n as usize).min(buf.len());
            file.write_all(&buf[..take])?;
            *n -= take as u64;
            buf = &buf[take..];
        }
        Ok(())
    }

    pub fn finish(mut self, root: &Path, label: &str) -> Result<()> {
        ensure!(self.writing && !self.advance()?, "short PGlite backup");
        OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(root.join("backup_label"))?
            .write_all(label.as_bytes())?;
        Ok(())
    }
}

pub fn read_wal(root: &Path, timeline: u32, mut at: Lsn, end: Lsn) -> Result<Vec<u8>> {
    ensure!(at < end, "empty WAL capture");
    let mut bytes = vec![0; (end.0 - at.0).min(PIECE_SIZE as u64) as usize];
    let mut remaining = &mut bytes[..];
    while !remaining.is_empty() {
        let offset = at.0 % SEGMENT_SIZE;
        let n = remaining.len().min((SEGMENT_SIZE - offset) as usize);
        let mut file = File::open(root.join("pg_wal").join(at.filename(timeline)))?;
        ensure!(
            file.metadata()?.len() == SEGMENT_SIZE,
            "truncated source WAL segment"
        );
        file.seek(SeekFrom::Start(offset))?;
        file.read_exact(&mut remaining[..n])?;
        remaining = &mut remaining[n..];
        at.0 += n as u64;
    }
    Ok(bytes)
}

/// Only ever append to the exact selected prefix. Zero-extend the final
/// segment once, after the last validated range. No local tail is reused.
pub struct Redo {
    root: PathBuf,
    timeline: u32,
    at: Lsn,
}

impl Redo {
    pub fn new(root: &Path, base: &Base) -> Result<Self> {
        base.validate()?;
        let root = root.join("pg_wal");
        ensure!(
            fs::read_dir(&root)?.next().is_none(),
            "unclean WAL restore directory"
        );
        Ok(Self {
            root,
            timeline: base.cluster.timeline,
            at: base.wal.start,
        })
    }

    pub fn write(&mut self, piece: &Piece, mut bytes: &[u8]) -> Result<()> {
        piece.check(bytes)?;
        while !bytes.is_empty() {
            let offset = self.at.0 % SEGMENT_SIZE;
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(offset == 0)
                .mode(0o600)
                .open(self.root.join(self.at.filename(self.timeline)))?;
            ensure!(
                file.seek(SeekFrom::End(0))? == offset,
                "discontinuous PGlite WAL"
            );
            let n = bytes.len().min((SEGMENT_SIZE - offset) as usize);
            file.write_all(&bytes[..n])?;
            bytes = &bytes[n..];
            self.at.0 = self.at.0.checked_add(n as u64).context("WAL overflow")?;
        }
        Ok(())
    }

    pub fn finish(self, end: Lsn) -> Result<()> {
        ensure!(self.at == end, "short PGlite WAL");
        if !self.at.0.is_multiple_of(SEGMENT_SIZE) {
            OpenOptions::new()
                .write(true)
                .open(self.root.join(self.at.filename(self.timeline)))?
                .set_len(SEGMENT_SIZE)?;
        }
        Ok(())
    }
}
