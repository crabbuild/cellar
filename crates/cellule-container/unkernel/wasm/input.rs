// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A hierarchical 9P2000.L export. Guest names never reach a host filesystem.
use super::share::{self, File, Files};
use super::tree;
use crate::Validation;
use anyhow::{ensure, Result};
use bytes::Bytes;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

const LIMIT: usize = 64 << 10;
const REPLY_LIMIT: usize = 1 << 20;
const ROOT: usize = 0;
const NOT_FOUND: u32 = 2;
const INVALID: u32 = 22;
const READ_ONLY: u32 = 30;
const UNSUPPORTED: u32 = 95;

// Linux 9P2000.L wire flags are independent of the host's open(2) ABI.
const DOTL_APPEND: u32 = 0o2000;
const DOTL_DIRECTORY: u32 = 0o200000;

#[derive(Clone)]
pub(in crate::unkernel) struct Input {
    files: Arc<Mutex<Files>>,
    pub(in crate::unkernel) writable: bool,
    create: bool,
    pub(in crate::unkernel) live: bool,
    pub(in crate::unkernel) digest: [u8; 32],
}

impl Input {
    /// Derive WASI metadata from this invocation's frozen 9P grant only.
    pub(super) fn inspect_frozen<T>(&self, read: impl FnOnce(&Files) -> Result<T>) -> Result<T> {
        ensure!(!self.writable && !self.create && !self.live, Validation);
        let files = self.files.lock().map_err(|_| Validation)?;
        read(&files)
    }

    pub(in crate::unkernel) fn new(
        files: impl IntoIterator<Item = (String, Bytes)>,
    ) -> Result<Self> {
        let mut sorted = BTreeMap::new();
        let mut remaining = 64usize << 20;
        for (name, data) in files {
            ensure!(
                sorted.len() < share::MAX_ENTRIES && tree::valid(&name),
                Validation
            );
            remaining = remaining.checked_sub(data.len()).ok_or(Validation)?;
            ensure!(sorted.insert(name, data).is_none(), Validation);
        }
        ensure!(!sorted.is_empty(), Validation);
        let mut digest = Sha256::new();
        for (name, contents) in &sorted {
            digest.update((name.len() as u64).to_le_bytes());
            digest.update(name.as_bytes());
            digest.update((contents.len() as u64).to_le_bytes());
            digest.update(contents);
        }
        Ok(Self {
            files: Arc::new(Mutex::new(tree::build(
                sorted
                    .into_iter()
                    .map(|(n, b)| (n, File::Frozen(b)))
                    .collect(),
                true,
            )?)),
            writable: false,
            create: false,
            live: false,
            digest: digest.finalize().into(),
        })
    }

    #[cfg(test)]
    fn private(files: Vec<(String, Vec<u8>)>) -> Result<Self> {
        Self::private_with_limits(files, Default::default())
    }

    pub(in crate::unkernel) fn private_with_limits(
        files: Vec<(String, Vec<u8>)>,
        limits: crate::unkernel::ShareLimits,
    ) -> Result<Self> {
        ensure!(files.len() <= limits.entries, Validation);
        let mut aliases = Vec::new();
        let mut budget = limits.bytes;
        let mut entries = Vec::new();
        for (name, bytes) in files {
            budget = budget.checked_sub(bytes.len()).ok_or(Validation)?;
            // SQLite can return aliases before their primary names.
            if !name.starts_with('/') || name.starts_with(tree::MODE_PREFIX) {
                entries.push(tree::stored_file(&name, bytes)?);
            } else if let Some(record) = name.strip_prefix("//") {
                let (link, target) = record.split_once("//").ok_or(Validation)?;
                ensure!(
                    bytes.is_empty() && tree::valid(link) && tree::valid(target),
                    Validation
                );
                aliases.push((link.to_owned(), target.to_owned()));
            } else if let Some(link) = name.strip_prefix('/') {
                let file = tree::symlink(String::from_utf8(bytes)?).map_err(|_| Validation)?;
                entries.push((link.to_string(), file));
            }
        }
        Ok(Self {
            files: Arc::new(Mutex::new(tree::reload(entries, aliases, limits)?)),
            writable: true,
            create: true,
            live: false,
            digest: [0; 32],
        })
    }

    #[cfg(unix)]
    pub(in crate::unkernel) fn live(
        root: &std::fs::File,
        names: &[String],
        writable: bool,
    ) -> Result<Self> {
        Ok(Self::pinned(share::grant(root, names, writable)?, writable))
    }

    #[cfg(unix)]
    pub(in crate::unkernel) fn directory(root: &std::fs::File, writable: bool) -> Result<Self> {
        Ok(Self::pinned(share::directory(root, writable)?, writable))
    }

    #[cfg(unix)]
    fn pinned(files: Files, writable: bool) -> Self {
        Self {
            files: Arc::new(Mutex::new(files)),
            writable,
            create: false,
            live: true,
            digest: [0; 32],
        }
    }

    pub(in crate::unkernel) fn contents(&self) -> Result<Vec<(String, Vec<u8>)>> {
        ensure!(self.create, Validation);
        let files = std::mem::take(&mut *self.files.lock().unwrap());
        tree::records(files)
    }
}

#[derive(Clone, Copy)]
struct Fid {
    id: usize,
    append: bool,
}

pub(super) struct Server {
    input: Input,
    limit: usize,
    fids: BTreeMap<u32, Fid>,
    pending: Vec<u8>,
}

type Response<T> = std::result::Result<T, u32>;

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Response<&'a [u8]> {
        let (bytes, tail) = self.0.split_at_checked(n).ok_or(INVALID)?;
        self.0 = tail;
        Ok(bytes)
    }

    fn word(&mut self) -> Response<u32> {
        Ok(u32::from_le_bytes(
            self.take(4)?.try_into().map_err(|_| INVALID)?,
        ))
    }

    fn short(&mut self) -> Response<u16> {
        Ok(u16::from_le_bytes(
            self.take(2)?.try_into().map_err(|_| INVALID)?,
        ))
    }

    fn text(&mut self) -> Response<&'a str> {
        let n = self.short()?;
        std::str::from_utf8(self.take(n as usize)?).map_err(|_| INVALID)
    }

    fn range(&mut self, limit: usize) -> Response<(usize, usize)> {
        let offset = u64::from_le_bytes(self.take(8)?.try_into().map_err(|_| INVALID)?);
        Ok((
            usize::try_from(offset).map_err(|_| INVALID)?,
            (self.word()? as usize).min(limit - 11),
        ))
    }
}

const QT_DIR: u8 = 0x80;
const QT_SYMLINK: u8 = 0x02;

// A client may send either permission bits alone or the matching file
// type. Never apply special privilege bits, or turn a file into a device.
fn permissions(mode: u32, dir: bool) -> Response<u32> {
    let kind = mode & !0o777;
    if kind != 0 && kind != if dir { 0o040000 } else { 0o100000 } {
        return Err(INVALID);
    }
    Ok(mode & 0o777)
}

fn qtype(files: &Files, id: usize) -> u8 {
    if tree::is_dir(files, id) {
        QT_DIR
    } else if matches!(files[tree::inode(files, id) - 1].1, File::Symlink(_)) {
        QT_SYMLINK
    } else {
        0
    }
}

fn qid(out: &mut Vec<u8>, id: usize, kind: u8) {
    out.push(kind);
    out.extend(0u32.to_le_bytes());
    out.extend((id as u64 + 1).to_le_bytes());
}

impl Server {
    pub fn new(input: Input) -> Self {
        Self {
            input,
            limit: LIMIT,
            fids: BTreeMap::new(),
            pending: Vec::new(),
        }
    }

    pub fn reset(&mut self) {
        self.fids.clear();
        self.limit = LIMIT;
        self.pending.clear();
    }

    /// A vsock transfer may contain fragments or multiple messages.
    pub fn feed(&mut self, data: &[u8], replies: &mut Vec<u8>) -> Result<()> {
        ensure!(
            data.len() <= 2 * LIMIT - self.pending.len(),
            "input request limit"
        );
        if self.pending.is_empty() {
            // Most packets contain whole frames. Only retain the incomplete tail.
            let consumed = self.frames(data, replies)?;
            self.pending.extend_from_slice(&data[consumed..]);
        } else {
            let mut pending = std::mem::take(&mut self.pending);
            pending.extend_from_slice(data);
            let consumed = self.frames(&pending, replies)?;
            pending.drain(..consumed);
            self.pending = pending;
        }
        Ok(())
    }

    fn frames(&mut self, data: &[u8], replies: &mut Vec<u8>) -> Result<usize> {
        let mut consumed = 0;
        while let Some(header) = data[consumed..].get(..7) {
            let size = u32::from_le_bytes(header[..4].try_into()?) as usize;
            ensure!((7..=self.limit).contains(&size), "invalid 9p frame");
            let Some(frame) = data[consumed..].get(..size) else {
                break;
            };
            let room = REPLY_LIMIT.saturating_sub(replies.len());
            ensure!(room >= 7, "input response limit");
            if room >= self.limit {
                self.reply(frame, replies)?;
            } else {
                // Near the credit limit, a rejected reply must not make
                // the retained queue grow beyond its byte budget.
                let mut reply = Vec::new();
                self.reply(frame, &mut reply)?;
                ensure!(reply.len() <= room, "input response limit");
                replies.extend_from_slice(&reply);
            }
            consumed += size;
        }
        Ok(consumed)
    }

    fn reply(&mut self, frame: &[u8], out: &mut Vec<u8>) -> Result<()> {
        // A previous frame may still be waiting for peer credit. Only
        // replace the current response if the operation fails partway.
        let start = out.len();
        let kind = frame[4];
        out.extend_from_slice(&frame[..7]);
        match self.request(kind, Reader(&frame[7..]), out) {
            Ok(()) => out[start + 4] = kind + 1,
            Err(errno) => {
                out.truncate(start + 7);
                out[start + 4] = 7; // Rlerror
                out.extend(errno.to_le_bytes());
            }
        }
        let n = out.len() - start;
        if n > self.limit {
            out.truncate(start);
            anyhow::bail!("input response limit");
        }
        out[start..start + 4].copy_from_slice(&(n as u32).to_le_bytes());
        Ok(())
    }

    fn bind(&mut self, fid: u32, id: usize) -> Response<()> {
        if self.fids.len() >= 512 || self.fids.contains_key(&fid) {
            return Err(INVALID);
        }
        self.fids.insert(fid, Fid { id, append: false });
        Ok(())
    }

    fn request(&mut self, kind: u8, mut input: Reader<'_>, out: &mut Vec<u8>) -> Response<()> {
        match kind {
            100 => {
                // Tversion
                let limit = input.word()? as usize;
                if limit < 4096 || input.text()? != "9P2000.L" {
                    return Err(UNSUPPORTED);
                }
                self.fids.clear();
                self.limit = limit.min(LIMIT);
                out.extend((self.limit as u32).to_le_bytes());
                out.extend(b"\x08\x009P2000.L");
                return Ok(());
            }
            104 => {
                // Tattach
                let fid = input.word()?;
                input.word()?;
                input.text()?;
                if input.text()? != "fs1" {
                    return Err(NOT_FOUND);
                }
                self.bind(fid, ROOT)?;
                qid(out, ROOT, QT_DIR);
                return Ok(());
            }
            108 => return Ok(()), // No outstanding operations to flush.
            _ => {}
        }
        let fid = input.word()?;
        let Fid { id, append } = *self.fids.get(&fid).ok_or(NOT_FOUND)?;
        let directory = self.input.files.clone();
        let mut files = directory.lock().unwrap();
        let writable = self.input.writable;
        let node = tree::inode(&files, id);
        let ty = qtype(&files, id);
        let dir = ty == QT_DIR;
        match kind {
            110 => {
                // Twalk
                let next = input.word()?;
                let n = input.short()?;
                if n > 16 {
                    return Err(INVALID);
                }
                let mut dest = id;
                let start = out.len();
                out.extend(n.to_le_bytes());
                for walked in 0..n {
                    let name = input.text()?;
                    match tree::walk(&files, dest, name) {
                        Ok(child) => dest = child,
                        Err(e) if walked == 0 => return Err(e),
                        Err(_) => {
                            out[start..start + 2].copy_from_slice(&walked.to_le_bytes());
                            return Ok(());
                        }
                    }
                    qid(out, tree::inode(&files, dest), qtype(&files, dest));
                }
                if !input.0.is_empty() {
                    return Err(INVALID);
                }
                if next == fid {
                    self.fids.insert(
                        fid,
                        Fid {
                            id: dest,
                            append: false,
                        },
                    );
                } else {
                    self.bind(next, dest)?;
                }
            }
            24 => {
                // Tgetattr, Linux basic attributes
                let (mode, len) = if node == ROOT {
                    (
                        if self.input.create {
                            0o40700u32
                        } else {
                            0o40555u32
                        },
                        0,
                    )
                } else {
                    let file = &files[node - 1].1;
                    (file.mode(writable), file.len().map_err(|_| 5u32)? as u64)
                };
                out.extend(0x7ffu64.to_le_bytes());
                qid(out, node, ty);
                for v in [mode, 0, 0] {
                    out.extend(v.to_le_bytes());
                }
                for v in [
                    files.links(node),
                    0,
                    len,
                    4096,
                    len.div_ceil(512),
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                ] {
                    out.extend(v.to_le_bytes());
                }
            }
            16 if self.input.create && dir => {
                let name = input.text()?;
                let target = input.text()?;
                let _gid = input.word()?;
                if !input.0.is_empty() {
                    return Err(INVALID);
                }
                let link = tree::symlink(target.to_owned())?;
                let child = tree::create(&mut files, id, name, link)?;
                qid(out, child, QT_SYMLINK);
            }
            22 => {
                if !input.0.is_empty() || dir {
                    return Err(INVALID);
                }
                let File::Symlink(target) = &files[node - 1].1 else {
                    return Err(INVALID);
                };
                if target.len() + 9 > self.limit {
                    return Err(75); // EOVERFLOW
                }
                out.extend((target.len() as u16).to_le_bytes());
                out.extend(target.as_bytes());
            }
            // Linux resolves the link inside the guest namespace. Never
            // interpret a link fid as its target or open it as a data file.
            12 | 26 | 50 | 116 | 118 if ty == QT_SYMLINK => return Err(40), // ELOOP
            12 => {
                // Tlopen
                let flags = input.word()?;
                if !input.0.is_empty() {
                    return Err(INVALID);
                }
                if flags & DOTL_DIRECTORY != 0 && !dir {
                    return Err(20); // ENOTDIR, before any truncation.
                }
                if flags & (3 | 0o100 | 0o1000 | DOTL_APPEND) != 0 && (!writable || dir) {
                    return Err(READ_ONLY);
                }
                if flags & 0o1000 != 0 {
                    share::change(&mut files, node - 1, 0, None).map_err(|_| 5u32)?;
                }
                self.fids.insert(
                    fid,
                    Fid {
                        id,
                        append: self.input.create && flags & DOTL_APPEND != 0,
                    },
                );
                qid(out, node, ty);
                out.extend(0u32.to_le_bytes());
            }
            116 if !dir => {
                // Tread
                let (offset, count) = input.range(self.limit)?;
                let start = out.len();
                out.extend(0u32.to_le_bytes());
                files[node - 1]
                    .1
                    .read_into(offset, count, out)
                    .map_err(|_| 5u32)?;
                let len = out.len() - start - 4;
                out[start..start + 4].copy_from_slice(&(len as u32).to_le_bytes());
            }
            14 if self.input.create && dir => {
                // Tlcreate creates a regular file and retargets this fid.
                let name = input.text()?;
                let flags = input.word()?;
                let mode = input.word()?;
                let _gid = input.word()?;
                if !input.0.is_empty() {
                    return Err(INVALID);
                }
                if flags & DOTL_DIRECTORY != 0 {
                    return Err(INVALID);
                }
                let mode = permissions(mode, false)?;
                let child = tree::create(&mut files, id, name, File::Private(Vec::new(), mode))?;
                self.fids.insert(
                    fid,
                    Fid {
                        id: child,
                        append: flags & DOTL_APPEND != 0,
                    },
                );
                qid(out, child, 0);
                out.extend(0u32.to_le_bytes());
            }
            70 if self.input.create && dir => {
                // Tlink takes a directory fid, a source fid and a bare name.
                let source = self.fids.get(&input.word()?).ok_or(NOT_FOUND)?.id;
                let name = input.text()?;
                if !input.0.is_empty() {
                    return Err(INVALID);
                }
                tree::link(&mut files, id, source, name)?;
            }
            72 if self.input.create && dir => {
                let name = input.text()?;
                let mode = permissions(input.word()?, true)?;
                let _gid = input.word()?;
                if !input.0.is_empty() {
                    return Err(INVALID);
                }
                let child = tree::create(&mut files, id, name, File::Directory(mode))?;
                qid(out, child, QT_DIR);
            }
            20 | 74 if self.input.create => {
                let source = if kind == 74 {
                    let name = input.text()?;
                    if !share::valid(name) {
                        return Err(INVALID);
                    }
                    tree::walk(&files, id, name)?
                } else {
                    id
                };
                let target = self.fids.get(&input.word()?).ok_or(NOT_FOUND)?.id;
                let name = input.text()?;
                if !input.0.is_empty() {
                    return Err(INVALID);
                }
                tree::rename(&mut files, source, target, name)?;
            }
            76 if self.input.create && dir => {
                let name = input.text()?;
                let flags = input.word()?;
                if !share::valid(name) || flags & !0x200 != 0 || !input.0.is_empty() {
                    return Err(INVALID);
                }
                let child = tree::walk(&files, id, name)?;
                tree::unlink(&mut files, child, flags != 0)?;
            }
            122 if self.input.create => {
                self.fids.remove(&fid);
                tree::unlink(&mut files, id, dir)?;
            }
            118 if writable && !dir => {
                let (offset, count) = input.range(self.limit)?;
                if input.0.len() != count {
                    return Err(INVALID);
                }
                // Resolve EOF while holding the same tree lock as the
                // quota check and write. Aliases share the inode, not flags.
                let offset = if append {
                    files[node - 1].1.len().map_err(|_| 5u32)?
                } else {
                    offset
                };
                share::change(&mut files, node - 1, offset, Some(input.0)).map_err(|_| 28u32)?;
                out.extend((count as u32).to_le_bytes());
            }
            26 if writable && node != ROOT => {
                // Tsetattr. Validate the whole request before applying either
                // change. Linux may include time hints with mode or size.
                const MODE: u32 = 1;
                const SIZE: u32 = 8;
                const TIME_HINTS: u32 = 0x70;
                let mask = input.word()?;
                let mode = input.word()?;
                input.take(8)?;
                let len = u64::from_le_bytes(input.take(8)?.try_into().map_err(|_| INVALID)?);
                input.take(32)?;
                if mask & (MODE | SIZE) == 0
                    || mask & !(MODE | SIZE | TIME_HINTS) != 0
                    || !input.0.is_empty()
                {
                    return Err(UNSUPPORTED);
                }
                let new_mode = if mask & MODE != 0 {
                    if !self.input.create {
                        return Err(READ_ONLY);
                    }
                    Some(permissions(mode, dir)?)
                } else {
                    None
                };
                if mask & SIZE != 0 {
                    if dir {
                        return Err(21);
                    }
                    share::change(
                        &mut files,
                        node - 1,
                        usize::try_from(len).map_err(|_| INVALID)?,
                        None,
                    )
                    .map_err(|_| 28u32)?;
                }
                if let Some(mode) = new_mode {
                    match files.file_mut(node - 1) {
                        File::Directory(bits) | File::Private(_, bits) => *bits = mode,
                        _ => return Err(READ_ONLY),
                    }
                }
            }
            50 if writable && !dir => {
                input.word()?;
                files[node - 1].1.sync().map_err(|_| 5u32)?;
            }
            40 if dir => {
                // Treaddir
                let (offset, count) = input.range(self.limit)?;
                let start = out.len();
                out.extend(0u32.to_le_bytes());
                if id != ROOT && files[id - 1].0.is_empty() {
                    return Err(NOT_FOUND);
                }
                for child in files.children(id, offset) {
                    let name = files[child - 1].0.rsplit('/').next().ok_or(INVALID)?;
                    if out.len() - start - 4 + 24 + name.len() > count {
                        break;
                    }
                    let ty = qtype(&files, child);
                    qid(out, tree::inode(&files, child), ty);
                    out.extend((child as u64).to_le_bytes());
                    out.push(match ty {
                        QT_DIR => 4,
                        QT_SYMLINK => 10,
                        _ => 8,
                    });
                    out.extend((name.len() as u16).to_le_bytes());
                    out.extend(name.as_bytes());
                }
                let len = out.len() - start - 4;
                out[start..start + 4].copy_from_slice(&(len as u32).to_le_bytes());
            }
            8 => {
                // Tstatfs
                out.extend(0x01021997u32.to_le_bytes());
                out.extend(4096u32.to_le_bytes());
                // Private writes consume bytes, not rounded file blocks.
                // Names and unlinked inodes remain charged until unmount.
                // The synthetic root never consumes a guest entry.
                let (total, free, entries, remaining) = if self.input.create {
                    let capacity = files.limits.bytes as u64;
                    let free = capacity.checked_sub(files.used as u64).ok_or(5u32)? / 4096;
                    let slots = files.limits.entries as u64;
                    (capacity / 4096, free, slots + 1, slots - files.len() as u64)
                } else {
                    // Live grants may be modified outside this mount.
                    let mut blocks = 0;
                    for (_, file) in files.iter() {
                        blocks += (file.len().map_err(|_| 5u32)? as u64).div_ceil(4096);
                    }
                    (blocks, 0, files.len() as u64 + 1, 0)
                };
                for v in [total, free, free, entries, remaining, 1] {
                    out.extend(v.to_le_bytes());
                }
                out.extend(255u32.to_le_bytes());
            }
            120 => {
                self.fids.remove(&fid);
            }
            14 | 16 | 18 | 20 | 26 | 32 | 70 | 72 | 74 | 76 | 118 | 122 => return Err(READ_ONLY),
            _ => return Err(UNSUPPORTED),
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "input_tests.rs"]
mod tests;
