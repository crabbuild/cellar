// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Preview 1 descriptors for immutable inputs and optional private scratch.
//! Only capabilities held in this table can reach Linux. Keep the preopens,
//! virtual directories and returned regular files in disjoint fd ranges.
mod change;
mod open;

use super::{
    directory::Tree,
    protocol,
    runtime::{buffers, memory, scatter, Call, State, BADF, FAULT, PREVIEW},
    scratch::{Scratch, ROOT},
};
use crate::unkernel::wasm::Input;
use anyhow::{ensure, Context as _, Result};
pub(super) use change::link_scratch;
use open::{open, OpenArgs};
use std::collections::BTreeMap;
use wasmtime::Linker;

const DIR: u32 = 3;
const PATH: &[u8] = b"/mnt/input";
const TEMP: &[u8] = b"/tmp";
const DATASYNC: u64 = 1;
const READ: u64 = 1 << 1;
const SEEK: u64 = 1 << 2;
const SYNC: u64 = 1 << 4;
const TELL: u64 = 1 << 5;
const WRITE: u64 = 1 << 6;
const MKDIR: u64 = 1 << 9;
const CREATE: u64 = 1 << 10;
const OPEN: u64 = 1 << 13;
const READDIR: u64 = 1 << 14;
const RENAME_FROM: u64 = 1 << 16;
const RENAME_TO: u64 = 1 << 17;
const PATH_STAT: u64 = 1 << 18;
const PATH_TRUNCATE: u64 = 1 << 19;
const STAT: u64 = 1 << 21;
const TRUNCATE: u64 = 1 << 22;
const RMDIR: u64 = 1 << 25;
const UNLINK: u64 = 1 << 26;
const FILE_RIGHTS: u64 = READ | SEEK | TELL | STAT;
const DIR_RIGHTS: u64 = OPEN | READDIR | PATH_STAT | STAT;
const SCRATCH_FILES: u64 = FILE_RIGHTS | WRITE | TRUNCATE | SYNC | DATASYNC;
const SCRATCH_DIRS: u64 =
    DIR_RIGHTS | MKDIR | CREATE | RENAME_FROM | RENAME_TO | PATH_TRUNCATE | RMDIR | UNLINK;
const MAX_OPEN: u32 = 64;
const DIRECTORY: u32 = 2;
const CREAT: u32 = 1;
const EXCL: u32 = 4;
const TRUNC: u32 = 8;
const APPEND: u32 = 1;
const NONBLOCK: u32 = 1 << 2;
const INVAL: i32 = 28;
const MFILE: i32 = 33;
const NAMETOOLONG: i32 = 37;
const NOENT: i32 = 44;
const NOTDIR: i32 = 54;
const NOTCAPABLE: i32 = 76;

#[derive(Clone, Copy)]
enum Node {
    Input(usize),
    Scratch(u64),
}

#[derive(Clone, Copy)]
struct Descriptor {
    rights: u64,
    node: Node,
    linux: u32,
    flags: u16,
    position: u64,
}

#[derive(Clone, Copy)]
struct Directory {
    node: Node,
    flags: u16,
    rights: u64,
    inherit: u64,
}

pub(super) struct Table {
    tree: Tree,
    scratch: Scratch,
    directories: BTreeMap<u32, Directory>,
    descriptors: BTreeMap<u32, Descriptor>,
}

impl Table {
    pub(super) fn new(grant: Option<&Input>, budget: Option<u64>) -> Result<Self> {
        let mut directories = BTreeMap::new();
        if grant.is_some() {
            directories.insert(
                DIR,
                Directory {
                    node: Node::Input(0),
                    flags: 0,
                    rights: DIR_RIGHTS,
                    inherit: DIR_RIGHTS | FILE_RIGHTS,
                },
            );
        }
        if budget.is_some() {
            directories.insert(
                DIR + u32::from(grant.is_some()),
                Directory {
                    node: Node::Scratch(ROOT),
                    flags: 0,
                    rights: SCRATCH_DIRS,
                    inherit: SCRATCH_DIRS | SCRATCH_FILES,
                },
            );
        }
        Ok(Self {
            tree: grant.map(Tree::new).transpose()?.unwrap_or_default(),
            scratch: Scratch::new(budget.unwrap_or(0)),
            directories,
            descriptors: BTreeMap::new(),
        })
    }

    fn preopen(&self, fd: u32) -> Option<&'static [u8]> {
        if fd > DIR + 1 {
            return None;
        }
        match self.directories.get(&fd)?.node {
            Node::Input(_) => Some(PATH),
            Node::Scratch(_) => Some(TEMP),
        }
    }

    fn stat(&self, node: Node) -> [u8; 64] {
        match node {
            Node::Input(id) => self.tree.stat(id),
            Node::Scratch(id) => self.scratch.stat(id),
        }
    }

    fn length(&self, node: Node) -> Option<u64> {
        match node {
            Node::Input(id) => self.tree.node(id).length,
            Node::Scratch(id) => self.scratch.length(id),
        }
    }

    fn directory(&self, fd: u32, needed: u64) -> Result<Directory, i32> {
        if self.descriptors.contains_key(&fd) {
            return Err(NOTDIR);
        }
        let dir = *self.directories.get(&fd).ok_or(BADF)?;
        if dir.rights & needed != needed {
            return Err(NOTCAPABLE);
        }
        Ok(dir)
    }

    fn full(&self) -> bool {
        let preopen = self.directories.range(..=DIR + 1).count();
        self.descriptors.len() + self.directories.len() - preopen >= MAX_OPEN as usize
    }

    fn file(&self, fd: u32, rights: u64) -> Result<&Descriptor, i32> {
        let file = self.descriptors.get(&fd).ok_or(BADF)?;
        if file.rights & rights != rights {
            return Err(NOTCAPABLE);
        }
        Ok(file)
    }

    pub(super) fn transfer_fd(&self, fd: u32, writing: bool, count: usize) -> Result<u32, i32> {
        if writing && matches!(fd, 1 | 2) || !writing && fd == 0 {
            return Ok(fd);
        }
        if !writing {
            return Ok(self.file(fd, READ)?.linux);
        }
        let file = self.descriptors.get(&fd).ok_or(BADF)?;
        let Node::Scratch(id) = file.node else {
            return Err(BADF);
        };
        if file.rights & WRITE == 0 {
            return Err(NOTCAPABLE);
        }
        if count > 0 {
            let start = self.write_start(file)?;
            self.scratch.check_size(id, start + count as u64)?;
        }
        Ok(file.linux)
    }

    fn write_start(&self, file: &Descriptor) -> Result<u64, i32> {
        if u32::from(file.flags) & APPEND != 0 {
            self.length(file.node).ok_or(BADF)
        } else {
            Ok(file.position)
        }
    }

    pub(super) fn advance(&mut self, fd: u32, writing: bool, bytes: usize) -> Result<()> {
        if fd < DIR || bytes == 0 {
            return Ok(());
        }
        let file = self.descriptors.get(&fd).context("missing WASI file")?;
        let len = self.length(file.node).context("WASI file type changed")?;
        let position = if writing {
            let Node::Scratch(id) = file.node else {
                anyhow::bail!("immutable WASI file")
            };
            let end = self
                .write_start(file)
                .ok()
                .context("missing scratch length")?
                + bytes as u64;
            self.scratch
                .resize(id, end.max(len))
                .map_err(|_| anyhow::anyhow!("WASI quota changed"))?;
            end
        } else {
            ensure!(
                bytes as u64 <= len.saturating_sub(file.position),
                "read beyond WASI file"
            );
            file.position + bytes as u64
        };
        self.descriptors
            .get_mut(&fd)
            .context("missing WASI descriptor")?
            .position = position;
        Ok(())
    }
}

fn output(c: &mut Call<'_>, ptr: u32, bytes: &[u8]) -> i32 {
    match memory(c).and_then(|m| m.write(c, ptr as usize, bytes).ok()) {
        Some(()) => 0,
        None => FAULT,
    }
}

fn fits(c: &mut Call<'_>, ptr: u32, size: usize) -> bool {
    memory(c).is_some_and(|m| m.data_size(c).saturating_sub(ptr as usize) >= size)
}

fn fdstat(mut c: Call<'_>, fd: u32, ptr: u32) -> i32 {
    let table = &c.data().files;
    let (kind, base, inherit) = match fd {
        0 => (2, READ, 0),
        1 | 2 => (2, WRITE, 0),
        _ => {
            if let Some(dir) = table.directories.get(&fd) {
                (3, dir.rights, dir.inherit)
            } else if let Some(file) = table.descriptors.get(&fd) {
                (4, file.rights, 0)
            } else {
                return BADF;
            }
        }
    };
    let mut bytes = [0u8; 24];
    bytes[0] = kind;
    if let Some(dir) = table.directories.get(&fd) {
        bytes[2..4].copy_from_slice(&dir.flags.to_le_bytes());
    } else if let Some(file) = table.descriptors.get(&fd) {
        bytes[2..4].copy_from_slice(&file.flags.to_le_bytes());
    }
    bytes[8..16].copy_from_slice(&base.to_le_bytes());
    bytes[16..].copy_from_slice(&inherit.to_le_bytes());
    output(&mut c, ptr, &bytes)
}

fn filestat(mut c: Call<'_>, fd: u32, ptr: u32) -> i32 {
    let table = &c.data().files;
    let node = if table.directories.contains_key(&fd) {
        table.directory(fd, STAT).map(|dir| dir.node)
    } else {
        table.file(fd, STAT).map(|file| file.node)
    };
    let stat = match node {
        Ok(id) => table.stat(id),
        Err(e) => return e,
    };
    output(&mut c, ptr, &stat)
}

fn path_name(c: &mut Call<'_>, path: u32, len: u32) -> Result<String, i32> {
    if len == 0 || len as usize > 4095 {
        return Err(INVAL);
    }
    let mem = memory(c).ok_or(FAULT)?;
    let raw = mem
        .data(&*c)
        .get(path as usize..)
        .and_then(|b| b.get(..len as usize))
        .ok_or(FAULT)?;
    std::str::from_utf8(raw)
        .map(str::to_owned)
        .map_err(|_| INVAL)
}

fn resolve(c: &mut Call<'_>, dir: Directory, name: &str) -> Result<Node, i32> {
    if name == "." {
        return Ok(dir.node);
    }
    let base = match dir.node {
        Node::Input(id) => id,
        Node::Scratch(id) => {
            let scratch = &c.data().files.scratch;
            let path = scratch.path(id, name)?;
            return scratch.lookup(&path).map(Node::Scratch);
        }
    };
    let tree = &c.data().files.tree;
    let id = tree.resolve(base, name).ok_or(NOENT)?;
    if tree.node(id).name.len() > 4095 - PATH.len() - 1 {
        return Err(NAMETOOLONG);
    }
    Ok(Node::Input(id))
}

fn pathstat(mut c: Call<'_>, fd: u32, lookup: u32, path: u32, len: u32, ptr: u32) -> i32 {
    if lookup > 1 {
        return INVAL;
    }
    let entry =
        c.data().files.directory(fd, PATH_STAT).and_then(|dir| {
            path_name(&mut c, path, len).and_then(|name| resolve(&mut c, dir, &name))
        });
    let stat = match entry {
        Ok(id) => c.data().files.stat(id),
        Err(e) => return e,
    };
    output(&mut c, ptr, &stat)
}

fn readdir(mut c: Call<'_>, fd: u32, ptr: u32, len: u32, cookie: u64, used: u32) -> i32 {
    let dir = match c.data().files.directory(fd, READDIR) {
        Ok(dir) => dir,
        Err(e) => return e,
    };
    if !fits(&mut c, used, 4) || !fits(&mut c, ptr, len as usize) {
        return FAULT;
    }
    let Some(mem) = memory(&mut c) else {
        return FAULT;
    };
    let (data, state) = mem.data_and_store_mut(&mut c);
    let buffer = &mut data[ptr as usize..][..len as usize];
    let n = match dir.node {
        Node::Input(id) => {
            let Some(list) = state.files.tree.listing(id, cookie) else {
                return INVAL;
            };
            // Preview 1 fills the buffer even if its last dirent is truncated.
            let n = list.len().min(buffer.len());
            buffer[..n].copy_from_slice(&list[..n]);
            n
        }
        Node::Scratch(id) => match state.files.scratch.listing(id, cookie, buffer) {
            Ok(n) => n,
            Err(e) => return e,
        },
    };
    data[used as usize..][..4].copy_from_slice(&(n as u32).to_le_bytes());
    0
}

// Preview 1 stores run one command at a time. Linux kwwasi exposes seek
// and read, so restore the Linux cursor before returning to Wasm. A transport
// failure traps the command and retires the guest, never resuming mid-seek.
async fn pread(mut c: Call<'_>, fd: u32, ptr: u32, n: u32, offset: u64, out: u32) -> Result<i32> {
    let file = match c.data().files.file(fd, READ | SEEK) {
        Ok(file) => *file,
        Err(e) => return Ok(e),
    };
    if offset > i64::MAX as u64 {
        return Ok(INVAL);
    }
    let Some(mem) = memory(&mut c) else {
        return Ok(FAULT);
    };
    let Some(ranges) = buffers(mem.data(&c), ptr, n) else {
        return Ok(FAULT);
    };
    if !fits(&mut c, out, 4) {
        return Ok(FAULT);
    }
    let len = c
        .data()
        .files
        .length(file.node)
        .context("missing WASI file length")?;
    let count: usize = ranges.iter().map(|range| range.len()).sum();
    let count = (count as u64).min(len.saturating_sub(offset)) as usize;
    if count == 0 {
        return Ok(output(&mut c, out, &0u32.to_le_bytes()));
    }
    let io = &mut c.data_mut().socket;
    if offset != file.position {
        protocol::seek(io, file.linux, offset).await?;
    }
    let bytes = protocol::read(io, file.linux, count).await?;
    protocol::seek(io, file.linux, file.position).await?;
    scatter(mem.data_mut(&mut c), ranges, &bytes);
    Ok(output(&mut c, out, &(bytes.len() as u32).to_le_bytes()))
}

async fn seek(mut c: Call<'_>, fd: u32, delta: i64, whence: u32, result: u32) -> Result<i32> {
    let file = match c.data().files.file(fd, SEEK) {
        Ok(file) => *file,
        Err(e) => return Ok(e),
    };
    let base = match whence {
        0 => 0,
        1 => file.position,
        2 => c
            .data()
            .files
            .length(file.node)
            .context("missing WASI file length")?,
        _ => return Ok(INVAL),
    };
    let Some(target) = base
        .checked_add_signed(delta)
        .filter(|&n| n <= i64::MAX as u64)
    else {
        return Ok(INVAL);
    };
    if !fits(&mut c, result, 8) {
        return Ok(FAULT);
    }
    let linux = file.linux;
    protocol::seek(&mut c.data_mut().socket, linux, target).await?;
    c.data_mut()
        .files
        .descriptors
        .get_mut(&fd)
        .context("missing WASI file")?
        .position = target;
    Ok(output(&mut c, result, &target.to_le_bytes()))
}

async fn close(mut c: Call<'_>, fd: u32) -> Result<i32> {
    let node = if let Some(dir) = c.data_mut().files.directories.remove(&fd) {
        dir.node
    } else if let Some(file) = c.data_mut().files.descriptors.remove(&fd) {
        protocol::close(&mut c.data_mut().socket, file.linux).await?;
        file.node
    } else {
        return Ok(BADF);
    };
    if let Node::Scratch(id) = node {
        c.data_mut().files.scratch.release(id);
    }
    Ok(0)
}

fn trap(e: anyhow::Error) -> wasmtime::Error {
    wasmtime::format_err!("kwwasi file: {e:#}")
}

pub(super) fn link(linker: &mut Linker<State>) -> Result<()> {
    linker.func_wrap(
        PREVIEW,
        "fd_prestat_get",
        |mut c: Call<'_>, fd: u32, ptr: u32| {
            let Some(path) = c.data().files.preopen(fd) else {
                return BADF;
            };
            let mut stat = [0u8; 8];
            stat[4..].copy_from_slice(&(path.len() as u32).to_le_bytes());
            output(&mut c, ptr, &stat)
        },
    )?;
    linker.func_wrap(
        PREVIEW,
        "fd_prestat_dir_name",
        |mut c: Call<'_>, fd: u32, ptr: u32, len: u32| {
            let Some(path) = c.data().files.preopen(fd) else {
                return BADF;
            };
            if (len as usize) < path.len() {
                return NAMETOOLONG;
            }
            output(&mut c, ptr, path)
        },
    )?;
    linker.func_wrap(PREVIEW, "fd_fdstat_get", fdstat)?;
    linker.func_wrap(PREVIEW, "fd_filestat_get", filestat)?;
    linker.func_wrap(PREVIEW, "path_filestat_get", pathstat)?;
    linker.func_wrap(PREVIEW, "fd_readdir", readdir)?;
    linker.func_wrap_async(
        PREVIEW,
        "fd_pread",
        |c, (fd, ptr, n, offset, out): (u32, u32, u32, u64, u32)| {
            Box::new(async move { pread(c, fd, ptr, n, offset, out).await.map_err(trap) })
        },
    )?;
    linker.func_wrap(PREVIEW, "fd_tell", |mut c: Call<'_>, fd: u32, ptr: u32| {
        let pos = match c.data().files.file(fd, TELL) {
            Ok(file) => file.position,
            Err(e) => return e,
        };
        output(&mut c, ptr, &pos.to_le_bytes())
    })?;
    linker.func_wrap_async(PREVIEW, "path_open", |c, args: OpenArgs| {
        Box::new(async move { open(c, args).await.map_err(trap) })
    })?;
    linker.func_wrap_async(
        PREVIEW,
        "fd_seek",
        |c, (fd, delta, whence, ptr): (u32, i64, u32, u32)| {
            Box::new(async move { seek(c, fd, delta, whence, ptr).await.map_err(trap) })
        },
    )?;
    linker.func_wrap_async(PREVIEW, "fd_close", |c, (fd,): (u32,)| {
        Box::new(async move { close(c, fd).await.map_err(trap) })
    })?;
    Ok(())
}
