// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Preview 1 descriptors for per-invocation immutable inputs. Linux opens
//! and reads the data. The program only sees a virtual /mnt/input preopen,
//! never kwwasi's root. File identity and sizes come from the frozen grant.
use super::{
    directory::Tree,
    protocol,
    runtime::{memory, Call, State, BADF, FAULT, PREVIEW},
};
use crate::unkernel::wasm::Input;
use anyhow::{ensure, Context as _, Result};
use std::collections::BTreeMap;
use wasmtime::Linker;

const DIR: u32 = 3;
const PATH: &[u8] = b"/mnt/input";
const READ: u64 = 1 << 1;
const SEEK: u64 = 1 << 2;
const TELL: u64 = 1 << 5;
const OPEN: u64 = 1 << 13;
const READDIR: u64 = 1 << 14;
const PATH_STAT: u64 = 1 << 18;
const STAT: u64 = 1 << 21;
const FILE_RIGHTS: u64 = READ | SEEK | TELL | STAT;
const DIR_RIGHTS: u64 = OPEN | READDIR | PATH_STAT | STAT;
const MAX_OPEN: u32 = 64;
const DIRECTORY: u32 = 2;
const NONBLOCK: u32 = 1 << 2;
const INVAL: i32 = 28;
const MFILE: i32 = 33;
const NAMETOOLONG: i32 = 37;
const NOENT: i32 = 44;
const NOTDIR: i32 = 54;
const NOTCAPABLE: i32 = 76;

struct Descriptor {
    rights: u64,
    node: usize,
    length: u64,
    position: u64,
}

#[derive(Clone, Copy)]
struct Directory {
    node: usize,
    flags: u16,
    rights: u64,
    inherit: u64,
}

pub(super) struct Table {
    tree: Tree,
    directories: BTreeMap<u32, Directory>,
    descriptors: BTreeMap<u32, Descriptor>,
}

impl Table {
    pub(super) fn new(grant: Option<&Input>) -> Result<Self> {
        let mut directories = BTreeMap::new();
        if grant.is_some() {
            directories.insert(
                DIR,
                Directory {
                    node: 0,
                    flags: 0,
                    rights: DIR_RIGHTS,
                    inherit: DIR_RIGHTS | FILE_RIGHTS,
                },
            );
        }
        Ok(Self {
            tree: grant.map(Tree::new).transpose()?.unwrap_or_default(),
            directories,
            descriptors: BTreeMap::new(),
        })
    }

    fn preopen(&self, fd: u32) -> bool {
        fd == DIR && self.directories.contains_key(&fd)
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
        let preopen = usize::from(self.preopen(DIR));
        self.descriptors.len() + self.directories.len() - preopen >= MAX_OPEN as usize
    }

    fn file(&self, fd: u32, rights: u64) -> Result<&Descriptor, i32> {
        let file = self.descriptors.get(&fd).ok_or(BADF)?;
        if file.rights & rights != rights {
            return Err(NOTCAPABLE);
        }
        Ok(file)
    }

    pub(super) fn readable(&self, fd: u32) -> Result<(), i32> {
        self.file(fd, READ).map(|_| ())
    }

    pub(super) fn advance(&mut self, fd: u32, bytes: usize) -> Result<()> {
        let file = self
            .descriptors
            .get_mut(&fd)
            .context("missing WASI input")?;
        ensure!(
            bytes as u64 <= file.length.saturating_sub(file.position),
            "read beyond frozen WASI input"
        );
        file.position += bytes as u64;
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
        1 | 2 => (2, 1 << 6, 0),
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
        Ok(id) => table.tree.stat(id),
        Err(e) => return e,
    };
    output(&mut c, ptr, &stat)
}

fn resolve(c: &mut Call<'_>, dir: Directory, path: u32, len: u32) -> Result<usize, i32> {
    if len == 0 || len as usize > 4095 {
        return Err(INVAL);
    }
    let mem = memory(c).ok_or(FAULT)?;
    let raw = mem
        .data(&*c)
        .get(path as usize..)
        .and_then(|b| b.get(..len as usize))
        .ok_or(FAULT)?;
    let name = std::str::from_utf8(raw).map_err(|_| INVAL)?;
    let tree = &c.data().files.tree;
    let id = tree.resolve(dir.node, name).ok_or(NOENT)?;
    if tree.node(id).name.len() > 4095 - PATH.len() - 1 {
        return Err(NAMETOOLONG);
    }
    Ok(id)
}

fn pathstat(mut c: Call<'_>, fd: u32, lookup: u32, path: u32, len: u32, ptr: u32) -> i32 {
    if lookup > 1 {
        return INVAL;
    }
    let entry = c
        .data()
        .files
        .directory(fd, PATH_STAT)
        .and_then(|dir| resolve(&mut c, dir, path, len));
    let stat = match entry {
        Ok(id) => c.data().files.tree.stat(id),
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
    let Some(list) = state.files.tree.listing(dir.node, cookie) else {
        return INVAL;
    };
    // Preview 1 fills the buffer even if its last dirent is truncated.
    let n = list.len().min(len as usize);
    data[ptr as usize..][..n].copy_from_slice(&list[..n]);
    data[used as usize..][..4].copy_from_slice(&(n as u32).to_le_bytes());
    0
}

type OpenArgs = (u32, u32, u32, u32, u32, u64, u64, u32, u32);

async fn open(mut c: Call<'_>, args: OpenArgs) -> Result<i32> {
    let (dir, lookup, path, len, flags, rights, inherit, fdflags, result) = args;
    let parent = match c.data().files.directory(dir, OPEN) {
        Ok(parent) => parent,
        Err(e) => return Ok(e),
    };
    if lookup > 1
        || flags & !DIRECTORY != 0
        || fdflags & !NONBLOCK != 0
        || (rights | inherit) & !parent.inherit != 0
    {
        return Ok(NOTCAPABLE);
    }
    if c.data().files.full() {
        return Ok(MFILE);
    }
    if !fits(&mut c, result, 4) {
        return Ok(FAULT);
    }
    let node = match resolve(&mut c, parent, path, len) {
        Ok(id) => id,
        Err(e) => return Ok(e),
    };
    let entry = c.data().files.tree.node(node);
    // wasi-libc requests the parent's inheritable rights before it knows
    // the target type. Preview 1 allows dropping inapplicable rights after
    // checking the entire request against the parent. A regular file can
    // never derive further descriptors, so it inherits no rights.
    let Some(length) = entry.length else {
        let dirs = &mut c.data_mut().files.directories;
        let Some(fd) =
            (protocol::INPUT_END..protocol::INPUT_END + MAX_OPEN).find(|id| !dirs.contains_key(id))
        else {
            return Ok(MFILE);
        };
        dirs.insert(
            fd,
            Directory {
                node,
                // wasi-libc opendir requests NONBLOCK. Virtual directory
                // reads only copy already materialized immutable bytes.
                flags: fdflags as u16,
                rights: rights & DIR_RIGHTS,
                inherit,
            },
        );
        return Ok(output(&mut c, result, &fd.to_le_bytes()));
    };
    if flags == DIRECTORY {
        return Ok(NOTDIR);
    }
    if fdflags != 0 {
        return Ok(NOTCAPABLE);
    }
    let name = entry.name.clone();
    let fd = protocol::open_input(&mut c.data_mut().socket, &name).await?;
    ensure!(
        !c.data().files.descriptors.contains_key(&fd),
        "duplicate Linux descriptor"
    );
    c.data_mut().files.descriptors.insert(
        fd,
        Descriptor {
            rights: rights & FILE_RIGHTS,
            node,
            length,
            position: 0,
        },
    );
    Ok(output(&mut c, result, &fd.to_le_bytes()))
}

async fn seek(mut c: Call<'_>, fd: u32, delta: i64, whence: u32, result: u32) -> Result<i32> {
    let file = match c.data().files.file(fd, SEEK) {
        Ok(file) => file,
        Err(e) => return Ok(e),
    };
    let base = match whence {
        0 => 0,
        1 => file.position,
        2 => file.length,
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
    protocol::seek_input(&mut c.data_mut().socket, fd, target).await?;
    c.data_mut()
        .files
        .descriptors
        .get_mut(&fd)
        .context("missing WASI input")?
        .position = target;
    Ok(output(&mut c, result, &target.to_le_bytes()))
}

async fn close(mut c: Call<'_>, fd: u32) -> Result<i32> {
    if c.data_mut().files.directories.remove(&fd).is_some() {
        return Ok(0);
    }
    if c.data_mut().files.descriptors.remove(&fd).is_some() {
        protocol::close_input(&mut c.data_mut().socket, fd).await?;
    } else {
        return Ok(BADF);
    }
    Ok(0)
}

fn trap(e: anyhow::Error) -> wasmtime::Error {
    wasmtime::format_err!("kwwasi input: {e:#}")
}

pub(super) fn link(linker: &mut Linker<State>) -> Result<()> {
    linker.func_wrap(
        PREVIEW,
        "fd_prestat_get",
        |mut c: Call<'_>, fd: u32, ptr: u32| {
            if !c.data().files.preopen(fd) {
                return BADF;
            }
            let mut stat = [0u8; 8];
            stat[4..].copy_from_slice(&(PATH.len() as u32).to_le_bytes());
            output(&mut c, ptr, &stat)
        },
    )?;
    linker.func_wrap(
        PREVIEW,
        "fd_prestat_dir_name",
        |mut c: Call<'_>, fd: u32, ptr: u32, len: u32| {
            if !c.data().files.preopen(fd) {
                return BADF;
            }
            if (len as usize) < PATH.len() {
                return NAMETOOLONG;
            }
            output(&mut c, ptr, PATH)
        },
    )?;
    linker.func_wrap(PREVIEW, "fd_fdstat_get", fdstat)?;
    linker.func_wrap(PREVIEW, "fd_filestat_get", filestat)?;
    linker.func_wrap(PREVIEW, "path_filestat_get", pathstat)?;
    linker.func_wrap(PREVIEW, "fd_readdir", readdir)?;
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
