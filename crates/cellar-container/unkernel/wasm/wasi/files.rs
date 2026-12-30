// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Preview 1 descriptors for per-invocation immutable inputs. Linux opens
//! and reads the data. The program only sees a virtual /mnt/input preopen,
//! never kwwasi's root. File identity and sizes come from the frozen grant.
use super::{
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
const STAT: u64 = 1 << 21;
const FILE_RIGHTS: u64 = READ | SEEK | TELL | STAT;
const INVAL: i32 = 28;
const MFILE: i32 = 33;
const NAMETOOLONG: i32 = 37;
const NOENT: i32 = 44;
const NOTCAPABLE: i32 = 76;

struct Descriptor {
    rights: u64,
    inode: u64,
    length: u64,
    position: u64,
}

pub(super) struct Table {
    grant: Option<Input>,
    descriptors: BTreeMap<u32, Descriptor>,
}

impl Table {
    pub(super) fn new(grant: Option<Input>) -> Self {
        Self {
            grant,
            descriptors: BTreeMap::new(),
        }
    }

    fn directory(&self, fd: u32) -> bool {
        fd == DIR && self.grant.is_some()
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
        _ if table.directory(fd) => (3, OPEN, FILE_RIGHTS),
        _ => match table.descriptors.get(&fd) {
            Some(file) => (4, file.rights, 0),
            None => return BADF,
        },
    };
    let mut bytes = [0u8; 24];
    bytes[0] = kind;
    bytes[8..16].copy_from_slice(&base.to_le_bytes());
    bytes[16..].copy_from_slice(&inherit.to_le_bytes());
    output(&mut c, ptr, &bytes)
}

fn filestat(mut c: Call<'_>, fd: u32, ptr: u32) -> i32 {
    let file = match c.data().files.file(fd, STAT) {
        Ok(file) => file,
        Err(e) => return e,
    };
    let mut bytes = [0u8; 64];
    bytes[8..16].copy_from_slice(&file.inode.to_le_bytes());
    bytes[16] = 4;
    bytes[24..32].copy_from_slice(&1u64.to_le_bytes());
    bytes[32..40].copy_from_slice(&file.length.to_le_bytes());
    output(&mut c, ptr, &bytes)
}

type OpenArgs = (u32, u32, u32, u32, u32, u64, u64, u32, u32);

async fn open(mut c: Call<'_>, args: OpenArgs) -> Result<i32> {
    let (dir, lookup, path, len, flags, rights, inherit, fdflags, result) = args;
    if !c.data().files.directory(dir) {
        return Ok(BADF);
    }
    if lookup > 1 || flags != 0 || fdflags != 0 || rights & !FILE_RIGHTS != 0 || inherit != 0 {
        return Ok(NOTCAPABLE);
    }
    if c.data().files.descriptors.len() >= 64 {
        return Ok(MFILE);
    }
    if len == 0 || len as usize > 4095 - PATH.len() - 1 {
        return Ok(INVAL);
    }
    if !fits(&mut c, result, 4) || !fits(&mut c, path, len as usize) {
        return Ok(FAULT);
    }
    let Some(mem) = memory(&mut c) else {
        return Ok(FAULT);
    };
    let raw = &mem.data(&c)[path as usize..][..len as usize];
    let Ok(name) = std::str::from_utf8(raw) else {
        return Ok(INVAL);
    };
    // Exact matching excludes absolute paths, links, embedded NULs and
    // parent traversal before issuing any Linux request.
    let Some((inode, length)) = c
        .data()
        .files
        .grant
        .as_ref()
        .and_then(|g| g.frozen_file(name))
    else {
        return Ok(NOENT);
    };
    let name = name.to_owned();
    let fd = protocol::open_input(&mut c.data_mut().socket, &name).await?;
    ensure!(
        !c.data().files.descriptors.contains_key(&fd),
        "duplicate Linux descriptor"
    );
    c.data_mut().files.descriptors.insert(
        fd,
        Descriptor {
            rights,
            inode: inode as u64,
            length: length as u64,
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
    if c.data().files.directory(fd) {
        c.data_mut().files.grant = None;
    } else if c.data_mut().files.descriptors.remove(&fd).is_some() {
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
            if !c.data().files.directory(fd) {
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
            if !c.data().files.directory(fd) {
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
