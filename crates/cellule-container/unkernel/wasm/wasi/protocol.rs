// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! kwwasi v3 on guest-initiated vsock 1021. One approved module per
//! disposable Linux process. No cross-VM file identity or code cache.
use anyhow::{ensure, Context as _, Result};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

const START: u32 = 1;
const REPLY: u32 = 2;
const EXIT: u32 = 3;
const MODULE: u32 = 4;
const DATA: u32 = 5;
const END: u32 = 6;
const READ: u32 = 16;
const WRITE: u32 = 18;
const SEEK: u32 = 20;
const CLOSE: u32 = 21;
const OPENAT: u32 = 25;
const MKDIRAT: u32 = 28;
const UNLINKAT: u32 = 29;
const RENAMEAT: u32 = 30;
const FTRUNCATE: u32 = 33;
const FSYNC: u32 = 34;

// Reserve higher descriptor numbers for virtual directories. Never send
// a descriptor outside kwwasi's table back to the Linux process.
pub(super) const INPUT_END: u32 = 512;
pub(super) const IO: usize = 64 << 10;

pub(super) trait Duplex: AsyncRead + AsyncWrite + Send + Unpin {}

impl<T: AsyncRead + AsyncWrite + Send + Unpin> Duplex for T {}

pub(super) struct Process {
    pub args: Vec<Vec<u8>>,
    pub env: Vec<Vec<u8>>,
    pub root: bool,
}

fn take<'a>(bytes: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    let (value, rest) = bytes.split_at_checked(n).context("short WASI field")?;
    *bytes = rest;
    Ok(value)
}

fn word(bytes: &mut &[u8]) -> Result<usize> {
    Ok(u32::from_le_bytes(take(bytes, 4)?.try_into()?) as usize)
}

fn string(bytes: &mut &[u8]) -> Result<Vec<u8>> {
    let size = word(bytes)?;
    let data = take(bytes, size)?;
    ensure!(!data.contains(&0), "NUL in WASI string");
    Ok(data.to_vec())
}

fn start(mut data: &[u8], size: usize) -> Result<(Process, [u8; 40])> {
    ensure!(word(&mut data)? == 3, "unsupported kwwasi protocol");
    let argc = word(&mut data)?;
    let envc = word(&mut data)?;
    let dirs = word(&mut data)?;
    ensure!(
        (1..=1024).contains(&argc) && envc <= 1024 && dirs <= 64,
        "excessive WASI arguments"
    );
    let identity: [u8; 40] = take(&mut data, 40)?.try_into()?;
    ensure!(
        u64::from_le_bytes(identity[..8].try_into()?) == size as u64,
        "unexpected WASI module size"
    );
    // Identity flags and clocks do not authorize any host capability.
    take(&mut data, 24)?;
    let args = (0..argc)
        .map(|_| string(&mut data))
        .collect::<Result<_>>()?;
    let env = (0..envc)
        .map(|_| string(&mut data))
        .collect::<Result<_>>()?;
    let mut root = false;
    for _ in 0..dirs {
        let fd = word(&mut data)?;
        let path = string(&mut data)?;
        root = dirs == 1 && fd == 3 && path == b"/";
    }
    ensure!(data.is_empty(), "trailing WASI startup data");
    Ok((Process { args, env, root }, identity))
}

async fn receive(io: &mut impl Duplex, expected: u32, limit: usize) -> Result<Vec<u8>> {
    ensure!(
        io.read_u32_le().await? == expected,
        "unexpected kwwasi operation"
    );
    let n = io.read_u32_le().await? as usize;
    ensure!(n <= limit, "oversize kwwasi frame");
    let mut data = vec![0; n];
    io.read_exact(&mut data).await?;
    Ok(data)
}

async fn send(io: &mut impl Duplex, op: u32, data: &[u8]) -> Result<()> {
    let mut frame = Vec::with_capacity(8 + data.len());
    frame.extend_from_slice(&op.to_le_bytes());
    frame.extend_from_slice(&u32::try_from(data.len())?.to_le_bytes());
    frame.extend_from_slice(data);
    io.write_all(&frame).await?;
    Ok(())
}

pub(super) async fn handshake(io: &mut impl Duplex, approved: &[u8]) -> Result<Process> {
    let (process, identity) = start(&receive(io, START, IO).await?, approved.len())?;
    // Request the bytes on every launch. Thread tokens have no authority
    // because this host accepts exactly one connection and no thread op.
    let mut request = [0; 20];
    request[0] = 1;
    send(io, MODULE, &request).await?;
    let mut remaining = approved;
    while !remaining.is_empty() {
        let packet = receive(io, DATA, remaining.len().min(256 << 10)).await?;
        ensure!(
            !packet.is_empty() && remaining.starts_with(&packet),
            "unapproved WASI module"
        );
        remaining = &remaining[packet.len()..];
    }
    let end = receive(io, END, 48).await?;
    ensure!(
        end.len() == 48 && end[..40] == identity,
        "WASI file changed during launch"
    );
    Ok(process)
}

async fn call(io: &mut impl Duplex, op: u32, args: &[u8], limit: usize) -> Result<Vec<u8>> {
    send(io, op, args).await?;
    let mut data = receive(io, REPLY, limit + 4).await?;
    ensure!(data.len() >= 4, "short kwwasi reply");
    let err = u32::from_le_bytes(data[..4].try_into()?);
    ensure!(
        err == 0,
        "guest WASI descriptor failed with Linux errno {err}"
    );
    Ok(data.split_off(4))
}

pub(super) async fn read(io: &mut impl Duplex, fd: u32, n: usize) -> Result<Vec<u8>> {
    let mut request = [0; 8];
    request[..4].copy_from_slice(&fd.to_le_bytes());
    request[4..].copy_from_slice(&u32::try_from(n)?.to_le_bytes());
    call(io, READ, &request, n).await
}

// Wire operations follow guest/src/kwwasi.c in the pinned Linux bundle.
// The caller verifies the exact path against this invocation's frozen tree.
pub(super) async fn open_input(io: &mut impl Duplex, name: &str) -> Result<u32> {
    let mut request = 3u32.to_le_bytes().to_vec();
    request.extend(0x20000u32.to_le_bytes()); // read only, O_NOFOLLOW
    request.extend_from_slice(b"/mnt/input/");
    request.extend_from_slice(name.as_bytes());
    opened(io, &request).await
}

async fn opened(io: &mut impl Duplex, request: &[u8]) -> Result<u32> {
    let response = call(io, OPENAT, request, 4).await?;
    let fd = u32::from_le_bytes(response.as_slice().try_into()?);
    ensure!(
        (4..INPUT_END).contains(&fd),
        "invalid kwwasi file descriptor"
    );
    Ok(fd)
}

// This directory must be created exclusively in the disposable base guest.
// No other task can add symlinks. Only canonical leaf paths reach the wire.
fn scratch_path(name: &str) -> Result<String> {
    ensure!(super::super::tree::valid(name), "invalid scratch path");
    Ok(format!("/tmp/kw-work/{name}"))
}

pub(super) async fn mkdir(io: &mut impl Duplex, name: &str) -> Result<()> {
    let mut request = 3u32.to_le_bytes().to_vec();
    if name.is_empty() {
        request.extend_from_slice(b"/tmp/kw-work");
    } else {
        request.extend_from_slice(scratch_path(name)?.as_bytes());
    }
    call(io, MKDIRAT, &request, 0).await?;
    Ok(())
}

pub(super) async fn open_scratch(io: &mut impl Duplex, name: &str, flags: u32) -> Result<u32> {
    let mut request = 3u32.to_le_bytes().to_vec();
    request.extend((flags | 0x20000).to_le_bytes()); // O_NOFOLLOW
    request.extend_from_slice(scratch_path(name)?.as_bytes());
    opened(io, &request).await
}

pub(super) async fn unlink(io: &mut impl Duplex, name: &str, dir: bool) -> Result<()> {
    let mut request = 3u32.to_le_bytes().to_vec();
    request.extend((if dir { 0x200u32 } else { 0 }).to_le_bytes());
    request.extend_from_slice(scratch_path(name)?.as_bytes());
    call(io, UNLINKAT, &request, 0).await?;
    Ok(())
}

pub(super) async fn rename(io: &mut impl Duplex, old: &str, new: &str) -> Result<()> {
    let mut request = 3u32.to_le_bytes().repeat(2);
    for path in [old, new] {
        let name = scratch_path(path)?;
        request.extend(u32::try_from(name.len())?.to_le_bytes());
        request.extend_from_slice(name.as_bytes());
    }
    call(io, RENAMEAT, &request, 0).await?;
    Ok(())
}

pub(super) async fn truncate(io: &mut impl Duplex, fd: u32, size: u64) -> Result<()> {
    let mut request = fd.to_le_bytes().to_vec();
    request.extend(size.to_le_bytes());
    call(io, FTRUNCATE, &request, 0).await?;
    Ok(())
}

pub(super) async fn sync(io: &mut impl Duplex, fd: u32, data_only: bool) -> Result<()> {
    let mut request = fd.to_le_bytes().to_vec();
    request.extend(u32::from(data_only).to_le_bytes());
    call(io, FSYNC, &request, 0).await?;
    Ok(())
}

pub(super) async fn seek(io: &mut impl Duplex, fd: u32, offset: u64) -> Result<()> {
    let mut request = fd.to_le_bytes().to_vec();
    request.extend(0u32.to_le_bytes()); // SEEK_SET
    request.extend(offset.to_le_bytes());
    let response = call(io, SEEK, &request, 8).await?;
    ensure!(
        response == offset.to_le_bytes(),
        "incorrect kwwasi file offset"
    );
    Ok(())
}

pub(super) async fn close(io: &mut impl Duplex, fd: u32) -> Result<()> {
    call(io, CLOSE, &fd.to_le_bytes(), 0).await?;
    Ok(())
}

pub(super) async fn write(io: &mut impl Duplex, fd: u32, bytes: &[u8]) -> Result<usize> {
    let mut request = fd.to_le_bytes().to_vec();
    request.extend_from_slice(bytes);
    let reply = call(io, WRITE, &request, 4).await?;
    let n = u32::from_le_bytes(
        reply
            .try_into()
            .map_err(|_| anyhow::anyhow!("bad WASI write reply"))?,
    ) as usize;
    ensure!(n <= bytes.len(), "excessive WASI write count");
    Ok(n)
}

pub(super) async fn exit(io: &mut impl Duplex, status: u32) -> Result<()> {
    send(io, EXIT, &status.to_le_bytes()).await
}
