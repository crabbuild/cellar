// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! The pinned unkernel ABI. Only the bundled initramfs is visible to WASI.
use super::vsock::Bus;
use anyhow::{ensure, Context as _, Result};
use cellar::asyncrt;
use rand::RngCore;
use std::sync::atomic::{AtomicU8, Ordering};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;
use wasmtime::{SharedMemory, Val};

const ARGS: [&[u8]; 2] = [b"vmlinux\0", b"console=hvc0 rdinit=/init\0"];

pub(super) struct Host {
    pub data: Option<super::disk::Data>,
    pub disk: Option<Arc<[u8]>>,
    pub irq: usize,
    pub stop: CancellationToken,
    bus: Bus,
    initrd: Arc<[u8]>,
    pos: usize,
    start: Instant,
}

fn region(m: &SharedMemory, p: usize, len: usize) -> Result<&[AtomicU8]> {
    let data = m
        .data()
        .get(p..)
        .and_then(|s| s.get(..len))
        .context("invalid Linux memory range")?;
    // SAFETY: Wasmtime keeps the shared allocation fixed for the entire
    // borrow. AtomicU8 and UnsafeCell<u8> have identical alignment and size.
    // All host accesses are atomic and no guest is polled concurrently.
    Ok(unsafe { std::slice::from_raw_parts(data.as_ptr().cast::<AtomicU8>(), len) })
}

pub(super) fn get<const N: usize>(m: &SharedMemory, p: usize) -> Result<[u8; N]> {
    let src = region(m, p, N)?;
    Ok(std::array::from_fn(|i| src[i].load(Ordering::Relaxed)))
}

pub(super) fn read(m: &SharedMemory, p: usize, len: usize) -> Result<Vec<u8>> {
    Ok(region(m, p, len)?
        .iter()
        .map(|b| b.load(Ordering::Relaxed))
        .collect())
}

pub(super) fn put(m: &SharedMemory, p: usize, data: &[u8]) -> Result<()> {
    for (dst, b) in region(m, p, data.len())?.iter().zip(data) {
        dst.store(*b, Ordering::Relaxed);
    }
    Ok(())
}

impl Host {
    pub fn initialize(&mut self, m: &SharedMemory, initial: &[(usize, Vec<u8>)]) -> Result<()> {
        for (p, data) in initial {
            put(m, *p, data)?;
        }
        Ok(())
    }

    pub fn new(bus: Bus, stop: CancellationToken, initrd: Arc<[u8]>) -> Self {
        Self {
            bus,
            stop,
            initrd,
            pos: 0,
            disk: None,
            data: None,
            irq: 0,
            start: asyncrt::instant(),
        }
    }

    fn now(&self, clock: u32) -> u64 {
        if clock == 0 {
            (asyncrt::wall_ms().max(0) as u64) * 1_000_000
        } else {
            self.start.elapsed().as_nanos() as u64
        }
    }

    fn service(&mut self, m: &SharedMemory, wait: Duration) -> Result<()> {
        ensure!(!self.stop.is_cancelled(), "stopped");
        if self.bus.pump(wait)? {
            let bits = u32::from_le_bytes(get(m, self.irq)?) | (1 << 6);
            put(m, self.irq, &bits.to_le_bytes())?;
        }
        Ok(())
    }

    fn device(&self, id: u32) -> Option<super::block::Device<'_>> {
        if let (0, Some(root)) = (id, self.disk.as_deref()) {
            return Some(super::block::Device::Root(root));
        }
        if id == u32::from(self.disk.is_some()) {
            return self.data.as_ref().map(super::block::Device::Data);
        }
        None
    }

    pub fn call(&mut self, op: &str, m: &SharedMemory, args: &[Val]) -> Result<i32> {
        let a = |i: usize| args[i].unwrap_i32() as u32 as usize;
        let p = |i: usize| args[i].unwrap_i64() as usize;
        match op {
            "kw_host_jit_caps"
            | "kw_host_jit_free"
            | "wasm_driver_virtio_init"
            | "wasm_driver_vsock_keep" => {}
            "wasm_driver_console_size" => return Ok(80 | (24 << 16)),
            "wasm_driver_vsock_init" => self.bus.init(a(0) as u32, a(1)),
            "wasm_driver_vsock_send" => {
                ensure!(
                    a(2) <= super::vsock::WINDOW as usize,
                    "vsock packet exceeds receive window"
                );
                let data = read(m, p(1), a(2))?;
                self.bus.send(get(m, p(0))?, &data)?;
                self.service(m, Duration::ZERO)?;
            }
            "wasm_driver_vsock_rx_len" => return Ok(self.bus.len() as i32),
            "wasm_driver_vsock_recv" => {
                if let Some(pkt) = self.bus.pop() {
                    if p(0) != 0 {
                        put(m, p(0), &pkt[..a(1).min(pkt.len())])?;
                    }
                    return Ok(pkt.len() as i32);
                }
            }
            "wasm_driver_block_info" => {
                return match self.device(a(0) as u32) {
                    Some(disk) => super::block::info(m, p(1), disk),
                    _ => Ok(-19),
                }
            }
            "wasm_driver_block_submit" => {
                return match self.device(u32::from_le_bytes(get(m, p(0))?)) {
                    Some(disk) => super::block::submit(m, p(0), disk),
                    None => Ok(-19),
                }
            }
            "wasm_driver_block_reap" => return Ok(0),
            name if name.starts_with("wasm_driver_") && name.ends_with("_init") => return Ok(-19),
            "wasm_dump_stacktrace" => {
                if p(1) > 0 {
                    put(m, p(0), &[0])?;
                }
            }
            "args_sizes_get" => {
                put(m, a(0), &2u32.to_le_bytes())?;
                put(
                    m,
                    a(1),
                    &((ARGS[0].len() + ARGS[1].len()) as u32).to_le_bytes(),
                )?;
            }
            "args_get" => {
                let mut buf = a(1);
                for (i, arg) in ARGS.iter().enumerate() {
                    put(m, a(0) + 4 * i, &(buf as u32).to_le_bytes())?;
                    put(m, buf, arg)?;
                    buf += arg.len();
                }
            }
            "clock_time_get" => {
                if self.bus.active() {
                    self.service(m, Duration::ZERO)?;
                }
                put(m, a(2), &self.now(a(0) as u32).to_le_bytes())?;
            }
            "random_get" => {
                ensure!(a(1) <= 65536, "random buffer too large");
                let mut bytes = vec![0; a(1)];
                asyncrt::rng("unkernel.random").try_fill_bytes(&mut bytes)?;
                put(m, a(0), &bytes)?;
            }
            "fd_prestat_get" => {
                if a(0) != 3 {
                    return Ok(8);
                }
                put(m, a(1), &[0, 0, 0, 0, 1, 0, 0, 0])?;
            }
            "path_open" => {
                if a(0) != 3 || a(3) != 6 || read(m, a(2), a(3))? != b"initrd" {
                    return Ok(44);
                }
                self.pos = 0;
                put(m, a(8), &4u32.to_le_bytes())?;
            }
            "fd_close" => {
                if a(0) != 4 {
                    return Ok(8);
                }
            }
            "fd_filestat_get" => {
                if a(0) != 4 {
                    return Ok(8);
                }
                put(m, a(1), &[0; 64])?;
                put(m, a(1) + 16, &[4])?;
                put(m, a(1) + 24, &1u64.to_le_bytes())?;
                put(m, a(1) + 32, &(self.initrd.len() as u64).to_le_bytes())?;
            }
            "fd_read" | "fd_write" => {
                if op == "fd_read" && a(0) == 0 {
                    return Ok(6);
                }
                ensure!(a(2) <= 1024, "too many I/O vectors");
                let mut total = 0u32;
                for i in 0..a(2) {
                    let b = a(1) + i * 8;
                    let ptr = u32::from_le_bytes(get(m, b)?) as usize;
                    let len = u32::from_le_bytes(get(m, b + 4)?) as usize;
                    if op == "fd_read" && a(0) == 4 {
                        let n = len.min(self.initrd.len() - self.pos);
                        put(m, ptr, &self.initrd[self.pos..self.pos + n])?;
                        self.pos += n;
                        total += n as u32;
                    } else if op == "fd_write" && matches!(a(0), 1 | 2) {
                        // The boot console is not application output.
                        region(m, ptr, len)?;
                        total = total.checked_add(len as u32).context("invalid output")?;
                    } else {
                        return Ok(8);
                    }
                }
                put(m, a(3), &total.to_le_bytes())?;
            }
            "poll_oneoff" => {
                ensure!(a(2) <= 1024, "too many poll subscriptions");
                let mut clocks = Vec::new();
                let mut wait = Duration::from_millis(30);
                for i in 0..a(2) {
                    let b = a(0) + 48 * i;
                    if get::<1>(m, b + 8)? != [0] {
                        continue;
                    }
                    let clock = u32::from_le_bytes(get(m, b + 16)?);
                    let mut deadline = u64::from_le_bytes(get(m, b + 24)?);
                    let now = self.now(clock);
                    if get::<1>(m, b + 40)?[0] & 1 == 0 {
                        deadline = deadline.saturating_add(now);
                    }
                    wait = wait.min(Duration::from_nanos(deadline.saturating_sub(now)));
                    clocks.push((get::<8>(m, b)?, clock, deadline));
                }
                self.service(m, wait)?;
                let mut count = 0u32;
                for (id, clock, deadline) in clocks {
                    if self.now(clock) >= deadline {
                        let b = a(1) + 32 * count as usize;
                        put(m, b, &[0; 32])?;
                        put(m, b, &id)?;
                        count += 1;
                    }
                }
                put(m, a(3), &count.to_le_bytes())?;
            }
            "sched_yield" => self.service(m, Duration::ZERO)?,
            "proc_exit" => anyhow::bail!("kernel exited with status {}", a(0)),
            _ => anyhow::bail!("unsupported kernel import {op}"),
        }
        Ok(0)
    }
}
