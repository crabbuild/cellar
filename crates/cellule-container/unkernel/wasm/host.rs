// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The pinned unkernel ABI. Only the bundled initramfs is visible to WASI.
use super::{
    ram::Ram,
    vsock::{Blocker, Bus, Park},
};
use anyhow::{ensure, Context as _, Result};
use cellule::asyncrt;
use rand::RngCore;
use std::sync::atomic::{AtomicU32, Ordering};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;
use wasmtime::{SharedMemory, Val};

pub(super) struct Host {
    pub meter: super::Worker,
    pub port: Option<super::super::EthernetPort>,
    frame: Option<bytes::Bytes>,
    pub data: Option<super::disk::Data>,
    pub disk: Option<bytes::Bytes>,
    pub dirty: Option<SharedMemory>,
    pub ranks: Option<SharedMemory>,
    pub(super) smp: bool,
    pub(super) tracker: super::memory::Tracker,
    pub irq: usize,
    pub stop: CancellationToken,
    pub tasks: Arc<tokio::sync::Semaphore>,
    bus: Bus,
    vsock_pending: bool,
    initrd: Arc<[u8]>,
    pos: usize,
    start: Instant,
    offset: u64,
    capture: Option<(super::vsock::Capture, u32, usize)>,
}

pub(super) fn get<const N: usize>(m: &SharedMemory, p: usize) -> Result<[u8; N]> {
    let src = Ram::from(m).region(p, N)?;
    Ok(std::array::from_fn(|i| src[i].load(Ordering::Relaxed)))
}

pub(super) fn read(m: &SharedMemory, p: usize, len: usize) -> Result<Vec<u8>> {
    Ram::from(m).read(p, len)
}

pub(super) fn put(m: &SharedMemory, p: usize, data: &[u8]) -> Result<()> {
    Ram::from(m).put(p, data)
}

fn put_packet(
    ram: Ram<'_>,
    dirty: Option<&SharedMemory>,
    at: usize,
    limit: usize,
    packet: &super::vsock::Packet,
) -> Result<()> {
    let n = limit.min(packet.len());
    // Validate the entire destination before writing even the header.
    // The ABI permits a truncated prefix and returns the full packet length.
    let header = n.min(packet.header.len());
    ram.put_pair(at, &packet.header[..header], &packet.payload[..n - header])?;
    super::dirty::mark(dirty, at, n)
}

// kw_park_blocker is TASK_COMM_LEN + 16 in the pinned Linux kernel.
// The name is guest-controlled. Keep only the category and never log it
// or let a malformed diagnostic replace the original refusal.
fn park_blocker(memory: &SharedMemory, address: i64) -> Blocker {
    let Ok(at) = usize::try_from(address) else {
        return Blocker::Unknown;
    };
    if at == 0 {
        return Blocker::Unknown;
    }
    let Ok(bytes) = get::<32>(memory, at) else {
        return Blocker::Unknown;
    };
    let Some(end) = bytes.iter().position(|&byte| byte == 0) else {
        return Blocker::Unknown;
    };
    let label = &bytes[..end];
    if let Some(number) = label.strip_prefix(b"cpu") {
        if !number.is_empty() && number.iter().all(u8::is_ascii_digit) {
            return Blocker::Cpu;
        }
    }
    if let [name_and_pid @ .., b']', b':', _] = label {
        if let Some(open) = name_and_pid.iter().rposition(|&b| b == b'[') {
            let pid = &name_and_pid[open + 1..];
            if !pid.is_empty() && pid.iter().all(u8::is_ascii_digit) {
                return Blocker::Task;
            }
        }
    }
    Blocker::Unknown
}

impl Host {
    fn boot_args(&self) -> [&'static [u8]; 2] {
        // SMP guests can park immediately after a command. Let
        // Linux start its first RCU quiescent-state scan without waiting
        // a tick for each grace period. Set this only on boot so a restore
        // preserves the guest's own tuning. Keep the root overlay in RAM.
        // Keep unbound kernel workers on the boot CPU. Migrating them
        // between secondary schedulers can stall the Linux park barrier
        // on oversubscribed hosts. User tasks keep all online vCPUs.
        let command: &[u8] = if self.smp {
            b"console=hvc0 rdinit=/init kw.root=initramfs rcutree.jiffies_till_first_fqs=0 workqueue.unbound_cpus=0\0"
        } else {
            b"console=hvc0 rdinit=/init kw.root=initramfs\0"
        };
        [b"vmlinux\0", command]
    }

    pub fn new(bus: Bus, stop: CancellationToken, initrd: Arc<[u8]>) -> Self {
        Self {
            bus,
            meter: Default::default(),
            vsock_pending: false,
            tasks: Arc::new(tokio::sync::Semaphore::new(512)),
            stop,
            initrd,
            pos: 0,
            disk: None,
            port: None,
            frame: None,
            data: None,
            dirty: None,
            ranks: None,
            smp: false,
            tracker: Default::default(),
            irq: 0,
            start: asyncrt::instant(),
            offset: 0,
            capture: None,
        }
    }

    pub(super) fn secondary(&self, memory: &SharedMemory) -> Self {
        // The first CPU start follows initialization or the exclusive
        // restore barrier. Only SMP guests use the shared IRQ wait.
        self.bus.bind_primary(memory, self.irq);
        let (_, bus) = Bus::new();
        let mut host = Self::new(bus, self.stop.clone(), self.initrd.clone());
        host.bus.console = self.bus.console.clone();
        host.dirty = self.dirty.clone();
        host.ranks = self.ranks.clone();
        host.smp = self.smp;
        host.disk = self.disk.clone();
        host.tasks = self.tasks.clone();
        host.meter = self.meter.secondary();
        host.start = self.start;
        host.offset = self.offset;
        host
    }

    pub(super) fn check_cpu(&mut self) -> Result<()> {
        if !self.meter.sample() {
            self.stop.cancel();
            anyhow::bail!(super::super::ResourceLimit::CpuTime);
        }
        Ok(())
    }

    pub(super) fn now(&self, clock: u32) -> u64 {
        if clock == 0 {
            (asyncrt::wall_ms().max(0) as u64) * 1_000_000
        } else {
            self.offset
                .saturating_add(self.start.elapsed().as_nanos() as u64)
        }
    }

    // SAFETY: caller must be at the exclusive primary-CPU restore barrier.
    pub(super) unsafe fn restore(
        &mut self,
        m: &SharedMemory,
        state: &super::Checkpoint,
        initialized: usize,
    ) -> Result<()> {
        // SAFETY: only the primary invokes restore before entering
        // kw_resume or starting a secondary CPU.
        unsafe {
            state
                .memory
                .restore(m, initialized, self.dirty.as_ref(), &mut self.tracker)?;
        }
        super::dirty::write(m, self.dirty.as_ref(), self.irq, &0u32.to_le_bytes())?;
        self.bus.restore(state);
        self.offset = state.monotonic;
        self.start = asyncrt::instant();
        Ok(())
    }

    pub(super) fn service(&mut self, m: &SharedMemory, wait: Duration) -> Result<()> {
        ensure!(!self.stop.is_cancelled(), "stopped");
        let wait = if self.port.is_some() {
            wait.min(Duration::from_millis(5))
        } else {
            wait
        };
        let mut pending = 0u32;
        if self.bus.pump(wait)? && !self.vsock_pending {
            self.vsock_pending = true;
            pending |= 1 << 6;
        }
        if self
            .bus
            .shm
            .as_mut()
            .is_some_and(|device| device.take_irq())
        {
            pending |= 1 << 7;
        }
        // Only the boot CPU owns the exported host IRQ word. Bit 1
        // reports console input or a character geometry change.
        if self.irq != 0 && self.bus.console.take_irq() {
            pending |= 1 << 1;
        }
        // Signal the transition to a nonempty RX queue. Clock reads also
        // service the host, including while Linux handles an interrupt.
        // Reasserting the same frame there can stall boot before kwtty starts.
        if self.frame.is_none() {
            self.frame = self.port.as_ref().and_then(|p| p.try_receive());
            if self.frame.is_some() {
                pending |= 1 << 2;
            }
        }
        if self.capture.is_none() {
            self.capture = self.bus.take_checkpoint();
            if self.capture.is_some() {
                pending |= 1 << 8;
            }
        }
        if pending != 0 {
            let word = m
                .data()
                .get(self.irq..)
                .and_then(|b| b.get(..4))
                .context("invalid IRQ word")?;
            let ptr = word.as_ptr().cast::<AtomicU32>();
            ensure!(ptr.is_aligned(), "unaligned IRQ word");
            super::dirty::mark(self.dirty.as_ref(), self.irq, 4)?;
            // SAFETY: the pinned ABI exports a dedicated, aligned atomic u32.
            // The shared memory allocation remains fixed while borrowed.
            unsafe { &*ptr }.fetch_or(pending.to_le(), Ordering::SeqCst);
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

    pub(super) fn clock_time_get(&mut self, m: &SharedMemory, clock: u32, out: u32) -> Result<()> {
        if self.bus.active() {
            self.service(m, Duration::ZERO)?;
        }
        super::dirty::write(
            m,
            self.dirty.as_ref(),
            out as usize,
            &self.now(clock).to_le_bytes(),
        )
    }

    pub(super) fn call(&mut self, op: &str, ram: Ram<'_>, args: &[Val]) -> Result<i32> {
        let m = ram.memory();
        let a = |i: usize| args[i].unwrap_i32() as u32 as usize;
        let p = |i: usize| args[i].unwrap_i64() as usize;
        let flags = self.dirty.clone();
        let put = |at, bytes: &[u8]| ram.write(flags.as_ref(), at, bytes);
        match op {
            // The compute kernel shares its rewrite with optional guest JIT.
            // With translation disabled every stub takes the interpreter path.
            "kw_host_jit_compile"
                if p(0) == 0 && p(1) == 0 && args[3].unwrap_i32() == super::jit_stubs::BIND =>
            {
                return Ok(0)
            }
            // The fenced SMP image also supports an optional native CPU.
            // The interpreter explicitly declines the probe with ENODEV.
            // A subsequent native CPU call remains an unsupported import.
            "wasm_driver_wkcpu_init" => return Ok(-19),
            "wasm_sync_begin" | "wasm_sync_end" => {}
            "kw_host_jit_caps"
            | "kw_host_jit_free"
            | "wasm_driver_virtio_init"
            | "wasm_driver_vsock_keep" => {}
            // The kernel has parked Linux tasks here. kw_resume recreates
            // their continuations from guest RAM, without copying host stacks.
            "wasm_snapshot_point" => {
                self.check_cpu()?;
                let Some((reply, cid, max)) = self.capture.take() else {
                    return Ok(-16);
                };
                let status = args[0].unwrap_i32();
                // Linux reports -EBUSY after abandoning the park cycle.
                // No consistent memory exists and no save has begun. Keep
                // this distinct from device, capture and publication errors.
                if status == -16 {
                    let blocker = park_blocker(m, args[1].unwrap_i64());
                    let _ = reply.send(Ok(Park::Busy(blocker)));
                    return Ok(0);
                }
                // Once IRQ 8 is raised, consume its callback even if the
                // requester went away. Refuse a successful park before
                // reading the free map or modifying the snapshot tracker.
                if status == 0 && reply.is_closed() {
                    return Ok(-16);
                }
                let saved = (|| {
                    ensure!(status == 0, "kernel refused checkpoint ({status})");
                    ensure!(self.bus.len() == 0, "vsock packets pending");
                    ensure!(
                        !self.bus.shm.as_ref().is_some_and(|device| device.busy()),
                        "shared file request pending"
                    );
                    Ok(super::Checkpoint {
                        template_charge: None,
                        monotonic: self.now(1),
                        memory: self.tracker.capture(
                            ram,
                            self.dirty.as_ref(),
                            p(2),
                            p(3),
                            self.meter.lease.as_ref().map(|l| l.account.clone()),
                        )?,
                        cid,
                        max,
                    })
                })();
                let ok = saved.is_ok();
                let _ = reply.send(saved.map(Park::Saved));
                return Ok(if ok || status != 0 { 0 } else { -16 });
            }
            "wasm_driver_net_init" => {
                let Some(port) = &self.port else {
                    return Ok(-19);
                };
                put(p(0), &port.mac())?;
            }
            "wasm_driver_net_send" => {
                let Some(port) = &self.port else {
                    return Ok(-19);
                };
                let len = p(1);
                if !(14..=super::super::network::MAX_FRAME).contains(&len) {
                    return Ok(-22);
                }
                if port.send(&ram.read(p(0), len)?).is_err() {
                    return Ok(-22);
                }
                return Ok(len as i32);
            }
            "wasm_driver_net_rx_len" => {
                return Ok(self.frame.as_ref().map_or(0, |f| f.len() as i32))
            }
            "wasm_driver_net_recv" => {
                if let Some(frame) = self.frame.take() {
                    if p(0) != 0 {
                        put(p(0), &frame[..frame.len().min(p(1))])?;
                    }
                    self.frame = self.port.as_ref().and_then(|port| port.try_receive());
                    return Ok(frame.len() as i32);
                }
            }
            "wasm_driver_console_size" => return Ok(self.bus.console.size() as i32),
            "wasm_driver_vsock_init" => self.bus.init(a(0) as u32, a(1)),
            "wasm_driver_shm_init" => {
                return Ok(match &self.bus.shm {
                    None => -19,
                    Some(_) if a(0) != super::shm::REQUEST_BYTES => -22,
                    Some(_) => 0,
                });
            }
            "wasm_driver_shm_request" => {
                let device = self.bus.shm.as_mut().context("shared files disabled")?;
                return device.request(ram, flags.as_ref(), p(0), a(1));
            }
            "wasm_driver_shm_attach" => {
                self.bus
                    .shm
                    .as_mut()
                    .context("shared files disabled")?
                    .attach(ram, a(0) as u32, a(1) as u32, p(3), p(4), a(5))?;
            }
            "wasm_driver_shm_detach" => {
                self.bus
                    .shm
                    .as_mut()
                    .context("shared files disabled")?
                    .detach(a(0) as u32)?;
            }
            "wasm_driver_shm_reply" => {
                self.bus
                    .shm
                    .as_mut()
                    .context("shared files disabled")?
                    .reply(ram, flags.as_ref(), a(0) as u32, args[1].unwrap_i32())?;
            }
            "wasm_driver_vsock_send" => {
                self.check_cpu()?;
                ensure!(
                    a(2) <= super::vsock::WINDOW as usize,
                    "vsock packet exceeds receive window"
                );
                let data = ram.read(p(1), a(2))?;
                self.bus.send(get(m, p(0))?, data)?;
                self.service(m, Duration::ZERO)?;
            }
            "wasm_driver_vsock_rx_len" => return Ok(self.bus.len() as i32),
            "wasm_driver_vsock_recv" => {
                if let Some(pkt) = self.bus.pop() {
                    self.vsock_pending = self.bus.len() != 0;
                    if p(0) != 0 {
                        put_packet(ram, flags.as_ref(), p(0), a(1), &pkt)?;
                    }
                    return Ok(pkt.len() as i32);
                }
            }
            "wasm_driver_block_info" => {
                return match self.device(a(0) as u32) {
                    Some(disk) => super::block::info(m, p(1), disk, flags.as_ref()),
                    _ => Ok(-19),
                }
            }
            "wasm_driver_block_submit" => {
                return match self.device(u32::from_le_bytes(get(m, p(0))?)) {
                    Some(disk) => super::block::submit(ram, p(0), disk, flags.as_ref()),
                    None => Ok(-19),
                }
            }
            "wasm_driver_block_reap" => return Ok(0),
            name if name.starts_with("wasm_driver_") && name.ends_with("_init") => return Ok(-19),
            "wasm_dump_stacktrace" => {
                if p(1) > 0 {
                    put(p(0), &[0])?;
                }
            }
            "args_sizes_get" => {
                let argv = self.boot_args();
                let size: usize = argv.iter().map(|arg| arg.len()).sum();
                put(a(0), &(argv.len() as u32).to_le_bytes())?;
                put(a(1), &(size as u32).to_le_bytes())?;
            }
            "args_get" => {
                let mut buf = a(1);
                for (i, arg) in self.boot_args().iter().enumerate() {
                    put(a(0) + 4 * i, &(buf as u32).to_le_bytes())?;
                    put(buf, arg)?;
                    buf += arg.len();
                }
            }
            "random_get" => {
                ensure!(a(1) <= 65536, "random buffer too large");
                let mut bytes = vec![0; a(1)];
                asyncrt::rng("unkernel.random").try_fill_bytes(&mut bytes)?;
                put(a(0), &bytes)?;
            }
            "fd_prestat_get" => {
                if a(0) != 3 {
                    return Ok(8);
                }
                put(a(1), &[0, 0, 0, 0, 1, 0, 0, 0])?;
            }
            "path_open" => {
                if a(0) != 3 || a(3) != 6 || read(m, a(2), a(3))? != b"initrd" {
                    return Ok(44);
                }
                self.pos = 0;
                put(a(8), &4u32.to_le_bytes())?;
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
                put(a(1), &[0; 64])?;
                put(a(1) + 16, &[4])?;
                put(a(1) + 24, &1u64.to_le_bytes())?;
                put(a(1) + 32, &(self.initrd.len() as u64).to_le_bytes())?;
            }
            "fd_read" | "fd_write" => {
                let stdin = op == "fd_read" && a(0) == 0;
                ensure!(a(2) <= 1024, "too many I/O vectors");
                let mut total = 0u32;
                for i in 0..a(2) {
                    let b = a(1) + i * 8;
                    let ptr = u32::from_le_bytes(get(m, b)?) as usize;
                    let len = u32::from_le_bytes(get(m, b + 4)?) as usize;
                    if stdin {
                        if len == 0 {
                            continue;
                        }
                        ram.region(ptr, len)?;
                        let bytes = self.bus.console.input(len);
                        put(ptr, &bytes)?;
                        total += bytes.len() as u32;
                        if bytes.len() < len {
                            break;
                        }
                    } else if op == "fd_read" && a(0) == 4 {
                        let n = len.min(self.initrd.len() - self.pos);
                        put(ptr, &self.initrd[self.pos..self.pos + n])?;
                        self.pos += n;
                        total += n as u32;
                    } else if op == "fd_write" && matches!(a(0), 1 | 2) {
                        // Separate from kwtty stdout/stderr. No history
                        // exists until the owning session subscribes.
                        self.bus.console.write(ram.region(ptr, len)?);
                        total = total.checked_add(len as u32).context("invalid output")?;
                    } else {
                        return Ok(8);
                    }
                }
                if stdin && total == 0 {
                    return Ok(6); // WASI EAGAIN. There is no console EOF.
                }
                put(a(3), &total.to_le_bytes())?;
            }
            "poll_oneoff" => {
                ensure!(a(2) <= 1024, "too many poll subscriptions");

                // hvc_wasm probes fd 0 alongside a zero-duration clock
                // before reading. The interrupt alone cannot deliver input.
                enum Watch {
                    Clock(u32, u64),
                    Stdin,
                }
                let mut subscriptions = Vec::new();
                let mut wait = Duration::from_millis(30);
                let mut stdin = false;
                for i in 0..a(2) {
                    let b = a(0) + 48 * i;
                    let watch = match get::<1>(m, b + 8)?[0] {
                        0 => {
                            let clock = u32::from_le_bytes(get(m, b + 16)?);
                            let mut deadline = u64::from_le_bytes(get(m, b + 24)?);
                            let now = self.now(clock);
                            if get::<1>(m, b + 40)?[0] & 1 == 0 {
                                deadline = deadline.saturating_add(now);
                            }
                            wait = wait.min(Duration::from_nanos(deadline.saturating_sub(now)));
                            Watch::Clock(clock, deadline)
                        }
                        1 if get::<4>(m, b + 16)? == [0; 4] => {
                            stdin = true;
                            Watch::Stdin
                        }
                        _ => continue,
                    };
                    subscriptions.push((get::<8>(m, b)?, watch));
                }
                if stdin && !wait.is_zero() && self.bus.console.queued() != 0 {
                    wait = Duration::ZERO;
                }
                self.service(m, wait)?;
                let available = if stdin { self.bus.console.queued() } else { 0 };
                let mut count = 0u32;
                for (id, watch) in subscriptions {
                    let mut event = [0; 32];
                    match watch {
                        Watch::Clock(clock, deadline) if self.now(clock) >= deadline => {}
                        Watch::Stdin if available != 0 => {
                            event[10] = 1; // WASI EVENTTYPE_FD_READ
                            event[16..24].copy_from_slice(&(available as u64).to_le_bytes());
                        }
                        _ => continue,
                    }
                    event[..8].copy_from_slice(&id);
                    put(a(1) + 32 * count as usize, &event)?;
                    count += 1;
                }
                put(a(3), &count.to_le_bytes())?;
            }
            "proc_exit" => anyhow::bail!("kernel exited with status {}", a(0)),
            _ => anyhow::bail!("unsupported kernel import {op}"),
        }
        Ok(0)
    }
}

#[cfg(test)]
#[path = "park_tests.rs"]
mod park_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use wasmtime::{Config, Engine, MemoryType};

    #[tokio::test]
    async fn only_smp_boot_limits_unbound_kernel_workers() -> Result<()> {
        let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
        let result = domain
            .run(async {
                let (_client, bus) = Bus::new();
                let mut host = Host::new(bus, CancellationToken::new(), Arc::from([]));
                assert_eq!(
                    host.boot_args()[1],
                    b"console=hvc0 rdinit=/init kw.root=initramfs\0"
                );
                host.smp = true;
                let cmd = std::ffi::CStr::from_bytes_with_nul(host.boot_args()[1])?.to_str()?;
                let options = cmd.split_ascii_whitespace().collect::<Vec<_>>();
                assert!(options.contains(&"workqueue.unbound_cpus=0"));
                assert!(options.contains(&"rcutree.jiffies_till_first_fqs=0"));
                Ok::<_, anyhow::Error>(())
            })
            .await;
        domain.shutdown().await;
        result?
    }

    #[test]
    fn packet_prefix_is_checked_before_writing_and_marks_only_touched_pages() -> Result<()> {
        let engine = Engine::new(Config::new().wasm_threads(true).shared_memory(true))?;
        let memory = SharedMemory::new(&engine, MemoryType::shared(1, 1)?)?;
        let dirty = SharedMemory::new(&engine, MemoryType::shared(1, 1)?)?;
        let packet = super::super::vsock::Packet {
            header: [9; 44],
            payload: bytes::Bytes::from_static(b"tail"),
        };
        let start = 4096 - 45;
        for limit in [0, 7, 44, 45, 46, usize::MAX] {
            put(&memory, start, &[0; 49])?;
            put(&dirty, 0, &[0; 3])?;
            put_packet((&memory).into(), Some(&dirty), start, limit, &packet)?;
            let n = limit.min(48);
            let mut expected = [0; 49];
            expected[..n.min(44)].fill(9);
            if n > 44 {
                expected[44..n].copy_from_slice(&b"tail"[..n - 44]);
            }
            assert_eq!(get::<49>(&memory, start)?, expected);
            assert_eq!(get::<3>(&dirty, 0)?, [u8::from(n > 0), u8::from(n > 45), 0]);
        }
        // A valid header and invalid tail must leave no partial header.
        let last = memory.data_size() - 44;
        assert!(put_packet((&memory).into(), Some(&dirty), last, 48, &packet).is_err());
        assert_eq!(get::<44>(&memory, last)?, [0; 44]);
        assert_eq!(get::<1>(&dirty, 15)?, [0]);
        Ok(())
    }

    #[tokio::test]
    async fn polling_stdin_reports_pending_bytes_and_clock_until_read_or_detach() -> Result<()> {
        let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
        let result = domain.run(async { check_stdin_polling() }).await;
        domain.shutdown().await;
        result?
    }

    fn check_stdin_polling() -> Result<()> {
        let engine = Engine::new(Config::new().wasm_threads(true).shared_memory(true))?;
        let m = SharedMemory::new(&engine, MemoryType::shared(1, 1)?)?;
        let (_client, bus) = Bus::new();
        let tap = bus.console.subscribe()?;
        let mut host = Host::new(bus, CancellationToken::new(), Arc::from([]));
        // Stdin, expired clock, and an unrelated fd in the same call.
        put(&m, 0, &7u64.to_le_bytes())?;
        put(&m, 8, &[1])?;
        put(&m, 48, &8u64.to_le_bytes())?;
        put(&m, 64, &1u32.to_le_bytes())?;
        put(&m, 96, &9u64.to_le_bytes())?;
        put(&m, 104, &[1])?;
        put(&m, 112, &4u32.to_le_bytes())?;
        let poll = |host: &mut Host, bytes: u64| -> Result<()> {
            let args = [0, 256, 3, 400].map(Val::I32);
            assert_eq!(host.call("poll_oneoff", (&m).into(), &args)?, 0);
            let ready = bytes != 0;
            assert_eq!(u32::from_le_bytes(get(&m, 400)?), 1 + u32::from(ready));
            if ready {
                assert_eq!(u64::from_le_bytes(get(&m, 256)?), 7);
                assert_eq!(get::<3>(&m, 264)?, [0, 0, 1]);
                assert_eq!(u64::from_le_bytes(get(&m, 272)?), bytes);
            }
            let clock = if ready { 288 } else { 256 };
            assert_eq!(u64::from_le_bytes(get(&m, clock)?), 8);
            assert_eq!(get::<24>(&m, clock + 8)?, [0; 24]);
            Ok(())
        };
        poll(&mut host, 0)?;
        tap.enqueue(b"abc")?;
        poll(&mut host, 3)?;
        poll(&mut host, 3)?;
        put(&m, 416, &512u32.to_le_bytes())?;
        put(&m, 420, &2u32.to_le_bytes())?;
        let read = [0, 416, 1, 424].map(Val::I32);
        assert_eq!(host.call("fd_read", (&m).into(), &read)?, 0);
        assert_eq!(get::<2>(&m, 512)?, *b"ab");
        poll(&mut host, 1)?;
        drop(tap);
        let _other = host.bus.console.subscribe()?;
        poll(&mut host, 0)?;
        assert_eq!(host.call("fd_read", (&m).into(), &read)?, 6);
        Ok(())
    }
}
