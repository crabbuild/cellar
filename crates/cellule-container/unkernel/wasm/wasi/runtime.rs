// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A separate, fuel-limited Wasmtime store for the approved user program.
//! No engine, table, memory, descriptor or linker is shared with Linux.
use super::protocol::{self, Duplex, Process, IO};
use anyhow::{ensure, Context as _, Result};
use std::sync::Arc;
use wasmtime::{
    Caller, Config, Engine, InstancePre, Linker, Memory, Module, Store, StoreLimits,
    StoreLimitsBuilder,
};

pub(super) const PREVIEW: &str = "wasi_snapshot_preview1";
pub(super) const FAULT: i32 = 21;
pub(super) const BADF: i32 = 8;
const MAX_IOVECS: usize = 128;
const MAX_PROGRAM: usize = 512 << 10;
const MAX_MEMORY: usize = 16 << 20;
const FUEL: u64 = 50_000_000;

pub(super) struct State {
    process: Process,
    pub(super) socket: Box<dyn Duplex>,
    pub(super) files: super::files::Table,
    limits: StoreLimits,
    status: Option<u32>,
}

pub(super) type Call<'a> = Caller<'a, State>;

/// A trusted wasm32 Preview 1 command approved for Linux kwwasi. Each run
/// gets fresh linear memory, a fuel budget and the Linux process's standard
/// descriptors. No host filesystem, environment or network is inherited.
#[derive(Clone)]
pub struct WasiProgram {
    pub(super) bytes: Arc<[u8]>,
    pub(super) access: Access,
    pub(super) inputs: Option<super::super::Input>,
    pub(super) scratch_bytes: Option<u64>,
    plan: Plan,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Access {
    Stdio,
    Inputs,
    Scratch,
}

#[derive(Clone)]
enum Plan {
    Command(InstancePre<State>),
    Threads(super::threads::Program),
}

impl WasiProgram {
    /// Compile at host setup. Accept at most 512 KiB of trusted Wasm binary.
    /// Only arguments, environment, standard I/O and process exit are linked.
    pub fn compile(bytes: &[u8]) -> Result<Self> {
        Self::compile_command(bytes, Access::Stdio)
    }

    /// Link read-only Preview 1 file operations in addition to stdio.
    /// Each run requires an explicit, immutable input grant through
    /// `Unkernel::run_wasi_with_inputs`. No guest root or host files
    /// are exposed.
    pub fn compile_with_inputs(bytes: &[u8]) -> Result<Self> {
        Self::compile_command(bytes, Access::Inputs)
    }

    /// Link Preview 1 file operations for a disposable writable /tmp and
    /// optional immutable /mnt/input. Requires a new per-invocation budget
    /// through `Unkernel::run_wasi_with_scratch`. No host paths or sockets.
    pub fn compile_with_scratch(bytes: &[u8]) -> Result<Self> {
        Self::compile_command(bytes, Access::Scratch)
    }

    pub(super) fn check_grant(&self) -> Result<()> {
        let granted = match self.access {
            Access::Stdio => self.inputs.is_none() && self.scratch_bytes.is_none(),
            Access::Inputs => self.inputs.is_some() && self.scratch_bytes.is_none(),
            Access::Scratch => self.scratch_bytes.is_some(),
        };
        ensure!(granted, "WASI file commands require a per-run grant");
        Ok(())
    }

    fn compile_command(bytes: &[u8], access: Access) -> Result<Self> {
        ensure!(
            (8..=MAX_PROGRAM).contains(&bytes.len()),
            "invalid WASI program length"
        );
        let mut config = Config::new();
        config
            .consume_fuel(true)
            .parallel_compilation(false)
            .wasm_memory64(false)
            .wasm_threads(false)
            .wasm_multi_memory(false);
        let engine = Engine::new(&config)?;
        let module = Module::from_binary(&engine, bytes)?;
        let entry = module
            .get_export("_start")
            .and_then(|e| e.func().cloned())
            .context("missing WASI _start")?;
        ensure!(
            entry.params().len() == 0
                && entry.results().len() == 0
                && module
                    .get_export("memory")
                    .is_some_and(|m| m.memory().is_some()),
            "expected a WASI command with exported memory"
        );
        let mut linker = Linker::new(&engine);
        if access != Access::Stdio {
            super::files::link(&mut linker)?;
        }
        if access == Access::Scratch {
            super::files::link_scratch(&mut linker)?;
        }
        for (sizes, get, env) in [
            ("args_sizes_get", "args_get", false),
            ("environ_sizes_get", "environ_get", true),
        ] {
            linker.func_wrap(PREVIEW, sizes, move |c: Call<'_>, n: u32, len: u32| {
                strings(c, env, true, n, len)
            })?;
            linker.func_wrap(PREVIEW, get, move |c: Call<'_>, ptr: u32, buf: u32| {
                strings(c, env, false, ptr, buf)
            })?;
        }
        for (name, writing) in [("fd_read", false), ("fd_write", true)] {
            linker.func_wrap_async(
                PREVIEW,
                name,
                move |c: Call<'_>, (fd, ptr, n, out): (u32, u32, u32, u32)| {
                    Box::new(async move {
                        transfer(c, writing, fd, ptr, n, out)
                            .await
                            .map_err(|e| wasmtime::format_err!("kwwasi descriptor transfer: {e:#}"))
                    })
                },
            )?;
        }
        linker.func_wrap(
            PREVIEW,
            "proc_exit",
            |mut c: Call<'_>, status: u32| -> wasmtime::Result<()> {
                c.data_mut().status = Some(status & 255);
                Err(wasmtime::format_err!("WASI proc_exit"))
            },
        )?;
        let prepared = linker.instantiate_pre(&module)?;
        Ok(Self {
            bytes: bytes.into(),
            access,
            inputs: None,
            scratch_bytes: None,
            plan: Plan::Command(prepared),
        })
    }

    /// Compile a bounded, cooperative WASI threads command. The main instance
    /// and up to three children share at most 4 MiB. Only wasi.thread-spawn
    /// and Preview 1 proc_exit are available. Blocking atomic waits, start
    /// sections and active data segments are rejected at approval time.
    pub fn compile_threaded(bytes: &[u8]) -> Result<Self> {
        ensure!(
            (8..=MAX_PROGRAM).contains(&bytes.len()),
            "invalid WASI program length"
        );
        Ok(Self {
            bytes: bytes.into(),
            access: Access::Stdio,
            inputs: None,
            scratch_bytes: None,
            plan: Plan::Threads(super::threads::Program::compile(bytes)?),
        })
    }

    pub(super) async fn serve(&self, mut socket: impl Duplex + 'static) -> Result<u32> {
        self.check_grant()?;
        let process = protocol::handshake(&mut socket, &self.bytes).await?;
        ensure!(
            self.access == Access::Stdio || process.root,
            "missing Linux WASI input preopen"
        );
        if self.scratch_bytes.is_some() {
            protocol::mkdir(&mut socket, "").await?;
        }
        let prepared = match &self.plan {
            Plan::Command(prepared) => prepared,
            Plan::Threads(program) => {
                let code = program.run().await?;
                protocol::exit(&mut socket, code).await?;
                return Ok(code);
            }
        };
        let limits = StoreLimitsBuilder::new()
            .memory_size(MAX_MEMORY)
            .memories(1)
            .instances(1)
            .tables(1)
            .table_elements(8192)
            .build();
        let mut store = Store::new(
            prepared.module().engine(),
            State {
                process,
                socket: Box::new(socket),
                files: super::files::Table::new(self.inputs.as_ref(), self.scratch_bytes)?,
                limits,
                status: None,
            },
        );
        store.limiter(|s| &mut s.limits);
        store.set_fuel(FUEL)?;
        store.fuel_async_yield_interval(Some(100_000))?;
        let result = async {
            let instance = prepared.instantiate_async(&mut store).await?;
            instance
                .get_typed_func::<(), ()>(&mut store, "_start")?
                .call_async(&mut store, ())
                .await?;
            Ok::<_, anyhow::Error>(())
        }
        .await;
        let code = match store.data().status {
            Some(status) => status,
            None => {
                result.context("WASI command trapped")?;
                0
            }
        };
        protocol::exit(&mut store.data_mut().socket, code).await?;
        Ok(code)
    }
}

pub(super) fn memory(c: &mut Call<'_>) -> Option<Memory> {
    c.get_export("memory")?.into_memory()
}

fn strings(mut c: Call<'_>, env: bool, sizes: bool, ptr: u32, buf: u32) -> i32 {
    let Some(mem) = memory(&mut c) else {
        return FAULT;
    };
    let (data, state) = mem.data_and_store_mut(&mut c);
    let entries = if env {
        &state.process.env
    } else {
        &state.process.args
    };
    let length = entries.iter().map(|s| s.len() + 1).sum::<usize>();
    let mut a = ptr as usize;
    let mut b = buf as usize;
    let (na, nb) = if sizes {
        (4, 4)
    } else {
        (entries.len() * 4, length)
    };
    if a > data.len() || b > data.len() || na > data.len() - a || nb > data.len() - b {
        return FAULT;
    }
    if sizes {
        data[a..a + 4].copy_from_slice(&(entries.len() as u32).to_le_bytes());
        data[b..b + 4].copy_from_slice(&(length as u32).to_le_bytes());
    } else {
        for value in entries {
            data[a..a + 4].copy_from_slice(&(b as u32).to_le_bytes());
            data[b..b + value.len()].copy_from_slice(value);
            data[b + value.len()] = 0;
            a += 4;
            b += value.len() + 1;
        }
    }
    0
}

pub(super) fn buffers(data: &[u8], ptr: u32, n: u32) -> Option<Vec<std::ops::Range<usize>>> {
    let n = n as usize;
    if n > MAX_IOVECS {
        return None;
    }
    let iovs = data.get(ptr as usize..)?.get(..n * 8)?;
    let mut ranges = Vec::with_capacity(n);
    let mut left = IO;
    for chunk in iovs.as_chunks::<8>().0 {
        let start = u32::from_le_bytes(chunk[..4].try_into().ok()?) as usize;
        let len = u32::from_le_bytes(chunk[4..].try_into().ok()?) as usize;
        data.get(start..)?.get(..len)?;
        let take = len.min(left);
        ranges.push(start..start + take);
        left -= take;
    }
    Some(ranges)
}

pub(super) fn scatter(data: &mut [u8], ranges: Vec<std::ops::Range<usize>>, bytes: &[u8]) {
    let mut pos = 0;
    for range in ranges {
        let n = range.len().min(bytes.len() - pos);
        data[range.start..range.start + n].copy_from_slice(&bytes[pos..pos + n]);
        pos += n;
    }
}

async fn transfer(
    mut c: Call<'_>,
    writing: bool,
    fd: u32,
    ptr: u32,
    n: u32,
    out: u32,
) -> Result<i32> {
    let Some(mem) = memory(&mut c) else {
        return Ok(FAULT);
    };
    let data = mem.data(&c);
    let Some(ranges) = buffers(data, ptr, n) else {
        return Ok(FAULT);
    };
    let count: usize = ranges.iter().map(|r| r.len()).sum();
    let linux = match c.data().files.transfer_fd(fd, writing, count) {
        Ok(id) => id,
        Err(e) => return Ok(e),
    };
    let out = out as usize;
    if out > data.len() || data.len() - out < 4 {
        return Ok(FAULT);
    }
    let transferred = if count == 0 {
        0
    } else if writing {
        let mut bytes = Vec::with_capacity(count);
        for range in ranges {
            bytes.extend_from_slice(&data[range]);
        }
        protocol::write(&mut c.data_mut().socket, linux, &bytes).await?
    } else {
        // No memory borrow survives an await. The program is suspended and
        // has neither shared memory nor another task that could shrink RAM.
        let bytes = protocol::read(&mut c.data_mut().socket, linux, count).await?;
        scatter(mem.data_mut(&mut c), ranges, &bytes);
        bytes.len()
    };
    c.data_mut().files.advance(fd, writing, transferred)?;
    mem.data_mut(&mut c)[out..out + 4].copy_from_slice(&(transferred as u32).to_le_bytes());
    Ok(0)
}
