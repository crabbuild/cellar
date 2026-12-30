// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! An opt-in compute profile. A fresh Linux command owns all the instances,
//! shared RAM, fuel slices and pending starts. Dropping the command drops all
//! fibers. No host worker can outlive the guest or block on an atomic wait.
use anyhow::{ensure, Context as _, Result};
use cellule::asyncrt;
use futures_util::{stream::FuturesUnordered, StreamExt as _};
use std::sync::{Arc, Mutex};
use wasmtime::{
    Caller, Config, Engine, InstancePre, Linker, MemoryType, Module, SharedMemory, Store,
    StoreLimits, StoreLimitsBuilder, ValType,
};

const MAX_TASKS: u32 = 4;
const FUEL: u64 = 50_000_000 / MAX_TASKS as u64;
const AGAIN: i32 = -6;

#[derive(Clone)]
pub(super) struct Program {
    module: Module,
    memory: MemoryType,
}

struct Starts {
    next: u32,
    sender: tokio::sync::mpsc::Sender<(u32, u32)>,
}

struct Task {
    starts: Arc<Mutex<Starts>>,
    exit: Option<u32>,
    limits: StoreLimits,
}

impl Task {
    fn new(starts: &Arc<Mutex<Starts>>) -> Self {
        Self {
            starts: starts.clone(),
            exit: None,
            limits: StoreLimitsBuilder::new()
                .instances(1)
                .tables(1)
                .table_elements(8192)
                .memories(1)
                .build(),
        }
    }
}

fn linker(engine: &Engine, memory: SharedMemory, task: &Store<Task>) -> Result<Linker<Task>> {
    let mut linker = Linker::new(engine);
    linker.define(task, "env", "memory", memory)?;
    linker.func_wrap("wasi", "thread-spawn", |c: Caller<'_, Task>, arg: u32| {
        let mut queue = c.data().starts.lock().unwrap();
        let id = queue.next;
        if id >= MAX_TASKS || queue.sender.try_send((id, arg)).is_err() {
            return AGAIN;
        }
        queue.next += 1;
        id as i32
    })?;
    linker.func_wrap(
        "wasi_snapshot_preview1",
        "proc_exit",
        |mut c: Caller<'_, Task>, status: u32| -> wasmtime::Result<()> {
            c.data_mut().exit = Some(status & 255);
            Err(wasmtime::format_err!("WASI proc_exit"))
        },
    )?;
    Ok(linker)
}

impl Program {
    pub(super) fn compile(bytes: &[u8]) -> Result<Self> {
        let engine = Engine::new(
            Config::new()
                .consume_fuel(true)
                .parallel_compilation(false)
                .wasm_memory64(false)
                .wasm_multi_memory(false)
                .wasm_threads(true)
                .shared_memory(true),
        )?;
        let module = Module::from_binary(&engine, bytes)?;
        for item in wasmparser::Parser::new(0).parse_all(bytes) {
            use wasmparser::{DataKind, Operator, Payload};
            match item? {
                Payload::StartSection { .. } => anyhow::bail!("unexpected WASI start section"),
                Payload::DataSection(data) => {
                    for segment in data {
                        ensure!(
                            matches!(segment?.kind, DataKind::Passive),
                            "shared RAM requires passive data"
                        );
                    }
                }
                Payload::CodeSectionEntry(body) => {
                    for op in body.get_operators_reader()? {
                        ensure!(
                            !matches!(
                                op?,
                                Operator::MemoryAtomicWait32 { .. }
                                    | Operator::MemoryAtomicWait64 { .. }
                            ),
                            "blocking atomic wait in cooperative command"
                        );
                    }
                }
                _ => {}
            }
        }
        let memory = module
            .imports()
            .find(|imp| imp.module() == "env" && imp.name() == "memory")
            .and_then(|imp| imp.ty().memory().cloned())
            .context("expected imported env.memory")?;
        ensure!(
            memory.is_shared() && memory.maximum().is_some_and(|n| n <= 64),
            "expected at most 4 MiB of shared RAM"
        );
        for (name, arity) in [("_start", 0), ("wasi_thread_start", 2)] {
            let ty = module
                .get_export(name)
                .and_then(|e| e.func().cloned())
                .context("missing WASI thread export")?;
            ensure!(
                ty.params().len() == arity
                    && ty.params().all(|p| matches!(p, ValType::I32))
                    && ty.results().len() == 0,
                "invalid WASI thread export"
            );
        }
        let program = Self { module, memory };
        // Check all imports, including signatures, before issuing a guest job.
        program.prepare()?;
        Ok(program)
    }

    fn prepare(&self) -> Result<Run> {
        let engine = self.module.engine();
        let (sender, receiver) = tokio::sync::mpsc::channel(MAX_TASKS as usize);
        let starts = Arc::new(Mutex::new(Starts { next: 1, sender }));
        let store = Store::new(engine, Task::new(&starts));
        let memory = SharedMemory::new(engine, self.memory.clone())?;
        let pre = linker(engine, memory, &store)?.instantiate_pre(&self.module)?;
        Ok(Run {
            starts,
            receiver,
            pre,
        })
    }

    pub(super) async fn run(&self) -> Result<u32> {
        let Run {
            starts,
            mut receiver,
            pre,
        } = self.prepare()?;
        let mut tasks = FuturesUnordered::new();
        tasks.push(execute(&pre, Task::new(&starts), None));
        loop {
            asyncrt::select_biased! {
                "admit queued thread starts before polling the next fuel slice";
                entry = receiver.recv() => {
                    let args = entry.context("thread start queue closed")?;
                    tasks.push(execute(&pre, Task::new(&starts), Some(args)));
                },
                result = tasks.next() => {
                    if let Some(code) = result.context("WASI main task lost")?? {
                        return Ok(code);
                    }
                },
            }
        }
    }
}

struct Run {
    starts: Arc<Mutex<Starts>>,
    receiver: tokio::sync::mpsc::Receiver<(u32, u32)>,
    pre: InstancePre<Task>,
}

async fn execute(
    pre: &InstancePre<Task>,
    task: Task,
    args: Option<(u32, u32)>,
) -> Result<Option<u32>> {
    let mut store = Store::new(pre.module().engine(), task);
    store.limiter(|s| &mut s.limits);
    store.set_fuel(FUEL)?;
    store.fuel_async_yield_interval(Some(10_000))?;
    let instance = pre.instantiate_async(&mut store).await?;
    let result = if let Some(params) = args {
        instance
            .get_typed_func::<(u32, u32), ()>(&mut store, "wasi_thread_start")?
            .call_async(&mut store, params)
            .await
    } else {
        instance
            .get_typed_func::<(), ()>(&mut store, "_start")?
            .call_async(&mut store, ())
            .await
    };
    if let Some(code) = store.data().exit {
        return Ok(Some(code));
    }
    result
        .map_err(anyhow::Error::from)
        .context("threaded WASI command trapped")?;
    Ok(args.is_none().then_some(0))
}
