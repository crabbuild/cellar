// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Each parked Linux task owns a Wasmtime async call and its own Store.
//! A single blocking domain task polls exactly one call at a time.
use super::{host::Host, vsock::Bus};
use anyhow::{ensure, Context as _, Result};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
};
use tokio_util::sync::CancellationToken;
use wasm_encoder::{
    reencode::{Reencode, RoundtripReencoder},
    ExportKind, ExportSection, ImportSection, RawSection,
};
use wasmparser::{DataKind, Operator, Payload, TypeRef};
use wasmtime::{
    Caller, Config, Engine, Linker, MemoryType, Module, SharedMemory, Store, UpdateDeadline, Val,
    ValType,
};

pub(in crate::unkernel) const HASH: &str =
    "462be42ae29e3b0797dbb49fd55bf1a092d8b7f31c4dcd781c42038edd52d61b";

/// A compile-once, shareable unkernel image. Each boot allocates private RAM.
pub struct Image {
    engine: Engine,
    kernel: Module,
    initrd: Arc<[u8]>,
    template: Arc<super::disk::Template>,
    // Bytes adopts the verified Vec's allocation. Converting a large root
    // to Arc<[u8]> would briefly require a second copy of the entire disk.
    root: Option<(String, bytes::Bytes)>,
    initial: Vec<(usize, Vec<u8>)>,
    cache_hit: bool,
}

impl Image {
    /// Validate the upstream binary and compile it before accepting invocations.
    /// This is CPU-intensive synchronous host setup.
    pub fn compile(bytes: &[u8]) -> Result<Self> {
        Self::load(bytes, None)
    }

    /// Reuse Wasmtime's compiled native code across process restarts.
    /// Supply a dedicated, absolute, private directory controlled by the host.
    /// Cached code must be as trusted as the application executable.
    pub fn compile_cached(bytes: &[u8], directory: &std::path::Path) -> Result<Self> {
        Self::load(bytes, Some(directory))
    }

    /// Whether this image was loaded from Wasmtime's compiled module cache.
    pub fn cache_hit(&self) -> bool {
        self.cache_hit
    }

    fn load(bytes: &[u8], directory: Option<&std::path::Path>) -> Result<Self> {
        ensure!(
            hex::encode(Sha256::digest(bytes)) == HASH,
            "expected the pinned unkernel.wasm"
        );
        let mut config = Config::new();
        config
            .shared_memory(true)
            .wasm_threads(true)
            .epoch_interruption(true)
            .cranelift_opt_level(wasmtime::OptLevel::None);
        let cache = if let Some(path) = directory {
            ensure!(
                path.is_absolute(),
                "expected absolute Wasmtime cache directory"
            );
            let mut settings = wasmtime::CacheConfig::new();
            // The first compression runs on the launch path. Leave heavier
            // recompression to Wasmtime's background cache worker.
            settings
                .with_directory(path)
                .with_baseline_compression_level(1);
            Some(wasmtime::Cache::new(settings)?)
        } else {
            None
        };
        config.cache(cache.clone());
        let engine = Engine::new(&config)?;
        let mut initrd = None;
        let mut template = None;
        let mut initial = Vec::new();
        let mut module = wasm_encoder::Module::new();
        let mut exports = ExportSection::new();
        // Preserve the kernel's code and table verbatim. Share RAM within one
        // guest, initialize it only at boot and carry both mutable globals
        // between Stores, as in the original single-instance scheduler.
        for item in wasmparser::Parser::new(0).parse_all(bytes) {
            match item? {
                Payload::CustomSection(s) => {
                    if s.name() == "unkernel.datadisk" {
                        template = Some(Arc::new(super::disk::Template::parse(s.data())?));
                    }
                    if s.name() == "unkernel.initrd" {
                        initrd = Some(Arc::from(s.data()));
                    }
                }
                Payload::ImportSection(section) => {
                    let mut imports = ImportSection::new();
                    for imp in section.into_imports() {
                        let mut imp = imp?;
                        if let TypeRef::Memory(ref mut m) = imp.ty {
                            m.shared = true;
                        }
                        RoundtripReencoder.parse_import(&mut imports, imp)?;
                    }
                    module.section(&imports);
                }
                Payload::ExportSection(section) => {
                    RoundtripReencoder.parse_export_section(&mut exports, section)?;
                    exports.export("reg0", ExportKind::Global, 0);
                    exports.export("reg1", ExportKind::Global, 1);
                }
                Payload::StartSection { func, .. } => {
                    exports.export("initialize", ExportKind::Func, func);
                    module.section(&exports);
                }
                Payload::DataCountSection { .. } => {}
                Payload::DataSection(section) => {
                    for d in section {
                        let d = d?;
                        let DataKind::Active {
                            memory_index: 0,
                            offset_expr,
                        } = d.kind
                        else {
                            anyhow::bail!("unexpected kernel data")
                        };
                        let Operator::I32Const { value } =
                            offset_expr.get_operators_reader().read()?
                        else {
                            anyhow::bail!("nonconstant kernel offset")
                        };
                        initial.push((value as usize, d.data.to_vec()));
                    }
                }
                other => {
                    if let Some((id, r)) = other.as_section() {
                        module.section(&RawSection {
                            id,
                            data: &bytes[r.start as usize..r.end as usize],
                        });
                    }
                }
            }
        }
        let kernel = Module::from_binary(&engine, &module.finish())?;
        Ok(Self {
            engine,
            kernel,
            initrd: initrd.context("missing unkernel initramfs")?,
            root: None,
            template: template.context("missing kwdata template")?,
            initial,
            cache_hit: cache.is_some_and(|c| c.cache_hits() > 0),
        })
    }

    /// Attach a digest-checked read-only root before sharing this compiled image.
    /// Each boot gets a fresh writable overlay in its own guest RAM.
    pub fn with_distro(mut self, distro: super::Distro, bytes: Vec<u8>) -> Result<Self> {
        distro.verify(&bytes)?;
        let id = match distro {
            super::Distro::Alpine => "alpine",
            super::Distro::Debian => "debian",
        };
        self.root = Some((id.into(), bytes.into()));
        Ok(self)
    }

    /// Attach a trusted, prepared unkernel EROFS or ext4 kwroot disk.
    /// Supply an independently pinned lowercase SHA-256. The disk must include
    /// compatible userspace and init. This does not interpret container manifests.
    pub fn with_rootfs(mut self, bytes: Vec<u8>, sha256: &str) -> Result<Self> {
        super::block::verify_root(&bytes, sha256)?;
        self.root = Some((format!("kwroot:{sha256}"), bytes.into()));
        Ok(self)
    }

    pub(in crate::unkernel) fn root_id(&self) -> &str {
        self.root.as_ref().map_or("base", |(id, _)| id.as_str())
    }

    pub(super) fn interrupt(&self) {
        self.engine.increment_epoch();
    }

    pub(super) fn boot(
        &self,
        mib: u32,
        stop: CancellationToken,
        bus: Bus,
        boot: super::Boot,
    ) -> Result<()> {
        let memory = SharedMemory::new(&self.engine, MemoryType::shared(mib * 16, mib * 16)?)?;
        let mut host = Host::new(bus, stop.clone(), self.initrd.clone());
        host.disk = self.root.as_ref().map(|(_, disk)| disk.clone());
        host.port = boot.network.map(|net| net.attach()).transpose()?;
        host.data = boot.disk.map(|disk| super::disk::Data {
            disk,
            template: self.template.clone(),
        });
        host.initialize(&memory, &self.initial)?;
        let state = Arc::new(Mutex::new(State {
            host,
            regs: [0; 2],
            prev: 0,
            switch: None,
        }));
        let mut linker = Linker::<Shared>::new(&self.engine);
        let store = Store::new(&self.engine, state.clone());
        linker.define(&store, "env", "memory", memory.clone())?;
        linker.func_wrap_async(
            "unkernel",
            "wasm_switch_to",
            |mut c: Caller<'_, Shared>, (prev, next, new, dead): (i64, i64, i32, i32)| {
                Box::new(async move {
                    let globals = ["reg0", "reg1"]
                        .map(|name| c.get_export(name).unwrap().into_global().unwrap());
                    let regs = globals.map(|g| g.get(&mut c).unwrap_i64());
                    {
                        let mut s = c.data().lock().unwrap();
                        s.regs = regs;
                        s.switch = Some(Switch {
                            prev,
                            next,
                            new: new != 0,
                            dead: dead != 0,
                        });
                    }
                    // The scheduler only polls us again after Linux selects this task.
                    let mut parked = false;
                    std::future::poll_fn(|_| {
                        if std::mem::replace(&mut parked, true) {
                            Poll::Ready(())
                        } else {
                            Poll::Pending
                        }
                    })
                    .await;
                    let (regs, prev) = {
                        let s = c.data().lock().unwrap();
                        (s.regs, s.prev)
                    };
                    for (g, value) in globals.into_iter().zip(regs) {
                        g.set(&mut c, Val::I64(value))?;
                    }
                    Ok::<_, wasmtime::Error>(prev)
                })
            },
        )?;
        for imp in self.kernel.imports() {
            let name = imp.name();
            if name == "wasm_switch_to" || name == "memory" {
                continue;
            }
            let ty = imp.ty().unwrap_func().clone();
            let wide = matches!(ty.results().next(), Some(ValType::I64));
            let op = name.to_owned();
            let memory = memory.clone();
            linker.func_new(imp.module(), name, ty, move |c, args, result| {
                let n = c
                    .data()
                    .lock()
                    .unwrap()
                    .host
                    .call(&op, &memory, args)
                    .map_err(|e| wasmtime::format_err!("{op}: {e:#}"))?;
                if !result.is_empty() {
                    result[0] = if wide {
                        Val::I64(n as i64)
                    } else {
                        Val::I32(n)
                    };
                }
                Ok(())
            })?;
        }
        let pre = linker.instantiate_pre(&self.kernel)?;
        let mut tasks = HashMap::new();
        let mut cx = Context::from_waker(Waker::noop());
        let mut current = task(
            &pre,
            state.clone(),
            None,
            boot.restore.map(|saved| (memory, saved)),
        );
        while !stop.is_cancelled() {
            if let Poll::Ready(result) = current.as_mut().poll(&mut cx) {
                result?;
                anyhow::bail!("kernel task returned");
            }
            let switch = {
                let mut s = state.lock().unwrap();
                let sw = s.switch.take().context("unexpected kernel suspension")?;
                s.prev = sw.prev;
                sw
            };
            if !switch.dead {
                tasks.insert(switch.prev, current);
            }
            ensure!(tasks.len() < 512, "guest task limit");
            current = if switch.new {
                tasks.remove(&switch.next);
                task(&pre, state.clone(), Some((switch.prev, switch.next)), None)
            } else {
                tasks.remove(&switch.next).context("unknown Linux task")?
            };
        }
        Ok(())
    }
}

struct Switch {
    prev: i64,
    next: i64,
    new: bool,
    dead: bool,
}

struct State {
    host: Host,
    regs: [i64; 2],
    prev: i64,
    switch: Option<Switch>,
}

type Shared = Arc<Mutex<State>>;

fn task(
    pre: &wasmtime::InstancePre<Shared>,
    state: Shared,
    fork: Option<(i64, i64)>,
    restore: Option<(SharedMemory, Arc<super::Checkpoint>)>,
) -> Pin<Box<dyn Future<Output = Result<()>> + '_>> {
    Box::pin(async move {
        let mut store = Store::new(pre.module().engine(), state.clone());
        store.set_epoch_deadline(1);
        store.epoch_deadline_callback(|c| {
            Ok(if c.data().lock().unwrap().host.stop.is_cancelled() {
                UpdateDeadline::Interrupt
            } else {
                UpdateDeadline::Continue(1)
            })
        });
        let linux = pre.instantiate_async(&mut store).await?;
        if let Some(params) = fork {
            let regs = state.lock().unwrap().regs;
            for (name, value) in ["reg0", "reg1"].into_iter().zip(regs) {
                linux
                    .get_global(&mut store, name)
                    .context("missing register")?
                    .set(&mut store, Val::I64(value))?;
            }
            linux
                .get_typed_func::<(i64, i64), ()>(&mut store, "ret_from_fork")?
                .call_async(&mut store, params)
                .await?;
        } else {
            let irq = linux
                .get_global(&mut store, "wasm_host_irqs")
                .context("missing IRQ address")?
                .get(&mut store);
            state.lock().unwrap().host.irq = irq.unwrap_i64() as usize;
            linux
                .get_typed_func::<(), ()>(&mut store, "initialize")?
                .call_async(&mut store, ())
                .await?;
            let entry = if let Some((memory, saved)) = restore {
                let initialized = match linux
                    .get_global(&mut store, "_end")
                    .map(|g| g.get(&mut store))
                {
                    Some(Val::I64(end)) => end as usize,
                    Some(Val::I32(end)) => end as usize,
                    _ => memory.data_size(),
                };
                state
                    .lock()
                    .unwrap()
                    .host
                    .restore(&memory, &saved, initialized)?;
                "kw_resume"
            } else {
                "_start"
            };
            linux
                .get_typed_func::<(), ()>(&mut store, entry)?
                .call_async(&mut store, ())
                .await?;
        }
        Ok(())
    })
}
