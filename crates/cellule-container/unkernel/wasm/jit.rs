// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Optional guest instruction translation in the pinned single-CPU kernel.
//! kwemu supplies a small Wasm function. The VM keeps the compiled module
//! until slot release or eviction. Each task binds it in its own Store on demand.
//! See upstream src/emu/jitcore.zig at 8c60aa6.
use super::{
    host,
    jit_cache::{Cache, Unbound},
    jit_dispatch::{self, BlockArgs, END, FIRST},
    jit_region::{self, Region},
    kernel::Shared,
};
use anyhow::{ensure, Context as _, Result};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering::Relaxed},
        Arc, Mutex, Weak,
    },
};
use wasmparser::Payload;
use wasmtime::{
    Caller, Engine, Extern, ExternType, Func, Instance, InstancePre, Linker, Module, ModuleExport,
    Ref, SharedMemory, Table,
};

const BLOCK_BYTES: usize = 32 * 1024;
const VM_BYTES: u32 = 2 * 1024 * 1024;

// A growing region can be replaced on the next exit. Spend less time
// optimizing those intermediate versions and more on full dispatch tables.
// Even full regions must switch to quick compilation to bound stalls.
// Give independent loops and stable 32-entry dispatch tables more
// optimization time than a growing region that can be replaced immediately.
const FAST_BLOCK_BYTES: usize = 16 * 1024;
const FAST_GROWING_REGION_BYTES: usize = 3 * 1024;
const FAST_FULL_REGION_BYTES: usize = 24 * 1024;

// Wasmtime keeps compiled code alive in instantiated Stores. Count the
// entire compilation image, including metadata, before instantiation.
const VM_NATIVE_BYTES: u32 = 16 * 1024 * 1024;

// AArch64 Linux images can consume two 64 KiB pages for a tiny block.
// Keep some room for a burst of installs while a task pins its bindings.
// This is opportunistic: a used image can still consume the full budget.
const NATIVE_HEADROOM: usize = 2 * 1024 * 1024;

// Code is shared, but every binding allocates Store-local instance state.
// An instance can outlive its slot. Hold its permit until Store teardown.
const VM_REBINDINGS: usize = 1024;

// Available, wasm32, shared memory and fixed-width SIMD. No host-specific
// floating-point assumptions. Opt into the restricted table and tail calls
// together: a single task owns both ends of each chain.
const CAPS: i32 = 1 | 2 | 8 | 32;
const CHAIN_CAPS: i32 = 16 | 128 | 512;

/// Image-wide counts of transient guest instruction blocks.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GuestJitStats {
    /// Successfully installed blocks, including later replacements.
    pub installed: u64,
    /// Installs that reused live native code in this VM without compilation.
    pub reused: u64,
    /// Additional installs using the optional image cache, with a full VM charge.
    pub cache_hits: u64,
    /// Native image bytes retained by the optional cache at sampling time.
    pub cache_bytes: u64,
    /// Existing translations reused by another warmed task in the VM.
    pub rebound: u64,
    /// Interpreter fallbacks because the live task binding cap was reached.
    pub binding_limit: u64,
    /// Installed blocks containing an indirect tail call to the next block.
    /// Counts translations, not how often the guest takes the branch.
    pub chained: u64,
    /// Per-task private dispatch tables allocated since image creation.
    pub dispatch_tables: u64,
    /// Inactive translations retired to admit new code under native image pressure.
    pub evicted: u64,
    /// Compile requests refused after spending the VM budget.
    pub exhausted: u64,
    /// Invalid or unsupported requests sent back to the interpreter.
    pub rejected: u64,
    /// Wasm source bytes admitted for compilation, excluding the kernel.
    pub source_bytes: u64,
    /// Cumulative compiled image bytes charged before instantiation.
    pub native_bytes: u64,
    /// Largest simultaneous compiled image charge in any single VM.
    pub peak_vm_bytes: u64,
    /// Monotonic time spent compiling and installing blocks, including failures.
    pub compile_ns: u64,
    /// Installs that requested a higher hotness threshold from kwemu.
    pub backoffs: u64,
}

#[derive(Default)]
pub(super) struct Settings {
    limit: u32,
    pub(super) chaining: bool,
    block_compiler: Option<Engine>,
    region_compiler: Option<Engine>,
    installed: AtomicU64,
    reused: AtomicU64,
    cache: Option<Cache>,
    cache_hits: AtomicU64,
    rebound: AtomicU64,
    binding_limit: AtomicU64,
    chained: AtomicU64,
    dispatch_tables: AtomicU64,
    evicted: AtomicU64,
    exhausted: AtomicU64,
    rejected: AtomicU64,
    source_bytes: AtomicU64,
    native_bytes: AtomicU64,
    peak_vm_bytes: AtomicU64,
    compile_ns: AtomicU64,
    backoffs: AtomicU64,
}

impl Settings {
    pub(super) fn new(limit: u32) -> Result<Self> {
        ensure!(
            (1..=512).contains(&limit),
            "guest JIT requires 1–512 blocks"
        );
        Ok(Self {
            limit,
            ..Self::default()
        })
    }

    pub(super) fn enable_cache(&mut self, bytes: usize) -> Result<()> {
        ensure!(
            (1..=VM_NATIVE_BYTES as usize).contains(&bytes),
            "expected 1 byte to 16 MiB of guest code cache"
        );
        self.cache = Some(Cache::new(bytes));
        Ok(())
    }

    pub(super) fn configure_compiler(&mut self, engine: &Engine, fast: bool) -> Result<()> {
        // After host setup the scoped kernel pool is gone. Compiling on a
        // parallel engine here could dispatch guest work to global workers.
        // Keep the original engine for execution and its interruption policy.
        let mut config = engine.config().clone();
        config.cache(None).parallel_compilation(false);
        let optimized = if engine.get_parallel_compilation() && !fast {
            Some(Engine::new(&config)?)
        } else {
            None
        };
        config.cranelift_opt_level(wasmtime::OptLevel::None);
        let quick = Engine::new(&config)?;
        // After all guests retire, an owner may regain exclusive access
        // and select a different optimization policy for the next boot.
        if let Some(cache) = &mut self.cache {
            cache.clear();
        }
        if fast {
            self.block_compiler = Some(quick);
            self.region_compiler = None;
        } else {
            self.block_compiler = optimized;
            self.region_compiler = Some(quick);
        }
        Ok(())
    }

    fn compiler<'a>(
        &'a self,
        engine: &'a Engine,
        bytes: usize,
        region: Region,
        remaining: u32,
    ) -> &'a Engine {
        let cutoff = match region {
            Region::Growing => FAST_GROWING_REGION_BYTES,
            // Give the first hot loops more optimization time. After the VM
            // spends a quarter of its source budget, later full regions have
            // less time to amortize a long compile. A retained image can
            // outlive this VM, so keep its policy independent of the caller.
            Region::Full if remaining >= VM_BYTES * 3 / 4 || self.cache.is_some() => {
                FAST_FULL_REGION_BYTES
            }
            Region::Full | Region::Other => FAST_BLOCK_BYTES,
        };
        if bytes >= cutoff {
            if let Some(quick) = &self.region_compiler {
                return quick;
            }
        }
        self.block_compiler.as_ref().unwrap_or(engine)
    }

    fn transient_module(&self, engine: &Engine, wasm: &mut [u8], remaining: u32) -> Result<Module> {
        // precompile_module bypasses the cache even on the kernel engine.
        let region = jit_region::simplify(wasm)?;
        let compiler = self.compiler(engine, wasm.len(), region, remaining);
        let compiled = compiler.precompile_module(wasm)?;
        #[cfg(all(target_os = "linux", target_arch = "aarch64"))]
        if let Some(file) = super::memfd::sparse_code(&compiled) {
            // SAFETY: sparse_code verified every byte against this engine-
            // compatible compiler's output after sealing against all writes
            // and size changes. Wasmtime owns the immutable mapping.
            if let Ok(module) = unsafe { Module::deserialize_open_file(engine, file) } {
                return Ok(module);
            }
            // A host may permit anonymous JIT memory but deny executable files.
        }
        // SAFETY: Only the exact, unmodified output of this Wasmtime build's
        // precompile_module reaches deserialize. It stays in host memory.
        // Wasmtime checks compatibility with the executing engine on load.
        Ok(unsafe { Module::deserialize(engine, &compiled)? })
    }

    pub(super) fn stats(&self) -> GuestJitStats {
        GuestJitStats {
            installed: self.installed.load(Relaxed),
            reused: self.reused.load(Relaxed),
            cache_hits: self.cache_hits.load(Relaxed),
            cache_bytes: self
                .cache
                .as_ref()
                .map_or(0, |cache| cache.retained() as u64),
            rebound: self.rebound.load(Relaxed),
            binding_limit: self.binding_limit.load(Relaxed),
            chained: self.chained.load(Relaxed),
            dispatch_tables: self.dispatch_tables.load(Relaxed),
            evicted: self.evicted.load(Relaxed),
            exhausted: self.exhausted.load(Relaxed),
            rejected: self.rejected.load(Relaxed),
            source_bytes: self.source_bytes.load(Relaxed),
            native_bytes: self.native_bytes.load(Relaxed),
            peak_vm_bytes: self.peak_vm_bytes.load(Relaxed),
            compile_ns: self.compile_ns.load(Relaxed),
            backoffs: self.backoffs.load(Relaxed),
        }
    }
}

// Shared by all Linux tasks within one VM. This JIT is only linked to
// a single scheduler. It never operates on a dirty-tracked guest.
pub(super) struct Machine {
    settings: Arc<Settings>,
    remaining: AtomicU32,
    bytes: AtomicU32,
    native: Arc<AtomicU32>,
    retry_bytes: AtomicUsize,
    probe_bytes: AtomicU32,
    cached_source_bytes: AtomicU32,
    compile_ns: AtomicU64,
    changes: AtomicU64,
    dispatch: Mutex<Dispatch>,
    // The key covers the whole guest request before lowering. The engine,
    // chaining policy and shared memory are fixed for this VM. Never pin
    // code, retain guest source or share a binding across VM boundaries.
    compiled: Mutex<HashMap<[u8; 32], Weak<Compiled>>>,
    bindings: Arc<tokio::sync::Semaphore>,
}

// The VM slot and every Store that started instantiating this code share
// one charge. Replacing the slot cannot reclaim a still-bound module.
struct NativeCharge {
    total: Arc<AtomicU32>,
    bytes: u32,
}

impl Drop for NativeCharge {
    fn drop(&mut self) {
        self.total.fetch_sub(self.bytes, Relaxed);
    }
}

struct Dispatch {
    live: Box<[Option<Arc<Translation>>]>,
    // Every removal invalidates one previous installation. Both the log
    // and the weak index are bounded by the VM's 512 nonrefundable attempts.
    invalidated: Vec<u32>,
}

// Reinstalling the same code creates a new slot identity. Parked tasks
// must still discard their old instances, including private depth globals.
struct Translation {
    bind_count: AtomicU64,
    image: Arc<Compiled>,
}

struct Compiled {
    chained: bool,
    code: Code,
    entry: ModuleExport,
    _charge: NativeCharge,
}

// Resolve the common RAM-only imports once for the lifetime of this slot.
// A private table, unlike shared memory, belongs to a specific task's Store.
enum Code {
    Memory(InstancePre<Shared>),
    WithTable(Module),
}

// Func handles cannot cross Stores. Each entry holds the original stub
// and the index of the installed translation in this Store's retained list.
#[derive(Default)]
pub(super) struct Slots {
    entries: HashMap<u32, (Func, usize)>,
    retained: Vec<Arc<Translation>>,
    bindings: Option<tokio::sync::OwnedSemaphorePermit>,
    kernel: Option<Table>,
    links: Option<Table>,
    observed: u64,
}

fn table(caller: &mut Caller<'_, Shared>) -> wasmtime::Result<Table> {
    // Each task has exactly one kernel instance. A handle must never
    // cross to the next task, even when both bind the same translation.
    if let Some(table) = caller.data().slots.kernel {
        return Ok(table);
    }
    let table = caller
        .get_export("__indirect_function_table")
        .and_then(Extern::into_table)
        .ok_or_else(|| wasmtime::format_err!("missing kwemu function table"))?;
    caller.data_mut().slots.kernel = Some(table);
    Ok(table)
}

impl Machine {
    fn new(settings: Arc<Settings>) -> Self {
        Self {
            remaining: AtomicU32::new(settings.limit),
            bytes: AtomicU32::new(VM_BYTES),
            native: Arc::default(),
            retry_bytes: AtomicUsize::new(0),
            probe_bytes: AtomicU32::new(VM_BYTES),
            cached_source_bytes: AtomicU32::new(0),
            compile_ns: AtomicU64::new(0),
            changes: AtomicU64::new(0),
            settings,
            dispatch: Mutex::new(Dispatch {
                live: (FIRST..END).map(|_| None).collect(),
                invalidated: Vec::new(),
            }),
            compiled: Mutex::default(),
            bindings: Arc::new(tokio::sync::Semaphore::new(VM_REBINDINGS)),
        }
    }

    fn waiting_for_space(&self) -> bool {
        let available = VM_NATIVE_BYTES - self.native.load(Relaxed);
        self.retry_bytes.load(Relaxed) > available as usize
    }

    // After a refused image we can still bind a live translation. Bound
    // these extra lookups independently so repeated misses cannot trigger
    // unbounded guest reads or hashing, or consume the next compile attempt.
    fn probe(&self, len: usize) -> bool {
        self.remaining.load(Relaxed) > 0
            && self.bytes.load(Relaxed) >= len as u32
            && self
                .probe_bytes
                // Include a minimum cost for scanning slots on a cache miss.
                .fetch_update(Relaxed, Relaxed, |n| n.checked_sub(len.max(1024) as u32))
                .is_ok()
    }

    fn admit(&self, len: usize, reused: bool) -> bool {
        if (!reused && self.waiting_for_space())
            || self
                .remaining
                .fetch_update(Relaxed, Relaxed, |n| n.checked_sub(1))
                .is_err()
            || self
                .bytes
                .fetch_update(Relaxed, Relaxed, |n| n.checked_sub(len as u32))
                .is_err()
        {
            self.settings.exhausted.fetch_add(1, Relaxed);
            return false;
        }
        self.settings.source_bytes.fetch_add(len as u64, Relaxed);
        true
    }

    // Only this VM's single guest scheduler can bind or install. A Store
    // retains its translation until teardown, including after invalidation.
    // Only evict a unique, unbound image. Its kernel table entries are
    // already interpreter stubs, so no parked Store needs an invalidation.
    // Never evict a partial set if it would still leave too little space.
    fn make_room(&self, size: usize) {
        let available = (VM_NATIVE_BYTES - self.native.load(Relaxed)) as usize;
        if size > VM_NATIVE_BYTES as usize || size + NATIVE_HEADROOM <= available {
            return;
        }
        let speculative = size <= available;
        if speculative && size > NATIVE_HEADROOM {
            return;
        }
        let mut dispatch = self.dispatch.lock().unwrap();
        let mut candidates = Vec::new();
        for (index, slot) in dispatch.live.iter().enumerate() {
            if let Some(code) = slot
                .as_ref()
                .filter(|code| Arc::strong_count(code) == 1 && Arc::strong_count(&code.image) == 1)
            {
                let binds = code.bind_count.load(Relaxed);
                // One bind belongs to the installing task itself. Retain
                // anything another task has used until space is required.
                if speculative && binds > 1 {
                    continue;
                }
                candidates.push((binds, index, code.image._charge.bytes));
            }
        }
        // Prefer code used by few tasks. Recency alone can discard a hot
        // file loop while a different command is running between reads.
        candidates.sort_unstable();
        let mut needed = if speculative {
            size + NATIVE_HEADROOM - available
        } else {
            size - available
        };
        let Some(last) = candidates.iter().position(|&(_, _, bytes)| {
            needed = needed.saturating_sub(bytes as usize);
            needed == 0
        }) else {
            return;
        };
        let retired: Vec<_> = candidates[..=last]
            .iter()
            .filter_map(|&(_, index, _)| dispatch.live[index].take())
            .collect();
        drop(dispatch);
        self.settings
            .evicted
            .fetch_add(retired.len() as u64, Relaxed);
        drop(retired);
    }

    fn charge(&self, size: usize) -> Option<NativeCharge> {
        self.make_room(size);
        let charged = self.native.fetch_update(Relaxed, Relaxed, |total| {
            total
                .checked_add(u32::try_from(size).ok()?)
                .filter(|n| *n <= VM_NATIVE_BYTES)
        });
        let Ok(before) = charged else {
            // Only the single guest scheduler can install code. A Store
            // dropping the last reference can make room between requests.
            self.retry_bytes.store(size, Relaxed);
            self.settings.exhausted.fetch_add(1, Relaxed);
            return None;
        };
        self.retry_bytes.store(0, Relaxed);
        self.settings.native_bytes.fetch_add(size as u64, Relaxed);
        self.settings
            .peak_vm_bytes
            .fetch_max(u64::from(before) + size as u64, Relaxed);
        Some(NativeCharge {
            total: self.native.clone(),
            bytes: size as u32,
        })
    }

    // The pinned kwemu ABI accepts 1 for normal cost and 2 to double
    // the execution count required before translating newly decoded blocks.
    // Apply the first translation's cost before a burst of short-lived
    // tasks can bind cold blocks. The cumulative average lets later cheap
    // translations restore the normal threshold.
    fn feedback(&self) -> i32 {
        let bytes = u64::from(VM_BYTES - self.bytes.load(Relaxed));
        let pressure = self.native.load(Relaxed) >= VM_NATIVE_BYTES * 3 / 4;
        if !pressure && bytes == 0 {
            return 0;
        }
        // A fast cache hit says nothing about the cost of compiling the
        // next cold block. Exclude its source from the average, starting
        // conservatively until we have a sample. Keep charging every hit.
        let cold = bytes - u64::from(self.cached_source_bytes.load(Relaxed));
        // 200 ns per source byte is about 205 us per KiB.
        if pressure || cold == 0 || self.compile_ns.load(Relaxed) > cold * 200 {
            self.settings.backoffs.fetch_add(1, Relaxed);
            2
        } else {
            1
        }
    }

    fn replace(&self, index: u32, image: Option<Arc<Translation>>) {
        // Release a replaced image outside the lock. A task that bound
        // it still owns a reference even after the slot is reused.
        let old = {
            let mut dispatch = self.dispatch.lock().unwrap();
            let old = std::mem::replace(&mut dispatch.live[(index - FIRST) as usize], image);
            if old.is_some() {
                dispatch.invalidated.push(index);
                self.changes
                    .store(dispatch.invalidated.len() as u64, Relaxed);
            }
            old
        };
        drop(old);
    }

    // A task can be parked while another frees or replaces a slot.
    // Revert stale entries to kwemu's interpreter stubs before it runs.
    pub(super) fn refresh(&self, c: &mut Caller<'_, Shared>) -> wasmtime::Result<()> {
        let changes = self.changes.load(Relaxed);
        if c.data().slots.observed == changes {
            return Ok(());
        }
        let mut stale = Vec::new();
        {
            let slots = &mut c.data_mut().slots;
            let dispatch = self.dispatch.lock().unwrap();
            let pending = &dispatch.invalidated[slots.observed as usize..];
            let current = |index, bound: usize| {
                dispatch.live[(index - FIRST) as usize]
                    .as_ref()
                    .is_some_and(|image| Arc::ptr_eq(image, &slots.retained[bound]))
            };
            // A long-parked task may have fewer entries than changes.
            if pending.len() < slots.entries.len() {
                for &index in pending {
                    if let Some(&(func, bound)) = slots.entries.get(&index) {
                        if !current(index, bound) {
                            slots.entries.remove(&index);
                            stale.push((index, func));
                        }
                    }
                }
            } else {
                slots.entries.retain(|&index, &mut (func, bound)| {
                    let keep = current(index, bound);
                    if !keep {
                        stale.push((index, func));
                    }
                    keep
                });
            }
        }
        if !stale.is_empty() {
            let table = table(c)?;
            let links = c.data().slots.links;
            for (index, stub) in stale {
                jit_dispatch::publish(&mut *c, table, links, index, stub)?;
            }
        }
        c.data_mut().slots.observed = changes;
        Ok(())
    }

    fn release(&self, c: &mut Caller<'_, Shared>, index: u32) -> wasmtime::Result<()> {
        if (FIRST..END).contains(&index) {
            self.replace(index, None);
            if let Some((stub, _)) = c.data_mut().slots.entries.remove(&index) {
                let kernel = table(c)?;
                let links = c.data().slots.links;
                jit_dispatch::publish(&mut *c, kernel, links, index, stub)?;
            }
        }
        Ok(())
    }
}

// Reject side effects at instantiation and resource definitions before
// asking Cranelift to compile. A linked block additionally receives the
// task's private call table. No tables, segments or initializers of its own.
fn validate(bytes: &[u8]) -> Result<bool> {
    let mut linked = false;
    for section in wasmparser::Parser::new(0).parse_all(bytes) {
        match section? {
            Payload::Version {
                encoding: wasmparser::Encoding::Module,
                ..
            }
            | Payload::CodeSectionEntry(_)
            | Payload::End(_) => {}
            Payload::TypeSection(s) if s.count() <= 8 => {}
            Payload::ImportSection(s) if (1..=2).contains(&s.count()) => {
                let mut imports = s.into_imports();
                let memory = imports.next().context("missing guest RAM")??;
                ensure!(
                    memory.module == "env"
                        && memory.name == "memory"
                        && matches!(memory.ty,wasmparser::TypeRef::Memory(m) if m.shared && !m.memory64),
                    "unexpected guest memory import"
                );
                if let Some(import) = imports.next() {
                    let table = import?;
                    ensure!(
                        table.module == "env"
                            && table.name == "table"
                            && matches!(table.ty,wasmparser::TypeRef::Table(t) if
                            t.element_type == wasmparser::RefType::FUNCREF && !t.table64 && !t.shared && t.initial==0 && t.maximum.is_none()),
                        "unexpected guest table import"
                    );
                    linked = true;
                }
                ensure!(imports.next().is_none(), "unexpected guest imports");
            }
            // A region can include local cluster helpers. Without tail calls
            // kwemu uses a private i32 global to count their nesting depth.
            Payload::FunctionSection(s) if (1..=128).contains(&s.count()) => {}
            Payload::GlobalSection(s) if s.count() == 1 => {
                let g = s.into_iter().next().context("missing depth global")??;
                ensure!(
                    g.ty.content_type == wasmparser::ValType::I32 && g.ty.mutable && !g.ty.shared,
                    "unexpected guest block global"
                );
                let mut init = g.init_expr.get_operators_reader();
                ensure!(
                    matches!(init.read()?, wasmparser::Operator::I32Const { value: 0 })
                        && matches!(init.read()?, wasmparser::Operator::End)
                        && init.eof(),
                    "unexpected guest block initializer"
                );
            }
            Payload::ExportSection(s) if s.count() == 1 => {}
            Payload::CodeSectionStart { count: 1..=128, .. } => {}
            _ => anyhow::bail!("unexpected guest block section"),
        }
    }
    Ok(linked)
}

async fn install(
    c: &mut Caller<'_, Shared>,
    ram: &SharedMemory,
    vm: &Machine,
    ptr: usize,
    len: usize,
    index: u32,
    probing: bool,
) -> Result<bool> {
    let bytes = host::read(ram, ptr, len)?;
    let key: [u8; 32] = Sha256::digest(&bytes).into();
    let cached = vm
        .compiled
        .lock()
        .unwrap()
        .get(&key)
        .and_then(Weak::upgrade);
    let reused = cached.is_some();
    if probing {
        if !reused {
            // A Store may have released its last binding while the slot
            // still kept the image alive. Retry only on a bounded probe.
            vm.make_room(vm.retry_bytes.load(Relaxed));
        }
        if !vm.admit(len, reused) {
            return Ok(false);
        }
    }
    let mut cache_hit = false;
    let image = match cached {
        Some(image) => image,
        None => {
            // Cache hits bypass compilation only. Admission, VM accounting,
            // checking RAM imports and fresh Store bindings still apply.
            let code = match vm.settings.cache.as_ref().and_then(|cache| cache.get(&key)) {
                Some(code) => {
                    cache_hit = true;
                    code
                }
                None => compile(c.engine(), vm, bytes)?,
            };
            let Some(image) = prepare(c, ram, vm, code)? else {
                return Ok(false);
            };
            Arc::new(image)
        }
    };
    let translation = Arc::new(Translation {
        bind_count: AtomicU64::new(0),
        image,
    });
    bind(c, ram, vm, index, &translation).await?;
    if reused {
        vm.settings.reused.fetch_add(1, Relaxed);
    } else {
        if cache_hit {
            vm.cached_source_bytes.fetch_add(len as u32, Relaxed);
            vm.settings.cache_hits.fetch_add(1, Relaxed);
        } else if let Some(cache) = &vm.settings.cache {
            // Publish only after the first successful typed binding.
            let (module, linked) = match &translation.image.code {
                Code::Memory(pre) => (pre.module(), false),
                Code::WithTable(module) => (module, true),
            };
            cache.insert(
                key,
                Unbound {
                    module: module.clone(),
                    linked,
                    chained: translation.image.chained,
                },
            );
        }
        vm.compiled
            .lock()
            .unwrap()
            .insert(key, Arc::downgrade(&translation.image));
    }
    if translation.image.chained {
        vm.settings.chained.fetch_add(1, Relaxed);
    }
    vm.replace(index, Some(translation));
    Ok(true)
}

fn compile(engine: &Engine, vm: &Machine, bytes: Vec<u8>) -> Result<Unbound> {
    let linked = validate(&bytes)?;
    let (mut bytes, chained) = if linked {
        ensure!(vm.settings.chaining, "guest chaining is disabled");
        jit_dispatch::lower(&bytes)?
    } else {
        (bytes, false)
    };
    let module = vm
        .settings
        .transient_module(engine, &mut bytes, vm.bytes.load(Relaxed))?;
    Ok(Unbound {
        module,
        linked,
        chained,
    })
}

fn prepare(
    c: &Caller<'_, Shared>,
    ram: &SharedMemory,
    vm: &Machine,
    code: Unbound,
) -> Result<Option<Compiled>> {
    let size = code.bytes();
    let Unbound {
        module,
        linked,
        chained,
    } = code;
    let mut imports = module.imports();
    let import = imports.next().context("missing guest RAM")?;
    ensure!(
        import.module() == "env"
            && import.name() == "memory"
            && matches!(import.ty(), ExternType::Memory(m) if m.is_shared() && !m.is_64()),
        "unexpected guest block imports"
    );
    let Some(charge) = vm.charge(size) else {
        return Ok(None);
    };
    if linked {
        let t = imports.next().context("missing guest call table")?;
        ensure!(
            t.module() == "env" && t.name() == "table" && matches!(t.ty(), ExternType::Table(_)),
            "unexpected guest call table"
        );
    }
    ensure!(imports.next().is_none(), "unexpected guest module imports");
    drop(imports);
    // This scheduler runs one guest continuation at a time. Installation
    // has no Wasm start function, host callbacks or guest task switches.
    let entry = module
        .get_export_index("f")
        .context("missing guest entry")?;
    let code = if linked {
        Code::WithTable(module)
    } else {
        let mut linker = Linker::<Shared>::new(c.engine());
        linker.define(c, "env", "memory", ram.clone())?;
        Code::Memory(linker.instantiate_pre(&module)?)
    };
    Ok(Some(Compiled {
        chained,
        code,
        entry,
        _charge: charge,
    }))
}

async fn bind(
    c: &mut Caller<'_, Shared>,
    ram: &SharedMemory,
    vm: &Machine,
    index: u32,
    translation: &Arc<Translation>,
) -> Result<()> {
    let table = table(c)?;
    ensure!(table.size(&*c) == u64::from(END), "wrong kwemu table");
    let Some(Ref::Func(Some(previous))) = table.get(&mut *c, u64::from(index)) else {
        anyhow::bail!("missing kwemu stub");
    };
    previous.typed::<BlockArgs, i64>(&*c)?;
    // Instantiation can leave state in the Store even if it fails. Like
    // the binding permits, keep this reference until the whole task exits.
    translation.bind_count.fetch_add(1, Relaxed);
    let bound = c.data().slots.retained.len();
    c.data_mut().slots.retained.push(translation.clone());
    let instance = match &translation.image.code {
        Code::Memory(pre) => pre.instantiate_async(&mut *c).await?,
        Code::WithTable(module) => {
            let view = match c.data().slots.links {
                Some(view) => view,
                None => {
                    let view = jit_dispatch::view(&mut *c, table)?;
                    c.data_mut().slots.links = Some(view);
                    vm.settings.dispatch_tables.fetch_add(1, Relaxed);
                    view
                }
            };
            let memory = Extern::SharedMemory(ram.clone());
            Instance::new_async(&mut *c, module, &[memory, Extern::Table(view)]).await?
        }
    };
    let compiled = instance
        .get_module_export(&mut *c, &translation.image.entry)
        .and_then(Extern::into_func)
        .context("missing guest function")?
        .typed::<BlockArgs, i64>(&*c)?;
    let links = c.data().slots.links;
    jit_dispatch::publish(&mut *c, table, links, index, *compiled.func())?;
    c.data_mut()
        .slots
        .entries
        .entry(index)
        .or_insert((previous, bound))
        .1 = bound;
    Ok(())
}

// A stub can run after a fork, a slot replacement, or a restore into
// a fresh VM. Return 1 only after the caller's own table is ready.
async fn rebind(
    c: &mut Caller<'_, Shared>,
    ram: &SharedMemory,
    vm: &Machine,
    index: u32,
) -> wasmtime::Result<i32> {
    if !(FIRST..END).contains(&index) || c.data().slots.entries.contains_key(&index) {
        return Ok(0);
    }
    let translation = vm.dispatch.lock().unwrap().live[(index - FIRST) as usize].clone();
    let Some(translation) = translation else {
        // Under pressure an evicted slot can remain hot in the guest.
        // A short interpreter interval avoids trapping on every iteration.
        // Capacity misses for a live translation can retry immediately.
        return Ok(if vm.native.load(Relaxed) >= VM_NATIVE_BYTES * 3 / 4 {
            super::jit_stubs::MISS_DELAY
        } else {
            0
        });
    };
    let Ok(permit) = vm.bindings.clone().try_acquire_owned() else {
        vm.settings.binding_limit.fetch_add(1, Relaxed);
        return Ok(0);
    };
    // A task only binds translations from this VM. Keep their entire
    // charge until Store teardown, with one release for all its binds.
    match &mut c.data_mut().slots.bindings {
        Some(held) => held.merge(permit),
        slot @ None => *slot = Some(permit),
    }
    bind(c, ram, vm, index, &translation)
        .await
        .map_err(|e| wasmtime::format_err!("kwemu task binding failed: {e:#}"))?;
    c.data().checked_guest_time_ns()?;
    vm.settings.rebound.fetch_add(1, Relaxed);
    Ok(1)
}

pub(super) fn link(
    linker: &mut Linker<Shared>,
    ram: SharedMemory,
    settings: Arc<Settings>,
) -> Result<Arc<Machine>> {
    let caps = if settings.chaining {
        CAPS | CHAIN_CAPS
    } else {
        CAPS
    };
    let vm = Arc::new(Machine::new(settings));
    linker.func_wrap("unkernel", "kw_host_jit_caps", move || caps)?;
    let freeing = vm.clone();
    linker.func_wrap(
        "unkernel",
        "kw_host_jit_free",
        move |mut c: Caller<'_, Shared>, slot: i32| freeing.release(&mut c, slot as u32),
    )?;
    let compiling = vm.clone();
    linker.func_wrap_async(
        "unkernel",
        "kw_host_jit_compile",
        move |mut c: Caller<'_, Shared>, (ptr, len, slot, flags): (i64, i64, i32, i32)| {
            let vm = compiling.clone();
            let memory = ram.clone();
            Box::new(async move {
                let start = c.data().checked_guest_time_ns()?;
                let index = slot as u32;
                if ptr == 0 && len == 0 && flags == super::jit_stubs::BIND {
                    return rebind(&mut c, &memory, &vm, index).await;
                }
                if !(FIRST..END).contains(&index)
                    || !(1..=BLOCK_BYTES as i64).contains(&len)
                    || !(0..=i64::from(u32::MAX)).contains(&ptr)
                {
                    vm.settings.rejected.fetch_add(1, Relaxed);
                    return Ok(-1);
                }
                let len = len as usize;
                let probing = vm.waiting_for_space() && vm.probe(len);
                if !probing && !vm.admit(len, false) {
                    return Ok(-1);
                }
                let result = install(&mut c, &memory, &vm, ptr as usize, len, index, probing).await;
                let elapsed = c.data().checked_guest_time_ns()?.saturating_sub(start);
                vm.compile_ns.fetch_add(elapsed, Relaxed);
                vm.settings.compile_ns.fetch_add(elapsed, Relaxed);
                match result {
                    Ok(true) => {
                        vm.settings.installed.fetch_add(1, Relaxed);
                        Ok::<_, wasmtime::Error>(vm.feedback())
                    }
                    Ok(false) => Ok(-1),
                    Err(_) => {
                        vm.settings.rejected.fetch_add(1, Relaxed);
                        Ok(-1)
                    }
                }
            })
        },
    )?;
    Ok(vm)
}

#[cfg(test)]
#[path = "jit_rebind_tests.rs"]
mod rebind_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn late_full_regions_use_the_block_cutoff_only_without_retention() -> Result<()> {
        let engine = Engine::default();
        let mut settings = Settings::new(256)?;
        settings.configure_compiler(&engine, false)?;
        let boundary = VM_BYTES * 3 / 4;
        let optimized = |settings: &Settings, len, remaining| {
            Engine::same(
                settings.compiler(&engine, len, Region::Full, remaining),
                settings.compiler(&engine, 1, Region::Other, remaining),
            )
        };
        assert!(optimized(&settings, FAST_BLOCK_BYTES, boundary));
        assert!(!optimized(&settings, FAST_BLOCK_BYTES, boundary - 1));
        assert!(optimized(&settings, FAST_BLOCK_BYTES - 1, 0));
        assert!(!optimized(&settings, FAST_FULL_REGION_BYTES, VM_BYTES));
        settings.enable_cache(1 << 20)?;
        assert!(optimized(&settings, FAST_BLOCK_BYTES, 0));
        assert!(!optimized(&settings, FAST_FULL_REGION_BYTES, 0));
        Ok(())
    }

    #[test]
    fn transient_code_bypasses_a_working_kernel_cache() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let mut cfg = wasmtime::CacheConfig::new();
        cfg.with_directory(directory.path().to_owned());
        let cache = wasmtime::Cache::new(cfg)?;
        let mut settings = wasmtime::Config::new();
        settings
            .cache(Some(cache.clone()))
            .parallel_compilation(true);
        let engine = Engine::new(&settings)?;
        let mut wasm = wasm_encoder::Module::new().finish();
        let normal = Settings::new(8)?;
        let mut isolated = Settings::new(8)?;
        isolated.configure_compiler(&engine, false)?;
        let mut fast = Settings::new(8)?;
        fast.configure_compiler(&engine, true)?;
        let small = isolated.compiler(&engine, FAST_BLOCK_BYTES - 1, Region::Other, VM_BYTES);
        let large = isolated.compiler(&engine, FAST_BLOCK_BYTES, Region::Other, VM_BYTES);
        assert!(!Engine::same(small, large));
        assert!(Engine::same(
            small,
            isolated.compiler(
                &engine,
                FAST_GROWING_REGION_BYTES - 1,
                Region::Growing,
                VM_BYTES
            )
        ));
        assert!(Engine::same(
            large,
            isolated.compiler(
                &engine,
                FAST_GROWING_REGION_BYTES,
                Region::Growing,
                VM_BYTES
            )
        ));
        assert!(Engine::same(
            small,
            isolated.compiler(&engine, FAST_FULL_REGION_BYTES - 1, Region::Full, VM_BYTES)
        ));
        assert!(Engine::same(
            large,
            isolated.compiler(&engine, FAST_FULL_REGION_BYTES, Region::Full, VM_BYTES)
        ));
        assert!(Engine::same(
            fast.compiler(&engine, 1, Region::Other, VM_BYTES),
            fast.compiler(&engine, FAST_BLOCK_BYTES, Region::Full, VM_BYTES)
        ));
        assert!(!Engine::same(large, &engine));
        assert!(!large.get_parallel_compilation());
        assert!(Engine::same(
            fast.compiler(&engine, 1, Region::Other, VM_BYTES),
            fast.compiler(&engine, BLOCK_BYTES, Region::Other, VM_BYTES)
        ));
        let mut region = wasm_encoder::Module::new();
        region.section(&wasm_encoder::CustomSection {
            name: "padding".into(),
            data: vec![0; FAST_BLOCK_BYTES].into(),
        });
        let large_module = isolated.transient_module(&engine, &mut region.finish(), VM_BYTES)?;
        assert!(Engine::same(large_module.engine(), &engine));
        for compiler in [&isolated, &fast] {
            let blocks = compiler.block_compiler.as_ref().unwrap();
            assert!(!Engine::same(blocks, &engine));
            assert!(!blocks.get_parallel_compilation());
        }
        for compiler in [&normal, &isolated, &fast] {
            let module = compiler.transient_module(&engine, &mut wasm, VM_BYTES)?;
            assert!(Engine::same(module.engine(), &engine));
            let mut invalid = *b"invalid";
            assert!(compiler
                .transient_module(&engine, &mut invalid, VM_BYTES)
                .is_err());
        }
        assert_eq!((cache.cache_hits(), cache.cache_misses()), (0, 0));
        Module::from_binary(&engine, &wasm)?;
        Module::from_binary(&engine, &wasm)?;
        assert_eq!((cache.cache_hits(), cache.cache_misses()), (1, 1));
        // A guest must also bypass an existing compiled entry.
        for compiler in [&normal, &isolated, &fast] {
            compiler.transient_module(&engine, &mut wasm, VM_BYTES)?;
        }
        assert_eq!((cache.cache_hits(), cache.cache_misses()), (1, 1));
        Ok(())
    }

    #[test]
    fn native_image_exhaustion_stops_compiling_only_in_that_vm() {
        let settings = Arc::new(Settings::new(512).unwrap());
        let vm = Machine::new(settings.clone());
        let next = Machine::new(settings.clone());
        let _live = vm.charge(VM_NATIVE_BYTES as usize - 1).unwrap();
        assert!(vm.charge(2).is_none());
        assert!(!vm.admit(128, false));
        assert!(next.admit(128, false) && next.charge(1024).is_some());
        let stats = settings.stats();
        assert_eq!(stats.exhausted, 2);
        assert_eq!(stats.peak_vm_bytes, u64::from(VM_NATIVE_BYTES - 1));
        assert_eq!(stats.native_bytes, stats.peak_vm_bytes + 1024);
    }

    #[test]
    fn refused_images_wait_for_space_without_spending_the_next_attempt() {
        let settings = Arc::new(Settings::new(4).unwrap());
        let vm = Machine::new(settings.clone());
        assert!(vm.admit(128, false));
        let large = vm.charge(VM_NATIVE_BYTES as usize - 2).unwrap();
        assert!(vm.admit(128, false));
        let small = vm.charge(2).unwrap();
        assert!(vm.admit(128, false));
        assert!(vm.charge(3).is_none());
        drop(small);
        assert!(!vm.admit(128, false));
        drop(large);
        assert!(vm.admit(128, false));
        let _live = vm.charge(3).unwrap();
        assert!(!vm.admit(128, false));
        assert_eq!(settings.stats().exhausted, 3);
        assert_eq!(settings.stats().source_bytes, 4 * 128);
        assert_eq!(settings.stats().peak_vm_bytes, u64::from(VM_NATIVE_BYTES));
    }

    #[test]
    fn retiring_native_code_only_reclaims_the_live_charge() {
        let settings = Arc::new(Settings::new(2).unwrap());
        let vm = Machine::new(settings.clone());
        for _ in 0..2 {
            assert!(vm.admit(128, false));
            let charge = vm.charge(VM_NATIVE_BYTES as usize).unwrap();
            assert_eq!(vm.native.load(Relaxed), VM_NATIVE_BYTES);
            drop(charge);
            assert_eq!(vm.native.load(Relaxed), 0);
        }
        assert!(!vm.admit(128, false));
        assert_eq!(
            settings.stats().native_bytes,
            2 * u64::from(VM_NATIVE_BYTES)
        );
        assert_eq!(settings.stats().peak_vm_bytes, u64::from(VM_NATIVE_BYTES));
        assert_eq!(settings.stats().source_bytes, 256);
    }

    #[test]
    fn pressure_limits_probes_and_backs_off_even_for_small_sources() {
        let settings = Arc::new(Settings::new(2).unwrap());
        let vm = Machine::new(settings.clone());
        let live = vm.charge(VM_NATIVE_BYTES as usize).unwrap();
        assert_eq!(vm.feedback(), 2);
        assert!(vm.charge(1).is_none());
        for _ in 0..VM_BYTES as usize / BLOCK_BYTES {
            assert!(vm.probe(BLOCK_BYTES));
        }
        assert!(!vm.probe(1));
        assert!(!vm.admit(1, false));
        assert_eq!(vm.remaining.load(Relaxed), 2);
        assert_eq!(vm.bytes.load(Relaxed), VM_BYTES);
        drop(live);
        assert_eq!(vm.feedback(), 0);
        assert!(vm.admit(1, false));
    }

    #[test]
    fn kwemu_cost_feedback_is_local_and_can_recover() {
        let settings = Arc::new(Settings::new(8).unwrap());
        let vm = Machine::new(settings.clone());
        assert_eq!(vm.feedback(), 0);
        vm.compile_ns.store(4_000_000, Relaxed);
        assert!(vm.admit(8192, false));
        assert_eq!(vm.feedback(), 2);
        assert!(vm.admit(8192, false));
        assert_eq!(vm.feedback(), 2);
        assert!(vm.admit(8192, false));
        assert_eq!(vm.feedback(), 1);
        assert_eq!(Machine::new(settings.clone()).feedback(), 0);
        assert_eq!(settings.stats().backoffs, 2);
        let cheap = Machine::new(settings);
        assert!(cheap.admit(100, false));
        cheap.compile_ns.store(20_000, Relaxed);
        assert_eq!(cheap.feedback(), 1);
        let cached = Machine::new(Arc::new(Settings::new(8).unwrap()));
        assert!(cached.admit(8192, false));
        cached.cached_source_bytes.store(8192, Relaxed);
        assert_eq!(cached.feedback(), 2);
        assert!(cached.admit(100, false));
        cached.compile_ns.store(21_000, Relaxed);
        assert_eq!(cached.feedback(), 2);
        assert!(cached.admit(100, false));
        assert_eq!(cached.feedback(), 1);
    }

    #[test]
    fn block_budgets_are_per_machine_and_not_refunded() {
        assert!(Settings::new(0).is_err() && Settings::new(513).is_err());
        let settings = Arc::new(Settings::new(2).unwrap());
        let a = Machine::new(settings.clone());
        let b = Machine::new(settings.clone());
        assert!(a.admit(20, false) && a.admit(30, false) && !a.admit(10, false));
        assert!(b.admit(40, false) && b.admit(50, false));
        assert_eq!(settings.stats().source_bytes, 140);
        assert_eq!(settings.stats().exhausted, 1);
        let vm = Machine::new(Arc::new(Settings::new(512).unwrap()));
        for _ in 0..VM_BYTES as usize / BLOCK_BYTES {
            assert!(vm.admit(BLOCK_BYTES, false));
        }
        assert!(!vm.admit(1, false));
    }

    #[test]
    fn block_sections_cannot_initialize_guest_state() {
        use wasm_encoder::{ConstExpr, GlobalSection, GlobalType, Module, StartSection, ValType};
        let mut module = Module::new();
        let mut globals = GlobalSection::new();
        let depth = GlobalType {
            val_type: ValType::I32,
            mutable: true,
            shared: false,
        };
        globals.global(depth, &ConstExpr::i32_const(0));
        module.section(&globals);
        validate(module.as_slice()).unwrap();
        module.section(&StartSection { function_index: 0 });
        assert!(validate(module.as_slice()).is_err());
        let mut module = Module::new();
        let mut globals = GlobalSection::new();
        globals.global(depth, &ConstExpr::i32_const(1));
        module.section(&globals);
        assert!(validate(module.as_slice()).is_err());
    }
}
