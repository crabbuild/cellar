// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Each parked Linux task owns a Wasmtime async call and its own Store.
//! Each virtual CPU polls one Linux task at a time on its own domain worker.
use super::{compiler::CompilerPool, host::Host, jit, vsock::Bus};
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
pub(super) const SMP_HASH: &str =
    "ffa97f46e8530b18dd949fd2c2df3ae2519d7ed8e3f4673e2ed754f82998db6c";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Profile {
    Portable,
    Serial,
    Compact,
    CompactCompute,
    Compute,
    #[cfg(feature = "unkernel-hvf")]
    Hardware,
    #[cfg(feature = "unkernel-kvm")]
    KvmLoops,
}

impl Profile {
    fn full_scan(self) -> bool {
        matches!(self, Self::Compute | Self::CompactCompute)
    }
}

/// A compile-once, shareable unkernel image. Each boot allocates private RAM.
pub struct Image {
    cpus: u32,
    hardware: bool,
    paired_flags: bool,
    #[cfg(feature = "unkernel-hvf")]
    native: Arc<super::hvf::Control>,
    #[cfg(feature = "unkernel-kvm")]
    iterations: Option<Arc<std::sync::atomic::AtomicU64>>,
    engine: Engine,
    kernel: Module,
    exports: TaskExports,
    ranks: Option<super::compact::Ranks>,
    initrd: Arc<[u8]>,
    template: Arc<super::disk::Template>,
    // Bytes adopts the verified Vec's allocation. Converting a large root
    // to Arc<[u8]> would briefly require a second copy of the entire disk.
    root: Option<(String, bytes::Bytes)>,
    initial: Vec<(usize, Vec<u8>)>,
    smp_banner: Option<String>,
    cache_hit: bool,
    rewrite_hit: bool,
    digest: &'static str,
    hardware_checkpoints: bool,
    pub(in crate::unkernel) shared_files: bool,
    profile: Profile,
    jit: Option<Arc<jit::Settings>>,
}

impl Image {
    /// Validate the upstream binary and compile it before accepting invocations.
    /// This is CPU-intensive synchronous host setup.
    pub fn compile(bytes: &[u8]) -> Result<Self> {
        Self::load(bytes, None, 1, Profile::Portable)
    }

    /// Reuse Wasmtime's compiled native code across process restarts.
    /// Supply a dedicated, absolute, private directory controlled by the host.
    /// Cached code must be as trusted as the application executable.
    pub fn compile_cached(bytes: &[u8], directory: &std::path::Path) -> Result<Self> {
        Self::load(bytes, Some(directory), 1, Profile::Portable)
    }

    /// Whether this image was loaded from Wasmtime's compiled module cache.
    pub fn cache_hit(&self) -> bool {
        self.cache_hit
    }

    /// Whether setup reused the portable Wasm rewrite, independently of native code.
    pub fn rewrite_cache_hit(&self) -> bool {
        self.rewrite_hit
    }

    /// Compile the pinned Linux image for 1–16 CPUs. More than one CPU uses
    /// the pinned fence-preserving smp.wasm. Fresh SMP boots
    /// start the first RCU quiescent-state scan without a tick delay.
    pub fn compile_with_cpus(bytes: &[u8], cpus: u32) -> Result<Self> {
        Self::load(bytes, None, cpus, Profile::Portable)
    }

    /// Compile a CPU profile with a private host-owned Wasmtime cache.
    /// The same directory requirements apply as for `compile_cached`.
    pub fn compile_cached_with_cpus(
        bytes: &[u8],
        directory: &std::path::Path,
        cpus: u32,
    ) -> Result<Self> {
        Self::load(bytes, Some(directory), cpus, Profile::Portable)
    }

    /// Optimize the portable kernel for recurring CPU-intensive work. Wasmtime
    /// compiles functions serially on a cache miss. The first load can take
    /// longer. Use a trusted private directory as for `compile_cached`.
    /// The compiled kernel omits per-instruction source locations and optional
    /// native unwind tables. Wasm trap frames and epoch interruption remain
    /// enabled. Guest tasks may still execute in parallel after compilation.
    pub fn compile_cached_serial(
        bytes: &[u8],
        directory: &std::path::Path,
        cpus: u32,
    ) -> Result<Self> {
        Self::load(bytes, Some(directory), cpus, Profile::Serial)
    }

    /// Experimental lower-memory task dispatch for the pinned 2–16 CPU
    /// kernel. Replace its fixed indirect table with typed dispatch code.
    /// Fresh boots start the first RCU quiescent-state scan without a tick
    /// delay. Restores preserve guest changes to this setting. The profile
    /// keeps separate task Stores, exact dirty tracking, interruption
    /// and the Linux checkpoint ABI. Requires a trusted private compiler
    /// cache as for [`Self::compile_cached_serial`].
    pub fn compile_cached_compact(
        bytes: &[u8],
        directory: &std::path::Path,
        cpus: u32,
    ) -> Result<Self> {
        ensure!(
            (2..=16).contains(&cpus),
            "compact dispatch requires 2–16 virtual CPUs"
        );
        Self::load(bytes, Some(directory), cpus, Profile::Compact)
    }

    /// Optimize a single-CPU guest for long computations with infrequent
    /// snapshots. Skip store instrumentation and scan RAM on each checkpoint.
    /// Linux and macOS can restore a private copy-on-write image. Other
    /// restores copy the saved pages. Use the same private cache precautions
    /// as for `compile_cached`. The first compile can take longer. This uses
    /// the same reduced debug metadata as [`Self::compile_cached_serial`].
    pub fn compile_cached_compute(bytes: &[u8], directory: &std::path::Path) -> Result<Self> {
        Self::load(bytes, Some(directory), 1, Profile::Compute)
    }

    /// Experimental single-CPU compute profile with static kernel dispatch.
    /// Avoid a function table per Linux task by sharing one immutable lookup
    /// page within each VM. Guest block JIT is unavailable. Checkpoints scan
    /// RAM as in [compute](Self::compile_cached_compute). Use a private cache.
    pub fn compile_cached_compact_compute(
        bytes: &[u8],
        directory: &std::path::Path,
    ) -> Result<Self> {
        Self::load(bytes, Some(directory), 1, Profile::CompactCompute)
    }

    /// Compile [compact compute](Self::compile_cached_compact_compute) with
    /// 2–16 temporary kernel compiler threads. Shares the serial profile's
    /// private cache. Budget for higher peak memory during compilation.
    pub fn compile_cached_parallel_compact_compute(
        bytes: &[u8],
        directory: &std::path::Path,
        compiler_threads: usize,
    ) -> Result<Self> {
        let pool = CompilerPool::new(compiler_threads)?;
        Self::load_with_pool(
            bytes,
            Some(directory),
            1,
            Profile::CompactCompute,
            Some(pool),
        )
    }

    /// Optimize the kernel using 2–16 temporary compiler threads at host setup.
    /// One vCPU selects [compute](Self::compile_cached_compute), 2–16 select
    /// [compact dispatch](Self::compile_cached_compact). In both cases the
    /// usual private cache is shared with the corresponding serial compiler.
    /// The threads join before returning, including on a cache hit or error.
    /// Budget extra peak memory for each concurrent compilation.
    pub fn compile_cached_parallel(
        bytes: &[u8],
        directory: &std::path::Path,
        cpus: u32,
        compiler_threads: usize,
    ) -> Result<Self> {
        let profile = match cpus {
            1 => Profile::Compute,
            2..=16 => Profile::Compact,
            _ => anyhow::bail!("expected 1 to 16 virtual CPUs"),
        };
        let pool = CompilerPool::new(compiler_threads)?;
        Self::load_with_pool(bytes, Some(directory), cpus, profile, Some(pool))
    }

    /// Experimental kwemu acceleration for trusted single-CPU computations.
    /// Each VM can request 1–512 block compilations in total. Remaining
    /// blocks run in the interpreter. Budget host memory for generated code.
    /// The engine has no disk cache so guest code cannot populate it.
    /// A checkpoint scans RAM and never includes compiled code.
    pub fn compile_jit(bytes: &[u8], max_blocks: u32) -> Result<Self> {
        Self::load_jit(bytes, None, max_blocks, None)
    }

    /// Reuse a trusted kernel cache across restarts with guest JIT enabled.
    /// Shares the single-CPU compute profile's kernel and rewrite. Only the
    /// verified kernel uses the private directory. Generated guest blocks
    /// live in memory and are compiled again on a restored VM.
    pub fn compile_cached_jit(
        bytes: &[u8],
        directory: &std::path::Path,
        max_blocks: u32,
    ) -> Result<Self> {
        Self::load_jit(bytes, Some(directory), max_blocks, None)
    }

    /// Like [cached JIT](Self::compile_cached_jit), with 2–16 temporary
    /// compiler threads for the trusted kernel only. Budget extra peak
    /// memory at setup. Guest block compilation stays serial and private.
    pub fn compile_cached_parallel_jit(
        bytes: &[u8],
        directory: &std::path::Path,
        max_blocks: u32,
        compiler_threads: usize,
    ) -> Result<Self> {
        let pool = CompilerPool::new(compiler_threads)?;
        Self::load_jit(bytes, Some(directory), max_blocks, Some(pool))
    }

    fn load_jit(
        bytes: &[u8],
        directory: Option<&std::path::Path>,
        max_blocks: u32,
        pool: Option<CompilerPool>,
    ) -> Result<Self> {
        let mut settings = jit::Settings::new(max_blocks)?;
        let mut image = Self::load_with_pool(bytes, directory, 1, Profile::Compute, pool)?;
        settings.configure_compiler(&image.engine, false)?;
        image.jit = Some(Arc::new(settings));
        Ok(image)
    }

    /// Prefer lower compilation latency for short-lived guest JIT blocks.
    /// Disables optional Cranelift optimizations for those blocks only. Hot
    /// loops may run more slowly. The kernel keeps its optimized compiler
    /// and cache. Select at setup on a single-CPU JIT image only.
    pub fn with_fast_jit_compilation(mut self) -> Result<Self> {
        self.jit
            .as_mut()
            .and_then(Arc::get_mut)
            .context("fast compilation requires an unused guest JIT image")?
            .configure_compiler(&self.engine, true)?;
        Ok(self)
    }

    /// Allow experimental tail calls between guest JIT blocks. Each Linux
    /// task allocates its own dispatch table on demand. This can increase
    /// compilation costs. Opt in at setup on a single-CPU JIT image only.
    pub fn with_jit_chaining(mut self) -> Result<Self> {
        let settings = self
            .jit
            .as_mut()
            .and_then(Arc::get_mut)
            .context("chaining requires an unused guest JIT image")?;
        settings.chaining = true;
        Ok(self)
    }

    /// Retain up to 16 MiB of compiled guest modules across boots of this
    /// JIT image. Disabled by default. Use a separate image per trust domain
    /// because cache timing and code residency can reveal prior workloads.
    /// Budget these bytes in addition to the per-VM limits. Every VM pays
    /// its own full image charge, even on a hit. RAM, instances and tables
    /// remain private. No guest code is persisted or included in snapshots.
    pub fn with_jit_translation_cache(mut self, bytes: usize) -> Result<Self> {
        self.jit
            .as_mut()
            .and_then(Arc::get_mut)
            .context("translation caching requires an unused guest JIT image")?
            .enable_cache(bytes)?;
        Ok(self)
    }

    /// Cumulative block activity across all guests using this image.
    pub fn guest_jit_stats(&self) -> Option<jit::GuestJitStats> {
        self.jit.as_ref().map(|settings| settings.stats())
    }

    /// Number of virtual CPUs required by this image.
    pub fn virtual_cpus(&self) -> u32 {
        self.cpus
    }

    pub(in crate::unkernel) fn hardware(&self) -> bool {
        self.hardware
    }

    /// Opt in to experimental single-vCPU checkpoint recovery on the
    /// digest-pinned HVF profile. Restoring opens a new VM and copies RAM
    /// into its original mapping. No native backend state is deserialized.
    #[cfg(feature = "unkernel-hvf")]
    pub fn with_hvf_checkpoints(mut self) -> Result<Self> {
        ensure!(
            self.profile == Profile::Hardware
                && self.cpus == 1
                && self.kernel.get_export("kw_resume").is_some()
                && self.kernel.get_export("kw_abi_version").is_some()
                && self
                    .kernel
                    .imports()
                    .any(|i| i.name() == "wasm_snapshot_point"),
            "hardware kernel lacks checkpoint support"
        );
        self.hardware_checkpoints = true;
        Ok(self)
    }

    pub(in crate::unkernel) fn fingerprint(&self) -> Result<&str> {
        // The upstream KWSNAP1 ABI identifies the kernel by its trimmed linux_banner.
        if self.cpus > 1 {
            return self
                .smp_banner
                .as_deref()
                .context("missing SMP Linux banner");
        }
        let banner = self
            .initial
            .iter()
            .flat_map(|(_, bytes)| bytes.split(|b| *b == 0))
            .find(|field| field.starts_with(b"Linux version ") && field.len() < 512)
            .context("missing KWSNAP1 kernel banner")?;
        Ok(std::str::from_utf8(banner)?.trim())
    }

    pub(in crate::unkernel) fn checkpoints(&self) -> bool {
        !self.hardware || self.hardware_checkpoints
    }

    pub(in crate::unkernel) fn digest(&self) -> &'static str {
        self.digest
    }

    pub(in crate::unkernel) fn bind_backend(&self, binding: &mut Vec<u8>) {
        // The guest only probes kwshm during boot. A restored driver must
        // find the same device even when a checkpoint has no open exports.
        if self.shared_files {
            binding.extend_from_slice(b"\0kwshm\0");
        }
        #[cfg(feature = "unkernel-hvf")]
        if self.profile == Profile::Hardware {
            use wasmkernel_lane::contract::{KW_ABI_VERSION, WKCPU_VERSION};
            binding.extend_from_slice(b"\0hvf-aarch64\0");
            binding.extend_from_slice(&KW_ABI_VERSION.to_le_bytes());
            binding.extend_from_slice(&WKCPU_VERSION.to_le_bytes());
        }
    }

    /// Enable the pinned Linux kwshm driver for named files in /dev/shm.
    /// Only embedded Wasmtime sessions can access these files. All nodes
    /// restoring this image must enable the device. Off by default.
    pub fn with_shared_files(mut self) -> Result<Self> {
        ensure!(!self.hardware(), "shared files require portable Wasmtime");
        self.shared_files = true;
        Ok(self)
    }

    /// Compile the digest-pinned set R SMP kernel for one disposable Apple
    /// Silicon guest. Requires the hypervisor entitlement. Boot fails when
    /// the native CPU cannot start, including when another VM owns the process.
    #[cfg(feature = "unkernel-hvf")]
    pub fn compile_hvf(bytes: &[u8]) -> Result<Self> {
        Self::load(bytes, None, 1, Profile::Hardware)
    }

    /// Reuse the hardware kernel's compiled code across process restarts.
    /// Supply a private absolute cache directory trusted like the executable.
    /// Each load still verifies and rewrites the original set R kernel.
    #[cfg(feature = "unkernel-hvf")]
    pub fn compile_hvf_cached(bytes: &[u8], directory: &std::path::Path) -> Result<Self> {
        Self::load(bytes, Some(directory), 1, Profile::Hardware)
    }

    /// Cumulative hardware syscall exits from completed guests of this image.
    #[cfg(feature = "unkernel-hvf")]
    pub fn native_syscalls(&self) -> u64 {
        self.native
            .syscalls
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Compile the pinned set R kernel for experimental counted-loop offload.
    /// Requires Linux ARM64 and /dev/kvm. All other guest instructions are
    /// single-stepped by the kernel. Only use for qualification workloads.
    #[cfg(feature = "unkernel-kvm")]
    pub fn compile_kvm_loops(bytes: &[u8]) -> Result<Self> {
        Self::load_kvm_loops(bytes, None)
    }

    /// Compile the KVM profile with a private, trusted native module cache.
    /// The hardware kernel is always validated and rewritten from its source.
    /// The directory must be absolute and writable only by this application.
    #[cfg(feature = "unkernel-kvm")]
    pub fn compile_kvm_loops_cached(bytes: &[u8], directory: &std::path::Path) -> Result<Self> {
        Self::load_kvm_loops(bytes, Some(directory))
    }

    #[cfg(feature = "unkernel-kvm")]
    fn load_kvm_loops(bytes: &[u8], directory: Option<&std::path::Path>) -> Result<Self> {
        ensure!(
            cfg!(all(target_os = "linux", target_arch = "aarch64")),
            "KVM loops require Linux ARM64"
        );
        Self::load(bytes, directory, 1, Profile::KvmLoops)
    }

    /// Successful hardware loop iterations across all guests of this image.
    #[cfg(feature = "unkernel-kvm")]
    pub fn kvm_iterations(&self) -> u64 {
        self.iterations
            .as_ref()
            .map_or(0, |n| n.load(std::sync::atomic::Ordering::Acquire))
    }

    #[cfg(any(feature = "unkernel-hvf", feature = "unkernel-kvm"))]
    pub(in crate::unkernel) fn is_kvm(&self) -> bool {
        #[cfg(feature = "unkernel-kvm")]
        {
            self.iterations.is_some()
        }
        #[cfg(not(feature = "unkernel-kvm"))]
        {
            false
        }
    }

    fn load(
        bytes: &[u8],
        directory: Option<&std::path::Path>,
        cpus: u32,
        profile: Profile,
    ) -> Result<Self> {
        Self::load_with_pool(bytes, directory, cpus, profile, None)
    }

    fn load_with_pool(
        bytes: &[u8],
        directory: Option<&std::path::Path>,
        cpus: u32,
        profile: Profile,
        pool: Option<CompilerPool>,
    ) -> Result<Self> {
        let hardware = !matches!(
            profile,
            Profile::Portable
                | Profile::Serial
                | Profile::Compact
                | Profile::Compute
                | Profile::CompactCompute
        );

        // The older bundled SMP patch lost its atomic fences during lowering.
        // Never admit that code or restore its checkpoints on another kernel.
        let (name, expected) = if hardware || cpus > 1 {
            ("smp.wasm", SMP_HASH)
        } else {
            ("unkernel.wasm", HASH)
        };
        ensure!(
            hex::encode(Sha256::digest(bytes)) == expected,
            "expected the pinned {name} ({expected})"
        );
        ensure!(!hardware || cpus == 1, "invalid hardware CPU profile");
        #[cfg(feature = "unkernel-hvf")]
        if profile == Profile::Hardware {
            if let Some(reason) = wasmkernel_lane::Lane::no_backend() {
                anyhow::bail!("native guest execution unavailable: {reason}");
            }
        }
        // Limit full scans to the single-CPU profile. Tracked SMP guests
        // always use exact marks to avoid overlapping multi-byte writes.
        let compute = profile.full_scan();
        ensure!(!compute || cpus == 1, "compute requires one virtual CPU");
        let paired_flags = profile == Profile::Serial && cpus == 1;
        let shared_init = cpus > 1 || hardware;
        ensure!((1..=16).contains(&cpus), "expected 1 to 16 virtual CPUs");
        let mut config = Config::new();
        config
            .shared_memory(true)
            .wasm_multi_memory(true)
            .wasm_threads(true)
            .epoch_interruption(true);
        let compact = matches!(profile, Profile::Compact | Profile::CompactCompute);
        if compact || compute {
            config.wasm_tail_call(true);
        }
        if profile == Profile::Serial || compute || compact {
            config
                .parallel_compilation(pool.is_some())
                .cranelift_opt_level(wasmtime::OptLevel::Speed)
                // Retain trap frames but omit the rewritten kernel's PC map.
                .generate_address_map(false);
            // Windows requires native unwind tables.
            #[cfg(not(target_os = "windows"))]
            config.native_unwind_info(false);
        } else {
            config.cranelift_opt_level(wasmtime::OptLevel::None);
        }
        let cache = if let Some(path) = directory {
            ensure!(
                path.is_absolute(),
                "expected absolute Wasmtime cache directory"
            );
            let mut settings = wasmtime::CacheConfig::new();
            // Wasmtime reclaims unrecognized files during cache maintenance.
            // Give it a subtree so it never collects Cellule's rewrite files.
            // The first compression runs on the launch path. Leave heavier
            // recompression to Wasmtime's background cache worker.
            let subtree = match profile {
                Profile::Portable => "wasmtime",
                Profile::Serial => "wasmtime-serial",
                Profile::Compact | Profile::CompactCompute => "wasmtime-compact",
                Profile::Compute => "wasmtime-compute",
                #[cfg(feature = "unkernel-hvf")]
                Profile::Hardware => "wasmtime-hvf",
                #[cfg(feature = "unkernel-kvm")]
                Profile::KvmLoops => "wasmtime-kvm-loops",
            };
            settings
                .with_directory(path.join(subtree))
                .with_baseline_compression_level(1);
            Some(wasmtime::Cache::new(settings)?)
        } else {
            None
        };
        if compute {
            // The kernel imports shared RAM and transient blocks have no
            // data segments. A static initialization image only adds page
            // alignment padding to each block, particularly on Linux ARM64.
            // The kernel and its block compilers must agree on this option.
            config.memory_init_cow(false);
        }
        config.cache(cache.clone());
        let engine = Engine::new(&config)?;
        // A hardware guest must never consume the portable profile's rewrite.
        let path = directory.filter(|_| !hardware).map(|dir| {
            let path = super::cache::path(dir, cpus > 1, paired_flags);
            if compact {
                let key = hex::encode(Sha256::digest(include_bytes!("compact.rs")));
                path.with_extension(format!("compact-{key}.wasm"))
            } else if compute {
                let key = hex::encode(Sha256::digest(include_bytes!("jit_stubs.rs")));
                path.with_extension(format!("compute-{key}.wasm"))
            } else {
                path
            }
        });
        let rewritten = path.as_deref().and_then(super::cache::load);
        let rewrite_hit = rewritten.is_some();
        let wasm = match rewritten {
            Some(wasm) => wasm,
            None => {
                use super::dirty::Marks;
                let marks = if hardware {
                    None
                } else if compute {
                    Some(Marks::FullScan)
                } else if paired_flags {
                    Some(Marks::Paired)
                } else {
                    Some(Marks::Exact)
                };
                let module = Self::rewrite(bytes, cpus, marks, compact)?;
                if compact {
                    super::compact::rewrite(&module)?
                } else {
                    module
                }
            }
        };
        let ranks = compact
            .then(|| super::compact::Ranks::read(&wasm))
            .transpose()?;
        let compile = || Module::from_binary(&engine, &wasm);
        let kernel = match pool {
            Some(pool) => pool.compile(compile)??,
            None => compile()?,
        };
        ensure!(
            !compact || kernel.get_export("__indirect_function_table").is_none(),
            "unexpected compact dispatch table"
        );
        ensure!(
            kernel
                .imports()
                .any(|i| i.module() == "cellule" && i.name() == "dirty")
                != compute,
            "unexpected kernel tracking profile"
        );
        if let Some(path) = path.filter(|_| !rewrite_hit) {
            // Failure to populate an optional cache cannot fail a valid boot.
            let _ = super::cache::save(&path, &wasm);
        }
        // Avoid keeping the rewrite, initramfs, disk template and initial
        // RAM resident together at the compiler's peak.
        drop(wasm);
        let mut initrd = None;
        let mut template = None;
        let mut initial = Vec::new();
        let mut smp_banner = None;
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
                // Always derive the initial RAM and devices from the verified
                // upstream bundle. Only the transformed module is cacheable.
                // SMP initializes shared RAM from passive segments. Retain only
                // the banner from the verified module, never the whole image.
                Payload::DataSection(section) if cpus > 1 && !hardware => {
                    for segment in section {
                        if let Some(field) = segment?
                            .data
                            .split(|b| *b == 0)
                            .find(|field| field.starts_with(b"Linux version ") && field.len() < 512)
                        {
                            smp_banner = Some(std::str::from_utf8(field)?.trim().to_owned());
                            break;
                        }
                    }
                }
                Payload::DataSection(section) if !shared_init => {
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
                _ => {}
            }
        }
        Ok(Self {
            cpus,
            ranks,
            paired_flags,
            hardware,
            #[cfg(feature = "unkernel-hvf")]
            native: Arc::default(),
            #[cfg(feature = "unkernel-kvm")]
            iterations: (profile == Profile::KvmLoops).then(Arc::default),
            engine,
            exports: TaskExports::resolve(&kernel, shared_init)?,
            kernel,
            initrd: initrd.context("missing unkernel initramfs")?,
            root: None,
            template: template.context("missing kwdata template")?,
            initial,
            smp_banner,
            rewrite_hit,
            digest: expected,
            hardware_checkpoints: false,
            shared_files: false,
            profile,
            jit: None,
            cache_hit: cache.is_some_and(|c| c.cache_hits() > 0),
        })
    }

    fn rewrite(
        bytes: &[u8],
        cpus: u32,
        marks: Option<super::dirty::Marks>,
        compact: bool,
    ) -> Result<Vec<u8>> {
        let shared_init = cpus > 1 || marks.is_none();
        use super::rewrite::{Bodies, Module as Rewrite};
        let mut module = Rewrite::new();
        // Guest translation stubs update an indirect table. The static
        // dispatch rewrite removes that table and checks it is never changed.
        let stubs = (!compact && marks == Some(super::dirty::Marks::FullScan))
            .then(|| super::jit_stubs::Plan::read(bytes))
            .transpose()?;
        let mut exports = ExportSection::new();
        let mut arities = Vec::new();
        let mut params = Vec::new();
        let mut functions = 0;
        // Share RAM within one guest, initialize it only at boot and carry
        // CPU-local globals between Stores on each scheduler.
        for item in wasmparser::Parser::new(0).parse_all(bytes) {
            match item? {
                Payload::CustomSection(_) => {}
                Payload::DataSection(_) if !shared_init => {}
                Payload::ImportSection(section) => {
                    let mut imports = ImportSection::new();
                    for imp in section.into_imports() {
                        let mut imp = imp?;
                        if let TypeRef::Memory(ref mut m) = imp.ty {
                            m.shared = true;
                        }
                        RoundtripReencoder.parse_import(&mut imports, imp)?;
                    }
                    if marks != Some(super::dirty::Marks::FullScan) {
                        let pages = u64::from(super::dirty::PAGES);
                        imports.import(
                            "cellule",
                            "dirty",
                            wasm_encoder::MemoryType {
                                minimum: 1,
                                maximum: Some(pages),
                                shared: true,
                                memory64: false,
                                page_size_log2: None,
                            },
                        );
                    }
                    module.section(&imports);
                }
                Payload::TypeSection(section) => {
                    let range = section.range();
                    for ty in section.into_iter_err_on_gc_types() {
                        arities.push(ty?.params().len() as u32);
                    }
                    module.section(&RawSection {
                        id: 1,
                        data: &bytes[range.start as usize..range.end as usize],
                    });
                }
                Payload::FunctionSection(section) => {
                    let range = section.range();
                    for ty in section {
                        params.push(arities[ty? as usize]);
                    }
                    module.section(&RawSection {
                        id: 3,
                        data: &bytes[range.start as usize..range.end as usize],
                    });
                }
                Payload::GlobalSection(section) if stubs.is_some() => {
                    let mut globals = wasm_encoder::GlobalSection::new();
                    RoundtripReencoder.parse_global_section(&mut globals, section)?;
                    stubs
                        .as_ref()
                        .context("missing kwemu plan")?
                        .append_countdown(&mut globals)?;
                    module.section(&globals);
                }
                Payload::CodeSectionStart { count, size, .. } => {
                    module.start_code(count, size);
                    functions = count;
                    if count == 0 {
                        module.end_code()?;
                    }
                }
                Payload::CodeSectionEntry(body) => {
                    // The first function initializes the shared memory before
                    // any secondary CPU starts.
                    let stub = match &stubs {
                        Some(plan) => plan.rewrite(module.written(), body.as_bytes())?,
                        None => None,
                    };
                    if let Some(bytes) = stub {
                        module.raw(&bytes);
                    } else if let Some(marks) =
                        marks.filter(|_| !shared_init || module.written() != 0)
                    {
                        super::dirty::instrument(
                            body,
                            params[module.written() as usize],
                            marks,
                            &mut module,
                        )?;
                    } else {
                        module.raw(body.as_bytes());
                    }
                    if module.written() == functions {
                        module.end_code()?;
                    }
                }
                Payload::ExportSection(section) => {
                    RoundtripReencoder.parse_export_section(&mut exports, section)?;
                    exports.export("reg0", ExportKind::Global, 0);
                    exports.export("reg1", ExportKind::Global, 1);
                    if shared_init {
                        exports.export("reg2", ExportKind::Global, 2);
                        exports.export("reg3", ExportKind::Global, 3);
                    }
                }
                Payload::StartSection { func, .. } => {
                    exports.export("initialize", ExportKind::Func, func);
                    module.section(&exports);
                }
                Payload::DataCountSection { .. } if !shared_init => {}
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
        module.finish()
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

    /// Use a pinned gzip KWSPARS1 template for named persistent volumes.
    /// Its logical capacity is independent of the changed-block quota.
    pub fn with_data_disk(mut self, gzip: &[u8], sha256: &str) -> Result<Self> {
        ensure!(
            hex::encode(Sha256::digest(gzip)) == sha256,
            "data disk checksum mismatch"
        );
        self.template = Arc::new(super::disk::Template::parse(gzip)?);
        Ok(self)
    }

    /// Logical capacity of the attached data disk template.
    pub fn data_disk_bytes(&self) -> u64 {
        self.template.1.bytes
    }

    pub(in crate::unkernel) fn disk_profile(&self) -> super::Profile {
        self.template.1
    }

    pub(in crate::unkernel) fn root_id(&self) -> &str {
        self.root.as_ref().map_or("base", |(id, _)| id.as_str())
    }

    pub(super) fn interrupt(&self) {
        #[cfg(feature = "unkernel-hvf")]
        if self.hardware && !self.is_kvm() {
            self.native.interrupt();
        }
        self.engine.increment_epoch();
    }

    pub(super) fn boot(
        self: &Arc<Self>,
        mib: u32,
        stop: CancellationToken,
        bus: Bus,
        boot: super::Boot,
        workers: super::cpu::Workers,
        mut meter: super::Worker,
    ) -> Result<()> {
        ensure!(meter.sample(), "CPU budget exhausted");
        let memory = SharedMemory::new(&self.engine, MemoryType::shared(mib * 16, mib * 16)?)?;
        let mut host = Host::new(bus, stop.clone(), self.initrd.clone());
        host.smp = self.cpus > 1;
        if let Some(ranks) = &self.ranks {
            host.ranks = Some(ranks.allocate(&self.engine)?);
        }
        if self.profile.full_scan() {
            host.tracker = super::memory::Tracker::compute();
        } else {
            // Reserve one sentinel byte for a paired mark on the final page.
            let pages = (mib * 256 + u32::from(self.paired_flags)).div_ceil(65536);
            host.dirty = Some(SharedMemory::new(
                &self.engine,
                MemoryType::shared(pages, pages)?,
            )?);
        }
        host.meter = meter;
        host.disk = self.root.as_ref().map(|(_, disk)| disk.clone());
        host.port = boot.network.map(|net| net.attach()).transpose()?;
        host.data = boot.disk.map(|disk| super::disk::Data {
            disk,
            template: self.template.clone(),
        });
        // The pinned single-CPU initializer only zeroes BSS. A restore
        // replaces the whole image, including data and all zero holes.
        if boot.restore.is_none() {
            // SAFETY: this allocation has just been created. No worker,
            // guest instance or hardware mapping has access to it yet.
            let ram = unsafe { super::ram::Ram::exclusive(&memory) };
            for (at, data) in &self.initial {
                ram.put(*at, data)?;
            }
        }
        self.schedule(memory, host, boot.restore, None, Some(workers))
    }

    pub(super) fn schedule(
        self: &Arc<Self>,
        memory: SharedMemory,
        mut host: Host,
        restore: Option<Arc<super::Checkpoint>>,
        secondary: Option<(i64, bool)>,
        workers: Option<super::cpu::Workers>,
    ) -> Result<()> {
        let stop = host.stop.clone();
        host.check_cpu()?;
        let resume = restore.is_some();
        // The rewritten module still imports flag memory. Keep it in
        // the linker only for HVF. Disabling tracker access forces a full
        // parked scan and a copying restore, which cannot remap RAM while
        // the hypervisor owns its stage-two mapping.
        let dirty = if self.hardware {
            host.dirty.take()
        } else {
            host.dirty.clone()
        };
        let ranks = host.ranks.clone();
        let state = Arc::new(Mutex::new(State {
            host,
            regs: [Val::I64(0); 4],
            dropped: Vec::new(),
            prev: 0,
            switch: None,
        }));
        let mut linker = Linker::<Shared>::new(&self.engine);
        let store = Store::new(&self.engine, Shared::new(state.clone()));
        linker.define(&store, "env", "memory", memory.clone())?;
        if let Some(flags) = dirty {
            linker.define(&store, "cellule", "dirty", flags)?;
        }
        if let Some(ranks) = ranks {
            linker.define(&store, "cellule", "ranks", ranks)?;
        }
        #[cfg(feature = "unkernel-hvf")]
        let _native = if self.hardware && !self.is_kvm() {
            Some(super::hvf::enter(memory.clone(), self.native.clone())?)
        } else {
            None
        };
        #[cfg(feature = "unkernel-kvm")]
        let kvm = self
            .iterations
            .clone()
            .map(super::kvm::Machine::open)
            .transpose()?
            .map(|v| Arc::new(Mutex::new(v)));
        if self.cpus > 1 || self.hardware {
            let cpus = self.cpus;
            linker.func_wrap("unkernel", "wasm_cpu_count", move || cpus as i32)?;
            linker.func_wrap("unkernel", "wasm_init_flag", |mut c: Caller<'_, Shared>| {
                let flag = c
                    .get_export("__wasm_init_memory_flag")
                    .unwrap()
                    .into_global()
                    .unwrap()
                    .get(&mut c);
                match flag {
                    Val::I32(n) => i64::from(n),
                    Val::I64(n) => n,
                    _ => 0,
                }
            })?;
            let image = self.clone();
            let ram = memory.clone();
            linker.func_wrap(
                "unkernel",
                "wasm_cpu_start",
                move |c: Caller<'_, Shared>, cpu: i32, idle: i64| {
                    let workers = workers.as_ref().ok_or_else(|| {
                        wasmtime::format_err!("secondary CPU cannot boot another CPU")
                    })?;
                    workers
                        .start(
                            image.clone(),
                            ram.clone(),
                            &c.data().lock().unwrap().host,
                            cpu as u32,
                            idle,
                            resume,
                        )
                        .map_err(|e| wasmtime::format_err!("CPU startup: {e:#}"))?;
                    Ok::<i32, wasmtime::Error>(0)
                },
            )?;
        }
        linker.func_wrap(
            "unkernel",
            "wasm_stack_drop",
            |c: Caller<'_, Shared>, task: i64| {
                c.data().lock().unwrap().dropped.push(task);
            },
        )?;
        let jit = self
            .jit
            .as_ref()
            .map(|settings| jit::link(&mut linker, memory.clone(), settings.clone()))
            .transpose()?;
        let resume_jit = jit.clone();
        linker.func_wrap_async(
            "unkernel",
            "wasm_switch_to",
            move |mut c: Caller<'_, Shared>, (prev, next, new, dead): (i64, i64, i32, i32)| {
                let resume_jit = resume_jit.clone();
                Box::new(async move {
                    let globals = c.data().registers;
                    let mut regs = [Val::I64(0); 4];
                    for (reg, global) in regs.iter_mut().zip(globals.iter().flatten()) {
                        *reg = global.get(&mut c);
                    }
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
                    for (global, value) in globals.iter().flatten().zip(regs) {
                        global.set(&mut c, value)?;
                    }
                    if let Some(vm) = resume_jit {
                        vm.refresh(&mut c)?;
                    }
                    Ok::<_, wasmtime::Error>(prev)
                })
            },
        )?;
        for imp in self.kernel.imports() {
            let name = imp.name();
            if jit.is_some()
                && matches!(
                    name,
                    "kw_host_jit_caps" | "kw_host_jit_compile" | "kw_host_jit_free"
                )
            {
                continue;
            }
            if matches!(
                name,
                "wasm_switch_to"
                    | "memory"
                    | "dirty"
                    | "ranks"
                    | "wasm_stack_drop"
                    | "wasm_cpu_start"
                    | "wasm_cpu_count"
                    | "wasm_init_flag"
            ) {
                continue;
            }
            // Linux consults the WASI clock on the scheduling path. Typed
            // imports avoid dynamic Val conversion, string dispatch and a
            // dirty-memory handle clone on each poll.
            if name == "clock_time_get" {
                let ram = memory.clone();
                linker.func_wrap(
                    imp.module(),
                    name,
                    move |c: Caller<'_, Shared>, clock: i32, _precision: i64, out: i32| {
                        c.data()
                            .lock()
                            .unwrap()
                            .host
                            .clock_time_get(&ram, clock as u32, out as u32)
                            .map_err(|e| wasmtime::format_err!("clock_time_get: {e:#}"))?;
                        Ok::<_, wasmtime::Error>(0i32)
                    },
                )?;
                continue;
            }
            if name == "sched_yield" {
                let ram = memory.clone();
                let smp = self.cpus > 1;
                linker.func_wrap(imp.module(), name, move |c: Caller<'_, Shared>| {
                    c.data()
                        .lock()
                        .unwrap()
                        .host
                        .service(&ram, std::time::Duration::ZERO)
                        .map_err(|e| wasmtime::format_err!("sched_yield: {e:#}"))?;
                    // A vCPU runs on its own blocking worker. Polling devices
                    // alone never yields that worker to a runnable peer. Drop
                    // the state lock before honoring Linux's scheduling point.
                    if smp {
                        std::thread::yield_now();
                    }
                    Ok::<_, wasmtime::Error>(0i32)
                })?;
                continue;
            }
            let ty = imp.ty().unwrap_func().clone();
            let wide = matches!(ty.results().next(), Some(ValType::I64));
            #[cfg(feature = "unkernel-kvm")]
            let loops = kvm.clone();
            #[cfg(any(feature = "unkernel-hvf", feature = "unkernel-kvm"))]
            let native = self.hardware
                && (imp.module() == wasmkernel_lane::contract::IMPORT_MODULE
                    || name == wasmkernel_lane::contract::PROBE);
            let op = name.to_owned();
            let single = self.cpus == 1 && !self.hardware;
            let memory = memory.clone();
            linker.func_new(imp.module(), name, ty, move |c, args, result| {
                let mut state = c.data().lock().unwrap();
                let host = &mut state.host;
                let mut dispatch = || {
                    #[cfg(feature = "unkernel-kvm")]
                    if let Some(machine) = loops.as_ref().filter(|_| native) {
                        return machine.lock().unwrap().call(host, &memory, &op, args);
                    }
                    #[cfg(feature = "unkernel-hvf")]
                    if native {
                        return super::hvf::call(host, &op, args);
                    }
                    let ram = if single {
                        // SAFETY: there is one scheduler, suspended inside
                        // this synchronous import. No secondary CPU or
                        // hardware backend can access the allocation.
                        unsafe { super::ram::Ram::exclusive(&memory) }
                    } else {
                        super::ram::Ram::from(&memory)
                    };
                    host.call(&op, ram, args)
                };
                let answer = dispatch();
                let n = answer.map_err(|e| wasmtime::format_err!("{op}: {e:#}"))?;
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
            restore.map(|saved| Restore {
                memory,
                saved,
                smp: self.cpus > 1,
            }),
            secondary,
            Some(store),
            &self.exports,
        );
        while !stop.is_cancelled() {
            if let Poll::Ready(result) = current.as_mut().poll(&mut cx) {
                result?;
                anyhow::bail!("kernel task returned");
            }
            let switch = {
                let mut s = state.lock().unwrap();
                for id in s.dropped.drain(..) {
                    tasks.remove(&id);
                }
                let sw = s.switch.take().context("unexpected kernel suspension")?;
                s.prev = sw.prev;
                sw
            };
            if !switch.dead {
                tasks.insert(switch.prev, current);
            }
            current = if switch.new {
                tasks.remove(&switch.next);
                task(
                    &pre,
                    state.clone(),
                    Some((switch.prev, switch.next)),
                    None,
                    None,
                    None,
                    &self.exports,
                )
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

// Resolve names once per compiled kernel. Only module indices are shared.
// Each guest and task still obtains fresh handles from its own Store.
struct TaskExports {
    registers: Vec<wasmtime::ModuleExport>,
    fork: wasmtime::ModuleExport,
    irq: wasmtime::ModuleExport,
}

impl TaskExports {
    fn resolve(kernel: &Module, shared: bool) -> Result<Self> {
        let lookup = |name: &str| {
            kernel
                .get_export_index(name)
                .with_context(|| format!("missing kernel export {name}"))
        };
        let count = if shared { 4 } else { 2 };
        Ok(Self {
            registers: ["reg0", "reg1", "reg2", "reg3"]
                .into_iter()
                .take(count)
                .map(lookup)
                .collect::<Result<_>>()?,
            fork: lookup("ret_from_fork")?,
            irq: lookup("wasm_host_irqs")?,
        })
    }
}

struct State {
    host: Host,
    regs: [Val; 4],
    dropped: Vec<i64>,
    prev: i64,
    switch: Option<Switch>,
}

// Global handles belong to their Store. Only the CPU state and register
// values cross a Linux task switch, never handles from a different task.
pub(super) struct Shared {
    cpu: Arc<Mutex<State>>,
    registers: [Option<wasmtime::Global>; 4],
    pub(super) slots: jit::Slots,
}

impl Shared {
    #[cfg(test)]
    pub(super) fn test_task(stop: CancellationToken) -> Self {
        let (_client, bus) = Bus::new();
        Self::new(Arc::new(Mutex::new(State {
            host: Host::new(bus, stop, Arc::from([])),
            regs: [Val::I64(0); 4],
            dropped: Vec::new(),
            prev: 0,
            switch: None,
        })))
    }

    /// Check cancellation and the shared CPU meter at both ends of compilation.
    pub(super) fn checked_guest_time_ns(&self) -> wasmtime::Result<u64> {
        let mut state = self.lock().unwrap();
        if state.host.stop.is_cancelled() || state.host.check_cpu().is_err() {
            return Err(wasmtime::format_err!("guest execution stopped"));
        }
        Ok(state.host.now(1))
    }

    fn new(cpu: Arc<Mutex<State>>) -> Self {
        Self {
            cpu,
            registers: [None; 4],
            slots: jit::Slots::default(),
        }
    }

    fn lock(&self) -> std::sync::LockResult<std::sync::MutexGuard<'_, State>> {
        self.cpu.lock()
    }
}

struct Restore {
    memory: SharedMemory,
    saved: Arc<super::Checkpoint>,
    smp: bool,
}

// The pinned SMP initializer uses the linker flag 0 -> 1 -> 2 to
// publish the data segments. Resuming with 0 would overwrite saved data.
// With 1 the initializer could park behind a CPU that no longer exists.
fn require_initialized(memory: &SharedMemory, flag: u64) -> Result<()> {
    let at = usize::try_from(flag)?;
    ensure!(
        at != 0 && at.is_multiple_of(4),
        "invalid SMP initialization flag"
    );
    let status = u32::from_le_bytes(super::host::get(memory, at)?);
    ensure!(status == 2, "incomplete SMP initialization in checkpoint");
    Ok(())
}

fn task<'a>(
    pre: &'a wasmtime::InstancePre<Shared>,
    state: Arc<Mutex<State>>,
    fork: Option<(i64, i64)>,
    restore: Option<Restore>,
    secondary: Option<(i64, bool)>,
    bootstrap: Option<Store<Shared>>,
    exports: &'a TaskExports,
) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
    Box::pin(async move {
        // Count live continuations across all CPUs, including parked tasks.
        let _permit = state
            .lock()
            .unwrap()
            .host
            .tasks
            .clone()
            .try_acquire_owned()
            .context("guest task limit")?;
        // The primary task can take the empty Store used to define this
        // CPU's shared-memory imports. Forks still allocate a fresh Store
        // after admission and never inherit any private task handles.
        let mut store = bootstrap
            .unwrap_or_else(|| Store::new(pre.module().engine(), Shared::new(state.clone())));
        store.set_epoch_deadline(1);
        store.epoch_deadline_callback(|c| {
            let mut state = c.data().lock().unwrap();
            Ok(
                if state.host.stop.is_cancelled() || state.host.check_cpu().is_err() {
                    UpdateDeadline::Interrupt
                } else {
                    UpdateDeadline::Continue(1)
                },
            )
        });
        let linux = pre.instantiate_async(&mut store).await?;
        // Resolve exports once per new task, before any guest entry point.
        let mut globals = [None; 4];
        for (slot, index) in globals.iter_mut().zip(&exports.registers) {
            *slot = Some(
                linux
                    .get_module_export(&mut store, index)
                    .and_then(wasmtime::Extern::into_global)
                    .context("missing register")?,
            );
        }
        store.data_mut().registers = globals;
        if let Some(params) = fork {
            let regs = state.lock().unwrap().regs;
            for (global, value) in globals.iter().flatten().zip(regs) {
                global.set(&mut store, value)?;
            }
            linux
                .get_module_export(&mut store, &exports.fork)
                .and_then(wasmtime::Extern::into_func)
                .context("missing fork entry")?
                .typed::<(i64, i64), ()>(&store)?
                .call_async(&mut store, params)
                .await?;
        } else if let Some((idle, resume)) = secondary {
            let entry = if resume {
                "kw_secondary_resume"
            } else {
                "kw_secondary_entry"
            };
            linux
                .get_typed_func::<i64, ()>(&mut store, entry)?
                .call_async(&mut store, idle)
                .await?;
        } else {
            let irq = linux
                .get_module_export(&mut store, &exports.irq)
                .and_then(wasmtime::Extern::into_global)
                .context("missing IRQ address")?
                .get(&mut store);
            state.lock().unwrap().host.irq = irq.unwrap_i64() as usize;
            // The single-CPU module uses preloaded active segments and
            // already zeroed RAM. Hardware keeps its original initialization
            // order because the hypervisor owns its stage-two mapping.
            let shared = exports.registers.len() == 4;
            let saved_smp = restore.as_ref().is_some_and(|r| r.smp);
            let initialize = shared
                .then(|| linux.get_typed_func::<(), ()>(&mut store, "initialize"))
                .transpose()?;
            if let Some(init) = initialize.as_ref().filter(|_| !saved_smp) {
                init.call_async(&mut store, ()).await?;
            }
            let entry = if let Some(Restore { memory, saved, smp }) = restore {
                let initialized = if !shared || smp {
                    0
                } else {
                    match linux
                        .get_global(&mut store, "_end")
                        .map(|g| g.get(&mut store))
                    {
                        Some(Val::I64(end)) => end as usize,
                        Some(Val::I32(end)) => end as usize,
                        _ => memory.data_size(),
                    }
                };
                // SAFETY: this primary owns the fixed Wasmtime allocation.
                // No live guest slice, task or secondary CPU exists yet.
                // The hardware branch uses the copying restore path.
                unsafe {
                    state
                        .lock()
                        .unwrap()
                        .host
                        .restore(&memory, &saved, initialized)?;
                }
                if smp {
                    let flag = linux
                        .get_global(&mut store, "__wasm_init_memory_flag")
                        .context("missing SMP initialization flag")?
                        .get(&mut store);
                    let addr = match flag {
                        Val::I32(n) => u64::from(n as u32),
                        Val::I64(n) => n as u64,
                        _ => anyhow::bail!("invalid SMP initialization flag type"),
                    };
                    require_initialized(&memory, addr)?;
                    // With a published flag, initialize only drops passive
                    // segments. No BSS zeroing or copy over the restored RAM.
                    initialize
                        .context("missing SMP initializer")?
                        .call_async(&mut store, ())
                        .await?;
                }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn smp_resume_accepts_only_a_published_initialization_flag() -> Result<()> {
        let engine = Engine::new(Config::new().wasm_threads(true).shared_memory(true))?;
        let memory = SharedMemory::new(&engine, MemoryType::shared(1, 1)?)?;
        for status in [0u32, 1, 3, u32::MAX] {
            super::super::host::put(&memory, 128, &status.to_le_bytes())?;
            assert!(require_initialized(&memory, 128).is_err());
        }
        super::super::host::put(&memory, 128, &2u32.to_le_bytes())?;
        require_initialized(&memory, 128)?;
        for invalid in [0, 129, 65536, u64::MAX] {
            assert!(require_initialized(&memory, invalid).is_err());
        }
        Ok(())
    }
}
