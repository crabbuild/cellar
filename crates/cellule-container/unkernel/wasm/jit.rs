// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Optional guest instruction translation in the pinned single-CPU kernel.
//! kwemu supplies a small Wasm function. Only the running Linux task can
//! install it in its own Store. See upstream src/emu/jitcore.zig at 8c60aa6.
use super::{host, kernel::Shared};
use anyhow::{ensure, Context as _, Result};
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU32, AtomicU64, Ordering::Relaxed},
        Arc,
    },
};
use wasmparser::Payload;
use wasmtime::{
    Caller, Extern, ExternType, Func, Instance, Linker, Module, Ref, SharedMemory, Table,
};

// The verified serial image has 1024 kwemu stubs at the end of table 0.
// The other entries include kernel functions with the same signature.
const FIRST: u32 = 7805;
const END: u32 = 8829;
const BLOCK_BYTES: usize = 32 * 1024;
const VM_BYTES: u32 = 2 * 1024 * 1024;

// Available, wasm32, shared memory, fixed-width SIMD. Deliberately omit
// table imports, chaining and engine-specific floating-point guarantees.
const CAPS: i32 = 1 | 2 | 8 | 32;

/// Image-wide counts of transient guest instruction blocks.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GuestJitStats {
    /// Successfully installed blocks, including later replacements.
    pub installed: u64,
    /// Compile requests refused after spending the VM budget.
    pub exhausted: u64,
    /// Invalid or unsupported requests sent back to the interpreter.
    pub rejected: u64,
    /// Wasm source bytes admitted for compilation, excluding the kernel.
    pub source_bytes: u64,
}

#[derive(Default)]
pub(super) struct Settings {
    limit: u32,
    installed: AtomicU64,
    exhausted: AtomicU64,
    rejected: AtomicU64,
    source_bytes: AtomicU64,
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

    pub(super) fn stats(&self) -> GuestJitStats {
        GuestJitStats {
            installed: self.installed.load(Relaxed),
            exhausted: self.exhausted.load(Relaxed),
            rejected: self.rejected.load(Relaxed),
            source_bytes: self.source_bytes.load(Relaxed),
        }
    }
}

// Shared by all Linux tasks within one VM. This JIT is only linked to
// a single scheduler. It never operates on a dirty-tracked guest.
pub(super) struct Machine {
    settings: Arc<Settings>,
    remaining: AtomicU32,
    bytes: AtomicU32,
    versions: Box<[AtomicU64]>,
}

// Func handles cannot cross Stores. Each entry holds the original stub
// and the installation generation observed by this task.
#[derive(Default)]
pub(super) struct Slots(HashMap<u32, (Func, u64)>);

fn table(caller: &mut Caller<'_, Shared>) -> wasmtime::Result<Table> {
    caller
        .get_export("__indirect_function_table")
        .and_then(Extern::into_table)
        .ok_or_else(|| wasmtime::format_err!("missing kwemu function table"))
}

impl Machine {
    fn new(settings: Arc<Settings>) -> Self {
        Self {
            remaining: AtomicU32::new(settings.limit),
            bytes: AtomicU32::new(VM_BYTES),
            settings,
            versions: (FIRST..END).map(|_| AtomicU64::new(0)).collect(),
        }
    }

    fn admit(&self, len: usize) -> bool {
        // Wasmtime may retain instances until Store teardown. Never refund
        // slots on free or guest compilation errors.
        if self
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

    fn version(&self, index: u32) -> &AtomicU64 {
        &self.versions[(index - FIRST) as usize]
    }

    // A task can be parked while another frees or replaces a slot.
    // Revert stale entries to kwemu's interpreter stubs before it runs.
    pub(super) fn refresh(&self, c: &mut Caller<'_, Shared>) -> wasmtime::Result<()> {
        let mut stale = Vec::new();
        c.data_mut().slots.0.retain(|&index, &mut (func, version)| {
            if self.version(index).load(Relaxed) == version {
                true
            } else {
                stale.push((index, func));
                false
            }
        });
        if !stale.is_empty() {
            let table = table(c)?;
            for (index, stub) in stale {
                table.set(&mut *c, u64::from(index), Ref::Func(Some(stub)))?;
            }
        }
        Ok(())
    }

    fn release(&self, c: &mut Caller<'_, Shared>, index: u32) -> wasmtime::Result<()> {
        if (FIRST..END).contains(&index) {
            self.version(index).fetch_add(1, Relaxed);
            if let Some((stub, _)) = c.data_mut().slots.0.remove(&index) {
                table(c)?.set(&mut *c, u64::from(index), Ref::Func(Some(stub)))?;
            }
        }
        Ok(())
    }
}

// Reject side effects at instantiation and resource definitions before
// asking Cranelift to compile. The only capability is existing guest RAM.
fn validate(bytes: &[u8]) -> Result<()> {
    for section in wasmparser::Parser::new(0).parse_all(bytes) {
        match section? {
            Payload::Version {
                encoding: wasmparser::Encoding::Module,
                ..
            }
            | Payload::CodeSectionEntry(_)
            | Payload::End(_) => {}
            Payload::TypeSection(s) if s.count() <= 8 => {}
            Payload::ImportSection(s) if s.count() == 1 => {}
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
    Ok(())
}

type BlockArgs = (i64, i64, i64, i64);

async fn install(
    c: &mut Caller<'_, Shared>,
    ram: &SharedMemory,
    vm: &Machine,
    ptr: usize,
    len: usize,
    index: u32,
) -> Result<()> {
    let table = table(c)?;
    ensure!(table.size(&*c) == u64::from(END), "wrong kwemu table");
    let Some(Ref::Func(Some(previous))) = table.get(&mut *c, u64::from(index)) else {
        anyhow::bail!("missing kwemu stub");
    };
    previous.typed::<BlockArgs, i64>(&*c)?;
    let bytes = host::read(ram, ptr, len)?;
    validate(&bytes)?;
    let module = Module::from_binary(c.engine(), &bytes)?;
    let mut imports = module.imports();
    let import = imports.next().context("missing guest RAM")?;
    ensure!(
        imports.next().is_none()
            && import.module() == "env"
            && import.name() == "memory"
            && matches!(import.ty(), ExternType::Memory(m) if m.is_shared() && !m.is_64()),
        "unexpected guest block imports"
    );
    let instance =
        Instance::new_async(&mut *c, &module, &[Extern::SharedMemory(ram.clone())]).await?;
    let compiled = instance.get_typed_func::<BlockArgs, i64>(&mut *c, "f")?;
    table.set(&mut *c, u64::from(index), Ref::Func(Some(*compiled.func())))?;
    let version = vm.version(index).fetch_add(1, Relaxed) + 1;
    c.data_mut()
        .slots
        .0
        .entry(index)
        .or_insert((previous, version))
        .1 = version;
    Ok(())
}

pub(super) fn link(
    linker: &mut Linker<Shared>,
    ram: SharedMemory,
    settings: Arc<Settings>,
) -> Result<Arc<Machine>> {
    let vm = Arc::new(Machine::new(settings));
    linker.func_wrap("unkernel", "kw_host_jit_caps", || CAPS)?;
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
        move |mut c: Caller<'_, Shared>, (ptr, len, slot, _flags): (i64, i64, i32, i32)| {
            let vm = compiling.clone();
            let memory = ram.clone();
            Box::new(async move {
                c.data().check_execution()?;
                let index = slot as u32;
                if !(FIRST..END).contains(&index)
                    || !(1..=BLOCK_BYTES as i64).contains(&len)
                    || !(0..=i64::from(u32::MAX)).contains(&ptr)
                {
                    vm.settings.rejected.fetch_add(1, Relaxed);
                    return Ok(-1);
                }
                if !vm.admit(len as usize) {
                    return Ok(-1);
                }
                let result = install(&mut c, &memory, &vm, ptr as usize, len as usize, index).await;
                c.data().check_execution()?;
                match result {
                    Ok(()) => {
                        vm.settings.installed.fetch_add(1, Relaxed);
                        Ok::<_, wasmtime::Error>(0)
                    }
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
mod tests {
    use super::*;

    #[test]
    fn block_budgets_are_per_machine_and_not_refunded() {
        assert!(Settings::new(0).is_err() && Settings::new(513).is_err());
        let settings = Arc::new(Settings::new(2).unwrap());
        let a = Machine::new(settings.clone());
        let b = Machine::new(settings.clone());
        assert!(a.admit(20) && a.admit(30) && !a.admit(10));
        assert!(b.admit(40) && b.admit(50));
        assert_eq!(settings.stats().source_bytes, 140);
        assert_eq!(settings.stats().exhausted, 1);
        let vm = Machine::new(Arc::new(Settings::new(512).unwrap()));
        for _ in 0..VM_BYTES as usize / BLOCK_BYTES {
            assert!(vm.admit(BLOCK_BYTES));
        }
        assert!(!vm.admit(1));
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
