// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::super::jit_stubs::{Plan, MISS_DELAY, WARMUP};
use super::*;
use tokio_util::sync::CancellationToken;
use wasm_encoder::{
    CodeSection, ConstExpr, ElementSection, Elements, EntityType, ExportKind, ExportSection,
    Function, FunctionSection, ImportSection,
    Instruction::{self, *},
    Module as Wasm, TableSection, TableType, TypeSection,
    ValType::{I32, I64},
};
use wasmtime::{Config, MemoryType, Store};

fn body(code: &mut CodeSection, instructions: &[Instruction<'_>]) {
    let mut f = Function::new([]);
    for op in instructions {
        f.instruction(op);
    }
    f.instruction(&End);
    code.function(&f);
}

fn table_type(minimum: u64, maximum: Option<u64>) -> TableType {
    TableType {
        element_type: wasm_encoder::RefType::FUNCREF,
        table64: false,
        minimum,
        maximum,
        shared: false,
    }
}

// Run the real host callbacks from two independent Stores. The kernel
// fixture exposes one rewritten stub with a recognizable fallback (-1).
fn kernel(engine: &Engine) -> Result<Module> {
    let mut m = Wasm::new();
    let mut types = TypeSection::new();
    types.ty().function([I64; 4], [I64]);
    types.ty().function([I64, I64, I32, I32], [I32]);
    types.ty().function([I32], []);
    types.ty().function([], []);
    m.section(&types);
    let mut imports = ImportSection::new();
    imports.import("unkernel", "kw_host_jit_compile", EntityType::Function(1));
    imports.import("unkernel", "kw_host_jit_free", EntityType::Function(2));
    imports.import("check", "refresh", EntityType::Function(3));
    m.section(&imports);
    let mut funcs = FunctionSection::new();
    for ty in [0, 0, 1, 2, 3] {
        funcs.function(ty);
    }
    m.section(&funcs);
    let mut tables = TableSection::new();
    tables.table(table_type(END.into(), Some(END.into())));
    m.section(&tables);
    let plan = Plan::single();
    let mut globals = wasm_encoder::GlobalSection::new();
    plan.append_countdown(&mut globals)?;
    m.section(&globals);
    let mut exports = ExportSection::new();
    exports.export("remaining", ExportKind::Global, 0);
    exports.export("__indirect_function_table", ExportKind::Table, 0);
    for (i, name) in ["call", "compile", "free", "refresh"]
        .into_iter()
        .enumerate()
    {
        exports.export(name, ExportKind::Func, 4 + i as u32);
    }
    m.section(&exports);
    let mut elements = ElementSection::new();
    elements.active(
        Some(0),
        &ConstExpr::i32_const(FIRST as i32 - 3),
        Elements::Functions(std::borrow::Cow::Borrowed(&[3; 5])),
    );
    m.section(&elements);
    let mut code = CodeSection::new();
    code.raw(&plan.rewrite(0, &[0, 0x42, 0x7f, 0x0b])?.unwrap());
    body(
        &mut code,
        &[
            LocalGet(0),
            LocalGet(1),
            LocalGet(2),
            LocalGet(3),
            I32Const(FIRST as i32),
            CallIndirect {
                type_index: 0,
                table_index: 0,
            },
        ],
    );
    body(
        &mut code,
        &[LocalGet(0), LocalGet(1), LocalGet(2), LocalGet(3), Call(0)],
    );
    body(&mut code, &[LocalGet(0), Call(1)]);
    body(&mut code, &[Call(2)]);
    m.section(&code);
    Ok(Module::from_binary(engine, &m.finish())?)
}

fn block(n: i64, linked: bool) -> Vec<u8> {
    let mut m = Wasm::new();
    let mut types = TypeSection::new();
    types.ty().function([I64; 4], [I64]);
    m.section(&types);
    let mut imports = ImportSection::new();
    imports.import(
        "env",
        "memory",
        wasm_encoder::MemoryType {
            minimum: 1,
            maximum: Some(1),
            shared: true,
            memory64: false,
            page_size_log2: None,
        },
    );
    if linked {
        imports.import("env", "table", table_type(0, None));
    }
    m.section(&imports);
    m.section(FunctionSection::new().function(0));
    m.section(ExportSection::new().export("f", ExportKind::Func, 0));
    let mut code = CodeSection::new();
    body(
        &mut code,
        &[
            LocalGet(0),
            LocalGet(1),
            I64Add,
            LocalGet(2),
            I64Add,
            LocalGet(3),
            I64Add,
            I64Const(n),
            I64Add,
            I32Const(0),
            I64Load8U(wasm_encoder::MemArg {
                offset: 0,
                align: 0,
                target: wasm_encoder::MemArgTarget::Memory(0),
                ordering: None,
            }),
            I64Add,
        ],
    );
    m.section(&code);
    m.finish()
}

#[tokio::test]
async fn task_rebinds_only_live_blocks_and_releases_permits_on_teardown() -> Result<()> {
    let domain = cellule::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            for linked in [false, true] {
                exercise(false, linked).await?;
                exercise(true, linked).await?;
            }
            Ok(())
        })
        .await;
    domain.shutdown().await;
    result?
}

async fn exercise(fast: bool, linked: bool) -> Result<()> {
    let engine = Engine::new(
        Config::new()
            .wasm_threads(true)
            .shared_memory(true)
            .wasm_tail_call(true),
    )?;
    let ram = SharedMemory::new(&engine, MemoryType::shared(1, 1)?)?;
    let mut settings = Settings::new(2)?;
    settings.configure_compiler(&engine, fast)?;
    settings.chaining = linked;
    let settings = Arc::new(settings);
    let mut linker = Linker::new(&engine);
    let vm = link(&mut linker, ram.clone(), settings.clone())?;
    let parked = vm.clone();
    linker.func_wrap("check", "refresh", move |mut c: Caller<'_, Shared>| {
        parked.refresh(&mut c)
    })?;
    let image = kernel(&engine)?;
    let pre = linker.instantiate_pre(&image)?;
    let stop = CancellationToken::new();
    let mut first = Store::new(&engine, Shared::test_task(stop.clone()));
    let mut second = Store::new(&engine, Shared::test_task(stop.clone()));
    let owner = pre.instantiate_async(&mut first).await?;
    let task = pre.instantiate_async(&mut second).await?;
    let compile = owner.get_typed_func::<(i64, i64, i32, i32), i32>(&mut first, "compile")?;
    let free = owner.get_typed_func::<i32, ()>(&mut first, "free")?;
    let refresh = task.get_typed_func::<(), ()>(&mut second, "refresh")?;
    let call = task.get_typed_func::<BlockArgs, i64>(&mut second, "call")?;
    let args = (1, 2, 3, 4);
    let remaining = task.get_global(&mut second, "remaining").unwrap();
    let owner_count = owner.get_global(&mut first, "remaining").unwrap();
    assert_eq!(remaining.get(&mut second).unwrap_i32(), WARMUP);
    assert_eq!(call.call_async(&mut second, args).await?, -1);
    assert_eq!(remaining.get(&mut second).unwrap_i32(), WARMUP - 1);
    assert_eq!(owner_count.get(&mut first).unwrap_i32(), WARMUP);
    for n in [2, 5] {
        let bytes = block(n, linked);
        host::put(&ram, 128, &bytes)?;
        let input = (128, bytes.len() as i64, FIRST as i32, 0);
        assert!(compile.call_async(&mut first, input).await? >= 0);
        refresh.call_async(&mut second, ()).await?;
        if n == 2 {
            // Exercise the exact transition while a valid translation exists.
            for _ in 2..WARMUP {
                assert_eq!(call.call_async(&mut second, args).await?, -1);
            }
            assert_eq!(remaining.get(&mut second).unwrap_i32(), 1);
            assert_eq!(call.call_async(&mut second, args).await?, -1);
            assert_eq!(remaining.get(&mut second).unwrap_i32(), 0);
            assert_eq!(owner_count.get(&mut first).unwrap_i32(), WARMUP);
            assert_eq!(settings.stats().rebound, 0);
            let held = vm
                .bindings
                .clone()
                .try_acquire_many_owned(VM_REBINDINGS as u32)?;
            assert_eq!(call.call_async(&mut second, args).await?, -1);
            assert_eq!(settings.stats().binding_limit, 1);
            assert_eq!(remaining.get(&mut second).unwrap_i32(), 0);
            drop(held);
        }
        // The initial binding and later calls must both see live VM memory.
        for byte in [3, 0] {
            host::put(&ram, 0, &[byte])?;
            assert_eq!(
                call.call_async(&mut second, args).await?,
                10 + n + i64::from(byte)
            );
        }
        assert_eq!(remaining.get(&mut second).unwrap_i32(), 0);
        assert_eq!(settings.stats().rebound, settings.stats().installed);
    }
    // A second boot shares the kernel and aggregate statistics only.
    // The slot is still live in the first VM, even after its budget ran out.
    {
        let mut sibling = Linker::new(&engine);
        let memory = SharedMemory::new(&engine, MemoryType::shared(1, 1)?)?;
        let other = link(&mut sibling, memory, settings.clone())?;
        let refresh_vm = other.clone();
        sibling.func_wrap("check", "refresh", move |mut c: Caller<'_, Shared>| {
            refresh_vm.refresh(&mut c)
        })?;
        let mut store = Store::new(&engine, Shared::test_task(CancellationToken::new()));
        let boot = sibling.instantiate_async(&mut store, &image).await?;
        let dispatch = boot.get_typed_func::<BlockArgs, i64>(&mut store, "call")?;
        let cold = boot.get_global(&mut store, "remaining").unwrap();
        assert_eq!(cold.get(&mut store).unwrap_i32(), WARMUP);
        cold.set(&mut store, wasmtime::Val::I32(0))?;
        assert_eq!(dispatch.call_async(&mut store, args).await?, -1);
        assert_eq!(cold.get(&mut store).unwrap_i32(), 0);
        let pressure = other.charge(VM_NATIVE_BYTES as usize).unwrap();
        assert_eq!(dispatch.call_async(&mut store, args).await?, -1);
        assert_eq!(cold.get(&mut store).unwrap_i32(), MISS_DELAY);
        drop(pressure);
        for remaining in (0..MISS_DELAY).rev() {
            assert_eq!(dispatch.call_async(&mut store, args).await?, -1);
            assert_eq!(cold.get(&mut store).unwrap_i32(), remaining);
        }
        assert_eq!(dispatch.call_async(&mut store, args).await?, -1);
        assert_eq!(cold.get(&mut store).unwrap_i32(), 0);
        assert_eq!(call.call_async(&mut second, args).await?, 15);
    }
    free.call_async(&mut first, FIRST as i32).await?;
    refresh.call_async(&mut second, ()).await?;
    assert_eq!(call.call_async(&mut second, args).await?, -1);
    assert_eq!(settings.stats().rebound, 2);
    assert_eq!(settings.stats().dispatch_tables, if linked { 2 } else { 0 });
    assert_eq!(vm.bindings.available_permits(), VM_REBINDINGS - 2);
    assert!(first.data().slots.bindings.is_none());
    assert_eq!(
        second.data().slots.bindings.as_ref().unwrap().num_permits(),
        2
    );
    stop.cancel();
    assert!(call.call_async(&mut second, args).await.is_err());
    // Both replaced and explicitly freed images survive in both Stores,
    // but each image is charged only once. Only the last drop can refund it.
    let charged = settings.stats().native_bytes - u64::from(VM_NATIVE_BYTES);
    assert!(charged > 0);
    assert_eq!(u64::from(vm.native.load(Relaxed)), charged);
    drop(first);
    assert_eq!(u64::from(vm.native.load(Relaxed)), charged);
    drop(second);
    assert_eq!(vm.native.load(Relaxed), 0);
    assert_eq!(
        settings.stats().native_bytes,
        charged + u64::from(VM_NATIVE_BYTES)
    );
    assert_eq!(vm.bindings.available_permits(), VM_REBINDINGS);
    Ok(())
}

#[tokio::test]
async fn identical_installs_share_code_but_invalidate_old_bindings() -> Result<()> {
    let domain = cellule::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            for linked in [false, true] {
                duplicate_installs(linked, false).await?;
                duplicate_installs(linked, true).await?;
            }
            Ok(())
        })
        .await;
    domain.shutdown().await;
    result?
}

async fn duplicate_installs(linked: bool, shared: bool) -> Result<()> {
    let engine = Engine::new(
        Config::new()
            .wasm_threads(true)
            .shared_memory(true)
            .wasm_tail_call(true),
    )?;
    let mut settings = Settings::new(4)?;
    if shared {
        assert!(settings.enable_cache(0).is_err());
        assert!(settings.enable_cache(VM_NATIVE_BYTES as usize + 1).is_err());
        settings.enable_cache(VM_NATIVE_BYTES as usize)?;
    }
    settings.configure_compiler(&engine, false)?;
    settings.chaining = linked;
    let settings = Arc::new(settings);
    let kernel = kernel(&engine)?;
    let bytes = block(4, linked);
    for boot in 0..2 {
        let ram = SharedMemory::new(&engine, MemoryType::shared(1, 1)?)?;
        let mut linker = Linker::new(&engine);
        let vm = link(&mut linker, ram.clone(), settings.clone())?;
        let parked = vm.clone();
        linker.func_wrap("check", "refresh", move |mut c: Caller<'_, Shared>| {
            parked.refresh(&mut c)
        })?;
        let pre = linker.instantiate_pre(&kernel)?;
        let task = || Store::new(&engine, Shared::test_task(CancellationToken::new()));
        let (mut owner, mut peer) = (task(), task());
        let first = pre.instantiate_async(&mut owner).await?;
        let second = pre.instantiate_async(&mut peer).await?;

        type Request = (i64, i64, i32, i32);
        let install = first.get_typed_func::<Request, i32>(&mut owner, "compile")?;
        let bind = second.get_typed_func::<Request, i32>(&mut peer, "compile")?;
        let refresh = second.get_typed_func::<(), ()>(&mut peer, "refresh")?;
        let free = first.get_typed_func::<i32, ()>(&mut owner, "free")?;
        let call = first.get_typed_func::<BlockArgs, i64>(&mut owner, "call")?;
        host::put(&ram, 128, &bytes)?;
        let input = |slot: u32| (128, bytes.len() as i64, slot as i32, 0);
        let before = settings.stats();
        for slot in [FIRST, FIRST + 1] {
            assert!(install.call_async(&mut owner, input(slot)).await? >= 0);
            let request = (0, 0, slot as i32, super::super::jit_stubs::BIND);
            assert_eq!(bind.call_async(&mut peer, request).await?, 1);
        }
        let charge = vm.native.load(Relaxed);
        assert!(charge > 0);
        assert_eq!(
            settings.stats().native_bytes - before.native_bytes,
            u64::from(charge)
        );
        assert_eq!(settings.stats().reused - before.reused, 1);
        // Both VM boots have independent RAM, function tables, and native
        // charges. Only a second boot with explicit opt-in can hit this cache.
        host::put(&ram, 0, &[boot + 10])?;
        assert_eq!(
            call.call_async(&mut owner, (1, 2, 3, 4)).await?,
            24 + i64::from(boot)
        );
        assert_eq!(
            settings.stats().cache_hits - before.cache_hits,
            u64::from(shared && boot == 1)
        );
        assert_eq!(settings.stats().cache_bytes > 0, shared);
        // A refused new image must not block a live hit. A miss still
        // waits for room without consuming the last install attempt.
        let pressure = if boot == 1 {
            let full = vm.charge((VM_NATIVE_BYTES - charge) as usize).unwrap();
            assert!(vm.charge(1).is_none());
            host::put(&ram, 128, &block(7, linked))?;
            assert_eq!(install.call_async(&mut owner, input(FIRST)).await?, -1);
            host::put(&ram, 128, &bytes)?;
            Some(full)
        } else {
            None
        };
        // Even byte-identical replacement must invalidate the old instance.
        assert!(install.call_async(&mut owner, input(FIRST)).await? >= 0);
        refresh.call_async(&mut peer, ()).await?;
        assert!(!peer.data().slots.entries.contains_key(&FIRST));
        assert!(peer.data().slots.entries.contains_key(&(FIRST + 1)));
        assert_eq!(settings.stats().reused - before.reused, 2);
        if pressure.is_some() {
            assert_eq!(vm.native.load(Relaxed), VM_NATIVE_BYTES);
        }
        drop(pressure);
        assert_eq!(vm.native.load(Relaxed), charge);
        // Changing one immediate must compile a distinct image.
        host::put(&ram, 128, &block(7, linked))?;
        host::put(&ram, 0, &[boot])?;
        assert!(install.call_async(&mut owner, input(FIRST)).await? >= 0);
        assert_eq!(
            call.call_async(&mut owner, (1, 2, 3, 4)).await?,
            17 + i64::from(boot)
        );
        assert!(vm.native.load(Relaxed) > charge);
        assert_eq!(
            settings.stats().cache_hits - before.cache_hits,
            2 * u64::from(shared && boot == 1)
        );
        assert_eq!(install.call_async(&mut owner, input(FIRST)).await?, -1);
        assert_eq!(
            settings.stats().source_bytes - before.source_bytes,
            4 * bytes.len() as u64
        );
        for slot in [FIRST, FIRST + 1] {
            free.call_async(&mut owner, slot as i32).await?;
        }
        refresh.call_async(&mut peer, ()).await?;
        assert!(peer.data().slots.entries.is_empty());
        drop(owner);
        assert_eq!(vm.native.load(Relaxed), charge);
        drop(peer);
        assert_eq!(vm.native.load(Relaxed), 0);
        assert!(vm
            .compiled
            .lock()
            .unwrap()
            .values()
            .all(|image| image.upgrade().is_none()));
    }
    Ok(())
}

#[test]
fn pressure_reclaims_only_unique_unbound_images_by_binding_frequency() -> Result<()> {
    let vm = Machine::new(Arc::new(Settings::new(8)?));
    let engine = Engine::new(Config::new().wasm_tail_call(true))?;
    let module = kernel(&engine)?;
    let unit = VM_NATIVE_BYTES as usize / 4;
    let slot = |count, image| {
        Arc::new(Translation {
            bind_count: AtomicU64::new(count),
            image,
        })
    };
    for (index, count) in [1, 2, 5, 4].into_iter().enumerate() {
        let image = Arc::new(Compiled {
            chained: false,
            code: Code::WithTable(module.clone()),
            entry: module.get_export_index("call").unwrap(),
            _charge: vm.charge(unit).unwrap(),
        });
        vm.replace(FIRST + index as u32, Some(slot(count, image)));
    }
    let lookup = |index: usize| vm.dispatch.lock().unwrap().live[index].clone();
    let bound = lookup(0).unwrap();
    vm.replace(FIRST + 4, Some(slot(3, lookup(1).unwrap().image.clone())));
    assert!(vm.charge(3 * unit).is_none());
    assert_eq!(vm.settings.stats().evicted, 0);
    let charge = vm.charge(unit).unwrap();
    assert!(lookup(3).is_none());
    for i in [0, 1, 2, 4] {
        assert!(lookup(i).is_some());
    }
    assert_eq!(vm.settings.stats().evicted, 1);
    assert_eq!(vm.native.load(Relaxed), VM_NATIVE_BYTES);
    drop(bound);
    drop(charge);
    let _next = vm.charge(unit * 3).unwrap();
    assert!(lookup(0).is_none() && lookup(2).is_none());
    assert!(lookup(1).is_some() && lookup(4).is_some());
    assert_eq!(vm.settings.stats().evicted, 3);
    assert_eq!(vm.settings.stats().exhausted, 1);
    assert_eq!(vm.changes.load(Relaxed), 0);
    Ok(())
}

#[test]
fn reserve_only_retires_unbound_images_without_reuse() -> Result<()> {
    let vm = Machine::new(Arc::new(Settings::new(8)?));
    let engine = Engine::new(Config::new().wasm_tail_call(true))?;
    let module = kernel(&engine)?;
    let unit = 128 * 1024;
    let full = VM_NATIVE_BYTES as usize;
    let _busy = vm.charge(full - NATIVE_HEADROOM - 2 * unit).unwrap();
    let slot = |count| {
        Arc::new(Translation {
            bind_count: AtomicU64::new(count),
            image: Arc::new(Compiled {
                chained: false,
                code: Code::WithTable(module.clone()),
                entry: module.get_export_index("call").unwrap(),
                _charge: vm.charge(unit).unwrap(),
            }),
        })
    };
    let bound = slot(1);
    vm.replace(FIRST, Some(bound.clone()));
    vm.replace(FIRST + 1, Some(slot(2)));
    // Pinned and rebound translations can spend the reserve.
    let burst = vm.charge(unit).unwrap();
    assert_eq!(
        vm.native.load(Relaxed) as usize,
        full - NATIVE_HEADROOM + unit
    );
    assert_eq!(vm.settings.stats().evicted, 0);
    drop(burst);
    drop(bound);
    let _next = vm.charge(unit).unwrap();
    assert_eq!(vm.native.load(Relaxed) as usize, full - NATIVE_HEADROOM);
    assert_eq!(vm.settings.stats().evicted, 1);
    assert_eq!(vm.settings.stats().exhausted, 0);
    let dispatch = vm.dispatch.lock().unwrap();
    assert!(dispatch.live[0].is_none());
    assert!(dispatch.live[1].is_some());
    Ok(())
}
