// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::unkernel::wasm::dirty;
use wasmtime::{Config, Engine, Linker, MemoryType, Module, Store};

// Run actual Wasm stores and bulk operations through the kernel rewriter.
fn write_guest(
    marks: dirty::Marks,
    engine: &Engine,
    ram: &SharedMemory,
    flags: Option<&SharedMemory>,
) -> Result<()> {
    use wasm_encoder::{
        CodeSection, ExportKind, ExportSection, Function, ImportSection, Instruction::*, MemArg,
        MemArgTarget, TypeSection,
    };
    let mut module = wasm_encoder::Module::new();
    let mut types = TypeSection::new();
    types.ty().function([], []);
    module.section(&types);
    let mut imports = ImportSection::new();
    for name in std::iter::once("ram").chain(flags.map(|_| "flags")) {
        imports.import(
            "env",
            name,
            wasm_encoder::MemoryType {
                minimum: 1,
                maximum: Some(1),
                memory64: false,
                shared: true,
                page_size_log2: None,
            },
        );
    }
    module.section(&imports);
    module.section(wasm_encoder::FunctionSection::new().function(0));
    module.section(ExportSection::new().export("run", ExportKind::Func, 0));
    let mut f = Function::new([(1, wasm_encoder::ValType::I64)]);
    for op in [
        I64Const((1 << 32) + 7 * 4096 + 4095),
        LocalSet(0),
        LocalGet(0),
        I32WrapI64,
        I64Const(1),
        I64Store(MemArg {
            offset: 0,
            align: 0,
            target: MemArgTarget::Memory(0),
            ordering: None,
        }),
        LocalGet(0),
        I32WrapI64,
        I64Const(2),
        I64Store(MemArg {
            offset: 4088,
            align: 0,
            target: MemArgTarget::Memory(0),
            ordering: None,
        }),
        I32Const(4085),
        I64Const(-1),
        I64Store(MemArg {
            offset: 8,
            align: 3,
            target: MemArgTarget::Memory(0),
            ordering: None,
        }),
        I32Const(3 * 4096),
        I32Const(0),
        I32Const(4096),
        MemoryFill(0),
        I32Const(6 * 4096 - 1),
        I32Const(4093),
        I32Const(8),
        MemoryCopy {
            src_mem: 0,
            dst_mem: 0,
        },
        I32Const(10 * 4096),
        I64Const(0x1111111111111111),
        I64Const(42),
        I64AtomicRmwCmpxchg(MemArg {
            offset: 0,
            align: 3,
            target: MemArgTarget::Memory(0),
            ordering: None,
        }),
        Drop,
        I32Const(11 * 4096),
        I32Const(3),
        I32AtomicRmw8AddU(MemArg {
            offset: 0,
            align: 0,
            target: MemArgTarget::Memory(0),
            ordering: None,
        }),
        Drop,
        // At the fold boundary even a base at the end of a page
        // reaches only the second flag. Beyond it we need the full add.
        I32Const(4095),
        I64Const(-1),
        I64Store(MemArg {
            offset: 12 * 4096 + 4088,
            align: 0,
            target: MemArgTarget::Memory(0),
            ordering: None,
        }),
        I32Const(4095),
        I64Const(-1),
        I64Store(MemArg {
            offset: 13 * 4096 + 4095,
            align: 0,
            target: MemArgTarget::Memory(0),
            ordering: None,
        }),
        I32Const(65536),
        I32Const(0),
        I32Const(0),
        MemoryFill(0),
        End,
    ] {
        f.instruction(&op);
    }
    let mut code = CodeSection::new();
    let raw = f.into_raw_body();
    let body = wasmparser::FunctionBody::new(wasmparser::BinaryReader::new(&raw, 0));
    dirty::instrument(body, 0, marks, &mut code)?;
    module.section(&code);
    let module = Module::new(engine, module.finish())?;
    let mut store = Store::new(engine, ());
    let mut linker = Linker::new(engine);
    linker.define(&store, "env", "ram", ram.clone())?;
    if let Some(flags) = flags {
        linker.define(&store, "env", "flags", flags.clone())?;
    }
    let guest = linker.instantiate(&mut store, &module)?;
    guest
        .get_typed_func::<(), ()>(&mut store, "run")?
        .call(&mut store, ())?;
    Ok(())
}

fn compare(
    tracker: &mut Tracker,
    ram: &SharedMemory,
    flags: &SharedMemory,
    free: &[u8],
    bits: usize,
) -> Result<Memory> {
    let captured = tracker.capture(
        ram,
        Some(flags),
        if bits > 0 { 12 * PAGE } else { 0 },
        bits,
        None,
    )?;
    let mut actual = Vec::new();
    captured.encode(&mut actual)?;
    let mut expected = Vec::new();
    Memory::full(ram, free, bits, None)?.encode(&mut expected)?;
    assert_eq!(actual.iter().zip(&expected).position(|(a, b)| a != b), None);
    assert_eq!(actual.len(), expected.len());
    Ok(captured)
}

#[test]
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn direct_capture_spans_windows_and_private_backing_has_bounds() -> Result<()> {
    let engine = Engine::new(Config::new().shared_memory(true).wasm_threads(true))?;
    let ram = SharedMemory::new(&engine, MemoryType::shared(4, 4)?)?;
    let flags = SharedMemory::new(&engine, MemoryType::shared(1, 1)?)?;
    let end = ram.data_size();
    host::put(&ram, ZERO.len() - 1, &[1, 2, 3])?;
    host::put(&ram, end - 1, &[7])?;
    let mut tracker = Tracker::default();
    let saved = tracker.capture(&ram, Some(&flags), 0, 0, None)?;
    ensure!(saved.image.is_some());
    ensure!(saved.retained() == 3 * PAGE);
    ensure!(saved.read_bytes == end && saved.reused_bytes == 0);
    assert_eq!(saved, Memory::full(&ram, &[], 0, None)?);
    host::put(&ram, end - 1, &[8])?;
    ensure!(saved.image.as_ref().unwrap().data[end - 1] == 7);
    let mut builder = cow::Builder::new(end).unwrap();
    builder.write(PAGE, &[1, 2]).unwrap();
    assert!(builder.write(PAGE + 1, &[3]).is_none());
    assert!(builder.write(usize::MAX, &[4]).is_none());
    assert!(builder.write(end - 1, &[1, 2]).is_none());
    Ok(())
}

#[test]
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn compute_shares_the_base_but_scans_every_fork_independently() -> Result<()> {
    use crate::unkernel::{governor::test_account, RuntimeLimits};
    let engine = Engine::new(Config::new().shared_memory(true).wasm_threads(true))?;
    let memory = || SharedMemory::new(&engine, MemoryType::shared(16, 16)?);
    let source = memory()?;
    let account = test_account(RuntimeLimits::default().checkpoint_memory_mib(1))?;
    host::put(&source, 0, &vec![11; 768 << 10])?;
    let mut base = Tracker::compute().capture(&source, None, 0, 0, Some(account.clone()))?;
    // A separate copy during template preparation would exceed this budget.
    let image = base.image.clone().expect("direct compute capture");
    base.freeze()?;
    assert!(Arc::ptr_eq(&image, base.image.as_ref().unwrap()));
    let (left, right) = (memory()?, memory()?);
    let mut tracker = Tracker::compute();
    // SAFETY: the source and both fresh destinations have no running CPUs.
    unsafe {
        base.restore(&left, 0, None, &mut tracker)?;
        base.restore(&right, 0, None, &mut Tracker::compute())?;
    }
    assert!(tracker.image.upgrade().is_none());
    host::put(&left, PAGE, &[0; PAGE])?;
    host::put(&left, (800 << 10) - 1, &[8, 9])?;
    let updated = tracker.capture(&left, None, 0, 0, None)?;
    assert_eq!(updated.read_bytes, left.data_size());
    assert_eq!(updated.reused_bytes, 0);
    assert_eq!(updated, Memory::full(&left, &[], 0, None)?);
    assert_eq!(base, Memory::full(&right, &[], 0, None)?);
    let patch = base.difference(&updated)?;
    let merged = base.apply(&patch)?;
    assert!(!merged.overlay.is_empty());
    let recovered = memory()?;
    // SAFETY: the destination is fresh and exclusively owned.
    unsafe {
        merged.restore(&recovered, 0, None, &mut Tracker::compute())?;
    }
    assert_eq!(updated, Memory::full(&recovered, &[], 0, None)?);
    drop((merged, patch, image, base));
    Pages::new(Some(account)).grow(1 << 20)?;
    Ok(())
}

#[test]
fn compute_recapture_shares_only_equal_pages_with_the_same_budget() -> Result<()> {
    use crate::unkernel::{governor::test_account, ResourceLimit, RuntimeLimits};
    let account = test_account(RuntimeLimits::default().checkpoint_memory_mib(1))?;
    let engine = Engine::new(Config::new().shared_memory(true).wasm_threads(true))?;
    let memory = || SharedMemory::new(&engine, MemoryType::shared(16, 16)?);
    let source = memory()?;
    let original = vec![3; 768 << 10];
    host::put(&source, 0, &original)?;
    let mut parent = Tracker::compute();
    let capture = |tracker: &mut Tracker, ram: &SharedMemory| {
        tracker.capture(ram, None, 0, 0, Some(account.clone()))
    };
    let base = capture(&mut parent, &source)?;
    let image = base.image.as_ref().unwrap();
    let child = memory()?;
    let mut fork = Tracker::compute();
    // SAFETY: the new child is exclusively owned and has no running CPUs.
    unsafe {
        base.restore(&child, 0, None, &mut fork)?;
    }
    host::put(&source, PAGE, &[4])?;
    host::put(&child, PAGE, &[0; PAGE])?;
    host::put(&child, ZERO.len() - 1, &[5, 6])?;
    host::put(&child, original.len(), &[7])?;
    // A full second backing would exceed the account, even for one fork.
    let changed = capture(&mut parent, &source)?;
    let saved = capture(&mut fork, &child)?;
    for (state, ram) in [(&changed, &source), (&saved, &child)] {
        assert_eq!(state.read_bytes, ram.data_size());
        assert_eq!(state.reused_bytes, 0);
        assert_eq!(state.runs[0].1.as_ptr(), image.data.as_ptr());
        let delta = base.workspace_delta(state)?.unwrap();
        let mut restored = Vec::new();
        base.apply(&delta)?.encode(&mut restored)?;
        assert_eq!(restored, host::read(ram, 0, ram.data_size())?);
    }
    // A free page may contain stale bytes. Dropping the free bit makes
    // the same bytes visible on the following scan without a guest store.
    let map = child.data_size() - 1;
    host::put(&child, map, &[1])?;
    let free = fork.capture(&child, None, map, 1, Some(account.clone()))?;
    assert_eq!(free.read_bytes, child.data_size() - PAGE);
    assert!(free.chunks().all(|(at, _)| at != 0));
    host::put(&child, map, &[0])?;
    let again = capture(&mut fork, &child)?;
    assert!(again.chunks().eq(saved.chunks()));
    // A different governor must pay for its own complete capture.
    let other = test_account(RuntimeLimits::default().checkpoint_memory_mib(1))?;
    let mut held = Pages::new(Some(other.clone()));
    held.grow(512 << 10)?;
    assert_eq!(
        fork.capture(&child, None, 0, 0, Some(other))
            .unwrap_err()
            .downcast_ref(),
        Some(&ResourceLimit::CheckpointMemory)
    );
    drop((free, again, changed, base));
    assert_eq!(saved.runs[0].1[0], 3);
    assert!(Pages::new(Some(account.clone())).grow(1 << 20).is_err());
    drop(saved);
    Pages::new(Some(account.clone())).grow(1 << 20)?;
    // Neither tracker keeps a discarded generation alive.
    let fresh = capture(&mut fork, &child)?;
    assert!(fresh.image.is_some());
    assert_eq!(fresh, Memory::full(&child, &[], 0, None)?);
    Ok(())
}

#[test]
fn compute_rebase_detaches_borrowed_runs_within_one_new_image_budget() -> Result<()> {
    use crate::unkernel::{governor::test_account, ResourceLimit, RuntimeLimits};
    let engine = Engine::new(Config::new().shared_memory(true).wasm_threads(true))?;
    let ram = SharedMemory::new(&engine, MemoryType::shared(16, 16)?)?;
    let account = test_account(RuntimeLimits::default().checkpoint_memory_mib(1))?;
    let mut tracker = Tracker::compute();
    host::put(&ram, 0, &vec![1; 448 << 10])?;
    let base = tracker.capture(&ram, None, 0, 0, Some(account.clone()))?;
    host::put(&ram, 128 << 10, &vec![2; 320 << 10])?;
    let mut next = tracker.capture(&ram, None, 0, 0, Some(account.clone()))?;
    assert!(base.workspace_delta(&next)?.is_none());
    assert_eq!(base.runs[0].1.as_ptr(), next.runs[0].1.as_ptr());
    // There is only space for the first of the two borrowed 64 KiB runs.
    let mut other = Pages::new(Some(account.clone()));
    other.grow(160 << 10)?;
    assert_eq!(
        next.freeze().unwrap_err().downcast_ref(),
        Some(&ResourceLimit::CheckpointMemory)
    );
    assert_eq!(base.runs[0].1.as_ptr(), next.runs[0].1.as_ptr());
    drop(other);
    next.freeze()?;
    assert_ne!(base.runs[0].1.as_ptr(), next.runs[0].1.as_ptr());
    assert!(next.image.is_none());
    assert_eq!(base.runs.last().unwrap().1[0], 1);
    drop(base);
    Pages::new(Some(account.clone())).grow(576 << 10)?;
    let cpu = SharedMemory::new(&engine, MemoryType::shared(16, 16)?)?;
    // SAFETY: this is a fresh allocation before starting any CPUs.
    unsafe {
        next.restore(&cpu, 0, None, &mut Tracker::compute())?;
    }
    assert_eq!(
        host::read(&cpu, 0, cpu.data_size())?,
        host::read(&ram, 0, ram.data_size())?
    );
    drop(next);
    Pages::new(Some(account)).grow(1 << 20)?;
    Ok(())
}

#[test]
fn untracked_hardware_ram_never_opts_into_private_mappings() -> Result<()> {
    let engine = Engine::new(Config::new().shared_memory(true).wasm_threads(true))?;
    let memory = || SharedMemory::new(&engine, MemoryType::shared(1, 1)?);
    let ram = memory()?;
    host::put(&ram, PAGE, &[43; PAGE])?;
    let mut pinned = Tracker::default();
    assert!(!pinned.can_remap(None));
    let mut saved = pinned.capture(&ram, None, 0, 0, None)?;
    assert!(saved.image.is_none());
    // Even a frozen template from a remappable peer must use the copy path.
    saved.freeze()?;
    let dest = memory()?;
    host::put(&dest, 0, &[42; PAGE])?;
    // SAFETY: the destination is fresh and not running.
    unsafe {
        saved.restore(&dest, PAGE, None, &mut pinned)?;
    }
    assert_eq!(Memory::full(&dest, &[], 0, None)?, saved);
    assert!(pinned.image.upgrade().is_none());
    Ok(())
}

#[test]
fn dirty_and_full_captures_agree_across_cow_siblings_and_reuse() -> Result<()> {
    let engine = Engine::new(
        Config::new()
            .shared_memory(true)
            .wasm_threads(true)
            .wasm_multi_memory(true),
    )?;
    let memory = || SharedMemory::new(&engine, MemoryType::shared(1, 1)?);
    let source = memory()?;
    let flags = memory()?;
    let mut parent = Tracker::default();
    host::put(&source, 0, &[17; 65536])?;
    host::put(&source, 12 * PAGE, &[1 << 4])?;
    let base = compare(&mut parent, &source, &flags, &[1 << 4], 8)?;
    assert!(base.image.is_some());
    // Linux can reuse a page it marked free without writing it.
    compare(&mut parent, &source, &flags, &[], 0)?;
    let (a, b) = (memory()?, memory()?);
    let (fa, fb) = (memory()?, memory()?);
    let (mut ta, mut tb) = (Tracker::default(), Tracker::default());
    // SAFETY: both fresh fixed allocations are exclusively owned here.
    unsafe {
        base.restore(&a, 0, Some(&fa), &mut ta)?;
        base.restore(&b, 0, Some(&fb), &mut tb)?;
    }
    write_guest(dirty::Marks::Exact, &engine, &a, Some(&fa))?;
    dirty::write(&a, Some(&fa), 9 * PAGE - 2, &[21; 5])?;
    assert_eq!(
        host::read(&fa, 0, 12)?,
        [1, 1, 0, 1, 0, 1, 1, 1, 1, 1, 1, 1]
    );
    assert_eq!(host::read(&fa, 12, 4)?, [0, 1, 1, 1]);
    assert_eq!(host::read(&a, 10 * PAGE, 8)?, 42u64.to_le_bytes());
    assert_eq!(host::read(&a, 11 * PAGE, 1)?, [20]);
    assert_eq!(host::read(&b, 4093, 8)?, [17; 8]);
    assert_eq!(host::read(&a, 4093, 8)?, [255; 8]);
    assert_eq!(host::read(&a, 4 * PAGE, 4)?, [0; 4]);
    let saved = compare(&mut ta, &a, &fa, &[], 0)?;
    let clean = saved.chunks().find(|(p, _)| *p == 2 * PAGE).unwrap().1;
    assert_eq!(
        clean.as_ptr(),
        base.image.as_ref().unwrap().data[2 * PAGE..].as_ptr()
    );
    dirty::write(&a, Some(&fa), 12 * PAGE, &[1 << 2])?;
    let latest = compare(&mut ta, &a, &fa, &[1 << 2], 8)?;
    let restored = base.apply(&base.difference(&latest)?)?;
    let c = memory()?;
    let fc = memory()?;
    let mut tc = Tracker::default();
    host::put(&fc, 0, &[9; 17])?;
    // SAFETY: c has not been handed to a guest.
    unsafe {
        restored.restore(&c, 0, Some(&fc), &mut tc)?;
    }
    let mut expected = vec![0; 16];
    for (at, patch) in &restored.overlay {
        expected[at / PAGE..(at + patch.len()).div_ceil(PAGE)].fill(1);
    }
    assert_eq!(expected[2], 1); // Explicit erasure of a previously live page.
    assert!(expected.contains(&0));
    assert_eq!(host::read(&fc, 0, 16)?, expected);
    assert_eq!(host::read(&fc, 16, 1)?, [9]); // Paired-mark sentinel.
    assert_eq!(host::read(&c, 2 * PAGE, PAGE)?, vec![0; PAGE]);
    assert_eq!(host::read(&c, 3 * PAGE, PAGE)?, vec![0; PAGE]);
    compare(&mut tc, &c, &fc, &[], 0)?;
    drop(restored);
    drop(base);
    compare(&mut tb, &b, &fb, &[], 0)?;
    Ok(())
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn capture_needs_only_one_backing_and_releases_partial_reservations() -> Result<()> {
    use crate::unkernel::{governor::test_account, ResourceLimit, RuntimeLimits};
    let account = test_account(RuntimeLimits::default().checkpoint_memory_mib(1))?;
    let engine = Engine::new(Config::new().shared_memory(true).wasm_threads(true))?;
    let ram = SharedMemory::new(&engine, MemoryType::shared(16, 16)?)?;
    let flags = SharedMemory::new(&engine, MemoryType::shared(1, 1)?)?;
    let payload = vec![17; 768 << 10];
    host::put(&ram, 0, &payload)?;
    let capture = || Tracker::default().capture(&ram, Some(&flags), 0, 0, Some(account.clone()));
    let saved = capture()?;
    assert!(saved.image.is_some());
    assert_eq!(saved.retained(), payload.len());
    let mut wire = Vec::new();
    saved.encode(&mut wire)?;
    assert_eq!(&wire[..payload.len()], &payload);
    assert!(wire[payload.len()..].iter().all(|b| *b == 0));
    assert_eq!(
        capture().unwrap_err().downcast_ref(),
        Some(&ResourceLimit::CheckpointMemory)
    );
    drop(saved);
    Pages::new(Some(account)).grow(1 << 20)?;
    Ok(())
}

#[test]
fn paired_store_marks_cover_unaligned_writes_and_preserve_neighbors() -> Result<()> {
    let engine = Engine::new(
        Config::new()
            .shared_memory(true)
            .wasm_threads(true)
            .wasm_multi_memory(true),
    )?;
    let ram = SharedMemory::new(&engine, MemoryType::shared(1, 1)?)?;
    let flags = SharedMemory::new(&engine, MemoryType::shared(1, 1)?)?;
    let mut tracker = Tracker::default();
    let base = compare(&mut tracker, &ram, &flags, &[], 0)?;
    write_guest(dirty::Marks::Paired, &engine, &ram, Some(&flags))?;
    assert_eq!(
        host::read(&flags, 0, 12)?,
        [1, 1, 0, 1, 0, 1, 1, 1, 1, 0, 1, 1]
    );
    assert_eq!(host::read(&flags, 12, 4)?, [1, 1, 1, 1]);
    assert_eq!(host::read(&ram, 8 * PAGE - 1, 8)?, 1u64.to_le_bytes());
    assert_eq!(host::read(&ram, 9 * PAGE - 9, 8)?, 2u64.to_le_bytes());
    assert_eq!(host::read(&ram, 14 * PAGE - 9, 8)?, [255; 8]);
    assert_eq!(host::read(&ram, 15 * PAGE - 2, 8)?, [255; 8]);
    let changed = compare(&mut tracker, &ram, &flags, &[], 0)?;
    assert_ne!(base, changed);
    Ok(())
}

#[test]
fn compute_restores_atomic_stores_and_holes_without_a_dirty_memory() -> Result<()> {
    let engine = Engine::new(Config::new().shared_memory(true).wasm_threads(true))?;
    let memory = || SharedMemory::new(&engine, MemoryType::shared(1, 1)?);
    let ram = memory()?;
    host::put(&ram, 0, &[17; 65536])?;
    write_guest(dirty::Marks::FullScan, &engine, &ram, None)?;
    assert_eq!(host::read(&ram, 10 * PAGE, 8)?, 42u64.to_le_bytes());
    assert_eq!(host::read(&ram, 3 * PAGE, PAGE)?, vec![0; PAGE]);
    let saved = Tracker::compute().capture(&ram, None, 0, 0, None)?;
    assert_eq!(saved.read_bytes, ram.data_size());
    assert_eq!(saved.reused_bytes, 0);
    let child = memory()?;
    // Model an initialized kernel with nonzero data in the saved hole.
    host::put(&child, 3 * PAGE, &[1; PAGE])?;
    // SAFETY: child is a fresh allocation without any executing guest.
    unsafe {
        saved.restore(&child, 4 * PAGE, None, &mut Tracker::compute())?;
    }
    assert_eq!(host::read(&ram, 0, 65536)?, host::read(&child, 0, 65536)?);
    host::put(&child, 10 * PAGE, &[0; 8])?;
    assert_eq!(host::read(&ram, 10 * PAGE, 8)?, 42u64.to_le_bytes());
    Ok(())
}

#[test]
fn serial_field_stores_reuse_flags_only_within_a_straight_line() -> Result<()> {
    use wasm_encoder::{CodeSection, Function, Instruction::*, MemArg, MemArgTarget, ValType};
    // Each case is a valid function body with two i32 locals. Place the
    // first field at a page boundary and vary the following instruction.
    for (between, local, offset, expected) in [
        (vec![], 0, 4088, 1),
        (vec![], 0, 4089, 2),
        (vec![], 0, 4096, 2),
        (vec![], 1, 8, 2),
        (vec![I32Const(8192), LocalSet(0)], 0, 8, 2),
        (vec![Block(wasm_encoder::BlockType::Empty), End], 0, 8, 2),
        (vec![Call(0)], 0, 8, 2),
    ] {
        let store = |offset| {
            I64Store(MemArg {
                offset,
                align: 0,
                target: MemArgTarget::Memory(0),
                ordering: None,
            })
        };
        let mut f = Function::new([(2, ValType::I32)]);
        for op in [LocalGet(0), I64Const(1), store(0)]
            .into_iter()
            .chain(between)
            .chain([LocalGet(local), I64Const(2), store(offset), End])
        {
            f.instruction(&op);
        }
        let raw = f.into_raw_body();
        for marks in [dirty::Marks::Paired, dirty::Marks::Exact] {
            let mut code = CodeSection::new();
            let body = wasmparser::FunctionBody::new(wasmparser::BinaryReader::new(&raw, 0));
            dirty::instrument(body, 0, marks, &mut code)?;
            let mut module = wasm_encoder::Module::new();
            module.section(wasm_encoder::FunctionSection::new().function(0));
            module.section(&code);
            let (mut stores, mut flags) = (0, 0);
            for item in wasmparser::Parser::new(0).parse_all(&module.finish()) {
                if let wasmparser::Payload::CodeSectionEntry(body) = item? {
                    for op in body.get_operators_reader()? {
                        match op? {
                            wasmparser::Operator::I64Store { .. } => stores += 1,
                            wasmparser::Operator::I32Store16 { .. }
                            | wasmparser::Operator::I32Store8 { .. } => flags += 1,
                            _ => {}
                        }
                    }
                }
            }
            assert_eq!(stores, 2);
            assert_eq!(
                flags,
                if marks == dirty::Marks::Paired {
                    expected
                } else {
                    4
                }
            );
        }
    }
    Ok(())
}

#[test]
fn rewritten_pages_share_the_charged_base_across_repeated_captures() -> Result<()> {
    use crate::unkernel::{governor::test_account, RuntimeLimits};
    let account = test_account(RuntimeLimits::default().checkpoint_memory_mib(1))?;
    let engine = Engine::new(Config::new().shared_memory(true).wasm_threads(true))?;
    let ram = SharedMemory::new(&engine, MemoryType::shared(16, 16)?)?;
    let flags = SharedMemory::new(&engine, MemoryType::shared(1, 1)?)?;
    let mut tracker = Tracker::default();
    let original = vec![7; 768 << 10];
    host::put(&ram, 0, &original)?;
    let base = tracker.capture(&ram, Some(&flags), 0, 0, Some(account.clone()))?;
    let backing = base.image.as_ref().unwrap();
    dirty::write(&ram, Some(&flags), 0, &original)?;
    dirty::write(&ram, Some(&flags), PAGE, &[8])?;
    dirty::write(&ram, Some(&flags), 3 * PAGE, &[0; PAGE])?;
    dirty::write(&ram, Some(&flags), original.len(), &[9])?;
    // A second copy of the marked range cannot fit under this governor.
    let changed = tracker.capture(&ram, Some(&flags), 0, 0, Some(account.clone()))?;
    assert_eq!(changed.runs[0].1.as_ptr(), backing.data.as_ptr());
    assert_eq!(changed.read_bytes, original.len() + PAGE);
    let mut wire = Vec::new();
    changed.encode(&mut wire)?;
    assert_eq!(wire, host::read(&ram, 0, ram.data_size())?);
    dirty::write(&ram, Some(&flags), 0, &original)?;
    dirty::write(&ram, Some(&flags), original.len(), &[0])?;
    let reverted = tracker.capture(&ram, Some(&flags), 0, 0, Some(account.clone()))?;
    assert_eq!(reverted, base);
    drop((base, reverted));
    assert_eq!(changed.runs[0].1[0], 7);
    assert!(Pages::new(Some(account.clone())).grow(1 << 20).is_err());
    drop(changed);
    Pages::new(Some(account)).grow(1 << 20)?;
    Ok(())
}
