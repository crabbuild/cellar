// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Lazy kwemu block binding for the pinned single-CPU kernel. A Store
//! starts with the kernel's own stubs. Once the task is warm, ask whether
//! this VM still owns a translation for the slot. A miss executes the original
//! stub, including its last_stub write and interpreter handoff.
//!
//! The zero-length request with a negative flag is private to this rewrite.
//! It reuses the existing import so no function indices need renumbering.
use super::jit_dispatch::{END, FIRST};
use anyhow::{ensure, Context as _, Result};
use wasm_encoder::{BlockType, Encode, Instruction::*};
use wasmparser::{ElementItems, ElementKind, Operator, Parser, Payload, TypeRef, ValType};

pub(super) const BIND: i32 = -1;
pub(super) const MISS_DELAY: i32 = 64;

// Short-lived tasks can spend more time instantiating other tasks' blocks
// than they save running them. Count stub calls in Wasm without entering
// the host. Direct installs and already-bound calls bypass this counter.
pub(super) const WARMUP: i32 = 1280;

// The digest-pinned serial kernel updates the promotion threshold in
// this defined function after a successful kw_host_jit_compile. Require
// more execution before replacing a region with another native image.
// Keep kwemu's cost multiplier, saturation and overflow check intact.
const TRANSLATE: u32 = 15_708;
const PROMOTION_THRESHOLD: i32 = 160 * 1024;

fn retune_promotion(body: &[u8], compile: u32) -> Result<Vec<u8>> {
    let function = wasmparser::FunctionBody::new(wasmparser::BinaryReader::new(body, 0));
    let mut reader = function.get_operators_reader()?;
    let mut called = false;
    let mut out = body.to_vec();
    let mut value = Vec::new();
    I32Const(PROMOTION_THRESHOLD).encode(&mut value);
    let mut count = 0;
    while !reader.eof() {
        let start = reader.original_position() as usize;
        match reader.read()? {
            Operator::Call { function_index } if function_index == compile => called = true,
            Operator::I32Const { value: 131_072 } if called => {
                let end = reader.original_position() as usize;
                ensure!(
                    end - start == value.len()
                        && matches!(
                            (count, reader.read()?),
                            (0, Operator::I32Const { value: 2 }) | (1, Operator::I32Ne)
                        ),
                    "unexpected kwemu threshold expression"
                );
                out[start..end].copy_from_slice(&value);
                count += 1;
            }
            Operator::MemoryAtomicWait32 { .. } => {
                anyhow::bail!("unexpected wait in kwemu compiler")
            }
            _ => {}
        }
    }
    // Both the left shift's operand and the comparison after shifting
    // back must use the same value, or kwemu will saturate the result.
    ensure!(count == 2, "unexpected kwemu promotion thresholds");
    Ok(out)
}

// Offsets in the pinned single-CPU kernel's kwemu State, relative to
// the CPU pointer in local 0. The compiler increments compiles after
// the cost update. Its count is a scheduling hint, never an admission
// decision: the host still charges every translation and binding.
const THRESHOLD: u64 = 9_292_116;
const GROW_THRESHOLD: u64 = THRESHOLD + 24;
const COMPILES: u64 = THRESHOLD + 2124;
const EARLY_COMPILES: i64 = 128;

fn field(offset: u64, align: u32) -> wasm_encoder::MemArg {
    wasm_encoder::MemArg {
        offset,
        align,
        target: wasm_encoder::MemArgTarget::Memory(0),
        ordering: None,
    }
}

// Grow frequently taken exits quickly while discovering hot paths. Once
// established, give the resulting regions time to amortize compilation.
// Keep the original promotion cost for early blocks. Neither branch changes
// an existing block's counters or the guest's choice of a replacement.
fn pace_regions(body: Vec<u8>) -> Result<Vec<u8>> {
    let function = wasmparser::FunctionBody::new(wasmparser::BinaryReader::new(&body, 0));
    let mut insert = None;
    let mut increment = false;
    let mut reader = function.get_operators_reader()?;
    while !reader.eof() {
        match reader.read()? {
            Operator::I32Store { memarg } if memarg.offset == THRESHOLD => {
                ensure!(insert.is_none(), "duplicate kwemu cost store");
                insert = Some(reader.original_position() as usize);
            }
            Operator::I64Store { memarg } if memarg.offset == COMPILES => {
                ensure!(
                    insert.is_some() && !increment,
                    "unexpected kwemu compile counter"
                );
                increment = true;
            }
            _ => {}
        }
    }
    ensure!(increment, "missing kwemu compile counter");
    let at = insert.context("missing kwemu cost store")?;
    let mut out = Vec::with_capacity(body.len() + 64);
    out.extend_from_slice(&body[..at]);
    for op in [
        LocalGet(0),
        I32WrapI64,
        I64Load(field(COMPILES, 3)),
        I64Const(EARLY_COMPILES),
        I64LtU,
        If(BlockType::Empty),
        LocalGet(0),
        I32WrapI64,
        I32Const(1024),
        I32Store(field(GROW_THRESHOLD, 2)),
        Else,
        LocalGet(0),
        I32WrapI64,
        I32Const(128 * 1024),
        I32Store(field(GROW_THRESHOLD, 2)),
        LocalGet(0),
        I32WrapI64,
        I32Const(4 * 1024 * 1024),
        I32Store(field(THRESHOLD, 2)),
        End,
    ] {
        op.encode(&mut out);
    }
    out.extend_from_slice(&body[at..]);
    Ok(out)
}

pub(super) struct Plan {
    compile: u32,
    block: u32,
    countdown: u32,
    // Indexed by defined function, excluding imports. Zero is not a JIT slot.
    slots: Vec<u32>,
}

impl Plan {
    #[cfg(test)]
    pub(super) fn single() -> Self {
        Self {
            compile: 0,
            block: 0,
            countdown: 0,
            slots: vec![FIRST],
        }
    }

    pub(super) fn read(bytes: &[u8]) -> Result<Self> {
        let mut types = Vec::new();
        let mut defined = Vec::new();
        let mut imports = 0;
        let mut compile = None;
        let mut block = None;
        let mut countdown = None;
        for item in Parser::new(0).parse_all(bytes) {
            match item? {
                Payload::TypeSection(section) => {
                    for ty in section.into_iter_err_on_gc_types() {
                        let ty = ty?;
                        if ty.params() == [ValType::I64; 4] && ty.results() == [ValType::I64] {
                            block = Some(types.len() as u32);
                        }
                        types.push(ty);
                    }
                }
                Payload::ImportSection(section) => {
                    for item in section.into_imports() {
                        let import = item?;
                        ensure!(
                            !matches!(import.ty, TypeRef::Global(_)),
                            "unexpected imported kwemu global"
                        );
                        if let TypeRef::Func(i) = import.ty {
                            if import.module == "unkernel" && import.name == "kw_host_jit_compile" {
                                use ValType::{I32, I64};
                                let ty =
                                    types.get(i as usize).context("missing kwemu import type")?;
                                ensure!(
                                    ty.params() == [I64, I64, I32, I32] && ty.results() == [I32],
                                    "wrong kwemu import type"
                                );
                                compile = Some(imports);
                            }
                            imports += 1;
                        }
                    }
                }
                Payload::FunctionSection(section) => {
                    defined = section.into_iter().collect::<Result<Vec<_>, _>>()?;
                }
                Payload::GlobalSection(section) => countdown = Some(section.count()),
                Payload::ElementSection(section) => {
                    ensure!(
                        section.count() == 1,
                        "expected a single kwemu table initializer"
                    );
                    let segment = section
                        .into_iter()
                        .next()
                        .context("missing kwemu elements")??;
                    let ElementKind::Active {
                        table_index,
                        offset_expr,
                    } = segment.kind
                    else {
                        anyhow::bail!("expected active kwemu table")
                    };
                    let Operator::I32Const { value } = offset_expr.get_operators_reader().read()?
                    else {
                        anyhow::bail!("expected constant kwemu table offset")
                    };
                    let ElementItems::Functions(functions) = segment.items else {
                        anyhow::bail!("expected kwemu table functions")
                    };
                    let base = u32::try_from(value)?;
                    ensure!(
                        table_index.unwrap_or(0) == 0
                            && base <= FIRST
                            && base.checked_add(functions.count()) == Some(END),
                        "unexpected kwemu table range"
                    );
                    let block = block.context("missing kwemu block signature")?;
                    let mut slots = vec![0; defined.len()];
                    for (slot, entry) in (base..END).zip(functions) {
                        let entry = entry?;
                        if slot < FIRST {
                            continue;
                        }
                        let idx =
                            entry.checked_sub(imports).context("imported kwemu stub")? as usize;
                        ensure!(
                            defined.get(idx) == Some(&block) && slots[idx] == 0,
                            "invalid kwemu stub"
                        );
                        slots[idx] = slot;
                    }
                    return Ok(Self {
                        compile: compile.context("missing kwemu compiler")?,
                        block,
                        countdown: countdown.context("missing kwemu globals")?,
                        slots,
                    });
                }
                _ => {}
            }
        }
        anyhow::bail!("missing kwemu dispatch table")
    }

    // Each task instantiates the kernel in a fresh Store. The counter is
    // private to that instance and excluded from saved guest registers.
    pub(super) fn append_countdown(&self, globals: &mut wasm_encoder::GlobalSection) -> Result<()> {
        ensure!(
            globals.len() == self.countdown,
            "unexpected kwemu global index"
        );
        globals.global(
            wasm_encoder::GlobalType {
                val_type: wasm_encoder::ValType::I32,
                mutable: true,
                shared: false,
            },
            &wasm_encoder::ConstExpr::i32_const(WARMUP),
        );
        Ok(())
    }

    pub(super) fn rewrite(&self, defined: u32, body: &[u8]) -> Result<Option<Vec<u8>>> {
        let slot = *self
            .slots
            .get(defined as usize)
            .context("unknown kernel function")?;
        if defined == TRANSLATE {
            ensure!(slot == 0, "unexpected kwemu compiler slot");
            return pace_regions(retune_promotion(body, self.compile)?).map(Some);
        }
        if slot == 0 {
            return Ok(None);
        }
        ensure!(body.first() == Some(&0), "unexpected kwemu stub locals");
        let mut code = vec![0];
        for op in [
            GlobalGet(self.countdown),
            If(BlockType::Empty),
            GlobalGet(self.countdown),
            I32Const(1),
            I32Sub,
            GlobalSet(self.countdown),
            Else,
            I64Const(0),
            I64Const(0),
            I32Const(slot as i32),
            I32Const(BIND),
            Call(self.compile),
            // A miss returns the number of interpreter calls before the
            // next probe (zero for immediate retry). Only 1 means bound.
            GlobalSet(self.countdown),
            GlobalGet(self.countdown),
            I32Const(1),
            I32Eq,
            If(BlockType::Empty),
            I32Const(0),
            GlobalSet(self.countdown),
            LocalGet(0),
            LocalGet(1),
            LocalGet(2),
            LocalGet(3),
            I32Const(slot as i32),
            ReturnCallIndirect {
                type_index: self.block,
                table_index: 0,
            },
            End,
            End,
        ] {
            op.encode(&mut code);
        }
        code.extend_from_slice(&body[1..]);
        Ok(Some(code))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn promotion_changes_both_operands_only_after_the_compile_call() -> Result<()> {
        let body = |threshold| {
            let mut buf = vec![0];
            for op in [
                I32Const(131_072),
                Drop,
                Call(3),
                Drop,
                I32Const(threshold),
                I32Const(2),
                I32Shl,
                I32Const(2),
                I32ShrU,
                I32Const(threshold),
                I32Ne,
                End,
            ] {
                op.encode(&mut buf);
            }
            buf
        };
        let original = body(131_072);
        assert_eq!(retune_promotion(&original, 3)?, body(PROMOTION_THRESHOLD));
        assert!(retune_promotion(&original, 4).is_err());
        let mut changed = original.clone();
        let comparison = changed.len() - 2;
        changed[comparison] = 0x46; // i32.eq instead of i32.ne
        assert!(retune_promotion(&changed, 3).is_err());
        assert!(retune_promotion(&body(100), 3).is_err());
        assert!(retune_promotion(&original[..original.len() - 6], 3).is_err());
        Ok(())
    }

    #[test]
    fn growth_changes_after_warmup_without_touching_the_compile_counter() -> Result<()> {
        use wasm_encoder::{
            CodeSection, ExportKind, ExportSection, FunctionSection, MemorySection, MemoryType,
            Module, TypeSection, ValType,
        };
        use wasmtime::{Engine, Instance, Store};

        let mut body = vec![0];
        for op in [
            LocalGet(0),
            I32WrapI64,
            I32Const(PROMOTION_THRESHOLD),
            I32Store(field(THRESHOLD, 2)),
            LocalGet(0),
            I32WrapI64,
            LocalGet(0),
            I32WrapI64,
            I64Load(field(COMPILES, 3)),
            I64Const(1),
            I64Add,
            I64Store(field(COMPILES, 3)),
            End,
        ] {
            op.encode(&mut body);
        }
        assert!(pace_regions(vec![0, 11]).is_err());
        let mut duplicate = body[..body.len() - 1].to_vec();
        duplicate.extend_from_slice(&body[1..]);
        assert!(pace_regions(duplicate).is_err());
        let mut types = TypeSection::new();
        types.ty().function([ValType::I64], []);
        let mut functions = FunctionSection::new();
        functions.function(0);
        let mut memory = MemorySection::new();
        memory.memory(MemoryType {
            minimum: 144,
            maximum: Some(144),
            memory64: false,
            shared: false,
            page_size_log2: None,
        });
        let mut exports = ExportSection::new();
        exports.export("memory", ExportKind::Memory, 0);
        exports.export("compile", ExportKind::Func, 0);
        let mut code = CodeSection::new();
        code.raw(&pace_regions(body)?);
        let mut module = Module::new();
        module
            .section(&types)
            .section(&functions)
            .section(&memory)
            .section(&exports)
            .section(&code);
        let engine = Engine::default();
        let module = wasmtime::Module::new(&engine, module.finish())?;
        let mut store = Store::new(&engine, ());
        let instance = Instance::new(&mut store, &module, &[])?;
        let ram = instance.get_memory(&mut store, "memory").unwrap();
        let compile = instance.get_typed_func::<i64, ()>(&mut store, "compile")?;
        let cpu = 64;
        ram.write(
            &mut store,
            cpu + COMPILES as usize,
            &(EARLY_COMPILES - 1).to_le_bytes(),
        )?;
        for (count, grow, threshold) in [
            (EARLY_COMPILES, 1024_i32, PROMOTION_THRESHOLD),
            (EARLY_COMPILES + 1, 128 * 1024, 4 * 1024 * 1024),
        ] {
            compile.call(&mut store, cpu as i64)?;
            let data = &ram.data(&store)[cpu..];
            assert_eq!(&data[COMPILES as usize..][..8], &count.to_le_bytes());
            assert_eq!(&data[GROW_THRESHOLD as usize..][..4], &grow.to_le_bytes());
            assert_eq!(&data[THRESHOLD as usize..][..4], &threshold.to_le_bytes());
        }
        Ok(())
    }
}
