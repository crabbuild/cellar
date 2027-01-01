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

// Wasmtime aligns Linux AArch64 images to 64 KiB. Even a small
// translation can charge more than 128 KiB. Give those hosts a higher
// promotion threshold and avoid pinning more code in short-lived tasks.
const LARGE_IMAGES: bool = cfg!(all(target_os = "linux", target_arch = "aarch64"));

// Short-lived tasks can spend more time instantiating other tasks' blocks
// than they save running them. Count stub calls in Wasm without entering
// the host. Direct installs and already-bound calls bypass this counter.
pub(super) const WARMUP: i32 = if LARGE_IMAGES { 1280 } else { 896 };

// The digest-pinned serial kernel updates the promotion threshold in
// this defined function after a successful kw_host_jit_compile. Require
// more execution before replacing a region with another native image.
// Keep kwemu's cost multiplier, saturation and overflow check intact.
const TRANSLATE: u32 = 15_708;
const PROMOTION_THRESHOLD: i32 = if LARGE_IMAGES { 384 * 1024 } else { 192 * 1024 };

// The rewrite cache may be shared by hosts with different image layouts.
// Include both emitted constants even when the source file is identical.
pub(super) fn cache_key() -> String {
    use sha2::{Digest, Sha256};
    hex::encode(
        Sha256::new()
            .chain_update(include_bytes!("jit_stubs.rs"))
            .chain_update(WARMUP.to_le_bytes())
            .chain_update(PROMOTION_THRESHOLD.to_le_bytes())
            .finalize(),
    )
}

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
            return retune_promotion(body, self.compile).map(Some);
        }
        if slot == 0 {
            return Ok(None);
        }
        ensure!(body.first() == Some(&0), "unexpected kwemu stub locals");

        // The four block arguments must survive a successful probe. The
        // original stub has no other locals, so use the first free one
        // for either the countdown or the result of the private import.
        const PENDING: u32 = 4;
        let mut code = wasm_encoder::Function::new([(1, wasm_encoder::ValType::I32)]);
        for op in [
            GlobalGet(self.countdown),
            LocalTee(PENDING),
            If(BlockType::Result(wasm_encoder::ValType::I32)),
            LocalGet(PENDING),
            I32Const(1),
            I32Sub,
            Else,
            I64Const(0),
            I64Const(0),
            I32Const(slot as i32),
            I32Const(BIND),
            Call(self.compile),
            // A miss returns the number of interpreter calls before the
            // next probe (zero for immediate retry). Only 1 means bound.
            LocalTee(PENDING),
            I32Const(1),
            I32Eq,
            If(BlockType::Empty),
            // The counter was zero on entry. Tail-call the newly bound
            // block without writing the success marker to global state.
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
            LocalGet(PENDING),
            End,
            GlobalSet(self.countdown),
        ] {
            code.instruction(&op);
        }
        code.raw(body[1..].iter().copied());
        Ok(Some(code.into_raw_body()))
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
}
