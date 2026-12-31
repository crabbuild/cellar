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
