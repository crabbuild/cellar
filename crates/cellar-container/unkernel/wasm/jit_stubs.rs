// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Lazy kwemu block binding for the pinned single-CPU kernel. A Store
//! starts with the kernel's own stubs. On first use, ask whether this VM
//! still owns a translation for that slot. A miss executes the original
//! stub, including its last_stub write and interpreter handoff.
//!
//! The zero-length request with a negative flag is private to this rewrite.
//! It reuses the existing import so no function indices need renumbering.
use super::jit_dispatch::{END, FIRST};
use anyhow::{ensure, Context as _, Result};
use wasm_encoder::{BlockType, Encode, Instruction::*};
use wasmparser::{ElementItems, ElementKind, Operator, Parser, Payload, TypeRef, ValType};

pub(super) const BIND: i32 = -1;

pub(super) struct Plan {
    compile: u32,
    block: u32,
    // Indexed by defined function, excluding imports. Zero is not a JIT slot.
    slots: Vec<u32>,
}

impl Plan {
    #[cfg(test)]
    pub(super) fn single() -> Self {
        Self {
            compile: 0,
            block: 0,
            slots: vec![FIRST],
        }
    }

    pub(super) fn read(bytes: &[u8]) -> Result<Self> {
        let mut types = Vec::new();
        let mut defined = Vec::new();
        let mut imports = 0;
        let mut compile = None;
        let mut block = None;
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
                        slots,
                    });
                }
                _ => {}
            }
        }
        anyhow::bail!("missing kwemu dispatch table")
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
            I64Const(0),
            I64Const(0),
            I32Const(slot as i32),
            I32Const(BIND),
            Call(self.compile),
            I32Const(1),
            I32Eq,
            If(BlockType::Empty),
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
        ] {
            op.encode(&mut code);
        }
        code.extend_from_slice(&body[1..]);
        Ok(Some(code))
    }
}
