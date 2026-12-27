// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Write barriers for the digest-pinned, single-CPU wasm32 kernel. Every
//! Linux task imports the same second memory. One byte per 4 KiB page covers
//! the entire wasm32 address space, independently of the guest's free map.
//! Scratch locals are private to a call. No barrier calls out or suspends.
use anyhow::Result;
use wasm_encoder::{Encode, Instruction::*, MemArg, MemArgTarget, ValType};
use wasmparser::Operator;
use wasmtime::SharedMemory;

pub(super) const PAGES: u32 = 16;
const SHIFT: i32 = 12;

pub(super) fn instrument(
    body: wasmparser::FunctionBody<'_>,
    params: u32,
    code: &mut wasm_encoder::CodeSection,
) -> Result<()> {
    let original = body.as_bytes();
    let mut reader = body.get_operators_reader()?;
    // Preserve parameter and local indices. Use locals rather than
    // Store globals so the compiler can keep operands in registers.
    let locals = body.get_locals_reader()?;
    let groups = locals.get_count();
    let declarations = (locals.original_position() - body.range().start) as usize;
    let mut addr = params;
    for local in locals {
        addr += local?.0;
    }
    let mut start = (reader.original_position() - body.range().start) as usize;
    let mut out = Vec::new();
    (groups + 6).encode(&mut out);
    out.extend_from_slice(&original[declarations..start]);
    for ty in [
        ValType::I32,
        ValType::I32,
        ValType::I32,
        ValType::I64,
        ValType::F32,
        ValType::F64,
    ] {
        1u32.encode(&mut out);
        ty.encode(&mut out);
    }
    let header = out.len();
    while !reader.eof() {
        let at = (reader.original_position() - body.range().start) as usize;
        let (arg, slot) = match reader.read()? {
            Operator::I32Store { memarg }
            | Operator::I32Store16 { memarg }
            | Operator::I32Store8 { memarg } => (memarg, addr + 1),
            Operator::I64Store { memarg }
            | Operator::I64Store32 { memarg }
            | Operator::I64Store16 { memarg }
            | Operator::I64Store8 { memarg } => (memarg, addr + 3),
            Operator::F32Store { memarg } => (memarg, addr + 4),
            Operator::F64Store { memarg } => (memarg, addr + 5),
            Operator::MemoryCopy { .. } | Operator::MemoryFill { .. } => {
                out.extend_from_slice(&original[start..at]);
                start = at;
                // Mark [dst >> 12, ((dst + n - 1) >> 12) + 1).
                // A zero-length operation at the memory limit is legal.
                for op in [
                    LocalSet(addr + 2),
                    LocalSet(addr + 1),
                    LocalSet(addr),
                    LocalGet(addr + 2),
                    If(wasm_encoder::BlockType::Empty),
                    LocalGet(addr),
                    I32Const(SHIFT),
                    I32ShrU,
                    I32Const(1),
                    LocalGet(addr),
                    LocalGet(addr + 2),
                    I32Add,
                    I32Const(1),
                    I32Sub,
                    I32Const(SHIFT),
                    I32ShrU,
                    LocalGet(addr),
                    I32Const(SHIFT),
                    I32ShrU,
                    I32Sub,
                    I32Const(1),
                    I32Add,
                    MemoryFill(1),
                    End,
                    LocalGet(addr),
                    LocalGet(addr + 1),
                    LocalGet(addr + 2),
                ] {
                    op.encode(&mut out);
                }
                continue;
            }
            // The immutable upstream digest excludes SIMD and atomic writes
            // in this profile. A new kernel requires a new opcode audit.
            _ => continue,
        };
        out.extend_from_slice(&original[start..at]);
        start = at;
        LocalSet(slot).encode(&mut out);
        let last = (1 << arg.max_align) - 1;
        // Unaligned stores can span a page even with a natural alignment hint.
        for extra in [0, last].into_iter().take(if last == 0 { 1 } else { 2 }) {
            if extra == 0 {
                LocalTee(addr).encode(&mut out);
            } else {
                LocalGet(addr).encode(&mut out);
            }
            let offset = (arg.offset as i32).wrapping_add(extra);
            if offset != 0 {
                I32Const(offset).encode(&mut out);
                I32Add.encode(&mut out);
            }
            for op in [
                I32Const(SHIFT),
                I32ShrU,
                I32Const(1),
                I32Store8(MemArg {
                    align: 0,
                    offset: 0,
                    target: MemArgTarget::Memory(1),
                    ordering: None,
                }),
            ] {
                op.encode(&mut out);
            }
        }
        LocalGet(addr).encode(&mut out);
        LocalGet(slot).encode(&mut out);
    }
    if out.len() == header {
        code.raw(original);
    } else {
        out.extend_from_slice(&original[start..]);
        code.raw(&out);
    }
    Ok(())
}

pub(super) fn mark(flags: Option<&SharedMemory>, at: usize, len: usize) -> Result<()> {
    if let Some(flags) = flags.filter(|_| len > 0) {
        let end = at
            .checked_add(len - 1)
            .ok_or_else(|| anyhow::anyhow!("invalid guest write"))?;
        let first = at >> SHIFT;
        let mut count = (end >> SHIFT) - first + 1;
        let mut offset = first;
        while count > 0 {
            let n = count.min(256);
            super::host::put(flags, offset, &[1; 256][..n])?;
            offset += n;
            count -= n;
        }
    }
    Ok(())
}

pub(super) fn write(
    memory: &SharedMemory,
    flags: Option<&SharedMemory>,
    at: usize,
    bytes: &[u8],
) -> Result<()> {
    super::host::put(memory, at, bytes)?;
    mark(flags, at, bytes.len())
}
