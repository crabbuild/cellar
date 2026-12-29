// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Write barriers for the digest-pinned wasm32 kernels. Every
//! Linux task imports the same second memory. One byte per 4 KiB page covers
//! the entire wasm32 address space, independently of the guest's free map.
//! CPUs only set flags to one. Reads and resets require the primary's
//! checkpoint rendezvous or exclusive restore before secondaries start.
//! Scratch locals are private to a call. No barrier calls out or suspends.
use anyhow::Result;
use wasm_encoder::{Encode, Instruction::*, MemArg, MemArgTarget, ValType};
use wasmparser::Operator;
use wasmtime::SharedMemory;

pub(super) const PAGES: u32 = 16;
const SHIFT: i32 = 12;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Marks {
    FullScan,
    Exact,
    Paired,
}

// The serial kernel emits runs of field stores with one local base. A paired
// flag store covers the base page and its successor. Reuse it only when the
// next address is proved to be the same local plus the same whole-page offset.
// A call can park the task across a checkpoint and clear the flags, even if
// it preserves the local. All control flow and unknown instructions end a run.
#[derive(Default)]
struct FieldStores {
    previous: Option<(u32, u64)>,
    // Track the last two independent, single-value pushes. A constant has
    // no reusable local identity. Only a plain scalar store consumes them.
    base: Option<u32>,
    top: Option<u32>,
}

impl FieldStores {
    fn covered(&mut self, op: &Operator<'_>) -> bool {
        use Operator::*;
        match op {
            // The pinned kernel uses i64 pointers, truncated to the low
            // 32 bits for every memory access. This preserves that identity.
            I32WrapI64 => {}
            LocalTee { local_index } => {
                self.previous = None;
                self.base = None;
                self.top = Some(*local_index);
            }
            LocalGet { local_index } => {
                self.base = self.top;
                self.top = Some(*local_index);
            }
            I32Const { .. } | I64Const { .. } | F32Const { .. } | F64Const { .. } => {
                self.base = self.top.take();
            }
            I32Store { memarg }
            | I32Store8 { memarg }
            | I64Store8 { memarg }
            | I32Store16 { memarg }
            | I64Store { memarg }
            | I64Store16 { memarg }
            | I64Store32 { memarg }
            | F32Store { memarg }
            | F64Store { memarg } => {
                let base = self.base.take();
                self.top = None;
                let key = base
                    .filter(|_| {
                        matches!(memarg.target, wasmparser::MemArgTarget::Memory(0))
                            && (memarg.offset & ((1 << SHIFT) - 1)) + (1 << memarg.max_align)
                                <= 1 << SHIFT
                    })
                    .map(|local| (local, memarg.offset >> SHIFT));
                let redundant = key.is_some() && key == self.previous;
                // A byte store can consume an earlier pair, but its own
                // one-byte flag cannot establish coverage of two pages.
                if !redundant {
                    self.previous = key.filter(|_| memarg.max_align != 0);
                }
                return redundant;
            }
            _ => *self = Self::default(),
        }
        false
    }
}

pub(super) fn instrument(
    body: wasmparser::FunctionBody<'_>,
    params: u32,
    marks: Marks,
    code: &mut impl super::rewrite::Bodies,
) -> Result<()> {
    let original = body.as_bytes();
    // Full scans only need the wait32 timeout rewrite. An atomic opcode
    // starts with 0xfe and its subopcode is unsigned LEB128. Include padded
    // encodings. A match in an immediate simply takes the ordinary parser.
    if marks == Marks::FullScan
        && !original
            .windows(2)
            .any(|b| b[0] == 0xfe && b[1] & 0x7f == 1)
    {
        code.raw(original);
        return Ok(());
    }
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
    (groups + 7).encode(&mut out);
    out.extend_from_slice(&original[declarations..start]);
    for ty in [
        ValType::I32,
        ValType::I32,
        ValType::I32,
        ValType::I64,
        ValType::F32,
        ValType::F64,
        ValType::I64,
    ] {
        1u32.encode(&mut out);
        ty.encode(&mut out);
    }
    let header = out.len();
    let mut fields = FieldStores::default();
    while !reader.eof() {
        let at = (reader.original_position() - body.range().start) as usize;
        let mut replacement = None;
        let op = reader.read()?;
        if marks == Marks::Paired && fields.covered(&op) {
            // Keep the original store, including its alignment and bounds trap.
            continue;
        }
        let (arg, slot) = match op {
            // Epoch interruption cannot wake atomic waits. The pinned SMP
            // kernel drops the result and rechecks the condition on wakeup.
            Operator::MemoryAtomicWait32 { .. } => {
                use super::cpu::MAX_WAIT_NS;
                anyhow::ensure!(
                    matches!(reader.read()?, Operator::Drop),
                    "unexpected SMP wait"
                );
                out.extend_from_slice(&original[start..at]);
                start = at;
                for op in [
                    LocalSet(addr + 3),
                    LocalGet(addr + 3),
                    I64Const(MAX_WAIT_NS),
                    LocalGet(addr + 3),
                    I64Const(MAX_WAIT_NS),
                    I64LtU,
                    Select,
                ] {
                    op.encode(&mut out);
                }
                continue;
            }
            // Even a full-scan profile must retain the bounded-wait
            // transformation above so cancellation can interrupt the CPU.
            _ if marks == Marks::FullScan => continue,
            Operator::I32AtomicRmwCmpxchg { memarg }
            | Operator::I32AtomicRmw8CmpxchgU { memarg }
            | Operator::I32AtomicRmw16CmpxchgU { memarg } => {
                replacement = Some(addr + 2);
                (memarg, addr + 1)
            }
            Operator::I32AtomicStore { memarg }
            | Operator::I32AtomicStore8 { memarg }
            | Operator::I32AtomicStore16 { memarg }
            | Operator::I32AtomicRmwAdd { memarg }
            | Operator::I32AtomicRmw8AddU { memarg }
            | Operator::I32AtomicRmw16AddU { memarg }
            | Operator::I32AtomicRmwSub { memarg }
            | Operator::I32AtomicRmw8SubU { memarg }
            | Operator::I32AtomicRmw16SubU { memarg }
            | Operator::I32AtomicRmwAnd { memarg }
            | Operator::I32AtomicRmw8AndU { memarg }
            | Operator::I32AtomicRmw16AndU { memarg }
            | Operator::I32AtomicRmwOr { memarg }
            | Operator::I32AtomicRmw8OrU { memarg }
            | Operator::I32AtomicRmw16OrU { memarg }
            | Operator::I32AtomicRmwXor { memarg }
            | Operator::I32AtomicRmw8XorU { memarg }
            | Operator::I32AtomicRmw16XorU { memarg }
            | Operator::I32AtomicRmwXchg { memarg }
            | Operator::I32AtomicRmw8XchgU { memarg }
            | Operator::I32AtomicRmw16XchgU { memarg }
            | Operator::I32Store { memarg }
            | Operator::I32Store16 { memarg }
            | Operator::I32Store8 { memarg } => (memarg, addr + 1),
            Operator::I64AtomicRmwCmpxchg { memarg }
            | Operator::I64AtomicRmw8CmpxchgU { memarg }
            | Operator::I64AtomicRmw16CmpxchgU { memarg }
            | Operator::I64AtomicRmw32CmpxchgU { memarg } => {
                replacement = Some(addr + 6);
                (memarg, addr + 3)
            }
            Operator::I64AtomicStore { memarg }
            | Operator::I64AtomicStore8 { memarg }
            | Operator::I64AtomicStore16 { memarg }
            | Operator::I64AtomicStore32 { memarg }
            | Operator::I64AtomicRmwAdd { memarg }
            | Operator::I64AtomicRmw8AddU { memarg }
            | Operator::I64AtomicRmw16AddU { memarg }
            | Operator::I64AtomicRmw32AddU { memarg }
            | Operator::I64AtomicRmwSub { memarg }
            | Operator::I64AtomicRmw8SubU { memarg }
            | Operator::I64AtomicRmw16SubU { memarg }
            | Operator::I64AtomicRmw32SubU { memarg }
            | Operator::I64AtomicRmwAnd { memarg }
            | Operator::I64AtomicRmw8AndU { memarg }
            | Operator::I64AtomicRmw16AndU { memarg }
            | Operator::I64AtomicRmw32AndU { memarg }
            | Operator::I64AtomicRmwOr { memarg }
            | Operator::I64AtomicRmw8OrU { memarg }
            | Operator::I64AtomicRmw16OrU { memarg }
            | Operator::I64AtomicRmw32OrU { memarg }
            | Operator::I64AtomicRmwXor { memarg }
            | Operator::I64AtomicRmw8XorU { memarg }
            | Operator::I64AtomicRmw16XorU { memarg }
            | Operator::I64AtomicRmw32XorU { memarg }
            | Operator::I64AtomicRmwXchg { memarg }
            | Operator::I64AtomicRmw8XchgU { memarg }
            | Operator::I64AtomicRmw16XchgU { memarg }
            | Operator::I64AtomicRmw32XchgU { memarg }
            | Operator::I64Store { memarg }
            | Operator::I64Store32 { memarg }
            | Operator::I64Store16 { memarg }
            | Operator::I64Store8 { memarg } => (memarg, addr + 3),
            Operator::F32Store { memarg } => (memarg, addr + 4),
            Operator::F64Store { memarg } => (memarg, addr + 5),
            Operator::MemoryInit { .. }
            | Operator::MemoryCopy { .. }
            | Operator::MemoryFill { .. } => {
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
            // The immutable upstream digest excludes SIMD writes
            // in this profile. A new kernel requires a new opcode audit.
            _ => continue,
        };
        out.extend_from_slice(&original[start..at]);
        start = at;
        if let Some(tmp) = replacement {
            LocalSet(tmp).encode(&mut out);
        }
        LocalSet(slot).encode(&mut out);
        // The threads prefix identifies the atomic writes matched above.
        // Unlike plain stores, even with an alignment hint, they trap on
        // misalignment. Every successful atomic write fits in one page.
        // Keep the original instruction (including its trap and ordering).
        let last = if original[at] == 0xfe {
            0
        } else {
            (1 << arg.max_align) - 1
        };
        // Unaligned stores can span a page even with a natural alignment hint.
        // The second byte is always one, never clearing a previous mark.
        // At most two 4 KiB pages can be touched by a scalar store.
        let pair = marks == Marks::Paired && last != 0;
        for extra in [0, last]
            .into_iter()
            .take(if pair || last == 0 { 1 } else { 2 })
        {
            if extra == 0 {
                LocalTee(addr).encode(&mut out);
            } else {
                LocalGet(addr).encode(&mut out);
            }
            // For a paired mark, split the static displacement into pages and
            // a remainder. If the remainder plus the last byte fits in one page,
            // even an unaligned base can reach only those two flags. Fold the
            // pages into the flag store itself, leaving the original store intact.
            // A larger remainder could reach a third page. Keep the exact add then.
            let offset = arg.offset + extra as u64;
            let remainder = offset & ((1 << SHIFT) - 1);
            // Exact marks also admit a folded displacement when the
            // byte offset is a whole number of pages.
            let fold = remainder == 0 || (pair && remainder + (last as u64) < (1 << SHIFT));
            if !fold {
                I32Const(offset as i32).encode(&mut out);
                I32Add.encode(&mut out);
            }
            let flag = MemArg {
                align: 0,
                offset: if fold { offset >> SHIFT } else { 0 },
                target: MemArgTarget::Memory(1),
                ordering: None,
            };
            I32Const(SHIFT).encode(&mut out);
            I32ShrU.encode(&mut out);
            if pair {
                I32Const(0x0101).encode(&mut out);
                I32Store16(flag).encode(&mut out);
            } else {
                I32Const(1).encode(&mut out);
                I32Store8(flag).encode(&mut out);
            }
        }
        LocalGet(addr).encode(&mut out);
        LocalGet(slot).encode(&mut out);
        if let Some(tmp) = replacement {
            LocalGet(tmp).encode(&mut out);
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_byte_store_can_use_a_pair_but_cannot_seed_one() -> Result<()> {
        use wasm_encoder::{Function, ValType};
        let mut function = Function::new([(1, ValType::I32)]);
        let mut mem = MemArg {
            align: 0,
            offset: 1,
            target: MemArgTarget::Memory(0),
            ordering: None,
        };
        for offset in [1, 2, 3, 4096, 4097] {
            mem.offset = offset;
            function.instruction(&LocalGet(0)).instruction(&I32Const(7));
            if offset == 2 || offset == 4097 {
                function.instruction(&I32Store(mem));
            } else {
                function.instruction(&I32Store8(mem));
            }
        }
        function.instruction(&End);
        let raw = function.into_raw_body();
        let body = wasmparser::FunctionBody::new(wasmparser::BinaryReader::new(&raw, 0));
        let mut fields = FieldStores::default();
        let mut omitted = Vec::new();
        for op in body.get_operators_reader()? {
            let op = op?;
            if fields.covered(&op) {
                let Operator::I32Store8 { memarg } = op else {
                    panic!("lost pair")
                };
                omitted.push(memarg.offset);
            }
        }
        assert_eq!(omitted, [3]);
        Ok(())
    }

    #[test]
    fn full_scan_bounds_canonical_and_padded_atomic_waits() -> Result<()> {
        for opcode in [&[1u8][..], &[0x81, 0][..]] {
            // No locals, address 0, expected 0, timeout -1, wait32, drop.
            let mut raw = vec![0, 0x41, 0, 0x41, 0, 0x42, 0x7f, 0xfe];
            raw.extend_from_slice(opcode);
            raw.extend_from_slice(&[2, 0, 0x1a, 0x0b]);
            let body = wasmparser::FunctionBody::new(wasmparser::BinaryReader::new(&raw, 0));
            let mut code = wasm_encoder::CodeSection::new();
            instrument(body, 0, Marks::FullScan, &mut code)?;
            let mut module = wasm_encoder::Module::new();
            let mut types = wasm_encoder::TypeSection::new();
            types.ty().function([], []);
            module.section(&types);
            module.section(wasm_encoder::FunctionSection::new().function(0));
            module.section(&code);
            let mut limits = 0;
            let mut waits = 0;
            for item in wasmparser::Parser::new(0).parse_all(&module.finish()) {
                if let wasmparser::Payload::CodeSectionEntry(body) = item? {
                    for op in body.get_operators_reader()? {
                        match op? {
                            Operator::I64Const {
                                value: super::super::cpu::MAX_WAIT_NS,
                            } => limits += 1,
                            Operator::MemoryAtomicWait32 { .. } => waits += 1,
                            _ => {}
                        }
                    }
                }
            }
            assert_eq!((limits, waits), (2, 1));
        }
        Ok(())
    }
}
