// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Static dispatch for the digest-pinned SMP kernel. Each parked Linux task
//! owns a Store. Wasmtime otherwise reserves a table and thousands of native
//! function references in every Store. This opt-in rewrite keeps the dispatch
//! code in the shared Module and a read-only index in private Wasm memory.
//! A guest-generated JIT block requires a mutable table and cannot use this.
use super::rewrite::{Bodies, Module};
use anyhow::{ensure, Context as _, Result};
use std::borrow::Cow;
use wasm_encoder::{
    reencode::{Reencode, RoundtripReencoder},
    BlockType, ConstExpr, DataCountSection, DataSection, Encode, ExportSection, Function,
    FunctionSection,
    Instruction::*,
    MemArg, MemArgTarget, MemorySection, MemoryType, RawSection, TypeSection, ValType,
};
use wasmparser::{
    ElementItems, ElementKind, ExternalKind, FuncType, Operator, Parser, Payload, TypeRef,
};

// One dispatch level handles up to 64 targets. The second level keeps
// nesting bounded even for the kernel's largest signature groups.
const WIDTH: usize = 64;

struct Plan {
    types: Vec<FuncType>,
    functions: Vec<u32>,
    first_helper: u32,
    targets: Vec<Vec<u32>>,
    ranks: Vec<u8>,
    memory: u32,
}

impl Plan {
    fn read(wasm: &[u8]) -> Result<Self> {
        let mut types = Vec::new();
        let mut functions = Vec::new();
        let mut imported = 0;
        let mut memory = 0;
        let mut slots = None;
        let mut entries = None;
        for item in Parser::new(0).parse_all(wasm) {
            match item? {
                Payload::TypeSection(s) => {
                    for t in s.into_iter_err_on_gc_types() {
                        let t = t?;
                        // One type index per signature. Otherwise identical
                        // signatures at different indices would be callable.
                        ensure!(!types.contains(&t), "duplicate kernel signature");
                        types.push(t);
                    }
                }
                Payload::ImportSection(s) => {
                    for imp in s.into_imports() {
                        match imp?.ty {
                            TypeRef::Func(t) => {
                                functions.push(t);
                                imported += 1;
                            }
                            TypeRef::Memory(_) => memory += 1,
                            _ => anyhow::bail!("unexpected compact kernel import"),
                        }
                    }
                }
                Payload::FunctionSection(s) => {
                    for ty in s {
                        functions.push(ty?);
                    }
                }
                Payload::MemorySection(_) => anyhow::bail!("unexpected private kernel memory"),
                Payload::TableSection(s) => {
                    ensure!(s.count() == 1, "expected one kernel table");
                    let t = s.into_iter().next().context("missing kernel table")??;
                    ensure!(
                        t.ty.element_type == wasmparser::RefType::FUNCREF
                            && !t.ty.table64
                            && !t.ty.shared
                            && t.ty.maximum == Some(t.ty.initial)
                            && t.ty.initial <= 32768
                            && matches!(t.init, wasmparser::TableInit::RefNull),
                        "expected fixed funcref table"
                    );
                    slots = Some(t.ty.initial as usize);
                }
                Payload::ElementSection(s) => {
                    ensure!(s.count() == 1, "expected one kernel element segment");
                    let e = s.into_iter().next().context("missing kernel elements")??;
                    let ElementKind::Active {
                        table_index,
                        offset_expr,
                    } = e.kind
                    else {
                        anyhow::bail!("expected initialized kernel table")
                    };
                    let mut offset = offset_expr.get_operators_reader();
                    ensure!(
                        table_index.unwrap_or(0) == 0
                            && matches!(offset.read()?, Operator::I32Const { value: 1 })
                            && matches!(offset.read()?, Operator::End)
                            && offset.eof(),
                        "unexpected table origin"
                    );
                    let ElementItems::Functions(ids) = e.items else {
                        anyhow::bail!("expected function indices")
                    };
                    entries = Some(ids.into_iter().collect::<Result<Vec<_>, _>>()?);
                }
                _ => {}
            }
        }
        let entries = entries.context("missing kernel elements")?;
        ensure!(slots == Some(1 + entries.len()), "incomplete kernel table");
        let mut targets = vec![Vec::new(); types.len()];
        let mut positions = Vec::new();
        for id in entries {
            let ty = *functions
                .get(id as usize)
                .context("invalid dispatch target")? as usize;
            let group = targets.get_mut(ty).context("invalid dispatch type")?;
            positions.push((ty, group.len()));
            group.push(id);
        }
        // Give each signature a disjoint interval of positive ranks.
        // Zero always traps. An index for another signature falls outside
        // the interval after unsigned subtraction, including underflow.
        let mut starts = Vec::new();
        let mut first = 1;
        for group in &targets {
            ensure!(group.len() <= WIDTH * WIDTH, "oversized dispatch group");
            starts.push(first);
            first += group.len();
        }
        let mut ranks = vec![0, 0];
        for (ty, slot) in positions {
            ranks.extend_from_slice(&u16::try_from(starts[ty] + slot)?.to_le_bytes());
        }
        let first_helper = u32::try_from(functions.len())?;
        functions.drain(..imported);
        Ok(Self {
            types,
            functions,
            first_helper,
            targets,
            ranks,
            memory,
        })
    }

    fn signatures(&self) -> Result<TypeSection> {
        let mut types = TypeSection::new();
        for t in &self.types {
            let original = RoundtripReencoder.func_type(t.clone())?;
            types.ty().func_type(&original);
        }
        for t in &self.types {
            let mut args = RoundtripReencoder.val_types(t.params().to_vec())?;
            args.push(ValType::I32);
            types
                .ty()
                .function(args, RoundtripReencoder.val_types(t.results().to_vec())?);
        }
        Ok(types)
    }

    fn functions(&self) -> FunctionSection {
        let mut functions = FunctionSection::new();
        for &ty in &self.functions {
            functions.function(ty);
        }
        let count = self.types.len() as u32;
        for idx in 0..count {
            functions.function(count + idx);
        }
        for (ty, group) in self.targets.iter().enumerate() {
            if group.len() > WIDTH {
                for _ in group.chunks(WIDTH) {
                    functions.function(count + ty as u32);
                }
            }
        }
        functions
    }

    fn replace_calls(&self, body: wasmparser::FunctionBody<'_>, out: &mut Module) -> Result<()> {
        let raw = body.as_bytes();
        let mut at = 0;
        let mut updated = Vec::new();
        let mut ops = body.get_operators_reader()?;
        let origin = body.range().start;
        while !ops.eof() {
            let begin = (ops.original_position() - origin) as usize;
            match ops.read()? {
                Operator::CallIndirect {
                    type_index,
                    table_index,
                } => {
                    ensure!(
                        table_index == 0 && (type_index as usize) < self.types.len(),
                        "invalid kernel call site"
                    );
                    updated.extend_from_slice(&raw[at..begin]);
                    Call(self.first_helper + type_index).encode(&mut updated);
                    at = (ops.original_position() - origin) as usize;
                }
                Operator::TableGet { .. }
                | Operator::TableSet { .. }
                | Operator::TableInit { .. }
                | Operator::TableCopy { .. }
                | Operator::TableGrow { .. }
                | Operator::TableSize { .. }
                | Operator::TableFill { .. }
                | Operator::ElemDrop { .. }
                | Operator::RefFunc { .. }
                | Operator::ReturnCallIndirect { .. } => {
                    anyhow::bail!("kernel observes or mutates its table")
                }
                _ => {}
            }
        }
        if at == 0 {
            out.raw(raw)
        } else {
            updated.extend_from_slice(&raw[at..]);
            out.raw(&updated)
        }
        Ok(())
    }

    fn helpers(&self, out: &mut Module) {
        let mut start = 1;
        let mut child = self.first_helper + self.types.len() as u32;
        for (ty, targets) in self.types.iter().zip(&self.targets) {
            let idx = ty.params().len() as u32;
            let mut f = Function::new([]);
            if !targets.is_empty() {
                // Check before scaling the index. Never allow a high bit
                // or a read in the padding of the page to alias a slot.
                f.instruction(&LocalGet(idx))
                    .instruction(&I32Const((self.ranks.len() / 2) as i32))
                    .instruction(&I32GeU)
                    .instruction(&If(BlockType::Empty))
                    .instruction(&Unreachable)
                    .instruction(&End);
                f.instruction(&LocalGet(idx))
                    .instruction(&I32Const(1))
                    .instruction(&I32Shl)
                    .instruction(&I32Load16U(MemArg {
                        align: 1,
                        offset: 0,
                        target: MemArgTarget::Memory(self.memory),
                        ordering: None,
                    }))
                    .instruction(&I32Const(start))
                    .instruction(&I32Sub)
                    .instruction(&LocalSet(idx));
                if targets.len() > WIDTH {
                    let end = child + targets.len().div_ceil(WIDTH) as u32;
                    dispatch(&mut f, idx, child..end, true);
                    child = end;
                } else {
                    dispatch(&mut f, idx, targets.iter().copied(), false);
                }
                start += targets.len() as i32;
            } else {
                f.instruction(&Unreachable);
            }
            f.instruction(&End);
            out.raw(f.into_raw_body().as_slice());
        }
        for (ty, targets) in self.types.iter().zip(&self.targets) {
            if targets.len() <= WIDTH {
                continue;
            }
            let idx = ty.params().len() as u32;
            for group in targets.chunks(WIDTH) {
                let mut f = Function::new([]);
                f.instruction(&LocalGet(idx))
                    .instruction(&I32Const(WIDTH as i32 - 1))
                    .instruction(&I32And)
                    .instruction(&LocalSet(idx));
                dispatch(&mut f, idx, group.iter().copied(), false);
                f.instruction(&End);
                out.raw(f.into_raw_body().as_slice());
            }
        }
    }
}

// Each arm terminates in a direct tail call. The default arm traps for
// null, out-of-range and mismatched function references. Tail calls keep
// suspended kernel call depths independent of the dispatch tree.
fn dispatch(f: &mut Function, idx: u32, targets: impl ExactSizeIterator<Item = u32>, split: bool) {
    let n = targets.len() as u32;
    for _ in 0..=n {
        f.instruction(&Block(BlockType::Empty));
    }
    f.instruction(&LocalGet(idx));
    if split {
        f.instruction(&I32Const(WIDTH.trailing_zeros() as i32))
            .instruction(&I32ShrU);
    }
    f.instruction(&BrTable(Cow::Owned((0..n).collect()), n));
    for func in targets {
        f.instruction(&End);
        for param in 0..idx + u32::from(split) {
            f.instruction(&LocalGet(param));
        }
        f.instruction(&ReturnCall(func));
    }
    f.instruction(&End).instruction(&Unreachable);
}

pub(super) fn rewrite(wasm: &[u8]) -> Result<Vec<u8>> {
    let plan = Plan::read(wasm)?;
    let mut out = Module::new();
    let mut done = false;
    for item in Parser::new(0).parse_all(wasm) {
        match item? {
            Payload::TypeSection(_) => out.section(&plan.signatures()?),
            Payload::FunctionSection(_) => out.section(&plan.functions()),
            Payload::TableSection(_) => {
                let mut memory = MemorySection::new();
                memory.memory(MemoryType {
                    minimum: 1,
                    maximum: Some(1),
                    memory64: false,
                    shared: false,
                    page_size_log2: None,
                });
                out.section(&memory);
            }
            Payload::ExportSection(s) => {
                let mut exports = ExportSection::new();
                for e in s {
                    let e = e?;
                    if e.kind != ExternalKind::Table {
                        RoundtripReencoder.parse_export(&mut exports, e)?;
                    }
                }
                out.section(&exports);
            }
            Payload::ElementSection(_) => {}
            Payload::DataCountSection { count, .. } => {
                out.section(&DataCountSection { count: count + 1 })
            }
            Payload::CodeSectionStart { count, size, .. } => {
                let n = plan.functions().len();
                ensure!(
                    count as usize == plan.functions.len(),
                    "unexpected kernel function count"
                );
                out.start_code(n, size);
            }
            Payload::CodeSectionEntry(body) => {
                plan.replace_calls(body, &mut out)?;
                if out.written() as usize == plan.functions.len() {
                    plan.helpers(&mut out);
                    ensure!(
                        out.written() == plan.functions().len(),
                        "incomplete kernel dispatch"
                    );
                    out.end_code()?;
                }
            }
            Payload::DataSection(s) => {
                let mut data = DataSection::new();
                RoundtripReencoder.parse_data_section(&mut data, s)?;
                data.active(
                    plan.memory,
                    &ConstExpr::i32_const(0),
                    plan.ranks.iter().copied(),
                );
                out.section(&data);
                done = true;
            }
            other => {
                if let Some((id, r)) = other.as_section() {
                    out.section(&RawSection {
                        id,
                        data: &wasm[r.start as usize..r.end as usize],
                    });
                }
            }
        }
    }
    ensure!(done, "missing kernel data section");
    out.finish()
}

#[cfg(test)]
#[path = "compact_tests.rs"]
mod tests;
