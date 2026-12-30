// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Private kwemu dispatch for a single Linux task. The verified kernel
//! places three helpers just before its block stubs. Generated modules
//! receive only that suffix, never the kernel's full function table.
use anyhow::{ensure, Context as _, Result};
use wasm_encoder::{CodeSection, Encode, Instruction, Module, RawSection};
use wasmparser::{Operator, Parser, Payload};
use wasmtime::{AsContextMut, Func, Ref, RefType, Table, TableType};

// The pinned serial unkernel places its three translation helpers in
// slots 7802..7805. Each block uses the same four-i64 calling convention.
const BASE: u32 = 7802;
pub(super) const FIRST: u32 = 7805;
pub(super) const END: u32 = 8829;
const LEN: u32 = END - BASE;

pub(super) type BlockArgs = (i64, i64, i64, i64);

/// Allocate once, lazily, in the current task's Store. Include any blocks
/// already installed in that Store before the first linked translation.
pub(super) fn view(mut store: impl AsContextMut, kernel: Table) -> Result<Table> {
    ensure!(kernel.size(&store) == u64::from(END), "wrong kwemu table");
    for i in BASE..FIRST {
        let Some(Ref::Func(Some(helper))) = kernel.get(&mut store, u64::from(i)) else {
            anyhow::bail!("missing kwemu helper");
        };
        helper.typed::<BlockArgs, i64>(&store)?;
    }
    let ty = TableType::new(RefType::FUNCREF, LEN, Some(LEN))?;
    let table = Table::new(&mut store, ty, Ref::Func(None))?;
    Table::copy(
        &mut store,
        &table,
        0,
        &kernel,
        u64::from(BASE),
        u64::from(LEN),
    )?;
    Ok(table)
}

/// Update both entry points on install, release and stale-task refresh.
/// Validate both indices before any mutation, including for a parked task.
pub(super) fn publish(
    mut store: impl AsContextMut,
    kernel: Table,
    links: Option<Table>,
    slot: u32,
    func: Func,
) -> wasmtime::Result<()> {
    if !(FIRST..END).contains(&slot)
        || kernel.size(&store) != u64::from(END)
        || links.is_some_and(|t| t.size(&store) != u64::from(LEN))
    {
        return Err(wasmtime::format_err!("invalid kwemu dispatch slot"));
    }
    if let Some(t) = links {
        t.set(&mut store, u64::from(slot - BASE), Ref::Func(Some(func)))?;
    }
    kernel.set(&mut store, u64::from(slot), Ref::Func(Some(func)))
}

/// The emitter uses an absolute kernel index at each indirect call.
/// Translate that operand into a compact index, leaving the argument
/// stack, branch depth, locals and all other instructions unchanged.
/// Out-of-range indices trap against the private table. Guest code never
/// gets to read or change function references.
pub(super) fn lower(bytes: &[u8]) -> Result<(Vec<u8>, bool)> {
    let mut module = Module::new();
    let mut code = CodeSection::new();
    let mut chained = false;
    let mut count = None;
    for item in Parser::new(0).parse_all(bytes) {
        match item? {
            Payload::CodeSectionStart { count: n, .. } => {
                count = Some(n);
            }
            Payload::CodeSectionEntry(body) => {
                let mut function = Vec::with_capacity(body.as_bytes().len());
                let mut cursor = 0;
                for entry in body.get_operators_reader()?.into_iter_with_offsets() {
                    let (op, offset) = entry?;
                    match op {
                        Operator::CallIndirect {
                            table_index: 0,
                            type_index: 0,
                        } => {}
                        Operator::ReturnCallIndirect {
                            table_index: 0,
                            type_index: 0,
                        } => chained = true,
                        Operator::CallIndirect { .. }
                        | Operator::ReturnCallIndirect { .. }
                        | Operator::TableGet { .. }
                        | Operator::TableSet { .. }
                        | Operator::TableInit { .. }
                        | Operator::TableGrow { .. }
                        | Operator::TableSize { .. }
                        | Operator::TableCopy { .. }
                        | Operator::TableFill { .. }
                        | Operator::TableAtomicGet { .. }
                        | Operator::TableAtomicSet { .. }
                        | Operator::TableAtomicRmwXchg { .. }
                        | Operator::TableAtomicRmwCmpxchg { .. } => {
                            anyhow::bail!("unexpected guest table operation")
                        }
                        _ => continue,
                    }
                    let at = usize::try_from(offset - body.range().start)?;
                    function.extend_from_slice(
                        body.as_bytes()
                            .get(cursor..at)
                            .context("invalid guest call offset")?,
                    );
                    Instruction::I32Const(-(BASE as i32)).encode(&mut function);
                    Instruction::I32Add.encode(&mut function);
                    cursor = at;
                }
                function.extend_from_slice(&body.as_bytes()[cursor..]);
                code.raw(&function);
            }
            other => {
                if let Some((id, r)) = other.as_section() {
                    ensure!(count.is_none(), "unexpected section after guest code");
                    module.section(&RawSection {
                        id,
                        data: &bytes[r.start as usize..r.end as usize],
                    });
                }
            }
        }
    }
    ensure!(
        count == Some(code.len()) && !code.is_empty(),
        "missing guest code"
    );
    module.section(&code);
    Ok((module.finish(), chained))
}

#[cfg(test)]
#[path = "jit_dispatch_tests.rs"]
mod tests;
