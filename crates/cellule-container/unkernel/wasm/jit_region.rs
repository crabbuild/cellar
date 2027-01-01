// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Simplify the pinned kwemu emitter's region dispatch before compilation.
//! Members without a back edge need no loop header. A branch to a known
//! later member can exit an enclosing block directly, skipping a trip
//! through the dispatcher. All cycles retain Wasmtime's epoch checks.
use anyhow::{ensure, Context as _, Result};
use wasmparser::{BlockType, BrTable, Operator, Parser, Payload};

// kwemu's max_members is 16. Each member has checked and unchecked
// entries. At capacity, adding a block cannot recompile this region.
const FULL_TABLE: usize = 2 * 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Region {
    Growing,
    Full,
    Other,
}

#[derive(Default)]
struct Label {
    offset: usize,
    unused_loop: bool,
}

fn target_index(stack: &[Label], depth: u32) -> Result<usize> {
    stack
        .len()
        .checked_sub(1)
        .and_then(|top| top.checked_sub(depth as usize))
        .context("invalid guest branch depth")
}

struct Dispatch {
    header: usize,
    selector: u32,
    count: usize,
}

impl Dispatch {
    // Accept only the exact, side-effect-free prefix of emitMembersOf:
    // loop, N empty blocks, local.get, i32.wrap_i64, br_table 0..N-1 N-1.
    fn read(bytes: &[u8], stack: &[Label], at: usize, table: BrTable<'_>) -> Option<Self> {
        let count = table.len() as usize;
        if !(1..=FULL_TABLE).contains(&count) || table.default() as usize != count - 1 {
            return None;
        }
        let header = stack.get(stack.len().checked_sub(count + 1)?)?.offset;
        let prefix = bytes.get(header..at)?;
        if prefix.len() != 2 * count + 5 || !prefix.starts_with(&[0x03, 0x40]) {
            return None;
        }
        let (blocks, select) = prefix[2..].split_at(count * 2);
        let [0x20, selector, 0xa7] = *select else {
            return None;
        };
        if selector >= 128
            || !blocks.as_chunks::<2>().0.iter().all(|b| *b == [0x02, 0x40])
            || !table
                .targets()
                .enumerate()
                .all(|(i, t)| t.ok() == Some(i as u32))
        {
            return None;
        }
        Some(Self {
            header,
            selector: selector.into(),
            count,
        })
    }

    fn forward(&self, stack: &[Label], target: usize, destination: usize) -> Option<u8> {
        if stack[target].offset != self.header || destination >= self.count {
            return None;
        }
        // The table counts blocks from the inside out. Check the original
        // block is still open: an equal depth can name a different sibling.
        let distance = self.count - destination;
        let slot = target + distance;
        if stack.get(slot)?.offset != self.header + 2 * distance {
            return None;
        }
        u8::try_from(stack.len() - 1 - slot).ok()
    }
}

// Preserve encoded offsets and patch only decoded instructions. Wasmtime
// still validates the complete module. An unfamiliar control instruction
// abandons the whole plan before any byte has changed.
pub(super) fn simplify(bytes: &mut [u8]) -> Result<Region> {
    let mut region = Region::Other;
    let mut stack = Vec::new();
    let mut patches = Vec::new();
    let mut redundant = Vec::new();
    for section in Parser::new(0).parse_all(&*bytes) {
        let Payload::CodeSectionEntry(body) = section? else {
            continue;
        };
        let mut dispatch: Option<Dispatch> = None;
        let mut constant = None;
        let mut destination = None;
        // After a direct jump, the dispatcher no longer consumes its
        // selector. Omit the write only if the selector has no other
        // readers and every remaining trip through the table supplies
        // its own value. A second table or an unknown back edge cancels
        // this optimization for the whole function.
        let first = redundant.len();
        let mut seen_table = false;
        let mut isolated = true;
        stack.push(Label::default()); // function label
        for item in body.get_operators_reader()?.into_iter_with_offsets() {
            let (op, offset) = item?;
            let at = usize::try_from(offset)?;
            let previous = constant.take();
            match op {
                Operator::I64Const { value } => {
                    constant = Some((value, at));
                    continue;
                }
                Operator::LocalSet { local_index } | Operator::LocalTee { local_index } => {
                    if dispatch.as_ref().is_some_and(|d| d.selector == local_index) {
                        destination = previous.and_then(|(n, start)| {
                            let index = usize::try_from(n).ok()?;
                            let removable =
                                matches!(op, Operator::LocalSet { .. }) && bytes[at + 1] < 128;
                            Some((index, removable.then_some(start..at + 2)))
                        });
                    }
                    continue;
                }
                Operator::LocalGet { local_index } => {
                    if dispatch.as_ref().is_some_and(|d| d.selector == local_index) {
                        isolated = false;
                    }
                    continue;
                }
                Operator::Loop { .. } | Operator::Block { .. } | Operator::If { .. } => {
                    stack.push(Label {
                        offset: at,
                        unused_loop: matches!(
                            op,
                            Operator::Loop {
                                blockty: BlockType::Empty
                            }
                        ),
                    });
                }
                Operator::End => {
                    let label = stack.pop().context("invalid guest end")?;
                    if label.unused_loop {
                        patches.push((label.offset, 0x02)); // block
                    }
                }
                Operator::Br { relative_depth } | Operator::BrIf { relative_depth } => {
                    let mut target = target_index(&stack, relative_depth)?;
                    if let Some(table) = &dispatch {
                        if stack[target].offset == table.header && destination.is_none() {
                            isolated = false;
                        }
                    }
                    if let (Some(table), Some((i, assignment))) = (&dispatch, destination.take()) {
                        // Preserve the encoded width. The forward depth is
                        // strictly smaller than the original branch depth.
                        if bytes[at + 1] < 128 {
                            if let Some(depth) = table.forward(&stack, target, i) {
                                patches.push((at + 1, depth));
                                // br_if still needs its assignment on fallthrough.
                                if matches!(op, Operator::Br { .. }) {
                                    redundant.extend(assignment);
                                }
                                // Only surviving back edges need a loop header.
                                target = stack.len() - 1 - usize::from(depth);
                            }
                        }
                    }
                    stack[target].unused_loop = false;
                }
                Operator::BrTable { targets } => {
                    let default = target_index(&stack, targets.default())?;
                    stack[default].unused_loop = false;
                    for label in targets.targets() {
                        let target = target_index(&stack, label?)?;
                        stack[target].unused_loop = false;
                    }
                    isolated &= !seen_table;
                    seen_table = true;
                    dispatch = Dispatch::read(bytes, &stack, at, targets);
                    if let Some(table) = &dispatch {
                        // An enclosing loop could re-enter the table
                        // through its initial path with the old selector.
                        isolated &= !stack
                            .iter()
                            .skip(1)
                            .take_while(|label| label.offset != table.header)
                            .any(|label| bytes[label.offset] == 0x03);
                        if table.count == FULL_TABLE {
                            region = Region::Full;
                        } else if region != Region::Full {
                            region = Region::Growing;
                        }
                    }
                }
                Operator::Else | Operator::Unreachable | Operator::Return => {}
                // Nop, calls, select/drop, locals, globals, memory, numeric,
                // bulk operations, SIMD and atomics cannot branch to a label.
                _ if matches!(bytes[at], 0x01 | 0x10..=0x13 | 0x1a..=0x1c | 0x20..=0xc4 | 0xfc..=0xfe) => {
                    continue
                }
                _ => return Ok(Region::Other),
            }
            // Do not propagate constants across a control-flow boundary.
            destination = None;
        }
        if !isolated {
            redundant.truncate(first);
        }
        ensure!(stack.is_empty(), "unterminated guest function");
    }
    for (at, value) in patches {
        bytes[at] = value;
    }
    for range in redundant {
        bytes[range].fill(0x01); // nop, preserving all instruction offsets
    }
    Ok(region)
}

#[cfg(test)]
#[path = "jit_region_tests.rs"]
mod tests;
