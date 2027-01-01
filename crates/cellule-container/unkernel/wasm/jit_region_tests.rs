// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::{simplify, Region, Result};
use wasm_encoder::{
    BlockType::Empty,
    CodeSection, ExportKind, ExportSection, Function, FunctionSection,
    Instruction::{self, *},
    Module, TypeSection,
    ValType::{I32, I64},
};
use wasmtime::{Config, Engine, Instance, Store};

fn fixture(ops: &[Instruction<'_>]) -> Vec<u8> {
    fixture_with_result(ops, LocalGet(0))
}

fn fixture_with_result(ops: &[Instruction<'_>], result: Instruction<'_>) -> Vec<u8> {
    let mut m = Module::new();
    let mut types = TypeSection::new();
    types.ty().function([I64, I32], [I64]);
    m.section(&types);
    m.section(FunctionSection::new().function(0));
    m.section(ExportSection::new().export("run", ExportKind::Func, 0));
    let mut f = Function::new([]);
    for op in ops {
        f.instruction(op);
    }
    f.instruction(&result).instruction(&End);
    m.section(CodeSection::new().function(&f));
    m.finish()
}

fn region(body: &[Instruction<'_>], labels: &[u32]) -> Vec<u8> {
    dispatch(Loop(Empty), body, labels)
}

fn dispatch(header: Instruction<'_>, body: &[Instruction<'_>], labels: &[u32]) -> Vec<u8> {
    let mut ops = vec![
        header,
        Block(Empty),
        Block(Empty),
        Block(Empty),
        LocalGet(0),
        I32WrapI64,
        BrTable(labels.into(), 2),
        End,
    ];
    ops.extend_from_slice(body);
    ops.extend([
        I64Const(-1),
        Return,
        End,
        LocalGet(0),
        I64Const(100),
        I64Add,
        Return,
        End,
        LocalGet(0),
        I64Const(200),
        I64Add,
        Return,
        End,
    ]);
    fixture(&ops)
}

fn execute(wasm: &[u8]) -> Result<Vec<i64>> {
    let engine = Engine::new(Config::new().consume_fuel(true))?;
    let module = wasmtime::Module::from_binary(&engine, wasm)?;
    let mut store = Store::new(&engine, ());
    store.set_fuel(10000)?;
    let instance = Instance::new(&mut store, &module, &[])?;
    let run = instance.get_typed_func::<(i64, i32), i64>(&mut store, "run")?;
    [(0, 0), (0, 1), (1, 0), (2, 1), (3, 0)]
        .into_iter()
        .map(|args| Ok(run.call(&mut store, args)?))
        .collect()
}

#[test]
fn only_a_complete_dispatch_table_receives_the_full_region_cutoff() -> Result<()> {
    for (count, extra, expected) in [
        (32, false, Region::Full),
        (30, false, Region::Growing),
        (32, true, Region::Other),
    ] {
        let labels: Vec<u32> = (0..count).collect();
        let mut ops = vec![Loop(Empty)];
        ops.extend((0..count).map(|_| Block(Empty)));
        if extra {
            ops.push(Nop);
        }
        ops.extend([LocalGet(0), I32WrapI64, BrTable(labels.into(), count - 1)]);
        ops.extend((0..=count).map(|_| End));
        let mut bytes = fixture(&ops);
        assert_eq!(simplify(&mut bytes)?, expected);
        assert_eq!(execute(&bytes)?, [0, 0, 1, 2, 3]);
    }
    Ok(())
}

#[test]
fn direct_branches_keep_the_selected_member_and_fallthrough() -> Result<()> {
    for (branch, expected) in [(Br(3), Br(1)), (BrIf(3), BrIf(1))] {
        let mut body = vec![Loop(Empty), I64Const(1), LocalSet(0)];
        if matches!(branch, BrIf(_)) {
            body.push(LocalGet(1));
        }
        let mut direct = body.clone();
        body.extend([branch, End]);
        direct[0] = Block(Empty);
        direct.extend([expected, End]);
        let mut bytes = region(&body, &[0, 1, 2]);
        let before = execute(&bytes)?;
        simplify(&mut bytes)?;
        assert_eq!(bytes, dispatch(Block(Empty), &direct, &[0, 1, 2]));
        assert_eq!(execute(&bytes)?, before);
    }
    Ok(())
}

#[test]
fn preserve_a_self_loop_beside_a_direct_exit() -> Result<()> {
    let body = |header, exit| {
        dispatch(
            header,
            &[
                Loop(Empty),
                LocalGet(1),
                If(Empty),
                I32Const(0),
                LocalSet(1),
                Br(1),
                End,
                I64Const(2),
                LocalTee(0),
                Drop,
                exit,
                End,
            ],
            &[0, 1, 2],
        )
    };
    let mut bytes = body(Loop(Empty), Br(3));
    let before = execute(&bytes)?;
    simplify(&mut bytes)?;
    assert_eq!(bytes, body(Block(Empty), Br(2)));
    assert_eq!(execute(&bytes)?, before);
    Ok(())
}

#[test]
fn retain_dispatch_loop_when_another_branch_still_uses_it() -> Result<()> {
    let body = |branch| {
        [
            I64Const(1),
            LocalSet(0),
            LocalGet(1),
            branch,
            LocalGet(0),
            LocalSet(0),
            Br(2),
        ]
    };
    let mut bytes = region(&body(BrIf(2)), &[0, 1, 2]);
    let before = execute(&bytes)?;
    simplify(&mut bytes)?;
    assert_eq!(bytes, region(&body(BrIf(0)), &[0, 1, 2]));
    assert_eq!(execute(&bytes)?, before);
    Ok(())
}

#[test]
fn never_retarget_unknown_selectors_or_closed_siblings() -> Result<()> {
    for body in [
        vec![I64Const(1), LocalSet(0), LocalGet(0), LocalSet(0), Br(2)],
        vec![
            I64Const(1),
            LocalSet(0),
            LocalGet(1),
            If(Empty),
            I64Const(2),
            LocalSet(0),
            End,
            Br(2),
        ],
        vec![Block(Empty), I64Const(0), LocalSet(0), Br(3), End],
        vec![I64Const(3), LocalSet(0), Br(2)],
    ] {
        let original = region(&body, &[0, 1, 2]);
        let mut bytes = original.clone();
        simplify(&mut bytes)?;
        assert_eq!(bytes, original);
    }
    let original = region(&[I64Const(1), LocalSet(0), Br(2)], &[0, 2, 1]);
    let mut bytes = original.clone();
    simplify(&mut bytes)?;
    assert_eq!(bytes, original);
    Ok(())
}

#[test]
fn backward_targets_include_table_entries_and_default() -> Result<()> {
    for branch in [
        Br(1),
        BrIf(1),
        BrTable([1, 0].as_slice().into(), 0),
        BrTable([0].as_slice().into(), 1),
    ] {
        let original = fixture(&[Loop(Empty), Block(Empty), LocalGet(1), branch, End, End]);
        let mut bytes = original.clone();
        simplify(&mut bytes)?;
        assert_eq!(bytes, original);
    }
    Ok(())
}

#[test]
fn unsupported_control_or_invalid_depth_does_not_partially_rewrite() -> Result<()> {
    let original = fixture(&[
        Loop(Empty),
        End,
        Block(Empty),
        RefNull(wasm_encoder::HeapType::FUNC),
        BrOnNull(0),
        Drop,
        End,
    ]);
    let mut bytes = original.clone();
    simplify(&mut bytes)?;
    assert_eq!(bytes, original);
    let original = fixture(&[Loop(Empty), End, Br(u32::MAX)]);
    let mut bytes = original.clone();
    assert!(simplify(&mut bytes).is_err());
    assert_eq!(bytes, original);
    Ok(())
}

#[test]
fn discard_only_private_selector_assignments_on_direct_jumps() -> Result<()> {
    let dispatch = |body: &[Instruction<'_>], target: &[Instruction<'_>]| {
        let mut ops = vec![
            Loop(Empty),
            Block(Empty),
            Block(Empty),
            LocalGet(0),
            I32WrapI64,
            BrTable([0, 1].as_slice().into(), 1),
            End,
        ];
        ops.extend_from_slice(body);
        ops.push(End);
        ops.extend_from_slice(target);
        ops.extend([I64Const(9), Return, End]);
        fixture_with_result(&ops, I64Const(0))
    };
    let direct = [I64Const(1), LocalSet(0), Br(1)];
    let mut wasm = dispatch(&direct, &[]);
    let expected = execute(&wasm)?;
    simplify(&mut wasm)?;
    assert_eq!(execute(&wasm)?, expected);
    assert!(wasm.windows(6).any(|w| w == [1, 1, 1, 1, 0x0c, 0]));

    // A read in another arm makes the store observable.
    let mut observed = dispatch(&direct, &[LocalGet(0), Return]);
    let expected = execute(&observed)?;
    simplify(&mut observed)?;
    assert_eq!(execute(&observed)?, expected);
    assert!(observed
        .windows(6)
        .any(|w| w == [0x42, 1, 0x21, 0, 0x0c, 0]));

    // Branch back once without rewriting the selector. The next table
    // dispatch must still observe the first member's assignment.
    let mut repeated = dispatch(
        &direct,
        &[LocalGet(1), If(Empty), I32Const(0), LocalSet(1), Br(1), End],
    );
    let expected = execute(&repeated)?;
    simplify(&mut repeated)?;
    assert_eq!(execute(&repeated)?, expected);
    assert!(repeated
        .windows(6)
        .any(|w| w == [0x42, 1, 0x21, 0, 0x0c, 0]));
    Ok(())
}

#[test]
fn outer_loop_can_observe_the_selector_on_reentry() -> Result<()> {
    let mut wasm = fixture_with_result(
        &[
            Loop(Empty),
            Loop(Empty),
            Block(Empty),
            Block(Empty),
            LocalGet(0),
            I32WrapI64,
            BrTable([0, 1].as_slice().into(), 1),
            End,
            I64Const(1),
            LocalSet(0),
            Br(1),
            End,
            LocalGet(1),
            If(Empty),
            I32Const(0),
            LocalSet(1),
            Br(2),
            End,
            End,
            End,
        ],
        I64Const(7),
    );
    let before = execute(&wasm)?;
    simplify(&mut wasm)?;
    assert!(wasm.windows(6).any(|w| w == [0x42, 1, 0x21, 0, 0x0c, 0]));
    assert_eq!(execute(&wasm)?, before);
    Ok(())
}
