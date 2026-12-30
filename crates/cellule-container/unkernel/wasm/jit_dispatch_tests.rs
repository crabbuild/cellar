// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use wasm_encoder::{
    ExportKind, ExportSection, Function, FunctionSection, ImportSection, TypeSection, ValType,
};
use wasmtime::{Config, Engine, Instance, Store};

fn block(op: Instruction<'_>) -> Vec<u8> {
    let mut module = Module::new();
    let mut types = TypeSection::new();
    types.ty().function([ValType::I64; 4], [ValType::I64]);
    types.ty().function([ValType::I32], [ValType::I64]);
    module.section(&types);
    let mut imports = ImportSection::new();
    imports.import(
        "env",
        "table",
        wasm_encoder::TableType {
            element_type: wasm_encoder::RefType::FUNCREF,
            table64: false,
            minimum: 0,
            maximum: None,
            shared: false,
        },
    );
    module.section(&imports);
    let mut functions = FunctionSection::new();
    functions.function(1);
    module.section(&functions);
    let mut exports = ExportSection::new();
    exports.export("f", ExportKind::Func, 0);
    module.section(&exports);
    let mut f = Function::new([]);
    for i in 1..=4 {
        f.instruction(&Instruction::I64Const(i));
    }
    f.instruction(&Instruction::LocalGet(0));
    f.instruction(&op);
    f.instruction(&Instruction::End);
    let mut code = CodeSection::new();
    code.function(&f);
    module.section(&code);
    module.finish()
}

#[test]
fn calls_and_tail_calls_only_reach_current_task_helpers_and_blocks() -> Result<()> {
    let engine = Engine::new(Config::new().wasm_tail_call(true))?;
    let mut store = Store::new(&engine, ());
    let stub = Func::wrap(&mut store, |a: i64, b: i64, c: i64, d: i64| {
        1000 * a + 100 * b + 10 * c + d
    });
    let compiled = Func::wrap(&mut store, |_: i64, _: i64, _: i64, _: i64| 7i64);
    // Even the forbidden prefix contains perfectly callable functions.
    let ty = TableType::new(RefType::FUNCREF, END, Some(END))?;
    let kernel = Table::new(&mut store, ty, Ref::Func(Some(stub)))?;
    publish(&mut store, kernel, None, END - 1, compiled)?;
    let links = view(&mut store, kernel)?;
    let sibling = view(&mut store, kernel)?;
    assert_eq!(links.size(&store), u64::from(LEN));
    for (op, tail) in [
        (
            Instruction::CallIndirect {
                type_index: 0,
                table_index: 0,
            },
            false,
        ),
        (
            Instruction::ReturnCallIndirect {
                type_index: 0,
                table_index: 0,
            },
            true,
        ),
    ] {
        let (bytes, chained) = lower(&block(op))?;
        assert_eq!(chained, tail);
        let module = wasmtime::Module::from_binary(&engine, &bytes)?;
        let first = Instance::new(&mut store, &module, &[links.into()])?;
        let second = Instance::new(&mut store, &module, &[sibling.into()])?;
        let call = first.get_typed_func::<u32, i64>(&mut store, "f")?;
        let other = second.get_typed_func::<u32, i64>(&mut store, "f")?;
        for slot in BASE..=FIRST {
            assert_eq!(call.call(&mut store, slot)?, 1234);
        }
        assert_eq!(call.call(&mut store, END - 1)?, 7);
        for slot in [0, BASE - 1, END, u32::MAX] {
            let err = call.call(&mut store, slot).unwrap_err();
            assert!(matches!(
                err.downcast_ref::<wasmtime::Trap>(),
                Some(wasmtime::Trap::TableOutOfBounds)
            ));
        }
        for slot in [FIRST - 1, END] {
            assert!(publish(&mut store, kernel, Some(links), slot, compiled).is_err());
        }
        assert_eq!(call.call(&mut store, FIRST - 1)?, 1234);
        for (func, expected) in [(compiled, 7), (stub, 1234)] {
            publish(&mut store, kernel, Some(links), FIRST, func)?;
            assert_eq!(call.call(&mut store, FIRST)?, expected);
            assert_eq!(other.call(&mut store, FIRST)?, 1234);
            let Some(Ref::Func(Some(actual))) = kernel.get(&mut store, u64::from(FIRST)) else {
                anyhow::bail!("kernel entry disappeared");
            };
            assert_eq!(
                actual
                    .typed::<BlockArgs, i64>(&store)?
                    .call(&mut store, (1, 2, 3, 4))?,
                expected
            );
        }
    }
    Ok(())
}

#[test]
fn dispatch_rejects_table_access_and_unrelated_call_types() {
    for op in [
        Instruction::TableGet(0),
        Instruction::TableSet(0),
        Instruction::TableGrow(0),
        Instruction::TableSize(0),
        Instruction::TableFill(0),
        Instruction::TableCopy {
            src_table: 0,
            dst_table: 0,
        },
        Instruction::CallIndirect {
            type_index: 1,
            table_index: 0,
        },
        Instruction::ReturnCallIndirect {
            type_index: 0,
            table_index: 1,
        },
    ] {
        assert!(lower(&block(op)).is_err());
    }
}
