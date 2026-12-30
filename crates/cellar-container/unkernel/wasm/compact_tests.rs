// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use super::*;
use wasm_encoder::{
    CodeSection, ElementSection, Elements, ExportKind, RefType, TableSection, TableType,
};
use wasmtime::{Engine, Instance, Store};

fn fixture(entries: u32, observes_table: bool) -> Vec<u8> {
    let mut module = wasm_encoder::Module::new();
    let mut types = TypeSection::new();
    types.ty().function([ValType::I64], [ValType::I64]);
    types.ty().function([ValType::I32], [ValType::I32]);
    types
        .ty()
        .function([ValType::I64, ValType::I32], [ValType::I64]);
    types
        .ty()
        .function([ValType::I32, ValType::I32], [ValType::I32]);
    module.section(&types);
    let mut functions = FunctionSection::new();
    for _ in 0..entries {
        functions.function(0);
    }
    functions.function(1).function(2).function(3);
    module.section(&functions);
    let size = u64::from(entries) + 2;
    module.section(TableSection::new().table(TableType {
        element_type: RefType::FUNCREF,
        table64: false,
        minimum: size,
        maximum: Some(size),
        shared: false,
    }));
    let mut exports = ExportSection::new();
    exports.export("__indirect_function_table", ExportKind::Table, 0);
    exports.export("wide", ExportKind::Func, entries + 1);
    exports.export("narrow", ExportKind::Func, entries + 2);
    module.section(&exports);
    // Different signatures are interleaved in the slot order.
    let mut slots: Vec<_> = (0..entries).rev().collect();
    slots.insert((entries / 2) as usize, entries);
    let mut elems = ElementSection::new();
    elems.active(
        None,
        &ConstExpr::i32_const(1),
        Elements::Functions(Cow::Owned(slots)),
    );
    module.section(&elems);
    module.section(&DataCountSection { count: 0 });
    let mut code = CodeSection::new();
    for id in 0..entries {
        let mut f = Function::new([]);
        f.instruction(&LocalGet(0))
            .instruction(&I64Const(i64::from(id)))
            .instruction(&I64Add)
            .instruction(&End);
        code.function(&f);
    }
    let mut narrow = Function::new([]);
    narrow
        .instruction(&LocalGet(0))
        .instruction(&I32Const(71))
        .instruction(&I32Sub)
        .instruction(&End);
    code.function(&narrow);
    for type_index in [0, 1] {
        let mut f = Function::new([]);
        if observes_table {
            f.instruction(&TableSize(0)).instruction(&Drop);
        }
        f.instruction(&LocalGet(0))
            .instruction(&LocalGet(1))
            .instruction(&CallIndirect {
                type_index,
                table_index: 0,
            })
            .instruction(&End);
        code.function(&f);
    }
    module.section(&code);
    module.section(&DataSection::new());
    module.finish()
}

#[test]
fn static_dispatch_preserves_targets_arguments_and_indirect_traps() -> Result<()> {
    let engine = Engine::new(wasmtime::Config::new().wasm_tail_call(true))?;
    for count in [1, 64, 65, 130] {
        let original = fixture(count, false);
        let compact = rewrite(&original)?;
        let mut store = Store::new(&engine, ());
        let mut instances = Vec::new();
        for (wasm, has_table) in [(&original, true), (&compact, false)] {
            let module = wasmtime::Module::from_binary(&engine, wasm)?;
            assert_eq!(
                module.get_export("__indirect_function_table").is_some(),
                has_table
            );
            let instance = Instance::new(&mut store, &module, &[])?;
            instances.push((
                instance.get_typed_func::<(i64, u32), i64>(&mut store, "wide")?,
                instance.get_typed_func::<(i32, u32), i32>(&mut store, "narrow")?,
            ));
        }
        for slot in (0..=count + 2).chain([1 << 31, u32::MAX]) {
            let mut results = Vec::new();
            for (wide, narrow) in &instances {
                let a = wide.call(&mut store, (-111, slot)).ok();
                let b = narrow.call(&mut store, (113, slot)).ok();
                results.push((a, b));
            }
            assert_eq!(results[0], results[1], "group {count}, slot {slot}");
            if slot == count / 2 + 1 {
                assert_eq!(results[1], (None, Some(42)));
            } else if !(1..=count + 1).contains(&slot) {
                assert_eq!(results[1], (None, None));
            } else {
                assert!(results[1].0.is_some() && results[1].1.is_none());
            }
        }
    }
    Ok(())
}

#[test]
fn compact_requires_a_static_table_and_an_smp_profile() -> Result<()> {
    assert!(rewrite(&fixture(64, true))
        .unwrap_err()
        .to_string()
        .contains("observes"));
    for cpus in [0, 1, 17] {
        let error =
            super::super::Image::compile_cached_compact(&[], std::path::Path::new("."), cpus)
                .err()
                .unwrap();
        assert!(error.to_string().contains("2–16"));
    }
    Ok(())
}
