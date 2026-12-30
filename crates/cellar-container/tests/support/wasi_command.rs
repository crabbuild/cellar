// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A wasm32 Preview 1 command. Copy one binary read to both output
//! descriptors then exit with status 7. No WAT parser or guest toolchain.

pub fn echo() -> Vec<u8> {
    command(false)
}

/// Open a nested read-only file, skip the first byte and stream the rest to
/// stdout. Traps if a denied request succeeds or descriptor accounting drifts.
pub fn input() -> Vec<u8> {
    use wasm_encoder::{
        BlockType, CodeSection, ConstExpr, DataSection, EntityType, ExportKind, ExportSection,
        Function, FunctionSection, ImportSection,
        Instruction::*,
        MemArg, MemArgTarget, MemorySection, MemoryType, Module, TypeSection,
        ValType::{I32, I64},
    };
    let mut module = Module::new();
    let mut types = TypeSection::new();
    types
        .ty()
        .function([I32, I32, I32, I32, I32, I64, I64, I32, I32], [I32]);
    types.ty().function([I32; 4], [I32]);
    types.ty().function([I32, I64, I32, I32], [I32]);
    types.ty().function([I32], [I32]);
    types.ty().function([I32; 2], [I32]);
    types.ty().function([I32; 3], [I32]);
    types.ty().function([], []);
    module.section(&types);
    let mut imports = ImportSection::new();
    for (name, ty) in [
        ("path_open", 0),
        ("fd_read", 1),
        ("fd_write", 1),
        ("fd_seek", 2),
        ("fd_close", 3),
        ("fd_prestat_get", 4),
        ("fd_prestat_dir_name", 5),
        ("fd_tell", 4),
        ("fd_fdstat_get", 4),
        ("fd_filestat_get", 4),
    ] {
        imports.import("wasi_snapshot_preview1", name, EntityType::Function(ty));
    }
    module.section(&imports);
    module.section(FunctionSection::new().function(6));
    module.section(MemorySection::new().memory(MemoryType {
        minimum: 1,
        maximum: Some(1),
        memory64: false,
        shared: false,
        page_size_log2: None,
    }));
    let mut exports = ExportSection::new();
    exports.export("memory", ExportKind::Memory, 0);
    exports.export("_start", ExportKind::Func, 10);
    module.section(&exports);
    let mut f = Function::new([(1, I32)]);
    let load = I32Load(MemArg {
        offset: 0,
        align: 2,
        target: MemArgTarget::Memory(0),
        ordering: None,
    });
    let mut expect = |ops: &[wasm_encoder::Instruction<'_>], expected| {
        for op in ops {
            f.instruction(op);
        }
        for op in [
            I32Const(expected),
            I32Ne,
            If(BlockType::Empty),
            Unreachable,
            End,
        ] {
            f.instruction(&op);
        }
    };
    expect(&[I32Const(3), I32Const(200), Call(5)], 0);
    expect(&[I32Const(204), load.clone()], 10);
    expect(&[I32Const(3), I32Const(208), I32Const(10), Call(6)], 0);
    expect(&[I32Const(208), load.clone()], i32::from_le_bytes(*b"/mnt"));
    let rights = (1 << 1) | (1 << 2) | (1 << 5) | (1 << 21);
    // Undeclared traversal, write rights, a bad result pointer, then success.
    for (ptr, requested, result, errno) in [
        (35, rights, 12, 44),
        (32, 64, 12, 76),
        (32, rights, -1, 21),
        (32, rights, 12, 0),
    ] {
        expect(
            &[
                I32Const(3),
                I32Const(0),
                I32Const(ptr),
                I32Const(3),
                I32Const(0),
                I64Const(requested),
                I64Const(0),
                I32Const(0),
                I32Const(result),
                Call(0),
            ],
            errno,
        );
    }
    expect(
        &[
            I32Const(12),
            load.clone(),
            LocalTee(0),
            I32Const(220),
            Call(8),
        ],
        0,
    );
    expect(&[LocalGet(0), I32Const(248), Call(9)], 0);
    expect(
        &[LocalGet(0), I64Const(1), I32Const(0), I32Const(16), Call(3)],
        0,
    );
    expect(
        &[LocalGet(0), I32Const(0), I32Const(1), I32Const(4), Call(1)],
        0,
    );
    expect(&[LocalGet(0), I32Const(16), Call(7)], 0);
    expect(&[I32Const(16), load.clone(), I32Const(280), load, I32Eq], 1);
    expect(
        &[LocalGet(0), I32Const(0), I32Const(1), I32Const(8), Call(2)],
        8,
    );
    expect(
        &[I32Const(1), I32Const(0), I32Const(1), I32Const(8), Call(2)],
        0,
    );
    expect(&[LocalGet(0), Call(4)], 0);
    expect(
        &[LocalGet(0), I32Const(0), I32Const(1), I32Const(4), Call(1)],
        8,
    );
    f.instruction(&End);
    module.section(CodeSection::new().function(&f));
    let mut data = DataSection::new();
    data.active(0, &ConstExpr::i32_const(0), [64, 0, 0, 0, 64, 0, 0, 0]);
    data.active(0, &ConstExpr::i32_const(32), *b"a/b../");
    module.section(&data);
    module.finish()
}

pub fn command(spin: bool) -> Vec<u8> {
    use wasm_encoder::{
        CodeSection, DataSection, ExportKind, ExportSection, Function, FunctionSection,
        ImportSection, Instruction::*, MemorySection, MemoryType, Module, TypeSection,
        ValType::I32,
    };
    let mut module = Module::new();
    let mut types = TypeSection::new();
    types.ty().function([I32; 4], [I32]);
    types.ty().function([I32], []);
    types.ty().function([], []);
    module.section(&types);
    let mut imports = ImportSection::new();
    for (name, index) in [("fd_read", 0), ("fd_write", 0), ("proc_exit", 1)] {
        imports.import(
            "wasi_snapshot_preview1",
            name,
            wasm_encoder::EntityType::Function(index),
        );
    }
    module.section(&imports);
    module.section(FunctionSection::new().function(2));
    module.section(MemorySection::new().memory(MemoryType {
        minimum: 1,
        maximum: Some(1),
        memory64: false,
        shared: false,
        page_size_log2: None,
    }));
    let mut exports = ExportSection::new();
    exports.export("memory", ExportKind::Memory, 0);
    exports.export("_start", ExportKind::Func, 3);
    module.section(&exports);
    let mut function = Function::new([]);
    if spin {
        function
            .instruction(&Loop(wasm_encoder::BlockType::Empty))
            .instruction(&Br(0))
            .instruction(&End);
    }
    // fd_read writes nread over the first iovec's length.
    for (fd, idx, out) in [(0, 0, 4), (1, 1, 8), (2, 1, 8)] {
        for op in [
            I32Const(fd),
            I32Const(0),
            I32Const(1),
            I32Const(out),
            Call(idx),
            If(wasm_encoder::BlockType::Empty),
            Unreachable,
            End,
        ] {
            function.instruction(&op);
        }
    }
    function
        .instruction(&I32Const(7))
        .instruction(&Call(2))
        .instruction(&End);
    module.section(CodeSection::new().function(&function));
    module.section(DataSection::new().active(
        0,
        &wasm_encoder::ConstExpr::i32_const(0),
        [32, 0, 0, 0, 64, 0, 0, 0],
    ));
    module.finish()
}

/// The main instance requests three children, checks the admission limit,
/// then observes their atomic sum via imported RAM. A fresh run starts at zero.
pub fn threads(wait: bool, trap: bool) -> Vec<u8> {
    use wasm_encoder::{
        BlockType, CodeSection, EntityType, ExportKind, ExportSection, Function, FunctionSection,
        ImportSection, Instruction::*, MemArg, MemArgTarget, MemoryType, Module, TypeSection,
        ValType::I32,
    };
    let mut module = Module::new();
    let mut types = TypeSection::new();
    types.ty().function([I32], [I32]);
    types.ty().function([I32], []);
    types.ty().function([], []);
    types.ty().function([I32, I32], []);
    module.section(&types);
    let mut imports = ImportSection::new();
    imports.import(
        "env",
        "memory",
        MemoryType {
            minimum: 1,
            maximum: Some(1),
            shared: true,
            memory64: false,
            page_size_log2: None,
        },
    );
    imports.import("wasi", "thread-spawn", EntityType::Function(0));
    imports.import(
        "wasi_snapshot_preview1",
        "proc_exit",
        EntityType::Function(1),
    );
    module.section(&imports);
    module.section(FunctionSection::new().function(2).function(3));
    let mut exports = ExportSection::new();
    exports.export("memory", ExportKind::Memory, 0);
    exports.export("_start", ExportKind::Func, 2);
    exports.export("wasi_thread_start", ExportKind::Func, 3);
    module.section(&exports);
    let arg = MemArg {
        offset: 0,
        align: 2,
        target: MemArgTarget::Memory(0),
        ordering: None,
    };
    let mut main = Function::new([]);
    for expected in [1, 2, 3, -6] {
        for op in [
            I32Const(4),
            Call(0),
            I32Const(expected),
            I32Ne,
            If(BlockType::Empty),
            Unreachable,
            End,
        ] {
            main.instruction(&op);
        }
    }
    for op in [
        Loop(BlockType::Empty),
        I32Const(0),
        I32AtomicLoad(arg),
        I32Const(18),
        I32Ne,
        BrIf(0),
        End,
        I32Const(0),
        I32AtomicLoad(arg),
        Call(1),
        End,
    ] {
        main.instruction(&op);
    }
    let mut child = Function::new([]);
    if trap {
        child.instruction(&Unreachable);
    }
    if wait {
        for op in [
            I32Const(0),
            I32Const(0),
            I64Const(-1),
            MemoryAtomicWait32(arg),
            Drop,
        ] {
            child.instruction(&op);
        }
    }
    for op in [
        I32Const(0),
        LocalGet(0),
        LocalGet(1),
        I32Add,
        I32AtomicRmwAdd(arg),
        Drop,
        End,
    ] {
        child.instruction(&op);
    }
    module.section(CodeSection::new().function(&main).function(&child));
    module.finish()
}
