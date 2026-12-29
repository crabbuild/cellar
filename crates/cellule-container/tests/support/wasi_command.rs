// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A wasm32 Preview 1 command. Copy one binary read to both output
//! descriptors then exit with status 7. No WAT parser or guest toolchain.

pub fn echo() -> Vec<u8> {
    command(false)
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
