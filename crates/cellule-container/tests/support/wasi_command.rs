// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A wasm32 Preview 1 command. Copy one binary read to both output
//! descriptors then exit with status 7. No WAT parser or guest toolchain.

pub fn echo() -> Vec<u8> {
    command(false)
}

/// Use only scratch. The second invocation must also create the same name
/// exclusively, even though the first invocation deliberately leaves it open.
pub fn scratch() -> Vec<u8> {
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
    types.ty().function([I32, I64], [I32]);
    types.ty().function([I32; 3], [I32]);
    types.ty().function([], []);
    types.ty().function([I32, I32, I32, I64, I32], [I32]);
    module.section(&types);
    let mut imports = ImportSection::new();
    for (name, ty) in [
        ("path_open", 0),
        ("fd_write", 1),
        ("fd_seek", 2),
        ("fd_filestat_set_size", 3),
        ("fd_read", 1),
        ("path_create_directory", 4),
        ("fd_pwrite", 6),
    ] {
        imports.import("wasi_snapshot_preview1", name, EntityType::Function(ty));
    }
    module.section(&imports);
    module.section(FunctionSection::new().function(5));
    module.section(MemorySection::new().memory(MemoryType {
        minimum: 1,
        maximum: Some(1),
        memory64: false,
        shared: false,
        page_size_log2: None,
    }));
    let mut exports = ExportSection::new();
    exports.export("memory", ExportKind::Memory, 0);
    exports.export("_start", ExportKind::Func, 7);
    module.section(&exports);
    let mut f = Function::new([(2, I32)]);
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
    let open = |dir, ptr, len, flags, rights, inherit, result| {
        [
            dir,
            I32Const(0),
            I32Const(ptr),
            I32Const(len),
            I32Const(flags),
            I64Const(rights),
            I64Const(inherit),
            I32Const(0),
            I32Const(result),
            Call(0),
        ]
    };
    let rw = (1 << 1) | (1 << 2) | (1 << 6) | (1 << 22);
    // Refuse traversal and a bad return pointer before creating any name.
    expect(&open(I32Const(3), 32, 4, 5, rw, 0, 16), 76);
    expect(&open(I32Const(3), 35, 1, 5, rw, 0, -1), 21);
    // A restricted duplicate of the preopen cannot create entries, grant
    // write rights to another descriptor, or truncate a file.
    expect(&open(I32Const(3), 32, 1, 2, 1 << 13, 1 << 1, 16), 0);
    expect(
        &[
            I32Const(16),
            load.clone(),
            LocalTee(1),
            I32Const(35),
            I32Const(1),
            Call(5),
        ],
        76,
    );
    expect(&open(LocalGet(1), 35, 1, 1, 2, 0, 16), 76);
    expect(&open(LocalGet(1), 35, 1, 0, rw, 0, 16), 76);
    expect(&open(LocalGet(1), 35, 1, 8, 2, 0, 16), 76);
    expect(&open(I32Const(3), 35, 1, 5, rw, 0, 16), 0);
    expect(&open(I32Const(3), 35, 1, 5, rw, 0, 16), 20);
    expect(
        &[
            I32Const(16),
            load.clone(),
            LocalTee(0),
            I64Const(5),
            Call(3),
        ],
        51,
    );
    let seek = |n| [LocalGet(0), I64Const(n), I32Const(0), I32Const(24), Call(2)];
    let io = |fd, op| [fd, I32Const(0), I32Const(1), I32Const(8), Call(op)];
    expect(&seek(1 << 30), 0);
    expect(&io(LocalGet(0), 1), 51);
    expect(&seek(0), 0);
    expect(&io(LocalGet(0), 1), 0);
    expect(&[I32Const(8), load.clone()], 4);
    let positional = |at, out| {
        [
            LocalGet(0),
            I32Const(0),
            I32Const(1),
            I64Const(at),
            I32Const(out),
            Call(6),
        ]
    };
    expect(&positional(1, 8), 51);
    expect(&positional(-1, 8), 28);
    expect(&positional(0, -1), 21);
    expect(&positional(0, 8), 0);
    expect(&[I32Const(8), load.clone()], 4);
    // The ordinary write is still at byte four and exceeds quota.
    expect(&io(LocalGet(0), 1), 51);
    expect(&seek(0), 0);
    expect(
        &[
            I32Const(64),
            I32Const(0),
            I32Store(MemArg {
                offset: 0,
                align: 2,
                target: MemArgTarget::Memory(0),
                ordering: None,
            }),
            LocalGet(0),
            I32Const(0),
            I32Const(1),
            I32Const(8),
            Call(4),
        ],
        0,
    );
    expect(&[I32Const(8), load], 4);
    expect(&io(I32Const(1), 1), 0);
    f.instruction(&End);
    module.section(CodeSection::new().function(&f));
    let mut data = DataSection::new();
    data.active(0, &ConstExpr::i32_const(0), [64, 0, 0, 0, 4, 0, 0, 0]);
    data.active(0, &ConstExpr::i32_const(32), *b"../x");
    data.active(0, &ConstExpr::i32_const(64), [1, 0, 255, 10]);
    module.section(&data);
    module.finish()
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
    types.ty().function([I32, I32, I32, I64, I32], [I32]);
    types.ty().function([I32; 5], [I32]);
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
        ("fd_readdir", 7),
        ("path_filestat_get", 8),
        ("fd_pread", 7),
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
    exports.export("_start", ExportKind::Func, 13);
    module.section(&exports);
    let mut f = Function::new([(2, I32)]);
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
    let dir_rights = (1 << 13) | (1 << 14) | (1 << 18) | (1 << 21);
    let list = |fd, size, cookie| {
        [
            fd,
            I32Const(400),
            I32Const(size),
            I64Const(cookie),
            I32Const(392),
            Call(10),
        ]
    };
    let stat = |fd, ptr, len| {
        [
            fd,
            I32Const(0),
            I32Const(ptr),
            I32Const(len),
            I32Const(512),
            Call(11),
        ]
    };
    let open = |fd, ptr, flags, base, inherit| {
        [
            fd,
            I32Const(0),
            I32Const(ptr),
            I32Const(1),
            I32Const(flags),
            I64Const(base),
            I64Const(inherit),
            I32Const(if flags == 2 { 4 } else { 0 }),
            I32Const(12),
            Call(0),
        ]
    };
    // Preopen contains just "a". A short read ends inside its dirent.
    expect(&list(I32Const(3), 7, 0), 0);
    expect(&[I32Const(392), load.clone()], 7);
    expect(&list(I32Const(3), 80, 0), 0);
    expect(&[I32Const(392), load.clone()], 25);
    expect(&[I32Const(420), load.clone()], 3);
    expect(&[I32Const(424), load.clone()], i32::from(b'a'));
    expect(&list(I32Const(3), 80, 1), 0);
    expect(&[I32Const(392), load.clone()], 0);
    expect(&list(I32Const(3), 80, -1), 28);
    expect(&list(I32Const(3), -1, 0), 21);
    expect(&stat(I32Const(3), -1, 1), 21);
    expect(&stat(I32Const(3), 35, 3), 44);
    expect(&stat(I32Const(3), 32, 1), 0);
    expect(&[I32Const(528), load.clone()], 3);
    expect(
        &[
            I32Const(520),
            load.clone(),
            I32Const(408),
            load.clone(),
            I32Eq,
        ],
        1,
    );
    // Directory rights do not confer an implicit grant to read files.
    expect(&open(I32Const(3), 32, 2, 1 << 13, 0), 0);
    expect(&list(I32Const(-1), 80, 0), 8);
    expect(
        &[
            I32Const(12),
            load.clone(),
            LocalTee(1),
            I32Const(0),
            I32Const(34),
            I32Const(1),
            I32Const(0),
            I64Const(rights),
            I64Const(0),
            I32Const(0),
            I32Const(12),
            Call(0),
        ],
        76,
    );
    expect(&list(LocalGet(1), 80, 0), 76);
    expect(&stat(LocalGet(1), 34, 1), 76);
    expect(&[LocalGet(1), Call(4)], 0);
    // libc asks for the union before it knows the target type.
    expect(&open(I32Const(3), 32, 2, dir_rights | rights, rights), 0);
    expect(
        &[
            I32Const(12),
            load.clone(),
            LocalTee(1),
            I32Const(512),
            Call(5),
        ],
        8,
    );
    expect(&[LocalGet(1), I32Const(512), Call(8)], 0);
    expect(&[I32Const(512), load.clone()], 3 | (4 << 16));
    expect(&[I32Const(520), load.clone()], dir_rights as i32);
    expect(&[I32Const(528), load.clone()], rights as i32);
    expect(&[LocalGet(1), I32Const(512), Call(9)], 0);
    expect(&[I32Const(528), load.clone()], 3);
    // Resume at the first entry's cookie to get the second name.
    expect(&list(LocalGet(1), 25, 0), 0);
    expect(&[I32Const(400), load.clone()], 1);
    expect(&[I32Const(420), load.clone()], 4);
    expect(&[I32Const(424), load.clone()], i32::from(b'b'));
    expect(&stat(LocalGet(1), 34, 1), 0);
    expect(
        &[
            I32Const(520),
            load.clone(),
            I32Const(408),
            load.clone(),
            I32Eq,
        ],
        1,
    );
    expect(&list(LocalGet(1), 32, 1), 0);
    expect(&[I32Const(392), load.clone()], 26);
    expect(
        &[I32Const(424), load.clone()],
        i32::from_le_bytes(*b"cd\0\0"),
    );
    expect(&stat(LocalGet(1), 35, 3), 44);
    expect(&open(LocalGet(1), 34, 2, rights, 0), 54);
    // Undeclared traversal, write rights, a bad result pointer, then success.
    for (ptr, requested, result, errno) in [
        (35, rights, 12, 44),
        (32, 64, 12, 76),
        (32, rights, -1, 21),
        (32, rights | dir_rights, 12, 0),
    ] {
        expect(
            &[
                I32Const(3),
                I32Const(0),
                I32Const(ptr),
                I32Const(3),
                I32Const(0),
                I64Const(requested),
                I64Const(dir_rights | rights),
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
    expect(&[I32Const(228), load.clone()], rights as i32);
    expect(&[I32Const(236), load.clone()], 0);
    expect(&list(LocalGet(0), 25, 0), 54);
    expect(&[LocalGet(0), I32Const(248), Call(9)], 0);
    expect(
        &[LocalGet(0), I64Const(1), I32Const(0), I32Const(16), Call(3)],
        0,
    );
    // Invalid pointers, bad offsets and EOF must not move the cursor.
    for (offset, result, errno) in [(0, -1, 21), (-1, 8, 28), (4, 8, 0), (2, 8, 0)] {
        expect(
            &[
                LocalGet(0),
                I32Const(0),
                I32Const(1),
                I64Const(offset),
                I32Const(result),
                Call(12),
            ],
            errno,
        );
        if offset == 4 {
            expect(&[I32Const(8), load.clone()], 0);
        } else if offset == 2 {
            // Both the three- and four-byte fixtures must return exactly
            // the remainder reported by fd_filestat_get, without seeking.
            expect(
                &[
                    I32Const(8),
                    load.clone(),
                    I32Const(2),
                    I32Add,
                    I32Const(280),
                    load.clone(),
                    I32Eq,
                ],
                1,
            );
        }
    }
    expect(&[LocalGet(0), I32Const(16), Call(7)], 0);
    expect(&[I32Const(16), load.clone()], 1);
    expect(
        &[LocalGet(0), I32Const(0), I32Const(1), I32Const(4), Call(1)],
        0,
    );
    expect(&[LocalGet(0), I32Const(16), Call(7)], 0);
    expect(
        &[
            I32Const(16),
            load.clone(),
            I32Const(280),
            load.clone(),
            I32Eq,
        ],
        1,
    );
    expect(
        &[
            I32Const(520),
            load.clone(),
            I32Const(256),
            load.clone(),
            I32Eq,
        ],
        1,
    );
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
    // Closing the preopen leaves an existing subdirectory usable.
    expect(&[I32Const(3), Call(4)], 0);
    expect(&stat(I32Const(3), 32, 3), 8);
    expect(&open(LocalGet(1), 34, 0, rights, 0), 0);
    expect(&[LocalGet(1), Call(4)], 0);
    expect(&list(LocalGet(1), 25, 0), 8);
    expect(&[I32Const(12), load, Call(4)], 0);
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
