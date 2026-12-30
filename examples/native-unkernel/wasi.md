<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Run a WASI Preview 1 command

The [Rust guest](wasi_inputs.rs) enumerates an immutable directory, checks file
metadata and copies both files to stdout. It also checks that writes and reads
outside its grant fail. The [Rust host](wasi.rs) approves the command once
with `WasiProgram::compile_with_inputs` and supplies two binary inputs with
`run_wasi_with_inputs`. Wasmtime executes the program. Linux opens and reads
the files through kwwasi and a read-only 9P mount.

```sh
python3 tools/qualification/unkernel/fetch.py
rustup target add wasm32-wasip1
scratch=$(mktemp -d)
rustc --edition 2021 --target wasm32-wasip1 -O -C strip=symbols \
  examples/native-unkernel/wasi_inputs.rs -o "$scratch/inputs.wasm"
cargo run --locked -p cellule-container --features unkernel-wasmtime \
  --example unkernel-wasi -- tools/qualification/unkernel/unkernel.wasm \
  --inputs "$scratch/inputs.wasm"
```

Expect exit code 0 and base64 stdout `b25lAHR3bwo=` for `one\0two\n`.
Only trusted core modules with the [supported imports](../../crates/cellule-container/workspaces.md#disposable-wasi-commands)
can use this profile.

## Combine files in disposable scratch

The [scratch command](wasi_scratch.rs) reads both inputs and assembles a
binary result in `/tmp`. It keeps a reader open while replacing the file.
It checks the space limit, closes the reader to reclaim space and returns
the original content through stdout. Run after the setup above.

```sh
rustc --edition 2021 --target wasm32-wasip1 -O -C strip=symbols \
  examples/native-unkernel/wasi_scratch.rs -o "$scratch/scratch.wasm"
cargo run --locked -p cellule-container --features unkernel-wasmtime \
  --example unkernel-wasi -- tools/qualification/unkernel/unkernel.wasm \
  --scratch "$scratch/scratch.wasm"
```

Expect the same binary output as the read-only example. The host calls
`WasiProgram::compile_with_scratch` once, then supplies inputs and a 16-byte
budget through `run_wasi_with_scratch`. Pass an empty input list to omit
`/mnt/input`. Other launch modes cannot run a scratch program.

Linux creates a private directory for every run. Files support create,
append, truncate, seek, sync, rename and unlink. Directories support
creation, enumeration, rename and removal. The guest can hold 64 open
files or directories across both grants. Paths below scratch use up to
32 components and 1,024 UTF-8 bytes. Links and parent traversal are unavailable.

The scratch budget ranges from one byte to 8 MiB across 128 entries.
Logical file sizes include holes. Removing an open file releases its
charge on final close. Writes exceeding the budget return `ENOSPC` before
writing. Sync completes inside Linux. Teardown discards every scratch file.

## Run inside a Linux interpreter

The [WASI example](wasi.rs) executes a core WebAssembly command using a
digest-pinned static ARM64 WAMR interpreter inside disposable Linux. The
interpreter and module arrive on a read-only 9P mount. The guest receives no
preopened directories or networking by default. Output is base64 encoded.

With CMake and the ARM64 Linux GNU cross-toolchain installed, use a fresh
private directory for the interpreter. The qualifier builds its own tiny
module and verifies stdout including a NUL byte.

```sh
python3 tools/qualification/unkernel/fetch.py
scratch=$(mktemp -d)
bash tools/qualification/unkernel/build_iwasm.sh "$scratch/wamr"
cargo build --locked -p cellule-container --features unkernel-wasmtime --example unkernel-wasi
python3 tools/qualification/unkernel/wasi.py target/debug/examples/unkernel-wasi \
  tools/qualification/unkernel/unkernel.wasm "$scratch/wamr/build/iwasm"
```

For your own command, pass the kernel, interpreter, trusted interpreter SHA-256
in hex, module and arguments to `unkernel-wasi`. Supply the digest independently
from deployment configuration. This profile excludes components and threads.
