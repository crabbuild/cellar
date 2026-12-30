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
