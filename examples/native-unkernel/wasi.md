<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Run a WASI Preview 1 command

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
