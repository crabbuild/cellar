<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Hardware guest execution on Apple Silicon

The opt-in `unkernel-hvf` feature adds the MIT-licensed
[wasmkernel-lane](https://crates.io/crates/wasmkernel-lane) CPU driver.
Cellar runs the pinned set R Linux kernel with Wasmtime. Hypervisor.framework
executes guest user code on one CPU. Use trusted disposable workloads only.
The process must have the hypervisor entitlement and can own one VM.

```sh
cargo build --locked -p cellar-container --features unkernel-hvf --example unkernel-hvf
python3 tools/qualification/unkernel/hvf.py target/debug/examples/unkernel-hvf
```

The [probe](hvf.rs) interrupts a busy loop, then requires hardware syscall exits
from two successive guests and times each boot, command and retirement.
It signs a private copy for testing.

`Image::compile_hvf` requires the set R
`smp.wasm` digest and refuses unsupported hosts. Use the portable image for
templates, volumes and durable workspaces. Hardware writes bypass Wasm
dirty tracking, so this profile rejects checkpoint capture and restore.

For a hardware comparison, build the probe in release mode. Supply a
private checkout of [the pinned reference](https://github.com/Aditya1404Sal/wasmkernel/tree/a408422b3b9c9a128c008f52723acf18e94e69fa).
The script builds a separate reference executable in that checkout.

```sh
cargo build --locked --release -p cellar-container --features unkernel-hvf --example unkernel-hvf
python3 tools/qualification/unkernel/hvf.py target/release/examples/unkernel-hvf --reference "$WK" --rounds 20
```

Both runs time a fresh one-vCPU, 256 MiB guest through a checked shell loop
and retirement after priming. Cellar reuses its compiled image and dispatches
through a cell. WasmKernel starts its machine API with a private code cache.
These measurements include host lifecycle work.
