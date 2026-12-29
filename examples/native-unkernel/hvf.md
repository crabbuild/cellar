<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Hardware guest execution on Apple Silicon

The opt-in `unkernel-hvf` feature adds the MIT-licensed
[wasmkernel-lane](https://crates.io/crates/wasmkernel-lane) CPU driver.
Cellule runs the pinned set R Linux kernel with Wasmtime. Hypervisor.framework
executes guest user code on one CPU. Use trusted disposable workloads only.

The process must have the hypervisor entitlement. A second hardware VM
is refused until the first has retired. The governor reserves guest RAM
plus a 32 MiB page-table pool.

The probe budgets 128 MiB more for
checkpoint pages and scratch buffers while the 256 MiB guest is live.
It checks both peaks and verifies release after deletion. Budget other host
memory separately.

```sh
cargo build --locked -p cellule-container --features unkernel-hvf --example unkernel-hvf
python3 tools/qualification/unkernel/hvf.py target/debug/examples/unkernel-hvf
```

The [probe](hvf.rs) interrupts a busy loop, then requires hardware syscall exits
from two successive guests and times each boot, command and retirement.
It signs a private copy for testing.

A second process must reuse compiled code and release its memory reservation. Use `Image::compile_hvf_cached`
with a trusted private absolute directory for this path. Both processes
verify the source kernel and skip the portable rewrite cache.

`Image::compile_hvf` requires the set R
`smp.wasm` digest and refuses unsupported hosts. Checkpoints are disabled by default.

- `Image::with_hvf_checkpoints` requires matching backend, kernel, CPU ABI,
  memory and root identity.
- Cellule scans parked memory and restores into a fresh VM. The probe checks
  that forks retain independent tmpfs data.
- Writable disks and cross-backend restore remain disabled.

For a hardware comparison, build the probe in release mode. Supply a
private checkout of [the pinned reference](https://github.com/Aditya1404Sal/wasmkernel/tree/a408422b3b9c9a128c008f52723acf18e94e69fa).
The script builds a separate reference executable in that checkout.

```sh
cargo build --locked --release -p cellule-container --features unkernel-hvf --example unkernel-hvf
python3 tools/qualification/unkernel/hvf.py target/release/examples/unkernel-hvf --reference "$WK" --rounds 20
```

The comparison runs each host twice in separate processes and reverses
the order for the second pass. Each process measures the requested number
of fresh one-vCPU, 256 MiB guests through a checked shell loop and retirement
after priming. Ratios below one favor Cellule.

Cellule reuses its compiled image and dispatches
through a cell. WasmKernel starts its machine API with a private code cache.
These measurements include host lifecycle work.
