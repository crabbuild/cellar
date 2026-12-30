<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Native Linux resource governor

The optional [resource governor](unkernel/governor/mod.rs) reserves guest RAM
and vCPU workers together before boot. A provider shares its limits across
cells. A cell shares its limits across ownership epochs. Idle resident guests
still count. Checkpoint RAM includes sparse pages, deltas and page copy buffers.
Shared pages count once until the last reference drops.

Checkpoint charges follow each allocation until its last view drops.
Building a copy-on-write mapping temporarily charges both the sparse source
and the new backing. A shared mapping counts once, including when a delta
retains a slice. Each live guest still reserves its full RAM for private writes.

```rust,no_run
use cellule_container::{
    unkernel::{Config, Image, RuntimeLimits, Unkernel},
    Ownership,
};
use std::sync::Arc;

fn provider() -> anyhow::Result<Unkernel> {
    let bytes = std::fs::read("unkernel.wasm")?;
    let image = Arc::new(Image::compile(&bytes)?);
    let config = Config::wasmtime("JobLog", image, Ownership::LocalChecksAndExpiry)?
        .template_memory_limits(256 << 20, 64 << 20)?
        .resource_limits(RuntimeLimits::default()
            .total_memory_mib(512)
            .cell_memory_mib(256)
            .checkpoint_memory_mib(128)
            .max_guests_per_cell(2)
            .max_vcpus(4)
            .max_vcpus_per_cell(2)
            .cpu_time_per_second(std::time::Duration::from_millis(1500))
            .cpu_time_per_guest(std::time::Duration::from_secs(10)))?;
    Ok(Unkernel::new(config))
}
```

| Execution mode | CPU accounting on Linux and macOS |
| --- | --- |
| Embedded | All vCPU threads from boot through retirement |
| [Supervised](unkernel/worker/cpu/mod.rs) | Entire child process, with a final check before accepting output |
| Standalone `IsolatedWorker::run` | No provider governor |

A resident VM shares its budget across commands. Sleeping waits use the
separate wall lifetime. Sampling can overshoot. Concurrent vCPU limits
bound worker counts.

The provider replenishes its shared CPU allowance continuously. The example
permits an average of 1.5 cores with a burst of 1.5 CPU seconds. The guest
whose sample exceeds either CPU budget stops. Other guests retain their
individual budgets. The shared allowance survives guest retirement.

Inspect current reservations, peaks, refusals and interruptions with
`Unkernel::resource_usage()`. Downcast errors to `ResourceLimit`. A CPU
interruption or failed checkpoint may follow guest side effects. Do not
automatically replay a mutation.

Reserve extra host memory for compiled code, runtime overhead, disks,
compressed artifacts and I/O buffers. These limits do not bound process RSS.
See the [pressure benchmark](../../examples/native-unkernel/governor.rs).

Measure warm commands and prepared restores with [the benchmark](../../examples/native-unkernel/bench.rs).

```sh
CELLULE_UNKERNEL_GOVERNOR=1 CELLULE_UNKERNEL_TEMPLATES=1 target/debug/examples/unkernel-bench 4 10 100
```
