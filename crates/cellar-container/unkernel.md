<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Disposable Linux guests with unkernel

Give a root cell a temporary Linux shell and filesystem without a Docker socket.

Status: **Experimental** · [Provider](unkernel/mod.rs) · [Rust test](tests/unkernel.rs) · [Durable Object test](../cellar-javascript/tests/unkernel.rs)

```mermaid
flowchart LR
    C["Cell and durable storage"] --> S["Invocation session"]
    S --> P["Rust provider"]
    P --> R["Wasmtime in the Rust host"]
    P --> N["Supervised Node process"]
    R --> W["Linux in WebAssembly and BusyBox"]
    N --> W
```

Try the [runnable Rust example](../../examples/native-unkernel/README.md) to
execute Linux commands and retrieve their results from SQLite after a restart.

## Configure the host

For an embedded Rust host, enable `cellar-container/unkernel-wasmtime` (Rust 1.98+).
Fetch the [pinned kernel](../../tools/qualification/unkernel/fetch.py) once at
packaging time. Supply its bytes from a file or `include_bytes!`. Cellar verifies
the digest and compiles the image synchronously. Share it before serving requests.
Native execution requires no Node.js, JavaScript SDK or Docker installation.

This example uses `anyhow` and reads `unkernel.wasm` from the working directory.
Keep the provider in your application and pass the cell context to each job.

```rust,no_run
use cellar::sdk::{containers::ExecOutput, Context};
use cellar_container::{
    unkernel::{Config, Image, Job, Unkernel},
    Ownership,
};
use std::sync::Arc;

fn provider() -> anyhow::Result<Unkernel> {
    let bytes = std::fs::read("unkernel.wasm")?;
    let image = Arc::new(Image::compile(&bytes)?);
    let config = Config::wasmtime("JobLog", image, Ownership::LocalChecksAndExpiry)?;
    Ok(Unkernel::new(config))
}

async fn count_lines(
    compute: &Unkernel,
    context: &Context,
    data: Vec<u8>,
) -> anyhow::Result<ExecOutput> {
    let job = Job::new(["wc", "-l", "/tmp/input"])
        .file("/tmp/input", data)
        .max_output_bytes(4096);
    compute.run(context, job).await
}
```

[Each job](unkernel/job.rs) gets a private guest within the provider's capacity.
A job leaves existing shells alone. Supply up to 32 distinct absolute file paths
under existing directories and at most 1 MiB of input in total. Files use mode
`0600`. Only use trusted commands. Pass request data through files.

The result holds byte vectors `stdout` and `stderr` and an integer `exit_code`,
including nonzero exits. The combined output limit defaults to 64 KiB and can
reach 1 MiB. Overflow fails the job. The provider waits for teardown on success
and failure. Dropping the future requests cancellation and the supervisor reaps
the guest before releasing capacity. No job is retried.

## Runtime options

Each [Wasmtime guest](unkernel/wasm/kernel.rs) runs on a blocking task in the
execution domain. Linux tasks share RAM only within one guest. The host implements
the pinned kernel's task switches and routes commands and ports over virtio-vsock.

For the separate Node backend, enable `cellar-container/unkernel` and use
`Config::new(class, node, package, ownership)`. Supply absolute paths to Node.js
24.20+ and the [installed package](../../tools/qualification/unkernel/package.json).
Both features are opt-in. The selected backend never falls back to the other.

For a reusable shell, open an [adapter session](README.md#choose-a-provider) per event. For
JavaScript or Python, pass the provider to `Source::container_provider`. Declare the
class in the Workers facade's `containers` list for [Durable Objects](../cellar-javascript/tests/support/unkernel.mjs).
No Dockerfile or engine configuration is needed.

## Lifetime and limits

| Concern | Behavior |
| --- | --- |
| State | Events of the same cell and ownership epoch on this host can share a guest. Keep durable progress in cell storage. |
| Start | A second start replaces the guest. The default entrypoint sleeps until signalled. Custom commands and environment variables stay inside the guest. |
| Isolation | No network backend, host mounts, host callbacks or persistent disk. Guest programs run as guest root by default. Use trusted workloads. |
| Ownership | An old owner cannot use a new epoch's guest. Already accepted work can finish. The old guest can remain until expiry or host shutdown. |
| Resources | Configure guest count, RAM per guest and hard lifetime with `Config::limits`. Budget for runtime overhead separately. Wasmtime limits each guest to 512 Linux tasks. Guest RAM does not cap host CPU or memory. |
| I/O | Commands, process pipes, terminals, files and guest loopback HTTP. HTTP replies are buffered up to the body limit, including through Workers ports. |
| Controls | HUP, INT, KILL and TERM. No internet, snapshots, labels, raw sockets, WebSockets, attached volumes or Docker images. |
| Failure | An interrupted effect can retire the entire guest. A lost response leaves the outcome unknown. Never retry a mutation on that basis. |
| Placement | Direct cells only. This provider cannot fence a shared Raft leader or recover a named sandbox on a different host. |

## Run the qualification

Run the embedded host from the repository root without Node.js.

```sh
python3 tools/qualification/unkernel/fetch.py
cargo nextest run --locked -p cellar-container --features unkernel-wasmtime \
  --test unkernel --run-ignored all --test-threads=1
```

To also test both providers with a JavaScript Durable Object, add Node.js to
`PATH` and run the following commands after fetching the kernel.

```sh
npm ci --prefix tools/qualification/unkernel --ignore-scripts
cargo nextest run --locked -p cellar-container -p cellar-javascript \
  --features cellar-container/unkernel,cellar-javascript/node,cellar-javascript/test-unkernel-wasmtime \
  --test unkernel --run-ignored all --test-threads=1
```

The [upstream SDK](https://github.com/pithings/unkernel) and Linux kernel are
distributed separately. Review their distribution terms before packaging them.
