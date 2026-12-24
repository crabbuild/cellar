<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Disposable Linux guests with unkernel

Give a root cell a temporary Linux shell and filesystem without a Docker socket.

Status: **Experimental** · [Provider](unkernel/mod.rs) · [Rust test](tests/unkernel.rs) · [Durable Object test](../cellar-javascript/tests/unkernel.rs)

```mermaid
flowchart LR
    C["Cell and durable storage"] --> S["Invocation session"]
    S --> P["Rust provider"]
    P --> N["One supervised Node process per guest"]
    N --> W["Linux in WebAssembly and BusyBox"]
```

## Configure the host

Enable the `unkernel` feature on `cellar-container`. Install Node.js 24.20 or newer
and the [pinned package](../../tools/qualification/unkernel/package.json) on every
host. Supply absolute paths to the executable and installed package. The helper checks
the package version before booting. It uses the included base system without downloading
a distribution.

```rust,no_run
use cellar_container::{unkernel::{Config, Unkernel}, Adapter, Ownership};
use std::sync::Arc;

let config = Config::new(
    "Counter",
    "/opt/node/bin/node",
    "/opt/cellar/node_modules/unkernel",
    Ownership::LocalChecksAndExpiry,
)?;
let provider = Arc::new(Unkernel::new(config));
let adapter = Adapter::new(provider);
# Ok::<(), anyhow::Error>(())
```

In Rust, open an [adapter session](README.md#choose-a-provider) per event. For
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
| Resources | Configure guest count, RAM per guest and hard lifetime with `Config::limits`. Account for Node and Wasm overhead separately. Guest RAM does not cap host CPU or memory. |
| I/O | Commands, process pipes, terminals, files and guest loopback HTTP. HTTP replies are buffered up to the body limit, including through Workers ports. |
| Controls | HUP, INT, KILL and TERM. No internet, snapshots, labels, raw sockets, WebSockets, attached volumes or Docker images. |
| Failure | An interrupted effect can retire the entire guest. A lost response leaves the outcome unknown. Never retry a mutation on that basis. |
| Placement | Direct cells only. This provider cannot fence a shared Raft leader or recover a named sandbox on a different host. |

## Run the qualification

From the repository root with the selected Node executable on `PATH`:

```sh
npm ci --prefix tools/qualification/unkernel --ignore-scripts
cargo nextest run --locked -p cellar-container -p cellar-javascript \
  --features cellar-container/unkernel,cellar-javascript/node \
  --test unkernel --run-ignored all --test-threads=1
```

The Rust and Node tests start real Cellar hosts. The [upstream SDK](https://github.com/pithings/unkernel)
and Linux kernel are installed separately. Review their distribution terms before packaging them.
