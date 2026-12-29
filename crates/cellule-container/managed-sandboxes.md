<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Managed Linux sandboxes

## Confine a Linux worker

Install the [namespace launcher](../../examples/native-unkernel/confined.rs)
beside the trusted worker binary in an operator-owned directory. Pass the
absolute path of `unkernel-confined` as the executable to
`IsolatedWorker::new`. Each invocation requires Linux user namespaces and
`/usr/bin/bwrap`. No host compiler cache is mounted.

```sh
cargo build --locked -p cellule-container --features unkernel-wasmtime --example unkernel-worker --example unkernel-confined
target/debug/examples/unkernel-confined "$PWD/tools/qualification/unkernel/unkernel.wasm" "$(mktemp -d)" 180 --self-test
```

The launcher mounts the executables, kernel and libraries read-only.
On ARM64 and x86-64 the worker installs a [syscall filter](../../examples/native-unkernel/worker_os.rs).
Networked jobs share a private Ethernet socket directory with the parent.
Use trusted workloads and external cgroup limits for CPU, RAM and process counts.
Independent isolation review remains necessary.

## Manage a workspace

Install one [SandboxManager](unkernel/workspace/manager.rs) per cell activation.
Share one governed Wasmtime provider on each node. Authenticate the caller,
authorize the target cell and route the request through its namespace.
All sandbox names and forks in that cell share the same owner and SQLite log.

```rust,no_run
use cellule::sdk::{linux_sandbox::{Command, Reply, Request}, Context};
use cellule_container::unkernel::SandboxManager;

async fn inspect(manager: &SandboxManager, ctx: &Context) -> anyhow::Result<Reply> {
    manager.execute(ctx, Request {
        name: "draft".into(),
        expected_epoch: None,
        command: Command::Inspect,
    }).await
}
```

On dedicated nodes call `provider.configure_sandbox_placement(&mut config.actor, 256)?`
before startup. The second argument reserves 256 MiB for checkpoints in the
placement estimate. The resident-cell limit and rebalance weight use the
smallest of available guest slots, RAM slots, vCPU slots and the configured
resident limit. This estimates one guest per resident cell. Additional forks
share that cell.

| Manager | Guest lifecycle |
| --- | --- |
| `SandboxManager::new(provider)` | Reuse a warm guest until hibernation |
| `SandboxManager::isolated(provider, worker)?` | Fresh child per command or transfer, no fallback on failure |

Share one `Arc<IsolatedWorker>` across cells. Use a matching [CPU and RAM profile](workspaces.md#supervised-process-workers).
The cell keeps its checkpoint key and publishes writes in SQLite.
Downloads preserve the generation.

Execution defaults to offline. Use `manager.with_gateway()` to require the
cell's [current grant](unkernel/gateway/mod.rs) for every exec.
Transfers stay offline.

The [governor](resource-governor.md) admits guests at boot and can
reclaim committed idle guests.

After lease loss the next request to the promoted owner opens the committed
SQLite head. Linux resumes lazily. Inspecting a missing name fails.
Use `expected_epoch` to reject requests based on an old owner. The HTTP
handler returns 409 for a stale epoch or a missing workspace.

Only cell state is fenced. External effects cannot be rolled back.
Never replay a command automatically after losing a reply.

## Run cooperating processes

`Sandbox::run_parallel` runs one to eight buffered offline jobs in the same
guest. The first job can stage files and carry a cancellation signal. All
commands share the filesystem. One failed exit rolls back the entire group.
Results follow input order.

`Sandbox::run_tcp` pairs an offline command with one binary exchange over
guest loopback. The successful readiness handshake carries the request.
The caller chooses the exact reply length. The guest port stays private.
Request and response are each limited to 1 MiB.

Use `session.fork_live(ctx, "trial").await?` on a mutable offline
`ManagedSession` to capture its current state into a new workspace. The
parent stays running with its changes private. Aborting it leaves the child
intact. A detached Linux task can resume in the child on first use.

Close all host process pipes and TCP handles first. Forking duplicates secrets
and in-memory application state. Use trusted workloads.

## Try the CLI

The [loopback server](../../examples/native-unkernel/sandbox.rs) runs trusted
commands on a single node. Keep the random checkpoint key private and unchanged
across restarts. Use the same bearer token in the client shell.
Fetch the pinned kernel first, then run from the repository root.

```sh
python3 tools/qualification/unkernel/fetch.py
cargo build --locked -p cellule -p cellule-container --features cellule-container/unkernel-wasmtime --bin cellule --example unkernel-sandbox --example unkernel-worker
export CELLULE_SANDBOX_TOKEN="$(openssl rand -hex 32)"
export CELLULE_SANDBOX_KEY="$(openssl rand -hex 32)"
target/debug/examples/unkernel-sandbox ./sandbox-data
```

Before starting a supervised server on each possible owner, prepare the
kernel with the actual worker binary. The host can have a different Wasmtime
cache key. The last two numbers specify the preparation CPU budget in seconds
and the guest vCPU count. Normal command limits still apply after preparation.

```sh
export CELLULE_UNKERNEL_CACHE="$(mktemp -d)"
export CELLULE_SANDBOX_WORKER="$PWD/target/debug/examples/unkernel-worker"
"$CELLULE_SANDBOX_WORKER" "$PWD/tools/qualification/unkernel/unkernel.wasm" "$CELLULE_UNKERNEL_CACHE" 600 --prepare 1
```

Use the printed URL as `URL`. The CLI accepts numeric loopback HTTP or HTTPS
and sends no redirected requests. It emits JSON with base64 for command
output. Upload and download handle binary files up to 512 KiB. Downloads
require a new destination.

Invalid commands, paths, fork names and encoded
uploads return HTTP 400 before claiming a workspace or removing a warm guest.
A request body over 1 MiB returns HTTP 413.

```sh
sandbox() { target/debug/cellule sandbox --endpoint "$URL" "$@"; }
sandbox create draft
sandbox upload draft README.md /tmp/readme
sandbox exec draft -- wc -c /tmp/readme
sandbox fork draft copy
sandbox inspect copy
sandbox hibernate draft
sandbox download copy /tmp/readme recovered.md
sandbox destroy draft
sandbox destroy copy
```

The [CLI test](../../examples/native-unkernel/sandbox_smoke.py) checks a clean restart
and kills its own host after a commit acknowledgement. The [fleet test](tests/support/managed.rs) isolates the owner and
checks recovery through another live node. The `linux-recovery` workflow
also discards a successful worker reply before publication and verifies the
previous generation, file bytes and resource reclamation.

The [load test](tests/support/managed_load.rs)
uses identical workspace names in different cells and checks rollback after
failed commands, stale requests and repeated hibernation.

A governed provider exposes `runtime_load()`. Fleet node details aggregate
the counters of live providers. Managed call time includes queueing. Finished
calls include nonzero exits, missing or fenced heads, other errors and dropped
futures. A dropped call can have committed. Inspect its durable generation
before taking further action. No command text, payload or cell ID is recorded.

## Embed the client

The native Rust client uses the same checks as the CLI. A bearer token
authorizes every cell in the example process. Use a separate endpoint for
each trust domain.

```rust,no_run
use cellule::sdk::linux_sandbox::{Client, Command, Reply, Request};

async fn inspect(url: &str, token: &str) -> anyhow::Result<Reply> {
    Client::new(url.parse()?, Some(token))?.execute(&Request {
        name: "draft".into(), expected_epoch: None, command: Command::Inspect,
    }).await
}
```

## Delegate execution to a WebAssembly component

Enable `unkernel-component` to link the [execute import](unkernel/commands.wit)
with [Commands](unkernel/component.rs). The embedder selects the cell endpoint,
workspace, owner epoch and attempt limit. Only argv and the result cross the
component boundary. An import can execute any command in that workspace.
Keep separate workloads in separate workspaces.

The [probe](../../examples/native-unkernel/component.rs) uses a
[component](../../examples/native-unkernel/component.wat) to run `uname -s`,
check the Linux output and try a second call after exhausting its budget.

```sh
cargo build --locked -p cellule -p cellule-container --features cellule-container/unkernel-component-probe \
  --bin cellule --example unkernel-sandbox --example unkernel-component
CELLULE_COMPONENT_PROBE=target/debug/examples/unkernel-component python3 examples/native-unkernel/sandbox_smoke.py
```

## Run on a private Kubernetes cluster

Use one replica with a CSI volume supporting ReadWriteOncePod. The
[deployment](../../examples/native-unkernel/kubernetes/sandbox.yaml) uses
loopback only and denies network traffic with a compatible network plugin.
This example runs a single node. Keep the checkpoint key with the data.
Do not scale the replica count.

Build on a matching Linux machine after downloading the pinned kernel.

```sh
cargo build --locked --release -p cellule-container --features unkernel-wasmtime --example unkernel-sandbox
context=$(mktemp -d)
cp target/release/examples/unkernel-sandbox tools/qualification/unkernel/unkernel.wasm "$context/"
docker build -f examples/native-unkernel/kubernetes/Dockerfile -t cellule-sandbox:local "$context"
```

Load the image onto the target node. In a dedicated namespace provision a
Secret named `cellule-linux` with a random bearer `token` and an independent
32-byte hex checkpoint `key`. Mounts are read on startup. Keep credentials
outside the build context. Access to port forwarding grants network access
to the process.

```sh
kubectl apply -k examples/native-unkernel/kubernetes
kubectl port-forward deployment/cellule-linux 8787:8787
```

Use `http://127.0.0.1:8787/project` with the client. After a restart, inspect
the saved workspace before submitting more work.
