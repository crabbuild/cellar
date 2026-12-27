<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Managed Linux sandboxes

Install one [SandboxManager](unkernel/workspace/manager.rs) per cell activation.
Share one governed Wasmtime provider on each node. Authenticate the caller,
authorize the target cell and route the request through its namespace.
All sandbox names and forks in that cell share the same owner and SQLite log.

```rust,no_run
use cellar::sdk::{linux_sandbox::{Command, Reply, Request}, Context};
use cellar_container::unkernel::SandboxManager;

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

The [governor](resource-governor.md) checks live usage at boot.
Only committed, idle guests can be reclaimed to admit another guest.

After lease loss the next request to the promoted owner opens the committed
SQLite head. Linux resumes lazily. Inspecting a missing name fails.
Use `expected_epoch` to reject requests based on an old owner. The HTTP
handler returns 409 for a stale epoch or a missing workspace.

Only cell state is fenced. External effects cannot be rolled back.
Never replay a command automatically after losing a reply.

## Try the CLI

The [loopback server](../../examples/native-unkernel/sandbox.rs) runs trusted
commands on a single node. Keep the random checkpoint key private and unchanged
across restarts. Use the same bearer token in the client shell.
Fetch the pinned kernel first, then run from the repository root.

```sh
python3 tools/qualification/unkernel/fetch.py
cargo build --locked -p cellar-main -p cellar-container --features cellar-container/unkernel-wasmtime --bin cellar --example unkernel-sandbox
export CELLAR_SANDBOX_TOKEN="$(openssl rand -hex 32)"
export CELLAR_SANDBOX_KEY="$(openssl rand -hex 32)"
target/debug/examples/unkernel-sandbox ./sandbox-data
```

Use the printed URL as `URL`. The CLI accepts numeric loopback HTTP or HTTPS
and sends no redirected requests. It emits JSON with base64 for command
output. Upload and download handle binary files up to 512 KiB. Downloads
require a new destination.

Invalid commands, paths, fork names and encoded
uploads return HTTP 400 before claiming a workspace or removing a warm guest.
A request body over 1 MiB returns HTTP 413.

```sh
sandbox() { target/debug/cellar sandbox --endpoint "$URL" "$@"; }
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
checks recovery through another live node. The [load test](tests/support/managed_load.rs)
uses identical workspace names in different cells and checks rollback after
failed commands, stale requests and repeated hibernation.

A governed provider exposes `runtime_load()`. Fleet node details aggregate
the counters of live providers. Managed call time includes queueing. Finished
calls include nonzero exits, missing or fenced heads, other errors and dropped
futures. A dropped call can have committed. Inspect its durable generation
before taking further action. No command text, payload or cell ID is recorded.
