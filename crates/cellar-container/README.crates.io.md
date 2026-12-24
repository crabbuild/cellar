<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# cellar-container

Give a cell its own container or sandbox, and control it with one API from Rust, Python
and TypeScript.

[Design](https://github.com/crabbuild/cellar/blob/v0.4.0/docs/design/containers.md) · [Runnable example](https://github.com/crabbuild/cellar/blob/v0.4.0/examples/native-container/README.md) · [Operation matrix](https://github.com/crabbuild/cellar/blob/v0.4.0/crates/cellar-container/compatibility.md) · [Integrations guide](https://github.com/crabbuild/cellar/blob/v0.4.0/docs/09-integrations.md)

```mermaid
flowchart LR
    R["Rust"] --> S["Ownership and durability checks"]
    P["Python"] --> S
    T["TypeScript"] --> S
    S --> L["Docker or Podman on the node"]
    S --> H["Hosted sandbox service"]
    S --> C["Your own provider"]
```

Your application asks for a container. The Rust host decides where it runs, which image
it uses, and which credentials and network policy apply.

## Use it

This cell starts its container on the first request, and then runs a command in it:

```rust,no_run
use cellar::sdk::{
    containers::{ExecOptions, StartOptions},
    http::Response,
    Cell, Context, HandlerFuture, Invocation, Output,
};
use std::{sync::Arc, time::Duration};

#[derive(Default)]
struct Sandbox {
    startup: tokio::sync::Mutex<()>,
}

impl Cell for Sandbox {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(_) = event else {
                return Ok(Output::Done);
            };
            let container = context.container()?;
            {
                // A second `start` would replace the running container.
                let _startup = self.startup.lock().await;
                if !container.running(&context)? {
                    container.start(&context, StartOptions::default()).await?;
                    container
                        .port(&context, 8080)?
                        .wait_ready(&context, Duration::from_secs(20))
                        .await?;
                }
            }
            let options = ExecOptions {
                cmd: vec!["/app/server".into(), "--tool".into()],
                ..Default::default()
            };
            let output = container.exec_output(&context, options, 4096).await?;
            let response = Response::new(200, output.stdout, Vec::new());
            Ok(Output::Http(response.into_http(&context)?))
        })
    }
}
```

The same cell in Python:

```python
import asyncio
from cellar import Response

class Sandbox:
    def __init__(self):
        self.startup = asyncio.Lock()

    async def fetch(self, request, ctx):
        container = ctx.container
        async with self.startup:
            if not await container.running():
                await container.start()
                await container.port(8080).wait_ready(timeout_ms=20000)
        output = await container.exec_output(["/app/server", "--tool"], max_bytes=4096)
        return Response(output.stdout)
```

TypeScript uses camel case, such as `ctx.container.execOutput({ cmd: ["/app/tool"] }, 4096)`.
[Declare the class and its image](https://github.com/crabbuild/cellar/blob/v0.4.0/crates/cellar-container/docker.md#declare-a-container) in your project file.

## Choose a provider

| Provider | Runs on | Choose it for |
| --- | --- | --- |
| [Local engine](https://github.com/crabbuild/cellar/blob/v0.4.0/crates/cellar-container/docker.md), the default | Docker or Podman on the cell's node | Every operation except snapshots |
| [unkernel](https://github.com/crabbuild/cellar/blob/v0.4.0/crates/cellar-container/unkernel.md) | Linux in embedded Wasmtime or a Node.js process | Disposable offline shells and HTTP services without Docker |
| [Cloudflare](https://github.com/crabbuild/cellar/blob/v0.4.0/crates/cellar-container/cloudflare.md) | Cloudflare Containers, behind your Worker | Hosted processes, terminals, HTTP ports and snapshots |
| [Modal](https://github.com/crabbuild/cellar/blob/v0.4.0/crates/cellar-container/modal.md) | Modal Sandboxes, behind your gateway | Commands and files in an image that you define in Python |
| [Daytona](https://github.com/crabbuild/cellar/blob/v0.4.0/crates/cellar-container/daytona.md) | Daytona sandboxes | Commands and files from a snapshot |
| [E2B](https://github.com/crabbuild/cellar/blob/v0.4.0/crates/cellar-container/e2b.md) | E2B sandboxes | Commands and files from a template |
| [Runloop](https://github.com/crabbuild/cellar/blob/v0.4.0/crates/cellar-container/runloop.md) | Runloop Devboxes | Commands that must have no network |
| [Vercel](https://github.com/crabbuild/cellar/blob/v0.4.0/crates/cellar-container/vercel.md) | Vercel Sandboxes | Commands and files in a Vercel project |
| [Fenced controller](https://github.com/crabbuild/cellar/blob/v0.4.0/crates/cellar-container/controller.md) | Docker on a separate trusted host | Cells in a shared Raft group |
| [Your own](https://github.com/crabbuild/cellar/blob/v0.4.0/crates/cellar-container/providers.md) | Anything | A backend that Cellar does not ship |

Every provider except the local engine is experimental. Test your own account, image and
failure handling before you depend on one in production.

Select the provider in your Rust host:

| Application | Select the provider with |
| --- | --- |
| Rust | `Adapter::new(provider)` |
| Python | `cellar_python::Source::container_provider(provider)` |
| JavaScript, TypeScript | `cellar_javascript::Source::container_provider(provider)` |

In Rust, `context.container()` is a typed API for the local engine and the fenced
controller. For any other provider, open one `Session` for each event:

```rust,no_run
use cellar::sdk::Context;
use cellar_container::{Adapter, Limits, Operation};
use serde_json::json;

async fn running(adapter: &Adapter, ctx: &Context) -> anyhow::Result<bool> {
    let session = adapter.session();
    let limits = Limits { max_body_bytes: 1024 * 1024 };
    let value = session
        .execute(ctx, Operation::Running, json!({}), &limits)
        .await?;
    Ok(serde_json::from_value(value)?)
}
```

The [wire reference](https://github.com/crabbuild/cellar/blob/v0.4.0/crates/cellar-container/providers.md#wire-reference) lists each operation's input and
result.

## Check what is supported

Providers support different operations. `capabilities` answers without contacting the
provider:

```rust
use cellar_container::{Adapter, Environment, Limits};

let limits = Limits { max_body_bytes: 1024 * 1024 };
let capabilities = Adapter::default().capabilities(&limits);
assert_eq!(capabilities.provider, "native");
assert_eq!(capabilities.environment, Environment::Linux);
assert_eq!(capabilities.max_resources, Some(64));
```

| Field | Meaning |
| --- | --- |
| `operations` | What you can call. Anything else is refused before it reaches the provider. |
| `fencing` | How strongly the provider [enforces ownership](https://github.com/crabbuild/cellar/blob/v0.4.0/crates/cellar-container/compatibility.md#ownership) |
| `max_body_bytes` | Limit for each body, chunk or result |
| `max_resources` | Open handles for each event. `null` means unknown, not unlimited. |
| `exec_pty` | Whether processes can have a terminal |

In Python and TypeScript, call `await ctx.container.capabilities()`.

## What you can rely on

| Topic | Rule |
| --- | --- |
| Ownership | Only the cell's current activation controls its container. Cellar checks before and after every call. Facets and stateless handlers are refused. |
| Durability | A call that changes something waits until the cell's earlier writes are durable. |
| Retries | Cellar never repeats a call. `Validation`, or outcome `not_committed`, proves that nothing happened. Treat every other failure as unknown. |
| Handles | Processes, sockets and streams close when their event ends. The container keeps running. |
| Disk | The container's files are temporary. Keep progress in the cell. |
| Isolation | The host chooses the image, limits, runtime and network policy. Application code cannot change them. |

## Guides

| To | Read |
| --- | --- |
| Follow processes, call ports, intercept outbound HTTP | [Processes, ports and streams](https://github.com/crabbuild/cellar/blob/v0.4.0/crates/cellar-container/streams.md) |
| Move data in and out | [Files](https://github.com/crabbuild/cellar/blob/v0.4.0/crates/cellar-container/files.md) |
| Use several providers, and recover from a lost reply | [Named slots and recovery](https://github.com/crabbuild/cellar/blob/v0.4.0/crates/cellar-container/bindings.md) |
| Delete sandboxes that nobody uses | [Scheduled cleanup](https://github.com/crabbuild/cellar/blob/v0.4.0/crates/cellar-container/supervision.md) |
| Own many sandboxes by name | [Named sandboxes](https://github.com/crabbuild/cellar/blob/v0.4.0/crates/cellar-container/allocations.md) |
| Use containers from Workers code | [@cellar/cloudflare](https://github.com/crabbuild/cellar/blob/v0.4.0/packages/cellar-cloudflare/README.md) |

## Test a change

```sh
cargo nextest run -p cellar-container --locked --lib --test-threads=1
cargo test -p cellar-container --locked --doc
```

These tests need no cloud account. [Provider request contracts](https://github.com/crabbuild/cellar/blob/v0.4.0/tools/qualification/providers/README.md)
shows how to check them against a real Docker engine.
