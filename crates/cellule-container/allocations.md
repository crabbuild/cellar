<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Named sandboxes

Let one cell own any number of sandboxes, such as one for each build or each user
session.

Status: **Experimental** · [Container guide](README.md) · [Named slots](bindings.md) · [Code](../cellule/application/sandbox_catalog/mod.rs)

```mermaid
flowchart LR
    P["Your cell"] --> C["Durable catalog"]
    C --> A["build-123"]
    C --> B["preview-7"]
    A --> CA["Sandbox cell and its container"]
    B --> CB["Sandbox cell and its container"]
```

A cell controls only one container directly. The catalog gives each named sandbox its
own execution cell, so sandboxes can run on different nodes. Your cell keeps the list,
and Cellule cleans up after it.

| You need | Use |
| --- | --- |
| One container for a cell | `ctx.container` |
| A fixed choice between providers | A [named slot](bindings.md) |
| Sandboxes that you create and delete by name | This catalog |

## Set it up

1. Declare a class for the sandboxes and a namespace for it:

   ```json
   {
     "primary": {
       "cells": ["Builds", "Sandbox"],
       "bindings": [{
         "type": "durable_object_namespace",
         "name": "SANDBOXES",
         "class_name": "Sandbox"
       }],
       "containers": [{ "class_name": "Sandbox", "image": "Dockerfile" }]
     }
   }
   ```

2. Return an executor for that class from your Rust application. For Python, JavaScript
   and TypeScript, call `Source::sandbox_executor("Sandbox", executor)?` instead, and do
   not export a guest class named `Sandbox`.

   ```rust
   fn sandbox_executor(&self, class: &str) -> Option<Arc<dyn SandboxExecutor>> {
       (class == "Sandbox").then(|| self.executor.clone() as Arc<dyn SandboxExecutor>)
   }
   ```

3. Create the executor with `ChildExecutor::new(provider, configuration_digest)?`. The
   digest is a SHA-256 of the account, image and policy that you chose, without
   credentials.

The local engine and hosted providers support named sandboxes. The [fenced controller](controller.md)
and [unkernel](unkernel.md) do not. Register the same executor on every host.

## Use it

Rust:

```rust
use cellule::sdk::{containers::SandboxCatalog, Context};
use serde_json::json;

async fn build(ctx: &Context) -> anyhow::Result<()> {
    let sandboxes = SandboxCatalog::open(ctx)?;
    let child = sandboxes
        .start_child(ctx, "build-123", "SANDBOXES", json!({"options": {}}))
        .await?;
    let output = sandboxes
        .execute_child(
            ctx,
            &child,
            "container.exec_output",
            json!({"options": {"cmd": ["make", "test"]}, "max_bytes": 65536}),
        )
        .await?;
    anyhow::ensure!(output["exit_code"] == 0, "build failed");
    sandboxes.destroy_child(ctx, &child).await?;
    Ok(())
}
```

Python:

```python
async def build(ctx):
    child = await ctx.sandboxes.start("build-123", "SANDBOXES")
    output = await ctx.sandboxes.execute(child, "container.exec_output", {
        "options": {"cmd": ["make", "test"]},
        "max_bytes": 65536,
    })
    await ctx.sandboxes.destroy(child)
    return output["exit_code"]
```

JavaScript and TypeScript use the same methods on `ctx.sandboxes`.

| Method | What it does |
| --- | --- |
| `start` | Creates the sandbox, or returns the existing one with the same name |
| `execute` | Runs a bounded command, file call, `container.port.wait_ready` or `container.port.fetch`. See the [inputs](providers.md#wire-reference). |
| `inspect` | Checks the sandbox without creating it |
| `get`, `list` | Read the catalog, in pages of up to 256 |
| `destroy` | Deletes the container and the sandbox cell's data |
| `retire` | Stops new sandboxes and deletes all existing ones. Rust calls it `begin_retirement`. |

In Rust, open the catalog again in each event. Pass the latest record that a method
returned, because an old record is refused.

## Names and generations

```mermaid
stateDiagram-v2
    [*] --> reserved: start
    reserved --> ready: Container confirmed
    reserved --> deleting: destroy or retire
    ready --> deleting: destroy or retire
    deleting --> deleted: Container is gone
    deleted --> reserved: start, next generation
```

A name keeps its sandbox until deletion is confirmed. Starting it again with other
parameters fails until then.

## When a call fails

For a named child on a direct cloud provider, Cellule can check once for a lost
create reply. The binding must have been empty before this start. Only the same
pending request and generation, confirmed running within retention, can become
ready. If the check fails, the reservation stays unresolved.

| `SandboxFailureKind` | Guest code sees | Meaning |
| --- | --- | --- |
| `Capacity` | `ResourceExhausted` | No node had room. Nothing started, so you can try again later. |
| `Refused` | `FailedPrecondition` | The call was not allowed. Nothing ran. |
| `Unknown` | `Ambiguous` | It may have run. Call `inspect`. Cellule never repeats a create or a command. |

## Placement and cleanup

- With the local engine, a new sandbox starts on another node when the cell's own node
  has no room. A running sandbox never moves.
- On an API-only node, bind the sandbox class and register its executor. Declare its
  container image only on nodes that can run it.
- A live owner handles commands, inspection and cleanup. After owner loss, a peer
  advertising that class can handle them even with no free container slots. Without
  an eligible peer, cleanup stays pending.
- Save progress in your cell. A replacement node cannot restore a lost container's
  files or prove that a disconnected host has stopped.
- A failed deletion is retried until it succeeds, without application traffic. It
  continues even after you remove the class from your deployment.
- Keep the executor registered with the same digest until its sandboxes are gone. A
  changed digest cannot reach the old ones.

## Run a long command

`execute` waits for the command. To follow one that outlives the event, create the
executor with `ChildExecutor::native_with_executions(configuration_digest)?` on the
local engine. Each sandbox generation then runs one managed command:

| Operation | Extra input | Use |
| --- | --- | --- |
| `container.execution.submit` | `cmd` | Start the command once. A repeated submit returns its status. |
| `container.execution.observe` | | Read the status |
| `container.execution.read` | `cursor`, the last acknowledged sequence | Read the next output frame |
| `container.execution.ack` | `sequence`, `chunk_digest`, `commit_digest` | Release a frame after you store it. `commit_digest` is the SHA-256 of what you stored. |
| `container.execution.cancel` | | Stop the command, or prevent its start |

Every call carries your `execution_id` and a `manifest_digest` of the command. It
succeeded only if the state is `terminated`, the exit code is 0, nothing was canceled,
and `cursor` equals `position`.

Unread output stays in the node's memory, up to 8 MiB. If it overflows or the node is
lost, the state becomes `unknown`. Destroy that sandbox and report a failure.

## Erase a cell's data

> **This cannot be undone.** After `retire` has finished, `request_erasure` deletes the
> parent cell's SQLite data and replicas, and permanently blocks its identity.

Erasure runs in the background. Check it with `Node::sandbox_erasure_status(scope)`. It
does not reach offline disks, old bucket versions or backups. Never delete
`cell-retirement/` from the bucket, because it keeps erased cells from coming back.
