<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# E2B provider

Run bounded commands and file operations for a cell in an E2B sandbox.

Status: **Experimental** · [Operation matrix](compatibility.md) · [Recovery](bindings.md) · [Scheduled cleanup](supervision.md) · [Protocol fixtures](../../tools/sandbox/e2b/README.md)

```mermaid
flowchart LR
    C["Cell"] --> H["Cellule host"]
    H -->|"Create, inspect, delete"| A["E2B control API"]
    H -->|"Commands and files"| E["envd inside the sandbox"]
    A --> S["Linux sandbox"]
    E --> S
```

Test your own account, template and failure handling before you depend on this
provider in production.

## When to choose it

| You need | Choose |
| --- | --- |
| Commands and files in a prepared E2B template | E2B |
| A Linux username for each command on a hosted service | E2B or [Cloudflare](cloudflare.md) |
| Interactive processes, terminals or ports | [Cloudflare](cloudflare.md) or the [local engine](docker.md) |

## Configure it

1. Prepare a template with envd 0.5.2 or later, below 1.0. File writes also need
   `/usr/bin/tee` and `/bin/chmod`.
2. Allow the host's outbound HTTP to reach the E2B endpoints.
3. Create the provider from your host's secret configuration:

```rust,no_run
use cellule_container::{e2b::{Config, E2b, Ownership}, Provider};
use std::sync::Arc;

fn provider(api_key: String) -> anyhow::Result<Arc<dyn Provider>> {
    let config = Config::new(
        "my-e2b-team",     // Stable account name, never the API key.
        "my-cellule-fleet", // Unique to this Cellule installation.
        api_key,
        "my-template",
        Ownership::LocalChecksAndExpiry,
    )?
    .lifetime_seconds(300)?
    .request_timeout_ms(30_000)?;
    Ok(Arc::new(E2b::new(config)))
}
```

Pass it to `Adapter::new`, or to `Source::container_provider` for Python, JavaScript
and TypeScript. To register it beside other providers, see [named slots](bindings.md).

## Options

| Option | Default | Meaning |
| --- | --- | --- |
| Account, template | Required | A stable name for your E2B team, and the template to run |
| Namespace | Required | A stable name that is unique to this Cellule installation |
| `binding` | `container` | Slot name |
| `lifetime_seconds` | 300 | 1 to 3,600, counted from creation. It is not an inactivity timer. |
| `request_timeout_ms` | 30 seconds | Up to 120 seconds for each operation |
| `allow_internet` | `false` | Also needs `enable_internet` at start |
| `api_endpoint`, `envd_gateway`, `sandbox_domain` | E2B cloud | Trusted endpoints for a self-hosted deployment |

## What it supports

| Capability | Behavior |
| --- | --- |
| Lifecycle | `start`, `running`, `reconcile`, `destroy` |
| Commands | `exec_output` with binary stdout and stderr. `user` takes a username, not `UID:GID`. |
| Files | Read, write, stat and list. The parent directory must exist. |
| Start options | Environment and up to 16 labels. Keys that start with `cellule.` are reserved. |
| Everything else | Refused before any request, including a custom entrypoint and terminals |

A write is not atomic. It can change the file's bytes and then fail to set its mode.

## Cleanup and recovery

| You see | Do this |
| --- | --- |
| A lost `start` reply | Call `reconcile`. It inspects the recorded sandbox ID or searches for the reserved request ID. It never creates a sandbox. |
| No match for a pending create | Retry `reconcile` later. Cellule keeps the reservation, because an empty listing does not prove that the create failed. |
| Multiple matches, an inspection ID that differs from the listing, or foreign metadata | Investigate in E2B. Cellule refuses to choose. |
| A confirmed sandbox that is gone | Call `start` to create the next generation. |

- Cellule checks ownership around each request, but it cannot revoke a request that E2B
  already accepted. A timeout does not prove that a remote command stopped.
- Public traffic and automatic resume are off for every sandbox that Cellule creates.
- Register the [maintenance backend](supervision.md) to delete sandboxes after
  application activity stops.

## Credentials

Keep the API key in your host's secret store. The key and each sandbox's envd token
reach neither guest code nor the cell's journal. You can rotate the key. Keep the
account name aligned with the team that owns it, because Cellule cannot check that.
