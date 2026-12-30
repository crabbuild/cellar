<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Vercel provider

Run bounded commands and file operations for a cell in a Vercel Sandbox.

Status: **Experimental** · [Operation matrix](compatibility.md) · [Recovery](bindings.md) · [Scheduled cleanup](supervision.md) · [Protocol fixtures](../../tools/sandbox/vercel/README.md)

```mermaid
flowchart LR
    C["Cell"] --> H["Cellule host"]
    H -->|"HTTPS and access token"| A["Vercel API"]
    A --> P["Python helper in the sandbox"]
    P -->|"Binary output as text frames"| A
```

Test your own account, image and failure handling before you depend on this
provider in production.

## When to choose it

| You need | Choose |
| --- | --- |
| Commands and files in a Vercel Sandbox that belongs to one of your projects | Vercel |
| Interactive processes, terminals or ports | [Cloudflare](cloudflare.md) or the [local engine](docker.md) |

## Configure it

1. Choose an image that contains Python 3. Pin it to an immutable version.
2. Allow the host's outbound HTTP to reach `https://api.vercel.com/`.
3. Create the provider from your host's secret configuration:

```rust,no_run
use cellule_container::{vercel::{Config, Vercel}, Ownership, Provider};
use std::sync::Arc;

fn provider(token: String, prepared_image: String) -> anyhow::Result<Arc<dyn Provider>> {
    let config = Config::new(
        "team_example",
        "prj_example",
        "my-cellule-fleet", // Unique to this Cellule installation.
        token,
        prepared_image,
        Ownership::LocalChecksAndExpiry,
    )?
    .lifetime_ms(300_000)?
    .request_timeout_ms(30_000)?
    .vcpus(1)?;
    Ok(Arc::new(Vercel::new(config)))
}
```

Pass it to `Adapter::new`, or to `Source::container_provider` for Python, JavaScript
and TypeScript. To register it beside other providers, see [named slots](bindings.md).

## Options

| Option | Default | Meaning |
| --- | --- | --- |
| Team, project, image | Required | Where to create the sandbox, and what it runs |
| Namespace | Required | A stable name that is unique to this Cellule installation |
| `binding` | `container` | Slot name |
| `lifetime_ms` | 5 minutes | 1 second to 45 minutes |
| `request_timeout_ms` | 30 seconds | Up to 120 seconds for each operation |
| `allow_internet` | `false` | Also needs `enable_internet` at start |
| `region` | Vercel's choice | Region code |
| `vcpus` | 1 | 1, or an even number up to 32, within your account's limit |
| `api_endpoint` | Vercel cloud | API URL, ending in `/` |
| `helper_python` | `/usr/bin/python3` | Python 3 in the image |

## What it supports

| Capability | Behavior |
| --- | --- |
| Lifecycle | `start`, `running`, `reconcile`, `destroy` |
| Commands | `exec_output` as the image's user, with binary stdout and stderr |
| Files | Read, write, stat and list. The parent directory must exist. Writes are not atomic. |
| Start options | Environment and up to four labels |
| Everything else | Refused before any request, including a custom entrypoint, an exec `user` and terminals |

## Cleanup and recovery

Cellule pins one Vercel session for each sandbox. It never resumes a stopped sandbox,
because a resumed session would be a different machine.

| You see | Do this |
| --- | --- |
| A lost `start` reply | Call `reconcile`. It looks up the reserved name and never creates a sandbox. |
| No match for a pending create | Retry `reconcile` later. Cellule keeps the reservation. |
| `running` is false, but the sandbox still exists | Call `destroy` before you create a replacement. |
| A different session | Find out who resumed the sandbox. Cellule refuses commands and deletion. |

- Cellule checks ownership around each request, but it cannot revoke a request that
  Vercel already accepted. A timeout does not prove that a remote command stopped.
- `destroy` also deletes the sandbox's orphaned snapshots.
- Register the [maintenance backend](supervision.md) to delete sandboxes after
  application activity stops.

## Credentials

Keep the access token in your host's secret store. It reaches neither guest code nor
the cell's journal, and you can rotate it. Cellule does not read it from the
environment or refresh it.
