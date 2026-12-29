<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Daytona provider

Run bounded commands and file operations for a cell in a Daytona sandbox.

Status: **Experimental** · [Operation matrix](compatibility.md) · [Recovery](bindings.md) · [Scheduled cleanup](supervision.md) · [Code](daytona/mod.rs)

```mermaid
flowchart LR
    C["Cell"] --> H["Cellule host"]
    H -->|"Create, inspect, delete"| A["Daytona management API"]
    H -->|"Commands and files"| T["Daytona toolbox API"]
    A --> S["Linux sandbox"]
    T --> S
```

Test your own account, snapshot and failure handling before you depend on this
provider in production.

## When to choose it

| You need | Choose |
| --- | --- |
| Commands and files in an image that you keep as a Daytona snapshot | Daytona |
| Interactive processes, terminals or ports | [Cloudflare](cloudflare.md) or the [local engine](docker.md) |

## Configure it

1. Create an API key that is scoped to your organization.
2. Prepare a Linux snapshot with Python 3 and a POSIX shell.
3. Allow the host's outbound HTTP to reach the management and toolbox endpoints.
4. Register the provider under a slot name:

```rust,no_run
use cellule_container::{daytona::{Config, Daytona}, Bindings, Ownership};
use std::sync::Arc;

fn configure(organization: &str, key: String, snapshot: &str) -> anyhow::Result<Bindings> {
    let config = Config::new(
        organization,
        "build-fleet",
        key,
        snapshot,
        Ownership::LocalChecksAndExpiry,
    )?
    .binding("builds")?;
    let mut bindings = Bindings::default();
    bindings.insert("builds", Arc::new(Daytona::new(config)))?;
    Ok(bindings)
}
```

Application code selects the slot by name. [Named slots](bindings.md) shows the calls
in each language.

## Options

| Option | Default | Meaning |
| --- | --- | --- |
| Organization, snapshot | Required | Your organization ID, and a snapshot ID or name |
| Namespace | Required | A stable name that is unique to this Cellule installation |
| `binding` | `container` | Slot name |
| `ttl_minutes` | 5 | Lifetime that Daytona enforces, within your organization's limit |
| `request_timeout_ms` | 30 seconds | 1 to 120 seconds for each operation |
| `allow_internet` | `false` | Also needs `enable_internet` at start |
| `endpoints` | Daytona cloud | Management and toolbox URLs, each ending in `/` |
| `target` | Daytona's choice | The region to create sandboxes in |
| `helper_python` | `/usr/bin/python3` | Python 3 in the snapshot |

## What it supports

| Capability | Behavior |
| --- | --- |
| Lifecycle | `start`, `running`, `reconcile`, `destroy` |
| Commands | `exec_output` as the snapshot's user, with binary stdout and stderr |
| Files | Read, write, stat and list. Keep each write under 64 KiB. |
| Start options | Environment and labels. Keys that start with `cellule.` or `daytona.io/` are reserved. |
| Everything else | Refused before any request, including a custom entrypoint and an exec `user` |

## Cleanup and recovery

- A `start` that waits for provisioning can time out. Call `reconcile` until the
  sandbox is ready.
- `reconcile` adopts a sandbox only when its name, organization and ownership label
  match. It never creates one.
- If Daytona does not apply the network or lifetime settings that Cellule requested,
  the sandbox counts as stopped and refuses commands.
- Cellule checks ownership around each request, but it cannot revoke a request that
  Daytona already accepted.
- Register the [maintenance backend](supervision.md) to delete sandboxes after
  application activity stops.

## Credentials

Keep the API key in your host's secret store. It reaches neither guest code nor the
cell's journal, and you can rotate it. Before Cellule sends the key to the toolbox, it
checks that the sandbox advertises the toolbox URL you configured.

See [Daytona's API reference](https://www.daytona.io/docs/tools/api/) and
[network limits](https://www.daytona.io/docs/en/network-limits/).
