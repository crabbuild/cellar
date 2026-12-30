<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Runloop provider

Run bounded commands and file operations for a cell in a Runloop Devbox that has no
network access.

Status: **Experimental** · [Operation matrix](compatibility.md) · [Recovery](bindings.md) · [Scheduled cleanup](supervision.md) · [Code](runloop/mod.rs)

```mermaid
sequenceDiagram
    participant C as Cell
    participant H as Cellule host
    participant R as Runloop API
    C->>H: start
    H->>R: Read the network policy
    Note over H: Refuse unless it denies all egress
    H->>R: Create the Devbox with that policy
    C->>H: exec_output
    H->>R: Read the policy again, then run the command
```

Test your own account, blueprint and failure handling before you depend on this
provider in production.

## When to choose it

| You need | Choose |
| --- | --- |
| Commands on untrusted input, with outbound network always blocked | Runloop |
| Sandboxes that can reach the internet | Another hosted provider, or the [local engine](docker.md) |
| Interactive processes, terminals or ports | [Cloudflare](cloudflare.md) or the [local engine](docker.md) |

## Configure it

1. Build a Linux blueprint with Python 3, a POSIX shell and `/bin/sleep`. Leave out
   idle overrides and preview tunnels.
2. Create a dedicated network policy with empty hostname and CIDR allowlists. Turn off
   its gateway, tunnel and mirror permissions. Do not change it while Devboxes use it.
3. Allow the host's outbound HTTP to reach `https://api.runloop.ai/`.
4. Register the provider under a slot name:

```rust,no_run
use cellule_container::{runloop::{Config, Runloop}, Bindings, Ownership};
use std::sync::Arc;

fn configure(key: String, blueprint: &str, policy: &str) -> anyhow::Result<Bindings> {
    let config = Config::new(
        "build-fleet",
        key,
        blueprint,
        policy,
        Ownership::LocalChecksAndExpiry,
    )?
    .binding("builds")?;
    let mut bindings = Bindings::default();
    bindings.insert("builds", Arc::new(Runloop::new(config)))?;
    Ok(bindings)
}
```

Application code selects the slot by name. [Named slots](bindings.md) shows the calls
in each language.

## Options

| Option | Default | Meaning |
| --- | --- | --- |
| Blueprint, policy | Required | IDs of the blueprint and of the deny-all policy |
| Namespace | Required | A stable name that is unique to this Cellule installation |
| `binding` | `container` | Slot name |
| `lifetime_seconds` | 300 | 1 to 172,800 |
| `request_timeout_ms` | 30 seconds | 1 to 120 seconds for each operation |
| `api_endpoint` | Runloop cloud | API URL, ending in `/` |
| `helper_python` | `/usr/bin/python3` | Python 3 in the blueprint |

## What it supports

| Capability | Behavior |
| --- | --- |
| Lifecycle | `start`, `running`, `reconcile`, `destroy` |
| Commands | `exec_output` as the blueprint's user, with binary stdout and stderr |
| Files | Read, write, stat and list. Keep each write under 64 KiB. |
| Payload | Results and file reads up to 1 MiB |
| Start options | Environment and labels. Keys that start with `cellule.` are reserved. |
| Everything else | Refused before any request, including `enable_internet`, a custom entrypoint and an exec `user` |

## Cleanup and recovery

- After a lost create reply, `reconcile` searches a bounded part of your Devbox list
  for the reserved name and metadata. An incomplete or ambiguous search keeps the
  reservation pending.
- Cellule checks ownership around each request, but it cannot revoke a request that
  Runloop already accepted.
- Register the [maintenance backend](supervision.md) to delete Devboxes after
  application activity stops.

## Credentials

Keep the API token in your host's secret store. It reaches neither guest code nor the
cell's journal, and you can rotate it.

See [Runloop's Devbox guide](https://docs.runloop.ai/docs/devboxes/overview) and
[network policies](https://runloop.ai/blog/network-policies-release).
