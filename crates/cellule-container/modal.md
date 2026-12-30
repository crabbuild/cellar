<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Modal provider

Run bounded commands and file operations for a cell in a Modal Sandbox, behind a
gateway that you deploy.

Status: **Experimental** · [Gateway](../../examples/modal-sandbox-gateway/README.md) · [Operation matrix](compatibility.md) · [Recovery](bindings.md) · [Scheduled cleanup](supervision.md)

```mermaid
flowchart LR
    C["Cell"] --> H["Cellule host"]
    H -->|"HTTPS and bearer secret"| G["Your Modal gateway function"]
    G --> D["Modal Dict reservation"]
    G --> S["Modal Sandbox"]
```

Test your own account, image and failure handling before you depend on this
provider in production.

## When to choose it

| You need | Choose |
| --- | --- |
| Commands and files in a Modal Sandbox whose image and policy you control in Python | Modal |
| Interactive processes, terminals or ports | [Cloudflare](cloudflare.md) or the [local engine](docker.md) |
| A hosted service without a gateway to deploy | [E2B](e2b.md), [Daytona](daytona.md), [Runloop](runloop.md) or [Vercel](vercel.md) |

## Configure it

1. Deploy the [gateway app](../../examples/modal-sandbox-gateway/README.md) with your
   image and network policy.
2. Allow the host's outbound HTTP to reach the gateway URL.
3. Register the provider under a slot name:

```rust,no_run
use cellule_container::{modal::{Config, Modal}, Bindings, Ownership};
use std::sync::Arc;

fn configure(endpoint: &str, secret: String) -> anyhow::Result<Bindings> {
    let config = Config::new(
        endpoint,
        "build-fleet",
        secret,
        "cellule-modal-python-v1",
        Ownership::LocalChecksAndExpiry,
    )?
    .binding("builds")?;
    let mut bindings = Bindings::default();
    bindings.insert("builds", Arc::new(Modal::new(config)))?;
    Ok(bindings)
}
```

Application code selects the slot by name. [Named slots](bindings.md) shows the calls
in each language.

## Options

| Option | Default | Meaning |
| --- | --- | --- |
| Endpoint, profile | Required | The gateway's HTTPS URL, ending in `/`, and the profile it was deployed with |
| Namespace | Required | A stable name that is unique to this Cellule installation |
| `binding` | `container` | Slot name |
| `lifetime_seconds` | 300 | 1 to 86,400. Modal stops the sandbox at this age. |
| `request_timeout_ms` | 30 seconds | 1 to 120 seconds for each operation |
| `allow_internet` | `false` | Also needs the gateway's opt-in and `enable_internet` at start |
| `helper_python` | `/usr/local/bin/python3` | Python 3 in the image, used for file operations |

## What it supports

| Capability | Behavior |
| --- | --- |
| Lifecycle | `start`, `running`, `reconcile`, `destroy` |
| Commands | `exec_output` as the image's user. The working directory must be absolute. |
| Files | Read, write, stat and list |
| Payload | Up to 1 MiB for each operation, within the host's own limit |
| Start options | Custom entrypoint, environment, up to eight labels |
| Everything else | Refused before any request, including an exec `user` |

## Cleanup and recovery

- The gateway records each reservation in a Modal Dict before it creates a sandbox.
  After a lost reply, `reconcile` finds the sandbox by name and tags.
- If neither the Dict nor Modal can identify the sandbox, the reservation stays
  pending. Cellule never creates a replacement on its own.
- Cellule checks ownership around each request, but it cannot revoke a request that
  Modal already accepted.
- Register the [maintenance backend](supervision.md) to delete sandboxes after
  application activity stops.

## Credentials

The host and the gateway share one bearer secret. Store it in the host's secret store
and in a Modal Secret. It reaches neither guest code nor the cell's journal.

Keep the app, its profile and its Dict deployed until every sandbox that uses them is
destroyed. Deploy image or policy changes as a separate app with a new profile.
