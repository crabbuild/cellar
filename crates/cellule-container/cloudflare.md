<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Cloudflare Containers provider

Run a cell's sandbox as a hosted Cloudflare Container, behind a Worker gateway that
you deploy.

Status: **Experimental** · [Gateway](../../examples/cloudflare-sandbox-gateway/README.md) · [Operation matrix](compatibility.md) · [Recovery](bindings.md) · [Scheduled cleanup](supervision.md)

```mermaid
flowchart LR
    C["Cell"] --> H["Cellule host"]
    H -->|"HTTPS and bearer secret"| W["Your Worker gateway"]
    W --> D["Durable Object, one per generation"]
    D --> L["Linux container"]
```

Test your own account, image and failure handling before you depend on this
provider in production.

## When to choose it

| You need | Choose |
| --- | --- |
| Interactive processes, terminals, HTTP ports or filesystem snapshots on a hosted service | Cloudflare |
| Raw TCP, WebSockets, container signals or outbound interception | The [local engine](docker.md) |
| A hosted service without a gateway to deploy | [E2B](e2b.md), [Daytona](daytona.md), [Runloop](runloop.md) or [Vercel](vercel.md) |

## Configure it

1. Deploy the gateway from the same Cellule revision as your host, with your image and
   instance type. Redeploy it when you upgrade the host.
2. Allow the host's outbound HTTP to reach the Worker URL.
3. Register the provider under a slot name:

```rust,no_run
use cellule_container::{cloudflare::{Cloudflare, Config}, Bindings, Ownership};
use std::sync::Arc;

fn configure(worker_url: &str, secret: String) -> anyhow::Result<Bindings> {
    let config = Config::new(
        worker_url,
        "build-fleet",
        secret,
        "cellule-python-v1",
        Ownership::LocalChecksAndExpiry,
    )?
    .binding("builds")?;
    let mut bindings = Bindings::default();
    bindings.insert("builds", Arc::new(Cloudflare::new(config)))?;
    Ok(bindings)
}
```

Application code selects the slot by name. [Named slots](bindings.md) shows the calls
in each language.

## Options

| Option | Default | Meaning |
| --- | --- | --- |
| Gateway, profile | Required | The Worker URL, ending in `/`, and its `CELLULE_PROFILE` |
| Namespace | Required | A stable name that is unique to this Cellule installation |
| `binding` | `container` | Slot name |
| `lifetime_ms` | 5 minutes | 1 second to 6 hours, counted from creation |
| `request_timeout_ms` | 30 seconds | 1 to 120 seconds for each gateway request |
| `allow_internet` | `false` | Also needs `CELLULE_ALLOW_INTERNET` in the gateway and `enable_internet` at start |
| `helper_python` | `/usr/local/bin/python3` | Python 3 in the image, used for file operations |

## What it supports

| Capability | Behavior |
| --- | --- |
| Commands and files | Up to 1 MiB for each call |
| Processes and streams | 32 open handles for each invocation. The gateway drops a handle after two minutes without a call. |
| Terminals | stderr merges into stdout. The image needs `/bin/sh`. |
| Ports | HTTP only. Redirects are returned, not followed. |
| Snapshots | Root filesystem only, without processes or memory |
| Start options | Custom entrypoint, environment, up to nine labels, snapshot ID |

Two behaviors are easy to miss:

- `wait_ready` sees only services that listen on a non-loopback address. A server
  bound to `127.0.0.1` never becomes ready.
- The exec `user` sets file ownership. It is not a security boundary, because every
  process keeps root's capabilities.

## Snapshots

Pass a snapshot ID to a later `start` to restore its filesystem. The entrypoint runs
again. Cloudflare ties a snapshot to its image, so a new gateway image invalidates
older snapshots.

A snapshot copies sandbox data outside Cellule's storage. Treat its ID as sensitive.
The gateway cannot delete snapshots. Use Cloudflare's CLI or REST API.

## Cleanup and recovery

- The gateway blocks new commands at the deadline, even if Cloudflare removes the
  container later.
- Cellule checks ownership around each request, but it cannot revoke a request that
  Cloudflare already accepted.
- After a lost `start` or `destroy` reply, call `reconcile`. It never creates a
  container.
- Register the [maintenance backend](supervision.md) to delete containers after
  application activity stops.

## Credentials

Keep the bearer secret in your host's secret store. It reaches neither guest code nor
the cell's journal. You can rotate it without retiring containers, but keep the old
gateway URL and profile available until every container that uses them is destroyed.

## Live qualification

This ignored test drives a real node against a deployed gateway. It creates billable
containers and one snapshot. Delete the snapshot that it prints.

```sh
CELLULE_CLOUDFLARE_GATEWAY=https://<worker>.<subdomain>.workers.dev/ \
CELLULE_CLOUDFLARE_TOKEN_FILE=/path/to/gateway-secret \
cargo nextest run -p cellule-container --locked --test cloudflare_live --run-ignored ignored-only
```
