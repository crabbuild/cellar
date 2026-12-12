<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Hosted Cloudflare Containers provider

`cloudflare::Cloudflare` connects a Cellar binding to a Container owned by a
Cloudflare Durable Object. It supports asynchronous lifecycle and reconciliation,
bounded exec with binary stdout and stderr, and absolute-path file read, write,
stat and direct-child list. Guest applications use the existing portable APIs.

## Configure the host

Deploy the [Worker gateway](../../examples/cloudflare-sandbox-gateway/README.md)
with the image and instance size selected for this workload. Configure the
Worker URL, profile and bearer secret on the Cellar host. Use a distinct stable
namespace for each Cellar installation.

```rust,no_run
use cellar_container::{cloudflare::{Cloudflare, Config}, Bindings, Ownership};
use std::sync::Arc;

fn configure(worker_url: &str, secret: String) -> anyhow::Result<Bindings> {
    let config = Config::new(
        worker_url,
        "build-fleet",
        secret,
        "cellar-python-v1",
        Ownership::LocalChecksAndExpiry,
    )?
    .binding("builds")?;
    let mut bindings = Bindings::default();
    bindings.insert("builds", Arc::new(Cloudflare::new(config)))?;
    Ok(bindings)
}
```

Use [named provider registration](bindings.md#select-a-host-declared-provider-slot)
from a Python or JS/TS host, or install the provider as the default adapter.
Configure outbound SDK fetch access to the Worker URL. Use HTTPS for a deployed
Worker. The endpoint configuration also accepts explicit loopback HTTP for tests.

## Operation and lifetime limits

- Each start reserves a fresh Durable Object identity. The gateway verifies the
  reservation and container label. Inspection and reconciliation never start
  a container. Once a generation is destroyed the gateway retains a small
  tombstone so a delayed create cannot reopen it.
- The default lifetime is five minutes. The Worker stores the deadline before
  starting compute and schedules a Durable Object alarm to destroy it. The
  deadline blocks new commands even if the alarm runs late. Cloudflare may
  stop an inactive container sooner.
- Cloudflare outbound internet requires both the host and gateway opt-ins and
  an explicit start option. The gateway always uses its configured image and
  instance type. Start environment goes to the entrypoint, while each exec
  supplies its own environment. Cloudflare exec inherits the startup `PATH`.
- Each exec or file transfer accepts up to 1 MiB, with lower limits set by the
  host or caller. File operations use Python 3 in the image. A command deadline
  requests termination of the launched process. Descendants may survive until
  container teardown.
- The configuration explicitly selects local ownership checks and expiry.
  Accepted remote work can outlive an ownership change. Register the provider's
  [maintenance backend](supervision.md) for Cellar-managed inspection and
  cleanup. Treat a lost mutation response as uncertain and call `reconcile()`.

The gateway uses the [Durable Object Container API](https://developers.cloudflare.com/containers/api/durable-object-container/).
See the [provider matrix](compatibility.md) for evidence and available operations.
