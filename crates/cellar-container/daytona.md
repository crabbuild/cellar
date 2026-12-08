<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Daytona sandbox provider

`daytona::Daytona` uses Daytona's management REST API and toolbox API. It
supports asynchronous lifecycle and reconciliation, bounded exec with binary
stdout and stderr, and absolute-path file read, write, stat and direct-child
list on a Linux snapshot with Python 3 and a POSIX shell.

## Configure the host

Use an organization-scoped Daytona API key, your organization ID, a stable
Cellar installation namespace and a Daytona snapshot ID or name. The SDK fetch
configuration must allow the management and toolbox endpoints.

```rust,no_run
use cellar_container::{daytona::{Config, Daytona}, Bindings, Ownership};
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

The management API defaults to `https://app.daytona.io/api/` and the toolbox to
`https://proxy.app.daytona.io/toolbox/`. Set both with `Config::endpoints` for a
deployment with different origins. Before sending the key to the toolbox,
Cellar checks the sandbox's advertised URL against the configured endpoint.
Use [host-declared slots](bindings.md#select-a-host-declared-provider-slot) with
Python and JS/TS, or install the provider as the default adapter.

## Operation and lifetime limits

- The organization and snapshot must support `ttlMinutes` and the requested
  per-sandbox network policy. By default Cellar requests a private sandbox
  with all outbound network blocked and a five-minute wall-clock TTL. Daytona
  applies its organization, region and snapshot limits. Enable internet in
  both the host and the start options when the sandbox requires it.
- Cellar verifies the name, organization and binding label after creation,
  retains Daytona's immutable sandbox ID and uses that ID for subsequent
  inspection and deletion. A start waiting for provisioning may time out.
  Call `reconcile()` to observe that reservation and recover it once ready.
- Exec and file writes run as the snapshot user. The toolbox's shell command
  carries a quoted helper request, capped at 96 KiB including the helper and
  shell quoting. Use at most 64 KiB of file data per write. File downloads
  and exec output use the host and caller's byte limits.
- The configuration explicitly selects local ownership checks and expiry.
  Accepted remote work can outlive an ownership change. The optional host
  [maintenance backend](supervision.md) can inspect and retire resources.
  A lost mutation response remains uncertain until reconciliation.

The profile targets the [Daytona management and toolbox APIs](https://www.daytona.io/docs/tools/api/).
See [Daytona network policy requirements](https://www.daytona.io/docs/en/network-limits/)
and the [provider matrix](compatibility.md).
