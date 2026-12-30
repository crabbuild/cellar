<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Scheduled cleanup

Delete hosted sandboxes that outlive the request, the application or the node that
created them.

[Named slots and recovery](bindings.md) · [Write a provider](providers.md) · [Code](../cellule/application/container_supervision/mod.rs)

```mermaid
stateDiagram-v2
    [*] --> Reserved: start
    Reserved --> Running: Provider confirms
    Running --> Running: Inspect on schedule
    Running --> Deleting: Lifetime or idle limit
    Reserved --> Deleting: Lifetime reached
    Deleting --> Deleting: Still visible, retry
    Deleting --> Retired: Resource is gone
    Retired --> [*]
```

Cellule saves the cleanup deadline in the cell together with the reservation. The
cell's owner, or the next owner after a failure, does the work without application
traffic.

## Turn it on

Wrap the application in your Rust host. This works for Rust, Python, JavaScript and
TypeScript applications:

```rust,no_run
use anyhow::Context as _;
use cellule::sdk::{containers, Application};
use cellule_container::Provider;
use std::sync::Arc;

fn managed(
    application: Arc<dyn Application>,
    provider: Arc<dyn Provider>,
) -> anyhow::Result<Arc<dyn Application>> {
    let mut supervision = containers::Supervision::default();
    supervision.register(
        provider.maintenance_backend().context("provider has no maintenance backend")?,
        containers::MaintenancePolicy {
            inspect_interval_ms: 10_000,
            maximum_lifetime_ms: 300_000,
            attempt_timeout_ms: 5_000,
            idle_timeout_ms: Some(60_000),
        },
    )?;
    Ok(containers::supervise(application, supervision))
}
```

Use the same provider in the application's adapter or [slot](bindings.md). Every
hosted provider has a maintenance backend. The [local engine](docker.md) cleans up its
own containers and needs none.

> **This can delete running sandboxes.** When you turn supervision on, Cellule deletes
> the matching sandboxes that a cell already has. It cannot prove when they were
> created, so it treats their lifetime as over.

## Choose a policy

| Field | Meaning | Milliseconds |
| --- | --- | --- |
| `inspect_interval_ms` | Time between inspections | 10 to 3,600,000 |
| `maximum_lifetime_ms` | Limit from the first reservation. Nothing extends it. | 10 to 86,400,000 |
| `attempt_timeout_ms` | Limit for one attempt | 10 to 120,000 |
| `idle_timeout_ms` | Optional limit since the last successful command or file call | Up to the maximum lifetime |

- Cellule saves the policy with each sandbox. A new default applies only to the next
  generation.
- Inspections, `running` and output reads do not count as activity.
- After the limit, commands and files fail with `ResourceExpired` before they reach
  the provider. `reconcile` and `destroy` still work.

Set the provider's own lifetime option as well. It is the hard stop when Cellule cannot
reach the provider.

## What Cellule does

| It finds | It does |
| --- | --- |
| A create without a confirmed outcome | Looks for the original request. It never creates again. |
| No trace of that create | Keeps the reservation and retries |
| A resource past its limit | Checks its identity, deletes it, and waits until it is gone |
| A lost delete reply | Inspects first. It deletes again only if the provider can check the exact resource. |
| A provider that is unreachable | Keeps the work, and retries with a delay of at most one minute |
| No registration for the resource's configuration | Leaves it running, with its cleanup pending |

## Rules

- **Keep old configurations registered** until every sandbox that uses them is gone.
  You can rotate credentials at any time, because they are not part of the identity.
- **Register one backend for each identity.** Applications that share a host must
  share the same `Arc` and policy, or startup fails.
- **Plan for delay.** Cleanup needs an owner and a reachable provider. Without a fleet
  bucket, a restarted node resumes a cell's cleanup when something activates the cell.
- `storage.delete_all()` does not remove cleanup work.

## Write a maintenance backend

Return a `MaintenanceBackend` from your [provider](providers.md):

| Method | Contract |
| --- | --- |
| `identity` | Slot, provider name and configuration digest, without credentials |
| `maintain` | Check that the checkpoint is still current, then inspect or delete that exact resource. Never create one, and never lock the slot: Cellule holds the lock. |
| `delete_safety` | Return `RevalidateExactResource` only if a repeated delete cannot hit another resource |

For a [shared cell group](controller.md), implement `FencedMaintenanceBackend` and call
`register_fenced`. Cellule then gets the controller's approval before each attempt, and
the backend must attach that claim to every provider request.
