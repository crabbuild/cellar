<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Named slots and recovery

Give a cell more than one container provider, and recover safely when a hosted
provider's reply is lost.

[Choose a provider](README.md#choose-a-provider) · [Scheduled cleanup](supervision.md) · [Write a provider](providers.md) · [Code](../cellule/application/container_bindings.rs)

```mermaid
sequenceDiagram
    participant A as Application
    participant H as Cellule host
    participant J as Cell journal
    participant P as Hosted provider
    A->>H: start
    H->>J: Reserve generation 1
    J-->>H: Durability proof
    H->>P: Create, tagged with the request ID
    P--xH: Reply lost
    A->>H: reconcile
    H->>P: Find the resource with that request ID
    P-->>H: One match
    H->>J: Confirm generation 1
    H-->>A: running
```

Cellule records its intent in the cell before it calls a hosted provider. A crash or a
lost reply therefore never causes a second create.

## Declare a slot

`ctx.container` is the default slot, named `container`. The Rust host can add up to 63
more. Give the provider the same `binding` name as its slot:

```rust,no_run
use cellule_container::{Bindings, e2b::{Config, E2b}};
use std::sync::Arc;

fn build_binding(config: Config) -> anyhow::Result<Bindings> {
    let mut bindings = Bindings::default();
    bindings.insert("builds", Arc::new(E2b::new(config.binding("builds")?)))?;
    Ok(bindings)
}
```

For Python, JavaScript and TypeScript, pass the provider to
`Source::container_binding("builds", provider)?` instead.

## Select a slot

| Language | Select | List slots and capabilities |
| --- | --- | --- |
| Python | `ctx.containers.get("builds")` | `await ctx.containers.list()` |
| JavaScript, TypeScript | `ctx.containers.get("builds")` | `await ctx.containers.list()` |
| Rust | `bindings.sessions().get("builds")?` | `bindings.capabilities(&limits)` |

- A slot has the same methods as `ctx.container`.
- An unknown name is refused. Cellule never falls back to the default provider.
- The [local engine](docker.md) can fill only the default slot.
- In Rust, call `sessions()` once for each event. Do not keep a session for later.

## Reconcile

Call `reconcile` when a lifecycle call fails with an unknown outcome, or before you
replace a container that may have expired. It observes the provider and updates the
cell's record. It never creates, resumes or deletes anything.

```python
async def check(ctx):
    observed = await ctx.container.reconcile()
    if observed.state == "running":
        return await ctx.container.exec_output(["/app/check"])
    if observed.state in ("unbound", "deleted"):
        await ctx.container.start()
```

| State | Meaning | Next step |
| --- | --- | --- |
| `unbound` | Nothing was ever reserved | `start` |
| `running` | The verified resource is running. A lost create is confirmed here. | Continue |
| `stopped` | The resource exists but is not running | `destroy`, then `start` |
| `deleting` | Deletion was requested, and the resource is still visible | `reconcile` again later |
| `deleted` | The resource is gone | `start`, which creates the next generation |
| Error | The outcome is still unknown | Keep the reservation, and retry `reconcile` |

The local engine reports only `running` or `stopped`, without a generation.

## Rules that protect you

| Situation | What Cellule does |
| --- | --- |
| A create has no confirmed outcome | Refuses `start`, commands and files until `reconcile` settles it |
| The provider reports nothing for that create | Keeps the reservation. An empty answer does not prove that the create failed. |
| A delete reply is lost | Keeps the deletion pending until the resource is gone |
| You change the provider's configuration | Refuses to touch the old resource. Destroy it with the original configuration first. |
| You rotate a credential | Continues. Credentials are not part of the configuration identity. |
| The cell calls `storage.delete_all()` | Keeps the records, because resources may still be running |

No command clears a reservation that the provider can never confirm. That slot stays
blocked in that cell, so use another slot or another cell.

## Use the journal in your own provider

`BindingJournal` is the host API behind these rules. Guest code cannot read or change
its records.

```rust,no_run
use cellule::sdk::{
    containers::{BindingCheckpoint, BindingJournal, BindingLifecycleGuard, BindingRecord},
    Context,
};

async fn reserve(
    ctx: &Context,
    record: BindingRecord,
) -> anyhow::Result<(BindingLifecycleGuard, BindingCheckpoint)> {
    let journal = BindingJournal::open(ctx, "builds")?;
    let lifecycle = journal.lock_lifecycle(ctx).await?;
    // `None` means that no record may exist yet.
    let checkpoint = journal.compare_exchange(ctx, None, record).await?;
    // Keep the guard until the provider call and its checkpoint settle.
    Ok((lifecycle, checkpoint))
}
```

| Rule | Detail |
| --- | --- |
| First record | Generation 1, running intent, pending observation, no resource ID |
| Order | Await `compare_exchange` before you send the create |
| Identity | Provider, digests and request ID never change within a generation. A known resource ID cannot change. |
| Deletion | Deletion intent cannot be reversed |
| Next generation | Needs a confirmed retirement and a new request ID |
| Contents | Never store credentials. A cell holds 64 records of up to 16 KiB. |
| Epoch | `activation_epoch` records who wrote the checkpoint. It is not a fencing token. |

`Session` already holds the lifecycle guard for `start`, `destroy` and `reconcile`. A
[maintenance backend](supervision.md) runs under it too, so neither may lock again.

## Shared cell groups

A [shared cell group](../../docs/design/multi-raft/primitives.md) declares each slot in
its class with `RaftClass::provider_binding`, so every replica agrees on the provider
and its configuration digest. The [fenced controller](controller.md) then rejects work
from an owner that lost the group.
