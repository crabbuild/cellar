<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Fleet namespaces

The registry lists every namespace that a fleet manages, and the inventory check proves
that no group in them was missed.

[Fleet catalog](../README.md) · [Imports](../imports/README.md) · [Create the first group from the CLI](../../../../../../docs/design/multi-raft/fleet-operations.md#create-split-or-merge-groups)

```text
provision the namespace → reserve the first group → publish it → set up its archive
        (no groups yet)      (three voters chosen)    (it can start)
```

## Create a namespace

`provision_managed_sql_namespace` publishes an empty namespace and declares it to the
fleet. The class must be compiled into your application.

```rust
let registration = fleet
    .provision_managed_sql_namespace(
        &request,
        &catalog,
        namespace_id,
        &class,
        DirectoryLimits::default(),
        timeout,
    )
    .await?;
```

Save the request and the catalog settings before you call it. After a lost reply, call
it again with the same values. To do this without writing code, run your application with
[`--provision-sql-namespace`](../../../../../../docs/23-cli-reference.md#start-a-node).

## Create the first group

| Step | Call | Save first |
| --- | --- | --- |
| Read the empty namespace | `observe_managed_standby` | |
| Choose three voters | `reserve_managed_first_group` | The whole `RaftManagedFirstGroupRequest` |
| Make the group selectable | `publish_managed_first_group` | A second request, with the same operation ID |
| Set up its archive | `open_managed_archive_provisioning`, `prepare_archive`, then `commit` | The bytes of `encoded_intent()`, synced to disk |

After a crash, `reopen_managed_first_group` and `verify_archive` continue from what you
saved. Do not prepare the archive twice: its initializer works once.

## Check the inventory

```rust
let root = fleet.read(timeout).await?;
let inventory = fleet.check_inventory(&root, &directories, timeout).await?;
```

It walks every namespace in the registry and every group record in the fleet, and compares
them both ways. A namespace you leave out is an error, not a smaller answer. Node removal
runs the same check before it starts.

The range cursor carries one verified path through the immutable tree. Batched
lookups share index reads while checking each identity separately. At most 16
birth checks run together. The removal receipt binds the sorted namespace IDs
and directory head digests. Recheck those heads after probing the survivors,
even when the number of groups is unchanged.

## Rules to keep

- **The registry only grows.** A namespace keeps its class, schema, owner and data prefix
  for life. Changing one under the same ID is a conflict.
- **Declare before use.** A node refuses to start with an undeclared namespace.
- **Never find namespaces by listing objects or asking nodes.** A silent node would hide
  its groups.
- **An inventory describes one revision.** It proves no health, capacity or empty node.

## Module map

| Concern | Source |
| --- | --- |
| Registry | [`mod.rs`](mod.rs), [`records.rs`](records.rs) |
| Empty namespace | [`provisioning.rs`](provisioning.rs) |
| First group | [`first_group.rs`](first_group.rs) |
| Archive setup | [`archive.rs`](archive.rs) |
| Inventory check | [`inventory.rs`](inventory.rs) |

```sh
cargo nextest run --locked -p cellar-main --test native_cell_groups_managed --test-threads=1
```
