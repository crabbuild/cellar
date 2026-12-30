<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Containers

Purpose: Let each cell own a container or sandbox through one API, on the provider that the host selects.

Status: **Implemented** · [Usage](../../crates/cellule-container/README.md) · [Example](../../examples/native-container/README.md) · [Code](../../crates/cellule-container/lib.rs)

The local Docker and Podman engine is the default, and it is ready to use. Hosted
providers, named sandboxes, outbound interception and the fenced controller are
experimental: they work, but they are not qualified for production.

A cell is a natural owner for a container. It has a name, one owner at a time, and
durable state that outlives the container's disk.

```mermaid
flowchart LR
    A["Your cell: Rust, Python, TypeScript"] --> S["Session"]
    H["Host: provider, image, credentials, policy"] --> S
    S --> L["Local engine on the owner node"]
    S --> V["Hosted sandbox service"]
    S --> C["Fenced controller"]
```

## How a call works

Every language uses the same session, so every call gets the same checks:

```mermaid
sequenceDiagram
    participant A as Your cell
    participant S as Session
    participant D as Durability
    participant P as Provider
    A->>S: exec_output
    Note over S: Check the input and its limits
    Note over S: Check that this activation owns the cell
    S->>D: Wait for the cell's earlier writes
    D-->>S: Proven
    S->>P: Run the command once
    P-->>S: Output and exit code
    Note over S: Check ownership again
    S-->>A: Result
```

A refusal before the provider call proves that nothing happened. After that point, a
failure means that the outcome is unknown, and Cellule never sends the call again.

## Life of a container

This is the local engine's lifecycle:

```mermaid
stateDiagram-v2
    state "No container" as none
    [*] --> none
    none --> Running: start
    Running --> none: exit or destroy
    Running --> Unattended: the cell leaves memory
    Unattended --> Running: the cell wakes on this node
    Unattended --> none: idle for too long
```

A container never follows its cell to another node. How it ends depends on where it runs:

| Provider | When ownership moves | After a crash |
| --- | --- | --- |
| Local engine | The container is destroyed | The restarted node removes its leftovers before it serves requests |
| Hosted | The new owner takes it over, through the cell's record | `reconcile` settles lost replies, and scheduled cleanup deletes expired sandboxes |
| [unkernel](../../crates/cellule-container/unkernel.md) | The new owner starts fresh. The old guest expires. | The guest is lost |
| Fenced controller | It keeps running, and the controller refuses the old leader | The controller reopens its saved state |

## How a lost reply stays safe

A hosted service can create a sandbox and lose the reply. Cellule therefore records its
intent in the cell first:

```mermaid
flowchart LR
    I["Save the intent"] --> W["Wait for its proof"]
    W --> C["Create, tagged with a unique ID"]
    C -->|"Reply"| R["Save the result"]
    C -->|"No reply"| L["Look for the tag"]
    L -->|"Found"| R
    L -->|"Not found"| K["Keep the reservation"]
```

An empty search does not prove that the create failed, so Cellule keeps the reservation
and refuses a second create. Deletion works the same way: it ends only when the exact
resource is gone.

## Use it

Application code names a command. It does not name a provider, an image or a credential:

```python
async def test(ctx):
    container = ctx.container
    if not await container.running():
        await container.start(env=[("MODE", "worker")])
    output = await container.exec_output(["/app/tool"], max_bytes=4096)
    return output.exit_code
```

The host makes those choices once, in Rust:

```rust
let source = source.container_provider(Arc::new(E2b::new(config)));
```

## Guarantees

| Concern | Behavior |
| --- | --- |
| Authority | Only the root cell's current activation controls its container. Facets and stateless handlers are refused. |
| Order | A call that changes something waits until the cell's earlier writes are durable |
| Effects | Cellule never repeats a call whose outcome is unknown. Only cleanup may repeat a delete, after it checks the exact resource. |
| Selection | A missing slot or an unsupported operation fails. Cellule never falls back or emulates. |
| Handles | Processes, sockets and streams close with the event that opened them |
| Cleanup | Local containers end with ownership. Hosted ones end by schedule, if the host turns on [supervision](../../crates/cellule-container/supervision.md). |
| Network | The local engine blocks the node, private ranges and other containers. If the fence cannot be installed, nothing starts. |

## Security boundary

| The host decides | The application decides |
| --- | --- |
| Provider, account, region and credentials | Which declared slot to use |
| Image, size, runtime and lifetime | When to start and stop |
| Network policy, and whether internet access is possible | Whether to ask for internet access |
| The helper for outbound interception | Which hosts go to which service |
| Limits on bodies and open handles | Command, environment, labels, ports and files |

- Credentials never reach application code, the cell's records or an error message.
- A local container shares the kernel of its engine's host. Select the `runsc` runtime
  for code that you do not trust.
- Whoever can reach the Docker socket controls that host. Only the Cellule process needs
  it.

## Limits

- A container's disk is temporary. Keep progress in the cell.
- Hosted providers cannot reject a former owner. A call that the service accepted before
  the move can still finish. The host must opt in to this weaker rule.
- Each provider supports different operations, as the
  [operation matrix](../../crates/cellule-container/compatibility.md) shows. No provider
  offers GPUs, attached volumes or Worker isolates.
- If a hosted service never confirms a create, that slot stays blocked in that cell. No
  command clears it.
- The fenced controller is a library, without a packaged daemon. Its saved workspaces
  are separate from the cell's own backups.

## Decisions

| Decision | Reason | Rejected alternative |
| --- | --- | --- |
| A cell controls one container directly | Ownership, placement and cleanup follow the cell | A shared container pool |
| The host selects the provider | Application code cannot reach an account or weaken a policy | A provider argument in the API |
| Give many sandboxes their own cells | Each one is placed and recovered alone | Many containers under one cell |
| Record intent before a remote create | A crash cannot leak or duplicate a sandbox | Retry, and deduplicate later |
| Opt in to weaker fencing | Nobody gets weaker ownership by accident | Treat all providers as equal |
| Ship images through the fleet bucket | Every node runs verified bytes, and needs no registry | Pull on each node |
| Put shared groups behind a controller | The leader can change while the container runs | Trust each node's own ownership check |

## Code map

| Concern | Source |
| --- | --- |
| Typed Rust API and authority checks | [application/containers](../../crates/cellule/application/containers/mod.rs) |
| Local engine, images, fence and cleanup | [containers](../../crates/cellule/containers/mod.rs) |
| Provider contract, sessions and limits | [cellule-container](../../crates/cellule-container/lib.rs) |
| Lifecycle that hosted providers share | [named_remote](../../crates/cellule-container/named_remote/mod.rs) |
| Saved intent and generations | [container_bindings.rs](../../crates/cellule/application/container_bindings.rs) |
| Scheduled cleanup | [container_supervision](../../crates/cellule/application/container_supervision/mod.rs) |
| Named sandboxes | [sandbox_catalog](../../crates/cellule/application/sandbox_catalog/mod.rs) |
| Fenced controller and Docker backend | [container_controller](../../crates/cellule/application/container_controller/mod.rs), [controller](../../crates/cellule-container/controller/mod.rs) |
| Outbound interception | [cellule-egress](../../crates/cellule-egress/lib.rs) |
| Provider, replacement and cleanup tests | [tests](../../crates/cellule-container/tests) |
