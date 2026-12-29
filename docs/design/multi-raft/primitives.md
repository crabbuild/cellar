<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Primitives on cell groups

Purpose: See what alarms, queues, streams, workflows, sockets and containers keep when a cell group changes its leader.

Status: **Experimental** · [Usage](../../08-asynchronous-work.md) · [Example](../../../examples/fleetcare/src/application.rs) · [Code](../../../crates/cellule/application/consensus/class.rs)

One rule explains this page. **State in the cell's database moves with the
[group](cell-groups.md). Anything that a process holds does not.** So a leader first
records what it is about to do, waits until a majority stores the record, and then acts.

| Primitive | Every voter stores | One process holds | After a leader change |
| --- | --- | --- | --- |
| SQL, KV, files | All data | Nothing | Nothing changes |
| Alarm, cron | Due time, claim, attempts | The running callback | An unfinished callback runs again |
| Cell queue | Messages, leases, retries, dead letters | The running handler | Unsettled leases expire and jobs retry |
| Shared queue | Messages, leases, attempts | The running consumer | An unfinished batch is delivered again |
| Stream | Events, source positions, subscriptions, leases | Nothing | Consumers continue from their checkpoints |
| Outbox, inbox | Events, receipts | One delivery | The same signed event is sent again, and the receiver recognizes it |
| Workflow | Finished steps and their results | The running step | The history replays, and only the unfinished step runs again |
| Facet | The child's database, inside its parent's | The child's instance | The new leader opens the child again |
| WebSocket, SSE | Session ID, tags, attachment, the node that holds it | The connection | The connection stays open |
| Container | Its identity and claims | Processes, at the provider | It keeps running, and the old leader's streams close |
| TCP socket | Nothing | The connection | Gone. It belonged to one invocation |

## An effect outside the cell

Alarms, queue consumers, cron runs, workflow steps and cleanup all follow this order:

```mermaid
sequenceDiagram
    participant A as Leader A
    participant V as Voters
    participant B as New leader B
    participant X as Payment service
    A->>V: Claim the due alarm, attempt 1
    V-->>A: Stored by a majority
    A->>X: Charge order 42 with key 42
    Note over A: Stops before it records the result
    Note over B: The claim expires
    B->>V: Claim the same alarm, attempt 2
    V-->>B: Stored by a majority
    B->>X: Charge order 42 with key 42
    X-->>B: Already charged
    B->>V: Finish attempt 2, with the cell's changes
```

Cellule cannot know whether the first charge went through, so it repeats the callback.
Give every outside effect a key that stays the same for each attempt, such as the order
ID. In a workflow, `Step::idempotency_key` builds one for you.

Between two cells you need no key. An outbox and an inbox apply each event once, as the
[raft-effects example](../../../examples/raft-effects/README.md) shows.

## A message on a socket

The node that accepted a connection keeps it, even when another node leads the cell:

```mermaid
sequenceDiagram
    participant C as Client
    participant N as Node with the socket
    participant L as Leader of the cell
    participant V as Voters
    C->>N: Message
    N->>L: Run the message handler
    L->>N: Prepare the reply frames
    L->>V: Commit the handler's writes
    V-->>L: Stored by a majority
    L->>N: Release, if it still leads
    N-->>C: Reply frames
```

A client therefore sees its frames in order, or sees the connection close. It never
misses one silently. If the proof fails or its outcome is unknown, the node closes the
session and the client connects again.

When the node that holds the connection stops, the session ends. The cell finds out
within a minute or two and runs its close handler with code 1006.

## A container

A provider runs outside the group, so it must refuse an old leader itself. Each leader
claims the container with a higher number, and the provider refuses lower ones.

- A process stream or a port connection belongs to the invocation that opened it.
  Nothing reconnects to it later.
- After a lost reply, Cellule asks for the saved result. It does not run the command
  again.

The [fenced controller](../../../crates/cellule-container/controller.md) is such a
provider for Docker.

## Use it

Ordinary [cells](../../05-sdk-and-lifetimes.md) run on a group. Declare each capability,
because every voter must agree on the contract. This is trimmed from
[FleetCare](../../../examples/fleetcare/src/application.rs):

```rust
let mut class = cellule::sdk::RaftClass::new(kind, 1, state::schema_digest(kind))?
    .initializer(raft_digest(&format!("{kind}/initializer")), move |_, tx| {
        state::initialize(&tx.storage()?, kind)
    })?
    .cell_rpc("command", raft_digest(&format!("{kind}/command")))?
    .cell_fetch(raft_digest(&format!("{kind}/fetch")))?
    .durable_callbacks()?;
if kind == "Device" {
    class = class.cell_websockets()?;
}

registry
    .raft_primitives()?
    .raft_event_stream(crate::events::definition())?
    .raft_cell(class, move |_, identity| entity(&config, kind, identity, true))?
    .raft_workflow("Dispatch", raft_digest("workflow/dispatch"), move |context, event, steps| {
        asynchronous::dispatch(context, config.clone(), event, steps)
    })?
```

| To use | Declare |
| --- | --- |
| HTTP requests and RPC | `cell_fetch`, `cell_rpc`, `json_cell_rpc` |
| Alarms | `durable_callbacks` |
| [Cell queues](../../08-asynchronous-work.md#cell-queues) | `cell_queue` on the class. Automatic queues enable durable callbacks |
| WebSockets, then SSE | `cell_websockets` after `cell_fetch` and `durable_callbacks`, then `cell_sse` |
| Files, facets | `filesystem`, `facet_class` |
| Containers | `container_adapter`, with a provider that refuses old leaders |
| SQL, KV, queue and cron bindings | `Registry::raft_primitives`, and a namespace for each |
| Streams, workflows | `Registry::raft_event_stream`, `Registry::raft_workflow` |

A class without a `Cell`, built only from commands and queries, declares `alarms`,
`outbox` or `inbox` instead. For alarms and an outbox, the host must also set
`RaftHostOptions::effects`.

## What Cellule refuses

A refusal comes before any effect, as `UnsupportedCapability` or a failed start. Cellule
never falls back to a single-owner cell.

| You ask for | Use instead |
| --- | --- |
| A class or a binding that the Raft application does not declare | Declare it. The host does not start |
| `context.wait_until`, outside a workflow | An alarm or a queue |
| A WebSocket that does not hibernate | `accept_hibernating` |
| A live RPC handle passed between cells | Plain values |
| A response that streams while the cell still writes | An [SSE session](../../27-streaming-and-websockets.md#push-from-a-cell-group). `cell_fetch` collects the body first |
| A container call that the adapter does not support | A provider that [supports it](../../../crates/cellule-container/compatibility.md) |
| A facet class that is not declared, or a fourth level of facets | A declared class, or a separate cell |
| Destroying a cell and creating it again | A new cell ID |

## Guarantees

| Concern | Behavior |
| --- | --- |
| Callbacks | They run at least once. A finished one does not run again. |
| Failed callback | Its unsynced writes are undone, and it runs again after a growing delay. |
| Late result | A callback from an old leader cannot settle or overwrite the new attempt. |
| Outgoing traffic | A message, call or container command leaves after the writes before it are proven. |
| Old leader | Other nodes and the container provider refuse it. |
| Interleaving | While a handler waits for outside work, another call to the cell can run. `block_concurrency_while` keeps others out for up to 30 seconds. |

## Limits

| Resource | Limit |
| --- | --- |
| Sessions for each cell | 1,024 |
| Socket output for each invocation | 512 KiB |
| Facets for each parent | 64 children, three levels, 2 MiB each and 8 MiB together |
| Outbox without settings | 16 lanes, 16 waiting events, 1 MiB |
| HTTP and RPC results | `ExecutionLimits::max_result_bytes`, 64 KiB by default |

A full outbox or an oversized result fails the command with `Overloaded` or an error,
and commits nothing.

## Decisions

| Decision | Reason | Rejected alternative |
| --- | --- | --- |
| Store the claim before the callback | A new leader knows what was in progress | Remembering it in memory |
| Repeat unfinished callbacks | Silence does not prove that an effect failed | Dropping them, which loses work |
| Leave connections where they are | Moving the leader does not disconnect clients | Closing every socket on a leader change |
| Let the provider refuse old leaders | A group cannot stop a process on another machine | Trusting that the old leader noticed |
| Refuse what is not replicated | A silent fallback would weaken the guarantee | Serving it from one node |

## Code map

| Concern | Source |
| --- | --- |
| Declarations and their checks | [class.rs](../../../crates/cellule/application/consensus/class.rs), [native_configuration.rs](../../../crates/cellule/application/consensus/native_configuration.rs) |
| Callback claims and retries | [native_work.rs](../../../crates/cellule/application/consensus/native_work.rs), [effects](../../../crates/cellule/durability/raft/cell_groups/controller/effects/mod.rs) |
| Outbox and inbox | [effect_outbox.rs](../../../crates/cellule/durability/raft/effect_outbox.rs), [effect_inbox.rs](../../../crates/cellule/durability/raft/effect_inbox.rs) |
| Sockets | [websocket_shared](../../../crates/cellule/application/websocket_shared/mod.rs), [session_transport.rs](../../../crates/cellule/durability/raft/session_transport.rs) |
| Facets | [facets_shared.rs](../../../crates/cellule/application/facets_shared.rs) |
| Containers | [containers](../../../crates/cellule/application/containers/backend.rs), [container_controller](../../../crates/cellule/application/container_controller/mod.rs) |
| Critical sections | [concurrency_shared.rs](../../../crates/cellule/application/concurrency_shared.rs) |
| Tests | [native_cell_groups_primitives.rs](../../../crates/cellule/tests/native_cell_groups_primitives.rs) |
