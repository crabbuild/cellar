<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Architecture

Cellule separates four questions: what your application does, where it runs, what
happens next, and which writes survive. Each question belongs to one layer.

```text
 ┌───────────────────────────────────────────────────────────────┐
 │ SDK              handlers, Context, storage, bindings         │
 ├───────────────────────────────────────────────────────────────┤
 │ Host             routing, activations, gates, network, disk   │
 ├───────────────────────────────┬───────────────────────────────┤
 │ Decision core                 │ Durability                    │
 │ events in, effects out        │ SQLite, LTX, logs, uploads    │
 └───────────────────────────────┴───────────────────────────────┘
```

| Layer | It answers | Source |
| --- | --- | --- |
| SDK | What does the application do? | [sdk.rs](../crates/cellule/sdk.rs), [application](../crates/cellule/application/README.md) |
| Host | Where does an event run, and when may its reply leave? | [node](../crates/cellule/node/mod.rs), [actor](../crates/cellule/actor/mod.rs), [runtime](../crates/cellule/runtime/mod.rs) |
| Decision core | What happens next? | [cellule-logic](../crates/cellule-logic/README.md) |
| Durability | Which writes survive the loss of this node? | [logs](../crates/cellule/durability/log/mod.rs), [ownership](../crates/cellule/fleet/ownership.rs), [cellule-ltx](../crates/cellule-ltx/README.md) |

## One write, from request to reply

```mermaid
sequenceDiagram
    participant C as Client
    participant N as Any node
    participant O as Owner node
    participant H as Cell handler
    participant Q as SQLite
    participant D as Followers or bucket
    C->>N: POST /counters/alpha
    N->>O: Forward to the owner
    Note over O: Cold cell: claim an epoch, restore state
    O->>H: Fetch, with a Context
    H->>Q: Commit count = 1
    H-->>O: Response
    Note over O: The output gate holds the response
    Q->>D: The write, as LTX
    D-->>O: Proven durable
    O-->>N: Released response
    N-->>C: 200, count 1
```

- **The commit is local.** The client does not hear of it until the proof arrives.
- **A failed proof is an error, not a rollback.** The owner discards the activation
  and restores the cell from durable state, which may already contain the write.
- **A lost reply looks the same to the client.** Commands that must not run twice need
  an [ID and a receipt](07-routing-rpc.md#retry-after-a-lost-reply).

## Ownership and epochs

Several nodes can reach a cell, but only one may run it. Four rules make that safe:

1. **One record names the owner.** It lives in the object store and holds the owner's
   name and an epoch. Nodes change it only with conditional writes, so two nodes cannot
   both win a claim.
2. **Every claim takes a higher epoch.** Cellule refuses work that carries an older
   epoch, however late it arrives.
3. **One lease proves that a node is alive.** It covers every cell the node owns. A node
   that cannot renew it fences itself, and stops serving instead of risking two owners.
4. **Recovery comes before takeover.** A dead owner's log is recovered before anyone
   claims its cells, so every acknowledged write comes along. If recovery fails, the
   cells stay unavailable.

[Routing](07-routing-rpc.md) shows how a call finds the owner.
[Fleet durability](design/fleet-durability.md#when-the-owner-is-lost) shows a takeover.

## The output gate

Nothing that reveals a cell's state may leave the node while the cell has a write
that is not proven durable. One gate covers every way out:

| Way out | For example |
| --- | --- |
| Replies | HTTP responses, RPC results, each chunk of a streamed body |
| Live connections | WebSocket messages, server-sent events, raw sockets |
| Calls | Outbound HTTP, other cells, services, Blob, queues and containers |

A read waits too, when an earlier write in the same cell is still unproven.

The deployment chooses the [proof](01-overview.md#choose-how-writes-become-durable).
After a bucket proof, the node also reads the ownership record again. A fleet proof
needs no such read, because a takeover seals the followers before it can claim a cell.

## The decision loop

![The actor calls the pure decision core, executes effects through adapters and receives versioned completion events.](diagrams/decision-loop.svg)

One serial actor owns the state of a node. It gives each event to the decision core,
which answers with effects. Adapters run the effects and report back with new events:

```rust
let effects = on_event(&mut state, Event::Request { request: 1, cell: "Counter:alpha".into() });

// The core cannot read the object store, so it asks for the ownership record:
// Effect::ReadOwner { op, cell: "Counter:alpha" }
```

The core has no I/O, clock, randomness or dependencies. Every decision can therefore
be tested and replayed from its inputs. An effect that takes time carries an operation
number, and the core ignores a completion that arrives after its operation was abandoned.

## Keep these boundaries

| Never | Because |
| --- | --- |
| Add a second lease or ownership authority | Two authorities can name two owners |
| Send output around the gate | A caller could see a write that is later lost |
| Write to the database file of a live cell | The change carries no epoch and no proof |
| Parse settings from the environment below the command-line boundary | An embedded `Node` takes every setting from the program around it |
| Give `cellule-logic` I/O, a clock or a dependency | Its decisions could no longer be replayed |

## Where a change belongs

![Axum and administration integrate with the Cellule host, which uses logic, native primitives and LTX replication.](diagrams/workspace-crates.svg)

Put a new decision in the core, a new mechanism in an adapter, and a business rule in
the application. The [API map](22-api-reference.md#find-the-code) links each concern to
its source, and [AGENTS.md](../AGENTS.md) lists the checks to run.

Next: [model your cells](04-cell-modeling.md).
