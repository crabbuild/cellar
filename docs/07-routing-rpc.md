<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Routing and RPC

Call a cell by name from any node. Cellule finds the one node that may run it, and you
decide what a lost reply means.

## How a call finds its cell

```mermaid
flowchart TD
    A["A call reaches any node"] --> B{"Who owns the cell?"}
    B -->|This node| R["Run it here"]
    B -->|Another live node| F["Forward it to the owner"]
    B -->|Nobody| C["A node with room claims the next epoch and restores the state"]
    B -->|A node whose lease expired| L["Recover that node's acknowledged writes"]
    L --> C
    C --> R2["The new owner runs it"]
```

- **The ownership record decides.** Nodes cache routes to avoid reading it for every
  call, and keep them while the owner tells them that its lease goes on. A cached route
  is only a hint, and the owner checks itself before it runs anything.
- **The caller does not move.** A forwarded call is authenticated between nodes, and
  your code looks the same on every node.
- **Takeover waits for recovery.** Until the old owner's writes are recovered, calls
  wait, then fail. Cellule never starts a cell from state that may be incomplete.
- **An erased cell stays erased.** A node reads the cell's
  [erasure record](../crates/cellule-container/allocations.md#erase-a-cells-data) before
  it claims the cell to run it, and again before it restores it. Routing a call to a
  live owner reads no erasure record.

## Call a cell

Open the namespace by its binding name, pick the cell, and pass the current `Context`:

```rust
let counter = context.namespace("COUNTERS")?.get_by_name(name);
let response = counter.fetch(&context, request).await?;
```

| Call | Use it for |
| --- | --- |
| `stub.fetch` | HTTP requests, streamed bodies and WebSocket upgrades |
| `stub.call` | Methods with structured arguments and results |
| `stub.rpc` | The same methods, when you already hold encoded JSON |
| A [generated client](#call-through-a-typed-contract) | One contract shared by several languages or teams |
| `context.service("NAME")` | Another application in the same deployment |
| `context.fetch` | [HTTP services outside Cellule](09-integrations.md) |

A stub is a lightweight handle, and creating one loads nothing. If the cell aborts, its
stub stays broken, so get a new one from the namespace.

## Call a method

The caller names a method and passes an array of arguments:

```rust
let args = StructuredValue::from_json(serde_json::json!([]))?;
let counter = context.namespace("COUNTERS")?.get_by_name(name);
let reply = counter.call(&context, "increment", &args).await?.to_json()?;
```

The cell receives the call as a `CellRpc` event:

```rust
Invocation::CellRpc { method, args } => {
    let input = decode_rpc(&args)?.to_json()?;
    let count = match method.as_str() {
        "increment" => increment(&storage, &input)?,
        "get" => read(&storage)?,
        _ => anyhow::bail!("unknown counter method"),
    };
    Ok(Output::Rpc(RpcData::Json(serde_json::json!({ "count": count }).to_string())))
}
```

- An `Err` in the cell reaches the caller as an `Err`, with its message.
- Refuse method names that you do not know. Cellule passes every name to your code.
- `call_with_limits` bounds the size of arguments and results. A result that is too
  large fails after the method ran, so its writes stay.
- Calls that you start together can arrive in any order. If the order matters, await one
  before you start the next.

The [RPC example](../examples/rpc/README.md) runs this code.

## Call another application

One package can hold several applications. Declare a service binding, then call it by
name:

```json
{ "type": "service", "name": "LEDGER", "service": "team-ledger" }
```

```rust
let response = context.service("LEDGER")?.fetch(&context, request).await?;
```

The call stays on the deployment that the caller started on. If that deployment is no
longer loaded, Cellule refuses the call instead of sending it to a newer one. See
[team services](../examples/team-services/README.md).

On distributed bindings, `ServiceRouting::reuse_candidates(true)` lets callers
rotate through positive hints for up to one second. New endpoints can take that
long to appear. Managed direct and shadow modes bypass hints. Ordinary Fleet
caches only unsplit roots. Watches always refresh independently.

Use `coalesce_fleet_reads(true)` on both Fleet peers to group reads of the same
object within one handshake phase. Overlapping calls can wait one millisecond per read.
Individual checks still enforce identity, publication, lease expiry and readiness.
Both options default to off.

Compare `fleet_assignment_traffic()` across clones of one policy and
`FleetCatalog::object_traffic().activity.named_selection` for managed calls.
These count adapter attempts. Measure HTTP retries separately.

## Call through a typed contract

With [typed RPC](design/typed-rpc.md) you describe methods once in Protobuf and generate
clients and handlers for Rust, Python and TypeScript. It is **experimental**: its
interface can change, and it is not qualified for production.

```rust
let counter = CounterClient::bind(&context, "COUNTERS", "alice")?;
let reply = counter
    .increment(IncrementRequest { delta: Some(1), operation_id: "order-123".into() })
    .await?;
```

Each failure carries a code and an outcome: `NotCommitted` means that the handler did
not run, and `Unknown` means that a write may exist. A generated client never retries.

## Retry after a lost reply

A command can commit and still lose its reply. The client cannot tell that apart from a
command that never arrived. Give each command an ID, and store the result under it:

```mermaid
sequenceDiagram
    participant C as Client
    participant A as Account cell
    C->>A: Debit 40, ID pay-7
    Note over A: Commit balance 60 and receipt pay-7 together
    A--xC: Reply lost
    C->>A: Debit 40, ID pay-7
    Note over A: Receipt pay-7 exists, so change nothing
    A-->>C: Balance 60
```

The [multi-tenant example](../examples/multi-tenant/README.md) keeps the balance and the
receipt in one transaction:

```rust
let result = storage.transaction_sync(|tx| {
    let receipt_key = format!("receipt:{operation}");
    if let Some(receipt) = tx.get_json(&receipt_key)? {
        if receipt["delta"] != delta {
            return Err(support::reject(409, "id already used with a different delta"));
        }
        return Ok(receipt);
    }
    let balance = tx.get_json("balance")?.and_then(|v| v.as_i64()).unwrap_or(0)
        .checked_add(delta)
        .ok_or_else(|| support::reject(409, "balance overflow"))?;
    let receipt = json!({ "id": operation, "delta": delta, "balance": balance });
    tx.put_json("balance", &json!(balance))?;
    tx.put_json(&receipt_key, &receipt)?;
    Ok(receipt)
})?;
```

[Storage](06-storage-transactions.md#make-a-command-safe-to-retry) shows the same pattern
for larger commands, and how long to keep receipts.

| The client sees | It means | It should |
| --- | --- | --- |
| A reply | The write is proven durable | Continue |
| A timeout, a disconnect or a 5xx reply | The write may exist | Send the same command with the same ID |
| 503 with `x-cellule-overload: cell` | That cell did not start the call. A handler before it may have written. | Wait for `Retry-After`, then send the same ID |
| A refusal from your own code, such as 409 | Your rule rejected the command | Change the command. Do not repeat it. |

Set a deadline for the whole operation, limit the attempts, and wait longer after each
one, with some randomness. Retry in one layer only. If every service in a chain retries
three times, the last one sees the product of those attempts.

**What Cellule retries for you:** it sends a forwarded call again only when nothing can
have run, because the other node no longer owned the cell or never accepted the
connection. Every other failure comes back to you.

## Limits

- A call holds a slot in every cell that it passed through. Cells that call each other in
  a circle can use up all of their slots, so keep call chains short and one-directional.
- During a rolling release, old and new versions call each other. Add a method before
  anyone needs it, and remove it after the last caller is gone.
- A cell name does not authorize anyone. Check the caller first, as
  [cell modeling](04-cell-modeling.md#name-a-cell) shows.

## Code map

| Concern | Source |
| --- | --- |
| Namespaces, stubs and calls | [cells.rs](../crates/cellule/application/cells.rs) |
| Service bindings | [service](../crates/cellule/application/service/mod.rs) |
| Typed RPC | [rpc](../crates/cellule/application/rpc/mod.rs) |
| Which failures may be sent again | [routing.rs](../crates/cellule-logic/routing.rs) |
| Dispatch on the owner | [dispatch.rs](../crates/cellule/runtime/cells/dispatch.rs) |

Next: [alarms, queues and workflows](08-asynchronous-work.md).
