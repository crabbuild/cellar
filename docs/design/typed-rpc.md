<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Typed RPC

Purpose: Call a named cell's business methods from Rust, Python or TypeScript through one Protobuf contract.

Status: **Experimental** · [Usage](../../tools/cellule-rpc-codegen/README.md) · [Example](../../tools/rpc/fixtures/counter.proto) · [Code](../../crates/cellule/application/rpc/mod.rs)

You declare the methods once in a `.proto` file. The generator writes a typed client
and a server registration for each language, and any runtime can call any other, on
one node or between nodes. Behavior under memory pressure, overload and long fault
campaigns is not qualified for production.

![One Protobuf contract generates the clients and server registrations that call a named cell.](../diagrams/typed-rpc-contract.svg)

## How a call reaches a cell

```mermaid
sequenceDiagram
    participant A as Your code
    participant C as Generated client
    participant O as Owning host
    participant H as Your handler
    A->>C: increment(request, options)
    Note over C: Start the deadline, check and encode the request
    C->>O: Binding, cell name, method, contract digest, bytes
    alt Unknown method, other digest or invalid bytes
        O-->>C: Failure, not_committed
    else Accepted
        O->>H: Typed request and a fresh Context
        H-->>O: Typed response
        Note over O: Check the response, then wait at the output gate
        O-->>C: Response, after the durability proof
    end
    C-->>A: Typed response, or a code and an outcome
```

A typed call is an ordinary cell call with a checked payload. Cellule routes it to the
cell's owner, so ownership, epochs and the output gate apply unchanged.

## Use it

Write the contract. Expected business results belong in the response message:

```protobuf
service Counter {
  rpc Increment(IncrementRequest) returns (IncrementResponse);
  rpc GetCount(GetCountRequest) returns (GetCountResponse);
}

message IncrementRequest {
  optional int64 delta = 1;
  string operation_id = 2;
}

message IncrementResponse {
  oneof result {
    Count count = 1;
    OutOfRange out_of_range = 2;
    OperationConflict operation_conflict = 3;
  }
}
```

[Generate the code](../../tools/cellule-rpc-codegen/README.md#generate), implement the
handler, and register the service in the application. `DESCRIPTOR` holds the generated
`contracts.binpb`:

```rust,ignore
let contract = Arc::new(rpc::Contract::from_descriptor(DESCRIPTOR, rpc::Limits::default())?);

Registry::new(handler)
    .cell("Counter", |_, _| {
        Ok(Arc::new(CounterRegistration::register(rpc::Router::new(), Arc::new(Counter))?))
    })?
    .rpc_service("Counter", "example.counter.v1.Counter", contract)?
```

Then call it from any other handler. This one is TypeScript:

```typescript
const counter = CounterClient.bind(ctx, "COUNTERS", "alice");
const reply = await counter.increment(
  { delta: 1n, operationId: "order-123" },
  { timeoutMs: 1000 },
);
switch (reply.result.case) {
  case "count": return jsonResponse({ value: reply.result.value.value.toString() });
  case "outOfRange": return jsonResponse({ error: "out_of_range" });
  case "operationConflict": return jsonResponse({ error: "operation_conflict" });
  default: throw Error("Missing result");
}
```

| Provider | Handler | Module exports | Native registration |
| --- | --- | --- | --- |
| Rust | `impl CounterHandler` | None | `CounterRegistration::register`, then `Registry::rpc_service` |
| Python | Async methods in snake case | `__cellule_rpc__ = {"Counter": CounterRegistration}` | `cellule_python::Source::cell_rpc` |
| TypeScript, JavaScript | Methods in camel case | `cells = { Counter }` and `rpc = { Counter: CounterRegistration }` | `cellule_javascript::Source::cell_rpc` |

Fleet and Raft classes use the same registration. A Python or JavaScript application
that only calls a service declares the contract with `Source::rpc_contract`.

## Guarantees

| Concern | Behavior |
| --- | --- |
| Authority | A client uses its invocation's `Context` and stops working when that ends. A contract opens no public listener. Your handler authorizes each business operation. |
| Exposure | Only methods in the generated registration are callable. Other methods on the class are not. |
| Compatibility | Both sides must hold the same contract digest. The owner refuses a mismatch before it constructs your cell. |
| Startup | A host refuses to start when a Python or JavaScript module's methods, types or codecs differ from the native registration. |
| Validation | Hosts check message bytes against the contract and its limits before a language codec decodes them. |
| Durability | The output gate holds the response until the provider's writes have their proof. |
| Deadline | One budget covers the whole call: the shortest of the call timeout, the host's `CELLULE_OPERATION_DEADLINE_MS` and the parent call's remaining time. |
| Cancellation | It ends the handler's access to storage and other cells. It never undoes a committed write. |
| Privacy | A failure carries a fixed code and an outcome. Exception text stays on the host. |

## Failures and retries

A generated client never retries. Each failure tells you whether the write may exist:

| Outcome | Meaning | What to do |
| --- | --- | --- |
| `not_committed` | The handler did not run. | Fix the cause, then call again. |
| `unknown` | The handler may have run, or the reply was lost. | Repeat the call with the same operation ID, or read the state. |

| Code | Cause |
| --- | --- |
| `InvalidArgument` | Unknown binding, invalid options, or a message that breaks the contract |
| `MethodNotFound`, `ContractMismatch` | The two sides were built from different contracts |
| `ResourceExhausted` | A message or a host is over its limit |
| `ContextExpired` | The client outlived its invocation. Python and JavaScript report `ContextMismatch` when another invocation uses it. |
| `Cancelled`, `DeadlineExceeded` | The caller stopped waiting |
| `Unavailable` | Routing, ownership or the durability proof failed |
| `InvalidResponse`, `Internal` | The handler returned an invalid message, or failed |
| `OwnershipLost`, `DurabilityUnproven` | Only a handler reports these. Cellule reports its own failures of this kind as `Unavailable`. |

When a handler lets one of these failures escape, for example from a nested call, its
caller receives the same code. The outcome is always `unknown`, because the handler may
already have written. Any other exception, including `ContextMismatch`, becomes
`Internal`.

To make a retry safe, save the result under the operation ID in the same atomic write
as the business change:

```python
async def increment(self, request, ctx):
    key = "receipt:" + request.operation_id
    for _ in range(16):
        current = await ctx.storage.read_json("count")
        saved = await ctx.storage.read_json(key)
        if saved.present:
            if saved.value["delta"] != str(request.delta):
                return IncrementResponse(operation_conflict=OperationConflict())
            return IncrementResponse(count=Count(value=int(saved.value["value"])))
        value = (int(current.value) if current.present else 0) + request.delta
        try:
            await ctx.storage.apply(checks={"count": current, key: saved}, puts={
                "count": str(value), key: {"delta": str(request.delta), "value": str(value)},
            })
        except Conflict:
            continue
        return IncrementResponse(count=Count(value=value))
    raise RuntimeError("Counter conflict budget exhausted")
```

- The caller chooses the operation ID before the first attempt and reuses it.
- Keep each receipt for longer than any caller may retry.
- Compare the request's fields, as above. Encoded Protobuf bytes are not canonical.

The excerpts come from the Counter fixture, which also validates its input:
[Rust](../../tools/rpc/native_counter.rs), [Python](../../tools/rpc/python.py) and
[TypeScript](../../tools/rpc/app.ts).

## Change a contract

The digest covers every file in the descriptor bundle, including imports.

| Change | Effect | What to do |
| --- | --- | --- |
| Comments or formatting | Same digest | Nothing |
| A field, type, method, option, import or file name | New digest for every service in the bundle | Deploy callers and providers together |
| A change that must roll out gradually | Two contracts run side by side | Add a package such as `example.counter.v2` in its own bundle, register both services, move the callers, then remove the old one |
| Services with separate release schedules | One digest each | Generate one bundle per service |
| The shape of stored data | None. A contract never migrates storage. | Migrate it in the application |

A caller with an old contract gets `ContractMismatch` with `not_committed`. A Python or
JavaScript class exports one registration, so to serve two versions it must hold the
methods of both. Methods with the same name then share one handler.

## Limits

- Methods are unary and proto3 only. The generator refuses streaming, `Any`, groups
  and extensions. Use [WebSockets](../27-streaming-and-websockets.md) for streams.
- `rpc::Limits` bounds the size, depth and element count of each message. A response
  over the limit fails after the handler ran, so its outcome is `unknown`.
- A cell can call back into a cell that is waiting for it. Every step shares the first
  call's deadline and holds capacity until it ends.
- Messages carry values. Storage, sockets and other live handles cannot cross a call.
- Cellule publishes no latency or throughput figures for typed calls.

## Decisions

| Decision | Reason | Rejected alternative |
| --- | --- | --- |
| Protobuf contracts | One schema with mature codecs in every language | A new interface language, or JSON conventions |
| Reuse the native cell call | Routing, ownership and the output gate stay in one place | A gRPC server between nodes |
| Generate an explicit registration | A new public method never becomes callable by accident | Exposing a class by reflection |
| Require an identical digest | A mismatch is refused before any business code runs | Negotiating versions at run time |
| Report an outcome beside the code | The caller learns whether the write may exist | A single `retryable` flag |
| Leave retries to the application | Only it can recognize a repeated operation | Automatic client retries |

## Code map

| Concern | Source |
| --- | --- |
| Contract, digest and limits | [contract.rs](../../crates/cellule/application/rpc/contract.rs) |
| Class registration and early refusal | [catalog.rs](../../crates/cellule/application/rpc/catalog.rs) |
| Rust client and server table | [client.rs](../../crates/cellule/application/rpc/client.rs), [router.rs](../../crates/cellule/application/rpc/router.rs) |
| Reply envelope and failure codes | [rpc.proto](../../proto/cellule/rpc.proto) |
| Deadlines between nodes | [rpc_deadline.rs](../../crates/cellule/node/rpc_deadline.rs) |
| JavaScript and Python clients | [client.js](../../packages/cellule-sdk/rpc/client.js), [rpc.py](../../crates/cellule-python/python/rpc.py) |
| Code generator | [cellule-rpc-codegen](../../tools/cellule-rpc-codegen/main.rs) |
| Conformance and fault suites | [tools/rpc](../../tools/rpc/README.md) |
