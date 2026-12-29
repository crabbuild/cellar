<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# cellule-guest

The native operations that the Python, V8 and Node.js adapters share.

[Design](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/design/language-runtimes.md) · [JavaScript adapter](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-javascript/README.md) · [Python adapter](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-python/README.md)

This page is for contributors who change the adapters. To write an application,
start with the [TypeScript SDK](https://github.com/crabbuild/cellule/blob/v0.4.1/packages/cellule-sdk/README.md) or the
[Python guide](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-python/README.md).

"Guest" means application code in a language runtime. An adapter turns each SDK call
into a name and owned values. This crate checks them, runs the call through the
native SDK and encodes one bounded reply. It contains no language engine.

```text
 ctx.storage.apply(...)      language facade    typed API, encoding
          │ name + values
          ▼
 cellule-python               adapter            engine, identity, cancellation,
 cellule-javascript                              number and size of calls
          │ polled in the original invocation
          ▼
 cellule-guest                this crate         checks, execution, failure codes
          │
          ▼
 cellule::sdk                 native SDK         ownership, transactions, proof
```

## Follow one call

A handler that increments a counter sends `storage.apply` with this value:

```json
{
  "checks": { "count": { "present": true, "value": 7 } },
  "puts": { "count": 8 }
}
```

The adapter polls the operation inside the invocation that admitted the event, then
encodes the result:

```rust
let result = operations::execute(&context, &state, name, value, &limits).await;
let reply = failure::result(name, result, max_value_bytes)?;
```

| What happened | Reply |
| --- | --- |
| The snapshot matched, and the batch was applied | `{"ok":true,"value":null}` |
| The count had changed | `"code":"Conflict"`, `"outcome":"not_committed"` |
| The transaction may have committed, but no result is available | `"code":"Ambiguous"`, `"outcome":"unknown"` |

## Keep these invariants

- **Run in the original invocation.** Never poll an operation on a language runtime
  thread. The native `Context` carries the ownership epoch and the deadline.
- **Prove a refusal.** Report `not_committed` only when nothing can have changed.
  Attach `failure::Validation` only to an error raised before any effect.
- **Treat a lost reply as unknown.** An oversized or invalid result can follow a
  committed write, so rejecting the result proves nothing.
- **Leak nothing.** Reply with fixed codes. Leave out backend text, SQL, values and
  paths.
- **Never retry.** Only the application knows whether a repeat is safe.
- **Keep `is_read` conservative.** A read may overlap a mutation, so arbitrary SQL
  and nested fetches count as mutations.
- **Charge every transport alike.** A separate HTTP byte body counts as if it were
  base64, so no adapter can slip past a limit.
- **Scope handles to the event.** A file, socket or container ID means something in
  one `operations::State` only. Dropping the state releases them all.

## Choose the failure code

| Cause | Code | Outcome |
| --- | --- | --- |
| Input refused before any effect | `ValidationError` | `not_committed` |
| A checked snapshot changed | `Conflict` | `not_committed` |
| A cell group has no owner for the operation | `UnsupportedCapability` | `not_committed` |
| A facet handle outlived its child | `FacetAborted` | `not_committed` |
| This node lost the cell | `OwnershipLost` | `unknown` |
| A callee had no capacity | `Overloaded` | `unknown` |
| No durability proof, or another mutation failure | `Ambiguous` | `unknown` |
| A read failed | `HostError` | `unknown` |

A nested call can be refused after its caller has already written, so `Overloaded`
from another cell never means `not_committed`. Filesystem, typed RPC, sandbox and
container failures carry their own codes, which [failure.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-guest/failure.rs) maps.

## Change an operation

1. Add the name, its checks and its native call in the module that owns the family.
2. Decide whether it belongs in `operations::is_read`. The
   [Node worker](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-javascript/runtime/node/worker.mjs) repeats that list, so
   change both.
3. Decide what a cell group does with it. `shared::refuses` names the operations that
   fail there before any effect.
4. Add it to the [Python facade](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-python/python/cellule.py), the
   [JavaScript facade](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-javascript/runtime/runner.js) and the
   [TypeScript declarations](https://github.com/crabbuild/cellule/blob/v0.4.1/packages/cellule-sdk/index.d.ts).
5. Test the refusal, the success and the lost reply in both adapters.

Changing the class contract in [shared.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-guest/shared.rs) changes the voting identity of
every language class on a cell group. Existing namespaces then refuse the new build.

## Run the tests

```sh
cargo test --locked -p cellule-guest
```

Identity, cancellation and shutdown belong to the adapters, so run the
[JavaScript](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-javascript/README.md#run-the-tests) and
[Python](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-python/README.md) tests as well.

## Find the code

| Concern | Source |
| --- | --- |
| Operation names, dispatch and read classification | [operations.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-guest/operations.rs) |
| Replies and failure codes | [failure.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-guest/failure.rs) |
| Checked storage batches | [storage.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-guest/storage.rs) |
| HTTP values, headers and body limits | [values.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-guest/values.rs) |
| Streams, WebSockets and SSE sessions | [transport.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-guest/transport.rs), [request_body.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-guest/request_body.rs) |
| Files | [filesystem.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-guest/filesystem.rs), [filesystem_batch.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-guest/filesystem_batch.rs) |
| Containers and sandboxes | [containers.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-guest/containers.rs), [sandboxes.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-guest/sandboxes.rs) |
| Typed RPC controls and failures | [rpc_control.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-guest/rpc_control.rs), [rpc_failure.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-guest/rpc_failure.rs) |
| Classes on a cell group, and facets | [shared.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-guest/shared.rs), [facets.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-guest/facets.rs), [facet_provider.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-guest/facet_provider.rs) |
| Cloudflare Workers operations | [workers/mod.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-guest/workers/mod.rs) |
