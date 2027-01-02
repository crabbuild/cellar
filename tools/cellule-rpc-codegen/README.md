<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# cellule-rpc-codegen

Generate typed clients, handler interfaces and server registrations from a Protobuf
contract, for Rust, Python, TypeScript and JavaScript.

[Design](../../docs/design/typed-rpc.md) · [Sample contract](../rpc/fixtures/counter.proto) · [Sample output](../rpc/fixtures/generated) · [Conformance tools](../rpc/README.md)

```mermaid
flowchart LR
    A["counter.proto"] -->|protoc| B["Descriptor set"]
    B -->|cellule-rpc-codegen| C["contracts.binpb and rpc.json"]
    C --> D["Rust"]
    C --> E["Python"]
    C --> F["TypeScript, JavaScript"]
```

## Generate

Run the tool from a checkout. Generate every language from the same descriptor set:

```sh
npm ci --prefix tools/rpc --ignore-scripts
mkdir -p .cellule/rpc
protoc -I tools/rpc/fixtures --include_imports \
  --descriptor_set_out=.cellule/rpc/counter.binpb counter.proto
cargo run --locked -p cellule-rpc-codegen -- \
  --descriptor .cellule/rpc/counter.binpb --out .cellule/rpc/counter \
  --languages rust,python,typescript,javascript
```

| Option | Value | Default |
| --- | --- | --- |
| `--descriptor FILE` | Descriptor set from `protoc --include_imports` | Required |
| `--out DIR` | Output directory, created when missing | Required |
| `--languages LIST` | Comma-separated `rust`, `python`, `typescript`, `javascript` | `rust` |
| `--discovery` | Also emit Rust service clients, handlers and registrations for verified named calls | Off |
| `--javascript-tools DIR` | Directory that holds the installed JavaScript plugins | This checkout's `tools/rpc` |

| Language | Needs |
| --- | --- |
| Rust | The `rustfmt` component |
| Python | `protoc` 34.x, to match the `protobuf` 7.34.2 package |
| TypeScript, JavaScript | `protoc`, Node.js and the `npm ci` step above |

## Output

| Path under `--out` | Content |
| --- | --- |
| `contracts.binpb` | The normalized contract. Embed it in the host and load it with `rpc::Contract::from_descriptor`. |
| `rpc.json` | The digest, methods, types and default limits |
| `rust/example.counter.v1.rs` | Messages, client, handler trait and registration, in one file per package |
| `python/counter_pb2.py`, `python/counter_cellule.py` | Messages with type stubs, then the client, handler and registration |
| `typescript/counter_pb.ts`, `typescript/counter_cellule.ts` | The same split, as TypeScript |
| `javascript/` | The same split, as `.js` files with `.d.ts` declarations |

The tool overwrites files that it generates and deletes nothing. Remove old output
after you rename a package or a `.proto` file.

## Use the output

| Language | Load it | Runtime package |
| --- | --- | --- |
| Rust | `#[path = "generated/rust/example.counter.v1.rs"] mod generated;` | None beyond `cellule` |
| Python | Add `python/` to `Options::module_paths` | `protobuf`, checked by `Source::require_distribution` |
| TypeScript, JavaScript | `import { CounterClient } from "./generated/typescript/counter_cellule.js"` | `@cellule/sdk` and `@bufbuild/protobuf` 2.16.0 |

Each service becomes a client, a handler interface and a registration. In JavaScript,
define every method on the exported class itself, because startup refuses a class that
inherits one. A client call looks like this in Python:

```python
from counter_cellule import CounterClient
from counter_pb2 import IncrementRequest

async def add(ctx):
    counter = CounterClient.bind(ctx, "COUNTERS", "alice")
    request = IncrementRequest(delta=1, operation_id="order-123")
    reply = await counter.increment(request, timeout_ms=1000)
    if reply.WhichOneof("result") == "count":
        return reply.count.value
```

| | Rust | Python | TypeScript, JavaScript |
| --- | --- | --- | --- |
| Method name | `get_count` | `get_count` | `getCount` |
| `int64` | `i64` | `int` | `bigint` |
| `optional` field | `Option` | `HasField("delta")` | `undefined` when absent |
| `oneof` | `increment_response::Result` enum | `WhichOneof("result")` | `reply.result.case` |
| Timeout | `CallOptions::timeout` | `timeout_ms` | `timeoutMs` |
| Cancel | `CallOptions::signal` | Cancel the `asyncio` task | `signal` |
| Failure | `rpc::Failure` | `cellule.SDKError` | `Error` with `code` and `outcome` |

[Typed RPC](../../docs/design/typed-rpc.md) shows how to register a service, and how
to handle failures and retries.

Rust callers can bind a generated cell client to a business name.
`let counter = context.cell_ref::<CounterClient>("COUNTERS", "alice")?;`
returns a `CellRef<CounterClient>` scoped to the current invocation.
Each method resolves ownership or the Raft leader through the declared
namespace. Deadlines and durability checks still apply. A lost response
never triggers automatic replay.

## Call a named service from Rust

Generate both sides from the same descriptor with `--discovery`. For
[inventory.proto](../rpc/fixtures/inventory.proto), implement
`InventoryServiceHandler` and use `InventoryRegistration::service(handler)`
at the inventory host. The handler receives a `ServiceCaller` with the
authenticated caller certificate digest and access to declared dependencies.

The platform supplies one `Fleet` to the application.

- On [ordinary Fleet](../../crates/cellule/tests/support/raft_service_node.rs),
  `Fleet::workload(&domain, node, issue)?` takes ownership of a ready node.
  The issuer checks `WorkloadIdentity` against policy before returning
  a `WorkloadGrant`. Use `WorkloadPeers::pinned` for explicit leaves or
  `WorkloadPeers::named` for a DNS identity under a dedicated application CA.
  Restrict SAN issuance to that workload. Grant each dependency with `providers`.
- Supply separate gossip credentials through `discovery` to enable embedded Foca.
  Without them, resolution uses targeted lease reads.
- For [managed services](../../crates/cellule/tests/support/raft_service_sdk.rs),
  use `Fleet::new` with a catalog reservation, persistent journal, gossip address
  and issuer. Pin `Service::<InventoryService>::name("commerce", "inventory")?.capability_digest()`
  in the inventory reservation. Use `with_client_credentials` for a shared
  outbound identity or `dependency` for individual credentials.

```rust
let orders = Cellule::builder(fleet)
    .namespace("commerce")
    .service("orders")
    .listen("0.0.0.0:8080".parse()?)
    .advertise(instance_ip)
    .requires::<InventoryService>("inventory")
    .start(OrdersRegistration::service(handler)?)
    .await?;
let inventory = orders.service::<InventoryService>("inventory")?;
let result = inventory.reserve(ReserveRequest { product_id, quantity: 2, request_id }).await;
orders.shutdown().await?;
let reservation = result?;
```

Start waits for publication. Keep the outer domain alive until shutdown. Each
unary call gets a new verified connection. The default timeout is three seconds.
Use `reserve_with_timeout` to set a deadline from one millisecond to one minute.
Calls share a per-dependency limit and fail fast on overload.

Reuse the client across requests. A warm name page can save a separate
catalog lookup. The exact pre-dial check still verifies the name index,
boot and availability. New or withdrawn instances invalidate the page.
See the [independent reader tests](../../crates/cellule/tests/support/raft_named_load.rs)
for exact, named and generated calls through scale changes.

Set `CelluleBuilder::routing` with [ServiceRouting](../../crates/cellule/discovery/routing.rs).
- `prefer_zone` takes Fleet names or lowercase hex catalog node IDs. Selection
  favors the least busy local publication in a bounded sample, rotating ties.
  Busy or isolated candidates can yield to another zone.
- `per_endpoint` caps concurrent assignments per publication. Hold the entire
  connection during use. Three failed dials normally open a circuit for five
  seconds, followed by a single probe. Use `circuit_breaker` to tune both
  settings. Application errors do not trip circuits.

Once dispatch may have begun, a missing response leaves the outcome unknown. Reconcile
by business request ID before resubmission. The handler owns authorization,
idempotency and transaction boundaries.

### Renew grants and publish managed instances

Fleet renews before the absolute grant expiry and retries issuer failures with
jitter. Configure a grant lifetime of one second to one day within the leaf
validity. Rotation drains the old listener before rebinding. Clients follow
the replacement on later calls. During a gap calls can fail before dispatch.
For manual control, use `Node::set_fleet_services` and `Node::fleet_service`.

A [managed group](../../crates/cellule/application/rpc/discovery/group.rs)
shares one enrollment, boot, TLS listener and heartbeat across up to
64 named instances.

- Pin `group.manifest().capability_digest()` in the reservation and use
  `start_group(group)`. Pass the same manifest to `group_dependency`.
  Changing membership requires a new grant.
- `set_instance_ready` updates one conditional record. Use
  `discovery().watch_instances` to track individual publications, up to
  1,024 slots per refresh.
- For large services use separate watches with
  `partition(index, count)` for each index from zero to count exclusive.
  Count must be a power of two through 8,192. `refresh_delta` returns only
  replacements, additions and removals since the last successful read.
  Snapshots are advisory. A failed refresh leaves the cursor intact.

### Rotate a caller certificate

Keep one `sdk::FleetServiceCredentialSource` per fleet and dependency at the
issuer. Pass it to `.rotating_dependency::<InventoryService>("inventory", &source)`
when building orders. Existing clients and watches follow the same source.

```rust
let name = Service::<InventoryService>::name("commerce", "inventory")?;
let source = FleetServiceCredentialSource::new(&catalog, name, initial)?;
// Capture the generation before starting each asynchronous renewal.
let generation = source.generation();
let replacement = issuer.issue_inventory_caller().await?;
source.publish(generation, Some(replacement))?;
```

A stale publication fails. Publishing `None` suspends new assignments.
Dropping the source closes them permanently. A change during dial cancels
the assignment before dispatch. Already admitted calls and returned streams
retain their original identity. See the [rotation test](../../crates/cellule/tests/support/raft_caller_rotation.rs).

For a compromised key, also call `FleetCatalog::revoke_discovery_certificate`
with the SHA-256 digest of the caller leaf DER. All listeners check the fleet
denials when admitting a connection, including callers outside this process.

### Coordinate service shutdown

For a service hosted with a ready Fleet or Multi-Raft node, use
`start_on(&node, router)` to include admitted assignments in the public drain.
The service uses a separate grant and journal. Closing the node retires the
listener. Keep its catalog execution domain running through withdrawal.

Use `set_ready(false)` to stop new assignments, monitor `closed()` for listener
failure and await `shutdown()` before stopping the catalog execution domain.
Registration grants no cell ownership or Raft vote. Use the existing generated
cell client for operations requiring owner routing and durability proofs.

## Check a bundle

Check the generated files before you package an application. The check works offline
and changes nothing:

```sh
cargo run --locked -p cellule --bin cellule -- rpc check \
  --descriptor .cellule/rpc/counter/contracts.binpb \
  --inventory .cellule/rpc/counter/rpc.json
```

It fails when `rpc.json` was edited or belongs to another contract. Add
`--catalog FILE` to check an exported registration table as well.

## Keep contracts compatible

Callers and providers must hold the same digest, which covers the whole bundle.

- Comments and formatting do not change the digest. Every other edit does.
- File names count, so keep the same `-I` directory.
- Limits are separate. Pass your own `rpc::Limits` to `Contract::from_descriptor`, and
  use one set of limits for each digest.

[Change a contract](../../docs/design/typed-rpc.md#change-a-contract) explains how to
roll out a new version.

## Errors

| Message | Fix |
| --- | --- |
| `RPC contracts require proto3` | Declare `syntax = "proto3"` |
| `invalid or oversized RPC package` | Declare a package |
| `missing RPC descriptor import` | Pass `--include_imports` to `protoc` |
| `RPC type requires a visible descriptor import` | Import the file that defines the type |
| `streaming RPC methods are unsupported` | Declare unary methods |
| `RPC Any messages are unsupported` | Use a concrete message. Groups, extensions and `jstype` are refused too. |
| `generated Rust method collision`, or Python, JavaScript | Rename the method. `GetCount` collides with `get_count`, and names such as `Bind` and `Then` are reserved. |
| `reserved Python RPC method name` | Rename a method that is a language keyword |
| `generated service identifier collision` | Rename a message such as `CounterClient` |
| `descriptor filename cannot be imported statically by Python` | Start each part of the path with a letter, use only letters, digits, `-` and `_`, and avoid Python keywords |
| `install the pinned JavaScript tools` | Run the `npm ci` step |

An invalid contract stops the tool before it writes a file. File and message names
that only Python refuses are checked later, so that run can leave partial output.

## Test a change

```sh
cargo test --locked -p cellule-rpc-codegen
cargo test --locked -p cellule --test native_rpc_check
```
