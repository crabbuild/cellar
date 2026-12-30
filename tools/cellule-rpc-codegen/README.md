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
