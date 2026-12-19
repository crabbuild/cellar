<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Embedded Python applications on Cellar

`cellar-python` runs Python handlers inside a native Rust Cellar host. Python
owns business logic; Rust owns routing, cell storage, transactions, and durability.
The adapter implements the native `Application` and `Cell` contracts through
PyO3 and **CPython 3.14 or free-threaded CPython 3.14t**.

Enable the optional `embed` feature. The default features do not build or link
Python. Embedded mode uses one interpreter and one asyncio loop on the process
main thread; it needs no Python subprocess or container.

```text
One native Cellar process
+-------------------------------------------------------------------+
| Process main thread                 Joined Rust host thread       |
|                                                                   |
| CPython + asyncio                   Native Host / Node            |
|        |                                     |                    |
| Python handlers <--- invocation --- Original SDK context          |
|        |                                     |                    |
| await ctx.storage.apply(...) -- SDK call ---> cellar-guest        |
|        ^                                     |                    |
|        +----------- result ----------------- Rust storage / I/O   |
+-------------------------------------------------------------------+
              Python values cross the bridge; SDK handles do not.
```

## Choose a starting point

| Goal | Guide |
| --- | --- |
| Run a counter with Pydantic, NumPy, alarms, and bindings | [Runnable Python example](https://github.com/crabbuild/cellar/blob/v0.2.4/examples/python/README.md) |
| Serve a framework application | [FastAPI order service](https://github.com/crabbuild/cellar/blob/v0.2.4/examples/python-fastapi/README.md), using an example-only buffered ASGI transport |
| Persist model/tool steps and resume after restart | [PydanticAI agent](https://github.com/crabbuild/cellar/blob/v0.2.4/examples/python-agent/README.md) |
| Call named business methods across Rust, Python, JS and TS | [Typed RPC fixtures and all-backend harness](https://github.com/crabbuild/cellar/blob/v0.2.4/tools/rpc/README.md), with qualification [status](https://github.com/crabbuild/cellar/blob/v0.2.4/docs/design/named-typed-rpc/implementation-status.md) |
| Deliver a verified runtime and dependencies | [Environment build/install workflow](https://github.com/crabbuild/cellar/blob/v0.2.4/tools/python/README.md) |
| Measure latency, throughput, memory, and recovery | [Baseline harness](https://github.com/crabbuild/cellar/blob/v0.2.4/tools/python/baseline.md) |
| Work on scheduling, cleanup, or telemetry | [Runtime internals and diagnostics](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-python/runtime/README.md) |

The adapter exposes bounded buffered HTTP, streaming HTTP/SSE, and native
WebSocket upgrades/events. See [streaming and WebSockets](https://github.com/crabbuild/cellar/blob/v0.2.4/docs/27-streaming-and-websockets.md).
General ASGI lifespan, workflows, outbox, stream bindings, binary SQL parameters,
and application-authored `wait_until` are outside its current SDK contract.

## Dynamic named sandboxes

`ctx.sandboxes` allocates independently routed execution cells owned by the
current business cell. The host registers the dedicated execution class through
`Source::sandbox_executor`; full checkpoints prevent stale calls from targeting a
replacement child. See the [four-language allocation and erasure guide](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-container/allocations.md)
for examples, cleanup after deployment removal, limits and production boundaries.

## Cell-owned Docker and Podman containers

Root cells with a declared container image can use `ctx.container` for lifecycle,
exec, binary files/metadata, port readiness, buffered HTTP, TCP and event-owned
WebSockets. The methods
call the same Rust SDK as native applications, retaining ownership checks,
durability gates, cancellation and byte limits. The host needs a configured
Docker-compatible engine; CPython itself still runs in the native host.

See the [cross-language container guide](https://github.com/crabbuild/cellar/blob/v0.2.4/docs/09-integrations.md#apis-in-each-language)
for configuration, Python examples, interactive exec, lifetime rules and the
comparison with celld. `ContainerExecOutput.stdout` and `.stderr` are bytes;
`ContainerWebSocket.receive()` returns typed-by-tag dictionaries with binary
`data` as bytes. Reacquire container facades for every invocation.

`read_file` / `write_file` preserve binary content; `stat_file` returns frozen
`ContainerFileMetadata` and `list_files` returns a tuple. See the
[file guide](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-container/files.md) for path rules, bounds and the
container filesystem's durability limits.

## Write a Python application

Use `async def` for handlers and synchronous, zero-argument cell constructors.
Define application handlers and named cell classes at module scope. Rust looks
up each registered class by its module attribute name, such as `Counter`.

| Handler | Python signature | Rust registration |
| --- | --- | --- |
| Application HTTP | `async def fetch(request, ctx)` | `Source::events([EventKind::Fetch])` |
| Cell HTTP | `async def fetch(self, request, ctx)` | `Source::cell("Counter")` |
| Cell alarm | `async def alarm(self, scheduled_ms, ctx)` | Include `EventKind::Alarm` in `Source::cell_events` |
| Queue delivery | `async def queue(batch, ctx)` | Include `EventKind::Queue` in `Source::events` |
| Scheduled work | `async def scheduled(event, ctx)` | Include `EventKind::Scheduled` in `Source::events` |

Startup validates handlers and constructors before admitting work. Deployment
validation also rejects undeclared classes, queue consumers without a queue
handler, and cron schedules without a scheduled handler.

### A small durable counter

This complete `app.py` routes every request to the cell named `alice`. `GET`
reads its count; `POST` adds one. Configure the `COUNTERS` namespace binding to
point to the `Counter` class.

```python
from cellar import Conflict, Request, Response


class Counter:
    async def fetch(self, request, ctx):
        if request.method not in ("GET", "POST"):
            return Response.json({"error": "Use GET or POST"}, status=405)

        storage = ctx.storage
        snapshot = await storage.read_json("count")
        count = snapshot.value if snapshot.present else 0
        if type(count) is not int or not 0 <= count <= (1 << 63) - 1:
            raise ValueError("Invalid stored counter")

        if request.method == "POST":
            if count == (1 << 63) - 1:
                return Response.json({"error": "Counter limit reached"}, status=409)
            try:
                await storage.apply(
                    checks={"count": snapshot},
                    puts={"count": count + 1},
                )
            except Conflict:
                return Response.json({"error": "Counter changed; read again"}, status=409)

            await storage.sync()
            count += 1

        return Response.json({"count": count})


async def fetch(request, ctx):
    counter = ctx.namespace("COUNTERS").get_by_name("alice")
    return await counter.fetch(Request("http://counter/", method=request.method))
```

The application handles a proven conflict but does not retry unknown outcomes.
The [full example](https://github.com/crabbuild/cellar/blob/v0.2.4/examples/python/README.md) adds input validation,
idempotency receipts, multiple cell names, and alarm deduplication.

```text
read_json("count") --> Snapshot(present=True, value=7)
                                  |
                       Python computes next value
                                  |
                    apply(checks=7, puts=8)
                                  |
                       One Rust transaction
                         /              \
                    still 7?          changed?
                       |                 |
                   write 8          Conflict: no batch writes
                       |
                  await sync()
                       |
                  return count=8
```

A read/compute/write sequence is not automatically atomic. Pass snapshots into
`apply(checks=...)` to detect intervening writes. `apply` can combine JSON changes
and an alarm change in one transaction; separate SQL calls remain separate
operations. SQLite transaction callbacks never execute Python.

## Bootstrap and execution

Call `PythonRuntime::run` **once, on the process main thread, outside Tokio**.
Its unsafe contract requires exclusive CPython initialization before any other
Python API user or initializer. Already-initialized interpreters and off-main
startup are refused. Reinitialization, subinterpreters, and multiple Python
application generations in one process are unsupported.

```text
main thread                         joined host thread
     |
validate options, source, inventory
initialize CPython once
load SDK + app; validate handlers
     |
     +----------------------------> start Host / Node
run managed asyncio loop                 |
     |                              serve native invocations
     |                                   |
     +---- stop signal -----------------> stop admission + drain + join
     |                                   |
     |<---------------------------- record every native node outcome
cancel/join managed Python work
close async generators + executor
     |
return Report or error with Incomplete report
```

### Rust entry point

The following is an executable template: place `app.py` beside it and enable
`cellar-python`'s `embed` feature. It expects a fleet deployment named
`python-counter`, version `v1`, with the `Counter` class and `COUNTERS` binding.
For a complete configured project, use [examples/python/main.rs](https://github.com/crabbuild/cellar/blob/v0.2.4/examples/python/main.rs).

```rust,ignore
use anyhow::{ensure, Result};
use cellar::sdk::Host;
use cellar_python::{EventKind, Options, PythonRuntime, Source};

fn main() -> Result<()> {
    let source = Source::new(include_str!("app.py"), "app.py")
        .events([EventKind::Fetch])
        .cell("Counter");

    // SAFETY: main exclusively initializes CPython before any Python API use
    // or concurrent initialization. Host/logging workers start in the closure.
    let report = unsafe {
        PythonRuntime::run(Options::default(), source, |application, stop| {
            let monitor = stop.clone();
            Host::fleet()
                .register("python-counter", "v1", move || Ok(application.clone()))?
                .run_until_observed(stop.cancelled(), move |outcome| {
                    monitor.record_node(outcome)
                })
        })
    }?;
    ensure!(report.complete(), "Python host did not drain completely");
    Ok(())
}
```

| Bootstrap requirement | Why it matters |
| --- | --- |
| Observe `stop.cancelled()` | Runtime failure must stop host admission and trigger native drain. |
| Use `Host::run_until_observed` | `Host::run()` owns process exit and can skip Python teardown. |
| Call `Stop::record_node` for every owned node | The final report must retain each real native drain outcome. |
| Join host and cooperative Python work | Process exit alone is not proof of a clean drain. |
| Inspect `Incomplete` on failure | A cleanup error can carry the combined native/Python report. |

The executable embeds both application source and the SDK facade. Source or
runtime changes require a rebuild and process replacement; there is no Python
code-generation hot reload. For a verified package, the host must also register
its compiled inventory identity, as the full example does.

## Python API

Import `Request`, `Response`, `Snapshot`, `MISSING`, and SDK error classes from
`cellar`. Request and response bodies are bytes. `await request.json()` and
`await request.text()` decode buffered input; `Response.json(value)` builds a
JSON response.

### Storage and cell calls

| API | Behavior |
| --- | --- |
| `await ctx.storage.read_json(key)` | Return a presence-aware `Snapshot`. |
| `await ctx.storage.get_json(key, default=None)` | Return the stored value or the supplied missing-key default. |
| `await ctx.storage.read_json_many(keys)` | Read bounded snapshots in one host call. |
| `ctx.initial_storage` | Access snapshots declared for capture before this cell event. |
| `await ctx.storage.apply(checks=..., puts=..., deletes=...)` | Apply one checked atomic batch; also accepts alarm changes. |
| `await ctx.storage.put_json(key, value)` / `delete(key)` | Apply an unconditional mutation. |
| `await ctx.storage.sql(sql, params=())` | Run cell-local SQL; return columns, rows, and write count. |
| `await ctx.storage.sync()` | Await the native storage durability barrier. |
| `await ctx.storage.set_alarm(ms)` / `get_alarm()` / `delete_alarm()` | Manage the durable cell alarm. |
| `await ctx.namespace(binding).get_by_name(name).fetch(request)` | Route a buffered request through the native host. |

`MISSING` is `Snapshot(False)`. It differs from `Snapshot(True, None)`, which
represents a stored JSON null. Bind `storage = ctx.storage` when reusing a handle
within one invocation: each property access creates a lightweight handle.

### Per-cell filesystem

The native bootstrap enables `Source::filesystem(class, Policy::default())`
after registering a cell class. Its invocations use `ctx.fs`. Files live in that
cell's SQLite state and follow its authority, transactions and proof path.
The [filesystem guide](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar/application/filesystem/README.md) documents
POSIX-compatible operations, finite limits and remaining release qualification.
Use `Policy { read_only: true, ..Policy::default() }` in the native bootstrap
for reader classes. `(await ctx.fs.capabilities())["read_only"]` reports the
policy; filesystem mutations raise SDKError with errno EROFS while local
business-state updates remain available.

```python
async with await ctx.fs.open("/notes.txt", access="read_write", create=True) as file:
    await file.pwrite(b"hello", 0)
    content = await file.pread(5, 0)
    await file.fsync()
```

The context manager closes the descriptor; it supplies no implicit durability
barrier. Descriptors expire with their invocation. Python `bytes` preserve
binary filenames; integer offsets/versions are checked native-width values.
Compose file changes and receipts through `ctx.storage.apply`'s
`filesystem_checks` and `filesystem_mutations` arguments. Separate awaits are
separate operations; Python built-in `open` still addresses process files.

`asyncio.gather` may combine positional reads, metadata inspection, bounded
whole-file reads, stateless directory pages and `telldir`. These do not advance
descriptor offsets. Await `read`, `readdir`, seek, open/close, writes and proof
barriers sequentially under the existing one-outstanding-mutation rule. A
refusal before dispatch does not settle any earlier operation's outcome.
Sources enabling this capability require `max_value_bytes >= 4096`; capability
transfer/helper/page limits account for the encoded bridge budget.
Looping `read_exact` / `write_all` errors identify the helper and its confirmed
`completed_bytes`, including zero for capability/size preflight failures. They
preserve uncertain outcomes; a failed loop can have a committed write prefix
or an advanced read offset.

Cancellation while a filesystem coroutine is running propagates the original
`asyncio.CancelledError`.
Its `code` is `Cancelled`, `outcome` is `unknown`, `operation` names the outer
filesystem call, and `completed_bytes` counts only confirmed transfers. The
looping helpers retain their confirmed prefix when cancelled during a later
call. Cancellation does not establish rollback of the current native call or
restore a read offset. The parent invocation can still use and close its own
descriptors after cancelling a child task.
Cancelling a task before its coroutine starts cannot run this annotation code.

`cellar_filesystem_tools` is an embedded SDK module with bounded read/stat/list/
write/replace/edit/rename/unlink/search tools:

```python
from cellar_filesystem_tools import FilesystemTools

tools = FilesystemTools(ctx)
saved = await tools.execute("turn-1:tool-1", {
    "operation": "write", "path": "/notes.txt", "content": "hello",
})
```

Use an ID from a saved model decision. `execute` snapshots its arguments before
its first wait, compares the full canonical request on replay, commits file
effects and a bounded receipt together, then awaits proof. Reads replay saved
bytes after later edits. Known no-commit refusals are saved results; unknown
outcomes propagate for later reconciliation. Optional `checks`/`puts` join the
same transaction. The default receipt count is 256, read/write payloads are
32 KiB, directory pages are 128 entries, and searches inspect at most 16 files,
16 directories and 128 KiB of file prefixes.
Receipt admission includes the future storage-read envelope and JSON escaping.
An oversized result can become a recorded refusal. If the request plus refusal
cannot fit a readable receipt, the call rejects before file mutation. Native
transport budgets can therefore refuse input below a configured tool ceiling.

Agent frameworks with their own journal use `await tools.prepare(request)`.
It commits nothing. Save its `result` in the existing receipt and commit all
returned `filesystem_checks`/`filesystem_mutations` with that receipt and the
original journal guards in one `storage.apply`, then sync. Check the saved
receipt before preparation on replay. Bound the complete external journal and
checked batch to fit storage read/request envelopes.
`filesystem_tool_refusal(error)` produces
a receipt value only for a proven no-commit refusal; never repeat a submitted
mutation after an unknown outcome. The [PydanticAI example](https://github.com/crabbuild/cellar/blob/v0.2.4/examples/python-agent/README.md)
demonstrates this deferred-tool path.

### Infrastructure and event controls

| API | Behavior |
| --- | --- |
| `await ctx.kv(binding).get(key)` / `put(key, value)` / `delete(key)` / `list(...)` | JSON KV; put supports TTL/metadata, list supports prefix/limit/cursor. |
| `await ctx.sql(binding).query(sql, params=())` | Query a shared SQL binding and receive its native result envelope. |
| `await ctx.queue(binding).send(body, delay_seconds=None)` | Send a JSON queue message. |
| `await message.ack()` / `retry(delay_seconds=None)` | Settle a message in the current delivery. |
| `await batch.ack_all()` / `retry_all(delay_seconds=None)` | Settle the current batch. |
| `await event.no_retry()` | Decline retry if the current scheduled handler fails. |
| `await ctx.var(name)` / `ctx.now_ms()` | Read a declared variable or execution-domain wall-clock time. |

Bindings must be declared in the native deployment. Queue text bodies become
strings; byte bodies use `{"$bytes": "BASE64"}`; structured bodies must be
JSON-representable. JSON integers must fit signed or unsigned 64 bits. NaN,
infinity, non-string object keys, and nesting deeper than 64 are rejected.

## Shared-group cells

A class can run on a shared-group Raft namespace instead of a Fleet activation.
Register its events, then declare it shared:

```rust
# #[cfg(feature = "embed")]
use cellar_python::{EventKind, SharedCell, Source};

# #[cfg(feature = "embed")]
fn register_counter(app: &str, schema_digest: [u8; 32]) -> anyhow::Result<Source> {
    Source::new(app, "app.py")
        .cell_events("Counter", [EventKind::Fetch, EventKind::Alarm])
        .shared_cell("Counter", SharedCell {
            schema_version: 1,
            schema_digest, // nonzero; change it with the schema
            initializer: "CREATE TABLE visits(id INTEGER PRIMARY KEY);".into(),
        })
}
```

The adapter derives the class's Raft definition from its events, as the
[JavaScript adapter](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-javascript/README.md#shared-group-cells) does,
and binds the Python backend into the class's voting identity. Only the group
leader runs Python for a shared cell; followers apply the committed image. A
source with shared classes declares no Fleet classes or sandbox executors, and
a shared class registers only `Fetch`, `Alarm`, WebSocket events and typed RPC
services. Finite response streams drain into the command receipt within the
result limit and the invocation's original deadline. The durability proof
gates the response head and body. Operations without a shared-group owner
refuse before any effect with `UnsupportedCapability`. These include
containers, sandboxes, polled WebSockets and dials from a class without
`WebSocketOpen`. Accept sockets with `accept(hibernating=True)`.

[Declared initial reads](#read-snapshots-with-fewer-bridge-calls) work on shared
cells too: the adapter captures them in the command's turn on the leader, from
the cell's private image. As on Fleet, use checked writes to detect changes
after the capture. See the
[design](https://github.com/crabbuild/cellar/blob/v0.2.4/docs/design/multi-raft/cell-groups/language-adapters.md).

Shared classes can also open child cells through `ctx.facets`; declare each
child with `Source::shared_facet(parent, child, schema_digest)` after
registering `EventKind::Fetch` or `EventKind::FacetRpc` or both. Add
`EventKind::Alarm` to enable durable alarms. This example uses both call types.

```python
ledger = ctx.facets.get("ledger", {"class": "Ledger", "id": "account"})
response = await ledger.fetch(Request("http://facet/add", method="POST"))
balance = await ledger.rpc("balance")
await ctx.facets.abort("ledger", "reset")  # keeps the child's database
await ctx.facets.delete("ledger")  # deletes the child's subtree
```

Dispatch JSON calls in `async def facet_rpc(self, event, ctx)` using
`event["method"]` and `event["args"]`. To schedule an alarm, implement
`async def alarm(self, scheduled_ms, ctx)` and call
`await ctx.storage.set_alarm(await ctx.now_ms() + 1000)`.

For a parent and child in different languages, register the child's events
and call `Source::export_facet` on the providing source. In the Rust host,
obtain `provider.facet_provider("Ledger")?` from the running application and
pass it to `parent.with_facet("Counter", ledger)?`. Start the voters with the
returned application and keep both runtimes alive. Use `FacetProvider::native`
to supply a Rust child or `FacetProvider::install` on a Rust parent class.

To switch implementations, declare both classes, then call
`await ctx.facets.upgrade("ledger", {"class": "Ledger"}, {"class": "LedgerV2"})`
on the existing child. Include any props on each class. Reopen with the new
class and original id. Upgrades preserve the database, descendants and alarms.
The replacement must support the existing schema and any declared alarms.

The child's database lives inside the parent's replicated image and its writes
commit with the parent's command. The
[JavaScript adapter](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-javascript/README.md#facets) describes the
handle and failure rules, which Python shares; a stale handle raises
`SDKError` with code `FacetAborted`.

## Read snapshots with fewer bridge calls

Choose reads based on when the handler needs the data:

| Method | When data is read | Best fit |
| --- | --- | --- |
| `read_json(key)` | At the awaited SDK call. | Conditional or fresh reads. |
| `read_json_many(keys)` | In one synchronous native operation. | Several keys needed at the same point in a handler. |
| `ctx.initial_storage` | Before Python handler dispatch. | Small fields needed by every invocation of a registered cell event. |

```text
Normal read                         Declared initial read
Rust dispatch -> Python             Rust reads declared keys
                   |                          |
               await read           Rust dispatch + snapshots
                   |                          |
Rust reads <-------+                       Python
     |                                        |
     +-----------> Python               ctx.initial_storage["count"]
```

Register initial reads alongside the cell and event declarations:

```rust,ignore
let source = Source::new(include_str!("app.py"), "app.py")
    .cell("Counter")
    .cell_initial_reads("Counter", EventKind::Fetch, ["count"]);
```

Then a cell handler can use the captured snapshot:

```python
async def increment_from_capture(ctx):
    snapshot = ctx.initial_storage["count"]
    value = snapshot.value if snapshot.present else 0
    await ctx.storage.apply(checks={"count": snapshot}, puts={"count": value + 1})
    await ctx.storage.sync()
```

This helper assumes the application maintains an integer counter within its
chosen range. Captured data is owned; map keys are immutable. Snapshots are
neither reservations nor live caches: they do not refresh after an await or the
handler's own writes. An intervening writer makes a checked update conflict.

| Boundary | Contract |
| --- | --- |
| Capture timing | Runs before handler validation, authentication, or receipt lookup. A capture failure refuses dispatch before Python runs. |
| Capture limits | Declared key count is bounded by `max_batch_operations`; captured values, metadata, and body share `max_value_bytes`. |
| Batched reads | All supplied keys, including duplicates, count toward the batch limit; output has one snapshot per distinct key. |
| Bounded collection | Both paths process one decoded value at a time. Oversized read replies return no partial result. |
| Verified packages | Include matching `handlers.initial_reads`, such as `{"Counter":{"fetch":["count"]}}`, in the descriptor. Startup refuses mismatches. |

## Invocation authority and cell lifetime

```text
Python coroutine                  Original native invocation
       |                                     |
 await SDK operation -- name + values ------>| validate identity / liveness
       |                                     | execute with original Context
       | <-------------- reply ------------- |
       v                                     |
 resume coroutine                            |
       |                                     |
 return / cancel --------------------------> revoke authority
       |
 saved ctx or binding handle -- later call -> refused
```

SDK futures stay inside their original Rust invocation, under its execution
domain, generation, activation, and output-proof checks. Python never receives
a Rust context or SQLite handle.

- SDK operations start in receive order. Known reads may overlap a pending call;
  only one mutation may be outstanding per invocation.
- Arbitrary SQL, sync, and nested fetches count as mutations. Await effects
  sequentially rather than submitting concurrent writes.
- Handles cannot be reused by another invocation or asyncio loop. The native
  sender captures caller-identity accessors at bootstrap and rechecks them;
  rebinding a Python attribute does not replace those checks.
- Returning, cancellation, or activation retirement revokes authority. Queued
  operations abandoned by a returning handler are discarded.
- Background tasks have no durable execution guarantee. They lose SDK authority
  when their invocation ends, even if application code retains the context.

```text
Activation A                  retirement / restart              Activation B
new Counter()                         |                        new Counter()
self fields / caches -----------------X                         fresh fields
ctx.storage --------------------------+-----------------------> durable state
old ctx.identity / handles -----------X                         new invocation
```

`ctx.identity` is an immutable `CellIdentity` with `name`, `class_name`, `scope`,
and `epoch`. Identity fields and object fields belong to the activation; persist
business state in storage. Idle retirement also wakes the loop to release the
object. Removing an object from the registry does not collect aliases retained
by application code.

## Errors, cancellation, and durable retries

Inspect both `SDKError.code` and `SDKError.outcome`. Fixed codes replace backend
exception text before returning to Python; the adapter does not automatically
retry submitted mutations.

| Failure | Outcome | Caller action |
| --- | --- | --- |
| `ValidationError`, `ContextMismatch`, `ContextExpired`, `NotSubmitted`, or a pre-dispatch admission refusal | `not_committed` for the refused operation | Correct the request/context or reconsider admission. |
| `Conflict` | `not_committed` for this batch | Read fresh state before recomputing. |
| `UnsupportedCapability` on a shared-group cell | `not_committed` for the refused operation | The operation has no shared-group owner; see [shared-group cells](#shared-group-cells). |
| `Overloaded` from WebSocket staging on a shared-group cell | `not_committed` for the refused frame | Send less output in this invocation. |
| `Overloaded` from a submitted native call | `unknown` | A callee may have committed before a nested refusal; reconcile. |
| `OwnershipLost` or `Ambiguous` | `unknown` | Do not infer rollback or blindly replay the mutation. |
| `HostError` for an otherwise unclassified known read | `unknown` | No usable result; retry only according to the read's deadline/policy. |
| `asyncio.CancelledError` | Cancellation, not a commit verdict | Propagate cancellation; previously acknowledged writes remain committed. |

Import `ValidationError`, `Overloaded`, `Ambiguous`, `OwnershipLost`,
`Conflict` or `UnsupportedCapability` to catch those specific SDK exceptions. A
failed durability proof can reset the activation; reads during cleanup may be
refused until recovery ends.
Repeating a known read within its original deadline does not justify repeating
an uncertain business mutation.

```text
Business effect commits --> reply is lost / too large / cancelled
                                      |
                                      v
                              outcome is unknown
                                      |
                                      v
                     look up a durable receipt / reconcile
                     before deciding whether to retry
```

### Cancel a typed RPC

Generated async methods support ordinary Python task cancellation, including
`Task.cancel()`, `asyncio.timeout()` and a cancelling `TaskGroup`:

```python
import asyncio
from counter_cellar import CounterClient
from counter_pb2 import IncrementRequest

async def add_once(ctx):
    counter = CounterClient.bind(ctx, "COUNTERS", "alice")
    try:
        async with asyncio.timeout(0.25):
            return await counter.increment(
                IncrementRequest(delta=1, operation_id="order-42"),
                timeout_ms=1000,
            )
    except TimeoutError:
        # The mutation may already have committed. Reconcile the durable
        # receipt for "order-42" before deciding whether to repeat it.
        raise
```

```text
Python task cancellation
          |
          v
original invocation + operation ID
          |
     native AbortSignal ----> local callee / signed peer abort
          |                               |
          |                    revoke pending descendants
          v
native operation settles; mutation/byte permits released
          |
          v
Python receives CancelledError; parent remains usable
```

Cancellation bypasses the SDK operation mailbox and needs no extra mutation
permit. The task waits for the original native acknowledgement before raising
`CancelledError`; repeated cancellation cannot abandon that cleanup. Native
invocation retirement also releases the waiter. A still-pending target can
continue running application code, but its revoked SDK authority refuses late
writes and commits. A completed call may already have committed, and earlier
synced writes survive.
Cancellation never authorizes an automatic retry. Full lifecycle qualification
remains tracked in the
[RPC ledger](https://github.com/crabbuild/cellar/blob/v0.2.4/docs/design/named-typed-rpc/implementation-status.md).

### Bound a typed call, including its codecs

A fixed RPC error category escaping an entered business method is preserved,
with an `unknown` effect outcome. A child refused with
`DeadlineExceeded/not_committed` cannot prove that its parent's earlier writes
rolled back. Exception text and outcome properties are not forwarded as proof.
The [provenance matrix](https://github.com/crabbuild/cellar/blob/v0.2.4/tools/rpc/README.md#failures-after-a-parent-commits)
verifies committed receipts and explicit retries across all four providers.

`timeout_ms` applies from the start of the generated async call, including codec
verification, request encoding, routing, output proof and response decoding:

```text
native budget = min(host policy, parent RPC deadline, requested timeout)
      |
      +--> verify --> encode --> native call --> decode --> result
      |                         same deadline
      +------------- expiration checkpoints ----------------+
```

The host supplies an opaque budget using the original execution-domain clock.
The guest cannot replace it with a timestamp, extend it with a nested timeout,
or reuse it in another invocation. Omitting `timeout_ms` uses the host/parent
cap; zero refuses before encoding. Checkpoints run around synchronous codecs.

| Expiration point | Outcome |
| --- | --- |
| Before native submission, including validation/encoding | `DeadlineExceeded / not_committed` |
| After submission, including response decoding | `DeadlineExceeded / unknown` |

Native admission failures retain their own proven effect outcome.
Invocation retirement can produce `ContextExpired` at either checkpoint.
A timeout during decoding may follow a committed write. Use the business
operation ID to recover its receipt with an explicit retry.

### Alarms, queues, and cron can repeat

| Mechanism | Durable identity and settlement rules |
| --- | --- |
| Alarm | Persist a business occurrence ID with `alarm_at_ms` in one batch. Commit its receipt with the effect. Retry backoff can change `scheduled_ms`; use the stored occurrence ID to deduplicate. |
| Queue | Use business idempotency keys. Ack/retry decisions are persisted when dispatch returns; an ack survives a later handler exception, but a timeout dropping dispatch can redeliver. |
| Conflicting queue decisions | The first conflicting message/batch ack or retry decision wins. Settlement handles remain invocation-scoped. |
| Queue owner recovery | An unknown storage outcome may preserve a lease even before the consumer starts. Redelivery waits for its expiry; recovery does not extend it. Budget for admission, handler, and settlement time in recovery SLOs. |
| Cron | Retries retain the original occurrence timestamp across timeout and recovery. Completed expressions are checkpointed; unfinished work resumes. New deployment/schedule configuration replaces prior pending work. |

## Resource and deployment contract

### Capacity and byte budgets

Defaults are defined by [Options](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-python/runtime/mod.rs). Admission fails immediately
when full; the adapter does not build an unbounded queue.

| Option | Default | What it bounds |
| --- | --- | --- |
| `max_invocations` | 128 | Top-level and nested Python calls together; waiting callers retain slots. |
| `max_pending_operations` | 32 | Each invocation's native operation/completion mailbox. |
| `max_operations` | 1,024 | Total SDK operations per invocation. |
| `max_batch_operations` | 128 | Checks, puts, deletes, and an optional alarm decision; also supplied read-batch keys. |
| `max_tasks` / `max_objects` | 1,024 / 4,096 | Managed asyncio tasks / resident Python objects. |
| `max_body_bytes` | 1 MiB | Buffered HTTP body. |
| `max_value_bytes` | 2 MiB | Entire encoded invocation, batch, SDK result, or response envelope; minimum 128 bytes. |
| `max_bridge_bytes` | 32 MiB | Aggregate retained native bridge charges. |
| `shutdown_timeout` | 5 seconds | Cooperative Python cleanup budget; not a hard Python interrupt. |
| `poll_interval` | 250 ms | Maximum housekeeping wait; ordinary work wakes the loop immediately. |
| `telemetry_interval` | 250 ms | Interpreter observation interval. |

A nested call needs another invocation slot while its parent waits. Size capacity
for fan-out. Full application admission uses native `ApplicationOverloaded`
(HTTP 503); submitted SDK calls preserve `Overloaded/unknown`. Closed-runtime
admission is a lifecycle failure. Native peer-capacity retries stay within the
original routing budget; ownership and output-proof failures take precedence.

Task and resident-object saturation reported through an invocation preserve this
same typed overload contract, including an unknown mutation outcome. They never
retry a handler or evict a live Python object independently of native ownership.
Native residency and the Python object budget are separate limits: the CLI has
no resident-cell ceiling unless `CELLAR_MAX_RESIDENT_CELLS` is configured. Set a
native cap below `Options.max_objects`, leaving room for pending activation and
retirement, when serving more distinct cells than the Python cache can hold.
Library hosts configure `ActorPolicy.max_resident` explicitly. Native eviction
retires the corresponding Python object; later activation reloads durable state.

```text
HTTP value crossing the bridge
+----------------------+--------------------------+
| JSON metadata        | separate immutable bytes |
| body field is ""     | actual HTTP body         |
+----------------------+--------------------------+
                |
                v
 charged size = encoded metadata + base64-equivalent body length
 copied bytes = actual owned metadata/body copies
```

Requests, completions, and nested fetches use this byte path. It avoids allocating
a base64 body while preserving the same encoded-envelope limit. Mutable buffers
are copied to immutable bytes. Reservations cover copying and validation and
are released on refusal, cancellation, or completion.

An oversized request is refused before native dispatch. An oversized reply may
follow a committed effect and retain an unknown outcome. Encoding failures and
completion-capacity refusals fail the invocation without rolling back writes;
even a refused failure envelope does not by itself stop later runtime work.
See [byte accounting and failure boundaries](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-python/runtime/README.md#byte-accounting-and-failure-boundaries)
for mailbox and serialization details.

### Build-time interpreter selection

Select CPython through `PYO3_PYTHON` when building the `embed` feature. Use a
shared libpython, development headers, and matching runtime/stdlib/native wheels.
Follow the [runnable setup](https://github.com/crabbuild/cellar/blob/v0.2.4/examples/python/README.md#install-and-run) for
the complete local environment.

```sh
# From the repository root:
export PYO3_PYTHON="$(command -v python3.14)"
cargo build --locked -p cellar-python --features embed --bin cellar-python-example
```

| Build choice | Requirement |
| --- | --- |
| CPython 3.14 | Build and serve with the selected ABI and library layout. |
| Free-threaded 3.14t | Select `python3.14t`; libpython, stdlib, import roots, and wheels must match `cp314t`. The host cannot switch ABI at runtime. |
| Cross-build | Supply `CELLAR_PYTHON_BUILD_LAYOUT` and the target's matching libpython/PyO3 configuration; target paths must exist at runtime. |
| Native-only build | Skips Python probing and linking. |

The build records interpreter home, executable, stdlib roots, and SOABI through
isolated `-I -S -B` startup. It rejects a different minor version, non-CPython ABI,
mismatched threading layout, or non-shared libpython. This layout capture alone
is not a verified deployment inventory.

Free-threaded Python still dispatches handlers and SDK calls on the managed
asyncio loop. Worker threads may compute in parallel, but cannot borrow SDK
authority, even with inherited contextvars. An incompatible extension can cause
CPython to enable the GIL. The example health endpoint distinguishes build ABI
(`free_threaded`) from actual runtime state (`gil_enabled`).

A cross-build layout has this shape:

```json
{
  "home": "/opt/cellar/python",
  "executable": "/opt/cellar/python/bin/python3.14",
  "paths": [
    "/opt/cellar/python/lib/python3.14",
    "/opt/cellar/python/lib/python3.14/lib-dynload"
  ],
  "soabi": "cpython-314-x86_64-linux-gnu",
  "version": [3, 14],
  "implementation": "cpython",
  "gil_disabled": false
}
```

For 3.14t, set `gil_disabled: true` and use the matching `cpython-314t-...` SOABI.
Main-thread ownership checks currently support Linux and macOS.

### Package an immutable Python environment

```text
Pinned CPython + stdlib + installed packages + native prerequisites
                              |
               capture source / descriptor / ABI / hashes
                              |
                    inventory + environment archive
                              |
              cellar build binds inventory into executable
                              |
                     deploy -> install and verify
                              |
          exact immutable Python prefix + new Rust executable
                              |
      verify loaded providers -> import app -> admit native host
```

| Configuration | Purpose |
| --- | --- |
| `Options::interpreter` | Explicit home, executable, stdlib roots, and SOABI; defaults come from the selected build-time interpreter. |
| `Options::module_paths` | Absolute, canonicalized dependency roots; bound package roots become defaults in verified builds. |
| `Source::require_distribution(name, version)` | Refuse startup if an installed distribution is missing or mismatched. |
| `Options::environment` | Explicit initial Python `os.environ`/`os.environb` view; empty by default. Interpreter override keys are rejected. |
| `python_environment` project field | Bind and publish the verified runtime/package archive with the executable. |
| `cellar install --python-root ...` | Restore at the exact immutable prefix; different existing contents are never overwritten. |
| Host runtime inventory identity | Reject generations whose declaration differs before running application factories. |

Startup uses isolated CPython configuration: ambient Python paths, user site,
`.pth`/customize hooks, argv parsing, automatic initialization signal handlers,
and bytecode writes are disabled. Rust retains INT/TERM shutdown ownership.
No compiler, package installer, or dependency inspection tool runs at node startup.

The inventory also binds native dependencies and the qualified OS cohort.
External library hashes and macOS system-cache identities are checked; loaded
providers are verified before initialization and again after imports. OS libraries
remain provisioned by the qualified host. OS/library changes require recapture
and rebuilding. Follow the [environment workflow](https://github.com/crabbuild/cellar/blob/v0.2.4/tools/python/README.md)
for exact capture, deployment, and prerequisite checks.

Python's explicit environment view does not alter the Rust host's initial
configuration. It is not process isolation: Python writes to `os.environ` and
native libraries retain ordinary process effects. Debug formatting redacts
configured environment names and values.

## Shutdown, supervision, and diagnostics

```text
Cooperative Python                    Blocked Python / native extension
        |                                          |
stop signal -> native drain              deadline revokes SDK authority
        |                                          |
cancel tasks, join executor               Python may still be running
        |                                          |
combined native/Python Report            external process watchdog
        |                                terminates / restarts process
check complete(), not just exit status
```

Use async libraries for cooperative I/O. CPU-bound Python, a GIL-holding extension,
or code suppressing cancellation can stall the interpreter. Rust's deadline
revokes SDK authority but cannot forcibly stop that code. The shipped Unix
[`cellar supervise` watchdog](https://github.com/crabbuild/cellar/blob/v0.2.4/tools/python/README.md#process-supervision)
provides bounded startup, liveness, hard termination, and restart; its health
endpoint must execute through Python.

Applications must join their own threads and private executors. Cancelling
`asyncio.to_thread` does not stop its underlying function. Direct library side
effects bypass Cellar durability/idempotency, and native extension crashes can
terminate the whole process. This is trusted native execution.

| Observation | How to interpret it |
| --- | --- |
| `Report::complete()` | Requires zero native admissions, settled managed work/reservations/operations, complete object retirement, no failures, and complete recorded native outcomes. |
| `Incomplete.report` | Retains the combined report when cleanup or host execution fails. |
| `PythonApplication::bridge_report()` | Independently sampled native admission, byte and operation counters; conservation checks apply after quiescence. |
| `PythonApplication::interpreter_snapshot()` | GIL-free, non-waiting observation; check `generation` and `age_ns`. `None` can mean no sample or a busy publisher. |
| `Report::interpreter` | Interpreter-thread CPU, handler/loop timing, allocated blocks, and process peak RSS; not per-cell cost attribution. |
| `Report::memory` | Before/after process and allocator samples; unavailable values are `None`. CPython remains initialized. |
| `Options::trace_allocations` | Optional CPython tracing, off by default; adds overhead and excludes some native allocators. |

The example emits the combined report with `CELLAR_SHUTDOWN_REPORT_JSON=1`.
Task-cleanup exceptions, unraisable exceptions, and unhandled Python-thread
exceptions make the report incomplete even if no tasks remain. Managed diagnostics
use fixed failure stages instead of exception values and traceback paths.
Application logging and pre-main OS loader output remain process output.

See [runtime internals and diagnostics](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-python/runtime/README.md) for exact timing scopes,
copy accounting, startup stderr handling, and cleanup invariants. A report covers
runtime-owned work and explicitly recorded nodes; it does not certify arbitrary
native threads or the process-wide heap.

## Validate changes and find the code

Use the repository Rust toolchain, selected CPython, and the shared build rules in
[AGENTS.md](https://github.com/crabbuild/cellar/blob/v0.2.4/AGENTS.md#build-and-validation). After preparing the example's
dependencies, the focused checks are:

```sh
cargo test --locked -p cellar-python --features embed -- --test-threads=1
"$PYO3_PYTHON" tools/python/test_runner.py
python3 tools/docs/check.py
```

### Diagnose intermittent contract failures

Run these focused modes with the same interpreter environment as the SDK test:

```sh
# Fresh hosts, shared interpreter, original context-isolation assertions.
RUST_LOG=warn,timing=debug cargo test --locked -p cellar-python --features embed \
  --test bridge -- --runtime-context-isolation 100

# Fresh SQLite fleets; exactly one mutation and one readback per fleet.
RUST_LOG=warn,timing=debug cargo test --locked -p cellar-python --features embed \
  --test bridge -- --runtime-first-write 100

# The full contract, including routing, handoff and recovery.
RUST_LOG=warn,timing=debug cargo test --locked -p cellar-python --features embed \
  --test bridge -- --runtime-contract
```

The probes retain the existing **250 ms handler** and **1,000 ms lease** budgets.
They never retry a failed mutation. Repeat the executable in separate processes
when testing cold interpreter initialization; an iteration within one process
only recreates the hosts/fleet. Omitting `RUST_LOG` disables tracing.

```text
held request ─────────────────────────────── result or timeout
other host   ready → steal → direct → rebound → release
                  each stage retains elapsed time and error body

failure → join hosts/interpreter → retain synthetic state + diagnostic-tail.log
```

Context failures report both concurrent branches, before/after interpreter
snapshots and joined host outcomes. An interpreter snapshot's age distinguishes
recent interpreter progress from an unobserved stall; it does not identify a
unique cause. HTTP failure bodies are capped at 4 KiB. Optional logs use a memory
tail of 2,048 records, at most 8 KiB each, written after failure rather than to a
potentially blocked stderr sink during execution. Old records are discarded;
this tail is diagnostic evidence, not a complete qualification transcript.
The error names the retained directory. Successful probes remove their state.

`--runtime-context-isolation-failure` checks the diagnostics with a deliberate
control-request 500 followed by the held request's real budget expiration. It
runs in the normal bridge suite and requires complete joined cleanup. Passing
repeated probes does not explain or close an earlier intermittent failure.

| Source | Responsibility |
| --- | --- |
| [application.rs](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-python/application.rs) | Source declarations, native application/cell proxies, original-invocation execution. |
| [python/cellar.py](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-python/python/cellar.py) | Typed Python facade, contexts, values, storage, bindings, errors. |
| [python/runner.py](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-python/python/runner.py) | Managed asyncio loop, handlers, tasks, object retirement, shutdown. |
| [runtime/mod.rs](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-python/runtime/mod.rs) | Bootstrap, options, joined host supervision, report types. |
| [runtime/bridge.rs](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-python/runtime/bridge.rs) | Native sender, invocation checks, operation admission. |
| [read_batch.rs](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-python/read_batch.rs) | Bounded multi-key replies and pre-dispatch snapshot capture. |
| [cellar-guest](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-guest/README.md) | Shared native operations, HTTP limits, checked batches, failure provenance. |
| [runtime guide](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-python/runtime/README.md) | Internal scheduling, initialization, accounting, and observability map. |

Use the [baseline harness](https://github.com/crabbuild/cellar/blob/v0.2.4/tools/python/baseline.md) for performance and the
[fleet fixture](https://github.com/crabbuild/cellar/blob/v0.2.4/tools/python/fleet.md) for deployment/recovery qualification.
[Plan 007](https://github.com/crabbuild/cellar/blob/v0.2.4/docs/design/007-embedded-python-pyo3.md#implementation-milestones-and-acceptance-gates)
tracks the remaining acceptance gates; local checks do not establish production
fleet qualification.

A Rust host can select another container or sandbox backend with
`Source::container_provider(Arc<dyn Provider>)`; see
[`cellar-container`](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-container/README.md) for the provider contract.
The default provider preserves the native Docker/Podman behavior.
