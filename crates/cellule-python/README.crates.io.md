<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# cellule-python

Write Cellule cells in Python. Your async handlers run on a trusted CPython 3.14
interpreter inside the native Rust host, which keeps ownership, SQLite storage and
durability.

[Design](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/design/language-runtimes.md) · [Runnable example](https://github.com/crabbuild/cellule/blob/v0.4.1/examples/python/README.md) · [Packaging and tools](https://github.com/crabbuild/cellule/blob/v0.4.1/tools/python/README.md) · [Internals](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-python/runtime/README.md)

```text
One native process
┌───────────────────────────────────┬───────────────────────────────────┐
│ Main thread                       │ Host threads                      │
│ CPython and one asyncio loop      │ HTTP, routing, SQLite, durability │
├───────────────────────────────────┼───────────────────────────────────┤
│ async def fetch(request, ctx):  ◀─┼── one invocation                  │
│     await ctx.storage.apply(...) ─┼─▶ runs inside that invocation     │
│                                 ◀─┼── result or typed failure         │
│     return Response.json(...)  ───┼─▶ sent once the write is durable  │
└───────────────────────────────────┴───────────────────────────────────┘
```

Status: **Experimental**, on Linux and macOS. Test failover, memory and long runs with
your own workload before you depend on it in production.

## Write an application

`app.py` holds the handlers. The module's `fetch` receives every HTTP request and
picks a cell. `Counter.fetch` runs in that cell, next to its data:

```python
from cellule import Conflict, Request, Response


class Counter:
    async def fetch(self, request, ctx):
        saved = await ctx.storage.read_json("count")
        count = saved.value if saved.present else 0

        if request.method == "POST":
            count += 1
            try:
                await ctx.storage.apply(checks={"count": saved}, puts={"count": count})
            except Conflict:
                return Response.json({"error": "changed, try again"}, status=409)

        return Response.json({"count": count})


async def fetch(request, ctx):
    counter = ctx.namespace("COUNTERS").get_by_name("alice")
    return await counter.fetch(Request("http://counter/", method=request.method))
```

`apply` writes only if `count` still matches the snapshot, because another request
may run while this one awaits. A small Rust program embeds the file and registers
what it exports. Enable the `embed` feature, which is off by default:

```rust,ignore
use cellule::sdk::Host;
use cellule_python::{EventKind, Options, PythonRuntime, Source};

fn main() -> anyhow::Result<()> {
    let source = Source::new(include_str!("app.py"), "app.py")
        .events([EventKind::Fetch])
        .cell("Counter");

    // SAFETY: nothing else in this process has initialized Python.
    let report = unsafe {
        PythonRuntime::run(Options::default(), source, |application, stop| {
            let monitor = stop.clone();
            Host::fleet()
                .register("python-counter", "v1", move || Ok(application.clone()))?
                .run_until_observed(stop.cancelled(), move |outcome| monitor.record_node(outcome))
        })
    }?;
    anyhow::ensure!(report.complete(), "Python host did not drain completely");
    Ok(())
}
```

| Rule for the host | Reason |
| --- | --- |
| Call `PythonRuntime::run` once, on the main thread, outside Tokio | CPython starts once per process |
| Use `run_until_observed`, not `Host::run` | `Host::run` ends the process and can skip Python's cleanup |
| Pass each node's outcome to `record_node` | `report.complete()` then covers the node as well as Python |

The [project file](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/02-quickstart.md#3-see-how-it-works) names the binary
and its cells, and binds `COUNTERS` to `Counter`.

## Run it

The [bindings example](https://github.com/crabbuild/cellule/blob/v0.4.1/examples/bindings/README.md#python) is this
application, ready to run. It needs CPython 3.14 with a shared `libpython`, and no
pip packages:

```sh
export PYO3_PYTHON="$(command -v python3.14)"
cargo run --locked -p cellule --bin cellule -- \
  dev examples/bindings/project-python.json --no-watch
```

```sh
curl -sS -X POST http://127.0.0.1:9876/bindings/COUNTERS/demo
# {"class":"Counter","name":"demo","scope":"Counter:<derived-id>","count":1}
```

The count survives a restart. Without `--no-watch`, `dev` rebuilds and restarts when
a project file changes. Nothing reloads Python code in place.

## Find the right call

| To | Write | Learn more |
| --- | --- | --- |
| Store JSON in this cell | `await ctx.storage.apply(puts={"count": 1})` | [Storage](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/06-storage-transactions.md) |
| Query this cell's SQLite database | `await ctx.storage.sql("SELECT total FROM orders WHERE id = ?", [42])` | [Storage](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/06-storage-transactions.md) |
| Share data between cells | `await ctx.kv("CACHE").put("greeting", "hello", ttl_seconds=3600)`, `await ctx.sql("DB").query("SELECT 1")` | [Python example](https://github.com/crabbuild/cellule/blob/v0.4.1/examples/python/README.md) |
| Wake this cell later | `await ctx.storage.set_alarm(await ctx.now_ms() + 1000)` | [Alarms](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/08-asynchronous-work.md#alarms) |
| Queue a job | `await ctx.queue("JOBS").send({"id": 42})` | [Queues](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/08-asynchronous-work.md#queues) |
| Run on a calendar | `async def scheduled(event, ctx)`, with `crons` in the project file | [Schedules](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/08-asynchronous-work.md#cron-schedules) |
| Run a process in steps | No workflow API. Save each step together with the next alarm. | [Agent example](https://github.com/crabbuild/cellule/blob/v0.4.1/examples/python-agent/README.md) |
| Publish durable events | No Python API. Publish them from Rust. | [Event delivery](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/26-event-delivery.md) |
| Stream a response | `return StreamingResponse.sse(events())` | [Streaming](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/27-streaming-and-websockets.md) |
| Accept a WebSocket | `await socket.accept(hibernating=True)` | [WebSockets](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/27-streaming-and-websockets.md) |
| Call another cell | `await ctx.namespace("COUNTERS").get_by_name("alice").fetch(request)` | [Bindings](https://github.com/crabbuild/cellule/blob/v0.4.1/examples/bindings/README.md) |
| Call a typed method | `await CounterClient.bind(ctx, "COUNTERS", "alice").increment(message)` | [Typed RPC](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/design/typed-rpc.md) |
| Control a container | `await ctx.container.exec_output(["ls", "/data"])` | [Containers](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-container/README.md) |
| Start a named sandbox | `await ctx.sandboxes.start("build-123", "SANDBOXES")` | [Sandboxes](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-container/allocations.md) |
| Read and write files | `await ctx.fs.write_file("/notes.txt", b"hello")` | [Filesystem](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/design/filesystem.md) |

## Python API

[`cellule.py`](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-python/python/cellule.py) defines every name below. A handler must be an
`async def`. A cell class needs a constructor without arguments, at module level.

| Event | Handler | Register it in Rust |
| --- | --- | --- |
| HTTP request | `fetch(request, ctx)` | `.events([EventKind::Fetch])` |
| Queue batch | `queue(batch, ctx)` | `EventKind::Queue` in `.events` |
| Cron occurrence | `scheduled(event, ctx)` | `EventKind::Scheduled` in `.events` |
| Request to a cell | `fetch(self, request, ctx)` | `.cell("Counter")` |
| Cell alarm | `alarm(self, scheduled_ms, ctx)` | `.cell_events("Counter", [EventKind::Fetch, EventKind::Alarm])` |
| Hibernating WebSocket | `websocket_open`, `websocket_message` and `websocket_close`, each `(self, event, ctx)` | `EventKind::WebSocketOpen` and its siblings |
| Typed RPC | The generated methods | `.cell_rpc("Counter", service, contract)?` |

An unregistered handler receives nothing, and a registered handler that is missing
stops startup. Call `.filesystem("Counter", Policy::default())?` to enable `ctx.fs`.

| Object | Members |
| --- | --- |
| `Request` | `url`, `path`, `method`, `headers`, `body`, `await json()`, `await text()` |
| `Response` | `Response(body, status, headers)`, `Response.json(value, status=200)` |
| `StreamingResponse` | `StreamingResponse(chunks, headers=[...])`, `StreamingResponse.sse(events)`, with `sse_event(data, event=..., id=...)` |
| `ctx` | `identity`, `storage`, `fs`, `container`, `sandboxes`, `facets`, `namespace(b)`, `kv(b)`, `sql(b)`, `queue(b)`, `fetch_stream(request)`, `await now_ms()`, `await var(name)` |
| `batch`, `message` | `batch.messages`, `message.body`, `message.attempts`, `await message.ack()`, `await message.retry(delay_seconds=...)` |
| `event` in `scheduled` | `cron`, `scheduled_ms`, `await no_retry()` |

| `ctx.storage` call | Behavior |
| --- | --- |
| `read_json(key)`, `read_json_many(keys)` | Returns snapshots with `present` and `value`, so a missing key differs from a stored `null` |
| `apply(checks, puts, deletes, alarm_at_ms, filesystem_mutations)` | Keyword arguments, one transaction. A stale check raises `Conflict` and changes nothing. |
| `put_json(key, value)`, `delete(key)` | One unconditional write |
| `sql(statement, params)` | Returns `columns`, `rows` and `written`. Each call commits by itself. |
| `set_alarm(ms)`, `get_alarm()`, `delete_alarm()` | One alarm for each cell. A new one replaces it. |
| `sync()` | Waits for the durability proof. Call it before an external effect. A response already waits. |

To save a round trip, declare the keys that a handler always reads with
`.cell_initial_reads("Counter", EventKind::Fetch, ["count"])`, then use
`ctx.initial_storage["count"]`. It never refreshes, so pass it to `checks` before
you write.

### Handle failures

Every `SDKError` has a `code` and an `outcome`. `not_committed` proves that the call
changed nothing, and `unknown` proves nothing. The SDK never repeats a mutation.

| Raised | `outcome` | What to do |
| --- | --- | --- |
| `Conflict` | `not_committed` | Read again and recompute |
| `ValidationError`, `UnsupportedCapability`, `ContextMismatch` | `not_committed` | Fix the call |
| `Overloaded` | Either | Retry only after `not_committed` |
| `OwnershipLost`, `Ambiguous` | `unknown` | The write may exist. Look up your receipt before you repeat it. |
| `asyncio.CancelledError` | Not set | Re-raise it. Writes that committed stay committed. |

Alarms, queue messages and cron events can arrive twice. Save a
[business key with the effect](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/08-asynchronous-work.md#expect-every-job-twice),
and [a receipt for each client command](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/06-storage-transactions.md#make-a-command-safe-to-retry).

## Serve a class from a cell group

A [Raft cell group](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/design/multi-raft/cell-groups.md) can own a class
instead of a single node. Register its events, then declare the schema:

```rust
use cellule_python::{EventKind, SharedCell, Source};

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

- Every class in that `Source` must then be shared.
- A class with WebSocket events needs `websocket_close`, and its sockets must
  hibernate. Use `.shared_cell_sse("Counter")?` and `ctx.open_sse()` to push events.
- `.shared_facet("Counter", "Ledger", digest)?` lets `ctx.facets` open a child with
  its own database, as in the [facets example](https://github.com/crabbuild/cellule/blob/v0.4.1/examples/facets/README.md).
- Operations without a replicated owner raise `UnsupportedCapability`. See
  [primitives on cell groups](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/design/multi-raft/primitives.md).

## Package dependencies

Nothing installs at startup. You ship a fixed Python environment with the
executable, and the host refuses to start if any file differs:

```mermaid
flowchart LR
    files["CPython and wheels"] -->|"capture"| build["cellule build"]
    build --> deploy["cellule deploy"]
    deploy --> install["cellule install"]
    install --> start["Host checks every file"]
```

| To | Use |
| --- | --- |
| Import from a virtual environment during development | `Options::module_paths`, as [the example host](https://github.com/crabbuild/cellule/blob/v0.4.1/examples/python/main.rs) does |
| Refuse any other version of a package | `Source::require_distribution("pydantic", "2.12.3")` |
| Ship CPython and packages with the application | [Package an environment](https://github.com/crabbuild/cellule/blob/v0.4.1/tools/python/README.md#package-an-environment) |
| Refuse a deployment made for another environment | `Host::runtime_inventory`, as in the same host |
| Give Python environment variables | `Options::environment`. Python sees only these. |

A change to your source, a dependency or the server's operating system needs a new
build and a new process. `PYTHONPATH`, `PYTHONHOME` and user site packages are
ignored.

## Concurrency and the GIL

Every cell and request on a node shares one event loop. Another handler can run
whenever yours awaits, and only then.

| Situation | Do this |
| --- | --- |
| Several reads | Combine them with `asyncio.gather` |
| Several writes | Put them in one `apply`, or await each in turn. A write that overlaps another in the same handler raises `Overloaded`. |
| CPU work or a blocking library | Run it with `asyncio.to_thread`. It helps when the library releases the GIL, or on free-threaded Python. |
| An SDK call from another thread | Return the value and call the SDK from the handler. Worker threads are refused. |
| Work after the response | Use an alarm or a queue. `ctx` stops working when the handler returns. |
| Your own tasks and threads | Catch their errors. An uncaught one stops the host. |
| In-memory state | Treat object fields as a cache for one activation |

A blocked loop or a crash in a native extension stops every cell on the node. Run the
host under [`cellule supervise`](https://github.com/crabbuild/cellule/blob/v0.4.1/tools/python/README.md#process-supervision),
which probes Python itself and restarts the process.

Free-threaded `python3.14t` needs its own host build and `cp314t` wheels. An
extension without support turns the GIL back on, so check `sys._is_gil_enabled()`.

## Limits

Set these fields of [`Options`](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-python/runtime/mod.rs), which also lists the defaults:

| Option | It limits | Past the limit |
| --- | --- | --- |
| `max_invocations` | Handlers that run at once. A nested call takes another slot while its caller waits. | HTTP 503 |
| `max_objects` | Cell objects in memory. Keep it above `CELLULE_MAX_RESIDENT_CELLS`. | HTTP 503 |
| `max_body_bytes` | One buffered body, stream chunk or socket frame | The call or response fails |
| `max_value_bytes` | One encoded request, result or batch | The call or response fails |
| `max_batch_operations` | Checks, writes and alarm in one `apply` | `ValidationError` |
| `max_operations` | SDK calls in one invocation | `Overloaded`, before the call starts |

- Python code is trusted. It shares the process, its permissions and its memory with
  the host. Run untrusted code in a [container](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-container/README.md).
- JSON values hold 64-bit integers, finite floats and string keys.
- Workflows, the outbox, event streams, blob bindings, binary SQL parameters and
  `wait_until` have no Python API. ASGI frameworks need an adapter such as the one in
  the [FastAPI example](https://github.com/crabbuild/cellule/blob/v0.4.1/examples/python-fastapi/README.md).

## Troubleshooting

| You see | Cause and fix |
| --- | --- |
| `requires CPython 3.14`, or `requires a shared libpython runtime` | Point `PYO3_PYTHON` at CPython 3.14 built with `--enable-shared` |
| `Python application import failed` | Import `app.py` outside the host to see the error, as shown below |
| `Python cell registration failed`, or `Python handler descriptor validation failed` | A registered class or handler is missing, or a handler is not `async def` |
| `Python deployment names an unregistered cell class` | Register each class in the project file's `cells` with `Source` |
| `Python runtime inventory verification failed` | A packaged file changed. Capture and build again, or install again. |
| `Python distribution version mismatch` | The environment does not hold the version that `require_distribution` names |
| HTTP 500 with `Python handler failed` | Tracebacks never cross into Rust. Log inside the handler, and run `dev` with `--logs`. |
| HTTP 503 | A limit above is full, or the node is stopping |
| The host stops with `runtime_failed=true` | An error escaped a task or thread that your code started |

## Test a change

`cellule.py` uses only the standard library, so you can import your module with plain
Python and test its handlers against a fake `ctx`, as the
[agent tests](https://github.com/crabbuild/cellule/blob/v0.4.1/examples/python-agent/test_app.py) do:

```sh
PYTHONPATH="crates/cellule-python/python:examples/bindings" \
  "$PYO3_PYTHON" -c "import app"
```

To test this crate, run its native build, then the embedded suites. The typed RPC
suites also [need Protobuf](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-python/runtime/README.md#run-the-tests):

```sh
cargo check --locked -p cellule-python --no-default-features --lib
cargo test --locked -p cellule-python --features embed -- --test-threads=1
```
