<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Python runtime internals

How Cellule embeds CPython, for contributors who change the interpreter bridge. To
write or run an application, read the [crate guide](../README.md).

Rust threads never run Python, and the event loop never executes SDK work. The two
sides exchange owned strings and bytes through bounded channels:

```mermaid
sequenceDiagram
    participant I as Rust invocation
    participant P as Event loop pump
    participant H as Python handler
    participant S as Native SDK
    Note over I: Take a permit, or refuse with 503
    I->>P: Queue the event, then wake the loop
    P->>H: Start a task with a new ctx
    H->>I: ctx.storage.apply submits one operation
    I->>S: Execute with the original Context
    S-->>I: Result or typed failure
    I->>P: Queue the reply, then wake the loop
    P->>H: Resolve the awaited future
    H-->>I: Response
    Note over H: The bridge expires, so ctx is refused
    Note over I: Validate the output, then pass the output gate
```

The wakeup is one byte on a Unix socket that asyncio already watches. A producer
never waits for the GIL.

## Keep these invariants

| Invariant | Reason |
| --- | --- |
| Poll an SDK future only in the invocation that admitted it | Only that invocation holds the epoch, the deadline and the proof obligations |
| Start operations in the order received, with one mutation at a time | A handler cannot race its own writes |
| Check the loop, the invocation and its authority on every submission | A saved `ctx`, or one from another handler, must fail |
| Revoke the bridge before cancelling tasks or cleaning up | Late Python code then has no authority |
| Reserve bytes and a mailbox slot before copying | A refused call costs no memory |
| Queue work before waking the loop, and clear flags before scanning | An event that arrives in between is seen on the next pass |
| Yield from the pump after a bounded batch | New requests cannot starve replies, timers and cancellation |
| Hold no Rust mutex while allocating Python objects | Free-threaded garbage collection can pause every attached thread |
| Detach from the interpreter before joining a Rust thread | That thread may need the interpreter to finish |
| Let a resident cell object keep only its owner token | An idle cell must not retain finished invocations |
| Send fixed failure text across the bridge | Exception messages can hold request data and credentials |
| Treat an undeliverable result as `unknown` | The write behind it may have committed |
| Initialize CPython once, and never finalize it | Extension modules may not survive a second start |

## Start and stop

```text
Main thread                                   Host thread
─────────────────────────────────────────     ───────────────────────────
verify the packaged files
initialize CPython, with C stderr muted
load cellule.py, then import app.py
check every registered class and handler
start the host thread ─────────────────────▶  start the node
run the event loop    ◀──── invocations ────  serve requests
                                              on a signal, drain the node
see that the host is done ◀─────────────────  return
cancel tasks, close generators and executor
join the host thread, then build the Report
```

A failure in Python takes the other path: admission closes, `Stop::cancelled`
resolves, and the host drains before the join. `PythonRuntime::run` returns a
[`Report`](mod.rs) only if every task, object, thread, operation and node finished.
Otherwise it returns `Incomplete`, with the same counters and the host's error.

Initialization redirects the process's stderr for a moment. Start logging threads
inside the host closure, not before `run`.

## Find the code

| Concern | Source |
| --- | --- |
| Bootstrap, options, shutdown and report | [mod.rs](mod.rs) |
| Submit, complete and expire one invocation | [bridge.rs](bridge.rs) |
| Authority and caller checks | [lifetime.rs](lifetime.rs), [scope.rs](scope.rs), [identity.rs](identity.rs) |
| Wake the loop from a Rust thread | [wakeup.rs](wakeup.rs) |
| Byte reservations | [budget.rs](budget.rs) |
| Typed RPC deadlines and cancellation | [rpc_budget.rs](rpc_budget.rs), [rpc_calls.rs](rpc_calls.rs) |
| Isolated CPython configuration, signals and stderr | [initialization.rs](initialization.rs), [initialization_output.rs](initialization_output.rs) |
| Packaged files and Python's environment variables | [inventory.rs](inventory.rs), [environment.rs](environment.rs) |
| Timings, snapshots and memory samples | [telemetry.rs](telemetry.rs), [snapshot.rs](snapshot.rs), [memory.rs](memory.rs) |
| Registrations, and the native `Application` and `Cell` | [application.rs](../application.rs) |
| Event loop pump and handler dispatch | [runner.py](../python/runner.py) |
| Public Python API | [cellule.py](../python/cellule.py) |
| Operations and failure codes for every language | [cellule-guest](../../cellule-guest/README.md) |

## Observe a running host

| Read | It shows | Take care |
| --- | --- | --- |
| `PythonApplication::bridge_report` | Queued bytes, operations and handoff times | Each counter is sampled alone. They balance only when the host is idle. |
| `PythonApplication::interpreter_snapshot` | Loop delay, tasks, cell objects and CPU time | It never waits for Python. A blocked loop stops updating it, so check `age_ns`. |
| `Report`, or the one inside `Incomplete` | What was left at shutdown | Balanced counters do not prove that an abandoned write rolled back |
| `Options::trace_allocations` | Python heap use | It slows the interpreter and misses native allocators |

Byte budgets cover the bridge, not the Python heap. Limit the process with the
operating system.

## Run the tests

The typed RPC suites import Protobuf from a separate environment:

```sh
export PYO3_PYTHON="$(command -v python3.14)"
"$PYO3_PYTHON" -m venv .cellule/rpc/python
.cellule/rpc/python/bin/python -m pip install protobuf==7.34.2
export CELLULE_RPC_PYTHON_SITE="$(.cellule/rpc/python/bin/python -c \
  'import site; print(site.getsitepackages()[0])')"

"$PYO3_PYTHON" tools/python/test_runner.py
cargo test --locked -p cellule-python --features embed -- --test-threads=1
```

To repeat one race many times, call the bridge suite with a mode and a number of
iterations:

```sh
cargo test --locked -p cellule-python --features embed --test bridge -- \
  --runtime-first-write 100
```

Run the suites with `python3.14`, then again with `python3.14t`. Each needs its own
build, and only the second runs Python threads in parallel. Measure a change with
the [Python harnesses](../../../tools/python/README.md).
