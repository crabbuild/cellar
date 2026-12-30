<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# ADR 004: Embed trusted Python above the native SDK

Status: Accepted · Recorded 2026-10-20 · [Design](../design/language-runtimes.md) · [Guide](../../crates/cellule-python/README.md) · [Code](../../crates/cellule-python/runtime/mod.rs)

## Context

[ADR 001](001-native-applications.md) compiles every application into a native
executable. Teams also want CPython libraries, including native extensions, next to
their cell data. Python cannot own that data:

- A coroutine, an object or an extension's memory cannot be saved, so a crash loses it.
- An asyncio loop does not know the ownership epoch, the deadline or the durability
  proof behind the request that it serves.
- Nothing can safely stop a native extension that never returns.

## Decision

```mermaid
flowchart LR
    event["Event"] --> inv["Rust invocation: epoch, deadline, proof"]
    inv -->|"Copied values"| loop["One asyncio loop: app.py"]
    loop -->|"SDK request"| inv
    inv --> sdk["Native SDK and SQLite"]
```

- Run one CPython 3.14 interpreter in the optional `cellule-python` crate, on the main
  thread. Start it before the host, and never restart it.
- Pass copied values between Rust and Python, never handles. The Rust invocation that
  admitted an event executes its SDK calls.
- Group related writes in one checked batch. Python never runs inside a SQLite
  transaction.
- Compile the source and its registrations into the executable, and bind the executable
  to one verified set of runtime and package files.
- Support the default and the free-threaded build of CPython. The build picks one, and
  startup refuses the other.
- Join Python and the host at shutdown, and report both. An external supervisor replaces
  a host whose handler blocks.

## Consequences

- Python cells keep native ownership, recovery and durability. Builds without the
  feature need no Python.
- Python code is trusted. A crash in an extension or a blocked loop stops every cell on
  the node.
- A change to the source, a package or the runtime is a new executable and a new process.
- Each threading build needs its own host, wheels and environment.
- Whatever a library does by itself, such as an HTTP call, is outside Cellule's
  transactions and proof.

## Alternatives

| Alternative | Why it was not chosen |
| --- | --- |
| A separate Python process | It isolates crashes, but every SDK call crosses a process boundary and the host has a second program to supervise. Use a container when you need that isolation. |
| Pyodide, or Python compiled to WebAssembly | It cannot load ordinary native wheels. |
| One interpreter for each cell | Each would load its own libraries, and many native extensions support only one interpreter. |
| SDK futures on the asyncio loop | The loop carries no epoch, deadline or proof obligation. |
| Python callbacks inside a transaction | A slow callback would hold SQLite's write lock, and Rust could not stop it. |
