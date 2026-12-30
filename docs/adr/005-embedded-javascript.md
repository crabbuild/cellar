<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# ADR 005: Run JavaScript above the native SDK

Status: Accepted · Recorded 2026-10-22 · [Design](../design/language-runtimes.md) · [Guide](../../crates/cellule-javascript/README.md) · [Code](../../crates/cellule-javascript/lib.rs)

This record extends [ADR 001](001-native-applications.md), which keeps JavaScript
engines out of the native host.

## Context

Teams want to write business logic in TypeScript and reuse npm packages. Cells
depend on native ownership, SQLite transactions and durability proof, which a
JavaScript event loop cannot provide. npm code also comes in two kinds:

| Code | What it needs |
| --- | --- |
| Business logic and pure libraries | ECMAScript and the Cellule SDK |
| Vendor SDKs, agents and native addons | Node APIs, timers, sockets and a module loader |

## Decision

```mermaid
flowchart LR
    code["TypeScript or JavaScript"] --> q{"Needs Node APIs?"}
    q -->|No| v8["Bundle into the executable and run in V8"]
    q -->|Yes| node["Ship the modules and run in a Node child process"]
    v8 --> inv["Original Rust invocation"]
    node --> inv
```

- Keep both runtimes in the optional `cellule-javascript` crate, behind features
  that are off by default. A project that embeds an engine must also set
  `"javascript": true`.
- Embed V8 directly for code that fits in one bundle.
- Run a real Node.js process for code that needs Node. Rust starts it,
  authenticates it, watches its event loop and ends it with the host.
- Execute every SDK call in the Rust invocation that admitted the event, through
  the operation layer that Python also uses.
- Check and compile TypeScript at build time. A node never loads JavaScript that
  the deployment did not verify.

## Consequences

- The native host, the decision core and Python applications build without a
  JavaScript engine.
- Cellule maintains its own SDK facade, bundle format, limits and promise loop. V8
  handlers have no Node or browser APIs.
- Both runtimes run trusted code. A blocked handler stops the whole application,
  which then needs a supervised restart.
- Cellule never replays an interrupted handler, because its effects are unknown.
- A Node application ships more files: the Node executable, modules and
  dependencies.
- On a cell group, V8 and Node have different voting identities. Moving a class
  from one to the other needs a new namespace.

## Alternatives

| Alternative | Why it was not chosen |
| --- | --- |
| `deno_core` | Its long-term maintenance was uncertain. |
| QuickJS or Boa | Each needs its own compatibility, performance and maintenance assessment. |
| Node embedded as a library | Its embedding API changes between major versions, and a crash would end the host. |
| A Rust addon inside a Node-owned process | Node would own startup, signals and shutdown, which the host must control. |
| JavaScript compiled to WebAssembly | It adds tooling without a benefit for trusted code. |
