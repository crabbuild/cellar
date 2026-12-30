<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# ADR 001: Compile application factories into native executables

Status: Accepted · Recorded 2026-10-12 · [Guide](../12-packaging-deployment.md) · [Code](../../crates/cellule/sdk.rs)

## Context

A node runs application code beside the cell's SQLite file, its ownership and its
durability proof. That code must be the same on every node, verified before it runs, and
free to use the SDK without a second runtime in between.

## Decision

- An application implements the contracts in `cellule::sdk`. Its factories compile into a
  native executable, which is also the node.
- A package declares the digest of that executable. A node refuses to start on a
  deployment that does not declare it.
- The `cellule` command builds and publishes packages. It cannot serve an application that
  is not compiled into an executable.
- Native builds contain no JavaScript engine, even with every feature of the host enabled.
- JavaScript source and WebAssembly modules are not application formats.

## Consequences

- Teams need a Rust build, one executable for each target, locked dependencies and a
  verified package.
- New code needs a new executable, and a rollout.
- Other languages use an optional adapter that keeps this format, or a container with its
  own process and storage.
- Untrusted code needs a separate isolation decision. A loader or a resource limit is not
  a sandbox.
- CI checks the [dependency graph](../../tools/check_native_dependencies.py), so an engine
  cannot arrive through a library.

## Amendments

| Date | Change |
| --- | --- |
| 2026-10-19 | [ADR 004](004-embedded-python.md) adds an optional adapter for trusted CPython |
| 2026-10-22 | [ADR 005](005-embedded-javascript.md) adds an optional adapter for trusted JavaScript, which a project enables with `"javascript": true` |

Both adapters compile into the same kind of executable. The host and the decision core
stay free of JavaScript engines.

## Alternatives

| Alternative | Why it does not fit |
| --- | --- |
| Load source code at run time | Every node would carry an engine beside ownership and storage, and would run code that no build had checked |
| Load Rust libraries dynamically | Rust has no stable binary interface between separately compiled libraries |
