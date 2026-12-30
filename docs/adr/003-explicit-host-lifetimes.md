<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# ADR 003: Keep host policy explicit and return lifecycle evidence

Status: Accepted · Recorded 2026-10-12 · [Guide](../10-embedding.md) · [Code](../../crates/cellule/node/lifecycle.rs)

## Context

A node can be the whole process, or one part of a larger application. A library that reads
the environment, handles signals or exits the process takes decisions that belong to that
application. "Stopped" is also not one state: a node can drain completely, run out of time,
or lose its authority.

## Decision

![A stop request closes ingress, finishes running events, hands off or keeps the cells, joins the node's own work, and returns an outcome with a report.](../diagrams/shutdown-flow.svg)

- `Node` gets its executors, listeners, transports, identity and policies from the caller.
  `NodeConfig` and its defaults read no environment variables.
- The node closes and joins the work that it owns, then returns a `NodeOutcome`.
- The command line alone reads variables, handles signals and turns an outcome into an exit
  code.
- Both ways to stop finish the running events before they move or keep cells.

## Consequences

- The caller keeps its executors and the data directory until the node returns.
- A stop has a total time budget, and a separate limit for a drain that makes no progress.
  Blocking work can outlast both.
- A forced close does not prove durability. A `Stopped` outcome can hold unfinished phases,
  so read the whole `ShutdownReport`.
- Keep a fence as a typed outcome, with its reason.
- Work that the host starts outside the node stays the host's to supervise.
- A change in this area must test cancellation, and races at startup and during a rollout.

## Alternatives

| Alternative | Why it does not fit |
| --- | --- |
| Read settings from the environment in the library | The inputs would be hidden, and two nodes in one process could not differ |
| Exit the process from the library | The host could not close its own work or record the reason |
| Return only success or failure | Nobody could tell a complete drain from one that was cut short |
