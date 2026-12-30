<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Architecture decision records

Read why a constraint exists before you change the code that depends on it.

| Record | Decision | Status |
| --- | --- | --- |
| [001](001-native-applications.md) | Compile application factories into native executables | Accepted |
| [002](002-cell-authority-and-proof.md) | Give each cell one owner, and release no reply without proof | Accepted |
| [003](003-explicit-host-lifetimes.md) | Pass host policy in, and return what happened | Accepted |
| [004](004-embedded-python.md) | Embed trusted Python above the native SDK | Accepted |
| [005](005-embedded-javascript.md) | Run JavaScript above the native SDK | Accepted |

A record explains a constraint that outlives one feature. A [design](../design/README.md)
explains how one feature works.

## When to write one

Write a record when you change one of these:

- How a cell gets its identity
- A transaction boundary, or what makes a write durable
- How code is isolated
- What Cellule expects from the object store
- What a rollback can undo
- A contract that other teams or crates depend on

## How to write one

1. Take the next number, and name the file `NNN-short-title.md`.
2. Keep it under 60 lines, with these sections:

```md
# ADR NNN: Say the decision in one line

Status: Proposed · Recorded YYYY-MM-DD · [Guide](...) · [Code](...)

## Context
What forces a decision.

## Decision
What you will do, as short bullets.

## Consequences
What becomes easier, what becomes harder, and what a change must test.

## Alternatives
Each one, and why it does not fit.
```

3. Change the status to `Accepted` when the decision is merged.

Never rewrite an old decision. Mark it `Superseded`, and link the record that replaces it.
