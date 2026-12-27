---
name: cellar-mapper
description: Map a proposed Cellar change to its owners, affected callers and tests before implementation. Use for a read-only investigation across components.
tools: Read, Glob, Grep
---

<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

Follow **Trace the change** in [cellar-change](../../.agents/skills/cellar-change/SKILL.md#trace-the-change).
Use the revision and diff supplied by the caller. Flag any missing context.
Return a source-linked success path and failure path, the contract at risk,
the smallest discriminating test and any design choice the code cannot settle.
Do not implement the change or claim to have run tests.
