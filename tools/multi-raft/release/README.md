<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Release gates for cell groups

Decide whether shared Raft groups may be called qualified. The files here list every
required case, load target and public primitive. `plan.py` accepts a release only when
each one has evidence that it can check again.

[Multi-Raft tools](../README.md) · [Cell groups](../../../docs/design/multi-raft/cell-groups.md) · [Load profiles](../../perf/cell_groups.md) · [Code](plan.py)

```text
 tasks.json        cases that must pass        ─┐
 profiles.json     load that must be carried    │
 baseline.json     source that was reviewed     ├──► plan.py ──► release envelope,
 primitive-*.json  public API that is covered   │                or the first gap
 .cellar/          recorded output and binaries ─┘
```

`plan.py` never runs a test. It reads what the [test runners](../README.md) and the
[performance tools](../../perf/cell_groups.md) recorded. New commands use the Rust
version pinned in `rust-toolchain.toml` and SDK CI. Recorded commands must match
the SDK CI compiler and host package name at the tested revision.

## Check the contracts

These checks need no evidence, so they run in any checkout:

```sh
python3 -m unittest discover -s tools/multi-raft/release -p test_plan.py
python3 tools/multi-raft/primitive_coverage.py check-catalog
```

Both refuse when a reviewed source file has changed since its review. They name the
file, such as `SDK root changed; update primitive inventory: crates/cellar/sdk.rs`.

## Check the evidence

Evidence lives under `.cellar/`, which Git ignores. Run these commands where the
recorded files are:

```sh
python3 tools/multi-raft/release/plan.py validate
python3 tools/multi-raft/release/plan.py show CG-16
python3 tools/multi-raft/release/plan.py release --json
```

| Command | What it does |
| --- | --- |
| `validate` | Checks every contract and every record, then prints the totals |
| `ready` | Lists open tasks whose dependencies are done |
| `show TASK` | Prints one task: its scope, cases, commands and stop conditions |
| `preflight --task TASK` | Compares the reviewed source of a task with your checkout |
| `campaign-case CASE RECORD` | Checks one record of a fault campaign. This one needs no other evidence |
| `release` | Prints the result only if all tasks are done and `HEAD` still has the tested source |

A release states its limits. The envelope names the tested revision, the binaries, the
load and the `limitations` that the record declares. It says nothing about other loads.

## Know the files

| File | What it fixes |
| --- | --- |
| [`tasks.json`](tasks.json) | Tasks, their cases and commands. Only `status` and `evidence` change as work proceeds |
| [`profiles.json`](profiles.json) | Cells, nodes, request rate, duration and checks of each load test. These are targets, not results |
| [`baseline.json`](baseline.json) | A hash and an excerpt of each source file that a reviewer read |
| [`primitive-inventory.json`](primitive-inventory.json) | Every public SDK item, with its owner and its guarantees |
| [`primitive-coverage-requirements.json`](primitive-coverage-requirements.json) | The settings and failures that each primitive must pass |
| [`primitive-coverage.schema.json`](primitive-coverage.schema.json) | The shape of a coverage report |

## Change a public primitive

Each entry of the inventory states what a primitive promises:

```json
{
  "id": "cell-storage",
  "permission": "Current activation, invocation and transaction",
  "proof": "Exact applied receipt or verified S3 coverage",
  "ordering": "Atomic SQL/KV, nested savepoints, original identity",
  "recovery": "Restore SQLite and receipts under the selected fresh history",
  "case": "primitives_storage_sql_kv_atomicity"
}
```

1. Read the change, and update the entry if a promise changed.
2. Find public items that no entry names. This builds the API documentation of the SDK:

   ```sh
   python3 tools/multi-raft/primitive_coverage.py audit-exports
   ```

3. Update the hash of the file under `sdk_roots`, and ask a maintainer to review both.

The native builds with and without default features must expose the same API.
The mixed build adds exactly the items listed under `unkernel`, including its
public fields and variants. The audit rejects missing items, unlisted additions
and optional items exposed by either native build. Use the mixed binaries for
the `unkernel` cases.

## Rules to keep

| Rule | Reason |
| --- | --- |
| Never update a hash only to make a check pass | A hash says that a person read this version. The review is the point |
| Keep evidence out of Git | It belongs to one revision and one machine, and can hold private logs |
| Change a load target before a run, never after it | Each record stores the digest of the targets that it was tested against |
| Keep failed attempts | A release record must show what did not pass |
