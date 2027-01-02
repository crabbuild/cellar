---
name: cellar-verify
description: Run Cellar locally and verify a change with targeted Rust tests, real HTTP requests, restart checks or the appropriate qualification harness. Use to challenge a correctness claim or select evidence for a change.
---

<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Verify a Cellar change

State the claim and the observation that would refute it. Run from the repository
root. Check [build requirements](../../../AGENTS.md#build-and-validation) first.
On the Mac, confirm `df -h ~/.cargo/targets/` shows `/Volumes/Workspace` before
any Cargo invocation. Stop and report if the volume is missing. CI uses stock
Cargo and the pinned toolchain.

## Choose the test

Use the [test map](../../../docs/19-testing-qualification.md#find-the-tests-for-your-change)
and the owning manifest. Start with the smallest test that can observe the failure.
Confirm the selected case actually ran. A skipped, filtered or zero-test run leaves
the claim open.

- For [pure decisions](../../../crates/cellar-logic/README.md#test-it), include
  `--lib` explicitly. Test delayed completions and event order.
- For host behavior, substitute the affected named targets in the example below.
  Serialize node fixtures. Check default features as well if qualification features
  change the path.
- Use `cargo test` for doctests and custom harnesses. Follow the
  [process recovery instructions](../../../tools/cellar-recovery-tests/README.md#test-real-processes)
  for `native_raft_daemon`.
- For adapters or the console, use their own feature modes and prerequisites
  from the test map. Run affected Clippy checks and the
  [repository checks](../../../docs/19-testing-qualification.md#check-every-change).
  Distinguish local results from pending CI.

```sh
cargo nextest run --locked -p cellar-logic --lib --tests
cargo nextest run --locked -p cellar-main --all-features --test-threads=1 \
  --test native_cells --test native_transactions
```

## Exercise a running host

For a local startup, HTTP or persistence check, use the
[focused runner](../../../examples/focused_smoke.py) with Python assertions enabled.

```sh
cargo build --locked -p cellar-main --bin cellar --bin cellar-native-counter
python3 examples/focused_smoke.py --cellar target/debug/cellar --example native-counter
```

It stages a private project, starts `cellar dev` on an assigned port, writes
`alpha` twice, checks `beta` stays at zero, serves assets, stops, restarts and
reads `alpha` at two. Require the restart and graceful stop to pass. Leave existing
`.cellar` data alone.

Select a relevant [catalog](../../../examples/catalog.json) entry for other
behavior. For manual interaction follow the [quickstart](../../../docs/02-quickstart.md)
in a disposable checkout, wait for the printed address, then stop and join the
host. Never retry an ambiguous counter POST to discover its outcome.

## Challenge a claim

Derive a counterexample from the contract before reading the author's explanation.
For [ownership and proof](../../../docs/adr/002-cell-authority-and-proof.md), try an
old epoch or handle, a late or failed proof, and recovery. Check what a caller
actually observes, including output sent before a final response.

- For a race, reduce the ordering to an event sequence as in
  [event interleavings](../../../crates/cellar-logic/tests/event_interleavings.rs).
  Replay it at the host when the claim crosses into I/O. Use
  [isolated campaigns](../../../docs/19-testing-qualification.md#run-a-longer-campaign)
  for actual node loss, storage or fleet behavior.
- For survival after leader loss, read the
  [successor's state](../../../crates/cellar/tests/native_cell_groups_reads.rs)
  before resending anything. A retry could recreate a lost write.
- For deduplication, replay the same command ID and payload within the receipt
  window. Check the original result and unchanged handler count, as in the
  [process drill](../../../tools/multi-raft/facet_process.py).

Report each claim as supported within the tested scope, contradicted, or untested.
Give the exact command, revision and local changes, feature mode, expected and
observed results, and the missing fixture or access for any remaining gap.
