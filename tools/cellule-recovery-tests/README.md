<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Raft recovery tests

Run Cellule's archive, installation and process recovery tests for Raft cells
without building the rest of the host's examples and executables.

[Recovery design](../../docs/design/multi-raft/recovery.md) · [Disaster drills](../perf/recovery.md) · [Testing and qualification](../../docs/19-testing-qualification.md)

```sh
cargo nextest run --locked -p cellule-recovery-tests \
  --test native_raft_archive --test native_raft_rooted --test-threads=1
```

The package is not published. It compiles the same test sources as the host crate
in [`crates/cellule/tests`](../../crates/cellule/tests), so a test and its deadlines
are equal in both places.

| Target | What it checks |
| --- | --- |
| [`native_raft_archive`](../../crates/cellule/tests/native_raft_archive.rs) | Only committed state reaches the object store, and every archived object is verified before it is used |
| [`native_raft_rooted`](../../crates/cellule/tests/native_raft_rooted.rs) | A replica restores an image from the store or from a peer. The image becomes current only after the Raft log names it and is synced. |
| [`native_raft_daemon`](../../crates/cellule/tests/native_raft_daemon.rs) | Three real daemon processes survive the loss of their leader |

## Test real processes

The daemon test starts its own processes, so it does not run under nextest. Build
the CLI first and pass its path:

```sh
cargo build --locked -p cellule --bin cellule
CELLULE_RAFT_OPERATOR_CLI="$PWD/target/debug/cellule" \
  cargo test --locked -p cellule-recovery-tests --test native_raft_daemon
```

```mermaid
sequenceDiagram
    participant T as Test
    participant L as Leader process
    participant S as Surviving voters
    T->>L: Commands with fixed IDs
    L-->>T: Receipts
    T->>L: SIGKILL
    T->>S: The same commands again
    S-->>T: The original results
    T->>S: A new write
    S-->>T: Acknowledged by two voters
    T->>L: Restart on the same disk
    L-->>T: Serves the state it missed
```

The test saves every request before it sends it. After a lost reply it sends the
same command ID again, never a new one. To keep that ledger after the test, set
`CELLULE_RAFT_PROCESS_EVIDENCE` to the absolute path of a new file.

## Limits

These tests use small data, one machine and a local development store. For a lost
disk, an S3 service or a sustained load, use the
[disaster drills](../perf/recovery.md) and the
[campaign tools](../multi-raft/README.md).
