<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Testing and qualification

Find the tests for your change, run what CI runs, and start a longer campaign when the
change needs one.

[Contributing](../CONTRIBUTING.md) · [Conventions](../AGENTS.md) · [Production checklist for applications](21-production-readiness.md)

```mermaid
flowchart LR
    A["Pure decisions"] --> B["Cells in one process"]
    B --> C["Real nodes and storage"]
    C --> D["Fleets, faults and load"]
```

Start on the left, with the smallest test that can fail because of your change. Move
right when the change crosses a process, a disk or a network.

## Check every change

CI runs these for each pull request:

```sh
cargo format --check
cargo check-layout
python3 tools/docs/test_docs.py
python3 tools/docs/check.py
python3 tools/check_native_dependencies.py
python3 tools/native_test_shards.py check
cargo clippy --locked -p cellar-main --bin cellar -- -D warnings
cargo clippy --workspace --exclude cellar-javascript --exclude cellar-rpc-qualification \
  --all-targets --all-features --locked -- -D warnings --force-warn dead_code
python3 tools/native_test_shards.py quick
```

- `quick` runs the unit tests and the faster integration tests. Add `unit` or
  `integration` to run one half.
- The commands that cover the workspace need Python 3.14. Set `PYO3_PYTHON` to its path.
- A change to `packages/console` also builds, lints and tests the console.
- A change to durability, LTX or the Raft code also runs the Raft suite, which takes one
  to two hours. Wait for it before you merge.

**This is not the whole suite.** Run the tests that your change affects, and list them in
the pull request. The rest runs later:

| When | It adds |
| --- | --- |
| Every night, on `main` | Every native test, doctests, the Axum feature modes, the Rust examples, the Python adapter, and the tests of the tools |
| On request, for a release | Free-threaded Python, the reviewed release records, and release builds on three platforms |

The nightly run and the Raft suite try a failed test a second time, and list it if it
then passes. Treat such a test as a bug.

## Find the tests for your change

Most tests of the host are named targets of one package. Pass the ones you need:

```sh
cargo nextest run --locked -p cellar-main --all-features --test-threads=1 \
  --test native_cells --test native_transactions
```

| You changed | Package | Start with |
| --- | --- | --- |
| A decision or a state transition | `cellar-logic` | Every test |
| Values, codecs or web types | `cellar-native` | Every test |
| SQLite capture, replication or restore | `cellar-ltx` | [Its README](../crates/cellar-ltx/README.md), then `native_replication` |
| Cells, storage or transactions | `cellar-main` | `native_cells`, `native_cell_storage`, `native_transactions` |
| RPC | `cellar-main` | `native_typed_rpc`, then the [RPC suites](../tools/rpc/README.md) |
| Outbox, streams or subscriptions | `cellar-main` | `native_outbox`, `native_event_stream`, then `native_node` |
| Queues, cron or workflows | `cellar-main` | `native_queue`, `native_cron`, `native_workflow` |
| Key-value, SQL, blobs or files | `cellar-main` | `native_kv`, `native_sql`, `native_blob`, `native_filesystem` |
| Streaming bodies or WebSockets | `cellar-main` | `native_streams`, `native_websocket` |
| Node start, stop or reload | `cellar-main` | `native_node`, `native_daemon` |
| Followers, the node log or takeover | `cellar-main` | `native_log`, `native_log_protocol`, `native_node` |
| Raft cells or cell groups | `cellar-main` | Targets that start with `native_raft_` or `native_cell_groups_`, then the [recovery tests](../tools/cellar-recovery-tests/README.md) |
| The CLI or packaging | `cellar-main` | `native_cli`, `native_dev`, `native_artifacts` |
| Containers | `cellar-main`, `cellar-container` | `native_containers`, then the [providers](../crates/cellar-container/README.md) |
| HTTP hosting | `cellar-axum` | Every test, with `--all-features` and with `--no-default-features` |
| The management API | `cellar-admin` | Every test |

Some areas have their own command:

```sh
# Python handlers
cargo test --locked -p cellar-python --features embed -- --test-threads=1

# JavaScript and Node.js handlers
cargo test --locked -p cellar-container -p cellar-guest -p cellar-javascript \
  --features cellar-javascript/embed,cellar-javascript/node -- --test-threads=1

# Examples
cargo build --locked -p cellar-main --bin cellar --bin cellar-native-examples
python3 examples/smoke.py --cellar target/debug/cellar
```

The [Python](../crates/cellar-python/README.md),
[JavaScript](../crates/cellar-javascript/README.md) and
[console](../packages/console/README.md) guides list what to install first.

## Choose the right runner

| Use | For |
| --- | --- |
| `cargo check` or `cargo clippy` | Every edit. Build and run tests only when you need them |
| `cargo nextest run` | `--lib` and named `--test` targets |
| `cargo test` | Doctests, and targets with their own `main`, such as the Python tests and `native_raft_daemon` |

Run tests that start a node one at a time, with `--test-threads=1`. Each one owns its
runtimes and holds a short lease, so a busy machine can make it lose the lease.

## Write a good test

- **Test at the owner.** Put a decision test in `cellar-logic`, an adapter test beside the
  adapter, and a public contract in the crate's `tests/` directory.
- **Cover the unhappy paths** that your change can reach: cancellation, a lost reply, a
  duplicate, an old owner and a restart.
- **Use the execution domain** for tasks, clocks, files and random numbers.
  [clippy.toml](../clippy.toml) rejects the direct calls.
- **Assign a new test target to a shard** in
  [native_test_shards.py](../tools/native_test_shards.py). CI fails until each target runs
  in exactly one. List the target in `SLOW` there if it takes over ten seconds in CI.
- **Never weaken a check** or extend a deadline to make a test pass.
- Leave `cellar_internal_tests` off. It needs a harness outside this repository.

## Run a longer campaign

Start these in CI when your change touches what they cover:

```sh
gh workflow run native-sdk.yml --ref my-branch -f mode=qualification
```

| Workflow | What it runs |
| --- | --- |
| `native-sdk.yml` | The nightly campaign and the release checks. Pass `-f mode=nightly` for the nightly part alone |
| `javascript-sdk.yml` | JavaScript and Node.js handlers, agents and recovery |
| `typed-rpc.yml` | Every pair of languages, with failures of peers and guest runtimes |
| `python-examples.yml`, `python-fleet.yml` | Packaged Python applications, and Python fleets that recover from S3 storage |
| `container-runtime.yml` | Real containers under runc and gVisor |
| `container-egress.yml` | The outbound network policy of containers, in the Linux kernel |
| `cell-group-disaster.yml` | Cell groups through transitions and disasters |

Other modes of `native-sdk.yml` repeat one fixture, such as
`-f mode=consumer-replay -f repetitions=20`. Use them to chase a test that fails
sometimes.

Load, fault and fleet campaigns run on your machine, in Docker:

| Question | Start with |
| --- | --- |
| Does a whole application survive faults and a restore? | [FleetCare](../tools/perf/fleetcare.md). Run its smoke suite first, to check your setup |
| Did this build get slower? | [Measure a fleet](../tools/perf/README.md#measure-a-fleet) |
| Do acknowledged writes survive a killed or isolated node? | [Inject faults](../tools/perf/README.md#inject-faults) |
| Do Raft cells recover, and how fast? | [Raft campaigns](../tools/perf/raft.md) and [recovery drills](../tools/perf/recovery.md) |
| Can a Raft fleet grow and shrink under load? | [Fleet operations](../tools/perf/raft_fleet.md) |
| Which tool answers another question? | [All performance and fault tools](../tools/perf/README.md#pick-a-tool) |

These tools create their own storage, credentials and networks. **Never point one at
production storage.**

## Know what a result proves

| You ran | It shows | It does not show |
| --- | --- | --- |
| Tests in one process | Contracts, ordering, cancellation and transactions | Routing between real machines. Some fixtures replace the router or the durability proof |
| A node with local storage | Start, stop, takeover and restore | How your object store behaves |
| A Docker campaign | Faults between containers on one machine | The loss of a host or a zone |
| A load run | How two builds compare on that machine | The capacity of your production fleet |

Keep the report in the pull request, not in the repository. Name the commit, the command,
the machine and the failures, and say what you did not run.

## Shared local builds

Local builds use [huacnlee/cargo](https://huacnlee.github.io/cargo/), a Cargo fork that
lets every checkout and worktree reuse the same output. `cargo -V` names the fork. CI uses
stock Cargo.

| Directory | Holds |
| --- | --- |
| `~/.cargo/targets/cellar-<hash>/` | Output of this repository, shared by all its worktrees |
| `~/.cargo/targets/shared-deps/` | Registry and Git dependencies, shared by all projects |
| `./target` | The final binaries and libraries of this checkout |

**Keep build output off the Mac's internal disk.** Set up each development machine once,
while no build runs:

1. Install the fork with its [installer](https://huacnlee.github.io/cargo/). It replaces
   `~/.cargo/bin/cargo` and keeps itself up to date.
2. Move the output to the workspace volume:

   ```sh
   mkdir -p /Volumes/Workspace/CrabBuild/cargo-targets
   rm -rf ~/.cargo/targets
   ln -s /Volumes/Workspace/CrabBuild/cargo-targets ~/.cargo/targets
   ```

3. Merge these settings into `~/.cargo/config.toml`:

   ```toml
   [build]
   jobs = 4 # about your cores, divided by the checkouts that build at once

   [build.gc]
   shared-max-size = "500 GiB" # shared dependencies; the default is 50 GiB
   ```

4. If you used sccache or Kache, delete `rustc-wrapper`, `rustdoc`, `build-dir`,
   `incremental` and the Kache `[env]` entries from that file. Delete the Kache `PATH`
   block from `~/.zshrc` too.
5. Check the result. `which cargo` names `~/.cargo/bin/cargo`, and this shows
   `/Volumes/Workspace`:

   ```sh
   df -h ~/.cargo/targets/
   ```

If it shows another disk, or the volume is not mounted, stop and report it. Do not build.

### Build rules

- Run Cargo without directory options. The fork ignores `CARGO_TARGET_DIR`,
  `--target-dir`, `build.target-dir` and `build.build-dir`.
- Use `--locked`, the pinned toolchain and the features that CI uses. Other `RUSTFLAGS` or
  profiles build everything again.
- Look for binaries in `./target`. Test executables stay in the shared directory, so a
  test finds its binary through `CARGO_BIN_EXE_<name>`.
- Never run a bare `cargo clean`. It deletes the output that every worktree shares. Use
  `cargo clean -p <crate>` when a task needs it.
- Do not run rust-analyzer, `cargo watch` or `bacon` in an agent's checkout. Run
  rust-analyzer only in the checkout that you edit.
- Put scratch checkouts under `$HOME/Workspace`, on the volume.

| Need | Option |
| --- | --- |
| Full debug information | `--config profile.dev.debug=true`, and start the debugger from the workspace root |
| Fewer parallel jobs | `-j N`, or `CARGO_BUILD_JOBS=N` |
| See how much space is used | `du -sh ~/.cargo/targets/*/` |

Cargo deletes old output by itself.
