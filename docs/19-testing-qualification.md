<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Testing and deployment qualification

Test application invariants and lifecycle behavior, then qualify the exact
release artifact under the intended workload and failures. Continuous integration
(CI) checks establish repository behavior; deployment qualification also requires
workload and failure evidence.

![Qualification in team delivery](diagrams/team-delivery.svg)

## Repository checks

Run from the repository root with the [shared local build](#shared-local-builds)
settings. [rust-toolchain.toml](../rust-toolchain.toml) selects Rust 1.98.1, the
toolchain that SDK CI installs.

```sh
cargo format --check
cargo check-layout
python3 tools/docs/check.py
python3 tools/check_native_dependencies.py
python3 tools/native_test_shards.py check
cargo check --workspace --all-targets --all-features --locked
cargo test -p cellar-main --test native_cli --test native_artifacts --locked
cargo test -p cellar-main --test allocator_startup --locked
cargo test --workspace --all-features --lib --tests --locked -- --test-threads=1
cargo test --workspace --all-features --doc --locked
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
python3 -m unittest discover -s tools/perf -p 'test_*.py'
```

Run independent test cases serially, as CI does. Node fixtures own several
concurrent runtimes and short leases; unrelated fixtures competing for the
runner can expire those leases. Concurrency inside each fixture stays enabled.

Use the [pinned workerd comparison](../tools/qualification/workerd/README.md)
for cross-adapter storage and Workers behavior. The
[S3 benchmark](../tools/perf/README.md#physical-s3-requests) runs a disposable
fleet against RustFS to measure request traffic and acknowledgment latency.

CI has three tiers. Each adds what the one before it leaves out:

| Tier | Runs | Covers |
| --- | --- | --- |
| [Pull request](../.github/workflows/ci.yml) | On every PR commit | Formatting, module layout, documentation, dependency policy and test assignments; Clippy on every target outside the JavaScript engine, and on the CLI as it ships; unit tests and the quick integration targets; the Chromium suite when the console changes |
| [Nightly](../.github/workflows/native-sdk.yml) | On `main` at 09:20 UTC | The pull request checks, every native test, doctests, Axum feature modes, the Rust examples, the Python 3.14 adapter and package, and the performance tool and scale-in model tests |
| [Release qualification](../.github/workflows/native-sdk.yml) | On request | The nightly campaign without reruns, free-threaded Python 3.14, the reviewed SDK export and plan records, and release builds on three platforms |

The pull request jobs run in parallel. A new commit cancels the previous run for
that PR. Closing the PR, including by merging it, cancels remaining work and
skips all jobs. Pushes to `main` start nothing; the next nightly run covers them.
Only runs on `main` save dependency builds, which every PR can restore. Dispatch
`ci.yml` to run the same checks and the console suite on a branch without a PR.

[`native_test_shards.py`](../tools/native_test_shards.py) selects the native tests.
It assigns every library, binary and test target of the campaign to exactly one
shard. Its `check` fails CI on a target that no shard runs, that two shards run, or
that the campaign does not test, so assign a new test target to a shard there.
The target then also runs on pull requests. Add it to `SLOW` in that file if it
takes over ten seconds on a hosted runner or its live fixture misses deadlines
there. To run the pull request's tests locally, all or only the `unit` or
`integration` half that each test job runs:

```sh
python3 tools/native_test_shards.py quick
```

Each shard keeps the campaign's package and feature selection, runs its targets
serially and continues past a failing binary. `native_cell_groups_primitives` alone
runs longer than one job may, so each shard also runs a round-robin share of its
listed tests by exact name. Shards print and upload per-binary and per-test
durations for rebalancing. The shards set `CARGO_PROFILE_TEST_OPT_LEVEL=1`,
`CARGO_PROFILE_TEST_DEBUG_ASSERTIONS=true` and
`CARGO_PROFILE_TEST_OVERFLOW_CHECKS=true`. Use these same settings when
reproducing the native campaign locally.

Live fixtures sometimes miss a deadline on a hosted runner. The nightly run repeats
each failed test once, by itself. A test that passes then does not fail the run,
but the job summary lists it as passed when rerun; treat it as a defect to fix at
its owning boundary. More than ten failures point at a regression and are not
repeated. Pull requests and release qualification repeat nothing.

Dispatch full qualification and the relevant specialist campaigns against the
release candidate. The native SDK workflow also offers diagnostic modes for
event replay, Python load and S3 recovery. JavaScript and Node, Python examples,
typed RPC, container egress and cell-group disaster checks each have a manual
workflow. The [container runtime workflow](../.github/workflows/container-runtime.yml)
runs native containers through a real Docker Engine under runc, two gVisor
configurations and gVisor as Docker's default runtime. Each gVisor scenario
lists the checks where gVisor is known to differ from runc; any other failure,
or a listed check that now passes, fails it. Use `gh workflow run native-sdk.yml --ref <ref> -f mode=qualification`
for the full native and Python qualification, or `-f mode=nightly` to run the
nightly campaign on a branch. Record the tested SHA and results in the
[release checklist](templates/release-checklist.md).

The packaged Node delivery restart campaign uses the same test-profile settings
for its repeated cold-start fixture. Its 250 ms handler budget and all 100 fresh
store/process cases remain unchanged. CI builds the test artifact before the
campaign and flushes completed build output to keep compiler writeback out of
the fixture's disk queue. Every fixture still performs its normal FULL syncs.
The live RPC campaigns use the same build/writeback separation without changing
their one-second node leases, per-request deadlines or runtime cleanup checks.
Their disposable x64 Linux runners also bound ongoing dirty writeback to 4 MiB
in the background and 16 MiB overall, with one-second expiry and 500 ms writeback
intervals. This limits interference between buffered writes and FULL-sync
commits; it does not disable syncs or filesystem barriers. An always-run cleanup
step restores the runner's original writeback policy.

Lease-store commits on the root disk occasionally stalled for longer than the
one-second lease. The hosted runners have no separate local disk at `/mnt`, so
fixture stores stay on the root disk. A
[flush probe](../tools/perf/flush_probe.py) prints that disk's flush latency
beside the live RPC campaigns and the dense filesystem cold-recovery
qualification. Syncs, barriers, leases and deadlines are unchanged.

The [shared durable fixture bucket](../tools/qualification/durable_bucket.rs)
keeps node-record CAS independent of application-data writers using FULL-sync
SQLite stores. Ordinary reads, CAS, listings and recovery use one coherent
namespace, including the dense filesystem cold-recovery fixture.

The allocator startup test uses a fresh process with allocator environment
overrides removed. Linux must start background purging; macOS must leave that
unsupported build default disabled. Forcing `background_thread:true` on macOS
can leave jemalloc partially initialized and put allocations through its global
initialization lock. The test also exercises allocation and deallocation across
threads and reads allocator statistics before any host tuning.

Choose existing tests for the changed binding/host path. The suite includes
storage/transactions, domains, cells, call ordering, Queue/Workflow, sockets,
loaders, packages, nodes, logs and replication. `cellar_internal_tests` requires
external simulation/conformance sources. Do not enable it without those
sources or claim those tests ran in an ordinary build.

### Shared local builds

Concurrent agents build separate checkouts and worktrees on one development
machine with [huacnlee/cargo](https://huacnlee.github.io/cargo/), a Cargo fork
tuned for fast local builds and a bounded disk footprint; CI uses stock Cargo.
All worktrees of this repository share one build directory,
`~/.cargo/targets/cellar-<hash>/`. The fork keys workspace crates by the content
of their files, so a worktree reuses what another built from the same sources;
crates with a build script, or that read `env!("CARGO_MANIFEST_DIR")`, still
build per worktree. Registry and Git dependencies build once in
`~/.cargo/targets/shared-deps/` for every project, and `cargo check`, Clippy and
`cargo doc` reuse those builds. The repository keeps builds identical:
[rust-toolchain.toml](../rust-toolchain.toml) pins the compiler, and the dev
profile keeps line tables for workspace code and no debuginfo for dependencies.

Build output stays on the workspace volume, never on the Mac's internal disk.
Configure each development machine once, with no build running:

1. Install the fork with its [installer](https://huacnlee.github.io/cargo/). It
   replaces `~/.cargo/bin/cargo` and keeps itself current.
2. Move the build directory to the volume:

   ```sh
   mkdir -p /Volumes/Workspace/CrabBuild/cargo-targets
   rm -rf ~/.cargo/targets
   ln -s /Volumes/Workspace/CrabBuild/cargo-targets ~/.cargo/targets
   ```

3. Merge these settings into `~/.cargo/config.toml`:

   ```toml
   [build]
   jobs = 4 # per Cargo process: about cores divided by concurrent agents

   [build.gc]
   shared-max-size = "500 GiB" # shared dependencies; the default is 50 GiB
   ```

When migrating from sccache or Kache, delete `rustc-wrapper`, `rustdoc`,
`build-dir`, `incremental` and the Kache `[env]` entries from
`~/.cargo/config.toml`, and the Kache `PATH` block from `~/.zshrc`. Afterwards
`which cargo` names `~/.cargo/bin/cargo` and `df -h ~/.cargo/targets/` shows
`/Volumes/Workspace`.

The fork ignores `CARGO_TARGET_DIR`, `--target-dir`, `build.target-dir` and
`build.build-dir` with a warning. It still copies final libraries, binaries and
examples into the checkout's `./target`, which
`cargo metadata --format-version 1 --no-deps` reports as `target_directory`.
Test executables and intermediate files stay in the build directory, reported
as `build_directory`, with one directory per build unit. Integration tests find
binaries through `CARGO_BIN_EXE_<name>`; scripts must not expect them under
`$CARGO_TARGET_DIR` or beside a test executable.

Workspace crates build incrementally, and worktrees share rustc's incremental
caches. rustc records `.` as the compile directory, so start a debugger from the
workspace root. Make one-off changes with command-line options; a profile change
builds separately from ordinary builds:

| Need | Option |
| --- | --- |
| Full debuginfo for a debugger session | `--config profile.dev.debug=true` |
| Fewer parallel jobs | `-j N` or `CARGO_BUILD_JOBS=N` |

After a build, at most once an hour, Cargo removes this project's units unused
for a day and shared dependencies unused for 7 days; the fork's
[documentation](https://huacnlee.github.io/cargo/) lists every limit. Never run
a bare `cargo clean`: it deletes the build directory that every worktree shares,
without waiting for builds that use it. Check usage with:

```sh
du -sh ~/.cargo/targets/*/
df -h "$HOME/Workspace"
```

Run rust-analyzer only in the checkout you edit; each instance indexes the
workspace and runs its own checks. macOS links with the platform linker and
x86-64 Linux uses `rust-lld` by default, so the repository sets no linker.

### Native event recovery investigation

The SDK workflow has opt-in `consumer-replay`, `clock-replay` and
`reliability-replay` dispatch modes for the preserved initial consumer admission refusal and delayed-cold-read
clock/receipt failure. The reliability mode targets lease readback, cron adoption,
root loss after lineage capture, and settlement reset. The modes run exact
native fixtures serially against
fresh private SQLite state, stop on the first failure and retain the bounded
native cause log and failure JSON. Each repetition is a new fixture; it does not
repeat a claiming request against a live application. Native assertions and
request/lease deadlines stay unchanged.

Before replay, the driver requires the exact fixture name to select one test.
A missing or renamed fixture refuses qualification; libtest's successful exit
after selecting zero tests cannot produce an accepted campaign.

```sh
gh workflow run native-sdk.yml --ref YOUR_BRANCH \
  -f mode=consumer-replay -f repetitions=20
gh workflow run native-sdk.yml --ref YOUR_BRANCH \
  -f mode=clock-replay -f repetitions=20
gh workflow run native-sdk.yml --ref YOUR_BRANCH \
  -f mode=reliability-replay -f repetitions=3
```

For a historical comparison, add `-f replay_sha=FULL_40_CHARACTER_COMMIT_SHA`.
The workflow validates its shape before checkout, verifies the actual checked-out
commit before replay and prints that source identity. Empty `replay_sha` uses the
workflow commit. The run's head SHA identifies the workflow; the printed SHA
identifies the tested source. This input applies only to isolated replay modes;
complete qualification always uses the workflow commit.

The integer repetition count is bounded to 1–100 for consumer replay, 1–50
for the slower clock fixture and 1–20 for reliability replay. Each reliability
repetition runs all four fixtures in fresh processes and stops at the first
failure. Each replay campaign has its own concurrency group
so source comparisons can run alongside ordinary SDK qualification. Each replay
retains a source-bound result ledger with exact fixture names, return codes and
elapsed times; incomplete or failed campaigns never claim completion. Artifacts
also contain the private synthetic fixture's whitelisted evidence JSON, including
accepted prefix, cold recovery observations and post-recovery fetch when present.
Ordinary SDK qualification retains the same observation files from its private
test directory, so evidence survives runner teardown. No cell databases,
node directories or private keys are uploaded. A passing replay run covers only
its selected fixtures; full release qualification still requires the regular
Python ABI matrix and native examples. Pull request and `main` runs and dispatch
mode `qualification` retain the complete SDK checks.

## Application test layers

| Layer | Required behavior | Evidence |
| --- | --- | --- |
| Domain | Invariant, canonical identity, schema and receipt rules | Unit/property tests with edge cases |
| SDK integration | Context/epoch invalidation, concurrent calls, rollback/cancellation | Existing harness plus application tests |
| Contract | Old/new clients, errors, auth, duplicate command payloads | Consumer/provider fixtures |
| Lifecycle | Old-generation work, `wait_until`, nested calls, stop/fence outcomes | Reports with pending counts and proof phases |
| Recovery | Acknowledged and ambiguous commands, alarms/workflows, new writes | Durable client ledger and reconciled state |
| Load | Independent arrivals, skew, growth, streams, saturation, soak | Limits, percentile method, resources and failures |
| Security | Tenant escape, malformed peer identity, secrets/rotation | Negative tests and review record |

## Fleet drill method

Use the isolated Docker/Colima harness in [tools/perf](../tools/perf/README.md)
as a starting point. Build a private image/cache for this checkout, record its
source hash, run harness proof guards, then run selected bucket/fleet scenarios.
The harness owns disposable credentials, network and local data images; never
point it at production storage.

For release qualification, expand the matrix to independent failure domains,
network delay/partition during writes, object-store outage, ambiguous CAS,
credential expiry, disk full/stall/loss, hot cells, growing state, independent
arrivals, long soaks and rolling mixed versions. Track a durable client ledger
before/after sends so incomplete responses remain distinguishable from
acknowledged commands. Use unique IDs and inspect receipts after recovery.

Require every acknowledged effect to be present exactly as the application
contract defines, all ambiguous commands to be resolved or explicitly retained
for reconciliation, and new post-takeover writes to succeed. A successful
process exit does not replace the complete SDK shutdown proof.

### Named sandbox recovery and cleanup

The [sandbox fleet campaign](../crates/cellar-container/fleet-qualification.md)
measures each original allocation against a 300-second recovery ceiling and
independently verifies provider retirement, SQLite/replica erasure and returning
node caches. It uses actual native fleet nodes and a local provider protocol
peer. Keep its declared workload and provider limits with the per-sandbox JSON;
repeat with the deployment's real provider and storage before claiming its RTO.

## Report and acceptance

Record source SHA, image/executable digest, toolchain, store/version,
infrastructure, effective configuration, workload, offered/completed traffic,
run duration, failure injection point, raw evidence, reconciliation and stop
reports. Preserve failed runs. Qualification thresholds must come from the
application's approved SLO/RPO/RTO and loss model; no universal thresholds are
invented here. Link this evidence in [production readiness](21-production-readiness.md).
