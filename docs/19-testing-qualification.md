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

SDK CI runs three campaigns as parallel jobs in both Python threading modes:
Python ABI and package qualification, the Rust SDK checks and examples, and the
serial native campaign in shards. Each job retains the original commands,
assertions and job ceiling; individual request and test deadlines stay unchanged.
[`native_test_shards.py`](../tools/native_test_shards.py) assigns every library,
binary and test target of the native campaign to exactly one shard. Its `check`
fails CI on a target that no shard runs, that two shards run, or that the
campaign does not test, so assign a new test target to a shard there. Each shard
keeps the campaign's package and feature selection, runs its targets serially
and continues past a failing binary. `native_cell_groups_primitives` alone runs
longer than one job may, so each shard also runs a round-robin share of its
listed tests by exact name. Shards print and upload per-binary and per-test
durations for rebalancing. Native CI sets `CARGO_PROFILE_TEST_OPT_LEVEL=1`,
`CARGO_PROFILE_TEST_DEBUG_ASSERTIONS=true` and
`CARGO_PROFILE_TEST_OVERFLOW_CHECKS=true`. Use these same settings when
reproducing its bounded native campaign locally.

Workflows run for pull requests and for pushes to `main`. Pushing any other
branch starts no run, so each pull request commit is tested once. To test a
branch without a pull request, dispatch the workflow with `gh workflow run`. A
new commit cancels its pull request's older run. Runs on `main` share one
group per workflow: the run holding the group always completes, even while its
jobs wait for runners, and a newer merge replaces a run still waiting behind
it. Each dispatched run has its own group, so back-to-back diagnostic
dispatches are never cancelled. Aggregate gate jobs run on `!cancelled()`, not
`always()`, so a cancelled run releases its group at once. The release
workflow keeps its own `candidate` branch trigger.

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

Concurrent agents build separate checkouts on one development machine. They
share dependency builds through one compiler cache and keep all other build
state per checkout. The repository keeps those builds identical:
[rust-toolchain.toml](../rust-toolchain.toml) pins the compiler, and the dev
profile keeps line tables for workspace code and no debuginfo for dependencies.

Configure each development machine once, outside the repository. In
`~/.cargo/config.toml`:

```toml
[build]
rustc-wrapper = "/opt/homebrew/bin/sccache"
# One build directory per checkout, on the workspace volume.
build-dir = "/Volumes/Workspace/crabbuild-target/build/{workspace-path-hash}"
# sccache cannot cache incremental crates, and incremental state dominates disk.
incremental = false
# Per Cargo process: about cores divided by concurrent agents.
jobs = 4
```

The sccache configuration file sets the cache location and size. It is
`~/Library/Application Support/Mozilla.sccache/config` on macOS and
`~/.config/sccache/config` on Linux:

```toml
[cache.disk]
dir = "/Volumes/Workspace/sccache"
size = 32212254720 # 30 GiB
```

sccache keys each crate by compiler, arguments, source and dependency files,
working directory and `CARGO_*` environment variables, apart from a few such as
`CARGO_BUILD_JOBS`. Registry crates can therefore compile once for all
checkouts, while workspace and vendored crates compile in each checkout because
their paths differ. sccache never caches build scripts or procedural macros. On
macOS a procedural macro's dylib records its build directory, and some crates
compile files from their build script's `OUT_DIR`; crates built on either one
then miss in every checkout.

The shared development machine sets `rustc-wrapper` to `~/.cargo/sccache-rustc`,
a filter in front of sccache. It rewrites those build-directory paths and drops
Cargo variables that steer only directories, profiles and terminal output, so
nearly all registry crates are shared. Plain sccache keeps separate entries for a
checkout-specific `CARGO_TARGET_DIR` or a `CARGO_PROFILE_*` override, and
sccache 0.16 rejects `CARGO_INCREMENTAL`. In either setup, other `RUSTFLAGS`,
another toolchain or another feature selection creates separate entries. Make
one-off changes with command-line options:

| Need | Option |
| --- | --- |
| Another target directory | `--target-dir DIR` |
| Faster edit loops in a large workspace crate such as `crates/cellar` | `--config build.incremental=true` |
| Full debuginfo for a debugger session | `--config profile.dev.debug=true` |
| Fewer parallel jobs | `-j N` or `CARGO_BUILD_JOBS=N` |

`sccache --show-stats` reports hit rates. With a separate build directory, a
checkout's `target/` receives only final libraries, binaries and examples. Test
executables and intermediate files stay in the build directory that
`cargo metadata --format-version 1 --no-deps` reports as `build_directory`.
Runners that look for binaries beside a test executable, such as the
[multi-raft runner](../tools/multi-raft/cell_groups.py), need Cargo's default
layout; export `CARGO_BUILD_BUILD_DIR` with the same path as their target
directory.

`cargo clean` removes both directories. The hashed build-directory names do not
identify their checkout, so run `cargo clean` before removing one. Build
directories are caches. This lists those without a fingerprint written in the
last week; they can be deleted and rebuilt from the shared cache:

```sh
for dir in /Volumes/Workspace/crabbuild-target/build/*/*/; do
  find "$dir" -path '*/.fingerprint/*' -mtime -7 -print -quit | grep -q . ||
    echo "$dir"
done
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
