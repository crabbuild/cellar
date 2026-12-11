<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Native recovery qualification

This private test package runs native root-image archive and installation tests
and the shared-group daemon fixture. Keeping its entry
point outside the host package avoids building unrelated example and CLI
executables for each focused recovery campaign. It uses the workspace's ordinary
release profile and preserves the same tests, assertions and deadlines.

Run the ordinary cases with:

```sh
cargo test --locked -p cellar-recovery-tests --test native_raft_rooted -- --test-threads=1
cargo build --locked -p cellar-main --bin cellar
CELLAR_RAFT_OPERATOR_CLI="$PWD/target/debug/cellar" \
  cargo test --locked -p cellar-recovery-tests --test native_raft_daemon
```

The daemon target reuses the production CLI fixture as a custom process runner.
It starts three separate native processes and two groups over TLS, kills the
elected worker with SIGKILL on Unix, reconciles saved receipts, writes through the
surviving quorum and resumes the killed voter from its retained disk. Version-bound
local reads verify catch-up and new writes after restart. The configured node
label and disk lineage stay fixed; the process generation and advertised endpoints
change through authenticated node-directory refresh.

Set `CELLAR_RAFT_PROCESS_EVIDENCE` to a new absolute file path to retain its
controller-clock JSONL ledger outside the disposable fixture. Request identities
are synced before sends; ambiguous replies keep the same immutable request.
Duplicate results must match their saved value and history, while their covering
version may advance. All surviving/restarted processes must still return complete
joined shutdown reports. This small dev-store fixture does not qualify object-store
recovery, erased-disk replacement, 10 GB performance or the complete fault matrix.

See [the recovery runner](../perf/recovery-README.md) for physical peer and
RustFS campaigns, retained evidence and qualification requirements.

## Empty-process recovery after SIGKILL

The following instructions document the predecessor per-cell campaign. Run
them in a separate checkout at `6b580171f3cfa55a3caad1310e6d5abfce5e0350`.
The large-image target there contains explicit `process_recovery` fixtures for
272 MiB and page-rounded decimal 10 GB. Three separate native worker processes
start from the same independently verified baseline. After an acknowledged
command, the controller kills the command-ready owner with SIGKILL, waits for
its exit status, and erases its entire worker directory. Only then does it start
the replacement process, with an absent data directory and `JoiningFromS3`.

The replacement must read at least the image size through the object-store
adapter and receive zero peer-recovery bytes. It then serves a local read,
becomes leader, acknowledges a quorum-durable write, serves a version-bound
read, reconciles both old and new receipts, and passes the payload oracle.
Surviving workers independently serve the new committed value. Every surviving
process must join its owners and exit successfully; failed workers and raw
evidence remain available. Real TLS sockets carry Raft traffic; controller files
carry only test commands, addresses and results, outside each worker's data.

Use the source-pinned runner after providing AWS credentials and
`CELLAR_LARGE_IMAGE_ENDPOINT` / `CELLAR_LARGE_IMAGE_BUCKET` in the environment:

```sh
python3 tools/perf/process_recovery.py --profile 272mib \
  --work-directory /absolute/disposable-workers \
  --store-data-directory /absolute/rustfs-data --output /absolute/new-evidence
```

For the full-size case use `--profile 10gb --fixture /absolute/readonly/source.sqlite`.
To create that immutable input with the same native generator, first create an
empty directory with 10 GB free and run:

```sh
CELLAR_PROCESS_RECOVERY_FIXTURE_DIR=/absolute/empty-fixture-directory \
  cargo test --locked --release -p cellar-recovery-tests --test native_raft_large_images \
  process_recovery::prepare_decimal_ten_gb_fixture -- --exact --ignored --nocapture
```

The resulting `source.sqlite` is synced and made read-only. Keep fixtures,
RustFS data and active worker directories outside build-cleanup directories.
The runner checks disk admission, exact test selection, source/executable
identity, the process/phase ledger and data-source counters. A fixture must have
9,999,998,976 bytes; build and source preparation are outside the recovery timer.
Run the small case first on the same source. Keep builds separate from physical
measurements. This is single-owner loss with a surviving Raft quorum, not recovery
after losing all replicas, a cold OS-cache benchmark or a production percentile.

The harness explicitly selects the existing full-capacity fixture's one-hour
`snapshot_timeout_ms` transfer budget and records the effective configuration.
This is a capacity/correctness profile, not a one-hour recovery objective. The
image-limit builder alone selects a five-minute minimum; slower storage can
exhaust that budget before the image is installed. Read deadlines remain 60
seconds, and all image, authorization, receipt and durability checks still apply.


## Full-quorum loss with asynchronous archiving

Add `--scenario quorum-loss` to the same runner. This selects a separate test
and evidence contract; the default single-owner-loss scenario remains unchanged.
Run the 272 MiB profile first, then the 10 GB profile with the immutable fixture.

The controller issues a **quorum** write and observes asynchronous archive
coverage before loss. It pins the exact archive reference, sends SIGKILL to all
three original processes, joins each observed signal-9 exit, and erases every
original worker directory. Its fencing adapter owns those joined child handles
and verifies disk absence; it is a controlled local fixture, not a production
infrastructure-authority implementation.

Only after that fence does the public disaster API publish a fresh birth. Three
new processes with absent directories and new node/disk/history identities each
fetch and verify the complete extent image from RustFS, with zero peer-image
recovery bytes. All three must serve restored reads. Old version tokens refuse;
old receipts return without callbacks. The recovered quorum acknowledges a new
quorum write, all three replicas verify payload lengths and SHA-256 samples,
and asynchronous archiving catches up under the new history. Finally all three
processes close and restart from retained new disks; reads and receipt retries
must still succeed without repeating callbacks.

The source-pinned validator requires the exact phase sequence, distinct process
identities, all three erased disks, complete object-store reads, and joined
shutdowns. Its recovery interval includes erasure, operator verification/fencing,
all fresh process startup, restoration and the first verified quorum write.
Initial fixture preparation/archive catch-up is outside this interval and
recorded separately. All workers and RustFS still share one physical host;
this does not qualify independent failure domains, cold OS caches, production
fencing, or a recovery-time percentile.
