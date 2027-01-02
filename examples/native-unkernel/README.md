<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Disposable Linux jobs in a Rust cell

Run Linux commands in Wasmtime and save the output in the cell's SQLite database.
Run [WASI commands](wasi.md) or Linux tools in one Rust host without Node.js or Docker.

## Run it

From the repository root, fetch the pinned image once and build with the checkout's
Rust toolchain. Python is used for downloads, image builds and smoke tests.

```sh
python3 tools/qualification/unkernel/fetch.py
cargo build --locked -p cellule-container --features unkernel-wasmtime --example native-unkernel
./target/debug/examples/native-unkernel run
```

The first run in a new data directory prints one saved row.

```json
[
  {
    "exit_code": 0,
    "id": 1,
    "stderr": "processed 3 scores\n",
    "stdout": "Linux\ntotal=55\n"
  }
]
```

Each invocation starts and drains its own Cellule node. Run another job, then read
the last ten results, newest first. The second job starts with an empty guest
filesystem. The history command works even if you move the kernel file away.

```sh
./target/debug/examples/native-unkernel run
./target/debug/examples/native-unkernel history
```

The default data directory is `examples/.cellule/native-unkernel`. To choose paths,
use `run DATA_DIR KERNEL` and `history DATA_DIR`. Pass the same directory both times.
Use `tools/qualification/unkernel/unkernel.wasm` for one vCPU and `smp.wasm` from the same directory for 2–16.

## Fork and recover a Linux workspace

The [workspace example](workspace.rs) commits a draft, saves a reusable
template and edits a fork. It hibernates each guest immediately. A second
process verifies that the project and template still contain the draft,
while the fork contains the revision. Both launches require the same
CPU count, guest image and private 32-byte key.

The example limits loaded templates to 64 MiB per cell and 128 MiB overall.
Each request checks that dropping its handle releases all retained template RAM.

```sh
demo=$(mktemp -d)
openssl rand -out "$demo/key" 32
job=./target/debug/examples/native-unkernel
"$job" workspace init "$demo/cell" "$demo/key" 2
"$job" workspace verify "$demo/cell" "$demo/key" 2
```

Only the demonstration keeps its key beside its temporary data directory.
Provision the key separately on trusted production hosts. See the
[workspace contract](../../crates/cellule-container/workspaces.md).

## Fetch a public page from Linux

The [gateway example](gateway.rs) issues a plain HTTP request for the public
example page. Run it on a host with outbound TCP port 80 access. Resolve the
server on the host and pass one IPv4 pin to the program.

```sh
ip=$(python3 -c 'import socket; print(socket.gethostbyname("example.com"))')
cargo run --locked -p cellule-container --features unkernel-wasmtime \
  --example unkernel-gateway -- "$ip"
```

Only the `reader` cell has a [gateway policy](../../crates/cellule-container/unkernel.md#policy-controlled-internet-gateway).
The guest gets DHCP and local DNS. It can reach the selected address on TCP
port 80. Expect a JSON report with a nonempty response, one lease and zero
active flows after teardown. Use verified TLS for sensitive traffic.

## Keep a file across fresh guests

From a fresh data directory, these commands print line counts of 1, 1 and 2.
The second call reads a receipt. The third boots a new guest and appends to
the same cell's `/data/runs` on its [workspace volume](../../crates/cellule-container/unkernel.md#persistent-data-in-native-jobs).

```sh
job=./target/debug/examples/native-unkernel
"$job" volume once seed
"$job" volume once seed
"$job" volume run
```

## Analyze logs and total orders

Use the same binary to pass data to two independent cells. Each accepts up to
4 KiB of UTF-8 text without NUL, with one record per line.

```sh
job=./target/debug/examples/native-unkernel
printf 'INFO started\nWARN retry\nERROR timeout\nERROR rollback\n' | "$job" logs run
printf '1299\n2500\n499\n' | "$job" orders run
printf '1299\noops\n' | "$job" orders run
"$job" logs history
"$job" orders history
```

| Cell | Input | Saved result |
| --- | --- | --- |
| `JOBS/logs` | Lines starting with `WARN ` or `ERROR ` | `errors=2 warnings=1` |
| `JOBS/orders` | Whole cents from 0 to 999999 without leading zeros | `orders=3 total_cents=4298` |
| `JOBS/orders` | Invalid second amount | Exit 2 with `invalid cents on line 2` on stderr |

The host can successfully record a failed command. Inspect the returned
`exit_code` for the guest's status. Each history reads only its cell's rows.

## Recover a result after restart

Use `once` when repeated requests should return one result. The key belongs
to the named cell. A new invocation can check it without opening the kernel.

```sh
job=./target/debug/examples/native-unkernel
printf '10\n15\n' | "$job" orders once batch-42
printf '10\n15\n' | "$job" orders once batch-42
"$job" orders status batch-42
```

These commands use a separate receipt table. Changing the input while keeping
the key fails. An unresolved result requires [reconciliation](../../crates/cellule-container/unkernel.md#durable-receipts).

## Boot a distribution

Fetch the optional root images beside the kernel and read their release names.

```sh
python3 tools/qualification/unkernel/fetch.py --distros
./target/debug/examples/native-unkernel alpine run
./target/debug/examples/native-unkernel debian run
```

## Extract text from a PDF

Build the example and fetch the kernel as in [Run it](#run-it). Use Python
3.10+ and Docker with Linux ARM64 build support. The [Dockerfile](pdf/Dockerfile)
installs Poppler. Pull the builder for the host platform first.

```sh
cargo build --locked -p cellule --bin cellule
docker pull debian:bookworm-slim
cli=./target/debug/cellule
job=./target/debug/examples/native-unkernel
"$cli" image build examples/native-unkernel/pdf --name pdf-worker --size-mib 192
"$cli" image inspect pdf-worker --json
"$job" pdf once invoice-1042 < examples/native-unkernel/pdf/invoice.pdf
"$job" pdf status invoice-1042
```

The cell stages the [invoice](pdf/invoice.pdf) at `/tmp/document.pdf`.
The guest runs `pdftotext`. Expect `state` of `completed`, `exit_code` of 0 and
`stdout` containing “Invoice 1042” and “USD 44.00”. The result stays in
cell SQLite. `status` reads it without loading the kernel or image.

Use a new key for each different PDF or rebuilt disk. Use `pdf run` and
`pdf history` for unkeyed runs. Supply trusted, text-based PDFs up to 1 MiB.
Combined stdout and stderr are capped at 1 MiB. Scans need separate OCR.

For a batch of up to ten PDFs, warm Poppler once and run each document
in an independent guest restored from that cell's template. Each completed
job gets its own SQLite row. An interrupted batch can leave earlier rows
committed and rerunning it appends new rows.

```sh
invoice=examples/native-unkernel/pdf/invoice.pdf
"$job" pdf batch ./batch-data tools/qualification/unkernel/unkernel.wasm \
  .cellule/images/pdf-worker "$invoice" "$invoice"
"$job" pdf history ./batch-data
```

Build creates a new directory with `image.json` and `root.ext4`. To change
locations, use `--output ./my-image`, inspect with `image inspect ./my-image`,
then run `"$job" pdf once KEY DATA_DIR KERNEL ./my-image < input.pdf`.
Only use trusted manifests. Pin the digest separately for deployments.

The [end-to-end check](pdf/smoke.py) builds in a temporary directory, checks
corruption detection and retries the job with an empty host `PATH`.
Run `python3 examples/native-unkernel/pdf/smoke.py` after building both binaries.

See the [Apple HVF](hvf.md) and [experimental ARM64 KVM loop](kvm.rs) examples.

## Run a packaged OCI image

Use `cellule image build --from LOCAL_IMAGE --name NAME` with a trusted Linux ARM64 image.
Docker flattens it without starting it. A native builder with `mke2fs` creates a read-only ext4 root.
Use `--builder` to override `debian:bookworm-slim` on x86 hosts.

```sh
tools=tools/qualification/unkernel
job=./target/debug/examples/native-unkernel
work=$(mktemp -d)
./target/debug/cellule image build --from debian:bookworm-slim --name debian --output "$work/debian"
digest=$(./target/debug/cellule image inspect "$work/debian" --json | python3 -c 'import json,sys; print(json.load(sys.stdin)["sha256"])')
"$job" oci run "$work/data" "$tools/unkernel.wasm" "$work/debian/root.ext4" "$digest" \
  /bin/sh -ec 'cat /etc/os-release; uname -m'
```

Pin the root SHA-256 for verification by `Image::with_rootfs`. The [launcher](../../crates/cellule/cli/native_deploy/pack_oci.py) preserves the working directory, environment and entrypoint. Arguments replace CMD. Protect private image settings.

Trusted builds require a private absolute `CELLULE_UNKERNEL_CACHE` and guest JIT. Use `oci build` for 1 GiB and 30 minutes or `oci workspace-build` for 2 GiB and 3,500 seconds when linking the container tests.
- [linux-repository](../../tools/qualification/unkernel/repository.py) checks and tests committed `cellule-logic` in separate offline ARM64 guests on ARM64 and x86-64 Linux hosts.
- [linux-dependencies](../../tools/qualification/unkernel/dependencies.py) caches Cargo registry archives and the index, vendors a verified subset of the workspace lock and warms third-party dependencies on ARM64. On both hosts a fresh offline ARM64 guest compiles `cellule-native` and `cellule-egress` from source and runs their library and integration tests.
- [linux-workspace](../../tools/qualification/unkernel/workspace_ci.py) runs concurrent guest pairs from a [commit-specific cache](../../tools/qualification/unkernel/workspace_image.py). Guests rebuild selected LTX integration suites and container library tests, compile the layout tool from scratch and check all native workspace targets with cached dependencies. The native campaign excludes the Python, JavaScript and RPC qualification packages.

### Choose the command user

For shell-less ARM64 roots use `--bootstrap-kernel unkernel.wasm` to install
BusyBox as `/bin/sh`. Preserve its license and source when redistributing.

For non-root `USER`, include `/usr/bin/setpriv`, `id` and `chown`. The [PDF worker](pdf/Dockerfile)
uses `USER nobody:nogroup`. Numeric IDs such as `12345:23456` also work.
The default group is the user’s primary group or the UID for unknown users.

The launcher clears supplementary groups and sets no-new-privileges for
non-root commands. Use accessible working and input directories. Bootstrap
runs as guest root. Use trusted images. Docker ports, mounts, resource limits
and health checks do not transfer. Docker and Python are build-time tools.

The [SDK qualification](../../.github/workflows/native-sdk.yml) runs both image
checks on ARM64 Linux. To check the local Debian image, build the CLI and
example as above, then run
`python3 "$tools/smoke_oci.py" "$job" "$tools/unkernel.wasm"` in the same shell.
Inspection and execution use an empty host `PATH`.

## How it works

[The embedded host](host.rs) sends one in-process request to a named cell.
[The cell](main.rs) selects a fixed script. The default `JOBS/demo` script runs
`uname` and `wc` and adds three scores. The logs and orders scripts read request data
from `/tmp/input`. [Unkernel::run](../../crates/cellule-container/unkernel/job.rs)
boots a fresh guest, stages the files, executes the command and retires the guest.

The cell decodes the output as UTF-8 and inserts stdout, stderr and the exit
code with a parameterized SQL statement. A nonzero command exit is also a result.

Each `run` is a new job. Command execution and the SQL insert are separate
operations. If the host crashes between them, the job may have run without a row.
See the [provider limits](../../crates/cellule-container/unkernel.md#lifetime-and-limits).

## Check persistence

The [smoke test](smoke.py) runs disposable and keyed jobs in a temporary directory and checks the
exact records after each restart with no host executables on the child's `PATH`.

```sh
python3 examples/native-unkernel/smoke.py target/debug/examples/native-unkernel \
  tools/qualification/unkernel/unkernel.wasm
```

## Resume a Linux process

The [checkpoint example](checkpoint.rs) saves a running Linux process and
its PID file. Resume reads a random marker from the live process environment.
Both invocations should print the same PID and marker.
Keep the raw key private. Move the authoritative cell storage together with
the encrypted artifact after the first host shuts down.

```sh
job=./target/debug/examples/native-unkernel
work=$(mktemp -d)
python3 -c 'import os,sys; open(sys.argv[1], "xb").write(os.urandom(32))' "$work/key"
"$job" checkpoint save "$work/cell" "$work/state" "$work/key"
mv "$work/cell" "$work/moved"
"$job" checkpoint resume "$work/moved" "$work/state" "$work/key"
```

Each artifact is single-use. The [restart check](checkpoint_smoke.py)
also exercises corruption, a wrong key, missing storage and replay.
Read the [checkpoint limits](../../crates/cellule-container/unkernel.md#live-vm-checkpoints)
before moving state.

To transfer between machines, stop the source, move the cell directory and
checkpoint, then run the destination's native binary with the same key and
kernel. Supply the key separately. Keep one authoritative cell database.
A clone or rollback can restore a spent ticket. Leave compiled caches on
their original hosts.

The [SDK workflow](../../.github/workflows/native-sdk.yml) has a
`checkpoint-transfer` mode that checks both directions between x86-64 and
ARM64 Linux runners. It requires different boot IDs and checks the PID,
process marker and replay refusal. The fixture uses a public test key
for synthetic data only.

## Prepare a cold launch

Run `prepare` per host with the launch executable and private cache to warm the default portable profile.
For `logs`, `orders` and `stage`, `CELLULE_UNKERNEL_FILE_PROFILE=compute` requires `CELLULE_UNKERNEL_CACHE` and shares the separate OCI compute cache. First compilation can take longer.
Treat caches as executable code. Never allow guests or tenants to write them.

```sh
job=./target/debug/examples/native-unkernel
export CELLULE_UNKERNEL_CACHE="$(mktemp -d)"
"$job" prepare
"$job" run
```

`prepare` verifies that a fresh engine can read a newly written entry.
An eviction, compiler change or incompatible CPU can require recompilation.
Linux RAM and writable files remain private to each boot.

[Prepare the worker](../../crates/cellule-container/managed-sandboxes.md#try-the-cli) for [streaming and recovery](../../crates/cellule-container/workspaces.md#supervised-process-workers) with trusted jobs.
Run `unkernel-worker /absolute/path/to/unkernel.wasm /absolute/private/cache 180 --self-test`.
Switch the kernel argument to `smp.wasm` for `--profile-test 4` or `--confined-test 2` with the [Linux launcher](../../crates/cellule-container/managed-sandboxes.md#confine-a-linux-worker).
For a 256 MiB round trip with 1 GiB of guest RAM, use `600 --transfer-test 2`.

## Benchmark Linux startup

Use `Image::compile_cached_parallel(&kernel, &cache, cpus, 4)` for compute at one vCPU or compact dispatch at 2–16.
At one vCPU, choose `compile_cached_parallel_compact_compute` for static dispatch or `compile_cached_parallel_jit` for trusted guest acceleration.
Only kernel compilation runs in parallel. It shares the serial cache and can raise peak memory.

Run the [profile benchmark](../../tools/qualification/unkernel/codegen.py) with `--scratch "$(mktemp -d)"`
after building the release `unkernel-compare` example to compare cold and cached loads.

The [pressure benchmark](governor.rs) takes a cell count, guest slots, rounds
and mode. It holds admitted guests until every request returns, checks Linux
output and verifies resource release after each wave. Run from the repository
root after fetching the pinned kernel.

```sh
cargo build --locked --profile lab -p cellule-container --features unkernel-wasmtime --example unkernel-governor
probe=target/lab/examples/unkernel-governor
"$probe" 4 4 5 control
"$probe" 4 4 5 memory
"$probe" 16 4 5 memory
"$probe" 16 4 5 vcpu
"$probe" 4 4 3 rate
```

Each guest uses 96 MiB and one vCPU. Control disables the governor. Memory
and vCPU modes set the selected cap and a five-second guest CPU budget.
Rate mode runs busy jobs under a shared 250 ms per second CPU allowance
and requires a CPU interruption for each request. It omits the live RSS sample.

JSON timings include cell dispatch and exclude kernel compilation. RSS is
sampled with all admitted guests live, before teardown.

The [benchmark](bench.rs) runs on Linux and macOS. Supply the number of cells
(1–8), the number of rounds, warm requests per cell per round and optionally
the kernel path. Run each cell count in a separate process.

```sh
cargo build --locked --profile lab -p cellule-container --features unkernel-wasmtime --example unkernel-bench
# Compare uncached, first cache fill and cache hits in separate processes.
unset CELLULE_UNKERNEL_CACHE
./target/lab/examples/unkernel-bench 1 2 2
export CELLULE_UNKERNEL_CACHE="$(mktemp -d)"
./target/lab/examples/unkernel-bench 1 2 2
export CELLULE_UNKERNEL_TEMPLATES=1
for cells in 1 2 4 8; do
  ./target/lab/examples/unkernel-bench "$cells" 20 10
done
```

Repeat cycles with `CELLULE_UNKERNEL_SOAK_SECONDS`, `CELLULE_UNKERNEL_GOVERNOR=1` and `CELLULE_UNKERNEL_TEMPLATES=1`.
The probe checks resource release each cycle and reports first, last, maximum and per-minute settled RSS. On Linux glibc it trims once after timing and records `rss_after_trim` while resident. Other platforms report null.

[Native qualification](../../tools/qualification/unkernel/native.py) uses Docker to package an ARM64 guest on each native host.
OCI guests default to 60 seconds. `CELLULE_UNKERNEL_OCI_SECONDS` accepts 1–120. Handlers get ten extra seconds.
Controlled `mixed` lowers npm priority on one CPU. `--unrestricted` preserves scheduling. Both need two CPUs.

| SDK workflow mode | Minimum duration | Coverage |
| --- | --- | --- |
| `linux-managed-load` | 3 minutes | Two cells sharing a sandbox name, stale epochs, failed-command rollback and resource reclamation |
| `linux-soak` | 15 minutes | Worker retirement, cache reuse and repeated guest lifecycles |
| `linux-jit-paired` | Workload dependent | Four same-host pairs at 60 and 100 rounds with fresh caches. Compare file p95, total JIT time, sustained shell calls per second and durable restore. |
| `linux-native` | 15 minutes | ARM64 and x86-64 hosts, [applications](../../tools/qualification/unkernel/applications.py), 20 commits per topology, concurrent npm builds, cold staging, SMP KWSNAP1 and a 64 MiB RSS growth budget |
| `linux-native-10k` | Workload dependent | 10,000 isolated commits per host plus 350 commits in five `mixed --unrestricted` rounds at 8 and 16 vCPUs with inherited scheduling |
| `linux-native-extended` | 1 hour | `linux-native-10k` with paired CPU, JIT and restore measurements, wire and guest 9P benchmarks, a resident soak and an ARM64 KVM probe |
| `linux-native-2h` | 2 hours | `linux-native-10k` with one continuous two-hour resident process per host and a 64 MiB growth budget across rolling half-hour windows |
| `linux-native-day` | 24 hours | `linux-native` plus the 350 unrestricted commits on dedicated Linux runners labeled `cellule-unkernel-soak` and `ARM64` or `X64` |
| `linux-coverage` | Workload dependent | Scale tests, managed worker recovery, dashboard leases and ARM64 image compatibility |
| `linux-scale` | Workload dependent | Worker revocation, SMP forks, disk restore, large streams and gateway stress |
| `linux-release-soak` | 2 hours | The release soak and memory samples alone |
| `linux-release` | 2 hours | Release build soak plus a paired benchmark, resource pressure, macOS gateways, OCI, PDF and bidirectional Linux ARM64 and x86-64 recovery |

For a full day, give the [soak harness](../../tools/qualification/unkernel/soak.py) a new directory and a settled RSS growth budget.
It compares hour two’s median with every later rolling hour and the final hour before allocator trimming.

```sh
python3 tools/qualification/unkernel/soak.py target/release/examples/unkernel-bench ~/Workspace/soak --max-growth-mib 64
```

Each round boots a fresh 96 MiB guest per cell concurrently, checks that `uname -s` returns `Linux`, then repeats the command in separate invocations.
The probe omits the SQL insert and destroys every guest before the next round.

Set `CELLULE_UNKERNEL_TEMPLATES` to add one preparation per cell followed by
one disposable restore per round. To measure the same commands on the
[PDF image](#extract-text-from-a-pdf), set
`CELLULE_UNKERNEL_IMAGE=.cellule/images/pdf-worker`. The probe runs `uname`
inside the verified root. It does not invoke the image entrypoint.

| JSON field | What it measures |
| --- | --- |
| `cache_hit` | Whether Wasmtime reused compiled code from the private cache |
| `compile_us` | Image validation and Wasmtime compilation or cache load |
| `root` | Optional shared root digest, size, load and verification time, and RSS after loading |
| `host_start_us` | Embedded host startup after runtime and provider creation |
| `first_batch_from_main_us` | From Rust main through loading, compilation, host startup and the first batch of verified results |
| `boot_us` | Provider start through guest entrypoint launch with an already compiled image |
| `cold.request_us` | A fresh boot and first command including Cellule dispatch |
| `warm.request_us` | A command on a running guest including dispatch |
| `prepared.setup.request_us` | Boot, run `true`, capture the template and retire the guest |
| `prepared.startup_us` | Provider start through restore, root validation and fresh guest identity, before staging inputs |
| `prepared.disposable.request_us` | Dispatch, restore, initialize identity, run `uname -s` and retire the guest |
| `prepared.retained_bytes` | Saved guest memory per cell, excluding metadata |
| `prepared.provider_bytes` | Total retained template RAM after setup and after invalidation |
| `prepared.rss_bytes` | Process RSS before preparation, with templates, after runs and after invalidation |
| `batch_us` | Time for all cells in one batch to respond |
| `rss_bytes` | Whole-process resident memory around each round, including shared runtime overhead |

Startup excludes command execution and teardown. Timed runs check Linux output. RSS samples include runtime and retained allocations after invalidation. Host pressure affects samples, which establish neither peak usage nor a guest RAM limit.

Latencies use nearest-rank percentiles in microseconds. Throughput counts completed commands over timed batches. The [paired harness](../../tools/qualification/unkernel/compare.py) uses fresh caches and reverses process order. Ratios below one in `relative_to_wasmkernel` favor Cellule. Peak RSS and CPU include startup. Compare through save to include lazy restoration.

- Single-vCPU `--extended` adds native transfers, parallel compilation, static dispatch and guest translation (256 blocks per VM). Compare `fast` with `jit` for optimization and `chained` for tail calls.
- `jit_cost` includes startup and recovery. `jit_activity` tracks installs, reuse and compilation per operation. Native `performance` also records `restores.json` for repeated shell jobs in fresh guests. It reverses cache order, separates the first guest and measures startup, JIT time and total latency.
- `jit_shell`, `jit_file` and `jit_gzip` split calls by compilation activity. `shell_calls_per_second` uses all calls. `sustained_shell` uses the last half of each process, including compilation stalls. Both rates use combined shell time.

`repeatability` requires 20+ samples per pass, faster p50 and p95 on every workload in both orders and no increase in peak RSS, CPU or wall time.

```sh
cargo build --release --locked -j1 -p cellule-container --features unkernel-wasmtime --example unkernel-compare
python3 tools/qualification/unkernel/compare.py --scratch "$HOME/Workspace/cellule-comparison" --rounds 20 --extended
python3 tools/qualification/unkernel/compare.py --scratch "$HOME/Workspace/cellule-comparison" --rounds 20 --matched-alpine
python3 tools/qualification/unkernel/compare.py --scratch "$HOME/Workspace/cellule-comparison" --rounds 20 --pipe-bytes 1048576
python3 tools/qualification/unkernel/compare.py --scratch "$HOME/Workspace/cellule-comparison" --rounds 20 --native-transfer-bytes 1048576
python3 tools/qualification/unkernel/compare.py --scratch "$HOME/Workspace/cellule-comparison" --rounds 20 --shared-file-bytes 1048576
python3 tools/qualification/unkernel/codegen.py --scratch "$HOME/Workspace/cellule-comparison" --rounds 20
```

- The [compiler comparison](../../tools/qualification/unkernel/codegen.py) restarts the host with only the kernel cache. For `cached-jit`, compare kernel preparation (`compile_us`) with guest translation (`jit.compile_ns`) and the highest per-VM compiled image charge (`jit.peak_vm_bytes`).
- Each round verifies a distinct 65,553-byte transfer by default. `--native-transfer-bytes` compares only native I/O and WasmKernel at 1–1,048,576 bytes on one vCPU. `file_us` measures a separate 64 KiB guest write and length check.
- The default uses different kernels. `--matched-alpine` and `--matched-alpine-jit` use the upstream kernel and set R Alpine on both hosts (one CPU, 256 MiB, guest root). Each checks the Linux release, Alpine version, UID and BusyBox digest. The latter enables four Cellule kernel compiler threads and 256 guest JIT blocks.
- `--pipe-bytes` times `exec cat` from restore through teardown on fresh matched Alpine guests. Each host verifies changing binary echoes, empty stderr and exit status, including one warmup. Each echo measures first-to-last chunk (`stdout_span_us`) and last chunk through close (`after_stdout_us`).
- The separate kwshm test uses the same base kernel. Both hosts reopen, copy, check and close each time. File creation and one warmup round are outside the latency samples.
- WasmKernel's `save_admission_waits` counts waits for an exited command to leave its job table. Measured saves include up to five waits each.
