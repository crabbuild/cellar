<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Compare Cellule and Cello

Measure the same counter and 256-byte payload transaction in
[native Rust](../cells.rs) and [JavaScript](app/index.js). Both use fleet
durability. Run each engine alone on the same three guests. A fourth guest
runs the [closed-loop client](load.go).

```text
client → three Ubuntu ARM64 servers → RustFS on the Mac
         each guest has 2 vCPUs, 4 GiB RAM and a 20 GiB internal SSD volume
```

## Run from the repository root

Use Apple Silicon with an internal SSD at disk0 and enough room for four
sparse disks. Use the [shared build setup](../../../docs/19-testing-qualification.md#shared-local-builds),
the pinned Rust toolchain, the aarch64-unknown-linux-gnu target and matching
GNU cross tools. The reference environment uses Lima 2.1.4, RustFS 1.1.0,
Go 1.26.0, Python 3.15, OpenSSH and curl with AWS signing.

```sh
set -eu
kit=tools/perf/cello
work=$(mktemp -d "$HOME/Workspace/CrabBuild/fleet.XXXXXXXX")
bash "$kit/build.sh" "$work/bin" origin/main HEAD
python3 "$kit/run.py" --baseline "$work/bin/baseline" \
  --candidate "$work/bin/candidate" --out "$work/results" --seconds 6 --cycles 1
python3 "$kit/analyze.py" "$work/results"
```

Use two full commit IDs in place of the refs to repeat a comparison.
[The builder](build.sh) uses detached worktrees and locked release builds.
The runner also accepts existing Linux ARM64 executables. Preserve the
adjacent `.build` files for revision and compiler information. Use a new
output directory for each run.

To compare one native application with Cello at their fleet defaults, use
the same candidate for two independent runs. Both support per-cell KV and
SQLite. Use a build with the SQL handler for the SQL run.

```sh
for primitive in kv sql; do
  python3 "$kit/run.py" --transport default --candidate "$work/bin/candidate" \
    --out "$work/$primitive" --primitive "$primitive" --seconds 6 --cycles 2
done
```

KV (the default) reads and replaces one JSON value in a transaction. SQL
creates the table during seeding, increments one row with a bound upsert
and consumes `RETURNING` before replying. Reads select that row by primary
key. The client requires an SQL marker on every SQL reply, so a KV-only
binary fails during seeding. These measure each entity's own storage.

[The lab](lab.py) verifies the [image](fleet.yaml), Cello v0.8.0 and
esbuild 0.28.2 by SHA-256. To reuse downloads, pass `--archives DIR`
containing `cello-0.8.0-linux-arm64.tar.gz` and `esbuild.tgz`. Lima maintains
its own image cache. The runner creates a temporary Lima home, random
credentials and a loopback store, then tears them down on exit.

## Compare like workloads

Each cycle rotates the hot owner across all servers. Within a rotation,
compare baseline, candidate and Cello over HTTP, then compare candidate and
Cello using their defaults. Starting order rotates and reverses on alternate
cycles. Use `--cycles 2` to balance both orders. Use `--suite serial` for
one outstanding write. Choose `--transport default` to skip the baseline.

Use `--transport http` or `--transport stream` in separate output directories
to run just the three-way comparison over HTTP or ordered streams. Both
options work with either suite. Streams use pipeline depth four with the
explicit window disabled. The runner checks Cellule's startup transport and
sets Cello's environment. These checks cannot detect runtime fallback.

- For an HTTP depth sweep, repeat with `--candidate-pipeline 2`, `4` and `8` in
  separate directories. Only the candidate receives the override. The runner
  checks each startup report. The default depth is four.
- Raw node samples include `durability.replication_latency` when available.
  Counts include seed and warm-up. Histograms use disjoint microsecond bins
  with inclusive bounds in `upper_us` and a final null for overflow. HTTP
  queue samples count batches per peer. Ticket selections precede actor
  validation. Use durability decisions for final gate outcomes.
- `round_samples` retains up to 16 applied rounds, sampling one in 64.
  Response time ends when the sender observes completion. A concurrent
  scrape can skip a sample. The histogram counts still advance.

Each trial starts fresh processes, a new bucket and empty server directories.
Seed 97 entities. Measure serial and 16-client writes to one entity, then
24-client direct writes, routed writes and routed reads across the other
96. Each group of three routed requests enters at the owner once and
through a peer twice. Rates exclude each phase's one-second warm-up.

The client checks owners, counter sequences and final hashes through
another node. A failed response aborts the trial. The [runner](run.py)
samples open epochs and follower membership, then checks ownership,
replica files and server health.

When available, `decisions` counts Cellule output barriers by proof source,
including warm-up and setup. The analyzer requires fleet proofs on each
owner and checks that fleet and bucket releases cover its writes exactly.
These totals cannot identify the winning proof for every write or
establish power-loss safety.

## Compare every primitive side by side

[The duel](duel.py) keeps one lab and runs all fleets in the same guests. Its
[client](duel.go) loads one fleet at a time in short slices and a random order,
so a busy Mac slows every fleet alike. Both applications answer the same
routes: [native Rust](../cell_primitives.rs) and [JavaScript](primitives/index.js).

| Cases | Operation |
| --- | --- |
| `create`, `counter`, `hot`, `wide` | The first write to a new cell, and counters in 96 cells, in one or in thousands |
| `cellkv`, `cellsql` | One cell's keys, and its two-table SQL transaction |
| `kv`, `sql`, `sql-batch` | A KV namespace and a shared SQL database |
| `queue`, `workflow`, `alarm`, `blob` | Send, start, chained alarms, and objects |

```sh
lab="$HOME/.duel-$RANDOM" # on the internal SSD, with a short path
python3 "$kit/duel.py" up "$lab" --archives DIR
python3 "$kit/duel.py" push "$lab" main="$work/bin/baseline" new="$work/bin/candidate"
python3 "$kit/duel.py" run "$lab" --fleets new/main/cello --out new.json \
  --cases counter,kv-put,sql-put --modes load
python3 "$kit/duel.py" report new.json --subject new --reference main
python3 "$kit/duel.py" down "$lab"
```

A fleet is `NAME[@TAG][:SETTING=VALUE,...]`, so one binary can run with several
settings.

| Option | Effect |
| --- | --- |
| `--modes load`, `one` | Many clients through every server, or one client through the owner |
| `--scale 4` | Four times the clients |
| `--idle 6000` | Keep that many cells open, as on a large node. Only `wide` and `wide-get` call them |
| `--fill 64` | First put 2 MiB of other rows into each KV, SQL and `cellkv` database |
| `--gap 2000` | Wait after each slice, and count the work that a server put off. Use this for `queue`, `workflow` and `alarm` |
| `DUEL_RAM=1`, a setting | Keep the servers' data in memory, to separate CPU from disk cost |
| `DUEL_STORE_PORT=PORT`, a setting | Reach the store through a relay on the Mac, for example one that adds the delay of cloud storage |

The report divides the rates within each block and gives the median ratio with an
exact 95% interval, so one stall of a busy host cannot decide the result.

The client never repeats a write and stops at a failed or wrong answer. At the
end it reads acknowledged counters, orders and values back through another
server.

## Read the output

Keep the manifest, checksums and raw trial JSON together. The
[analyzer](analyze.py) rejects missing, altered or invalid trials. Recreate
the CSVs with the final command above. Run offline tests with
`python3 -m unittest discover -s tools/perf -p test_cello.py` and
`go test tools/perf/cello/load.go tools/perf/cello/load_test.go`.

* `trials.csv` reports completed requests per elapsed second, rates per six
  allocated server vCPUs, client CPU, latency percentiles and trial-wide
  host load. Raw JSON includes warm-ups and individual host samples.
* `summary.csv` pairs the same transport, cycle, owner and workload. Divide
  candidate by reference within each pair, then take the median. Higher
  throughput and lower p50, p95 and p99 ratios favor the candidate.
  `wins_rps_and_p99` counts pairs with both higher throughput and lower
  p99. The range shows observed throughput ratios across pairs.
* Background cores exclude the four VMs and RustFS. Short-lived processes
  can escape sampling. Compare the paired CPU difference with system-wide
  CPU busy percent, one-minute load, SSD MB/s and swap-out MiB. All loads
  count. Shared hardware and variable contention limit causal conclusions.

## Compare storage, queues and workflows

[The service runner](services.py) selects a separate [native application](services.rs)
and [Cello Worker](workloads/app/index.js). Build the native executable from a
revision that includes both. Both engines use their default transport unless
you select `--transport http` or `--transport stream` for the pair.

For ordered streams, `--paired-depth 1`, `2`, `4` or `8` sets the number of
concurrent replication rounds on both launch commands. Use a fresh directory
per depth. The runner checks the guest launch record on both engines and
Cellule's startup report. It cannot confirm the effective depth inside Cello.

```sh
python3 "$kit/services.py" --candidate "$work/bin/candidate" --out "$work/services" \
  --clients 24 --seconds 6 --rounds 2 --families sql kv queue workflow fs
python3 "$kit/services.py" --candidate "$work/bin/candidate" --out "$work/batches" \
  --clients 48 --seconds 6 --rounds 2 --families sql kv --widths 16
python3 "$kit/services.py" --out "$work/services" --report --target 5000 --require-lead
```

The [client](workloads/load.go) uses 256-byte values. Every trial starts with
fresh state. Rounds rotate ownership and reverse the order of the two engines.
Read `services.csv` alongside its manifest, checksums and per-trial JSON.

| Workload | Timed request | Verification |
| --- | --- | --- |
| SQL | Upsert or select by primary key | Read every value and recheck through a peer |
| KV | Put or get by key | Same as SQL |
| FS | Replace or read a per-cell file | Same byte checks, Cellule only |
| Queue | Send eight text messages | Check a durable receipt per message after consumption |
| Workflow | Create an instance with one echo step | Poll for completion and check the returned value |

SQL, KV and FS use 96 cells by default. Use `--cells 192` or `--cells 384`
to increase the working set. The client count must divide the number of cells
evenly so each cell has exactly one writer. Storage-only runs can use one
client per cell. Queue and workflow bursts allow up to 96 clients.

Width defaults to one. With `--widths 16`, one transaction updates 16 keys.
`ops` counts keys or messages per second. `rps` counts acknowledged requests.

Latency measures one request at its stated width. Between phases the runner
samples the owners and passes the version of every value to a fresh read client.
The optional target applies to every single-value Cellule SQL and KV read and
write window. Batches never qualify.

* The native audit requires one gated output per transaction through the
  last write, including seeding and warm-up. It rejects regressing counters,
  refusals and unknown proofs. Counters cannot identify individual writes.
* Reads can wait for checkpoint writes. The CSV records subsequent
  gated outputs separately in `read_releases`.

Queue and workflow trials seed six cells per owner before timing `--jobs`
requests (default 48). Identical redelivery is allowed. Missing or changed
values fail the trial. Cello 0.8.0 lacks a durable per-cell file binding.

* `verified_per_s` includes completion and client verification.
* `verified_*` latencies span submission through verification of one batch
  or workflow, including producer and polling delays.
* `--require-lead` requires higher rates and lower p50, p95 and p99 for each
  matched case, including verification when recorded. It uses median
  within-pair ratios, excludes FS and requires comparable cases.

The runner retains failures and exits unsuccessfully for any failed trial.
Short runs on shared hardware are diagnostic. Check the client with
`go test tools/perf/cello/workloads/load.go tools/perf/cello/workloads/load_test.go`.
