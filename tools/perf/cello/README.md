<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Compare Cellar and Cello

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
only the three-way comparison with one outstanding write.

Use `--transport http` or `--transport stream` in separate output directories
to run just the three-way comparison over HTTP or ordered streams. Both
options work with either suite. Streams use pipeline depth four with the
explicit window disabled. The runner checks Cellar's startup transport and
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
96. Routed traffic enters through another node about two thirds of the time.
Each phase has a one-second warm-up excluded from rates.

The client checks owners, counter sequences and final hashes through
another node. A failed response aborts the trial. The [runner](run.py)
samples open epochs and follower membership, then checks ownership,
replica files and server health. These observations cannot identify the
winning durability proof for every write or establish power-loss safety.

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
`python3 -m unittest discover -s tools/perf -p test_cello.py`.

* `trials.csv` reports completed requests per elapsed second, rates per six
  allocated server vCPUs, client CPU, latency percentiles and trial-wide
  host load. Raw JSON includes warm-ups and individual host samples.
* `summary.csv` pairs the same transport, cycle, owner and workload. Divide
  candidate by reference within each pair, then take the median. Higher
  throughput and lower p99 ratios favor the candidate. The range shows
  observed throughput ratios across pairs.
* Background cores exclude the four VMs and RustFS. Short-lived processes
  can escape sampling. Compare the paired CPU difference with system-wide
  CPU busy percent, one-minute load, SSD MB/s and swap-out MiB. All loads
  count. Shared hardware and variable contention limit causal conclusions.
