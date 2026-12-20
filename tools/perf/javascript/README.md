<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# JavaScript bridge benchmark

Compare embedded V8 with Node.js by running one TypeScript application on both.

[Other performance tools](../README.md) · [JavaScript adapter](../../../crates/cellar-javascript/README.md) · [Capacity planning](../../../docs/16-capacity-scaling.md)

```text
 load client ──HTTP──► cellar-javascript-perf ──► app.ts on V8 or Node
 1 request per         release build, default        │ ctx.storage
 connection            bridge limits                 ▼
                                             local SQLite development bucket
```

The benchmark runs on your machine only. It needs no credentials and no fleet.

## Run it

You need Node 24 or later and the repository's Rust toolchain:

```sh
npm ci --prefix tools/javascript --ignore-scripts
node tools/perf/javascript/build.mjs
cargo build --locked --release -p cellar-javascript --features embed,node \
  --bin cellar-javascript-perf
node tools/perf/javascript/run.mjs
```

Then summarize the directory that the run created:

```sh
python3 tools/perf/javascript/summarize.py "$(ls -td .cellar/javascript-perf-[0-9]* | head -1)"
```

To check the setup first, make a short run:

```sh
CELLAR_PERF_SECONDS=1 CELLAR_PERF_WARMUP=0 CELLAR_PERF_REPEATS=1 \
  node tools/perf/javascript/run.mjs
```

## Choose what to measure

| Workload | One request | What it tells you |
| --- | --- | --- |
| `echo-1k`, `echo-64k` | Returns the request body. The client checks every byte. | Cost of HTTP, encoding and the bridge |
| `read` | Calls a cell, which reads its counter | Cost of a cell call and a read |
| `write-sharded` | Increments a counter. Each client has its own cell. | Durable writes without contention |
| `write-hot` | Increments a counter. All clients share one cell. | Conflicts. A refused write returns 409 and counts as a failure. |

| Variable | Sets |
| --- | --- |
| `CELLAR_PERF_BACKENDS` | `v8`, `node`, or both with a comma |
| `CELLAR_PERF_WORKLOADS` | Workload names, with commas |
| `CELLAR_PERF_CONCURRENCY` | Client counts, up to 64 each |
| `CELLAR_PERF_SECONDS`, `CELLAR_PERF_WARMUP`, `CELLAR_PERF_REPEATS` | Length and number of trials |
| `CELLAR_PERF_HOST`, `CELLAR_PERF_APP` | Another host executable or application build |
| `CELLAR_PERF_OUTPUT` | A results directory that does not exist yet |

[run.mjs](run.mjs) holds the defaults and limits.

## Read the results

| File | Content |
| --- | --- |
| `summary.md`, `summary.json` | Median rate, latency percentiles, processor and memory use for each combination |
| `report.json` | Machine, settings, build hashes, every trial and the recovery check |
| `trials.jsonl` | Every trial, with warmup |

The run also checks correctness. After each write trial, the stored counts must equal
the acknowledged increments. Then the host stops, starts as a new node with empty local
data, and must recover the same counts. A mismatch fails the run and keeps its logs.

## Limits

- Each client waits for its reply before it sends again. The result is throughput at a
  fixed concurrency, not latency at a fixed arrival rate.
- The store is a local SQLite file, so the numbers say nothing about S3 latency or
  several nodes.
- The recovery check follows a clean shutdown. It does not test a killed process or a
  power loss.
- Other work on the machine changes the numbers. Compare runs from one idle machine.
