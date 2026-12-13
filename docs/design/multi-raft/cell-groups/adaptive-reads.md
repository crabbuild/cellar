<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Adaptive follower reads under quorum durability

Purpose: Compare linearizable read throughput, latency and follower utilization at RF3 and RF5.

[Routing contract and SDK usage](../../../../crates/cellar/durability/raft/cell_groups/README.md#adaptive-query-routing)
· [Benchmark source](../../../../crates/cellar/tests/support/adaptive_benchmark.rs)
· [Round measurements](adaptive-reads.jsonl)

## How to reproduce

```sh
cargo nextest run --locked --build-jobs 2 -p cellar-main \
  --test native_cell_groups_reads --run-ignored only --no-capture paired_routing
```

One process runs a group of three or five distinct Raft voters with local
voter directories, TLS over loopback TCP through the fault-test proxies, an
in-memory object store and eight Tokio workers. Each voter confirms the full
configuration and zero learners. All reads use the default linearizable
consistency, five-second deadline and four-attempt limit. Reads enter through
each voter in rotation. Each policy uses the same leader and group for a given
replication factor. A term change, failed operation or unexpected read fails
the run. Each read must match a committed counter value, version and witness.
A concurrent write allows either adjacent state. This check supplements the
isolation and version-floor tests. Full history checking remains separate.

- **Point** runs nine concurrent single-row counter lookups.
- **Aggregate** adds a SQLite recursive sum of 4,096 integers per lookup.
- **Mixed** issues nine aggregate reads and one leader-directed quorum increment
  together, then waits for all ten before starting the next batch. Write
  latency can dominate throughput even when reads finish earlier.

For each workload and policy, warm up with 45 reads. Alternate which policy
runs first over four measured pairs of 450 reads per policy per pair. Each
mixed phase adds 50 writes. Timings include SDK routing and retries. Report
median phase throughput (completed reads plus writes divided by elapsed time)
and medians of per-phase nearest-rank percentiles. In the JSON lines, times
are microseconds, percentile arrays hold p50, p95 and p99 in order, and
`served` counts winning responses by one-based voter ID. It excludes any
duplicate SQL work from fallback attempts.

## Local measurements

The host was a shared 12-core Apple M2 Max with 32 GB RAM. These measurements
use the Cargo test profile and one hot cell. Cross-host networking, optimized
builds and sustained production load need separate measurements.

Each column runs from Automatic to Adaptive. Positive throughput and negative
latency changes are improvements. Follower share measures where reads finished.

| RF | Workload | Ops/s | Read p50 ms | Read p95 ms | Read p99 ms | Follower share |
|---|---|---:|---:|---:|---:|---:|
| 3 | Point | 1374.2 → 1635.3 (+19.0%) | 6.11 → 5.25 | 10.87 → 8.79 (-19.1%) | 12.61 → 11.73 | 0.0% → 66.7% |
| 3 | Aggregate | 478.5 → 624.9 (+30.6%) | 16.75 → 12.17 | 33.65 → 32.77 (-2.6%) | 50.84 → 47.19 | 6.4% → 71.7% |
| 3 | Mixed | 16.8 → 23.7 (+40.6%) | 106.44 → 121.62 | 542.38 → 532.72 (-1.8%) | 753.11 → 875.10 | 21.8% → 61.6% |
| 5 | Point | 799.8 → 767.9 (-4.0%) | 10.81 → 11.11 | 17.59 → 19.54 (+11.1%) | 21.41 → 23.31 | 0.0% → 79.8% |
| 5 | Aggregate | 476.1 → 602.1 (+26.5%) | 17.86 → 14.24 | 28.76 → 23.76 (-17.4%) | 34.55 → 28.47 | 4.3% → 87.1% |
| 5 | Mixed | 22.0 → 24.1 (+9.7%) | 108.88 → 123.37 | 437.74 → 386.95 (-11.6%) | 577.05 → 614.83 | 21.9% → 77.3% |

| RF | Mixed write p50 ms | Mixed write p95 ms | Mixed write p99 ms |
|---|---:|---:|---:|
| 3 | 423.00 → 293.54 (-30.6%) | 1286.45 → 1306.95 (+1.6%) | 2181.37 → 1572.38 (-27.9%) |
| 5 | 467.58 → 353.99 (-24.3%) | 916.80 → 932.08 (+1.7%) | 1335.53 → 1359.84 (+1.8%) |

## Interpretation

The clearest benefit came from distributing SQL work. Adaptive routing
improved aggregate throughput in three of four RF3 pairs and all four RF5
pairs. On RF5, point queries moved to followers but lost throughput at the
median and took longer at p95. For cheap reads, the cost of coordination can
outweigh the SQL work saved at the leader.

Mixed traffic was noisy. Although median throughput increased, read p50 and
p99 and write p95 rose at both replication factors. The table above compares
the two policies' separate medians. Pairing each round before computing a
percentage gives a more conservative estimate for this workload.

| Mixed traffic | Round 1 | Round 2 | Round 3 | Round 4 | Median within-pair throughput change |
|---|---:|---:|---:|---:|---:|
| RF3 | -2.7% | +12.9% | +90.9% | +2.1% | +7.5% |
| RF5 | -22.3% | +10.7% | +64.0% | -2.1% | +4.3% |

These four pairs cannot establish a production speedup. Keep automatic
routing as the default and compare against representative queries, quorum
write latency and network delays before opting in.

The completed comparison used the default 100 ms Raft tick throughout. It
verified 21,600 measured reads and 800 measured writes across 48 phases,
excluding warmup. An earlier trial with the fault fixture's accelerated
20 ms tick stopped at a `NotLeader` error during RF3 mixed traffic. No
measurements from that incomplete run enter the tables.
