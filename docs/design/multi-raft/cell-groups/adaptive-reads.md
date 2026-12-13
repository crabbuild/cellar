<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Adaptive follower reads under quorum durability

Purpose: Compare linearizable read throughput, latency and follower utilization at RF3 and RF5.

[Routing contract and SDK usage](../../../../crates/cellar/durability/raft/cell_groups/README.md#adaptive-query-routing)
· [Benchmark source](../../../../crates/cellar/tests/support/adaptive_benchmark.rs)
· [Earlier paired measurements](adaptive-reads.jsonl)

## Six-policy comparison

Run the ignored test on an otherwise idle host, using a temporary directory on
the same storage class for each voter. From the checkout root, capture the
test output and generate the tables only after nextest succeeds.

```sh
report=docs/design/multi-raft/cell-groups
cargo nextest run --locked --build-jobs 2 -p cellar-main \
  --test native_cell_groups_reads --run-ignored only --no-capture policy_matrix \
  > routing.log 2>&1 && python3 "$report/read_routing.py" routing.log
```

[Measured phases](read-routing.jsonl) · [Validation and table generator](read_routing.py)

This run adds all five preferences alongside the SDK default. Every read
requires linearizable consistency. Each group confirms the exact voter set,
uses the default Raft tick and rejects a change of term. The membership and
leader stay fixed throughout each replication factor. The test ran on a
shared 12-core Apple M2 Max with 32 GB RAM using the unoptimized test
profile, eight Tokio workers, one hot cell, separate voter directories,
loopback TCP with TLS through the test proxies and an in-memory object
store. No zone profile was configured. Other processes shared this host.
Cross-host latency, locality benefits and production capacity remain unmeasured.

Each policy has a warmup before six measured rounds per workload. Each
occupies each position once in a balanced order. The policies share the
same group and SQL caches. Ranked policies also share per-ingress
observations. Reads rotate through the voters. Point looks up one counter
row. Aggregate adds a SQLite recursive sum of 4,096 integers. Both use
450 reads per phase at concurrency nine. Mixed uses ten
batches of nine aggregate queries and one increment, with each increment
entering through a rotating follower authorized to forward commands. The next
batch starts only after all ten operations complete. This differs from the earlier
two-policy trial, where writes entered through the leader.

The 216 measured phases contain 71,280 reads and 720 quorum writes. Each
read must match the value, version and witness of a legal committed state.
The test also checks the write increment, version coverage and durability.
A concurrent read can return either adjacent state. This check cannot
establish linearizability for arbitrary histories.

Throughput counts both reads and writes. Times are milliseconds. Write
p95 is the slowest of just ten writes per phase, so use it cautiously.
Each absolute column reports the median of six phase metrics.
Paired changes take the median of six within-round percentage
changes against Automatic. Positive ops/s and negative p95 changes are
better. Follower share counts winning replies and excludes duplicate work.
For these linearizable reads, LeaderPreferred and Automatic use the same
leader preference. Differences between them indicate run-to-run variation.

### Choosing a policy

- For CPU-intensive reads, try Adaptive first. It moved 67.9% of RF3 and
  85.0% of RF5 aggregate reads off the leader. Paired throughput rose
  99.1% and 87.6% respectively, while read p95 fell 37.3% and 33.9%.
  NearestReplica also did well at RF5, with 104.0% higher throughput and
  39.7% lower p95. The best choice depends on the workload and topology.
- Keep Automatic for cheap point reads. Adaptive moved most requests to
  followers but lost 3.5% throughput at RF3 and 6.6% at RF5. RF5 p95
  increased 21.4%. Even a local follower still needs a quorum barrier
  for a linearizable read.
- Keep Automatic when mixed read latency matters. Adaptive increased
  paired mixed throughput 7.5% at RF3 and 2.7% at RF5, but raised read p95
  38.5% and 17.4%. In particular, RF5 median phase throughput actually
  fell from 42.8 to 42.3 ops/s. The median of paired changes can differ
  from the change between two medians.
  Treat these small throughput differences as inconclusive. Offloading
  every read with FollowerPreferred roughly doubled mixed read p95.

### Point

| RF | Policy | Ops/s | Paired Δ | Read p50 | Read p95 | Paired p95 Δ | Read p99 | Followers |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 3 | Automatic | 2052.4 | — | 4.21 | 6.77 | — | 7.99 | 0.0% |
| 3 | LeaderPreferred | 2062.6 | +0.8% | 4.16 | 6.70 | -2.5% | 7.63 | 0.0% |
| 3 | FollowerPreferred | 1985.7 | -3.1% | 4.37 | 7.06 | +3.5% | 8.85 | 100.0% |
| 3 | NearestReplica | 2113.4 | +2.4% | 3.95 | 6.93 | +1.8% | 8.18 | 45.4% |
| 3 | LeastLoaded | 1966.8 | -4.1% | 4.49 | 6.61 | -3.4% | 7.98 | 62.4% |
| 3 | Adaptive | 1983.9 | -3.5% | 4.44 | 6.80 | +1.0% | 8.20 | 68.0% |
| 5 | Automatic | 1699.4 | — | 5.21 | 6.96 | — | 8.42 | 0.0% |
| 5 | LeaderPreferred | 1709.7 | +0.7% | 5.21 | 6.79 | -2.3% | 8.16 | 0.0% |
| 5 | FollowerPreferred | 1584.2 | -8.0% | 5.71 | 7.87 | +17.6% | 9.08 | 100.0% |
| 5 | NearestReplica | 1603.4 | -6.6% | 5.30 | 9.18 | +31.7% | 11.56 | 71.1% |
| 5 | LeastLoaded | 1605.3 | -6.2% | 5.55 | 8.15 | +17.4% | 9.56 | 65.3% |
| 5 | Adaptive | 1568.8 | -6.6% | 5.60 | 8.69 | +21.4% | 10.03 | 82.9% |

### Aggregate

| RF | Policy | Ops/s | Paired Δ | Read p50 | Read p95 | Paired p95 Δ | Read p99 | Followers |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 3 | Automatic | 740.6 | — | 13.08 | 14.86 | — | 15.65 | 15.3% |
| 3 | LeaderPreferred | 730.5 | +0.2% | 13.06 | 15.08 | +0.5% | 15.91 | 14.2% |
| 3 | FollowerPreferred | 1181.9 | +61.5% | 7.35 | 10.89 | -28.3% | 12.24 | 100.0% |
| 3 | NearestReplica | 1285.9 | +77.2% | 5.68 | 13.53 | -10.5% | 14.78 | 65.1% |
| 3 | LeastLoaded | 1425.3 | +94.0% | 6.12 | 8.87 | -40.5% | 10.42 | 65.3% |
| 3 | Adaptive | 1471.7 | +99.1% | 5.89 | 9.36 | -37.3% | 10.74 | 67.9% |
| 5 | Automatic | 697.0 | — | 13.65 | 15.14 | — | 16.18 | 9.4% |
| 5 | LeaderPreferred | 695.9 | -0.2% | 13.67 | 15.16 | -0.1% | 16.24 | 9.4% |
| 5 | FollowerPreferred | 1258.4 | +80.9% | 6.95 | 9.84 | -35.1% | 11.32 | 100.0% |
| 5 | NearestReplica | 1418.2 | +104.0% | 6.04 | 9.16 | -39.7% | 12.09 | 78.3% |
| 5 | LeastLoaded | 1302.8 | +86.8% | 6.71 | 10.04 | -34.0% | 11.77 | 74.3% |
| 5 | Adaptive | 1309.9 | +87.6% | 6.75 | 10.11 | -33.9% | 12.08 | 85.0% |

### Mixed with delegated writes

| RF | Policy | Ops/s | Paired Δ | Read p50 | Read p95 | Paired p95 Δ | Read p99 | Followers | Write p50 | Write p95 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 3 | Automatic | 54.1 | — | 12.69 | 82.06 | — | 133.24 | 4.4% | 177.79 | 236.24 |
| 3 | LeaderPreferred | 56.1 | +2.4% | 12.89 | 74.22 | +7.9% | 101.02 | 4.4% | 178.92 | 222.99 |
| 3 | FollowerPreferred | 57.8 | +6.9% | 79.48 | 152.73 | +93.4% | 174.14 | 100.0% | 174.99 | 220.81 |
| 3 | NearestReplica | 54.7 | +2.1% | 16.62 | 75.71 | -0.8% | 125.98 | 12.8% | 180.84 | 230.53 |
| 3 | LeastLoaded | 56.2 | +3.2% | 50.46 | 152.52 | +96.3% | 184.86 | 64.4% | 176.03 | 228.82 |
| 3 | Adaptive | 58.3 | +7.5% | 13.30 | 111.21 | +38.5% | 151.75 | 19.4% | 161.00 | 211.16 |
| 5 | Automatic | 42.8 | — | 10.76 | 92.71 | — | 167.85 | 4.4% | 228.56 | 309.20 |
| 5 | LeaderPreferred | 40.7 | -3.2% | 10.74 | 96.89 | +7.3% | 159.76 | 5.6% | 227.00 | 333.67 |
| 5 | FollowerPreferred | 45.4 | +8.1% | 91.97 | 186.62 | +100.5% | 214.13 | 100.0% | 220.11 | 278.31 |
| 5 | NearestReplica | 42.4 | +0.2% | 12.21 | 112.87 | +33.5% | 179.23 | 11.7% | 230.07 | 303.96 |
| 5 | LeastLoaded | 43.5 | +1.9% | 70.14 | 179.28 | +110.0% | 200.34 | 70.0% | 226.27 | 308.44 |
| 5 | Adaptive | 42.3 | +2.7% | 34.32 | 101.53 | +17.4% | 148.32 | 21.7% | 229.46 | 288.17 |

### Why Adaptive checks for advancing commits

The [first six-policy run](read-routing-initial.jsonl) used the same test
before the one-second leader preference was introduced. With delegated
writes, Adaptive moved 26.7% of RF3 and 47.2% of RF5 reads to followers,
but median read latency increased relative to Automatic. The paired p95
changes were +73.7% and +34.3% respectively. The extra coordination and
apply wait can make an otherwise responsive follower a poor destination
when the cell changes continuously.

The revised policy temporarily favors a responsive leader for linearizable
reads after observing an advancing commit for the same group. It allows
normal scoring during saturation and after the burst. Only scheduling
changes. Every read still requires the original proof.

The [second run](read-routing-burst.jsonl) added the leader preference
while retaining the original fallback timer. Paired mixed read p95 still
rose by 131.5% at RF3 and 6.6% at RF5. A latency estimate collected while
the cell was quiet can trigger duplicate reads during commit and apply.
The final run above gives the preferred leader at least 250 ms before a
speculative fallback, subject to the original deadline share. A retryable
refusal permits immediate fallback and deprioritizes this leader for 10 ms.

Compare policies within each run. Host load varied across the runs, so
changes in absolute performance cannot isolate the effect of either adjustment.

## Earlier two-policy trial

The following measurements describe the initial adaptive implementation
at commit `b15093ee5`. They predate SQL load hints, zone awareness and the
short leader preference during writes. The paired test remains available
to compare just Automatic and Adaptive on the current code.

### How to reproduce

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

### Local measurements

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

### Interpretation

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
