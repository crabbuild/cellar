<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Verified Raft prefix qualification on 2026-12-14

**The five-node fleet could not reclaim log positions as fast as it accepted writes.**
Over two consecutive 20-minute windows it averaged 44.25 quorum increments
and 44.25 linearizable reads per second. It reclaimed 24,290 of 318,729 new
replica log positions (7.62%). The backlog grew on all five nodes. This
experiment does not establish a sustainable rate.

[Aggregate measurements](verified-prefix-results.json) include the two
latency distributions per phase, controller totals, ledger checks, shutdown
counts and 111 observations. Each sample uses the order in `sample_fields`.
Samples cover 150 replicas, observed sequentially within each host.

## Fleet and workload

The run used Cellar `d61154554` (#406), built with the locked dependencies
and the lab profile. Five `r7a.medium` servers in us-west-2a each used one
224 GiB encrypted gp3 volume. A separate `m7a.2xlarge` Spot client generated
traffic. The test bucket was in us-west-2. Each of the 50 groups served
1,000 small SQLite counters with three voters. All three placement checks
agreed at revision 124, with 30 replicas per host.

Some voter activations timed out. Setup reconciled the saved activation
requests and refreshed the ingress receipts at the current fleet revision
before enrollment. The 50,000 enrollment receipts spanned 894.455 seconds.

Each of 20 clients issued an increment followed by a linearizable read
checking the resulting value. The first sweep touched every cell once.
After a 60-second mixed run, a pinned read through every voter verified
53,003 increments. The [endurance driver](endurance.py) then ran
`endurance` followed by `timed_window` with the first window's ledger and
the distinct phase name `continued`. Both used a minimum 400 ms between
pair starts per client, for a combined ceiling of 50 pairs/s. Each window
touched all 50,000 cells. There were no measured client retries.

| Phase | Pairs | Seconds | Combined ops/s | Write p95 (ms) | Read p95 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Sweep | 50,000 | 703.602 | 142.13 | 430.75 | 167.15 |
| Short mixed run | 3,003 | 60.332 | 99.55 | 642.07 | 163.47 |
| Paced window 1 | 53,385 | 1,200.298 | 88.95 | 542.68 | 162.26 |
| Paced window 2 | 52,858 | 1,200.462 | 88.06 | 538.39 | 175.37 |

## What fell behind

Retained positions equal persisted index minus checkpoint index, summed
across all voters. One write contributes three positions. This measures
Raft log retention. Disk usage also depends on image storage and file
collection.

| Window | Positions added | Archive index growth | Positions reclaimed | Net retained growth |
| --- | ---: | ---: | ---: | ---: |
| First | 160,155 | 128,510 | 5,612 | 154,543 |
| Second | 158,574 | 162,209 | 18,678 | 139,896 |
| Combined | 318,729 | 290,719 | 24,290 | 294,439 |

Retained positions rose from 178,201 to 332,744 to 472,640. Archive lag
rose from 130,364 to 162,009 and then fell to 158,374. Archive advancement
exceeded writes in the second window, yet retention grew by 139,896.
At the end, 148 of 150 archive indexes were at least 256 positions past
their checkpoint. That gap by itself cannot prove a matching durable
checkpoint source was available.

All 19 checkpoint advances between consecutive minute samples ended
below the previous sample's applied index on that replica. This confirms
publication of earlier positions while writes continued. Only 16 replicas
across 13 groups advanced. Just one group advanced on all three voters.
No sampled term changed. The [earlier run](density.md) reclaimed zero
positions in its paced window. Different starting backlogs preclude a
controlled throughput comparison.

The controllers reported 236,347 additional checkpoint retries during
the two windows, with no quarantines, collection failures or SQL
refusals at the sampled boundaries. One follow-up is to measure
candidate admission, eviction and publication separately. The
[32 MiB shared checkpoint budget](../../tools/perf/raft_limits.rs)
serves 30 replicas per host. Each [candidate](../../crates/cellar/durability/raft/cell_groups/checkpoint/mod.rs)
reserves 1 MiB of workspace plus root and image metadata. The retry
counter combines multiple conditions, so these results cannot attribute
the shortfall to memory pressure alone.

## After writes stopped

The final 150,000 pinned reads completed in 142.295 seconds while
the backlog drained. Every value matched the ledger of 159,246 increments
across all four measured phases. All three voters agreed on each cell's
sequence. The driver sampled every 30 seconds. Spot checks saw archive
busy and checkpoint readiness errors, and a storage request timeout
during the drain. All cleared.

| Seconds from first drain sample, rounded | Current archives | Due checkpoints | Settled groups | Retained positions |
| --- | ---: | ---: | ---: | ---: |
| 0 | 0 | 150 | 0 | 472,640 |
| 302 | 7 | 143 | 0 | 452,853 |
| 603 | 22 | 128 | 0 | 404,900 |
| 903 | 42 | 108 | 0 | 342,264 |
| 1,204 | 70 | 80 | 6 | 257,944 |
| 1,505 | 108 | 42 | 21 | 137,997 |
| 1,805 | 146 | 4 | 46 | 12,688 |
| 1,896 | 150 | 0 | 50 | 0 |

The first complete sample came 1,896.712 seconds after the last measured
window. All 50 groups agreed on persisted, committed, applied and archived
positions. The checkpoint indexes also matched and summed to 628,038.

All five services then stopped successfully. All committed entries were
applied and no groups failed. At close, 104 replicas were one position
ahead of their archives and nine were two ahead. There were 113 reports
with higher applied terms than archive terms. The pre-shutdown drain
does not establish final shutdown archive parity. This run did not
exercise recovery or failover.
