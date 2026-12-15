<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Five-node counter density experiment

Use a fresh private fleet following the [EC2 guide](README.md). This
fixed-size experiment exercises 50,000 small SQLite counters on five
nodes in one availability zone. The frozen layout assigns 1,000 cells
to each of 50 groups. Each group has three voting members. A balanced
host therefore owns 30 replicas and stores 30,000 cell copies.

The [verified prefix rerun](verified-prefix-qualification.md) measured
two consecutive 20-minute windows after the checkpoint change. The fleet
reclaimed 7.62% of new replica log positions while writes continued.

## Checkpoint and outage experiment on 2026-12-14

A fresh fleet ran the dense profile on five `r7a.medium` servers in
us-west-2a. An independent `m7a.2xlarge` Spot host generated load.
The data bucket was in us-west-2. The 50,000 enrollment receipts spanned
881.599 seconds. All three placement checks agreed at revision 124.
The [aggregate measurements](checkpoint-results.json) include the sample
columns in `sample_fields`. The load series covers all 150 replicas.
The drain series covers the 120 survivors only.

| Phase with 20 clients | Pairs | Seconds | Combined ops/s | Write p95 (ms) | Read p95 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Full sweep | 50,000 | 686.060 | 145.76 | 415.41 | 165.84 |
| Short mixed window | 2,802 | 60.445 | 92.71 | 594.54 | 163.91 |
| Paced mixed window | 52,501 | 1,200.371 | 87.47 | 558.40 | 168.51 |

Every measured pair comprised a quorum increment and a matching
linearizable read. The three measured phases had zero client retries.
The paced run touched all 50,000 cells. It completed 43.74 pairs/s
against a ceiling of 50 pairs/s.

Between the short and paced windows, a Python 3.9 timeout handling
error lost the timing results of another 20-minute window. We excluded
it from the table. After the retry deadline, 150,000 pinned reads
agreed on values and sequences. The 53,014 additional increments matched
the client traversal order and every group's committed, persisted and
applied positions on all three voters. We used those observed values as
the baseline for a new phase with distinct command IDs. The corrected
driver saves its ledger independently of the sampler.

### Reclamation under load

The old checkpoint trigger needed a later application entry. If the
archive caught up after traffic stopped, the group could retain the
entire suffix. The new trigger can publish an idle checkpoint when a
verified archive covers the exact durable root. It still requires the
normal entry interval, admission and persistence checks.

During the paced run the sum of checkpoint indexes stayed at 160,644.
The retained position count grew from 307,104 to 464,607, exactly three
copies of each new write. The sum of applied minus archived indexes rose
from 102,158 to 169,034. At the last sample every replica was at least
256 positions behind on checkpointing and none reported an archive at its
applied index. The finite log budget absorbed the writes. **This rate
is unsustainable if the observed growth continues.** This run preceded
the follow-up that retains a local checkpoint until archive verification
reaches it. The measurements do not establish a sustained rate for that
change.

### Fenced host and survivor audit

We suspended the process leading 11 groups for about 15 seconds.
An initial observation failed before any probe write. On resumption
the lease watchdog fenced the host. We confirmed the service was offline,
verified the original placement and found 50 ready leaders, including
higher terms for all 11 displaced leaders. The four survivors completed
one quorum increment per group and a pinned linearizable read through a
different voter in 2.394 seconds total. This excludes election time.

Two separate passes each checked 120,000 surviving counter copies.
All 50,000 values matched the ledger of 158,367 increments. Voters
agreed on sequences. There were two available copies of 30,000 counters
and three of 20,000. The fenced host's 30 replicas were excluded.
This covers post-election service with one host offline. Rejoining,
replacing the lost voter and restoring RF3 remain unverified.

| Time from first drain observation | Current archives | Due checkpoints | Settled groups | Retained positions |
| --- | ---: | ---: | ---: | ---: |
| 0 s | 0 | 117 | 0 | 359,527 |
| 302 s | 9 | 108 | 1 | 335,312 |
| 603 s | 24 | 93 | 1 | 296,219 |
| 904 s | 55 | 63 | 5 | 203,478 |
| 1,204 s | 99 | 21 | 30 | 66,488 |
| 1,415 s | 120 | 0 | 50 | 3 |

The first complete survivor sample came 1,434.77 seconds after the
outage probe finished. No archive errors remained. No survivor reported
a quarantine, collection failure or checkpoint retry. The earlier
five-host experiment had a different workload and replica count, so
the two drain times cannot establish a speedup.

All five services exited without failed groups or unresolved local
producers. At close, all committed positions were applied. Of the 120
survivor reports, 85 were one entry ahead of the archive and 14 were
two ahead. All 99 had higher applied terms than their archive terms.
The earlier drain sample does not prove a final shutdown archive cut.

### Recovery scope

The [regional S3 drill](#s3-disaster-drill) passed in 93.968 seconds
across materialized and extent storage. Each case deleted three fixture
disks and restored three cells on one EC2 host. The duration includes
fixture setup and checks. The drill used a separate bucket and a test
fencing authority. Full-fleet disaster recovery remains unqualified.

## Mixed workload investigation on 2026-12-13

We repeated the experiment on five `r7a.medium` servers with a separate
`m7a.2xlarge` Spot build and load host in us-west-2a. Each run started
with new data, a separate S3 bucket in us-west-2 and three matching
placement observations. Each client awaited a quorum mutation and then
a linearizable read of the same counter. Both rates therefore depend on
the latency of the entire pair. The client rotated requests among voters.

### Five clients

| Build | Pairs | Combined ops/s | Write p50 (ms) | Write p95 (ms) | Read p95 (ms) | 503 retries |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Original | 145 | 4.65 | 1,967.63 | 4,433.20 | 216.07 | 4 |
| Reuse authenticated dependencies | 2,316 | 77.04 | 46.38 | 114.33 | 131.54 | 0 |
| Reuse dependencies and size the dense log | 2,242 | 74.64 | 48.31 | 121.40 | 131.77 | 0 |

The extent collector held the inventory's physical mutation slot while
opening and decoding every surviving root to find live objects. After
enrollment, each server had 30,000 roots referencing one shared object.
The collector now reuses authenticated metadata for deletion protection
and reads cold roots individually. It cannot issue a durability proof.
During comparable 50-second samples, process read calls fell from
1.26–1.32 million per node to 124,000–141,000. These include cached reads.
Mean SQL image preparation fell from 592.09 to 7.29 ms. Mean Raft file
sync was 2.39 and 3.12 ms respectively. Stage times can overlap.

### Twenty clients

Both the original and the collector-only build exhausted six attempts on
a mutation. With the collector fix, three nodes had exactly 31,774
retained entries each. Thirty were group protocol entries. The other
31,744 filled every data slot after the 1,024-entry progress reserve.
Enrollment alone used 30,000 of those slots. No checkpoint had been
published on these three nodes. The configured unarchived byte limit
did not increase either the shared entry bound or its default 192 MiB
byte limit. Retrying a refused command could not free a slot.

The dense EC2 profile now allows three entries per cell across all 41
replica slots, covering enrollment and two mutation passes by entry count.
It preserves the 1,024 protocol slots, for 124,024 total. Retained log data
has an independent 512 MiB ceiling and the engine cache has 640 MiB.
Per-group limits, the configured byte clamp and archive coverage checks
still apply. A larger finite budget cannot replace archive progress.

### Full sweep with both fixes

All 50,000 enrollment receipts arrived within a span of 951.893 seconds.
The three placement samples agreed at revision 124. The five-client
comparison above and the three phases below ran on that same population.
The client checked every read against the acknowledged increments.

| Phase with 20 clients | Pairs | Seconds | Combined ops/s | Write p95 (ms) | Read p95 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Before sweep | 4,777 | 60.215 | 158.67 | 344.64 | 172.89 |
| All counters | 50,000 | 715.033 | 139.85 | 395.80 | 165.14 |
| After sweep | 3,463 | 60.379 | 114.71 | 500.44 | 165.64 |

There were no client retries or SQL execution refusals in the four
phases with both fixes. The nodes recorded 119 internal SQL stage
admission refusals across the three 20-client phases. Mean SQL image
preparation rose from 16.42 ms before the sweep to 40.39 ms afterwards.
The short windows do not establish a sustained rate.

All 150,000 distinct pinned voter reads matched the ledger of 60,482
increments. Each counter's three voters agreed on sequence. An independent
linearizable pass through the discovered leaders matched all 50,000
values at 1,350.67 reads/s with a p95 of 38.17 ms. After the sweep,
the servers used 3.05–3.14 GiB each under `/data`.

### Archive and checkpoint observations

With writes stopped, each group's highest reported archive index
matched its applied index by about 18 minutes. By 22 minutes 20 seconds,
all 150 voters reported matching published, committed and applied
indexes, with no archive errors. These are local archive status reports.
We did not restore from the bucket or exercise failover.

Checkpointing still lagged. Immediately before shutdown the hosts had
56,247–66,386 log positions between the checkpoint and persisted
indexes, summed across each host's replicas. The larger log budget
let the sweep finish while that backlog accumulated. Longer runs need
to demonstrate that reclamation can keep pace with new entries.
All five services stopped cleanly.

### Reproducing the comparison

See the [aggregate measurements](density-results.json) for counts,
percentiles and server timings. To reproduce this comparison, use
`measure.run` with a new phase ID each time and pass its returned values
to the next phase. Start with five clients at cell 0 for 60 seconds,
then 20 at cell 10,000 for 60 seconds. With 20 clients starting at cell
0, run one full pass with `seconds=None` and then another 60 seconds.
The sweep began with 7,019 acknowledged increments already in the ledger.
Each worker does one untimed initial read. Elapsed time includes draining
in-flight pairs. Finish with `verify.check_values` using 20 workers.
The standalone qualification sequence below starts the sweep at zero.

## Earlier AWS run on 2026-12-13

**Enrollment and placement passed, but the original sweep did not finish.**
The experiment used the density changes on top of `c06321894`, five
On-Demand `r7a.medium` servers with one vCPU, 8 GiB of RAM and an encrypted
224 GiB gp3 volume each, and a separate `m7a.large` Spot client in
us-west-2a. The private S3 bucket was in us-west-2.

All 50,000 counters returned quorum enrollment receipts. The first and
last receipts were 913.699 seconds apart. Three consecutive placement
observations at revision 124 showed the same 150 voting replicas, 30
per server. No redistribution was needed. These results cover one
availability zone and this small counter schema.

The 20-client sweep ran for about 465 seconds before we stopped it.
Its observed pace would have exceeded the 7,000-second execution window.
After the five-minute command retry horizon, a complete linearizable
readback found 2,189 increments. A separate 20-client timed run with
fresh command IDs failed on the first mutation of cell 182 after six
HTTP 503 responses. Five explicitly reported overload. Two 12-second
CPU samples during that run showed more than 99% utilization on every
server. Readback showed 299 additional increments. Neither run produced
a complete acknowledgment ledger.

### Separate diagnostics

| Workload | Completed | Ops/s | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Five clients, quorum increments | 129 | 2.10 | 2,022.792 | 4,787.925 | 7,343.103 |
| Five clients, matching reads | 129 | 2.10 | 98.410 | 130.323 | 900.884 |
| Twenty clients, read-only | 50,000 | 1,435.38 | 10.573 | 35.395 | 51.596 |
| Twenty clients, repeat read-only | 50,000 | 1,370.45 | 10.636 | 38.913 | 55.677 |

The five-client run used a new phase ID and an untouched range starting
at cell 40,000. It touched 129 counters in 47 groups. Including the final
in-flight pairs it took 61.513 seconds, or 4.19 combined operations per
second. Latencies include 12 HTTP 503 retries across the run. To repeat
this diagnostic on a separately prepared population, use `measure.run`
with a fresh phase, the verified ledger, 60 seconds, `workers=5` and
`first_cell=40000`. Keep diagnostic output separate from the sweep.

The read-only pass sent one linearizable request per counter to the
discovered group leader using persistent connections. All values, cell
identities, groups and incarnations matched in 34.834 seconds with no
retries. This used the observed baseline of 2,488 increments plus the
129 acknowledged in the five-client run. Agreement with this baseline
cannot establish the individual outcomes of earlier unresolved commands.

The subsequent pinned audit checked 150,000 unique cell and voter
pairs, 30,000 per server. All values matched and each counter's three
voters agreed on its sequence. A second leader-directed read pass after
the failed run's retry horizon confirmed all 50,000 values in 36.484
seconds without retries. Both diagnostics ran at placement revision 124.

After these passes, measured disk usage under `/data` ranged from 1.25
to 1.29 GiB per host. This observed footprint is specific to the small
counters and limited mutation coverage. Keep the full reservation for
admission and recovery.

The five collectors reported 2,927 turns, 8,337 files reclaimed and zero
deferrals or failures. The servers reported no SQL execution refusals.
These observations motivated the matched comparison above.

**Archive catch-up remained incomplete.** More than ten minutes after
the last mixed run, all voters agreed on each group's applied index.
For nine groups the highest published archive index across the voters
still trailed that index by one to three entries, 23 positions in total.
The other 41 groups had caught up. All five services stopped cleanly.
We did not test restoration or failover.

### Earlier attempts

Two earlier configurations exposed additional limits. With 32 slots the
planner could host the voters but could not prove replacement capacity.
With 41 slots and an oversized object inventory, the collector needed
64,266,496 bytes alongside 6,295,552 bytes of service leases in a 64 MiB
pool. That fleet returned repeated HTTP 503 responses during the sweep.
The final profile below let reclamation run. The earlier 503s have no
confirmed single cause.

## Storage and sizing

Use the same lab binary on every node. Pass `--dense` to
`configure.py` with node numbers 1 through 5. Set `RAFT_NODES=5`,
`RAFT_CELLS=50000`, `RAFT_CELLS_PER_GROUP=1000` and `RAFT_ARCHIVE_MAX_UNARCHIVED_MIB=1024`
on all five hosts.
Use a dedicated load generator, separate S3 bucket and fresh credentials.
Never redirect a deployment with existing data to this profile.

The dense profile enforces a 256 KiB per-cell image quota including a
64 KiB receipt reserve. This is suitable only for small counters. Eight
conservative image charges per cell give a reservation of 2,000 MiB per replica group.
The profile allows 41 group slots per host. Of those, 30 serve voters,
ten cover replacements after losing a host and one stays reserved.
It reserves about 80.08 GiB in group charges, an 84 GiB extent inventory and
a separate 3 GiB replay inventory. The advertised durable budget is
178 GiB including 94 GiB for overhead. The 190 GiB image pool includes
the extent inventory. The host checks for at least 199 GiB of free space
across the image, metadata, Raft and replay pools before starting. A
224 GiB encrypted gp3 root volume leaves room for the OS. These figures
are admission limits. Record actual disk use separately.

Physical inventory also limits concurrent objects. Each small image
fits one extent. Budget four simultaneous roots and objects per cell
for current, snapshot, prepare and receive ownership. The collector's
mark tables share the 64 MiB control budget with long-lived services.
The driver checks collector headroom before each workload phase and
saves snapshots in the private run directory. The profile also allows
512 MiB for the extent cache, 128 MiB for archive I/O and 1 GiB for
tail replay. Check archive progress and admission refusals separately
from foreground performance.

## Qualification sequence

Initialize once on node 1 and start all five nodes serially. On the load
host use a private run directory with the five measured node files, the
data bucket name and bearer token as in the EC2 guide. Set EXAMPLE to the
absolute path of this directory in the deployed source tree.

~~~sh
set -e
for phase in seed placement sweep steady audit
do
    python3 -B -u "$EXAMPLE/density.py" "$phase"
done
~~~

1. Seed admits the measured nodes, creates all 50 histories, and enrolls
   counters using deterministic creation IDs. Enrollment runs on up to
   ten groups with at most one operator request per leader at a time.
2. Placement requires three stable observations of the same voter map
   and 30 voter copies per host.
3. Sweep uses 20 clients to increment and read every counter exactly
   once. Each write requires quorum durability. Every read must be
   linearizable and match the ledger. The full sweep doubles as warm-up.
4. Steady repeats that workload for 60 seconds. Record the number of
   distinct cells touched, throughput, retries and end-to-end latencies.
5. Audit reads every counter through each of its three current voters.
   All 150,000 values must match the ledger at the verified placement.

Mutating phases persist a start marker. Do not replay a timed phase
after an ambiguous response. Keep the failed evidence and reconcile
the original command identities before continuing. A placement pass
alone does not establish supported density, sustained availability,
node-failure tolerance or recovery time.

## Extended qualification

Use a fresh private run directory for each experiment. After the sweep,
steady window and audit, run the [endurance driver](endurance.py) there.

~~~sh
python3 -B "$EXAMPLE/endurance.py" endurance &&
python3 -B "$EXAMPLE/endurance.py" audit &&
python3 -B "$EXAMPLE/endurance.py" drain
~~~

The first command runs 20 closed-loop clients for 1,200 seconds. Each
client issues at most one increment and matching read per 400 ms, with
no catch-up bursts. The aggregate ceiling is 50 pairs/s. Each cell has
a single writer, its own command sequence and a phase-specific identity.
A start marker prevents repeating the phase after an ambiguous response.
A concurrent sampling error fails the experiment. The worker saves its
ledger separately as soon as the measured requests finish.

The driver samples each voter once per minute through a representative
cell of its group. It reports the difference between the persisted and
checkpoint indexes summed per node. These are retained log positions.
Measure disk space separately. Observations during load are sequential
on each node and do not form an atomic snapshot.

The audit checks values and sequences on every voter. Drain samples
every 30 seconds for up to 100 observations. It requires all three
voters in each group to agree on a single persisted, committed,
applied and published archive index with no archive errors. It also
requires fewer than 256 positions after each checkpoint, matching the
profile's entry interval. A short residual suffix is expected. Compare
the load samples with the drain samples before drawing a conclusion
about sustained capacity.

### One unavailable voter

The [failover probe](failover.py) assumes a disposable fleet in a stable
placement. Run `prepare` with a verified ledger. It selects a host other
than the topology coordinator that currently leads at least one group.
Make only that process unavailable and confirm it stays unavailable through
the probe. If pausing the process, arrange automatic resumption and resume
it on every exit path. A pause can outlast the five-second lease. Expect
the watchdog to fence the node on resumption. Managed lab startup requires
a fresh volume. Preserve the disk and never override the startup or lease
checks to force reentry.

Before any write, `probe` checks for a surviving ready leader for each
group and a higher term for every displaced leader. If observations fail,
check the process and placement again. Do not rerun after the
`outage.started` marker exists. The probe persists command IDs and
deadlines before dispatch. It sends one quorum increment per group and
pins a linearizable read to a different surviving voter. A partial result
requires reconciliation before any more writes.

For an offline node, use the following commands in the private run directory
after a successful probe. Run them concurrently to sample catch-up during
the read audit.

~~~sh
python3 -B "$EXAMPLE/failover.py" survivor-drain
python3 -B "$EXAMPLE/failover.py" survivor-audit
~~~

Both commands require the original RF3 assignment and exclude only the
planned host. The audit checks every remaining copy and compares sequences.
Drain requires all surviving voters to agree on each archive and log
position and checks the same checkpoint interval as the full experiment.
Survivor reports have separate filenames. They cannot establish rejoin
or recovery of the missing copy. If all voters return through supported
recovery, run `failover.py audit` and `endurance.py drain` for full RF3.
This probe measures service after elections and excludes election latency.

### S3 disaster drill

The separate ignored test uses the existing native disaster fixture.
It deletes the fixture's original voter disks, restores onto three fresh
voters and exercises the recovered application. The fencing authority is
a test implementation. Use an independent disposable regional bucket
named `cellar-scale-<unique suffix>-recovery` with a scoped instance role.
Set `CELLAR_EC2_RECOVERY_TEST_BUCKET` to that bucket and `AWS_REGION`
to the same region as the test host. Both storage modes use random,
independent prefixes. Remove the disposable bucket after verification.

~~~sh
cargo nextest run --locked -p cellar-main --test native_cell_groups_disaster \
    --run-ignored only --test-threads=1 \
    -E 'test(=ec2_s3_restore_after_all_fixture_disks_are_deleted)'
~~~

This drill does not read the 50,000-counter fleet's bucket. It cannot
establish the recovery point or recovery time for that fleet.
