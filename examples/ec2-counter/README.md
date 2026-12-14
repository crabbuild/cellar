<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Embedded counter on EC2

This example runs the [Rust counter](../raft-counter/counter.rs) in one
[embedded Cellar process](../../tools/perf/raft_node.rs) per EC2 instance.
The application registers its SQLite command and query callbacks, starts
`NodeRaft`, and binds its authenticated Axum routes to the running cells.
The [EC2 adapter](host.rs) uses private addresses, per-run keys, instance
profile credentials, and S3 conditional writes in the EC2 region. The fleet
directory supplies the peer endpoints after boot. The deployment asks
for distinct **nodes**. EC2 virtual machines can share physical servers.

The separate [five-node density experiment](density.md) completed a
50,000-counter sweep at 139.85 combined operations per second and
verified the final values through all three voters of each counter.

## Scale-in rerun on 2026-12-13–14 UTC

**The 5 → 10 → 5 quorum workload passed after physical scale-in.**
The [aggregate results](scale-in-results.json) cover one fresh catalog
and one continuous counter ledger. All ten hosts used `m7a.medium` with
encrypted 16 GiB gp3 volumes in us-east-1a. The original five were On-Demand
and the added five were Spot. An independent Spot `m7a.large` ran the
driver. The data bucket was in us-east-1. Region and hardware differ
from the earlier Oregon run, so compare rates within this run.

| Window | Seconds | Ops/s | Read p95 (ms) | Mutation p95 (ms) | Cumulative increments |
| --- | ---: | ---: | ---: | ---: | ---: |
| Original five | 60 | 289.82 | 131.24 | 95.06 | 10,437 |
| Expanded ten | 60 | 326.11 | 122.36 | 87.32 | 22,021 |
| Five survivors | 60 | 203.92 | 140.24 | 266.59 | 29,223 |
| Survivors, paced | 360 | 99.97 | 129.48 | 198.38 | 47,221 |
| Survivors, unpaced repeat | 60 | 202.40 | 139.69 | 273.08 | 53,317 |

Expansion settled 15 moves in 1,156.86 seconds. Contraction settled 15 in
1,293.56 seconds. Both times exclude the three subsequent stable checks.
The operator replayed one unconfirmed scale-in request with the saved
identity. The controller recovered from 27 unconfirmed movement attempts
and 26 conflicting rounds. At revision 158, every survivor held six groups.
We stopped the worker, verified zero groups and histories on every departing
host, shut down those processes and confirmed all five terminations before
the survivor measurements.

All 540 pinned reads matched the counter ledger across nine audits. The
warm-ups and measured requests needed zero retries. The six-minute window
capped the offered rate at 50 pairs per second and completed 17,998 pairs.
The final unpaced repeat added 6,096 pairs. Every cell ended between 2,276
and 2,920 increments. Survivor throughput was about 30% below baseline,
with higher mutation tail latency. Twelve of 30 local replicas reported
archive lag at shutdown. This run leaves S3 restore, formal identity
retirement, continuous traffic during movement and longer endurance open.

### Receipt pressure

The counter has a 4 MiB image and a 256 KiB receipt reserve. The old
cleanup trigger waited for 3,072 of 4,096 receipt slots. The
[command regression](../../crates/cellar/durability/raft/execution/command_tests.rs)
fills the byte reserve before that threshold. With cleanup disabled the
next write still receives `Overloaded` after expiry. Scheduling the existing
bounded cleanup at 75% of either limit lets the same write commit. The
inclusive retry deadline, latest receipt per client, sequence floors and
transactional quota checks remain in force. Live receipts can still fill
a reserve if the write rate or retry horizon exceeds its capacity.

Set `RUST_LOG=warn,cellar::raft::admission=debug` on hosts to distinguish
receipt byte and slot refusals from retained-log pressure. This fleet
logged 255 selections of expired prefixes and zero refusals on those
three paths. Selection counts describe plans before commit. The earlier
fleet lacked these diagnostics, so its precise refusal remains unconfirmed.

## Earlier live redistribution on 2026-12-13

**Placement passed in both directions. The survivor mixed workload failed.**
The [live run](live-results.json) used one fleet on commit `10252101f`.
Five On-Demand `m7a.medium` instances gained five Spot `m8a.medium`
instances and then returned to the original five. All used encrypted
16 GiB gp3 root volumes in us-west-2a. An independent `m7a.large` Spot
client drove the workload. The private S3 catalog was in us-west-2.

| Phase | Voters per host | Moves settled | Total ops/s | Read p95 (ms) | Mutation p95 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Original five | 6 | 0 | 288.77 | 130.42 | 95.22 |
| Expanded ten | 3 | 15 | 367.72 | 117.32 | 66.67 |
| Five survivors | 6 | 15 | Failed | — | — |
| Survivors, separate read-only diagnostic | 6 | — | 295.36 | 113.15 | — |

Both completed mixed windows recorded zero HTTP retries. Ten nodes
delivered 27.3% more requests per second in this sample. The hardware
mix changed and each phase has one measurement. The read-only diagnostic
excludes writes and cannot be compared directly with the mixed windows.

* **Expansion** took 1,134.28 seconds from the start of admission to
  observed convergence. All 60 pinned reads matched the 10,405 increments
  already acknowledged. Another 60 matched 23,448 after the ten-node run.
* **Contraction** took 1,294.42 seconds from the start of the operator
  command to observed convergence. An HTTP 503 required one exact replay
  of the same topology request. At revision 158 each original host held
  six groups. Each departing host had zero groups and registered histories.
  We stopped the worker, shut down those processes and confirmed termination
  of all five instances. All 60 survivor reads matched 23,448 before load.
  These timings exclude the three subsequent stable observations per phase.
* **Survivor writes** passed a ten-second warm-up with 1,019 increments.
  During measurement, counter 0 mutation 252 received six HTTP 503 responses.
  The run has no complete acknowledgment ledger or valid timed result.
  In a separate trial with fresh command IDs the server returned
  `Overloaded`. Longer backoff and paced requests also encountered overload.
  The precise limiting resource remains unknown. The final 60 reads agreed
  on 31,372 stored increments before and after a 60-second read-only run
  using `measure.run(..., read_only=True)`. This checks replica agreement
  only. It cannot resolve the outcomes of the failed writes.

All 30 moves settled without manual intervention on this fleet. The
controller recorded 29 unconfirmed movement attempts, 22 conflicting
rounds and two incomplete inventory rounds. Two learner starts reported
transport disconnects. The retries recovered. The logs showed no expired
capacity samples. At shutdown, 11 of the 30 local group replicas reported
archive lag. Restore, formal node retirement and sustained-load qualification
remain open.

### Failures that led to this run

The status endpoint and learner authorization previously shared a
nonblocking catalog turn. Repeated polling coincided with `Overloaded`
errors during learner activation. Reducing polling let the controller
settle five moves before a Spot interruption. Only 18 of 20 counter
reads succeeded after the interruption. That run is excluded.

On the next fleet, independent status reads allowed expansion to finish,
but contraction stalled after three moves. All 60 reads still matched
23,418 increments. The final build reconciles historical permits before
sampling capacity. For topology moves it verifies prior assignments and
then probes the same boot again. A changed root or inventory blocks
admission. The original five-second freshness limit still applies to the
live samples through publication. The earlier failure was unconfirmed,
so the run does not establish a unique cause.

## Earlier EC2 results from 2026-12-13

The [measurements and placement evidence](results.json) come from two
fleets based on `877557ede` with this example. Each used five On-Demand
`m7a.medium` instances, five additional Spot instances of the same type
for ten-node operation, encrypted gp3 root volumes, and a separate Spot
`m7a.large` load generator in us-west-2a. S3 was in us-west-2.

| Phase | Hosts with voters | Total ops/s | Read p95 (ms) | Mutation p95 (ms) | Timed HTTP retries |
| --- | ---: | ---: | ---: | ---: | ---: |
| Original five | 5 | 289.44 | 131.01 | 95.80 | 0 |
| Ten ingress hosts | 5 | 233.06 | 129.90 | 105.30 | 5 |
| Five survivors | 5 | 214.28 | 138.55 | 164.63 | 0 |
| Fresh balanced ten | 10 | 388.55 | 116.97 | 52.32 | 0 |

**Live rebalancing failed.** In the original fleet the controller reported
`Observation` failures at both sizes, with zero completed history checks.
All ten hosts served requests but the extra five held no replicas. The
ten-host warm-up had 17 additional HTTP 503 retries. After shutdown and
termination of the five idle hosts, the survivors verified all 25,419
increments including warm-ups. The catalog still listed ten nodes.

The fresh fleet used a 32 MiB control budget in place of 16 MiB and
started with three voters per host. Both fleets used a 45-second worker
turn. The fresh benchmark ran before starting the topology worker.
Initialization, data history, control memory and controller activity
differed, so the observed 34.2% gain over the initial five is descriptive.
One run per phase cannot establish a scaling curve.

After the fresh run, the worker confirmed ten-node placement at revision
64. Contraction to five admitted one of 15 planned moves. Group 3's three
voters and published archive reached index 1,387. Learner member 7 remained
at index zero. The controller resumed the same operation after restart.
We stopped after observing 12 execution attempts before the restart and
seven after it, with no settled move. All 60 reads through the original
voters during contraction matched the 13,858 acknowledged increments.
The build used during the run lacked per-move error telemetry. The example
now reports it in `topology_worker.work`. See the live rerun above.

Both fleets reported archive lag at shutdown. All measured writes used
quorum durability. No archive restore or long-duration soak was tested.
Earlier setup trials encountered concurrent first-boot conflicts and
a stalled five-second planning budget. Their data is excluded.

## Workload and evidence

Start with five active instances. Keep the original ten groups, twenty
counters and three voters per group through expansion to ten instances
and contraction to the original five. Each instance runs one voter process
that can own several groups. New nodes register without an initial assignment.
The automatic topology worker runs on node 1. The EC2 worker has a 45-second
turn budget for planning and movement over S3. This setting does not change
business request deadlines. A worker status sample is diagnostic only.
The status endpoint opens a separate catalog handle on the same durable
root. Cloning the worker's handle would share its nonblocking execution
slot, so a slow status read could deny a learner's host authorization.
The EC2 driver polls every 20 seconds. Allow up to 20 minutes for the
baseline and one hour per resize including verification.

The [operator](fleet.py) retains exact request payloads and successful
receipts on the private load host. If `BeginTopology` returns HTTP 503,
it repeats that exact request once and checks the receipt against the
saved intent. Other commands do not inherit this retry rule.
It requires the committed keep set and
three stable placement observations at least ten seconds apart. For each
group, these observations check a quorum-backed membership with three
voters and no learners. They also require a linearizable read on each
active node. The [load driver](measure.py) uses one serial writer per cell
and rotates among the verified voters. Each iteration issues a quorum
increment and a linearizable read. The client checks both returned values
against its independent running total. A transport retry keeps the same
command identity and retry horizon. Latencies include retries. The
[final audit](verify.py) reads each of the twenty counters on all three
current voters and compares the sum with all successful increments,
including warm-ups. After each resize it also compares every voter with
the previous phase's per-counter ledger before starting any new writes.

Each phase has a ten-second warm-up and a sixty-second measurement. Rates
include draining work started inside the window. Percentiles use the nearest
rank. This measures a fixed-concurrency, closed-loop workload at settled
placements. It does not measure maximum throughput, cross-zone tolerance,
S3 acknowledgment latency or continuous availability during reconfiguration.

## Reproduce in an isolated test account or network

Use a dedicated private security group and fresh deployment directories.
Allow peer TCP ports 9100–9102 and service TCP ports 8081–8082 only inside
the group. The test HTTP endpoint uses bearer authentication on the private
network. Keep it off the public internet. Use a separate load instance.
Provide a fresh private S3 bucket named `cellar-scale-<unique suffix>` in
the same region as the hosts (`us-west-2` or `us-east-1`).
Permit the nodes to list that bucket and read, write and delete
only its objects. Require IMDSv2. Keep build artifacts and configuration
outside the data bucket. AWS infrastructure is billed separately.

1. Build on Linux with the pinned toolchain. Use
   `cargo build --locked --profile lab -p cellar-main --bin cellar-perf-raft`.
   Install the same executable on every node. Copy this directory and
   `tools/perf/*.py` to the load host, retaining repository-relative paths.
2. Create private `/data` and `/config` directories on each new node.
   Provide fresh per-run `peer.key` and `version.key` (32 random bytes each),
   a high-entropy bearer `token` file, and `ca.der`, `server.der`, `key.der`
   for mutual TLS with the shared test server name `localhost`. Keep
   the CA signing key outside the cluster. Use only the token on the
   load host. Keep all credentials and raw operator data private.
3. Run `python3 configure.py BUCKET NODE_NUMBER PRIVATE_IPV4 ZONE` on
   each fresh node at deployment. Use numbers 1–5 initially, then 6–10
   for expansion. Keep its evidence and copy each `/config/fleet.json`
   to the load host's private run directory as `node-N.json`. In that
   directory put the bucket name in `bucket` and the bearer in `token`.
   The configured pools are planning bounds on one EBS filesystem.
   No independent filesystem quotas are implied.
4. Set `RAFT_FLEET_CONFIG=/config/fleet.json`, `RAFT_NODES=10`,
   `RAFT_CELLS=20`, `RAFT_CELLS_PER_GROUP=2`, and each local `RAFT_NODE`.
   Run the executable once on node 1 with `RAFT_FLEET_INIT=1` to create
   the fleet. Start it without the initializer on nodes 1–5 **serially**,
   waiting for `raft_perf_ready` on each before starting the next. First
   boot changes the Fleet root. Never discard a retained disk to resolve
   an unknown registration outcome.
5. In the run directory, set `EXAMPLE` to this example's absolute path.
   Run the commands below with `PHASE=base`. Pause the worker with
   `StopTopology` on node 1 before starting nodes 6–10 serially.
   Run with `PHASE=out`. Leave the worker running for `PHASE=in` so
   the operator can submit the five-node keep set on the settled fleet.
   Keep the originating five nodes and all data directories throughout.

   ~~~sh
   python3 "$EXAMPLE/fleet.py" "$PHASE" &&
   python3 "$EXAMPLE/measure.py" "$PHASE" &&
   python3 "$EXAMPLE/verify.py" "$PHASE"
   ~~~

6. Stop on any failed or ambiguous result. A recorded start marker
   prevents silently repeating a timed workload. Retain failed observations
   separately. To measure only the five survivors, pause between
   `fleet.py in` and `measure.py in`. Run
   `python3 "$EXAMPLE/fleet.py" check-departures` to confirm convergence,
   check pending work, stop the worker and require zero groups and
   registered histories on nodes 6–10 at the verified revision.
   Only after success, shut down those five processes and remove their
   instances. Then run the measurement and audit on nodes 1–5.
   Evacuation in this disposable fleet does not retire catalog identities.
7. After `verify.py in`, run `python3 "$EXAMPLE/soak.py"` for an additional
   six-minute survivor window. It starts from the verified survivor ledger
   and checks every voter before and after load. Each writer starts at most
   one pair per 400 ms, with no catch-up after a slow pair. This caps the
   aggregate at 50 writes and 50 reads per second. The five-minute retry
   horizon stays unchanged. The three original windows remain unpaced.
   Run `python3 "$EXAMPLE/soak.py" repeat` to follow with 60 unpaced
   seconds on the same ledger. Both windows use fresh command identities.
   Collect `soak.public` and `repeat.public` after success and run
   `python3 "$EXAMPLE/report.py"` to
   export aggregate data. Keep the results before terminating test instances
   and deleting only the run's volumes, bucket contents, roles and network
   rules. Never reuse a removed boot for another test.

## Unresolved benchmark requests

When a request exhausts its six attempts, the driver stops scheduling new
increment/read pairs. It lets workers finish pairs already in progress,
then writes `<phase>.unresolved` in the private run directory and raises
the original error. This applies to both warm-up and timed phases.
The failed phase produces no successful metrics file.

The record includes the last acknowledged value per counter and the
ordered node numbers and outcomes for each exhausted request. For writes
it also retains the command ID and original retry deadline. Keep this file
private alongside the start marker. A missing acknowledgment leaves the
commit outcome unknown. Reconcile that identity before considering any
further writes. A crash before the workers join may leave only the start
marker, which still blocks replay.

## Diagnostic runs

If the controller stalls, retain its last observed revision, target, failure
and movement counts. Stop the placement poll before it can start a timed
workload. Do not reuse a partially measured run. The [diagnostic
driver](diagnostic.py) records quorum membership independently. Its results
cannot satisfy the managed placement check.

* Use `diagnostic.py diag5` on a seeded, unused five-node fleet. To examine
  a failed expansion, activate the additional capacity with the same
  `fleet.py out` admission procedure. With a stable membership and no moves
  in flight, `diagnostic.py diag10` rotates requests across all ten ingress
  endpoints and records the number handled by each. Replicas can stay on
  the original five nodes throughout this experiment.
* Before removing any idle hosts, stop the topology worker and confirm the
  revision, no pending moves, no voter assignments, no local groups and no
  registered histories on the departing hosts. After stopping those hosts,
  use `diagnostic.py return5` on the survivors. This measures removal of idle
  capacity. It cannot prove that live replicas can migrate or that the
  retired nodes have been removed from the catalog.
* To benchmark ten voting hosts independently, use a **new** bucket, data
  directories and load-generator run directory. Configure all ten hosts
  with `--start-balanced`, bootstrap once and start serially. Run
  `python3 "$EXAMPLE/diagnostic.py" balanced` to admit and seed all ten,
  then test their initial placement before starting automatic topology.
  This fresh fleet starts with a new, zero-valued ledger.

From the load generator, call `report.report(Path.cwd(), phase)` for each
diagnostic in its run directory. The report checks the voter distribution,
ingress totals when recorded and audit size. Use `python3 -B -m unittest
discover -s examples/ec2-counter` from the checkout to test the driver.
