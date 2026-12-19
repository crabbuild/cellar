<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Protected Fleet qualification and canary runbook

Purpose: Collect deployment evidence and rehearse a failed rollout without weakening an existing fleet.

[Acceptance gates](qualification.md) · [Task inventory](tasks.json) · [Recovery](../../18-recovery-backup.md)

## Local controls

Use a private directory outside the checkout on the build volume. Keep
raw journals, disk IDs, topology, provider logs and credentials private.
Use the pinned toolchain, lockfile and the same executables throughout.
The [local runner](../../../tools/perf/fleet_matrix.py) records hashes of
the inputs, subprocess outcomes and evidence. It rejects a changed input,
a failed attempt, an incomplete group or modified results. An interrupted
run without the final index is incomplete. Never edit it into a pass.

```sh
umask 077
RUN=$(mktemp -d "$HOME/Workspace/CrabBuild/fleet-release-XXXXXX")
nice cargo build --locked --all-features -j 2 -p cellar-main --bin cellar-perf-fault-cells --bin cellar-native-counter
nice cargo build --locked --all-features -j 2 -p cellar-admin --bin cellar-dashboard
python3 tools/perf/fleet_matrix.py "$RUN/local" --groups renewal tail expiry regression controls faults scale
python3 tools/perf/fleet_matrix.py "$RUN/local" --audit
```

Use one group at a time for diagnosis. Keep failed directories and repeat
the whole campaign for a release candidate. A local pass is insufficient
for release. Local host names and zone labels share one failure domain.
Run the [deterministic and container checks](qualification.md#reproduction-path)
separately. The same candidate must pass all [cases](qualification.md#acceptance-cases).

The [renewal exercise](../../../tools/perf/fleet_lease.py) holds a registry
GET and then a lease PUT past the bounded renewal attempt. It requires
a definite failure for the read and an ambiguous outcome for the write.
The same process must publish an expiry beyond the stalled candidate,
return the original receipt and grant fresh Fleet credit with uploads
blocked. The test preserves the original renewal timer and watchdog.

The `tail` cases serialize reads and writes to the first owner's lease
key in the local proxy. Delay one conditional PUT by 1.2 seconds and
the next by 6.838 seconds. Check both actual store responses and the
owner's ambiguous completion. The second candidate must be issued
before the usual one-third interval. Require a later expiry in the
same generation, the original receipt, a fresh peer-proven write with
data uploads denied and joined shutdown. Inspect `tail.json` for the
two expiry samples and measured delays. This is a repeatable storage
fault derived from the slowest observed write. The preceding delay is
a test input. It does not reconstruct a particular owner's history.

The separate expiry case runs on a fresh prefix. It blocks data uploads
after the first write and verifies a second receipt with peer credit.
It delays an open-session lease PUT and then holds retry registry reads
through expiry. Require an ambiguous submission, definite read failures
and watchdog exit for expired authority. Restart on the same disk with
the original policy before releasing the delayed write. The store must
reject that stale guard with 409 or 412. Check the new generation against
the stored lease, verify both receipts before any replay, and require
joined shutdown on all three processes. Inspect `expiry.json`, `late.json`
and `pre-replay.json` alongside the original operation journal.

The [mixed-owner driver](../../../tools/perf/fleet_campaign.py) journals
one write per cell, then consumes and drops a response. It kills one
owner or withholds all three original directories for the Bucket control.
It audits the original ledger before reconciling the lost response. It
then verifies a new write, checks observations through alternate ingresses,
requires joined preserving shutdown, restarts from the retained disks,
audits again and requires a second joined shutdown. Check that each
ingress sees at most one owner at a given epoch. In the 10,000-cell
exercise the resident limit remains 256 per process, so this includes
eviction and hydration work. Report all failures separately from latency.

On a preserving stop the host closes the exact resident set before
checking live databases in batches of 128 directories with up to eight
blocking tasks. A cached eviction cannot substitute for a live file.
An incomplete inventory prevents certification. Pruning stale live
epochs requires a second verification before the host can certify
the retained set.

The mixed-owner lab reuses client connections to the proxy and opens a
fresh upstream connection for each RustFS request. The proxy never
reissues a failed mutation. The cost meter counts store attempts
without retaining every request. After the proxy has joined, inspect
`store-timing.json` for request counts, maxima and the last 256 upstream
calls taking at least 250 ms. Slow calls include wall-clock completion
time and monotonic duration. A null status means transport failure.
These intervals cover the proxy's request through receipt of the RustFS
body. They exclude time waiting for the actor and downstream delivery.
Lease and registry categories include other readers of the same keys.
The `lease_writes` field separately retains the last 256 PUTs for each
lab lease key, including fast completions and transport failures. A key
identifies the record being written. A recovery claimant may also write
that record. Compare the timestamps with `node_lease_self_read` warnings
for failed reads and reads taking at least 250 ms.

Correlate slow calls with `node_lease_attempt` in each node log. A renewal
timeout in `Predecessor` or `Registry` occurred before write submission.
The actor retains its existing expiry and retries under the original
guard. `Submitted` means the write may have reached storage. An ambiguous
result requires readback. Compare `wait_overrun_ms` and
`prior_authority_headroom_ms` with the watchdog event before drawing
conclusions about store latency or scheduling. Never widen the lease to
turn a failed trial into a pass.

For repeated ambiguous writes, enable `store=debug` in the log filter.
Compare the `generation`, `expires_ms` and `log_state` on each found
`node_lease_read` with the attempt's `authority_expires_ms`,
`candidate_expires_ms` and `stamped_log_state`. An expiry match helps
identify a candidate. It cannot prove the order of writes or authorize
continued service. After adopting a new guard, the owner must fence on
an unexpected second candidate from the old guard. Preserve the store
request history for investigation.

The usual renewal starts one third of a TTL after the sample that set
the expiry. The scheduler subtracts the time already consumed by the
previous acquisition or renewal, including any readback. A proof that
consumes more than 10% of a TTL shortens the interval to one sixth of a
TTL for the next three TTLs. A single fast write does not clear this
history. Publication nudges still run immediately. After failure the scheduler deducts
time spent waiting from the retry delay and keeps a short backoff
bounded by the remaining authority on both clocks. Earlier attempts
can increase store request counts. Neither an attempt nor an expired
response grants authority.

## Independent hosts

The [distributed coordinator](../../../tools/perf/fleet_release.py) runs
against a deployment owner's **disposable** infrastructure adapter. It
does not provision an account, authorize a deployment, or grant traffic.
Obtain the approved inventory, provider pricing, workload objectives and
adapter from the infrastructure owner. No credentials belong in the plan.
Use one manifest per provider. Verify its digest with the reviewer before
running. Invoking the schedule without execution arguments has no effects.

```sh
python3 tools/perf/fleet_release.py "$MANIFEST"
python3 tools/perf/fleet_release.py "$MANIFEST" --adapter "$LAB_ADAPTER" --output "$RUN/hosts"
python3 tools/perf/fleet_release.py "$MANIFEST" --audit "$RUN/hosts" --index-sha256 "$INDEX_SHA256"
```

Archive the printed index digest separately with the reviewed manifest.
Use that value for `INDEX_SHA256`. Offline audit checks the archive,
reconstructs the ordered schedule and runs the evidence checks again.
It does not invoke the provider. Keep the archive free of symbolic links.
A digest protects against changes after collection. The reviewer must
still establish that the measurements came from the declared deployment.

### Manifest and adapter contract

Supply JSON with the following fields. The
[test fixture](../../../tools/perf/test_fleet_release.py) shows the shape
using synthetic thresholds. These values have no deployment approval.

| Field | Required content |
| --- | --- |
| `version`, `disposable`, `run` | 1, true and a fresh isolated run identifier |
| `provider`, `reviewer`, `network`, `platform`, `storage`, `prices` | Approved scope and immutable spec or price references |
| `hosts` | Ten distinct host IDs with zones, each as an object with `id` and `zone`. First five span all three zones, first six have two per zone. |
| `reference`, `candidate` | Each has full Git `revision`, lockfile SHA-256 `lock`, executable SHA-256 `artifact` and `build` command |
| `adapter` | SHA-256 of the approved provider executable |
| `policy` | Effective protected node map and budgets with two required followers, target two, distinct zones. The separate Bucket control must have no outstanding witness debt. |
| `seed`, `deadline_ms`, `soak_seconds` | Fixed workload seed, original positive request deadline, at least 86,400 seconds per transport |
| `objectives` | Per-case maximums for the coordinator's `LIMITS`, plus minimum `min_ops_s`. Include declared idle cost and successful write cost in the same currency. |

For each transport the coordinator alternates reference and candidate
order across three pairs for zone loss, owner plus follower loss, all
witnesses withheld, Bucket restore and 5→10→5 elasticity. The separate
candidate soak uses absolute limits. Each attempt gets a unique prefix.
The policy must bind one distinct node and disk to each inventoried host
and match its zone. Use the host IDs for placement reports, with the
first six active for the fixed topology and the first five before and
after expansion. Start with an empty disposable bucket namespace. The adapter must refuse
an existing prefix, shared host identity, wrong executable or ambiguous
resource ownership. It must independently verify the actual provider
inventory and report the measured placement. Respect the frozen seed,
fault schedule, resource limits and request deadlines.

The adapter receives one argument and runs in a new attempt directory.
Read `input.json` with `spec` and `attempt`. For `exercise`, launch the
selected artifact, inject that case's faults, save evidence and close
admission. For `preserve`, join work and retain all disks, identities,
reservations and evidence, even following a partial failure. Preserve is
called from a finally block. If the adapter changes or the controller
is interrupted, close admission and preserve through the approved
operator interface before proceeding. No automatic retry or deletion.

Write `report.json` containing the exact attempt, build, seed, deadline
and policy, actual `placement` stages with `active` IDs and `assignments`
of owner and followers, observed `faults` keyed by the case's required
events, measured seconds, success count, metrics and explicit zero
counts for every safety violation. Supply `files` mapping the following
base names to the SHA-256 of each JSON file. The positive
`measured_seconds` interval must fit inside the exercise. Compute
`metrics.ops_s` from original successful writes divided by that interval.
Count a success seen only upstream once and exclude retries. Retain
client-observed availability separately.

- `ledger.json` contains one record per cell. Include the cell ID,
  original `issued` operations in the [receipt format](../../../tools/perf/faults.py),
  `audit_before_replay`, `before` and `reconciled` snapshots. Record
  definite refusals and ambiguous-absent operations separately in the raw
  trace. With all witnesses withheld, require null `before`, false
  `replayed`, no reconciled state and actual startup refusal. For
  recoverable cases preserve every receipt observed before replay, even
  if neither the client nor the upstream journal saw the original reply.
- `faults.json` contains independent observations for every injection.
- `samples.json` contains per-window resource, cost and latency metrics.
  Retain original timestamped samples including p50, p95, p99, denominators,
  pool caps, exposure, request counts, stored byte-hours and traffic.
- `shutdown.json` contains joined stop reports and `joined` and
  `preserved` booleans.

The coordinator checks consistency, objectives, witnessed faults and
receipt contents. An independent reviewer must still verify physical
placement, provider events, fault timing, raw metrics, complete ledgers,
pricing, denominators and the deterministic and local results against the
same artifact. Archive the resulting checksums separately. Missing or
failed evidence blocks FD-14. Do not advance to FD-15 on a partial run.

## Canary and stop procedure

The [isolated rehearsal](../../../tools/perf/fleet_canary.py) uses a new
loopback-only RustFS store. It cannot target a deployed fleet or reopen
traffic. It can be exercised while the distributed gate remains closed.

```sh
python3 tools/perf/fleet_matrix.py "$RUN/drill" --groups canary
python3 tools/perf/fleet_matrix.py "$RUN/drill" --audit
```

Both transports must prove a normal write and one with a lost response
while data uploads are blocked. The incompatible replacement must exit
with an authority conflict and leave the stopped node's entire lease
unchanged. On recovery, verify both receipts through all ingresses
before retrying the lost response. After replay, block uploads again and
require fresh peer credit for a third write with the original two disk
bindings. Check follower file counts and memory budgets, then inspect
all joined stop reports.

For deployment, require completed FD-14 and operator sign-off first.
Use the exact approved build and fresh prefix with independent disk
identities. Provision the immutable authority once using the
[protected profile](fd-03.md). Set `CELLAR_DURABILITY=fleet` and
`CELLAR_FLEET_POLICY` consistently across the CLI nodes. In an embedded
application use `FleetDurabilityPolicy::provision` on fresh storage and
`Node::start_with_fleet_policy`. Keep current defaults elsewhere.
Route only a bounded, new workload. Use the
[SDK command](../../../crates/cellar/application/README.md#require-per-cell-bucket-coverage)
when the client requires direct Bucket proof. Retain bindings and
application receipts together. Neither expires automatically.

| Alert or failed check | Operator action |
| --- | --- |
| Missing samples, unsigned or incompatible build, changed profile, reused disk, contradictory owner at one epoch | Stop admission and preserve the evidence. Check actual topology, pinned policy digest, generation and lease. |
| Fewer than two independent eligible witnesses, increasing churn, sustained fallback or blown latency or cost objective | Freeze expansion. Inspect internal state and the [proof observations](fd-02.md). Require verified Bucket fallback, then repair placement. |
| Exposure trip, oldest uncovered work past policy, peak above a pool limit or absent resource data | Stop expansion. Close writes if proof is uncertain. Check follower disks, upload headroom and store health. Never refund unproven work. |
| Blocked predecessor, missing receipt, conflicting result or uncertain stop | Close traffic. Restore the exact witness and retained history. Never erase a prefix, reset the minimum, or retry before audit. |

Pause optional rebalance with `CELLAR_REBALANCE_INTERVAL_MS=0` on a
compatible restart or disable embedded maintenance rebalancing. Fixed
batching remains the production policy. Preserve mandatory flushes and
proof deadlines. Follow the [retirement CLI procedure](fd-07-10.md)
for an excluded disk. Retain every nonterminal operation and resume
using its original identity. No release decision authorizes deletion.

After an interrupted rollout, repair forward with the same protocol and
record shapes. Recheck policy and original disk identity, restore the
predecessor, compare original receipts and owner epochs through each
ingress, then replay the ambiguous ID and prove a new write. Require
healthy budgets and a complete joined shutdown drill. Only the deployment
owner can resume canary traffic after reviewing those results.
